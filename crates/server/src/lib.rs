//! LocalMongo server: speaks the MongoDB wire protocol on top of `localmongo-engine`.
//!
//! ```no_run
//! # async fn demo() -> std::io::Result<()> {
//! use std::sync::Arc;
//! use localmongo_engine::Engine;
//! use localmongo_server::{Server, ServerConfig};
//!
//! let handle = Server::start(Arc::new(Engine::in_memory()), ServerConfig::default()).await?;
//! println!("connect to {}", handle.uri());
//! handle.shutdown();
//! handle.wait().await;
//! # Ok(()) }
//! ```

pub mod auth;
mod commands;
mod conn;
mod cursor;
mod sessions;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use localmongo_engine::Engine;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub use cursor::Cursors;

/// Server settings. `port: 0` picks a free port.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: IpAddr,
    pub port: u16,
    /// Highest wire version advertised (21 = MongoDB 7.0).
    pub max_wire_version: i32,
    /// Version reported by `buildInfo`.
    pub server_version: String,
    /// How often expired TTL documents are removed.
    pub ttl_interval: Duration,
    /// Name of the single-node replica set the server presents itself as (`None` = standalone).
    /// Drivers only start multi-document transactions on a replica set, so this is on by default.
    pub replica_set: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 0,
            max_wire_version: 21,
            server_version: "7.0.0".into(),
            ttl_interval: Duration::from_secs(60),
            replica_set: Some("rs0".into()),
        }
    }
}

/// State shared by every connection.
pub(crate) struct State {
    pub engine: Arc<Engine>,
    pub config: ServerConfig,
    pub cursors: Cursors,
    pub sessions: sessions::Sessions,
    pub shutdown: watch::Sender<bool>,
    pub next_request_id: AtomicI32,
    pub next_conn_id: AtomicI64,
    pub open_connections: AtomicI64,
    pub total_connections: AtomicU64,
    pub started: Instant,
    pub port: u16,
    /// Identifies this run of the server in `hello` (`electionId`).
    pub process_id: bson::oid::ObjectId,
}

impl State {
    pub fn request_id(&self) -> i32 {
        self.next_request_id.fetch_add(1, Ordering::Relaxed)
    }
}

pub struct Server;

impl Server {
    /// Binds the listener and starts serving in the background.
    pub async fn start(engine: Arc<Engine>, config: ServerConfig) -> std::io::Result<ServerHandle> {
        let listener = TcpListener::bind(SocketAddr::new(config.bind, config.port)).await?;
        let addr = listener.local_addr()?;
        let (shutdown, _) = watch::channel(false);
        let state = Arc::new(State {
            engine,
            config,
            cursors: Cursors::default(),
            sessions: Default::default(),
            shutdown,
            next_request_id: AtomicI32::new(1),
            next_conn_id: AtomicI64::new(1),
            open_connections: AtomicI64::new(0),
            total_connections: AtomicU64::new(0),
            started: Instant::now(),
            port: addr.port(),
            process_id: bson::oid::ObjectId::new(),
        });
        let task = tokio::spawn(accept_loop(listener, state.clone()));
        tokio::spawn(maintenance_loop(state.clone()));
        Ok(ServerHandle { addr, state, task })
    }
}

async fn accept_loop(listener: TcpListener, state: Arc<State>) {
    let mut shutdown = state.shutdown.subscribe();
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let id = state.next_conn_id.fetch_add(1, Ordering::Relaxed);
                    state.total_connections.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(conn::serve(state.clone(), stream, peer, id));
                }
                Err(e) => {
                    tracing::warn!("accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }
    tracing::info!("server stopped accepting connections");
}

async fn maintenance_loop(state: Arc<State>) {
    let mut shutdown = state.shutdown.subscribe();
    let mut tick = tokio::time::interval(state.config.ttl_interval);
    tick.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = tick.tick() => {
                state.cursors.reap(Duration::from_secs(600));
                state.sessions.reap();
                let now = bson::DateTime::now().timestamp_millis();
                match state.engine.ttl_sweep(now) {
                    Ok(0) => {}
                    Ok(n) => tracing::debug!("TTL monitor removed {n} documents"),
                    Err(e) => tracing::warn!("TTL monitor failed: {e}"),
                }
            }
        }
    }
}

/// Stops the server when triggered.
#[derive(Clone)]
pub struct ShutdownSignal(Arc<State>);

impl ShutdownSignal {
    pub fn trigger(&self) {
        self.0.shutdown.send_replace(true);
    }
}

/// A running server.
pub struct ServerHandle {
    addr: SocketAddr,
    state: Arc<State>,
    task: JoinHandle<()>,
}

impl ServerHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// A connection string for drivers, e.g. `mongodb://127.0.0.1:27017/`.
    pub fn uri(&self) -> String {
        let host = match self.addr.ip() {
            IpAddr::V4(ip) if ip.is_unspecified() => "127.0.0.1".to_string(),
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) if ip.is_unspecified() => "[::1]".to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        };
        format!("mongodb://{host}:{}/", self.addr.port())
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.state.engine
    }

    /// A cloneable trigger that stops the server (e.g. from a Ctrl+C handler).
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        ShutdownSignal(self.state.clone())
    }

    /// Asks the server to stop (also triggered by the `shutdown` command).
    pub fn shutdown(&self) {
        self.state.shutdown.send_replace(true);
    }

    /// Completes when the server has stopped (after `shutdown()` or the `shutdown` command).
    pub async fn wait(self) {
        let _ = self.task.await;
    }
}
