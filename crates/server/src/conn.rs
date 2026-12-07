//! One client connection: read requests, run commands, write replies.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bson::{Bson, doc};
use futures_util::{SinkExt, StreamExt};
use localmongo_wire::{Frame, MongoCodec, Request, encode_op_msg, encode_op_reply};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use crate::State;
use crate::commands;

pub(crate) struct ConnInfo {
    pub id: i64,
    pub peer: SocketAddr,
    /// The address the client connected to (`hosts`/`me` in `hello` must match what drivers dialed).
    pub local: SocketAddr,
    pub auth: parking_lot::Mutex<crate::auth::ConnAuth>,
}

pub(crate) async fn serve(state: Arc<State>, stream: TcpStream, peer: SocketAddr, id: i64) {
    let _ = stream.set_nodelay(true);
    let local = stream.local_addr().unwrap_or(peer);
    state.open_connections.fetch_add(1, Ordering::Relaxed);
    tracing::debug!(conn = id, %peer, "connection accepted");
    let info = ConnInfo { id, peer, local, auth: Default::default() };
    let mut shutdown = state.shutdown.subscribe();
    let mut framed = Framed::new(stream, MongoCodec);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            _ = shutdown.changed() => break,
            frame = framed.next() => match frame {
                None => break,
                Some(Err(e)) => {
                    tracing::debug!(conn = id, "closing connection: {e}");
                    break;
                }
                Some(Ok(frame)) => {
                    if let Some(reply) = handle(&state, frame, &info)
                        && framed.send(reply).await.is_err() {
                            break;
                        }
                }
            }
        }
    }
    state.open_connections.fetch_sub(1, Ordering::Relaxed);
    tracing::debug!(conn = id, "connection closed");
}

fn handle(state: &State, frame: Frame, info: &ConnInfo) -> Option<Vec<u8>> {
    let response_to = frame.header.request_id;
    match frame.request {
        Request::Msg(msg) => {
            let quiet = msg.more_to_come();
            let cmd = msg.into_command();
            let db = match cmd.get("$db") {
                Some(Bson::String(db)) => db.clone(),
                _ => "admin".to_string(),
            };
            let reply = commands::run(state, &db, cmd, info);
            (!quiet).then(|| encode_op_msg(state.request_id(), response_to, 0, &reply))
        }
        Request::Query(q) => {
            let reply = if q.full_collection_name.ends_with(".$cmd") {
                commands::run(state, q.database(), q.command(), info)
            } else {
                doc! {
                    "$err": "OP_QUERY is no longer supported; use OP_MSG",
                    "code": 5739101,
                    "ok": 0.0,
                }
            };
            Some(encode_op_reply(state.request_id(), response_to, &[reply]))
        }
    }
}
