//! `localmongo`: a lightweight, MongoDB-compatible local database.

mod client;
mod instance;
mod seed;

use std::io::{Read, Write};
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bson::{Bson, Document, doc};
use clap::{Args, Parser, Subcommand};
use localmongo_engine::Engine;
use localmongo_engine::storage::RedbStorage;
use localmongo_server::{Server, ServerConfig};

use client::{WireClient, host_from_uri};
use instance::{DEFAULT_INSTANCE, Home, Status};

#[derive(Parser)]
#[command(
    name = "localmongo",
    version,
    about = "A lightweight, MongoDB-compatible local database (like SQL Server LocalDB, for MongoDB)"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a server in the foreground (prints a JSON line with the port and connection string)
    Serve(ServeArgs),
    /// Create a named instance with its own port and data file
    Create {
        name: String,
        /// Port for the instance (default: 27017 for "default", otherwise the next free port)
        #[arg(long)]
        port: Option<u16>,
    },
    /// Start an instance in the background ("default" is created automatically)
    Start { name: Option<String> },
    /// Stop a running instance
    Stop { name: Option<String> },
    /// Delete an instance and its data
    Delete {
        name: String,
        /// Stop the instance first if it is running
        #[arg(long)]
        force: bool,
    },
    /// List instances and their status
    List,
    /// Show details about an instance
    Info { name: Option<String> },
    /// Import an Extended JSON file (array or one document per line) into a collection
    Import(ImportArgs),
    /// Export a collection as Extended JSON
    Export(ExportArgs),
    /// Manage users for drivers that connect with `user:password@` (authentication is never enforced)
    #[command(subcommand)]
    User(UserCmd),
    /// Restore a `mongodump` folder (<db>/<collection>.bson + .metadata.json), including indexes
    Restore(RestoreArgs),
}

#[derive(Subcommand)]
enum UserCmd {
    /// Create a user, or change its password if it exists
    Add {
        name: String,
        password: String,
        /// Database the user belongs to (any database's user can log in from any `authSource`)
        #[arg(long, default_value = "admin")]
        db: String,
        #[command(flatten)]
        target: Target,
    },
    /// Delete a user
    Remove {
        name: String,
        #[arg(long, default_value = "admin")]
        db: String,
        #[command(flatten)]
        target: Target,
    },
    /// List users
    List {
        #[command(flatten)]
        target: Target,
    },
}

#[derive(Args)]
struct ServeArgs {
    /// Port to listen on; 0 picks a free port
    #[arg(long)]
    port: Option<u16>,
    /// Address to bind
    #[arg(long, default_value = "127.0.0.1")]
    bind: IpAddr,
    /// Keep data in memory only (the default unless --data-dir or --instance is given)
    #[arg(long, conflicts_with_all = ["data_dir", "instance"])]
    in_memory: bool,
    /// Store data in this folder (file data.redb)
    #[arg(long, conflicts_with = "instance")]
    data_dir: Option<PathBuf>,
    /// Serve a named instance (its port and data file)
    #[arg(long)]
    instance: Option<String>,
    /// Load DIR/<database>/<collection>.json files at startup
    #[arg(long, value_name = "DIR")]
    seed: Option<PathBuf>,
    /// Create a user at startup, as NAME:PASSWORD (repeatable). Authentication is not enforced:
    /// users only let drivers that send credentials connect. An existing user gets the new password.
    #[arg(long = "user", value_name = "NAME:PASSWORD")]
    users: Vec<String>,
    /// Present as a standalone server instead of a single-node replica set. Drivers refuse to start
    /// multi-document transactions on a standalone server, so leave this off unless you need it.
    #[arg(long)]
    standalone: bool,
    /// Name of the single-node replica set
    #[arg(long, default_value = "rs0", conflicts_with = "standalone")]
    repl_set: String,
    /// Don't fsync each commit: faster, but a crash can lose the latest writes
    #[arg(long)]
    no_fsync: bool,
    /// Stop when standard input is closed. A test harness starts the server with a piped stdin and
    /// never writes to it: when the harness exits or crashes, the OS closes the pipe and the
    /// server exits, so no test server is left behind. Not for named instances.
    #[arg(long, conflicts_with = "instance")]
    exit_with_parent: bool,
    /// Log level (error, warn, info, debug, trace)
    #[arg(long, default_value = "info")]
    log_level: String,
}

#[derive(Args)]
struct Target {
    /// Instance to connect to (default: "default")
    #[arg(long, conflicts_with = "uri")]
    instance: Option<String>,
    /// Any MongoDB connection string instead of an instance
    #[arg(long)]
    uri: Option<String>,
}

#[derive(Args)]
struct ImportArgs {
    file: PathBuf,
    #[arg(long)]
    db: String,
    #[arg(long, short = 'c')]
    collection: String,
    /// Drop the collection before importing
    #[arg(long)]
    drop: bool,
    #[command(flatten)]
    target: Target,
}

#[derive(Args)]
struct ExportArgs {
    #[arg(long)]
    db: String,
    #[arg(long, short = 'c')]
    collection: String,
    /// Output file (default: stdout)
    #[arg(long, short = 'o')]
    out: Option<PathBuf>,
    /// Write a JSON array instead of one document per line
    #[arg(long)]
    json_array: bool,
    /// Filter as Extended JSON, e.g. '{"status": "active"}'
    #[arg(long)]
    query: Option<String>,
    #[command(flatten)]
    target: Target,
}

#[derive(Args)]
struct RestoreArgs {
    /// The dump folder (the one that contains one sub-folder per database)
    dir: PathBuf,
    /// Restore only this database (default: all except admin, config and local)
    #[arg(long)]
    db: Option<String>,
    /// Drop each collection before restoring it
    #[arg(long)]
    drop: bool,
    #[command(flatten)]
    target: Target,
}

fn main() {
    let cli = Cli::parse();
    let result = match cli.cmd {
        Cmd::Serve(args) => serve(args),
        Cmd::Create { name, port } => create(&name, port),
        Cmd::Start { name } => start(name.as_deref().unwrap_or(DEFAULT_INSTANCE)),
        Cmd::Stop { name } => stop(name.as_deref().unwrap_or(DEFAULT_INSTANCE)),
        Cmd::Delete { name, force } => delete(&name, force),
        Cmd::List => list(),
        Cmd::Info { name } => info(name.as_deref().unwrap_or(DEFAULT_INSTANCE)),
        Cmd::Import(args) => import(args),
        Cmd::Export(args) => export(args),
        Cmd::Restore(args) => restore(args),
        Cmd::User(cmd) => user(cmd),
    };
    if let Err(e) = result {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

fn init_logging(level: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        tracing_subscriber::EnvFilter::new(format!(
            "localmongo={level},localmongo_server={level},localmongo_engine={level}"
        ))
    });
    let _ =
        tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).with_target(false).try_init();
}

fn serve(args: ServeArgs) -> Result<()> {
    init_logging(&args.log_level);
    let home = Home::locate()?;
    let instance = args.instance.as_deref().map(|n| home.load(n)).transpose()?;
    let data_file = match (&instance, &args.data_dir) {
        (Some(i), _) => Some(i.data_file()),
        (None, Some(dir)) => Some(dir.join("data.redb")),
        _ => None,
    };
    let engine = match &data_file {
        Some(path) => {
            let mut storage = RedbStorage::open(path)?;
            storage.set_fast_commits(args.no_fsync);
            Engine::with_storage(Box::new(storage))?
        }
        None => Engine::in_memory(),
    };
    if let Some(dir) = &args.seed {
        for (db, coll, n) in seed::seed_directory(&engine, dir)? {
            tracing::info!("seeded {n} documents into {db}.{coll}");
        }
    }
    for u in &args.users {
        let (name, password) = u.split_once(':').with_context(|| format!("--user expects NAME:PASSWORD, got '{u}'"))?;
        localmongo_server::auth::upsert_user(&engine, "admin", name, password)?;
        tracing::info!("user '{name}' is ready");
    }
    let port = args.port.or(instance.as_ref().map(|i| i.config.port)).unwrap_or(instance::DEFAULT_PORT);
    let replica_set = (!args.standalone).then(|| args.repl_set.clone());
    let config = ServerConfig { bind: args.bind, port, replica_set, ..ServerConfig::default() };

    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    rt.block_on(async move {
        let handle = Server::start(Arc::new(engine), config)
            .await
            .with_context(|| format!("cannot listen on {}:{port}", args.bind))?;
        if let Some(i) = &instance {
            let pid = instance::PidFile { pid: std::process::id(), port: handle.port() };
            std::fs::write(i.pid_file(), serde_json::to_string(&pid)?)?;
        }
        let ready = serde_json::json!({
            "uri": handle.uri(),
            "port": handle.port(),
            "pid": std::process::id(),
            "persistent": data_file.is_some(),
            "dataFile": data_file.as_ref().map(|p| p.display().to_string()),
        });
        println!("{ready}");
        std::io::stdout().flush()?;
        tracing::info!(
            "LocalMongo listening on {} ({})",
            handle.uri(),
            if data_file.is_some() { "persistent" } else { "in-memory" }
        );

        let signal = handle.shutdown_signal();
        if args.exit_with_parent {
            // A plain thread: reading stdin blocks until the pipe is closed (end of file) or fails.
            let signal = signal.clone();
            std::thread::spawn(move || {
                let mut stdin = std::io::stdin().lock();
                let mut sink = [0u8; 256];
                while matches!(stdin.read(&mut sink), Ok(n) if n > 0) {}
                tracing::info!("standard input closed, shutting down");
                signal.trigger();
            });
        }
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                signal.trigger();
            }
        });
        handle.wait().await;
        if let Some(i) = &instance {
            let _ = std::fs::remove_file(i.pid_file());
        }
        tracing::info!("LocalMongo stopped");
        Ok(())
    })
}

fn create(name: &str, port: Option<u16>) -> Result<()> {
    let i = Home::locate()?.create(name, port)?;
    println!("Created instance '{}' on port {}.", i.config.name, i.config.port);
    println!("Start it with: localmongo start {}", i.config.name);
    Ok(())
}

fn start(name: &str) -> Result<()> {
    let home = Home::locate()?;
    let i = if name == DEFAULT_INSTANCE && !home.exists(name) { home.create(name, None)? } else { home.load(name)? };
    if let Status::Running { pid } = i.status() {
        println!("Instance '{name}' is already running (pid {}).", pid.map(|p| p.to_string()).unwrap_or("?".into()));
        println!("Connection string: {}", i.uri());
        return Ok(());
    }
    if !instance::port_is_free(i.config.port) {
        bail!("port {} is already in use by another program (is a real MongoDB server running?)", i.config.port);
    }
    let pid = instance::spawn_background(&i)?;
    println!("Instance '{name}' started (pid {pid}).");
    println!("Connection string: {}", i.uri());
    Ok(())
}

fn stop(name: &str) -> Result<()> {
    let i = Home::locate()?.load(name)?;
    if instance::stop(&i)? {
        println!("Instance '{name}' stopped.");
    } else {
        println!("Instance '{name}' is not running.");
    }
    Ok(())
}

fn delete(name: &str, force: bool) -> Result<()> {
    let i = Home::locate()?.load(name)?;
    if i.status() != Status::Stopped {
        if !force {
            bail!("instance '{name}' is running; stop it first or use --force");
        }
        instance::stop(&i)?;
    }
    std::fs::remove_dir_all(&i.dir).with_context(|| format!("cannot delete {}", i.dir.display()))?;
    println!("Instance '{name}' deleted.");
    Ok(())
}

fn list() -> Result<()> {
    let instances = Home::locate()?.list()?;
    if instances.is_empty() {
        println!("No instances. Create one with `localmongo create <name>` or run `localmongo start`.");
        return Ok(());
    }
    println!("{:<20} {:<9} {:<6} CONNECTION STRING", "NAME", "STATUS", "PORT");
    for i in instances {
        let status = match i.status() {
            Status::Running { .. } => "running",
            Status::Stopped => "stopped",
        };
        println!("{:<20} {:<9} {:<6} {}", i.config.name, status, i.config.port, i.uri());
    }
    Ok(())
}

fn info(name: &str) -> Result<()> {
    let i = Home::locate()?.load(name)?;
    let (status, pid) = match i.status() {
        Status::Running { pid } => ("running", pid.map(|p| p.to_string()).unwrap_or_default()),
        Status::Stopped => ("stopped", String::new()),
    };
    println!("Name:              {}", i.config.name);
    println!("Status:            {status}");
    if !pid.is_empty() {
        println!("Process id:        {pid}");
    }
    println!("Connection string: {}", i.uri());
    println!("Data file:         {} ({} KB)", i.data_file().display(), i.data_size() / 1024);
    println!("Log file:          {}", i.log_file().display());
    println!("Created:           {}", i.config.created);
    Ok(())
}

fn user(cmd: UserCmd) -> Result<()> {
    match cmd {
        UserCmd::Add { name, password, db, target } => {
            let mut c = connect(&target)?;
            let existing = c.command(&db, doc! { "usersInfo": &name })?;
            let exists = existing.get_array("users").map(|u| !u.is_empty()).unwrap_or(false);
            if exists {
                c.command(&db, doc! { "updateUser": &name, "pwd": &password })?;
                println!("Updated the password of '{name}@{db}'");
            } else {
                c.command(&db, doc! { "createUser": &name, "pwd": &password, "roles": [] })?;
                println!("Created user '{name}@{db}'");
            }
            println!("Connect with: mongodb://{name}:{password}@<host>/?authSource={db}  (any authSource works)");
        }
        UserCmd::Remove { name, db, target } => {
            connect(&target)?.command(&db, doc! { "dropUser": &name })?;
            println!("Removed user '{name}@{db}'");
        }
        UserCmd::List { target } => {
            let reply = connect(&target)?.command("admin", doc! { "usersInfo": { "forAllDBs": true } })?;
            for u in reply.get_array("users")? {
                if let Bson::Document(u) = u {
                    println!("{}@{}", u.get_str("user").unwrap_or("?"), u.get_str("db").unwrap_or("?"));
                }
            }
        }
    }
    Ok(())
}

fn connect(target: &Target) -> Result<WireClient> {
    let addr = match (&target.uri, &target.instance) {
        (Some(uri), _) => host_from_uri(uri)?,
        (None, name) => {
            let name = name.as_deref().unwrap_or(DEFAULT_INSTANCE);
            let i = Home::locate()?.load(name)?;
            if i.status() == Status::Stopped {
                bail!("instance '{name}' is not running; start it with `localmongo start {name}`");
            }
            i.address()
        }
    };
    WireClient::connect(&addr, Duration::from_secs(3))
}

fn import(args: ImportArgs) -> Result<()> {
    let text = std::fs::read_to_string(&args.file).with_context(|| format!("cannot read {}", args.file.display()))?;
    let docs = seed::parse_documents(&text)?;
    let mut c = connect(&args.target)?;
    if args.drop {
        c.command(&args.db, doc! { "drop": args.collection.clone() })?;
    }
    let total = docs.len();
    let mut inserted = 0i64;
    for chunk in docs.chunks(1000) {
        let arr: Vec<Bson> = chunk.iter().cloned().map(Bson::Document).collect();
        let reply =
            c.command(&args.db, doc! { "insert": args.collection.clone(), "documents": arr, "ordered": true })?;
        inserted += reply.get_i32("n").unwrap_or(0) as i64;
        if let Ok(errs) = reply.get_array("writeErrors")
            && let Some(Bson::Document(e)) = errs.first()
        {
            bail!("import stopped after {inserted} documents: {}", e.get_str("errmsg").unwrap_or("write error"));
        }
    }
    eprintln!("Imported {inserted} of {total} documents into {}.{}", args.db, args.collection);
    Ok(())
}

fn export(args: ExportArgs) -> Result<()> {
    let filter = match &args.query {
        Some(q) => match seed::parse_documents(q)?.pop() {
            Some(d) => d,
            None => Document::new(),
        },
        None => Document::new(),
    };
    let mut c = connect(&args.target)?;
    let mut out: Box<dyn Write> = match &args.out {
        Some(p) => Box::new(std::io::BufWriter::new(
            std::fs::File::create(p).with_context(|| format!("cannot create {}", p.display()))?,
        )),
        None => Box::new(std::io::BufWriter::new(std::io::stdout())),
    };
    let mut reply =
        c.command(&args.db, doc! { "find": args.collection.clone(), "filter": filter, "batchSize": 1000 })?;
    let mut count = 0usize;
    if args.json_array {
        writeln!(out, "[")?;
    }
    loop {
        let cursor = reply.get_document("cursor")?.clone();
        let batch = cursor.get_array("firstBatch").or_else(|_| cursor.get_array("nextBatch"))?;
        for d in batch {
            if let Bson::Document(d) = d {
                if args.json_array && count > 0 {
                    writeln!(out, ",")?;
                }
                write!(out, "{}", seed::to_json_line(d.clone()))?;
                if !args.json_array {
                    writeln!(out)?;
                }
                count += 1;
            }
        }
        let id = cursor.get_i64("id").unwrap_or(0);
        if id == 0 {
            break;
        }
        reply =
            c.command(&args.db, doc! { "getMore": id, "collection": args.collection.clone(), "batchSize": 1000 })?;
    }
    if args.json_array {
        writeln!(out, "\n]")?;
    }
    out.flush()?;
    eprintln!("Exported {count} documents from {}.{}", args.db, args.collection);
    Ok(())
}

/// Reads every document of a `mongodump` `.bson` file (documents stored back to back).
fn read_bson_file(path: &std::path::Path) -> Result<Vec<Document>> {
    let bytes = std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))?;
    let mut docs = Vec::new();
    let mut rest = bytes.as_slice();
    while !rest.is_empty() {
        let Some(len) = rest.first_chunk::<4>().map(|b| i32::from_le_bytes(*b)) else {
            bail!("{} is truncated", path.display());
        };
        if len < 5 || len as usize > rest.len() {
            bail!("{} is not a valid BSON file (bad document length {len})", path.display());
        }
        let (one, tail) = rest.split_at(len as usize);
        docs.push(Document::from_reader(one).with_context(|| format!("invalid document in {}", path.display()))?);
        rest = tail;
    }
    Ok(docs)
}

fn restore(args: RestoreArgs) -> Result<()> {
    if !args.dir.is_dir() {
        bail!("{} is not a folder", args.dir.display());
    }
    let mut c = connect(&args.target)?;
    let mut databases: Vec<(String, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(&args.dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let wanted = match &args.db {
            Some(db) => *db == name,
            None => !matches!(name.as_str(), "admin" | "config" | "local"),
        };
        if entry.path().is_dir() && wanted {
            databases.push((name, entry.path()));
        }
    }
    if databases.is_empty() {
        bail!("no database folders found in {}", args.dir.display());
    }
    databases.sort();

    for (db, path) in databases {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&path)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "bson"))
            .collect();
        files.sort();
        for file in files {
            let coll = file.file_stem().unwrap_or_default().to_string_lossy().into_owned();
            let docs = read_bson_file(&file)?;
            if args.drop {
                // Fails when the collection does not exist yet; that is fine.
                let _ = c.command(&db, doc! { "drop": coll.clone() });
            }
            // Create the collection first so empty collections survive too.
            let _ = c.command(&db, doc! { "create": coll.clone() });
            let mut inserted = 0usize;
            let mut batch: Vec<Bson> = Vec::new();
            let mut batch_bytes = 0usize;
            let total = docs.len();
            for (i, d) in docs.into_iter().enumerate() {
                batch_bytes += d.to_vec().map(|v| v.len()).unwrap_or(0);
                batch.push(Bson::Document(d));
                if batch.len() >= 1000 || batch_bytes >= 8_000_000 || i + 1 == total {
                    let n = batch.len();
                    let reply = c.command(
                        &db,
                        doc! { "insert": coll.clone(), "documents": std::mem::take(&mut batch), "ordered": true },
                    )?;
                    if let Ok(errs) = reply.get_array("writeErrors")
                        && let Some(Bson::Document(e)) = errs.first()
                    {
                        bail!(
                            "{db}.{coll}: restore stopped after {inserted} documents: {} (use --drop to replace existing data)",
                            e.get_str("errmsg").unwrap_or("write error")
                        );
                    }
                    inserted += n;
                    batch_bytes = 0;
                }
            }

            // Indexes come from <collection>.metadata.json (everything except the default _id index).
            let mut indexes = 0usize;
            let meta = file.with_extension("metadata.json");
            if let Ok(text) = std::fs::read_to_string(&meta)
                && let Some(m) = seed::parse_documents(&text)?.into_iter().next()
                && let Ok(specs) = m.get_array("indexes")
            {
                let specs: Vec<Bson> = specs
                    .iter()
                    .filter_map(|s| s.as_document())
                    .filter(|s| s.get_str("name").is_ok_and(|n| n != "_id_"))
                    .map(|s| {
                        let mut s = s.clone();
                        s.remove("v");
                        Bson::Document(s)
                    })
                    .collect();
                indexes = specs.len();
                if !specs.is_empty() {
                    c.command(&db, doc! { "createIndexes": coll.clone(), "indexes": specs })
                        .with_context(|| format!("{db}.{coll}: cannot create indexes"))?;
                }
            }
            eprintln!("Restored {inserted} documents and {indexes} indexes into {db}.{coll}");
        }
    }
    Ok(())
}
