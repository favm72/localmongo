//! Handshake and diagnostic commands drivers and tools send on their own.

use std::sync::atomic::Ordering;

use bson::{Binary, Bson, DateTime, Document, doc};
use localmongo_engine::{MongoError, Result, codes};

use super::{Ctx, ok as ok_reply};

pub const MAX_BSON_OBJECT_SIZE: i32 = 16 * 1024 * 1024;
pub const MAX_MESSAGE_SIZE: i32 = 48_000_000;
pub const MAX_WRITE_BATCH_SIZE: i32 = 100_000;

pub fn hello(ctx: &Ctx) -> Result<Document> {
    let legacy = ctx.cmd.keys().next().is_some_and(|k| k != "hello");
    let mut d = Document::new();
    if ctx.cmd.contains_key("helloOk") || !legacy {
        d.insert("helloOk", true);
    }
    if legacy {
        d.insert("ismaster", true);
    } else {
        d.insert("isWritablePrimary", true);
    }
    d.insert("maxBsonObjectSize", MAX_BSON_OBJECT_SIZE);
    d.insert("maxMessageSizeBytes", MAX_MESSAGE_SIZE);
    d.insert("maxWriteBatchSize", MAX_WRITE_BATCH_SIZE);
    d.insert("localTime", DateTime::now());
    d.insert("logicalSessionTimeoutMinutes", 30);
    d.insert("connectionId", ctx.conn.id as i32);
    d.insert("minWireVersion", 0);
    d.insert("maxWireVersion", ctx.state.config.max_wire_version);
    d.insert("readOnly", false);
    if let Some(set) = &ctx.state.config.replica_set {
        // A single-node replica set whose only member is this server and always the primary.
        let me = ctx.conn.local.to_string();
        d.insert("setName", set.clone());
        d.insert("setVersion", 1);
        d.insert("secondary", false);
        d.insert("hosts", vec![Bson::String(me.clone())]);
        d.insert("primary", me.clone());
        d.insert("me", me);
        d.insert("electionId", ctx.state.process_id);
        let now = DateTime::now();
        let op_time =
            doc! { "ts": bson::Timestamp { time: (now.timestamp_millis() / 1000) as u32, increment: 1 }, "t": 1_i64 };
        d.insert(
            "lastWrite",
            doc! { "opTime": op_time.clone(), "lastWriteDate": now, "majorityOpTime": op_time, "majorityWriteDate": now },
        );
        // No `topologyVersion`: with it drivers would use streaming heartbeats, which expect the server to
        // hold each `hello` open until something changes. Without it they simply poll.
    }
    if ctx.cmd.contains_key("saslSupportedMechs") {
        // Like MongoDB, offer both mechanisms whether or not the user exists (no user enumeration).
        let mechs: Vec<Bson> = crate::auth::Mech::ALL.iter().map(|m| Bson::String(m.name().into())).collect();
        d.insert("saslSupportedMechs", mechs);
    }
    d.insert("ok", 1.0);
    Ok(d)
}

pub fn ping(_ctx: &Ctx) -> Result<Document> {
    Ok(ok_reply())
}

pub fn ok(_ctx: &Ctx) -> Result<Document> {
    Ok(ok_reply())
}

fn version_array(v: &str) -> Vec<Bson> {
    let mut parts: Vec<Bson> = v.split('.').filter_map(|p| p.parse::<i32>().ok()).map(Bson::Int32).collect();
    parts.resize(4, Bson::Int32(0));
    parts
}

pub fn build_info(ctx: &Ctx) -> Result<Document> {
    let v = &ctx.state.config.server_version;
    Ok(doc! {
        "version": v.clone(),
        "gitVersion": format!("localmongo-{}", env!("CARGO_PKG_VERSION")),
        "versionArray": version_array(v),
        "localMongoVersion": env!("CARGO_PKG_VERSION"),
        "bits": 64,
        "debug": false,
        "maxBsonObjectSize": MAX_BSON_OBJECT_SIZE,
        "storageEngines": ["localmongo"],
        "javascriptEngine": "none",
        "sysInfo": "deprecated",
        "allocator": "system",
        "modules": [],
        "openssl": { "running": "disabled" },
        "buildEnvironment": { "target_os": std::env::consts::OS, "target_arch": std::env::consts::ARCH },
        "ok": 1.0,
    })
}

pub fn get_parameter(ctx: &Ctx) -> Result<Document> {
    let v = &ctx.state.config.server_version;
    let fcv: String = v.split('.').take(2).collect::<Vec<_>>().join(".");
    let all = matches!(ctx.cmd.get("getParameter"), Some(Bson::String(s)) if s == "*");
    let mut d = Document::new();
    if all || ctx.cmd.contains_key("featureCompatibilityVersion") {
        d.insert("featureCompatibilityVersion", doc! { "version": fcv });
    }
    if all || ctx.cmd.contains_key("authenticationMechanisms") {
        let mechs: Vec<Bson> = crate::auth::Mech::ALL.iter().map(|m| Bson::String(m.name().into())).collect();
        d.insert("authenticationMechanisms", mechs);
    }
    if all || ctx.cmd.contains_key("transactionLifetimeLimitSeconds") {
        d.insert("transactionLifetimeLimitSeconds", 60);
    }
    d.insert("ok", 1.0);
    Ok(d)
}

pub fn host_info(_ctx: &Ctx) -> Result<Document> {
    let cores = std::thread::available_parallelism().map(|n| n.get() as i32).unwrap_or(1);
    Ok(doc! {
        "system": {
            "currentTime": DateTime::now(),
            "hostname": "localhost",
            "cpuAddrSize": 64,
            "numCores": cores,
            "cpuArch": std::env::consts::ARCH,
        },
        "os": { "type": std::env::consts::OS, "name": std::env::consts::OS },
        "extra": {},
        "ok": 1.0,
    })
}

pub fn whatsmyuri(ctx: &Ctx) -> Result<Document> {
    Ok(doc! { "you": ctx.conn.peer.to_string(), "ok": 1.0 })
}

pub fn get_log(ctx: &Ctx) -> Result<Document> {
    match ctx.cmd.get("getLog") {
        Some(Bson::String(s)) if s == "*" => Ok(doc! { "names": ["global", "startupWarnings"], "ok": 1.0 }),
        _ => Ok(doc! { "totalLinesWritten": 0, "log": [], "ok": 1.0 }),
    }
}

pub fn get_cmd_line_opts(_ctx: &Ctx) -> Result<Document> {
    let argv: Vec<Bson> = std::env::args().map(Bson::String).collect();
    Ok(doc! { "argv": argv, "parsed": {}, "ok": 1.0 })
}

pub fn server_status(ctx: &Ctx) -> Result<Document> {
    let s = ctx.state;
    let uptime = s.started.elapsed();
    Ok(doc! {
        "host": format!("localhost:{}", s.port),
        "version": s.config.server_version.clone(),
        "process": "localmongo",
        "pid": std::process::id() as i64,
        "uptime": uptime.as_secs_f64(),
        "uptimeMillis": uptime.as_millis() as i64,
        "uptimeEstimate": uptime.as_secs() as i64,
        "localTime": DateTime::now(),
        "connections": {
            "current": s.open_connections.load(Ordering::Relaxed) as i32,
            "available": 1_000_000,
            "totalCreated": s.total_connections.load(Ordering::Relaxed) as i64,
        },
        "metrics": { "cursor": { "open": { "total": s.cursors.open_count() as i64 } } },
        "storageEngine": { "name": "localmongo", "persistent": s.engine.is_persistent() },
        "ok": 1.0,
    })
}

pub fn list_commands(_ctx: &Ctx) -> Result<Document> {
    let names = [
        "aggregate",
        "buildInfo",
        "abortTransaction",
        "collStats",
        "commitTransaction",
        "count",
        "create",
        "createIndexes",
        "createUser",
        "dbStats",
        "delete",
        "distinct",
        "drop",
        "dropDatabase",
        "dropIndexes",
        "dropUser",
        "endSessions",
        "explain",
        "find",
        "findAndModify",
        "getMore",
        "hello",
        "insert",
        "isMaster",
        "killCursors",
        "listCollections",
        "listDatabases",
        "listIndexes",
        "ping",
        "renameCollection",
        "serverStatus",
        "shutdown",
        "update",
        "updateUser",
        "usersInfo",
    ];
    let mut cmds = Document::new();
    for n in names {
        cmds.insert(n, doc! { "help": "", "adminOnly": false });
    }
    Ok(doc! { "commands": cmds, "ok": 1.0 })
}

pub fn start_session(_ctx: &Ctx) -> Result<Document> {
    let mut id: [u8; 16] = rand::random();
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    Ok(doc! {
        "id": { "id": Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: id.to_vec() } },
        "timeoutMinutes": 30,
        "ok": 1.0,
    })
}

/// `endSessions: [ { id: <uuid> }, ... ]`
pub fn end_sessions(ctx: &Ctx) -> Result<Document> {
    let ids: Vec<Vec<u8>> = match ctx.cmd.get("endSessions") {
        Some(Bson::Array(a)) => a
            .iter()
            .filter_map(|s| match s {
                Bson::Document(d) => match d.get("id") {
                    Some(Bson::Binary(b)) => Some(b.bytes.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect(),
        _ => vec![],
    };
    ctx.state.sessions.end(&ids);
    Ok(ok_reply())
}

pub fn no_auth(_ctx: &Ctx) -> Result<Document> {
    Err(MongoError::new(
        18,
        "The 'authenticate' command is not supported by LocalMongo; use SCRAM (the default of every driver).",
    ))
}

fn repl_set<'a>(ctx: &'a Ctx) -> Result<&'a str> {
    ctx.state
        .config
        .replica_set
        .as_deref()
        .ok_or_else(|| MongoError::new(76, "not running with --replSet (LocalMongo was started with --standalone)"))
}

pub fn repl_set_get_status(ctx: &Ctx) -> Result<Document> {
    let set = repl_set(ctx)?;
    let me = ctx.conn.local.to_string();
    let uptime = ctx.state.started.elapsed().as_secs() as i64;
    let now = DateTime::now();
    let op_time =
        doc! { "ts": bson::Timestamp { time: (now.timestamp_millis() / 1000) as u32, increment: 1 }, "t": 1_i64 };
    Ok(doc! {
        "set": set,
        "date": now,
        "myState": 1,
        "term": 1_i64,
        "syncSourceHost": "",
        "syncSourceId": -1,
        "heartbeatIntervalMillis": 2000_i64,
        "majorityVoteCount": 1,
        "writeMajorityCount": 1,
        "votingMembersCount": 1,
        "writableVotingMembersCount": 1,
        "optimes": { "lastCommittedOpTime": op_time.clone(), "appliedOpTime": op_time.clone(), "durableOpTime": op_time },
        "members": [{
            "_id": 0,
            "name": me,
            "health": 1.0,
            "state": 1,
            "stateStr": "PRIMARY",
            "uptime": uptime,
            "electionTime": bson::Timestamp { time: (now.timestamp_millis() / 1000) as u32, increment: 1 },
            "electionDate": now,
            "configVersion": 1,
            "configTerm": 1,
            "self": true,
            "lastHeartbeatMessage": "",
        }],
        "ok": 1.0,
    })
}

pub fn repl_set_get_config(ctx: &Ctx) -> Result<Document> {
    let set = repl_set(ctx)?;
    Ok(doc! {
        "config": {
            "_id": set,
            "version": 1,
            "term": 1_i64,
            "protocolVersion": 1_i64,
            "writeConcernMajorityJournalDefault": true,
            "members": [{
                "_id": 0,
                "host": ctx.conn.local.to_string(),
                "arbiterOnly": false,
                "buildIndexes": true,
                "hidden": false,
                "priority": 1.0,
                "tags": {},
                "secondaryDelaySecs": 0_i64,
                "votes": 1,
            }],
            "settings": { "chainingAllowed": true, "heartbeatIntervalMillis": 2000, "electionTimeoutMillis": 10000, "catchUpTimeoutMillis": -1 },
        },
        "ok": 1.0,
    })
}

pub fn current_op(_ctx: &Ctx) -> Result<Document> {
    Ok(doc! { "inprog": [], "ok": 1.0 })
}

pub fn roles_info(_ctx: &Ctx) -> Result<Document> {
    Ok(doc! { "roles": [], "ok": 1.0 })
}

pub fn shutdown(ctx: &Ctx) -> Result<Document> {
    if ctx.db != "admin" {
        return Err(MongoError::new(codes::UNAUTHORIZED, "shutdown may only be run against the admin database."));
    }
    tracing::info!("shutdown requested by connection {}", ctx.conn.id);
    ctx.state.shutdown.send_replace(true);
    Ok(ok_reply())
}
