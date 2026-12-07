//! Command dispatch. Each command receives the parsed command document and returns a reply.

mod admin;
mod crud;
mod handshake;
mod indexes;
mod users;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use bson::{Bson, Document};
use localmongo_engine::bson_cmp::as_i64;
use localmongo_engine::error::type_name;
use localmongo_engine::{Engine, MongoError, Result, Transaction, codes};

use crate::State;
use crate::conn::ConnInfo;
use crate::sessions::TxnFields;

pub(crate) struct Ctx<'a> {
    pub state: &'a State,
    pub db: &'a str,
    pub cmd: &'a Document,
    pub conn: &'a ConnInfo,
    /// The multi-document transaction the command runs in, if any.
    pub txn: Option<Arc<Transaction>>,
}

impl Ctx<'_> {
    /// The engine commands run on: the transaction's private engine, or the real one.
    pub fn engine(&self) -> &Engine {
        match &self.txn {
            Some(t) => t.engine(),
            None => &self.state.engine,
        }
    }
}

type Handler = fn(&Ctx) -> Result<Document>;

fn handler(name: &str) -> Option<Handler> {
    Some(match name {
        // handshake & diagnostics
        "hello" | "isMaster" | "ismaster" => handshake::hello,
        "ping" => handshake::ping,
        "buildInfo" | "buildinfo" => handshake::build_info,
        "getParameter" => handshake::get_parameter,
        "hostInfo" => handshake::host_info,
        "whatsmyuri" => handshake::whatsmyuri,
        "connectionStatus" => users::connection_status,
        "getLog" => handshake::get_log,
        "getCmdLineOpts" => handshake::get_cmd_line_opts,
        "serverStatus" => handshake::server_status,
        "listCommands" => handshake::list_commands,
        "endSessions" => handshake::end_sessions,
        "killSessions" | "refreshSessions" | "killAllSessions" | "killAllSessionsByPattern" => handshake::ok,
        "startSession" => handshake::start_session,
        "saslStart" => users::sasl_start,
        "saslContinue" => users::sasl_continue,
        "authenticate" => handshake::no_auth,
        "createUser" => users::create_user,
        "updateUser" => users::update_user,
        "dropUser" => users::drop_user,
        "replSetGetStatus" => handshake::repl_set_get_status,
        "replSetGetConfig" => handshake::repl_set_get_config,
        "currentOp" => handshake::current_op,
        "killOp" | "fsync" | "setFeatureCompatibilityVersion" | "compact" | "logRotate" => handshake::ok,
        "usersInfo" => users::users_info,
        "rolesInfo" => handshake::roles_info,
        "shutdown" => handshake::shutdown,
        // CRUD
        "find" => crud::find,
        "getMore" => crud::get_more,
        "killCursors" => crud::kill_cursors,
        "insert" => crud::insert,
        "update" => crud::update,
        "delete" => crud::delete,
        "findAndModify" | "findandmodify" => crud::find_and_modify,
        "count" => crud::count,
        "distinct" => crud::distinct,
        "aggregate" => crud::aggregate,
        "explain" => crud::explain,
        // catalog
        "create" => admin::create,
        "drop" => admin::drop,
        "dropDatabase" => admin::drop_database,
        "listDatabases" => admin::list_databases,
        "listCollections" => admin::list_collections,
        "renameCollection" => admin::rename_collection,
        "collStats" => admin::coll_stats,
        "dbStats" => admin::db_stats,
        "validate" => admin::validate,
        "collMod" => admin::coll_mod,
        // indexes
        "createIndexes" => indexes::create_indexes,
        "listIndexes" => indexes::list_indexes,
        "dropIndexes" | "deleteIndexes" => indexes::drop_indexes,
        _ => return None,
    })
}

/// The commands MongoDB allows inside a multi-document transaction (plus `create`/`createIndexes`
/// for collections the transaction creates itself).
fn allowed_in_transaction(name: &str) -> bool {
    matches!(
        name,
        "find"
            | "getMore"
            | "killCursors"
            | "insert"
            | "update"
            | "delete"
            | "findAndModify"
            | "findandmodify"
            | "aggregate"
            | "distinct"
            | "count"
            | "create"
            | "createIndexes"
            | "ping"
    )
}

fn is_write(name: &str) -> bool {
    matches!(
        name,
        "insert" | "update" | "delete" | "findAndModify" | "findandmodify" | "aggregate" | "create" | "createIndexes"
    )
}

/// A reply that means the command failed (an error, or write errors inside an `ok: 1` reply).
fn failed(reply: &Document) -> bool {
    let ok = match reply.get("ok") {
        Some(Bson::Double(f)) => *f == 1.0,
        Some(Bson::Int32(i)) => *i == 1,
        Some(Bson::Int64(i)) => *i == 1,
        _ => false,
    };
    !ok || matches!(reply.get("writeErrors"), Some(Bson::Array(a)) if !a.is_empty())
}

/// Runs one command and always returns a reply document (errors become `ok: 0` replies).
pub(crate) fn run(state: &State, db: &str, cmd: Document, conn: &ConnInfo) -> Document {
    let Some(name) = cmd.keys().next().cloned() else {
        return MongoError::failed_to_parse("Empty command").to_document();
    };
    tracing::trace!(conn = conn.id, db, command = %name, "command");
    let fields = match TxnFields::parse(&cmd) {
        Ok(f) => f,
        Err(e) => return e.to_document(),
    };
    match (name.as_str(), &fields) {
        ("commitTransaction", Some(f)) => return finish(state.sessions.commit(f)),
        ("abortTransaction", Some(f)) => return finish(state.sessions.abort(f)),
        // Without `autocommit: false` there is no transaction to finish: nothing was started.
        ("commitTransaction" | "abortTransaction", None) => {
            return MongoError::new(
                codes::NO_SUCH_TRANSACTION,
                "Given transaction number does not match any in-progress transactions.",
            )
            .with_label("TransientTransactionError")
            .to_document();
        }
        _ => {}
    }
    let Some(h) = handler(&name) else {
        return MongoError::new(codes::COMMAND_NOT_FOUND, format!("no such command: '{name}'")).to_document();
    };
    let txn = match &fields {
        None => None,
        Some(f) => match state.sessions.join(&state.engine, f) {
            Ok(t) => Some(t),
            Err(e) => return e.to_document(),
        },
    };
    if txn.is_some() && !allowed_in_transaction(&name) {
        if let Some(f) = &fields {
            state.sessions.fail(f);
        }
        return MongoError::new(
            codes::OPERATION_NOT_SUPPORTED_IN_TRANSACTION,
            format!("Cannot run '{name}' in a multi-document transaction."),
        )
        .to_document();
    }
    let ctx = Ctx { state, db, cmd: &cmd, conn, txn };
    let reply = match catch_unwind(AssertUnwindSafe(|| h(&ctx))) {
        Ok(Ok(reply)) => reply,
        Ok(Err(e)) => {
            tracing::debug!(command = %name, "command failed: {e}");
            e.to_document()
        }
        Err(panic) => {
            let msg = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "unknown panic".into());
            tracing::error!(command = %name, "command panicked: {msg}");
            MongoError::internal(format!("internal error while running {name}: {msg}")).to_document()
        }
    };
    let (Some(f), Some(tx)) = (&fields, &ctx.txn) else { return reply };
    // Inside a transaction any error aborts it, and writes are checked for conflicts right away.
    if failed(&reply) {
        state.sessions.fail(f);
        return reply;
    }
    if is_write(&name)
        && let Err(e) = tx.check_conflicts()
    {
        state.sessions.fail(f);
        return e.to_document();
    }
    reply
}

fn finish(r: Result<()>) -> Document {
    match r {
        Ok(()) => ok(),
        Err(e) => e.to_document(),
    }
}

// ---------------------------------------------------------------------------------------------
// Argument helpers
// ---------------------------------------------------------------------------------------------

impl Ctx<'_> {
    /// The collection named by the command's first field, e.g. `{find: "users"}`.
    pub fn coll(&self) -> Result<String> {
        let (name, v) = self.cmd.iter().next().unwrap();
        match v {
            Bson::String(s) if !s.is_empty() => Ok(s.clone()),
            other => Err(MongoError::new(
                codes::INVALID_NAMESPACE,
                format!("collection name has invalid type {} for command {name}", type_name(other)),
            )),
        }
    }

    pub fn ns(&self, coll: &str) -> String {
        format!("{}.{coll}", self.db)
    }

    pub fn doc(&self, key: &str) -> Result<Option<Document>> {
        match self.cmd.get(key) {
            None | Some(Bson::Null) => Ok(None),
            Some(Bson::Document(d)) => Ok(Some(d.clone())),
            Some(other) => Err(MongoError::type_mismatch(format!(
                "BSON field '{key}' is the wrong type '{}', expected type 'object'",
                type_name(other)
            ))),
        }
    }

    pub fn bool(&self, key: &str, default: bool) -> bool {
        match self.cmd.get(key) {
            None | Some(Bson::Null) => default,
            Some(v) => localmongo_engine::expr::truthy(v),
        }
    }

    pub fn i64(&self, key: &str) -> Result<Option<i64>> {
        match self.cmd.get(key) {
            None | Some(Bson::Null) => Ok(None),
            Some(v) => as_i64(v).map(Some).ok_or_else(|| {
                MongoError::type_mismatch(format!(
                    "BSON field '{key}' is the wrong type '{}', expected a number",
                    type_name(v)
                ))
            }),
        }
    }

    pub fn docs(&self, key: &str) -> Result<Vec<Document>> {
        match self.cmd.get(key) {
            Some(Bson::Array(a)) => a
                .iter()
                .map(|v| match v {
                    Bson::Document(d) => Ok(d.clone()),
                    other => Err(MongoError::type_mismatch(format!(
                        "BSON field '{key}' must contain objects, found '{}'",
                        type_name(other)
                    ))),
                })
                .collect(),
            None => Err(MongoError::failed_to_parse(format!("BSON field '{key}' is missing but a required field"))),
            Some(other) => Err(MongoError::type_mismatch(format!(
                "BSON field '{key}' is the wrong type '{}', expected type 'array'",
                type_name(other)
            ))),
        }
    }

    /// `cursor: { batchSize }` for aggregate / listCollections / listIndexes.
    pub fn cursor_batch_size(&self) -> Result<Option<usize>> {
        match self.cmd.get("cursor") {
            Some(Bson::Document(c)) => match c.get("batchSize") {
                None => Ok(None),
                Some(v) => match as_i64(v) {
                    Some(n) if n >= 0 => Ok(Some(n as usize)),
                    _ => Err(MongoError::bad_value("cursor.batchSize must not be negative")),
                },
            },
            _ => Ok(None),
        }
    }
}

pub(crate) fn ok() -> Document {
    bson::doc! { "ok": 1.0 }
}
