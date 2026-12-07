//! find / getMore / killCursors / insert / update / delete / findAndModify / count / distinct /
//! aggregate / explain.

use bson::{Bson, Document, doc};
use localmongo_engine::bson_cmp::as_i64;
use localmongo_engine::engine::validate_coll_name;
use localmongo_engine::error::type_name;
use localmongo_engine::{
    DeleteStatement, FindAndModifyRequest, FindRequest, MongoError, Result, UpdateStatement, WriteResult, codes,
};

use super::Ctx;
use super::handshake::MAX_WRITE_BATCH_SIZE;
use crate::cursor::cursor_reply;

fn check_batch_size(n: usize) -> Result<()> {
    if n == 0 || n > MAX_WRITE_BATCH_SIZE as usize {
        return Err(MongoError::new(
            16,
            format!("Write batch sizes must be between 1 and {MAX_WRITE_BATCH_SIZE}. Got {n} operations."),
        ));
    }
    Ok(())
}

fn write_reply(res: WriteResult, with_modified: bool) -> Document {
    let mut d = doc! { "n": res.n as i32 };
    if with_modified {
        d.insert("nModified", res.n_modified as i32);
        if !res.upserted.is_empty() {
            let ups: Vec<Bson> =
                res.upserted.into_iter().map(|(i, id)| Bson::Document(doc! { "index": i as i32, "_id": id })).collect();
            d.insert("upserted", ups);
        }
    }
    if !res.errors.is_empty() {
        let errs: Vec<Bson> = res.errors.iter().map(|(i, e)| Bson::Document(e.to_write_error(*i))).collect();
        d.insert("writeErrors", errs);
    }
    d.insert("ok", 1.0);
    d
}

fn hint_of(d: &Document) -> Option<Bson> {
    d.get("hint").filter(|h| !matches!(h, Bson::Null)).cloned()
}

pub fn find(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    if ctx.bool("tailable", false) {
        return Err(MongoError::bad_value(
            "error processing query: tailable cursor requested on non capped collection",
        ));
    }
    let mut limit = ctx.i64("limit")?;
    let mut single_batch = ctx.bool("singleBatch", false);
    if let Some(l) = limit
        && l < 0
    {
        // Legacy negative limit: return a single batch.
        limit = Some(-l);
        single_batch = true;
    }
    let skip = ctx.i64("skip")?.unwrap_or(0);
    if skip < 0 {
        return Err(MongoError::bad_value("skip value must be non-negative"));
    }
    let batch_size = match ctx.i64("batchSize")? {
        Some(b) if b < 0 => return Err(MongoError::bad_value("batchSize value must be non-negative")),
        Some(b) => Some(b as usize),
        None => None,
    };
    let req = FindRequest {
        filter: ctx.doc("filter")?.unwrap_or_default(),
        sort: ctx.doc("sort")?,
        projection: ctx.doc("projection")?,
        skip: skip as u64,
        limit: limit.filter(|l| *l > 0).map(|l| l as u64),
        hint: hint_of(ctx.cmd),
    };
    let docs = ctx.engine().find(ctx.db, &coll, &req)?;
    let ns = ctx.ns(&coll);
    let (batch, id) = ctx.state.cursors.open(&ns, docs, batch_size, single_batch);
    Ok(cursor_reply(&ns, id, batch, true))
}

pub fn get_more(ctx: &Ctx) -> Result<Document> {
    let id = match ctx.cmd.get("getMore") {
        Some(v) => as_i64(v).ok_or_else(|| MongoError::type_mismatch("getMore cursor id must be a number"))?,
        None => unreachable!(),
    };
    let coll = match ctx.cmd.get("collection") {
        Some(Bson::String(s)) => s.clone(),
        _ => return Err(MongoError::type_mismatch("BSON field 'getMore.collection' is missing or not a string")),
    };
    let batch_size = ctx.i64("batchSize")?.map(|b| b.max(0) as usize);
    let ns = ctx.ns(&coll);
    let (batch, next) = ctx.state.cursors.get_more(id, &ns, batch_size)?;
    Ok(cursor_reply(&ns, next, batch, false))
}

pub fn kill_cursors(ctx: &Ctx) -> Result<Document> {
    let ids: Vec<i64> = match ctx.cmd.get("cursors") {
        Some(Bson::Array(a)) => a.iter().filter_map(as_i64).collect(),
        _ => {
            return Err(MongoError::failed_to_parse(
                "BSON field 'killCursors.cursors' is missing but a required field",
            ));
        }
    };
    let (killed, not_found) = ctx.state.cursors.kill(&ids);
    let arr = |v: Vec<i64>| Bson::Array(v.into_iter().map(Bson::Int64).collect());
    Ok(doc! {
        "cursorsKilled": arr(killed),
        "cursorsNotFound": arr(not_found),
        "cursorsAlive": [],
        "cursorsUnknown": [],
        "ok": 1.0,
    })
}

pub fn insert(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let docs = ctx.docs("documents")?;
    check_batch_size(docs.len())?;
    let ordered = ctx.bool("ordered", true);
    let res = ctx.engine().insert_many(ctx.db, &coll, docs, ordered)?;
    Ok(write_reply(res, false))
}

pub fn update(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let raw = ctx.docs("updates")?;
    check_batch_size(raw.len())?;
    let mut statements = Vec::with_capacity(raw.len());
    for u in raw {
        let q = match u.get("q") {
            Some(Bson::Document(q)) => q.clone(),
            _ => {
                return Err(MongoError::failed_to_parse(
                    "BSON field 'update.updates.q' is missing but a required field",
                ));
            }
        };
        let upd = u.get("u").cloned().ok_or_else(|| {
            MongoError::failed_to_parse("BSON field 'update.updates.u' is missing but a required field")
        })?;
        let array_filters = match u.get("arrayFilters") {
            Some(Bson::Array(a)) => a.iter().filter_map(|f| f.as_document().cloned()).collect(),
            _ => vec![],
        };
        statements.push(UpdateStatement {
            q,
            u: upd,
            multi: u.get("multi").is_some_and(localmongo_engine::expr::truthy),
            upsert: u.get("upsert").is_some_and(localmongo_engine::expr::truthy),
            array_filters,
            hint: hint_of(&u),
        });
    }
    let ordered = ctx.bool("ordered", true);
    let res = ctx.engine().update(ctx.db, &coll, statements, ordered)?;
    Ok(write_reply(res, true))
}

pub fn delete(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let raw = ctx.docs("deletes")?;
    check_batch_size(raw.len())?;
    let mut statements = Vec::with_capacity(raw.len());
    for d in raw {
        let q = match d.get("q") {
            Some(Bson::Document(q)) => q.clone(),
            _ => {
                return Err(MongoError::failed_to_parse(
                    "BSON field 'delete.deletes.q' is missing but a required field",
                ));
            }
        };
        let limit = d.get("limit").and_then(as_i64).ok_or_else(|| {
            MongoError::failed_to_parse("BSON field 'delete.deletes.limit' is missing but a required field")
        })?;
        if limit != 0 && limit != 1 {
            return Err(MongoError::failed_to_parse(format!(
                "The limit field in delete objects must be 0 or 1. Got {limit}"
            )));
        }
        statements.push(DeleteStatement { q, limit_one: limit == 1, hint: hint_of(&d) });
    }
    let ordered = ctx.bool("ordered", true);
    let res = ctx.engine().delete(ctx.db, &coll, statements, ordered)?;
    Ok(write_reply(res, false))
}

pub fn find_and_modify(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let update = match ctx.cmd.get("update") {
        None | Some(Bson::Null) => None,
        Some(u @ (Bson::Document(_) | Bson::Array(_))) => Some(u.clone()),
        Some(other) => {
            return Err(MongoError::failed_to_parse(format!(
                "Update argument must be either an object or an array, found {}",
                type_name(other)
            )));
        }
    };
    let req = FindAndModifyRequest {
        query: ctx.doc("query")?.unwrap_or_default(),
        sort: ctx.doc("sort")?,
        remove: ctx.bool("remove", false),
        update,
        new: ctx.bool("new", false),
        fields: ctx.doc("fields")?,
        upsert: ctx.bool("upsert", false),
        array_filters: match ctx.cmd.get("arrayFilters") {
            Some(Bson::Array(a)) => a.iter().filter_map(|f| f.as_document().cloned()).collect(),
            _ => vec![],
        },
    };
    let r = ctx.engine().find_and_modify(ctx.db, &coll, &req)?;
    let mut leo = doc! { "n": r.n as i32 };
    if !req.remove {
        leo.insert("updatedExisting", r.updated_existing);
    }
    if let Some(id) = r.upserted {
        leo.insert("upserted", id);
    }
    Ok(doc! {
        "lastErrorObject": leo,
        "value": r.value.map(Bson::Document).unwrap_or(Bson::Null),
        "ok": 1.0,
    })
}

pub fn count(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let query = ctx.doc("query")?.unwrap_or_default();
    let skip = ctx.i64("skip")?.unwrap_or(0).max(0) as u64;
    let limit = ctx.i64("limit")?.map(|l| l.unsigned_abs());
    let n = ctx.engine().count(ctx.db, &coll, &query, skip, limit)?;
    Ok(doc! { "n": n as i64, "ok": 1.0 })
}

pub fn distinct(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let key = match ctx.cmd.get("key") {
        Some(Bson::String(k)) => k.clone(),
        _ => return Err(MongoError::failed_to_parse("BSON field 'distinct.key' is missing but a required field")),
    };
    let query = ctx.doc("query")?.unwrap_or_default();
    let values = ctx.engine().distinct(ctx.db, &coll, &key, &query)?;
    Ok(doc! { "values": values, "ok": 1.0 })
}

pub fn aggregate(ctx: &Ctx) -> Result<Document> {
    let coll = match ctx.cmd.get("aggregate") {
        Some(Bson::String(s)) => Some(s.clone()),
        Some(v) if as_i64(v) == Some(1) => None,
        _ => return Err(MongoError::failed_to_parse("Invalid 'aggregate' argument: must be a collection name or 1")),
    };
    let pipeline = match ctx.cmd.get("pipeline") {
        Some(Bson::Array(p)) => p.clone(),
        _ => {
            return Err(MongoError::failed_to_parse("BSON field 'aggregate.pipeline' is missing but a required field"));
        }
    };
    if ctx.bool("explain", false) {
        return Ok(explain_reply(ctx, coll.as_deref().unwrap_or("$cmd.aggregate"), doc! { "pipeline": pipeline }));
    }
    if !matches!(ctx.cmd.get("cursor"), Some(Bson::Document(_))) {
        return Err(MongoError::failed_to_parse(
            "The 'cursor' option is required, except for aggregate with the explain argument",
        ));
    }
    if let Some(c) = &coll {
        validate_coll_name(ctx.db, c)?;
    }
    let batch_size = ctx.cursor_batch_size()?;
    let docs = ctx.engine().aggregate(ctx.db, coll.as_deref(), &pipeline)?;
    let ns = ctx.ns(coll.as_deref().unwrap_or("$cmd.aggregate"));
    let (batch, id) = ctx.state.cursors.open(&ns, docs, batch_size, false);
    Ok(cursor_reply(&ns, id, batch, true))
}

fn explain_reply(ctx: &Ctx, coll: &str, query: Document) -> Document {
    doc! {
        "explainVersion": "1",
        "queryPlanner": {
            "namespace": ctx.ns(coll),
            "parsedQuery": query,
            "winningPlan": { "stage": "COLLSCAN", "note": "LocalMongo uses an in-memory planner; explain output is simplified" },
            "rejectedPlans": [],
        },
        "serverInfo": { "host": "localhost", "port": ctx.state.port as i32, "version": ctx.state.config.server_version.clone() },
        "ok": 1.0,
    }
}

pub fn explain(ctx: &Ctx) -> Result<Document> {
    let Some(Bson::Document(inner)) = ctx.cmd.get("explain") else {
        return Err(MongoError::failed_to_parse("explain command requires a nested object"));
    };
    let Some((_, Bson::String(coll))) = inner.iter().next() else {
        return Err(MongoError::new(codes::INVALID_NAMESPACE, "explain: the inner command must name a collection"));
    };
    let query = inner.get_document("filter").or_else(|_| inner.get_document("query")).cloned().unwrap_or_default();
    Ok(explain_reply(ctx, coll, query))
}
