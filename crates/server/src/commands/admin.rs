//! Catalog commands: create / drop / dropDatabase / listDatabases / listCollections /
//! renameCollection / collStats / dbStats / validate / collMod.

use bson::{Binary, Bson, Document, doc};
use localmongo_engine::query::Filter;
use localmongo_engine::{MongoError, Result, codes};

use super::{Ctx, ok};
use crate::cursor::cursor_reply;

pub fn create(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    if ctx.cmd.contains_key("viewOn") {
        return Err(MongoError::new(codes::COMMAND_NOT_SUPPORTED, "Views are not supported by LocalMongo yet"));
    }
    let mut options = Document::new();
    for (k, v) in ctx.cmd.iter().skip(1) {
        if !k.starts_with('$') && !matches!(k.as_str(), "lsid" | "writeConcern" | "comment" | "maxTimeMS" | "txnNumber")
        {
            options.insert(k.clone(), v.clone());
        }
    }
    ctx.engine().create_collection(ctx.db, &coll, options)?;
    Ok(ok())
}

pub fn drop(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    match ctx.engine().drop_collection(ctx.db, &coll)? {
        Some(n) => Ok(doc! { "nIndexesWas": n as i32, "ns": ctx.ns(&coll), "ok": 1.0 }),
        // MongoDB 7.0 treats dropping a missing collection as success.
        None => Ok(ok()),
    }
}

pub fn drop_database(ctx: &Ctx) -> Result<Document> {
    ctx.engine().drop_database(ctx.db)?;
    Ok(doc! { "dropped": ctx.db, "ok": 1.0 })
}

pub fn list_databases(ctx: &Ctx) -> Result<Document> {
    let filter = ctx.doc("filter")?.map(|f| Filter::parse(&f)).transpose()?;
    let name_only = ctx.bool("nameOnly", false);
    let mut total: i64 = 0;
    let mut dbs = Vec::new();
    for (name, size) in ctx.engine().list_databases() {
        let entry = if name_only {
            doc! { "name": name }
        } else {
            doc! { "name": name, "sizeOnDisk": size as i64, "empty": false }
        };
        if filter.as_ref().is_some_and(|f| !f.matches(&entry)) {
            continue;
        }
        total += size as i64;
        dbs.push(Bson::Document(entry));
    }
    let mut reply = doc! { "databases": dbs };
    if !name_only {
        reply.insert("totalSize", total);
        reply.insert("totalSizeMb", total / (1024 * 1024));
    }
    reply.insert("ok", 1.0);
    Ok(reply)
}

pub fn list_collections(ctx: &Ctx) -> Result<Document> {
    let filter = ctx.doc("filter")?.map(|f| Filter::parse(&f)).transpose()?;
    let name_only = ctx.bool("nameOnly", false);
    let batch_size = ctx.cursor_batch_size()?;
    let mut out = Vec::new();
    for info in ctx.engine().list_collections(ctx.db) {
        let entry = if name_only {
            doc! { "name": info.name, "type": "collection" }
        } else {
            doc! {
                "name": info.name,
                "type": "collection",
                "options": info.options,
                "info": {
                    "readOnly": false,
                    "uuid": Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: info.uuid.to_vec() },
                },
                "idIndex": { "v": 2, "key": { "_id": 1 }, "name": "_id_" },
            }
        };
        if filter.as_ref().is_some_and(|f| !f.matches(&entry)) {
            continue;
        }
        out.push(entry);
    }
    let ns = format!("{}.$cmd.listCollections", ctx.db);
    let (batch, id) = ctx.state.cursors.open(&ns, out, batch_size, false);
    Ok(cursor_reply(&ns, id, batch, true))
}

fn split_ns(ns: &str) -> Result<(&str, &str)> {
    ns.split_once('.')
        .filter(|(db, c)| !db.is_empty() && !c.is_empty())
        .ok_or_else(|| MongoError::new(codes::INVALID_NAMESPACE, format!("Invalid namespace specified '{ns}'")))
}

pub fn rename_collection(ctx: &Ctx) -> Result<Document> {
    let from = match ctx.cmd.get("renameCollection") {
        Some(Bson::String(s)) => s.clone(),
        _ => return Err(MongoError::type_mismatch("renameCollection must be a string namespace")),
    };
    let to = match ctx.cmd.get("to") {
        Some(Bson::String(s)) => s.clone(),
        _ => return Err(MongoError::type_mismatch("'to' must be a string namespace")),
    };
    let (fdb, fcoll) = split_ns(&from)?;
    let (tdb, tcoll) = split_ns(&to)?;
    ctx.engine().rename_collection(fdb, fcoll, tdb, tcoll, ctx.bool("dropTarget", false))?;
    Ok(ok())
}

pub fn coll_stats(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let s = ctx.engine().coll_stats(ctx.db, &coll).ok_or_else(|| {
        MongoError::new(codes::NAMESPACE_NOT_FOUND, format!("Collection [{}] not found.", ctx.ns(&coll)))
    })?;
    let mut sizes = Document::new();
    for n in &s.index_names {
        sizes.insert(n.clone(), 4096i64);
    }
    Ok(doc! {
        "ns": ctx.ns(&coll),
        "count": s.count as i64,
        "size": s.size as i64,
        "avgObjSize": s.size.checked_div(s.count).unwrap_or(0) as i64,
        "storageSize": s.size as i64,
        "nindexes": s.n_indexes as i32,
        "totalIndexSize": 4096 * s.n_indexes as i64,
        "indexSizes": sizes,
        "capped": false,
        "ok": 1.0,
    })
}

pub fn db_stats(ctx: &Ctx) -> Result<Document> {
    let names = ctx.engine().collection_names(ctx.db);
    let (mut objects, mut size, mut indexes) = (0i64, 0i64, 0i64);
    for n in &names {
        if let Some(s) = ctx.engine().coll_stats(ctx.db, n) {
            objects += s.count as i64;
            size += s.size as i64;
            indexes += s.n_indexes as i64;
        }
    }
    Ok(doc! {
        "db": ctx.db,
        "collections": names.len() as i32,
        "views": 0,
        "objects": objects,
        "avgObjSize": if objects > 0 { size as f64 / objects as f64 } else { 0.0 },
        "dataSize": size as f64,
        "storageSize": size as f64,
        "indexes": indexes,
        "indexSize": (indexes * 4096) as f64,
        "totalSize": (size + indexes * 4096) as f64,
        "scaleFactor": 1,
        "ok": 1.0,
    })
}

pub fn validate(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let s = ctx.engine().coll_stats(ctx.db, &coll).ok_or_else(|| {
        MongoError::new(
            codes::NAMESPACE_NOT_FOUND,
            format!("Collection '{}' does not exist to validate.", ctx.ns(&coll)),
        )
    })?;
    Ok(doc! {
        "ns": ctx.ns(&coll),
        "nrecords": s.count as i64,
        "nIndexes": s.n_indexes as i32,
        "valid": true,
        "warnings": [],
        "errors": [],
        "ok": 1.0,
    })
}

pub fn coll_mod(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    if ctx.engine().get(ctx.db, &coll).is_none() {
        return Err(MongoError::new(codes::NAMESPACE_NOT_FOUND, format!("ns does not exist: {}", ctx.ns(&coll))));
    }
    Ok(ok())
}
