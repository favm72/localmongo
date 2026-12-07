//! createIndexes / listIndexes / dropIndexes.

use bson::{Document, doc};
use localmongo_engine::{MongoError, Result, codes};

use super::Ctx;
use crate::cursor::cursor_reply;

pub fn create_indexes(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let specs = ctx.docs("indexes")?;
    if let Some(t) = &ctx.txn
        && !t.is_new_collection(ctx.db, &coll)
    {
        return Err(MongoError::new(
            codes::OPERATION_NOT_SUPPORTED_IN_TRANSACTION,
            "Indexes can only be created in a transaction on a collection the transaction created itself.",
        ));
    }
    let r = ctx.engine().create_indexes(ctx.db, &coll, &specs)?;
    let mut reply = doc! {
        "numIndexesBefore": r.before as i32,
        "numIndexesAfter": r.after as i32,
        "createdCollectionAutomatically": r.created_collection,
    };
    if r.before == r.after {
        reply.insert("note", "all indexes already exist");
    }
    reply.insert("ok", 1.0);
    Ok(reply)
}

pub fn list_indexes(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let batch_size = ctx.cursor_batch_size()?;
    let specs = ctx.engine().list_indexes(ctx.db, &coll)?;
    let ns = ctx.ns(&coll);
    let (batch, id) = ctx.state.cursors.open(&ns, specs, batch_size, false);
    Ok(cursor_reply(&ns, id, batch, true))
}

pub fn drop_indexes(ctx: &Ctx) -> Result<Document> {
    let coll = ctx.coll()?;
    let index =
        ctx.cmd.get("index").cloned().ok_or_else(|| {
            MongoError::failed_to_parse("BSON field 'dropIndexes.index' is missing but a required field")
        })?;
    let before = ctx.engine().drop_indexes(ctx.db, &coll, &index)?;
    Ok(doc! { "nIndexesWas": before as i32, "ok": 1.0 })
}
