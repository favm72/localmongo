//! Server-side cursors. Query results are materialized and handed out in batches.

use bson::{Bson, Document, doc};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use localmongo_engine::{MongoError, Result, codes};

/// Default size of the first batch, as in MongoDB.
pub const DEFAULT_FIRST_BATCH: usize = 101;
/// A batch stops growing once it reaches this many bytes (MongoDB uses 16 MiB).
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024 - 16 * 1024;

struct Cursor {
    ns: String,
    docs: VecDeque<Document>,
    last_used: Instant,
}

#[derive(Default)]
pub struct Cursors {
    inner: Mutex<HashMap<i64, Cursor>>,
}

fn take_batch(docs: &mut VecDeque<Document>, max_docs: usize) -> Vec<Document> {
    let mut out = Vec::new();
    let mut bytes = 0usize;
    while out.len() < max_docs {
        let Some(front) = docs.front() else { break };
        let size = front.to_vec().map(|v| v.len()).unwrap_or(0);
        if !out.is_empty() && bytes + size > MAX_BATCH_BYTES {
            break;
        }
        bytes += size;
        out.push(docs.pop_front().unwrap());
    }
    out
}

fn new_cursor_id() -> i64 {
    loop {
        let id = (rand::random::<u64>() >> 2) as i64;
        if id != 0 {
            return id;
        }
    }
}

impl Cursors {
    /// Returns the first batch and the cursor id (0 when everything fit in the first batch).
    pub fn open(
        &self,
        ns: &str,
        docs: Vec<Document>,
        batch_size: Option<usize>,
        single_batch: bool,
    ) -> (Vec<Document>, i64) {
        let mut docs: VecDeque<Document> = docs.into();
        let first = take_batch(&mut docs, batch_size.unwrap_or(DEFAULT_FIRST_BATCH));
        if docs.is_empty() || single_batch {
            return (first, 0);
        }
        let id = new_cursor_id();
        self.inner.lock().insert(id, Cursor { ns: ns.to_string(), docs, last_used: Instant::now() });
        (first, id)
    }

    pub fn get_more(&self, id: i64, ns: &str, batch_size: Option<usize>) -> Result<(Vec<Document>, i64)> {
        let mut map = self.inner.lock();
        let Some(cursor) = map.get_mut(&id) else {
            return Err(MongoError::new(codes::CURSOR_NOT_FOUND, format!("cursor id {id} not found")));
        };
        if cursor.ns != ns {
            return Err(MongoError::new(
                codes::UNAUTHORIZED,
                format!(
                    "Requested getMore on namespace '{ns}', but cursor belongs to a different namespace {}",
                    cursor.ns
                ),
            ));
        }
        cursor.last_used = Instant::now();
        let batch = take_batch(&mut cursor.docs, batch_size.filter(|b| *b > 0).unwrap_or(usize::MAX));
        if cursor.docs.is_empty() {
            map.remove(&id);
            return Ok((batch, 0));
        }
        Ok((batch, id))
    }

    pub fn kill(&self, ids: &[i64]) -> (Vec<i64>, Vec<i64>) {
        let mut map = self.inner.lock();
        let (mut killed, mut not_found) = (vec![], vec![]);
        for id in ids {
            if map.remove(id).is_some() {
                killed.push(*id);
            } else {
                not_found.push(*id);
            }
        }
        (killed, not_found)
    }

    /// Removes cursors idle for longer than `idle`.
    pub fn reap(&self, idle: Duration) {
        self.inner.lock().retain(|_, c| c.last_used.elapsed() < idle);
    }

    pub fn open_count(&self) -> usize {
        self.inner.lock().len()
    }
}

/// `{ cursor: { firstBatch|nextBatch, id, ns }, ok: 1 }`
pub fn cursor_reply(ns: &str, id: i64, batch: Vec<Document>, first: bool) -> Document {
    let key = if first { "firstBatch" } else { "nextBatch" };
    let batch: Vec<Bson> = batch.into_iter().map(Bson::Document).collect();
    let mut cursor = Document::new();
    cursor.insert(key, batch);
    cursor.insert("id", Bson::Int64(id));
    cursor.insert("ns", ns);
    doc! { "cursor": cursor, "ok": 1.0 }
}
