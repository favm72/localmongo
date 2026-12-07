//! Multi-document transactions.
//!
//! A transaction runs on a private *shadow* [`Engine`]. The first time it touches a collection,
//! the shadow copies it from the real engine (a snapshot of that collection), and every command
//! of the transaction then runs unchanged against the shadow: it sees its own writes, and nobody
//! else sees them. The shadow records the first-seen state of each record it changes.
//!
//! On commit the net changes are compared with the real engine: if another writer changed a record
//! this transaction also changed, the commit fails with `WriteConflict` (first committer wins,
//! like MongoDB), otherwise all changes are applied to the real collections and persisted in one
//! atomic storage write. Aborting just drops the shadow.
//!
//! Limits: the snapshot of a collection is taken when the transaction first uses it, not when the
//! transaction starts, and copying a collection costs time and memory proportional to its size.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use bson::Document;
use parking_lot::RwLock;

use crate::collection::WriteBatch;
use crate::engine::Engine;
use crate::error::{MongoError, Result, codes};
use crate::storage::{CollectionMeta, MemoryStorage};

pub struct Transaction {
    shadow: Engine,
    parent: Arc<Engine>,
    pub started: Instant,
}

/// What one collection needs at commit.
struct Plan {
    meta: CollectionMeta,
    is_new: bool,
    changes: Vec<(u64, Option<Document>, Option<Document>)>,
}

pub fn write_conflict() -> MongoError {
    MongoError::new(
        codes::WRITE_CONFLICT,
        "Caused by :: Write conflict during plan execution and yielding is disabled. :: Please retry your operation or multi-document transaction.",
    )
    .with_label("TransientTransactionError")
}

impl Engine {
    /// Starts a transaction on this engine.
    pub fn begin_transaction(self: &Arc<Engine>) -> Transaction {
        Transaction {
            shadow: Engine {
                collections: RwLock::new(BTreeMap::new()),
                storage: Box::new(MemoryStorage),
                parent: Some(self.clone()),
            },
            parent: self.clone(),
            started: Instant::now(),
        }
    }
}

impl Transaction {
    /// The engine the transaction's commands run on.
    pub fn engine(&self) -> &Engine {
        &self.shadow
    }

    /// Whether `db.coll` does not exist outside the transaction yet.
    pub fn is_new_collection(&self, db: &str, coll: &str) -> bool {
        self.parent.get(db, coll).is_none()
    }

    fn plans(&self) -> Vec<Plan> {
        let colls: Vec<_> = self.shadow.collections.read().values().cloned().collect();
        colls
            .into_iter()
            .filter_map(|c| {
                let c = c.read();
                let is_new = self.parent.get(&c.meta.db, &c.meta.name).is_none();
                let changes = c.tracked_changes();
                (is_new || !changes.is_empty()).then(|| Plan { meta: c.meta.clone(), is_new, changes })
            })
            .collect()
    }

    /// Fails with `WriteConflict` when a record this transaction changed was changed by someone else.
    pub fn check_conflicts(&self) -> Result<()> {
        for p in self.plans() {
            if p.is_new {
                if p.changes.iter().any(|(_, base, _)| base.is_some()) {
                    return Err(write_conflict());
                }
                continue;
            }
            let Some(real) = self.parent.get(&p.meta.db, &p.meta.name) else { return Err(write_conflict()) };
            let real = real.read();
            for (rid, base, _) in &p.changes {
                if base.is_some() && real.get(*rid) != base.as_ref() {
                    return Err(write_conflict());
                }
            }
        }
        Ok(())
    }

    /// Applies the transaction to the real engine, atomically.
    pub fn commit(&self) -> Result<()> {
        let plans = self.plans();
        if plans.is_empty() {
            return Ok(());
        }
        // Collections created by the transaction come first (with their indexes), so that the
        // inserts below are checked against the unique indexes too.
        for p in plans.iter().filter(|p| p.is_new) {
            match self.parent.create_collection(&p.meta.db, &p.meta.name, p.meta.options.clone()) {
                Ok(()) => {}
                Err(e) if e.code == codes::NAMESPACE_EXISTS => {}
                Err(e) => return Err(e),
            }
            let specs: Vec<Document> =
                p.meta.indexes.iter().filter(|i| i.get_str("name").ok() != Some("_id_")).cloned().collect();
            if !specs.is_empty() {
                self.parent.create_indexes(&p.meta.db, &p.meta.name, &specs)?;
            }
        }
        // `plans` follows the namespace order of the map, so locks are always taken in the same order.
        let handles = plans
            .iter()
            .map(|p| self.parent.get(&p.meta.db, &p.meta.name).ok_or_else(write_conflict))
            .collect::<Result<Vec<_>>>()?;
        let mut guards: Vec<_> = handles.iter().map(|h| h.write()).collect();

        for (p, g) in plans.iter().zip(&guards) {
            for (rid, base, _) in &p.changes {
                if base.is_some() && g.get(*rid) != base.as_ref() {
                    return Err(write_conflict());
                }
            }
        }

        let mut batches: Vec<WriteBatch> = Vec::with_capacity(plans.len());
        let mut failed = None;
        'apply: for (p, g) in plans.iter().zip(guards.iter_mut()) {
            let mut batch = WriteBatch::default();
            for (rid, base, now) in &p.changes {
                let r = match (base, now) {
                    (None, Some(d)) => g.insert(d.clone(), &mut batch).map(|_| ()),
                    (Some(_), Some(d)) => g.replace(*rid, d.clone(), &mut batch),
                    (Some(_), None) => g.delete(*rid, &mut batch).map(|_| ()),
                    (None, None) => Ok(()),
                };
                if let Err(e) = r {
                    // A unique key taken by a concurrent commit: retrying the transaction decides.
                    failed =
                        Some(MongoError { code: codes::WRITE_CONFLICT, ..e }.with_label("TransientTransactionError"));
                    batches.push(batch);
                    break 'apply;
                }
            }
            batches.push(batch);
        }
        if failed.is_none() {
            let writes: Vec<_> = guards
                .iter()
                .zip(&batches)
                .map(|(g, b)| (&g.meta, b.changes.iter().map(|(r, d)| (*r, d.as_ref())).collect()))
                .collect();
            failed = self.parent.storage.write_many(&writes).err();
        }
        if let Some(e) = failed {
            for (g, b) in guards.iter_mut().zip(batches).rev() {
                g.rollback(b);
            }
            return Err(e);
        }
        Ok(())
    }
}
