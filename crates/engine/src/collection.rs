//! A collection: its documents (by record id), its indexes, and an undo log for atomic batches.

use bson::{Bson, Document, oid::ObjectId};
use std::collections::{BTreeMap, BTreeSet};

use crate::error::{MongoError, Result, codes};
use crate::index::{Index, IndexKey, IndexSpec, RecordId};
use crate::query::Filter;
use crate::storage::CollectionMeta;
use crate::update::ensure_id_first;

pub const MAX_BSON_SIZE: usize = 16 * 1024 * 1024;

/// Changes made by one command, used to persist them and to roll back on failure.
#[derive(Default)]
pub struct WriteBatch {
    /// Final state per record (`None` = deleted).
    pub changes: BTreeMap<RecordId, Option<Document>>,
    /// Previous state per change, in order.
    undo: Vec<(RecordId, Option<Document>)>,
}

impl WriteBatch {
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    fn record(&mut self, rid: RecordId, old: Option<Document>, new: Option<Document>) {
        self.undo.push((rid, old));
        self.changes.insert(rid, new);
    }
}

#[derive(Clone)]
pub struct Collection {
    pub meta: CollectionMeta,
    docs: BTreeMap<RecordId, Document>,
    indexes: Vec<Index>,
    next_rid: RecordId,
    /// Only set on a transaction's private copy: the first-seen state of every record the
    /// transaction touched (`None` = it did not exist), used to find conflicts and the net changes.
    tracking: Option<BTreeMap<RecordId, Option<Document>>>,
}

impl Collection {
    pub fn new(mut meta: CollectionMeta) -> Result<Collection> {
        let mut indexes = vec![Index::new(IndexSpec::id_index())?];
        for d in &meta.indexes {
            let spec = IndexSpec::from_document(d)?;
            if spec.name != "_id_" {
                indexes.push(Index::new(spec)?);
            }
        }
        meta.indexes = indexes.iter().map(|i| i.spec.to_document()).collect();
        Ok(Collection { meta, docs: BTreeMap::new(), indexes, next_rid: 1, tracking: None })
    }

    /// Starts recording which records change (for a transaction's private copy).
    pub fn enable_tracking(&mut self) {
        self.tracking = Some(BTreeMap::new());
    }

    fn track(&mut self, rid: RecordId, old: Option<&Document>) {
        if let Some(t) = &mut self.tracking {
            t.entry(rid).or_insert_with(|| old.cloned());
        }
    }

    /// Net changes since tracking started: `(record, state when first touched, state now)`.
    pub fn tracked_changes(&self) -> Vec<(RecordId, Option<Document>, Option<Document>)> {
        let Some(t) = &self.tracking else { return vec![] };
        t.iter()
            .filter_map(|(rid, base)| {
                let now = self.docs.get(rid).cloned();
                (*base != now).then(|| (*rid, base.clone(), now))
            })
            .collect()
    }

    pub fn ns(&self) -> String {
        self.meta.ns()
    }

    pub fn len(&self) -> usize {
        self.docs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    pub fn get(&self, rid: RecordId) -> Option<&Document> {
        self.docs.get(&rid)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&RecordId, &Document)> {
        self.docs.iter()
    }

    pub fn indexes(&self) -> &[Index] {
        &self.indexes
    }

    /// Approximate data size in bytes.
    pub fn data_size(&self) -> u64 {
        self.docs.values().map(|d| d.to_vec().map(|v| v.len() as u64).unwrap_or(0)).sum()
    }

    fn keys_for_all(&self, doc: &Document) -> Result<Vec<Vec<IndexKey>>> {
        self.indexes.iter().map(|i| i.keys_for(doc)).collect()
    }

    /// Adds a stored record at startup.
    pub fn load_record(&mut self, rid: RecordId, doc: Document) -> Result<()> {
        let keys = self.keys_for_all(&doc)?;
        for (idx, k) in self.indexes.iter_mut().zip(keys) {
            idx.insert(k, rid);
        }
        self.docs.insert(rid, doc);
        self.next_rid = self.next_rid.max(rid + 1);
        Ok(())
    }

    /// Validates a new document and puts `_id` first, generating one if needed.
    pub fn prepare_insert(doc: Document) -> Result<Document> {
        let doc = if doc.contains_key("_id") {
            ensure_id_first(doc)
        } else {
            let mut d = Document::new();
            d.insert("_id", ObjectId::new());
            d.extend(doc);
            d
        };
        match doc.get("_id") {
            Some(Bson::Array(_)) => return Err(MongoError::bad_value("The '_id' value cannot be of type array")),
            Some(Bson::RegularExpression(_)) => return Err(MongoError::bad_value("can't use a regex for _id")),
            Some(Bson::Undefined) => return Err(MongoError::bad_value("can't use a undefined for _id")),
            _ => {}
        }
        check_size(&doc)?;
        Ok(doc)
    }

    pub fn insert(&mut self, doc: Document, batch: &mut WriteBatch) -> Result<RecordId> {
        let doc = Self::prepare_insert(doc)?;
        let rid = self.next_rid;
        let keys = self.keys_for_all(&doc)?;
        let ns = self.ns();
        for (idx, k) in self.indexes.iter().zip(keys.iter()) {
            idx.check_unique(&ns, k, rid)?;
        }
        for (idx, k) in self.indexes.iter_mut().zip(keys) {
            idx.insert(k, rid);
        }
        self.next_rid += 1;
        self.track(rid, None);
        batch.record(rid, None, Some(doc.clone()));
        self.docs.insert(rid, doc);
        Ok(rid)
    }

    pub fn replace(&mut self, rid: RecordId, new_doc: Document, batch: &mut WriteBatch) -> Result<()> {
        check_size(&new_doc)?;
        let old = self.docs.get(&rid).cloned().ok_or_else(|| MongoError::internal("record vanished"))?;
        let old_keys = self.keys_for_all(&old)?;
        let new_keys = self.keys_for_all(&new_doc)?;
        let ns = self.ns();
        for (idx, k) in self.indexes.iter().zip(new_keys.iter()) {
            idx.check_unique(&ns, k, rid)?;
        }
        for ((idx, ok), nk) in self.indexes.iter_mut().zip(old_keys).zip(new_keys) {
            idx.remove(ok, rid);
            idx.insert(nk, rid);
        }
        self.track(rid, Some(&old));
        batch.record(rid, Some(old), Some(new_doc.clone()));
        self.docs.insert(rid, new_doc);
        Ok(())
    }

    pub fn delete(&mut self, rid: RecordId, batch: &mut WriteBatch) -> Result<Document> {
        let old = self.docs.remove(&rid).ok_or_else(|| MongoError::internal("record vanished"))?;
        let keys = self.keys_for_all(&old)?;
        for (idx, k) in self.indexes.iter_mut().zip(keys) {
            idx.remove(k, rid);
        }
        self.track(rid, Some(&old));
        batch.record(rid, Some(old.clone()), None);
        Ok(old)
    }

    /// Restores the state before `batch` (used when persisting fails).
    pub fn rollback(&mut self, batch: WriteBatch) {
        for (rid, old) in batch.undo.into_iter().rev() {
            if let Some(cur) = self.docs.remove(&rid)
                && let Ok(keys) = self.keys_for_all(&cur)
            {
                for (idx, k) in self.indexes.iter_mut().zip(keys) {
                    idx.remove(k, rid);
                }
            }
            if let Some(doc) = old {
                if let Ok(keys) = self.keys_for_all(&doc) {
                    for (idx, k) in self.indexes.iter_mut().zip(keys) {
                        idx.insert(k, rid);
                    }
                }
                self.docs.insert(rid, doc);
            }
        }
    }

    /// Record ids matching `filter`, in natural (insertion) order. Uses an index when one
    /// covers an equality, `$in` or range predicate on its first field; otherwise scans.
    pub fn find_rids(&self, filter: &Filter, limit: Option<usize>) -> Vec<RecordId> {
        let mut best: Option<BTreeSet<RecordId>> = None;
        for (path, pred) in filter.top_level_preds() {
            for idx in &self.indexes {
                if idx.spec.fields().first() != Some(&path) {
                    continue;
                }
                if let Some(c) = idx.candidates(pred)
                    && best.as_ref().is_none_or(|b| c.len() < b.len())
                {
                    best = Some(c);
                }
            }
        }
        let limit = limit.unwrap_or(usize::MAX);
        let mut out = Vec::new();
        match best {
            Some(cands) => {
                for rid in cands {
                    if out.len() >= limit {
                        break;
                    }
                    if let Some(d) = self.docs.get(&rid)
                        && filter.matches(d)
                    {
                        out.push(rid);
                    }
                }
            }
            None => {
                for (rid, d) in &self.docs {
                    if out.len() >= limit {
                        break;
                    }
                    if filter.matches(d) {
                        out.push(*rid);
                    }
                }
            }
        }
        out
    }

    pub fn find_index(&self, name: &str) -> Option<&Index> {
        self.indexes.iter().find(|i| i.spec.name == name)
    }

    pub fn find_index_by_key(&self, key: &Document) -> Option<&Index> {
        self.indexes.iter().find(|i| &i.spec.key == key)
    }

    /// Builds a new index. Returns false if an identical index already exists.
    pub fn create_index(&mut self, spec: IndexSpec) -> Result<bool> {
        if let Some(existing) = self.find_index(&spec.name) {
            if existing.spec.equivalent(&spec) {
                return Ok(false);
            }
            return Err(MongoError::new(
                codes::INDEX_KEY_SPECS_CONFLICT,
                format!(
                    "An existing index has the same name as the requested index. When index names are not specified, they are auto generated and can cause conflicts. Please refer to our documentation. Requested index: {}, existing index: {}",
                    spec.to_document(),
                    existing.spec.to_document()
                ),
            ));
        }
        if let Some(existing) =
            self.indexes.iter().find(|i| i.spec.key == spec.key && i.spec.partial_filter == spec.partial_filter)
        {
            if existing.spec.equivalent(&spec) {
                return Err(MongoError::new(
                    codes::INDEX_OPTIONS_CONFLICT,
                    format!("Index already exists with a different name: {}", existing.spec.name),
                ));
            }
            return Err(MongoError::new(
                codes::INDEX_OPTIONS_CONFLICT,
                format!(
                    "An equivalent index already exists with the same name but different options. Requested index: {}, existing index: {}",
                    spec.to_document(),
                    existing.spec.to_document()
                ),
            ));
        }
        let mut index = Index::new(spec)?;
        let ns = self.ns();
        for (rid, d) in &self.docs {
            let keys = index.keys_for(d)?;
            index.check_unique(&ns, &keys, *rid)?;
            index.insert(keys, *rid);
        }
        self.indexes.push(index);
        self.meta.indexes = self.indexes.iter().map(|i| i.spec.to_document()).collect();
        Ok(true)
    }

    pub fn drop_index(&mut self, name: &str) -> Result<()> {
        if name == "_id_" {
            return Err(MongoError::new(codes::INVALID_OPTIONS, "cannot drop _id index"));
        }
        let pos =
            self.indexes.iter().position(|i| i.spec.name == name).ok_or_else(|| {
                MongoError::new(codes::INDEX_NOT_FOUND, format!("index not found with name [{name}]"))
            })?;
        self.indexes.remove(pos);
        self.meta.indexes = self.indexes.iter().map(|i| i.spec.to_document()).collect();
        Ok(())
    }
}

fn check_size(doc: &Document) -> Result<()> {
    let size = doc.to_vec().map(|v| v.len()).unwrap_or(0);
    if size > MAX_BSON_SIZE {
        return Err(MongoError::new(
            codes::BSON_OBJECT_TOO_LARGE,
            format!("object to insert too large. size in bytes: {size}, max size: {MAX_BSON_SIZE}"),
        ));
    }
    Ok(())
}
