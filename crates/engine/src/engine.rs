//! The database engine: catalog of collections plus the operations commands are built from.

use bson::{Bson, Document, oid::ObjectId};
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use crate::aggregate::{self, CollectionSource, OutSpec, Stage};
use crate::bson_cmp::{compare, values_equal};
use crate::collection::{Collection, WriteBatch};
use crate::error::{MongoError, Result, codes};
use crate::index::{IndexSpec, RecordId};
use crate::path::query_values;
use crate::projection::Projection;
use crate::query::Filter;
use crate::sort::SortSpec;
use crate::storage::{CollectionMeta, MemoryStorage, RedbStorage, Storage};
use crate::update::{self, UpdateCtx, UpdateSpec};

pub type CollRef = Arc<RwLock<Collection>>;

pub struct Engine {
    pub(crate) collections: RwLock<BTreeMap<String, CollRef>>,
    pub(crate) storage: Box<dyn Storage>,
    /// Set on a transaction's private engine: collections are copied from here on first use.
    pub(crate) parent: Option<Arc<Engine>>,
}

// ---------------------------------------------------------------------------------------------
// Request / result types
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct FindRequest {
    pub filter: Document,
    pub sort: Option<Document>,
    pub projection: Option<Document>,
    pub skip: u64,
    pub limit: Option<u64>,
    pub hint: Option<Bson>,
}

#[derive(Debug, Clone)]
pub struct UpdateStatement {
    pub q: Document,
    pub u: Bson,
    pub multi: bool,
    pub upsert: bool,
    pub array_filters: Vec<Document>,
    pub hint: Option<Bson>,
}

#[derive(Debug, Clone)]
pub struct DeleteStatement {
    pub q: Document,
    pub limit_one: bool,
    pub hint: Option<Bson>,
}

#[derive(Debug, Default)]
pub struct WriteResult {
    pub n: u64,
    pub n_modified: u64,
    pub upserted: Vec<(usize, Bson)>,
    pub errors: Vec<(usize, MongoError)>,
}

#[derive(Debug, Clone, Default)]
pub struct FindAndModifyRequest {
    pub query: Document,
    pub sort: Option<Document>,
    pub remove: bool,
    pub update: Option<Bson>,
    pub new: bool,
    pub fields: Option<Document>,
    pub upsert: bool,
    pub array_filters: Vec<Document>,
}

#[derive(Debug, Default)]
pub struct FindAndModifyResult {
    pub value: Option<Document>,
    pub n: u64,
    pub updated_existing: bool,
    pub upserted: Option<Bson>,
}

#[derive(Debug)]
pub struct CollectionInfo {
    pub name: String,
    pub options: Document,
    pub uuid: [u8; 16],
}

#[derive(Debug, Default)]
pub struct CreateIndexesResult {
    pub before: usize,
    pub after: usize,
    pub created_collection: bool,
}

#[derive(Debug, Default)]
pub struct CollStats {
    pub count: u64,
    pub size: u64,
    pub n_indexes: usize,
    pub index_names: Vec<String>,
}

// ---------------------------------------------------------------------------------------------
// Validation helpers
// ---------------------------------------------------------------------------------------------

pub fn validate_db_name(db: &str) -> Result<()> {
    if db.is_empty() || db.len() >= 64 || db.chars().any(|c| "/\\. \"$*<>:|?\0".contains(c)) {
        return Err(MongoError::new(codes::INVALID_NAMESPACE, format!("Invalid database name: '{db}'")));
    }
    Ok(())
}

pub fn validate_coll_name(db: &str, coll: &str) -> Result<()> {
    validate_db_name(db)?;
    if coll.is_empty()
        || coll.contains('\0')
        || coll.starts_with('.')
        || (coll.contains('$') && !coll.starts_with("system."))
    {
        return Err(MongoError::new(codes::INVALID_NAMESPACE, format!("Invalid collection name: {coll}")));
    }
    if db.len() + 1 + coll.len() > 255 {
        return Err(MongoError::new(
            codes::INVALID_NAMESPACE,
            format!("Fully qualified namespace is too long. Namespace: {db}.{coll}"),
        ));
    }
    Ok(())
}

fn ns_of(db: &str, coll: &str) -> String {
    format!("{db}.{coll}")
}

fn new_uuid() -> [u8; 16] {
    let mut b: [u8; 16] = rand::random();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    b
}

fn parse_array_filters(docs: &[Document]) -> Result<Vec<(String, Filter)>> {
    let mut out = Vec::new();
    for d in docs {
        let mut ident: Option<String> = None;
        for k in d.keys() {
            let id = k.split('.').next().unwrap_or("").to_string();
            if id.is_empty()
                || !id.chars().next().unwrap().is_ascii_lowercase()
                || !id.chars().all(|c| c.is_ascii_alphanumeric())
            {
                return Err(MongoError::bad_value(format!(
                    "Error parsing array filter :: caused by :: The top-level field name must be an alphanumeric string beginning with a lowercase letter, found '{id}'"
                )));
            }
            match &ident {
                None => ident = Some(id),
                Some(prev) if *prev != id => {
                    return Err(MongoError::failed_to_parse(
                        "Error parsing array filter :: caused by :: Expected a single top-level field name",
                    ));
                }
                _ => {}
            }
        }
        let ident = ident.ok_or_else(|| {
            MongoError::failed_to_parse("Cannot use an expression without a top-level field name in arrayFilters")
        })?;
        if out.iter().any(|(i, _)| *i == ident) {
            return Err(MongoError::failed_to_parse(format!(
                "Found multiple array filters with the same top-level field name {ident}"
            )));
        }
        out.push((ident, Filter::parse(d)?));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// Engine
// ---------------------------------------------------------------------------------------------

struct DbSource<'a> {
    engine: &'a Engine,
    db: &'a str,
}

impl CollectionSource for DbSource<'_> {
    fn collection_docs(&self, coll: &str) -> Result<Vec<Document>> {
        Ok(match self.engine.get(self.db, coll) {
            Some(c) => c.read().iter().map(|(_, d)| d.clone()).collect(),
            None => vec![],
        })
    }
}

impl Engine {
    /// An engine whose data lives only in memory.
    pub fn in_memory() -> Engine {
        Engine { collections: RwLock::new(BTreeMap::new()), storage: Box::new(MemoryStorage), parent: None }
    }

    /// An engine persisted to a redb file, loading any existing data.
    pub fn open_file(path: &Path) -> Result<Engine> {
        Self::with_storage(Box::new(RedbStorage::open(path)?))
    }

    pub fn with_storage(storage: Box<dyn Storage>) -> Result<Engine> {
        let mut map = BTreeMap::new();
        for (meta, records) in storage.load()? {
            let ns = meta.ns();
            let mut coll = Collection::new(meta)?;
            for (rid, doc) in records {
                coll.load_record(rid, doc)?;
            }
            map.insert(ns, Arc::new(RwLock::new(coll)));
        }
        Ok(Engine { collections: RwLock::new(map), storage, parent: None })
    }

    pub fn is_persistent(&self) -> bool {
        self.storage.is_persistent()
    }

    pub fn get(&self, db: &str, coll: &str) -> Option<CollRef> {
        let ns = ns_of(db, coll);
        if let Some(c) = self.collections.read().get(&ns) {
            return Some(c.clone());
        }
        // A transaction's private engine copies a collection the first time it is used.
        let parent = self.parent.as_ref()?;
        let mut map = self.collections.write();
        if let Some(c) = map.get(&ns) {
            return Some(c.clone());
        }
        let mut copy = parent.get(db, coll)?.read().clone();
        copy.enable_tracking();
        let c = Arc::new(RwLock::new(copy));
        map.insert(ns, c.clone());
        Some(c)
    }

    fn get_or_create(&self, db: &str, coll: &str) -> Result<(CollRef, bool)> {
        if let Some(c) = self.get(db, coll) {
            return Ok((c, false));
        }
        validate_coll_name(db, coll)?;
        let mut map = self.collections.write();
        let ns = ns_of(db, coll);
        if let Some(c) = map.get(&ns) {
            return Ok((c.clone(), false));
        }
        let meta = CollectionMeta {
            db: db.into(),
            name: coll.into(),
            uuid: new_uuid(),
            options: Document::new(),
            indexes: vec![],
        };
        let mut c = Collection::new(meta)?;
        if self.parent.is_some() {
            c.enable_tracking();
        }
        self.storage.put_meta(&c.meta, None)?;
        let c = Arc::new(RwLock::new(c));
        map.insert(ns, c.clone());
        Ok((c, true))
    }

    /// Persists the batch; on failure restores the in-memory state.
    fn commit(&self, coll: &mut Collection, batch: WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let changes: Vec<(u64, Option<&Document>)> = batch.changes.iter().map(|(rid, d)| (*rid, d.as_ref())).collect();
        match self.storage.write(&coll.meta, &changes) {
            Ok(()) => Ok(()),
            Err(e) => {
                coll.rollback(batch);
                Err(e)
            }
        }
    }

    fn check_hint(coll: Option<&Collection>, hint: &Option<Bson>) -> Result<()> {
        let (Some(c), Some(h)) = (coll, hint) else { return Ok(()) };
        let found = match h {
            Bson::String(name) => c.find_index(name).is_some(),
            Bson::Document(key) if key.is_empty() => true,
            Bson::Document(key) => c.find_index_by_key(key).is_some(),
            _ => true,
        };
        if found {
            Ok(())
        } else {
            Err(MongoError::bad_value(
                "error processing query: planner returned error :: caused by :: hint provided does not correspond to an existing index",
            ))
        }
    }

    // ----- reads -----

    pub fn find(&self, db: &str, coll: &str, req: &FindRequest) -> Result<Vec<Document>> {
        let filter = Filter::parse(&req.filter)?;
        let sort = req.sort.as_ref().map(SortSpec::parse).transpose()?.filter(|s| !s.is_empty());
        let projection = match &req.projection {
            Some(p) if !p.is_empty() => Some(Projection::parse(p, true)?),
            _ => None,
        };
        let Some(c) = self.get(db, coll) else { return Ok(vec![]) };
        let c = c.read();
        Self::check_hint(Some(&c), &req.hint)?;
        let skip = req.skip as usize;
        let limit = req.limit.map(|l| l as usize);
        let mut docs: Vec<Document> = match &sort {
            None => {
                let rids = c.find_rids(&filter, limit.map(|l| l.saturating_add(skip)));
                rids.into_iter().skip(skip).filter_map(|r| c.get(r).cloned()).collect()
            }
            Some(sort) => {
                let rids = c.find_rids(&filter, None);
                let mut docs: Vec<Document> = rids.into_iter().filter_map(|r| c.get(r).cloned()).collect();
                drop(c);
                sort.sort(&mut docs);
                docs.into_iter().skip(skip).take(limit.unwrap_or(usize::MAX)).collect()
            }
        };
        if let Some(p) = projection {
            docs = docs.iter().map(|d| p.apply(d)).collect::<Result<_>>()?;
        }
        Ok(docs)
    }

    pub fn count(&self, db: &str, coll: &str, query: &Document, skip: u64, limit: Option<u64>) -> Result<u64> {
        let filter = Filter::parse(query)?;
        let Some(c) = self.get(db, coll) else { return Ok(0) };
        let c = c.read();
        let n = if filter.is_true() { c.len() } else { c.find_rids(&filter, None).len() } as u64;
        let n = n.saturating_sub(skip);
        Ok(match limit {
            Some(l) if l > 0 => n.min(l),
            _ => n,
        })
    }

    pub fn distinct(&self, db: &str, coll: &str, key: &str, query: &Document) -> Result<Vec<Bson>> {
        let filter = Filter::parse(query)?;
        let Some(c) = self.get(db, coll) else { return Ok(vec![]) };
        let c = c.read();
        let mut values: Vec<Bson> = Vec::new();
        let mut push = |v: &Bson| {
            if !values.iter().any(|x| values_equal(x, v) && std::mem::discriminant(x) == std::mem::discriminant(v)) {
                values.push(v.clone());
            }
        };
        for rid in c.find_rids(&filter, None) {
            let d = c.get(rid).unwrap();
            for v in query_values(d, key).into_iter().flatten() {
                match v {
                    Bson::Array(a) => a.iter().for_each(&mut push),
                    other => push(other),
                }
            }
        }
        values.sort_by(compare);
        Ok(values)
    }

    pub fn aggregate(&self, db: &str, coll: Option<&str>, pipeline: &[Bson]) -> Result<Vec<Document>> {
        let mut stages = aggregate::parse_pipeline(pipeline)?;
        for (i, s) in stages.iter().enumerate() {
            if matches!(s, Stage::Out(_)) && i != stages.len() - 1 {
                return Err(MongoError::new(40601, "$out/$merge can only be the final stage in the pipeline"));
            }
        }
        let out_spec = match stages.last() {
            Some(Stage::Out(spec)) => {
                let spec = spec.clone();
                stages.pop();
                Some(spec)
            }
            _ => None,
        };
        let coll = coll.ok_or_else(|| {
            MongoError::new(
                codes::INVALID_NAMESPACE,
                "{aggregate: 1} is not supported by LocalMongo; aggregate a collection instead",
            )
        })?;
        // Push a leading $match down to the collection so indexes are used and fewer docs are copied.
        let input: Vec<Document> = match self.get(db, coll) {
            None => vec![],
            Some(c) => {
                let c = c.read();
                match stages.first() {
                    Some(Stage::Match(f)) => {
                        let f = f.clone();
                        stages.remove(0);
                        c.find_rids(&f, None).into_iter().filter_map(|r| c.get(r).cloned()).collect()
                    }
                    _ => c.iter().map(|(_, d)| d.clone()).collect(),
                }
            }
        };
        let results = aggregate::run(&stages, input, &DbSource { engine: self, db })?;
        match out_spec {
            None => Ok(results),
            Some(spec) => {
                self.write_out(db, spec, results)?;
                Ok(vec![])
            }
        }
    }

    fn write_out(&self, db: &str, spec: OutSpec, results: Vec<Document>) -> Result<()> {
        match spec {
            OutSpec::Out { db: target_db, coll } => {
                let tdb = target_db.unwrap_or_else(|| db.to_string());
                validate_coll_name(&tdb, &coll)?;
                let indexes: Vec<Document> =
                    self.get(&tdb, &coll).map(|c| c.read().meta.indexes.clone()).unwrap_or_default();
                self.drop_collection(&tdb, &coll)?;
                let (c, _) = self.get_or_create(&tdb, &coll)?;
                let mut c = c.write();
                for spec in indexes {
                    let s = IndexSpec::from_document(&spec)?;
                    if s.name != "_id_" {
                        c.create_index(s)?;
                    }
                }
                self.storage.put_meta(&c.meta, None)?;
                let mut batch = WriteBatch::default();
                for d in results {
                    if let Err(e) = c.insert(d, &mut batch) {
                        c.rollback(batch);
                        return Err(e);
                    }
                }
                self.commit(&mut c, batch)
            }
            OutSpec::Merge { db: target_db, coll, on, when_matched, when_not_matched } => {
                let tdb = target_db.unwrap_or_else(|| db.to_string());
                let (c, _) = self.get_or_create(&tdb, &coll)?;
                let mut c = c.write();
                let mut batch = WriteBatch::default();
                let res: Result<()> = (|| {
                    for d in results {
                        let mut q = Document::new();
                        for f in &on {
                            q.insert(f.clone(), d.get(f).cloned().unwrap_or(Bson::Null));
                        }
                        let filter = Filter::parse(&q)?;
                        match c.find_rids(&filter, Some(1)).first().copied() {
                            Some(rid) => match when_matched.as_str() {
                                "replace" => {
                                    let id = c.get(rid).and_then(|x| x.get("_id").cloned());
                                    let mut nd = d.clone();
                                    if let Some(id) = id {
                                        nd.insert("_id", id);
                                    }
                                    c.replace(rid, update::ensure_id_first(nd), &mut batch)?;
                                }
                                "keepExisting" => {}
                                "fail" => {
                                    return Err(MongoError::new(
                                        codes::DUPLICATE_KEY,
                                        "$merge failed because a matching document already exists (whenMatched: fail)",
                                    ));
                                }
                                _ => {
                                    let mut nd = c.get(rid).cloned().unwrap_or_default();
                                    for (k, v) in d {
                                        if k != "_id" {
                                            nd.insert(k, v);
                                        }
                                    }
                                    c.replace(rid, nd, &mut batch)?;
                                }
                            },
                            None => match when_not_matched.as_str() {
                                "discard" => {}
                                "fail" => {
                                    return Err(MongoError::new(
                                        13113,
                                        "$merge could not find a matching document in the target collection",
                                    ));
                                }
                                _ => {
                                    c.insert(d, &mut batch)?;
                                }
                            },
                        }
                    }
                    Ok(())
                })();
                if let Err(e) = res {
                    c.rollback(batch);
                    return Err(e);
                }
                self.commit(&mut c, batch)
            }
        }
    }

    // ----- writes -----

    pub fn insert_many(&self, db: &str, coll: &str, docs: Vec<Document>, ordered: bool) -> Result<WriteResult> {
        let (c, _) = self.get_or_create(db, coll)?;
        let mut c = c.write();
        let mut batch = WriteBatch::default();
        let mut res = WriteResult::default();
        for (i, d) in docs.into_iter().enumerate() {
            match c.insert(d, &mut batch) {
                Ok(_) => res.n += 1,
                Err(e) => {
                    res.errors.push((i, e));
                    if ordered {
                        break;
                    }
                }
            }
        }
        self.commit(&mut c, batch)?;
        Ok(res)
    }

    pub fn update(&self, db: &str, coll: &str, statements: Vec<UpdateStatement>, ordered: bool) -> Result<WriteResult> {
        let (c, _) = self.get_or_create(db, coll)?;
        let mut c = c.write();
        let mut batch = WriteBatch::default();
        let mut res = WriteResult::default();
        for (i, st) in statements.into_iter().enumerate() {
            match Self::update_one_statement(&mut c, &st, &mut batch) {
                Ok((n, modified, upserted)) => {
                    res.n += n;
                    res.n_modified += modified;
                    if let Some(id) = upserted {
                        res.upserted.push((i, id));
                    }
                }
                Err(e) => {
                    res.errors.push((i, e));
                    if ordered {
                        break;
                    }
                }
            }
        }
        self.commit(&mut c, batch)?;
        Ok(res)
    }

    fn update_one_statement(
        c: &mut Collection,
        st: &UpdateStatement,
        batch: &mut WriteBatch,
    ) -> Result<(u64, u64, Option<Bson>)> {
        let filter = Filter::parse(&st.q)?;
        let spec = UpdateSpec::parse(&st.u)?;
        if st.multi && matches!(spec, UpdateSpec::Replacement(_)) {
            return Err(MongoError::failed_to_parse("multi update is not supported for replacement-style update"));
        }
        let array_filters = parse_array_filters(&st.array_filters)?;
        Self::check_hint(Some(c), &st.hint)?;
        let rids = c.find_rids(&filter, if st.multi { None } else { Some(1) });
        let ctx = UpdateCtx { is_insert: false, filter: Some(&filter), array_filters: &array_filters };
        let mut n = 0;
        let mut modified = 0;
        for rid in rids {
            let mut d = c.get(rid).cloned().unwrap();
            n += 1;
            if update::apply(&mut d, &spec, &ctx)? {
                c.replace(rid, d, batch)?;
                modified += 1;
            }
        }
        if n == 0 && st.upsert {
            let ctx = UpdateCtx { is_insert: true, filter: Some(&filter), array_filters: &array_filters };
            let doc = update::upsert_document(&filter, &spec, &ctx)?;
            let id = doc.get("_id").cloned().unwrap_or(Bson::Null);
            c.insert(doc, batch)?;
            return Ok((1, 0, Some(id)));
        }
        Ok((n, modified, None))
    }

    pub fn delete(&self, db: &str, coll: &str, statements: Vec<DeleteStatement>, ordered: bool) -> Result<WriteResult> {
        let mut res = WriteResult::default();
        let Some(c) = self.get(db, coll) else {
            // Still validate the filters, like the server does.
            for (i, st) in statements.iter().enumerate() {
                if let Err(e) = Filter::parse(&st.q) {
                    res.errors.push((i, e));
                    if ordered {
                        break;
                    }
                }
            }
            return Ok(res);
        };
        let mut c = c.write();
        let mut batch = WriteBatch::default();
        for (i, st) in statements.into_iter().enumerate() {
            let r: Result<u64> = (|| {
                let filter = Filter::parse(&st.q)?;
                Self::check_hint(Some(&c), &st.hint)?;
                let rids = c.find_rids(&filter, if st.limit_one { Some(1) } else { None });
                let n = rids.len() as u64;
                for rid in rids {
                    c.delete(rid, &mut batch)?;
                }
                Ok(n)
            })();
            match r {
                Ok(n) => res.n += n,
                Err(e) => {
                    res.errors.push((i, e));
                    if ordered {
                        break;
                    }
                }
            }
        }
        self.commit(&mut c, batch)?;
        Ok(res)
    }

    pub fn find_and_modify(&self, db: &str, coll: &str, req: &FindAndModifyRequest) -> Result<FindAndModifyResult> {
        if req.remove == req.update.is_some() {
            return Err(MongoError::failed_to_parse("Either an update or remove=true must be specified"));
        }
        if req.remove && (req.new || req.upsert) {
            return Err(MongoError::failed_to_parse(
                "Cannot specify both an update and remove=true, or upsert/new with remove",
            ));
        }
        let filter = Filter::parse(&req.query)?;
        let sort = req.sort.as_ref().map(SortSpec::parse).transpose()?;
        let projection =
            req.fields.as_ref().filter(|f| !f.is_empty()).map(|f| Projection::parse(f, true)).transpose()?;
        let spec = req.update.as_ref().map(UpdateSpec::parse).transpose()?;
        let array_filters = parse_array_filters(&req.array_filters)?;
        let project = |d: Document| -> Result<Document> {
            match &projection {
                Some(p) => p.apply(&d),
                None => Ok(d),
            }
        };

        let c = if req.remove {
            match self.get(db, coll) {
                Some(c) => c,
                None => return Ok(FindAndModifyResult::default()),
            }
        } else {
            self.get_or_create(db, coll)?.0
        };
        let mut c = c.write();
        let rids = c.find_rids(&filter, if sort.is_some() { None } else { Some(1) });
        let target: Option<RecordId> = match &sort {
            Some(s) => rids.iter().copied().min_by(|a, b| s.compare_docs(c.get(*a).unwrap(), c.get(*b).unwrap())),
            None => rids.first().copied(),
        };
        let mut batch = WriteBatch::default();
        let mut result = FindAndModifyResult::default();
        let r: Result<()> = (|| {
            match target {
                Some(rid) => {
                    let old = c.get(rid).cloned().unwrap();
                    result.n = 1;
                    if req.remove {
                        c.delete(rid, &mut batch)?;
                        result.value = Some(project(old)?);
                    } else {
                        let spec = spec.as_ref().unwrap();
                        let ctx = UpdateCtx { is_insert: false, filter: Some(&filter), array_filters: &array_filters };
                        let mut d = old.clone();
                        if update::apply(&mut d, spec, &ctx)? {
                            c.replace(rid, d.clone(), &mut batch)?;
                        }
                        result.updated_existing = true;
                        result.value = Some(project(if req.new { d } else { old })?);
                    }
                }
                None if req.upsert => {
                    let spec = spec.as_ref().unwrap();
                    let ctx = UpdateCtx { is_insert: true, filter: Some(&filter), array_filters: &array_filters };
                    let doc = update::upsert_document(&filter, spec, &ctx)?;
                    result.upserted = doc.get("_id").cloned();
                    c.insert(doc.clone(), &mut batch)?;
                    result.n = 1;
                    if req.new {
                        result.value = Some(project(doc)?);
                    }
                }
                None => {}
            }
            Ok(())
        })();
        if let Err(e) = r {
            c.rollback(batch);
            return Err(e);
        }
        self.commit(&mut c, batch)?;
        Ok(result)
    }

    // ----- catalog -----

    pub fn create_collection(&self, db: &str, coll: &str, options: Document) -> Result<()> {
        validate_coll_name(db, coll)?;
        let ns = ns_of(db, coll);
        let exists_in_parent = self.parent.is_some() && self.get(db, coll).is_some();
        let mut map = self.collections.write();
        if exists_in_parent || map.contains_key(&ns) {
            return Err(MongoError::new(codes::NAMESPACE_EXISTS, format!("Collection {ns} already exists.")));
        }
        let meta = CollectionMeta { db: db.into(), name: coll.into(), uuid: new_uuid(), options, indexes: vec![] };
        let mut c = Collection::new(meta)?;
        if self.parent.is_some() {
            c.enable_tracking();
        }
        self.storage.put_meta(&c.meta, None)?;
        map.insert(ns, Arc::new(RwLock::new(c)));
        Ok(())
    }

    /// Returns the number of indexes the dropped collection had, or `None` if it didn't exist.
    pub fn drop_collection(&self, db: &str, coll: &str) -> Result<Option<usize>> {
        let mut map = self.collections.write();
        let ns = ns_of(db, coll);
        let Some(c) = map.get(&ns).cloned() else { return Ok(None) };
        let c = c.read();
        self.storage.drop_collection(&c.meta)?;
        let n = c.indexes().len();
        map.remove(&ns);
        Ok(Some(n))
    }

    pub fn drop_database(&self, db: &str) -> Result<()> {
        for name in self.collection_names(db) {
            self.drop_collection(db, &name)?;
        }
        Ok(())
    }

    pub fn collection_names(&self, db: &str) -> Vec<String> {
        let prefix = format!("{db}.");
        self.collections.read().keys().filter_map(|ns| ns.strip_prefix(&prefix).map(str::to_string)).collect()
    }

    pub fn list_collections(&self, db: &str) -> Vec<CollectionInfo> {
        let prefix = format!("{db}.");
        self.collections
            .read()
            .iter()
            .filter(|(ns, _)| ns.starts_with(&prefix))
            .map(|(_, c)| {
                let c = c.read();
                CollectionInfo { name: c.meta.name.clone(), options: c.meta.options.clone(), uuid: c.meta.uuid }
            })
            .collect()
    }

    /// (database name, approximate size in bytes)
    pub fn list_databases(&self) -> Vec<(String, u64)> {
        let mut out: BTreeMap<String, u64> = BTreeMap::new();
        for c in self.collections.read().values() {
            let c = c.read();
            *out.entry(c.meta.db.clone()).or_default() += c.data_size().max(4096);
        }
        out.into_iter().collect()
    }

    pub fn rename_collection(&self, from_db: &str, from: &str, to_db: &str, to: &str, drop_target: bool) -> Result<()> {
        validate_coll_name(to_db, to)?;
        let mut map = self.collections.write();
        let from_ns = ns_of(from_db, from);
        let to_ns = ns_of(to_db, to);
        let Some(src) = map.get(&from_ns).cloned() else {
            return Err(MongoError::new(
                codes::NAMESPACE_NOT_FOUND,
                format!("Source collection {from_ns} does not exist"),
            ));
        };
        if from_ns == to_ns {
            return Err(MongoError::new(codes::ILLEGAL_OPERATION, "Can't rename a collection to itself"));
        }
        if let Some(target) = map.get(&to_ns).cloned() {
            if !drop_target {
                return Err(MongoError::new(codes::NAMESPACE_EXISTS, "target namespace exists".to_string()));
            }
            self.storage.drop_collection(&target.read().meta)?;
            map.remove(&to_ns);
        }
        {
            let mut c = src.write();
            c.meta.db = to_db.to_string();
            c.meta.name = to.to_string();
            self.storage.put_meta(&c.meta, Some(&from_ns))?;
        }
        map.remove(&from_ns);
        map.insert(to_ns, src);
        Ok(())
    }

    pub fn create_indexes(&self, db: &str, coll: &str, specs: &[Document]) -> Result<CreateIndexesResult> {
        let parsed: Vec<IndexSpec> = specs.iter().map(IndexSpec::from_document).collect::<Result<_>>()?;
        if parsed.is_empty() {
            return Err(MongoError::bad_value("Must specify at least one index to create"));
        }
        let (c, created) = self.get_or_create(db, coll)?;
        let mut c = c.write();
        let before = c.indexes().len();
        for spec in parsed {
            if let Err(e) = c.create_index(spec) {
                // Keep earlier indexes of this command consistent with storage.
                self.storage.put_meta(&c.meta, None)?;
                return Err(e);
            }
        }
        self.storage.put_meta(&c.meta, None)?;
        Ok(CreateIndexesResult { before, after: c.indexes().len(), created_collection: created })
    }

    pub fn list_indexes(&self, db: &str, coll: &str) -> Result<Vec<Document>> {
        let c = self
            .get(db, coll)
            .ok_or_else(|| MongoError::new(codes::NAMESPACE_NOT_FOUND, format!("ns does not exist: {db}.{coll}")))?;
        let c = c.read();
        Ok(c.indexes().iter().map(|i| i.spec.to_document()).collect())
    }

    /// `index` is a name, a key pattern, `"*"` or a list of names. Returns the count before.
    pub fn drop_indexes(&self, db: &str, coll: &str, index: &Bson) -> Result<usize> {
        let c = self
            .get(db, coll)
            .ok_or_else(|| MongoError::new(codes::NAMESPACE_NOT_FOUND, format!("ns not found {db}.{coll}")))?;
        let mut c = c.write();
        let before = c.indexes().len();
        let names: Vec<String> = match index {
            Bson::String(s) if s == "*" => {
                c.indexes().iter().map(|i| i.spec.name.clone()).filter(|n| n != "_id_").collect()
            }
            Bson::String(s) => vec![s.clone()],
            Bson::Array(a) => a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect(),
            Bson::Document(key) => {
                let name = c.find_index_by_key(key).map(|i| i.spec.name.clone()).ok_or_else(|| {
                    MongoError::new(codes::INDEX_NOT_FOUND, format!("can't find index with key: {key}"))
                })?;
                vec![name]
            }
            _ => return Err(MongoError::type_mismatch("dropIndexes 'index' must be a string, object or array")),
        };
        for n in &names {
            c.drop_index(n)?;
        }
        self.storage.put_meta(&c.meta, None)?;
        Ok(before)
    }

    pub fn coll_stats(&self, db: &str, coll: &str) -> Option<CollStats> {
        let c = self.get(db, coll)?;
        let c = c.read();
        Some(CollStats {
            count: c.len() as u64,
            size: c.data_size(),
            n_indexes: c.indexes().len(),
            index_names: c.indexes().iter().map(|i| i.spec.name.clone()).collect(),
        })
    }

    /// Deletes documents whose TTL index date has expired. Returns how many were removed.
    pub fn ttl_sweep(&self, now_millis: i64) -> Result<u64> {
        let colls: Vec<CollRef> = self.collections.read().values().cloned().collect();
        let mut removed = 0;
        for c in colls {
            let mut c = c.write();
            let ttl: Vec<(String, i64)> = c
                .indexes()
                .iter()
                .filter_map(|i| {
                    let secs = i.spec.expire_after_seconds?;
                    (i.spec.key.len() == 1).then(|| (i.spec.key.keys().next().unwrap().clone(), secs))
                })
                .collect();
            if ttl.is_empty() {
                continue;
            }
            let mut expired = Vec::new();
            for (rid, d) in c.iter() {
                for (field, secs) in &ttl {
                    let dates: Vec<i64> = query_values(d, field)
                        .into_iter()
                        .flatten()
                        .flat_map(|v| match v {
                            Bson::DateTime(dt) => vec![dt.timestamp_millis()],
                            Bson::Array(a) => {
                                a.iter().filter_map(|e| e.as_datetime().map(|x| x.timestamp_millis())).collect()
                            }
                            _ => vec![],
                        })
                        .collect();
                    if let Some(min) = dates.into_iter().min()
                        && min + secs * 1000 <= now_millis
                    {
                        expired.push(*rid);
                        break;
                    }
                }
            }
            if expired.is_empty() {
                continue;
            }
            let mut batch = WriteBatch::default();
            for rid in &expired {
                c.delete(*rid, &mut batch)?;
            }
            removed += expired.len() as u64;
            self.commit(&mut c, batch)?;
        }
        Ok(removed)
    }

    /// Generates an `_id` for documents that lack one (used by seeding/import).
    pub fn new_object_id() -> Bson {
        Bson::ObjectId(ObjectId::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn upd(q: Document, u: Document, multi: bool, upsert: bool) -> UpdateStatement {
        UpdateStatement { q, u: Bson::Document(u), multi, upsert, array_filters: vec![], hint: None }
    }

    #[test]
    fn crud_round_trip() {
        let e = Engine::in_memory();
        let r = e
            .insert_many("app", "users", vec![doc! {"name": "a", "age": 30}, doc! {"name": "b", "age": 20}], true)
            .unwrap();
        assert_eq!(r.n, 2);
        let found =
            e.find("app", "users", &FindRequest { filter: doc! {"age": {"$gt": 25}}, ..Default::default() }).unwrap();
        assert_eq!(found.len(), 1);
        assert!(found[0].get_object_id("_id").is_ok());

        let r = e.update("app", "users", vec![upd(doc! {}, doc! {"$inc": {"age": 1}}, true, false)], true).unwrap();
        assert_eq!((r.n, r.n_modified), (2, 2));

        let r = e
            .update("app", "users", vec![upd(doc! {"name": "c"}, doc! {"$set": {"age": 1}}, false, true)], true)
            .unwrap();
        assert_eq!(r.upserted.len(), 1);
        assert_eq!(e.count("app", "users", &doc! {}, 0, None).unwrap(), 3);

        let r = e
            .delete(
                "app",
                "users",
                vec![DeleteStatement { q: doc! {"age": {"$lt": 25}}, limit_one: false, hint: None }],
                true,
            )
            .unwrap();
        assert_eq!(r.n, 2);
        assert_eq!(e.count("app", "users", &doc! {}, 0, None).unwrap(), 1);
    }

    #[test]
    fn unique_index_rejects_duplicates_and_keeps_earlier_inserts() {
        let e = Engine::in_memory();
        e.create_indexes("app", "u", &[doc! {"key": {"email": 1}, "unique": true}]).unwrap();
        let r = e
            .insert_many("app", "u", vec![doc! {"email": "x"}, doc! {"email": "x"}, doc! {"email": "y"}], true)
            .unwrap();
        assert_eq!(r.n, 1);
        assert_eq!(r.errors[0].0, 1);
        assert_eq!(r.errors[0].1.code, 11000);
        let r = e.insert_many("app", "u", vec![doc! {"email": "x"}, doc! {"email": "z"}], false).unwrap();
        assert_eq!(r.n, 1);
        assert_eq!(e.count("app", "u", &doc! {}, 0, None).unwrap(), 2);
    }

    #[test]
    fn find_and_modify_returns_old_or_new() {
        let e = Engine::in_memory();
        e.insert_many("app", "c", vec![doc! {"_id": "counter", "seq": 1}], true).unwrap();
        let req = FindAndModifyRequest {
            query: doc! {"_id": "counter"},
            update: Some(Bson::Document(doc! {"$inc": {"seq": 1}})),
            new: true,
            ..Default::default()
        };
        let r = e.find_and_modify("app", "c", &req).unwrap();
        assert_eq!(r.value.unwrap().get_i32("seq").unwrap(), 2);
        let r = e.find_and_modify("app", "c", &FindAndModifyRequest { new: false, ..req }).unwrap();
        assert_eq!(r.value.unwrap().get_i32("seq").unwrap(), 2);
    }

    #[test]
    fn persists_to_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.redb");
        {
            let e = Engine::open_file(&path).unwrap();
            e.insert_many("app", "items", vec![doc! {"_id": 1, "v": "a"}, doc! {"_id": 2, "v": "b"}], true).unwrap();
            e.create_indexes("app", "items", &[doc! {"key": {"v": 1}, "name": "v_1", "unique": true}]).unwrap();
            e.update("app", "items", vec![upd(doc! {"_id": 2}, doc! {"$set": {"v": "c"}}, false, false)], true)
                .unwrap();
            e.rename_collection("app", "items", "app", "things", false).unwrap();
        }
        let e = Engine::open_file(&path).unwrap();
        let docs = e.find("app", "things", &FindRequest::default()).unwrap();
        assert_eq!(docs, vec![doc! {"_id": 1, "v": "a"}, doc! {"_id": 2, "v": "c"}]);
        assert_eq!(e.list_indexes("app", "things").unwrap().len(), 2);
        let r = e.insert_many("app", "things", vec![doc! {"v": "a"}], true).unwrap();
        assert_eq!(r.errors[0].1.code, 11000);
    }

    #[test]
    fn aggregate_with_out() {
        let e = Engine::in_memory();
        e.insert_many(
            "app",
            "s",
            vec![doc! {"k": "a", "n": 1}, doc! {"k": "a", "n": 2}, doc! {"k": "b", "n": 5}],
            true,
        )
        .unwrap();
        let pipeline = vec![
            Bson::Document(doc! {"$group": {"_id": "$k", "total": {"$sum": "$n"}}}),
            Bson::Document(doc! {"$sort": {"_id": 1}}),
            Bson::Document(doc! {"$out": "totals"}),
        ];
        assert!(e.aggregate("app", Some("s"), &pipeline).unwrap().is_empty());
        let docs = e.find("app", "totals", &FindRequest::default()).unwrap();
        assert_eq!(docs, vec![doc! {"_id": "a", "total": 3}, doc! {"_id": "b", "total": 5}]);
    }

    #[test]
    fn ttl_sweep_removes_expired() {
        let e = Engine::in_memory();
        e.create_indexes("app", "sessions", &[doc! {"key": {"at": 1}, "expireAfterSeconds": 60}]).unwrap();
        let old = bson::DateTime::from_millis(1_000);
        let fresh = bson::DateTime::from_millis(10_000_000);
        e.insert_many("app", "sessions", vec![doc! {"at": old}, doc! {"at": fresh}, doc! {"x": 1}], true).unwrap();
        assert_eq!(e.ttl_sweep(1_000_000).unwrap(), 1);
        assert_eq!(e.count("app", "sessions", &doc! {}, 0, None).unwrap(), 2);
    }
}
