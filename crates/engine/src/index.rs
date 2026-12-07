//! In-memory secondary indexes. Index *definitions* are persisted; entries are rebuilt at load.

use bson::{Bson, Document};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::bson_cmp::{OrdBson, as_f64, as_i64, canonical_type, compare};
use crate::error::{MongoError, Result, codes};
use crate::expr::truthy;
use crate::path::query_values;
use crate::query::{CmpOp, Filter, InItem, Pred};

pub type RecordId = u64;
pub type IndexKey = Vec<OrdBson>;

#[derive(Debug, Clone)]
pub struct IndexSpec {
    pub name: String,
    pub key: Document,
    pub unique: bool,
    pub sparse: bool,
    pub partial_filter: Option<Document>,
    pub expire_after_seconds: Option<i64>,
    /// Other options given at creation time, echoed back by `listIndexes`.
    pub extra: Document,
}

impl IndexSpec {
    pub fn id_index() -> IndexSpec {
        IndexSpec {
            name: "_id_".into(),
            key: bson::doc! { "_id": 1 },
            unique: true,
            sparse: false,
            partial_filter: None,
            expire_after_seconds: None,
            extra: Document::new(),
        }
    }

    pub fn default_name(key: &Document) -> String {
        key.iter()
            .map(|(k, v)| {
                let dir = match v {
                    Bson::String(s) => s.clone(),
                    other => as_i64(other).map(|n| n.to_string()).unwrap_or_else(|| "1".into()),
                };
                format!("{k}_{dir}")
            })
            .collect::<Vec<_>>()
            .join("_")
    }

    pub fn from_document(d: &Document) -> Result<IndexSpec> {
        let key = match d.get("key") {
            Some(Bson::Document(k)) if !k.is_empty() => k.clone(),
            _ => {
                return Err(MongoError::new(
                    codes::CANNOT_CREATE_INDEX,
                    "Index key pattern must be a non-empty object",
                ));
            }
        };
        for (field, v) in &key {
            let ok = match v {
                Bson::String(s) => matches!(s.as_str(), "text" | "2d" | "2dsphere" | "hashed" | "wildcard"),
                other => as_f64(other).is_some_and(|n| n != 0.0),
            };
            if !ok || field.is_empty() {
                return Err(MongoError::new(
                    codes::CANNOT_CREATE_INDEX,
                    format!("Values in the index key pattern can't be 0 or invalid: {field}: {v}"),
                ));
            }
        }
        let name = match d.get("name") {
            Some(Bson::String(n)) if !n.is_empty() => n.clone(),
            Some(_) => {
                return Err(MongoError::new(codes::CANNOT_CREATE_INDEX, "The index name must be a non-empty string"));
            }
            None => Self::default_name(&key),
        };
        let partial_filter = match d.get("partialFilterExpression") {
            Some(Bson::Document(f)) => {
                Filter::parse(f)?;
                Some(f.clone())
            }
            Some(_) => {
                return Err(MongoError::new(codes::CANNOT_CREATE_INDEX, "partialFilterExpression must be an object"));
            }
            None => None,
        };
        let mut extra = Document::new();
        for (k, v) in d {
            if !matches!(
                k.as_str(),
                "key"
                    | "name"
                    | "unique"
                    | "sparse"
                    | "partialFilterExpression"
                    | "expireAfterSeconds"
                    | "v"
                    | "ns"
                    | "background"
            ) {
                extra.insert(k.clone(), v.clone());
            }
        }
        let unique = d.get("unique").is_some_and(truthy);
        if (name == "_id_" || (key.len() == 1 && key.contains_key("_id")))
            && d.contains_key("unique")
            && name == "_id_"
            && !unique
        {
            return Err(MongoError::new(
                codes::INVALID_OPTIONS,
                "The field 'unique' is not valid for an _id index specification.",
            ));
        }
        Ok(IndexSpec {
            name,
            unique,
            sparse: d.get("sparse").is_some_and(truthy),
            partial_filter,
            expire_after_seconds: d.get("expireAfterSeconds").and_then(as_i64),
            key,
            extra,
        })
    }

    pub fn to_document(&self) -> Document {
        let mut d = bson::doc! { "v": 2, "key": self.key.clone(), "name": self.name.clone() };
        if self.unique && self.name != "_id_" {
            d.insert("unique", true);
        }
        if self.sparse {
            d.insert("sparse", true);
        }
        if let Some(p) = &self.partial_filter {
            d.insert("partialFilterExpression", p.clone());
        }
        if let Some(s) = self.expire_after_seconds {
            d.insert("expireAfterSeconds", s);
        }
        for (k, v) in &self.extra {
            d.insert(k.clone(), v.clone());
        }
        d
    }

    /// Same key pattern and options (used to detect "index already exists").
    pub fn equivalent(&self, other: &IndexSpec) -> bool {
        self.key == other.key
            && self.unique == other.unique
            && self.sparse == other.sparse
            && self.partial_filter == other.partial_filter
    }

    pub fn fields(&self) -> Vec<&str> {
        self.key.keys().map(String::as_str).collect()
    }

    /// Only ascending/descending B-tree indexes are maintained; text/geo/hashed specs are stored
    /// so that `createIndex` succeeds, but they are not used for queries.
    pub fn is_btree(&self) -> bool {
        self.key.values().all(|v| as_f64(v).is_some())
    }
}

#[derive(Debug, Clone)]
pub struct Index {
    pub spec: IndexSpec,
    partial: Option<Filter>,
    entries: BTreeMap<IndexKey, BTreeSet<RecordId>>,
}

impl Index {
    pub fn new(spec: IndexSpec) -> Result<Index> {
        let partial = spec.partial_filter.as_ref().map(Filter::parse).transpose()?;
        Ok(Index { spec, partial, entries: BTreeMap::new() })
    }

    /// The index keys a document produces (several for array fields: "multikey").
    pub fn keys_for(&self, doc: &Document) -> Result<Vec<IndexKey>> {
        if !self.spec.is_btree() {
            return Ok(vec![]);
        }
        if let Some(p) = &self.partial
            && !p.matches(doc)
        {
            return Ok(vec![]);
        }
        let mut per_field: Vec<Vec<Bson>> = Vec::new();
        let mut array_fields = Vec::new();
        let mut all_missing = true;
        for field in self.spec.key.keys() {
            let mut vals = Vec::new();
            let mut is_array = false;
            for c in query_values(doc, field) {
                match c {
                    None => vals.push(Bson::Null),
                    Some(Bson::Array(a)) => {
                        is_array = true;
                        all_missing = false;
                        if a.is_empty() {
                            vals.push(Bson::Undefined);
                        }
                        vals.extend(a.iter().cloned());
                    }
                    Some(v) => {
                        all_missing = false;
                        vals.push(v.clone());
                    }
                }
            }
            if is_array {
                array_fields.push(field.clone());
            }
            let mut dedup: Vec<Bson> = Vec::new();
            for v in vals {
                if !dedup.iter().any(|x| compare(x, &v).is_eq()) {
                    dedup.push(v);
                }
            }
            per_field.push(dedup);
        }
        if self.spec.sparse && all_missing {
            return Ok(vec![]);
        }
        if array_fields.len() > 1 {
            return Err(MongoError::new(
                codes::CANNOT_INDEX_PARALLEL_ARRAYS,
                format!("cannot index parallel arrays [{}] [{}]", array_fields[1], array_fields[0]),
            ));
        }
        let mut keys: Vec<IndexKey> = vec![vec![]];
        for vals in per_field {
            let mut next = Vec::with_capacity(keys.len() * vals.len());
            for k in &keys {
                for v in &vals {
                    let mut nk = k.clone();
                    nk.push(OrdBson(v.clone()));
                    next.push(nk);
                }
            }
            keys = next;
        }
        Ok(keys)
    }

    /// Fails with E11000 if a unique index already holds one of `keys` for another record.
    pub fn check_unique(&self, ns: &str, keys: &[IndexKey], rid: RecordId) -> Result<()> {
        if !self.spec.unique {
            return Ok(());
        }
        for k in keys {
            if let Some(set) = self.entries.get(k)
                && set.iter().any(|r| *r != rid)
            {
                return Err(self.duplicate_error(ns, k));
            }
        }
        Ok(())
    }

    pub fn duplicate_error(&self, ns: &str, key: &IndexKey) -> MongoError {
        let mut key_value = Document::new();
        let mut shown = Vec::new();
        for ((field, _), v) in self.spec.key.iter().zip(key.iter()) {
            key_value.insert(field.clone(), v.0.clone());
            shown.push(format!("{field}: {}", v.0));
        }
        MongoError::new(
            codes::DUPLICATE_KEY,
            format!(
                "E11000 duplicate key error collection: {ns} index: {} dup key: {{ {} }}",
                self.spec.name,
                shown.join(", ")
            ),
        )
        .with_extra(bson::doc! { "keyPattern": self.spec.key.clone(), "keyValue": key_value })
    }

    pub fn insert(&mut self, keys: Vec<IndexKey>, rid: RecordId) {
        for k in keys {
            self.entries.entry(k).or_default().insert(rid);
        }
    }

    pub fn remove(&mut self, keys: Vec<IndexKey>, rid: RecordId) {
        for k in keys {
            if let Some(set) = self.entries.get_mut(&k) {
                set.remove(&rid);
                if set.is_empty() {
                    self.entries.remove(&k);
                }
            }
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Records whose first key component equals `v`.
    fn lookup_eq(&self, v: &Bson, out: &mut BTreeSet<RecordId>) {
        let start: IndexKey = vec![OrdBson(v.clone())];
        for (k, rids) in self.entries.range((Bound::Included(start), Bound::Unbounded)) {
            if compare(&k[0].0, v).is_ne() {
                break;
            }
            out.extend(rids.iter().copied());
        }
    }

    /// Records whose first key component satisfies all range predicates.
    fn lookup_range(&self, ops: &[(CmpOp, &Bson)], out: &mut BTreeSet<RecordId>) {
        let ty = canonical_type(ops[0].1);
        let lower = ops.iter().find(|(o, _)| matches!(o, CmpOp::Gt | CmpOp::Gte)).map(|(_, v)| *v);
        let range = match lower {
            Some(v) => self.entries.range((Bound::Included(vec![OrdBson(v.clone())]), Bound::Unbounded)),
            None => self.entries.range::<IndexKey, _>(..),
        };
        for (k, rids) in range {
            let kv = &k[0].0;
            let kt = canonical_type(kv);
            if kt < ty {
                continue;
            }
            if kt > ty {
                break;
            }
            let ok = ops.iter().all(|(op, v)| {
                let o = compare(kv, v);
                match op {
                    CmpOp::Gt => o.is_gt(),
                    CmpOp::Gte => o.is_ge(),
                    CmpOp::Lt => o.is_lt(),
                    CmpOp::Lte => o.is_le(),
                }
            });
            if ok {
                out.extend(rids.iter().copied());
            } else if ops.iter().any(|(op, v)| matches!(op, CmpOp::Lt | CmpOp::Lte) && compare(kv, v).is_gt()) {
                break;
            }
        }
    }

    /// Tries to answer the predicate on this index's first field. `None` if the index can't be used.
    pub fn candidates(&self, pred: &Pred) -> Option<BTreeSet<RecordId>> {
        if !self.spec.is_btree() || self.partial.is_some() {
            return None;
        }
        let usable = |v: &Bson| {
            !matches!(v, Bson::Array(_) | Bson::RegularExpression(_) | Bson::MinKey | Bson::MaxKey | Bson::Undefined)
                && !(self.spec.sparse && matches!(v, Bson::Null))
        };
        let mut out = BTreeSet::new();
        match pred {
            Pred::Eq(v) if usable(v) => self.lookup_eq(v, &mut out),
            Pred::In(items) => {
                for it in items {
                    match it {
                        InItem::Value(v) if usable(v) => self.lookup_eq(v, &mut out),
                        _ => return None,
                    }
                }
            }
            Pred::Cmp(_, v) if usable(v) && !matches!(v, Bson::Null) => {
                let Pred::Cmp(op, v) = pred else { unreachable!() };
                self.lookup_range(&[(*op, v)], &mut out);
            }
            Pred::And(ps) => {
                if let Some(eq) = ps.iter().find(|p| matches!(p, Pred::Eq(v) if usable(v))) {
                    return self.candidates(eq);
                }
                let ops: Vec<(CmpOp, &Bson)> = ps
                    .iter()
                    .filter_map(|p| match p {
                        Pred::Cmp(op, v) if usable(v) && !matches!(v, Bson::Null) => Some((*op, v)),
                        _ => None,
                    })
                    .collect();
                if ops.is_empty() || ops.iter().any(|(_, v)| canonical_type(v) != canonical_type(ops[0].1)) {
                    return None;
                }
                self.lookup_range(&ops, &mut out);
            }
            _ => return None,
        }
        Some(out)
    }

    /// Every record in this index (for TTL scans).
    pub fn iter_entries(&self) -> impl Iterator<Item = (&IndexKey, &BTreeSet<RecordId>)> {
        self.entries.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn idx(spec: Document) -> Index {
        Index::new(IndexSpec::from_document(&spec).unwrap()).unwrap()
    }

    #[test]
    fn names_and_multikey() {
        let i = idx(doc! {"key": {"a": 1, "b": -1}});
        assert_eq!(i.spec.name, "a_1_b_-1");
        let keys = i.keys_for(&doc! {"a": [1, 2, 2], "b": 3}).unwrap();
        assert_eq!(keys.len(), 2);
        assert!(i.keys_for(&doc! {"a": [1], "b": [2]}).is_err());
    }

    #[test]
    fn unique_violation_reports_key() {
        let mut i = idx(doc! {"key": {"email": 1}, "unique": true});
        let k = i.keys_for(&doc! {"email": "a@b"}).unwrap();
        i.insert(k.clone(), 1);
        let e = i.check_unique("db.users", &k, 2).unwrap_err();
        assert_eq!(e.code, 11000);
        assert!(e.message.contains("index: email_1 dup key: { email: \"a@b\" }"), "{}", e.message);
        assert!(i.check_unique("db.users", &k, 1).is_ok());
    }

    #[test]
    fn range_lookup_stays_in_type_bracket() {
        let mut i = idx(doc! {"key": {"n": 1}});
        for (rid, v) in
            [(1, Bson::Int32(1)), (2, Bson::Int32(5)), (3, Bson::String("9".into())), (4, Bson::Double(7.5))]
        {
            let k = i.keys_for(&doc! {"n": v}).unwrap();
            i.insert(k, rid);
        }
        let f = Filter::parse(&doc! {"n": {"$gt": 2, "$lte": 7.5}}).unwrap();
        let (_, pred) = f.top_level_preds()[0];
        let got: Vec<u64> = i.candidates(pred).unwrap().into_iter().collect();
        assert_eq!(got, vec![2, 4]);
    }
}
