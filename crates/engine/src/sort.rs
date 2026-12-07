//! Sort specifications (`{a: 1, b: -1}`) with MongoDB's array semantics.

use bson::{Bson, Document};
use std::cmp::Ordering;

use crate::bson_cmp::{as_f64, compare};
use crate::error::{MongoError, Result};
use crate::path::query_values;

#[derive(Debug, Clone, Default)]
pub struct SortSpec {
    pub keys: Vec<(String, bool)>, // (path, ascending)
}

impl SortSpec {
    pub fn parse(spec: &Document) -> Result<SortSpec> {
        let mut keys = Vec::new();
        for (k, v) in spec {
            let asc = match v {
                Bson::Document(d) if d.contains_key("$meta") => continue,
                other => match as_f64(other) {
                    Some(1.0) => true,
                    Some(-1.0) => false,
                    _ => {
                        return Err(MongoError::new(
                            15975,
                            "$sort key ordering must be 1 (for ascending) or -1 (for descending)",
                        ));
                    }
                },
            };
            keys.push((k.clone(), asc));
        }
        if keys.is_empty() && !spec.is_empty() {
            return Ok(SortSpec::default());
        }
        Ok(SortSpec { keys })
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// The sort key of one field: arrays sort by their smallest (ascending) or largest
    /// (descending) element; missing sorts as null; an empty array sorts before null.
    pub fn key_value(doc: &Document, path: &str, asc: bool) -> Bson {
        let mut best: Option<Bson> = None;
        let mut saw_value = false;
        for c in query_values(doc, path) {
            let Some(v) = c else { continue };
            saw_value = true;
            let mut consider = |x: &Bson| {
                let better = match &best {
                    None => true,
                    Some(b) => {
                        let o = compare(x, b);
                        if asc { o == Ordering::Less } else { o == Ordering::Greater }
                    }
                };
                if better {
                    best = Some(x.clone());
                }
            };
            match v {
                Bson::Array(arr) if arr.is_empty() => consider(&Bson::Undefined),
                Bson::Array(arr) => arr.iter().for_each(&mut consider),
                other => consider(other),
            }
        }
        match best {
            Some(b) => b,
            None if saw_value => Bson::Undefined,
            None => Bson::Null,
        }
    }

    fn keys_of(&self, doc: &Document) -> Vec<Bson> {
        self.keys.iter().map(|(p, asc)| Self::key_value(doc, p, *asc)).collect()
    }

    fn cmp_keys(&self, a: &[Bson], b: &[Bson]) -> Ordering {
        for ((x, y), (_, asc)) in a.iter().zip(b.iter()).zip(self.keys.iter()) {
            let o = compare(x, y);
            let o = if *asc { o } else { o.reverse() };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    }

    /// Compares two documents by this sort specification.
    pub fn compare_docs(&self, a: &Document, b: &Document) -> Ordering {
        self.cmp_keys(&self.keys_of(a), &self.keys_of(b))
    }

    /// Stable sort (ties keep their input order).
    pub fn sort(&self, docs: &mut Vec<Document>) {
        if self.keys.is_empty() || docs.len() < 2 {
            return;
        }
        let mut keyed: Vec<(Vec<Bson>, Document)> = docs.drain(..).map(|d| (self.keys_of(&d), d)).collect();
        keyed.sort_by(|a, b| self.cmp_keys(&a.0, &b.0));
        docs.extend(keyed.into_iter().map(|(_, d)| d));
    }

    /// Sort keeping only the first `k` documents (top-k), used when a limit follows the sort.
    pub fn sort_top(&self, docs: &mut Vec<Document>, k: usize) {
        self.sort(docs);
        docs.truncate(k);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    #[test]
    fn sorts_mixed_types_and_arrays() {
        let mut docs =
            vec![doc! {"_id": 1, "a": "x"}, doc! {"_id": 2, "a": 5}, doc! {"_id": 3}, doc! {"_id": 4, "a": [10, 1]}];
        SortSpec::parse(&doc! {"a": 1}).unwrap().sort(&mut docs);
        let ids: Vec<i32> = docs.iter().map(|d| d.get_i32("_id").unwrap()).collect();
        assert_eq!(ids, vec![3, 4, 2, 1]);
        SortSpec::parse(&doc! {"a": -1}).unwrap().sort(&mut docs);
        let ids: Vec<i32> = docs.iter().map(|d| d.get_i32("_id").unwrap()).collect();
        assert_eq!(ids, vec![1, 4, 2, 3]);
    }

    #[test]
    fn rejects_bad_direction() {
        assert!(SortSpec::parse(&doc! {"a": 2}).is_err());
    }
}
