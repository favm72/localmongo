//! Dotted-path lookups with MongoDB semantics.

use bson::{Bson, Document};

/// All values a query path reaches, with implicit array traversal:
/// `a.b` on `{a: [{b: 1}, {b: 2}]}` reaches `1` and `2`; numeric parts index arrays.
/// `None` entries stand for "missing", which matters for `null` / `$exists` queries.
pub fn query_values<'a>(doc: &'a Document, path: &str) -> Vec<Option<&'a Bson>> {
    let parts: Vec<&str> = path.split('.').collect();
    let mut out = Vec::new();
    collect_doc(doc, &parts, &mut out);
    out
}

/// Like [`query_values`] but starting from any value (used by `$elemMatch` / array filters).
pub fn query_values_in<'a>(value: &'a Bson, path: &str) -> Vec<Option<&'a Bson>> {
    let parts: Vec<&str> = if path.is_empty() { vec![] } else { path.split('.').collect() };
    let mut out = Vec::new();
    collect_value(value, &parts, &mut out);
    out
}

fn collect_doc<'a>(doc: &'a Document, parts: &[&str], out: &mut Vec<Option<&'a Bson>>) {
    match doc.get(parts[0]) {
        None => out.push(None),
        Some(v) => collect_value(v, &parts[1..], out),
    }
}

fn collect_value<'a>(v: &'a Bson, rest: &[&str], out: &mut Vec<Option<&'a Bson>>) {
    if rest.is_empty() {
        out.push(Some(v));
        return;
    }
    match v {
        Bson::Document(d) => collect_doc(d, rest, out),
        Bson::Array(arr) => {
            let before = out.len();
            if let Ok(i) = rest[0].parse::<usize>()
                && let Some(e) = arr.get(i)
            {
                collect_value(e, &rest[1..], out);
            }
            for e in arr {
                if let Bson::Document(d) = e {
                    collect_doc(d, rest, out);
                }
            }
            if out.len() == before {
                out.push(None);
            }
        }
        _ => out.push(None),
    }
}

/// Plain lookup without array traversal except numeric indexes (`a.0.b`).
pub fn get_path<'a>(doc: &'a Document, path: &str) -> Option<&'a Bson> {
    let mut parts = path.split('.');
    let mut cur = doc.get(parts.next()?)?;
    for p in parts {
        cur = match cur {
            Bson::Document(d) => d.get(p)?,
            Bson::Array(a) => a.get(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

/// Aggregation field-path semantics: `$a.b` over an array of documents yields an array of the
/// `b` values; numeric parts are field names, not indexes. Missing → `Bson::Undefined`.
pub fn expr_path_value(v: &Bson, parts: &[String]) -> Bson {
    if parts.is_empty() {
        return v.clone();
    }
    match v {
        Bson::Document(d) => match d.get(&parts[0]) {
            Some(inner) => expr_path_value(inner, &parts[1..]),
            None => Bson::Undefined,
        },
        Bson::Array(arr) => {
            let mut out = Vec::new();
            for e in arr {
                if matches!(e, Bson::Document(_) | Bson::Array(_)) {
                    let r = expr_path_value(e, parts);
                    if !matches!(r, Bson::Undefined) {
                        out.push(r);
                    }
                }
            }
            Bson::Array(out)
        }
        _ => Bson::Undefined,
    }
}

/// Sets `path` in `doc`, creating intermediate documents. Used by upsert seeding and `$addFields`.
/// Fails (returns false) if an intermediate value is a non-document.
pub fn set_path_simple(doc: &mut Document, path: &str, value: Bson) -> bool {
    match path.split_once('.') {
        None => {
            doc.insert(path, value);
            true
        }
        Some((head, rest)) => {
            if !doc.contains_key(head) {
                doc.insert(head, Document::new());
            }
            match doc.get_mut(head) {
                Some(Bson::Document(inner)) => set_path_simple(inner, rest, value),
                _ => false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    #[test]
    fn traverses_arrays_of_documents() {
        let d = doc! { "a": [ { "b": 1 }, { "b": 2 }, { "c": 3 } ] };
        let vals = query_values(&d, "a.b");
        assert_eq!(vals, vec![Some(&Bson::Int32(1)), Some(&Bson::Int32(2)), None]);
    }

    #[test]
    fn numeric_parts_index_arrays() {
        let d = doc! { "a": [ { "b": 1 }, { "b": 2 } ] };
        assert_eq!(get_path(&d, "a.1.b"), Some(&Bson::Int32(2)));
        assert!(query_values(&d, "a.1.b").contains(&Some(&Bson::Int32(2))));
    }

    #[test]
    fn expression_paths_map_over_arrays() {
        let d = Bson::Document(doc! { "a": [ { "b": 1 }, { "b": 2 }, 5 ] });
        assert_eq!(expr_path_value(&d, &["a".into(), "b".into()]), Bson::Array(vec![1.into(), 2.into()]));
    }
}
