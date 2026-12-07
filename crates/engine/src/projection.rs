//! Projections for `find` and the `$project` stage.

use bson::{Bson, Document};

use crate::bson_cmp::as_i64;
use crate::error::{MongoError, Result, codes};
use crate::expr::{Expr, Vars, truthy};
use crate::query::Filter;

#[derive(Debug, Clone)]
enum Node {
    Include,
    Exclude,
    Expr(Expr),
    Sub(Vec<(String, Node)>),
    /// find-only `{$slice: n}` or `{$slice: [skip, n]}`.
    Slice(i64, Option<i64>),
    /// find-only `{$elemMatch: {...}}`.
    ElemMatch(Filter),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Inclusion,
    Exclusion,
}

#[derive(Debug, Clone)]
pub struct Projection {
    mode: Mode,
    nodes: Vec<(String, Node)>,
    include_id: bool,
}

fn insert_node(nodes: &mut Vec<(String, Node)>, parts: &[&str], node: Node) -> Result<()> {
    let key = parts[0];
    if parts.len() == 1 {
        if nodes.iter().any(|(k, _)| k == key) {
            return Err(MongoError::new(31250, format!("Path collision at {key}")));
        }
        nodes.push((key.to_string(), node));
        return Ok(());
    }
    if !nodes.iter().any(|(k, _)| k == key) {
        nodes.push((key.to_string(), Node::Sub(vec![])));
    }
    let (_, existing) = nodes.iter_mut().find(|(k, _)| k == key).unwrap();
    match existing {
        Node::Sub(children) => insert_node(children, &parts[1..], node),
        _ => Err(MongoError::new(31250, format!("Path collision at {}", parts.join(".")))),
    }
}

impl Projection {
    /// Parses a projection. `find_mode` enables `$slice` / `$elemMatch` / positional projections.
    pub fn parse(spec: &Document, find_mode: bool) -> Result<Projection> {
        let mut nodes = Vec::new();
        let mut include_id = true;
        let mut has_incl = false;
        let mut has_excl = false;
        for (key, v) in spec {
            if key.is_empty() || key.starts_with('$') {
                return Err(MongoError::new(
                    31253,
                    format!("FieldPath field names may not start with '$'. Got '{key}'"),
                ));
            }
            let mut key = key.as_str();
            if find_mode && key.ends_with(".$") {
                // Positional projection: approximated as including the whole array.
                key = &key[..key.len() - 2];
            }
            let node = parse_value(v, find_mode)?;
            if key == "_id" {
                match &node {
                    Node::Exclude => {
                        include_id = false;
                        continue;
                    }
                    Node::Include => continue,
                    _ => {}
                }
            }
            let (incl, excl) = node_kinds(&node);
            has_incl |= incl;
            has_excl |= excl;
            let parts: Vec<&str> = key.split('.').collect();
            insert_node(&mut nodes, &parts, node)?;
        }
        if has_incl && has_excl {
            return Err(MongoError::new(codes::PROJECTION_MIX, "Cannot do exclusion on field in inclusion projection"));
        }
        let mode = if has_incl { Mode::Inclusion } else { Mode::Exclusion };
        Ok(Projection { mode, nodes, include_id })
    }

    pub fn apply(&self, doc: &Document) -> Result<Document> {
        let vars = Vars::new(doc);
        let current = Bson::Document(doc.clone());
        match self.mode {
            Mode::Inclusion => {
                let mut out = Document::new();
                if self.include_id
                    && let Some(id) = doc.get("_id")
                {
                    out.insert("_id", id.clone());
                }
                include_fields(doc, &self.nodes, &mut out);
                compute_fields(&self.nodes, &mut out, &current, &vars)?;
                Ok(out)
            }
            Mode::Exclusion => {
                let mut out = doc.clone();
                if !self.include_id {
                    out.remove("_id");
                }
                exclude_fields(&mut out, &self.nodes);
                Ok(out)
            }
        }
    }
}

fn parse_value(v: &Bson, find_mode: bool) -> Result<Node> {
    match v {
        Bson::Boolean(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => {
            Ok(if truthy(v) { Node::Include } else { Node::Exclude })
        }
        Bson::Document(d) => {
            let first = d.keys().next().map(String::as_str);
            match first {
                Some("$slice") if find_mode => match d.get("$slice").unwrap() {
                    Bson::Array(a) if a.len() == 2 => {
                        let skip =
                            as_i64(&a[0]).ok_or_else(|| MongoError::bad_value("$slice skip must be a number"))?;
                        let n = as_i64(&a[1]).ok_or_else(|| MongoError::bad_value("$slice limit must be a number"))?;
                        if n <= 0 {
                            return Err(MongoError::bad_value("$slice limit must be positive"));
                        }
                        Ok(Node::Slice(skip, Some(n)))
                    }
                    other => match as_i64(other) {
                        Some(n) => Ok(Node::Slice(n, None)),
                        None => Ok(Node::Expr(Expr::parse(v)?)),
                    },
                },
                Some("$elemMatch") if find_mode => match d.get("$elemMatch").unwrap() {
                    Bson::Document(f) => Ok(Node::ElemMatch(Filter::parse(f)?)),
                    _ => Err(MongoError::bad_value("elemMatch: Invalid argument, object required.")),
                },
                Some(k) if k.starts_with('$') => Ok(Node::Expr(Expr::parse(v)?)),
                Some(_) => {
                    let mut children = Vec::new();
                    for (k, cv) in d {
                        let parts: Vec<&str> = k.split('.').collect();
                        insert_node(&mut children, &parts, parse_value(cv, find_mode)?)?;
                    }
                    Ok(Node::Sub(children))
                }
                None => Err(MongoError::new(51270, "An empty sub-projection is not a valid value")),
            }
        }
        other => Ok(Node::Expr(Expr::parse(other)?)),
    }
}

/// (has inclusion-like nodes, has exclusion nodes)
fn node_kinds(n: &Node) -> (bool, bool) {
    match n {
        Node::Include | Node::Expr(_) | Node::ElemMatch(_) => (true, false),
        Node::Exclude => (false, true),
        Node::Slice(..) => (false, false),
        Node::Sub(children) => children.iter().fold((false, false), |(a, b), (_, c)| {
            let (x, y) = node_kinds(c);
            (a || x, b || y)
        }),
    }
}

fn slice_array(arr: &[Bson], skip: i64, limit: Option<i64>) -> Vec<Bson> {
    let len = arr.len() as i64;
    let (start, count) = match limit {
        None if skip >= 0 => (0, skip),
        None => ((len + skip).max(0), -skip),
        Some(n) => (if skip < 0 { (len + skip).max(0) } else { skip.min(len) }, n),
    };
    let end = (start + count).min(len);
    arr[start as usize..end.max(start) as usize].to_vec()
}

fn include_fields(src: &Document, nodes: &[(String, Node)], out: &mut Document) {
    for (k, v) in src {
        let Some((_, node)) = nodes.iter().find(|(nk, _)| nk == k) else { continue };
        match node {
            Node::Include => {
                out.insert(k.clone(), v.clone());
            }
            Node::Slice(skip, limit) => {
                out.insert(
                    k.clone(),
                    match v {
                        Bson::Array(a) => Bson::Array(slice_array(a, *skip, *limit)),
                        other => other.clone(),
                    },
                );
            }
            Node::ElemMatch(f) => {
                if let Bson::Array(a) = v
                    && let Some(e) = a.iter().find(|e| matches!(e, Bson::Document(d) if f.matches(d)))
                {
                    out.insert(k.clone(), Bson::Array(vec![e.clone()]));
                }
            }
            Node::Sub(children) => match v {
                Bson::Document(d) => {
                    let mut sub = Document::new();
                    include_fields(d, children, &mut sub);
                    out.insert(k.clone(), sub);
                }
                Bson::Array(arr) => {
                    let projected: Vec<Bson> = arr
                        .iter()
                        .filter_map(|e| match e {
                            Bson::Document(d) => {
                                let mut sub = Document::new();
                                include_fields(d, children, &mut sub);
                                Some(Bson::Document(sub))
                            }
                            _ => None,
                        })
                        .collect();
                    out.insert(k.clone(), projected);
                }
                _ => {}
            },
            Node::Exclude | Node::Expr(_) => {}
        }
    }
}

fn has_exprs(nodes: &[(String, Node)]) -> bool {
    nodes.iter().any(|(_, n)| match n {
        Node::Expr(_) => true,
        Node::Sub(c) => has_exprs(c),
        _ => false,
    })
}

fn compute_fields(nodes: &[(String, Node)], out: &mut Document, current: &Bson, vars: &Vars) -> Result<()> {
    for (k, node) in nodes {
        match node {
            Node::Expr(e) => {
                let v = e.eval(current, vars)?;
                if !matches!(v, Bson::Undefined) {
                    out.insert(k.clone(), v);
                }
            }
            Node::Sub(children) if has_exprs(children) => {
                if !matches!(out.get(k), Some(Bson::Document(_))) {
                    out.insert(k.clone(), Document::new());
                }
                if let Some(Bson::Document(sub)) = out.get_mut(k) {
                    compute_fields(children, sub, current, vars)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn exclude_fields(doc: &mut Document, nodes: &[(String, Node)]) {
    for (k, node) in nodes {
        match node {
            Node::Exclude => {
                doc.remove(k);
            }
            Node::Slice(skip, limit) => {
                if let Some(Bson::Array(a)) = doc.get_mut(k) {
                    *a = slice_array(a, *skip, *limit);
                }
            }
            Node::ElemMatch(f) => {
                let found = match doc.get(k) {
                    Some(Bson::Array(a)) => a.iter().find(|e| matches!(e, Bson::Document(d) if f.matches(d))).cloned(),
                    _ => None,
                };
                match found {
                    Some(e) => {
                        doc.insert(k.clone(), Bson::Array(vec![e]));
                    }
                    None => {
                        doc.remove(k);
                    }
                }
            }
            Node::Sub(children) => match doc.get_mut(k) {
                Some(Bson::Document(d)) => exclude_fields(d, children),
                Some(Bson::Array(arr)) => {
                    for e in arr.iter_mut() {
                        if let Bson::Document(d) = e {
                            exclude_fields(d, children);
                        }
                    }
                }
                _ => {}
            },
            Node::Include | Node::Expr(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn p(spec: Document, d: Document) -> Document {
        Projection::parse(&spec, true).unwrap().apply(&d).unwrap()
    }

    #[test]
    fn inclusion_keeps_id_and_document_order() {
        let d = doc! {"_id": 1, "a": 1, "b": {"c": 2, "d": 3}, "e": 4};
        assert_eq!(p(doc! {"e": 1, "a": 1}, d.clone()), doc! {"_id": 1, "a": 1, "e": 4});
        assert_eq!(p(doc! {"b.c": 1, "_id": 0}, d.clone()), doc! {"b": {"c": 2}});
        assert_eq!(p(doc! {"a": 1, "sum": {"$add": ["$a", "$e"]}}, d), doc! {"_id": 1, "a": 1, "sum": 5});
    }

    #[test]
    fn exclusion_and_arrays() {
        let d = doc! {"_id": 1, "a": [{"x": 1, "y": 2}, {"x": 3, "y": 4}], "b": 1};
        assert_eq!(p(doc! {"a.y": 0, "b": 0}, d.clone()), doc! {"_id": 1, "a": [{"x": 1}, {"x": 3}]});
        assert_eq!(p(doc! {"a.x": 1}, d.clone()), doc! {"_id": 1, "a": [{"x": 1}, {"x": 3}]});
        assert_eq!(p(doc! {"a": {"$slice": -1}}, d.clone()), doc! {"_id": 1, "a": [{"x": 3, "y": 4}], "b": 1});
        assert_eq!(p(doc! {"a": {"$elemMatch": {"x": 3}}}, d), doc! {"_id": 1, "a": [{"x": 3, "y": 4}]});
    }

    #[test]
    fn mixing_is_rejected() {
        assert!(Projection::parse(&doc! {"a": 1, "b": 0}, true).is_err());
        assert!(Projection::parse(&doc! {"a": 1, "_id": 0}, true).is_ok());
    }
}
