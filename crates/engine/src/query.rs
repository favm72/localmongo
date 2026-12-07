//! Query filters: parsed once into an AST, then evaluated per document.

use bson::{Bson, Document};
use regex::Regex;
use std::cmp::Ordering;

use crate::bson_cmp::{as_f64, canonical_type, compare, is_number, values_equal};
use crate::error::{MongoError, Result};
use crate::expr::{Expr, Vars, truthy};
use crate::path::{query_values, query_values_in};

#[derive(Debug, Clone)]
pub enum Filter {
    True,
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Nor(Vec<Filter>),
    Path(String, Pred),
    Expr(Box<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Debug, Clone)]
pub enum Pred {
    Eq(Bson),
    Ne(Bson),
    Cmp(CmpOp, Bson),
    In(Vec<InItem>),
    Nin(Vec<InItem>),
    Exists(bool),
    Type(Vec<TypeSel>),
    Regex(Re),
    Mod(i64, i64),
    Size(usize),
    All(Vec<Pred>),
    ElemMatch(Box<ElemMatch>),
    Not(Box<Pred>),
    And(Vec<Pred>),
}

#[derive(Debug, Clone)]
pub enum InItem {
    Value(Bson),
    Regex(Re),
}

#[derive(Debug, Clone)]
pub enum ElemMatch {
    /// `{$elemMatch: {$gt: 1, $lt: 5}}`: the element itself is tested.
    Value(Pred),
    /// `{$elemMatch: {score: {$gt: 5}}}`: the element is a document tested by a filter.
    Doc(Filter),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeSel {
    Code(i32),
    Number,
}

/// A compiled regular expression plus its original source (needed for equality with stored regexes).
#[derive(Debug, Clone)]
pub struct Re {
    pub regex: Regex,
    pub pattern: String,
    pub options: String,
}

impl Re {
    pub fn new(pattern: &str, options: &str) -> Result<Re> {
        let mut flags = String::new();
        for c in options.chars() {
            match c {
                'i' | 'm' | 's' | 'x' => flags.push(c),
                'u' | 'l' => {}
                other => return Err(MongoError::bad_value(format!("invalid flag in regex options: {other}"))),
            }
        }
        let src = if flags.is_empty() { pattern.to_string() } else { format!("(?{flags}){pattern}") };
        let regex =
            Regex::new(&src).map_err(|e| MongoError::bad_value(format!("Regular expression is invalid: {e}")))?;
        Ok(Re { regex, pattern: pattern.to_string(), options: options.to_string() })
    }

    pub fn matches_value(&self, v: &Bson) -> bool {
        match v {
            Bson::String(s) | Bson::Symbol(s) => self.regex.is_match(s),
            Bson::RegularExpression(r) => r.pattern.as_str() == self.pattern && r.options.as_str() == self.options,
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------------------------

impl Filter {
    pub fn parse(doc: &Document) -> Result<Filter> {
        let mut parts = Vec::new();
        for (k, v) in doc {
            match k.as_str() {
                "$and" | "$or" | "$nor" => {
                    let Bson::Array(arr) = v else {
                        return Err(MongoError::bad_value(format!("{k} must be an array")));
                    };
                    if arr.is_empty() {
                        return Err(MongoError::bad_value(format!("{k}/$or/$nor entries need to be full objects")));
                    }
                    let mut subs = Vec::with_capacity(arr.len());
                    for e in arr {
                        let Bson::Document(d) = e else {
                            return Err(MongoError::bad_value(format!("{k} argument's entries must be objects")));
                        };
                        subs.push(Filter::parse(d)?);
                    }
                    parts.push(match k.as_str() {
                        "$and" => Filter::And(subs),
                        "$or" => Filter::Or(subs),
                        _ => Filter::Nor(subs),
                    });
                }
                "$expr" => parts.push(Filter::Expr(Box::new(Expr::parse(v)?))),
                "$comment" => {}
                _ if k.starts_with('$') => {
                    return Err(MongoError::bad_value(format!("unknown top level operator: {k}")));
                }
                _ => parts.push(Filter::Path(k.clone(), parse_value_pred(v)?)),
            }
        }
        Ok(match parts.len() {
            0 => Filter::True,
            1 => parts.pop().unwrap(),
            _ => Filter::And(parts),
        })
    }

    pub fn is_true(&self) -> bool {
        matches!(self, Filter::True)
    }

    /// Evaluates the filter against a document.
    pub fn matches(&self, doc: &Document) -> bool {
        match self {
            Filter::True => true,
            Filter::And(fs) => fs.iter().all(|f| f.matches(doc)),
            Filter::Or(fs) => fs.iter().any(|f| f.matches(doc)),
            Filter::Nor(fs) => !fs.iter().any(|f| f.matches(doc)),
            Filter::Path(path, pred) => pred.eval(&query_values(doc, path)),
            Filter::Expr(e) => {
                let vars = Vars::new(doc);
                e.eval(&Bson::Document(doc.clone()), &vars).map(|v| truthy(&v)).unwrap_or(false)
            }
        }
    }

    /// Equality predicates usable to seed an upserted document (`{a: 1, "b.c": 2, $and: [...]}`).
    pub fn equality_fields(&self, out: &mut Vec<(String, Bson)>) {
        match self {
            Filter::And(fs) => fs.iter().for_each(|f| f.equality_fields(out)),
            Filter::Path(p, Pred::Eq(v)) => out.push((p.clone(), v.clone())),
            Filter::Path(p, Pred::And(ps)) => {
                for pr in ps {
                    if let Pred::Eq(v) = pr {
                        out.push((p.clone(), v.clone()));
                    }
                }
            }
            Filter::Path(p, Pred::In(items)) if items.len() == 1 => {
                if let InItem::Value(v) = &items[0] {
                    out.push((p.clone(), v.clone()));
                }
            }
            _ => {}
        }
    }

    /// Top-level path predicates (the conjunction members), used by the index planner and the
    /// positional `$` operator.
    pub fn top_level_preds(&self) -> Vec<(&str, &Pred)> {
        match self {
            Filter::Path(p, pred) => vec![(p.as_str(), pred)],
            Filter::And(fs) => fs.iter().flat_map(|f| f.top_level_preds()).collect(),
            _ => vec![],
        }
    }
}

fn is_operator_doc(d: &Document) -> bool {
    d.keys().next().is_some_and(|k| k.starts_with('$'))
}

fn parse_value_pred(v: &Bson) -> Result<Pred> {
    match v {
        Bson::Document(d) if is_operator_doc(d) => parse_operator_doc(d),
        Bson::RegularExpression(r) => Ok(Pred::Regex(Re::new(r.pattern.as_str(), r.options.as_str())?)),
        other => Ok(Pred::Eq(other.clone())),
    }
}

fn parse_operator_doc(d: &Document) -> Result<Pred> {
    let mut preds = Vec::new();
    let options = match d.get("$options") {
        Some(Bson::String(s)) => Some(s.clone()),
        Some(_) => return Err(MongoError::bad_value("$options has to be a string")),
        None => None,
    };
    for (op, arg) in d {
        let p = match op.as_str() {
            "$eq" => Pred::Eq(arg.clone()),
            "$ne" => Pred::Ne(arg.clone()),
            "$gt" => Pred::Cmp(CmpOp::Gt, arg.clone()),
            "$gte" => Pred::Cmp(CmpOp::Gte, arg.clone()),
            "$lt" => Pred::Cmp(CmpOp::Lt, arg.clone()),
            "$lte" => Pred::Cmp(CmpOp::Lte, arg.clone()),
            "$in" => Pred::In(parse_in_list(arg, "$in")?),
            "$nin" => Pred::Nin(parse_in_list(arg, "$nin")?),
            "$exists" => Pred::Exists(truthy(arg)),
            "$type" => Pred::Type(parse_types(arg)?),
            "$regex" => {
                let (pattern, mut opts) = match arg {
                    Bson::String(s) => (s.clone(), String::new()),
                    Bson::RegularExpression(r) => (r.pattern.as_str().to_string(), r.options.as_str().to_string()),
                    _ => return Err(MongoError::bad_value("$regex has to be a string")),
                };
                if let Some(o) = &options {
                    opts = o.clone();
                }
                Pred::Regex(Re::new(&pattern, &opts)?)
            }
            "$options" => {
                if !d.contains_key("$regex") {
                    return Err(MongoError::bad_value("$options needs a $regex"));
                }
                continue;
            }
            "$mod" => {
                let arr = match arg {
                    Bson::Array(a) if a.len() == 2 => a,
                    _ => return Err(MongoError::bad_value("malformed mod, needs to be an array of 2 numbers")),
                };
                let (Some(dv), Some(rv)) = (as_f64(&arr[0]), as_f64(&arr[1])) else {
                    return Err(MongoError::bad_value("malformed mod, divisor and remainder must be numbers"));
                };
                if dv as i64 == 0 {
                    return Err(MongoError::bad_value("divisor cannot be 0"));
                }
                Pred::Mod(dv as i64, rv as i64)
            }
            "$size" => match as_f64(arg) {
                Some(n) if n >= 0.0 && n.fract() == 0.0 => Pred::Size(n as usize),
                _ => return Err(MongoError::bad_value("$size needs a non-negative integer")),
            },
            "$all" => {
                let Bson::Array(arr) = arg else {
                    return Err(MongoError::bad_value("$all needs an array"));
                };
                let mut items = Vec::new();
                for e in arr {
                    items.push(match e {
                        Bson::Document(ed) if ed.contains_key("$elemMatch") => parse_operator_doc(ed)?,
                        Bson::RegularExpression(r) => Pred::Regex(Re::new(r.pattern.as_str(), r.options.as_str())?),
                        other => Pred::Eq(other.clone()),
                    });
                }
                Pred::All(items)
            }
            "$elemMatch" => {
                let Bson::Document(inner) = arg else {
                    return Err(MongoError::bad_value("$elemMatch needs an Object"));
                };
                let first = inner.keys().next().map(String::as_str).unwrap_or("");
                let value_form = first.starts_with('$') && !matches!(first, "$and" | "$or" | "$nor" | "$expr");
                Pred::ElemMatch(Box::new(if value_form {
                    ElemMatch::Value(parse_operator_doc(inner)?)
                } else {
                    ElemMatch::Doc(Filter::parse(inner)?)
                }))
            }
            "$not" => match arg {
                Bson::Document(inner) if is_operator_doc(inner) => Pred::Not(Box::new(parse_operator_doc(inner)?)),
                Bson::RegularExpression(r) => {
                    Pred::Not(Box::new(Pred::Regex(Re::new(r.pattern.as_str(), r.options.as_str())?)))
                }
                _ => return Err(MongoError::bad_value("$not needs a regex or a document")),
            },
            "$comment" => continue,
            other => return Err(MongoError::bad_value(format!("unknown operator: {other}"))),
        };
        preds.push(p);
    }
    Ok(if preds.len() == 1 { preds.pop().unwrap() } else { Pred::And(preds) })
}

fn parse_in_list(arg: &Bson, op: &str) -> Result<Vec<InItem>> {
    let Bson::Array(arr) = arg else {
        return Err(MongoError::bad_value(format!("{op} needs an array")));
    };
    arr.iter()
        .map(|e| match e {
            Bson::RegularExpression(r) => Ok(InItem::Regex(Re::new(r.pattern.as_str(), r.options.as_str())?)),
            Bson::Document(d) if is_operator_doc(d) => Err(MongoError::bad_value(format!("cannot nest $ under {op}"))),
            other => Ok(InItem::Value(other.clone())),
        })
        .collect()
}

fn parse_types(arg: &Bson) -> Result<Vec<TypeSel>> {
    let one = |v: &Bson| -> Result<TypeSel> {
        match v {
            Bson::String(s) => {
                type_alias(s).ok_or_else(|| MongoError::bad_value(format!("Unknown type name alias: {s}")))
            }
            other => match as_f64(other) {
                Some(n) => Ok(TypeSel::Code(n as i32)),
                None => Err(MongoError::bad_value("type must be represented as a number or a string")),
            },
        }
    };
    match arg {
        Bson::Array(arr) => arr.iter().map(one).collect(),
        other => Ok(vec![one(other)?]),
    }
}

pub fn type_alias(s: &str) -> Option<TypeSel> {
    Some(TypeSel::Code(match s {
        "double" => 1,
        "string" => 2,
        "object" => 3,
        "array" => 4,
        "binData" => 5,
        "undefined" => 6,
        "objectId" => 7,
        "bool" => 8,
        "date" => 9,
        "null" => 10,
        "regex" => 11,
        "dbPointer" => 12,
        "javascript" => 13,
        "symbol" => 14,
        "javascriptWithScope" => 15,
        "int" => 16,
        "timestamp" => 17,
        "long" => 18,
        "decimal" => 19,
        "minKey" => -1,
        "maxKey" => 127,
        "number" => return Some(TypeSel::Number),
        _ => return None,
    }))
}

pub fn bson_type_code(v: &Bson) -> i32 {
    match v {
        Bson::Double(_) => 1,
        Bson::String(_) => 2,
        Bson::Document(_) => 3,
        Bson::Array(_) => 4,
        Bson::Binary(_) => 5,
        Bson::Undefined => 6,
        Bson::ObjectId(_) => 7,
        Bson::Boolean(_) => 8,
        Bson::DateTime(_) => 9,
        Bson::Null => 10,
        Bson::RegularExpression(_) => 11,
        Bson::DbPointer(_) => 12,
        Bson::JavaScriptCode(_) => 13,
        Bson::Symbol(_) => 14,
        Bson::JavaScriptCodeWithScope(_) => 15,
        Bson::Int32(_) => 16,
        Bson::Timestamp(_) => 17,
        Bson::Int64(_) => 18,
        Bson::Decimal128(_) => 19,
        Bson::MinKey => -1,
        Bson::MaxKey => 127,
    }
}

// ---------------------------------------------------------------------------------------------
// Evaluation
// ---------------------------------------------------------------------------------------------

/// Applies `f` to a value and, if the value is an array, to each of its elements.
fn any_expanded(v: &Bson, f: &impl Fn(&Bson) -> bool) -> bool {
    if f(v) {
        return true;
    }
    if let Bson::Array(arr) = v {
        return arr.iter().any(f);
    }
    false
}

fn cmp_matches(x: &Bson, op: CmpOp, v: &Bson) -> bool {
    let cross_ok = matches!(v, Bson::MinKey | Bson::MaxKey);
    if !cross_ok && canonical_type(x) != canonical_type(v) {
        return false;
    }
    let o = compare(x, v);
    match op {
        CmpOp::Gt => o == Ordering::Greater,
        CmpOp::Gte => o != Ordering::Less,
        CmpOp::Lt => o == Ordering::Less,
        CmpOp::Lte => o != Ordering::Greater,
    }
}

fn type_matches(x: &Bson, sels: &[TypeSel]) -> bool {
    sels.iter().any(|s| match s {
        TypeSel::Number => is_number(x),
        TypeSel::Code(c) => bson_type_code(x) == *c,
    })
}

fn eq_matches(cands: &[Option<&Bson>], v: &Bson) -> bool {
    let null_like = matches!(v, Bson::Null);
    cands.iter().any(|c| match c {
        None => null_like,
        Some(x) => any_expanded(x, &|e| values_equal(e, v) && canonical_type(e) == canonical_type(v)),
    })
}

fn in_matches(cands: &[Option<&Bson>], items: &[InItem]) -> bool {
    items.iter().any(|it| match it {
        InItem::Value(v) => eq_matches(cands, v),
        InItem::Regex(re) => cands.iter().flatten().any(|x| any_expanded(x, &|e| re.matches_value(e))),
    })
}

impl Pred {
    /// Evaluates the predicate over the values a path reached.
    pub fn eval(&self, cands: &[Option<&Bson>]) -> bool {
        match self {
            Pred::Eq(v) => eq_matches(cands, v),
            Pred::Ne(v) => !eq_matches(cands, v),
            Pred::Cmp(op, v) => cands.iter().any(|c| match c {
                None => matches!(v, Bson::Null) && matches!(op, CmpOp::Gte | CmpOp::Lte),
                Some(x) => any_expanded(x, &|e| cmp_matches(e, *op, v)),
            }),
            Pred::In(items) => in_matches(cands, items),
            Pred::Nin(items) => !in_matches(cands, items),
            Pred::Exists(b) => cands.iter().any(|c| c.is_some()) == *b,
            Pred::Type(sels) => cands.iter().flatten().any(|x| any_expanded(x, &|e| type_matches(e, sels))),
            Pred::Regex(re) => cands.iter().flatten().any(|x| any_expanded(x, &|e| re.matches_value(e))),
            Pred::Mod(d, r) => cands
                .iter()
                .flatten()
                .any(|x| any_expanded(x, &|e| is_number(e) && as_f64(e).is_some_and(|n| (n as i64) % d == *r))),
            Pred::Size(n) => cands.iter().flatten().any(|x| matches!(x, Bson::Array(a) if a.len() == *n)),
            Pred::All(preds) => !preds.is_empty() && preds.iter().all(|p| p.eval(cands)),
            Pred::ElemMatch(em) => cands.iter().flatten().any(|x| match x {
                Bson::Array(arr) => arr.iter().any(|e| em.matches_element(e)),
                _ => false,
            }),
            Pred::Not(p) => !p.eval(cands),
            Pred::And(ps) => ps.iter().all(|p| p.eval(cands)),
        }
    }

    /// Evaluates against a single value (no path lookup).
    pub fn eval_value(&self, v: &Bson) -> bool {
        self.eval(&[Some(v)])
    }
}

impl ElemMatch {
    pub fn matches_element(&self, e: &Bson) -> bool {
        match self {
            ElemMatch::Value(p) => p.eval(&query_values_in(e, "")),
            ElemMatch::Doc(f) => matches!(e, Bson::Document(d) if f.matches(d)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn m(filter: Document, d: Document) -> bool {
        Filter::parse(&filter).unwrap().matches(&d)
    }

    #[test]
    fn equality_and_arrays() {
        assert!(m(doc! {"a": 1}, doc! {"a": 1.0}));
        assert!(m(doc! {"tags": "x"}, doc! {"tags": ["y", "x"]}));
        assert!(m(doc! {"tags": ["y", "x"]}, doc! {"tags": ["y", "x"]}));
        assert!(!m(doc! {"tags": ["x", "y"]}, doc! {"tags": ["y", "x"]}));
        assert!(m(doc! {"a.b": 2}, doc! {"a": [{"b": 1}, {"b": 2}]}));
        assert!(!m(doc! {"a": "1"}, doc! {"a": 1}));
    }

    #[test]
    fn null_matches_missing() {
        assert!(m(doc! {"a": null}, doc! {"b": 1}));
        assert!(m(doc! {"a": null}, doc! {"a": null}));
        assert!(!m(doc! {"a": {"$ne": null}}, doc! {"b": 1}));
        assert!(m(doc! {"a": {"$exists": false}}, doc! {"b": 1}));
    }

    #[test]
    fn comparisons_respect_type_brackets() {
        assert!(m(doc! {"a": {"$gt": 5}}, doc! {"a": 6.5}));
        assert!(!m(doc! {"a": {"$gt": 5}}, doc! {"a": "6"}));
        assert!(m(doc! {"a": {"$gt": 1, "$lt": 5}}, doc! {"a": [0, 7, 3]}));
        assert!(m(doc! {"a": {"$in": [1, 2]}}, doc! {"a": 2}));
        assert!(m(doc! {"a": {"$nin": [1, 2]}}, doc! {"a": 3}));
    }

    #[test]
    fn logical_operators() {
        let d = doc! {"a": 1, "b": 2};
        assert!(m(doc! {"$or": [{"a": 5}, {"b": 2}]}, d.clone()));
        assert!(!m(doc! {"$nor": [{"a": 1}]}, d.clone()));
        assert!(m(doc! {"a": {"$not": {"$gt": 3}}}, d.clone()));
        assert!(m(doc! {"$and": [{"a": 1}, {"b": {"$gte": 2}}]}, d));
    }

    #[test]
    fn array_operators() {
        let d = doc! {"a": [1, 2, 3], "r": [{"x": 1, "y": 2}, {"x": 3, "y": 4}]};
        assert!(m(doc! {"a": {"$size": 3}}, d.clone()));
        assert!(m(doc! {"a": {"$all": [3, 1]}}, d.clone()));
        assert!(m(doc! {"a": {"$elemMatch": {"$gt": 2, "$lt": 4}}}, d.clone()));
        assert!(m(doc! {"r": {"$elemMatch": {"x": 3, "y": 4}}}, d.clone()));
        assert!(!m(doc! {"r": {"$elemMatch": {"x": 1, "y": 4}}}, d));
    }

    #[test]
    fn regex_and_type() {
        let d = doc! {"name": "Alice", "n": 5i64};
        assert!(m(doc! {"name": {"$regex": "^al", "$options": "i"}}, d.clone()));
        assert!(m(
            doc! {"name": bson::Regex { pattern: "ice$".try_into().unwrap(), options: "".try_into().unwrap() }},
            d.clone()
        ));
        assert!(m(doc! {"n": {"$type": "long"}}, d.clone()));
        assert!(m(doc! {"n": {"$type": "number"}}, d.clone()));
        assert!(m(doc! {"n": {"$mod": [2, 1]}}, d));
    }

    #[test]
    fn expr_compares_fields() {
        assert!(m(doc! {"$expr": {"$gt": ["$a", "$b"]}}, doc! {"a": 5, "b": 3}));
        assert!(!m(doc! {"$expr": {"$gt": ["$a", "$b"]}}, doc! {"a": 1, "b": 3}));
    }

    #[test]
    fn unknown_operator_is_rejected() {
        assert!(Filter::parse(&doc! {"a": {"$foo": 1}}).is_err());
        assert!(Filter::parse(&doc! {"$where": "1"}).is_err());
    }
}
