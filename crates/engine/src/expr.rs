//! Aggregation expressions (`$add`, `$cond`, `"$field"`, ...), used by `$project`, `$group`,
//! `$addFields`, `$expr` and pipeline-style updates.
//!
//! A missing value is represented as `Bson::Undefined` while evaluating; stages drop fields whose
//! value is missing.

use bson::{Bson, DateTime, Document, oid::ObjectId};
use std::cmp::Ordering;

use crate::bson_cmp::{as_f64, as_i64, compare, is_number, values_equal};
use crate::datetime;
use crate::error::{MongoError, Result, codes, type_name};
use crate::path::expr_path_value;
use crate::query::Re;

#[derive(Debug, Clone)]
pub enum Expr {
    Lit(Bson),
    /// `"$a.b"`, relative to the current document.
    Field(Vec<String>),
    /// `"$$name.a.b"`.
    Var(String, Vec<String>),
    Obj(Vec<(String, Expr)>),
    Arr(Vec<Expr>),
    Op(Box<OpExpr>),
}

#[derive(Debug, Clone)]
pub struct OpExpr {
    pub name: String,
    pub args: Vec<Expr>,
    pub named: Vec<(String, Expr)>,
}

impl OpExpr {
    fn arg(&self, key: &str) -> Option<&Expr> {
        self.named.iter().find(|(k, _)| k == key).map(|(_, e)| e)
    }
}

/// Operators whose argument is a document of named arguments.
const NAMED_ARG_OPS: &[&str] = &[
    "$cond",
    "$switch",
    "$filter",
    "$map",
    "$reduce",
    "$let",
    "$dateToString",
    "$dateFromString",
    "$regexMatch",
    "$regexFind",
    "$regexFindAll",
    "$trim",
    "$ltrim",
    "$rtrim",
    "$replaceOne",
    "$replaceAll",
    "$sortArray",
    "$getField",
    "$dateAdd",
    "$dateSubtract",
    "$dateDiff",
    "$convert",
    "$firstN",
    "$lastN",
    "$year",
    "$month",
    "$dayOfMonth",
    "$hour",
    "$minute",
    "$second",
    "$millisecond",
    "$dayOfWeek",
    "$dayOfYear",
    "$week",
];

const KNOWN_OPS: &[&str] = &[
    "$abs",
    "$add",
    "$subtract",
    "$multiply",
    "$divide",
    "$mod",
    "$ceil",
    "$floor",
    "$round",
    "$trunc",
    "$sqrt",
    "$pow",
    "$exp",
    "$ln",
    "$log10",
    "$eq",
    "$ne",
    "$gt",
    "$gte",
    "$lt",
    "$lte",
    "$cmp",
    "$and",
    "$or",
    "$not",
    "$cond",
    "$ifNull",
    "$switch",
    "$concat",
    "$toLower",
    "$toUpper",
    "$substr",
    "$substrBytes",
    "$substrCP",
    "$strLenCP",
    "$strLenBytes",
    "$split",
    "$trim",
    "$ltrim",
    "$rtrim",
    "$indexOfCP",
    "$strcasecmp",
    "$regexMatch",
    "$regexFind",
    "$regexFindAll",
    "$replaceOne",
    "$replaceAll",
    "$size",
    "$arrayElemAt",
    "$first",
    "$last",
    "$filter",
    "$map",
    "$reduce",
    "$in",
    "$slice",
    "$concatArrays",
    "$isArray",
    "$indexOfArray",
    "$reverseArray",
    "$range",
    "$setUnion",
    "$setIntersection",
    "$setDifference",
    "$setIsSubset",
    "$setEquals",
    "$anyElementTrue",
    "$allElementsTrue",
    "$arrayToObject",
    "$objectToArray",
    "$mergeObjects",
    "$sortArray",
    "$sum",
    "$avg",
    "$min",
    "$max",
    "$type",
    "$toString",
    "$toInt",
    "$toLong",
    "$toDouble",
    "$toDecimal",
    "$toBool",
    "$toObjectId",
    "$toDate",
    "$convert",
    "$isNumber",
    "$year",
    "$month",
    "$dayOfMonth",
    "$hour",
    "$minute",
    "$second",
    "$millisecond",
    "$dayOfWeek",
    "$dayOfYear",
    "$week",
    "$dateToString",
    "$dateFromString",
    "$dateAdd",
    "$dateSubtract",
    "$dateDiff",
    "$getField",
    "$let",
    "$literal",
    "$rand",
    "$meta",
    "$firstN",
    "$lastN",
    "$zip",
];

impl Expr {
    pub fn parse(v: &Bson) -> Result<Expr> {
        match v {
            Bson::String(s) if s.starts_with("$$") => {
                let mut parts = s[2..].split('.').map(str::to_string);
                let name = parts.next().unwrap_or_default();
                if name.is_empty() {
                    return Err(MongoError::failed_to_parse("empty variable name"));
                }
                Ok(Expr::Var(name, parts.collect()))
            }
            Bson::String(s) if s.starts_with('$') => {
                if s.len() == 1 {
                    return Err(MongoError::new(16872, "'$' by itself is not a valid FieldPath"));
                }
                Ok(Expr::Field(s[1..].split('.').map(str::to_string).collect()))
            }
            Bson::Array(arr) => Ok(Expr::Arr(arr.iter().map(Expr::parse).collect::<Result<_>>()?)),
            Bson::Document(d) => Self::parse_doc(d),
            other => Ok(Expr::Lit(other.clone())),
        }
    }

    fn parse_doc(d: &Document) -> Result<Expr> {
        let first = d.keys().next();
        match first {
            Some(k) if k.starts_with('$') => {
                if d.len() != 1 {
                    return Err(MongoError::new(
                        15983,
                        format!(
                            "an expression specification must contain exactly one field, the name of the expression. Found {} fields in {d}",
                            d.len()
                        ),
                    ));
                }
                let (name, arg) = d.iter().next().unwrap();
                if name == "$literal" {
                    return Ok(Expr::Lit(arg.clone()));
                }
                if !KNOWN_OPS.contains(&name.as_str()) {
                    return Err(MongoError::new(
                        codes::INVALID_PIPELINE_OPERATOR,
                        format!("Unrecognized expression '{name}'"),
                    ));
                }
                let mut op = OpExpr { name: name.clone(), args: vec![], named: vec![] };
                match arg {
                    Bson::Document(ad) if NAMED_ARG_OPS.contains(&name.as_str()) && !is_expr_doc(ad) => {
                        for (k, v) in ad {
                            op.named.push((k.clone(), Expr::parse(v)?));
                        }
                    }
                    Bson::Array(arr) => {
                        op.args = arr.iter().map(Expr::parse).collect::<Result<_>>()?;
                    }
                    other => op.args.push(Expr::parse(other)?),
                }
                Ok(Expr::Op(Box::new(op)))
            }
            _ => {
                let mut fields = Vec::with_capacity(d.len());
                for (k, v) in d {
                    if k.starts_with('$') {
                        return Err(MongoError::new(
                            16410,
                            format!("FieldPath field names may not start with '$'. Got '{k}'"),
                        ));
                    }
                    fields.push((k.clone(), Expr::parse(v)?));
                }
                Ok(Expr::Obj(fields))
            }
        }
    }

    /// Whether this expression is a constant (no field paths or variables).
    pub fn is_const(&self) -> bool {
        match self {
            Expr::Lit(_) => true,
            Expr::Field(_) | Expr::Var(..) => false,
            Expr::Obj(fs) => fs.iter().all(|(_, e)| e.is_const()),
            Expr::Arr(es) => es.iter().all(Expr::is_const),
            Expr::Op(op) => {
                op.name != "$rand" && op.args.iter().chain(op.named.iter().map(|(_, e)| e)).all(Expr::is_const)
            }
        }
    }

    pub fn eval(&self, current: &Bson, vars: &Vars) -> Result<Bson> {
        match self {
            Expr::Lit(v) => Ok(v.clone()),
            Expr::Field(parts) => Ok(expr_path_value(current, parts)),
            Expr::Var(name, parts) => {
                let base = match name.as_str() {
                    "ROOT" => Bson::Document(vars.root.clone()),
                    "CURRENT" => current.clone(),
                    "NOW" => Bson::DateTime(DateTime::now()),
                    "REMOVE" => return Ok(Bson::Undefined),
                    other => vars
                        .get(other)
                        .cloned()
                        .ok_or_else(|| MongoError::new(17276, format!("Use of undefined variable: {other}")))?,
                };
                Ok(expr_path_value(&base, parts))
            }
            Expr::Obj(fields) => {
                let mut out = Document::new();
                for (k, e) in fields {
                    let v = e.eval(current, vars)?;
                    if !matches!(v, Bson::Undefined) {
                        out.insert(k.clone(), v);
                    }
                }
                Ok(Bson::Document(out))
            }
            Expr::Arr(items) => {
                let mut out = Vec::with_capacity(items.len());
                for e in items {
                    let v = e.eval(current, vars)?;
                    out.push(if matches!(v, Bson::Undefined) { Bson::Null } else { v });
                }
                Ok(Bson::Array(out))
            }
            Expr::Op(op) => eval_op(op, current, vars),
        }
    }
}

fn is_expr_doc(d: &Document) -> bool {
    d.len() == 1 && d.keys().next().is_some_and(|k| k.starts_with('$'))
}

/// Variable scope: `$$ROOT` plus user variables (`$let`, `$map`, `$filter`, `$reduce`).
pub struct Vars<'a> {
    pub root: &'a Document,
    parent: Option<&'a Vars<'a>>,
    bindings: Vec<(String, Bson)>,
}

impl<'a> Vars<'a> {
    pub fn new(root: &'a Document) -> Self {
        Vars { root, parent: None, bindings: vec![] }
    }

    pub fn with_bindings(root: &'a Document, bindings: Vec<(String, Bson)>) -> Self {
        Vars { root, parent: None, bindings }
    }

    pub fn child<'b>(&'b self, bindings: Vec<(String, Bson)>) -> Vars<'b> {
        Vars { root: self.root, parent: Some(self), bindings }
    }

    pub fn get(&self, name: &str) -> Option<&Bson> {
        self.bindings
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v)
            .or_else(|| self.parent.and_then(|p| p.get(name)))
    }
}

/// MongoDB truthiness: false, null, missing and numeric zero are false; everything else is true.
pub fn truthy(v: &Bson) -> bool {
    match v {
        Bson::Boolean(b) => *b,
        Bson::Null | Bson::Undefined => false,
        Bson::Int32(i) => *i != 0,
        Bson::Int64(i) => *i != 0,
        Bson::Double(f) => *f != 0.0,
        Bson::Decimal128(_) => as_f64(v).is_some_and(|f| f != 0.0),
        _ => true,
    }
}

fn is_nullish(v: &Bson) -> bool {
    matches!(v, Bson::Null | Bson::Undefined)
}

fn err(code: i32, msg: impl Into<String>) -> MongoError {
    MongoError::new(code, msg)
}

// ---------------------------------------------------------------------------------------------
// Numeric helpers
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum ArOp {
    Add,
    Sub,
    Mul,
}

/// int32 op int32 stays int32 unless it overflows; int64 widens to double on overflow.
fn arith(a: &Bson, b: &Bson, op: ArOp) -> Option<Bson> {
    let int = |v: &Bson| match v {
        Bson::Int32(i) => Some((*i as i128, true)),
        Bson::Int64(i) => Some((*i as i128, false)),
        _ => None,
    };
    if let (Some((x, x32)), Some((y, y32))) = (int(a), int(b)) {
        let r = match op {
            ArOp::Add => x + y,
            ArOp::Sub => x - y,
            ArOp::Mul => x * y,
        };
        if x32 && y32 && r >= i32::MIN as i128 && r <= i32::MAX as i128 {
            return Some(Bson::Int32(r as i32));
        }
        if r >= i64::MIN as i128 && r <= i64::MAX as i128 {
            return Some(Bson::Int64(r as i64));
        }
        return Some(Bson::Double(r as f64));
    }
    let (x, y) = (as_f64(a)?, as_f64(b)?);
    Some(Bson::Double(match op {
        ArOp::Add => x + y,
        ArOp::Sub => x - y,
        ArOp::Mul => x * y,
    }))
}

pub fn add_values(a: &Bson, b: &Bson) -> Option<Bson> {
    arith(a, b, ArOp::Add)
}

pub fn mul_values(a: &Bson, b: &Bson) -> Option<Bson> {
    arith(a, b, ArOp::Mul)
}

fn int_result(f: f64, like: &Bson) -> Bson {
    match like {
        Bson::Int32(_) if f >= i32::MIN as f64 && f <= i32::MAX as f64 => Bson::Int32(f as i32),
        Bson::Int32(_) | Bson::Int64(_) => Bson::Int64(f as i64),
        _ => Bson::Double(f),
    }
}

fn need_num(op: &str, v: &Bson) -> Result<f64> {
    as_f64(v).ok_or_else(|| err(28765, format!("{op} only supports numeric types, not {}", type_name(v))))
}

fn date_millis(v: &Bson) -> Option<i64> {
    match v {
        Bson::DateTime(d) => Some(d.timestamp_millis()),
        Bson::ObjectId(o) => Some(o.timestamp().timestamp_millis()),
        Bson::Timestamp(t) => Some(t.time as i64 * 1000),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------
// Conversions
// ---------------------------------------------------------------------------------------------

pub fn to_string_value(v: &Bson) -> Option<String> {
    Some(match v {
        Bson::String(s) | Bson::Symbol(s) => s.clone(),
        Bson::Int32(i) => i.to_string(),
        Bson::Int64(i) => i.to_string(),
        Bson::Double(f) => fmt_double(*f),
        Bson::Decimal128(d) => d.to_string(),
        Bson::Boolean(b) => b.to_string(),
        Bson::ObjectId(o) => o.to_hex(),
        Bson::DateTime(d) => datetime::format(d.timestamp_millis(), "%Y-%m-%dT%H:%M:%S.%LZ"),
        _ => return None,
    })
}

fn fmt_double(f: f64) -> String {
    if f.fract() == 0.0 && f.abs() < 1e15 { format!("{}", f as i64) } else { f.to_string() }
}

fn convert(v: &Bson, to: &str) -> Result<Bson> {
    let fail =
        || err(241, format!("Unsupported conversion from {} to {to} in $convert with no onError value", type_name(v)));
    if is_nullish(v) {
        return Ok(Bson::Null);
    }
    Ok(match to {
        "string" => Bson::String(to_string_value(v).ok_or_else(fail)?),
        "int" | "long" => {
            let n: i64 = match v {
                Bson::Boolean(b) => *b as i64,
                Bson::String(s) => s.trim().parse::<i64>().map_err(|_| fail())?,
                Bson::DateTime(d) if to == "long" => d.timestamp_millis(),
                other => {
                    let f = as_f64(other).ok_or_else(fail)?;
                    if !f.is_finite() {
                        return Err(fail());
                    }
                    f.trunc() as i64
                }
            };
            if to == "int" { Bson::Int32(i32::try_from(n).map_err(|_| fail())?) } else { Bson::Int64(n) }
        }
        "double" | "decimal" => {
            let f = match v {
                Bson::Boolean(b) => *b as i64 as f64,
                Bson::String(s) => s.trim().parse::<f64>().map_err(|_| fail())?,
                Bson::DateTime(d) => d.timestamp_millis() as f64,
                other => as_f64(other).ok_or_else(fail)?,
            };
            if to == "decimal" { Bson::Decimal128(fmt_double(f).parse().map_err(|_| fail())?) } else { Bson::Double(f) }
        }
        "bool" => Bson::Boolean(truthy(v)),
        "objectId" => match v {
            Bson::ObjectId(o) => Bson::ObjectId(*o),
            Bson::String(s) => Bson::ObjectId(ObjectId::parse_str(s).map_err(|_| fail())?),
            _ => return Err(fail()),
        },
        "date" => match v {
            Bson::String(s) => Bson::DateTime(DateTime::from_millis(datetime::parse_iso(s).ok_or_else(fail)?)),
            Bson::Int64(i) => Bson::DateTime(DateTime::from_millis(*i)),
            Bson::Double(f) => Bson::DateTime(DateTime::from_millis(*f as i64)),
            other => Bson::DateTime(DateTime::from_millis(date_millis(other).ok_or_else(fail)?)),
        },
        _ => return Err(err(codes::BAD_VALUE, format!("Unknown type name: {to}"))),
    })
}

fn type_code_name(code: i32) -> &'static str {
    match code {
        1 => "double",
        2 => "string",
        3 => "object",
        4 => "array",
        5 => "binData",
        7 => "objectId",
        8 => "bool",
        9 => "date",
        10 => "null",
        16 => "int",
        18 => "long",
        19 => "decimal",
        _ => "",
    }
}

// ---------------------------------------------------------------------------------------------
// Operator evaluation
// ---------------------------------------------------------------------------------------------

fn eval_args(op: &OpExpr, cur: &Bson, vars: &Vars) -> Result<Vec<Bson>> {
    op.args.iter().map(|e| e.eval(cur, vars)).collect()
}

fn need_args(op: &OpExpr, args: &[Bson], n: usize) -> Result<()> {
    if args.len() != n {
        return Err(err(
            16020,
            format!("Expression {} takes exactly {n} arguments. {} were passed in.", op.name, args.len()),
        ));
    }
    Ok(())
}

fn named(op: &OpExpr, key: &str, cur: &Bson, vars: &Vars) -> Result<Bson> {
    match op.arg(key) {
        Some(e) => e.eval(cur, vars),
        None => Ok(Bson::Undefined),
    }
}

fn string_arg(op: &str, v: &Bson) -> Result<String> {
    match v {
        Bson::String(s) => Ok(s.clone()),
        Bson::Null | Bson::Undefined => Ok(String::new()),
        other => to_string_value(other)
            .ok_or_else(|| err(16007, format!("{op} requires a string argument, found: {}", type_name(other)))),
    }
}

fn array_arg<'v>(op: &str, v: &'v Bson) -> Result<&'v Vec<Bson>> {
    match v {
        Bson::Array(a) => Ok(a),
        other => Err(err(28664, format!("{op} requires an array argument, found: {}", type_name(other)))),
    }
}

fn collection_for_accum(args: &[Bson]) -> Vec<Bson> {
    if args.len() == 1
        && let Bson::Array(a) = &args[0]
    {
        return a.clone();
    }
    args.to_vec()
}

/// The `$sum` / `$avg` / `$min` / `$max` reductions over a list (shared with `$group`).
pub fn sum_values(values: &[Bson]) -> Bson {
    let mut acc = Bson::Int32(0);
    for v in values {
        if is_number(v) {
            acc = add_values(&acc, v).unwrap_or(acc);
        }
    }
    acc
}

pub fn avg_values(values: &[Bson]) -> Bson {
    let nums: Vec<f64> = values.iter().filter(|v| is_number(v)).filter_map(as_f64).collect();
    if nums.is_empty() { Bson::Null } else { Bson::Double(nums.iter().sum::<f64>() / nums.len() as f64) }
}

pub fn min_max_values(values: &[Bson], want: Ordering) -> Bson {
    values
        .iter()
        .filter(|v| !is_nullish(v))
        .fold(None::<&Bson>, |best, v| match best {
            Some(b) if compare(v, b) != want => Some(b),
            _ => Some(v),
        })
        .cloned()
        .unwrap_or(Bson::Null)
}

fn eval_op(op: &OpExpr, cur: &Bson, vars: &Vars) -> Result<Bson> {
    let name = op.name.as_str();
    match name {
        // ----- control flow & variables (lazy argument evaluation) -----
        "$cond" => {
            let (c, t, e) = if op.args.len() == 3 {
                (&op.args[0], &op.args[1], &op.args[2])
            } else {
                match (op.arg("if"), op.arg("then"), op.arg("else")) {
                    (Some(c), Some(t), Some(e)) => (c, t, e),
                    _ => return Err(err(17080, "Missing 'if', 'then' or 'else' parameter to $cond")),
                }
            };
            if truthy(&c.eval(cur, vars)?) { t.eval(cur, vars) } else { e.eval(cur, vars) }
        }
        "$switch" => {
            if let Some(Expr::Arr(branches)) = op.arg("branches") {
                for b in branches {
                    let Expr::Obj(fields) = b else {
                        return Err(err(40061, "$switch requires each branch be an object"));
                    };
                    let case = fields.iter().find(|(k, _)| k == "case").map(|(_, e)| e);
                    let then = fields.iter().find(|(k, _)| k == "then").map(|(_, e)| e);
                    let (Some(case), Some(then)) = (case, then) else {
                        return Err(err(40064, "$switch requires each branch have a 'case' and 'then' expression"));
                    };
                    if truthy(&case.eval(cur, vars)?) {
                        return then.eval(cur, vars);
                    }
                }
            }
            match op.arg("default") {
                Some(d) => d.eval(cur, vars),
                None => Err(err(
                    40066,
                    "$switch could not find a matching branch for an input, and no default was specified.",
                )),
            }
        }
        "$ifNull" => {
            for e in &op.args {
                let v = e.eval(cur, vars)?;
                if !is_nullish(&v) {
                    return Ok(v);
                }
            }
            Ok(Bson::Null)
        }
        "$and" => {
            for e in &op.args {
                if !truthy(&e.eval(cur, vars)?) {
                    return Ok(Bson::Boolean(false));
                }
            }
            Ok(Bson::Boolean(true))
        }
        "$or" => {
            for e in &op.args {
                if truthy(&e.eval(cur, vars)?) {
                    return Ok(Bson::Boolean(true));
                }
            }
            Ok(Bson::Boolean(false))
        }
        "$let" => {
            let Some(Expr::Obj(defs)) = op.arg("vars") else {
                return Err(err(16876, "$let requires 'vars' to be an object"));
            };
            let Some(body) = op.arg("in") else { return Err(err(16877, "Missing 'in' parameter to $let")) };
            let mut b = Vec::new();
            for (k, e) in defs {
                b.push((k.clone(), e.eval(cur, vars)?));
            }
            body.eval(cur, &vars.child(b))
        }
        "$filter" | "$map" => {
            let input = named(op, "input", cur, vars)?;
            if is_nullish(&input) {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &input)?;
            let var = match op.arg("as") {
                Some(Expr::Lit(Bson::String(s))) => s.clone(),
                _ => "this".to_string(),
            };
            let body_key = if name == "$filter" { "cond" } else { "in" };
            let Some(body) = op.arg(body_key) else {
                return Err(err(28648, format!("Missing '{body_key}' parameter to {name}")));
            };
            let limit = match named(op, "limit", cur, vars)? {
                Bson::Undefined | Bson::Null => usize::MAX,
                v => as_i64(&v)
                    .filter(|n| *n > 0)
                    .ok_or_else(|| err(327391, "$filter: limit must be a positive integer"))?
                    as usize,
            };
            let mut out = Vec::new();
            for e in arr {
                if out.len() >= limit {
                    break;
                }
                let scope = vars.child(vec![(var.clone(), e.clone())]);
                let r = body.eval(cur, &scope)?;
                if name == "$filter" {
                    if truthy(&r) {
                        out.push(e.clone());
                    }
                } else {
                    out.push(if matches!(r, Bson::Undefined) { Bson::Null } else { r });
                }
            }
            Ok(Bson::Array(out))
        }
        "$reduce" => {
            let input = named(op, "input", cur, vars)?;
            if is_nullish(&input) {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &input)?;
            let mut acc = named(op, "initialValue", cur, vars)?;
            let Some(body) = op.arg("in") else { return Err(err(40079, "Missing 'in' parameter to $reduce")) };
            for e in arr {
                let scope = vars.child(vec![("value".into(), acc.clone()), ("this".into(), e.clone())]);
                acc = body.eval(cur, &scope)?;
            }
            Ok(acc)
        }
        "$literal" => Ok(op.args.first().map(|e| e.eval(cur, vars)).transpose()?.unwrap_or(Bson::Null)),
        "$rand" => Ok(Bson::Double(rand::random::<f64>())),
        "$meta" => Ok(Bson::Null),
        _ => eval_strict(op, cur, vars),
    }
}

/// Operators whose arguments are all evaluated up front.
fn eval_strict(op: &OpExpr, cur: &Bson, vars: &Vars) -> Result<Bson> {
    let name = op.name.as_str();
    let args = eval_args(op, cur, vars)?;
    let any_null = args.iter().any(is_nullish);
    match name {
        // ----- arithmetic -----
        "$add" => {
            let mut acc = Bson::Int32(0);
            let mut date: Option<i64> = None;
            for a in &args {
                match a {
                    _ if is_nullish(a) => return Ok(Bson::Null),
                    Bson::DateTime(d) => {
                        if date.is_some() {
                            return Err(err(16612, "only one date allowed in an $add expression"));
                        }
                        date = Some(d.timestamp_millis());
                    }
                    v if is_number(v) => acc = add_values(&acc, v).unwrap(),
                    v => {
                        return Err(err(
                            16554,
                            format!("$add only supports numeric or date types, not {}", type_name(v)),
                        ));
                    }
                }
            }
            Ok(match date {
                Some(ms) => Bson::DateTime(DateTime::from_millis(ms + as_f64(&acc).unwrap_or(0.0).round() as i64)),
                None => acc,
            })
        }
        "$subtract" => {
            need_args(op, &args, 2)?;
            if any_null {
                return Ok(Bson::Null);
            }
            match (&args[0], &args[1]) {
                (Bson::DateTime(a), Bson::DateTime(b)) => Ok(Bson::Int64(a.timestamp_millis() - b.timestamp_millis())),
                (Bson::DateTime(a), n) if is_number(n) => {
                    Ok(Bson::DateTime(DateTime::from_millis(a.timestamp_millis() - as_f64(n).unwrap().round() as i64)))
                }
                (a, b) if is_number(a) && is_number(b) => Ok(arith(a, b, ArOp::Sub).unwrap()),
                (a, b) => Err(err(16556, format!("cant $subtract a {} from a {}", type_name(b), type_name(a)))),
            }
        }
        "$multiply" => {
            let mut acc = Bson::Int32(1);
            for a in &args {
                if is_nullish(a) {
                    return Ok(Bson::Null);
                }
                need_num(name, a)?;
                acc = mul_values(&acc, a).unwrap();
            }
            Ok(acc)
        }
        "$divide" => {
            need_args(op, &args, 2)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let (a, b) = (need_num(name, &args[0])?, need_num(name, &args[1])?);
            if b == 0.0 {
                return Err(err(2, "can't $divide by zero"));
            }
            Ok(Bson::Double(a / b))
        }
        "$mod" => {
            need_args(op, &args, 2)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let (a, b) = (need_num(name, &args[0])?, need_num(name, &args[1])?);
            if b == 0.0 {
                return Err(err(16610, "can't $mod by zero"));
            }
            match (as_i64(&args[0]), as_i64(&args[1]), &args[0], &args[1]) {
                (Some(x), Some(y), l, r) if !matches!(l, Bson::Double(_)) && !matches!(r, Bson::Double(_)) => {
                    let v = x % y;
                    Ok(if matches!((l, r), (Bson::Int32(_), Bson::Int32(_))) {
                        Bson::Int32(v as i32)
                    } else {
                        Bson::Int64(v)
                    })
                }
                _ => Ok(Bson::Double(a % b)),
            }
        }
        "$abs" | "$ceil" | "$floor" | "$sqrt" | "$exp" | "$ln" | "$log10" => {
            need_args(op, &args, 1)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let x = need_num(name, &args[0])?;
            Ok(match name {
                "$abs" => match &args[0] {
                    Bson::Int32(i) => i.checked_abs().map(Bson::Int32).unwrap_or(Bson::Int64((*i as i64).abs())),
                    Bson::Int64(i) => i.checked_abs().map(Bson::Int64).unwrap_or(Bson::Double((*i as f64).abs())),
                    _ => Bson::Double(x.abs()),
                },
                "$ceil" => int_result(x.ceil(), &args[0]),
                "$floor" => int_result(x.floor(), &args[0]),
                "$sqrt" => {
                    if x < 0.0 {
                        return Err(err(28714, "$sqrt's argument must be greater than or equal to 0"));
                    }
                    Bson::Double(x.sqrt())
                }
                "$exp" => Bson::Double(x.exp()),
                "$ln" => Bson::Double(x.ln()),
                _ => Bson::Double(x.log10()),
            })
        }
        "$round" | "$trunc" => {
            if args.is_empty() || any_null {
                return Ok(Bson::Null);
            }
            let x = need_num(name, &args[0])?;
            let places = args.get(1).and_then(as_i64).unwrap_or(0);
            let factor = 10f64.powi(places as i32);
            let r = if name == "$round" {
                // Banker's rounding (round half to even), as MongoDB does.
                let y = x * factor;
                let rounded = y.round();
                let adj =
                    if (y - y.trunc()).abs() == 0.5 && rounded % 2.0 != 0.0 { rounded - y.signum() } else { rounded };
                adj / factor
            } else {
                (x * factor).trunc() / factor
            };
            Ok(if places <= 0 { int_result(r, &args[0]) } else { Bson::Double(r) })
        }
        "$pow" => {
            need_args(op, &args, 2)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let (b, e) = (need_num(name, &args[0])?, need_num(name, &args[1])?);
            let r = b.powf(e);
            Ok(match (&args[0], &args[1]) {
                (Bson::Int32(_) | Bson::Int64(_), Bson::Int32(_) | Bson::Int64(_)) if e >= 0.0 => {
                    int_result(r, &args[0])
                }
                _ => Bson::Double(r),
            })
        }
        // ----- comparison -----
        "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" | "$cmp" => {
            need_args(op, &args, 2)?;
            let o = compare(&args[0], &args[1]);
            Ok(match name {
                "$eq" => Bson::Boolean(o == Ordering::Equal),
                "$ne" => Bson::Boolean(o != Ordering::Equal),
                "$gt" => Bson::Boolean(o == Ordering::Greater),
                "$gte" => Bson::Boolean(o != Ordering::Less),
                "$lt" => Bson::Boolean(o == Ordering::Less),
                "$lte" => Bson::Boolean(o != Ordering::Greater),
                _ => Bson::Int32(o as i32),
            })
        }
        "$not" => {
            need_args(op, &args, 1)?;
            Ok(Bson::Boolean(!truthy(&args[0])))
        }
        // ----- strings -----
        "$concat" => {
            let mut s = String::new();
            for a in &args {
                match a {
                    _ if is_nullish(a) => return Ok(Bson::Null),
                    Bson::String(x) => s.push_str(x),
                    other => {
                        return Err(err(16702, format!("$concat only supports strings, not {}", type_name(other))));
                    }
                }
            }
            Ok(Bson::String(s))
        }
        "$toLower" | "$toUpper" => {
            need_args(op, &args, 1)?;
            let s = string_arg(name, &args[0])?;
            Ok(Bson::String(if name == "$toLower" { s.to_lowercase() } else { s.to_uppercase() }))
        }
        "$substr" | "$substrBytes" | "$substrCP" => {
            need_args(op, &args, 3)?;
            let s = string_arg(name, &args[0])?;
            let start = as_i64(&args[1]).unwrap_or(0).max(0) as usize;
            let len = as_i64(&args[2]).unwrap_or(-1);
            if name == "$substrCP" {
                let chars: Vec<char> = s.chars().collect();
                let start = start.min(chars.len());
                let end = if len < 0 { chars.len() } else { (start + len as usize).min(chars.len()) };
                Ok(Bson::String(chars[start..end].iter().collect()))
            } else {
                let bytes = s.as_bytes();
                let start = start.min(bytes.len());
                let end = if len < 0 { bytes.len() } else { (start + len as usize).min(bytes.len()) };
                String::from_utf8(bytes[start..end].to_vec()).map(Bson::String).map_err(|_| {
                    err(28656, "$substrBytes: Invalid range, ending index is in the middle of a UTF-8 character.")
                })
            }
        }
        "$strLenCP" | "$strLenBytes" => {
            need_args(op, &args, 1)?;
            let Bson::String(s) = &args[0] else {
                return Err(err(34471, format!("{name} requires a string argument, found: {}", type_name(&args[0]))));
            };
            Ok(Bson::Int32(if name == "$strLenCP" { s.chars().count() } else { s.len() } as i32))
        }
        "$split" => {
            need_args(op, &args, 2)?;
            if is_nullish(&args[0]) {
                return Ok(Bson::Null);
            }
            match (&args[0], &args[1]) {
                (Bson::String(s), Bson::String(d)) if !d.is_empty() => {
                    Ok(Bson::Array(s.split(d.as_str()).map(|p| Bson::String(p.to_string())).collect()))
                }
                _ => Err(err(40085, "$split requires a string as the first argument and a non-empty string delimiter")),
            }
        }
        "$trim" | "$ltrim" | "$rtrim" => {
            let input = named(op, "input", cur, vars)?;
            if is_nullish(&input) {
                return Ok(Bson::Null);
            }
            let Bson::String(s) = input else {
                return Err(err(50699, format!("{name} requires its input to be a string")));
            };
            let chars = match named(op, "chars", cur, vars)? {
                Bson::String(c) => Some(c.chars().collect::<Vec<_>>()),
                _ => None,
            };
            let pred = |c: char| match &chars {
                Some(set) => set.contains(&c),
                None => c.is_whitespace() || c == '\0',
            };
            Ok(Bson::String(match name {
                "$trim" => s.trim_matches(pred).to_string(),
                "$ltrim" => s.trim_start_matches(pred).to_string(),
                _ => s.trim_end_matches(pred).to_string(),
            }))
        }
        "$indexOfCP" => {
            if args.len() < 2 {
                return Err(err(16020, "$indexOfCP needs at least 2 arguments"));
            }
            if is_nullish(&args[0]) {
                return Ok(Bson::Null);
            }
            let (Bson::String(s), Bson::String(sub)) = (&args[0], &args[1]) else {
                return Err(err(40093, "$indexOfCP requires strings"));
            };
            let chars: Vec<char> = s.chars().collect();
            let subc: Vec<char> = sub.chars().collect();
            let start = args.get(2).and_then(as_i64).unwrap_or(0).max(0) as usize;
            let end = args.get(3).and_then(as_i64).map(|e| e.max(0) as usize).unwrap_or(chars.len()).min(chars.len());
            let mut i = start;
            while i + subc.len() <= end {
                if chars[i..i + subc.len()] == subc[..] {
                    return Ok(Bson::Int32(i as i32));
                }
                i += 1;
            }
            Ok(Bson::Int32(-1))
        }
        "$strcasecmp" => {
            need_args(op, &args, 2)?;
            let (a, b) = (string_arg(name, &args[0])?.to_lowercase(), string_arg(name, &args[1])?.to_lowercase());
            Ok(Bson::Int32(a.cmp(&b) as i32))
        }
        "$regexMatch" | "$regexFind" | "$regexFindAll" => {
            let input = named(op, "input", cur, vars)?;
            let (pattern, mut opts) = match named(op, "regex", cur, vars)? {
                Bson::String(s) => (s, String::new()),
                Bson::RegularExpression(r) => (r.pattern.as_str().to_string(), r.options.as_str().to_string()),
                _ => return Err(err(51105, format!("{name} needs 'regex' to be of type string or regex"))),
            };
            if let Bson::String(o) = named(op, "options", cur, vars)? {
                opts = o;
            }
            let re = Re::new(&pattern, &opts)?;
            let Bson::String(s) = input else {
                return Ok(match name {
                    "$regexMatch" => Bson::Boolean(false),
                    "$regexFind" => Bson::Null,
                    _ => Bson::Array(vec![]),
                });
            };
            let to_doc = |caps: regex::Captures| {
                let m = caps.get(0).unwrap();
                let captures: Vec<Bson> = caps
                    .iter()
                    .skip(1)
                    .map(|c| c.map(|c| Bson::String(c.as_str().to_string())).unwrap_or(Bson::Null))
                    .collect();
                Bson::Document(bson::doc! {
                    "match": m.as_str(),
                    "idx": s[..m.start()].chars().count() as i32,
                    "captures": captures,
                })
            };
            Ok(match name {
                "$regexMatch" => Bson::Boolean(re.regex.is_match(&s)),
                "$regexFind" => re.regex.captures(&s).map(to_doc).unwrap_or(Bson::Null),
                _ => Bson::Array(re.regex.captures_iter(&s).map(to_doc).collect()),
            })
        }
        "$replaceOne" | "$replaceAll" => {
            let (input, find, repl) =
                (named(op, "input", cur, vars)?, named(op, "find", cur, vars)?, named(op, "replacement", cur, vars)?);
            if is_nullish(&input) || is_nullish(&find) || is_nullish(&repl) {
                return Ok(Bson::Null);
            }
            let (Bson::String(s), Bson::String(f), Bson::String(r)) = (&input, &find, &repl) else {
                return Err(err(51746, format!("{name} requires that 'input', 'find' and 'replacement' be strings")));
            };
            Ok(Bson::String(if name == "$replaceOne" {
                s.replacen(f.as_str(), r, 1)
            } else {
                s.replace(f.as_str(), r)
            }))
        }
        // ----- arrays -----
        "$size" => {
            need_args(op, &args, 1)?;
            match &args[0] {
                Bson::Array(a) => Ok(Bson::Int32(a.len() as i32)),
                other => Err(err(
                    17124,
                    format!("The argument to $size must be an array. Type of the argument was: {}", type_name(other)),
                )),
            }
        }
        "$arrayElemAt" => {
            need_args(op, &args, 2)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &args[0])?;
            let idx =
                as_i64(&args[1]).ok_or_else(|| err(28690, "$arrayElemAt's second argument must be a numeric value"))?;
            let i = if idx < 0 { arr.len() as i64 + idx } else { idx };
            Ok(if i < 0 { Bson::Undefined } else { arr.get(i as usize).cloned().unwrap_or(Bson::Undefined) })
        }
        "$first" | "$last" => {
            need_args(op, &args, 1)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &args[0])?;
            let v = if name == "$first" { arr.first() } else { arr.last() };
            Ok(v.cloned().unwrap_or(Bson::Undefined))
        }
        "$firstN" | "$lastN" => {
            let input = named(op, "input", cur, vars)?;
            let n = as_i64(&named(op, "n", cur, vars)?)
                .filter(|n| *n > 0)
                .ok_or_else(|| err(5787902, format!("{name}: 'n' must be a positive integer")))?
                as usize;
            let arr = array_arg(name, &input)?;
            Ok(Bson::Array(if name == "$firstN" {
                arr.iter().take(n).cloned().collect()
            } else {
                arr[arr.len().saturating_sub(n)..].to_vec()
            }))
        }
        "$in" => {
            need_args(op, &args, 2)?;
            let arr = match &args[1] {
                Bson::Array(a) => a,
                other => {
                    return Err(err(
                        40081,
                        format!("$in requires an array as a second argument, found: {}", type_name(other)),
                    ));
                }
            };
            Ok(Bson::Boolean(arr.iter().any(|e| values_equal(e, &args[0]))))
        }
        "$slice" => {
            if args.len() < 2 || any_null {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &args[0])?;
            let len = arr.len() as i64;
            let (start, count) = if args.len() == 2 {
                let n = as_i64(&args[1]).unwrap_or(0);
                if n >= 0 { (0, n) } else { ((len + n).max(0), -n) }
            } else {
                let p = as_i64(&args[1]).unwrap_or(0);
                let start = if p < 0 { (len + p).max(0) } else { p.min(len) };
                (start, as_i64(&args[2]).unwrap_or(0).max(0))
            };
            let end = (start + count).min(len);
            Ok(Bson::Array(arr[start as usize..end.max(start) as usize].to_vec()))
        }
        "$concatArrays" => {
            let mut out = Vec::new();
            for a in &args {
                match a {
                    _ if is_nullish(a) => return Ok(Bson::Null),
                    Bson::Array(x) => out.extend(x.iter().cloned()),
                    other => {
                        return Err(err(
                            28664,
                            format!("$concatArrays only supports arrays, not {}", type_name(other)),
                        ));
                    }
                }
            }
            Ok(Bson::Array(out))
        }
        "$isArray" => Ok(Bson::Boolean(matches!(args.first(), Some(Bson::Array(_))))),
        "$indexOfArray" => {
            if args.len() < 2 {
                return Err(err(28667, "$indexOfArray needs at least 2 arguments"));
            }
            if is_nullish(&args[0]) {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &args[0])?;
            let start = args.get(2).and_then(as_i64).unwrap_or(0).max(0) as usize;
            let end = args.get(3).and_then(as_i64).map(|e| e.max(0) as usize).unwrap_or(arr.len()).min(arr.len());
            Ok(Bson::Int32((start..end).find(|i| values_equal(&arr[*i], &args[1])).map(|i| i as i32).unwrap_or(-1)))
        }
        "$reverseArray" => {
            if any_null {
                return Ok(Bson::Null);
            }
            let mut arr = array_arg(name, &args[0])?.clone();
            arr.reverse();
            Ok(Bson::Array(arr))
        }
        "$range" => {
            let start = args.first().and_then(as_i64).unwrap_or(0);
            let end = args.get(1).and_then(as_i64).unwrap_or(0);
            let step = args.get(2).and_then(as_i64).unwrap_or(1);
            if step == 0 {
                return Err(err(34449, "$range requires a non-zero step value"));
            }
            let mut out = Vec::new();
            let mut i = start;
            while (step > 0 && i < end) || (step < 0 && i > end) {
                out.push(Bson::Int32(i as i32));
                i += step;
            }
            Ok(Bson::Array(out))
        }
        "$setUnion" | "$setIntersection" | "$setDifference" | "$setIsSubset" | "$setEquals" => {
            if any_null && name != "$setIsSubset" && name != "$setEquals" {
                return Ok(Bson::Null);
            }
            let sets: Vec<Vec<Bson>> =
                args.iter().map(|a| array_arg(name, a).map(|v| dedupe(v))).collect::<Result<_>>()?;
            let contains = |s: &[Bson], v: &Bson| s.iter().any(|x| values_equal(x, v));
            Ok(match name {
                "$setUnion" => Bson::Array(dedupe(&sets.concat())),
                "$setIntersection" => {
                    let mut it = sets.iter();
                    let first = it.next().cloned().unwrap_or_default();
                    Bson::Array(first.into_iter().filter(|v| sets.iter().all(|s| contains(s, v))).collect())
                }
                "$setDifference" => {
                    if sets.len() != 2 {
                        return Err(err(17048, "$setDifference needs exactly two arguments"));
                    }
                    Bson::Array(sets[0].iter().filter(|v| !contains(&sets[1], v)).cloned().collect())
                }
                "$setIsSubset" => {
                    if sets.len() != 2 {
                        return Err(err(17310, "$setIsSubset needs exactly two arguments"));
                    }
                    Bson::Boolean(sets[0].iter().all(|v| contains(&sets[1], v)))
                }
                _ => Bson::Boolean(
                    sets.windows(2).all(|w| w[0].len() == w[1].len() && w[0].iter().all(|v| contains(&w[1], v))),
                ),
            })
        }
        "$anyElementTrue" | "$allElementsTrue" => {
            need_args(op, &args, 1)?;
            let arr = array_arg(name, &args[0])?;
            Ok(Bson::Boolean(if name == "$anyElementTrue" { arr.iter().any(truthy) } else { arr.iter().all(truthy) }))
        }
        "$arrayToObject" => {
            need_args(op, &args, 1)?;
            if any_null {
                return Ok(Bson::Null);
            }
            let arr = array_arg(name, &args[0])?;
            let mut out = Document::new();
            for e in arr {
                match e {
                    Bson::Array(kv) if kv.len() == 2 => {
                        let Bson::String(k) = &kv[0] else {
                            return Err(err(40395, "$arrayToObject requires string keys"));
                        };
                        out.insert(k.clone(), kv[1].clone());
                    }
                    Bson::Document(d) => {
                        let (Some(Bson::String(k)), Some(v)) = (d.get("k"), d.get("v")) else {
                            return Err(err(40392, "$arrayToObject requires an object keys of 'k' and 'v'"));
                        };
                        out.insert(k.clone(), v.clone());
                    }
                    _ => return Err(err(40398, "Unrecognised input type format for $arrayToObject")),
                }
            }
            Ok(Bson::Document(out))
        }
        "$objectToArray" => {
            need_args(op, &args, 1)?;
            match &args[0] {
                _ if any_null => Ok(Bson::Null),
                Bson::Document(d) => Ok(Bson::Array(
                    d.iter().map(|(k, v)| Bson::Document(bson::doc! { "k": k.clone(), "v": v.clone() })).collect(),
                )),
                other => {
                    Err(err(40390, format!("$objectToArray requires a document input, found: {}", type_name(other))))
                }
            }
        }
        "$mergeObjects" => {
            let mut out = Document::new();
            for a in collection_for_accum_objects(&args) {
                match a {
                    Bson::Document(d) => {
                        for (k, v) in d {
                            out.insert(k.clone(), v.clone());
                        }
                    }
                    v if is_nullish(v) => {}
                    other => {
                        return Err(err(
                            40400,
                            format!("$mergeObjects requires object inputs, but input is of type {}", type_name(other)),
                        ));
                    }
                }
            }
            Ok(Bson::Document(out))
        }
        "$sortArray" => {
            let input = named(op, "input", cur, vars)?;
            if is_nullish(&input) {
                return Ok(Bson::Null);
            }
            let mut arr = array_arg(name, &input)?.clone();
            match op.arg("sortBy") {
                Some(Expr::Obj(fields)) => {
                    let spec: Vec<(Vec<String>, i64)> = fields
                        .iter()
                        .map(|(k, e)| {
                            (
                                k.split('.').map(str::to_string).collect(),
                                match e {
                                    Expr::Lit(v) => as_i64(v).unwrap_or(1),
                                    _ => 1,
                                },
                            )
                        })
                        .collect();
                    arr.sort_by(|a, b| {
                        for (path, dir) in &spec {
                            let o = compare(&expr_path_value(a, path), &expr_path_value(b, path));
                            let o = if *dir < 0 { o.reverse() } else { o };
                            if o != Ordering::Equal {
                                return o;
                            }
                        }
                        Ordering::Equal
                    });
                }
                Some(e) => {
                    let dir = as_i64(&e.eval(cur, vars)?).unwrap_or(1);
                    arr.sort_by(|a, b| if dir < 0 { compare(b, a) } else { compare(a, b) });
                }
                None => return Err(err(2942504, "$sortArray requires 'sortBy'")),
            }
            Ok(Bson::Array(arr))
        }
        "$zip" => Err(err(codes::COMMAND_NOT_SUPPORTED, "$zip is not supported by LocalMongo yet")),
        "$sum" => Ok(sum_values(&collection_for_accum(&args))),
        "$avg" => Ok(avg_values(&collection_for_accum(&args))),
        "$min" => Ok(min_max_values(&collection_for_accum(&args), Ordering::Less)),
        "$max" => Ok(min_max_values(&collection_for_accum(&args), Ordering::Greater)),
        // ----- types -----
        "$type" => {
            need_args(op, &args, 1)?;
            Ok(Bson::String(if matches!(args[0], Bson::Undefined) {
                "missing".into()
            } else {
                type_name(&args[0]).into()
            }))
        }
        "$isNumber" => Ok(Bson::Boolean(args.first().is_some_and(is_number))),
        "$toString" | "$toInt" | "$toLong" | "$toDouble" | "$toDecimal" | "$toBool" | "$toObjectId" | "$toDate" => {
            need_args(op, &args, 1)?;
            let to = match name {
                "$toString" => "string",
                "$toInt" => "int",
                "$toLong" => "long",
                "$toDouble" => "double",
                "$toDecimal" => "decimal",
                "$toBool" => "bool",
                "$toObjectId" => "objectId",
                _ => "date",
            };
            convert(&args[0], to)
        }
        "$convert" => {
            let input = named(op, "input", cur, vars)?;
            let to = match named(op, "to", cur, vars)? {
                Bson::String(s) => s,
                other => match as_i64(&other) {
                    Some(c) => type_code_name(c as i32).to_string(),
                    None => return Err(err(codes::FAILED_TO_PARSE, "$convert requires 'to'")),
                },
            };
            if is_nullish(&input) {
                if let Some(e) = op.arg("onNull") {
                    return e.eval(cur, vars);
                }
                return Ok(Bson::Null);
            }
            match convert(&input, &to) {
                Ok(v) => Ok(v),
                Err(e) => match op.arg("onError") {
                    Some(on) => on.eval(cur, vars),
                    None => Err(e),
                },
            }
        }
        // ----- dates -----
        "$year" | "$month" | "$dayOfMonth" | "$hour" | "$minute" | "$second" | "$millisecond" | "$dayOfWeek"
        | "$dayOfYear" | "$week" => {
            let v = match op.arg("date") {
                Some(e) => e.eval(cur, vars)?,
                None => args.into_iter().next().unwrap_or(Bson::Null),
            };
            if is_nullish(&v) {
                return Ok(Bson::Null);
            }
            let ms = date_millis(&v)
                .ok_or_else(|| err(16006, format!("can't convert from BSON type {} to Date", type_name(&v))))?;
            let p = datetime::parts(ms);
            Ok(Bson::Int32(match name {
                "$year" => p.year as i32,
                "$month" => p.month as i32,
                "$dayOfMonth" => p.day as i32,
                "$hour" => p.hour as i32,
                "$minute" => p.minute as i32,
                "$second" => p.second as i32,
                "$millisecond" => p.millis as i32,
                "$dayOfWeek" => p.day_of_week as i32,
                "$dayOfYear" => p.day_of_year as i32,
                _ => datetime::week_of_year(&p) as i32,
            }))
        }
        "$dateToString" => {
            let v = named(op, "date", cur, vars)?;
            if is_nullish(&v) {
                return match op.arg("onNull") {
                    Some(e) => e.eval(cur, vars),
                    None => Ok(Bson::Null),
                };
            }
            let ms = date_millis(&v)
                .ok_or_else(|| err(16006, format!("can't convert from BSON type {} to Date", type_name(&v))))?;
            let fmt = match named(op, "format", cur, vars)? {
                Bson::String(f) => f,
                _ => "%Y-%m-%dT%H:%M:%S.%LZ".to_string(),
            };
            Ok(Bson::String(datetime::format(ms, &fmt)))
        }
        "$dateFromString" => {
            let v = named(op, "dateString", cur, vars)?;
            if is_nullish(&v) {
                return match op.arg("onNull") {
                    Some(e) => e.eval(cur, vars),
                    None => Ok(Bson::Null),
                };
            }
            match &v {
                Bson::String(s) => match datetime::parse_iso(s) {
                    Some(ms) => Ok(Bson::DateTime(DateTime::from_millis(ms))),
                    None => match op.arg("onError") {
                        Some(e) => e.eval(cur, vars),
                        None => Err(err(241, format!("Error parsing date string '{s}'"))),
                    },
                },
                other => Err(err(
                    241,
                    format!("$dateFromString requires that 'dateString' be a string, found: {}", type_name(other)),
                )),
            }
        }
        "$dateAdd" | "$dateSubtract" => {
            let start = named(op, "startDate", cur, vars)?;
            let amount = named(op, "amount", cur, vars)?;
            let unit = named(op, "unit", cur, vars)?;
            if is_nullish(&start) || is_nullish(&amount) || is_nullish(&unit) {
                return Ok(Bson::Null);
            }
            let ms = date_millis(&start)
                .ok_or_else(|| err(5166403, format!("{name} requires startDate to be convertible to a date")))?;
            let mut n =
                as_i64(&amount).ok_or_else(|| err(5166405, format!("{name} expects integer amount of time units")))?;
            if name == "$dateSubtract" {
                n = -n;
            }
            let Bson::String(unit) = unit else { return Err(err(5439013, "unit must be a string")) };
            Ok(Bson::DateTime(DateTime::from_millis(add_unit(ms, &unit, n)?)))
        }
        "$dateDiff" => {
            let (s, e, u) =
                (named(op, "startDate", cur, vars)?, named(op, "endDate", cur, vars)?, named(op, "unit", cur, vars)?);
            if is_nullish(&s) || is_nullish(&e) || is_nullish(&u) {
                return Ok(Bson::Null);
            }
            let (Some(a), Some(b), Bson::String(unit)) = (date_millis(&s), date_millis(&e), u) else {
                return Err(err(5166307, "$dateDiff requires dates and a unit string"));
            };
            Ok(Bson::Int64(date_diff(a, b, &unit)?))
        }
        "$getField" => {
            let (field, input) = if op.named.is_empty() {
                (args.into_iter().next().unwrap_or(Bson::Null), cur.clone())
            } else {
                let input = match op.arg("input") {
                    Some(e) => e.eval(cur, vars)?,
                    None => cur.clone(),
                };
                (named(op, "field", cur, vars)?, input)
            };
            let Bson::String(f) = field else { return Err(err(5654602, "$getField requires 'field' to be a string")) };
            Ok(match input {
                Bson::Document(d) => d.get(&f).cloned().unwrap_or(Bson::Undefined),
                Bson::Null | Bson::Undefined => Bson::Null,
                _ => Bson::Undefined,
            })
        }
        other => Err(err(codes::INVALID_PIPELINE_OPERATOR, format!("Unrecognized expression '{other}'"))),
    }
}

fn collection_for_accum_objects(args: &[Bson]) -> Vec<&Bson> {
    args.iter().collect()
}

fn dedupe(v: &[Bson]) -> Vec<Bson> {
    let mut out: Vec<Bson> = Vec::new();
    for x in v {
        if !out.iter().any(|y| values_equal(x, y)) {
            out.push(x.clone());
        }
    }
    out
}

fn unit_millis(unit: &str) -> Option<i64> {
    Some(match unit {
        "millisecond" => 1,
        "second" => 1000,
        "minute" => 60_000,
        "hour" => 3_600_000,
        "day" => 86_400_000,
        "week" => 7 * 86_400_000,
        _ => return None,
    })
}

fn add_unit(ms: i64, unit: &str, n: i64) -> Result<i64> {
    if let Some(u) = unit_millis(unit) {
        return Ok(ms + u * n);
    }
    match unit {
        "month" => Ok(datetime::add_months(ms, n)),
        "quarter" => Ok(datetime::add_months(ms, n * 3)),
        "year" => Ok(datetime::add_months(ms, n * 12)),
        _ => Err(err(codes::FAILED_TO_PARSE, format!("unknown time unit value: {unit}"))),
    }
}

fn date_diff(a: i64, b: i64, unit: &str) -> Result<i64> {
    if let Some(u) = unit_millis(unit) {
        // Counts unit boundaries crossed, like MongoDB.
        let (fa, fb) = if unit == "week" {
            // Weeks start on Sunday; 1970-01-01 was a Thursday (4 days after Sunday).
            ((a + 4 * 86_400_000).div_euclid(u), (b + 4 * 86_400_000).div_euclid(u))
        } else {
            (a.div_euclid(u), b.div_euclid(u))
        };
        return Ok(fb - fa);
    }
    let (pa, pb) = (datetime::parts(a), datetime::parts(b));
    let months = (pb.year - pa.year) * 12 + pb.month as i64 - pa.month as i64;
    match unit {
        "month" => Ok(months),
        "quarter" => Ok((pb.year * 4 + (pb.month as i64 - 1) / 3) - (pa.year * 4 + (pa.month as i64 - 1) / 3)),
        "year" => Ok(pb.year - pa.year),
        _ => Err(err(codes::FAILED_TO_PARSE, format!("unknown time unit value: {unit}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{bson, doc};

    fn ev(expr: Bson, d: Document) -> Bson {
        let e = Expr::parse(&expr).unwrap();
        e.eval(&Bson::Document(d.clone()), &Vars::new(&d)).unwrap()
    }

    #[test]
    fn arithmetic_keeps_integer_types() {
        assert_eq!(ev(bson!({"$add": ["$a", 2]}), doc! {"a": 3}), Bson::Int32(5));
        assert_eq!(ev(bson!({"$add": ["$a", 2]}), doc! {"a": i32::MAX}), Bson::Int64(i32::MAX as i64 + 2));
        assert_eq!(ev(bson!({"$multiply": ["$a", 1.5]}), doc! {"a": 2}), Bson::Double(3.0));
        assert_eq!(ev(bson!({"$divide": [7, 2]}), doc! {}), Bson::Double(3.5));
        assert_eq!(ev(bson!({"$add": ["$missing", 1]}), doc! {}), Bson::Null);
    }

    #[test]
    fn conditionals_and_strings() {
        assert_eq!(
            ev(bson!({"$cond": [{"$gte": ["$n", 10]}, "big", "small"]}), doc! {"n": 12}),
            Bson::String("big".into())
        );
        assert_eq!(ev(bson!({"$ifNull": ["$x", "default"]}), doc! {}), Bson::String("default".into()));
        assert_eq!(ev(bson!({"$concat": ["$a", "-", "$b"]}), doc! {"a": "x", "b": "y"}), Bson::String("x-y".into()));
        assert_eq!(ev(bson!({"$toUpper": "$a"}), doc! {"a": "abc"}), Bson::String("ABC".into()));
        assert_eq!(
            ev(
                bson!({"$switch": {"branches": [{"case": {"$eq": ["$a", 1]}, "then": "one"}], "default": "other"}}),
                doc! {"a": 2}
            ),
            Bson::String("other".into())
        );
    }

    #[test]
    fn arrays_and_variables() {
        let d = doc! {"xs": [1, 2, 3, 4]};
        assert_eq!(ev(bson!({"$size": "$xs"}), d.clone()), Bson::Int32(4));
        assert_eq!(
            ev(bson!({"$filter": {"input": "$xs", "as": "x", "cond": {"$gt": ["$$x", 2]}}}), d.clone()),
            bson!([3, 4])
        );
        assert_eq!(
            ev(bson!({"$map": {"input": "$xs", "in": {"$multiply": ["$$this", 10]}}}), d.clone()),
            bson!([10, 20, 30, 40])
        );
        assert_eq!(
            ev(
                bson!({"$reduce": {"input": "$xs", "initialValue": 0, "in": {"$add": ["$$value", "$$this"]}}}),
                d.clone()
            ),
            Bson::Int32(10)
        );
        assert_eq!(ev(bson!({"$sum": "$xs"}), d.clone()), Bson::Int32(10));
        assert_eq!(ev(bson!({"$arrayElemAt": ["$xs", -1]}), d.clone()), Bson::Int32(4));
        assert_eq!(ev(bson!({"$let": {"vars": {"t": 5}, "in": {"$add": ["$$t", 1]}}}), d), Bson::Int32(6));
    }

    #[test]
    fn dates() {
        let d = doc! {"d": DateTime::from_millis(datetime::parse_iso("2024-03-15T10:20:30Z").unwrap())};
        assert_eq!(ev(bson!({"$year": "$d"}), d.clone()), Bson::Int32(2024));
        assert_eq!(ev(bson!({"$month": "$d"}), d.clone()), Bson::Int32(3));
        assert_eq!(
            ev(bson!({"$dateToString": {"format": "%Y-%m-%d", "date": "$d"}}), d),
            Bson::String("2024-03-15".into())
        );
    }

    #[test]
    fn unknown_operator_fails_to_parse() {
        assert!(Expr::parse(&bson!({"$nope": 1})).is_err());
    }
}
