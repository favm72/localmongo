//! The aggregation pipeline. Documents flow through the stages in memory.

use bson::{Bson, Document};
use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::bson_cmp::{OrdBson, as_i64, compare};
use crate::error::{MongoError, Result, codes};
use crate::expr::{Expr, Vars, avg_values, truthy};
use crate::path::{get_path, query_values, set_path_simple};
use crate::projection::Projection;
use crate::query::{Filter, InItem, Pred};
use crate::sort::SortSpec;

#[derive(Debug, Clone)]
pub enum Stage {
    Match(Filter),
    Project(Projection),
    AddFields(Vec<(String, Expr)>),
    Unset(Vec<String>),
    Sort(SortSpec),
    Skip(usize),
    Limit(usize),
    Group {
        id: Expr,
        accs: Vec<(String, Acc)>,
    },
    Count(String),
    Unwind {
        path: String,
        include_index: Option<String>,
        preserve: bool,
    },
    Lookup(Box<Lookup>),
    ReplaceRoot(Expr),
    SortByCount(Expr),
    Facet(Vec<(String, Vec<Stage>)>),
    Sample(usize),
    UnionWith {
        coll: String,
        pipeline: Vec<Stage>,
    },
    /// `$out` / `$merge`: executed by the engine, which writes the results.
    Out(OutSpec),
}

#[derive(Debug, Clone)]
pub struct Lookup {
    pub from: String,
    pub local_field: Option<String>,
    pub foreign_field: Option<String>,
    pub as_field: String,
    pub let_vars: Vec<(String, Expr)>,
    pub pipeline: Option<Vec<Document>>,
}

#[derive(Debug, Clone)]
pub enum OutSpec {
    Out { db: Option<String>, coll: String },
    Merge { db: Option<String>, coll: String, on: Vec<String>, when_matched: String, when_not_matched: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccKind {
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    Push,
    AddToSet,
    Count,
    MergeObjects,
    StdDevPop,
    StdDevSamp,
}

#[derive(Debug, Clone)]
pub struct Acc {
    pub kind: AccKind,
    pub expr: Expr,
}

/// Gives the pipeline read access to other collections of the same database ($lookup, $unionWith).
pub trait CollectionSource {
    fn collection_docs(&self, coll: &str) -> Result<Vec<Document>>;
}

pub struct NoSource;

impl CollectionSource for NoSource {
    fn collection_docs(&self, _coll: &str) -> Result<Vec<Document>> {
        Ok(vec![])
    }
}

// ---------------------------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------------------------

fn stage_doc(v: &Bson) -> Result<(&str, &Bson)> {
    let Bson::Document(d) = v else {
        return Err(MongoError::new(14, "Each element of the 'pipeline' array must be an object"));
    };
    if d.len() != 1 {
        return Err(MongoError::new(40323, "A pipeline stage specification object must contain exactly one field."));
    }
    let (k, arg) = d.iter().next().unwrap();
    Ok((k.as_str(), arg))
}

fn need_doc<'a>(stage: &str, v: &'a Bson) -> Result<&'a Document> {
    match v {
        Bson::Document(d) => Ok(d),
        _ => Err(MongoError::new(15955, format!("the {stage} specification must be an object"))),
    }
}

fn field_path_arg(stage: &str, v: &Bson) -> Result<String> {
    match v {
        Bson::String(s) if s.starts_with('$') && !s.starts_with("$$") => Ok(s[1..].to_string()),
        _ => Err(MongoError::new(28808, format!("{stage} field path must be specified as a string, prefixed by $"))),
    }
}

pub fn parse_pipeline(stages: &[Bson]) -> Result<Vec<Stage>> {
    stages.iter().map(parse_stage).collect()
}

pub fn parse_stage(v: &Bson) -> Result<Stage> {
    let (name, arg) = stage_doc(v)?;
    Ok(match name {
        "$match" => Stage::Match(Filter::parse(need_doc(name, arg)?)?),
        "$project" => {
            let d = need_doc(name, arg)?;
            if d.is_empty() {
                return Err(MongoError::new(51272, "$project specification must have at least one field"));
            }
            Stage::Project(Projection::parse(d, false)?)
        }
        "$addFields" | "$set" => {
            let d = need_doc(name, arg)?;
            let mut fields = Vec::new();
            for (k, v) in d {
                fields.push((k.clone(), Expr::parse(v)?));
            }
            Stage::AddFields(fields)
        }
        "$unset" => Stage::Unset(match arg {
            Bson::String(s) => vec![s.clone()],
            Bson::Array(a) => a
                .iter()
                .map(|e| match e {
                    Bson::String(s) => Ok(s.clone()),
                    _ => Err(MongoError::new(
                        31120,
                        "$unset specification must be a string or an array containing only string values",
                    )),
                })
                .collect::<Result<_>>()?,
            _ => return Err(MongoError::new(31002, "$unset specification must be a string or an array")),
        }),
        "$sort" => {
            let spec = SortSpec::parse(need_doc(name, arg)?)?;
            if spec.is_empty() {
                return Err(MongoError::new(15976, "$sort stage must have at least one sort key"));
            }
            Stage::Sort(spec)
        }
        "$skip" => Stage::Skip(
            as_i64(arg).filter(|n| *n >= 0).ok_or_else(|| MongoError::new(15956, "invalid argument to $skip stage"))?
                as usize,
        ),
        "$limit" => Stage::Limit(
            as_i64(arg).filter(|n| *n > 0).ok_or_else(|| MongoError::new(15958, "the limit must be positive"))?
                as usize,
        ),
        "$group" => {
            let d = need_doc(name, arg)?;
            let id = d.get("_id").ok_or_else(|| MongoError::new(15955, "a group specification must include an _id"))?;
            let id = Expr::parse(id)?;
            let mut accs = Vec::new();
            for (k, v) in d {
                if k == "_id" {
                    continue;
                }
                let Bson::Document(ad) = v else {
                    return Err(MongoError::new(40234, format!("The field '{k}' must be an accumulator object")));
                };
                if ad.len() != 1 {
                    return Err(MongoError::new(40238, format!("The field '{k}' must specify one accumulator")));
                }
                let (op, e) = ad.iter().next().unwrap();
                let kind = match op.as_str() {
                    "$sum" => AccKind::Sum,
                    "$avg" => AccKind::Avg,
                    "$min" => AccKind::Min,
                    "$max" => AccKind::Max,
                    "$first" => AccKind::First,
                    "$last" => AccKind::Last,
                    "$push" => AccKind::Push,
                    "$addToSet" => AccKind::AddToSet,
                    "$count" => AccKind::Count,
                    "$mergeObjects" => AccKind::MergeObjects,
                    "$stdDevPop" => AccKind::StdDevPop,
                    "$stdDevSamp" => AccKind::StdDevSamp,
                    other => return Err(MongoError::new(15952, format!("unknown group operator '{other}'"))),
                };
                accs.push((k.clone(), Acc { kind, expr: Expr::parse(e)? }));
            }
            Stage::Group { id, accs }
        }
        "$count" => match arg {
            Bson::String(s) if !s.is_empty() && !s.starts_with('$') && !s.contains('.') => Stage::Count(s.clone()),
            _ => return Err(MongoError::new(40156, "the count field must be a non-empty string without '$' or '.'")),
        },
        "$unwind" => match arg {
            Bson::String(_) => Stage::Unwind { path: field_path_arg(name, arg)?, include_index: None, preserve: false },
            Bson::Document(d) => Stage::Unwind {
                path: field_path_arg(name, d.get("path").unwrap_or(&Bson::Null))?,
                include_index: d.get_str("includeArrayIndex").ok().map(str::to_string),
                preserve: d.get("preserveNullAndEmptyArrays").is_some_and(truthy),
            },
            _ => {
                return Err(MongoError::new(
                    15981,
                    "expected either a string or an object as specification for $unwind stage",
                ));
            }
        },
        "$lookup" => {
            let d = need_doc(name, arg)?;
            let from = match d.get("from") {
                Some(Bson::String(s)) => s.clone(),
                Some(Bson::Document(fd)) => fd
                    .get_str("coll")
                    .map_err(|_| MongoError::failed_to_parse("$lookup 'from' must have 'coll'"))?
                    .to_string(),
                _ => return Err(MongoError::failed_to_parse("missing 'from' option to $lookup stage specification")),
            };
            let as_field = d
                .get_str("as")
                .map_err(|_| MongoError::failed_to_parse("must specify 'as' field for a $lookup"))?
                .to_string();
            let mut let_vars = Vec::new();
            if let Ok(lv) = d.get_document("let") {
                for (k, v) in lv {
                    let_vars.push((k.clone(), Expr::parse(v)?));
                }
            }
            let pipeline = match d.get("pipeline") {
                Some(Bson::Array(a)) => Some(
                    a.iter()
                        .map(|s| match s {
                            Bson::Document(sd) => Ok(sd.clone()),
                            _ => Err(MongoError::failed_to_parse("$lookup pipeline stages must be objects")),
                        })
                        .collect::<Result<_>>()?,
                ),
                _ => None,
            };
            let local_field = d.get_str("localField").ok().map(str::to_string);
            let foreign_field = d.get_str("foreignField").ok().map(str::to_string);
            if pipeline.is_none() && (local_field.is_none() || foreign_field.is_none()) {
                return Err(MongoError::failed_to_parse(
                    "$lookup requires either 'pipeline' or both 'localField' and 'foreignField'",
                ));
            }
            Stage::Lookup(Box::new(Lookup { from, local_field, foreign_field, as_field, let_vars, pipeline }))
        }
        "$replaceRoot" => {
            let d = need_doc(name, arg)?;
            Stage::ReplaceRoot(Expr::parse(
                d.get("newRoot")
                    .ok_or_else(|| MongoError::new(40231, "no newRoot specified for the $replaceRoot stage"))?,
            )?)
        }
        "$replaceWith" => Stage::ReplaceRoot(Expr::parse(arg)?),
        "$sortByCount" => Stage::SortByCount(Expr::parse(arg)?),
        "$facet" => {
            let d = need_doc(name, arg)?;
            let mut facets = Vec::new();
            for (k, v) in d {
                let Bson::Array(stages) = v else {
                    return Err(MongoError::new(40170, "arguments to $facet must be arrays"));
                };
                facets.push((k.clone(), parse_pipeline(stages)?));
            }
            Stage::Facet(facets)
        }
        "$sample" => {
            let d = need_doc(name, arg)?;
            Stage::Sample(
                d.get("size")
                    .and_then(as_i64)
                    .filter(|n| *n >= 0)
                    .ok_or_else(|| MongoError::new(28746, "size argument to $sample must be a non-negative number"))?
                    as usize,
            )
        }
        "$unionWith" => match arg {
            Bson::String(s) => Stage::UnionWith { coll: s.clone(), pipeline: vec![] },
            Bson::Document(d) => Stage::UnionWith {
                coll: d
                    .get_str("coll")
                    .map_err(|_| MongoError::failed_to_parse("$unionWith requires 'coll'"))?
                    .to_string(),
                pipeline: match d.get("pipeline") {
                    Some(Bson::Array(a)) => parse_pipeline(a)?,
                    _ => vec![],
                },
            },
            _ => return Err(MongoError::failed_to_parse("$unionWith argument must be a string or an object")),
        },
        "$out" => Stage::Out(match arg {
            Bson::String(s) => OutSpec::Out { db: None, coll: s.clone() },
            Bson::Document(d) => OutSpec::Out {
                db: d.get_str("db").ok().map(str::to_string),
                coll: d.get_str("coll").map_err(|_| MongoError::failed_to_parse("$out requires 'coll'"))?.to_string(),
            },
            _ => return Err(MongoError::failed_to_parse("$out argument must be a string or an object")),
        }),
        "$merge" => {
            let (db, coll, on, wm, wnm) = match arg {
                Bson::String(s) => {
                    (None, s.clone(), vec!["_id".to_string()], "merge".to_string(), "insert".to_string())
                }
                Bson::Document(d) => {
                    let (db, coll) = match d.get("into") {
                        Some(Bson::String(s)) => (None, s.clone()),
                        Some(Bson::Document(i)) => (
                            i.get_str("db").ok().map(str::to_string),
                            i.get_str("coll").unwrap_or_default().to_string(),
                        ),
                        _ => return Err(MongoError::failed_to_parse("$merge requires 'into'")),
                    };
                    let on = match d.get("on") {
                        Some(Bson::String(s)) => vec![s.clone()],
                        Some(Bson::Array(a)) => a.iter().filter_map(|e| e.as_str().map(str::to_string)).collect(),
                        _ => vec!["_id".to_string()],
                    };
                    let wm = d.get_str("whenMatched").unwrap_or("merge").to_string();
                    let wnm = d.get_str("whenNotMatched").unwrap_or("insert").to_string();
                    (db, coll, on, wm, wnm)
                }
                _ => return Err(MongoError::failed_to_parse("$merge argument must be a string or an object")),
            };
            Stage::Out(OutSpec::Merge { db, coll, on, when_matched: wm, when_not_matched: wnm })
        }
        other => {
            return Err(MongoError::new(
                codes::UNRECOGNIZED_STAGE,
                format!("Unrecognized pipeline stage name: '{other}'"),
            ));
        }
    })
}

/// Pipeline-style updates only allow a subset of stages.
pub fn parse_update_pipeline(stages: &[Bson]) -> Result<Vec<Stage>> {
    let parsed = parse_pipeline(stages)?;
    for (s, raw) in parsed.iter().zip(stages) {
        if !matches!(s, Stage::AddFields(_) | Stage::Project(_) | Stage::Unset(_) | Stage::ReplaceRoot(_)) {
            let name = stage_doc(raw).map(|(n, _)| n.to_string()).unwrap_or_default();
            return Err(MongoError::new(
                codes::INVALID_OPTIONS,
                format!("{name} is not allowed to be used within an update"),
            ));
        }
    }
    Ok(parsed)
}

pub fn run_update_pipeline(stages: &[Stage], doc: Document) -> Result<Document> {
    let mut out = run(stages, vec![doc], &NoSource)?;
    out.pop().ok_or_else(|| MongoError::internal("update pipeline produced no document"))
}

// ---------------------------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------------------------

/// Runs stages over the input documents. `$out` / `$merge` must be handled by the caller.
pub fn run(stages: &[Stage], mut docs: Vec<Document>, src: &dyn CollectionSource) -> Result<Vec<Document>> {
    let mut i = 0;
    while i < stages.len() {
        let stage = &stages[i];
        docs = match stage {
            Stage::Match(f) => docs.into_iter().filter(|d| f.matches(d)).collect(),
            Stage::Project(p) => docs.iter().map(|d| p.apply(d)).collect::<Result<_>>()?,
            Stage::AddFields(fields) => docs.into_iter().map(|d| add_fields(d, fields)).collect::<Result<_>>()?,
            Stage::Unset(paths) => docs
                .into_iter()
                .map(|mut d| {
                    for p in paths {
                        unset_path(&mut d, p);
                    }
                    d
                })
                .collect(),
            Stage::Sort(spec) => {
                // Sort followed by limit: keep only the top k.
                if let Some(Stage::Limit(k)) = stages.get(i + 1) {
                    spec.sort_top(&mut docs, *k);
                } else {
                    spec.sort(&mut docs);
                }
                docs
            }
            Stage::Skip(n) => docs.into_iter().skip(*n).collect(),
            Stage::Limit(n) => {
                docs.truncate(*n);
                docs
            }
            Stage::Group { id, accs } => group(docs, id, accs)?,
            Stage::Count(field) => {
                if docs.is_empty() {
                    vec![]
                } else {
                    let mut d = Document::new();
                    d.insert(field.clone(), Bson::Int32(docs.len() as i32));
                    vec![d]
                }
            }
            Stage::Unwind { path, include_index, preserve } => unwind(docs, path, include_index.as_deref(), *preserve),
            Stage::Lookup(l) => lookup(docs, l, src)?,
            Stage::ReplaceRoot(e) => docs
                .into_iter()
                .map(|d| {
                    let vars = Vars::new(&d);
                    match e.eval(&Bson::Document(d.clone()), &vars)? {
                        Bson::Document(nd) => Ok(nd),
                        other => Err(MongoError::new(
                            40228,
                            format!("'newRoot' expression must evaluate to an object, but resulting value was: {other}. Type of resulting value: '{}'.", crate::error::type_name(&other)),
                        )),
                    }
                })
                .collect::<Result<_>>()?,
            Stage::SortByCount(e) => {
                let accs = vec![("count".to_string(), Acc { kind: AccKind::Sum, expr: Expr::Lit(Bson::Int32(1)) })];
                let mut g = group(docs, e, &accs)?;
                SortSpec { keys: vec![("count".into(), false)] }.sort(&mut g);
                g
            }
            Stage::Facet(facets) => {
                let mut out = Document::new();
                for (name, sub) in facets {
                    let r = run(sub, docs.clone(), src)?;
                    out.insert(name.clone(), Bson::Array(r.into_iter().map(Bson::Document).collect()));
                }
                vec![out]
            }
            Stage::Sample(n) => {
                use rand::seq::SliceRandom;
                docs.shuffle(&mut rand::rng());
                docs.truncate(*n);
                docs
            }
            Stage::UnionWith { coll, pipeline } => {
                let other = run(pipeline, src.collection_docs(coll)?, src)?;
                docs.extend(other);
                docs
            }
            Stage::Out(_) => {
                if i != stages.len() - 1 {
                    return Err(MongoError::new(40601, "$out/$merge can only be the final stage in the pipeline"));
                }
                docs
            }
        };
        i += 1;
    }
    Ok(docs)
}

fn add_fields(mut d: Document, fields: &[(String, Expr)]) -> Result<Document> {
    let cur = Bson::Document(d.clone());
    let root = d.clone();
    let vars = Vars::new(&root);
    for (path, e) in fields {
        let v = e.eval(&cur, &vars)?;
        if matches!(v, Bson::Undefined) {
            // `$$REMOVE` or a missing value removes the field.
            unset_path(&mut d, path);
            continue;
        }
        match (e, &v) {
            // `{a: {b: ...}}` merges into an existing embedded document.
            (Expr::Obj(_), Bson::Document(nv)) => match get_path(&d, path) {
                Some(Bson::Document(existing)) => {
                    let mut merged = existing.clone();
                    merge_docs(&mut merged, nv);
                    set_path_simple(&mut d, path, Bson::Document(merged));
                }
                _ => {
                    set_or_replace(&mut d, path, v);
                }
            },
            _ => set_or_replace(&mut d, path, v),
        }
    }
    Ok(d)
}

fn merge_docs(into: &mut Document, from: &Document) {
    for (k, v) in from {
        match (into.get_mut(k), v) {
            (Some(Bson::Document(a)), Bson::Document(b)) => merge_docs(a, b),
            _ => {
                into.insert(k.clone(), v.clone());
            }
        }
    }
}

fn set_or_replace(d: &mut Document, path: &str, v: Bson) {
    if !set_path_simple(d, path, v.clone()) {
        // An intermediate value was not a document: replace it, like MongoDB does.
        let head = path.split('.').next().unwrap();
        d.insert(head, Document::new());
        set_path_simple(d, path, v);
    }
}

fn unset_path(d: &mut Document, path: &str) {
    match path.split_once('.') {
        None => {
            d.remove(path);
        }
        Some((head, rest)) => match d.get_mut(head) {
            Some(Bson::Document(inner)) => unset_path(inner, rest),
            Some(Bson::Array(arr)) => {
                for e in arr {
                    if let Bson::Document(inner) = e {
                        unset_path(inner, rest);
                    }
                }
            }
            _ => {}
        },
    }
}

enum AccState {
    Sum(Bson),
    Avg(Vec<Bson>),
    MinMax(Option<Bson>),
    First(Option<Bson>),
    Last(Bson),
    List(Vec<Bson>),
    Count(i64),
    Merge(Document),
    StdDev(Vec<f64>),
}

fn new_state(kind: AccKind) -> AccState {
    match kind {
        AccKind::Sum => AccState::Sum(Bson::Int32(0)),
        AccKind::Avg => AccState::Avg(vec![]),
        AccKind::Min | AccKind::Max => AccState::MinMax(None),
        AccKind::First => AccState::First(None),
        AccKind::Last => AccState::Last(Bson::Null),
        AccKind::Push | AccKind::AddToSet => AccState::List(vec![]),
        AccKind::Count => AccState::Count(0),
        AccKind::MergeObjects => AccState::Merge(Document::new()),
        AccKind::StdDevPop | AccKind::StdDevSamp => AccState::StdDev(vec![]),
    }
}

fn accumulate(state: &mut AccState, kind: AccKind, v: Bson) -> Result<()> {
    match state {
        AccState::Sum(acc) => {
            if crate::bson_cmp::is_number(&v) {
                *acc = crate::expr::add_values(acc, &v).unwrap_or(Bson::Null);
            }
        }
        AccState::Avg(vals) => vals.push(v),
        AccState::MinMax(best) => {
            if !matches!(v, Bson::Null | Bson::Undefined) {
                let want = if kind == AccKind::Min { Ordering::Less } else { Ordering::Greater };
                if best.as_ref().is_none_or(|b| compare(&v, b) == want) {
                    *best = Some(v);
                }
            }
        }
        AccState::First(f) => {
            if f.is_none() {
                *f = Some(if matches!(v, Bson::Undefined) { Bson::Null } else { v });
            }
        }
        AccState::Last(l) => *l = if matches!(v, Bson::Undefined) { Bson::Null } else { v },
        AccState::List(items) => {
            if matches!(v, Bson::Undefined) {
                return Ok(());
            }
            if kind == AccKind::AddToSet && items.iter().any(|e| compare(e, &v) == Ordering::Equal) {
                return Ok(());
            }
            items.push(v);
        }
        AccState::Count(n) => *n += 1,
        AccState::Merge(d) => match v {
            Bson::Document(nd) => {
                for (k, x) in nd {
                    d.insert(k, x);
                }
            }
            Bson::Null | Bson::Undefined => {}
            other => {
                return Err(MongoError::new(
                    40400,
                    format!(
                        "$mergeObjects requires object inputs, but input {other} is of type {}",
                        crate::error::type_name(&other)
                    ),
                ));
            }
        },
        AccState::StdDev(vals) => {
            if let Some(f) = crate::bson_cmp::as_f64(&v) {
                vals.push(f);
            }
        }
    }
    Ok(())
}

fn finish(state: AccState, kind: AccKind) -> Bson {
    match state {
        AccState::Sum(v) => v,
        AccState::Avg(vals) => avg_values(&vals),
        AccState::MinMax(b) => b.unwrap_or(Bson::Null),
        AccState::First(f) => f.unwrap_or(Bson::Null),
        AccState::Last(l) => l,
        AccState::List(items) => Bson::Array(items),
        AccState::Count(n) => {
            if n <= i32::MAX as i64 {
                Bson::Int32(n as i32)
            } else {
                Bson::Int64(n)
            }
        }
        AccState::Merge(d) => Bson::Document(d),
        AccState::StdDev(vals) => {
            let n = vals.len() as f64;
            let samp = kind == AccKind::StdDevSamp;
            if vals.is_empty() || (samp && vals.len() < 2) {
                return Bson::Null;
            }
            let mean = vals.iter().sum::<f64>() / n;
            let var = vals.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / if samp { n - 1.0 } else { n };
            Bson::Double(var.sqrt())
        }
    }
}

fn group(docs: Vec<Document>, id: &Expr, accs: &[(String, Acc)]) -> Result<Vec<Document>> {
    let mut index: BTreeMap<OrdBson, usize> = BTreeMap::new();
    let mut groups: Vec<(Bson, Vec<AccState>)> = Vec::new();
    for d in docs {
        let cur = Bson::Document(d);
        let Bson::Document(root) = &cur else { unreachable!() };
        let vars = Vars::new(root);
        let mut key = id.eval(&cur, &vars)?;
        if matches!(key, Bson::Undefined) {
            key = Bson::Null;
        }
        let gi = *index.entry(OrdBson(key.clone())).or_insert_with(|| {
            groups.push((key, accs.iter().map(|(_, a)| new_state(a.kind)).collect()));
            groups.len() - 1
        });
        for (ai, (_, acc)) in accs.iter().enumerate() {
            let v = if acc.kind == AccKind::Count { Bson::Null } else { acc.expr.eval(&cur, &vars)? };
            accumulate(&mut groups[gi].1[ai], acc.kind, v)?;
        }
    }
    Ok(groups
        .into_iter()
        .map(|(key, states)| {
            let mut out = Document::new();
            out.insert("_id", key);
            for ((name, acc), st) in accs.iter().zip(states) {
                out.insert(name.clone(), finish(st, acc.kind));
            }
            out
        })
        .collect())
}

fn unwind(docs: Vec<Document>, path: &str, include_index: Option<&str>, preserve: bool) -> Vec<Document> {
    let mut out = Vec::new();
    for d in docs {
        match get_path(&d, path).cloned() {
            Some(Bson::Array(arr)) if !arr.is_empty() => {
                for (i, e) in arr.into_iter().enumerate() {
                    let mut nd = d.clone();
                    set_path_simple(&mut nd, path, e);
                    if let Some(f) = include_index {
                        nd.insert(f, Bson::Int64(i as i64));
                    }
                    out.push(nd);
                }
            }
            Some(Bson::Array(_)) | Some(Bson::Null) | None => {
                if preserve {
                    let mut nd = d;
                    if matches!(get_path(&nd, path), Some(Bson::Array(_))) {
                        unset_path(&mut nd, path);
                    }
                    if let Some(f) = include_index {
                        nd.insert(f, Bson::Null);
                    }
                    out.push(nd);
                }
            }
            Some(_) => {
                let mut nd = d;
                if let Some(f) = include_index {
                    nd.insert(f, Bson::Null);
                }
                out.push(nd);
            }
        }
    }
    out
}

/// Replaces `$$var` references in a raw sub-pipeline with literal values (for `$lookup` `let`).
fn substitute_vars(v: &Bson, vars: &[(String, Bson)]) -> Bson {
    match v {
        Bson::String(s) if s.starts_with("$$") => {
            let body = &s[2..];
            let (name, rest) = body.split_once('.').map(|(a, b)| (a, Some(b))).unwrap_or((body, None));
            match vars.iter().find(|(k, _)| k == name) {
                Some((_, val)) => {
                    let val = match rest {
                        Some(p) => {
                            crate::path::expr_path_value(val, &p.split('.').map(str::to_string).collect::<Vec<_>>())
                        }
                        None => val.clone(),
                    };
                    Bson::Document(bson::doc! { "$literal": val })
                }
                None => v.clone(),
            }
        }
        Bson::Array(a) => Bson::Array(a.iter().map(|e| substitute_vars(e, vars)).collect()),
        Bson::Document(d) => Bson::Document(d.iter().map(|(k, e)| (k.clone(), substitute_vars(e, vars))).collect()),
        other => other.clone(),
    }
}

fn lookup(docs: Vec<Document>, l: &Lookup, src: &dyn CollectionSource) -> Result<Vec<Document>> {
    let foreign = src.collection_docs(&l.from)?;
    let mut out = Vec::with_capacity(docs.len());
    for mut d in docs {
        let mut matched: Vec<Document> = match (&l.local_field, &l.foreign_field) {
            (Some(lf), Some(ff)) => {
                let mut locals: Vec<Bson> = Vec::new();
                for c in query_values(&d, lf) {
                    match c {
                        None => locals.push(Bson::Null),
                        Some(Bson::Array(a)) if !a.is_empty() => locals.extend(a.iter().cloned()),
                        Some(v) => locals.push(v.clone()),
                    }
                }
                let pred = Pred::In(locals.into_iter().map(InItem::Value).collect());
                foreign.iter().filter(|f| pred.eval(&query_values(f, ff))).cloned().collect()
            }
            _ => foreign.clone(),
        };
        if let Some(raw) = &l.pipeline {
            let cur = Bson::Document(d.clone());
            let vars = Vars::new(&d);
            let mut bound = Vec::new();
            for (k, e) in &l.let_vars {
                bound.push((k.clone(), e.eval(&cur, &vars)?));
            }
            let stages: Vec<Bson> = raw.iter().map(|s| substitute_vars(&Bson::Document(s.clone()), &bound)).collect();
            matched = run(&parse_pipeline(&stages)?, matched, src)?;
        }
        set_path_simple(&mut d, &l.as_field, Bson::Array(matched.into_iter().map(Bson::Document).collect()));
        out.push(d);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{bson, doc};

    fn agg(pipeline: Bson, docs: Vec<Document>) -> Vec<Document> {
        let Bson::Array(stages) = pipeline else { panic!() };
        run(&parse_pipeline(&stages).unwrap(), docs, &NoSource).unwrap()
    }

    fn sample() -> Vec<Document> {
        vec![
            doc! {"_id": 1, "cat": "a", "qty": 5, "tags": ["x", "y"]},
            doc! {"_id": 2, "cat": "b", "qty": 3, "tags": []},
            doc! {"_id": 3, "cat": "a", "qty": 2, "tags": ["x"]},
        ]
    }

    #[test]
    fn group_and_sort() {
        let r = agg(
            bson!([{"$group": {"_id": "$cat", "total": {"$sum": "$qty"}, "n": {"$sum": 1}, "avg": {"$avg": "$qty"}}}, {"$sort": {"_id": 1}}]),
            sample(),
        );
        assert_eq!(
            r,
            vec![doc! {"_id": "a", "total": 7, "n": 2, "avg": 3.5}, doc! {"_id": "b", "total": 3, "n": 1, "avg": 3.0}]
        );
    }

    #[test]
    fn count_documents_shape() {
        let r = agg(bson!([{"$match": {"qty": {"$gt": 2}}}, {"$group": {"_id": 1, "n": {"$sum": 1}}}]), sample());
        assert_eq!(r, vec![doc! {"_id": 1, "n": 2}]);
    }

    #[test]
    fn unwind_and_count() {
        let r = agg(bson!([{"$unwind": "$tags"}, {"$count": "c"}]), sample());
        assert_eq!(r, vec![doc! {"c": 3}]);
        let r = agg(bson!([{"$unwind": {"path": "$tags", "preserveNullAndEmptyArrays": true}}]), sample());
        assert_eq!(r.len(), 4);
    }

    #[test]
    fn project_add_fields_replace_root() {
        let r = agg(
            bson!([{"$match": {"_id": 1}}, {"$addFields": {"double": {"$multiply": ["$qty", 2]}}}, {"$project": {"_id": 0, "double": 1}}]),
            sample(),
        );
        assert_eq!(r, vec![doc! {"double": 10}]);
        let r = agg(bson!([{"$match": {"_id": 1}}, {"$replaceWith": {"q": "$qty"}}]), sample());
        assert_eq!(r, vec![doc! {"q": 5}]);
    }

    #[test]
    fn facet_and_sort_by_count() {
        let r = agg(bson!([{"$facet": {"cats": [{"$sortByCount": "$cat"}], "total": [{"$count": "n"}]}}]), sample());
        assert_eq!(r[0].get_array("cats").unwrap()[0], Bson::Document(doc! {"_id": "a", "count": 2}));
        assert_eq!(r[0].get_array("total").unwrap()[0], Bson::Document(doc! {"n": 3}));
    }

    struct Src;
    impl CollectionSource for Src {
        fn collection_docs(&self, _c: &str) -> Result<Vec<Document>> {
            Ok(vec![doc! {"_id": "a", "label": "Alpha"}, doc! {"_id": "b", "label": "Beta"}])
        }
    }

    #[test]
    fn lookup_both_forms() {
        let Bson::Array(stages) =
            bson!([{"$lookup": {"from": "cats", "localField": "cat", "foreignField": "_id", "as": "c"}}])
        else {
            panic!()
        };
        let r = run(&parse_pipeline(&stages).unwrap(), sample(), &Src).unwrap();
        assert_eq!(r[0].get_array("c").unwrap().len(), 1);
        let Bson::Array(stages) = bson!([{"$lookup": {"from": "cats", "let": {"c": "$cat"}, "pipeline": [{"$match": {"$expr": {"$eq": ["$_id", "$$c"]}}}], "as": "c"}}])
        else {
            panic!()
        };
        let r = run(&parse_pipeline(&stages).unwrap(), sample(), &Src).unwrap();
        assert_eq!(r[1].get_array("c").unwrap()[0].as_document().unwrap().get_str("label").unwrap(), "Beta");
    }

    #[test]
    fn unknown_stage_is_rejected() {
        assert_eq!(parse_stage(&bson!({"$nope": {}})).unwrap_err().code, codes::UNRECOGNIZED_STAGE);
    }
}
