//! Update documents: operator updates (`$set`, `$inc`, `$push`, ...), replacements and
//! pipeline-style updates.

use bson::{Bson, DateTime, Document, Timestamp, oid::ObjectId};
use std::cmp::Ordering;

use crate::aggregate::{self, Stage};
use crate::bson_cmp::{as_i64, compare, is_number, values_equal};
use crate::error::{MongoError, Result, codes, type_name};
use crate::expr::{add_values, mul_values};
use crate::path::{get_path, query_values_in, set_path_simple};
use crate::query::{Filter, Pred};
use crate::sort::SortSpec;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    Set,
    Unset,
    Inc,
    Mul,
    Rename,
    SetOnInsert,
    Min,
    Max,
    CurrentDate,
    Push,
    AddToSet,
    Pop,
    Pull,
    PullAll,
    Bit,
}

#[derive(Debug, Clone)]
pub struct UpdateOp {
    pub kind: OpKind,
    pub path: String,
    pub arg: Bson,
}

#[derive(Debug, Clone)]
pub enum UpdateSpec {
    Replacement(Document),
    Operators(Vec<UpdateOp>),
    Pipeline(Vec<Stage>),
}

/// Context needed to resolve positional operators.
pub struct UpdateCtx<'a> {
    pub is_insert: bool,
    pub filter: Option<&'a Filter>,
    pub array_filters: &'a [(String, Filter)],
}

fn op_kind(name: &str) -> Option<OpKind> {
    Some(match name {
        "$set" => OpKind::Set,
        "$unset" => OpKind::Unset,
        "$inc" => OpKind::Inc,
        "$mul" => OpKind::Mul,
        "$rename" => OpKind::Rename,
        "$setOnInsert" => OpKind::SetOnInsert,
        "$min" => OpKind::Min,
        "$max" => OpKind::Max,
        "$currentDate" => OpKind::CurrentDate,
        "$push" => OpKind::Push,
        "$addToSet" => OpKind::AddToSet,
        "$pop" => OpKind::Pop,
        "$pull" => OpKind::Pull,
        "$pullAll" => OpKind::PullAll,
        "$bit" => OpKind::Bit,
        _ => return None,
    })
}

impl UpdateSpec {
    pub fn parse(u: &Bson) -> Result<UpdateSpec> {
        match u {
            Bson::Array(stages) => Ok(UpdateSpec::Pipeline(aggregate::parse_update_pipeline(stages)?)),
            Bson::Document(d) => Self::parse_doc(d),
            _ => Err(MongoError::failed_to_parse("Update argument must be either an object or an array")),
        }
    }

    pub fn parse_doc(d: &Document) -> Result<UpdateSpec> {
        let is_ops = d.keys().next().is_some_and(|k| k.starts_with('$'));
        if !is_ops {
            if let Some(k) = d.keys().find(|k| k.starts_with('$')) {
                return Err(MongoError::new(
                    codes::DOLLAR_PREFIXED_FIELD_NAME,
                    format!(
                        "The dollar ($) prefixed field '{k}' in '{k}' is not allowed in the context of an update's replacement document. Consider using an aggregation pipeline with $replaceWith."
                    ),
                ));
            }
            return Ok(UpdateSpec::Replacement(d.clone()));
        }
        let mut ops = Vec::new();
        for (name, arg) in d {
            let kind = op_kind(name).ok_or_else(|| {
                MongoError::failed_to_parse(format!("Unknown modifier: {name}. Expected a valid update modifier or pipeline-style update specified as an array"))
            })?;
            let Bson::Document(fields) = arg else {
                return Err(MongoError::failed_to_parse(format!(
                    "Modifiers operate on fields but we found type {} instead. For example: {{$mod: {{<field>: ...}}}} not {{{name}: {arg}}}",
                    type_name(arg)
                )));
            };
            for (path, v) in fields {
                if path.is_empty() || path.split('.').any(str::is_empty) {
                    return Err(MongoError::new(codes::EMPTY_FIELD_NAME, "An update path cannot contain empty fields"));
                }
                if kind == OpKind::Rename {
                    let Bson::String(_) = v else {
                        return Err(MongoError::bad_value(format!(
                            "The 'to' field for $rename must be a string: {path}: {v}"
                        )));
                    };
                }
                ops.push(UpdateOp { kind, path: path.clone(), arg: v.clone() });
            }
        }
        check_conflicts(&ops)?;
        // MongoDB (5.0+) applies updates to fields in lexicographic order.
        ops.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(UpdateSpec::Operators(ops))
    }

    pub fn has_positional(&self) -> bool {
        matches!(self, UpdateSpec::Operators(ops) if ops.iter().any(|o| o.path.split('.').any(|p| p == "$")))
    }
}

fn check_conflicts(ops: &[UpdateOp]) -> Result<()> {
    let mut paths: Vec<&str> = Vec::new();
    for op in ops {
        paths.push(&op.path);
        if op.kind == OpKind::Rename
            && let Bson::String(to) = &op.arg
        {
            paths.push(to);
        }
    }
    for (i, a) in paths.iter().enumerate() {
        for b in &paths[i + 1..] {
            let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
            if long == short || long.starts_with(&format!("{short}.")) {
                return Err(MongoError::new(
                    codes::CONFLICTING_UPDATE_OPERATORS,
                    format!("Updating the path '{long}' would create a conflict at '{short}'"),
                ));
            }
        }
    }
    Ok(())
}

/// Applies an update to `doc`. Returns whether the document changed.
pub fn apply(doc: &mut Document, spec: &UpdateSpec, ctx: &UpdateCtx) -> Result<bool> {
    let original_id = doc.get("_id").cloned();
    let before = doc.clone();
    match spec {
        UpdateSpec::Replacement(r) => {
            if let (Some(new_id), Some(old)) = (r.get("_id"), &original_id)
                && (!values_equal(new_id, old) || std::mem::discriminant(new_id) != std::mem::discriminant(old))
            {
                return Err(immutable_id_error(new_id));
            }
            let mut out = Document::new();
            if let Some(id) = &original_id {
                out.insert("_id", id.clone());
            }
            for (k, v) in r {
                if k != "_id" {
                    out.insert(k.clone(), v.clone());
                }
            }
            if original_id.is_none()
                && let Some(id) = r.get("_id")
            {
                let mut with_id = Document::new();
                with_id.insert("_id", id.clone());
                with_id.extend(out);
                out = with_id;
            }
            *doc = out;
        }
        UpdateSpec::Operators(ops) => {
            for op in ops {
                if op.kind == OpKind::SetOnInsert && !ctx.is_insert {
                    continue;
                }
                let targets = expand_positional(doc, &op.path, ctx)?;
                for parts in targets {
                    apply_op(doc, op, &parts)?;
                }
            }
        }
        UpdateSpec::Pipeline(stages) => {
            let out = aggregate::run_update_pipeline(stages, doc.clone())?;
            *doc = out;
            if let Some(id) = &original_id
                && doc.get("_id").is_none()
            {
                let mut with_id = Document::new();
                with_id.insert("_id", id.clone());
                with_id.extend(std::mem::take(doc));
                *doc = with_id;
            }
        }
    }
    if let Some(old) = &original_id {
        match doc.get("_id") {
            Some(new_id)
                if values_equal(new_id, old) && std::mem::discriminant(new_id) == std::mem::discriminant(old) => {}
            Some(new_id) if !ctx.is_insert => return Err(immutable_id_error(new_id)),
            None if !ctx.is_insert => return Err(immutable_id_error(&Bson::Null)),
            _ => {}
        }
    }
    Ok(*doc != before || doc.keys().ne(before.keys()))
}

fn immutable_id_error(new_id: &Bson) -> MongoError {
    MongoError::new(
        codes::IMMUTABLE_FIELD,
        format!("Performing an update on the path '_id' would modify the immutable field '_id' (new value: {new_id})"),
    )
}

// ---------------------------------------------------------------------------------------------
// Positional operators: `$`, `$[]`, `$[identifier]`
// ---------------------------------------------------------------------------------------------

fn expand_positional(doc: &Document, path: &str, ctx: &UpdateCtx) -> Result<Vec<Vec<String>>> {
    let parts: Vec<String> = path.split('.').map(str::to_string).collect();
    if !parts.iter().any(|p| p.starts_with('$')) {
        return Ok(vec![parts]);
    }
    let mut out = Vec::new();
    walk(Some(&Bson::Document(doc.clone())), &parts, Vec::new(), doc, ctx, &mut out)?;
    Ok(out)
}

fn walk(
    value: Option<&Bson>,
    parts: &[String],
    prefix: Vec<String>,
    root: &Document,
    ctx: &UpdateCtx,
    out: &mut Vec<Vec<String>>,
) -> Result<()> {
    if parts.is_empty() {
        out.push(prefix);
        return Ok(());
    }
    let p = parts[0].as_str();
    if p == "$" {
        let array_path = prefix.join(".");
        let idx = ctx.filter.and_then(|f| positional_index(root, &array_path, f)).ok_or_else(|| {
            MongoError::bad_value("The positional operator did not find the match needed from the query.")
        })?;
        let elem = match value {
            Some(Bson::Array(a)) => a.get(idx),
            _ => None,
        };
        let mut next = prefix.clone();
        next.push(idx.to_string());
        return walk(elem, &parts[1..], next, root, ctx, out);
    }
    if p.starts_with("$[") && p.ends_with(']') {
        let ident = &p[2..p.len() - 1];
        let Some(Bson::Array(arr)) = value else {
            if ctx.is_insert {
                return Ok(());
            }
            return Err(MongoError::bad_value(format!(
                "The path '{}' must exist in the document in order to apply array updates.",
                prefix.join(".")
            )));
        };
        let filter = if ident.is_empty() {
            None
        } else {
            Some(ctx.array_filters.iter().find(|(id, _)| id == ident).map(|(_, f)| f).ok_or_else(|| {
                MongoError::bad_value(format!("No array filter found for identifier '{ident}' in path '{}'", p))
            })?)
        };
        for (i, e) in arr.iter().enumerate() {
            let selected = match filter {
                None => true,
                Some(f) => {
                    let mut wrapper = Document::new();
                    wrapper.insert(ident, e.clone());
                    f.matches(&wrapper)
                }
            };
            if selected {
                let mut next = prefix.clone();
                next.push(i.to_string());
                walk(Some(e), &parts[1..], next, root, ctx, out)?;
            }
        }
        return Ok(());
    }
    let next_val = match value {
        Some(Bson::Document(d)) => d.get(p),
        Some(Bson::Array(a)) => p.parse::<usize>().ok().and_then(|i| a.get(i)),
        _ => None,
    };
    let mut next = prefix;
    next.push(p.to_string());
    walk(next_val, &parts[1..], next, root, ctx, out)
}

/// The index of the first element of the array at `array_path` that satisfies the query
/// predicates on that array (what the positional `$` refers to).
pub fn positional_index(doc: &Document, array_path: &str, filter: &Filter) -> Option<usize> {
    let Some(Bson::Array(arr)) = get_path(doc, array_path) else { return None };
    let preds: Vec<(&str, &Pred)> = filter
        .top_level_preds()
        .into_iter()
        .filter(|(p, _)| *p == array_path || p.starts_with(&format!("{array_path}.")))
        .collect();
    if preds.is_empty() {
        return None;
    }
    arr.iter().position(|elem| {
        preds.iter().all(|(path, pred)| {
            if *path == array_path {
                match pred {
                    Pred::ElemMatch(em) => em.matches_element(elem),
                    other => other.eval_value(elem),
                }
            } else {
                pred.eval(&query_values_in(elem, &path[array_path.len() + 1..]))
            }
        })
    })
}

// ---------------------------------------------------------------------------------------------
// Concrete path access
// ---------------------------------------------------------------------------------------------

fn get_value<'a>(doc: &'a Document, parts: &[String]) -> Option<&'a Bson> {
    let mut cur = doc.get(&parts[0])?;
    for p in &parts[1..] {
        cur = match cur {
            Bson::Document(d) => d.get(p)?,
            Bson::Array(a) => a.get(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn not_viable(field: &str, container: &str, v: &Bson) -> MongoError {
    MongoError::new(codes::PATH_NOT_VIABLE, format!("Cannot create field '{field}' in element {{{container}: {v}}}"))
}

pub fn set_value(doc: &mut Document, parts: &[String], value: Bson) -> Result<()> {
    let key = &parts[0];
    if parts.len() == 1 {
        doc.insert(key.clone(), value);
        return Ok(());
    }
    if !doc.contains_key(key) {
        doc.insert(key.clone(), Document::new());
    }
    let child = doc.get_mut(key).unwrap();
    set_in_value(child, key, &parts[1..], value)
}

fn set_in_value(v: &mut Bson, container: &str, parts: &[String], value: Bson) -> Result<()> {
    match v {
        Bson::Document(d) => set_value(d, parts, value),
        Bson::Array(arr) => {
            let idx: usize =
                parts[0].parse().map_err(|_| not_viable(&parts[0], container, &Bson::Array(arr.clone())))?;
            if idx > 1_500_000 {
                return Err(MongoError::bad_value("can't backfill array to larger than 1500000 elements"));
            }
            while arr.len() <= idx {
                arr.push(Bson::Null);
            }
            if parts.len() == 1 {
                arr[idx] = value;
                Ok(())
            } else {
                if matches!(arr[idx], Bson::Null) {
                    arr[idx] = Bson::Document(Document::new());
                }
                set_in_value(&mut arr[idx], &parts[0], &parts[1..], value)
            }
        }
        other => Err(not_viable(&parts[0], container, other)),
    }
}

fn remove_value(doc: &mut Document, parts: &[String]) {
    if parts.len() == 1 {
        doc.remove(&parts[0]);
        return;
    }
    match doc.get_mut(&parts[0]) {
        Some(Bson::Document(d)) => remove_value(d, &parts[1..]),
        Some(Bson::Array(a)) => remove_in_array(a, &parts[1..]),
        _ => {}
    }
}

fn remove_in_array(arr: &mut [Bson], parts: &[String]) {
    let Ok(idx) = parts[0].parse::<usize>() else { return };
    let Some(e) = arr.get_mut(idx) else { return };
    if parts.len() == 1 {
        // $unset on an array element sets it to null rather than shifting the array.
        *e = Bson::Null;
        return;
    }
    match e {
        Bson::Document(d) => remove_value(d, &parts[1..]),
        Bson::Array(a) => remove_in_array(a, &parts[1..]),
        _ => {}
    }
}

fn id_of(doc: &Document) -> String {
    doc.get("_id").map(|v| v.to_string()).unwrap_or_else(|| "null".into())
}

fn array_required(doc: &Document, path: &str, v: &Bson) -> MongoError {
    MongoError::bad_value(format!(
        "The field '{path}' must be an array but is of type {} in document {{_id: {}}}",
        type_name(v),
        id_of(doc)
    ))
}

// ---------------------------------------------------------------------------------------------
// Operators
// ---------------------------------------------------------------------------------------------

fn apply_op(doc: &mut Document, op: &UpdateOp, parts: &[String]) -> Result<()> {
    let path = parts.join(".");
    match op.kind {
        OpKind::Set | OpKind::SetOnInsert => set_value(doc, parts, op.arg.clone()),
        OpKind::Unset => {
            remove_value(doc, parts);
            Ok(())
        }
        OpKind::Inc | OpKind::Mul => {
            let name = if op.kind == OpKind::Inc { "$inc" } else { "$mul" };
            if !is_number(&op.arg) {
                return Err(MongoError::type_mismatch(format!(
                    "Cannot {} with non-numeric argument: {{{path}: {}}}",
                    if op.kind == OpKind::Inc { "increment" } else { "multiply" },
                    op.arg
                )));
            }
            let new = match get_value(doc, parts) {
                None => {
                    if op.kind == OpKind::Inc {
                        op.arg.clone()
                    } else {
                        match &op.arg {
                            Bson::Int32(_) => Bson::Int32(0),
                            Bson::Int64(_) => Bson::Int64(0),
                            _ => Bson::Double(0.0),
                        }
                    }
                }
                Some(cur) if is_number(cur) => {
                    if op.kind == OpKind::Inc { add_values(cur, &op.arg) } else { mul_values(cur, &op.arg) }.unwrap()
                }
                Some(cur) => {
                    return Err(MongoError::type_mismatch(format!(
                        "Cannot apply {name} to a value of non-numeric type. {{_id: {}}} has the field '{path}' of non-numeric type {}",
                        id_of(doc),
                        type_name(cur)
                    )));
                }
            };
            set_value(doc, parts, new)
        }
        OpKind::Min | OpKind::Max => {
            let replace = match get_value(doc, parts) {
                None => true,
                Some(cur) => {
                    let o = compare(&op.arg, cur);
                    if op.kind == OpKind::Min { o == Ordering::Less } else { o == Ordering::Greater }
                }
            };
            if replace {
                set_value(doc, parts, op.arg.clone())?;
            }
            Ok(())
        }
        OpKind::CurrentDate => {
            let ts = matches!(&op.arg, Bson::Document(d) if d.get_str("$type").ok() == Some("timestamp"));
            let now = DateTime::now();
            let v = if ts {
                Bson::Timestamp(Timestamp { time: (now.timestamp_millis() / 1000) as u32, increment: 1 })
            } else {
                Bson::DateTime(now)
            };
            set_value(doc, parts, v)
        }
        OpKind::Rename => {
            let Bson::String(to) = &op.arg else { unreachable!() };
            let Some(v) = get_value(doc, parts).cloned() else { return Ok(()) };
            remove_value(doc, parts);
            let to_parts: Vec<String> = to.split('.').map(str::to_string).collect();
            set_value(doc, &to_parts, v)
        }
        OpKind::Push => apply_push(doc, &path, parts, &op.arg),
        OpKind::AddToSet => {
            let items = match &op.arg {
                Bson::Document(d) if d.contains_key("$each") => match d.get("$each") {
                    Some(Bson::Array(a)) => a.clone(),
                    _ => return Err(MongoError::type_mismatch("The argument to $each in $addToSet must be an array")),
                },
                other => vec![other.clone()],
            };
            let mut arr = match get_value(doc, parts) {
                None => vec![],
                Some(Bson::Array(a)) => a.clone(),
                Some(other) => return Err(array_required(doc, &path, other)),
            };
            for it in items {
                if !arr.iter().any(|e| values_equal(e, &it)) {
                    arr.push(it);
                }
            }
            set_value(doc, parts, Bson::Array(arr))
        }
        OpKind::Pop => {
            let first = as_i64(&op.arg).is_some_and(|n| n < 0);
            match get_value(doc, parts) {
                None => Ok(()),
                Some(Bson::Array(a)) => {
                    let mut a = a.clone();
                    if !a.is_empty() {
                        if first {
                            a.remove(0);
                        } else {
                            a.pop();
                        }
                    }
                    set_value(doc, parts, Bson::Array(a))
                }
                Some(other) => Err(MongoError::type_mismatch(format!(
                    "Path '{path}' contains an element of non-array type '{}'",
                    type_name(other)
                ))),
            }
        }
        OpKind::Pull | OpKind::PullAll => {
            let Some(cur) = get_value(doc, parts) else { return Ok(()) };
            let Bson::Array(arr) = cur else {
                return Err(MongoError::bad_value("Cannot apply $pull to a non-array value"));
            };
            let keep: Vec<Bson> = if op.kind == OpKind::PullAll {
                let Bson::Array(remove) = &op.arg else {
                    return Err(MongoError::bad_value("$pullAll requires an array argument"));
                };
                arr.iter().filter(|e| !remove.iter().any(|r| values_equal(e, r))).cloned().collect()
            } else {
                let matcher = PullMatcher::new(&op.arg)?;
                arr.iter().filter(|e| !matcher.matches(e)).cloned().collect()
            };
            set_value(doc, parts, Bson::Array(keep))
        }
        OpKind::Bit => {
            let Bson::Document(spec) = &op.arg else { return Err(MongoError::bad_value("$bit needs an object")) };
            let mut cur = match get_value(doc, parts) {
                None => Bson::Int32(0),
                Some(v @ (Bson::Int32(_) | Bson::Int64(_))) => v.clone(),
                Some(other) => {
                    return Err(MongoError::bad_value(format!(
                        "Cannot apply $bit to a value of non-integral type {}",
                        type_name(other)
                    )));
                }
            };
            for (bop, arg) in spec {
                let (a, b) = (
                    as_i64(&cur).unwrap_or(0),
                    as_i64(arg).ok_or_else(|| MongoError::bad_value("$bit argument must be an integer"))?,
                );
                let r = match bop.as_str() {
                    "and" => a & b,
                    "or" => a | b,
                    "xor" => a ^ b,
                    other => {
                        return Err(MongoError::bad_value(format!(
                            "The $bit modifier only supports 'and', 'or', and 'xor', not '{other}'"
                        )));
                    }
                };
                cur = if matches!((&cur, arg), (Bson::Int32(_), Bson::Int32(_))) {
                    Bson::Int32(r as i32)
                } else {
                    Bson::Int64(r)
                };
            }
            set_value(doc, parts, cur)
        }
    }
}

fn apply_push(doc: &mut Document, path: &str, parts: &[String], arg: &Bson) -> Result<()> {
    let (items, position, slice, sort) = match arg {
        Bson::Document(d) if d.contains_key("$each") => {
            let Some(Bson::Array(each)) = d.get("$each") else {
                return Err(MongoError::bad_value("The argument to $each in $push must be an array"));
            };
            for k in d.keys() {
                if !matches!(k.as_str(), "$each" | "$slice" | "$sort" | "$position") {
                    return Err(MongoError::bad_value(format!("Unrecognized clause in $push: {k}")));
                }
            }
            (
                each.clone(),
                d.get("$position").and_then(as_i64),
                d.get("$slice").and_then(as_i64),
                d.get("$sort").cloned(),
            )
        }
        other => (vec![other.clone()], None, None, None),
    };
    let mut arr = match get_value(doc, parts) {
        None => vec![],
        Some(Bson::Array(a)) => a.clone(),
        Some(other) => return Err(array_required(doc, path, other)),
    };
    let pos = match position {
        None => arr.len(),
        Some(p) if p < 0 => (arr.len() as i64 + p).max(0) as usize,
        Some(p) => (p as usize).min(arr.len()),
    };
    arr.splice(pos..pos, items);
    if let Some(s) = sort {
        match &s {
            Bson::Document(spec) => {
                let spec = SortSpec::parse(spec)?;
                let mut docs: Vec<(Document, Bson)> = arr
                    .into_iter()
                    .map(|e| (if let Bson::Document(d) = &e { d.clone() } else { Document::new() }, e))
                    .collect();
                docs.sort_by(|a, b| {
                    for (p, asc) in &spec.keys {
                        let o = compare(&SortSpec::key_value(&a.0, p, *asc), &SortSpec::key_value(&b.0, p, *asc));
                        let o = if *asc { o } else { o.reverse() };
                        if o != Ordering::Equal {
                            return o;
                        }
                    }
                    Ordering::Equal
                });
                arr = docs.into_iter().map(|(_, e)| e).collect();
            }
            other => {
                let desc = as_i64(other).is_some_and(|n| n < 0);
                arr.sort_by(|a, b| if desc { compare(b, a) } else { compare(a, b) });
            }
        }
    }
    if let Some(n) = slice {
        if n >= 0 {
            arr.truncate(n as usize);
        } else {
            let keep = (-n) as usize;
            if arr.len() > keep {
                arr.drain(..arr.len() - keep);
            }
        }
    }
    set_value(doc, parts, Bson::Array(arr))
}

enum PullMatcher {
    Value(Bson),
    Pred(Pred),
    Doc(Filter),
}

impl PullMatcher {
    fn new(arg: &Bson) -> Result<PullMatcher> {
        Ok(match arg {
            Bson::Document(d) if d.keys().next().is_some_and(|k| k.starts_with('$')) => {
                let f = Filter::parse(&bson::doc! { "x": d.clone() })?;
                match f {
                    Filter::Path(_, p) => PullMatcher::Pred(p),
                    _ => return Err(MongoError::bad_value("invalid $pull condition")),
                }
            }
            Bson::Document(d) => PullMatcher::Doc(Filter::parse(d)?),
            other => PullMatcher::Value(other.clone()),
        })
    }

    fn matches(&self, e: &Bson) -> bool {
        match self {
            PullMatcher::Value(v) => values_equal(e, v),
            PullMatcher::Pred(p) => p.eval_value(e),
            PullMatcher::Doc(f) => matches!(e, Bson::Document(d) if f.matches(d)),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Upserts
// ---------------------------------------------------------------------------------------------

/// Builds the document an upsert inserts: equality fields from the filter, then the update.
pub fn upsert_document(filter: &Filter, spec: &UpdateSpec, ctx: &UpdateCtx) -> Result<Document> {
    let mut eqs = Vec::new();
    filter.equality_fields(&mut eqs);
    let mut seed = Document::new();
    for (path, v) in eqs {
        if path.split('.').any(|p| p.starts_with('$')) {
            continue;
        }
        if let Bson::Document(d) = &v
            && d.keys().next().is_some_and(|k| k.starts_with('$'))
        {
            continue;
        }
        set_path_simple(&mut seed, &path, v);
    }
    let mut doc = match spec {
        UpdateSpec::Replacement(r) => {
            let mut d = Document::new();
            if let Some(id) = r.get("_id").or_else(|| seed.get("_id")) {
                d.insert("_id", id.clone());
            }
            for (k, v) in r {
                if k != "_id" {
                    d.insert(k.clone(), v.clone());
                }
            }
            d
        }
        _ => {
            let mut d = seed;
            apply(&mut d, spec, ctx)?;
            d
        }
    };
    if !doc.contains_key("_id") {
        doc.insert("_id", ObjectId::new());
    }
    Ok(ensure_id_first(doc))
}

/// MongoDB stores `_id` as the first field.
pub fn ensure_id_first(doc: Document) -> Document {
    if doc.keys().next().map(String::as_str) == Some("_id") || !doc.contains_key("_id") {
        return doc;
    }
    let mut out = Document::new();
    out.insert("_id", doc.get("_id").unwrap().clone());
    for (k, v) in doc {
        if k != "_id" {
            out.insert(k, v);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn up(d: Document, u: Document) -> Document {
        up_with(d, u, None, &[])
    }

    fn up_with(mut d: Document, u: Document, filter: Option<Document>, af: &[(String, Filter)]) -> Document {
        let spec = UpdateSpec::parse_doc(&u).unwrap();
        let f = filter.map(|f| Filter::parse(&f).unwrap());
        let ctx = UpdateCtx { is_insert: false, filter: f.as_ref(), array_filters: af };
        apply(&mut d, &spec, &ctx).unwrap();
        d
    }

    #[test]
    fn field_operators() {
        let d = doc! {"_id": 1, "a": 1, "n": 5};
        assert_eq!(up(d.clone(), doc! {"$set": {"b.c": 2}}), doc! {"_id": 1, "a": 1, "n": 5, "b": {"c": 2}});
        assert_eq!(up(d.clone(), doc! {"$inc": {"n": 2, "m": 1}}), doc! {"_id": 1, "a": 1, "n": 7, "m": 1});
        assert_eq!(up(d.clone(), doc! {"$unset": {"a": ""}}), doc! {"_id": 1, "n": 5});
        assert_eq!(up(d.clone(), doc! {"$rename": {"a": "z"}}), doc! {"_id": 1, "n": 5, "z": 1});
        assert_eq!(up(d.clone(), doc! {"$min": {"n": 3}, "$max": {"a": 10}}), doc! {"_id": 1, "a": 10, "n": 3});
        assert_eq!(up(d, doc! {"$mul": {"n": 2.5}}), doc! {"_id": 1, "a": 1, "n": 12.5});
    }

    #[test]
    fn inc_overflow_promotes_to_long() {
        let d = up(doc! {"_id": 1, "n": i32::MAX}, doc! {"$inc": {"n": 1}});
        assert_eq!(d.get("n"), Some(&Bson::Int64(i32::MAX as i64 + 1)));
    }

    #[test]
    fn array_operators() {
        let d = doc! {"_id": 1, "xs": [3, 1]};
        assert_eq!(up(d.clone(), doc! {"$push": {"xs": 2}}), doc! {"_id": 1, "xs": [3, 1, 2]});
        assert_eq!(
            up(d.clone(), doc! {"$push": {"xs": {"$each": [5, 0], "$sort": 1, "$slice": 3}}}),
            doc! {"_id": 1, "xs": [0, 1, 3]}
        );
        assert_eq!(up(d.clone(), doc! {"$addToSet": {"xs": {"$each": [1, 4]}}}), doc! {"_id": 1, "xs": [3, 1, 4]});
        assert_eq!(up(d.clone(), doc! {"$pop": {"xs": -1}}), doc! {"_id": 1, "xs": [1]});
        assert_eq!(up(d.clone(), doc! {"$pull": {"xs": {"$gt": 2}}}), doc! {"_id": 1, "xs": [1]});
        assert_eq!(up(d, doc! {"$pullAll": {"xs": [1, 3]}}), doc! {"_id": 1, "xs": []});
    }

    #[test]
    fn positional_operators() {
        let d = doc! {"_id": 1, "grades": [{"g": 80, "n": "a"}, {"g": 95, "n": "b"}, {"g": 90, "n": "c"}]};
        let r = up_with(d.clone(), doc! {"$set": {"grades.$.g": 100}}, Some(doc! {"grades.n": "c"}), &[]);
        assert_eq!(r.get_array("grades").unwrap()[2], Bson::Document(doc! {"g": 100, "n": "c"}));
        let r = up_with(d.clone(), doc! {"$inc": {"grades.$[].g": 1}}, None, &[]);
        assert_eq!(r.get_array("grades").unwrap()[0], Bson::Document(doc! {"g": 81, "n": "a"}));
        let af = vec![("x".to_string(), Filter::parse(&doc! {"x.g": {"$gte": 90}}).unwrap())];
        let r = up_with(d, doc! {"$set": {"grades.$[x].top": true}}, None, &af);
        let tops: Vec<bool> = r
            .get_array("grades")
            .unwrap()
            .iter()
            .map(|g| g.as_document().unwrap().get_bool("top").unwrap_or(false))
            .collect();
        assert_eq!(tops, vec![false, true, true]);
    }

    #[test]
    fn immutable_id_and_conflicts() {
        let spec = UpdateSpec::parse_doc(&doc! {"$set": {"_id": 2}}).unwrap();
        let mut d = doc! {"_id": 1};
        let ctx = UpdateCtx { is_insert: false, filter: None, array_filters: &[] };
        assert_eq!(apply(&mut d, &spec, &ctx).unwrap_err().code, codes::IMMUTABLE_FIELD);
        assert!(UpdateSpec::parse_doc(&doc! {"$set": {"a": 1}, "$inc": {"a.b": 1}}).is_err());
    }

    #[test]
    fn replacement_keeps_id() {
        let spec = UpdateSpec::parse_doc(&doc! {"x": 1}).unwrap();
        let mut d = doc! {"_id": 7, "a": 1};
        let ctx = UpdateCtx { is_insert: false, filter: None, array_filters: &[] };
        assert!(apply(&mut d, &spec, &ctx).unwrap());
        assert_eq!(d, doc! {"_id": 7, "x": 1});
    }

    #[test]
    fn upsert_seeds_from_filter() {
        let f = Filter::parse(&doc! {"email": "a@b.c", "age": {"$gt": 3}}).unwrap();
        let spec = UpdateSpec::parse_doc(&doc! {"$set": {"name": "A"}, "$setOnInsert": {"created": true}}).unwrap();
        let ctx = UpdateCtx { is_insert: true, filter: Some(&f), array_filters: &[] };
        let d = upsert_document(&f, &spec, &ctx).unwrap();
        assert_eq!(d.keys().next().unwrap(), "_id");
        assert_eq!(d.get_str("email").unwrap(), "a@b.c");
        assert!(d.get_bool("created").unwrap());
        assert!(d.get("age").is_none());
    }
}
