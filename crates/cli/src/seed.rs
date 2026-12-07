//! Extended JSON files: parsing for `import` / `--seed`, writing for `export`.

use std::path::Path;

use anyhow::{Context, Result, bail};
use bson::{Bson, Document};
use localmongo_engine::Engine;

/// Parses a JSON array of documents or newline-delimited JSON (one document per line).
/// Both canonical and relaxed Extended JSON are accepted (`{"$oid": ...}`, `{"$date": ...}`).
pub fn parse_documents(text: &str) -> Result<Vec<Document>> {
    let trimmed = text.trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return Ok(vec![]);
    }
    let values: Vec<serde_json::Value> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).context("invalid JSON array")?
    } else {
        let mut out = Vec::new();
        for (i, line) in trimmed.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            out.push(serde_json::from_str(line).with_context(|| format!("invalid JSON on line {}", i + 1))?);
        }
        out
    };
    values
        .into_iter()
        .enumerate()
        .map(|(i, v)| match Bson::try_from(v).with_context(|| format!("document {i} is not valid Extended JSON"))? {
            Bson::Document(d) => Ok(d),
            other => bail!("document {i} is not an object: {other}"),
        })
        .collect()
}

/// One document as a line of relaxed Extended JSON.
pub fn to_json_line(doc: Document) -> String {
    Bson::Document(doc).into_relaxed_extjson().to_string()
}

/// Loads `DIR/<db>/<collection>.json` (or `.ndjson`) files into the engine.
pub fn seed_directory(engine: &Engine, dir: &Path) -> Result<Vec<(String, String, usize)>> {
    let mut loaded = Vec::new();
    let mut dbs: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("cannot read seed directory {}", dir.display()))?
        .filter_map(|e| e.ok())
        .filter(|e| e.path().is_dir())
        .collect();
    dbs.sort_by_key(|e| e.file_name());
    for db_entry in dbs {
        let db = db_entry.file_name().to_string_lossy().to_string();
        let mut files: Vec<_> = std::fs::read_dir(db_entry.path())?.filter_map(|e| e.ok()).collect();
        files.sort_by_key(|e| e.file_name());
        for f in files {
            let path = f.path();
            let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
            if !matches!(ext, "json" | "ndjson" | "jsonl") {
                continue;
            }
            let coll = path.file_stem().unwrap().to_string_lossy().to_string();
            let text = std::fs::read_to_string(&path).with_context(|| format!("cannot read {}", path.display()))?;
            let docs = parse_documents(&text).with_context(|| format!("in {}", path.display()))?;
            let n = docs.len();
            let r = engine.insert_many(&db, &coll, docs, true)?;
            if let Some((i, e)) = r.errors.first() {
                bail!("{}: document {i}: {e}", path.display());
            }
            loaded.push((db.clone(), coll, n));
        }
    }
    Ok(loaded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_arrays_and_ndjson_with_extended_json() {
        let a = parse_documents(r#"[{"_id": {"$oid": "65a1b2c3d4e5f60718293a4b"}, "n": 1}]"#).unwrap();
        assert!(matches!(a[0].get("_id"), Some(Bson::ObjectId(_))));
        let b = parse_documents("{\"d\": {\"$date\": \"2024-01-02T03:04:05Z\"}}\n\n{\"x\": 2}\n").unwrap();
        assert_eq!(b.len(), 2);
        assert!(matches!(b[0].get("d"), Some(Bson::DateTime(_))));
    }

    #[test]
    fn seeds_from_directory() {
        let dir = tempfile_dir();
        std::fs::create_dir_all(dir.join("shop")).unwrap();
        std::fs::write(dir.join("shop").join("products.json"), r#"[{"name": "a"}, {"name": "b"}]"#).unwrap();
        let e = Engine::in_memory();
        let loaded = seed_directory(&e, &dir).unwrap();
        assert_eq!(loaded, vec![("shop".to_string(), "products".to_string(), 2)]);
        assert_eq!(e.count("shop", "products", &Document::new(), 0, None).unwrap(), 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn tempfile_dir() -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!("localmongo-seed-{}", rand_suffix()));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn rand_suffix() -> u64 {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64
    }
}
