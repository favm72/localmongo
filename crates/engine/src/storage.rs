//! Persistence. The engine keeps the working set in memory; a [`Storage`] makes it durable.
//!
//! - [`MemoryStorage`]: nothing is written (tests, throwaway instances).
//! - [`RedbStorage`]: one `redb` file per instance. A `catalog` table maps each namespace to its
//!   metadata (options + index specs) and each collection has its own table `c_<uuid>` mapping
//!   record ids to BSON bytes. Every write command commits one ACID transaction.

use bson::Document;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use std::path::Path;

use crate::error::{MongoError, Result};

/// Persistent description of a collection.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectionMeta {
    pub db: String,
    pub name: String,
    /// 16-byte UUID, also used to name the data table (so renames don't move data).
    pub uuid: [u8; 16],
    pub options: Document,
    pub indexes: Vec<Document>,
}

impl CollectionMeta {
    pub fn ns(&self) -> String {
        format!("{}.{}", self.db, self.name)
    }

    pub fn table_name(&self) -> String {
        let hex: String = self.uuid.iter().map(|b| format!("{b:02x}")).collect();
        format!("c_{hex}")
    }

    fn to_document(&self) -> Document {
        bson::doc! {
            "db": self.db.clone(),
            "name": self.name.clone(),
            "uuid": bson::Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: self.uuid.to_vec() },
            "options": self.options.clone(),
            "indexes": self.indexes.iter().cloned().map(bson::Bson::Document).collect::<Vec<_>>(),
        }
    }

    fn from_document(d: &Document) -> Result<CollectionMeta> {
        let bad = || MongoError::internal("corrupt catalog entry");
        let uuid = d.get_binary_generic("uuid").ok().cloned().or_else(|| match d.get("uuid") {
            Some(bson::Bson::Binary(b)) => Some(b.bytes.clone()),
            _ => None,
        });
        let uuid: [u8; 16] = uuid.and_then(|u| u.try_into().ok()).ok_or_else(bad)?;
        Ok(CollectionMeta {
            db: d.get_str("db").map_err(|_| bad())?.to_string(),
            name: d.get_str("name").map_err(|_| bad())?.to_string(),
            uuid,
            options: d.get_document("options").cloned().unwrap_or_default(),
            indexes: d
                .get_array("indexes")
                .map(|a| a.iter().filter_map(|b| b.as_document().cloned()).collect())
                .unwrap_or_default(),
        })
    }
}

/// A change to one record: `Some(doc)` writes it, `None` deletes it.
pub type RecordChange<'a> = (u64, Option<&'a Document>);

/// A collection as loaded from storage: its metadata and its `(record id, document)` pairs.
pub type LoadedCollection = (CollectionMeta, Vec<(u64, Document)>);

pub trait Storage: Send + Sync {
    /// Loads every collection with its records (called once at startup).
    fn load(&self) -> Result<Vec<LoadedCollection>>;
    /// Creates or updates a collection's metadata. `old_ns` removes a previous key (renames).
    fn put_meta(&self, meta: &CollectionMeta, old_ns: Option<&str>) -> Result<()>;
    /// Drops a collection and all its records.
    fn drop_collection(&self, meta: &CollectionMeta) -> Result<()>;
    /// Writes record changes atomically.
    fn write(&self, meta: &CollectionMeta, changes: &[RecordChange]) -> Result<()>;
    /// Writes the changes of several collections atomically (a committed transaction).
    fn write_many(&self, writes: &[(&CollectionMeta, Vec<RecordChange>)]) -> Result<()> {
        for (meta, changes) in writes {
            self.write(meta, changes)?;
        }
        Ok(())
    }
    /// Whether data survives a restart.
    fn is_persistent(&self) -> bool;
}

pub struct MemoryStorage;

impl Storage for MemoryStorage {
    fn load(&self) -> Result<Vec<LoadedCollection>> {
        Ok(vec![])
    }
    fn put_meta(&self, _meta: &CollectionMeta, _old_ns: Option<&str>) -> Result<()> {
        Ok(())
    }
    fn drop_collection(&self, _meta: &CollectionMeta) -> Result<()> {
        Ok(())
    }
    fn write(&self, _meta: &CollectionMeta, _changes: &[RecordChange]) -> Result<()> {
        Ok(())
    }
    fn is_persistent(&self) -> bool {
        false
    }
}

const CATALOG: TableDefinition<&str, &[u8]> = TableDefinition::new("catalog");

pub struct RedbStorage {
    db: Database,
    durability: Durability,
}

fn storage_err(e: impl std::fmt::Display) -> MongoError {
    MongoError::internal(format!("storage error: {e}"))
}

impl RedbStorage {
    /// Opens (or creates) the data file. Fails if another process has it open.
    pub fn open(path: &Path) -> Result<RedbStorage> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(storage_err)?;
        }
        let db = Database::create(path).map_err(|e| {
            MongoError::internal(format!(
                "cannot open data file {}: {e} (is another LocalMongo instance using it?)",
                path.display()
            ))
        })?;
        let tx = db.begin_write().map_err(storage_err)?;
        tx.open_table(CATALOG).map_err(storage_err)?;
        tx.commit().map_err(storage_err)?;
        Ok(RedbStorage { db, durability: Durability::Immediate })
    }

    /// Trades crash-safety for speed: commits are not fsynced (data still reaches the OS).
    pub fn set_fast_commits(&mut self, fast: bool) {
        self.durability = if fast { Durability::None } else { Durability::Immediate };
    }

    fn begin(&self) -> Result<redb::WriteTransaction> {
        let mut tx = self.db.begin_write().map_err(storage_err)?;
        tx.set_durability(self.durability).map_err(storage_err)?;
        Ok(tx)
    }
}

impl Storage for RedbStorage {
    fn load(&self) -> Result<Vec<LoadedCollection>> {
        let tx = self.db.begin_read().map_err(storage_err)?;
        let catalog = tx.open_table(CATALOG).map_err(storage_err)?;
        let mut out = Vec::new();
        for entry in catalog.iter().map_err(storage_err)? {
            let (_, v) = entry.map_err(storage_err)?;
            let meta = CollectionMeta::from_document(&Document::from_reader(v.value()).map_err(storage_err)?)?;
            let name = meta.table_name();
            let def: TableDefinition<u64, &[u8]> = TableDefinition::new(&name);
            let mut records = Vec::new();
            match tx.open_table(def) {
                Ok(table) => {
                    for r in table.iter().map_err(storage_err)? {
                        let (k, v) = r.map_err(storage_err)?;
                        records.push((k.value(), Document::from_reader(v.value()).map_err(storage_err)?));
                    }
                }
                Err(redb::TableError::TableDoesNotExist(_)) => {}
                Err(e) => return Err(storage_err(e)),
            }
            out.push((meta, records));
        }
        Ok(out)
    }

    fn put_meta(&self, meta: &CollectionMeta, old_ns: Option<&str>) -> Result<()> {
        let tx = self.begin()?;
        {
            let mut catalog = tx.open_table(CATALOG).map_err(storage_err)?;
            if let Some(old) = old_ns {
                catalog.remove(old).map_err(storage_err)?;
            }
            let bytes = meta.to_document().to_vec().map_err(storage_err)?;
            catalog.insert(meta.ns().as_str(), bytes.as_slice()).map_err(storage_err)?;
            let name = meta.table_name();
            let def: TableDefinition<u64, &[u8]> = TableDefinition::new(&name);
            tx.open_table(def).map_err(storage_err)?;
        }
        tx.commit().map_err(storage_err)
    }

    fn drop_collection(&self, meta: &CollectionMeta) -> Result<()> {
        let tx = self.begin()?;
        {
            let mut catalog = tx.open_table(CATALOG).map_err(storage_err)?;
            catalog.remove(meta.ns().as_str()).map_err(storage_err)?;
            let name = meta.table_name();
            let def: TableDefinition<u64, &[u8]> = TableDefinition::new(&name);
            tx.delete_table(def).map_err(storage_err)?;
        }
        tx.commit().map_err(storage_err)
    }

    fn write(&self, meta: &CollectionMeta, changes: &[RecordChange]) -> Result<()> {
        self.write_many(&[(meta, changes.to_vec())])
    }

    fn write_many(&self, writes: &[(&CollectionMeta, Vec<RecordChange>)]) -> Result<()> {
        if writes.iter().all(|(_, c)| c.is_empty()) {
            return Ok(());
        }
        let tx = self.begin()?;
        for (meta, changes) in writes {
            let name = meta.table_name();
            let def: TableDefinition<u64, &[u8]> = TableDefinition::new(&name);
            let mut table = tx.open_table(def).map_err(storage_err)?;
            for (rid, doc) in changes {
                match doc {
                    Some(d) => {
                        let bytes = d.to_vec().map_err(storage_err)?;
                        table.insert(*rid, bytes.as_slice()).map_err(storage_err)?;
                    }
                    None => {
                        table.remove(*rid).map_err(storage_err)?;
                    }
                }
            }
        }
        tx.commit().map_err(storage_err)
    }

    fn is_persistent(&self) -> bool {
        true
    }
}
