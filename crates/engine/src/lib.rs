//! LocalMongo engine: storage, query, update and aggregation with MongoDB semantics.
//!
//! The engine has no networking; `localmongo-server` exposes it over the MongoDB wire protocol.

pub mod aggregate;
pub mod bson_cmp;
pub mod collection;
pub mod datetime;
pub mod engine;
pub mod error;
pub mod expr;
pub mod index;
pub mod path;
pub mod projection;
pub mod query;
pub mod sort;
pub mod storage;
pub mod transaction;
pub mod update;

pub use engine::{
    CollStats, CollectionInfo, CreateIndexesResult, DeleteStatement, Engine, FindAndModifyRequest, FindAndModifyResult,
    FindRequest, UpdateStatement, WriteResult,
};
pub use error::{MongoError, Result, codes};
pub use transaction::Transaction;
