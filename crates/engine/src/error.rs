use bson::{Bson, Document, doc};
use std::fmt;

/// A MongoDB server error: the numeric `code`, its `codeName` and a message.
/// Drivers turn these into typed exceptions, so the codes must match real MongoDB.
#[derive(Debug, Clone, PartialEq)]
pub struct MongoError {
    pub code: i32,
    pub message: String,
    /// Extra fields merged into the error reply (e.g. `keyPattern`/`keyValue` for 11000).
    pub extra: Option<Document>,
}

pub type Result<T> = std::result::Result<T, MongoError>;

pub mod codes {
    pub const INTERNAL_ERROR: i32 = 1;
    pub const BAD_VALUE: i32 = 2;
    pub const NO_SUCH_KEY: i32 = 4;
    pub const FAILED_TO_PARSE: i32 = 9;
    pub const TYPE_MISMATCH: i32 = 14;
    pub const OVERFLOW: i32 = 15;
    pub const ILLEGAL_OPERATION: i32 = 20;
    pub const NAMESPACE_NOT_FOUND: i32 = 26;
    pub const INDEX_NOT_FOUND: i32 = 27;
    pub const PATH_NOT_VIABLE: i32 = 28;
    pub const CONFLICTING_UPDATE_OPERATORS: i32 = 40;
    pub const CURSOR_NOT_FOUND: i32 = 43;
    pub const NAMESPACE_EXISTS: i32 = 48;
    pub const DOLLAR_PREFIXED_FIELD_NAME: i32 = 52;
    pub const EMPTY_FIELD_NAME: i32 = 56;
    pub const DOTTED_FIELD_NAME: i32 = 57;
    pub const COMMAND_NOT_FOUND: i32 = 59;
    pub const IMMUTABLE_FIELD: i32 = 66;
    pub const CANNOT_CREATE_INDEX: i32 = 67;
    pub const INVALID_OPTIONS: i32 = 72;
    pub const INVALID_NAMESPACE: i32 = 73;
    pub const INDEX_OPTIONS_CONFLICT: i32 = 85;
    pub const INDEX_KEY_SPECS_CONFLICT: i32 = 86;
    pub const COMMAND_NOT_SUPPORTED: i32 = 115;
    pub const INVALID_PIPELINE_OPERATOR: i32 = 168;
    pub const CANNOT_INDEX_PARALLEL_ARRAYS: i32 = 171;
    pub const UNAUTHORIZED: i32 = 13;
    pub const WRITE_CONFLICT: i32 = 112;
    pub const TRANSACTION_TOO_OLD: i32 = 225;
    pub const NO_SUCH_TRANSACTION: i32 = 251;
    pub const TRANSACTION_COMMITTED: i32 = 256;
    pub const OPERATION_NOT_SUPPORTED_IN_TRANSACTION: i32 = 263;
    pub const BSON_OBJECT_TOO_LARGE: i32 = 10334;
    pub const DUPLICATE_KEY: i32 = 11000;
    pub const UNRECOGNIZED_STAGE: i32 = 40324;
    pub const PROJECTION_MIX: i32 = 31254;
    pub const UNRECOGNIZED_EXPRESSION: i32 = 31325;
}

/// Maps a code to the `codeName` real servers return.
pub fn code_name(code: i32) -> String {
    use codes::*;
    let name = match code {
        INTERNAL_ERROR => "InternalError",
        BAD_VALUE => "BadValue",
        NO_SUCH_KEY => "NoSuchKey",
        FAILED_TO_PARSE => "FailedToParse",
        UNAUTHORIZED => "Unauthorized",
        WRITE_CONFLICT => "WriteConflict",
        TRANSACTION_TOO_OLD => "TransactionTooOld",
        NO_SUCH_TRANSACTION => "NoSuchTransaction",
        TRANSACTION_COMMITTED => "TransactionCommitted",
        OPERATION_NOT_SUPPORTED_IN_TRANSACTION => "OperationNotSupportedInTransaction",
        TYPE_MISMATCH => "TypeMismatch",
        OVERFLOW => "Overflow",
        ILLEGAL_OPERATION => "IllegalOperation",
        NAMESPACE_NOT_FOUND => "NamespaceNotFound",
        INDEX_NOT_FOUND => "IndexNotFound",
        PATH_NOT_VIABLE => "PathNotViable",
        CONFLICTING_UPDATE_OPERATORS => "ConflictingUpdateOperators",
        CURSOR_NOT_FOUND => "CursorNotFound",
        NAMESPACE_EXISTS => "NamespaceExists",
        DOLLAR_PREFIXED_FIELD_NAME => "DollarPrefixedFieldName",
        EMPTY_FIELD_NAME => "EmptyFieldName",
        DOTTED_FIELD_NAME => "DottedFieldName",
        COMMAND_NOT_FOUND => "CommandNotFound",
        IMMUTABLE_FIELD => "ImmutableField",
        CANNOT_CREATE_INDEX => "CannotCreateIndex",
        INVALID_OPTIONS => "InvalidOptions",
        INVALID_NAMESPACE => "InvalidNamespace",
        INDEX_OPTIONS_CONFLICT => "IndexOptionsConflict",
        INDEX_KEY_SPECS_CONFLICT => "IndexKeySpecsConflict",
        COMMAND_NOT_SUPPORTED => "CommandNotSupported",
        INVALID_PIPELINE_OPERATOR => "InvalidPipelineOperator",
        CANNOT_INDEX_PARALLEL_ARRAYS => "CannotIndexParallelArrays",
        BSON_OBJECT_TOO_LARGE => "BSONObjectTooLarge",
        DUPLICATE_KEY => "DuplicateKey",
        other => return format!("Location{other}"),
    };
    name.to_string()
}

impl MongoError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self { code, message: message.into(), extra: None }
    }

    pub fn with_extra(mut self, extra: Document) -> Self {
        self.extra = Some(extra);
        self
    }

    /// Adds an entry to the reply's `errorLabels` (e.g. `TransientTransactionError`).
    pub fn with_label(mut self, label: &str) -> Self {
        let extra = self.extra.get_or_insert_with(Document::new);
        match extra.get_mut("errorLabels") {
            Some(Bson::Array(a)) => a.push(Bson::String(label.into())),
            _ => {
                extra.insert("errorLabels", vec![Bson::String(label.into())]);
            }
        }
        self
    }

    pub fn code_name(&self) -> String {
        code_name(self.code)
    }

    pub fn bad_value(msg: impl Into<String>) -> Self {
        Self::new(codes::BAD_VALUE, msg)
    }

    pub fn failed_to_parse(msg: impl Into<String>) -> Self {
        Self::new(codes::FAILED_TO_PARSE, msg)
    }

    pub fn type_mismatch(msg: impl Into<String>) -> Self {
        Self::new(codes::TYPE_MISMATCH, msg)
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self::new(codes::INTERNAL_ERROR, msg)
    }

    /// The error document sent to the client: `{ ok: 0, errmsg, code, codeName, ... }`.
    pub fn to_document(&self) -> Document {
        let mut d = doc! {
            "ok": 0.0,
            "errmsg": self.message.clone(),
            "code": self.code,
            "codeName": self.code_name(),
        };
        if let Some(extra) = &self.extra {
            for (k, v) in extra {
                d.insert(k.clone(), v.clone());
            }
        }
        d
    }

    /// The entry for a `writeErrors` array.
    pub fn to_write_error(&self, index: usize) -> Document {
        let mut d = doc! { "index": index as i32, "code": self.code, "errmsg": self.message.clone() };
        if let Some(extra) = &self.extra {
            for (k, v) in extra {
                d.insert(k.clone(), v.clone());
            }
        }
        d
    }
}

impl fmt::Display for MongoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.code_name(), self.code, self.message)
    }
}

impl std::error::Error for MongoError {}

/// Helper used by parsers: a human-readable BSON type name, as used in server messages.
pub fn type_name(v: &Bson) -> &'static str {
    match v {
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Document(_) => "object",
        Bson::Array(_) => "array",
        Bson::Binary(_) => "binData",
        Bson::Undefined => "undefined",
        Bson::ObjectId(_) => "objectId",
        Bson::Boolean(_) => "bool",
        Bson::DateTime(_) => "date",
        Bson::Null => "null",
        Bson::RegularExpression(_) => "regex",
        Bson::DbPointer(_) => "dbPointer",
        Bson::JavaScriptCode(_) => "javascript",
        Bson::Symbol(_) => "symbol",
        Bson::JavaScriptCodeWithScope(_) => "javascriptWithScope",
        Bson::Int32(_) => "int",
        Bson::Timestamp(_) => "timestamp",
        Bson::Int64(_) => "long",
        Bson::Decimal128(_) => "decimal",
        Bson::MinKey => "minKey",
        Bson::MaxKey => "maxKey",
    }
}
