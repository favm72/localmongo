//! MongoDB wire protocol framing.
//!
//! Supports the message types that current drivers use against a standalone server:
//! - `OP_MSG` (2013): every command after the handshake.
//! - `OP_QUERY` (2004): only the legacy `isMaster`/`hello` handshake on `admin.$cmd`.
//! - `OP_REPLY` (1): the reply to an `OP_QUERY` handshake.
//!
//! Reference: <https://www.mongodb.com/docs/manual/reference/mongodb-wire-protocol/>

mod codec;
mod message;

pub use codec::{MAX_MESSAGE_SIZE, MongoCodec};
pub use message::*;

/// Errors raised while decoding a message from the network.
#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("message length {0} is outside the allowed range")]
    BadLength(i64),
    #[error("unsupported opcode {0}")]
    UnsupportedOpCode(i32),
    #[error("malformed message: {0}")]
    Malformed(String),
    #[error("checksum mismatch")]
    Checksum,
}

impl From<bson::error::Error> for WireError {
    fn from(e: bson::error::Error) -> Self {
        WireError::Malformed(e.to_string())
    }
}
