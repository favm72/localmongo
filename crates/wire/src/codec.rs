use bytes::{BufMut, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::WireError;
use crate::message::{Frame, HEADER_LEN, decode_header, decode_message};

/// Largest message accepted from a client (the value advertised as `maxMessageSizeBytes`).
pub const MAX_MESSAGE_SIZE: usize = 48_000_000;

/// A `tokio_util` codec: decodes complete client requests and writes pre-encoded replies.
#[derive(Debug, Default, Clone, Copy)]
pub struct MongoCodec;

impl Decoder for MongoCodec {
    type Item = Frame;
    type Error = WireError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, WireError> {
        if src.len() < HEADER_LEN {
            return Ok(None);
        }
        let header = decode_header(&src[..HEADER_LEN]);
        let len = header.message_length as i64;
        if len < HEADER_LEN as i64 || len > MAX_MESSAGE_SIZE as i64 {
            return Err(WireError::BadLength(len));
        }
        let len = len as usize;
        if src.len() < len {
            src.reserve(len - src.len());
            return Ok(None);
        }
        let bytes = src.split_to(len);
        decode_message(&bytes).map(Some)
    }
}

impl Encoder<Vec<u8>> for MongoCodec {
    type Error = WireError;

    fn encode(&mut self, item: Vec<u8>, dst: &mut BytesMut) -> Result<(), WireError> {
        dst.reserve(item.len());
        dst.put_slice(&item);
        Ok(())
    }
}
