use bson::{Bson, Document};

use crate::WireError;

pub const OP_REPLY: i32 = 1;
pub const OP_QUERY: i32 = 2004;
pub const OP_COMPRESSED: i32 = 2012;
pub const OP_MSG: i32 = 2013;

pub const HEADER_LEN: usize = 16;

/// OP_MSG flag: a CRC-32C checksum follows the sections.
pub const FLAG_CHECKSUM_PRESENT: u32 = 1;
/// OP_MSG flag: the sender will not wait for a reply (unacknowledged write, `w: 0`).
pub const FLAG_MORE_TO_COME: u32 = 1 << 1;
/// OP_MSG flag: the client accepts multiple replies (exhaust cursors / streaming hello).
pub const FLAG_EXHAUST_ALLOWED: u32 = 1 << 16;

/// The 16-byte header that precedes every message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MsgHeader {
    pub message_length: i32,
    pub request_id: i32,
    pub response_to: i32,
    pub op_code: i32,
}

/// A decoded client request.
#[derive(Debug, Clone)]
pub enum Request {
    Msg(OpMsg),
    Query(OpQuery),
}

/// A decoded request together with its header.
#[derive(Debug, Clone)]
pub struct Frame {
    pub header: MsgHeader,
    pub request: Request,
}

/// `OP_MSG`: a command body (section kind 0) plus optional document sequences (kind 1).
#[derive(Debug, Clone, Default)]
pub struct OpMsg {
    pub flags: u32,
    pub body: Document,
    pub sequences: Vec<(String, Vec<Document>)>,
}

impl OpMsg {
    /// Whether the client does not expect a reply.
    pub fn more_to_come(&self) -> bool {
        self.flags & FLAG_MORE_TO_COME != 0
    }

    /// Merges the document sequences into the body as arrays, which gives the same command
    /// document a client would have sent without sequences (e.g. `insert` + `documents`).
    pub fn into_command(self) -> Document {
        let mut body = self.body;
        for (id, docs) in self.sequences {
            let arr: Vec<Bson> = docs.into_iter().map(Bson::Document).collect();
            match body.get_mut(&id) {
                Some(Bson::Array(existing)) => existing.extend(arr),
                _ => {
                    body.insert(id, Bson::Array(arr));
                }
            }
        }
        body
    }
}

/// Legacy `OP_QUERY`, used by drivers only for the initial handshake.
#[derive(Debug, Clone)]
pub struct OpQuery {
    pub flags: i32,
    pub full_collection_name: String,
    pub number_to_skip: i32,
    pub number_to_return: i32,
    pub query: Document,
    pub return_fields: Option<Document>,
}

impl OpQuery {
    /// The database name of the target namespace (`admin` for `admin.$cmd`).
    pub fn database(&self) -> &str {
        self.full_collection_name.split_once('.').map(|(db, _)| db).unwrap_or(&self.full_collection_name)
    }

    /// The command document. Old drivers wrap it as `{ $query: {...}, $readPreference: ... }`.
    pub fn command(&self) -> Document {
        match self.query.get("$query") {
            Some(Bson::Document(inner)) => inner.clone(),
            _ => self.query.clone(),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------------------------

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        if self.remaining() < n {
            return Err(WireError::Malformed("unexpected end of message".into()));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn i32(&mut self) -> Result<i32, WireError> {
        Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.take(1)?[0])
    }

    fn cstring(&mut self) -> Result<String, WireError> {
        let rest = &self.buf[self.pos..];
        let end =
            rest.iter().position(|b| *b == 0).ok_or_else(|| WireError::Malformed("unterminated cstring".into()))?;
        let s = std::str::from_utf8(&rest[..end])
            .map_err(|_| WireError::Malformed("invalid utf-8 in cstring".into()))?
            .to_string();
        self.pos += end + 1;
        Ok(s)
    }

    fn document(&mut self) -> Result<Document, WireError> {
        if self.remaining() < 4 {
            return Err(WireError::Malformed("truncated document".into()));
        }
        let len = i32::from_le_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap());
        if len < 5 || len as usize > self.remaining() {
            return Err(WireError::Malformed(format!("invalid document length {len}")));
        }
        let bytes = self.take(len as usize)?;
        Ok(Document::from_reader(bytes)?)
    }
}

pub(crate) fn decode_header(buf: &[u8]) -> MsgHeader {
    let r = |i: usize| i32::from_le_bytes(buf[i..i + 4].try_into().unwrap());
    MsgHeader { message_length: r(0), request_id: r(4), response_to: r(8), op_code: r(12) }
}

/// Decodes one complete message (header included).
pub fn decode_message(buf: &[u8]) -> Result<Frame, WireError> {
    if buf.len() < HEADER_LEN {
        return Err(WireError::Malformed("message shorter than header".into()));
    }
    let header = decode_header(buf);
    let body = &buf[HEADER_LEN..];
    let request = match header.op_code {
        OP_MSG => Request::Msg(decode_op_msg(buf, body)?),
        OP_QUERY => Request::Query(decode_op_query(body)?),
        other => return Err(WireError::UnsupportedOpCode(other)),
    };
    Ok(Frame { header, request })
}

fn decode_op_msg(whole: &[u8], body: &[u8]) -> Result<OpMsg, WireError> {
    let mut r = Reader::new(body);
    let flags = r.u32()?;
    // Bits 0-15 are "required": an unknown required bit must be rejected.
    let known = FLAG_CHECKSUM_PRESENT | FLAG_MORE_TO_COME;
    if flags & 0xFFFF & !known != 0 {
        return Err(WireError::Malformed(format!("unsupported required flag bits {flags:#x}")));
    }
    let mut sections_end = body.len();
    if flags & FLAG_CHECKSUM_PRESENT != 0 {
        if body.len() < 8 {
            return Err(WireError::Malformed("missing checksum".into()));
        }
        sections_end -= 4;
        let expected = u32::from_le_bytes(body[sections_end..].try_into().unwrap());
        let actual = crc32c::crc32c(&whole[..whole.len() - 4]);
        if expected != actual {
            return Err(WireError::Checksum);
        }
    }

    let mut msg = OpMsg { flags, ..Default::default() };
    let mut have_body = false;
    let mut r = Reader { buf: &body[..sections_end], pos: r.pos };
    while r.remaining() > 0 {
        match r.u8()? {
            0 => {
                if have_body {
                    return Err(WireError::Malformed("multiple body sections".into()));
                }
                msg.body = r.document()?;
                have_body = true;
            }
            1 => {
                let size = r.i32()?;
                if size < 4 || (size as usize - 4) > r.remaining() {
                    return Err(WireError::Malformed("bad document sequence size".into()));
                }
                let section = r.take(size as usize - 4)?;
                let mut sr = Reader::new(section);
                let id = sr.cstring()?;
                let mut docs = Vec::new();
                while sr.remaining() > 0 {
                    docs.push(sr.document()?);
                }
                msg.sequences.push((id, docs));
            }
            kind => return Err(WireError::Malformed(format!("unknown section kind {kind}"))),
        }
    }
    if !have_body {
        return Err(WireError::Malformed("OP_MSG without a body section".into()));
    }
    Ok(msg)
}

fn decode_op_query(body: &[u8]) -> Result<OpQuery, WireError> {
    let mut r = Reader::new(body);
    let flags = r.i32()?;
    let full_collection_name = r.cstring()?;
    let number_to_skip = r.i32()?;
    let number_to_return = r.i32()?;
    let query = r.document()?;
    let return_fields = if r.remaining() > 0 { Some(r.document()?) } else { None };
    Ok(OpQuery { flags, full_collection_name, number_to_skip, number_to_return, query, return_fields })
}

// ---------------------------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------------------------

fn write_header(out: &mut Vec<u8>, request_id: i32, response_to: i32, op_code: i32) {
    out.extend_from_slice(&0i32.to_le_bytes()); // patched below
    out.extend_from_slice(&request_id.to_le_bytes());
    out.extend_from_slice(&response_to.to_le_bytes());
    out.extend_from_slice(&op_code.to_le_bytes());
}

fn patch_length(out: &mut [u8]) {
    let len = out.len() as i32;
    out[..4].copy_from_slice(&len.to_le_bytes());
}

fn write_doc(out: &mut Vec<u8>, doc: &Document) {
    doc.to_writer(&mut *out).expect("writing BSON to a Vec cannot fail");
}

/// Encodes an `OP_MSG` with a single body section.
pub fn encode_op_msg(request_id: i32, response_to: i32, flags: u32, body: &Document) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    write_header(&mut out, request_id, response_to, OP_MSG);
    out.extend_from_slice(&(flags & !FLAG_CHECKSUM_PRESENT).to_le_bytes());
    out.push(0);
    write_doc(&mut out, body);
    patch_length(&mut out);
    out
}

/// Encodes an `OP_REPLY` (reply to a legacy `OP_QUERY`).
pub fn encode_op_reply(request_id: i32, response_to: i32, docs: &[Document]) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    write_header(&mut out, request_id, response_to, OP_REPLY);
    out.extend_from_slice(&8i32.to_le_bytes()); // responseFlags: AwaitCapable
    out.extend_from_slice(&0i64.to_le_bytes()); // cursorID
    out.extend_from_slice(&0i32.to_le_bytes()); // startingFrom
    out.extend_from_slice(&(docs.len() as i32).to_le_bytes());
    for d in docs {
        write_doc(&mut out, d);
    }
    patch_length(&mut out);
    out
}

/// Encodes an `OP_QUERY` request (used by the CLI's tiny client and by tests).
pub fn encode_op_query(request_id: i32, full_collection_name: &str, query: &Document) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    write_header(&mut out, request_id, 0, OP_QUERY);
    out.extend_from_slice(&0i32.to_le_bytes());
    out.extend_from_slice(full_collection_name.as_bytes());
    out.push(0);
    out.extend_from_slice(&0i32.to_le_bytes());
    out.extend_from_slice(&(-1i32).to_le_bytes());
    write_doc(&mut out, query);
    patch_length(&mut out);
    out
}

/// Decodes a server reply (`OP_MSG` or `OP_REPLY`) and returns its first document.
/// Used by clients (the CLI and tests).
pub fn decode_reply(buf: &[u8]) -> Result<Document, WireError> {
    if buf.len() < HEADER_LEN {
        return Err(WireError::Malformed("reply shorter than header".into()));
    }
    let header = decode_header(buf);
    let body = &buf[HEADER_LEN..];
    match header.op_code {
        OP_MSG => Ok(decode_op_msg(buf, body)?.into_command()),
        OP_REPLY => {
            let mut r = Reader::new(body);
            r.take(4 + 8 + 4)?;
            let n = r.i32()?;
            if n < 1 {
                return Err(WireError::Malformed("empty OP_REPLY".into()));
            }
            r.document()
        }
        other => Err(WireError::UnsupportedOpCode(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn op_msg_with_sequence() -> Vec<u8> {
        let body = doc! { "insert": "users", "$db": "app" };
        let docs = [doc! { "a": 1 }, doc! { "a": 2 }];
        let mut out = Vec::new();
        write_header(&mut out, 7, 0, OP_MSG);
        out.extend_from_slice(&0u32.to_le_bytes());
        out.push(0);
        write_doc(&mut out, &body);
        out.push(1);
        let mut seq = Vec::new();
        seq.extend_from_slice(b"documents\0");
        for d in &docs {
            write_doc(&mut seq, d);
        }
        out.extend_from_slice(&((seq.len() + 4) as i32).to_le_bytes());
        out.extend_from_slice(&seq);
        patch_length(&mut out);
        out
    }

    #[test]
    fn decodes_op_msg_document_sequences() {
        let bytes = op_msg_with_sequence();
        let frame = decode_message(&bytes).unwrap();
        assert_eq!(frame.header.request_id, 7);
        let Request::Msg(msg) = frame.request else { panic!("expected OP_MSG") };
        let cmd = msg.into_command();
        assert_eq!(cmd.get_str("insert").unwrap(), "users");
        assert_eq!(cmd.get_array("documents").unwrap().len(), 2);
    }

    #[test]
    fn op_msg_round_trip() {
        let body = doc! { "ok": 1.0, "n": 3 };
        let bytes = encode_op_msg(10, 7, 0, &body);
        assert_eq!(decode_reply(&bytes).unwrap(), body);
    }

    #[test]
    fn op_query_round_trip() {
        let q = doc! { "isMaster": 1 };
        let bytes = encode_op_query(1, "admin.$cmd", &q);
        let Request::Query(query) = decode_message(&bytes).unwrap().request else { panic!() };
        assert_eq!(query.database(), "admin");
        assert_eq!(query.command(), q);
    }

    #[test]
    fn checksum_is_verified() {
        let mut bytes = encode_op_msg(1, 0, 0, &doc! { "ping": 1 });
        bytes[16] = FLAG_CHECKSUM_PRESENT as u8;
        bytes.extend_from_slice(&[0; 4]);
        patch_length(&mut bytes);
        let n = bytes.len();
        let crc = crc32c::crc32c(&bytes[..n - 4]);
        bytes[n - 4..].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_message(&bytes).is_ok());
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        assert!(matches!(decode_message(&bytes), Err(WireError::Checksum)));
    }
}
