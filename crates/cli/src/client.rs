//! A tiny synchronous wire-protocol client used by `stop`, `import` and `export`.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bson::{Bson, Document, doc};
use localmongo_wire::{decode_reply, encode_op_msg};

pub struct WireClient {
    stream: TcpStream,
    next_id: i32,
}

impl WireClient {
    pub fn connect(addr: &str, timeout: Duration) -> Result<WireClient> {
        let sock = addr
            .to_socket_addrs()
            .with_context(|| format!("invalid address {addr}"))?
            .next()
            .ok_or_else(|| anyhow!("cannot resolve {addr}"))?;
        let stream = TcpStream::connect_timeout(&sock, timeout).with_context(|| format!("cannot connect to {addr}"))?;
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        stream.set_nodelay(true)?;
        Ok(WireClient { stream, next_id: 1 })
    }

    /// Sends a command and returns the reply, failing on `ok: 0`.
    pub fn command(&mut self, db: &str, mut cmd: Document) -> Result<Document> {
        let reply = self.command_raw(db, &mut cmd)?;
        let ok = match reply.get("ok") {
            Some(Bson::Double(f)) => *f == 1.0,
            Some(Bson::Int32(i)) => *i == 1,
            Some(Bson::Int64(i)) => *i == 1,
            _ => false,
        };
        if !ok {
            bail!(
                "{} (code {})",
                reply.get_str("errmsg").unwrap_or("command failed"),
                reply.get("code").map(|c| c.to_string()).unwrap_or_default()
            );
        }
        Ok(reply)
    }

    pub fn command_raw(&mut self, db: &str, cmd: &mut Document) -> Result<Document> {
        cmd.insert("$db", db);
        let id = self.next_id;
        self.next_id += 1;
        self.stream.write_all(&encode_op_msg(id, 0, 0, cmd))?;
        let mut len = [0u8; 4];
        self.stream.read_exact(&mut len)?;
        let n = i32::from_le_bytes(len);
        if !(16..=48_000_000).contains(&n) {
            bail!("invalid reply length {n}");
        }
        let mut buf = vec![0u8; n as usize];
        buf[..4].copy_from_slice(&len);
        self.stream.read_exact(&mut buf[4..])?;
        Ok(decode_reply(&buf)?)
    }

    pub fn ping(&mut self) -> Result<()> {
        self.command("admin", doc! { "ping": 1 }).map(|_| ())
    }
}

/// Extracts `host:port` from a `mongodb://` connection string.
pub fn host_from_uri(uri: &str) -> Result<String> {
    let rest = uri.strip_prefix("mongodb://").ok_or_else(|| anyhow!("connection string must start with mongodb://"))?;
    let rest = rest.rsplit_once('@').map(|(_, h)| h).unwrap_or(rest);
    let hosts = rest.split(['/', '?']).next().unwrap_or("");
    let first = hosts.split(',').next().unwrap_or("");
    if first.is_empty() {
        bail!("no host in connection string");
    }
    Ok(if first.contains(':') && !first.ends_with(']') { first.to_string() } else { format!("{first}:27017") })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hosts() {
        assert_eq!(host_from_uri("mongodb://localhost:27018/app?x=1").unwrap(), "localhost:27018");
        assert_eq!(host_from_uri("mongodb://u:p@127.0.0.1/").unwrap(), "127.0.0.1:27017");
        assert_eq!(host_from_uri("mongodb://a:1,b:2").unwrap(), "a:1");
    }
}
