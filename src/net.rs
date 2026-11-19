//! Wire protocol and framing for the TCP transport.
//!
//! Every frame is `[len: u32 LE][bincode payload]`. Peers open one
//! connection per direction (node i dials node j to send i->j messages), so a
//! fault-injecting proxy can cut each direction independently.

use crate::kv::Command;
use crate::raft::{ConfChange, Index, Message, NodeId, Term};
use crate::server::Response;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_FRAME: usize = 64 << 20;

#[derive(Debug, Serialize, Deserialize)]
pub enum PeerFrame {
    Hello { from: NodeId },
    Msg(Message),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClientFrame {
    Request { id: u64, cmd: Command },
    Status { id: u64 },
    TransferLeadership { id: u64, to: NodeId },
    ConfChange { id: u64, change: ConfChange },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStatus {
    pub id: NodeId,
    pub role: String,
    pub term: Term,
    pub leader: Option<NodeId>,
    pub commit: Index,
    pub applied: Index,
    pub last_index: Index,
    pub snapshot_index: Index,
    pub keys: usize,
    pub fsyncs: u64,
    pub voters: Vec<NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ServerFrame {
    Response {
        id: u64,
        resp: Response,
    },
    Status {
        id: u64,
        status: NodeStatus,
    },
    /// Answer to an admin request: accepted (proposed) or why not.
    Admin {
        id: u64,
        result: Result<u64, String>,
    },
}

pub fn encode<T: Serialize>(v: &T) -> Vec<u8> {
    let body = bincode::serialize(v).unwrap();
    let mut buf = Vec::with_capacity(body.len() + 4);
    buf.extend_from_slice(&(body.len() as u32).to_le_bytes());
    buf.extend_from_slice(&body);
    buf
}

pub async fn write_frame<W: AsyncWrite + Unpin, T: Serialize>(w: &mut W, v: &T) -> io::Result<()> {
    w.write_all(&encode(v)).await
}

pub async fn read_frame<R: AsyncReadExt + Unpin, T: DeserializeOwned>(r: &mut R) -> io::Result<T> {
    let len = r.read_u32_le().await? as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    bincode::deserialize(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Parse "1=127.0.0.1:7001,2=127.0.0.1:7002".
pub fn parse_peers(s: &str) -> Vec<(NodeId, String)> {
    s.split(',')
        .filter(|x| !x.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').expect("peer as id=host:port");
            (k.parse().expect("numeric peer id"), v.to_string())
        })
        .collect()
}
