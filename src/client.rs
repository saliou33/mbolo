//! Async client: finds the leader, retries with the same sequence number
//! (so a retried write applies once), reports "unknown" when it gives up.

use crate::kv::{Command, Op, OpResult};
use crate::net::{ClientFrame, NodeStatus, ServerFrame, read_frame, write_frame};
use crate::raft::NodeId;
use crate::server::Response;
use std::io;
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::timeout;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    /// Gave up; the operation may or may not have taken effect.
    Unknown,
}

struct Conn {
    r: BufReader<OwnedReadHalf>,
    w: OwnedWriteHalf,
}

pub struct Client {
    addrs: Vec<String>,
    conns: Vec<Option<Conn>>,
    leader: usize,
    pub id: u64,
    seq: u64,
    next_req: u64,
    pub attempt_timeout: Duration,
    pub op_timeout: Duration,
    pub retries: u64,
}

impl Client {
    /// `addrs[i]` is the client address of node i+1.
    pub fn new(addrs: Vec<String>, id: u64) -> Client {
        let n = addrs.len();
        Client {
            conns: (0..n).map(|_| None).collect(),
            leader: (id as usize) % n,
            addrs,
            id,
            seq: 0,
            next_req: 0,
            attempt_timeout: Duration::from_millis(500),
            op_timeout: Duration::from_secs(5),
            retries: 0,
        }
    }

    pub fn leader_guess(&self) -> NodeId {
        self.leader as NodeId + 1
    }

    async fn conn(&mut self, i: usize) -> io::Result<&mut Conn> {
        if self.conns[i].is_none() {
            let s = TcpStream::connect(&self.addrs[i]).await?;
            s.set_nodelay(true)?;
            let (r, w) = s.into_split();
            self.conns[i] = Some(Conn {
                r: BufReader::new(r),
                w,
            });
        }
        Ok(self.conns[i].as_mut().unwrap())
    }

    async fn roundtrip(
        &mut self,
        i: usize,
        frame: ClientFrame,
        id: u64,
    ) -> io::Result<ServerFrame> {
        let c = self.conn(i).await?;
        write_frame(&mut c.w, &frame).await?;
        loop {
            let f: ServerFrame = read_frame(&mut c.r).await?;
            let fid = match &f {
                ServerFrame::Response { id, .. }
                | ServerFrame::Status { id, .. }
                | ServerFrame::Admin { id, .. } => *id,
            };
            if fid == id {
                return Ok(f);
            }
        }
    }

    fn rotate(&mut self) {
        self.leader = (self.leader + 1) % self.addrs.len();
    }

    /// Run one operation to completion (or give up with Unknown).
    pub async fn call(&mut self, op: Op) -> Result<OpResult, ClientError> {
        self.seq += 1;
        let cmd = Command {
            client: self.id,
            seq: self.seq,
            op,
        };
        let deadline = Instant::now() + self.op_timeout;
        let mut first = true;
        loop {
            if Instant::now() >= deadline {
                return Err(ClientError::Unknown);
            }
            if !first {
                self.retries += 1;
            }
            first = false;
            let i = self.leader;
            self.next_req += 1;
            let rid = self.next_req;
            let frame = ClientFrame::Request {
                id: rid,
                cmd: cmd.clone(),
            };
            match timeout(self.attempt_timeout, self.roundtrip(i, frame, rid)).await {
                Ok(Ok(ServerFrame::Response { resp, .. })) => match resp {
                    Response::Done(r) => return Ok(r),
                    Response::NotLeader(Some(h))
                        if (h as usize) >= 1
                            && (h as usize - 1) != i
                            && (h as usize) <= self.addrs.len() =>
                    {
                        self.leader = h as usize - 1;
                    }
                    Response::NotLeader(_) => {
                        self.rotate();
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Response::Retry => tokio::time::sleep(Duration::from_millis(10)).await,
                },
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => {
                    // Connection refused/reset or no answer: try another node.
                    self.conns[i] = None;
                    self.rotate();
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    }

    pub async fn status(&mut self, node: NodeId) -> io::Result<NodeStatus> {
        let i = node as usize - 1;
        self.next_req += 1;
        let rid = self.next_req;
        match timeout(
            Duration::from_millis(500),
            self.roundtrip(i, ClientFrame::Status { id: rid }, rid),
        )
        .await
        {
            Ok(Ok(ServerFrame::Status { status, .. })) => Ok(status),
            Ok(Ok(_)) => Err(io::Error::other("unexpected frame")),
            Ok(Err(e)) => {
                self.conns[i] = None;
                Err(e)
            }
            Err(_) => {
                self.conns[i] = None;
                Err(io::Error::new(io::ErrorKind::TimedOut, "status timeout"))
            }
        }
    }

    pub async fn transfer(&mut self, node: NodeId, to: NodeId) -> io::Result<()> {
        let i = node as usize - 1;
        self.next_req += 1;
        let rid = self.next_req;
        let c = self.conn(i).await?;
        write_frame(&mut c.w, &ClientFrame::TransferLeadership { id: rid, to }).await
    }

    /// Propose a membership change on `node` (should be the leader).
    pub async fn conf_change(
        &mut self,
        node: NodeId,
        change: crate::raft::ConfChange,
    ) -> io::Result<Result<u64, String>> {
        let i = node as usize - 1;
        self.next_req += 1;
        let rid = self.next_req;
        match timeout(
            Duration::from_millis(1000),
            self.roundtrip(i, ClientFrame::ConfChange { id: rid, change }, rid),
        )
        .await
        {
            Ok(Ok(ServerFrame::Admin { result, .. })) => Ok(result),
            Ok(Ok(_)) => Err(io::Error::other("unexpected frame")),
            Ok(Err(e)) => {
                self.conns[i] = None;
                Err(e)
            }
            Err(_) => {
                self.conns[i] = None;
                Err(io::Error::new(io::ErrorKind::TimedOut, "timeout"))
            }
        }
    }

    /// Ask every node for its status; return the id of the node that says it
    /// is leader in the highest term.
    pub async fn find_leader(&mut self) -> Option<NodeId> {
        let mut best: Option<(u64, NodeId)> = None;
        for n in 1..=self.addrs.len() as NodeId {
            if let Ok(s) = self.status(n).await {
                if s.role == "Leader" && best.map(|b| s.term > b.0).unwrap_or(true) {
                    best = Some((s.term, n));
                }
            }
        }
        best.map(|b| b.1)
    }
}
