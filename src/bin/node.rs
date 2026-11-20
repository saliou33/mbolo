//! A Mbolo node: the same `Server` the simulator runs, driven by tokio.
//!
//! mbolo-node --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//!              --client 127.0.0.1:8001 --data data/n1
//!
//! The `--peers` entry for our own id is the address we listen on for peers;
//! the others are where we dial them (possibly through a proxy).

use mbolo::net::{
    ClientFrame, NodeStatus, PeerFrame, ServerFrame, parse_peers, read_frame, write_frame,
};
use mbolo::raft::{Config, Message, NodeId};
use mbolo::server::{ReadMode, ReqId, Server, ServerConfig, ServerOutput};
use mbolo::storage::Wal;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

enum Event {
    Peer(NodeId, Message),
    Connected(u64, UnboundedSender<ServerFrame>),
    Client(u64, ClientFrame),
    Gone(u64),
}

struct Args {
    id: NodeId,
    peers: Vec<(NodeId, String)>,
    client: String,
    data: PathBuf,
    read_mode: ReadMode,
    batch: bool,
    pipeline: bool,
    tick_ms: u64,
    snapshot_every: u64,
    no_fsync: bool,
    voters: Option<Vec<NodeId>>,
}

fn usage() -> ! {
    eprintln!(
        "usage: mbolo-node --id N --peers ID=ADDR,... --client ADDR --data DIR
                    [--read-mode log|readindex|lease] [--batch on|off] [--pipeline on|off]
                    [--tick-ms 10] [--snapshot-every 10000] [--unsafe-no-fsync]
                    [--voters 1,2,3]   (initial voters; default: every id in --peers)"
    );
    std::process::exit(2)
}

fn parse_args() -> Args {
    let mut a = Args {
        id: 0,
        peers: vec![],
        client: String::new(),
        data: PathBuf::new(),
        read_mode: ReadMode::ReadIndex,
        batch: true,
        pipeline: true,
        tick_ms: 10,
        snapshot_every: 10_000,
        no_fsync: false,
        voters: None,
    };
    let v: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < v.len() {
        let next = |i: &mut usize| -> String {
            *i += 1;
            v.get(*i).cloned().unwrap_or_else(|| usage())
        };
        match v[i].as_str() {
            "--id" => a.id = next(&mut i).parse().unwrap_or_else(|_| usage()),
            "--peers" => a.peers = parse_peers(&next(&mut i)),
            "--client" => a.client = next(&mut i),
            "--data" => a.data = next(&mut i).into(),
            "--read-mode" => a.read_mode = next(&mut i).parse().unwrap_or_else(|_| usage()),
            "--batch" => a.batch = next(&mut i) == "on",
            "--pipeline" => a.pipeline = next(&mut i) == "on",
            "--tick-ms" => a.tick_ms = next(&mut i).parse().unwrap_or_else(|_| usage()),
            "--snapshot-every" => {
                a.snapshot_every = next(&mut i).parse().unwrap_or_else(|_| usage())
            }
            "--unsafe-no-fsync" => a.no_fsync = true,
            "--voters" => {
                a.voters = Some(
                    next(&mut i)
                        .split(',')
                        .map(|x| x.parse().unwrap_or_else(|_| usage()))
                        .collect(),
                )
            }
            _ => usage(),
        }
        i += 1;
    }
    if a.id == 0
        || a.client.is_empty()
        || a.data.as_os_str().is_empty()
        || !a.peers.iter().any(|p| p.0 == a.id)
    {
        usage();
    }
    a
}

/// Outbound connection to one peer. Messages queued while the peer is
/// unreachable are dropped: Raft retransmits what matters.
async fn peer_sender(me: NodeId, addr: String, mut rx: UnboundedReceiver<Message>) {
    loop {
        let stream =
            match tokio::time::timeout(Duration::from_millis(300), TcpStream::connect(&addr)).await
            {
                Ok(Ok(s)) => s,
                _ => {
                    while rx.try_recv().is_ok() {}
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    if rx.is_closed() {
                        return;
                    }
                    continue;
                }
            };
        let _ = stream.set_nodelay(true);
        let mut w = BufWriter::with_capacity(1 << 16, stream);
        if write_frame(&mut w, &PeerFrame::Hello { from: me })
            .await
            .is_err()
        {
            continue;
        }
        'conn: loop {
            let Some(m) = rx.recv().await else { return };
            if write_frame(&mut w, &PeerFrame::Msg(m)).await.is_err() {
                break 'conn;
            }
            while let Ok(m) = rx.try_recv() {
                if write_frame(&mut w, &PeerFrame::Msg(m)).await.is_err() {
                    break 'conn;
                }
            }
            if w.flush().await.is_err() {
                break 'conn;
            }
        }
    }
}

async fn peer_listener(l: TcpListener, tx: UnboundedSender<Event>) {
    loop {
        let Ok((s, _)) = l.accept().await else {
            continue;
        };
        let _ = s.set_nodelay(true);
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut r = BufReader::with_capacity(1 << 16, s);
            let Ok(PeerFrame::Hello { from }) = read_frame(&mut r).await else {
                return;
            };
            while let Ok(PeerFrame::Msg(m)) = read_frame(&mut r).await {
                if tx.send(Event::Peer(from, m)).is_err() {
                    return;
                }
            }
        });
    }
}

async fn client_listener(l: TcpListener, tx: UnboundedSender<Event>) {
    let ids = Arc::new(AtomicU64::new(1));
    loop {
        let Ok((s, _)) = l.accept().await else {
            continue;
        };
        let _ = s.set_nodelay(true);
        let conn = ids.fetch_add(1, Ordering::Relaxed);
        let (r, w) = s.into_split();
        let (wtx, mut wrx) = mpsc::unbounded_channel::<ServerFrame>();
        if tx.send(Event::Connected(conn, wtx)).is_err() {
            return;
        }
        tokio::spawn(async move {
            let mut w = BufWriter::new(w);
            while let Some(f) = wrx.recv().await {
                if write_frame(&mut w, &f).await.is_err() {
                    return;
                }
                while let Ok(f) = wrx.try_recv() {
                    if write_frame(&mut w, &f).await.is_err() {
                        return;
                    }
                }
                if w.flush().await.is_err() {
                    return;
                }
            }
        });
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut r = BufReader::new(r);
            while let Ok(f) = read_frame::<_, ClientFrame>(&mut r).await {
                if tx.send(Event::Client(conn, f)).is_err() {
                    return;
                }
            }
            let _ = tx.send(Event::Gone(conn));
        });
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    if std::env::args()
        .nth(1)
        .is_some_and(|a| a == "--version" || a == "-V")
    {
        println!("mbolo-node {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let a = parse_args();
    let (mut wal, rec) = Wal::open(&a.data).expect("open data dir");
    wal.no_sync = a.no_fsync;
    let raft = Config {
        max_entries_per_msg: if a.batch { 512 } else { 1 },
        max_inflight: if a.pipeline { 64 } else { 1 },
        ..Config::default()
    };
    let cfg = ServerConfig {
        raft,
        read_mode: a.read_mode,
        snapshot_every: a.snapshot_every,
    };
    let ids: Vec<NodeId> = a
        .voters
        .clone()
        .unwrap_or_else(|| a.peers.iter().map(|p| p.0).collect());
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
        ^ a.id;
    let restored = (
        rec.hs.term,
        rec.entries.len(),
        rec.snapshot.as_ref().map(|s| s.0.index),
    );
    let mut server = Server::restore(a.id, ids, cfg, seed, rec.hs, rec.snapshot, rec.entries);
    eprintln!(
        "node {} up: term {}, {} log entries, snapshot {:?}",
        a.id, restored.0, restored.1, restored.2
    );

    let (tx, mut rx) = mpsc::unbounded_channel::<Event>();
    let my_addr = &a.peers.iter().find(|p| p.0 == a.id).unwrap().1;
    let pl = TcpListener::bind(my_addr).await.expect("bind peer address");
    let cl = TcpListener::bind(&a.client)
        .await
        .expect("bind client address");
    tokio::spawn(peer_listener(pl, tx.clone()));
    tokio::spawn(client_listener(cl, tx.clone()));
    let mut peer_tx: HashMap<NodeId, UnboundedSender<Message>> = HashMap::new();
    for (id, addr) in &a.peers {
        if *id != a.id {
            let (ptx, prx) = mpsc::unbounded_channel();
            tokio::spawn(peer_sender(a.id, addr.clone(), prx));
            peer_tx.insert(*id, ptx);
        }
    }

    let mut conns: HashMap<u64, UnboundedSender<ServerFrame>> = HashMap::new();
    let mut rids: HashMap<ReqId, (u64, u64)> = HashMap::new();
    let mut next_rid: ReqId = 0;
    let mut tick = tokio::time::interval(Duration::from_millis(a.tick_ms));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        let mut out = ServerOutput::default();
        let mut handle =
            |ev: Event, server: &mut Server, out: &mut ServerOutput, wal: &Wal| match ev {
                Event::Peer(from, m) => server.step(from, m, out),
                Event::Connected(c, w) => {
                    conns.insert(c, w);
                }
                Event::Gone(c) => {
                    conns.remove(&c);
                }
                Event::Client(c, ClientFrame::Request { id, cmd }) => {
                    next_rid += 1;
                    rids.insert(next_rid, (c, id));
                    server.request(next_rid, cmd, out);
                }
                Event::Client(c, ClientFrame::Status { id }) => {
                    let n = &server.node;
                    let status = NodeStatus {
                        id: n.id(),
                        role: format!("{:?}", n.role()),
                        term: n.term(),
                        leader: n.leader(),
                        commit: n.commit_index(),
                        applied: server.applied_index(),
                        last_index: n.last_index(),
                        snapshot_index: n.snapshot_meta().index,
                        keys: server.sm.len(),
                        fsyncs: wal.fsyncs,
                        voters: n.voters().to_vec(),
                    };
                    if let Some(w) = conns.get(&c) {
                        let _ = w.send(ServerFrame::Status { id, status });
                    }
                }
                Event::Client(_, ClientFrame::TransferLeadership { to, .. }) => {
                    server.transfer_leadership(to, out);
                }
                Event::Client(c, ClientFrame::ConfChange { id, change }) => {
                    let result = server.conf_change(change, out);
                    if let Some(w) = conns.get(&c) {
                        let _ = w.send(ServerFrame::Admin { id, result });
                    }
                }
            };
        tokio::select! {
            _ = tick.tick() => server.tick(&mut out),
            ev = rx.recv() => match ev {
                Some(ev) => handle(ev, &mut server, &mut out, &wal),
                None => return,
            },
        }
        if a.batch {
            // Group commit: take everything that is already waiting, then
            // one flush, one fsync, one message per peer.
            for _ in 0..4096 {
                match rx.try_recv() {
                    Ok(ev) => handle(ev, &mut server, &mut out, &wal),
                    Err(_) => break,
                }
            }
        }
        server.flush(&mut out);
        // Durability before visibility: nothing leaves this node until the
        // batch's log writes and votes are on disk.
        wal.persist(&out.raft.persist).expect("wal write failed");
        for env in out.raft.messages {
            if let Some(p) = peer_tx.get(&env.to) {
                let _ = p.send(env.msg);
            }
        }
        for (rid, resp) in out.responses {
            if let Some((c, id)) = rids.remove(&rid) {
                if let Some(w) = conns.get(&c) {
                    let _ = w.send(ServerFrame::Response { id, resp });
                }
            }
        }
    }
}
