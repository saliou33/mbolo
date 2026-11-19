//! Test harness for real clusters: spawns node processes, kills them with
//! SIGKILL, and routes peer traffic through a userspace proxy that can cut
//! any direction of any link (no root, no iptables; works on WSL2).
//!
//! Ports for a cluster at `base`: node i listens for peers on base+i and for
//! clients on base+100+i. With the proxy, node i reaches node j through
//! base+200+10*i+j, which forwards to base+j unless the i->j link is cut.

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

pub type Link = (u64, u64);

#[derive(Clone)]
pub struct Proxy {
    blocked: Arc<Mutex<BTreeSet<Link>>>,
    epoch: Arc<watch::Sender<u64>>,
}

impl Proxy {
    async fn start(n: u64, base: u16) -> Proxy {
        let (tx, _) = watch::channel(0u64);
        let p = Proxy {
            blocked: Arc::new(Mutex::new(BTreeSet::new())),
            epoch: Arc::new(tx),
        };
        for i in 1..=n {
            for j in 1..=n {
                if i == j {
                    continue;
                }
                let l = TcpListener::bind(("127.0.0.1", base + 200 + 10 * i as u16 + j as u16))
                    .await
                    .expect("bind proxy port");
                let target = format!("127.0.0.1:{}", base + j as u16);
                let p2 = p.clone();
                tokio::spawn(async move {
                    loop {
                        let Ok((mut inbound, _)) = l.accept().await else {
                            continue;
                        };
                        if p2.blocked.lock().unwrap().contains(&(i, j)) {
                            continue; // drop: connection closed
                        }
                        let mut rx = p2.epoch.subscribe();
                        let target = target.clone();
                        let p3 = p2.clone();
                        tokio::spawn(async move {
                            let Ok(mut out) = TcpStream::connect(&target).await else {
                                return;
                            };
                            let _ = inbound.set_nodelay(true);
                            let _ = out.set_nodelay(true);
                            // One copy future for the connection's lifetime: restarting
                            // it would lose bytes buffered inside it.
                            let copy = tokio::io::copy_bidirectional(&mut inbound, &mut out);
                            tokio::pin!(copy);
                            loop {
                                tokio::select! {
                                    _ = &mut copy => return,
                                    r = rx.changed() => {
                                        if r.is_err() || p3.blocked.lock().unwrap().contains(&(i, j)) {
                                            return; // cut: both sockets close
                                        }
                                    }
                                }
                            }
                        });
                    }
                });
            }
        }
        p
    }

    /// Cut exactly these directed links (and heal all others).
    pub fn set_blocked(&self, links: BTreeSet<Link>) {
        *self.blocked.lock().unwrap() = links;
        self.epoch.send_modify(|e| *e += 1);
    }

    pub fn heal(&self) {
        self.set_blocked(BTreeSet::new());
    }

    /// Two-sided partition: no traffic between `side` and the rest.
    pub fn partition(&self, n: u64, side: &BTreeSet<u64>) {
        let mut b = BTreeSet::new();
        for a in 1..=n {
            for c in 1..=n {
                if a != c && side.contains(&a) != side.contains(&c) {
                    b.insert((a, c));
                }
            }
        }
        self.set_blocked(b);
    }
}

pub struct ClusterSpec {
    pub nodes: u64,
    pub base: u16,
    pub dir: PathBuf,
    pub proxy: bool,
    pub node_args: Vec<String>,
}

pub struct Cluster {
    pub spec: ClusterSpec,
    children: HashMap<u64, Child>,
    pub proxy: Option<Proxy>,
    bin: PathBuf,
}

/// Path of a sibling binary (target/release/mbooloo-node next to us).
pub fn sibling_bin(name: &str) -> PathBuf {
    let me = std::env::current_exe().unwrap();
    let dir = me.parent().unwrap();
    let p = dir.join(name);
    if p.exists() {
        p
    } else {
        dir.parent().unwrap().join(name)
    }
}

impl Cluster {
    pub async fn start(spec: ClusterSpec) -> Cluster {
        let _ = std::fs::remove_dir_all(&spec.dir);
        std::fs::create_dir_all(&spec.dir).unwrap();
        let proxy = if spec.proxy {
            Some(Proxy::start(spec.nodes, spec.base).await)
        } else {
            None
        };
        let mut c = Cluster {
            spec,
            children: HashMap::new(),
            proxy,
            bin: sibling_bin("mbooloo-node"),
        };
        for i in 1..=c.spec.nodes {
            c.restart(i);
        }
        c
    }

    pub fn client_addrs(&self) -> Vec<String> {
        (1..=self.spec.nodes)
            .map(|i| format!("127.0.0.1:{}", self.spec.base + 100 + i as u16))
            .collect()
    }

    fn peers_for(&self, i: u64) -> String {
        (1..=self.spec.nodes)
            .map(|j| {
                let port = if j == i || !self.spec.proxy {
                    self.spec.base + j as u16
                } else {
                    self.spec.base + 200 + 10 * i as u16 + j as u16
                };
                format!("{j}=127.0.0.1:{port}")
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn is_up(&self, i: u64) -> bool {
        self.children.contains_key(&i)
    }

    /// SIGKILL: no shutdown hooks, no flush; only fsynced data survives.
    pub fn kill(&mut self, i: u64) {
        if let Some(mut ch) = self.children.remove(&i) {
            let _ = ch.kill();
            let _ = ch.wait();
        }
    }

    pub fn restart(&mut self, i: u64) {
        if self.is_up(i) {
            return;
        }
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.spec.dir.join(format!("n{i}.log")))
            .unwrap();
        let ch = Command::new(&self.bin)
            .args(["--id", &i.to_string(), "--peers", &self.peers_for(i)])
            .args([
                "--client",
                &format!("127.0.0.1:{}", self.spec.base + 100 + i as u16),
            ])
            .args([
                "--data",
                self.spec.dir.join(format!("n{i}")).to_str().unwrap(),
            ])
            .args(&self.spec.node_args)
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .expect("spawn mbooloo-node");
        self.children.insert(i, ch);
    }

    pub fn down(&self) -> Vec<u64> {
        (1..=self.spec.nodes).filter(|i| !self.is_up(*i)).collect()
    }

    /// Wait until some node reports itself leader.
    pub async fn wait_leader(&self, timeout: Duration) -> Option<u64> {
        let deadline = std::time::Instant::now() + timeout;
        let mut c = crate::client::Client::new(self.client_addrs(), u64::MAX);
        while std::time::Instant::now() < deadline {
            if let Some(l) = c.find_leader().await {
                return Some(l);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for (_, mut ch) in self.children.drain() {
            let _ = ch.kill();
            let _ = ch.wait();
        }
    }
}
