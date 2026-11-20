//! mbolo-cli --nodes 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 <command>
//!   get KEY | put KEY VALUE | cas KEY FROM|- TO | status | transfer TO
use mbolo::client::Client;
use mbolo::kv::{Op, OpResult};
use mbolo::raft::ConfChange;

fn usage() -> ! {
    eprintln!(
        "usage: mbolo-cli [--nodes A,B,C] get KEY | put KEY VALUE | cas KEY FROM|- TO | status | transfer TO | add N | remove N"
    );
    std::process::exit(2)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if std::env::args()
        .nth(1)
        .is_some_and(|a| a == "--version" || a == "-V")
    {
        println!("mbolo-cli {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut nodes = std::env::var("MBOLO_NODES")
        .unwrap_or_else(|_| "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003".to_string());
    if args.first().map(|s| s.as_str()) == Some("--nodes") {
        if args.len() < 2 {
            usage();
        }
        nodes = args[1].clone();
        args.drain(..2);
    }
    let addrs: Vec<String> = nodes.split(',').map(String::from).collect();
    let client_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut c = Client::new(addrs.clone(), client_id);
    let op = match args
        .iter()
        .map(|s| s.as_str())
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["get", k] => Op::Get { key: k.to_string() },
        ["put", k, v] => Op::Put {
            key: k.to_string(),
            value: v.to_string(),
        },
        ["cas", k, f, t] => Op::Cas {
            key: k.to_string(),
            from: (*f != "-").then(|| f.to_string()),
            to: t.to_string(),
        },
        ["status"] => {
            for n in 1..=addrs.len() as u64 {
                use std::io::Write;
                // writeln, not println: `mbolo-cli status | head -1` must not panic.
                let mut out = std::io::stdout();
                let _ = match c.status(n).await {
                    Ok(s) => writeln!(
                        out,
                        "node {}: {:<9} term {:<4} leader {:<5} commit {:<8} applied {:<8} last {:<8} snapshot {:<8} keys {} fsyncs {} voters {:?}",
                        s.id,
                        s.role,
                        s.term,
                        s.leader.map(|l| l.to_string()).unwrap_or("-".into()),
                        s.commit,
                        s.applied,
                        s.last_index,
                        s.snapshot_index,
                        s.keys,
                        s.fsyncs,
                        s.voters
                    ),
                    Err(e) => writeln!(out, "node {n}: down ({e})"),
                };
            }
            return;
        }
        [cmd @ ("add" | "remove"), n] => {
            let n: u64 = n.parse().unwrap_or_else(|_| usage());
            let change = if *cmd == "add" {
                ConfChange::AddVoter(n)
            } else {
                ConfChange::RemoveVoter(n)
            };
            let Some(l) = c.find_leader().await else {
                eprintln!("no leader");
                std::process::exit(1)
            };
            match c.conf_change(l, change).await {
                Ok(Ok(idx)) => println!("leader {l} proposed {change:?} at log index {idx}"),
                Ok(Err(e)) => {
                    eprintln!("refused: {e}");
                    std::process::exit(1)
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(1)
                }
            }
            return;
        }
        ["transfer", to] => {
            let to: u64 = to.parse().unwrap_or_else(|_| usage());
            let Some(l) = c.find_leader().await else {
                eprintln!("no leader");
                std::process::exit(1)
            };
            c.transfer(l, to).await.expect("send transfer");
            println!("asked node {l} to hand leadership to {to}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            return;
        }
        _ => usage(),
    };
    match c.call(op).await {
        Ok(OpResult::Value(Some(v))) => println!("{v}"),
        Ok(OpResult::Value(None)) => println!("(nil)"),
        Ok(OpResult::Ok) => println!("OK"),
        Ok(OpResult::Cas(ok)) => println!("{}", if ok { "OK" } else { "FAILED (value differs)" }),
        Err(e) => {
            eprintln!("error: {e:?} (the operation may or may not have been applied)");
            std::process::exit(1)
        }
    }
}
