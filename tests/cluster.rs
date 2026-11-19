//! Real processes, real TCP, real fsync: start 3 nodes, write, kill -9 the
//! leader, keep writing, restart it and check it catches up from its WAL.
use mbooloo::client::Client;
use mbooloo::kv::{Op, OpResult};
use std::process::{Child, Command};
use std::time::Duration;

fn spawn(i: u64, base: u16, dir: &std::path::Path) -> Child {
    let peers = (1..=3)
        .map(|j| format!("{j}=127.0.0.1:{}", base + j as u16))
        .collect::<Vec<_>>()
        .join(",");
    Command::new(env!("CARGO_BIN_EXE_mbooloo-node"))
        .args(["--id", &i.to_string(), "--peers", &peers])
        .args(["--client", &format!("127.0.0.1:{}", base + 100 + i as u16)])
        .args(["--data", dir.join(format!("n{i}")).to_str().unwrap()])
        .args(["--snapshot-every", "50"])
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn kill_leader_and_recover() {
    let base = 17_400 + (std::process::id() % 200) as u16 * 3;
    let dir = std::env::temp_dir().join(format!("mbooloo-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut nodes: Vec<Child> = (1..=3).map(|i| spawn(i, base, &dir)).collect();
    let addrs: Vec<String> = (1..=3)
        .map(|i| format!("127.0.0.1:{}", base + 100 + i))
        .collect();
    let mut c = Client::new(addrs.clone(), 1);
    for k in 0..120 {
        assert_eq!(
            c.call(Op::Put {
                key: format!("k{}", k % 7),
                value: k.to_string()
            })
            .await,
            Ok(OpResult::Ok)
        );
    }
    let leader = c.find_leader().await.expect("leader");
    nodes[leader as usize - 1].kill().unwrap(); // SIGKILL
    nodes[leader as usize - 1].wait().unwrap();
    for k in 120..150 {
        assert_eq!(
            c.call(Op::Put {
                key: format!("k{}", k % 7),
                value: k.to_string()
            })
            .await,
            Ok(OpResult::Ok)
        );
    }
    assert_eq!(
        c.call(Op::Get { key: "k2".into() }).await,
        Ok(OpResult::Value(Some("149".into())))
    );
    nodes[leader as usize - 1] = spawn(leader, base, &dir);
    let mut ok = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut s = Client::new(addrs.clone(), 2);
        if let Ok(st) = s.status(leader).await {
            if st.applied >= 150 && st.snapshot_index >= 50 {
                ok = true;
                break;
            }
        }
    }
    for mut n in nodes {
        let _ = n.kill();
        let _ = n.wait();
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(ok, "restarted node did not catch up");
}
