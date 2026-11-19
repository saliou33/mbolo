//! Real processes: start voters {1,2,3} with node 4 running outside the
//! configuration, add 4, then remove the current leader while writing.
use mbooloo::client::Client;
use mbooloo::kv::{Op, OpResult};
use mbooloo::raft::ConfChange;
use std::process::{Child, Command};
use std::time::Duration;

fn spawn(i: u64, base: u16, dir: &std::path::Path) -> Child {
    let peers = (1..=4)
        .map(|j| format!("{j}=127.0.0.1:{}", base + j as u16))
        .collect::<Vec<_>>()
        .join(",");
    Command::new(env!("CARGO_BIN_EXE_mbooloo-node"))
        .args([
            "--id",
            &i.to_string(),
            "--peers",
            &peers,
            "--voters",
            "1,2,3",
        ])
        .args(["--client", &format!("127.0.0.1:{}", base + 100 + i as u16)])
        .args(["--data", dir.join(format!("n{i}")).to_str().unwrap()])
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

async fn wait_for<F: Fn(&mbooloo::net::NodeStatus) -> bool>(
    addrs: &[String],
    node: u64,
    f: F,
) -> bool {
    for _ in 0..60 {
        let mut s = Client::new(addrs.to_vec(), 77);
        if let Ok(st) = s.status(node).await {
            if f(&st) {
                return true;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread")]
async fn add_voter_then_remove_leader() {
    let base = 18_400 + (std::process::id() % 200) as u16 * 3;
    let dir = std::env::temp_dir().join(format!("mbooloo-mem-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut nodes: Vec<Child> = (1..=4).map(|i| spawn(i, base, &dir)).collect();
    let addrs: Vec<String> = (1..=4)
        .map(|i| format!("127.0.0.1:{}", base + 100 + i))
        .collect();
    let mut c = Client::new(addrs.clone(), 1);
    for k in 0..20 {
        assert_eq!(
            c.call(Op::Put {
                key: "k".into(),
                value: k.to_string()
            })
            .await,
            Ok(OpResult::Ok)
        );
    }
    let leader = c.find_leader().await.unwrap();
    assert_ne!(leader, 4, "node 4 is not a voter and must not lead");
    assert!(
        c.conf_change(leader, ConfChange::AddVoter(4))
            .await
            .unwrap()
            .is_ok()
    );
    assert!(
        wait_for(&addrs, 4, |s| s.voters == vec![1, 2, 3, 4]
            && s.applied >= 21)
        .await,
        "node 4 did not join"
    );

    assert!(
        c.conf_change(leader, ConfChange::RemoveVoter(leader))
            .await
            .unwrap()
            .is_ok()
    );
    for k in 20..40 {
        assert_eq!(
            c.call(Op::Put {
                key: "k".into(),
                value: k.to_string()
            })
            .await,
            Ok(OpResult::Ok)
        );
    }
    let new_leader = c.find_leader().await.unwrap();
    assert_ne!(new_leader, leader);
    assert!(
        wait_for(&addrs, new_leader, |s| s.voters.len() == 3
            && !s.voters.contains(&leader))
        .await
    );
    assert_eq!(
        c.call(Op::Get { key: "k".into() }).await,
        Ok(OpResult::Value(Some("39".into())))
    );
    for mut n in nodes.drain(..) {
        let _ = n.kill();
        let _ = n.wait();
    }
    let _ = std::fs::remove_dir_all(&dir);
}
