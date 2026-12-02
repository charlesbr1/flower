//! Exercise the replacement bootstrap through real peer sockets and operator
//! APIs. The input here is a finalized catalog image, independent of capture.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use flower_backup::deployment::{self, GroupLayout, Replacement};
use flower_cluster::group::GroupId;
use flower_cluster::statemachine::StateMachine;
use flower_engine::catalog::{self, CATALOG_DB, CatalogChange};
use flower_engine::storage::GroupStore;
use tokio::process::Child;

fn plan(addrs: &[String]) -> Replacement {
    Replacement {
        operation: "1".repeat(32),
        plan_digest: "a".repeat(64),
        peers: addrs
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, a)| (i as u64 + 1, a))
            .collect::<BTreeMap<_, _>>(),
        groups: vec![
            GroupLayout {
                group: GroupId::root(),
                voters: [1, 2, 3].into(),
            },
            GroupLayout {
                group: GroupId::new("east", 300).unwrap(),
                voters: [1, 2, 3].into(),
            },
            GroupLayout {
                group: GroupId::new("west", 400).unwrap(),
                voters: [2, 3].into(),
            },
        ],
    }
}

fn images(plan: &Replacement, dir: &Path) {
    fs::create_dir(dir).unwrap();
    let root = GroupStore::create(dir.join("group.redb")).unwrap();
    root.claim_contract(flower_cluster::compat::storage_contract())
        .unwrap()
        .unwrap();
    StateMachine::register_database(&root, CATALOG_DB).unwrap();
    for layout in &plan.groups[1..] {
        let group = layout.group.name.to_string();
        let uid = layout.group.uid;
        let path = dir.join("groups").join(&group);
        fs::create_dir_all(&path).unwrap();
        GroupStore::create(path.join("group.redb"))
            .unwrap()
            .claim_contract(flower_cluster::compat::storage_contract())
            .unwrap()
            .unwrap();
        for command in [
            CatalogChange::CreateGroup {
                group: group.clone(),
                uid,
                members: layout.voters.iter().copied().collect(),
                op: format!("make-{group}"),
            },
            CatalogChange::GroupInitializing {
                group: group.clone(),
                uid,
                founder: *layout.voters.first().unwrap(),
            },
            CatalogChange::GroupActive { group, uid },
        ] {
            let tx = root.begin_write().unwrap();
            catalog::apply(&tx, &command, 1000).unwrap().unwrap();
            tx.commit().unwrap();
        }
    }
}

struct Process {
    child: Child,
    out: PathBuf,
    err: PathBuf,
}

impl Process {
    fn start(dir: &Path, id: u64, raft: &str, http: &str) -> Self {
        let out = dir.join("test.stdout");
        let err = dir.join("test.stderr");
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_cargo-flower"))
            .args(["serve", "--dir"])
            .arg(dir)
            .args(["--id", &id.to_string(), "--raft", raft, "--http", http])
            .env("FLOWER_ADMIN_TOKEN", "restore-test-token")
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::from(File::create(&out).unwrap()))
            .stderr(Stdio::from(File::create(&err).unwrap()))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self { child, out, err }
    }

    async fn listening(&mut self) {
        for _ in 0..900 {
            if fs::read_to_string(&self.out)
                .unwrap()
                .contains("listening http=")
            {
                return;
            }
            if self.child.try_wait().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let tail = |path: &Path| {
            let text = fs::read_to_string(path).unwrap_or_default();
            text.lines()
                .rev()
                .take(35)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\n")
        };
        panic!(
            "bootstrap failed on {:?}\n{}\n{}",
            self.out,
            tail(&self.out),
            tail(&self.err)
        );
    }

    async fn kill(&mut self) {
        self.child.kill().await.unwrap();
        self.child.wait().await.unwrap();
    }
}

fn admin(http: &str, op: &[&str]) -> Output {
    let output = Command::new(env!("CARGO_BIN_EXE_cargo-flower"))
        .arg(op[0])
        .args(["--endpoint", &format!("http://{http}")])
        .args(&op[1..])
        .env("FLOWER_ADMIN_TOKEN", "restore-test-token")
        .env("TOKIO_WORKER_THREADS", "2")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_deployment_quorums_exclude_other_restores_then_serve_after_a_member_returns() {
    let tmp = tempfile::tempdir().unwrap();
    let sockets = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    let addrs = sockets
        .iter()
        .map(|s| s.local_addr().unwrap().to_string())
        .collect::<Vec<_>>();
    let plan = plan(&addrs[..3]);
    let directory = tmp.path().join("images");
    images(&plan, &directory);
    deployment::finalize(&plan, &directory).unwrap();
    let nodes = (1..=3)
        .map(|id| {
            let dest = tmp.path().join(format!("member-{id}"));
            deployment::install(&plan, &directory, id, &dest).unwrap();
            dest
        })
        .collect::<Vec<_>>();
    let mut other = plan.clone();
    other.operation = "2".repeat(32);
    let wrong = tmp.path().join("other-2");
    deployment::install(&other, &directory, 2, &wrong).unwrap();
    drop(sockets);
    let start = |i: usize, dir: &Path| Process::start(dir, i as u64 + 1, &addrs[i], &addrs[3 + i]);
    let mut one = start(0, &nodes[0]);
    let mut mixed = start(1, &wrong);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!nodes[0].join("restore-opened-v1").exists());
    assert!(!wrong.join("restore-opened-v1").exists());
    assert!(
        !fs::read_to_string(&one.out)
            .unwrap()
            .contains("listening http=")
    );
    mixed.kill().await;
    one.kill().await;
    let mut one = start(0, &nodes[0]);
    let mut two = start(1, &nodes[1]);
    let mut three = start(2, &nodes[2]);
    tokio::join!(one.listening(), two.listening(), three.listening());
    let listed = admin(&addrs[3], &["group"]);
    let text = String::from_utf8(listed.stdout).unwrap();
    assert!(
        text.contains("group=west") && text.contains("members=2,3 hosted=false"),
        "{text}"
    );
    one.kill().await;
    admin(
        &addrs[4],
        &["partition", "create", "recoverable", "--group", "west"],
    );
    let mut one = start(0, &nodes[0]);
    one.listening().await;
    for _ in 0..80 {
        let listed = String::from_utf8(admin(&addrs[3], &["partition"]).stdout).unwrap();
        if listed.contains("partition=recoverable owner=west epoch=1 status=active") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("returning member did not catch up through the public catalog API");
}
