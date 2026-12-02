//! Installing a coordinated restore in a fresh, independent Raft deployment.
//! All group images are finalized together before distributing any member.
//! Each member directory appears atomically on its destination filesystem.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use flower_cluster::group::GroupId;
use flower_cluster::host::{GROUP_ID_FILE, GROUPS_DIR, Host};
use flower_cluster::peer::{MemberRequest, MemberResponse};
use flower_crypto::hash::Hasher;
use openraft::BasicNode;
use serde::{Deserialize, Serialize};

mod finalize;
mod replay;
pub use replay::ReplayScratch;
pub use finalize::finalize;

const MARKER: &str = "restore-deployment-v1.json";
const READY: &str = "restore-installed-v1";
const OPENED: &str = "restore-opened-v1";
const GROUP_FILE: &str = "group.redb";

/// The exact stable voting configuration of one group. Version one supports
/// voter-only memberships and retains the logical member IDs of the catalog.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupLayout {
    pub group: GroupId,
    pub voters: BTreeSet<u64>,
}

/// Material shared by every member of one intentional restore. Persist it in
/// the plan so retrying installation keeps the same operation and addresses.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replacement {
    pub operation: String,
    pub plan_digest: String,
    pub peers: BTreeMap<u64, String>,
    pub groups: Vec<GroupLayout>,
}

impl Replacement {
    /// Reject ambiguous identities, unsupported topologies or non-dialable
    /// addresses before creating a destination file.
    pub fn validate(&self) -> Result<(), String> {
        let hex = |s: &str, len| {
            s.len() == len && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
        };
        if !hex(&self.operation, 32) || !hex(&self.plan_digest, 64) {
            return Err(
                "expected a 128-bit restore operation and 256-bit plan digest in lowercase hex"
                    .into(),
            );
        }
        let ids: BTreeSet<_> = self.peers.keys().copied().collect();
        let mut addresses = BTreeSet::new();
        for (id, addr) in &self.peers {
            let addr: SocketAddr = addr
                .parse()
                .map_err(|_| format!("invalid Raft socket address for member {id}"))?;
            if addr.port() == 0 || addr.ip().is_unspecified() || !addresses.insert(addr) {
                return Err(format!("member {id} needs a unique dialable Raft address"));
            }
        }
        let mut names = BTreeSet::new();
        for g in &self.groups {
            GroupId::new(&g.group.name, g.group.uid)?;
            if !names.insert(g.group.name.as_ref())
                || g.voters.is_empty()
                || !g.voters.is_subset(&ids)
            {
                return Err(format!(
                    "duplicate group or invalid voter set for {}",
                    g.group
                ));
            }
            if g.group.is_root() && g.voters != ids {
                return Err("the root voters must match the replacement peer directory".into());
            }
        }
        if !names.contains("root") {
            return Err("root group missing".into());
        }
        Ok(())
    }
}

/// On-disk member identity. A copied directory cannot open under another ID.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Installed {
    pub replacement: Replacement,
    pub member: u64,
}

fn path_for(dir: &Path, group: &GroupId) -> PathBuf {
    if group.is_root() {
        dir.into()
    } else {
        dir.join(GROUPS_DIR).join(group.name.as_ref())
    }
}

fn io_error(e: io::Error) -> String {
    e.to_string()
}

fn sync_dir(dir: &Path) -> Result<(), String> {
    // Unix directory entries have to reach stable storage separately from
    // their files. Reject platforms without a supported directory flush.
    File::open(dir).and_then(|f| f.sync_all()).map_err(io_error)
}

fn publish_directory(stage: &Path, dest: &Path) -> Result<(), String> {
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        renameat_with(CWD, stage, CWD, dest, RenameFlags::NOREPLACE).map_err(|e| e.to_string())
    }
    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    {
        let _ = (stage, dest);
        Err("coordinated installation requires atomic no-replace directory rename and directory fsync on this platform".into())
    }
}

fn write_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut f = File::create(path).map_err(io_error)?;
    f.write_all(bytes)
        .and_then(|()| f.sync_all())
        .map_err(io_error)
}

impl Installed {
    pub fn read(dir: &Path) -> Result<Option<Self>, String> {
        let bytes = match fs::read(dir.join(MARKER)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        let marker: Self =
            serde_json::from_slice(&bytes).map_err(|e| format!("invalid restore marker: {e}"))?;
        marker.replacement.validate()?;
        if !marker.replacement.peers.contains_key(&marker.member) {
            return Err("restore marker has no such member".into());
        }
        Ok(Some(marker))
    }

    /// A killed installer may have recorded its intent and copied only some
    /// images. Even an explicit attempt to serve that staging path stays closed.
    pub fn check_installed(&self, dir: &Path) -> Result<(), String> {
        if fs::read_to_string(dir.join(READY)).map_err(io_error)? != self.replacement.operation {
            return Err("uninstalled or foreign restore".into());
        }
        Ok(())
    }

    pub fn check_listener(&self, id: u64, addr: SocketAddr) -> Result<(), String> {
        let expected: SocketAddr = self.replacement.peers[&self.member]
            .parse()
            .map_err(|_| "invalid planned address")?;
        if id != self.member || expected != addr {
            return Err(format!(
                "this restore directory belongs to member {} at {expected}",
                self.member
            ));
        }
        Ok(())
    }

    /// Domain-separate the ordinary peer credential by the complete plan,
    /// including the operation. A restored and an original peer cannot
    /// authenticate to each other even if they reuse a token and addresses.
    pub fn peer_token(&self, secret: Option<&str>) -> Result<String, String> {
        let plan = serde_json::to_vec(&self.replacement).map_err(|e| e.to_string())?;
        let mut hash = Hasher::default();
        hash.update(b"flower:replacement-peer:v1");
        hash.update(&(plan.len() as u64).to_be_bytes());
        hash.update(&plan);
        hash.update(secret.unwrap_or_default().as_bytes());
        Ok(flower_engine::hex::encode(&hash.finish()))
    }

    /// An exact durable operation marker allows ordinary restarts, including
    /// after subsequent membership or group changes.
    pub fn opened(&self, dir: &Path) -> Result<bool, String> {
        match fs::read_to_string(dir.join(OPENED)) {
            Ok(s) if s == self.replacement.operation => Ok(true),
            Ok(_) => Err("foreign restore activation marker".into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Found each Active group exactly once on its deterministic first voter,
    /// then prove a live quorum in every planned group before allowing duties
    /// or serving the application. Peers must already be listening.
    pub async fn bootstrap(&self, host: &Arc<Host>) -> Result<(), String> {
        for layout in &self.replacement.groups {
            if layout.voters.first() != Some(&self.member) {
                continue;
            }
            let node = host
                .group(&layout.group.name)
                .ok_or_else(|| format!("missing {} on its founder", layout.group))?;
            if !node.is_initialized().await.map_err(|e| e.to_string())? {
                let voters = layout
                    .voters
                    .iter()
                    .map(|id| (*id, BasicNode::new(self.replacement.peers[id].clone())))
                    .collect();
                node.initialize_nodes(voters)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        for layout in &self.replacement.groups {
            let prove = async {
                loop {
                    if matches!(
                        host.send(&layout.group, MemberRequest::ReadFence, false)
                            .await,
                        Ok(MemberResponse::ReadFence(_))
                    ) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(60), prove)
                .await
                .map_err(|_| {
                    format!(
                        "no replacement quorum for {}; restore still closed",
                        layout.group
                    )
                })?;
        }
        write_file(
            &host.dir().join("restore-opened.tmp"),
            self.replacement.operation.as_bytes(),
        )?;
        fs::rename(
            host.dir().join("restore-opened.tmp"),
            host.dir().join(OPENED),
        )
        .map_err(io_error)?;
        sync_dir(host.dir())
    }
}

/// Install one member from a private finalized set of immutable images.
/// Independently copy only the groups this member votes in. A retry consumes
/// completely copied files in its private staging directory. A foreign or
/// pre-existing destination is never merged with the restore.
pub fn install(
    replacement: &Replacement,
    images: &Path,
    member: u64,
    dest: &Path,
) -> Result<(), String> {
    install_observing(replacement, images, member, dest, |_| {})
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum InstallBoundary {
    Intent,
    Image,
    BeforePublish,
    Published,
}

fn install_observing(
    replacement: &Replacement,
    images: &Path,
    member: u64,
    dest: &Path,
    mut observed: impl FnMut(InstallBoundary),
) -> Result<(), String> {
    replacement.validate()?;
    if !replacement.peers.contains_key(&member) {
        return Err("member is absent from the restore plan".into());
    }
    let marker = Installed {
        replacement: replacement.clone(),
        member,
    };
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = dest
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or("invalid destination directory")?;
    let stage = parent.join(format!(".{name}.flower-restore"));
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(parent.join(format!(".{name}.flower-restore.lock")))
        .map_err(io_error)?;
    lock.try_lock()
        .map_err(|e| format!("another install owns the destination: {e}"))?;
    match fs::symlink_metadata(dest) {
        Ok(meta) if meta.is_dir() && Installed::read(dest)?.as_ref() == Some(&marker) => {
            marker.check_installed(dest)?;
            // A crash between publishing the directory and syncing its
            // parent must not make a successful retry skip that sync.
            return sync_dir(parent);
        }
        Ok(_) => return Err("destination already exists and belongs to another operation".into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(io_error(e)),
    }
    if fs::symlink_metadata(&stage).is_ok_and(|m| !m.is_dir()) {
        return Err("staging path is not a private restore directory".into());
    }
    if !stage.exists() {
        let temp = tempfile::Builder::new()
            .prefix(".flower-install-")
            .tempdir_in(parent)
            .map_err(io_error)?;
        write_file(
            &temp.path().join(MARKER),
            &serde_json::to_vec(&marker).map_err(|e| e.to_string())?,
        )?;
        sync_dir(temp.path())?;
        publish_directory(temp.path(), &stage)?;
        sync_dir(parent)?;
    }
    if Installed::read(&stage)?.as_ref() != Some(&marker) {
        return Err("staging directory belongs to another restore operation".into());
    }
    observed(InstallBoundary::Intent);
    for g in replacement
        .groups
        .iter()
        .filter(|g| g.voters.contains(&member))
    {
        let dir = path_for(&stage, &g.group);
        fs::create_dir_all(&dir).map_err(io_error)?;
        if !g.group.is_root() {
            write_file(
                &dir.join(GROUP_ID_FILE),
                format!("{} {:016x}\n", g.group.name, g.group.uid).as_bytes(),
            )?;
        }
        if !dir.join(GROUP_FILE).exists() {
            let tmp = dir.join("group.redb.copying");
            fs::copy(path_for(images, &g.group).join(GROUP_FILE), &tmp).map_err(io_error)?;
            File::open(&tmp)
                .and_then(|f| f.sync_all())
                .map_err(io_error)?;
            fs::rename(tmp, dir.join(GROUP_FILE)).map_err(io_error)?;
        }
        sync_dir(&dir)?;
        observed(InstallBoundary::Image);
    }
    if stage.join(GROUPS_DIR).exists() {
        sync_dir(&stage.join(GROUPS_DIR))?;
    }
    write_file(&stage.join(READY), replacement.operation.as_bytes())?;
    sync_dir(&stage)?;
    observed(InstallBoundary::BeforePublish);
    publish_directory(&stage, dest)?;
    observed(InstallBoundary::Published);
    sync_dir(parent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::storage::GroupStore;

    fn replacement() -> Replacement {
        Replacement {
            operation: "0".repeat(32),
            plan_digest: "a".repeat(64),
            peers: [(1, "127.0.0.1:19001".into()), (2, "127.0.0.1:19002".into())].into(),
            groups: vec![
                GroupLayout {
                    group: GroupId::root(),
                    voters: [1, 2].into(),
                },
                GroupLayout {
                    group: GroupId::new("east", 42).unwrap(),
                    voters: [2].into(),
                },
            ],
        }
    }

    // Spawned by killed_install_resumes_at_every_publication_boundary. The
    // hook exists only in this test invocation; production uses an empty
    // closure and performs no polling or fault injection.
    #[test]
    fn install_child() {
        let Some(path) = std::env::var_os("FLOWER_TEST_INSTALL_CHILD") else {
            return;
        };
        let path = Path::new(&path);
        let boundary = std::env::var("FLOWER_TEST_INSTALL_BOUNDARY").unwrap();
        install_observing(
            &replacement(),
            &path.join("images"),
            2,
            &path.join("node"),
            |b| {
                if format!("{b:?}") == boundary {
                    fs::write(path.join("arrived"), b"1").unwrap();
                    loop {
                        std::thread::park();
                    }
                }
            },
        )
        .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn killed_install_resumes_at_every_publication_boundary() {
        use std::process::{Command, Stdio};
        use std::time::Instant;
        for boundary in [
            InstallBoundary::Intent,
            InstallBoundary::Image,
            InstallBoundary::BeforePublish,
            InstallBoundary::Published,
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path();
            let images = path.join("images");
            fs::create_dir_all(images.join("groups/east")).unwrap();
            fs::write(images.join(GROUP_FILE), b"root-image").unwrap();
            fs::write(images.join("groups/east").join(GROUP_FILE), b"east-image").unwrap();
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "deployment::tests::install_child"])
                .env("FLOWER_TEST_INSTALL_CHILD", path)
                .env("FLOWER_TEST_INSTALL_BOUNDARY", format!("{boundary:?}"))
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            let began = Instant::now();
            while !path.join("arrived").is_file() {
                if began.elapsed() > Duration::from_secs(30) || child.try_wait().unwrap().is_some()
                {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("installer stopped before {boundary:?}");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            child.kill().unwrap();
            child.wait().unwrap();
            let dest = path.join("node");
            assert_eq!(dest.is_dir(), boundary == InstallBoundary::Published);
            install(&replacement(), &images, 2, &dest).unwrap();
            let marker = Installed::read(&dest).unwrap().unwrap();
            marker.check_installed(&dest).unwrap();
            assert_eq!(
                fs::read(dest.join("groups/east").join(GROUP_FILE)).unwrap(),
                b"east-image"
            );
        }
    }

    #[test]
    fn install_resumes_only_its_own_staging_and_keeps_voter_subsets() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let images = tmp.path().join("images");
        fs::create_dir(&images).unwrap();
        drop(GroupStore::create(images.join(GROUP_FILE)).unwrap());
        let plan = replacement();
        // Missing the second image simulates interruption after copying root.
        assert!(install(&plan, &images, 2, &data).is_err());
        assert!(!data.exists());
        let stage = tmp.path().join(".data.flower-restore");
        let marker = Installed::read(&stage).unwrap().unwrap();
        assert!(marker.check_installed(&stage).is_err());
        let directory = images.join("groups/east");
        fs::create_dir_all(&directory).unwrap();
        drop(GroupStore::create(directory.join(GROUP_FILE)).unwrap());
        let mut foreign = plan.clone();
        foreign.operation = "1".repeat(32);
        assert!(install(&foreign, &images, 2, &data).is_err());
        install(&plan, &images, 2, &data).unwrap();
        install(&plan, &images, 2, &data).unwrap();
        assert_eq!(
            fs::read_to_string(data.join("groups/east/group.id")).unwrap(),
            "east 000000000000002a\n"
        );
        assert!(data.join("groups/east/group.redb").is_file());
        assert!(!stage.exists());
        assert!(install(&foreign, &images, 2, &data).is_err());
        let second = tmp.path().join("other");
        install(&foreign, &images, 1, &second).unwrap();
        assert!(!second.join("groups/east").exists());
        let other = Installed::read(&second).unwrap().unwrap();
        assert_ne!(
            other.peer_token(Some("secret")).unwrap(),
            marker.peer_token(Some("secret")).unwrap()
        );
        assert!(
            other
                .check_listener(2, "127.0.0.1:19001".parse().unwrap())
                .is_err()
        );
    }
}
