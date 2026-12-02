//! Append-only global recovery records. A sequence slot can be claimed once,
//! including on S3. The sealed envelope binds plaintext to its logical key.
use std::sync::Arc;

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::BackupError;
use crate::object::BackupKey;
use crate::transfer::store_error;

const MAX_RECORD: usize = 16 << 20;
const DOMAIN: &str = "flower-recovery/v1/global";

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    domain: String,
    generation: String,
    sequence: u64,
    record: T,
}

pub struct RecoveryStore {
    objects: Arc<dyn ObjectStore>,
    key: BackupKey,
    generation: String,
}

pub fn opaque_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

impl RecoveryStore {
    pub fn new(
        objects: Arc<dyn ObjectStore>,
        key: BackupKey,
        generation: &str,
    ) -> Result<Self, BackupError> {
        if !opaque_id(generation) {
            return Err(BackupError::Format(
                "generation must be 32 lowercase hex digits".into(),
            ));
        }
        Ok(Self {
            objects,
            key,
            generation: generation.into(),
        })
    }

    fn prefix(&self) -> Path {
        Path::from(format!("{DOMAIN}/{}", self.generation))
    }

    fn slot_path(&self, sequence: u64) -> Result<Path, BackupError> {
        if sequence == 0 {
            return Err(BackupError::Format("recovery slots start at one".into()));
        }
        Ok(self.prefix().join(format!("{sequence:020}")))
    }

    pub async fn slots(&self) -> Result<Vec<u64>, BackupError> {
        let prefix = self.prefix();
        let direct = format!("{prefix}/");
        let mut objects = self.objects.list(Some(&prefix));
        let mut slots = Vec::new();
        while let Some(meta) = objects.try_next().await.map_err(store_error)? {
            let name = meta.location.filename().unwrap_or_default();
            let invalid =
                || BackupError::Format(format!("unexpected recovery slot {}", meta.location));
            let number = name.parse::<u64>().map_err(|_| invalid())?;
            if number == 0
                || name.len() != 20
                || !name.bytes().all(|b| b.is_ascii_digit())
                || meta.location.as_ref().strip_prefix(&direct) != Some(name)
            {
                return Err(invalid());
            }
            slots.push(number);
        }
        slots.sort_unstable();
        Ok(slots)
    }

    pub async fn read<T: DeserializeOwned>(&self, sequence: u64) -> Result<T, BackupError> {
        let path = self.slot_path(sequence)?;
        self.read_at(&path, DOMAIN, sequence).await
    }

    /// Bind an operator plan to the original serialized record. New optional
    /// fields with defaults must not invalidate previously sealed plans.
    pub async fn read_bound<T: DeserializeOwned>(
        &self,
        sequence: u64,
    ) -> Result<(T, String), BackupError> {
        let raw: Box<serde_json::value::RawValue> = self.read(sequence).await?;
        let hash = flower_engine::hex::encode(&flower_crypto::hash::sha256(raw.get().as_bytes()));
        let record =
            serde_json::from_str(raw.get()).map_err(|e| BackupError::Format(e.to_string()))?;
        Ok((record, hash))
    }

    pub async fn read_plan<T: DeserializeOwned>(&self, operation: &str) -> Result<T, BackupError> {
        let path = self.plan_path(operation)?;
        self.read_at(&path, path.as_ref(), 0).await
    }

    fn plan_path(&self, operation: &str) -> Result<Path, BackupError> {
        if !opaque_id(operation) {
            return Err(BackupError::Format("invalid restore operation".into()));
        }
        Ok(Path::from(format!(
            "flower-recovery/v1/plan/{}/{operation}",
            self.generation
        )))
    }

    async fn read_at<T: DeserializeOwned>(
        &self,
        path: &Path,
        domain: &str,
        sequence: u64,
    ) -> Result<T, BackupError> {
        let obj = self.objects.get(path).await.map_err(store_error)?;
        if obj.meta.size > (MAX_RECORD + 65536) as u64 {
            return Err(BackupError::Format(format!("oversized record {sequence}")));
        }
        let bytes = obj.bytes().await.map_err(store_error)?;
        let plain = self.key.open_sealed(&bytes).map_err(BackupError::Crypto)?;
        let env: Envelope<T> =
            serde_json::from_slice(&plain).map_err(|e| BackupError::Format(e.to_string()))?;
        if env.domain != domain || env.generation != self.generation || env.sequence != sequence {
            return Err(BackupError::Format(format!("substituted record at {path}")));
        }
        Ok(env.record)
    }

    /// False means another collector already committed exactly this slot.
    pub async fn append<T: Serialize>(
        &self,
        sequence: u64,
        record: &T,
    ) -> Result<bool, BackupError> {
        let path = self.slot_path(sequence)?;
        self.create_at(&path, DOMAIN, sequence, record).await
    }

    pub async fn write_plan<T: Serialize>(
        &self,
        operation: &str,
        plan: &T,
    ) -> Result<(), BackupError> {
        let path = self.plan_path(operation)?;
        if !self.create_at(&path, path.as_ref(), 0, plan).await? {
            return Err(BackupError::Refused(
                "restore operation already exists".into(),
            ));
        }
        Ok(())
    }

    async fn create_at<T: Serialize>(
        &self,
        path: &Path,
        domain: &str,
        sequence: u64,
        record: &T,
    ) -> Result<bool, BackupError> {
        let env = Envelope {
            domain: domain.into(),
            generation: self.generation.clone(),
            sequence,
            record,
        };
        let plain = serde_json::to_vec(&env).map_err(|e| BackupError::Format(e.to_string()))?;
        if plain.len() > MAX_RECORD {
            return Err(BackupError::Format("recovery record exceeds 16 MiB".into()));
        }
        let (version, sealed) = self.key.seal_current(&plain).map_err(BackupError::Crypto)?;
        let pin = crate::key_use::KeyUse::begin(self.objects.as_ref(), version).await?;
        let created = self
            .objects
            .put_opts(path, sealed.into(), PutMode::Create.into())
            .await;
        pin.finish_create(&created, path).await;
        match created {
            Ok(_) => Ok(true),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Ok(false),
            Err(err) => Err(store_error(err)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn slots_require_a_positive_number_at_the_generation_root() {
        let dir = tempfile::tempdir().unwrap();
        let objects = crate::Driver::memory_store();
        let key = BackupKey::open(&dir.path().join("k"), [3; 32]).unwrap();
        let store = RecoveryStore::new(objects.clone(), key, &"a".repeat(32)).unwrap();
        assert!(store.append(0, &1u64).await.is_err());
        assert!(store.read::<u64>(0).await.is_err());
        store.append(1, &1u64).await.unwrap();
        store.append(3, &3u64).await.unwrap();
        for path in [
            store.prefix().join("nested").join(format!("{:020}", 1)),
            store.prefix().join("0".repeat(20)),
            store.prefix().join("9".repeat(20)),
        ] {
            objects.put(&path, Vec::new().into()).await.unwrap();
            assert!(store.slots().await.is_err());
            objects.delete(&path).await.unwrap();
        }
        assert_eq!(store.slots().await.unwrap(), [1, 3]);
    }

    #[tokio::test]
    async fn concurrent_publication_and_substitution() {
        let dir = tempfile::tempdir().unwrap();
        let objects = crate::Driver::memory_store();
        let key = BackupKey::open(&dir.path().join("k"), [3; 32]).unwrap();
        let store = RecoveryStore::new(objects.clone(), key, &"a".repeat(32)).unwrap();
        let (a, b) = tokio::join!(store.append(1, &1u64), store.append(1, &2u64));
        assert_ne!(a.unwrap(), b.unwrap());
        assert_eq!(store.slots().await.unwrap(), vec![1]);
        assert!([1, 2].contains(&store.read::<u64>(1).await.unwrap()));
        let path = |n: u64| store.prefix().join(format!("{n:020}"));
        objects.copy(&path(1), &path(2)).await.unwrap();
        assert!(store.read::<u64>(2).await.is_err());
    }
}
