//! Store-visible exclusion between distributed writes and key retirement.
//! A writer opens its intent before checking the retirement fence. A retiree
//! closes the version before listing intents, then checks the archived data.
//! Thus every write that passed its fence is either still pinned or visible
//! in the subsequent archive inventory, even across separate keystore copies.

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};

use crate::BackupError;
use crate::object::new_id;
use crate::transfer::store_error;

const PREFIX: &str = "flower-recovery-key-use/v1";
const PENDING: &str = "flower-recovery-key-use/v1/pending";

fn fence(version: u32) -> Path {
    Path::from(format!("{PREFIX}/closed/{version}"))
}

pub(crate) struct KeyUse<'a> {
    objects: &'a dyn ObjectStore,
    intent: Path,
    version: u32,
}

impl<'a> KeyUse<'a> {
    pub(crate) async fn begin(
        objects: &'a dyn ObjectStore,
        version: u32,
    ) -> Result<Self, BackupError> {
        let intent = Path::from(format!("{PENDING}/{version}/{}", new_id()));
        objects
            .put_opts(&intent, Vec::new().into(), PutMode::Create.into())
            .await
            .map_err(store_error)?;
        let pin = Self {
            objects,
            intent,
            version,
        };
        let refusal = match objects.head(&fence(version)).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(pin),
            Ok(_) => BackupError::Refused(format!(
                "key version {version} is closed for new publications; refresh the group keystore"
            )),
            Err(error) => store_error(error),
        };
        // No ciphertext request was issued.
        pin.release().await;
        Err(refusal)
    }

    /// Release only after confirmed completion. A cancelled operation or an
    /// unknown store outcome leaves its small intent for explicit quiescent reclamation.
    pub(crate) async fn release(self) {
        if let Err(error) = self.objects.delete(&self.intent).await
            && !matches!(error, object_store::Error::NotFound { .. })
        {
            tracing::warn!(intent = %self.intent, %error, "retaining key after write-intent cleanup failed");
        }
    }

    pub(crate) async fn finish_create<T>(self, result: &object_store::Result<T>, target: &Path) {
        if matches!(
            result,
            Ok(_)
                | Err(object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. })
        ) || self.objects.head(target).await.is_ok()
        {
            // A present create-only target also settles an ambiguous reply.
            // A delayed conditional creation cannot overwrite that winner.
            self.release().await;
        }
    }
}

/// One logical backup, archive range or reseal pass. Every object is sealed
/// under the same retained version. Idle passes issue no store requests.
pub(crate) struct Publication<'a> {
    objects: &'a dyn ObjectStore,
    key: &'a crate::object::BackupKey,
    pin: Option<KeyUse<'a>>,
}

impl<'a> Publication<'a> {
    pub(crate) fn new(objects: &'a dyn ObjectStore, key: &'a crate::object::BackupKey) -> Self {
        Self {
            objects,
            key,
            pin: None,
        }
    }

    pub(crate) async fn version(&mut self) -> Result<u32, BackupError> {
        if let Some(pin) = &self.pin {
            return Ok(pin.version);
        }
        let version = self.key.ensure_current().map_err(BackupError::Crypto)?;
        self.pin = Some(KeyUse::begin(self.objects, version).await?);
        Ok(version)
    }

    pub(crate) async fn finish(self) {
        if let Some(pin) = self.pin {
            pin.release().await
        }
    }
}

/// A version with an open intent must survive this retirement pass.
pub(crate) async fn close_version(
    objects: &dyn ObjectStore,
    version: u32,
) -> Result<bool, BackupError> {
    close(objects, version).await?;
    let dir = Path::from(format!("{PENDING}/{version}"));
    let pending = objects
        .list(Some(&dir))
        .try_next()
        .await
        .map_err(store_error)?
        .is_some();
    Ok(pending)
}

async fn close(objects: &dyn ObjectStore, version: u32) -> Result<(), BackupError> {
    match objects
        .put_opts(&fence(version), Vec::new().into(), PutMode::Create.into())
        .await
    {
        Ok(_)
        | Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => {}
        Err(error) => return Err(store_error(error)),
    }
    Ok(())
}

/// Only call after every writer and outstanding store request has stopped.
pub(crate) async fn reclaim(objects: &dyn ObjectStore, version: u32) -> Result<usize, BackupError> {
    close(objects, version).await?;
    let dir = Path::from(format!("{PENDING}/{version}"));
    let prefix = format!("{dir}/");
    let mut reclaimed = 0;
    // Refuse the whole operation before deleting anything if a foreign
    // object is present. Both passes stream the listing, and even a backend
    // change between passes cannot turn a nonempty object into a marker.
    for deleting in [false, true] {
        let mut listing = objects.list(Some(&dir));
        while let Some(item) = listing.try_next().await.map_err(store_error)? {
            if item.size != 0
                || !item
                    .location
                    .as_ref()
                    .strip_prefix(&prefix)
                    .is_some_and(crate::recovery_store::opaque_id)
            {
                return Err(BackupError::Format(format!(
                    "unexpected key-use marker {}",
                    item.location
                )));
            }
            if deleting {
                match objects.delete(&item.location).await {
                    Ok(()) => reclaimed += 1,
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(error) => return Err(store_error(error)),
                }
            }
        }
    }
    Ok(reclaimed)
}
