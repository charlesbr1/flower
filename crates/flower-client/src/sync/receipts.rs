//! Only the device's pending submissions need receipt tracking. Settle
//! each against the actual stored receipt in the same commit, before a
//! later retention step can collect it.

use super::{Engine, FlowerError, engine_err};
use crate::queue::receipt_identity;
use flower_engine::{
    batch::Applied,
    error::{Error, HostResult},
    intent::IntentStatus,
    json::parse_value,
    patch::Patch,
    retention::request_fingerprint,
    retry::{HASH_LEN, Outcome, Receipt},
    storage::{ReadTxn, StagedWrite, meta},
};
use flower_sdk::fail;
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Pending {
    // Database -> receipt identity -> local submission.
    by_db: HashMap<Vec<u8>, HashMap<Vec<u8>, Submission>>,
}

struct Submission {
    identity: Vec<u8>,
    fingerprint: Option<[u8; HASH_LEN]>,
    covered_revision: Option<u64>,
}

impl Pending {
    pub(super) fn load(engine: &Engine) -> Result<Self, FlowerError> {
        let read = engine.store().begin_read().map_err(engine_err)?;
        Self::load_in(engine, &read)
    }

    fn load_in(engine: &Engine, read: &ReadTxn) -> Result<Self, FlowerError> {
        let mut pending = Self::default();
        engine
            .visit_intents(|intent| {
                if !matches!(
                    intent.status,
                    IntentStatus::Submitted | IntentStatus::Acknowledged
                ) || intent.awaiting_authorization(read)?
                {
                    return Ok(());
                }
                let covered_revision = intent.covered_revision(read)?;
                let identity = intent.identity;
                let receipt = receipt_identity(&identity)?;
                // An f2 session stores its owner separately. Recompute the
                // call fingerprint because older queues used a local digest.
                let fingerprint = if identity.starts_with(b"f2:") {
                    let (module, name) = intent
                        .alias
                        .split_once('/')
                        .ok_or_else(|| Error::corrupt("intent alias is not module/name"))?;
                    Some(
                        request_fingerprint(module, name, &intent.args, intent.expected_revision)
                            .map_err(|failure| Error::corrupt(failure.message))?,
                    )
                } else {
                    None
                };
                pending.by_db.entry(intent.db).or_default().insert(
                    receipt,
                    Submission {
                        identity,
                        fingerprint,
                        covered_revision,
                    },
                );
                Ok(())
            })
            .map_err(engine_err)?;
        Ok(pending)
    }

    /// Publish the snapshot and the corresponding preview changes together.
    /// A crash between separate commits could leave an old overlay on disk.
    pub(super) fn install(engine: &Engine, staged: &StagedWrite) -> Result<(), FlowerError> {
        let read = staged.read();
        Self::load_in(engine, &read)?.reconcile_in(&read, |id, next| {
            Engine::settle_intent_in(staged, id, next).map_err(engine_err)
        })
    }

    /// Reconcile any receipts left by an older client.
    pub(super) fn reconcile(&self, engine: &Engine) -> Result<(), FlowerError> {
        if self.by_db.is_empty() {
            return Ok(());
        }
        let read = engine.store().begin_read().map_err(engine_err)?;
        let mut staged = None;
        self.reconcile_in(&read, |id, next| {
            let write = match &staged {
                Some(write) => write,
                None => staged.insert(engine.store().begin_staged().map_err(engine_err)?),
            };
            Engine::settle_intent_in(write, id, next).map_err(engine_err)
        })?;
        if let Some(write) = staged {
            write.commit().map_err(engine_err)?;
        }
        Ok(())
    }

    fn reconcile_in(
        &self,
        read: &ReadTxn,
        mut settle: impl FnMut(&[u8], IntentStatus) -> Result<(), FlowerError>,
    ) -> Result<(), FlowerError> {
        for (db, pending) in &self.by_db {
            for (receipt, submission) in pending {
                let next = if let Some(revision) = submission.covered_revision {
                    // This snapshot covers the authorized write even if
                    // the server no longer retains the receipt.
                    Some(IntentStatus::Committed { revision })
                } else if let Some(bytes) = read.get_receipt(db, receipt).map_err(engine_err)? {
                    submission
                        .outcome(&bytes, || read.meta_u64(db, meta::REVISION))
                        .map_err(engine_err)?
                } else {
                    None
                };
                if let Some(next) = next {
                    settle(&submission.identity, next)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn patch(
        &self,
        staged: &StagedWrite,
        patch: &Patch,
        revision: u64,
    ) -> HostResult<()> {
        let Some(pending) = self.by_db.get(&patch.db) else {
            return Ok(());
        };
        for (receipt, _) in &patch.receipts {
            if let Some(submission) = pending.get(receipt)
                && let Some(bytes) = staged.write().get_receipt(&patch.db, receipt)?
                && let Some(next) = submission.outcome(&bytes, || Ok(revision))?
            {
                Engine::settle_intent_in(staged, &submission.identity, next)?;
            }
        }
        Ok(())
    }

    pub(super) fn item(&self, staged: &StagedWrite, item: &Applied) -> HostResult<()> {
        match item {
            Applied::Patch { checked, outcome } => {
                self.patch(staged, &checked.patch, outcome.revision)?
            }
            Applied::Multi { checked, outcome } => {
                for (step, (_, revision)) in checked.patches.iter().zip(&outcome.revisions) {
                    self.patch(staged, &step.patch, *revision)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

impl Submission {
    fn outcome(
        &self,
        bytes: &[u8],
        revision: impl FnOnce() -> flower_engine::error::Result<u64>,
    ) -> flower_engine::error::Result<Option<IntentStatus>> {
        let receipt = Receipt::decode(bytes)?;
        if self.fingerprint.is_some_and(|fp| fp != receipt.fingerprint) {
            return Ok(None);
        }
        Ok(match receipt.result {
            None => None,
            Some(Outcome::Failure(data)) => {
                let mut failure = fail(data.code, data.message);
                failure.details = data.details.as_deref().map(parse_value).transpose()?;
                Some(IntentStatus::Failed { failure })
            }
            Some(Outcome::Value(_)) => Some(IntentStatus::Committed {
                revision: match receipt.committed {
                    Some(committed) => committed.revision,
                    None => revision()?,
                },
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::{
        GroupStore,
        retention::{request_id, session_request_id},
        retry::{Committed, FailureData},
    };
    use flower_sdk::Value;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    #[test]
    fn standalone_receipts_wait_for_an_authorized_success() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.redb");
        let store = GroupStore::create(&path).unwrap();
        let mut engine = Engine::new(store);
        let id = request_id(9, 2, &[7; 32]);
        let id = id.as_bytes();
        let key = receipt_identity(id).unwrap();
        engine
            .enqueue_intent(b"db", "app/put", &Value::Null, id, &[0; 32], None, 1)
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
        let reconcile = |engine: &Engine, result| {
            let receipt = Receipt {
                result,
                fingerprint: [42; 32],
                floor: 2,
                expires_at: 0,
                committed: Some(Committed {
                    revision: 5,
                    position: 11,
                }),
            };
            let write = engine.store().begin_write().unwrap();
            write
                .put_receipt(b"db", &key, &receipt.encode().unwrap())
                .unwrap();
            write.commit().unwrap();
            Pending::load(engine).unwrap().reconcile(engine).unwrap();
            engine.get_intent(id).unwrap().unwrap().status
        };
        let success = Some(Outcome::Value(b"null".to_vec()));
        assert_eq!(reconcile(&engine, success.clone()), IntentStatus::Submitted);
        drop(engine);
        let mut engine = Engine::new(GroupStore::open(&path).unwrap());
        engine.mark_intent(id, IntentStatus::Acknowledged).unwrap();
        assert_eq!(
            engine.get_intent(id).unwrap().unwrap().status,
            IntentStatus::Committed { revision: 5 }
        );
        // A new enqueue must wait for its own observation of a success.
        engine.drop_intent(id).unwrap();
        engine
            .enqueue_intent(b"db", "app/put", &Value::Null, id, &[0; 32], None, 1)
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
        let refusal = Some(Outcome::Failure(FailureData {
            code: "declined".into(),
            message: "rejected".into(),
            details: None,
        }));
        assert_eq!(reconcile(&engine, refusal.clone()), IntentStatus::Submitted);
        engine.mark_intent(id, IntentStatus::Acknowledged).unwrap();
        assert_eq!(reconcile(&engine, refusal), IntentStatus::Acknowledged);
        assert_eq!(reconcile(&engine, None), IntentStatus::Acknowledged);
        assert_eq!(
            reconcile(&engine, success),
            IntentStatus::Committed { revision: 5 }
        );
    }

    #[test]
    fn session_receipts_require_the_original_call_and_an_available_outcome() {
        let id = session_request_id(9, 2, &[8; 16], 1);
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let mut engine = Engine::new(store);
        let id = id.as_bytes();
        let key = receipt_identity(id).unwrap();
        let args = Value::String("pending".into());
        let local = [0; 32];
        engine
            .enqueue_intent(b"db", "app/put", &args, id, &local, Some(4), 1)
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
        let pending = Pending::load(&engine).unwrap();
        let commits = Arc::new(AtomicUsize::new(0));
        let count = commits.clone();
        engine.store().set_before_durable(Arc::new(move || {
            count.fetch_add(1, SeqCst);
            Ok(())
        }));
        let check = |bytes: &[u8], invalid: bool, expected: IntentStatus| {
            let write = engine.store().begin_write().unwrap();
            write.put_receipt(b"db", &key, bytes).unwrap();
            write.commit().unwrap();
            commits.store(0, SeqCst);
            assert_eq!(pending.reconcile(&engine).is_err(), invalid);
            assert_eq!(
                commits.load(SeqCst),
                usize::from(expected != IntentStatus::Submitted)
            );
            assert_eq!(engine.get_intent(id).unwrap().unwrap().status, expected);
        };
        check(&[0xff], true, IntentStatus::Submitted);
        let mut receipt = Receipt {
            result: Some(Outcome::Value(b"null".to_vec())),
            fingerprint: local,
            floor: 2,
            expires_at: 0,
            committed: Some(Committed {
                revision: 5,
                position: 11,
            }),
        };
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.fingerprint = request_fingerprint("app", "put", &args, None).unwrap();
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.fingerprint = request_fingerprint("app", "put", &args, Some(4)).unwrap();
        receipt.result = None;
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.result = Some(Outcome::Failure(FailureData {
            code: "declined".into(),
            message: "rejected".into(),
            details: None,
        }));
        check(
            &receipt.encode().unwrap(),
            false,
            IntentStatus::Failed {
                failure: fail("declined", "rejected"),
            },
        );
    }
}
