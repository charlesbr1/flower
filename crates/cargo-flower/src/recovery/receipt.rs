//! A keyed transaction is normally unique at its coordinator. When the first
//! database changes owner, an older coordinator can retain a conflicting key.
//! Remember which databases have such an outstanding possibility at the last
//! fully reconstructed cut. A stale begin or competing coordinator requires a
//! new reconstruction before the next token can claim to be recoverable.
use std::collections::BTreeSet;
use std::path::Path;

use flower_engine::catalog::Catalog;
use flower_engine::storage::{GroupStore, SnapshotTable, keys};
use flower_engine::txn::{CoordinatorRecord, Participant, PlacedDb, RESTORED_RECEIPTS, TXN_DB};

use super::{Result, err};

pub(super) type Displaced = BTreeSet<String>;

fn identity(db: &str) -> String {
    flower_engine::hex::encode(&flower_crypto::hash::sha256(db.as_bytes()))
}

fn first(receipt: &CoordinatorRecord) -> Option<(&Participant, &PlacedDb)> {
    let coordinator = receipt.participants.first()?;
    let db = coordinator.dbs.iter().find(|db| db.steps.contains(&0))?;
    Some((coordinator, db))
}

fn owner_matches(catalog: &Catalog, coordinator: &Participant, db: &PlacedDb) -> bool {
    let owner = catalog.partitions.get(&db.db).map_or("root", |p| &p.owner);
    let uid = if owner == "root" {
        Some(0)
    } else {
        catalog.groups.get(owner).map(|g| g.uid)
    };
    owner == coordinator.group && uid == Some(coordinator.uid)
}

pub(super) fn requires_drill(
    record: &CoordinatorRecord,
    catalog: &Catalog,
    displaced: Option<&Displaced>,
) -> bool {
    if record.key.is_none() {
        return false;
    }
    let Some((coordinator, db)) = first(record) else {
        return true;
    };
    !owner_matches(catalog, coordinator, db)
        || displaced.is_none_or(|names| !names.is_empty() && names.contains(&identity(&db.db)))
}

/// Read only private scratch. The finalizer rebuilt this index from all
/// retained ordinary keys, including inherited receipts. Omitted metadata
/// (legacy records or over 256 displaced databases) requests a full drill.
pub(super) fn displaced(images: &Path) -> Result<Option<Displaced>> {
    let root = GroupStore::open(images.join("group.redb")).map_err(err)?;
    let read = root.begin_read().map_err(err)?;
    let catalog = Catalog::read(&read).map_err(err)?;
    let prefix = keys::encode_db(TXN_DB).map_err(err)?;
    let mut names = Displaced::new();
    let mut after = None;
    loop {
        let page = read
            .scan_db_raw_page(SnapshotTable::Meta, TXN_DB, after.as_deref(), 8)
            .map_err(err)?;
        let Some((key, _)) = page.last() else {
            return Ok(Some(names));
        };
        after = Some(key.clone());
        for (key, value) in page {
            let name = keys::decode_record_suffix(&key, prefix.len()).map_err(err)?;
            if name.starts_with(RESTORED_RECEIPTS) {
                let receipt: CoordinatorRecord = serde_json::from_slice(&value).map_err(err)?;
                let (coordinator, db) =
                    first(&receipt).ok_or("restore receipt lacks its first database")?;
                if !owner_matches(&catalog, coordinator, db) {
                    names.insert(identity(&db.db));
                    if names.len() > 256 {
                        return Ok(None);
                    }
                }
            }
        }
    }
}
