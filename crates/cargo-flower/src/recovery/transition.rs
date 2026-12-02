//! Reconstruct either side of one distributed decision or authority transfer
//! between adjacent certified vectors. Keep whole Raft batches. An interval
//! with intersecting protocols needs a closer witness.
use super::*;
use flower_cluster::types::ClusterWrite;
use flower_engine::batch::BatchItem;
use flower_engine::catalog::{CatalogChange, MovePhase};
use flower_engine::placement::{PlacementCommand, Stage};
use flower_engine::txn::TxnCommand;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Begin,
    Prepare,
    Decide,
    Finish,
    Finished,
    Collect,
    Move,
    Freeze,
    Rest,
    Seal,
    Cutover,
    Activate,
    Other,
}

struct Event {
    index: u64,
    kind: Kind,
    id: String,
}

fn event(item: &BatchItem) -> Option<(Kind, &str)> {
    Some(match item {
        BatchItem::Txn { command } => match command {
            TxnCommand::Begin { record } => (Kind::Begin, &record.id),
            TxnCommand::Prepare { record } => (Kind::Prepare, &record.id),
            TxnCommand::Decide { id, .. } => (Kind::Decide, id),
            TxnCommand::Finish { id, .. } => (Kind::Finish, id),
            TxnCommand::Finished { id, .. } => (Kind::Finished, id),
            TxnCommand::Collect { .. } => (Kind::Collect, ""),
            TxnCommand::OpenRestore { .. } => (Kind::Other, ""),
        },
        BatchItem::Catalog { change } => match change {
            CatalogChange::AdvanceMove {
                op,
                phase: MovePhase::Activating,
                ..
            } => (Kind::Cutover, op),
            CatalogChange::AdvanceMove { op, .. } | CatalogChange::BeginMove { op, .. } => {
                (Kind::Move, op)
            }
            _ => (Kind::Other, ""),
        },
        BatchItem::Placement { command, .. } => match command {
            PlacementCommand::Freeze { op, .. } => (Kind::Freeze, op),
            PlacementCommand::ImportBegin {
                op,
                stage: Stage::Rest,
                ..
            } => (Kind::Rest, op),
            PlacementCommand::ImportSeal { op, .. } => (Kind::Seal, op),
            PlacementCommand::Activate { op, .. } => (Kind::Activate, op),
            PlacementCommand::ImportBegin { op, .. }
            | PlacementCommand::ImportRows { op, .. }
            | PlacementCommand::Retire { op, .. } => (Kind::Move, op),
            _ => (Kind::Other, ""),
        },
        BatchItem::Patch { .. }
        | BatchItem::MultiPatch { .. }
        | BatchItem::Retention { .. }
        | BatchItem::Purge { .. }
        | BatchItem::Staging { .. } => return None,
    })
}

/// Garbage collection only removes expired, completed local history. Cutting
/// before it retains the earlier receipts. It neither sends a protocol message
/// nor decides a transaction. Other commands in the same Raft batch still count.
pub(super) fn requires_joint_projection(w: &ClusterWrite) -> bool {
    match w {
        ClusterWrite::Batch { items, .. } => items.iter().any(|i| match i {
            BatchItem::Txn {
                command: TxnCommand::Collect { .. },
            } => false,
            BatchItem::Catalog { .. } | BatchItem::Placement { .. } | BatchItem::Txn { .. } => true,
            BatchItem::Patch { .. }
            | BatchItem::MultiPatch { .. }
            | BatchItem::Retention { .. }
            | BatchItem::Purge { .. }
            | BatchItem::Staging { .. } => false,
        }),
        ClusterWrite::Patch { .. }
        | ClusterWrite::MultiPatch { .. }
        | ClusterWrite::Deploy { .. }
        | ClusterWrite::Remove { .. }
        | ClusterWrite::Keys { .. }
        | ClusterWrite::Incarnation { .. } => false,
    }
}

async fn events(a: &Archive, c: &Component, after: u64) -> Result<Vec<Event>> {
    let mut out = Vec::new();
    let driver = a.driver(&c.target.group)?;
    for s in c
        .segments
        .iter()
        .filter(|s| s.last > after && s.first <= c.target.index)
    {
        for &index in &s.membership {
            if index > after && index <= c.target.index {
                out.push(Event {
                    index,
                    kind: Kind::Other,
                    id: String::new(),
                });
            }
        }
        let segment = driver.read_recovery_segment(s).await.map_err(err)?;
        for e in segment.entries {
            if e.index <= after || e.index > c.target.index {
                continue;
            }
            if let ClusterWrite::Batch { items, .. } = e.write {
                for (kind, id) in items.iter().filter_map(event) {
                    out.push(Event {
                        index: e.index,
                        kind,
                        id: id.into(),
                    });
                    if out.len() > 65536 {
                        return Err("too many protocol events; select a closer witness".into());
                    }
                }
            }
        }
    }
    out.sort_by_key(|e| e.index);
    Ok(out)
}

pub(super) async fn timeline(a: &Archive, token: &str, g: &str) -> Result<()> {
    let n = token
        .split('.')
        .nth(1)
        .ok_or("expected generation.slot.publication")?
        .parse()
        .map_err(err)?;
    let r = a.record(n).await?;
    if r.token() != token {
        return Err("foreign recovery token".into());
    }
    let c = r
        .bridge
        .as_ref()
        .and_then(|route| route.get(g))
        .or_else(|| r.groups.get(g))
        .ok_or("group absent from target")?;
    let list = events(a, c, c.base.probe.index)
        .await?
        .into_iter()
        .map(|e| Ok(json!({"index":e.index,"kind":e.kind,"operation_hash":digest(&e.id)?})))
        .collect::<Result<Vec<_>>>()?;
    print(
        json!({"token":token,"group":g,"uid":c.target.group.uid,"incarnation":c.target.incarnation,"floor":c.floor(),"through":c.target.index,"events":list}),
    )
}

pub(super) async fn cut(a: &Archive, r: &mut Record, s: &select::Slice) -> Result<()> {
    if s.through < r.groups[&s.group].floor() {
        return Err("transition precedes this witness interval; select an earlier token".into());
    }
    let mut logs = BTreeMap::new();
    for (g, c) in &r.groups {
        logs.insert(g.clone(), events(a, c, c.floor()).await?);
    }
    let mut pivots = logs[&s.group].iter().filter(|e| {
        matches!(e.kind, Kind::Cutover | Kind::Decide)
            && (e.index == s.through || Some(e.index) == s.through.checked_add(1))
    });
    let pivot = pivots
        .next()
        .ok_or("select immediately before or through a witnessed decision or cutover")?;
    if pivots.next().is_some() {
        return Err("ambiguous protocol event at this boundary".into());
    }
    for (g, log) in &logs {
        if log.iter().filter(|e| e.kind != Kind::Collect).any(|e| {
            e.kind == Kind::Other
                || e.id != pivot.id
                || (matches!(
                    e.kind,
                    Kind::Begin | Kind::Prepare | Kind::Decide | Kind::Finish | Kind::Finished
                ) != (pivot.kind == Kind::Decide))
        }) {
            return Err(format!(
                "{g}: another protocol intersects the decision interval; select a closer witness"
            ));
        }
    }
    for (g, c) in &mut r.groups {
        let log = &logs[g];
        let index = if g == &s.group {
            s.through
        } else if pivot.kind == Kind::Decide {
            // The coordinator cannot decide commit before every prepare. An
            // untouched participant may already be prepared at the lower cut.
            log.iter()
                .find(|e| e.kind == Kind::Prepare)
                .map_or(c.floor(), |e| e.index)
        } else {
            // The source acknowledges its freeze before root advances to
            // Importing. The destination seals the rest before root cuts over.
            let rest = log.iter().find(|e| e.kind == Kind::Rest);
            let seal = log
                .iter()
                .find(|e| e.kind == Kind::Seal && rest.is_none_or(|x| e.index > x.index));
            let freeze = log.iter().find(|e| e.kind == Kind::Freeze);
            freeze.or(seal).map_or(c.floor(), |e| e.index)
        };
        c.target.index = index;
        c.segments.retain(|x| x.first <= index);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::batch::Head;

    #[test]
    fn collecting_receipts_is_local_but_a_mixed_batch_still_needs_joint_projection() {
        let collection = BatchItem::Txn {
            command: TxnCommand::Collect {
                records_before_ms: 10,
                tombstones_before_ms: 20,
                limit: 32,
            },
        };
        let finish = BatchItem::Txn {
            command: TxnCommand::Finished {
                id: "wire".into(),
                groups: vec!["east".into()],
                commits: vec![],
            },
        };
        let batch = |items| ClusterWrite::Batch {
            items,
            follows: Head::Entry(1),
            writer: 1,
            seq: 1,
            proposed_ms: 30,
        };
        assert_eq!(event(&collection), Some((Kind::Collect, "")));
        assert!(!requires_joint_projection(&batch(vec![collection.clone()])));
        assert!(requires_joint_projection(&batch(vec![collection, finish])));
    }
}
