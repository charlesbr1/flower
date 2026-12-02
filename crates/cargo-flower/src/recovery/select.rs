use super::*;
use flower_engine::catalog::PartitionStatus;
use std::io::Write;

#[derive(clap::Args, Debug, Serialize)]
#[command(group(clap::ArgGroup::new("target").args(["point","token","latest","at_ms"]).required(true)))]
pub(super) struct Target {
    #[arg(long)]
    point: Option<String>,
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    latest: bool,
    /// UTC Unix milliseconds. Ambiguous dates return candidate tokens.
    #[arg(long)]
    at_ms: Option<u64>,
    /// Exclude an identified entry and the rest of that group's suffix.
    #[arg(long, conflicts_with = "through")]
    before: Option<String>,
    /// Include this specific group@index within the selected archive.
    #[arg(long)]
    through: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Slice {
    group: String,
    through: u64,
}

fn select<'a>(records: &'a [Record], target: &Target) -> Result<&'a Record> {
    let latest = records.last().ok_or("no published recovery targets")?;
    if target.latest {
        return Ok(latest);
    }
    if let Some(token) = &target.token {
        return records
            .iter()
            .find(|r| &r.token() == token)
            .ok_or_else(|| format!("unavailable recovery token {token}"));
    }
    if let Some(point) = &target.point {
        return records
            .iter()
            .find(|r| r.point.as_ref() == Some(point))
            .ok_or_else(|| format!("unknown point {point}"));
    }
    let at = target.at_ms.ok_or("missing target")?;
    let mut exact = Vec::new();
    for r in records {
        if r.stable_utc.is_some_and(|(lo, hi)| lo <= at && at <= hi) {
            exact.push(r);
        }
    }
    for pair in records.windows(2) {
        let (p, r) = (&pair[0], &pair[1]);
        if p.slot.checked_add(1) != Some(r.slot) || !same_cut(p, r) {
            continue;
        }
        if let (Some(a), Some(b)) = (p.clock_error_ms, r.clock_error_ms)
            && p.observed_to_ms.saturating_add(a) < at
            && at < r.observed_from_ms.saturating_sub(b)
        {
            exact.push(r);
        }
    }
    if let Some(&first) = exact.first()
        && exact.iter().all(|r| same_cut(r, first))
    {
        return Ok(first);
    }
    // Report the closest witnessed positions on both sides. A wall clock may
    // regress; a tie or a gap never silently picks an earlier full backup.
    let before = records
        .iter()
        .filter(|r| r.observed_to_ms <= at)
        .max_by_key(|r| r.observed_to_ms);
    let after = records
        .iter()
        .filter(|r| r.observed_from_ms >= at)
        .min_by_key(|r| r.observed_from_ms);
    let inside: Vec<_> = records
        .iter()
        .filter(|r| r.observed_from_ms <= at && at <= r.observed_to_ms)
        .map(Record::token)
        .collect();
    Err(format!(
        "UTC millisecond {at} has no unique certified cut; select --token explicitly: {}",
        json!({"before":before.map(Record::token),"overlapping":inside,"after":after.map(Record::token),"oldest":records[0].token(),"latest":latest.token()})
    ))
}

fn same_cut(a: &Record, b: &Record) -> bool {
    a.groups.len() == b.groups.len()
        && a.groups
            .iter()
            .all(|(g, c)| b.groups.get(g).is_some_and(|d| d.target == c.target))
}

fn layout(
    r: &Record,
    peers: BTreeMap<u64, String>,
    operation: String,
    plan_digest: String,
) -> Result<Replacement> {
    let groups = r
        .groups
        .values()
        .map(|c| {
            if !c.target.learners.is_empty() {
                return Err(format!(
                    "{}: learner membership unsupported",
                    c.target.group
                ));
            }
            Ok(GroupLayout {
                group: c.target.group.clone(),
                voters: c.target.voters.iter().copied().collect(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = Replacement {
        operation,
        plan_digest,
        peers,
        groups,
    };
    plan.validate()?;
    Ok(plan)
}

pub(super) fn validation_layout(r: &Record) -> Result<Replacement> {
    let root = r.groups.get("root").ok_or("missing root")?;
    let mut peers = BTreeMap::new();
    for (i, &id) in root.target.voters.iter().enumerate() {
        let port = u16::try_from(i + 1).map_err(err)?;
        peers.insert(id, format!("127.0.0.1:{port}"));
    }
    layout(r, peers, new_id(), digest(r)?)
}

async fn project(a: &Archive, r: &mut Record, s: &Slice) -> Result<()> {
    let c = r
        .groups
        .get_mut(&s.group)
        .ok_or("unknown group for selected prefix")?;
    if s.through < c.base.probe.index || s.through > c.target.index {
        return Err(format!(
            "{}: index {} outside base {} through {}",
            s.group, s.through, c.base.probe.index, c.target.index
        ));
    }
    let driver = a.driver(&c.target.group)?;
    for segment in c.segments.iter().filter(|x| x.last > s.through) {
        if segment
            .membership
            .iter()
            .any(|&i| i > s.through && i <= c.target.index)
        {
            return Err(format!(
                "{}: prefix would omit a membership change",
                s.group
            ));
        }
        let decoded = driver.read_recovery_segment(segment).await.map_err(err)?;
        if decoded.entries.iter().any(|e| {
            e.index > s.through && e.index <= c.target.index && capture::interacts(&e.write)
        }) {
            return Err(format!(
                "{}: prefix would omit a distributed dependency; select a witnessed cut",
                s.group
            ));
        }
    }
    c.target.index = s.through;
    c.segments.retain(|x| x.first <= s.through);
    if r.groups["root"]
        .target
        .catalog
        .as_ref()
        .is_some_and(|catalog| {
            catalog
                .partitions
                .values()
                .any(|p| p.status == PartitionStatus::Moving)
        })
    {
        return Err("select a witnessed token during a partition move".into());
    }
    Ok(())
}

pub(super) async fn plan(a: &Archive, target: Target, peers: &Path, out: &Path) -> Result<()> {
    let records = a.records().await?;
    let r = select(&records, &target)?;
    let requested = json!(&target);
    let slice = target
        .before
        .as_ref()
        .or(target.through.as_ref())
        .map(|text| {
            let (group, index) = text.split_once('@').ok_or("expected group@index")?;
            let i: u64 = index.parse().map_err(err)?;
            let through = if target.before.is_some() {
                i.checked_sub(1).ok_or("no position before index zero")?
            } else {
                i
            };
            Ok::<_, String>(Slice {
                group: group.into(),
                through,
            })
        })
        .transpose()?;
    let mut selected = r.clone();
    if let Some(s) = &slice {
        project(a, &mut selected, s).await?;
    }
    let peers: BTreeMap<u64, String> =
        serde_json::from_slice(&std::fs::read(peers).map_err(err)?).map_err(err)?;
    let operation = new_id();
    let record_digest = digest(r)?;
    let binding = digest(&(&record_digest, &slice, &peers, &operation))?;
    let replacement = layout(&selected, peers, operation, binding)?;
    let plan = Plan {
        version: 1,
        generation: a.generation.clone(),
        slot: r.slot,
        record_digest,
        requested: requested.clone(),
        target: slice,
        replacement,
    };
    // Verify every object and finalize in isolation before issuing the plan.
    let scratch = tempfile::tempdir().map_err(err)?;
    a.materialize(&selected, &plan.replacement, scratch.path())
        .await?;
    let payload = serde_json::to_vec(&plan).map_err(err)?;
    let (_, bytes) = a.key.seal_current(&payload).map_err(err)?;
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(err)?;
    temp.write_all(&bytes).map_err(err)?;
    temp.as_file().sync_all().map_err(err)?;
    temp.persist_noclobber(out).map_err(err)?;
    #[cfg(unix)]
    std::fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(err)?;
    print(
        json!({"requested":requested,"resolved":selected.summary(),"within_token":r.token(),"oldest":records[0].token(),"latest":records.last().unwrap().token(),"operation":plan.replacement.operation}),
    )
}

pub(super) async fn apply(a: &Archive, path: &Path, dest: Option<(u64, &Path)>) -> Result<()> {
    if std::fs::metadata(path).map_err(err)?.len() > 16 << 20 {
        return Err("oversized plan".into());
    }
    let bytes = a
        .key
        .open_sealed(&std::fs::read(path).map_err(err)?)
        .map_err(err)?;
    let plan: Plan = serde_json::from_slice(&bytes).map_err(err)?;
    if plan.version != 1 || plan.generation != a.generation {
        return Err("foreign restore plan".into());
    }
    let mut r = a.record(plan.slot).await?;
    if plan.record_digest != digest(&r)? {
        return Err("global manifest changed since planning".into());
    }
    if let Some(s) = &plan.target {
        project(a, &mut r, s).await?;
    }
    plan.replacement.validate()?;
    let scratch = tempfile::tempdir().map_err(err)?;
    a.materialize(&r, &plan.replacement, scratch.path()).await?;
    if let Some((id, d)) = dest {
        deployment::install(&plan.replacement, scratch.path(), id, d)?;
    }
    print(
        json!({"operation":plan.replacement.operation,"verified":true,"resolved":r.summary(),"member":dest.map(|(id,_)|id)}),
    )
}

pub(super) async fn status(a: &Archive, max_age: Option<u64>) -> Result<()> {
    let mut admissible = Vec::new();
    let mut gaps = Vec::new();
    let mut last = None;
    let mut prior_slot = 0;
    for slot in a.store.slots().await.map_err(err)? {
        if slot > prior_slot + 1 {
            gaps.push(json!({"missing_slots":[prior_slot+1,slot-1]}));
        }
        prior_slot = slot;
        let checked = async {
            let r = a.record(slot).await?;
            for c in r.groups.values() {
                let driver = a.driver(&c.target.group)?;
                driver
                    .verify_recovery_base(&c.base)
                    .await
                    .map_err(|e| format!("{}: {e}", c.target.group))?;
                capture::chain(&c.target, c.base.probe.index, c.target.index, &c.segments)?;
                for seg in &c.segments {
                    driver
                        .read_recovery_segment(seg)
                        .await
                        .map_err(|e| format!("{} {}: {e}", c.target.group, seg.object))?;
                }
            }
            Ok::<_, String>(r)
        }
        .await;
        match checked {
            Ok(r) => {
                admissible.push(r.token());
                last = Some(r);
            }
            Err(e) => gaps.push(json!({"slot":slot,"reason":e})),
        }
    }
    let age = last
        .as_ref()
        .map(|r| now().map(|n| n.saturating_sub(r.observed_from_ms)))
        .transpose()?;
    let missed = max_age.is_some_and(|limit| age.is_none_or(|v| v > limit));
    let per_group=last.as_ref().map(|r|r.witness.iter().map(|(name,w)|(name,json!({"recoverable_index":r.groups[name].target.index,"last_observed":w.high,"observed_lag_entries":w.high-r.groups[name].target.index}))).collect::<BTreeMap<_,_>>());
    print(
        json!({"latest":last.as_ref().map(Record::summary),"admissible":admissible,"gaps":gaps,"age_ms":age,"rpo_exceeded":missed,"groups":per_group}),
    )?;
    if missed {
        return Err("recovery age exceeds the configured objective".into());
    }
    Ok(())
}
