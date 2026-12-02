use super::*;
use flower_engine::catalog::PartitionStatus;
use std::io::Write;

#[derive(clap::Args, Debug, Serialize)]
#[command(group(clap::ArgGroup::new("target").args(["point","token","latest","at_ms","at_utc"]).required(true)))]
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
    /// Civil time in RFC 3339 with Z or an explicit offset; millisecond precision.
    #[arg(long)]
    at_utc: Option<String>,
    /// Exclude an identified entry and the rest of that group's suffix.
    #[arg(long, conflicts_with = "through")]
    before: Option<String>,
    /// Include this specific group@index within the selected archive.
    #[arg(long)]
    through: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Slice {
    pub(super) group: String,
    pub(super) through: u64,
}

/// Keep only the UTC bracket and a commitment to the target vector while
/// scanning history. Catalogs, segments and recovery proofs remain on disk.
struct IndexEntry {
    slot: u64,
    token: String,
    point: Option<String>,
    observed_from_ms: u64,
    observed_to_ms: u64,
    stable_utc: Option<(u64, u64)>,
    clock_error_ms: Option<u64>,
    cut: String,
}

impl IndexEntry {
    fn new(record: Record) -> Result<Self> {
        let targets: Vec<_> = record.groups.iter().map(|(g, c)| (g, &c.target)).collect();
        Ok(Self {
            cut: digest(&targets)?,
            token: record.token(),
            slot: record.slot,
            point: record.point,
            observed_from_ms: record.observed_from_ms,
            observed_to_ms: record.observed_to_ms,
            stable_utc: record.stable_utc,
            clock_error_ms: record.clock_error_ms,
        })
    }

    fn token(&self) -> &str {
        &self.token
    }
}

fn select<'a>(records: &'a [IndexEntry], target: &Target) -> Result<&'a IndexEntry> {
    let latest = records.last().ok_or("no published recovery targets")?;
    if target.latest {
        return Ok(latest);
    }
    if let Some(token) = &target.token {
        return records
            .iter()
            .find(|r| r.token() == token)
            .ok_or_else(|| format!("unavailable recovery token {token}"));
    }
    if let Some(point) = &target.point {
        return records
            .iter()
            .find(|r| r.point.as_ref() == Some(point))
            .ok_or_else(|| format!("unknown point {point}"));
    }
    let at = match (&target.at_utc, target.at_ms) {
        (Some(t), None) => utc_ms(t)?,
        (None, Some(v)) => v,
        _ => return Err("select one date or token".into()),
    };
    let mut exact = Vec::new();
    for r in records {
        if r.stable_utc.is_some_and(|(lo, hi)| lo <= at && at <= hi) {
            exact.push(r);
        }
    }
    for pair in records.windows(2) {
        let (p, r) = (&pair[0], &pair[1]);
        if p.slot.checked_add(1) != Some(r.slot) || p.cut != r.cut {
            continue;
        }
        if let (Some(a), Some(b)) = (p.clock_error_ms, r.clock_error_ms)
            && p.observed_to_ms.saturating_add(a) < at
            && at < r.observed_from_ms.saturating_sub(b)
        {
            exact.push(r);
        }
    }
    let mut watermark = 0;
    let mut regressed = false;
    for r in records {
        if let Some(error) = r.clock_error_ms {
            let end = r.observed_to_ms.saturating_add(error);
            if end < r.observed_from_ms.saturating_sub(error) || end < watermark {
                regressed = true;
            }
            watermark = watermark.max(r.observed_to_ms.saturating_sub(error));
        }
    }
    if let Some(&first) = exact.first()
        && !regressed
        && exact.iter().all(|r| r.cut == first.cut)
        && records.iter().all(|r| {
            r.cut == first.cut
                || r.clock_error_ms.is_none_or(|error| {
                    at < r.observed_from_ms.saturating_sub(error)
                        || at > r.observed_to_ms.saturating_add(error)
                })
        })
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
        .map(IndexEntry::token)
        .collect();
    let reason = if regressed {
        "collector UTC bounds regressed"
    } else if before.is_none() && inside.is_empty() || after.is_none() && inside.is_empty() {
        "outside the observed UTC window"
    } else {
        "ambiguous or unwitnessed instant"
    };
    Err(format!(
        "UTC millisecond {at}: {reason}; select --token explicitly: {}",
        json!({"before":before.map(IndexEntry::token),"overlapping":inside,"after":after.map(IndexEntry::token),"oldest":records[0].token(),"latest":latest.token()})
    ))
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
    match project_base(a, r, s).await {
        Ok(()) => Ok(()),
        Err(first) => {
            if let Some(alternate) = r.bridge.take() {
                r.groups = alternate;
                project_base(a, r, s)
                    .await
                    .map_err(|e| format!("primary route: {first}; previous base: {e}"))
            } else if !r.gaps_before.is_empty() {
                Err(format!("{first}; gap before base: {:?}", r.gaps_before))
            } else {
                Err(first)
            }
        }
    }
}

async fn project_base(a: &Archive, r: &mut Record, s: &Slice) -> Result<()> {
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
            e.index > s.through
                && e.index <= c.target.index
                && transition::requires_joint_projection(&e.write)
        }) {
            return transition::cut(a, r, s).await;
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

async fn available_edge<'a>(
    a: &Archive,
    entries: impl Iterator<Item = &'a IndexEntry>,
    audited: &mut Audited,
    gaps: &mut Vec<String>,
) -> Option<String> {
    for entry in entries {
        let checked = async {
            let r = a.record(entry.slot).await?;
            if r.token() != entry.token {
                return Err("publication changed during coverage scan".into());
            }
            audited.certified(a, &r).await
        }
        .await;
        match checked {
            Ok(()) => return Some(entry.token.clone()),
            Err(e) => {
                let reason = format!("{}: {e}", entry.token);
                if !gaps.contains(&reason) {
                    gaps.push(reason);
                }
            }
        }
    }
    None
}

pub(super) async fn plan(a: &Archive, mut target: Target, peers: &Path, out: &Path) -> Result<()> {
    let mut records = Vec::new();
    let mut gaps = Vec::new();
    let mut previous_slot = 0;
    for slot in a.store.slots().await.map_err(err)? {
        if slot > previous_slot + 1 {
            gaps.push(format!("missing slots {}..{}", previous_slot + 1, slot - 1));
        }
        previous_slot = slot;
        match a.record(slot).await {
            Ok(r) => records.push(IndexEntry::new(r)?),
            Err(e) => gaps.push(format!("slot {slot}: {e}")),
        }
    }
    let requested = json!(&target);
    if let Some((token, suffix)) = target.token.as_deref().and_then(|v| v.split_once('~')) {
        if target.before.is_some() || target.through.is_some() {
            return Err("duplicate prefix selector".into());
        }
        target.through = Some(suffix.into());
        target.token = Some(token.into());
    }
    let (r, record_digest) = if target.latest {
        let mut found = None;
        for entry in records.iter().rev() {
            let (r, hash) = a.bound_record(entry.slot).await?;
            if r.token() != entry.token {
                return Err("publication changed during latest search; retry".into());
            }
            match validate(a, &r).await {
                Ok(()) => {
                    found = Some((r, hash));
                    break;
                }
                Err(e) => gaps.push(format!("{}: {e}", r.token())),
            }
        }
        found.ok_or_else(|| format!("no recoverable target: {}", gaps.join(", ")))?
    } else {
        let entry = select(&records, &target).map_err(|e| format!("{e}; archive gaps {gaps:?}"))?;
        let pair = a.bound_record(entry.slot).await?;
        if pair.0.token() != entry.token {
            return Err("publication changed during target selection; retry".into());
        }
        pair
    };
    verify_witness(a, &r).await?;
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
    let scratch = a.scratch()?;
    let timings = a
        .materialize(&selected, &plan.replacement, scratch.path())
        .await?;
    let mut audited = Audited::default();
    let oldest = available_edge(a, records.iter(), &mut audited, &mut gaps).await;
    let latest = available_edge(a, records.iter().rev(), &mut audited, &mut gaps).await;
    a.store
        .write_plan(&plan.replacement.operation, &plan)
        .await
        .map_err(err)?;
    let locator = Locator {
        version: 1,
        generation: a.generation.clone(),
        operation: plan.replacement.operation.clone(),
        digest: digest(&plan)?,
    };
    let bytes = serde_json::to_vec_pretty(&locator).map_err(err)?;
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
        json!({"requested":requested,"timings":timings,"resolved":resolved(&selected,plan.target.as_ref()),"gaps":gaps,"within_token":r.token(),"oldest":oldest,"latest":latest,"operation":plan.replacement.operation}),
    )
}

pub(super) async fn apply(a: &Archive, path: &Path, dest: Option<(u64, &Path)>) -> Result<()> {
    if std::fs::metadata(path).map_err(err)?.len() > 16 << 20 {
        return Err("oversized plan".into());
    }
    let bytes = std::fs::read(path).map_err(err)?;
    let plan: Plan = if bytes.starts_with(flower_crypto::aead::STREAM_MAGIC) {
        let key = BackupKey::open(&a.keystore, a.kek).map_err(err)?;
        serde_json::from_slice(&key.open_sealed(&bytes).map_err(err)?).map_err(err)?
    } else {
        let locator: Locator = serde_json::from_slice(&bytes).map_err(err)?;
        if locator.version != 1 || locator.generation != a.generation {
            return Err("foreign restore plan reference".into());
        }
        let plan: Plan = a.store.read_plan(&locator.operation).await.map_err(err)?;
        if digest(&plan)? != locator.digest || plan.replacement.operation != locator.operation {
            return Err("substituted restore plan".into());
        }
        plan
    };
    if plan.version != 1 || plan.generation != a.generation {
        return Err("foreign restore plan".into());
    }
    let (mut r, record_digest) = a.bound_record(plan.slot).await?;
    if plan.record_digest != record_digest {
        return Err("global manifest changed since planning".into());
    }
    verify_witness(a, &r).await?;
    if let Some(s) = &plan.target {
        project(a, &mut r, s).await?;
    }
    plan.replacement.validate()?;
    let timings = if let Some((id, d)) = dest {
        let scratch = deployment::ReplayScratch::open(&a.scratch_dir, &plan.replacement, id)?;
        let timings = a.materialize(&r, &plan.replacement, scratch.path()).await?;
        deployment::install(&plan.replacement, scratch.path(), id, d)?;
        scratch.finish()?;
        timings
    } else {
        let scratch = a.scratch()?;
        a.materialize(&r, &plan.replacement, scratch.path()).await?
    };
    print(
        json!({"operation":plan.replacement.operation,"verified":true,"timings":timings,"resolved":resolved(&r,plan.target.as_ref()),"member":dest.map(|(id,_)|id)}),
    )
}

/// Use the earliest possible observation to bound data loss. A clock rollback
/// on the collector or an operator clock behind the observation cannot attest
/// that the archive meets its freshness objective.
fn coverage_age(start: u64, end: u64, uncertainty: u64, now: u64) -> Result<u64> {
    if end < start || now < end.saturating_sub(uncertainty) {
        return Err("UTC clocks disagree with the recovery observation".into());
    }
    Ok(now - start.saturating_sub(uncertainty))
}

pub(super) async fn status(
    a: &Archive,
    max_age: Option<u64>,
    client: Option<&FlowerClient>,
) -> Result<()> {
    let mut audited = Audited::default();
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
            audited.certified(a, &r).await?;
            Ok::<_, String>(r)
        }
        .await;
        match checked {
            Ok(r) => {
                if !r.gaps_before.is_empty() {
                    gaps.push(json!({"before_slot":slot,"groups":r.gaps_before}));
                }
                if let Some(bridge) = &r.bridge
                    && let Err(e) = audited.components(a, bridge).await
                {
                    gaps.push(json!({"before_slot":slot,"reason":e}));
                }
                admissible.push(r.token());
                last = Some(r);
            }
            Err(e) => gaps.push(json!({"slot":slot,"reason":e})),
        }
    }
    let inspected_at = now()?;
    let (age, age_error) = match &last {
        Some(r) => match coverage_age(
            r.observed_from_ms,
            r.observed_to_ms,
            r.clock_error_ms.unwrap_or(0),
            inspected_at,
        ) {
            Ok(ms) => (Some(ms), None),
            Err(reason) => (None, Some(reason)),
        },
        None => (None, None),
    };
    let missed = max_age.is_some_and(|limit| age.is_none_or(|v| v > limit));
    let mut per_group = BTreeMap::new();
    if let Some(r) = &last {
        for (name, w) in &r.witness {
            let p = &r.groups[name].target;
            let mut row = json!({"recoverable_index":p.index,"last_observed":w.high,"observed_lag_entries":w.high-p.index});
            if let Some(client) = client {
                match capture::probe(client, name).await {
                    Ok(live)
                        if live.group == p.group
                            && live.incarnation == p.incarnation
                            && live.index >= p.index =>
                    {
                        row["live_index"] = json!(live.index);
                        row["live_lag_entries"] = json!(live.index - p.index);
                    }
                    Ok(_) => row["blocked"] = json!("source history changed"),
                    Err(e) => row["blocked"] = json!(e),
                }
            }
            per_group.insert(name, row);
        }
    }
    print(
        json!({"latest":last.as_ref().map(Record::summary),"admissible":admissible,"gaps":gaps,"age_ms":age,"age_error":age_error,"rpo_exceeded":missed,"groups":per_group}),
    )?;
    if missed {
        return Err("archive cannot attest the configured recovery age objective".into());
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Locator {
    version: u8,
    generation: String,
    operation: String,
    digest: String,
}

fn resolved(r: &Record, slice: Option<&Slice>) -> Value {
    let mut v = r.summary();
    if let Some(s) = slice {
        v["token"] = json!(format!("{}~{}@{}", r.token(), s.group, s.through));
        v["stable_utc_ms"] = Value::Null;
        v["point"] = Value::Null;
    }
    v
}

async fn validate(a: &Archive, r: &Record) -> Result<()> {
    verify_witness(a, r).await?;
    let scratch = a.scratch()?;
    a.materialize(r, &validation_layout(r)?, scratch.path())
        .await
        .map(|_| ())
}

#[derive(Default)]
struct Audited {
    verified: std::collections::BTreeSet<String>,
}
impl Audited {
    fn remember(&mut self, hash: String) {
        if self.verified.len() >= 8192 {
            self.verified.clear();
        }
        self.verified.insert(hash);
    }
    async fn segment(&mut self, driver: &Driver, seg: &RecoverySegment) -> Result<()> {
        let hash = digest(&("segment", seg))?;
        if !self.verified.contains(&hash) {
            driver
                .read_recovery_segment(seg)
                .await
                .map_err(|e| format!("{} {}: {e}", seg.group, seg.object))?;
            self.remember(hash);
        }
        Ok(())
    }
    async fn certified(&mut self, a: &Archive, r: &Record) -> Result<()> {
        self.record(a, r).await?;
        if r.component_versions.is_none() || !r.native_receipts_checked || r.receipt_forms.is_none()
        {
            validate(a, r).await?;
        }
        Ok(())
    }
    async fn record(&mut self, a: &Archive, r: &Record) -> Result<()> {
        self.components(a, &r.groups).await?;
        self.witness(a, r).await
    }
    async fn components(
        &mut self,
        a: &Archive,
        groups: &BTreeMap<String, Component>,
    ) -> Result<()> {
        for c in groups.values() {
            let driver = a.driver(&c.target.group)?;
            let hash = digest(&("base", &c.base))?;
            if !self.verified.contains(&hash) {
                let scratch = a.scratch()?;
                driver
                    .restore_recovery_group(
                        &scratch.path().join("group.redb"),
                        &c.base,
                        &[],
                        c.base.probe.index,
                    )
                    .await
                    .map_err(|e| format!("{}: {e}", c.target.group))?;
                self.remember(hash);
            }
            capture::chain(&c.target, c.base.probe.index, c.target.index, &c.segments)?;
            for seg in &c.segments {
                self.segment(&driver, seg).await?;
            }
        }
        Ok(())
    }
    async fn witness(&mut self, a: &Archive, r: &Record) -> Result<()> {
        for (g, c) in &r.groups {
            let w = r
                .witness
                .get(g)
                .ok_or_else(|| format!("{g}: missing progress witness"))?;
            if w.low > c.target.index || c.target.index > w.high {
                return Err(format!("{g}: invalid witness bounds"));
            }
            let mut at = w.low;
            let driver = a.driver(&c.target.group)?;
            for seg in &w.proof {
                if seg.first > at.saturating_add(1)
                    || seg.last <= at
                    || seg.group != c.target.group
                    || seg.incarnation != c.target.incarnation
                {
                    return Err(format!("{g}: broken proof after {at}"));
                }
                self.segment(&driver, seg).await?;
                at = seg.last;
            }
            if at != w.high {
                return Err(format!(
                    "{g}: incomplete proof, ends at {at} instead of {}",
                    w.high
                ));
            }
        }
        Ok(())
    }
}
pub(super) async fn verify_components(
    a: &Archive,
    groups: &BTreeMap<String, Component>,
) -> Result<()> {
    Audited::default().components(a, groups).await
}

pub(super) async fn verify_witness(a: &Archive, r: &Record) -> Result<()> {
    Audited::default().witness(a, r).await
}

fn utc_ms(s: &str) -> Result<u64> {
    let t = chrono::DateTime::parse_from_rfc3339(s)
        .map_err(|_| "use an RFC 3339 timestamp with Z or an explicit UTC offset")?;
    if t.timestamp_subsec_nanos() >= 1_000_000_000
        || !t.timestamp_subsec_nanos().is_multiple_of(1_000_000)
    {
        return Err("unsupported leap second or sub-millisecond precision".into());
    }
    t.timestamp_millis()
        .try_into()
        .map_err(|_| "time precedes the Unix epoch".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn a_legacy_component_certificate_cannot_skip_receipt_validation() {
        use clap::Parser;
        let temp = tempfile::tempdir().unwrap();
        let kek = temp.path().join("kek");
        std::fs::write(&kek, [7; 32]).unwrap();
        let cli = crate::Cli::try_parse_from([
            "cargo-flower",
            "recovery",
            "--backup-dir",
            temp.path().to_str().unwrap(),
            "--kek-file",
            kek.to_str().unwrap(),
            "--keystore",
            temp.path().join("keys").to_str().unwrap(),
            "--generation",
            "11111111111111111111111111111111",
            "status",
        ])
        .unwrap();
        let crate::Command::Recovery(args) = cli.command else {
            unreachable!()
        };
        let archive = Archive::open(&args).unwrap();
        // The previous certificate checked coordinator rows only. A missing
        // root exposes a skipped cross-protocol receipt drill.
        let record: Record = serde_json::from_value(serde_json::json!({
            "version": 1, "slot": 0, "generation": args.generation,
            "observed_from_ms": 1, "observed_to_ms": 2, "groups": {}, "witness": {},
            "component_versions": "previously-verified-components",
            "native_receipts_checked": true,
        }))
        .unwrap();
        assert_eq!(
            Audited::default()
                .certified(&archive, &record)
                .await
                .unwrap_err(),
            "missing root"
        );
    }

    fn observation(slot: u64, from: u64, to: u64, cut: &str) -> IndexEntry {
        IndexEntry {
            slot,
            token: format!("token-{slot}"),
            point: None,
            observed_from_ms: from,
            observed_to_ms: to,
            stable_utc: None,
            clock_error_ms: Some(0),
            cut: cut.to_owned(),
        }
    }

    fn at(ms: u64) -> Target {
        Target {
            point: None,
            token: None,
            latest: false,
            at_ms: Some(ms),
            at_utc: None,
            before: None,
            through: None,
        }
    }

    #[test]
    fn unchanged_prefix_bounds_a_quiet_interval_only_across_consecutive_slots() {
        let mut history = [observation(1, 10, 12, "one"), observation(2, 20, 25, "one")];
        assert_eq!(select(&history, &at(15)).unwrap().slot, 2);
        history[1].slot = 3;
        assert!(select(&history, &at(15)).is_err());
    }

    #[test]
    fn uncertain_equal_and_regressing_observations_require_an_exact_token() {
        let mut history = [observation(1, 10, 20, "one"), observation(2, 20, 25, "two")];
        history[0].stable_utc = Some((11, 20));
        assert_eq!(select(&history, &at(15)).unwrap().slot, 1);
        assert!(select(&history, &at(20)).is_err());
        history[1].observed_from_ms = 9;
        history[1].observed_to_ms = 10;
        assert!(select(&history, &at(15)).is_err());
    }

    #[test]
    fn recovery_age_alarm_accounts_for_uncertainty_and_clock_rollback() {
        assert_eq!(coverage_age(100, 110, 0, 130).unwrap(), 30);
        assert_eq!(coverage_age(100, 110, 5, 130).unwrap(), 35);
        assert_eq!(coverage_age(100, 110, 5, 105).unwrap(), 10);
        assert!(coverage_age(100, 110, 5, 104).is_err());
        assert!(coverage_age(110, 100, 0, 130).is_err());
        assert!(coverage_age(100, 110, 0, 99).is_err());
    }

    #[test]
    fn exact_civil_time() {
        assert_eq!(
            utc_ms("2026-10-25T02:30:00+02:00").unwrap() + 3_600_000,
            utc_ms("2026-10-25T02:30:00+01:00").unwrap()
        );
        assert_eq!(utc_ms("1970-01-01T00:00:00.001Z").unwrap(), 1);
        assert!(utc_ms("2026-10-25T02:30:00").is_err());
        assert!(utc_ms("2026-10-25T02:30:00.000001Z").is_err());
    }
}
