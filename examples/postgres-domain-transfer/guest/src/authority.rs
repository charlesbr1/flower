//! There is one monotone handoff. Retrying an accepted business command
//! returns its original receipt even after the delivery write path is closed.
use super::*;

fn next_version(ctx: &mut impl ReadCtx, id: &String) -> Result<i32> {
    Decisions::get(ctx, id)?
        .map_or(0, |row| row.version)
        .checked_add(1)
        .ok_or_else(|| fail("LIMIT", "Delivery version exhausted the v1 range"))
}

fn store_receipt(ctx: &mut MutationCtx<'_, '_>, receipt: &Receipt) -> Result<()> {
    Commands::set(ctx, &receipt.command_id, receipt)?;
    Decisions::set(ctx, &receipt.id, receipt)
}

#[mutation(name = "mark", http, access = delivery)]
pub(super) fn mark(
    ctx: &mut MutationCtx<'_, '_>,
    id: String,
    command_id: String,
) -> Result<Receipt> {
    check_id(&id, 100)?;
    check_id(&command_id, 256)?;
    if let Some(receipt) = Commands::get(ctx, &command_id)? {
        if receipt.id != id {
            return Err(fail(
                "COMMAND_CONFLICT",
                "The command was already used for a different delivery",
            ));
        }
        return Ok(receipt);
    }
    let mut state = State::load(ctx)?;
    if state.authority != "flower" {
        return Err(fail(
            "FENCED",
            "Flower is not accepting new delivery decisions",
        ));
    }
    state.phase(&["current"])?;
    if Plans::get(ctx, &id)?.is_none() {
        return Err(fail(
            "UNKNOWN_DELIVERY",
            "No current route plan for this delivery",
        ));
    }
    let version = next_version(ctx, &id)?;
    let receipt = Receipt {
        id,
        command_id,
        version,
    };
    state.next_decision()?;
    store_receipt(ctx, &receipt)?;
    EVENTS.enqueue(ctx, &receipt, &EnqueueOptions::default())?;
    state.save(ctx)?;
    Ok(receipt)
}

/// Copy the previous writer's ledger after its PG write path has fenced.
/// Replaying a verified prefix is harmless. Within a delivery the operator
/// sends versions in order; one immutable command maps to exactly one result.
#[mutation(name = "import_receipts", http)]
pub(super) fn import_receipts(ctx: &mut MutationCtx<'_, '_>, receipts: Vec<Receipt>) -> Result<()> {
    let mut state = State::load(ctx)?;
    if state.authority != "postgres" {
        return Err(fail(
            "FENCED",
            "Prior-owner receipts may be loaded only before adoption",
        ));
    }
    if receipts.len() > BATCH as usize {
        return Err(fail("LIMIT", "Receipt batch exceeds 64 rows"));
    }
    for receipt in receipts {
        check_id(&receipt.id, 100)?;
        check_id(&receipt.command_id, 256)?;
        if let Some(prior) = Commands::get(ctx, &receipt.command_id)? {
            if prior != receipt {
                return Err(fail(
                    "COMMAND_CONFLICT",
                    "Imported receipt conflicts with the original",
                ));
            }
            continue;
        }
        if receipt.version != next_version(ctx, &receipt.id)? {
            return Err(fail(
                "VERSION_GAP",
                "Load all prior versions of this delivery first",
            ));
        }
        state.next_decision()?;
        store_receipt(ctx, &receipt)?;
    }
    state.save(ctx)
}

fn transition(
    ctx: &mut MutationCtx<'_, '_>,
    generation: String,
    epoch: u32,
    position: Option<String>,
    from: &str,
    to: &str,
) -> Result<()> {
    let mut state = State::load(ctx)?;
    state.check(&generation)?;
    state.phase(&["current"])?;
    if position.is_some_and(|p| p != state.position) {
        return Err(fail(
            "STALE_CHECKPOINT",
            "Planning advanced beyond the requested fence",
        ));
    }
    if state.authority != from || state.epoch != epoch {
        return Err(fail(
            "STALE_AUTHORITY",
            "Read the current authority and epoch before resuming",
        ));
    }
    state.authority = to.into();
    state.epoch += 1;
    state.save(ctx)
}

#[mutation(name = "enable", http)]
pub(super) fn enable(ctx: &mut MutationCtx<'_, '_>, generation: String, epoch: u32) -> Result<()> {
    transition(ctx, generation, epoch, None, "postgres", "flower")
}

#[mutation(name = "fence", http)]
pub(super) fn fence(
    ctx: &mut MutationCtx<'_, '_>,
    generation: String,
    epoch: u32,
    position: String,
) -> Result<()> {
    transition(ctx, generation, epoch, Some(position), "flower", "fenced")
}

#[mutation(name = "retire", http)]
pub(super) fn retire(ctx: &mut MutationCtx<'_, '_>, generation: String, epoch: u32) -> Result<()> {
    transition(ctx, generation, epoch, None, "fenced", "retired")
}

#[derive(Clone, FlowerType)]
pub(super) struct ExportRequest {
    generation: String,
    position: String,
    serial: u32,
    after: Option<String>,
    limit: u32,
}

impl ExportRequest {
    fn validate(&self, ctx: &mut impl ReadCtx) -> Result<()> {
        check_limit(self.limit)?;
        let state = State::load(ctx)?;
        state.check(&self.generation)?;
        state.phase(&["current"])?;
        if state.position != self.position || state.serial != self.serial {
            return Err(fail(
                "BOUNDARY_CHANGED",
                "Restart the export at the new planning and decision boundary",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, FlowerType)]
pub(super) struct DeliveryRow {
    id: String,
    route: Option<String>,
    stops: String,
    command_id: Option<String>,
    version: i32,
}

#[derive(Clone, FlowerType)]
pub(super) struct ExportPage<T> {
    items: Vec<T>,
    next: Option<String>,
}

#[query(name = "rows", http, bare_arg)]
pub(super) fn rows(
    ctx: &mut QueryCtx<'_, '_>,
    request: ExportRequest,
) -> Result<ExportPage<DeliveryRow>> {
    request.validate(ctx)?;
    let page = Plans::page(ctx, request.limit, request.after.as_deref())?;
    let mut items = Vec::with_capacity(page.rows.len());
    for row in page.rows {
        let receipt = Decisions::get(ctx, &row.key)?;
        let version = receipt.as_ref().map_or(0, |r| r.version);
        items.push(DeliveryRow {
            id: row.key,
            route: row.value.route,
            stops: row.value.stops,
            command_id: receipt.map(|r| r.command_id),
            version,
        });
    }
    Ok(ExportPage {
        items,
        next: page.cursor,
    })
}

#[query(name = "receipts", http, bare_arg)]
pub(super) fn receipts(
    ctx: &mut QueryCtx<'_, '_>,
    request: ExportRequest,
) -> Result<ExportPage<Receipt>> {
    request.validate(ctx)?;
    let page = Commands::page(ctx, request.limit, request.after.as_deref())?;
    Ok(ExportPage {
        items: page.rows.into_iter().map(|r| r.value).collect(),
        next: page.cursor,
    })
}
