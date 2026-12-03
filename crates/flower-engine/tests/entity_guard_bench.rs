//! Candidate-only extension of the shared historical fixture.
extern crate alloc;
#[path = "../../flower-server/tests/write_bench/allocations.rs"]
mod allocations;
#[path = "entity_bench/meter.rs"]
mod meter;
#[allow(dead_code)]
#[path = "entity_bench/workload.rs"]
mod workload;

use flower_engine::{engine::MutationOptions, retention::request_fingerprint_with_entity};
use flower_sdk::{Versioned, prelude::*};
use workload::{Mode, Parcel, Parcels};

#[query]
pub fn edit(ctx: &mut QueryCtx<'_, '_>, id: u32) -> Result<Option<Versioned<Parcel>>> {
    Parcels::get_versioned(ctx, &id)
}

#[mutation]
pub fn checked(ctx: &mut MutationCtx<'_, '_>, id: u32, note: String) -> Result<()> {
    Parcels::require_version(ctx, &id)?;
    workload::save(ctx, id, note)
}

static APP: App = App::new(&[&workload::COMMON, &EDIT, &CHECKED]);
const GUARDED: Mode = Mode {
    name: "entity",
    read: "edit",
    save: "checked",
    prepare: |id, note, row, _| {
        let version = Versioned::<Parcel>::decode(row).unwrap().version;
        (
            CheckedArgs { id, note }.encode().unwrap(),
            MutationOptions {
                expected_entity_version: Some(version),
                ..Default::default()
            },
        )
    },
    fingerprint: |name, args, opts| {
        request_fingerprint_with_entity(
            "edit",
            name,
            args,
            opts.expected_revision,
            opts.expected_entity_version.as_ref(),
        )
        .unwrap()
    },
};

#[test]
#[ignore = "release measurement of conditional save"]
fn guarded_edit_cost() {
    workload::matrix(&APP, &[GUARDED]);
    for hot in [false, true] {
        workload::parallel(&APP, &GUARDED, hot);
    }
    workload::replay(&APP, &GUARDED);
}

#[test]
#[ignore = "allocation diagnostics on the conditional save"]
fn allocation_cost() {
    workload::full_allocation_cost(&APP, &[GUARDED]);
}
