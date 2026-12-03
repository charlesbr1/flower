//! Historical A/B driver. Copy this test and entity_bench/ to the base checkout.
extern crate alloc;
#[path = "../../flower-server/tests/write_bench/allocations.rs"]
mod allocations;
#[path = "entity_bench/meter.rs"]
mod meter;
#[path = "entity_bench/workload.rs"]
mod workload;

#[test]
#[ignore = "release A/B measurement using Flower's prepared patch path"]
fn edit_cost() {
    use workload::*;
    matrix(&APP, &[ORDINARY, GLOBAL]);
    matrix(&MANUAL_APP, &[MANUAL_MODE]);
    for hot in [false, true] {
        parallel(&APP, &GLOBAL, hot);
        parallel(&MANUAL_APP, &MANUAL_MODE, hot);
    }
    replay(&APP, &ORDINARY);
    bulk_measure();
    unprotected();
}

#[test]
#[ignore = "allocation diagnostics on the release workload"]
fn allocation_cost() {
    use workload::*;
    full_allocation_cost(&APP, &[ORDINARY, GLOBAL]);
    full_allocation_cost(&MANUAL_APP, &[MANUAL_MODE]);
}

#[test]
#[ignore = "warm steady-state point reads"]
fn warm_point_read_cost() {
    workload::hot_reads();
}
