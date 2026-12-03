# Numbered watch fan-out

From the repository root, build the release CLI and run six trials. The driver
provisions a fresh Raft node and deploys the parcel guest for every trial.

```sh
cargo build --locked --release -p cargo-flower
FLOWER_BENCH_OUT=crates/flower-bench/pagination/results/fanout.json \
  node crates/flower-bench/pagination/fanout.mjs
```

Every trial starts with the same 800 records. Every transaction edits exactly
32 labels, one in each 25-row page. Four warm-up commits precede 30 measured
commits. A single browser-compatible HTTP connection per screen drains all of
its frames before the next write. Watch refreshes come from Flower's admin
metrics. CPU is process CPU consumed over 30 commits, measured with `ps` at
10 ms resolution on Darwin arm64. RSS includes the node's storage, Wasm
runtime and networking. Admission charges each subscriber for its maximum
window and queue sizes.

| Screens | Distinct pages | Refreshes | Delivered frames | CPU ms | Ending RSS KiB | Reserved bytes |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0 | 0 | 0 | 90 | 133472 | 0 |
| 1 | 1 | 30 | 30 | 120 | 133408 | 1311303 |
| 8 | 1 | 30 | 240 | 110 | 133984 | 10490424 |
| 32 | 1 | 30 | 960 | 140 | 135024 | 41961696 |
| 8 | 8 | 240 | 240 | 220 | 134768 | 10490424 |
| 32 | 32 | 960 | 960 | 520 | 138224 | 41961696 |

The 32 equivalent screens shared one re-evaluation per write. Distinct pages
evaluated once each. The 52nd simultaneous registration received HTTP 503 at
66,876,453 reserved bytes with the default 64 MiB limit. Process CPU and RSS
vary with scheduling, allocator reuse, compaction and other activity on the
measurement host. Each condition has one independent node run. Exact evaluation,
delivery and reservation counts are deterministic for this input. Detailed
timings, wire bytes, opening times and RSS samples are in [the raw
results](results/fanout.json).
