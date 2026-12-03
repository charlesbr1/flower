# SQL pagination measurements

All published cells ran on an Apple M4 with 16 GiB RAM, macOS arm64, Rust
1.99.1 and Node 26.8.1. The end-to-end trials use the release CLI, an
independent redb directory per member, a deployed Wasm module and loopback HTTP.
The browser version and sample counts are in the raw results. This machine
also ran builds and tests. The distributions include scheduler, fsync, Wasm,
JSON and runtime costs. The storage microbenchmark separately times index
work and record materialization.

## Depth and order

With 20,000 parcels in one route, the last 25 rows took **6.41 µs** for exact
count and rank selection at depth 19,975, plus **11.32 µs** for the records.
The count-and-OFFSET control took **458.98 µs** before producing those records.
The selector read nine counted nodes (2,562 bytes). Fixed-width controls in
that storage test have the same ordering as SQL. The deployed correctness
tests separately exercise nonuniform strings and independent directions.
[Storage experiment, amplification and commands](storage.md)

The HTTP depth trial opens page 80 of 80 in a new call. It examines 25 row
candidates out of 2,000, the same count as page one. The control fetches the
full ordinary SQL response and slices it at the client. A warm cached control
can be fast in wall time while sending all 2,000 rows. Bytes for useful output
and total JSON are both recorded. Wire diagnostics require the test operator
credential. [Depths 1, 40 and 80](results/depth.json)

## Writes and bounded queries without page requests

`measure.mjs` ran three crossover trials in the orders base/unranked/ranked,
ranked/base/unranked and unranked/ranked/base. All three use the same parcel
IDs, priorities, changes, process topology and page-independent queries. Base
and unranked use byte-identical unranked Wasm. Each trial measures 30
iterations per cell for 201 and 2,000 rows. Times below are medians of the
three trial medians in milliseconds for 2,000 parcels. Raw files also include
p95, p99, writer throughput, CPU time, RSS, payload and allocated file bytes.

| Workload | PR 17 baseline | Feature, ordinary index | Feature, ranked index |
| --- | ---: | ---: | ---: |
| Projected field edit, one writer | 7.56 | 8.04 | 7.97 |
| Priority move, one writer | 7.99 | 7.87 | 8.14 |
| Priority moves, four writers | 13.61 | 11.66 | 12.84 |
| Cached ordinary query | 3.11 | 3.51 | 3.61 |
| Ordinary query after changing a field | 15.35 | 15.26 | 15.98 |

The three baseline hot-read medians span 3.01–3.71 ms. The unranked feature
medians span 3.30–3.70 ms. A marked ranked fixture used 7,360,512 allocated
bytes after seeding, versus 4,210,688 for the ordinary index. These are whole
member files. The [storage measurements](storage.md) isolate logical index
bytes. [Baseline trials](results/base.json) · [Unranked trials](results/unranked.json) ·
[Ranked trials](results/ranked.json)

A 4-second `sample` of the release node running four ordinary SQL calls per
mutation found SQL evaluation frames in both controls and zero counted-index
frames in either. The positive control uses numbered reads. These samples
identify executed code paths. They cannot establish zero overhead below the
observed variance. [Baseline profile](results/profile-base.json) ·
[Unranked profile](results/profile-unranked.json) · [Positive control](results/profile-ranked.json)

## Connected screens and exports

The real-node benchmark timestamps the state machine's commit notice after
apply and before broadcasting it. The example records entry to the SDK
observer and a browser animation-frame callback after replacing the table.
The same-host wall clocks are aligned via `performance.timeOrigin`. The time
origin is **local application of the committed write**. It excludes time before
local apply, including client submission and consensus. End-to-end writer
latency, bytes of SSE including patches and CPU time have separate columns.
[Browser and export samples](results/live.json)

Chrome 158 recorded all 270 expected changed-label Element Timing entries.
The columns give commit-to-observer, commit-to-text-paint and commit-to-compositor
presentation, each in milliseconds (p50 / p95 / p99). Each mutation changes
the first visible label of every distinct page in the cell.

| Screens | SDK observer | Text paint | Compositor presentation |
| --- | --- | --- | --- |
| 1 | 1.61 / 2.20 / 2.72 | 7.22 / 8.55 / 8.59 | 9.61 / 13.39 / 13.60 |
| 4 identical | 2.47 / 3.34 / 3.72 | 5.96 / 19.05 / 19.79 | 10.15 / 22.69 / 23.77 |
| 4 distinct | 2.32 / 4.37 / 6.59 | 6.82 / 17.31 / 19.90 | 11.01 / 20.86 / 24.51 |

With 32 identical screens, 30 mutations caused 30 shared evaluations and 960
delivered frames. With distinct page numbers they caused 960 evaluations and
960 frames. The corresponding process CPU totals were 140 ms and 520 ms.
A single watch reserved 1,311,303 bytes in this fixture. The 52nd subscription
hit the 64 MiB reservation ceiling. Reservation is an admission accounting
measure; RSS is sampled separately. Foreign writes produced zero application
frames in the browser benchmark. [Fan-out setup and reservation accounting](fanout.md) ·
[HTTP/2 flow control and selective authorization](slow-watch.md)

The export workload streams 2,000 rows in pages of 100 into a provisional
counting sink. It records whole client-process RSS, serialized JSON row bytes
discarded across attempts and wall time through publication or abandonment.
Five stable runs completed in five attempts. Five runs that changed the first
attempt completed in ten attempts. Five continuously changing runs exhausted
all fifteen attempts. Median time to successful publication was 65.33 ms
under stable writes and 182.93 ms after one conflicting attempt. Median
time to abandonment was 347.37 ms under continuous conflicts. A 5 ms delay at each append exercises backpressure.
The file-backed native example has separate crash-recovery tests. The counting
sink measures transport and algorithm work independently of destination fsync.

## Reproduce

From the repository root, build the release node and the unranked control.
Use Node 24 or later. Set `CHROME_BIN` to an installed Chrome executable or
install Playwright's matching Chromium. Set the Rust toolchain as in CI.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
cargo build --locked --release -p cargo-flower
npm ci --prefix sdk/typescript
npm run build --prefix sdk/typescript
target/release/cargo-flower build --locked -p pagination-parcels --no-default-features --out-dir target/control-guest
target/release/cargo-flower build --locked -p pagination-parcels --out-dir target/ranked-guest
export FLOWER_TEST_WASM="$PWD/target/ranked-guest/pagination-parcels.wasm"
node crates/flower-bench/pagination/depth.mjs
node crates/flower-bench/pagination/live.mjs
node crates/flower-bench/pagination/fanout.mjs
node crates/flower-bench/pagination/slow-watch.mjs
node crates/flower-bench/pagination/measure.mjs ranked
export FLOWER_TEST_WASM="$PWD/target/control-guest/pagination-parcels.wasm"
node crates/flower-bench/pagination/measure.mjs unranked
node crates/flower-bench/pagination/profile.mjs unranked
```

For the baseline, build `cargo-flower` with `cargo build --locked --release
-p cargo-flower` in a separate clean checkout at
`978a5045a5da6bf218e42e1293faeace8bbc689b`. Set `FLOWER_TEST_CLI` to its
absolute binary path, retain the control guest and run `measure.mjs base`
and `profile.mjs base`. The scripts accept `FLOWER_BENCH_OUT` for JSON output.
`measure.mjs` accepts `FLOWER_BENCH_SIZES` and `FLOWER_BENCH_REPEATS`.
The storage benchmark source includes its seed and controlled candidate layout.
