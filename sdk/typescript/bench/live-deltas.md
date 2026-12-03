# Live-watch deltas in Chrome

A packed SDK watched an authorized Wasm query that constructed all 1,024 parcel records on each evaluation. The mutation changed a middle-row flag, reversed the array, or changed every flag. Each workload used one snapshot-only subscription, one subscription opting into deltas, and both together using identical credentials. The pinned SDK sent `deltas: false` for every connection. The current SDK sent `exact_deltas: true` only on the opted-in connections.

The table compares the pinned archive and node with the current archive and node. It shows one subscriber passing `deltas: true`. Each number is the median of three fresh-page trials in one browser process against one running node per build. Each trial measured 20 sequential mutations after four warmups. The p50 and p95 columns summarize each trial's callback latencies before taking the median across trials.

| Result change | Mean SSE bytes/update | Mutation call to callback p50, ms | Mutation call to callback p95, ms | Receiver CPU, ms/frame | Sampled JS allocation, B/frame |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sparse | 92,196.5 → 121.5 | 10.7 → 9.1 | 13.4 → 13.0 | 0.827 → 0.227 | 544,883 → 164,060 |
| Reorder | 92,197.0 → 92,197.0 | 10.7 → 10.4 | 14.9 → 13.7 | 0.819 → 1.015 | 540,072 → 701,016 |
| Dense | 91,685.0 → 91,685.0 | 9.9 → 10.8 | 11.2 → 13.4 | 0.825 → 1.021 | 538,913 → 690,601 |

A sparse update saved 99.87% of the SSE bytes. With mixed subscribers, each trial delivered 20 patches averaging 121.5 bytes to the opting-in connection and 20 snapshots averaging 92,196.5 bytes to its peer. The server counted 20 watch reevaluations for those 20 mutations. Reordered and dense results used complete snapshots throughout.

Each identified update called `structuredClone` once for the mutable callback result on the opting-in connection. A snapshot-only subscriber made zero such copies. For one sparse subscriber, peak sampled JS heap was 2.56 → 2.79 MiB. Steady heap with live subscriptions after forced GC was 1.09 → 1.21 MiB. Full snapshots on an opted-in connection pay for decoding and the complete copy. For sparse updates the three trial p50s ranged from 9.8–18.3 ms on the base and 8.9–10.9 ms on the candidate. End-to-end timing includes both network legs of the loopback proxy, the database write, query reevaluation, serialization and browser scheduling.

## Method

The machine used an Apple M4 with 16 GiB, macOS 27.0.1, headless Chrome 158.0.8127.89, Rust 1.99.1, Node 26.8.1 and npm 11.19.0. Both builds ran on the same host, with the same release profile and unthrottled local HTTP proxy. The base was `ad6be8291902389c5b12280db5a8c76c18bd589e`. Both nodes deployed the guest Wasm with SHA-256 `96afe83d9b75a01169a0914d39b77faf9ccccd12dab3d4f2108ba80f0875e534`. The benchmark opened a fresh page for each case and reversed case order in the second trial. It checked the negotiated request fields, update count, wire frame kinds, row order and changed flags.

- The proxy counted complete UTF-8 SSE blocks including the event, data and blank delimiter. Heartbeats, HTTP headers and transport chunking are excluded. The browser timestamped the first and last observed chunks and entry into the application callback. For one sparse subscriber, the p50 interval between first and last observed chunks was 0.1 → 0.0 ms. The interval from the final chunk to callback was 0.7 → 0.3 ms. A single-chunk frame has zero observed span. These times include browser scheduling on the local network. Decimal envelope counter widths and the alternate boolean spellings affect the mean frame sizes.
- Receiver CPU uses Chrome DevTools Protocol `Performance.getMetrics` with `timeDomain: threadTicks`. A separate pass replayed all 24 captured update frames through the installed SDK, starting from the actual initial snapshot. Encoding and bootstrap happened before sampling. The measurement covers byte parsing, JSON decoding, patch application or snapshot replacement, cloning, callback dispatch and the replay loop.
- A second replay sampled V8 allocations at 4,096-byte intervals including objects collected by minor and major GC. Byte totals per frame are statistical estimates. Live clone counts cover both subscriptions together in mixed fan-out. Peak heap is the largest of 20 post-mutation samples. Steady heap is sampled after a GC with subscriptions active. Separate conformance tests retain earlier callback results, including objects mutated by application code.
- The server stage study times the actual Wasm query, canonical JSON rendering and bounded diff on the evaluation worker. Each opted-in connection on the current node began with a full snapshot. In the compatibility gate the same opt-in offered to the pinned node received only full snapshots, including a change to signed zero and `1.9999999999999998`. [Server measurements](../../../crates/flower-bench/watch/README.md)
- The raw JSON contains every trial, the SHA-256 of both installed archives, node binaries and guest Wasm, as well as requested and effective modes. [Browser measurement data](./live-deltas-results.json)

## Reproduction

Run from the feature checkout on a machine with Chrome and the Rust wasm32 target. The feature checkout supplies the guest and benchmark driver to both runs. Set `CHROME_BIN` to the installed executable for the host.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
export CHROME_BIN='/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
rustup target add wasm32-unknown-unknown --toolchain "$RUSTUP_TOOLCHAIN"
scratch=$(mktemp -d)
export CARGO_TARGET_DIR="$scratch/target"
git worktree add --detach "$scratch/base" ad6be8291902389c5b12280db5a8c76c18bd589e
mkdir "$scratch/base-package" "$scratch/candidate-package"
(cd "$scratch/base" && cargo build --locked --release -p cargo-flower)
cp "$CARGO_TARGET_DIR/release/cargo-flower" "$scratch/base-cli"
(cd "$scratch/base/sdk/typescript" && npm ci && npm pack --silent --pack-destination "$scratch/base-package")
cargo build --locked --release -p cargo-flower
cp "$CARGO_TARGET_DIR/release/cargo-flower" "$scratch/candidate-cli"
(cd sdk/typescript && npm ci && npm pack --silent --pack-destination "$scratch/candidate-package")
base_pkg="$scratch/base-package/flower-local-browser-0.4.1.tgz"
candidate_pkg="$scratch/candidate-package/flower-local-browser-0.4.1.tgz"

export FLOWER_BENCH_FILE=integration/live-delta-benchmark.mjs
FLOWER_TEST_CLI="$scratch/base-cli" FLOWER_TEST_ARCHIVE="$base_pkg" \
  FLOWER_TEST_LEGACY_SDK=1 FLOWER_TEST_LEGACY_SERVER=1 \
  FLOWER_BENCH_OUTPUT="$scratch/base.json" bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" \
  FLOWER_BENCH_OUTPUT="$scratch/candidate.json" bash sdk/typescript/integration/run.sh --watch-deltas
unset FLOWER_BENCH_FILE
node sdk/typescript/bench/compare-live.mjs "$scratch/base.json" "$scratch/candidate.json" "$scratch/combined.json"

FLOWER_TEST_CLI="$scratch/base-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" FLOWER_TEST_LEGACY_SERVER=1 \
  bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$base_pkg" FLOWER_TEST_LEGACY_SDK=1 \
  bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" \
  bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" \
  npm --prefix sdk/typescript run test:integration
```
