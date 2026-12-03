# Live-watch deltas in Chrome

Two cleanly installed package archives watched the same authenticated Wasm guest on release Flower nodes. The query constructed all 1,024 parcel records on every evaluation. One mutation toggled a flag on the middle row, reversed the array, or toggled all flags. Every case ran with one snapshot-only subscription, one subscription requesting deltas, and both together using identical credentials. The base SDK always requested snapshots, even when passed the new option. Independent correctness tests compare delivered values with full queries under the watcher's credentials, revoke access, break and reopen the connection, and reload a complete patched view from IndexedDB.

Each arrow compares the base archive and node with the candidate archive and node. These rows use a single subscriber passing `deltas: true`.

| Changed result | Mean SSE bytes/update | Mutation to callback p50, ms | Mutation to callback p95, ms | Receiver CPU, ms/frame | Sampled JS allocation, B/frame |
| --- | ---: | ---: | ---: | ---: | ---: |
| sparse | 92,194.5 → 118.5 | 14.4 → 12.1 | 37.8 → 22.9 | 0.824 → 0.222 | 540,696 → 163,843 |
| reorder | 92,197.0 → 92,197.0 | 12.7 → 12.1 | 47.8 → 14.4 | 0.826 → 1.008 | 538,179 → 675,585 |
| dense | 91,685.0 → 91,685.0 | 10.9 → 12.3 | 31.9 → 16.4 | 0.817 → 1.033 | 552,952 → 728,601 |

A sparse update saved 99.87% of the SSE bytes. With mixed subscribers, the release proxy observed 20 patches averaging 118.5 bytes on the opting-in connection and 20 snapshots averaging 92,194.5 bytes on its peer. The server metric counted 20 query reevaluations for those 20 commits. Reordered and dense results used complete snapshots on both connections.

Each identified update on the opting-in connection invoked `structuredClone` once for the observer's complete snapshot. The snapshot-only path invoked it zero times. For one sparse subscriber, peak sampled JS heap was 2.53 → 2.77 MiB. Live steady heap after forced GC was 1.08 → 1.20 MiB. Dense and reordered frames pay for ordinary snapshot decoding and a full observer copy. The commit-to-callback measurement includes the database mutation and query, both proxy legs and the browser event loop. Its tail depends on host scheduling.

## Method

The machine used an Apple M4 with 16 GiB, macOS 27.0.1, headless desktop Chrome 158.0.8127.89, Rust 1.99.1, Node 26.8.1 and npm 11.19.0. The comparison used the combined base `ad6be8291902389c5b12280db5a8c76c18bd589e` and the candidate on the same host, release profile, local HTTP proxy and guest Wasm (SHA-256 `7fd84727d2bdeafd2e14baf9d009526d39fa091972582558ce7391c5fd89031f`). Each configuration used a fresh page, four warm-up commits and 20 sequential measured commits, alternating the changed and original result. Initial snapshots are excluded from update bytes and timings. Loopback was unthrottled.

* The proxy counted complete UTF-8 SSE blocks including event, data and blank delimiter. Heartbeats, HTTP headers and chunking are outside these numbers. The browser timestamped first and last observed chunks and entry into the application callback. The chunk span includes browser scheduling. Network effects under WAN latency or bandwidth limits were not measured.
* Renderer CPU comes from Chrome DevTools Protocol `Performance.getMetrics` with `timeDomain: threadTicks`. A separate pass replayed the captured unmodified SSE frames through the installed SDK, starting from the actual initial snapshot. UTF-8 setup and bootstrap happened before sampling. The measurement covers byte parsing, JSON decoding, patch application or snapshot replacement, cloning and callback dispatch. Twenty-four update frames (including the four warm-up shapes) were replayed on each pass.
* V8 allocation sampling ran during a second replay with a 4,096-byte sampling interval and both major/minor collected objects included. The sampled byte totals per frame are statistical estimates. Clone counts were observed during live commits. In the mixed case the total clone count per commit is common to both rows. Live measurements retained each subscription’s latest value. The correctness test also retained older application snapshots. Heap values cover the whole browsing context and SDK. Peak is the largest of 20 post-commit samples, and steady is sampled with subscriptions active after an explicit GC.
* Each WebAssembly query executed over the full authorized view. `/v1/metrics` supplied the change in `queries.watch_evaluations` per configuration. The server benchmark measures rendering and diffing separately. The JSON file records all configurations, including p95 callback latency, chunk spans, heap samples, allocations and both archive hashes. [Measurement data](./live-deltas-results.json)

## Reproduction

Run from the feature checkout on a machine with Chrome and the Rust wasm32 target. The feature checkout supplies the same guest and benchmark driver to both runs. Set `CHROME_BIN` to the installed executable as appropriate for the host.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
export CHROME_BIN='/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
rustup target add wasm32-unknown-unknown --toolchain "$RUSTUP_TOOLCHAIN"
scratch=$(mktemp -d)
export CARGO_TARGET_DIR="$scratch/target"
git worktree add --detach "$scratch/base" ad6be8291902389c5b12280db5a8c76c18bd589e
(cd "$scratch/base" && cargo build --locked --release -p cargo-flower)
cp "$CARGO_TARGET_DIR/release/cargo-flower" "$scratch/base-cli"
(cd "$scratch/base/sdk/typescript" && npm ci && npm pack --silent --pack-destination "$scratch")
(cd sdk/typescript && npm ci)
cargo build --locked --release -p cargo-flower
cp "$CARGO_TARGET_DIR/release/cargo-flower" "$scratch/candidate-cli"
export FLOWER_BENCH_FILE=integration/live-delta-benchmark.mjs
FLOWER_TEST_CLI="$scratch/base-cli" FLOWER_TEST_ARCHIVE="$scratch/flower-local-browser-0.4.1.tgz" \
  FLOWER_BENCH_OUTPUT="$scratch/base.json" bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_BENCH_OUTPUT="$scratch/candidate.json" \
  bash sdk/typescript/integration/run.sh --watch-deltas
unset FLOWER_BENCH_FILE
FLOWER_TEST_CLI="$scratch/candidate-cli" bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/base-cli" bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" npm --prefix sdk/typescript run test:integration
```
