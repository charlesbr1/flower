# Slow numbered page readers

This release benchmark starts a fresh single-member database per cell and seeds the same 2,000 parcels. Alice can access 200 and Karim can access 1,800. Both queries use the ranked route index. Each screen runs the production TypeScript SDK in Node with a separate HTTP/2 session and a 16 KiB stream receive window. The adapter stops reading selected streams after their first 25-row snapshot. Writers and other readers continue throughout the pause.

Every cell runs 80 commits. Each commit changes one projected 8 KiB label on pages one and two of each courier. The SQL result size, mutation schedule and payload are identical across cells. After the last commit, the benchmark resumes each paused reader. It checks the final revision, authorized total, effective page and final label on every screen. The release node emits the commit timestamp.

| Connected screens | Paused | Shared refresh evaluations | Writes/s | Writer p50 / p95 / p99, ms | Server CPU, ms | Sampled peak server RSS, KiB | All screens current after resume, ms |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| None | 0 | 0 | 120.29 | 7.54 / 9.38 / 25.79 | 130 | 134,768 | — |
| Alice page 1 | 1 | 14 | 126.46 | 7.15 / 9.30 / 20.70 | 140 | 136,608 | 259.50 |
| Karim page 1 | 1 | 14 | 98.32 | 9.10 / 11.70 / 20.95 | 240 | 145,024 | 256.64 |
| Four Alice page 1 | 3 | 80 | 116.49 | 7.88 / 9.80 / 20.89 | 290 | 145,392 | 260.45 |
| Alice and Karim pages 1 and 2 | 2 | 188 | 103.02 | 8.91 / 12.06 / 18.95 | 360 | 147,184 | 257.77 |

Every paused screen processed zero updates during the pause. It subsequently received 14 whole SDK models including one full reconnect snapshot, with about 118 kB of SSE payload in total. Fast screens received 80 models and about 665 kB each, without reconnecting. Identical windows shared refresh work while each connection independently applied its own delivery and flow-control limits.

The page watch channel reserves one of its three slots for terminal delivery. Transport buffers can already contain earlier valid frames when that queue fills. The SDK transport sampled its own Node stream's buffered response bytes and the node's process RSS every eighth commit. The largest observed stream buffer was 74,532 bytes. HTTP framing, kernel buffers and socket memory are outside that measurement. Whole-process RSS includes the database, runtime and allocator. The peak RSS values and throughput represent one local run per cell and include system scheduling noise. This experiment measures the SDK applying data after a network stall. The separate browser benchmark records animation-frame delivery.

Build the CLI in release mode and build the TypeScript SDK, then run from the repository root.

```sh
cargo build --locked --release -p cargo-flower
(cd sdk/typescript && npm ci && npm run build)
FLOWER_BENCH_OUT=crates/flower-bench/pagination/results/slow-watch.json \
  node crates/flower-bench/pagination/slow-watch.mjs
```

[Machine-readable results](results/slow-watch.json)

## Browser paint measurement

The companion browser benchmark waits for the changed first-row label in each displayed window. The example marks the newly rendered label cell with an `elementtiming` identifier containing its database revision. Chromium reports the visible text's paint and compositor presentation timestamps through a `PerformanceObserver`. The harness checks the intersection rectangle, matches the revision and adds the browser's time origin. Callback entry and the first animation frame have separate metrics. A missing or unsupported timing entry increments the difference between expected and observed sample counts. The presentation timestamp is the browser's report from headless rendering on this host. [Element Timing draft](https://w3c.github.io/element-timing/)

Chromium 158 reported paint and presentation for 270 of 270 expected text replacements. One active screen had commit-to-presentation p50/p95/p99 of 9.605/13.391/13.599 ms. Four identical screens measured 10.150/22.686/23.772 ms. Four distinct pages measured 11.009/20.859/24.511 ms. [Browser measurements](results/live.json)
