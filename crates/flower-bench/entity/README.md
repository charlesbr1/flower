# Entity write preconditions — release measurements

The controls use upstream issue 20's compatible base, `978a5045a5da6bf218e42e1293faeace8bbc689b`, and the engine shipped with this report. Each row in [engine.jsonl](engine.jsonl) identifies its executable by SHA-256. [browser.jsonl](browser.jsonl) contains the separate client measurements.

## Workloads and interpretation

- One Apple M4 with 10 logical CPUs and 16 GiB RAM, macOS 27.0.1, aarch64, APFS, Rust 1.99.1 release, Flower redb 4.4.0-flower.1. The native harness creates a fresh disk file for every case, sets the redb cache to 32 MiB, disables the query-result cache, and uses immediate durability. Backend counters forward real positional I/O and syncs. They count bytes submitted to the file, before filesystem write amplification. The point-read and guard workloads fit in the warm redb cache.
- Both trees compile the same unconditional, SQL, database-revision and manual drivers. Native handlers and the real patch encoder, decoder and authoritative apply run in-process. Patch B measures the actual state-machine payload of a proposal. Replication fan-out, HTTP, Raft framing, batching, retries and TLS have deployment-specific costs outside this measurement. A retained replay reads the decision using its original scoped identity and proposes zero bytes.
- The manual comparator exports only a read, a seeder and a guarded editor. Every insertion and replacement allocates a checked serial from one durable sequence, in the same mutation as the row. This prevents a recreated key from regaining an old serial within a history. It measures the extra row write in a working application-level comparison. It has no portable opaque history-bound token contract. For the built-in comparator each collection is versioned after database activation. A plain read or no-row mutation measures unguarded traffic. An ordinary write to that same database measures the cost paid by an existing writer.
- The common edit matrix preserves each open form's value and token, reads all forms in the wave, then submits them in order. The tables report operation service time (read plus save), with authorization, preparation, all commit work and fsync. The separate eight-thread case releases real readers through a barrier before the competing saves and reports end-to-end client time including waits. The hot-key ordinary case counts accepted unguarded writes and permits overwrites. Eight distinct keys are legal independent edits. Eight protected drafts of the same key yield one success and seven same-key conflicts in each wave.
- The workload cycles through keys with stride 61 and deterministic values. Per case, 96 measured submissions follow seeded/warmed state. The edit service measurements discard eight complete waves. SQL updates 32 indexed rows per commit. The no-row, single-write and SQL control cases start immediately after seeding. Each table reports the median of three per-pass measurements. Each latency triplet contains the median of the per-pass nearest-rank p50, p95 and p99. Useful saves/s divides successfully committed changes by total timed wall time, including conflicts. CPU is process time per attempt. Allocations use a separate invocation of the same operation on the calling thread.
- An independent driver compares a legacy record, the 12-byte envelope, and a second B-tree holding an 8-byte integer under the same encoded record key. Each record's JSON contains half compressible text and half seeded pseudorandom text. Runs use 2,048 rows, 32 warmup writes, 96 durable writes (one row or batches of 32) and 512 point reads with full decompression. Compaction runs after timing. The physical experiment adds the envelope to an already packed buffer. Production compresses directly into the framed buffer. The candidate engine measurements include that implementation.
- In the browser run (Chrome 158.0.8127.89), fresh contexts alternate the base, candidate and guarded candidate. Each context prepares groups of 32 commands and enqueues 128 separate gestures to actual IndexedDB, discarding the first 16 iterations for latency. The queue stays paused. One controlled fetch captures encoded request size and returns success. The row-size diagnostic measures the UTF-8 JSON encoding of the object passed to IndexedDB, including its scope and queue state. Physical LevelDB allocation and network round-trip latency are outside this client measurement. The test asserts one records-store insertion per gesture.

## Reproduce

From the repository root, with the locked Rust dependencies, Node and Chromium installed.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
python3 crates/flower-bench/entity/measure.py --out engine.jsonl
cargo test --release --locked -p flower-engine --test entity_model
```

For the longer short-read control run `cargo test --release -p flower-engine --test entity_edit_bench -- warm_point_read_cost --exact --ignored --nocapture` in both benchmark trees. For the separate full-allocation probe, filter the historical or candidate-only driver by `allocation_cost`.

The Python driver checks out the pinned base into a temporary directory, copies just the shared driver to it, builds both revisions, and alternates the order across passes. Set `CARGO_TARGET_DIR` to a reusable release cache. For the client measurement.

```sh
git worktree add --detach ../flower-entity-bench-base 978a5045a5da6bf218e42e1293faeace8bbc689b
(cd ../flower-entity-bench-base/sdk/typescript && npm ci && npm run build)
(cd sdk/typescript && npm ci && npm run build)
# Set CHROME_BIN to an installed Chromium/Chrome executable when needed.
node sdk/typescript/bench/entity.mjs ../flower-entity-bench-base/sdk/typescript/dist sdk/typescript/dist > browser.jsonl
```

## Results

### Unconditional operations

| Operation | Build | p50/p95/p99 ms | Ops/s | CPU µs/op | redb write B/op | Patch B/op |
| --- | --- | --- | --- | --- | --- | --- |
| Point read | base | 0.01/0.02/0.06 | 114519 | 8.7 | 0 | 0.0 |
| Point read | candidate | 0.02/0.02/0.06 | 62752 | 16.0 | 0 | 0.0 |
| No-row mutation | base | 4.08/9.22/12.52 | 217 | 305.9 | 20800 | 92.4 |
| No-row mutation | candidate | 4.01/9.85/28.11 | 215 | 283.3 | 20800 | 92.4 |
| Ordinary write | base | 4.07/10.10/11.96 | 198 | 440.6 | 37184 | 235.9 |
| Ordinary write | candidate | 2.67/4.83/8.16 | 317 | 356.4 | 41280 | 235.9 |
| SQL update, 32 rows | base | 5.81/15.11/23.52 | 130 | 829.6 | 43243 | 4648.4 |
| SQL update, 32 rows | candidate | 5.04/9.10/12.33 | 181 | 870.6 | 47979 | 4648.4 |

The 96-sample point-read control varied from 7.17 to 16.21 µs at p50 on the base binary alone. Seven additional alternating passes, each with 4,096 warmup and 32,768 measured reads, gave p50/p95/p99 of **8.00/17.04/18.17 µs** on base and **8.08/17.62/19.29 µs** on the candidate. Median process CPU per lookup was 8.65 and 10.24 µs respectively. Concurrent builds, browser tests and power management affected this shared host. For example, base ordinary-write p50 ranged from 4.01 to 4.09 ms, but its p99 ranged from 10.34 to 21.06 ms. The SQL base p50 ranged from 4.05 to 6.12 ms. These ranges limit the interpretation of throughput differences between closely matched controls. [Extended controls](controls.jsonl)

The ordinary write to a 2,048-row active database incurred 4,096 more backend bytes per commit. The SQL patch length stayed identical. Its 32-row workload wrote 1,499 vs 1,351 backend bytes per updated row, a residual increase of **148 B/row** for this population and index. No-row mutations retained the original patch length and file-write volume.

### Read a form and save it

| Keys | Guard | Saved | False conflicts | Same-key conflicts | Useful saves/s | p50/p95/p99 ms | CPU µs/attempt | Patch B/attempt |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| distinct | ordinary | 96/96 | 0 | 0 | 194 | 4.05/10.21/16.78 | 411.0 | 229.9 |
| distinct | global | 12/96 | 84 | 0 | 27 | 4.09/7.54/10.18 | 329.8 | 237.9 |
| distinct | manual | 96/96 | 0 | 0 | 160 | 5.20/11.10/17.89 | 413.6 | 247.9 |
| distinct | entity | 96/96 | 0 | 0 | 288 | 3.55/5.16/10.50 | 384.6 | 272.9 |
| same | ordinary | 96/96 | 0 | 0 | 238 | 3.95/7.16/12.13 | 378.4 | 229.8 |
| same | global | 12/96 | 0 | 84 | 27 | 4.05/10.60/16.87 | 290.7 | 237.8 |
| same | manual | 12/96 | 0 | 84 | 35 | 2.57/7.04/10.06 | 271.5 | 168.1 |
| same | entity | 12/96 | 0 | 84 | 26 | 4.03/7.26/12.50 | 390.6 | 272.7 |

The unrelated-key false-conflict rate was **87.5%** with the global guard and **0%** with either row guard. In the hot-key case all three guards rejected **87.5%** of attempts. For the built-in guard, the successful hot-key saves took 3.82/10.00/10.00 ms at p50/p95/p99. The same-key conflicts took 4.05/6.26/12.50 ms. The latter still include submitting a patch and durably advancing the apply position. The one-key guarded patch added about **43 B/attempt** at this key size. Changing the body from 64 B to 8,192 B retained the same single-key comparison.

### Object size, population and number of open drafts

| Note B | Rows | Clients | Guard | Useful saves/s | p50/p95/p99 ms | CPU µs/attempt | redb write B/attempt | Compacted B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 64 | 64 | 1 | ordinary | 199 | 4.10/9.72/11.50 | 378.7 | 33088 | 69632 |
| 64 | 64 | 1 | entity | 242 | 4.01/6.03/9.39 | 377.5 | 33088 | 69632 |
| 64 | 2048 | 8 | ordinary | 244 | 4.03/5.15/8.14 | 452.1 | 41280 | 516096 |
| 64 | 2048 | 8 | entity | 168 | 4.09/12.07/14.55 | 483.6 | 41280 | 516096 |
| 8192 | 64 | 8 | ordinary | 212 | 4.11/7.35/11.77 | 442.6 | 33088 | 73728 |
| 8192 | 64 | 8 | entity | 252 | 4.02/6.05/7.97 | 359.9 | 33088 | 73728 |

### Eight concurrent native threads

| Keys | Guard | Saved/96 | Useful saves/s | Client p50/p95/p99 ms |
| --- | --- | --- | --- | --- |
| distinct | global | 12 | 27 | 19.85/44.51/58.64 |
| distinct | manual | 96 | 149 | 23.52/61.41/105.82 |
| distinct | entity | 96 | 193 | 22.44/46.95/56.59 |
| same | global | 12 | 29 | 19.76/37.79/48.55 |
| same | manual | 12 | 20 | 23.89/63.10/93.11 |
| same | entity | 12 | 24 | 22.96/49.82/63.72 |

### Allocation and storage counters

| Build | Guard | Read allocations | Prepare allocations | Prepare peak B | Distinct point reads in prepare (all tables) | Records | File writes/attempt | File reads/attempt |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| base | ordinary | 178 | 366 | 6602 | 6 | 1 | 9.0 | 0.0 |
| candidate | ordinary | 178 | 373 | 6754 | 6 | 1 | 9.0 | 0.0 |
| candidate | manual | 178 | 513 | 6935 | 9 | 2 | 9.4 | 0.0 |
| candidate | entity | 222 | 413 | 6831 | 6 | 1 | 9.0 | 0.0 |

All read certificates in the matrix named one exact record and zero collection scans. With 128 detached drafts held concurrently the engine file received zero writes and the query cache gained zero entries. Enabling Flower's separately bounded query cache can retain shared query results. The version protocol assigns no registration or release operation to an open form.

The first candidate performed 380 allocations to prepare an ordinary save. Reusing an opened metadata table and carrying activation state on the patch reduced this to 373, seven more than the base. The dedicated allocation diagnostic also measured complete saves, from admission to authoritative apply. An ordinary success made 1,061 allocations on base and 1,086 on the candidate. On the candidate a guarded success made 1,155 (peak 37,236 B), a guarded conflict made 1,044 (23,269 B), and a guarded replay made 151 (498 B). The corresponding manual success made 1,270 (41,445 B). These counts include the whole Flower invocation, allocator and storage path. [Allocation observations](controls.jsonl)

### Retained command replay

| Guard | p50/p95/p99 µs | CPU µs/replay | File writes/replay | Patch B/replay |
| --- | --- | --- | --- | --- |
| ordinary | 9.25/9.38/25.42 | 9.5 | 0.0 | 0 |
| entity | 6.17/6.88/27.67 | 6.5 | 0.0 | 0 |

Replay used the original scoped identity and validator after the first save had changed the row. The three early prototype runs, before rechecking the server-recorded row target, had a median p50 of 5.54 µs. The final implementation ran that additional authorization and its p50 was 6.17 µs. These fixtures use an unrestricted collection on an authorized method. Applications with a row predicate will also pay for evaluating their predicate. [Prototype observations](prototype-replay.jsonl)

### Physical redb layouts, 2,048 live rows

| Note B | Layout | LZ4 B (first row) | Point read p50/p95/p99 µs | Save p50/p95/p99 ms | CPU µs/save | redb write B/save | Leaf pages | Compacted B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 64 | Legacy | 54 | 1.12/1.67/2.00 | 4.96/8.45/14.37 | 246.8 | 24896 | 47 | 229376 |
| 64 | Envelope | 54 | 1.12/1.67/1.88 | 4.05/7.24/14.17 | 210.4 | 24896 | 53 | 253952 |
| 64 | Separate | 54 | 1.12/2.50/2.96 | 4.03/8.71/12.05 | 223.7 | 33088 | 69 | 323584 |
| 8192 | Legacy | 4657 | 3.88/5.29/6.50 | 4.35/9.23/18.03 | 277.7 | 33088 | 2048 | 17043456 |
| 8192 | Envelope | 4657 | 3.75/4.71/6.54 | 2.63/6.21/8.86 | 254.9 | 33088 | 2048 | 17043456 |
| 8192 | Separate | 4657 | 4.50/5.83/6.79 | 4.38/10.54/11.65 | 326.6 | 41280 | 2070 | 17133568 |

The envelope adds exactly 12 stored bytes per live record. At 2,048 small rows the compacted file grew by 24,576 bytes (**12 B/row**), compared with 94,208 bytes (**46 B/row**) for the separate table. The larger envelope still fit the same large allocation per value at the tested 8 KiB shape. Compacting that database gave **0 incremental file B/row** for the envelope and **44 B/row** for the separate table. The separate table copied each record key and required a second point lookup and update. Median backend bytes per updated row in 32-row batches were 870/879/1,169 for the small records (legacy/envelope/separate), and 9,078/9,078/9,377 for the larger records. These are dataset-specific page costs. Application data close to a redb page boundary can have a larger jump.

The attached format keeps one table and makes row copies in snapshots and placement transfers carry their stamp together. A per-collection side table could avoid tracking completely ineligible collections, but would require coordinated activation for every writer plus explicit copy, deletion and restore coverage. Flower tracks all live collections once their database activates. It retains existing compressed rows until their first logical write. The HMAC key adds 32 secret bytes per activated database plus one metadata entry. Only the live record's last revision is retained.

### Chromium client, 64-byte note

| SDK build | Entity guard | Prepare p50/p95/p99 µs | IndexedDB enqueue p50/p95/p99 µs | Request B | Journal row JSON B |
| --- | --- | --- | --- | --- | --- |
| base | no | 3.12/6.25/6.25 | 300.00/500.00/600.00 | 189 | 753 |
| candidate | no | 3.12/6.25/6.25 | 300.00/400.00/500.00 | 189 | 753 |
| candidate | yes | 3.12/6.25/6.25 | 300.00/400.00/500.00 | 285 | 847 |


The 67-character validator added 96 UTF-8 bytes to the request and about 94 bytes to the serialized journal row. The measured median prepare latency occupied the same browser timing bucket in both builds. A user's network latency and JavaScript garbage collector timing will vary independently. [Browser samples](browser.jsonl)
