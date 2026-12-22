# Selective projection measurements

[measure.py](measure.py) starts fresh `cargo-flower serve` processes using the real [cluster harness](../recovery/exercise.py). The [route guest](../../../examples/offline-projections/src/lib.rs) uses a driver index, a credential lookup, a row rule and a field mask. It seeds 100 parcels per mutation. Each timed mutation changes the label of the middle parcel. The baseline uses the same guest without its projection declaration. Both snapshot and patch watches run the complete indexed `route` query.

The measurements below are pinned to earlier integration builds. Current code stores compressed batches when smaller and uses the metadata prefix `b"P\x01"`. Use `--warmup 256` for a full window before timing. The [upstream port](https://github.com/charlesbr1/flower/blob/codex/offline-projection-server/crates/flower-bench/projections/README.md) measures these changes against main after #35.

## One change at a time

The measured server was built from server code at `6f45f4c` (CLI SHA-256 `bef4118098c6c8079e3a30e561c19aa746240524d7353e2fafc186aaec99f952`). Apple M4, 16 GiB, macOS 27.2.1, Rust 1.99.1 release, Python 3.14.3, loopback HTTP/1.1 and one voter unless noted. Three trials per case reverse mode order on the second pass. Each discards four warmups and takes 100 sequential samples. Values are medians of per-trial statistics. Times are milliseconds. Tail pairs are nearest-rank p95 / p99. All figures include normal background tasks on a shared machine.

* Write ends at a successful mutation response. Delivery measures from that acknowledgement to receipt of the complete update, including JSON decoding for the projection cursor. Total starts at mutation submission. These measurements bracket delivery relative to commit without instrumenting the commit path. A watch can already have bytes buffered at acknowledgement.
* CPU and disk per update come from kernel process counters. Disk includes the Raft log, group file and maintenance, with normal deferred group flushes. RSS shows end of run, highest post-update sample and 50 ms after close. A transient peak within one update can escape sampling.
* Bytes count actual response bodies including SSE framing, excluding HTTP headers, HTTP chunking, mutations and requests. Resume opens a fresh TCP connection on every update. Watch work is successful hub evaluations times the route length. Projection work is the sum of `examined` candidates. These counts exclude authorization reads, boundary probes and journal decoding.

| Rows and path | Write | Delivery | Total | CPU | RSS MiB | Disk KiB | Rows | Body B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 original write | 5.06 / 6.33 | – | – | 0.58 | 129.9 / 129.9 / 129.9 | 77.8 | 0 | 0 |
| 100 snapshot | 5.96 / 6.79 | 1.10 / 1.19 | 7.22 / 7.55 | 2.45 | 129.9 / 129.9 / 129.9 | 77.8 | 100 | 4,825 |
| 100 patch | 7.57 / 7.79 | 1.12 / 1.17 | 8.39 / 8.96 | 2.78 | 130.9 / 130.9 / 130.9 | 77.8 | 100 | 120 |
| 100 disabled | 5.38 / 7.86 | – | – | 1.00 | 129.6 / 129.6 / 129.6 | 77.8 | 0 | 0 |
| 100 declared | 7.01 / 7.47 | – | – | 1.76 | 129.7 / 129.7 / 129.7 | 77.8 | 0 | 0 |
| 100 live | 7.16 / 10.05 | 0.18 / 0.22 | 7.32 / 10.14 | 1.81 | 130.3 / 130.3 / 130.3 | 77.8 | 1 | 368 |
| 100 resume | 5.68 / 5.92 | 0.93 / 0.97 | 6.63 / 6.70 | 1.59 | 130.2 / 130.2 / 130.2 | 77.8 | 1 | 342 |
| 10,000 original write | 6.85 / 7.51 | – | – | 1.83 | 138.7 / 138.7 / 138.7 | 87.7 | 0 | 0 |
| 10,000 snapshot | 7.62 / 9.82 | 55.90 / 58.27 | 62.15 / 65.14 | 41.42 | 107.4 / 107.4 / 107.4 | 102.1 | 10,000 | 470,127 |
| 10,000 patch | 6.04 / 7.79 | 40.65 / 41.04 | 46.34 / 47.66 | 41.30 | 114.0 / 114.0 / 114.0 | 102.6 | 10,000 | 123 |
| 10,000 disabled | 5.20 / 5.86 | – | – | 1.03 | 134.8 / 134.8 / 134.8 | 113.8 | 0 | 0 |
| 10,000 declared | 7.37 / 13.08 | – | – | 1.94 | 136.3 / 136.3 / 136.3 | 113.8 | 0 | 0 |
| 10,000 live | 6.71 / 12.70 | 0.14 / 0.18 | 6.84 / 12.74 | 1.80 | 136.7 / 136.7 / 136.7 | 113.8 | 1 | 371 |
| 10,000 resume | 5.91 / 12.45 | 0.71 / 0.92 | 6.59 / 12.82 | 1.33 | 136.8 / 136.8 / 136.8 | 113.8 | 1 | 345 |

Original write, snapshot and patch use integration `0139a1d`. That branch already supports `deltas: true` without the separate [#16 sender changes](https://github.com/ipsomachina/flower/pull/16). Disabled uses the new server and the original guest. Declared adds the projection to the guest with no reader attached. Live and resume both use the declaration. Every snapshot or patch update renders a full query value (4,706 or 470,006 JSON bytes in this dataset). A patch still needs a fresh snapshot after disconnect.

The 10,000-row delivery p95 ranged from 37.43–63.85 ms for snapshots, 40.29–110.88 ms for patches, 0.03–0.16 ms live and 0.52–0.88 ms on resume. The live path used more bytes than a sparse patch and more sampled RSS than either watch. Some baseline measurements overlapped workspace builds. The live and resume trials ran separately. Scheduling and allocator effects make small differences inconclusive.

A pilot on the original server gave a write-only p95 of 5.00–7.98 ms at 10,000 rows. That set a 10 ms p95 threshold for investigating disabled-path regressions before testing the candidate. Disabled came in at 5.13–5.69 ms. Declaring the projection added a before-image lookup, journal encoding and one slot update per affected revision even with no subscribers. At 10,000 rows the measured p95 rose by 2.17 ms relative to disabled and CPU rose by 0.91 ms per write. The original and disabled disk ranges overlap (87.7–113.8 and 110.8–113.8 KiB).

## Bootstrap, reconnection and pressure

The 10,000-row route takes 40 pages at 256 rows per page. Live bootstrap read 10,000 candidates in 21.87 ms (18.47–22.09), 21.93 ms CPU and 414,081 bytes. Pull bootstrap on one connection took 28.88 ms (26.86–29.65), 22.19 ms CPU and 413,041 bytes. A new snapshot watch took 60.27 ms (47.91–71.24), 55.78 ms CPU and 470,121 bytes. Starting a patch watch took 48.88 ms (48.21–56.32), 45.15 ms CPU and 470,120 bytes.

In a three-voter cluster, the driver disconnected before one acknowledged label change. Killing the leader, detecting its replacement by polling and resuming took 548 ms (547–555) over three independent runs. The post-election request took 1.41 ms (1.24–1.53), read one candidate and returned the expected change in 341 bytes. Both surviving members together used 1.32 ms CPU and 284.8 MiB RSS, with zero disk writes observed during the short read interval.

With 16 other drivers on empty routes and a second Alice stream stalled immediately after response headers (4 KiB receive buffer requested), the active 10,000-row route delivered 371 bytes per change. No unrelated socket became readable by the end of any trial. CPU was 1.80 ms per update, peak sampled RSS 137.8 MiB and delivery p95 0.06 ms (0.04–0.08). This checks a short burst before the periodic reauthorization interval. It does not measure TCP buffer saturation or prove that the stalled socket was evicted.

Changing all 100 labels in one mutation and reconnecting read 100 candidates and returned 4,799 bytes. Write p95 / p99 was 8.13 / 11.91 ms and delivery 0.74 / 0.82 ms. Each update cost 3.56 ms CPU and 240.6 KiB of disk writes. A single exploratory 100,000-row run bootstrapped 4,129,693 bytes in 316 ms. Each subsequent single-row resume examined one candidate and sent 346 bytes. Its delivery p95 / p99 was 0.58 / 1.21 ms.

## Integration server check

The [upstream port](https://github.com/ipsomachina/flower/pull/37) repeats the comparison on main with the field dictionary from #35. The harness records RSS before bootstrap so the initial cost can be separated from memory retained during updates.

After lazy listener initialization, stricter index validation and live error handling, I repeated the 10,000-row cases on `97de698` (CLI SHA-256 `fad07f8c66a8ffcac959627b8781a3fac52284a8287dd383e225f5625ebef9af`). The same three-trial method used mode order `live resume write` and its reverse, then separate disabled, pressure and failover runs. The original watch controls above are unchanged.

| Path | Write p95 / p99 ms | Delivery p95 / p99 ms | CPU ms | Peak sampled RSS MiB | Disk KiB | Rows | Body B |
|---|---:|---:|---:|---:|---:|---:|---:|
| Disabled | 5.04 / 6.33 | – | 0.57 | 135.1 | 113.8 | 0 | 0 |
| Declared | 7.17 / 13.15 | – | 1.83 | 136.2 | 113.8 | 0 | 0 |
| Live | 7.38 / 12.59 | 0.13 / 0.15 | 1.91 | 136.8 | 113.8 | 1 | 371 |
| Resume | 6.67 / 12.84 | 1.07 / 1.21 | 1.78 | 136.8 | 113.8 | 1 | 345 |

Live bootstrap took 21.33 ms and pull took 27.11 ms. Delivery p95 ranged from 0.04–0.14 ms live and 0.33–1.10 ms on resume. Again none of the 16 unrelated sockets became readable with the extra stalled stream. Recovery took 542 ms (532–545) including election and 1.26 ms (0.97–1.47) after it, returning one change in 341 bytes.

The subsequent review adds one membership byte per changed index entry to skip reads of reassigned rows and checks bucket authorization before seeking. The figures below describe the measured revision before these fixes. For the new layout the same 256 single-row entries would take 39,424 logical bytes.

## Retained state

A separate diagnostic forced group durability on every entry with `FLOWER_APPLY_FLUSH_MS=0` and `--modes write --trials 1 --samples 300`. After 300 measured writes and shutdown, a local reader summed `encode_meta_key(b"bench", key).len() + value.len()` over `GroupStore::begin_read().scan_meta_prefix(b"bench", b"projection_v1\0")` in the disposable `group.redb`. This counts logical history bytes before redb overhead. A single-row workload retained 256 entries of 28 + 125 bytes each, **39,168 bytes** at 10,000 rows. Updating every row in the 100-row route retained 256 entries of 28 + 11,708 bytes, **3,004,416 bytes**. Without a declaration there were no slots. In this forced-flush run the 10,000-row write-only case rose from 284.1 KiB of physical writes per mutation to 346.9 KiB (+22%). This single comparison includes redb page churn. The 153-byte logical entry alone cannot predict write amplification.

Separate macOS `--heap --samples 5 --rows 10000 --trials 1` diagnostics counted live malloc blocks after updates. The original node held 57,728 blocks (18.9 MB) without readers, 117,822 (27.7 MB) with a snapshot watch and 117,832 (27.7 MB) with patches. Live projection held 57,929 (20.1 MB), dropping to 57,853 (19.9 MB) after close. These are whole-process heap snapshots. Allocation churn, transient copies and protocol overhead below HTTP were unmeasured.

## Row replacement versus a field delta

[codecs.mjs](codecs.mjs) decodes captured JSON bodies and their CBOR equivalents in Chrome 159.0.8154.113. The field prototype omits the unchanged null note. It measures the best case where only the label changes and no explicit removal marker is needed. The CBOR column uses cbor-x 1.6.9. Its SSE size includes base64. Gzip compresses each raw body separately at Node's default level. Decode times are median microseconds per decode across nine passes of 2,000 iterations after two warmup passes, including UTF-8 conversion for JSON. They exclude transport, base64, decompression, validation and storage.

| Changes | Representation | JSON bytes / SSE / gzip | CBOR bytes / SSE / gzip | JSON / CBOR decode µs |
|---|---|---:|---:|---:|
| 1 | Row | 341 / 367 / 297 | 302 / 430 / 279 | 0.55 / 0.85 |
| 1 | Field | 329 / 355 / 291 | 296 / 422 / 273 | 0.55 / 0.80 |
| 100 | Row | 4,798 / 4,824 / 558 | 3,571 / 4,790 / 526 | 13.85 / 14.20 |
| 100 | Field | 3,598 / 3,624 / 539 | 2,971 / 3,990 / 518 | 11.80 / 10.35 |

The first warmup supplied each capture. Revision and cursor lengths can vary. Binary helped dense bodies, especially with field deltas, but base64 outweighed the sparse saving on SSE. JSON row replacement keeps one decoder and distinguishes null from removal without maintaining a field patch language.

## Reproduce

Run from the checkout root with the Wasm target installed and the default Cargo target directory. The browser comparison uses Node 26.8.1 and installed Chrome.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
p=crates/flower-bench/projections
tmp=$(mktemp -d)
git archive 0139a1d241267d1fb7e5926ce25ce44857b0f806 | tar -xf - -C "$tmp"
(cd "$tmp" && cargo build --locked --release -p cargo-flower)
cp -R examples/offline-projections "$tmp/examples/"
sed -e 's/app::Projection, //' -e '/&Projection {/,/^    },/d' examples/offline-projections/src/lib.rs > "$tmp/examples/offline-projections/src/lib.rs"
sed -i.bak 's/^members = \[/members = ["examples\/offline-projections",/' "$tmp/Cargo.toml"
(cd "$tmp" && cargo build --release --target wasm32-unknown-unknown -p offline-projections)
cargo build --locked --release -p cargo-flower
cargo build --locked --release --target wasm32-unknown-unknown -p offline-projections
cli=target/release/cargo-flower
guest=target/wasm32-unknown-unknown/release/offline_projections.wasm
python3 "$p/measure.py" "$tmp/$cli" "$tmp/$guest"
python3 "$p/measure.py" "$cli" "$tmp/$guest" --modes write
measure_projection() {
    python3 "$p/measure.py" "$cli" "$guest" "$@"
}
measure_projection --modes write live resume --capture "$tmp/sparse"
measure_projection --modes resume --rows 100 --changed 100 --capture "$tmp/dense"
measure_projection --modes live --rows 10000 --others 16 --slow
measure_projection --modes failover --rows 10000
measure_projection --modes resume --rows 100000 --trials 1
cp "$p/codecs.mjs" "$tmp/"
(cd "$tmp" && npm install --ignore-scripts --no-save cbor-x@1.6.9 playwright-core@1.65.2 && node codecs.mjs sparse dense)
```

## Comparison base

Development and cross-workstream tests used [charlesbr1/flower:integration/flower-workstreams](https://github.com/charlesbr1/flower/commit/0139a1d241267d1fb7e5926ce25ce44857b0f806). Its second parent records these submitted revisions. The table compares them with [upstream main at measurement time](https://github.com/ipsomachina/flower/commit/37f277024773516c77ba53eed184735073e016fa). Later PR heads may differ.

| Workstream | Included tip | Integration merge | Upstream |
|---|---|---|---|
| [#3 Browser client](https://github.com/ipsomachina/flower/pull/3) | `1a83031` | `665d7e7` | Merged as `a0e1300` |
| [#4 Reactive joins](https://github.com/ipsomachina/flower/pull/4) | `c655b08` | `39b52d2` | Merged as `02eef99` |
| [#5 SQL set writes](https://github.com/ipsomachina/flower/pull/5) | `70c3bfa` | `69f3056` | Open |
| [#6 Browser subscriptions](https://github.com/ipsomachina/flower/pull/6) | `5c6c5d6` | `329a81b` | Open |
| [#7 Offline views](https://github.com/ipsomachina/flower/pull/7) | `695370e` | `08c81f3` | Open |
| [#8 Offline actions](https://github.com/ipsomachina/flower/pull/8) | `d7914aa` | `c4aa9be` | Open |
| [#9 Causal reads](https://github.com/ipsomachina/flower/pull/9) | `9b1ca3a` | `91123e4` | Open |
| [#10 Compose demo](https://github.com/ipsomachina/flower/pull/10) | `c6b618c` | `2339878` | Open |
| [#11 Coordinated restore](https://github.com/ipsomachina/flower/pull/11) | `f86c3e4` | `b750d06` | Open |

The merge base is `5d36f1d`. Run `git log --topo-order --format='%H %P %s' 37f2770..0139a1d` for the 395 integration-only commits, including earlier revisions and merge resolutions. Review #14 relative to `0139a1d`. The [#16 sender](https://github.com/ipsomachina/flower/pull/16) remains separate (fork `feat/live-watch-deltas` at `baf7775bb9400a0cd28dd1cec58a9c9070f13cd9`). Upstream [#35](https://github.com/ipsomachina/flower/pull/35) also postdates the baseline. The upstream port uses its interned-field decoder and validates snapshot installation on that base.
