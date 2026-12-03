# Delivery transfer rehearsal results

On December 3, 2026 a single release Flower node accepted delivery commands, stopped accepting new ones at the agreed checkpoint, and shut down. A separate `psql` process then accepted the next command as `delivery_client`. All 410 command receipts and all 517 planning rows at the frozen boundary passed the independent PostgreSQL checks. [Machine-readable measurements](evidence/pg17-release.json)

## Reproduce

From the repository root, with the prerequisites in the [runbook](README.md), run

```sh
./examples/postgres-domain-transfer/rehearse.sh --output-dir /tmp/flower-rehearsal-1
cd examples/postgres-domain-transfer
uv run --python 3.13 --with-requirements requirements.txt python -m unittest discover -v
```

The first command launches and cleans up both real servers and runs the connector in separate, interruptible processes. It saves logs, two logical exports and a JSON report. Repeating the test allocates new PostgreSQL system identifiers, generations, LSNs and checksums. The assertions compare values at the boundary identified by each individual run. No fixed elapsed time is required for correctness.

## Four acceptance criteria

| Criterion | Failure or traffic injected | Observed result |
| --- | --- | --- |
| Bootstrap under writes | Killed the connector at a barrier after its first 32-row copy commit. During the fresh copy, one source transaction deleted an already-copied row, changed a key with an unchanged external TOAST field, changed values on both sides of the cursor and inserted a new row. | The interrupted generation refused reads. The second snapshot started at `0/15CB158` and caught up through the marker. At verification LSN `0/15CB5E0`, symmetric `EXCEPT ALL` of all key/value tuples returned zero differences across 512 rows. The independent file reader subsequently applied three actual planning changes and their marker, replayed both files and observed zero differences. |
| Atomic delivery and redelivery | Killed the worker with exit 86 immediately after PostgreSQL COMMIT and before the Flower completion call. Waited for its 250 ms claim to expire. Also killed the inbound process before and after the Flower apply commit. | The second claim had attempt 2 and the same payload. PostgreSQL reported one duplicate, zero new effects and the existing receipt `arrived / parcel-crash / 1`. Higher version 3 deferred until 2 arrived. After the inbound post-commit kill, Flower was at `0/161B748` and source confirmation was still at `0/160A6C8`. Replay skipped the already committed transaction. The pre-commit kill left both coordinates at their old position. |
| History loss and incompatible schema | Advanced WAL beyond the configured cap and checkpointed the server. Added an incompatible column. In another trial, removed a publication member, committed a write, and restored membership before the next connection. | PostgreSQL reported `wal_removed`. Status returned `HistoryLost` or `SchemaMismatch` with a recovery command. Apply invalidated the generation. Rebuilds used new exported snapshots and refused reads of partial copies. After repair, all 512 tuples matched at `0/D05F5D8`. |
| Verified exit under traffic | Kept a delivery client and route planner submitting writes, held a real worker claim, interrupted the operator after the Flower fence, then resumed cutover. Probed both authorities with new commands and retried accepted IDs. | At planning LSN `0/D0D21E0`, serial 410, all receipt keys, versions and latest effects matched. 6 outstanding decisions were reconciled. The traffic client received 5 acceptances and 5 fence refusals. 16 concurrent planning commits succeeded. PostgreSQL refused the stale worker. Planning changes made after the fence appeared in the exit tables. With Flower stopped, SQL accepted `after-stop / parcel-crash / 4`, and the same receipt survived deletion of its plan. |

The planning comparison at the frozen boundary produced SHA-256 `5e87e0e2041bb014984903e4ab0b89dfb810c9b63dab7c08c178b4c3c9438099`. The logical file carried 927 records with commit digest `bbb0e413c63205c8b1682eb21869b2df4d65ce814504a63b1042f7107d415350`. With Flower stopped, a standalone copy of the reader also loaded the file into a fresh database. Its independent plan digest matched the frozen proof. The file follows the [format contract](FORMAT.md).

## Operational measurements

Apple M4, 10 logical CPUs, 16 GiB RAM, macOS 27.0.1 arm64, local APFS. PostgreSQL 17.12 (Homebrew), Rust 1.99.1, release host and Wasm guest, CPython 3.13.15, psycopg2-binary 2.9.11 (libpq 17.6). Default PostgreSQL durability and 64 MB slot retention. One application writer, one queue recipient, one PostgreSQL primary, one Flower member. The databases and clients used local sockets or loopback. Dataset includes nullable text, an 8 KiB external text value, key movement, deletion and exact signed bigint values.

| Measurement | Observed |
| --- | ---: |
| Snapshot copy | 512 rows in 16 batches, 90.8 ms, 5,636 rows/s |
| Live transaction plus catch-up marker | 5 changes, 1,008 bytes initial WAL lag, 19.8 ms |
| Catch-up following a stopped reader | 128 changes, 17 transactions including the marker, 75,280 bytes initial WAL lag, 92.6 ms, 1,382 changes/s |
| Slot WAL retained at start of backlog drain | 418,888 bytes |
| Largest copy payload / total staged plan fields | 9,046 / 22,649 bytes |
| Bootstrap connector / coordinator peak RSS | 35,962,880 / 41,631,744 bytes |
| Flower peak RSS sampled every 100 ms | 158,466,048 bytes |
| Disabled recipient's 100-event backlogs | 584 ms and 566 ms to drain |
| Frozen export / physical PostgreSQL staging at exit | 81,225 / 409,600 bytes |
| Frozen export, independent import, checks and recipient reconciliation | 40.5 ms |
| PostgreSQL handoff timestamp interval | 83.7 ms |
| Unavailable interval bounded by live command probes | 65.9–104.7 ms |

The write trial used four closed-loop rounds of 100 distinct confirmations of the same delivery, in disabled/enabled/enabled/disabled order. Both arms used the normal Flower mutation, receipt write and transactional enqueue. The disabled arm stopped both connector loops. The enabled arm ran bounded inbound catch-up and recipient polls continuously. PostgreSQL also updated a separate plan on the same cadence in each arm. Each round drained its backlog before the next round.

| Connector | Timed writes | p95 | p99 |
| --- | ---: | ---: | ---: |
| Disabled | 200 | 7.75 ms | 12.02 ms |
| Enabled | 200 | 10.38 ms | 11.73 ms |

Percentiles are nearest-rank client wall times drawn from one local run. The comparison measures connector activity with the outbox present in both arms. Bootstrap time covers the copy loop and its deterministic traffic barrier. WAL distances include other activity in the database cluster. Staging bytes at exit include PostgreSQL tables, indexes and TOAST. RSS measurements exclude other processes and the OS page cache. The handoff timestamp starts just before the Flower fence and ends just before PostgreSQL commits its writer switch. The two independent probe loops bound actual command unavailability, including the forced operator interruption. Larger datasets, networked or multi-member deployments, and high-concurrency writes require their own measurements.

The independent reader regression also holds an existing repeatable-read transaction across replacement imports. A reader that saw a ready generation continues to see its complete plans and receipts. A fresh reader sees the new readiness state. The test covers replacing a snapshot with itself, with a different snapshot, and with an interrupted file.

## Repository checks

Rust workspace formatting and Clippy passed with the repository's CI feature set. All five Python regressions passed, as did the release-package selection check, the six release-script tests and the Cargo publish dry run for all 14 production packages. The delivery guest is a non-publishable example.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --features flower-client/replica,flower-client/conformance -- -D warnings
cargo test --locked --workspace --no-fail-fast --features flower-client/replica,flower-client/conformance,flower-backup/s3
```

The workspace run recorded 1,856 passes, one failure and 36 ignored cases. In `flower-cluster`, `a_coordinator_that_crashes_after_every_prepare_still_commits` observed `Some(Abort)` where it expected `Some(Commit)`. All 14 tests in that binary passed on an isolated rerun, including the original failure. The feature diff contains no changes to the cluster transaction implementation or this test. The cause of the first outcome remains undetermined.

```sh
cargo test --locked -p flower-cluster --test transactions
```
