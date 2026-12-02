# Multi-group recovery review

The operator selects a named point, a certified UTC instant, an inclusive group position, or the latest recoverable token. Flower restores root and the data groups into a fresh deployment. A transaction becomes effective at its coordinator’s durable decision. A partition changes owner when root applies its cutover to Activating. The planner uses authenticated group histories and preserves whole Raft batches.

## Release acceptance

Runtime `168654b459ee4ac155ac26930adc96f62c3012ed` was built in release mode. The primary exercise used a signed S3 service on loopback with root and two data groups, including a group on a voter subset. A relay dropped the original transfer response after the server committed. The source directories were deleted before either replacement was planned. Each row below used three fresh processes. Account reads entered through different members.

| Requested target | Document | Legitimate audit write | Before retry | After the same key | After a new transfer |
|---|---|---|---|---|---|
| Before deletion at g0@13 | Original content | Present | 83 / 17 | 83 / 17, duplicate | 81 / 19 |
| Through deletion at g0@13 | Absent | Present | 83 / 17 | 83 / 17, duplicate | 81 / 19 |

The confirmed source transfer and both retries returned the same two amounts. The fresh transfers each returned HTTP 200. The [machine-readable review results](review.json) include the group vectors and the receipts.

## Findings and regression coverage

| Finding | Changed behavior and evidence |
|---|---|
| Retained Raft entries and archived entries each covered only part of a gap | The collector joins contiguous ranges from the same incarnation. The reconstructed bytes match the control with the entire range retained. |
| A concurrent upload could reseal the same digest under the same object name | Conditional creation preserves the winning object on retries. The local and S3 tests include single PUT, multipart promotion, and a lost upload acknowledgement. |
| Key retirement could pass an upload that had already sealed with the old DEK | A store-visible intent spans a complete backup operation. Retirement closes superseded versions, checks outstanding writes and then inventories stored objects. Delayed historical views, unpublished manifests, distributed appends and stale escrow copies were exercised. An abandoned intent can be reclaimed offline after the writers have stopped. The CLI refused an invalid request and preserved unrelated objects. |
| Recovery could start with a different operation’s or voter’s Raft journal | An installed member checks the durable journal binding before replay. A prior unbound journal requires a verifiable local snapshot. A compatible restart and the foreign journal case were exercised with real processes. |
| SIGKILL after the founder persisted genesis left all candidates disabled | The founder can resume its initial election and waits for a quorum before opening. The process test killed it at the durable boundary and recovered a three-process deployment. |
| Rejected or repeated Raft proposals could appear as decision or cutover boundaries | Offline timeline and slicing use native apply results. Targeted tests included a stale batch, an unknown transaction, repeated decisions, same-batch catalog retries and a repeated freeze. |
| UTC selection overlooked a later observation starting earlier than the previous survey’s finish | An interval that exceeds the collectors’ clock uncertainties returns an ambiguity diagnostic. Explicit tokens remain usable. |
| A damaged current base hid a recoverable token and an issued slice could be reinterpreted at installation | Plans bind the reconstruction route and all group positions. Slot 3 survived corruption via its preceding base. Damaging both routes moved the latest usable token to slot 2. Neither already-issued plan switched routes. Repeating the named request found its original token with the source stopped. A sliced version 1 locator also resolved to its original three-group vector. |
| Moving databases could change the transaction protocol and lose the original idempotence receipt | The four split/merge exercises retained the original revision, position and balances (−7 / +7). The two earlier sources had already executed twice (−14 / +14). After upgrade, the collector refused to certify those conflicting increments and the earlier points remained available. A new transaction on the replacement survived another move. Losing its former coordinator quorum produced HTTP 503 with unchanged balances. Restoring quorum returned the original receipt and a fresh transfer reached −16 / +16. |
| Group retirement could erase the last evidence needed for a moved transaction’s retry | The root reserves the removal, the group checks its retained keys and outstanding work, and root commits the UID and terminal position. Retiring a group with a retained receipt was refused. An empty group was removed and its proof survived recovery. A cut during an unfinished removal reopens the active group in the replacement. |
| A recovery-aware v1 producer could still bypass v2 writer fences | A v2 collector reads existing v1 records offline, then attests the live fleet before its first extension. The mixed-fleet check refused an old leader, an old voter, and an incompatible learner before log replication. |

### Decision and ownership boundaries

| Cut | Root / g0 / g1 | Account balances | Owner of bank1 |
|---|---|---|---|
| before decision | 12 / 8 / 6 | 100 / 0 | g1, epoch 1 |
| after decision | 12 / 9 / 6 | 83 / 17 | g1, epoch 1 |
| before cutover | 15 / 17 / 8 | 83 / 17 | g1, epoch 1 |
| after cutover | 16 / 17 / 8 | 83 / 17 | g0, epoch 2 |

Each replacement served fresh reads, checked the owner and epoch, and committed a new transfer. The disk-full, client-device, timer, queue and SQL integration records from earlier revisions are preserved in the [original acceptance results](acceptance.json). The transaction/placement and archive drills above exercise the paths changed by this review.

## Availability and compatibility

An unproved historical group removal can leave too little evidence to identify a live caller key. A plan or transaction that depends on that missing history reports a refusal. Recover an earlier certified target retaining that group, or reestablish its quorum when the group still exists. Moved keys whose older epochs were already certified by a restore can continue through the remaining healthy owners. External actions that already took place still require application-level reconciliation.

The backup store must preserve the empty key-use and retirement objects as well as ciphertext. Upgrade all writers before overlapping key retirement with backup, distribute one authoritative escrow per group and drain outstanding requests before reclaiming abandoned intents. Each active backup operation adds one intent creation, one fence lookup and one intent removal. The stored per-operation counts are independent of wall-clock benchmark results.

## Reproduction

The commands below are the release build and the source-loss exercise. They take the path to the project's compiled external-transactions Rust guest and the version 1 planner at `11a77b7`. The recovery harness README describes the signed S3 fixture and the additional targeted fault drills.

```sh
cargo build --locked --offline --release -p cargo-flower
python3 crates/flower-bench/recovery/two_bases.py --server "$server" --guest "$guest" --local-s3 --legacy-planner "$historical"
```

The [performance tables](report.md) and [raw observations](observations.jsonl) cover the measurements completed at `e70f046796badfc498dcca7f7ec4f1f138c167cc`. The current release review ran correctness checks. The measured source-loss times on that earlier binary were 13.01 s for two data groups and 21.50 s for eight. The final recovered transfers were wire-42 and wire-32 respectively, out of confirmed IDs 0–47.

## Revisions

| Stage | Commit |
|---|---|
| upstream/main base | `5d36f1dde0d599d875c77dbecb558f7f3f9554a7` |
| Recovery contract | `72eb364d5194a204312002aaaa9ed1bbb6d9aceb` |
| Named point | `c0da42360095fd0e08c6ce6fba0b99e81d16410e` |
| Continuous archive and prefix selection | `fc3ff42ec66da5a74842e13a0c55a45a784b3b71` |
| Operator recovery | `0cda0769ed1aaeda7a39b9f6caafcca2155f168a` |
| Earlier integrated acceptance | `348cc242bc710e19e677590ba3d0b05e37e13f44` |
| Reviewed runtime | `168654b459ee4ac155ac26930adc96f62c3012ed` |
