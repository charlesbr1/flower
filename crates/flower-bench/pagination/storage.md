# Counted SQL index measurements

Apple M4, 16 GiB, arm64 macOS, Rust 1.99.1, release profile, vendored
flower-redb 4.4.0-flower.1. The test creates a fresh durable file for each
configuration. Seed 22 generates 20,000 parcels over 128 priorities. IDs and
partition identifiers have fixed width so the native seek and scan controls
can use exactly the same total order. The hot case has all rows in one route.
The 32-route case has 625 authorized rows per equality partition. Each sample
reads 25 entries. Reads below are medians of 31 samples of 10 warm repetitions.
Writer latency covers 200 batches of 100 inserts, including durable commits.

```sh
FLOWER_RANK_ROWS=20000 cargo test --release --locked -p flower-engine --lib \
  storage::rank::tests::bench::compare_sql_rank_paths -- --ignored --nocapture --test-threads=1
```

| Partition rows | Zero-based depth | Count and OFFSET, µs | Keyset, µs | Rank and count, µs | Rank nodes | Node bytes | 25 record reads, µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 0 | 466.56 | 5.58 | 6.05 | 8 | 2,234 | 11.34 |
| 20,000 | 10,000 | 469.32 | 9.35 | 9.78 | 14 | 3,628 | 11.14 |
| 20,000 | 19,975 | 458.98 | 6.95 | 6.41 | 9 | 2,562 | 11.32 |
| 625 | 0 | 15.89 | 5.80 | 6.32 | 8 | 2,492 | 13.13 |
| 625 | 312 | 14.49 | 4.57 | 5.02 | 5 | 3,025 | 11.68 |
| 625 | 600 | 13.78 | 4.65 | 3.53 | 4 | 2,063 | 11.29 |

The streaming count/offset control visits each authorized index entry once
and copies the visible keys. The radix tree reads counted pages, including
the root for an exact range count. Keyset uses the previous composite key
as an exclusive search bound. Both return equivalent keys. The final column
reads and decompresses the corresponding records separately. It excludes SQL
projection, encoding, query authorization and transport. The native
fixed-width, no-total seek control took 1.47 µs at depth 19,975; it lacks
the range counts used to locate an arbitrary page. The program emits every
row for both configurations. [Raw storage results](results/storage.csv)

| Routes | Indexes | Logical index bytes | File bytes | Insert ns/row | Batch p50, ms | p95, ms | p99, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Native | 1,220,000 | 4,919,296 | 75,498 | 6.03 | 14.96 | 18.09 |
| 1 | Native and counted | 2,457,670 | 8,425,472 | 90,815 | 8.10 | 14.88 | 24.06 |
| 32 | Native | 1,220,000 | 4,919,296 | 71,757 | 6.07 | 11.10 | 13.19 |
| 32 | Native and counted | 2,351,766 | 8,425,472 | 86,056 | 8.00 | 13.02 | 15.06 |

Logical bytes sum persisted index keys and payloads, including Flower key
framing for the database and index ID. File size also includes records,
metadata, allocation pages and unused space. The native-only rows use the
same new binary with the companion disabled. These storage timings include
one writer per group and no subscribers. A second writer cannot commit
another redb write transaction while the first holds it. Use the node
benchmarks for writer admission, coalescing, process memory, network and
browser measurements. Absolute durable latencies also depend on background
I/O. The deep page reads 25 records regardless of depth, while its count and
selection cost varies with node occupancy and key distribution.

During design, a seed-22 structural comparison using 10,000 distinct
composites gave 15,721 internal byte prefixes for a directory with a counter
at every byte. A densely packed fanout-32 counted B+ tree requires 324 nodes
and three levels on this corpus. The selected adaptive radix pages compress
common prefixes and keep up to 32 entries in each leaf. This uses ordinary
redb keys, existing group transactions and index lifecycle machinery. The
existing redb branch pages expose neither rank selection nor per-child counts.
