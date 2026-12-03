# SQL page execution

## Base and existing behavior

The published head of PR 17 was `978a5045a5da6bf218e42e1293faeace8bbc689b`.
Its ancestors included PR 16 (`6f5df9a`), the TypeScript browser client
(`82aee39`), SDK watch (`e5b84a4`), offline views (`249bf78`), offline
actions (`4d36b85`) and consolidation (`a388170`). Both main branches were
`5d36f1dde0d599d875c77dbecb558f7f3f9554a7`. Neither the subsequent work on
the PostgreSQL branch nor unmerged development variants are prerequisites.

SQL's source of order is `flower_sql::compare` and `Evaluator::order`.
The ordinary native index length-prefixes canonical JSON components. A shorter
string can therefore precede a lexically smaller string. PR 17 made *equality*
plans exact across physical encodings including decimal and signed zeros.
Passing a native index cursor to SQL would silently invert some ORDER BY results.
[SQL dialect and planner](../../SQL.md) · [SQL evaluator](../../crates/flower-sql/src/lib.rs)

## Represent the ordered authorized range

The vendored redb tree supports key seeks and ordered ranges. A leaf knows
its number of entries. Branch separators do not provide the public operation
“how many matching and visible keys precede this key?”. Walking a range to
count it and skip its prefix costs work proportional to the range/depth.
PostgreSQL documents the analogous work required for an exact unfiltered
COUNT. Visibility predicates can make a raw count incorrect even when it is
cheap. [redb cursor](../../vendor/redb/src/tree_store/btree_cursor.rs) ·
[PostgreSQL aggregate costs](https://www.postgresql.org/docs/current/functions-aggregate.html)

A ranked declaration maintains a second ordered structure per equality
partition in the same transaction. Each branch of the path-compressed radix
tree stores a count for each child interval. A small leaf holds up to 32 ordered
keys. A rank lookup subtracts whole child counts on its descent. A keyset seek
computes the strict boundary even when its old row has disappeared. Writes
update the search path and local splits or collapses. The root is a hot key
for inserts and deletes within one partition. No index change enumerates open
screens. A change to redb's physical branch format would also affect unrelated
tables, file compatibility and structural operations. The companion structure
uses the existing snapshot table, transaction, staged deployment and apply
paths. [Rank implementation](../../crates/flower-engine/src/storage/rank.rs) ·
[Order statistics](https://ocw.mit.edu/courses/6-046j-design-and-analysis-of-algorithms-spring-2015/fc870caae0e6812787bb5d50ea4d5e24_MIT6_046JS15_lec09.pdf) ·
[Ordered key-value modeling](https://apple.github.io/foundationdb/data-modeling.html)

The plan must prove that partition equalities, logical sort and tie breaker
match the counted range. The example authorizes both equality arguments in
the guest and uses a collection whose reads require no further filtering.
Unsupported row-dependent visibility cannot borrow the raw range count.
Residual predicates can be checked during a bounded keyset traversal when the
physical order still holds. Exhausting candidates or bytes fails the operation.
[Plan matching](../../crates/flower-sql/src/pagination.rs) · [Host evaluator](../../crates/flower-engine/src/host/sql/page.rs)

## Choose a consistency contract

Elasticsearch's search_after uses sort values to identify a boundary. A PIT
preserves the view across requests by keeping resources for that view. Flower
keeps one short read per call. Moving continuation permits duplicates and
omissions when rows move. Optimistic export records the history and opening
database revision in its authenticated cursor and validates on every page,
including the last. Equal revision covers all transactional dependencies of
that database. Identity, access, deployment, external keys and time require
separate treatment. The bounded mutation journal and read certificates cover
observations made by an actual execution. A page's read set alone cannot
validate the unvisited suffix or a changed projected field there. The current
export uses conservative revision validation across the whole attempt. Foreign
writes can invalidate it. [Elasticsearch pagination](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results) ·
[Kung and Robinson, optimistic concurrency control](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf)

A finer certificate would need the equality partition's occupancy generation
and changes to **every** matching projected field. An edit that leaves all
index keys intact can change a future export page. A clock, external key,
policy lookup, module replacement or change in cursor binding can alter the
authorized result too. `ChangeJournal` is bounded and process-local; a restarted
member can still prove equality at the identical durable revision. The backup
exercise checks both this success and refusal across an intervening write
followed by a journal gap. A shared per-partition generation covering payload
updates would trade additional write contention for fewer false conflicts.
The release export trials quantify the cost of the conservative choice.
[Change journal](../../crates/flower-engine/src/certificate.rs) ·
[Export measurements](../../crates/flower-bench/pagination/results/live.json)

A numbered watch uses the query and visibility scope as its identity and
retains a bounded window. The existing watch hub shares eligible evaluations
and uses per-connection frame baselines. Maintaining a complete per-view
materialization could make some reads cheaper, but would add storage and
write-time work for each distinct filter. Incremental maintenance here is
confined to the reusable ordered index. Each relevant refresh reconstructs
one window after the group read fence. History and revision in the watch
envelope apply to the entire model, including its count and navigation state.
[Read barrier](../../crates/flower-cluster/src/node/reads.rs) · [Watch hub](../../crates/flower-server/src/watch.rs) ·
[Flower watch contract](../../web/docs/concepts/watches.html) · [Differential dataflow](https://www.cidrdb.org/cidr2013/Papers/CIDR13_Paper111.pdf)
