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

### Physical order and the SQL comparator

Inside one equality partition each physical key encodes the ordered scalar
and the decoded String primary key. SQL NULL (including a missing sort
field) has a leading byte below every non-NULL encoding. Integers declared
as decimal strings are parsed at full signed/unsigned width and encoded in
big endian. Signed integers flip their sign bit. For finite binary64 the encoder
complements every bit for negatives and flips the sign bit for nonnegatives.
Both signed zeros share a sort value. Booleans map to 0 and 1. UTF-8 bytes escape NUL
as `00 ff` and terminate each string with `00 00`. This preserves byte order
for embedded NUL, unequal lengths, prefix strings and non-ASCII text.
Appending the unique primary key breaks every scalar tie in SQL order.
[Encoding](../../crates/flower-engine/src/pagination.rs)

Reversing a multicolumn index walk reverses both components. A second index
with the opposite tie direction would enable a single physical scan at the
cost of maintaining another ordered entry per row. Flower uses the stored
subtree counts to handle both mixed directions on its existing companion.
[PostgreSQL multicolumn index ordering](https://www.postgresql.org/docs/19/indexes-ordering.html)

With matching directions the sequential seek can start directly at an
exclusive physical key. With mixed directions the sort field determines the
order of tie groups, and the key direction determines order inside each group.
For a group occupying physical ranks [L,U), reflecting physical rank r inside
the group gives L + U − 1 − r. Lower and upper bounds also locate a deleted
boundary between remaining keys. Reversing the sequence of groups handles
descending sort independently of the tie breaker. Numbered selection uses
the same ordering. A mixed-direction window needs the bounds of at most two
partially included tie groups. The interior groups occupy one contiguous
physical range and can be reordered within the page buffer in linear time.
The number of root descents stays bounded as the number of distinct sort
values inside a page grows. A declared partition equality with NULL has no matches under
SQL three-valued logic. The differential tests compare values and occurrences
with the ordinary SELECT on the same redb snapshot after commits, rollbacks
and restore. [Properties and reference queries](../../crates/flower-engine/src/storage/rank/tests.rs)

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
Export invokes both the guest and its authorization hook with
`PageProof::Export`. It bypasses the authorization memo. The host observes
each guest `Clock` as a time dependency independently of `ChangesAt`.
A persisted derived outcome cannot prove the absence of an unreported clock
read, so consuming any declared derived instance prevents export. Current
authorization denials take precedence over a missing proof. Numbered and
moving page calls re-evaluate derived inputs on their pinned view in an
ephemeral overlay and reauthorize on delivery. These checks do not change
the stored outcome or ordinary watch semantics.
The node runs isolated Wasm with Flower's host imports and the engine's
built-in host policy. Embedders supplying their own native `Runtime` or
`Policy` must ensure that it behaves deterministically. Flower cannot
certify I/O, process state or time read by native code outside its host
imports.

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

A follower can still receive heartbeats from its old leader after the two
become isolated from a majority. While numbered windows exist, the hub runs
one background read barrier per serving group a second after the preceding
check. This check is independent of page evaluations. A failure ends the page
streams present when the check started, including idle streams. A newly
authorized stream has its own opening fence. The check emits no revision
or activity notification to healthy screens. A known terminal refusal takes
priority over an unread initial snapshot and queued page frames. Bytes already
handed to the transport retain their original read's authorization.
[Five-voter isolation test](../../crates/flower-server/tests/fixtures/page_follower.rs)


On a contraction, the hub keeps the underlying subscription eligible for
revocation until the HTTP body consumes the clamped model. At installation it
compares the authorization proof from the opening view with changes already
observed by the hub. A stale access proof requires a fresh authorized read
before the first frame. The browser clears rows and totals before its document
enters the back/forward cache. Returning to the document opens the effective
page again under the current credentials.
[HTTP and watch tests](../../crates/flower-server/tests/fixtures/page_follower.rs) ·
[Browser and SQL oracle](../../sdk/typescript/integration/pagination-node.test.mjs)

Backfill commands from state machine 0x5717 resume at the smallest byte key
strictly greater than their durable record cursor. The bound also works when
a writer deletes that record. Older `Advance` entries retain their original
inclusive behavior during replay, including the extra slot they could consume
after deletion. Group and log files from 0x5715 and 0x5716 can advance their
format marker once every old member has stopped.
[Staging and replay](../../crates/flower-engine/src/engine/staged.rs) ·
[Real-node upgrade and restore](storage-test.mjs)
