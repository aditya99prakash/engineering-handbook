# About this edition {#about}

## A working book of architecture, data systems, concurrency and object design

**Edition 1.0 | 24 December 2026**

This is intended to be read as a technical book, not scanned as a list of interview answers. Chapters move from requirements to models, APIs, architecture, request flows, failure modes, capacity decisions and trade-offs. Diagrams are first-class material: architecture diagrams for HLD, storage and processing diagrams for data systems, and UML-style class diagrams for LLD.

**Scope of this edition.** This edition consolidates the two Hello Interview note exports supplied for this pass and the engineering material already recovered from earlier discussions. It is a substantial first edition, not a claim that every historical conversation has been recovered. Chapters based on detailed supplied notes are developed as full guides. Earlier discussion topics whose original transcript was incomplete are marked as *recovered design notes* or *prompt-only notes* rather than being presented as fully evidenced designs.

**Evidence labels.** *Source-derived* means directly supported by the uploaded notes or previously recovered discussion material. *Expanded explanation* means additional explanation, examples, diagrams or calculations added to make the design teachable. *Open design choice* means the source describes alternatives or leaves a decision to the interviewer; it is deliberately not collapsed into one universal answer.

Numbers in capacity-planning chapters are estimates, not service guarantees. Hardware and managed-service limits change; re-check a provider's current documentation and benchmark the actual workload before using a number in production.

# Contents {#contents}

| **Part I — Reasoning about systems and data** | **Part III — Earlier design discussions and reusable architecture** |
|---|---|
| 1. Capacity planning and modern infrastructure numbers | 17. Calendar system: recurrence, overrides, attendees and reminders |
| 2. Database indexes and access paths | 18. WhatsApp-style messaging: persistence, push delivery and inbox sync |
| 3. PostgreSQL, transactions and the limits of a single database | 19. Rate limiter: algorithms and distributed enforcement |
| 4. Stream processing with Apache Flink | 20. LinkedIn architecture notebook: typeahead, top-K, graph and moderation |
| 5. Coordination and consensus with ZooKeeper | 21. Metrics aggregation and monitoring output correctness |
| 6. Vector databases and approximate nearest-neighbour search | 22. CDC, transactional outbox, idempotency and distributed building blocks |
|  | 23. Elasticsearch PDF searcher: recovered prompt and design checklist |
| **Part II — High-level system designs** | **Part IV — Low-level design and concurrency** |
|---|---|
| 7. Yelp: local business discovery and reviews | 24. Composable in-memory file search |
| 8. Instagram: media upload, follow graph and home feed | 25. Notification router: preferences, urgency and delivery channels |
| 9. Distributed cache: TTL, LRU, replication and partitioning | 26. WhatsApp read receipts: monotonic message state and visibility rules |
| 10. Online auction: concurrent bids and live updates | 27. Movie ticket booking: observer-driven read models and seat allocation |
| 11. Distributed job scheduler: durable time-based execution | 28. Producer-consumer and publisher-subscriber concurrency |
| 12. News aggregator: collection, normalization and personalized feeds | 29. Delayed scheduler in Java: priority queue, wake-up and execution pool |
| 13. Payment platform: intents, attempts, auditability and webhooks | 30. Gang of Four patterns: a practical Java reference |
| 14. ChatGPT-style application: conversations and streamed generation | 31. URL fetcher: HTTP outcomes, TLS diagnostics and test design |
| 15. Google Docs: collaborative editing with OT and CRDT trade-offs |  |
| 16. Metrics monitoring: ingestion, time-series queries and alerting |  |

**Appendices:** A. Interview question-bank inventory · B. Incomplete-source register · C. Design review checklist · D. Provenance and interpretation

# How to use this book {#how-to-use}

This handbook is organized as a progression from system reasoning to complete designs and then to object-level implementation. Part I establishes the storage, capacity and coordination concepts reused throughout the book. Part II develops full HLDs from requirements through scaling deep dives. Part III preserves earlier designs and reusable distributed-systems patterns, including topics whose original conversation was only partially recovered. Part IV turns to Java-oriented LLD and concurrency, with class models, state transitions, code sketches and test strategy.

Read a chapter end to end when learning a design. For interview practice, begin with the requirements and entity sections, pause before the HLD, and try to draw the design yourself. Then compare your approach with the trade-offs and failure cases in the rest of the chapter. The appendices identify missing source material and provide checklists for reviewing future designs.

**Part V — Worked implementation workbook** accompanies the conceptual chapters with concrete contracts and implementation artefacts. It includes real-shaped request/response payloads, SQL DDL, Elasticsearch mappings and query DSL, Redis Lua scripts, Kafka event envelopes, Java code sketches and test matrices. Its editable source is split into [Elasticsearch](WORKED_IMPLEMENTATION_WORKBOOK.md), [rate limiter and Yelp](WORKED_IMPLEMENTATION_WORKBOOK_PART2.md), [Instagram through payments](WORKED_IMPLEMENTATION_WORKBOOK_PART3.md), and [streaming through LLD](WORKED_IMPLEMENTATION_WORKBOOK_PART4.md). The build concatenates all four into the reader and every downloadable book format.

Every diagram also has an editable Graphviz `.dot` source alongside its rendered image in `book-assets/`.


# Part I — Reasoning about systems and data {#part-i}

# 1. Capacity planning and modern infrastructure numbers {#chapter-01}

System design is a sequence of decisions under constraints. Capacity estimation prevents those decisions from becoming ritual. The point is not to predict a precise bill or to claim that a particular server always supports a particular throughput. The point is to determine whether the proposed architecture is proportionate to the workload.

A design that introduces sharding, a queue, five caches and a stream processor before estimating the write rate is not automatically sophisticated. It may simply be over-designed. Conversely, a single database is not automatically simple if its backup window, geographic placement, or write contention makes it operationally unsuitable.

## 1.1 Start with the workload, not the boxes

For each core operation, estimate arrival rate (average and peak), payload size, read/write mix, concurrency, retention, burstiness and SLOs. Distinguish user count from request rate: daily active users are not a capacity metric until their activity pattern and request distribution are understood.

For a stream:

\[
\text{raw bytes/sec} = \text{events/sec} \times \text{average bytes/event}
\]

A useful concurrency approximation is Little's Law:

\[
L = \lambda W
\]

where \(L\) is average in-flight work, \(\lambda\) is arrival rate and \(W\) is average time in the system. If a service receives 8,000 requests per second and each request spends 80 ms in the service, average in-flight work is approximately 640. This is a better starting point for connection-pool and worker sizing than multiplying daily active users by an arbitrary factor.

## 1.2 Worked example: a metrics fleet

The supplied Metrics Monitoring notes use 500,000 machines, each emitting 100 metric samples every 10 seconds:

\[
500{,}000 \times \frac{100}{10} = 5{,}000{,}000\ \text{samples/sec}
\]

At 100–200 bytes per sample, raw ingress is approximately 500 MB/s to 1 GB/s. Over a day, that is approximately 43.2–86.4 TB of raw sample payload before indexes, replication, compression, metadata or storage-engine amplification. The arithmetic tells us that a naive synchronous write from every agent into one database is not a credible architecture.

This does **not** mean every system needs Kafka or a distributed time-series database. It means we need to understand where batching, partitioning, ingestion buffering, retention, downsampling and query acceleration become necessary.

## 1.3 Modern hardware changes the default assumptions

The Hello Interview notes call out a shift in the economics of individual machines: multi-hundred-gigabyte memory instances are normal in cloud catalogs, specialized instances have terabytes of RAM, local NVMe instances can hold tens of terabytes, and high-bandwidth networking is widely available. The important lesson is not to memorize one instance type. It is to stop assuming that a few hundred gigabytes automatically imply sharding.

| Component | Reference capability in the supplied notes | What should trigger investigation |
|---|---|---|
| In-memory cache | Sub-millisecond same-region access; 100k–200k+ simple ops/sec per modern instance; large-memory configurations | Throughput, memory pressure, latency target, network ceiling, eviction churn |
| Relational database | Millisecond indexed reads; thousands to tens of thousands of simple writes/sec in tuned single-node setups | Transaction complexity, write amplification, indexes, backup/recovery, geography |
| Application server | Thousands of concurrent connections; CPU, network and runtime behavior often matter before raw RAM | CPU saturation, p95/p99 latency, memory growth, connection distribution |
| Message broker | High throughput and durable retention; strongly workload-dependent | Consumer lag, partition hot spots, disk/network saturation, replication overhead |

The source cites specific AWS instance families and numeric ceilings. They are retained in the uploaded source-material file, but this book intentionally does not turn them into timeless guarantees. Instance catalogs and managed-service quotas change; benchmark figures depend on payload, durability, concurrency and network placement.

## 1.4 Availability scaling is not data sharding

A primary database with replicas can improve availability and distribute read traffic without splitting the logical dataset across shards. Sharding distributes data and write responsibility across independent owners, introducing routing, rebalancing, cross-shard query and transaction complexity.

Before sharding, ask: Is the dataset too large for one database's storage and operational envelope? Is write throughput beyond what a tuned primary can handle for this transaction shape? Are hot rows, hot tenants or indexes the real bottleneck? Is backup/restore too slow? Does geography require data to live near users or satisfy residency constraints?

The Yelp example is deliberate: ten million businesses at roughly one kilobyte each is about ten gigabytes of base business data. Even multiplying this by an order of magnitude for related information does not automatically justify sharding. Estimate before proposing distributed machinery.

## 1.5 A queue is not a generic performance upgrade

A queue is justified when the system needs durable buffering, producer/consumer decoupling, replay, burst smoothing, independent scaling or a recovery boundary between services. It is not mandatory merely because a write rate sounds large. If a database can perform a few thousand simple inserts per second and the application produces a fraction of that, a queue can add operational cost and failure modes without improving the design.

Use a queue when the queue solves a requirement. If the only requirement is to make a simple database insert faster, first inspect indexes, transaction shape, batching, connection pooling and the actual bottleneck.

## 1.6 Decision flow

![Capacity decision flow](book-assets/capacity-decision.png)

**Interview habit:** state the workload, do one or two transparent calculations, identify the current bottleneck, then add the smallest component that addresses it.

## 1.7 Questions to pressure-test the estimate

Are the numbers average or peak? Do clients batch events? Is payload size measured before or after compression? Are retries included? Is storage raw, compressed, indexed or replicated? What is the acceptable data-loss window? Is latency p50, p95 or p99? Are reads served from a database buffer cache, a distributed cache or a search index?

**Chapter takeaway:** capacity math is a way to earn simplicity. It lets you explain why a single database is enough today, why a queue is needed here, or why partitioning is unavoidable there.

# 2. Database indexes and access paths {#chapter-02}

An index is a maintained data structure that gives the database a faster route from a predicate to candidate rows. It is not a magical acceleration switch. It consumes storage, changes write cost and is useful only when the query shape can use it.

## 2.1 Table storage and index access

A table's base rows may be stored in heap pages. Without a usable index, the engine may need to scan many pages and test rows against the query predicate. An index stores keys in a searchable organization plus references to rows, or—in an index-only plan—enough indexed columns to satisfy some or all of the query without visiting the heap.

The database planner does not blindly use every available index. It estimates candidate-plan cost using statistics, selectivity, row counts, correlation, expected page reads and sort cost. A sequential scan can be correct for a small table or a query returning a large proportion of rows.

![Query-to-index access path](book-assets/index-access-path.png)

## 2.2 B-tree: the general-purpose default

A B-tree keeps keys ordered in a balanced multi-way tree. Nodes contain many keys and child pointers, keeping tree height small. Database pages are much larger than a CPU cache line; the design aims to find a key with a small number of page reads rather than walking a binary tree one pointer at a time.

B-tree indexes support equality lookups (`email = ?`), range predicates (`created_at >= ? AND created_at < ?`), ordered scans and many `ORDER BY` cases. They also support uniqueness enforcement when combined with a unique constraint. Primary-key and unique constraints commonly create B-tree indexes automatically.

A B-tree does not make every query fast. `LIKE '%word%'` with a leading wildcard does not map cleanly to a normal ordered index. A two-dimensional geographic radius query is not naturally solved by treating latitude and longitude as unrelated one-dimensional values. An index on the wrong leading column can be unused or only partially useful.

## 2.3 LSM trees: write-friendly storage organization

Log-Structured Merge trees take a different route. Instead of updating many on-disk pages in place for every write, the engine appends to a write-ahead log and updates an in-memory sorted structure. When the memtable fills, it is flushed as an immutable sorted file (SSTable). Background compaction merges files and removes obsolete versions or tombstones.

![LSM write and read path](book-assets/lsm-storage.png)

The write path turns many small random updates into sequential appends and larger flushes. The read path may check the newest in-memory state and several immutable files. Bloom filters help rule out files that cannot contain a key; sparse indexes narrow the block range; compaction keeps file counts and obsolete versions under control.

LSM-based engines are attractive for write-heavy logs, metrics, time-series data and event stores. Costs include compaction write amplification, read amplification, tombstone handling and space amplification. The supplied notes discuss Cassandra and RocksDB as LSM-family examples and describe DynamoDB as widely understood to use an LSM-style architecture while emphasizing that its full internals are not publicly documented. Do not claim detailed knowledge of proprietary managed-database internals unless the provider has documented it.

## 2.4 Hash indexes: exact-match specialization

A hash index maps a key's hash to a bucket containing key-to-row references. Average lookup can be close to constant time under good distribution, but the structure does not preserve sorted order. It is therefore a poor fit for range queries and `ORDER BY` operations.

For disk-backed relational workloads, B-trees often provide nearly the same practical equality performance while supporting more query shapes. Hash indexes are interesting when the workload is exclusively equality lookup and the database implementation makes them beneficial. Redis's in-memory dictionary is a different case: Redis is a key-value engine with data structures designed for in-memory use, not a reason to replace relational B-trees everywhere.

## 2.5 Geospatial indexes

A query such as "businesses within five kilometres of this point" is geometric. Two independent B-tree range conditions for latitude and longitude can leave the engine examining a large rectangle and filtering false positives. Spatial indexes encode locality more directly.

- **Geohash:** map a coordinate to a hierarchical string/cell. Nearby points often share a prefix. Search neighboring cells, then do an exact distance calculation. Cell boundaries matter: include adjacent cells, not only the query's own cell.
- **Quadtree:** recursively subdivide two-dimensional space into four regions. Dense regions can be subdivided further. This adapts to uneven density but needs a strategy for skew and updates.
- **R-tree:** organize spatial bounding rectangles hierarchically. It can prune regions that cannot intersect the query geometry, although bounding-box overlap can still create candidates that need exact filtering.

A spatial database extension or search engine may provide these indexes so the application does not build the entire structure itself.

## 2.6 Inverted indexes: text search

An inverted index maps a token to the documents containing it. A search for `coffee` begins with the posting list for the term rather than scanning every business description. The engine combines postings, applies filters, scores results and returns ranked candidates.

Text search involves normalization, tokenization, stemming or language analyzers, term frequency and document statistics. Production search also needs phrase queries, typo tolerance, field weights, pagination, index refresh lag and ranking.

## 2.7 Composite, covering and partial indexes

Consider:

```sql
SELECT order_id, total
FROM orders
WHERE customer_id = ? AND status = ?
ORDER BY created_at DESC
LIMIT 50;
```

A composite index such as `(customer_id, status, created_at DESC)` aligns equality predicates with the ordering key. Reversing leading columns changes which query shapes can use it efficiently. Derive the index from the actual predicate and ordering, not from a memorized slogan.

A covering index contains the key columns and additional columns required by a query. It can enable an index-only scan when the database can also establish that the relevant heap pages are visible. The trade-off is a larger index and more work on inserts/updates. A partial index stores only rows matching a predicate, such as active rows; the query must imply that predicate for the planner to use it.

## 2.8 Index selection checklist

1. Write the actual query: filters, joins, sort order, projection and limit.
2. Inspect the plan (`EXPLAIN`, and where appropriate `EXPLAIN ANALYZE`).
3. Check selectivity and cardinality estimates.
4. Check whether the index matches the predicate and ordering.
5. Measure rows scanned, heap fetches, sort work and buffers.
6. Measure write amplification and index size after adding it.
7. Re-check production usage; remove indexes that do not justify their maintenance cost.

**Chapter takeaway:** B-trees cover most relational access patterns. Spatial and full-text search need indexes that understand their data domain. LSM trees optimize a different write/read balance. The best index matches a real query and demonstrably improves its plan.

# 3. PostgreSQL, transactions and the limits of a single database {#chapter-03}

Relational databases remain powerful system-design building blocks. They provide durable storage, constraints, indexes and transactions in one place. The key skill is understanding where those features simplify the system and where the workload begins to exceed the database's operational envelope.

## 3.1 A write is more than changing a row

A relational transaction may change a heap page and several index pages. The engine records enough information in a write-ahead log (WAL) to recover committed changes after a crash. Commit acknowledgement is tied to the configured durability policy. Dirty data pages can be flushed later by background writers or checkpoints; WAL allows recovery without requiring every changed page to be synchronously written at commit time.

![Simplified PostgreSQL write path](book-assets/postgres-write-path.png)

This is why indexes matter to write performance: an insert into a table with many indexes must maintain those structures. Foreign keys, triggers, cascades, secondary-index churn and long transactions can all change the cost of a "simple" write.

## 3.2 ACID as a system-design contract

- **Atomicity:** all operations in a transaction succeed together or are rolled back.
- **Consistency:** declared invariants and constraints remain true across committed transactions.
- **Isolation:** concurrent transactions behave according to the selected isolation semantics.
- **Durability:** committed data survives the failures covered by configured durability guarantees.

ACID does not mean the whole distributed system is globally atomic. A database transaction cannot automatically include an unrelated queue publish, an external payment-provider call and a webhook callback. Those boundaries require patterns such as outbox, idempotency and reconciliation.

## 3.3 MVCC, snapshots and concurrency

PostgreSQL uses multi-version concurrency control (MVCC): readers observe a transactionally consistent snapshot while writers create new row versions rather than forcing every reader to wait for a writer. This supports high concurrency, but old versions cannot be removed while they may still be visible to active transactions. Long-running transactions can delay cleanup and increase bloat.

A normal read does not necessarily block a writer. `SELECT ... FOR UPDATE` intentionally locks selected rows so competing transactions cannot concurrently update the same protected state without waiting.

## 3.4 Isolation levels and anomalies

Isolation defines what one transaction can observe while other transactions execute. Common anomalies include dirty reads, non-repeatable reads, phantom rows and serialization anomalies. PostgreSQL's `READ UNCOMMITTED` behaves as `READ COMMITTED`; `SERIALIZABLE` uses Serializable Snapshot Isolation and may abort a transaction when a dangerous dependency is detected.

Use the lowest isolation level that preserves the invariant, and handle serialization failures with a bounded retry around the whole transaction. Do not retry only the last SQL statement: earlier reads may no longer be valid.

## 3.5 Lock a row when the invariant is row-local

For an auction bid, the invariant is that the new bid must exceed the currently stored high bid. A transaction can lock the auction row, read the current high bid, validate, update the auction and insert a bid-history record. The row lock serializes contenders for one auction while allowing bids on different auctions to proceed independently.

A broad serializable transaction can also protect complex invariants, but may introduce more aborts and retry logic. Use a narrow row-level lock when the invariant is localized and the contention scope is clear.

## 3.6 Scaling in increasing order of complexity

**First: query and schema optimization.** Fix missing or poorly ordered indexes, reduce unnecessary columns and joins, inspect slow queries, avoid unbounded transactions and remove redundant index maintenance.

**Second: batching.** Group many small inserts or updates into fewer round trips. Batching can improve throughput without adding a queue or a new database.

**Third: vertical scaling.** More CPU, RAM and faster storage can be rational while one primary remains within a manageable operating envelope.

**Fourth: table partitioning.** Useful for time-bounded lifecycle, archival, pruning and maintenance. It is not automatically a solution to every concurrency bottleneck; partition keys must align with query filters and uniqueness constraints.

**Fifth: replicas.** Read replicas distribute read traffic and improve recovery options, subject to replication lag and consistency requirements. A read-after-write request may need to stay on the primary or use a session consistency strategy.

**Sixth: sharding.** Sharding distributes ownership across databases. It is justified by data volume, write throughput, geography, tenant isolation or recovery limits that cannot be addressed more simply. It introduces routing, rebalancing, cross-shard uniqueness, transactions and query fan-out.

## 3.7 Replication is not sharding

A single logical database with a primary and replicas is still one logical dataset. Replication primarily helps availability and read scaling. Sharding divides the dataset into independently managed partitions. A well-tuned primary with replicas can serve a large workload without sharding; the actual limit depends on schema, indexes, transaction size, hardware and operational goals.

## 3.8 When a different storage model may be warranted

The supplied notes highlight three situations where relational storage may no longer be the simplest fit: extreme write throughput, global multi-region requirements, and very simple key-value access patterns at large scale. This is not a mandate to replace PostgreSQL at the first sign of growth. Compare the workload with the consistency, query and operational model of the alternative store.

**Chapter takeaway:** a database is more than a disk. It is a transaction engine, an index-maintenance engine, a concurrency-control system and an operational responsibility. Measure those dimensions before distributing the data.

# 4. Stream processing with Apache Flink {#chapter-04}

Stream processing is the continuous computation of results over events as those events arrive. It differs from a batch job not because it never uses batches internally, but because the system is expected to keep a result current while the input is unbounded. Examples include minute-level request counts, fraud signals, delivery status aggregation, and metrics rollups.

The earlier discussions repeatedly touched minute-based windows, Flink aggregation, and Count-Min Sketch. This chapter explains the execution model required to reason about those designs. It is an expanded technical explanation; the exact production topology and checkpoint settings for the earlier aggregation proposal were not preserved.

## 4.1 The execution graph

A Flink job is a graph of operators. A source reads events; transformations parse, filter, enrich or aggregate them; a sink writes results. Operators are parallelized into subtasks. A `keyBy` operation partitions records by key so that all records for one key are processed by the same keyed operator subtask. This is essential for per-user, per-URL, per-host or per-account aggregation.

![Flink streaming execution graph](book-assets/flink-streaming.png)

A typical flow is:

1. A source connector reads from Kafka or another event source and assigns or extracts event timestamps.
2. Parsing and validation reject malformed records or route them to a dead-letter stream.
3. `keyBy` partitions records on the aggregation key, such as `(metricName, host)`.
4. A window operator groups events by event time or processing time.
5. A stateful aggregate maintains a running count, sum, sketch or other compact representation.
6. A sink writes aggregates to a time-series store, OLAP database, cache or Kafka topic.

## 4.2 Event time, processing time and watermarks

Processing time is the wall-clock time at which a Flink task sees a record. Event time is the timestamp attached to the event by its producer. They differ whenever a producer buffers data, the network is delayed, a consumer is behind, or a device clock is skewed.

Suppose a server emits a metric at 12:00:04, but the event reaches Flink at 12:00:17. A processing-time window ending at 12:00:10 misses it from the earlier window. An event-time window can still place it in the 12:00:00–12:00:10 interval, provided the system has not finalized that interval yet.

A watermark is the system's estimate that event time has advanced far enough that earlier events are unlikely to arrive. It is not proof that no late event can ever arrive. A bounded-out-of-orderness watermark strategy might hold back progress by 10 seconds. Events later than the watermark can be dropped, routed to a side output, or accepted through allowed-lateness logic, depending on the product's correctness requirements.

## 4.3 Windows and keyed state

A tumbling 60-second window assigns every event to exactly one non-overlapping minute. A sliding window may compute a 5-minute moving average every 30 seconds. A session window groups activity separated by less than a configured inactivity gap.

For a simple average, maintain `sum` and `count`; emit `sum / count`. For percentiles, retain a mergeable sketch rather than every sample. A Count-Min Sketch can estimate high-frequency keys using sublinear memory, but it is probabilistic and may overestimate counts because hash collisions add noise. It is appropriate for heavy-hitter discovery, not for an exact financial ledger.

Keyed state is scoped by operator and key. It can be checkpointed and restored. State size, key cardinality, skew, and checkpoint duration are operational concerns: a single very popular URL or tenant can become a hot key even if the total traffic is well distributed.

## 4.4 Fault tolerance and delivery semantics

Flink checkpoints capture operator state and source positions at a consistent point in the dataflow. On failure, tasks restore state and re-read input from the checkpointed offsets. Exactly-once state consistency does not automatically mean every external side effect happens exactly once. The sink must participate in a transaction or be idempotent, or duplicate writes may still occur after recovery.

For a metrics rollup, a robust pattern is to write an aggregate under a deterministic key such as `(metric, labelsHash, windowStart)`, and upsert the same logical result on replay. For an external API call, attach an idempotency key or write an outbox record and let a downstream delivery process manage retries.

## 4.5 When Flink is justified

Choose a stream processor when you need stateful event-time windows, joins, large-scale keyed state, backpressure propagation, replay, or checkpointed computations. Do not add it merely because a service has a queue. A modest counter updated by a few thousand writes per second may be simpler as a database transaction or a consumer with batched writes.

**Design review questions.** What is the event-time policy? How late can events arrive? What happens to events after the allowed-lateness boundary? Can a single key become hot? What state is checkpointed? Does the sink support replay safely? What does the business mean by “exactly once”?

# 5. Coordination and consensus with ZooKeeper {#chapter-05}

Distributed services need a shared way to discover peers, publish configuration, elect a leader and coordinate ownership. A process-local map cannot answer those questions after a machine restart or across multiple machines. ZooKeeper is a coordination service built around a replicated, ordered view of small metadata updates. It is not intended to hold large application payloads or act as a general-purpose database.

The supplied notes use ZooKeeper to motivate the progression from a single-server chat application to multiple servers, then to service discovery, leader election and locking. The same reasoning applies to a WebSocket fleet, a document collaboration service, or a group of workers.

## 5.1 ZNodes and their lifecycle

ZooKeeper stores a hierarchy of znodes. A znode can contain a small data payload and children. Persistent znodes survive client sessions. Ephemeral znodes disappear when the session that created them expires. Sequential znodes receive monotonically increasing suffixes within their parent. Ephemeral-sequential znodes combine both properties and are useful for membership and election protocols.

For example, a worker may create `/workers/worker-` with the ephemeral-sequential flag. The resulting path might be `/workers/worker-0000000042`. The process periodically maintains its session. If it dies and its session expires, ZooKeeper removes its ephemeral membership record. Other workers can observe the change and recompute the active membership set.

## 5.2 Watches are notifications, not durable event streams

A client can register a watch on a znode or child list. A watch is a hint that state changed; in the common watch model it is one-shot, so the client must read the current state and register the watch again. Multiple changes can occur between receiving a notification and re-reading state. Therefore the correct pattern is not “apply each watch notification as a complete event.” The correct pattern is “notification received; re-read authoritative state; reconcile local view; register a new watch.”

This matters for service discovery. If a transcoder service watches `/transcoders`, a watch event should trigger a fresh child-list read. The service should not assume the notification itself enumerates every join and leave that occurred.

## 5.3 Leader election by sequential ephemeral nodes

A common recipe is:

1. Each participant creates an ephemeral-sequential node under `/election`.
2. Participants list the children and sort by sequence suffix.
3. The lowest sequence number is the current leader.
4. Every non-leader watches only its immediate predecessor.
5. If that predecessor disappears, the participant re-lists and determines whether it is now leader or should watch a new predecessor.

Watching only the predecessor avoids waking every participant when the leader disappears. This is a herd-effect reduction technique.

![ZooKeeper ensemble and clients](book-assets/zookeeper-ensemble.png)

## 5.4 Locks, leases and fencing tokens

The sequential-node recipe can also implement an ordered lock queue. A client that is first in order owns the lock. Other clients watch the node immediately before theirs. When the predecessor is removed, the next client checks whether it is first.

A subtle but essential point: losing a ZooKeeper session does not instantly stop a paused process from continuing to execute. A process can be partitioned from ZooKeeper while still having access to a downstream database. If it resumes after its lease is no longer valid, it may perform stale writes. A fencing token solves this by assigning each new lock owner a monotonically increasing token. The protected resource rejects operations with a token lower than the newest token it has accepted. A lease without fencing can be insufficient for protecting external resources.

## 5.5 Ensemble, quorum and ZAB

ZooKeeper is deployed as an ensemble. A majority quorum is required to commit writes. With three voting servers, two must be available; with five, three must be available. More voters increase fault tolerance but also add coordination overhead. The Zab protocol (ZooKeeper Atomic Broadcast) ensures ordered state updates and leader-based replication.

The key interview concept is that a coordination service provides a consistent ordering for small control-plane state, not unlimited throughput. It is useful for membership, election and configuration; it is usually not the right data plane for every application request.

## 5.6 Failure cases and design cautions

A long garbage-collection pause can cause a session to expire even if the process is not permanently dead. A network partition can cause clients to lose session connectivity. A reconnecting client must not assume that ephemeral state still exists. Clients should rebuild their view from current state after reconnecting. Avoid putting large values in znodes, building high-frequency counters in ZooKeeper, or using watches as a replacement for Kafka.

**Choose a coordination system only when coordination is truly needed.** A managed service registry, database uniqueness constraint, queue visibility timeout, or lease table may be a simpler fit. Also distinguish “one leader is elected” from “only one process can still cause side effects”: the latter requires fencing or an equivalent resource-side guard.

# 6. Vector databases and approximate nearest-neighbour search {#chapter-06}

A vector is a numerical representation of an item, often produced by an embedding model. Text, images, audio or products can be mapped into a high-dimensional space where semantic similarity is represented by geometric proximity. A vector database stores these vectors and indexes them so a query vector can retrieve nearby items.

The important distinction is between an embedding model and a vector index. The model decides what information is encoded in the vector. The index decides how to find nearby vectors efficiently. A sophisticated index cannot repair a poor embedding model, and a strong embedding model does not make brute-force search cheap at large scale.

## 6.1 Similarity metrics

For vectors `a` and `b`, common metrics include:

- **Cosine similarity:** the normalized dot product. It measures the angle between vectors and ignores vector magnitude.
- **Dot product:** useful when the embedding model's training objective expects vector magnitude to contribute to ranking.
- **Euclidean distance (L2):** geometric distance in the vector space.

The distance function must match the model's embedding contract. A ranking computed with a mismatched metric may look plausible but be semantically wrong.

## 6.2 Exact KNN versus ANN

Exact k-nearest-neighbour search compares the query to every indexed vector. Its cost grows linearly with the number of vectors and vector dimensionality. It is a useful baseline and can be fast enough for small datasets or highly optimized GPU workloads. Approximate nearest-neighbour (ANN) indexes trade a controlled loss in recall for lower query latency and resource use.

![Vector retrieval pipeline](book-assets/vector-search-pipeline.png)

## 6.3 Major index families

**HNSW (Hierarchical Navigable Small World).** HNSW builds a graph with multiple layers. Upper layers are sparse and allow long-distance navigation; lower layers are denser and refine the search. Querying begins at an entry point near the top, greedily moves toward closer nodes, then descends. The `efSearch`-style search breadth controls a recall/latency trade-off. HNSW is often strong for low-latency in-memory search, but graph edges and metadata consume substantial memory. Insertions are possible, while deletions and updates need implementation-specific handling.

**IVF (Inverted File Index).** IVF clusters vectors into coarse regions. At query time, the system finds nearby centroids and searches only selected lists. Increasing the number of probed lists improves recall at the cost of work. Training and distribution of centroids matter; skewed clusters can create uneven partitions.

**LSH (Locality-Sensitive Hashing).** LSH hashes similar vectors into the same buckets with high probability. Multiple hash tables or projections improve recall. It can be useful in certain high-dimensional settings, but its memory and tuning characteristics differ from graph and quantization methods.

**Annoy.** Annoy builds a forest of random projection trees and supports memory-mapped indexes that multiple processes can share. It is convenient for read-heavy, mostly static indexes. Frequent writes generally require rebuilding or swapping index versions.

## 6.4 Filtering and hybrid retrieval

Production search often combines vector similarity with structured predicates: tenant, language, product category, visibility, time range or ACL. Filtering can happen before ANN traversal, during traversal, or after retrieving candidates. Post-filtering alone can produce too few results when the filter is selective, so the system may need to retrieve more candidates or use filter-aware indexing.

Hybrid retrieval combines lexical search (e.g. BM25/inverted index) with vector search. A lexical match can be better for exact product IDs, names and rare terms; embeddings can be better for paraphrases and semantic intent. The two candidate lists can be merged using reciprocal rank fusion or a learned reranker. The final reranker often operates on a small candidate set rather than the full corpus.

## 6.5 Operational lifecycle: hot and cold indexes

A continuously updated system may maintain a small hot index for recent vectors and a larger immutable or slowly changing cold index for historical data. New vectors enter the hot tier, background compaction/rebuild creates a new cold index version, and a controlled swap makes it queryable. Index versioning matters because query workers must not see partially built indexes. Deletes should be reflected through tombstones or metadata filters until compaction physically removes old vectors.

A video recommendation pipeline may first generate candidates using collaborative filtering, subscriptions, trending content and vector similarity. It then filters already-watched or policy-restricted content, ranks with a richer model, applies diversity/business rules and serves a bounded page. Vector search is one candidate generator, not the complete recommendation system.

**Interview checklist.** Ask about vector count, dimensionality, update frequency, deletion rate, p95/p99 latency, recall target, metadata filters, multitenancy, model-version migrations, and index rebuild strategy. Do not choose HNSW or IVF without stating the workload and memory budget.

# Part II — High-level system designs {#part-ii}

# 7. Yelp: local business discovery and reviews {#chapter-07}

Yelp is a useful design exercise because it looks like ordinary CRUD at first, then becomes a search-engine problem. The user-facing actions are simple—search, view details and reviews, submit a rating—but each action has a different access pattern. Search is read-heavy and combines text, categories and geography. Review creation is much less frequent and has transactional invariants. Treating both paths as one generic database query misses the heart of the problem.

## 7.1 Requirements and constraints

**Core functional requirements** (from the supplied design notes):

- Search businesses using a name or free-text query, a latitude/longitude location and a category.
- Open a business profile and browse its reviews.
- Submit a review with a mandatory one-to-five-star rating and optional text.
- Enforce the interviewer constraint that a user may leave at most one review per business.

Maps, recommendations, business administration, anti-spam and full privacy workflows are outside the first cut. They can become follow-up discussions. The example scale in the source is 100 million daily users and 10 million businesses; the search objective is under 500 ms. Those are scenario assumptions, not universal Yelp production metrics.

The unique non-functional concern is the combination of low-latency multi-dimensional search and a much lower write rate. Availability can be prioritized over immediate search-index freshness: a newly submitted review or business update may take a short time to appear in search, but the authoritative record must be correct.

## 7.2 Entities and data model

Start with three domain entities:

| Entity | Important fields | Invariant / access pattern |
|---|---|---|
| `Business` | `business_id`, `name`, `description`, `category`, `latitude`, `longitude`, `rating_sum`, `review_count` | Profile reads and location/category/name search |
| `User` | `user_id`, profile fields | Identity and authorship |
| `Review` | `review_id`, `business_id`, `user_id`, `rating`, `text`, `created_at` | One review per `(business_id, user_id)` |

The relational constraint should be enforced by the database, not only by a pre-insert application query:

```sql
CREATE TABLE reviews (
    review_id   BIGINT PRIMARY KEY,
    business_id BIGINT NOT NULL REFERENCES businesses(business_id),
    user_id     BIGINT NOT NULL REFERENCES users(user_id),
    rating      SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    review_text TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (business_id, user_id)
);
```

The unique key handles the race where the same user submits two requests concurrently. An application-level “does a review already exist?” check is useful for user-friendly errors, but it cannot replace a uniqueness constraint because both requests can pass the check before either commits.

The business's average rating can be calculated by joining and averaging every review, but doing so on every profile load becomes wasteful. Maintain `rating_sum` and `review_count` as a derived aggregate, then calculate `rating_sum / review_count` when reading. The aggregate is not the source of truth; the review rows are. A periodic reconciliation job can recompute totals from the canonical rows and repair drift.

![Yelp entities and review relationship](book-assets/yelp-data-model.png)

## 7.3 API contract

```http
GET /businesses?query=coffee&lat=...&lon=...&radius=5km&category=cafe&cursor=...
GET /businesses/{businessId}
GET /businesses/{businessId}/reviews?cursor=...
POST /businesses/{businessId}/reviews
{
  "rating": 5,
  "text": "Good coffee and friendly service"
}
```

Search results need pagination. Cursor pagination is more stable than large offsets when businesses are inserted or ranking scores change. A cursor should encode the last sort key and a tie-breaker such as business ID. Review pagination should be ordered consistently, typically by `created_at DESC, review_id DESC`.

## 7.4 HLD and request flows

![Yelp high-level design](book-assets/yelp-hld.png)

**Search flow:** the client calls the Business API; the gateway authenticates and routes the request; the Business Service translates query terms and filters into a search operation; the search backend returns candidate IDs and scores; the service fetches canonical profile fields and forms the response. If using a single Postgres instance with PostGIS and text-search extensions, search and transactional data remain in one database. If the workload requires Elasticsearch/OpenSearch, the relational database remains authoritative and CDC or an outbox-driven consumer updates the search index.

**Business profile flow:** fetch the business record, then a page of reviews. The two queries can be executed independently or joined for a small bounded response. Separating the review endpoint gives the client control over pagination and avoids returning an unbounded review list.

**Review write flow:** validate the rating and text; begin a database transaction; insert the review; update the aggregate; commit; return success. The unique constraint rejects duplicate `(business_id, user_id)` submissions. Search-index refresh is asynchronous and should not delay the review write.

## 7.5 The search indexing problem

The three main filters have different data structures:

- **Category** is a discrete value and can use a conventional B-tree or keyword index.
- **Name/description** is a text-retrieval problem. An inverted index maps normalized terms to documents that contain them, enabling full-text search and relevance ranking.
- **Latitude/longitude** form a two-dimensional spatial problem. Two independent B-tree range scans do not model the geometry of a radius or polygon well.

Geospatial options include geohashes, quadtrees and R-trees. Geohash maps a point to a cell identifier; nearby points often share prefixes, but searches near cell boundaries must inspect adjacent cells. A quadtree recursively divides space into four regions and can adapt to dense clusters; it may be attractive when business locations are clustered and updates are relatively infrequent. R-trees group spatial objects by bounding rectangles and are a common database spatial-index family.

A geo index generally produces candidates. A second pass can calculate the exact great-circle distance (for example, with the Haversine formula) and remove points outside the requested radius. If the request uses a named neighborhood, the boundary is a polygon, not a circle. Resolve the place name to a polygon and run a point-in-polygon/geo-shape query. Another option is to precompute administrative-area IDs for each business and filter those IDs through an inverted index.

### Elasticsearch versus Postgres with extensions

Elasticsearch combines text, category and geo filters in one search request and is a natural dedicated search engine. Its limitation is equally important: it should not become the transactional source of truth for reviews. A review submission needs relational constraints and atomic updates. Keep Postgres authoritative; publish durable change events; update the search index asynchronously; and make index consumers idempotent.

A single Postgres database with PostGIS and text-search/trigram support is a reasonable simpler option when the indexed corpus and query profile fit. The supplied notes estimate 10 million businesses × approximately 1 KB, plus an assumed volume of reviews, and use the resulting order of magnitude to argue against introducing a separate search cluster too early. The actual choice depends on relevance needs, query complexity, concurrency and measured index performance—not a fixed row-count threshold.

## 7.6 Review aggregate correctness

If `rating_sum` and `review_count` are updated in the same transaction as the review insert, a successful response means the canonical review and aggregate changed atomically. A safe update is:

```sql
UPDATE businesses
SET rating_sum = rating_sum + :rating,
    review_count = review_count + 1
WHERE business_id = :business_id;
```

The row update serializes concurrent updates to that business. At extreme traffic, one very popular business could become a hot row. Options include sharded counters with asynchronous aggregation, but that weakens immediate exactness. Do not introduce this complexity until contention is a measured bottleneck.

**Failure cases:** if Postgres commits and the process dies before responding, the client may retry. An idempotency key for the review API or the uniqueness constraint prevents duplicate business effects. If CDC is delayed, profiles still show current canonical values while search ranking may be stale. If the search index is lost, rebuild it from the primary database or change log.

**Senior-level follow-ups:** spam/fraud detection, review edits and deletion, moderation, GDPR deletion propagation to indexes, ranking personalization, named-area polygons, hot-business aggregates, and search-index rebuilds.

# 8. Instagram: media upload, follow graph and home feed {#chapter-08}

Instagram combines a social graph, large binary objects and a read-heavy feed. These workloads should not be forced into one storage path. The post metadata and follow relationships are small structured records; images and videos are large blobs; feed reads are frequent and latency-sensitive.

## 8.1 Requirements and access patterns

The supplied design focuses on three core actions: create a post containing a photo/video and caption, follow another user, and display a chronological feed of posts from followed accounts. The notes use a target of roughly 500 million daily active users, photos up to 8 MB and videos up to 4 GB, with feed latency below 500 ms as scenario constraints.

A post is written once but may be read many times. Follow edges change relatively infrequently compared with feed requests. Media bytes are much larger than post metadata and should use object storage and a CDN rather than being proxied through the application tier on every read.

## 8.2 Core data model

| Record | Key fields | Notes |
|---|---|---|
| `User` | `user_id`, profile, status | Account identity |
| `Follow` | `follower_id`, `followee_id`, `created_at` | Unique directed edge; indexes in both directions may be useful |
| `Post` | `post_id`, `author_id`, `caption`, `media_key`, `created_at`, visibility | Metadata, not the media bytes |
| `FeedEntry` | `user_id`, `post_id`, `author_id`, `created_at` | Optional materialized feed row |

The follow relation is directed. If A follows B, B does not automatically follow A. A common access pattern is “who does this user follow?” for feed generation and “who follows this user?” for follower counts and fanout. Indexing both directions can avoid expensive reverse scans.

## 8.3 Uploading large media

A robust upload path avoids sending multi-gigabyte content through the application server:

1. The client requests an upload session and declares the media type, size and checksum metadata.
2. The Media Service authorizes the upload and returns a short-lived pre-signed object-storage URL or multipart-upload instructions.
3. The client uploads bytes directly to object storage. Large videos use multipart/resumable upload so a failed part does not require restarting the entire transfer.
4. The client calls a completion API, or object-storage events notify a processing pipeline.
5. Media workers validate the object, inspect format, generate thumbnails/transcodes and publish metadata.
6. The Post Service makes the post visible after required processing and policy checks.
7. The CDN serves optimized renditions close to viewers.

![Instagram high-level design](book-assets/instagram-hld.png)

The original should be retained in durable object storage; derivatives can be regenerated. A post should not point at a CDN URL that changes when an image is resized. Store a stable object key and rendition metadata, then construct or resolve a CDN URL from that key.

## 8.4 Feed generation: fanout on write or read

A basic feed request could fetch the set of followed accounts, fetch recent posts from each account, merge and sort them, and return the first page. This is conceptually simple but can become expensive for users following many accounts, especially when it runs on every refresh.

**Fanout on write (push model):** when an author creates a post, enqueue feed-distribution work. A worker inserts a `FeedEntry` into each follower's feed store, ordered by timestamp. Feed reads become a lookup of a precomputed list, followed by hydration of post metadata and media URLs. This moves work from read time to write time and makes ordinary feed reads fast.

**Fanout on read (pull model):** store only posts by author. At feed-read time, fetch recent posts from followed authors and merge them. This avoids writing one feed row per follower for every post, but read cost grows with followee count and the number of candidate posts.

**Hybrid model:** push posts from ordinary accounts into follower feeds; pull from extremely high-follower accounts at read time. The celebrity threshold should be based on fanout cost, write traffic and feed freshness, not a magic follower count.

A Redis sorted set can store feed items with `post_id` as the member and creation time as the score. Pagination should use score plus a unique tie-breaker to avoid losing entries with equal timestamps. A separate post cache can hydrate recent post metadata. The feed store is a derived view: the Post table is the source of truth and a repair job can rebuild missing feed entries.

## 8.5 Distribution correctness and long-running tasks

Fanout cannot be a best-effort in-process loop. If the post commits but the API server dies halfway through inserting follower feed entries, some users will never see the post. Persist a durable event (transactional outbox or event log) alongside post creation and let idempotent workers distribute it. Each feed insert should have a uniqueness key such as `(user_id, post_id)`.

A single post by an account with millions of followers can be a long-running task. Use chunked fanout, bounded worker concurrency, checkpoints/progress, retry and dead-letter handling. Do not attempt millions of database writes inside one request.

## 8.6 Media delivery and privacy

CDNs cache media close to users. Dynamic image resizing, format conversion and video bitrate selection reduce bandwidth and startup time. Cache keys must include the rendition parameters and any authorization boundary. Private accounts and expiring media need authorization-aware delivery (for example signed URLs or token validation at the edge); a public CDN cache must not leak private media.

**Failure cases:** retry media processing with deterministic job IDs; do not expose an incomplete post if its required media is unavailable; use object-store checksums; handle abandoned multipart uploads; reconcile object records and database metadata; make fanout idempotent; and support rehydrating feed pages from canonical posts after cache loss.

**Design alternatives:** a fully precomputed feed is attractive for read latency but can create massive write amplification. A pure pull model is simpler but can violate latency SLOs for high-degree accounts. Hybrid fanout is usually a strong discussion point because it follows the skew in social graphs.

# 9. Distributed cache: TTL, LRU, replication and partitioning {#chapter-09}

A cache is an optimization, not the source of truth in the design described by the supplied notes. Its job is to reduce latency and load on a backing system. The baseline API is small—`get`, `set`, `delete`—but expiry, eviction, replication, partitioning and hot keys introduce interesting system concerns.

## 9.1 Semantics before implementation

Agree on the meaning of the operations:

- `set(key, value, ttl?)` stores or replaces a value. A TTL is an expiry deadline, not a promise that an item is physically removed at that instant.
- `get(key)` returns the value only if it has not expired; expired values behave as misses.
- `delete(key)` removes the mapping if present and is idempotent.

Clarify whether the cache is volatile, whether data must survive restarts, whether reads must be strongly consistent across replicas, and whether the cache supports arbitrary queries. The simple cache in the notes explicitly leaves persistence, strong consistency and transaction support out of scope.

## 9.2 Local LRU cache: a data-structure design

A practical in-memory LRU cache combines a hash map and a doubly linked list. The map gives expected O(1) lookup from key to node. The list orders nodes by recency: the head is most recently used, the tail least recently used. On a successful `get`, move the node to the head. On `set`, update or insert at the head. If capacity is exceeded, remove the tail and delete its key from the map.

![LRU cache class structure](book-assets/lru-class-uml.png)

This design depends on maintaining a strict invariant: every map entry points to exactly one list node, and every node in the list has exactly one matching map entry. If multiple threads call `get` and `put`, both operations mutate list links, so a lock is required around the compound state change. A high-throughput implementation may shard the keyspace across independent locks or use approximation, but those optimizations change eviction precision.

TTL is a separate dimension from LRU. A `get` should check expiry and remove an expired entry. This lazy expiration avoids a dedicated timer per key but leaves expired entries occupying memory until accessed or evicted. A background sweeper or expiry heap can reclaim them sooner. A min-heap ordered by expiry time allows efficient discovery of the next deadline, but updates need stale-entry handling or indexed heap operations.

## 9.3 Partitioning the cache cluster

A single node has finite CPU, memory and network throughput. Partitioning assigns each key to a node. Naive `hash(key) % N` mapping causes many keys to move whenever the node count changes. Consistent hashing places nodes and key hashes on a ring; a key is assigned to the next node clockwise. Adding or removing a node remaps only a portion of the keyspace. Virtual nodes give each physical node multiple positions and reduce uneven distribution.

![Distributed cache architecture](book-assets/distributed-cache-hld.png)

Consistent hashing does not eliminate hotspots. It balances many keys, not necessarily a single extremely popular key. A hot read key can be replicated into a local near-cache or dedicated replicas. A hot write key is harder because all replicas must agree on the value. One possible technique is key sharding—split an aggregate into sub-keys and combine on read—but it changes the write/read contract and does not suit every value.

## 9.4 Replication choices

**Synchronous replication** acknowledges a write only after replicas confirm it. It improves the chance that a successful write is available after a node failure, but adds network latency and reduces availability during partitions.

**Asynchronous replication** acknowledges after the primary accepts the write and copies it later. It offers lower write latency but can lose the newest writes during primary failure. Replicas can lag, so stale reads are possible.

**Peer-to-peer replication** distributes responsibility and may avoid a single primary, but adds conflict resolution, versioning and read-repair complexity. The choice should follow the consistency contract, not a generic preference for peer-to-peer architecture.

## 9.5 Hot keys and read scaling

A hot read key can saturate one cache shard even when the cluster has ample aggregate capacity. Options include:

- Replicate the key onto several nodes and route reads among them.
- Place a small local cache in front of the distributed cache with a short TTL.
- Use request coalescing so concurrent misses trigger only one backing-store lookup.
- Add per-key admission control or load shedding for abusive traffic.

Hot writes cannot be fixed by read replication. Splitting a counter into many sub-counters can distribute increments, then sum them during reads or periodic rollup. This is suitable for approximate counters or systems that tolerate delayed aggregation; it is not a drop-in replacement for a single strongly consistent value.

**Failure cases:** cache loss should lead to a controlled increase in backing-store traffic, not a thundering herd; use TTL jitter, request coalescing and rate limits. A stale cache invalidation message may resurrect data unless versions or ordering are considered. Cache keys should include tenant and authorization context where data isolation demands it.

**Rule of thumb:** establish the correctness contract, capacity and hot-key distribution first. Then decide between a local cache, a distributed cache, replication, and derived materialized views. More cache nodes do not automatically fix a skewed access pattern.

# 10. Online auction: concurrent bids and live updates {#chapter-10}

An auction is not simply a table containing a current price. It is a contention problem: many users may submit bids at almost the same time, but the system must decide one valid ordering and maintain an authoritative highest bid. At the same time, a large audience may be watching the auction and expect the displayed price to update quickly.

## 10.1 Requirements and invariants

The design in the supplied notes supports sellers creating an item for auction with a starting price and an end time, bidders submitting bids, and viewers seeing the current highest bid. The system must reject bids that are not greater than the current highest bid or arrive after the auction closes. It must retain bid history and publish accepted changes to watchers.

The most important invariant is:

> For one auction, every accepted bid must be valid against the highest bid that preceded it in the auction's authoritative ordering.

The current maximum and the bid history must not disagree. A cached maximum is useful for reads, but it cannot be the authority for accepting a bid.

## 10.2 Entities and APIs

| Entity | Fields | Purpose |
|---|---|---|
| `Item` | item ID, seller ID, description, images, attributes | Describes what is being sold |
| `Auction` | auction ID, item ID, start/end time, starting price, status, highest bid ID/amount, version | Defines the bidding window and current state |
| `Bid` | bid ID, auction ID, bidder ID, amount, accepted time, request ID | Immutable history of each bid attempt accepted by the system |

The notes separate item details from auction details so the item can be enriched or reused independently of auction state. Useful APIs are `POST /auctions`, `POST /auctions/{id}/bids`, and `GET /auctions/{id}`. An idempotency key or client request ID should accompany bid submissions so retries do not create duplicate bids.

## 10.3 The consistency path

![Online auction high-level design](book-assets/auction-hld.png)

A simple design sends the bid request to the Auction API and handles it synchronously in a transaction. The service locks the auction row, reads the current maximum, checks that the auction is open and the new amount is greater, inserts the bid row and updates the auction's current maximum. The transaction commits before the API acknowledges acceptance.

```sql
BEGIN;
SELECT status, end_time, highest_bid_amount, version
FROM auctions
WHERE auction_id = :auction_id
FOR UPDATE;

-- Application verifies OPEN, now() < end_time,
-- and :amount > highest_bid_amount.

INSERT INTO bids(bid_id, auction_id, bidder_id, amount, request_id)
VALUES (:bid_id, :auction_id, :bidder_id, :amount, :request_id);

UPDATE auctions
SET highest_bid_amount = :amount,
    highest_bid_id = :bid_id,
    version = version + 1
WHERE auction_id = :auction_id;
COMMIT;
```

The row lock serializes competing bids for the same auction. Two different auctions can be processed concurrently because they lock different rows. The unique idempotency constraint should also prevent duplicate processing after a network timeout. A compare-and-swap/optimistic-lock alternative can update only when the version or maximum still matches the value previously read; a failed update causes the service to retry validation. Pessimistic locking is easier to explain when one auction is the contention boundary.

A subtle issue is whether the bid service may process bids asynchronously. The Hello Interview design introduces a queue to absorb bursts and protect the persistence layer. If the API says “bid accepted” before the consumer has validated and committed the bid, the user may interpret a merely queued request as a valid bid. Therefore distinguish `RECEIVED` from `ACCEPTED`. The API can return a pending receipt and later publish the result, or it can synchronously wait for authoritative validation while using the queue internally. The contract must not imply acceptance before the transaction commits.

## 10.4 Durability, buffering and ordering

At high burst rates, a queue can buffer requests. Partition the bid topic by `auction_id`, so bids for a single auction are processed in partition order while different auctions are processed in parallel. The queue does not itself establish whether a bid is valid; the database transaction does. Ordering in the queue is an input-ordering decision, while the auction service still enforces the business invariant.
The source gives a scenario of 10 million concurrent auctions with roughly 100 bids per auction over an average week. That is about 140 million bids/day, approximately 1.6K bids/second on average; rounding and a tenfold burst factor produce a rough peak target around 15K bids/second. At that point, a single relational primary may become write-throughput constrained. Sharding by `auction_id` preserves the invariant because all operations for one auction remain on one shard. Reads for an auction are also naturally routed to that shard.

## 10.5 Live updates: polling, long polling, SSE and WebSockets

The simplest viewer periodically polls `GET /auctions/{id}`. It is easy to implement but creates repeated requests when nothing changes. Long polling holds a request open until the bid changes or a timeout occurs; it reduces empty responses, but clients reconnect and servers maintain open requests. Server-Sent Events (SSE) is a natural fit for one-way server-to-browser price updates. WebSockets are appropriate if the client and server need a fully bidirectional channel.

A single SSE server only knows its own connected clients. Once multiple application nodes exist, a bid accepted on node A must reach subscribers connected to node B. Publish an accepted-bid event to a cross-node pub/sub system. Every SSE node receives the event and forwards it to the local connections watching that auction. Treat the event as a notification: the client can reconnect and fetch the authoritative current state if it misses a message.

## 10.6 Failure modes and follow-ups

- **Auction closes while a bid is in flight:** compare against database time in the transaction, not a stale application cache.
- **API times out after commit:** retry with an idempotency key and return the original result.
- **Notification fails after acceptance:** persist an outbox event in the same transaction; delivery retries independently.
- **A user sees an older update after a newer one:** attach an auction version or monotonically increasing bid sequence; clients ignore older versions.
- **A popular auction creates a hot partition:** one auction's strict ordering is inherently serialized. Optimize transaction duration and move unrelated work out of the lock; do not split one auction across shards without redesigning its ordering semantics.
- **Dynamic auction extension:** the end time can be extended on a valid late bid; a scheduled closure job must re-read the authoritative end time before closing the auction.

A useful interview distinction: current price is a projection, accepted bid history is the audit record, and the transaction is the serialization point.

# 11. Distributed job scheduler: durable time-based execution {#chapter-11}

A job scheduler accepts a task and a time or recurrence rule, waits until the due time, and dispatches work to an execution fleet. A production scheduler is not a sleeping thread per job. It is a durable state machine that survives process restarts, tolerates duplicate delivery and handles worker failure.

This chapter deliberately combines two designs in the supplied material: the Hello Interview scheduler, which emphasizes a durable jobs table, a delayed queue and at-least-once worker execution; and the earlier discussion from your own design exploration, which converged on Postgres plus a transactional outbox and a queue such as SQS. The latter is the canonical architecture here. The alternatives remain useful and are called out where they differ.

## 11.1 Requirements and execution model

A job contains what to run (`task_id` or handler name), when to run (immediately, a specific timestamp or a recurrence), and the parameters. Users need to inspect job/execution status. The design scenario discusses roughly 10,000 jobs per second and execution within about two seconds of the scheduled time, plus at-least-once execution.

Separate the recurring job definition from an individual execution:

| Entity | Important fields | Meaning |
|---|---|---|
| `Job` | `job_id`, tenant, task type, payload, schedule, enabled, next_run_at | User's durable schedule definition |
| `Execution` | `execution_id`, `job_id`, scheduled_for, state, attempt, lease_until, worker_id, result/error | One occurrence of a job |
| `Outbox` | `event_id`, aggregate ID, event type, payload, created_at, published_at | Durable dispatch intent committed with business state |

A recurring job may produce many executions. This avoids overwriting the history of prior runs when the next occurrence becomes due.

## 11.2 Recommended architecture

![Distributed job scheduler high-level design](book-assets/scheduler-hld.png)

**Create/update path:** the API validates the schedule and writes the `Job` row transactionally. A scheduler/materializer identifies due occurrences and creates `Execution` rows plus corresponding outbox events in the same database transaction. An outbox publisher reads unpublished rows and sends messages to the queue. After a successful send, it marks the outbox row published. If the publisher crashes between send and mark, it may publish the same event again; the consumer must be idempotent.

**Dispatch path:** a queue message identifies an execution. A worker receives it, claims or transitions the execution to `RUNNING`, executes the task and records success/failure. The queue decouples scheduling from execution capacity. It does not make the job execute exactly once.

## 11.3 Materializing future work

There are two broad approaches:

- **Queue all future jobs with a delay.** This is simple for short bounded delays, but many queues impose maximum delay horizons. Long-lived schedules and recurrence changes become awkward.
- **Use a rolling horizon.** Persist all schedule definitions, but materialize only occurrences within a bounded future interval (for example, next several minutes or hours). A scheduler keeps the horizon filled. This avoids a massive delayed queue and allows schedule edits to affect not-yet-materialized occurrences.

The rolling-horizon worker needs concurrency control. It can claim candidate jobs in batches using `FOR UPDATE SKIP LOCKED` so multiple schedulers do not materialize the same occurrence. Use a unique constraint such as `(job_id, scheduled_for)` to provide a final idempotency barrier. A recurrence engine must define timezone and daylight-saving semantics; “every day at 09:00” should usually mean local wall time in an explicit IANA timezone, not every 24 hours in UTC.

## 11.4 Due-time precision and queue choices

The scheduler should claim only due executions and publish them promptly. A database polling loop is often sufficient at modest throughput; index `next_run_at` and claim small batches. At higher throughput, a time-bucketed index or sorted-set/priority structure can reduce scans. Redis sorted sets can provide efficient in-memory ordering but require persistence/replication and recovery design. SQS delayed messages simplify queue distribution but are not a substitute for a durable schedule database or arbitrary long-term recurrence.

Keep two timestamps distinct: `scheduled_for` (when the user intended the job to run) and `started_at` (when a worker actually began). The scheduler's lateness is `started_at - scheduled_for`. This metric is more meaningful than queue depth alone.

## 11.5 At-least-once execution, retry and idempotency

A message can be delivered more than once. A worker may perform the side effect and crash before acknowledging the queue message. The queue then redelivers it. Exactly-once execution across an arbitrary external side effect is generally not something the scheduler can guarantee by itself.

Use a stable `execution_id` as the idempotency key. The task handler should either make the effect naturally idempotent (set a value to a target state rather than increment blindly), or record a deduplication/side-effect row in the same transaction as the effect. For external calls, propagate the idempotency key to the downstream provider when supported.

Retry transient failures with exponential backoff and jitter. Permanent validation errors should fail without repeated attempts. After a configured attempt budget, move the execution to a terminal failure state and retain the error. A dead-letter queue is useful for inspection and controlled replay; it is not the primary job database.

## 11.6 Worker liveness: visibility timeout and leases

With a queue visibility timeout, a message becomes temporarily invisible after receipt. The worker deletes it only after success. If it crashes, the timeout expires and another worker can receive it. Long-running work needs heartbeat/visibility extension. A separate database lease can do something similar: record `worker_id` and `lease_until`, and allow another worker to reclaim after expiry.

Leases do not prevent the old worker from waking after a network pause and continuing to perform an external side effect. Use fencing versions when the downstream resource can enforce them, and use idempotency keys even when a lease exists.

## 11.7 Status state machine and observability

An execution can move through `SCHEDULED → QUEUED → RUNNING → SUCCEEDED`. Failures may move to `RETRY_WAIT → QUEUED` or terminal `FAILED`; cancelled executions should have explicit semantics. Transitions should be conditional on the current state/version so late duplicate messages cannot move a terminal execution backward.

Track scheduling lag, queue age, worker utilization, execution duration, retry count, lease expirations, dead-letter count and per-tenant throughput. Apply tenant quotas and priority classes so one noisy customer cannot monopolize the fleet.

**When to add complexity:** start with a relational schedule store and a simple due-work poller. Add delayed queues, time buckets, multiple scheduler shards or separate priority queues only after the expected timing precision and throughput justify them.

# 12. News aggregator: collection, normalization and personalized feeds {#chapter-12}

A news aggregator reads from thousands of publishers and presents a coherent chronological feed. Its ingestion path is mostly asynchronous and write-heavy; its user-facing feed path is read-heavy and bursty. Breaking news creates a special hot-content pattern in which millions of readers may request nearly identical data at once.

## 12.1 Core entities and boundaries

| Entity | Fields | Purpose |
|---|---|---|
| `Publisher` | publisher ID, domain, feed URL, polling policy, trust metadata | Source registry |
| `Article` | article ID, publisher ID, canonical URL, title, summary, published_at, fetched_at, media refs, categories | Normalized story metadata |
| `UserPreference` | user ID, followed publishers/topics, locale | Personalization inputs |
| `SavedArticle` | user ID, article ID, saved_at | Optional saved-for-later feature |

The base requirement is to collect articles, show an aggregated feed and redirect readers to the original publisher for the full article. Personalization and saved articles are follow-ups. The notes emphasize availability, sub-200ms read aspirations and article freshness within roughly 30 minutes of publication as scenario goals.

## 12.2 Ingestion pipeline

![News aggregator high-level design](book-assets/news-aggregator-hld.png)

Publisher collection can use RSS/Atom polling, publisher webhooks, or carefully controlled crawling. A robust system combines push notifications where available with fallback polling. A poll scheduler applies publisher-specific frequency and backoff. Workers fetch feeds/pages, normalize dates and URLs, extract metadata, resolve canonical URLs and deduplicate stories.

Do not assume every publisher follows feed conventions correctly. Parsing must handle malformed XML, timezones, missing publication times and transient failures. Deduplication can combine canonical URL normalization, publisher IDs, content fingerprints and near-duplicate similarity. Exact deduplication should remain deterministic; fuzzy duplicate detection may need a review or merge policy because wire stories are intentionally repeated across publishers.

Store article metadata in a database and large images/video in object storage. A search index may support category and text discovery. The ingestion pipeline should be resilient to one publisher being down; a publisher failure should not halt the entire feed.

## 12.3 Feed pagination

The simple design in the source starts with page-number plus offset/limit. It is easy to describe but becomes inefficient for deep pages, and inserts during scrolling can cause duplicates or skipped articles. Cursor pagination is preferable: sort by a stable tuple such as `(published_at DESC, article_id DESC)` and ask for rows strictly below the last returned tuple. The cursor encodes both fields.

For personalized feeds, the cursor may also need a ranking/version boundary so the result set does not shift unpredictably between pages. A snapshot or time cutoff can ensure a user scrolling through one session sees a stable slice, while new stories appear after refresh.

## 12.4 Low-latency feed reads and cache strategy

The simplest read path queries the article store by publication time and filters categories. As usage grows, precompute hot feed segments, cache the newest pages in Redis and use a CDN for static media. Cache keys should contain relevant filters and locale. A cached feed can be updated from CDC events or invalidated when new articles are indexed.

Caching every personalized page can create large cardinality. Better candidates are shared category feeds, publisher feeds, trending article lists and the first page of a user feed with common preference patterns. Personalized ranking can be applied to a bounded candidate set. The cache is an optimization; if it is unavailable, fall back to a bounded database/search query and shed optional personalization work rather than letting an outage cascade.

## 12.5 Freshness and breaking-news spikes

To keep publication-to-feed latency bounded, poll active publishers more frequently, use webhooks where available, and prioritize sources with recent activity or high user interest. Intelligent crawling should respect publisher rules and rate limits. Use exponential backoff for failing sources. A publisher webhook is a hint and should not be treated as a complete replacement for periodic reconciliation.

Breaking news can create a sudden hot key. Cache the normalized story and its shared feed entry at the edge; use request coalescing to prevent a cache miss from triggering thousands of identical database queries. Precompute category feeds. Scale the feed service horizontally, but check the database and cache as well—more API nodes can intensify a shared downstream bottleneck.

## 12.6 Security and quality

Crawler URLs are untrusted input. Protect against SSRF by rejecting private/loopback/link-local addresses, validating DNS resolution and redirects, restricting protocols and ports, and controlling outbound network access. Limit response size, parsing time and redirect depth. Store the source URL separately from the canonicalized URL; only redirect users to validated HTTP(S) publisher destinations.

**Personalization follow-up:** build candidate generation from followed publishers, categories, locale and reading behavior; rank candidates with freshness, relevance and diversity; apply user blocks and content policy filters; then paginate over a stable ranked snapshot. Keep the initial chronological design as a clear baseline rather than jumping immediately into an ML recommendation platform.

# 13. Payment platform: intents, attempts, auditability and webhooks {#chapter-13}

Payments are a distributed transaction across systems that cannot share a database transaction: the merchant application, payment service, card network/acquirer and often an issuing bank. A database commit cannot atomically include a remote card authorization. The system therefore needs explicit states, durable records, reconciliation and idempotency.

## 13.1 Requirements and domain model

The supplied design supports merchants initiating a payment, customers paying with a credit/debit card, and both parties receiving status updates. Security, durability, auditability and high transaction volume (the notes discuss 10,000+ TPS as a scale follow-up) are central concerns. A payment interface should not store raw card credentials unless it is deliberately operating within the corresponding compliance scope; tokenization or a provider-hosted field/iframe can keep sensitive card data out of the application backend.

Separate an intent from an attempt:

| Entity | Purpose |
|---|---|
| `PaymentIntent` | Merchant's request to collect a specified amount and currency from a customer for an order |
| `PaymentAttempt` | One authorization/capture attempt against an external provider |
| `LedgerEntry` | Immutable accounting movement; debit/credit semantics and balancing rules |
| `IdempotencyRecord` | Maps a client idempotency key to the original request/result |
| `OutboxEvent` | Durable notification to downstream consumers |
| `WebhookDelivery` | Endpoint, event ID, attempt count, next retry and delivery outcome |

A failed attempt does not necessarily mean the intent is permanently failed; a customer may retry with another payment method. Amounts must be represented in integer minor units plus a currency code, not binary floating point.

## 13.2 Payment flow and state machine

![Payment platform high-level design](book-assets/payment-hld.png)

![Payment lifecycle](book-assets/payment-state.png)

The merchant creates an intent with a stable idempotency key. The service authenticates the merchant, validates amount/currency and order reference, stores the intent, then returns a client secret or redirect token. The browser collects payment details through a provider-controlled or tokenized component. The backend creates a payment attempt and calls the provider. The external response may be immediate, declined, requires additional customer action, or time out with an unknown outcome.

Do not hold a database transaction open while waiting for the external provider. Persist the attempt as `PROCESSING`, send the request with a provider idempotency key, and transition the record when the response or verified webhook arrives. If the call times out, do not blindly create a new attempt: query the provider using the same idempotency reference or await a webhook/reconciliation result.

Potential states include `REQUIRES_PAYMENT_METHOD`, `REQUIRES_ACTION`, `PROCESSING`, `AUTHORIZED`, `CAPTURED`, `FAILED`, `CANCELLED` and `REFUNDED`. The exact state machine depends on whether authorization and capture are separate. State transitions must be validated and recorded with timestamps and provider references.

## 13.3 Financial integrity and audit trail

A payment status table answers the current state; it is not necessarily a ledger. An append-only ledger records financial movements and should maintain balancing invariants. If an entry must be corrected, create a reversing or compensating entry rather than editing history. The exact chart of accounts and settlement model are product-specific and not fully specified in the source notes, so this chapter does not invent a universal ledger schema.

Every external interaction should carry a correlation ID, merchant reference, provider reference and idempotency key. Reconciliation jobs compare local attempts and ledger state with provider settlement/transaction reports. This is essential for cases where a webhook is delayed, lost or duplicated, or the process crashes after the provider succeeds but before local state is updated.

## 13.4 Outbox, CDC and webhook delivery

When the payment state commits, write an outbox row in the same database transaction. A publisher streams or polls outbox events and places them on Kafka or another queue. Consumers update analytics, order state, risk systems and merchant webhooks. This avoids the dual-write gap in which the database commit succeeds but event publication fails.

Webhook delivery is at-least-once. Sign each webhook payload, include a stable event ID and retry with exponential backoff. Consumers should deduplicate by event ID and tolerate delivery order differences. Persist delivery attempts and provide a replay mechanism. A successful HTTP response means the receiver acknowledged the event, not necessarily that its downstream business process completed.

## 13.5 Scaling without losing correctness

At high throughput, horizontally scale stateless API nodes, use partitioned queues, connection pools, carefully designed indexes and idempotent consumers. Partitioning should preserve the consistency boundary—often the payment intent or merchant account. Avoid adding a queue simply because the TPS number looks large; establish transaction complexity, lock contention, index write amplification and latency before choosing sharding.

**Security checklist:** use TLS, authenticate merchants with scoped credentials, rotate secrets, tokenize card data, verify provider webhooks, prevent replay, enforce request size/rate limits, avoid logging PAN/CVV/secrets, encrypt sensitive stored fields, and separate operational access from customer data access.

**Failure scenarios to rehearse:** provider timeout after authorization, duplicate webhook, webhook before synchronous API response, worker crash after ledger commit, retry with the same idempotency key but different payload, out-of-order status events, and provider settlement disagreeing with local state.

# 14. ChatGPT-style application: conversations and streamed generation {#chapter-14}

This design treats the language model as a black-box inference service. The system-design problem is the product infrastructure around it: durable conversations, low time-to-first-token, smooth streaming, GPU admission control, fair scheduling and bounded context cost. It does not attempt to design or train the model itself.

## 14.1 Requirements and SLOs

The supplied notes scope the system to text prompts and text responses. Users can create chats, send prompts, receive generated responses, browse previous chats and resume a conversation with context. Editing/branching messages, images/audio/video, tools, web browsing and cross-chat memory are outside the first design.

The target constraints in the source are unusually instructive: time-to-first-token (TTFT) around 500 ms, a response potentially taking up to 30 seconds, roughly 200 million daily active users, an illustrative peak of 20,000 prompts per second and 120,000 concurrent streams. The system prioritizes availability and responsiveness over strong synchronization of every chat read. The final assistant message must persist; every individual streamed token need not be durably stored.

TTFT and total completion time are separate metrics. A response that finishes in 10 seconds but shows a blank screen for 5 seconds feels slower than one that begins streaming quickly and completes in 15 seconds.

## 14.2 Data model and APIs

| Entity | Important fields | Purpose |
|---|---|---|
| `User` | user ID, tier, quota metadata | Identity and service priority |
| `Chat` | chat ID, owner ID, title, created/updated time | Conversation container |
| `Message` | message ID, chat ID, role, content, token count, created time | Durable user/assistant turns |
| `Generation` (or `Run`) | run ID, chat ID, input message ID, status, worker, started/finished time, cancellation state | One in-flight model generation |

The API surface can remain compact:

```http
POST /chats                         -> { chatId }
POST /chats/{chatId}/messages       -> { runId } + Server-Sent Events stream
GET  /chats?cursor=...&limit=...    -> Chat[]
GET  /chats/{chatId}/messages?...   -> Message[]
POST /chats/{chatId}/runs/{runId}/cancel
GET  /chats/{chatId}/runs/{runId}/stream
```

Do not accept a caller-supplied `userId` as proof of ownership. Derive identity from the authenticated session/JWT and authorize that the chat belongs to the authenticated principal. Cursor pagination matters because power users may have thousands of chats and a single chat may contain thousands of messages.

## 14.3 First working design, then the scaling design

![Chat application and inference architecture](book-assets/chatgpt-hld.png)

The minimal system has a Web Client, API Gateway, stateless Chat Service, Postgres and an Inference Service. The Chat Service writes the user's prompt, passes the prompt plus conversation context to inference, stores the completed assistant message and returns it. This proves the functional shape but creates a long synchronous request and has no admission control. It fails the TTFT goal and makes expensive GPU workers directly exposed to arbitrary request bursts.

The design evolves by separating the cheap chat/control plane from GPU execution. The Chat Service persists the user message and a `Generation` row, then queues or dispatches the run to a scheduler. The scheduler applies quotas and tier-aware fair sharing, selects an inference pool, and assigns the run to a GPU worker. The worker streams output through a stream relay to the client. The final message and terminal run state are persisted when generation finishes.

The control plane should not hold scarce GPU capacity while waiting for slow database calls or user connections. Conversely, the inference worker should not be responsible for listing chats, pagination or user authorization.

## 14.4 Why Server-Sent Events fit

For a text response, the main data flow is server-to-client. SSE provides a unidirectional stream over HTTP, with browser support and reconnection behavior. A normal HTTP request creates the run and the SSE response emits token chunks or chunk events. The stream should include a run ID and monotonically increasing sequence or event ID, so a reconnecting client can request events after the last one it saw.

A robust streaming flow is:

1. Persist the user message and create a `Generation` row in `QUEUED` state.
2. Return a run identifier and open or establish an SSE stream.
3. Scheduler admits the run and assigns it to a worker.
4. The worker emits token chunks to a stream channel keyed by run ID.
5. A stream relay forwards chunks to connected clients and may retain a short replay buffer or sequence cursor.
6. On completion, persist the final assistant message and mark the run `COMPLETED`.
7. If the browser disconnects, generation can continue; reconnect by run ID or fetch the final persisted message later.

A dropped TCP connection is not equivalent to a user pressing Stop. The model may continue generating after a browser tab closes. This decouples execution lifetime from one network connection.

## 14.5 GPU scheduling and admission control

GPU capacity is the scarce resource. A request scheduler needs more than round-robin balancing. Requests have different prompt lengths, output limits and expected compute cost. Users also belong to service tiers. A fair scheduler can combine per-user concurrency limits, token budgets, weighted queues, deficit round-robin or weighted fair queuing, and global admission control.

When capacity is exhausted, options include queueing within a bounded wait budget, returning a retryable overload response, routing to a smaller/cheaper model, or applying tier-based priority. An unbounded queue hides overload and creates a large tail-latency spike. Fairness means one heavy user cannot monopolize all available decode slots merely by issuing many long prompts.

Continuous batching improves GPU utilization. Instead of waiting for every sequence in a fixed batch to finish, the inference server removes completed sequences and inserts newly admitted ones into available slots. This keeps the GPU busy despite variable response lengths. Batch policy still trades latency against throughput: waiting to form a batch may improve efficiency but worsen TTFT.

## 14.6 Durable run state and cancellation

A run state machine can be:

`QUEUED → ADMITTED → RUNNING → COMPLETED`

with branches to `REJECTED`, `CANCEL_REQUESTED`, `CANCELLED` and `FAILED`. State updates should be conditional, versioned and idempotent. A cancellation endpoint writes a durable cancellation request and publishes a control signal keyed by run ID. The worker checks the signal between decode steps/batches and releases the sequence and GPU memory when it can safely stop.

Persist the user's prompt before queuing so it survives a Chat Service crash. Persist the final assistant message when complete. The source design deliberately does not require every token chunk to be stored durably; that would add write amplification and latency. If resumable streaming is required, a bounded replay buffer/stream log can support reconnect without treating every emitted token as a permanent chat message.

## 14.7 Context growth and inference cost

Replaying the entire transcript each turn is a simple baseline but input tokens and prefill cost grow with chat length. Keeping only the latest N turns bounds cost but makes the assistant forget older details. A more balanced approach uses:

- A stable prefix and inference KV/prefix caching when repeated context remains unchanged.
- A rolling summary of older turns plus the newest turns verbatim.
- Retrieval of relevant older facts for a new prompt when needed.
- Model routing for simpler tasks and shorter context budgets for lower service tiers.

Prefix caching reuses model intermediate state only when the relevant prefix is identical and the serving stack can route to a worker holding that cache. It is not durable conversation storage. Worker memory is finite and cached prefixes can be evicted. If the summary is rewritten too often, it invalidates a previously reusable prefix; therefore, summary cadence is a performance and quality decision.

Summarization is lossy. A strong design preserves recent exact turns and important durable facts, and accepts some compression of older context. The product should also expose context limitations clearly rather than silently discarding important history.

**Further deep dives:** model parallelism, speculative decoding, response caching, moderation of streamed output, cross-chat memory retrieval, multimodal input, data residency and abuse controls. These are explicitly beyond the first design scope.

# 15. Google Docs: collaborative editing with OT and CRDT trade-offs {#chapter-15}

Collaborative editing is a concurrency problem disguised as a text editor. Multiple clients maintain local copies of a document and generate edits based on the version they currently see. The system must ensure that all connected clients converge on one logical document without dropping legitimate concurrent changes.

The supplied Hello Interview notes are detailed here, so this chapter follows their core OT-based design and preserves CRDT as an alternative rather than combining both into one architecture.

## 15.1 Requirements and entities

The baseline supports creating documents, concurrent edits, real-time propagation, and showing collaborator presence/cursors. It assumes simple text and defers sophisticated document structure, permissions and document version history. The scenario targets millions of concurrent users across billions of documents, less than 100 concurrent editors per document, under 100 ms update latency and durable document state across server restarts.

Entities:

- `Document`: stable document ID and metadata.
- `Editor`: user connected to and editing a document.
- `Edit`: an operation such as insert or delete, associated with a client version/operation ID.
- `Cursor/Presence`: transient position and connection state for a currently connected user.

The cap on concurrent editors per document is important: it bounds contention on one logical document, while the system can still serve a very large total number of documents and viewers.

## 15.2 APIs and real-time protocol

`POST /docs` creates document metadata and returns a `docId`. A client then upgrades to a WebSocket at `/docs/{docId}`. Client messages include insert, delete and cursor/presence updates. Server messages include transformed operations, acknowledgments, collaborator presence changes and errors/resync requests.

A WebSocket is appropriate because the collaboration session is bidirectional. A traditional REST request can create or list documents, but continuous low-latency edits and cursor updates need an ongoing channel.

## 15.3 Why full-document snapshots fail

Sending the entire document on every keystroke is inefficient: each small change transfers the whole text. More importantly, concurrent full-document replacements cause last-write-wins data loss. If one editor adds text while another removes punctuation, whichever snapshot arrives last overwrites the other editor's change.

Sending only operations reduces bandwidth, but positional edits still have context. Suppose both clients start with `Hello!`. Client A inserts `, world` at offset 5. Client B deletes the exclamation mark at offset 5 or 6 based on its local state. If A's insertion is applied first, B's original position may now refer to the comma or a different character. A bare `(position, operation)` is not enough; the operation must be interpreted relative to intervening edits.

## 15.4 Operational Transformation

OT transforms an operation against operations that have already been applied so that it retains its intended effect. A central document server defines the authoritative sequence of accepted operations. If A's insert is committed before B's delete, the server transforms B's delete position to account for A's insertion, then applies the transformed operation. The transformed form is also propagated to clients.

![Operational transformation illustration](book-assets/ot-transform.png)

The server maintains an operation ordering/version. Clients optimistically apply their own edits locally for responsiveness, then reconcile when the server acknowledges and broadcasts operations. Because a client may have applied a local operation before receiving a remote operation, OT is required on both server and client sides to reconcile different perceived orderings.

The source design uses a central server because the concurrent-editor limit is bounded and the desired text-editing semantics benefit from one authoritative operation order. It stores operations in an append-oriented database, with `document_id` as the partition key and server-assigned ordering/version information for replay. A Cassandra-style store is proposed in the source for this append-heavy log, but a production implementation must also specify partition limits, ordering keys, retention and recovery behavior.

## 15.5 CRDT alternative

A Conflict-free Replicated Data Type represents edits so that operations can be merged in different orders and still converge. Text CRDTs often assign stable identifiers to inserted elements rather than relying only on mutable offsets, and keep tombstones or equivalent deletion metadata so concurrent edits can refer to stable positions.

CRDTs can work well for offline editing and peer-to-peer synchronization because replicas can exchange operations and converge without one central sequencer. The costs include metadata growth, tombstone/garbage-collection complexity, more expensive data structures and subtle ordering semantics. Different CRDT implementations make different trade-offs; “CRDT” is a family of algorithms, not one universal representation.

The source's chosen design is OT. CRDT is kept as the alternate when offline-first or peer-to-peer behavior is a dominant requirement. Do not claim that one is always better: the choice depends on collaboration topology, offline support, memory budget, operation semantics and implementation maturity.

## 15.6 Loading, persistence and presence

When the first editor connects, the Document Service loads a snapshot plus operations after the snapshot version. After a new operation is validated and transformed, it is durably recorded before acknowledgment. The service then broadcasts it to connected clients for that document.

Presence and cursor data are ephemeral. They can be kept in the Document Service's memory and broadcast over the same WebSocket. When the socket disconnects or a heartbeat expires, remove the user from the active presence set. Do not store transient cursor positions as durable document edits.

![Google Docs HLD](book-assets/google-docs-hld.png)

## 15.7 Scaling the WebSocket fleet

A single Document Service cannot host millions of connections and is a single point of failure. The source proposes assigning each document to one server using consistent hashing on `document_id`, with ZooKeeper maintaining membership/ring configuration. A client may first reach any server; if it is not the owner, it is redirected to the responsible node, then the HTTP connection upgrades to WebSocket.

This co-locates all active editors for a document and simplifies broadcast and operation ordering. It also creates rebalancing complexity: changing membership can require connections to reconnect, active document state to transfer, and old/new ring views to be coordinated. During transition, the system must avoid two owners accepting conflicting operation sequences. The server should use an epoch or ownership generation and reject stale owners.

An alternative is to terminate WebSockets at edge gateways and route internal events through a document-owner service or pub/sub fabric. This keeps other services stateless but introduces cross-node fanout. The key diagram question is how an internal service pushes to the correct set of live client sockets—not merely how clients send messages to servers.

## 15.8 Snapshotting and compaction

If every keystroke remains in the operation log forever, loading an old document becomes slower and storage grows. Periodically compact operations into a snapshot. A safe strategy is:

1. Read a stable operation range through version N.
2. Build a snapshot representing the document state after N.
3. Write the snapshot under a new document version.
4. Atomically flip the document metadata pointer to the new version.
5. Retain old operations/snapshots until no reader or active owner needs them; then garbage-collect according to the retention/versioning policy.

The source presents two options: a separate compaction service coordinated through a document-version pointer, or compaction by the Document Service when the document becomes idle. The former can operate independently but needs orchestration and careful concurrency control. The latter has local ownership context but may consume CPU and hurt tail latency; compaction can be offloaded to a lower-priority process. Whichever is chosen, never delete the old operation history before the new snapshot is durably written and made visible.

**Unresolved extensions:** highly scalable read-only mode, full version history, memory reclamation, offline merge and richer structured document operations. They are distinct design problems and should be added only when requirements demand them.

# 16. Metrics monitoring: ingestion, time-series queries and alerting {#chapter-16}

A monitoring platform collects measurements from a large fleet, stores them as time series, serves dashboard queries and evaluates alerts. Unlike a typical CRUD service, its ingest path may be continuous and much larger than the interactive query rate. The same data serves two different product needs: dashboards can be eventually consistent, while alert evaluation must be timely and reliable.

## 16.1 Scale and requirements

The supplied notes use 500,000 monitored servers, each emitting 100 samples every 10 seconds:


\[R = 500{,}000 \times 100 / 10 = 5{,}000{,}000\] samples/second.

At 100–200 bytes per sample, raw input is roughly 500 MB/s–1 GB/s before compression, replication and indexing. At this scale, even small per-event overheads matter. Dashboards should query ranges spanning days or weeks within seconds; alerts should fire within roughly one minute of an underlying condition; the system must tolerate late and out-of-order samples.

## 16.2 Data model and cardinality

A `Metric` has a name, timestamp, numeric value and a set of labels. A `Label` is a key/value dimension such as `host=server-1` or `region=us-east`. A `Series` is one unique combination of metric name and label set tracked across time.

Cardinality is the number of distinct series, not the number of labels. Adding a label key does not necessarily multiply the series count; it does so only when it creates additional unique combinations. Labels such as request ID or user ID can cause unbounded or explosive cardinality, which increases index size and memory pressure. Cardinality controls are therefore part of ingestion design, not merely database tuning.

## 16.3 HLD and data flow

![Metrics monitoring architecture](book-assets/metrics-monitoring-hld.png)

1. Agents collect host/process metrics, batch them and attach timestamps/labels.
2. Ingestion endpoints authenticate agents, validate payloads, apply size/rate limits and accept batches.
3. A durable queue or log absorbs bursts and decouples ingestion from storage throughput.
4. Stream processors partition by series/key and compute rollups, rate calculations or alert inputs.
5. A time-series storage layer stores compressed samples and indexes series metadata.
6. Query services plan time-range/label filters, read relevant blocks and apply aggregations/downsampling.
7. Alert evaluators execute rule expressions over windows and feed a notification service.

The first scaling attempt is to add more ingestion service instances, but this does not fix a downstream database that cannot sustain the total write rate. A queue absorbs temporary bursts; it does not create infinite storage throughput. Consumers must be able to catch up, and queue lag becomes a critical saturation signal.

## 16.4 Time-series storage and query path

Samples are naturally partitioned by time and series. Data can be organized into time chunks/blocks, compressed and indexed by series metadata. Recent data may be stored at high resolution; older data can be downsampled to reduce cost. The retention policy should be explicit by resolution and tenant.

A query such as average CPU by region over one hour needs to identify matching series, read their samples for the interval and aggregate them. Index selectivity matters: broad label filters can select millions of series. Query planning should bound time ranges, fanout, points returned and expensive functions. Caches are useful for repeated dashboard queries, but should not become the only path to recent data.

## 16.5 Stream windows, late data and rollups

A stream processor can compute one-minute sums/counts/averages and other mergeable aggregates. Event-time windows make samples appear in the window corresponding to their original timestamps, even when they arrive late. Watermarks determine when windows are considered complete; late-arrival policy must be stated. The pipeline may update a recent window for a grace period and then route very late samples to correction/reconciliation.

Percentiles are not safely averaged from per-host percentiles. Use mergeable sketches such as t-digest or HDR histogram for approximate quantiles, or preserve raw data when exact computation is required. Count-Min Sketch is appropriate for approximate frequency counts/heavy hitters, not arbitrary metrics or precise percentile calculation.

## 16.6 Alert evaluation

Alert rules are queries plus conditions and time-window semantics. An example is “p99 latency exceeds 500 ms for five continuous minutes.” Evaluating every alert independently can repeat the same scan, so a rule scheduler can group queries or reuse rollups. Alert states typically include `OK`, `PENDING`, `FIRING` and `RESOLVED`. The `for` duration prevents transient spikes from firing immediately. Add deduplication keys, grouping and suppression so one host failure does not emit thousands of duplicate notifications.

The source proposes building alerts on the query path because the stated one-minute freshness target may allow periodic evaluation over already-stored metrics. If lower latency or stronger delivery is required, a dedicated stream-processing path may be justified. The choice depends on evaluation SLO, cost and correctness expectations.

## 16.7 Availability and operational controls

Dashboards may tolerate a short lag; alerting cannot silently lose all evaluations. Monitor ingestion acceptance rate, dropped samples, queue lag, late-event rate, series cardinality, storage compaction, query latency, alert evaluation lag and notification retries. Bound label cardinality at ingestion and provide tenant quotas. If one tenant sends malformed or extremely high-cardinality data, isolate or throttle it rather than letting it degrade the entire platform.

**Open implementation choices:** the source notes establish the scale and architecture shape but do not dictate a single production TSDB, partition-key scheme or exact Flink job topology. Those must be chosen against query mix, retention, cardinality, compression and availability requirements.

# Part III — Earlier design discussions and reusable architecture {#part-iii}

# 17. Calendar system: recurrence, overrides, attendees and reminders {#chapter-17}

A calendar is more complicated than a table of events. It must represent one-time events and recurring series, support exceptions to a recurrence, maintain attendee state, answer time-range queries efficiently and dispatch reminders at the right local time. The design from the earlier discussion deliberately separates the canonical write model from a user-oriented read model.

## 17.1 Domain model

The core model contains:

- `EventSeries`: the logical event and recurrence rule. For a one-time event, this can represent a series with one occurrence.
- `EventInstance`: a materialized occurrence with a concrete start/end instant and an occurrence identifier.
- `EventAttendee`: attendee membership and response state (needs action, accepted, declined, tentative).
- `EventOverride`: exception to one occurrence, such as moving only the Tuesday meeting or cancelling one date.
- `Outbox`: durable event publication intent committed with a calendar mutation.
- `UserEventIndex`: denormalized per-user read model for listing events in a date range.
- `NotificationSchedule`: reminder work scheduled for a particular event instance and user.

![Calendar system HLD](book-assets/calendar-hld.png)

A recurring series is not simply many unrelated event rows. It has a stable series ID, a recurrence rule and a timezone. Each occurrence can be derived on demand or materialized into instances for a bounded horizon. The override record refers to the original occurrence identity, even if the occurrence is moved to a different time.

## 17.2 Recurrence and time-zone semantics

Store both the event's IANA timezone (for example `America/New_York`) and the intended local wall-clock rule. Do not assume a recurring “09:00 every Monday” means the same UTC hour year-round; daylight-saving transitions change the UTC offset. Store concrete occurrence start/end as instants once materialized, but retain the timezone and recurrence rule that generated them.

Use half-open intervals `[start, end)` for overlap queries. Two adjacent events where one ends at 10:00 and another starts at 10:00 do not overlap. A query for events visible between `rangeStart` and `rangeEnd` uses `event.start < rangeEnd AND event.end > rangeStart`.

“All instances”, “this occurrence” and “this and following” are different mutation semantics. Editing a single occurrence creates an override. Editing this and following may split the original series into two series at a recurrence boundary. Deleting one instance creates a cancellation override; deleting the whole series disables or deletes the series and its future occurrences.

## 17.3 Write path and read model

The canonical write path updates the series, attendee or override in the primary database and inserts an outbox record in the same transaction. An outbox publisher delivers a change event to consumers. The read-model consumer updates `UserEventIndex` entries for affected users. The notification consumer creates or reschedules reminders.

A materialized user index can be partitioned by `user_id` and ordered by start time. This supports “show my calendar this week” without scanning every event and attendee relation. The primary write tables remain authoritative; the index is a projection that can be rebuilt from canonical data and events.

## 17.4 Reminder scheduling and edits

A reminder is tied to a concrete event instance and attendee. A recurring series can create reminder jobs as instances enter the materialization horizon. When an event moves or is cancelled, the reminder must be rescheduled or cancelled. Use an idempotent identity such as `(event_instance_id, user_id, reminder_offset)` so duplicate outbox deliveries do not create duplicate notifications.

A common mistake is to schedule every reminder years into the future as a queue message. Prefer a bounded scheduling horizon and a durable `NotificationSchedule` table. A scheduler scans due reminders, claims them in batches and hands them to an at-least-once delivery system. The delivery handler checks current event/attendee state before sending, because the schedule may have changed after the reminder was materialized.

## 17.5 Concurrent edits and consistency

Two organizers may edit the same series or attendee list concurrently. Use optimistic versioning on the series or row-level transactions for updates with clear conflict semantics. A stale client can submit `If-Match: version` and receive a conflict instead of silently overwriting newer changes. Event publication should happen only after commit through the outbox; never publish before the database transaction is durable.

**Further design decisions:** shared calendars and ACLs, invitations to external email addresses, free/busy queries, recurring events with complex timezone edge cases, series split semantics, notification fanout, search, and multi-region behavior. The prior discussion focused particularly on the model, recurrence, outbox, read-model consumer and rolling horizon, so those are treated as the baseline here.

# 18. WhatsApp-style messaging: persistence, push delivery and inbox sync {#chapter-18}

The WhatsApp discussion was recovered from screenshots rather than a full transcript. The diagrams and explanation below preserve the visible architecture and explicitly label the areas that are extrapolated.

## 18.1 The central problem

A user sends a message to another user who may be online, offline, or connected to a different Chat Server. The system must persist the message, route it to active recipient sessions, and make it available when the recipient reconnects. WebSocket delivery is a fast notification path, not the durable record of message existence.

![WhatsApp messaging flow recovered from screenshots](book-assets/whatsapp-hld.png)

## 18.2 Durable inbox before push notification

The recovered flow writes a `Message` record and a recipient `Inbox` record before publishing to Pub/Sub. This ordering is the key reliability point:

1. Authenticate sender and validate the conversation/recipient.
2. Persist the message.
3. Persist the recipient's inbox/delivery record.
4. Publish a notification to the recipient's delivery topic.
5. A Chat Server subscribed to that topic forwards the message over WebSocket to the recipient's active session.
6. If the recipient is offline or the notification is missed, the durable inbox is read during reconnect/synchronization.

The database write precedes the ephemeral push. If the Pub/Sub publication fails, the message is not lost because the inbox row already exists. The push can be retried or recovered by a reconciliation process. The screenshots indicate a topic per user and show Chat Servers subscribed to relevant topics, forwarding over WebSocket.

## 18.3 At-most-once Pub/Sub and reconnect

The recovered notes explicitly warn that the Pub/Sub delivery path is at-most-once. A subscriber may miss a notification while disconnected or during a failure. Therefore the design cannot treat “push delivered” as proof that the recipient permanently received the message.

The client tracks the last synchronized message or sequence. On reconnect, it calls an inbox-sync endpoint and asks for messages after that cursor. The server returns durable inbox entries in order. The client deduplicates by message ID, applies messages and advances its cursor only after successful local handling. This closes the gap left by transient Pub/Sub notifications.

A delivery acknowledgment is separate from persistence. A server can observe that it wrote to a socket, but the recipient application may not yet have durably received and displayed the content. Product-level delivery/read receipts require explicit state and semantics; they should not be inferred solely from TCP or WebSocket writes.

## 18.4 What should be durable?

The message body and recipient inbox state are durable. Active socket connections and Pub/Sub subscriptions are ephemeral. The system can reconstruct active delivery subscriptions from session membership. Store message sequence/creation order per conversation or another ordering key; timestamps alone are insufficient if multiple messages share timestamps or clocks differ.

The diagrams do not fully expose group-chat fanout, media delivery, message ordering under multi-device sessions, end-to-end encryption, read receipts or multi-region partitioning. Treat these as follow-up questions, not as claims about the recovered original architecture.

# 19. Rate limiter: algorithms and distributed enforcement {#chapter-19}

A rate limiter controls how frequently a subject can perform an operation. The subject may be a user, API key, IP address, tenant, device or a combination. A correct design begins with the product contract: is the limit an exact number in a fixed period, a smoothed average, or a burst budget?

![Distributed rate limiter architecture](book-assets/rate-limiter-hld.png)

## 19.1 Algorithm choices

**Fixed window counter.** Store a count for `(subject, windowStart)`. It is cheap and easy, but permits boundary bursts: a user may consume the full allowance at the end of one window and immediately consume another full allowance at the next boundary.

**Sliding-window log.** Store timestamps of recent requests and count those inside the last interval. It is accurate but memory- and write-intensive because each request creates a timestamp entry.

**Sliding-window counter.** Approximate the sliding count using current and previous window counts weighted by overlap. It avoids storing every timestamp and smooths the fixed-window boundary, at the cost of approximation.

**Token bucket.** Tokens refill at a steady rate up to a maximum capacity. Each request consumes a token. This allows controlled bursts while bounding the long-term average. The state is `(tokens, lastRefillTime)`; updates must be atomic in a distributed implementation.

**Leaky bucket.** Requests are admitted into a queue or shaped at a fixed processing rate. It smooths bursts but can add delay and needs an explicit overflow policy.

## 19.2 Distributed implementation

A per-process in-memory limiter is not globally correct when traffic is distributed over multiple API nodes. A shared Redis key can hold the state, but a `GET` followed by a separate `SET` is race-prone. Use a Lua script or another atomic operation to read the current state, compute refill/count, make the decision and write the new state as one critical section.

The Redis key should encode the policy and tenant boundary, e.g. `rl:{tenantId}:{route}:{userId}`. TTL cleanup prevents old windows from accumulating forever. For token bucket, calculate elapsed time from a trusted server-side timestamp and clamp at capacity. Consider clock behavior and script execution consistency across failover.

## 19.3 Failure policy and fairness

When the limiter store is unavailable, choose fail-open or fail-closed deliberately. Fail-open protects availability but may permit abuse or cost spikes. Fail-closed protects downstream capacity but can reject legitimate traffic during a Redis outage. A common compromise is local emergency limits plus a global shared limiter for normal enforcement.

Return a clear HTTP 429 with retry metadata. Distinguish rate limiting from concurrency limiting: an endpoint may have a moderate requests-per-minute limit but still need to cap in-flight expensive operations. For multi-tenant platforms, combine per-user limits with tenant-wide budgets and weighted service tiers.

**Interview checklist:** policy key, algorithm, atomicity, shared state, TTL, boundary behavior, burst semantics, hot key handling, degraded mode, tenant fairness and observability.

# 20. LinkedIn architecture notebook: typeahead, top-K, graph and moderation {#chapter-20}

This chapter collects several LinkedIn prompts from the earlier saved interview notes. The exact original diagrams and all final design decisions were not recovered, so each topic is presented as a design notebook with known requirements and a structured set of choices rather than a fabricated “official” architecture.

## 20.1 Typeahead search for people and companies

![LinkedIn typeahead, graph filtering, trending aggregation and moderation boundaries](book-assets/linkedin-architecture-notebook.png)


The recovered prompt describes prefix suggestions for people and companies, with results constrained to first- and second-degree relationships. The hard part is not merely finding strings with a prefix; it is combining prefix retrieval with graph proximity and ranking at interactive latency.

A reasonable design separates candidate retrieval from relationship filtering/ranking. Maintain an autocomplete index for names and identifiers. For a query prefix, retrieve a bounded set of candidates. In parallel or as a second stage, obtain the viewer's first-degree connections and their connections, then label candidates by degree and apply visibility/privacy rules. Merge people and company result types with a stable rank. A very broad prefix should have strict candidate limits and cache behavior to avoid scanning a huge namespace.

The data structures may include trie/FST or edge-ngram indexes for prefixes, a social graph adjacency store for connection lookup, and a cache of the viewer's nearby graph neighborhood. The exact storage topology was not present in the recovered prompt. Do not claim that the original design selected one of these structures.

## 20.2 Top-K shared URLs and trending articles

The earlier notes mention tracking URL share counts in time buckets, asynchronous ingestion, caching and analytics storage. A typical design ingests share events, normalizes URLs to canonical identities, increments per-URL counts in time buckets, and computes top-K results for a requested interval.

For a short time horizon, an in-memory heap can maintain top-K for a shard or window. At larger scale, aggregate partial counts by `(urlId, bucket)` and merge them. Count-Min Sketch can estimate heavy hitters with bounded memory, but it is approximate; candidate URLs can then be verified using exact counters. Store exact long-term counts in a durable analytics store. Separate “most shared overall” from “currently trending”: the latter needs a decaying or windowed count, otherwise old popular content dominates.

## 20.3 Social graph degrees

The recovered notes mention zero-/first-/second-/third-degree queries and bidirectional BFS. A first-degree query is an adjacency lookup; second-degree candidates are neighbors-of-neighbors with de-duplication and privacy filters. Third-degree expansion can grow rapidly, so the system should bound candidate growth, apply early filters and use cached graph neighborhoods or precomputed degree labels where justified.

Bidirectional BFS can reduce search work for a path-existence query between two people by expanding from both endpoints. It is not automatically the best method for “show me all second-degree connections,” which is a bounded neighborhood enumeration problem. Clarify the API before selecting a graph algorithm.

## 20.4 Content moderation and policy enforcement

The recovered prompt asks for a LinkedIn content moderation/policy system, but the detailed final design was not present. A sound interview decomposition would include content submission, synchronous cheap checks, asynchronous deep classifiers/human review, policy decision state, visibility enforcement and appeals/audit logs. The system must distinguish “not yet reviewed,” “allowed,” “limited distribution,” “removed” and “appealed” states. Store policy decisions with model/rule version and evidence so that content can be re-evaluated when policy changes. This is a reconstructed design checklist, not an exact recovered answer.

# 21. Metrics aggregation and monitoring output correctness {#chapter-21}

The earlier discussions contained two distinct prompts that should not be collapsed into the general Metrics Monitoring chapter.

## 21.1 Strongly consistent aggregation over the last ten minutes

The recovered prompt explicitly emphasizes a strongly consistent aggregation over a rolling ten-minute horizon. The exact source transcript did not preserve the complete consistency protocol or final architecture. Therefore, the design must begin with questions: Is the aggregation over event time or processing time? Are late events accepted? Does every read need a linearizable answer? Is the aggregation a count/sum/average or a non-invertible statistic? What is the write rate and number of keys?

For additive aggregates, maintain bucketed counters and an exact rolling total with transactional updates or a single ordered partition per key. When a bucket leaves the ten-minute horizon, subtract its contribution. For duplicate-safe event ingestion, use an event ID and ensure each event contributes once. If the requirement is linearizable across concurrent writers and readers, all operations for a key need a serialization mechanism; merely reading asynchronously updated per-minute aggregates is not strongly consistent.

This is an expanded design path, not a claim about the missing original solution. The point to carry forward is that “last ten minutes” needs a precise boundary rule and that exact rolling subtraction is easy for sum/count but more complex for median or percentile.

## 21.2 Detecting output anomalies when expected values are unknown

![Monitoring output correctness without a known expected value](book-assets/output-correctness-monitoring.png)


A separate monitoring question asked how to detect incorrect output when there is no known correct answer for every input. The approach discussed was to classify input into meaningful classes and maintain statistical time-series signals for each class. Examples included input count, output count, sum, mean, variance, mode and rate of change.

The idea is not to prove correctness from a single aggregate. It is to detect distribution drift and impossible or unusual output patterns. For example, if a class of inputs historically yields a stable output distribution but suddenly produces zero output, a 10× increase in a mode, or a sharp change in mean/variance, the monitoring system can raise an alert. Use robust baselines, seasonality and confidence bands; an alert should be evidence for investigation, not an assertion that every anomaly is a bug.

Track the dimensions needed to distinguish legitimate input shifts from service regressions. Too many labels create cardinality problems; too few labels can hide a localized regression. Preserve a sampling strategy and link aggregate anomaly signals to representative traces or examples when privacy and data-retention rules allow.

# 22. CDC, transactional outbox, idempotency and distributed building blocks {#chapter-22}

Several earlier designs repeatedly returned to the same problem: a service changes durable state and must notify another service. The classic failure is a dual write—commit to the database, then publish to Kafka/SQS. If the process crashes between those steps, the database is updated but no event is published. Reversing the order creates the opposite failure: an event can be published for a transaction that later rolls back.

## 22.1 Transactional outbox

Write the business change and an outbox event in one local database transaction:

```sql
BEGIN;
UPDATE payments SET status = 'CAPTURED' WHERE payment_id = :id;
INSERT INTO outbox(event_id, aggregate_id, event_type, payload, created_at)
VALUES (:event_id, :id, 'PaymentCaptured', :payload, now());
COMMIT;
```

A separate publisher reads unpublished outbox rows and sends them to a broker. Once a send is acknowledged, it marks the row published. If the publisher crashes after sending but before marking, the event is sent again. This is expected: outbox provides durable at-least-once publication, and consumers must be idempotent.

![PostgreSQL write and outbox path](book-assets/postgres-write-path.png)

The outbox table does not need to be a second independent database. It is normally in the same transactional database as the business row so both writes commit atomically. A CDC connector can tail the database log and publish outbox changes without polling; it still needs offset management, schema evolution and delivery retries.

## 22.2 Consumer idempotency

A consumer can keep a processed-event table keyed by `event_id`, and apply the business update in the same transaction as inserting the deduplication record. A duplicate delivery then hits the unique key and becomes a no-op. For a database projection, a version-aware upsert can sometimes be simpler. For an external side effect, pass the same idempotency key to the downstream service where supported.

Do not use “check then insert” without a uniqueness constraint; concurrent duplicates can both pass the check. Also distinguish deduplicating an event from making a side effect idempotent. A unique processed-event row protects the local consumer transaction; it cannot undo an external email or payment call already made before a crash.

## 22.3 CDC and materialized read models

CDC captures committed changes from a database log and publishes them as a change stream. Consumers can use these events to update Elasticsearch, a search index, a user timeline, a cache projection or an analytics store. A materialized read model is a denormalized projection optimized for a known query. It can lag behind the primary store, so the product must tolerate or expose that freshness gap.

A consumer should handle replays, out-of-order delivery, schema changes, poison records and rebuilds. Store a source version or sequence so old events cannot overwrite newer projection state. A rebuild can replay a snapshot plus changes from a well-defined log position.

## 22.4 Retries, dead letters, leases and fencing

Retries should distinguish transient errors from permanent invalid input. Use exponential backoff with jitter and a retry budget; unbounded immediate retry can amplify an outage. A dead-letter queue retains messages that exhausted normal processing and supports inspection/replay. It is not a discard bin—alerts and ownership are required.

Leases assign temporary ownership with an expiry. They help recover from worker crashes, but they do not physically stop an old paused process from continuing. Fencing tokens are monotonically increasing ownership generations that the protected resource validates. This prevents an expired owner from writing after a newer owner has taken over.

## 22.5 When to use a queue—and when not to

A queue is valuable for durable decoupling, burst absorption, retry isolation, fanout, independent consumer scaling and replay. It is not automatically required for a high write rate. If a single well-tuned database can safely handle the transaction rate and the business operation needs synchronous confirmation, direct transactional writes may be simpler. A queue also introduces delivery lag, duplicate messages, ordering constraints and another operational dependency.

**Reusable checklist:** identify the system of record; write state and publication intent atomically; pick an event key and ordering boundary; make consumers idempotent; define retry/DLQ ownership; define replay/rebuild; monitor lag; and document read-model freshness.

# 23. Elasticsearch PDF searcher: recovered prompt and design checklist {#chapter-23}

The earlier history contains a prompt for an Elasticsearch-based PDF search system, but the full original design transcript was not recovered. This chapter therefore keeps the prompt distinct from an expanded checklist; it does not pretend that a particular ingestion pipeline or schema was the user's original answer.

A robust PDF search service normally separates binary storage, extraction and search indexing:

![PDF upload, extraction, indexing and authorized search flow](book-assets/pdf-search-hld.png)


1. Upload service stores the original PDF in object storage and records metadata in a relational database.
2. An asynchronous ingestion job extracts text and metadata, performs OCR only for scanned pages where required, and records page-level provenance.
3. Normalization removes extraction artifacts while preserving page/section references.
4. Indexing writes searchable text and metadata to Elasticsearch/OpenSearch.
5. Query service applies tenant/ACL filters, text relevance, facets and pagination.
6. Result rendering returns snippets and page locations; document retrieval streams the original file after authorization.

The source-of-truth split matters. Elasticsearch is a search projection, not the only durable copy of the PDF or its access-control record. If indexing fails, retry from the original object and metadata. If the index is rebuilt, reapply ACL filters and preserve tenant isolation.

Consider PDF types: digitally generated PDFs often contain an accessible text layer; scanned PDFs may need OCR; mixed PDFs may have both. OCR quality, language support, page rotation, tables and multi-column layout affect retrieval. Keep extraction status and parser version so documents can be reprocessed when extraction logic improves.

For search, decide whether the product needs phrase search, exact identifiers, fuzzy typo tolerance, semantic search or a combination. Do not assume vector search replaces lexical search: file names, legal references and identifiers often require exact token matching. Store page/paragraph IDs so snippets can be traced back to the original document. The original prompt did not preserve enough detail to specify the complete search model or ranking strategy.


# Part IV — Low-level design, object collaboration and concurrency {#part-iv}

Low-level design is where architecture becomes objects, contracts, invariants and executable behavior. A good LLD answer does not begin by drawing twenty classes. It begins by identifying the operations that must be supported, the rules that must never be violated, and the dimensions that are expected to vary.

For every design in this part, keep four questions visible:

1. **Who owns the state?** Avoid two objects that both believe they are authoritative for the same fact.
2. **Who owns a behavior?** Put a rule next to the data it protects, or behind a domain service when it spans aggregates.
3. **What is the invariant?** State it before showing the method that maintains it.
4. **What happens under concurrency or failure?** An in-memory implementation may be single-threaded by assumption; a production service needs atomicity, persistence, retries and recovery.

The code shown in these chapters is teaching code. It is intentionally smaller than production code, but the text calls out where the production boundary changes the design.

# 24. Composable in-memory file search {#chapter-24}

The file-search exercise is a useful example of how to model a query language without creating an unnecessary framework. The important correction from the original design discussion is that a search criterion is already a specification: it is a predicate over a file. Composition should operate on that same abstraction. A second `Specification` wrapper around `SearchCriterion` adds indirection without adding capability.

## 24.1 Define the behavior before the class hierarchy

Assume the program holds file metadata in memory and must return files that satisfy a user-supplied search condition. A criterion might match a file name, extension, size range, directory, modified time or a combination of those properties.

The first contract can be extremely small:

```java
public interface SearchCriterion {
    boolean matches(FileEntry file);
}
```

A criterion represents one boolean decision. That means a search request can be expressed as a tree of criteria. A leaf evaluates one property; a composite evaluates child criteria and combines their answers.

The design goal is not to support arbitrary SQL. It is to make the set of supported predicates composable while keeping the search engine independent from how a caller constructs the expression.

## 24.2 Domain model and query model

Keep the metadata model separate from the query model. `FileEntry` is a value-bearing domain object. `SearchCriterion` is executable query logic. `InMemoryFileSearchService` owns the collection and applies a criterion to it.

| Type | Responsibility | What it should not do |
|---|---|---|
| `FileEntry` | Immutable metadata: path, name, extension, size, timestamps and type | Know how a particular search is composed |
| `SearchCriterion` | Contract for testing one file | Own the file collection |
| Leaf criteria | Evaluate one property, such as extension or size | Call the search service |
| `AndCriterion` / `OrCriterion` / `NotCriterion` | Compose other criteria using boolean logic | Introduce a different predicate interface |
| `InMemoryFileSearchService` | Iterate the collection and return matches | Reimplement every criterion as `if` statements |
![Composable search criteria UML](book-assets/terminal-search-uml.png)

The dependency direction is important: the service depends on the interface, not on every concrete criterion. Adding `ModifiedAfterCriterion` should not require changing the search loop.

## 24.3 Boolean composition

The composite criteria implement the same `SearchCriterion` interface as the leaves:

```java
public final class AndCriterion implements SearchCriterion {
    private final List<SearchCriterion> children;

    public AndCriterion(List<SearchCriterion> children) {
        if (children == null || children.isEmpty()) {
            throw new IllegalArgumentException("AND needs at least one child");
        }
        this.children = List.copyOf(children);
    }

    @Override
    public boolean matches(FileEntry file) {
        for (int i = 0; i < children.size(); i++) {
            if (!children.get(i).matches(file)) {
                return false; // short-circuit
            }
        }
        return true;
    }
}

public final class OrCriterion implements SearchCriterion {
    private final List<SearchCriterion> children;

    public OrCriterion(List<SearchCriterion> children) {
        if (children == null || children.isEmpty()) {
            throw new IllegalArgumentException("OR needs at least one child");
        }
        this.children = List.copyOf(children);
    }

    @Override
    public boolean matches(FileEntry file) {
        for (int i = 0; i < children.size(); i++) {
            if (children.get(i).matches(file)) {
                return true;
            }
        }
        return false;
    }
}

public final class NotCriterion implements SearchCriterion {
    private final SearchCriterion child;

    public NotCriterion(SearchCriterion child) {
        this.child = Objects.requireNonNull(child);
    }

    @Override
    public boolean matches(FileEntry file) {
        return !child.matches(file);
    }
}
```

A request such as “Java files larger than 1 MB, but not under a generated directory” becomes a tree:

```java
SearchCriterion criterion = new AndCriterion(List.of(
    new ExtensionCriterion("java"),
    new SizeGreaterThanCriterion(1_000_000L),
    new NotCriterion(new PathPrefixCriterion("/build/generated/"))
));

List<FileEntry> result = searchService.search(criterion);
```

Notice what is absent: a separate `Specification` type, a `CombineStrategy` hierarchy that duplicates boolean composition, and a builder for a handful of constructor arguments. The expression tree itself is enough. A builder would become reasonable only if the query syntax became large, had optional sections, or needed parsing/validation from a textual language.

## 24.4 Leaf criteria and boundary behavior

Leaf criteria should have explicit semantics. For a size predicate, decide whether the boundary is inclusive (`>=`) or exclusive (`>`). For extensions, normalize case at construction or comparison time. For paths, decide whether comparison is lexical, normalized, case-sensitive or filesystem-aware. A prefix check must not accidentally treat `/data-old` as a child of `/data` if the intended directory boundary is `/data/`.

The immutable criterion objects are naturally reusable across files. Avoid storing mutable “current result” state inside them. That makes concurrent searches safer and keeps `matches` deterministic.

## 24.5 Search execution and complexity

For `N` files and an expression containing `K` leaf checks, the straightforward scan is worst-case `O(N × K)`, with short-circuiting often reducing the average number of checks. Memory cost is `O(R)` for `R` returned entries, plus `O(K)` for the criterion tree.

If this is an in-memory exercise, the linear scan is usually the right starting point. If the dataset grows, add indexes based on measured access patterns: a map from extension to files, a sorted structure for file size or modified time, or a trie for path prefixes. The query planner can then choose a candidate set and evaluate the remaining criteria. Do not add indexes before the exercise requires them; every secondary structure adds update complexity.

## 24.6 Correctness tests

Test truth tables for `AND`, `OR` and `NOT`, including nested expressions. Test empty or null child lists according to the constructor contract. Test size boundaries, case normalization, path boundaries, directories versus regular files, and a query that matches nothing. Also test that evaluating the same criterion repeatedly does not mutate it.

**Design takeaway:** use one predicate abstraction and compose predicates through the composite pattern. The search service should only know how to iterate and call `matches`.

# 25. Notification router: preferences, urgency and delivery channels {#chapter-25}

The recovered diagram describes a notification service that can register a user's preference and send a notification through one or more channels. The central distinction is between **notification policy** and **delivery mechanism**. An urgent notification bypasses ordinary preferences and uses all configured channels; a normal notification uses the user's selected preferences.

## 25.1 Model the two decisions separately

A notification has content and context: recipient, type, payload, creation time and perhaps a deduplication key. A preference expresses which delivery channels are enabled for a user. A channel knows how to deliver through a transport such as email, SMS or push. These are three different concepts.

The recovered design names `NotificationService`, `Notification`, `UserPreference`, an abstract `Preference` with `UrgentPreference` and `NormalPreference`, and a `Channel` abstraction. Keep those responsibilities distinct:

- `NotificationService` orchestrates the use case.
- `Preference` decides which channels should be selected.
- `Channel` performs the actual delivery operation.
- `UserPreference` stores the normal user's preference configuration.

![Notification router UML](book-assets/notification-router-uml.png)

## 25.2 Policy flow

The normal path loads the user's preference and asks it to select eligible channels. The urgent path selects every supported channel regardless of the user's ordinary opt-in flags. This does not mean the service should ignore legal requirements such as consent, quiet hours mandated by regulation, or channel-level safety controls; those need an explicit precedence model. The simple interview requirement only distinguishes urgent from normal.

A compact flow looks like this:

```text
send(notification, user)
    |
    +-- notification.isUrgent?
    |       |
    |       +-- yes -> UrgentPreference -> all channels
    |       |
    |       +-- no  -> NormalPreference(user settings) -> enabled channels
    |
    +-- dispatch to selected Channel implementations
```

The Strategy pattern is a natural fit for the preference decision. The Bridge pattern may also describe the two independent dimensions—notification policy and channel transport—if both dimensions are expected to vary independently. Avoid forcing both names into the class diagram if the implementation only needs one small interface.

## 25.3 Java-oriented contracts

```java
public interface Channel {
    ChannelType type();
    DeliveryResult send(Notification notification, User recipient);
}

public interface Preference {
    List<Channel> selectChannels(
        Notification notification,
        User recipient,
        List<Channel> availableChannels,
        UserPreference userPreference
    );
}

public final class UrgentPreference implements Preference {
    @Override
    public List<Channel> selectChannels(
            Notification notification,
            User recipient,
            List<Channel> channels,
            UserPreference ignored) {
        return List.copyOf(channels);
    }
}

public final class NormalPreference implements Preference {
    @Override
    public List<Channel> selectChannels(
            Notification notification,
            User recipient,
            List<Channel> channels,
            UserPreference settings) {
        return channels.stream()
            .filter(channel -> settings.isEnabled(channel.type()))
            .toList();
    }
}
```

`NotificationService` should not contain `if (email)` / `if (sms)` / `if (push)` branches for every new transport. It should resolve a policy, ask for the selected channels and dispatch. A registry such as `Map<ChannelType, Channel>` allows channels to be added without rewriting policy code.

## 25.4 Delivery outcomes are not boolean

A boolean `send` result hides important states. A delivery attempt can be accepted by a provider, rejected permanently, rate-limited, or fail transiently. Represent the outcome explicitly and decide which failures are retryable. A channel adapter should translate provider-specific errors into the application's result vocabulary.

If sending to multiple channels, failure in one must not necessarily prevent delivery through the others. Execute attempts independently, record one outcome per channel and apply bounded retries. If the notification must survive a process crash, persist it before dispatch and use an outbox or durable queue. The in-memory observer-style implementation is not a durability guarantee.

## 25.5 Idempotency and fanout

A notification may be retried after a timeout even though the provider accepted it. Use a stable notification ID and channel-specific delivery key where the provider supports idempotency. If the provider does not, delivery may be at least once and a duplicate can occur. Track attempts and provider message IDs to help reconciliation.

**Design takeaway:** choose recipients and channels through policy objects; put provider details behind channel adapters; and separate the decision to send from the reliability mechanics of actually delivering.

# 26. WhatsApp read receipts: monotonic message state and visibility rules {#chapter-26}

This machine-coding design is not a generic messaging system. The prompt explicitly assumes that message creation and the observer system that emits sent, delivered and read events already exist. The task is to model per-recipient receipt state and derive the tick shown to the sender. Keeping that boundary prevents the design from expanding into chat delivery, sockets or message persistence that are outside the exercise.

## 26.1 Domain entities

A `Conversation` contains an ID, a type (`DIRECT` or `GROUP`) and a set of distinct participants. A `Message` belongs to one conversation and has exactly one sender. A per-message/per-recipient receipt record stores delivery and read timestamps. User preferences store whether direct read receipts are enabled.

A message with `R` recipients needs `O(R)` receipt state. In a direct conversation there is one recipient. In a group, every recipient has independent progress.

![WhatsApp read receipt class model](book-assets/whatsapp-read-receipts-uml.png)

## 26.2 Invariants from the contract

The input contract defines a globally non-decreasing `currentTime` across method calls. The implementation should reject a call that moves backwards before mutating any state. It should also validate non-empty identifiers, conversation membership, duplicate message IDs and recipient membership.

The most important monotonicity rules are:

- A receipt begins as not delivered and not read.
- `markDelivered` may change a recipient from not-delivered to delivered exactly once.
- `markRead` implies delivery, so the read transition fills both states if necessary.
- A delivered or read state never regresses.
- The sender is not a recipient for its own message.
- Only the sender may query visible receipt state or group read details.

Treat repeated delivery/read events as idempotent no-ops rather than errors. That is necessary because observers and event streams may replay duplicate notifications.

## 26.3 Deriving direct-message ticks

For a direct conversation:

- One gray tick means the message exists but the recipient has not received it.
- Two gray ticks mean delivery is recorded but the message is not visibly read.
- Two blue ticks are visible only when the recipient has read the message **and both sender and recipient have read receipts enabled**.

A subtle detail: a read event can be recorded internally even when read receipts are disabled. The visible status remains two gray ticks. Do not discard the read fact; visibility policy and underlying state are different concerns.

## 26.4 Deriving group ticks

Group status aggregates across recipients, but individual settings do not hide the group read state in this problem:

- One gray tick: at least one recipient has not received the message.
- Two gray ticks: every recipient has received the message, but at least one has not read it.
- Two blue ticks: every recipient has read the message.

For group summaries, return one row per recipient, sorted by lexicographic user ID. `markRead` also counts as delivered; if a recipient has not reached a state, return timestamp `-1` for that field. This gives a deterministic result independent of the iteration order of a hash map.

## 26.5 Transition table

| Operation | Preconditions | State change | Duplicate result |
|---|---|---|---|
| `sendMessage` | Conversation exists; sender is a participant; message ID is unused | Create message and an empty receipt for every other participant | Invalid request for duplicate ID |
| `markDelivered` | Message exists; actor is a recipient | Set delivered timestamp once | `NO_CHANGE` if already delivered or read |
| `markRead` | Message exists; actor is a recipient | Set delivered and read timestamps if first read | `NO_CHANGE` if already read |
| `getReceiptStatus` | Message exists; viewer is sender | Derive direct or group ticks | Not a mutation |
| `getGroupReadSummary` | Group message; viewer is sender; monotonic time | Emit one sorted row per recipient | Empty result on invalid request |

## 26.6 Implementation structure

A straightforward Java design uses:

```java
final class Receipt {
    private int deliveredTime = -1;
    private int readTime = -1;

    boolean isDelivered() { return deliveredTime >= 0; }
    boolean isRead() { return readTime >= 0; }

    boolean markDelivered(int time) {
        if (isDelivered()) return false;
        deliveredTime = time;
        return true;
    }

    boolean markRead(int time) {
        if (isRead()) return false;
        if (!isDelivered()) deliveredTime = time;
        readTime = time;
        return true;
    }
}
```

`Message` owns a map from recipient ID to `Receipt`. `Conversation` owns the participant set and type. `WhatsAppReadReceipts` owns lookup maps and the last accepted timestamp. In a single-threaded coding platform, this is sufficient. In a concurrent service, the transition of `deliveredTime` and `readTime` must be atomic per message/recipient pair; a synchronized method, lock striping, compare-and-set state or database transaction can enforce it.

## 26.7 Complexity and test plan

Sending a message is `O(R)` because a receipt is initialized per recipient. Marking one receipt is expected `O(1)` with a hash map. A group summary is `O(R log R)` because it sorts recipients; the status aggregate itself is `O(R)`. If summaries are requested frequently for very large groups, cache counts of not-delivered and not-read recipients, but then maintain those counters atomically with each per-user transition.

Tests should cover all five examples in the prompt, direct settings on/off, omitted setting defaulting to on, a read event implicitly delivered, duplicate delivery, duplicate read, invalid sender, invalid recipient, non-sender visibility, direct-vs-group summary validation, equal timestamps and decreasing timestamps.

**Design takeaway:** store receipt facts per recipient; derive the UI tick from those facts plus conversation type and visibility preferences. Never store only the rendered tick because it loses the information needed for group summaries.

# 27. Movie ticket booking: observer-driven read models and seat allocation {#chapter-27}

The recovered Java implementation divides the problem into cinema metadata, show metadata, derived listing caches and booking inventory. The main object collaboration pattern is Observer: when a new show is added, `ShowManager` notifies `CinemaLister` and `ShowLister`, which maintain query-oriented caches.

## 27.1 Public operations and object boundaries

The public facade exposes operations to add a cinema, add a show, book tickets, cancel a ticket, count free seats, list cinemas running a movie in a city and list shows for a movie in a cinema.

The manager classes own their corresponding records:

- `CinemaManager` maps `cinemaId` to `Cinema`.
- `ShowManager` maps `showId` to `Show` and acts as a `ShowSubject`.
- `CinemaLister` builds a `(movieId, cityId) -> sorted cinema IDs` index.
- `ShowLister` builds a `(movieId, cinemaId) -> shows` index.
- `TicketBookingManager` owns seat occupancy, available-seat counts and ticket bookings.

![Movie booking class diagram](book-assets/movie-booking-uml.png)

The listing caches are derived state. They are updated by observer callbacks because adding a show changes which cinemas and show times should be returned. This is a useful separation: command-side ownership stays in the manager, while read-side structures optimize particular lookup patterns.

## 27.2 Observer update sequence

When `addShow` is called, `ShowManager` creates the `Show`, inserts it into its canonical map, and calls `notifyAll(show)`. Each observer receives the same immutable show object and updates its own index.

![Show creation and observer cache update sequence](book-assets/movie-booking-sequence.png)


`CinemaLister` keys its cache by movie and city, then inserts the cinema ID into a `TreeSet`. The set enforces uniqueness and ascending order without a separate sorting step on each query.

`ShowLister` keys by movie and cinema and stores the matching `Show` instances. The query sorts by descending start time, with ascending show ID as a tie-breaker. The tie-breaker matters because two shows can share a start time; returning an unstable order would make tests and callers nondeterministic.

## 27.3 Seat allocation model

The supplied `TicketBookingManager` uses a two-dimensional boolean matrix for each show. `false` means free and `true` means occupied. It separately tracks the number of free seats and keeps a `ticketId -> Booking` map.

When a booking is requested, the allocator first scans row by row for a contiguous run of the requested length. If no single-row contiguous run exists, it falls back to the first available seats in row-major order. The selected positions are stored in the booking record as row/column coordinates. A free-seat counter allows an early rejection when the requested quantity exceeds the remaining inventory.

For `R` rows and `C` columns, initialization of a show's matrix costs `O(R × C)` memory. A booking scan is worst-case `O(R × C + R × C)` in this straightforward implementation: it can scan for a contiguous run and then, if necessary, scan again to allocate scattered seats. Cancellation is `O(K)` for `K` seats on the ticket because it visits the stored coordinates.

## 27.4 Cancellation and one-time state transitions

A `Booking` stores a status indicating booked or cancelled. `cancelTicket` checks that the ticket exists and has not already been cancelled, marks it cancelled, frees each seat and increments the free-seat count. The state flag prevents the same cancellation from releasing the same seats twice.

This relies on the invariant:


freeSeats(show) = totalSeats(show) - numberOfOccupiedSeats(show)

Every successful allocation decrements the counter by exactly the number of allocated coordinates; every first cancellation increments it by exactly that count. The seat matrix and counter must be updated together. If one changes without the other, the early rejection check can become incorrect.

## 27.5 What the sample implementation deliberately leaves open

The sample is a machine-coding solution, not a production reservation platform. It has no explicit thread-safety around the seat matrix. Two simultaneous callers could both observe the same free seats before either marks them. It also assumes IDs and show metadata are valid at the facade boundary, and it does not demonstrate a persistence transaction.

A production design would make a booking transition atomic. One database option is a transaction that selects and locks candidate seat rows, verifies the requested quantity, inserts a booking and marks seats occupied. Another is a conditional update with a version or occupancy predicate. A temporary hold with an expiry is common when a customer proceeds to payment: `AVAILABLE -> HELD -> BOOKED`, with `HELD -> AVAILABLE` on timeout. A booking confirmation should be idempotent against payment-provider retries.

Also validate ticket ID uniqueness before mutating inventory. Reusing an existing ticket ID must not overwrite the old booking record after allocating new seats. Cancellation should have an explicit idempotency result, and a refund/payment workflow should not be treated as the same transaction as freeing local seat inventory.

## 27.6 Tests and design review

Test contiguous seats at the beginning, middle and end of a row; no contiguous run but sufficient scattered seats; insufficient total seats; exact-full booking; repeated cancellation; unknown ticket; duplicate ticket ID; multiple shows sharing the same cinema layout; and zero/negative ticket count. For listing, verify the tree-set uniqueness and show ordering tie-breaker.

**Design takeaway:** observer-maintained caches are useful when several read models respond to a canonical event. Seat allocation itself is a separate inventory problem with a strict no-double-booking invariant.

# 28. Producer-consumer and publisher-subscriber concurrency {#chapter-28}

The producer-consumer problem is a coordination problem around ownership and backpressure. Producers create work; consumers remove work and execute it. The number of producers and consumers can be independent. The queue is the handoff boundary.

## 28.1 Bounded queue as the default

An unbounded queue can hide overload by allowing memory usage and queueing delay to grow without limit. A bounded queue makes overload visible: when the queue reaches capacity, producers must block, reject, shed or slow down.

![Producer-consumer object model](book-assets/producer-consumer-uml.png)

A typical Java implementation uses `BlockingQueue`:

```java
final class WorkQueue {
    private final BlockingQueue<Runnable> queue;

    WorkQueue(int capacity) {
        this.queue = new ArrayBlockingQueue<>(capacity);
    }

    void submit(Runnable work) throws InterruptedException {
        queue.put(Objects.requireNonNull(work)); // backpressure: wait for capacity
    }

    Runnable take() throws InterruptedException {
        return queue.take(); // blocks until work is available
    }
}
```

A pool of `N` consumer threads repeatedly calls `take()` and executes the item. With `P` producer threads, a queue of capacity `B` can absorb temporary mismatch between arrival and service rate. If the long-run producer rate exceeds consumer throughput, no finite `B` fixes the problem; it only determines how long the system can absorb the imbalance.

## 28.2 Shutdown is a protocol, not just a boolean

A common machine-coding follow-up asks how to stop all consumers. Interrupting worker threads is one option, but it must be paired with a defined policy for queued tasks: drain all work, stop immediately, or finish only currently executing work.

A poison-pill protocol inserts one sentinel per consumer. Each consumer exits when it receives the sentinel. The producer side must first stop accepting new work; otherwise another producer may enqueue work after the sentinels, leaving it unprocessed. With a bounded queue, inserting sentinels can block until consumers make room.

An interrupt-based protocol can be simpler when workers use interruptible blocking methods, but preserve interruption and distinguish cancellation from transient interruption. Do not swallow `InterruptedException` and continue in an infinite loop.

## 28.3 Failure, ordering and delivery semantics

A local in-memory queue loses queued work if the process exits. That is acceptable for ephemeral tasks but not for durable background jobs. A durable broker persists the work and introduces acknowledgment, retry, visibility timeout, duplicate delivery and partition ordering concerns.

A work queue distributes each item to one consumer. A publish-subscribe system sends an event to multiple independent subscribers; each subscriber may need its own durable offset or queue. These are different consumption semantics. Do not use one shared queue when every subscriber must see every event.

Ordering also needs a scope. A single queue may preserve FIFO dequeue order, but multiple consumers can finish tasks out of order. A distributed topic typically guarantees order only within a partition. If events for an entity must be applied in sequence, partition by that entity key and ensure the consumer processes that partition serially or uses sequence numbers to reject stale updates.

## 28.4 Sizing and backpressure

Let producer arrival rate be `λp` items/sec and consumer service rate be `μc` items/sec. If `λp < μc` over time, the queue should remain stable on average. If `λp > μc` for a sustained period, backlog grows. Estimate memory as:


a queue capacity × average task payload size

Then include object overhead and any referenced payloads. If task payloads are large, store a small reference in the queue and keep the blob in durable storage.

Possible overload policies include blocking producers, returning `REJECTED`, dropping low-priority work, coalescing duplicate work, or spilling to durable storage. The right policy is a product decision, not just a concurrency primitive choice.

**Design takeaway:** queues coordinate work and expose backpressure. Define shutdown, failure, ordering and overload behavior explicitly; a thread-safe queue alone does not define the system's semantics.

# 29. Delayed scheduler in Java: priority queue, wake-up and execution pool {#chapter-29}

The delayed-scheduler machine-coding problem should be kept separate from the distributed scheduler in Chapter 11. A local Java scheduler manages tasks inside one process. It does not by itself provide persistence across restart, cluster coordination, durable retry or distributed exactly-once behavior.

The earlier discussion mentioned an `ExecutorService` attempt that was not accepted as a complete solution. An executor can run work, but a plain executor does not decide which task is due next or wake a worker at the correct time. We need a scheduling data structure and a clear separation between waiting for a deadline and executing the task.

## 29.1 Requirements and invariants

Typical operations are `schedule(task, delay)`, `scheduleAt(task, deadline)`, `cancel(taskId)` and `shutdown()`. Some versions also request recurring tasks. Important invariants include: each accepted task has one deadline; a cancelled task must not begin; a task should not block the scheduler thread while running; and the same task should not be submitted to the worker pool more than once.

A useful decomposition is:

- `Task` / `ScheduledTask`: task identity, runnable, deadline and cancellation state.
- `Scheduler`: accepts scheduling commands and coordinates wakeups.
- `DelayQueue` or `PriorityQueue`: orders tasks by deadline.
- `ExecutorService`: runs tasks after they become due.
- `Clock`: isolates time acquisition for testability.

![Delayed scheduler class model](book-assets/delayed-scheduler-uml.png)

## 29.2 Why a priority structure is necessary

The scheduler needs to know the earliest pending deadline. A min-heap provides `O(1)` peek and `O(log N)` insertion/removal. A Java `DelayQueue` already provides a blocking priority queue whose `take()` waits until the head element's delay expires. It is often the simplest correct primitive for a local scheduler.

A sketch:

```java
final class ScheduledTask implements Delayed {
    private final String id;
    private final Runnable command;
    private final long deadlineNanos;
    private final AtomicBoolean cancelled = new AtomicBoolean();

    ScheduledTask(String id, Runnable command, long delay, TimeUnit unit) {
        this.id = Objects.requireNonNull(id);
        this.command = Objects.requireNonNull(command);
        this.deadlineNanos = System.nanoTime() + unit.toNanos(delay);
    }

    @Override
    public long getDelay(TimeUnit unit) {
        return unit.convert(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
        return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
    }

    boolean cancel() { return cancelled.compareAndSet(false, true); }
    boolean isCancelled() { return cancelled.get(); }
    void execute() { if (!isCancelled()) command.run(); }
}
```

The scheduler loop blocks on `take()`, checks cancellation, and submits the runnable to an execution pool. The scheduler thread must not execute the long-running command itself; otherwise one slow task delays every other due task.

## 29.3 Wall-clock time versus monotonic time

For a process-local delay, use a monotonic clock such as `System.nanoTime()` to measure elapsed time. Wall clocks can jump because of NTP corrections or manual clock changes. For a persisted calendar deadline, store an absolute instant (for example, an epoch timestamp plus timezone semantics where relevant), then convert the remaining duration to a monotonic deadline when the process loads it.

This distinction is subtle but important. The system's external schedule is defined in civil/UTC time; the local waiting loop should use elapsed monotonic time.

## 29.4 Cancellation race

Cancellation can race with a task becoming due. Define the linearization point: if cancellation succeeds before dispatch, the task must not run; after dispatch has begun, cancellation may be best-effort interruption if the task supports it. Remove-on-cancel can reduce heap retention. If a task is already handed to the executor, a cancellation flag check at execution start prevents work that has not begun yet.

A stronger implementation tracks a state such as `SCHEDULED -> DISPATCHED -> RUNNING -> COMPLETED`, with `CANCELLED` allowed only before a chosen transition. Use atomic transitions rather than several unrelated booleans if concurrent cancellation is required.

## 29.5 Recurring tasks

Fixed-delay scheduling means the next run is scheduled after the previous run completes. Fixed-rate scheduling aims for regular start times and may catch up or skip after delays, depending on policy. A cron expression introduces calendar semantics and timezone/DST handling. Do not implement recurring behavior by blindly adding a fixed 24 hours when the intent is “same local time every day”; daylight-saving transitions can make that wrong.

## 29.6 What local scheduling does not solve

A process crash loses in-memory delayed tasks. Multiple application instances can schedule the same logical task. A long pause can delay dispatch. There is no durable retry history or user-visible execution state. Once those requirements appear, move to a durable job store and claim protocol such as Chapter 11's distributed scheduler.

**Design takeaway:** use a deadline-ordered blocking structure for the scheduler loop and a separate executor for task execution. Explain cancellation races and time semantics; do not mistake an execution pool for a scheduler.

# 30. Gang of Four patterns: a practical Java reference {#chapter-30}

The 23 classic Gang of Four patterns are grouped into creational, structural and behavioral families. The supplied cheat sheet emphasizes a practical rule: identify what varies, then choose the smallest pattern that isolates that variation. Patterns are names for design pressures, not goals in themselves.

## 30.1 Creational patterns

![The three families of Gang of Four patterns](book-assets/pattern-family-map.png)


| Pattern | Intent | Useful design pressure | Main caution |
|---|---|---|---|
| Factory Method | Delegate product creation to a method that can choose a concrete type | Choose parser, channel or payment provider by configuration | A giant switch can become a second business-logic layer |
| Abstract Factory | Create a compatible family of related products | Select queue + object store implementations for one cloud provider | Overkill when only one object varies |
| Builder | Assemble an object step by step | Many optional fields or validation at construction | Avoid for tiny objects with two required fields |
| Singleton | Maintain one instance in a defined scope | Process-local configuration or registry | Global mutable state harms tests; DI-managed singleton scope is often cleaner |
| Prototype | Create an object by copying a configured instance | Copy report templates or workflow configuration | Define shallow versus deep copy carefully |

**Factory Method versus Abstract Factory.** Factory Method chooses an implementation of one product. Abstract Factory creates a set of products that must work together. If only `Notifier` varies between Email and SMS, a small factory may be enough. If a deployment environment provides a matching storage client, queue and identity provider, an abstract factory can keep the family consistent.

**Factory versus Builder.** Factory answers “which object do I need?” Builder answers “how do I assemble this complex object while validating its options?” A method that simply calls a constructor is not automatically a factory pattern worth naming.

## 30.2 Structural patterns

| Pattern | Intent | Useful design pressure | Main caution |
|---|---|---|---|
| Adapter | Translate one interface into the one the client expects | Wrap an external payment SDK | Translate contracts; keep business policy elsewhere |
| Bridge | Separate abstraction from implementation so both vary | Alert urgency × delivery transport | More structure than a simple one-dimensional Strategy |
| Composite | Treat leaf and group uniformly | File/directory tree, expression tree | Define behavior that makes sense for both |
| Decorator | Add behavior while preserving the wrapped interface | Add logging, metrics, retry or compression | Ordering and exception semantics matter |
| Facade | Offer a small API over a complex subsystem | Booking facade coordinating inventory and payment | Avoid a facade that becomes a god object |
| Flyweight | Share common immutable state across many objects | Shared glyph styles in a text editor | Keep per-occurrence state outside the shared object |
| Proxy | Control access, lazy creation or remote interaction | Authorization proxy or lazy document loading | Distinguish access control from adding behavior |

**Adapter versus Facade.** Adapter changes the interface so a client can use an incompatible component. Facade offers a simpler entrance to a subsystem whose components may already have compatible interfaces.

**Decorator versus Proxy.** Decorator adds responsibilities while preserving the same interface. Proxy controls access, location or lifecycle. Both wrap an object, but the reason for wrapping differs.

**Composite.** The file-search criteria in Chapter 24 are an expression tree: leaves and AND/OR/NOT composites all implement `SearchCriterion`. This is a direct, useful application because the caller can nest groups without caring whether a node is a leaf or composite.

## 30.3 Behavioral patterns

| Pattern | Intent | Useful design pressure | Main caution |
|---|---|---|---|
| Chain of Responsibility | Pass a request through ordered handlers | Validation, refund checks, middleware | Specify stop, continue and reject behavior |
| Command | Represent an action as an object | Queue, retry, audit or undo a request | Distributed command needs serialization and idempotency |
| Interpreter | Represent and evaluate a small grammar | Rules such as age > 18 AND country = IN | Use a parser/AST or existing engine for complex languages |
| Iterator | Traverse without exposing collection internals | Custom tree, graph or collection | Prefer Java `Iterable` / `Iterator` where possible |
| Mediator | Centralize coordination among peers | Chat room or workflow coordinator | Mediator can become a god object |
| Memento | Capture and restore state without exposing representation | Undo/redo or snapshots | Snapshot memory can grow; use bounded history or deltas |
| Observer | Notify subscribers when a subject changes | New show updates cinema/show indexes | Production delivery needs retries, duplicates and often an outbox |
| State | Move lifecycle-specific behavior into state objects | Order lifecycle or vending machine | Enforce valid transitions under concurrent updates |
| Strategy | Encapsulate interchangeable algorithms | Shipping price, discount or rate-limit policy | Keep the strategy contract stable and small |
| Template Method | Define algorithm skeleton; subclasses customize steps | Import pipeline with common validate/parse/save phases | Composition may be better when many steps vary independently |
| Visitor | Add operations over a stable object structure | Export or validate an AST | New element types become harder to add |

## 30.4 Frequently confused pairs

| Pair | Practical distinction |
|---|---|
| Strategy vs State | Strategy swaps an algorithm or policy. State changes behavior because the object's lifecycle state changes. |
| Observer vs Mediator | Observer broadcasts change notifications. Mediator coordinates interactions among peers. |
| Command vs Strategy | Command represents a particular request/action. Strategy represents an algorithm used to perform a class of work. |
| Chain vs Decorator | Chain forwards a request among independent handlers. Decorator wraps one object and preserves its interface. |
| Bridge vs Strategy | Strategy selects an algorithm. Bridge separates two independently varying dimensions at a structural level. |

## 30.5 Pattern selection as a decision process

Ask what is expected to change. If the algorithm varies, consider Strategy. If a provider type varies, consider Factory or Adapter. If optional construction parameters vary, consider Builder. If one event has many independent consumers, consider Observer. If state transitions change allowed behavior, consider State. If a request must be queued/retried/audited, consider Command. If a tree must treat groups and leaves uniformly, consider Composite.

Then ask whether the pattern reduces coupling or merely adds classes. A pattern is a net positive only if the variation it isolates is real and the new indirection makes the system easier to change, test or reason about.

**Design takeaway:** a pattern should be justified by a concrete change axis. Name the design pressure, show the smallest interface that isolates it, then explain the trade-off.

# 31. URL fetcher: HTTP outcomes, TLS diagnostics and test design {#chapter-31}

The recovered artifact for this topic is a JUnit test output rather than the original implementation. It shows three materially different outcomes: an HTTPS request to Google failed during TLS certificate-path validation, a request to an HTTP test endpoint returned status 404 with no exception, and GitHub returned HTTP 200. The exact original `URLFetcher` code is not present in the recovered artifact, so this chapter focuses on what the evidence supports and how a robust fetcher should separate transport failures from HTTP responses.

## 31.1 Model the result without conflating failure classes

![URL fetcher validation, TLS, HTTP response and result sequence](book-assets/url-fetcher-sequence.png)


A fetch operation can fail before receiving an HTTP response, or it can successfully receive an HTTP response whose status is not successful. These are different categories.

A result type should carry at least:

- requested URL and final URL after redirects, if any;
- nullable HTTP status (no status if the connection failed before response);
- response headers and bounded body;
- transport/TLS exception, if one occurred;
- elapsed time and attempt count;
- a success classification defined by the caller's policy.

A 404 is not a TLS or network failure. It is an HTTP response that tells the caller the resource was not found. Whether `success` is true should be defined carefully: some libraries use it to mean “a response was received,” while application code often uses it to mean “HTTP status is in the accepted 2xx range.” Do not let that meaning drift between layers.

## 31.2 The observed TLS failure

The captured Google result contains `SSLHandshakeException` with a PKIX path-building failure. This generally means the Java runtime could not construct a trusted certificate path from the server certificate to a trusted root using the trust material available to that runtime. It is not evidence that the Google server returned an HTTP error; the handshake failed before an HTTP response was obtained.

Investigate the runtime trust store, JVM version, proxy/TLS interception, certificate chain and local clock. Do not “fix” certificate errors by trusting every certificate or disabling hostname verification. Those shortcuts turn a diagnostics problem into a man-in-the-middle vulnerability. A correct fix is to configure the intended trusted CA chain or repair the environment that is presenting an unexpected certificate.

## 31.3 HTTP status versus transport exception

The captured `httpbin.org/status/404` result has status 404 and no transport exception. The GitHub request returned status 200. The invalid-example host returned a connection exception with no status. The fetcher should preserve those distinctions so callers can decide whether to retry.

| Outcome | HTTP response received? | Example from test artifact | Retry policy |
|---|---:|---|---|
| 2xx | Yes | GitHub returned 200 | Usually no retry |
| 4xx | Yes | Test endpoint returned 404 | Usually do not retry unchanged request; 408/429 are special cases |
| 5xx | Yes | Not demonstrated in the artifact | Often retry with bounded backoff for idempotent requests |
| TLS handshake failure | No | PKIX path-building failure | Diagnose trust/configuration; do not blindly retry |
| DNS/connect/timeout failure | No | Invalid-example connection exception | Retry only with budget and appropriate idempotency |

## 31.4 Correct timeout and resource handling

A robust fetcher uses separate connection-establishment and response/read timeouts. It must close response streams and connections on every path, bound the maximum response bytes, and avoid loading an unbounded body into memory. Use a streaming response path when callers do not need the full payload in memory.

Redirect handling must be bounded and must revalidate the target URL. A service that fetches user-supplied URLs can become an SSRF primitive: reject loopback, link-local, private, metadata-service and otherwise disallowed destinations; re-check each redirect; resolve DNS carefully to reduce rebinding risk; and restrict schemes to HTTP/HTTPS. Preserve hostname verification and TLS certificate validation.

## 31.5 Test matrix

A useful test suite should cover: 2xx body success, 3xx redirect and redirect loops, 4xx response, 5xx response, DNS failure, connection refusal, connect timeout, read timeout, TLS trust failure, oversized body, malformed URL, unsupported scheme, invalid redirect target, interrupted request and repeated/cancelled fetch operations.

Avoid tests that depend exclusively on public internet services. Use a local mock HTTP server for deterministic status, delay, redirect and large-body tests. TLS tests should use a local test certificate and a controlled trust store. Keep one or two external smoke tests separate from the unit suite; their failure may reflect DNS or network policy outside the code.

**Design takeaway:** represent “no HTTP response” separately from “HTTP response with an error status.” Preserve TLS security, bound resources and test each failure class independently.

# Appendices

# Appendix A. Interview question-bank inventory {#appendix-a}

The source library also contains separate question banks. They are preserved as source files in the companion package rather than copied wholesale into the main narrative chapters. The inventory includes an Amazon SDE-2 LLD bank and DSA bank, plus saved LinkedIn and Google interview notes. The role of this appendix is to help locate prompts; worked solutions belong in the relevant chapters or in a future problem workbook.

| Source | Contents retained | How to use it |
|---|---|---|
| Amazon SDE-2 LLD question bank | Design prompts including return resolution, eKart, LRU/TTL, delivery estimation, subscription migration, file search, booking, notifications, shipping and rate limiting | Use as a practice queue; link each prompt to the corresponding design chapter |
| Amazon SDE-2 DSA question bank | Coding prompts and problem statements from the saved notes | Keep separate from architecture chapters; add solutions only when the original code or discussion is available |
| LinkedIn interview notes | HLD prompts such as top-K, typeahead, social graph, monitoring, plus coding/concurrency topics | Use Chapters 20 and 21 as the design notebook |
| Google interview notes | Partial n-ary tree and related prompts | Keep source attribution explicit; do not assign unrelated prompts to Google without evidence |

# Appendix B. Incomplete-source register {#appendix-b}

A book built from historical notes must distinguish a complete design from a prompt whose answer has not been recovered. These are the main known gaps at this edition:

| Topic | What is recovered | What remains open |
|---|---|---|
| Google Docs | Detailed Hello Interview design in supplied notes | Read-only mode, document version history, detailed CRDT implementation, offline conflict semantics |
| Metrics Monitoring | Detailed supplied design and scale assumptions | Exact implementation parameters depend on workload; cardinality limits and retention policies need explicit sizing |
| LinkedIn typeahead | Prefix and 1st-/2nd-degree requirements | Exact original architecture and storage choice |
| LinkedIn moderation | Prompt and policy scope | Original final HLD, state model and policy workflow |
| Last-ten-minute aggregation | Strong-consistency prompt and core question | Full original protocol, data store and final architecture |
| DynamoDB Streams-style CDC | Prompt | Detailed end-to-end design |
| Elasticsearch PDF searcher | Prompt | Original design decisions and source transcript |
| Heap/thread dump debugging | Topic identified in prior notes | Original transcript and exact investigation sequence |
| URL fetcher | JUnit test output showing TLS/404/200/connect outcomes | Original production code and intended API contract |
| WhatsApp HLD | Two screenshots showing durable inbox before push and Pub/Sub-based online fanout | Full architecture transcript, group-message fanout and complete scaling design |

# Appendix C. Reusable design review checklist {#appendix-c}

Before accepting an HLD, ask:

1. Have requirements and explicit non-goals been written down?
2. Are traffic, storage, bandwidth and concurrency estimates dimensionally correct?
3. Is there one named system of record for every critical fact?
4. Does the diagram distinguish synchronous calls, asynchronous events and read projections?
5. Does each database choice follow from access patterns, consistency and operational needs?
6. Are duplicate delivery, retries, timeouts, partial failures and replay addressed?
7. Are hot keys, hot tenants, skew and backpressure addressed where relevant?
8. Are cache invalidation, stale reads and cache rebuild behavior explicit?
9. Are security boundaries, authorization and sensitive-data handling represented?
10. Are observability, SLOs, capacity triggers and operational ownership defined?

Before accepting an LLD, ask:

1. Is each class responsible for one coherent concept?
2. Are interfaces small and behavior-oriented?
3. Are invariants enforced by the object that owns the state?
4. Are constructors validating required state and preventing illegal objects?
5. Are mutable collections encapsulated and defensive copies used where necessary?
6. Are error and duplicate-operation semantics explicit?
7. Are time, ordering and tie-breaking deterministic?
8. Are concurrency assumptions stated, and are compound state changes atomic where needed?
9. Are tests covering boundaries and state transitions, not just happy paths?
10. Is each pattern justified by a real change axis?

# Appendix D. Provenance and interpretation {#appendix-d}

This edition combines (a) the two Hello Interview text exports supplied for this pass and (b) previously recovered engineering discussions, diagrams, code and PDFs from the handbook workspace. Source-derived facts are paraphrased and organized into chapters. Additional teaching examples, diagrams, code sketches and production caveats are marked as expanded explanations or recommendations in context. Where an original transcript or final decision was not available, the chapter says so.

Third-party architecture writeups are treated as design examples, not as universal prescriptions. Their numeric assumptions are scenario inputs. Their proposed technologies are not silently substituted into unrelated designs. In particular, the Postgres transactional-outbox scheduler developed in earlier discussions remains distinct from the Hello Interview time-bucket/worker scheduler approach; both are compared in Chapter 11 so the evolution is visible.

The diagram assets are editable Graphviz source (`.dot`) as well as rendered SVG/PNG. The `book-assets` directory retains all three forms so a future edition can revise labels and flows without redrawing diagrams from scratch.