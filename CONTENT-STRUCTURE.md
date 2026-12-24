# Content Structure and Curation Decisions

## Top-level navigation

1. **System Design (HLD)** — product/platform architecture and its end-to-end trade-offs.
2. **LLD** — object models, Java implementations, machine coding, UML and patterns.
3. **Interview Bank** — company and role-based prompts, interview reports, round-specific questions.
4. **Fundamentals** — reusable technology notes and cheat sheets.
5. **Debugging** — production diagnosis, JVM dumps, GC and troubleshooting runbooks.

## HLD grouping

- **Scheduling & Time:** Distributed Job Scheduler; Calendar / Google Calendar.
- **Messaging & Collaboration:** WhatsApp Messaging Architecture; Google Docs (source recovery pending).
- **Search & Indexing:** Elasticsearch PDF Searcher (source recovery pending).
- **Traffic & Reliability:** Rate Limiter.
- **Social & Discovery:** LinkedIn Top-K Shared Posts / Social Graph; LinkedIn Typeahead.
- **Streaming & Analytics:** Metrics Aggregation & Monitoring.
- **Eventing & Data Pipelines:** In-house Change Data Stream / DynamoDB Streams equivalent.
- **Cross-cutting Concepts:** idempotency, outbox, CDC, caching, partitioning, replay, retries, consistency and queues.

## LLD grouping

- **Patterns & Principles:** all 23 GoF patterns from the recovered Java cheat sheet.
- **Machine Coding & OOD:** Terminal / In-memory File Searcher, Notification Router, WhatsApp Read Receipts, Movie Ticket Booking, URL Fetcher.
- **Question bank cross-links:** Amazon's detailed LLD prompts remain in Interview Bank, with links from relevant LLD guides.

## Interview Bank grouping

- **Amazon:** separate SDE-2 LLD and DSA banks.
- **LinkedIn:** consolidated experience notes covering Java, concurrency, coding and HLD prompts.
- **Google:** captured prompts only; not a complete standalone Google bank.
- **Other company contexts:** AWS, Alexa and Prime Video items are retained with their source context inside the relevant question banks.

## Fundamentals and debugging

- Redis cheat sheet (two overlapping PDFs consolidated into one canonical topic).
- Java / OS / concurrency fundamentals.
- Distributed systems and storage reference (Kafka, SQS, Postgres, Flink, CDC, outbox, caching and idempotency).
- Heap dump and thread dump guides are reserved as recovery placeholders because the remembered original cheat sheets were not found in the Library search.

## Important source treatment

- The scheduler has two materially different versions in the saved material. The later Postgres + outbox design is the canonical answer; the earlier time-bucket / DynamoDB / delayed-queue walkthrough is retained as design evolution and alternatives.
- Calendar has a detailed walkthrough and a final five-page cheat sheet. The final cheat sheet is the canonical reference; the walkthrough explains the decisions.
- Amazon LLD and DSA source documents explicitly distinguish detailed reports from reconstructed or title-only prompts. That evidence distinction is retained.
- The WhatsApp read-receipt feature is LLD. It is not treated as the full WhatsApp HLD.

## Worked implementation workbook

A new companion Part V is compiled into the same reader/PDF/DOCX/EPUB as the main manuscript. It exists because architecture diagrams and prose alone are not enough to make a system design implementable.

The workbook adds:
- Elasticsearch PDF ingestion lifecycle, Postgres metadata/outbox schema, explicit mappings, Bulk API NDJSON, AND/phrase/wildcard DSL, ACL filtering, pagination, deletion and operational tests.
- Rate-limiter policy CRUD, multi-scope key model, atomic fixed-window and exact sliding-log Lua examples, token bucket code, sliding-window-counter math, Redis Cluster hash-slot trade-offs, HTTP 429 responses and analytics events.
- Concrete API and storage examples for Yelp, Instagram, distributed cache, auction, scheduler, news aggregation, payments, ChatGPT-style streaming, collaborative editing, metrics, Calendar and WhatsApp messaging.
- LLD implementation contracts for composite criteria, notification delivery outcomes, monotonic read receipts, atomic seat holds, bounded queues and delayed-task cancellation.


## Part V — Worked implementation workbook

The companion implementation workbook is split into four source files for review and editing, but is concatenated into the same published book. Its purpose is to move beyond diagrams and architecture summaries into implementable designs.

- Elasticsearch PDF searcher: lifecycle state machine, document metadata/outbox DDL, upload APIs, extraction/chunking, explicit mappings, bulk NDJSON, AND/phrase/wildcard queries, ACL filters, cursors, reindexing, failure handling and operational tests.
- Rate limiter: policy CRUD and schema, fixed-window atomic Lua, sliding-window log, sliding-window counter math, token bucket, Redis Cluster hash-slot constraints, Java service contract, 429 response and analytics envelope.
- Product HLD implementations: Yelp, Instagram, distributed cache, auction, scheduler, news, payments, ChatGPT-style streaming, Google Docs, metrics, Calendar, messaging and LinkedIn.
- LLD examples: composable search criteria, notification delivery results, read receipt transitions, atomic booking seats, producer-consumer shutdown and delayed-task cancellation.
