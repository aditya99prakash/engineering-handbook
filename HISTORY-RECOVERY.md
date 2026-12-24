# History Recovery & Coverage Notes

## What was reviewed for this first pass

The content pass searched and read the saved Library material and exported conversation notes that were available in this workspace. It was broader than interview question banks: it included remembered follow-up questions, architecture discussions, source diagrams, code artifacts and cheat sheets.

Substantial source items reviewed:

- `calendar_system_design_cheatsheet.pdf` and the longer calendar walkthrough (`Pasted text(2).txt`).
- The refined scheduler guide (`Pasted text.txt`) and earlier scheduler walkthrough (`Pasted markdown(2).md`).
- `Design_Patterns_LLD_Cheat_Sheet_with_Java_Examples.pdf` (text extraction included), covering all 23 GoF patterns.
- `Amazon_SDE2_LLD_Question_Bank.docx` and `Amazon_SDE2_DSA_Question_Bank.docx` (text extractions included).
- Both Redis cheat sheets.
- WhatsApp read-receipt specification (`Pasted markdown(1).txt`).
- WhatsApp messaging architecture screenshots (durable Message + Inbox write, then Pub/Sub/WebSocket delivery).
- Notification Router Excalidraw source and Calendar architecture Excalidraw source.
- Movie Ticket Booking Java implementation (`Pasted text(1).txt`).
- LinkedIn interview notes (`Pasted markdown.txt`), including HLD prompts, LLD/coding, Java, concurrency, and company/round context.

## HLD inventory recovered

| Topic | Current evidence | Notes |
|---|---|---|
| Distributed Job Scheduler | Reviewed source | Two materially different iterations retained; Postgres + outbox is the refined canonical version. |
| Calendar / Google Calendar | Reviewed source | Final 5-page cheat sheet plus detailed walkthrough. |
| WhatsApp Messaging | Partial recovery | Screenshots establish durable Inbox/Message write before best-effort Pub/Sub/WebSocket notification; not the entire prior discussion. |
| Google Docs Collaborative Editing | Needs recovery | The named conversation was not found in accessible saved files. OT/CRDT decisions are intentionally not guessed. |
| Elasticsearch PDF Searcher | Needs recovery | The named discussion was not found in accessible saved files. Ingestion/extraction/index/query decisions need the original source. |
| Rate Limiter | Partial recovery | Algorithm families, Redis atomicity, concurrency and distributed follow-ups recovered from LLD/interview notes. |
| LinkedIn Top-K Shared Posts / Trending Articles | Partial recovery | Notes mention fixed time buckets for URL counters, async processing, caching, analytics store and archival. |
| LinkedIn Typeahead | Partial recovery | Prompt includes people in first-/second-degree connections and companies; full architecture not retained. |
| LinkedIn Social Graph | Partial recovery | Connection-degree lookup and graph DB storage deep dive are mentioned; no final storage choice captured. |
| LinkedIn Content Moderation | Partial recovery | Open-ended post-policy prompt recovered; specific models/actions were not retained. |
| Metrics Collection & Aggregation | Partial recovery | Metrics system with data-store focus; related Flink/window and Count-Min Sketch context retained as themes, not asserted as final architecture. |
| Strongly Consistent Last-10-Minute Aggregator | Partial recovery | Exact prompt found; actual consistency semantics and final design remain unresolved. |
| New Relic / Splunk-style Observability | Partial recovery | Logs and metrics, storage, time/keyword query optimization, alerts and dashboards prompt recovered. |
| Output-Correctness Monitoring | Partial recovery | Notes describe input classes, time-series counts and alerting on deviations; advanced baseline choices remain open. |
| In-house DynamoDB Streams Equivalent | Partial recovery | Prompt recovered; change-log/CDC implementation was not preserved. |

## LLD inventory recovered

- 23 GoF patterns with Java snippets and pattern-selection guidance.
- Terminal / In-memory File Searcher: discussion context preserves the AND/OR/NOT composition requirement, the correction that a criterion should itself be the predicate/specification, and the choice to omit Builder. Exact final UML/source file was not found.
- Notification Router: diagram identifies NotificationService, Notification, User, UserPreference, Preference, UrgentPreference, NormalPreference and EMAIL/SMS/PUSH channels.
- WhatsApp Read Receipts: detailed direct/group contract recovered.
- Movie Ticket Booking: Java code shows Observer-based updates to CinemaLister and ShowLister, plus seat booking logic.
- URL Fetcher: test output records TLS certificate failure, HTTP 404 and HTTP 200; source implementation was not recovered.
- Producer–Consumer / Publisher–Subscriber with shutdown follow-up.
- Java Delayed Scheduler discussion; an ExecutorService-based attempt is mentioned, but the exact final code was not found.
- Amazon's LLD bank also includes Return Resolution, eKart, LRU with TTL, Delivery Estimation, Subscription Saga migration, Drop Store Booking, Shipping Cost Calculator, Logging Framework, Pub/Sub, Vending Machine, Audio Buffer Processing, Playlist Mixing and O(1) Middle Stack.

## Fundamentals and debugging recovered

- Redis: commands for strings, hashes, lists, sets, sorted sets, TTL, distributed locks and Pub/Sub.
- Java/OS/concurrency: threads vs processes, virtual memory, heap/stack, IPC, TCP/UDP, semaphores, mutex/critical section, blocking I/O and virtual threads.
- Caching: write-through vs write-back were explicitly discussed; the app also organizes cache-aside/invalidation/consistency for study.
- Distributed systems/storage: Postgres transactions/indexes/`SKIP LOCKED`, outbox/CDC, Kafka, SQS, Flink windows, Count-Min Sketch, partitioning, replay and materialized read models.
- Heap dump and thread dump cheat sheets are remembered by the user but were not found in the accessible Library materials. The app has recovery placeholders, not invented copies.

## Important boundary: saved material versus full ChatGPT history

This interface does not expose a complete searchable archive of every historical chat thread in the account. The search here covered the saved Library files and exported conversation material that was available, plus the current conversation context. It therefore cannot honestly certify that every past discussion has been found. Topics explicitly remembered by the user but not found are marked as **Needs recovery** or **Partial recovery**. To make the catalogue exhaustive, any missing chat export or original guide can be added later without changing the app structure.

## Why some pages are deliberately incomplete

A prompt-only record is not the same thing as a complete architecture. For example, the last-10-minute aggregation question survives as a prompt, not its accepted design; the Google Docs and Elasticsearch PDF Searcher source discussions were not recovered. These pages list what needs to be restored and do not silently fill the gap with a generic solution.