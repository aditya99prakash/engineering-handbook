# 41. ChatGPT-style streaming application: run APIs and resumable SSE {#workbook-chat-app}

## 41.1 Resource model

A conversation contains messages. A user action creates a run. A run may emit many transient token/delta events but has a durable terminal assistant message. Persisting every token is often too expensive; persist enough state to resume or fail clearly, and guarantee the final answer is durable.

```http
POST /v1/conversations/{conversationId}/runs
Idempotency-Key: run-77
{
  "input": { "text": "Explain virtual threads." },
  "model": "model-alias",
  "stream": true
}
```

Response:

```json
{
  "runId": "run-901",
  "status": "QUEUED",
  "eventsUrl": "/v1/runs/run-901/events",
  "cancelUrl": "/v1/runs/run-901/cancel"
}
```

## 41.2 SSE event contract

```http
GET /v1/runs/run-901/events
Accept: text/event-stream
Last-Event-ID: 42
```

```text
id: 43
event: message.delta
data: {"runId":"run-901","messageId":"msg-3","delta":"Virtual threads make blocking"}

id: 44
event: message.delta
data: {"runId":"run-901","messageId":"msg-3","delta":" I/O cheaper in terms of platform-thread usage."}

id: 45
event: run.completed
data: {"runId":"run-901","messageId":"msg-3","status":"COMPLETED"}

```

The server sends heartbeat comments to keep idle proxies from closing the connection. The client handles reconnect with `Last-Event-ID`; event IDs are monotonic within a run. If the event buffer has expired, return a resync response and let the client fetch the durable run/message snapshot.

## 41.3 State persistence and cancellation

A `Run` row contains status, requested model, created time, started time, terminal time, cancellation flag, error class, token counts and conversation/message IDs. A run transitions through `QUEUED -> ADMITTED -> GENERATING -> COMPLETED` or `FAILED/CANCELLED`. Cancellation is a command to the generation worker; it is not equivalent to the HTTP connection closing. When the user closes the tab, generation may continue depending on product semantics.

Persist the final assistant message and the transition to `COMPLETED` transactionally. If the server crashes after streaming the final delta but before storing the message, the UI saw an answer that the conversation history cannot recover. The terminal commit is the durability boundary; stream completion should only be sent after it.

---

# 42. Google Docs collaboration: operation envelope, version check and persistence {#workbook-google-docs}

## 42.1 REST and WebSocket contract

Create a document, read a snapshot and submit edits via a collaboration session:

```http
POST /v1/documents
{ "title": "Design notes", "initialContent": "" }

GET /v1/documents/{documentId}

POST /v1/documents/{documentId}/sessions
{ "clientId": "client-a", "lastKnownVersion": 104 }
```

WebSocket operation envelope:

```json
{
  "type": "OPERATION",
  "documentId": "doc-77",
  "clientId": "client-a",
  "clientSequence": 18,
  "baseVersion": 104,
  "operationId": "op-a-18",
  "operation": { "kind": "INSERT", "position": 12, "text": "atomic " }
}
```

The server acknowledges the canonical version and broadcasts the transformed operation. Clients must not assume their local operation was accepted unchanged if other users edited the same range.

## 42.2 Persistence schema

```sql
CREATE TABLE documents (
  document_id UUID PRIMARY KEY,
  owner_id UUID NOT NULL,
  title TEXT NOT NULL,
  current_version BIGINT NOT NULL DEFAULT 0,
  snapshot_object_key TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE document_operations (
  document_id UUID NOT NULL,
  version BIGINT NOT NULL,
  operation_id TEXT NOT NULL,
  client_id TEXT NOT NULL,
  base_version BIGINT NOT NULL,
  operation JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(document_id, version),
  UNIQUE(document_id, operation_id)
);
```

The append-only operation log is authoritative between snapshots. A snapshot at version 500 plus operations 501–540 reconstructs version 540. Snapshot writes should be versioned and atomic: write the snapshot blob first, then update its pointer in Postgres only after the object is durable.

## 42.3 Version ordering and reconnect

The server serializes operation application per document (for example, one actor/partition per `documentId`). The operation is transformed against operations committed since `baseVersion`, then appended with the next canonical version and broadcast. For stale clients beyond the retained transform history, return a resync instruction and the latest snapshot rather than attempting a transform against missing operations.

OT and CRDT are alternatives with different operation/metadata models. Do not mix an OT transform function with CRDT identifiers without defining a conversion. The chapter's design chooses one protocol per document type and versions it explicitly.

---

# 43. Metrics monitoring: ingestion payload, time-series rollups and alert rules {#workbook-metrics}

## 43.1 Agent payload and ingestion API

A metric point includes a metric name, timestamp, numeric value and bounded label set:

```json
{
  "agentId": "agent-17",
  "batchId": "batch-20261224-0019",
  "points": [
    { "name": "http.server.duration_ms", "timestamp": 1766590200123, "value": 27.4, "labels": { "service": "search", "host": "search-03", "region": "ap-south-1" } },
    { "name": "http.server.requests", "timestamp": 1766590200123, "value": 1, "labels": { "service": "search", "host": "search-03", "status": "200" } }
  ]
}
```

Agents batch points and compress transport. The ingestion service authenticates agent identity, checks timestamp skew and label cardinality/size, assigns an ingestion ID and writes to a durable log (Kafka or equivalent). Partition by a stable series/metric key so related events are routed together where stateful aggregation needs it. The sample payload is illustrative; an actual protocol may use Protobuf/OTLP rather than JSON.

## 43.2 Cardinality and physical data model

A time series is a metric name plus label set. A label such as `request_id` or `user_id` can create near-unbounded cardinality and should not be accepted as a label without explicit justification. Keep high-cardinality dimensions in logs/traces or exemplars instead of indexing them as permanent metric labels.

A logical relational model might be:

```sql
CREATE TABLE metric_series (
  series_id BIGINT PRIMARY KEY,
  metric_name TEXT NOT NULL,
  labels_hash BYTEA NOT NULL,
  labels JSONB NOT NULL,
  UNIQUE(metric_name, labels_hash)
);
CREATE TABLE metric_samples (
  series_id BIGINT NOT NULL,
  sample_time TIMESTAMPTZ NOT NULL,
  value DOUBLE PRECISION NOT NULL,
  PRIMARY KEY(series_id, sample_time)
) PARTITION BY RANGE(sample_time);
```

At the source scenario's five-million-samples/second scale, this is a **logical model**, not a recommendation to insert every point into one Postgres table. A production time-series/columnar engine partitions by time and series hash, compresses samples, stores downsampled rollups and separates hot recent data from cold historical retention.

## 43.3 Flink window example

For a per-service, per-minute request count and latency sum, key by `(service, region)` and aggregate in event time. Keep event timestamps distinct from processing time. A watermark is an estimate of event-time progress; late events require a documented policy (allowed lateness, side output or correction of prior rollup).

```java
DataStream<MetricPoint> points = env
    .fromSource(kafkaSource, watermarks, "metrics-kafka")
    .map(this::parseAndValidate)
    .keyBy(p -> Tuple2.of(p.service(), p.region()))
    .window(TumblingEventTimeWindows.of(Time.minutes(1)))
    .aggregate(new MetricsMinuteAggregate());
```

The aggregate should store only what downstream queries need: count, sum, min/max, histogram buckets or mergeable sketches. A Count-Min Sketch estimates heavy hitters but overestimates under collisions; it is not a substitute for exact billing or financial counts.

## 43.4 Dashboard query and alert payload

```http
POST /v1/query/range
{
  "metric": "http.server.duration_ms",
  "filters": { "service": "search", "region": "ap-south-1" },
  "start": "2026-12-24T15:00:00Z",
  "end": "2026-12-24T16:00:00Z",
  "stepSeconds": 15,
  "aggregation": "P95"
}
```

Alert definition:

```json
{
  "alertId": "alert-search-p99",
  "query": { "metric": "http.server.duration_ms", "aggregation": "P99", "filters": { "service": "search" } },
  "condition": { "operator": ">", "threshold": 500, "forSeconds": 300 },
  "evaluationIntervalSeconds": 30,
  "notificationPolicyId": "oncall-search"
}
```

Alert state machine: `OK -> PENDING -> FIRING -> RESOLVED`. The `forSeconds` duration avoids firing on one transient sample. Deduplicate alert instances by `(alertId, label-set fingerprint)`. The alert evaluator should use recent rollups with explicit late-data semantics; dashboard queries can tolerate more delay than alert decisions.

---

# 44. Calendar: recurrence, instance overrides and notification scheduling {#workbook-calendar}

## 44.1 API examples

```http
POST /v1/calendars/{calendarId}/events
{
  "title": "Design review",
  "start": "2027-01-05T09:00:00",
  "end": "2027-01-05T10:00:00",
  "timeZone": "Asia/Kolkata",
  "recurrence": { "frequency": "WEEKLY", "byDay": ["TU"], "until": "2027-03-30" },
  "attendees": ["user-1", "user-2"],
  "reminders": [{ "method": "PUSH", "minutesBefore": 10 }]
}
```

The event definition is not the same thing as every materialized occurrence. Store the recurrence rule plus the original local start/time zone. An instance override keyed by `(series_id, original_start)` can change the title/time or mark one occurrence cancelled without rewriting the whole series.

## 44.2 Relational model

```sql
CREATE TABLE event_series (
  series_id UUID PRIMARY KEY,
  calendar_id UUID NOT NULL,
  title TEXT NOT NULL,
  start_local TIMESTAMP NOT NULL,
  end_local TIMESTAMP NOT NULL,
  time_zone TEXT NOT NULL,
  rrule TEXT,
  version BIGINT NOT NULL DEFAULT 1
);
CREATE TABLE event_instances (
  instance_id UUID PRIMARY KEY,
  series_id UUID NOT NULL REFERENCES event_series(series_id),
  original_start TIMESTAMPTZ NOT NULL,
  actual_start TIMESTAMPTZ NOT NULL,
  actual_end TIMESTAMPTZ NOT NULL,
  cancelled BOOLEAN NOT NULL DEFAULT FALSE,
  UNIQUE(series_id, original_start)
);
CREATE TABLE event_attendees (
  series_id UUID NOT NULL,
  user_id UUID NOT NULL,
  response TEXT NOT NULL,
  PRIMARY KEY(series_id, user_id)
);
CREATE TABLE event_overrides (
  series_id UUID NOT NULL,
  original_start TIMESTAMPTZ NOT NULL,
  override_json JSONB NOT NULL,
  PRIMARY KEY(series_id, original_start)
);
```

A free/busy query expands recurrence only over the requested bounded interval and returns merged busy intervals; never expand an infinite recurrence forever. Index `event_instances(actual_start, actual_end)` and user participation/read models for the access patterns. The authoritative recurrence rule belongs to `event_series`; an `EventInstance` or user read model is a projection/materialization.

## 44.3 Outbox and reminder rescheduling

Changing an event should create a versioned event-change outbox record in the same transaction as the new series/override state. Reminder scheduling consumes that event, cancels/supersedes the previous reminder generation and writes new notification schedules. Include `eventVersion` and `reminderGeneration` in each reminder job so an old queued message can detect that it is stale before sending.

A reminder payload:

```json
{
  "notificationId": "not-101",
  "eventId": "evt-41",
  "eventVersion": 9,
  "reminderGeneration": 3,
  "recipientId": "user-2",
  "deliverAt": "2027-01-05T08:50:00Z",
  "method": "PUSH"
}
```

---

# 45. WhatsApp-style messaging: send, inbox sync and receipt event payloads {#workbook-messaging}

## 45.1 Durable send contract

```http
POST /v1/conversations/{conversationId}/messages
Idempotency-Key: msg-client-88
{
  "clientMessageId": "client-msg-88",
  "type": "TEXT",
  "body": "Are we still meeting at 6?"
}
```

Response:

```json
{
  "messageId": "msg-2001",
  "conversationSequence": 441,
  "createdAt": "2026-12-24T15:55:00Z",
  "status": "ACCEPTED"
}
```

Persist the message and per-recipient inbox delivery intent before attempting best-effort push. The earlier recovered WhatsApp diagrams specifically show Message + Inbox persistence before Pub/Sub delivery, with chat servers forwarding notifications over WebSocket and reconnect through Inbox sync. This order is the durability boundary.

## 45.2 Tables and inbox cursor

```sql
CREATE TABLE messages (
  message_id UUID PRIMARY KEY,
  conversation_id UUID NOT NULL,
  sequence BIGINT NOT NULL,
  sender_id UUID NOT NULL,
  body JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(conversation_id, sequence),
  UNIQUE(sender_id, message_id)
);
CREATE TABLE inbox_items (
  recipient_id UUID NOT NULL,
  conversation_id UUID NOT NULL,
  sequence BIGINT NOT NULL,
  message_id UUID NOT NULL,
  delivered_at TIMESTAMPTZ,
  read_at TIMESTAMPTZ,
  PRIMARY KEY(recipient_id, conversation_id, sequence)
);
```

The client syncs using a cursor:

```http
GET /v1/inbox/sync?conversationId=conv-3&afterSequence=438&limit=100
```

If the client reconnects after a missed Pub/Sub event, the server reads durable inbox rows with sequence greater than the client's cursor. Push is a hint that new data exists; it is not the source of truth. Group conversations can have many recipient inbox rows; batching/fanout must be bounded.

## 45.3 WebSocket notification

```json
{
  "type": "MESSAGE_AVAILABLE",
  "conversationId": "conv-3",
  "messageId": "msg-2001",
  "sequence": 441,
  "syncCursor": "441"
}
```

A WebSocket notification need not carry the full message body; the client can fetch/sync canonical content. This reduces data leakage through stale device connections and simplifies reconnect replay.

---

# 46. LinkedIn-style typeahead, trending and social-graph examples {#workbook-linkedin}

## 46.1 Typeahead endpoint and index document

```http
GET /v1/typeahead?q=ada&types=PERSON,COMPANY&limit=10
```

An indexed person document might contain `entityId`, `entityType`, `displayName`, normalized prefix/suggest fields, headline, company, visibility and connection-degree metadata. The API should filter private/deactivated entities before response. Prefix search can use edge n-grams or a completion suggester; choose based on typo tolerance, ranking and update frequency.

## 46.2 Trending URL aggregation

An event producer emits `ArticleShared` with `urlId`, actor, timestamp and surface. A stream processor updates per-time-bucket counters and maintains a top-K candidate set. A Count-Min Sketch can estimate heavy hitters, but final top-K should verify candidates against more exact counters. Retain bucket granularity (e.g. minute/hour/day) long enough to support the requested trending window, and expire old buckets.

```json
{
  "eventId": "share-1001",
  "urlId": "url-42",
  "actorId": "user-7",
  "sharedAt": "2026-12-24T15:58:00Z",
  "source": "FEED"
}
```

## 46.3 Connection degree lookup

Store graph edges as undirected or reciprocal directed rows depending on the chosen graph model. For a small bounded-degree question, bidirectional BFS can search from both endpoints and stop when frontiers meet. A cached first-/second-degree list may accelerate common queries, but is a derived projection and can be stale after disconnect/block events. Privacy and block filters must apply to every path, not only the final UI list.

---

# 47. Monitoring output correctness: defining a detector without a golden answer {#workbook-monitor-correctness}

## 47.1 Input classes and stable comparison

When expected output is unknown, do not compare arbitrary output strings. Classify inputs into stable behavioral categories and compute time-series metrics per class: count, sum, mean, variance, min/max, mode and distribution sketches. Track output dimensions that should remain invariant or change only within a bound.

```json
{
  "jobId": "ranker-v12",
  "windowStart": "2026-12-24T15:00:00Z",
  "class": "SHORT_QUERY_WITH_NO_RESULTS",
  "count": 12400,
  "zeroResultCount": 392,
  "meanLatencyMs": 81.2,
  "p95LatencyMs": 210.4,
  "outputCardinality": 9.7
}
```

A detector compares these distributions with a historical baseline, not a single hard-coded expected answer. Use minimum sample counts, seasonal windows and robust statistics so low volume or normal daily patterns do not trigger false alarms. A change detector should emit evidence, confidence and the feature/class dimensions that contributed to the anomaly.

---

# 48. CDC and transactional outbox: concrete event envelope and consumer inbox {#workbook-cdc-outbox}

## 48.1 Outbox schema and event envelope

```sql
CREATE TABLE outbox_events (
  event_id UUID PRIMARY KEY,
  aggregate_type TEXT NOT NULL,
  aggregate_id TEXT NOT NULL,
  aggregate_version BIGINT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  UNIQUE(aggregate_type, aggregate_id, aggregate_version, event_type)
);
```

Envelope:

```json
{
  "eventId": "evt-9",
  "eventType": "PaymentAuthorized",
  "schemaVersion": 2,
  "aggregate": { "type": "PaymentIntent", "id": "pi-771", "version": 8 },
  "occurredAt": "2026-12-24T16:00:00Z",
  "traceId": "trace-88",
  "payload": { "amountMinor": 129900, "currency": "INR" }
}
```

## 48.2 Consumer inbox

```sql
CREATE TABLE consumer_inbox (
  consumer_name TEXT NOT NULL,
  event_id UUID NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(consumer_name, event_id)
);
```

The consumer transaction first inserts the inbox row. If the key already exists, it acknowledges the duplicate and does no further work. If it is new, it updates the projection and commits both the inbox record and projection mutation together. Do not write the dedupe record in a separate transaction from the side effect; a crash between them creates either duplicate work or lost work.

## 48.3 Ordering and replay

Partition the topic by `aggregate_id` when per-aggregate ordering is required. Consumers should still compare `aggregate_version` and reject stale/out-of-order projection updates. Replay should be an explicit operational action with a consumer version or target projection rebuild; do not blindly replay side effects such as payment capture or email send.

---

# 49. Low-level design implementation contracts and executable examples {#workbook-lld}

This chapter adds concrete contracts to the LLD exercises. These are intentionally small, but they show the state transition and concurrency boundary that a UML diagram alone cannot convey.

## 49.1 Composable file search: criterion interface and boolean composition

The earlier file-search discussion established an important design correction: a criterion is already a predicate/specification. Do not wrap every criterion in a second redundant `Specification` type. All leaves and composites implement the same interface.

```java
interface SearchCriterion {
    boolean matches(FileMetadata file);
}

final class NameContains implements SearchCriterion {
    private final String term;
    NameContains(String term) { this.term = term.toLowerCase(Locale.ROOT); }
    public boolean matches(FileMetadata file) {
        return file.name().toLowerCase(Locale.ROOT).contains(term);
    }
}

final class AndCriterion implements SearchCriterion {
    private final List<SearchCriterion> children;
    AndCriterion(SearchCriterion... children) {
        this.children = List.of(children);
    }
    public boolean matches(FileMetadata file) {
        for (int i = 0; i < children.size(); i++) {
            if (!children.get(i).matches(file)) return false;
        }
        return true;
    }
}

final class NotCriterion implements SearchCriterion {
    private final SearchCriterion child;
    NotCriterion(SearchCriterion child) { this.child = Objects.requireNonNull(child); }
    public boolean matches(FileMetadata file) { return !child.matches(file); }
}
```

The full search API can accept a `SearchCriterion` tree and stream candidates through it. `AndCriterion`, `OrCriterion` and `NotCriterion` are ordinary composite criteria; a builder is not required unless construction complexity genuinely warrants it.

## 49.2 Notification router: policy result and delivery outcome

Model urgency and user preferences as a routing decision, then represent each channel attempt independently:

```java
record DeliveryAttempt(Channel channel, DeliveryStatus status, String providerId, String error) {}
record RoutingDecision(List<Channel> channels, String policyReason) {}

enum Channel { EMAIL, SMS, PUSH }
enum DeliveryStatus { ACCEPTED, RETRYABLE_FAILURE, PERMANENT_FAILURE, SUPPRESSED }
```

An urgent notification may select all enabled channels; normal notification may select only user-preferred channels. The result should report each channel outcome. A boolean `sent` loses partial-success information (for example, push accepted while email timed out). Provider callbacks should update the attempt by idempotent provider message ID.

## 49.3 WhatsApp read receipts: monotonic Java transition

A thread-safe receipt update should not allow a late delivery event to move a receipt backwards after a read event:

```java
final class ReceiptState {
    private long deliveredAt = -1;
    private long readAt = -1;

    synchronized boolean markDelivered(long now) {
        if (deliveredAt >= 0 || readAt >= 0) return false;
        deliveredAt = now;
        return true;
    }

    synchronized boolean markRead(long now) {
        if (readAt >= 0) return false;
        if (deliveredAt < 0) deliveredAt = now;
        readAt = Math.max(now, deliveredAt);
        return true;
    }
}
```

For persistence, the equivalent is a conditional update using `COALESCE(delivered_at, :now)` and `COALESCE(read_at, :now)` and a transaction keyed by `(message_id, recipient_id)`. Validate that the actor is a recipient before applying the update.

## 49.4 Movie booking: atomic seat reservation SQL

A single-process boolean matrix is fine for a machine-coding exercise; it is not safe across multiple application instances. A relational implementation can represent each show seat explicitly:

```sql
CREATE TABLE show_seats (
  show_id UUID NOT NULL,
  row_no INTEGER NOT NULL,
  seat_no INTEGER NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('AVAILABLE','HELD','BOOKED')),
  hold_id UUID,
  hold_expires_at TIMESTAMPTZ,
  version BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY(show_id, row_no, seat_no)
);
```

For a requested seat set, begin a transaction, lock all rows in a deterministic order with `FOR UPDATE`, verify every seat is `AVAILABLE` (or an expired hold), update them to `HELD`, insert the booking and commit. Deterministic lock order reduces deadlock risk. Payment confirmation changes `HELD -> BOOKED`; timeout changes `HELD -> AVAILABLE` only when the hold ID/version still matches.

## 49.5 Producer-consumer: bounded queue and shutdown

Use a bounded queue to make overload explicit. A poison pill must be enqueued once per consumer after all producers have stopped; otherwise a late producer can enqueue work behind the sentinels. Define whether shutdown drains queued work or abandons it. Preserve thread interruption instead of swallowing it.

## 49.6 Delayed scheduler: stale task cancellation

Represent task status as an enum (`SCHEDULED`, `DISPATCHED`, `RUNNING`, `CANCELLED`, `COMPLETED`) and use conditional transitions. Cancellation succeeds only before dispatch or before execution begins, depending on the API contract. Use monotonic time for local delays (`System.nanoTime`) and absolute `Instant` for persisted calendar deadlines.

## 49.7 Test matrix as part of the design

For every machine-coding design, include at least: empty input, invalid input, duplicate ID, repeated command, boundary timestamp, cancellation race, concurrent calls, partial failure, and deterministic ordering. Tests are not an afterthought; they are executable statements of the invariants.

---

# 50. What a complete design chapter must leave behind {#workbook-checklist}

For every new HLD chapter added to the book, the expected artefacts are:

| Artefact | Minimum content |
|---|---|
| Requirements | Functional requirements, SLOs, explicit non-goals and assumptions |
| Capacity | Arrival/peak QPS, storage, bandwidth, concurrency and retention with units |
| API | Method/path, auth, headers, request/response, errors, pagination and idempotency |
| Data model | Entities, DDL or key schema, primary/unique keys, indexes and partition key |
| Architecture | Components, trust boundaries, sync/async paths and system of record |
| Walkthrough | One create/write flow, one read/query flow and one background flow |
| Code | Critical atomic operation, state transition, query or consumer pseudocode |
| Correctness | Invariants, ordering, consistency, duplicate and concurrency behavior |
| Failure | Timeout, retry, partial commit, replay, unavailable dependency and recovery |
| Operations | Metrics, dashboards, alerts, capacity triggers and runbooks |
| Tests | Happy path, boundaries, concurrency, fault injection and replay |

A design that only contains a diagram and a few technology names is an outline, not a completed chapter. The book will use this checklist to guide future expansions and source batches.