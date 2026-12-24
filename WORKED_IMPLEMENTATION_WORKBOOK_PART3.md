# 35. Instagram: upload sessions, post records and feed fanout {#workbook-instagram}

## 35.1 Upload API and object storage

Do not send multi-gigabyte media through the post-creation API. Create an upload session and let the client upload directly to object storage using a short-lived signed URL or multipart-upload credentials.

```http
POST /v1/media/uploads
```

```json
{
  "mediaType": "VIDEO",
  "fileName": "clip.mp4",
  "contentType": "video/mp4",
  "sizeBytes": 4294967296
}
```

Response:

```json
{
  "mediaId": "med-1042",
  "uploadId": "upl-88",
  "uploadMode": "MULTIPART",
  "partSizeBytes": 16777216,
  "parts": [{ "partNumber": 1, "url": "https://object-store/..." }],
  "expiresAt": "2026-12-24T17:00:00Z"
}
```

After multipart completion, a media processor validates the container, generates thumbnails/transcodes, and emits `MediaReady`. The post can remain `PROCESSING` until the media rendition is available.

## 35.2 Relational records and denormalized feed rows

```sql
CREATE TABLE posts (
  post_id UUID PRIMARY KEY,
  author_id UUID NOT NULL,
  media_id UUID NOT NULL,
  caption TEXT,
  visibility TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  status TEXT NOT NULL,
  version BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX posts_author_created_idx ON posts(author_id, created_at DESC, post_id DESC);

CREATE TABLE follows (
  follower_id UUID NOT NULL,
  followee_id UUID NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (follower_id, followee_id),
  CHECK (follower_id <> followee_id)
);
CREATE INDEX follows_by_followee_idx ON follows(followee_id, follower_id);

CREATE TABLE home_feed_items (
  user_id UUID NOT NULL,
  post_created_at TIMESTAMPTZ NOT NULL,
  post_id UUID NOT NULL,
  author_id UUID NOT NULL,
  PRIMARY KEY (user_id, post_created_at DESC, post_id DESC),
  UNIQUE (user_id, post_id)
);
```

The feed table is a derived read model, not the canonical post store. On a new post, fanout-on-write inserts a row for each follower. A large celebrity account can have millions of followers, making synchronous fanout unbounded; use fanout-on-read or a hybrid strategy for high-follower authors. The source notes emphasize this read/write amplification trade-off.

## 35.3 APIs and feed cursor

```http
POST /v1/posts
{
  "mediaId": "med-1042",
  "caption": "Sunset walk",
  "visibility": "FOLLOWERS"
}
```

```http
GET /v1/users/me/feed?limit=20&cursor=eyJ0cyI6...
```

A feed cursor should encode `(post_created_at, post_id)` rather than an offset. The query:

```sql
SELECT post_id, author_id, post_created_at
FROM home_feed_items
WHERE user_id = :user_id
  AND (post_created_at, post_id) < (:cursor_ts, :cursor_post_id)
ORDER BY post_created_at DESC, post_id DESC
LIMIT :limit;
```

The service then batch-loads canonical post/media metadata, filters blocked/private relationships and returns CDN URLs. Do not expose internal object-store keys. For a celebrity post, merge a small fanout-on-read result set with the materialized feed and deduplicate by `post_id`.

## 35.4 Idempotent fanout worker

Use a unique key `(user_id, post_id)` so replaying a `PostPublished` event cannot create duplicate feed items:

```sql
INSERT INTO home_feed_items(user_id,post_created_at,post_id,author_id)
SELECT follower_id, :created_at, :post_id, :author_id
FROM follows
WHERE followee_id = :author_id
ON CONFLICT (user_id, post_id) DO NOTHING;
```

In practice, large follower lists should be paged and checkpointed. Track fanout completion separately from post creation. A post can be visible through the author's profile while feed fanout is still in progress.

---

# 36. Distributed cache: client contract, LRU node and cluster protocol {#workbook-distributed-cache}

## 36.1 API and semantics

A cache is not just `get` and `put`; define TTL, eviction, null values, serialization, maximum item size and consistency:

```http
PUT /v1/cache/{namespace}/{key}
{
  "value": { "plan": "pro", "features": ["search", "export"] },
  "ttlMillis": 300000,
  "expectedVersion": 12
}

GET /v1/cache/{namespace}/{key}
DELETE /v1/cache/{namespace}/{key}
```

Possible results include `HIT`, `MISS`, `EXPIRED`, `EVICTED`, `VERSION_CONFLICT` and `UNAVAILABLE`. A miss must not be confused with a stored JSON null; use an explicit envelope.

## 36.2 Local LRU implementation sketch

The standard LRU combines a hash map with a doubly linked list. The map provides expected `O(1)` lookup; the list moves the most recently accessed node to the front and evicts the tail. TTL adds a second dimension: an entry can be expired even when it is not the least recently used.

```java
final class LruCache<K, V> {
  private final int capacity;
  private final Map<K, Node<K,V>> index = new HashMap<>();
  private final LinkedHashMap<K, Node<K,V>> order =
      new LinkedHashMap<>(16, 0.75f, true);

  LruCache(int capacity) {
    if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
    this.capacity = capacity;
  }

  synchronized Optional<V> get(K key, long nowMillis) {
    Node<K,V> node = order.get(key);
    if (node == null) return Optional.empty();
    if (node.expiresAtMillis <= nowMillis) {
      order.remove(key); index.remove(key); return Optional.empty();
    }
    return Optional.ofNullable(node.value);
  }

  synchronized void put(K key, V value, long expiresAtMillis) {
    Node<K,V> node = new Node<>(key, value, expiresAtMillis);
    index.put(key, node); order.put(key, node);
    while (order.size() > capacity) {
      K eldest = order.keySet().iterator().next();
      order.remove(eldest); index.remove(eldest);
    }
  }

  private record Node<K,V>(K key, V value, long expiresAtMillis) {}
}
```

This illustrates LRU behavior but uses one monitor for simplicity. A production local cache may use segmented locks, a concurrent maintenance queue or a proven library. Expiration cleanup can be lazy-on-read plus periodic sweeping.

## 36.3 Sharding and routing

For a distributed cache, the client computes a consistent-hash/rendezvous-hash owner from `(namespace,key)` and routes to that node. Virtual nodes help distribute ownership. Membership changes require a controlled remapping protocol; clients need a current membership epoch so stale clients do not continue sending writes to an old owner. Replicas can be synchronous or asynchronous; describe the acknowledged-write guarantee explicitly.

A `GET` to the owner can read local data. With replication factor two, the owner may asynchronously copy mutations to a replica. If strict read-after-write is required, route reads to the owner or carry a version token. Do not state “replicated” as equivalent to “consistent.”

---

# 37. Online auction: bid contract and serialized winner selection {#workbook-auction}

## 37.1 API contract

```http
POST /v1/auctions/{auctionId}/bids
Idempotency-Key: 7aa...
{
  "amountMinor": 125000,
  "currency": "USD",
  "maxAutoBidMinor": 150000
}
```

```json
{
  "bidId": "bid-91",
  "auctionId": "auc-7",
  "accepted": true,
  "currentPriceMinor": 125000,
  "leaderUserId": "user-42",
  "auctionVersion": 188,
  "acceptedAt": "2026-12-24T15:45:00Z"
}
```

Money should be stored as integer minor units plus currency, not binary floating point. The API should return whether the bid was accepted and the resulting auction version; the UI's live update is a projection of that committed state.

## 37.2 Schema and invariant

```sql
CREATE TABLE auctions (
  auction_id UUID PRIMARY KEY,
  status TEXT NOT NULL,
  starts_at TIMESTAMPTZ NOT NULL,
  ends_at TIMESTAMPTZ NOT NULL,
  reserve_minor BIGINT,
  current_price_minor BIGINT NOT NULL,
  leader_user_id UUID,
  version BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE bids (
  bid_id UUID PRIMARY KEY,
  auction_id UUID NOT NULL REFERENCES auctions(auction_id),
  bidder_id UUID NOT NULL,
  amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
  accepted BOOLEAN NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (auction_id, bidder_id, bid_id)
);
```

The critical invariant is that accepted bids are ordered and the current leader/price reflect the highest accepted bid under the auction's tie-breaking rule. A single database row lock is a simple, correct starting point:

```sql
BEGIN;
SELECT status, ends_at, current_price_minor, version
FROM auctions WHERE auction_id = :id FOR UPDATE;
-- Validate status = OPEN, now() < ends_at, and amount > current price.
INSERT INTO bids(..., accepted) VALUES (..., TRUE);
UPDATE auctions
SET current_price_minor = :amount,
    leader_user_id = :bidder,
    version = version + 1
WHERE auction_id = :id;
INSERT INTO outbox(event_type,payload) VALUES ('BidAccepted', :event);
COMMIT;
```

A hot auction becomes a hot row. This is acceptable for one auction if the per-auction write rate is moderate. If an auction requires extreme bid throughput, partitioning bids by auction does not remove the need to serialize winner selection; use a single-writer actor/partition per auction or a sequencer and preserve its ordering contract.

## 37.3 Live updates and replay

Publish `BidAccepted` after commit. A WebSocket/SSE payload includes `auctionId`, `auctionVersion`, `currentPrice`, `leader`, and `eventId`. Clients discard events whose version is not greater than the last applied version. On reconnect, call `GET /v1/auctions/{id}` to load a consistent snapshot, then resume from a sequence cursor if the event service supports replay.

Never let an ephemeral WebSocket event be the only record of a bid. The database row and event/outbox are durable; the live channel is best-effort delivery.

---

# 38. Distributed scheduler: concrete Postgres/outbox worker contract {#workbook-scheduler}

## 38.1 API contract and recurrence representation

```http
POST /v1/jobs
Idempotency-Key: job-create-4a9
{
  "taskType": "SEND_REPORT",
  "payload": { "reportId": "r-100", "recipientId": "u-9" },
  "schedule": {
    "type": "CRON",
    "expression": "0 9 * * MON-FRI",
    "timeZone": "Asia/Kolkata"
  },
  "misfirePolicy": "FIRE_ONCE_NOW",
  "maxAttempts": 5
}
```

Return a `jobId`, next occurrence, current status and schedule version. Provide `GET /v1/jobs/{jobId}`, `PATCH /v1/jobs/{jobId}`, `DELETE /v1/jobs/{jobId}` and `GET /v1/jobs/{jobId}/executions?cursor=...`.

## 38.2 Claim due work with SKIP LOCKED

A scheduler/materializer can claim due schedule rows in short transactions:

```sql
WITH due AS MATERIALIZED (
  SELECT job_id, next_run_at
  FROM jobs
  WHERE enabled = TRUE AND next_run_at <= now()
  ORDER BY next_run_at
  FOR UPDATE SKIP LOCKED
  LIMIT 500
), created AS (
  INSERT INTO executions(execution_id,job_id,scheduled_for,state,attempt)
  SELECT gen_random_uuid(), job_id, next_run_at, 'SCHEDULED', 0
  FROM due
  ON CONFLICT (job_id, scheduled_for) DO NOTHING
  RETURNING execution_id, job_id, scheduled_for
), emitted AS (
  INSERT INTO outbox_events(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, payload)
  SELECT gen_random_uuid(), 'Execution', execution_id::text, 1, 'ExecutionQueued',
         jsonb_build_object('executionId', execution_id, 'jobId', job_id, 'scheduledFor', scheduled_for)
  FROM created
  RETURNING event_id
)
UPDATE jobs j
SET next_run_at = next_occurrence(j.schedule, d.next_run_at, j.time_zone),
    version = version + 1,
    updated_at = now()
FROM due d
WHERE j.job_id = d.job_id;
```

The same transaction must advance `next_run_at` and add an outbox event for newly created executions. In the actual implementation, update the selected due rows through a `RETURNING` CTE so the exact rows claimed are advanced; do not run a second unbounded scan after the transaction.

## 38.3 Worker claim and fencing

A worker should not treat receiving a queue message as ownership forever. Claim the execution with a conditional transition:

```sql
UPDATE executions
SET state = 'RUNNING',
    worker_id = :worker,
    lease_until = now() + interval '60 seconds',
    lease_version = lease_version + 1,
    started_at = COALESCE(started_at, now())
WHERE execution_id = :id
  AND (state IN ('QUEUED','RETRY_WAIT') OR
       (state = 'RUNNING' AND lease_until < now()))
RETURNING lease_version, attempt;
```

The worker carries `lease_version` as a fencing token. A stale worker with an older version must not be allowed to commit state after a newer worker has reclaimed the task. External effects still need an idempotency key such as `execution_id`.

## 38.4 Retry payload and terminal state

```json
{
  "eventId": "evt-77",
  "executionId": "exec-101",
  "jobId": "job-22",
  "scheduledFor": "2026-12-24T09:00:00Z",
  "attempt": 2,
  "leaseVersion": 9,
  "taskType": "SEND_REPORT",
  "payload": { "reportId": "r-100", "recipientId": "u-9" }
}
```

Use exponential backoff with jitter and cap the delay. Treat schema/validation errors as terminal, network timeouts as retryable, and downstream throttling according to its `Retry-After`. Persist each attempt and its error class. The queue visibility timeout and database lease should be coordinated; if work outlives the visibility timeout, extend it or risk duplicate execution.

---

# 39. News aggregator: ingestion records and feed pagination {#workbook-news}

## 39.1 Feed API

```http
GET /v1/feed?topic=technology&limit=20&cursor=...
```

The cursor carries a stable ordering tuple `(published_at, article_id)` and a feed-generation/version marker where required. Response:

```json
{
  "items": [
    {
      "articleId": "art-01",
      "title": "A new database engine is released",
      "source": { "sourceId": "src-8", "name": "Example News" },
      "publishedAt": "2026-12-24T08:45:00Z",
      "canonicalUrl": "https://publisher.example/story",
      "summary": "...",
      "topics": ["technology", "databases"]
    }
  ],
  "nextCursor": "eyJwdWJsaXNoZWRBdCI6..."
}
```

## 39.2 Data model and deduplication

Store `Source`, `Article`, `ArticleTopic`, `UserTopicPreference` and `FeedItem`. Normalize URLs (scheme/host normalization, remove known tracking parameters, canonical redirect resolution) and compute a content fingerprint. Unique constraints on normalized URL and fingerprint prevent the same story from appearing repeatedly from one source or across syndication sources; content fingerprint collisions must be reviewed before merging unrelated articles.

A source crawler emits `ArticleDiscovered`; a parser extracts title/body/published time; a deduplicator decides whether it is a new article or another source copy; a ranking stage attaches topics and scores. Feed generation is asynchronous, and the reader path merges recent global stories with user-specific ranking/cache data.

## 39.3 SQL access path

```sql
CREATE TABLE articles (
  article_id UUID PRIMARY KEY,
  source_id UUID NOT NULL,
  normalized_url TEXT NOT NULL UNIQUE,
  content_hash BYTEA,
  title TEXT NOT NULL,
  summary TEXT,
  published_at TIMESTAMPTZ,
  discovered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  status TEXT NOT NULL
);
CREATE INDEX articles_published_idx ON articles(published_at DESC, article_id DESC);
CREATE INDEX articles_content_hash_idx ON articles(content_hash);
```

The feed query uses stable keyset pagination, not `OFFSET`, and filters hidden/blocked sources before the page is assembled. A cache key includes the user's preference version so preference changes do not continue serving stale results.

---

# 40. Payment platform: intent API, double-entry ledger and webhook delivery {#workbook-payments}

## 40.1 API contract

```http
POST /v1/payment-intents
Idempotency-Key: pay-creation-88
{
  "orderId": "ord-401",
  "amountMinor": 129900,
  "currency": "INR",
  "paymentMethodToken": "pm_tok_...",
  "returnUrl": "https://shop.example/checkout/complete"
}
```

Response:

```json
{
  "paymentIntentId": "pi-771",
  "status": "REQUIRES_ACTION",
  "amountMinor": 129900,
  "currency": "INR",
  "clientSecret": "pi_secret_..."
}
```

The API never accepts raw card data into application logs. Tokenization/payment-provider integration is a separate security boundary. `paymentIntentId` remains stable even when provider attempts are retried.

## 40.2 Ledger tables and invariant

```sql
CREATE TABLE ledger_transactions (
  ledger_txn_id UUID PRIMARY KEY,
  payment_intent_id UUID NOT NULL,
  event_type TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (payment_intent_id, event_type)
);
CREATE TABLE ledger_entries (
  entry_id UUID PRIMARY KEY,
  ledger_txn_id UUID NOT NULL REFERENCES ledger_transactions(ledger_txn_id),
  account_id UUID NOT NULL,
  currency CHAR(3) NOT NULL,
  amount_minor BIGINT NOT NULL CHECK (amount_minor <> 0)
);
```

For each ledger transaction and currency, sum debits and credits to zero. The exact sign convention is a choice, but double entry must balance. Use immutable entries; correct errors with compensating transactions rather than editing prior financial facts. Payment intent status is a workflow projection, not the ledger itself.

## 40.3 Provider attempt and webhook idempotency

A provider timeout is ambiguous: the provider may have authorized the payment even though the caller did not receive the response. Record a provider attempt with a stable idempotency key; query/reconcile the provider before issuing a new non-idempotent attempt. On webhook delivery, verify signature and timestamp, insert the provider event ID into a unique inbox table, then update the payment state and write ledger/outbox records in one transaction. Duplicate webhooks return success after recognizing the previously processed provider event.

---
