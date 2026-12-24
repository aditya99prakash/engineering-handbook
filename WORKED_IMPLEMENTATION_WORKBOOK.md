# Part V — Worked implementation workbook {#part-v-workbook}

The earlier chapters explain the architecture and its trade-offs. This companion part makes the designs concrete. It contains representative HTTP contracts, JSON payloads, relational schemas, search mappings, Redis scripts, Kafka envelopes, SQL transactions, Java-oriented code and test cases.

These are **reference implementations**, not claims that every field or technology appeared verbatim in the source discussions. Examples are intentionally explicit so that a design can be implemented, reviewed and challenged. Where a choice depends on a workload or product contract, the assumption is stated. Identifiers, timestamps and tenant keys are illustrative.

A useful standard for a complete system-design chapter is:

1. State the user-visible contract and invariants.
2. Define the records and the system of record for each fact.
3. Show the read and write APIs with real request and response bodies.
4. Walk one operation end to end, including persistence and asynchronous work.
5. Show the important implementation primitive: SQL, a Redis script, a Kafka key, an Elasticsearch query, or Java code.
6. Explain duplicate delivery, concurrency, partial failure, retry, observability and tests.

---

# 32. Elasticsearch PDF searcher: a worked indexing and query implementation {#workbook-elasticsearch}

## 32.1 The problem and explicit assumptions

A PDF search service lets a user upload a PDF, waits until its text is extracted and indexed, and then searches across the user's permitted corpus. Results must identify the source PDF and the page (or chunk) where a match occurred. The search modes in the recovered notes are:

- **AND/full-text search**: all meaningful query terms should match (`match` with `operator: "and"`).
- **Phrase search**: the words must occur in the specified order (`match_phrase`).
- **Wildcard search**: useful for controlled partial-term search, but potentially expensive.
- **Exact filters**: document ID, owner/tenant, status, file type and access-control fields use `keyword` fields and `term` filters.

The recovered source describes the classic three-part search system: a crawler or ingestion component creates documents, an indexer builds the searchable representation, and a searcher executes queries. Its PDF notes say the indexer consumes CDC/blob notifications and writes extracted text to a global, sharded Elasticsearch index; the query processor translates a user query into Elasticsearch DSL and can cache popular term queries. The system-design summary separately describes Elasticsearch's hierarchy (cluster → nodes → index → Lucene shards → documents), inverted-index construction, scatter/gather search, `match`, `term` and phrase queries, and relevance scoring. This chapter makes that pipeline concrete for PDFs.

For the worked design, use one indexed document per extracted page chunk rather than putting an entire multi-hundred-page PDF into one Elasticsearch document. A chunk is a bounded piece of text with a stable parent document ID, page number and ordinal. This produces useful page-level results, keeps individual indexed documents manageable and makes highlighting precise. If the product requires page-level rather than chunk-level results, group chunks by page in the API response.

## 32.2 Architecture and ownership boundaries

```text
Browser / Client
   | 1. create upload
   v
Document API -----> PostgreSQL (document metadata + outbox)
   |                         |
   | 2. pre-signed URL        | 3. CDC / outbox event
   v                         v
Object Storage <-------- Event Bus / Ingest Queue
   |                         |
   |                         v
   |                  Extraction Workers
   |                  - verify file / malware scan
   |                  - parse PDF text and metadata
   |                  - OCR scanned pages
   |                  - normalize and chunk
   |                         |
   |                         v
   |                  Bulk Indexer
   |                         |
   v                         v
Original PDF             Elasticsearch
                             |
Client -> Search API -> Query Processor -> Elasticsearch
                             |
                             v
                       result documents
```

**PostgreSQL is authoritative for document ownership, lifecycle, deletion and visibility.** Object storage holds the original bytes. Elasticsearch is a rebuildable search projection. Do not treat a search hit as proof that a user may open a PDF: the Search API must enforce tenant and ACL filters, and the download endpoint must authorize against the canonical metadata store.

This separation resolves an important partial-failure question. If a PDF upload succeeds but indexing is delayed, the document exists and can be shown as `PROCESSING`; it is not silently lost. If Elasticsearch is rebuilt, the indexer can replay metadata plus stored extracted text or re-extract from object storage.

## 32.3 Lifecycle state machine

The metadata row moves through:

```text
UPLOAD_PENDING -> UPLOADED -> EXTRACTING -> INDEXING -> READY
                       |           |            |
                       +-----------+------------+--> FAILED (retryable or terminal)

READY -> DELETE_REQUESTED -> DELETED
```

`READY` means all expected chunks for the current document version have been indexed and the application has observed the indexing operation as successful. It does not mean every replica is simultaneously searchable under every Elasticsearch refresh configuration. If the API promises immediate searchability, wait for a refresh on the affected index (or use `refresh=wait_for` on the final bulk operation); otherwise expose `INDEXING` until the refresh boundary has passed.

## 32.4 Relational metadata and durable ingestion event

```sql
CREATE TYPE document_status AS ENUM (
  'UPLOAD_PENDING', 'UPLOADED', 'EXTRACTING', 'INDEXING',
  'READY', 'FAILED', 'DELETE_REQUESTED', 'DELETED'
);

CREATE TABLE documents (
  document_id       UUID PRIMARY KEY,
  tenant_id         UUID NOT NULL,
  owner_user_id     UUID NOT NULL,
  original_name     TEXT NOT NULL,
  content_type      TEXT NOT NULL,
  object_key        TEXT NOT NULL UNIQUE,
  size_bytes        BIGINT NOT NULL CHECK (size_bytes >= 0),
  sha256            CHAR(64),
  status            document_status NOT NULL,
  version           BIGINT NOT NULL DEFAULT 1,
  page_count        INTEGER,
  chunk_count       INTEGER,
  extracted_at      TIMESTAMPTZ,
  indexed_at        TIMESTAMPTZ,
  failure_code      TEXT,
  failure_detail    TEXT,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  deleted_at        TIMESTAMPTZ
);

CREATE INDEX documents_tenant_status_created_idx
  ON documents (tenant_id, status, created_at DESC)
  WHERE deleted_at IS NULL;

CREATE TABLE document_outbox (
  event_id          UUID PRIMARY KEY,
  aggregate_id      UUID NOT NULL,
  aggregate_version BIGINT NOT NULL,
  event_type        TEXT NOT NULL,
  payload           JSONB NOT NULL,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at      TIMESTAMPTZ,
  attempts          INTEGER NOT NULL DEFAULT 0,
  UNIQUE (aggregate_id, aggregate_version, event_type)
);

CREATE INDEX document_outbox_pending_idx
  ON document_outbox (created_at)
  WHERE published_at IS NULL;
```

The object key should be generated by the server, for example `tenant/{tenantId}/documents/{documentId}/source.pdf`; never let a user-supplied filename become an unrestricted object-storage path. Keep `original_name` only as display metadata. The `version` increments whenever content is replaced or reprocessed under a new extraction/indexing policy.

## 32.5 Upload APIs and payloads

**Create the document record and upload intent**

```http
POST /v1/documents
Authorization: Bearer <token>
Idempotency-Key: 2b1f1c6d-4a73-4f52-a7e3-2b4b0c20fb12
Content-Type: application/json
```

```json
{
  "fileName": "distributed-systems-notes.pdf",
  "contentType": "application/pdf",
  "sizeBytes": 4821930,
  "sha256": "3f7a...64-hex-characters...c91d"
}
```

Response:

```json
{
  "documentId": "9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20",
  "status": "UPLOAD_PENDING",
  "upload": {
    "method": "PUT",
    "url": "https://object-store.example/presigned?...",
    "headers": { "Content-Type": "application/pdf" },
    "expiresAt": "2026-12-24T15:30:00Z"
  }
}
```

The client uploads bytes directly to object storage. Application servers should not proxy multi-gigabyte bodies unless the product explicitly requires that path. After the object store confirms the upload, the client calls:

```http
POST /v1/documents/9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20/complete
```

```json
{
  "objectVersion": "3Lg...",
  "etag": "\"a93f...\""
}
```

The API verifies object existence, content type, size and (where practical) checksum, then changes the status to `UPLOADED` and inserts `DocumentUploaded` into `document_outbox` in **the same Postgres transaction**. A CDC/outbox publisher delivers the event. If the API crashes after commit but before publishing, the outbox row is still available. If publishing succeeds but the publisher crashes before marking it published, the event may be delivered twice; the extraction worker is idempotent on `(document_id, version)`.

**Read lifecycle**

```http
GET /v1/documents/{documentId}
```

```json
{
  "documentId": "9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20",
  "fileName": "distributed-systems-notes.pdf",
  "status": "INDEXING",
  "pageCount": 61,
  "indexedChunks": 148,
  "expectedChunks": 152,
  "failure": null
}
```

## 32.6 Extraction, normalization and chunking

An extraction worker should treat PDF processing as untrusted, resource-intensive work:

1. Verify the object key belongs to the tenant/document row and re-check size/checksum.
2. Scan the file, validate that it is a PDF and reject encrypted files unless password handling is a product feature.
3. Extract metadata (title, author, page count, creation date) and page text.
4. Detect image-only/scanned pages; run OCR only for those pages or when text extraction is empty/low quality.
5. Normalize Unicode, whitespace, hyphenation at line breaks and control characters while retaining the original page number.
6. Split very long page text into chunks, for example 1,200–1,800 tokens with a small overlap. The exact size is an empirical choice: small chunks improve result precision but increase index size and can split context; large chunks provide context but make ranking and highlighting noisier.
7. Emit deterministic chunk IDs, such as `{documentId}:{version}:{pageNumber}:{chunkOrdinal}`.
8. Bulk-index all chunks and verify every bulk item. A bulk HTTP request can return `200 OK` while individual operations fail; inspect the `items` array.
9. Only mark the document `READY` after all expected chunks are indexed and visible under the chosen refresh policy.

The original PDF is retained in object storage. Extracted text can be kept in a separate blob/object store if re-indexing without re-running expensive OCR is important. Store an extractor version and analyzer/index version so a new pipeline can be rolled out deliberately.

## 32.7 Elasticsearch index mapping

Use explicit mappings. `text` is analyzed for full-text search; `keyword` is exact and aggregatable. Do not let Elasticsearch infer mappings from the first document: a field that arrives as a number in one file and a string in another can create mapping conflicts.

```http
PUT pdf-pages-v1
Content-Type: application/json
```

```json
{
  "settings": {
    "number_of_shards": 6,
    "number_of_replicas": 1,
    "analysis": {
      "analyzer": {
        "pdf_english": {
          "type": "english"
        }
      }
    }
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "tenant_id":       { "type": "keyword" },
      "document_id":     { "type": "keyword" },
      "document_version":{ "type": "long" },
      "chunk_id":         { "type": "keyword" },
      "page_number":      { "type": "integer" },
      "chunk_ordinal":    { "type": "integer" },
      "file_name":        { "type": "text", "fields": { "raw": { "type": "keyword" } } },
      "title":            { "type": "text", "analyzer": "pdf_english" },
      "content":          { "type": "text", "analyzer": "pdf_english" },
      "content_exact":    { "type": "keyword", "ignore_above": 256 },
      "language":         { "type": "keyword" },
      "created_at":       { "type": "date" },
      "indexed_at":       { "type": "date" },
      "acl_user_ids":     { "type": "keyword" },
      "acl_group_ids":    { "type": "keyword" },
      "is_deleted":       { "type": "boolean" }
    }
  }
}
```

The six primary shards are only a worked starting point. Shard count should be chosen from expected index size, target shard size, query concurrency, recovery time and node count; it is not a universal recommendation. A primary shard is a Lucene index. Replicas add read capacity and availability but also consume disk, heap and write bandwidth. Elasticsearch routes a document to a shard using its routing value (normally the document ID hash); the application should not choose a shard by inventing its own modulo scheme.

Use an alias such as `pdf-pages-read` for searches and `pdf-pages-write` for writes. Create `pdf-pages-v2`, reindex/replay into it, validate document counts and sample searches, then atomically switch aliases. This permits analyzer or mapping changes that cannot be applied in place.

## 32.8 Bulk indexing: actual NDJSON payload

The Bulk API is newline-delimited JSON, not a single JSON array. The final line must end with a newline. Stable IDs make retries overwrite the same logical chunk instead of creating duplicates.

```http
POST /_bulk
Content-Type: application/x-ndjson
```

```json
{ "index": { "_index": "pdf-pages-write", "_id": "9c6b46ec:1:12:0" } }
{ "tenant_id": "tenant-42", "document_id": "9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20", "document_version": 1, "chunk_id": "9c6b46ec:1:12:0", "page_number": 12, "chunk_ordinal": 0, "file_name": "distributed-systems-notes.pdf", "title": "Distributed systems notes", "content": "A replicated log is an ordered sequence of records ...", "language": "en", "created_at": "2026-12-24T14:00:00Z", "indexed_at": "2026-12-24T14:12:31Z", "acl_user_ids": ["user-7"], "acl_group_ids": ["engineering"], "is_deleted": false }
{ "index": { "_index": "pdf-pages-write", "_id": "9c6b46ec:1:12:1" } }
{ "tenant_id": "tenant-42", "document_id": "9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20", "document_version": 1, "chunk_id": "9c6b46ec:1:12:1", "page_number": 12, "chunk_ordinal": 1, "file_name": "distributed-systems-notes.pdf", "title": "Distributed systems notes", "content": "A write quorum and read quorum intersect when ...", "language": "en", "created_at": "2026-12-24T14:00:00Z", "indexed_at": "2026-12-24T14:12:31Z", "acl_user_ids": ["user-7"], "acl_group_ids": ["engineering"], "is_deleted": false }
```

For replacement of the same document, index a new version under distinct IDs, wait until it is searchable, then remove the old version. This avoids a gap where the old version has been deleted but the new one is not visible. Alternatively, use an alias per document version or filter on the current `document_version` held in metadata. A delete/reindex sequence should be idempotent and replayable.

## 32.9 Search API contract and Elasticsearch DSL

Keep the public API independent of Elasticsearch syntax. This lets the backend change analyzers, aliases or search providers without changing clients.

```http
POST /api/v1/search
Authorization: Bearer <token>
Content-Type: application/json
```

```json
{
  "query": "distributed lock fencing token",
  "mode": "ALL_TERMS",
  "filters": {
    "documentIds": ["9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20"],
    "fileTypes": ["pdf"]
  },
  "pageSize": 10,
  "cursor": null
}
```

An AND query maps to `match` with `operator: "and"`. Exact ownership and ACL constraints belong in `filter`, not in the text scoring clause:

```http
POST pdf-pages-read/_search
```

```json
{
  "size": 10,
  "track_total_hits": false,
  "query": {
    "bool": {
      "must": [
        {
          "match": {
            "content": {
              "query": "distributed lock fencing token",
              "operator": "and"
            }
          }
        }
      ],
      "filter": [
        { "term": { "tenant_id": "tenant-42" } },
        { "term": { "is_deleted": false } },
        { "terms": { "acl_user_ids": ["user-7"] } },
        { "terms": { "document_id": ["9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20"] } }
      ]
    }
  },
  "sort": [
    { "_score": "desc" },
    { "document_id": "asc" },
    { "page_number": "asc" },
    { "chunk_ordinal": "asc" }
  ],
  "highlight": {
    "fields": {
      "content": { "fragment_size": 220, "number_of_fragments": 2 }
    }
  }
}
```

Phrase search uses `match_phrase`:

```json
{
  "query": {
    "bool": {
      "must": [
        { "match_phrase": { "content": { "query": "fencing token" } } }
      ],
      "filter": [
        { "term": { "tenant_id": "tenant-42" } },
        { "term": { "is_deleted": false } },
        { "terms": { "acl_user_ids": ["user-7"] } }
      ]
    }
  }
}
```

A single word exact search over an identifier-like field uses `term`; a natural-language word search over `content` should normally use `match`. `term` does not run the text analyzer. Confusing these query types is a common reason why text searches unexpectedly return no hits.

A wildcard query can be exposed as an explicit advanced mode, but avoid unbounded leading wildcards such as `*token`. They can require expensive term-dictionary expansion. For ordinary prefix search, consider a dedicated prefix field, edge n-grams or `search_as_you_type`; for arbitrary infix search, explain the cost and enforce a query-length/pattern policy.

For deep pagination, use `search_after` with a deterministic sort and return the last hit's sort tuple as an opaque cursor. Do not use a large `from` offset for thousands of pages: Elasticsearch must collect and discard prior hits on every shard. If the product needs a stable multi-page view while the index is changing, use a point-in-time (PIT) context and expire it after a short bounded interval.

## 32.10 Search response

```json
{
  "queryId": "q-01JFT2N7S6Q7",
  "tookMs": 18,
  "results": [
    {
      "documentId": "9c6b46ec-498d-4bb8-a6d1-8bb4c01a6a20",
      "fileName": "distributed-systems-notes.pdf",
      "pageNumber": 12,
      "chunkOrdinal": 1,
      "score": 8.42,
      "snippets": ["...a **fencing token** prevents a stale lock holder from writing..."]
    }
  ],
  "nextCursor": "eyJzb3J0IjpbOC40MiwiOWM2..."
}
```

Do not return the raw Elasticsearch hit or internal index name. The service should map hits into a stable domain response and remove internal fields. A separate `GET /v1/documents/{id}/download` endpoint checks the canonical ACL, then returns a short-lived signed object URL or streams the file.

## 32.11 Query processor, caching and ranking

The query processor should normalize and validate user input, select a query mode, add mandatory tenant/ACL filters, choose the read alias, impose a timeout and map results. It should not accept raw Elasticsearch DSL from an untrusted client.

A cache key should include all result-affecting dimensions: tenant, user/ACL version, normalized query, filters, sort, analyzer version and page/cursor. Cache only the first page of safe, popular queries with a short TTL. A term-only cache from the source notes is viable when the query key is exact and access controls are included. Do not share cached search results between users with different ACLs. Invalidate or version cache keys when a document is deleted or permissions change; otherwise an old result can leak metadata after revocation.

Relevance is not just `_score`. Tune with representative queries and labeled relevance examples. Consider title boost, filename boost, recency and exact phrase bonuses. Keep filters non-scoring. A `minimum_should_match` rule can require some number or percentage of optional terms, but it should not be applied blindly to all queries: for a strict AND contract, `operator: "and"` is the more direct expression.

## 32.12 Indexing failure, duplicate events and deletion

The consumer uses `(document_id, version)` as its idempotency boundary. A duplicate `DocumentUploaded` event re-runs extraction safely or observes that the version is already `READY`. Bulk item-level errors are retried individually where transient; mapping errors or invalid payloads go to a dead-letter topic with the document ID, version and error classification.

For deletion:

1. Commit `DELETE_REQUESTED` in Postgres and insert a `DocumentDeleteRequested` outbox event.
2. Search API immediately excludes the document based on canonical status or a deny filter.
3. Consumer deletes every chunk for `document_id` and all retained versions.
4. Verify deletion and then mark metadata `DELETED`.
5. Apply the object-storage retention policy separately.

If the product requires strict immediate revocation, authorization must be checked against canonical metadata on every download and search result page; Elasticsearch refresh is not a security boundary.

## 32.13 Operations and test matrix

Monitor upload-to-`READY` latency, extraction time by file size/page count, OCR fallback rate, pages/chunks per document, bulk item failures, indexing throughput, refresh time, queue age, rejected files, Elasticsearch indexing/search latency, shard allocation, JVM heap, disk watermarks, merge pressure, cache hit rate and the percentage of searches returning no results.

Test at least:

- normal text PDF, scanned PDF, mixed text/image PDF, empty PDF, encrypted PDF and corrupt PDF;
- large PDF and one page containing very long text;
- same upload-complete call repeated with the same idempotency key;
- worker crash after some bulk items succeeded;
- duplicate outbox event and partial bulk failure;
- query AND semantics, phrase order, exact filename filter, tenant isolation and ACL revocation;
- pagination with equal scores and concurrent new indexing;
- reindex to a new alias and rollback to the previous alias;
- deletion while a search is in flight.

**Source note:** the three-component search model, `htmls` global index, CDC blob notification, AND/phrase/wildcard query modes, result cache and monitoring requirements are recovered from *General - Google Docs*, pages 25–27. The inverted-index term/document/frequency/position model is illustrated in *System Design Summary - Google Docs*, page 31. The cluster/node/index/shard hierarchy and query types are in that same summary, page 114. The page-level/chunk-level PDF contract, explicit mappings, ACL strategy and concrete payloads above are expanded implementation examples.

---

# 33. Rate limiter: API contracts, atomic Redis algorithms and Java integration {#workbook-rate-limiter}

## 33.1 Policy model and requirements

The policy can apply at several scopes simultaneously:

- **Global**: cap total traffic accepted by the platform or a product tier.
- **API/route**: cap traffic for a particular operation, such as `POST /payments`.
- **Client/tenant**: cap all devices and credentials belonging to one customer.
- **User or API key**: cap an authenticated principal.
- **Device/IP**: apply abuse protection below the user level.

A request is allowed only if every applicable policy allows it. The source notes call out `PolicyCRUDService`, `RateLimiterService`, Redis configuration/request caches, fixed-window counters, sliding-window timestamp lists, 429 responses and analytics over rejected requests. This chapter keeps those pieces but makes their data contracts explicit.

Example policy:

```json
{
  "policyId": "pol-user-search-v2",
  "scope": "USER",
  "resource": "user",
  "algorithm": "TOKEN_BUCKET",
  "limit": 120,
  "windowSeconds": 60,
  "burstCapacity": 30,
  "cost": 1,
  "enabled": true,
  "version": 7
}
```

For a route with global, tenant and user policies, the admission decision is the conjunction of the three checks. Decide whether a rejected request consumes tokens in any other scope. A useful contract is **all-or-none**: no policy counter is consumed unless every required scope passes. This can be achieved with one atomic Redis script only when the keys participate in one Redis atomicity domain. Redis Cluster hash-slot constraints make that a real architecture decision, not an implementation footnote.

## 33.2 Policy management API

```http
POST /v1/rate-limit-policies
Authorization: Bearer <admin-token>
```

```json
{
  "scope": "API",
  "scopeKey": "POST:/v1/payments",
  "algorithm": "FIXED_WINDOW",
  "limit": 600,
  "windowSeconds": 60,
  "priority": 100,
  "enabled": true
}
```

Response:

```json
{
  "policyId": "pol-4c20",
  "version": 1,
  "status": "ACTIVE"
}
```

Other operations:

```http
GET    /v1/rate-limit-policies?scope=API&scopeKey=POST%3A%2Fv1%2Fpayments
GET    /v1/rate-limit-policies/{policyId}
PATCH  /v1/rate-limit-policies/{policyId}
DELETE /v1/rate-limit-policies/{policyId}
```

A patch must be version-aware (`If-Match` or expected version) so administrators do not overwrite each other's changes. Policy changes should be published as an event and invalidate/update in-process configuration caches. The enforcement path should use a locally cached, versioned policy snapshot; it should not synchronously query a relational database for every request.

## 33.3 Configuration schema and Redis keys

```sql
CREATE TABLE rate_limit_policies (
  policy_id       UUID PRIMARY KEY,
  scope           TEXT NOT NULL CHECK (scope IN ('GLOBAL','API','TENANT','USER','DEVICE','IP')),
  scope_key       TEXT NOT NULL,
  algorithm       TEXT NOT NULL CHECK (algorithm IN ('FIXED_WINDOW','SLIDING_LOG','SLIDING_COUNTER','TOKEN_BUCKET')),
  limit_count     BIGINT NOT NULL CHECK (limit_count > 0),
  window_ms       BIGINT NOT NULL CHECK (window_ms > 0),
  burst_capacity  BIGINT,
  request_cost    BIGINT NOT NULL DEFAULT 1 CHECK (request_cost > 0),
  enabled         BOOLEAN NOT NULL DEFAULT TRUE,
  version         BIGINT NOT NULL DEFAULT 1,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (scope, scope_key)
);
```

Redis is the hot enforcement state, not the long-term policy source. Example keys for a fixed-window counter:

```text
rl:{user-42}:user:search:202612241530
rl:{user-42}:api:search:202612241530
rl:{user-42}:global:platform:202612241530
```

The `{user-42}` hash tag deliberately places all these keys in one Redis Cluster slot for the example atomic script. That works for a user-scoped decision, but it is not free: a true global counter has to be shared by all users, so it cannot also be independently co-located with every user's keys in Redis Cluster. Options are discussed in §33.8.

## 33.4 Fixed-window counter: atomic all-or-none Lua script

For a policy with limit 100 per minute, key the counter by the policy subject and window start. Use Redis time to avoid trusting inconsistent application-node clocks. The script checks all counters first; only if every scope has capacity does it increment them all. This avoids the partial-consumption bug where the user counter is decremented even though the global counter rejects the request.

```lua
-- KEYS[i] = counter key for one applicable scope
-- ARGV[i] = limit for KEYS[i]
-- ARGV[#KEYS + 1] = window TTL in milliseconds
-- Returns {allowed, minimum_remaining, retry_after_ms}
local ttl = tonumber(ARGV[#KEYS + 1])
local min_remaining = math.huge
local retry_after = 0

for i = 1, #KEYS do
  local current = tonumber(redis.call('GET', KEYS[i]) or '0')
  local limit = tonumber(ARGV[i])
  if current >= limit then
    local key_ttl = redis.call('PTTL', KEYS[i])
    if key_ttl > retry_after then retry_after = key_ttl end
    return {0, 0, retry_after}
  end
  local remaining = limit - current - 1
  if remaining < min_remaining then min_remaining = remaining end
end

for i = 1, #KEYS do
  local new_value = redis.call('INCR', KEYS[i])
  if new_value == 1 then redis.call('PEXPIRE', KEYS[i], ttl) end
end
return {1, min_remaining, 0}
```

This is atomic with respect to the Redis server executing the script. It should be wrapped in a tested client abstraction that validates all key/argument counts and handles script caching (`EVALSHA` with `NOSCRIPT` fallback). The code assumes all keys share a Redis hash slot. For an ordinary standalone Redis deployment there is no cluster-slot constraint, but the node is then a centralized availability/capacity dependency.

A fixed window can allow a boundary burst close to `2 × limit`: 100 calls just before the minute changes and another 100 immediately after. Use it when operational simplicity matters more than smoothness.

## 33.5 Sliding-window log: exact rolling interval with a sorted set

A Redis list can store timestamps as described in the original notes, but removing expired timestamps from the front is more reliable when event order is guaranteed. A sorted set is a useful variant: score = request timestamp, member = unique request ID. The script removes timestamps older than `now - window`, counts current entries, conditionally adds the new request and sets expiry. Because the entire script is atomic, two concurrent requests cannot both observe the same last available slot.

```lua
-- KEYS[1] = zset key
-- ARGV[1] = window size ms
-- ARGV[2] = maximum requests
-- ARGV[3] = unique request id
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local request_id = ARGV[3]
local cutoff = now - window

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', cutoff)
local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local retry_after = math.max(0, tonumber(oldest[2]) + window - now)
  redis.call('PEXPIRE', KEYS[1], window)
  return {0, 0, retry_after}
end
redis.call('ZADD', KEYS[1], now, request_id)
redis.call('PEXPIRE', KEYS[1], window)
return {1, limit - count - 1, 0}
```

The request ID must be unique per attempted request, not a constant value. The exact log uses one sorted-set entry per accepted request and therefore consumes `O(limit)` state per active subject/policy. Use it for modest limits and when exact rolling-window behavior is required, not blindly for millions of high-rate users.

## 33.6 Sliding-window counter: approximation and formula

Let the window length be `W`, the elapsed time in the current fixed bucket be `e`, the previous bucket count be `P` and the current bucket count be `C`. Approximate the requests still inside the rolling window as:

\[
E = C + P \times \frac{W-e}{W}
\]

If the limit is 100 requests/minute, the previous bucket contains 80, the current bucket contains 50, and 15 seconds have elapsed in the current minute, the estimate is:

\[
E = 50 + 80 \times \frac{45}{60} = 110
\]

The request should be rejected under a limit of 100. This smooths the fixed-window boundary while keeping only two counters. It is an estimate: it assumes traffic in the previous bucket was distributed roughly uniformly. It is not equivalent to the exact timestamp log.

## 33.7 Token bucket: bursts with a bounded long-term rate

Token bucket is often a better API-protection contract than a strict rolling log. For capacity 30 and refill rate 2 tokens/second, a client that has been idle can send a burst of up to 30, after which it is constrained to an average of 2 requests/second. Store `tokens` and `last_refill_ms`; perform read, refill, decision and write atomically.

```lua
-- KEYS[1] = hash with fields tokens,last_refill_ms
-- ARGV: capacity, refill_per_ms, request_cost
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local tokens = tonumber(redis.call('HGET', KEYS[1], 'tokens') or capacity)
local last = tonumber(redis.call('HGET', KEYS[1], 'last_refill_ms') or now)

local elapsed = math.max(0, now - last)
tokens = math.min(capacity, tokens + elapsed * refill_rate)
local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = math.ceil((cost - tokens) / refill_rate)
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'last_refill_ms', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / refill_rate) * 2)
return {allowed, math.floor(tokens), retry_after}
```

Validate `refill_rate > 0` and `cost <= capacity` before invoking the script. Use integer fixed-point units if fractional tokens or floating-point precision across implementations is a concern. The Redis server clock is used here; after failover, time may move relative to an old node. Clamping negative elapsed to zero prevents time reversal from adding tokens.

## 33.8 Redis Cluster: the multi-scope atomicity trap

Redis Lua scripts can access only keys in the same cluster hash slot. A user-level key, an API-wide key and a true platform-global key naturally have different placement requirements. You cannot simply pass arbitrary keys from different slots to one script and expect an atomic global decision.

There are four practical designs:

1. **Single Redis primary / single slot for all decision state.** Easiest exact all-or-none semantics; creates a scaling and availability bottleneck.
2. **Partitioned local budgets.** Allocate portions of a global quota to API nodes or limiter partitions. Each partition enforces its local budget; a central allocator periodically rebalances leases. This scales but may underutilize quotas or permit bounded overshoot during reallocation.
3. **Hierarchical admission.** Enforce global/API budgets at a dedicated coarse-grained gateway or service, then enforce user/device limits in a per-user Redis slot. The global decision and user decision are not one distributed transaction; specify whether the first check consumes quota when the second rejects.
4. **Separate strict and approximate policies.** Keep expensive, high-risk global limits in a centralized reservation service; keep high-cardinality per-user/device policies distributed. This is often the best operational compromise.

Do not hide this trade-off in a diagram. A hard global cap across all users and a globally sharded user limiter are different coordination problems.

## 33.9 Java service boundary and HTTP response

```java
public record LimitDecision(
    boolean allowed,
    long limit,
    long remaining,
    long retryAfterMillis,
    String policyId,
    long policyVersion) {}

public interface AtomicLimitStore {
    LimitDecision consume(
        String subjectKey,
        RateLimitPolicy policy,
        String requestId,
        Instant now);
}

public final class RateLimiterService {
    private final PolicyCache policies;
    private final AtomicLimitStore store;

    public LimitDecision check(RequestContext request) {
        List<RateLimitPolicy> applicable = policies.resolve(request);
        // The store implementation must document whether it can evaluate
        // the policies atomically or uses a hierarchical decision.
        return store.consumeAll(request.subjectKey(), applicable,
                                 request.requestId(), request.receivedAt());
    }
}
```

The framework adapter translates the decision into an HTTP response. On allow, return the route response with headers such as:

```http
X-RateLimit-Limit: 120
X-RateLimit-Remaining: 37
X-RateLimit-Reset: 1766590320
```

On reject:

```http
HTTP/1.1 429 Too Many Requests
Content-Type: application/problem+json
Retry-After: 12
X-RateLimit-Limit: 120
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 1766590320
```

```json
{
  "type": "https://api.example.com/problems/rate-limited",
  "title": "Too many requests",
  "status": 429,
  "detail": "The user-level search policy is exhausted.",
  "policyId": "pol-user-search-v2",
  "retryAfterSeconds": 12
}
```

The source notes use `X-Ratelimit-*`; modern implementations commonly standardize on `RateLimit-*` or `X-RateLimit-*`. Pick one contract and document it. `Retry-After` is understood by generic HTTP clients and should be returned on a 429.

## 33.10 Analytics pipeline

Do not synchronously write every allow/reject event to an analytics database from the request path. Emit a compact event asynchronously to Kafka (possibly sampled for allowed requests, depending on analytics needs):

```json
{
  "eventId": "evt-01JFT2P3",
  "requestId": "req-01JFT2N7",
  "timestamp": "2026-12-24T15:30:21.123Z",
  "tenantId": "tenant-42",
  "subjectType": "USER",
  "subjectHash": "hmac:8ad2...",
  "route": "POST:/v1/search",
  "policyId": "pol-user-search-v2",
  "policyVersion": 7,
  "algorithm": "TOKEN_BUCKET",
  "decision": "REJECTED",
  "remaining": 0,
  "retryAfterMs": 12000,
  "limiterRegion": "ap-south-1"
}
```

Partition by policy or tenant where analytics ordering is useful. Avoid raw API keys or personal identifiers in telemetry; use stable keyed hashes. Analytics can report allowed/rejected counts, top routes, noisy tenants, policy effectiveness and false-positive investigation. Alerts should include Redis latency/error rate, policy-cache staleness and sudden rejection spikes.

## 33.11 Failure policy, fairness and testing

- **Fail-open** protects application availability but can allow cost or abuse spikes when Redis is down.
- **Fail-closed** protects a sensitive dependency but can turn limiter-store incidents into application-wide outages.
- **Graceful degradation** can enforce coarse per-node limits while the shared store is down, clearly documenting that the bound is approximate.
- **Fairness** requires more than a global counter. Weighted tenant quotas, priority classes, per-route limits and concurrency limits prevent one client from consuming all shared capacity.
- **Hot keys** arise when one tenant or global counter receives most traffic. Use local leased budgets or partitioned counters if a strict centralized hot key cannot meet throughput.

Test exact limits, limit+1, reset boundary, two requests racing for the last slot, a rejected multi-scope request that must not consume other quotas, duplicate request IDs, Redis timeout, Redis failover/time rollback, policy version change, token refill and oversized request cost. A load test should measure p50/p95/p99 limiter latency and Redis command/script CPU at expected peak QPS.

**Source note:** the original supplied design calls out global/API/client rate limits, fixed window, sliding window and sliding-window counter, Redis config/request caches, user/API counters, analytics and 429 headers. The payloads and scripts above are worked implementations, with the Redis Cluster constraint made explicit rather than assumed away.

---

# 34. Yelp: concrete profile, review and search contracts {#workbook-yelp}

## 34.1 PostgreSQL is the write model

The canonical write path uses `businesses`, `users` and `reviews`. Add database constraints for facts that must never be violated under races:

```sql
CREATE TABLE businesses (
  business_id UUID PRIMARY KEY,
  name TEXT NOT NULL,
  description TEXT,
  category_id UUID NOT NULL,
  location GEOGRAPHY(POINT, 4326) NOT NULL,
  rating_sum BIGINT NOT NULL DEFAULT 0,
  review_count BIGINT NOT NULL DEFAULT 0,
  version BIGINT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX businesses_location_gix ON businesses USING GIST (location);
CREATE INDEX businesses_category_idx ON businesses (category_id, business_id);

CREATE TABLE reviews (
  review_id UUID PRIMARY KEY,
  business_id UUID NOT NULL REFERENCES businesses(business_id),
  user_id UUID NOT NULL REFERENCES users(user_id),
  rating SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
  body TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (business_id, user_id)
);
CREATE INDEX reviews_business_created_idx
  ON reviews (business_id, created_at DESC, review_id DESC);
```

A review command must insert the review and update its aggregate in one transaction. The unique constraint handles duplicate concurrent submissions:

```sql
BEGIN;
INSERT INTO reviews(review_id,business_id,user_id,rating,body)
VALUES (:review_id,:business_id,:user_id,:rating,:body);
UPDATE businesses
SET rating_sum = rating_sum + :rating,
    review_count = review_count + 1,
    version = version + 1
WHERE business_id = :business_id;
COMMIT;
```

If the insert violates `(business_id,user_id)`, return `409 REVIEW_ALREADY_EXISTS`; do not increment the aggregate. If the business update fails, the insert rolls back too.

## 34.2 Review API payloads

```http
POST /v1/businesses/6c.../reviews
Idempotency-Key: 204f...
```

```json
{
  "rating": 4,
  "body": "Friendly staff; the espresso was excellent.",
  "visitDate": "2026-12-20"
}
```

Response `201 Created`:

```json
{
  "reviewId": "rev-91...",
  "businessId": "6c...",
  "rating": 4,
  "createdAt": "2026-12-24T15:40:00Z",
  "businessRating": { "average": 4.27, "count": 184 }
}
```

The idempotency-key table should store `(user_id, route, key, request_hash, response_body, expires_at)`. A repeated key with the same hash returns the original response; the same key with a different payload returns `409 IDEMPOTENCY_KEY_REUSED`.

## 34.3 Elasticsearch mapping and query example

For a dedicated search cluster, index a projection containing `business_id`, name/description text, category keyword, geo point, average rating and searchable state. Update it from an outbox/CDC consumer, not directly in the user request transaction.

```json
PUT businesses-v1
{
  "mappings": {
    "properties": {
      "business_id": { "type": "keyword" },
      "name": { "type": "text", "fields": { "raw": { "type": "keyword" } } },
      "description": { "type": "text" },
      "category_id": { "type": "keyword" },
      "location": { "type": "geo_point" },
      "average_rating": { "type": "float" },
      "review_count": { "type": "integer" },
      "is_active": { "type": "boolean" }
    }
  }
}
```

Search combines text relevance, filters and distance:

```json
POST businesses-read/_search
{
  "size": 20,
  "query": {
    "bool": {
      "must": [{ "multi_match": {
        "query": "wood fired pizza",
        "fields": ["name^4", "description"],
        "operator": "and"
      }}],
      "filter": [
        { "term": { "is_active": true } },
        { "term": { "category_id": "pizza" } },
        { "geo_distance": {
          "distance": "5km",
          "location": { "lat": 12.9716, "lon": 77.5946 }
        }}
      ]
    }
  },
  "sort": [
    { "_score": "desc" },
    { "_geo_distance": { "location": { "lat": 12.9716, "lon": 77.5946 }, "order": "asc", "unit": "km" } }
  ]
}
```

The exact geographic coordinate, distance and category are request parameters; the example is not a fixed product default. Reconcile the search index against Postgres periodically. If a business is deactivated, apply the change to the canonical row first, then asynchronously remove it from the index; the API should still verify the business is active before returning sensitive details.

---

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
  PRIMARY KEY (user_id, post_created_at DESC, post_id DESC)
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