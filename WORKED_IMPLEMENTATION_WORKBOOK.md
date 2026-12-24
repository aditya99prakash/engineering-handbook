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
