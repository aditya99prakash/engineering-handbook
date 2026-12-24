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
    LimitDecision consumeAll(
        String subjectKey,
        List<RateLimitPolicy> applicablePolicies,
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
