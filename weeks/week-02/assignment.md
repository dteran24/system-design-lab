# Week 02 Assignment: Caching Patterns & Distributed Multi-Tenant Cache

> **Target Level:** Senior SWE (L5 / E5) · **Recommended Time:** 60 minutes total (45 min Exercise A + 15 min Exercise B)

---

## Exercise A — Timed 45-Minute Senior SWE HLD Prompt

Set a strict **45-minute timer**. Whiteboard or write a structured design doc answering the prompt below without referencing `README.md`.

### Prompt
> Design a **Distributed Multi-Tenant In-Memory Cache** (supporting Cache-Aside workloads similar to Meta's Memcache or an internal Redis-as-a-Service platform) serving **200 internal microservices** across **1 primary region** (3 AZs).
>
> **Explicit Constraints:**
> - **Traffic:** `5,000,000` peak QPS (`96%` reads, `4%` writes).
> - **Working Set:** `4 TB` active data, average value size `1.5 KB`.
> - **Latency:** `< 2 ms` p99 for cache hits.
> - **Multi-Tenancy:** Both latency-sensitive Auth/Session services and high-churn Analytics services share the platform — one tenant must **not** evict another tenant's working set.
> - **Consistency:** Stale reads up to `~1–2 seconds` are acceptable after DB writes, but **permanently stale values** (stale-set race) are forbidden.

### Interviewer Curveballs (Address All 3 in Your Last 10 Minutes)
1. **Curveball 1 — Viral Hot Key:** A celebrity posts a breaking-news update, and `post:99812` suddenly receives `400,000 QPS`. One cache shard hits 100% CPU and starts timing out for every other key on that shard. How do you detect and mitigate this automatically?
2. **Curveball 2 — Shard Outage & Cascading Failure:** Cache Shard #17 crashes due to a bad kernel update. Your client library removes Shard #17 from the consistent hash ring and remaps its keys to Shard #18 — and 30 seconds later Shard #18 crashes too! Why did this happen, and how do you redesign shard failover?
3. **Curveball 3 — Cold Cluster Deployment:** You need to spin up a brand-new regional cache cluster (`100` empty nodes) for a new AZ. If you cut over traffic directly, the origin MySQL cluster will die from a `100%` miss rate. Design a zero-downtime warmup protocol.

---

## Exercise B — "Spot the Bottleneck" Broken-Architecture Critique

An engineer added a Redis cache in front of PostgreSQL for an e-commerce Product Catalog (`300k QPS` peak). **Identify all 6 subtle production flaws** and propose a concrete L5 fix for each.

```text
[App Fleet (120 nodes)]
   │ 1. On read: val = redis.GET("product:" + id)
   │    If MISS:
   │      row = postgres.SELECT("SELECT * FROM products WHERE id = ?", id)
   │      if row != null:
   │          redis.SET("product:" + id, json(row), EX=3600)
   │      return row
   │ 2. On write (price update):
   │      redis.SET("product:" + id, json(new_row), EX=3600)
   │      postgres.UPDATE("UPDATE products SET price = ? WHERE id = ?", ...)
   │ 3. Redis Cluster: 10 shards using key % 10 modulo hashing; global LRU policy
   │ 4. Every night at 00:00 UTC, a cron job pre-warms all 2M products with EX=86400
   ▼
[PostgreSQL Primary]
```

<details>
<summary><strong>Click to reveal Answer Key (6 Production Flaws & L5 Fixes)</strong></summary>

1. **Modulo Hashing (`key % 10`) Causes ~90% Mass Invalidation on Resizing:** Adding an 11th shard changes `key % 10` → `key % 11` for ~91% of all keys, triggering a massive cache miss storm against PostgreSQL.
   - *Fix:* Use **Consistent Hashing with Virtual Nodes** (or Redis Cluster's 16,384 hash slots) so adding a node remaps only `1 / N` keys.
2. **Cache-Before-DB Update Race (Permanent Stale Data + Dirty Reads):** Updating Redis *before* PostgreSQL means (a) if the DB transaction fails/rolls back, Redis now holds uncommitted phantom prices, and (b) two concurrent writes (`W1` then `W2`) can interleave so DB ends up with `W2` while Redis ends up with `W1`.
   - *Fix:* Write to PostgreSQL first, then **DELETE** the cache key (idempotent), ideally driven asynchronously via **DB Binlog / CDC** (Debezium → Kafka → invalidation workers) + **Lease Tokens** to prevent stale sets.
3. **No Thundering Herd Protection on Hot Product Miss:** When a flash-sale product expires or is deleted, all 120 app nodes miss simultaneously and fire 120+ identical `SELECT` queries at PostgreSQL.
   - *Fix:* Use **Lease Tokens** (only 1 requester fetches from DB while others wait 10 ms with jitter) or **Singleflight / Request Coalescing** + L1 in-process cache for ultra-hot SKUs.
4. **No Negative Caching (Cache Penetration Vulnerability):** Notice `if row != null: redis.SET(...)`. A bot scanning random non-existent product IDs misses Redis 100% of the time and hits PostgreSQL directly on every request.
   - *Fix:* Cache a sentinel `NULL` value with a short TTL (`30–60s`) and/or gate invalid IDs with a **Bloom Filter**.
5. **Midnight Cache Avalanche (Synchronized TTL = 86400s):** Pre-warming all 2M products at `00:00 UTC` with an identical `86400s` TTL guarantees that all 2M keys expire simultaneously the next night at `00:00 UTC`, melting PostgreSQL.
   - *Fix:* Add **TTL Jitter** (`86400 + random(0, 7200)`) and stagger background refreshes.
6. **Global LRU + Unbounded Scan Pollution:** A nightly catalog export or analytics scan touching 2M cold products under global LRU will evict the hot top-1,000 storefront items right out of RAM.
   - *Fix:* Switch to **LFU / W-TinyLFU** or isolate workloads into separate pools/clusters, and bypass the cache for batch/export scans.

</details>

---

## Senior SWE (L5) Self-Grading Rubric (25 Points)

Score yourself honestly from **1 to 5** on each dimension. Target **≥ 20 / 25** for a strong L5 hire signal.

| Dimension | 1–2 (L4 / Needs Work) | 3–4 (Solid Senior) | 5 (Strong L5 / Staff Signal) | Score |
| :--- | :--- | :--- | :--- | :---: |
| **1. Requirements & Capacity Math** | Guesses node count; forgets overhead or network bandwidth. | Computes RAM and QPS per node reasonably. | Accounts for **metadata/allocator overhead (~25%)**, `70%` utilization ceiling, NIC bandwidth, and sizes a **2% Gutter failover pool**. | `/ 5` |
| **2. Caching Patterns & Consistency** | Updates cache before DB or ignores stale-set races. | Uses Cache-Aside with delete-on-write and TTLs. | Explains **Delete-on-Write + CDC Binlog invalidation** and **Lease Tokens** to prevent both stale-set races and thundering herds. | `/ 5` |
| **3. Partitioning & Eviction** | Uses modulo hashing or blindly picks LRU. | Uses Consistent Hashing with virtual nodes; compares LRU vs LFU. | Explains **scan pollution** (LRU vs LFU/W-TinyLFU), **multi-tenant pool isolation**, and memory fragmentation/slab calcification. | `/ 5` |
| **4. Scale & Hot Keys** | Ignores hot-key skew or suggests adding more shards. | Adds L1 local cache or read replicas for hot keys. | Combines **L1 in-process cache (short TTL)** + **heavy-hitter detection** + **salted key splitting / read replicas** with clear write-amplification tradeoffs. | `/ 5` |
| **5. Failure Modes & Ops** | Rehashes immediately on shard failure; no warmup plan. | Mentions negative caching, TTL jitter, and basic hit-rate metrics. | Designs **Gutter Pool** (preventing cascading shard failure), **Cold-Cluster Warmup**, negative caching + Bloom filters, and cache-off load testing. | `/ 5` |
| **Total** | | | **Target: ≥ 20 / 25** | **`/ 25`** |

---

## How to Submit for Automated L5 Feedback

1. **Option 1 (Fastest):** Post your design outline, capacity math, curveball answers, and self-score as a comment on the **Week 02 GitHub Issue** (`weekly-drop`).
2. **Option 2 (Git):** Commit your written solution to `weeks/week-02/submission.md` on `main`.
3. **Optional Steering Directives** (in your Issue comment):
   - Add `burn: heavy` to trigger Heavy Burn Mode next Sunday.
   - Add `next-topic: <topic>` to override Week 03's scheduled topic (`Consistent Hashing & Quorum Replication + Dynamo-Style Key-Value Store`).
