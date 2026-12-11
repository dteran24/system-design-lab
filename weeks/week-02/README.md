# Week 02: Caching Patterns & Eviction + Distributed Multi-Tenant Cache

> **Interactive Companion App:** [Launch Week 02 Slides, Simulator & Quiz](https://dteran24.github.io/system-design-lab/weeks/week-02/) · **Hands-On Practice:** [Week 02 L5 Assignment & Rubric](./assignment.md)

---

## 1. Executive Mental Model & Why This Matters at Senior Scale

At mid-level, caching sounds deceptively easy: *"add Redis in front of Postgres with a 5-minute TTL."* At **Senior SWE (L5 / E5)** scale, caches introduce **bimodal behavior** (AWS Builders' Library): when the cache hit ratio is `99%`, your database sits calmly at `10%` CPU; the moment a cold start, mass expiration, or shard outage drops hit ratio to `80%`, database load jumps **20×** instantaneously and triggers a cascading brownout.

Three mental models separate L5 caching designs from L4 designs:

1. **Caches Are Performance Multipliers, Not Free Availability:** If your origin database is scaled only for the `1–2%` cache-miss rate, your service has become *addicted to its cache*. You must design for cold starts, shard outages (**Gutter pools**), and **thundering herds** explicitly.
2. **Delete-on-Write Beats Update-on-Write:** In Cache-Aside systems (like Meta's Memcache), mutating the DB and *deleting* the cache key is idempotent and avoids race conditions where two concurrent writers overwrite the cache in the opposite order of the DB commits.
3. **Eviction Policy + Memory Fragmentation Matter:** `LRU` works for recency-skewed feeds, `LFU` / `W-TinyLFU` protects against one-hit-wonder scan pollution, and slab/allocator fragmentation (Memcached slab calcification vs. Redis jemalloc) determines your *real* usable RAM.

---

## 2. Part 1 — Core Building Block Deep Dive: Caching Patterns & Eviction

![Core Caching Patterns Comparison](./assets/caching-patterns-eviction.jpg)

### Caching Pattern Comparison Matrix

| Pattern | Read Path | Write Path | Consistency | Write Latency | Best Production Fit |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Cache-Aside (Lazy Loading)** | App checks cache → on miss, reads DB & populates cache | App writes DB → **deletes** cache key (or CDC invalidates) | Eventual (stale window possible unless leases used) | Fast (1 DB write + 1 cache delete) | **General-purpose read-heavy APIs** (Meta Memcache, social profiles, product catalogs) |
| **Read-Through** | App calls Cache Proxy; cache itself loads from DB on miss | Separate (paired with Write-Through or invalidation) | Eventual / Strong if paired with Write-Through | Depends on write policy | Simplifying app code via managed proxy (DAX, Varnish, CDN origin pull) |
| **Write-Through** | Cache hit (mostly warm) | App writes Cache → Cache **synchronously** writes DB | **Strong** (cache & DB stay in sync) | Slower (2 synchronous hops) | Read-after-write consistency required (financial configs, auth sessions) |
| **Write-Back (Write-Behind)** | Cache hit (hot writes stay in RAM) | App writes Cache → immediate ACK; async batch flush to DB | Eventual (DB lags cache) | **Ultra-fast** (memory speed + write coalescing) | High-write counters (view counts, likes, telemetry) where minor loss on crash is tolerable |

### Eviction Policies at a Glance

| Policy | How It Works | Strengths | Weaknesses |
| :--- | :--- | :--- | :--- |
| **LRU** (Least Recently Used) | Doubly-linked list + HashMap (`O(1)`). Redis uses *approximated LRU* (samples `K=5` random keys). | Simple, captures temporal locality well. | **Scan pollution:** a single batch job reading 1M cold keys flushes the hot working set. |
| **LFU** (Least Frequently Used) | Tracks access frequency with logarithmic Morris counter + decay time (Redis `allkeys-lfu`). | Immune to one-hit-wonder scans; protects true hot keys. | Slow to adapt if a historically popular item suddenly goes cold (solved by decay). |
| **W-TinyLFU** (Caffeine) | Small admission window (LRU) + Count-Min Sketch frequency filter + main Segmented LRU. | Near-optimal hit ratios across skewed & scan workloads with tiny metadata. | More complex; primarily used in L1 JVM/Go in-process caches. |

### Lease Tokens: Solving Both Stale Sets & Thundering Herds (Meta NSDI '13)

Without leases, two subtle bugs strike Cache-Aside at scale:
1. **Thundering Herd (Cache Stampede):** A hot key expires; 1,000 concurrent app servers all miss and hammer the DB simultaneously.
2. **Stale Set Race:** Request A misses and reads `v1` from DB, pauses (GC/network); Request B updates DB to `v2` and deletes the cache key; Request A wakes up and writes stale `v1` into the cache indefinitely!

```mermaid
sequenceDiagram
    autonumber
    participant A as App Server 1 (Miss)
    participant B as App Server 2 (Concurrent Miss)
    participant C as Cache Shard (Lease Engine)
    participant DB as Primary DB

    A->>C: GET user:42
    C-->>A: MISS + Lease Token #991
    B->>C: GET user:42
    C-->>B: MISS (Lease active — retry after 10ms)
    A->>DB: SELECT * FROM users WHERE id=42
    Note over C: If a concurrent DB UPDATE deletes user:42,<br/>Cache invalidates Lease #991!
    DB-->>A: {name: "Ada", v: 2}
    A->>C: SET user:42 {v:2} WITH Lease #991
    C-->>A: OK (Token valid → stored)
    B->>C: GET user:42 (after 10ms jitter)
    C-->>B: HIT {name: "Ada", v: 2}
```

### Production Failure Modes & Edge Cases

1. **Cache Penetration (Non-Existent Key Flood):** Attackers query random non-existent IDs (`user:-99999`) that always miss the cache and hit the DB.
   - *Mitigation:* **Negative Caching** (cache `NULL`/sentinel with short TTL `30–60s`) + **Bloom Filter** at the gateway/service layer.
2. **Cache Avalanche (Synchronized Mass Expiry):** Millions of keys inserted with identical TTL (`3600s`) expire at the exact same second.
   - *Mitigation:* Add **TTL Jitter** (`base_ttl + random(0, 15%)`) + **Probabilistic Early Expiration (XFetch)** for ultra-hot keys.
3. **Cache Poisoning / Schema Evolution Rollback:** Deploying v2 code that serializes a new protobuf/JSON field breaks v1 instances during rolling deploys.
   - *Mitigation:* Treat cache schemas like persistent DB schemas — enforce backward/forward compatibility and namespace keys (`v2:user:42`) for breaking changes.

---

## 3. Part 2 — Paired HLD Case Study: Distributed Multi-Tenant Cache

### Requirements

**Functional Requirements**
- Sub-millisecond key-value operations (`GET`, `MGET`, `SET`, `DELETE`, `GET_WITH_LEASE`) across multiple isolated tenant namespaces (`tenant_id:key`).
- Tenant-level memory quotas and eviction isolation (one noisy tenant cannot evict another tenant's hot working set).
- Automatic shard routing, hot-key mitigation, and asynchronous DB-to-cache invalidation.

**Non-Functional Requirements**
- **Scale:** `10,000,000` peak QPS (`95%` reads / `5%` writes), `5 TB` total active working set, average item size `2 KB`.
- **Latency:** `< 1 ms` p50, `< 3 ms` p99 within the same region.
- **Availability:** `99.99%` cache availability; losing a cache shard must **not** melt the origin database.

---

### Back-of-the-Envelope Capacity Math

1. **Memory Sizing (Working Set + Overhead):**
   - Active items: `5 TB / 2 KB = 2.5 billion` items.
   - Metadata + allocator overhead (~`25%`): `5 TB × 1.25 = 6.25 TB`.
   - Target `70%` max RAM utilization (headroom for bursts & failover): `6.25 TB / 0.70 ≈ 9 TB` cluster RAM.
   - Using `64 GB` usable RAM per cache node (`r6g.2xlarge`-class): `9,000 GB / 64 GB ≈ 141` nodes → provision **150 primary shard nodes**.
2. **Throughput Sizing (QPS per Node):**
   - `10,000,000 QPS / 150 nodes ≈ 67,000 QPS/node`.
   - A single Redis node handles `~100k QPS` (single-threaded) and multi-threaded Memcached handles `200k+ QPS`, so `150` nodes comfortably absorbs both RAM and QPS — **unless a single hot key skews traffic!**
3. **Network Bandwidth:**
   - `10M QPS × 2 KB = 20 GB/s` (`160 Gbps`) aggregate across 150 nodes → `~1.07 Gbps/node` (well within 10–25 Gbps NICs).
4. **Gutter Failover Pool (Meta Pattern):**
   - Reserve `~2%` spare nodes (`3–4` nodes) as a dedicated **Gutter Pool** with short TTLs (`~10–30s`) to absorb traffic if a primary shard crashes, preventing a `67k QPS` miss storm against the DB!

---

### High-Level Architecture

![Distributed Multi-Tenant Cache HLD](./assets/distributed-cache-hld.jpg)

```mermaid
flowchart LR
    App[Stateless App Fleet<br/>L1 In-Process W-TinyLFU Cache] -->|MGET / GET_LEASE| Router[Proxy Router / Client Lib<br/>Mcrouter / Consistent Hash Ring]
    Router -->|Normal Hash| Shards[(Sharded Cache Pool<br/>150 Nodes · Virtual Nodes<br/>Tenant Memory Pools)]
    Router -.->|Primary Shard Down| Gutter[(Gutter Failover Pool<br/>2% Spare Nodes · Short TTL)]
    App -->|Cache Miss w/ Lease| DB[(Primary DB Cluster<br/>MySQL / PostgreSQL)]
    DB -->|Binlog / CDC| Kafka[Kafka Invalidation Bus]
    Kafka --> Workers[CDC Invalidation Workers]
    Workers -->|Async DELETE| Shards
```

### API & Wire Protocol Primitives

```text
GET_WITH_LEASE(namespace, key)
  -> { status: HIT, value, ttl_remaining }
  -> { status: MISS_GRANTED, lease_token: uint64 }
  -> { status: MISS_BUSY, retry_after_ms: 10 }

SET_WITH_LEASE(namespace, key, value, ttl_sec, lease_token)
  -> { status: STORED } | { status: LEASE_INVALIDATED }

DELETE(namespace, key)
  -> Invalidates key AND any outstanding lease_token for key
```

---

### Senior (L5) Tradeoff Deep Dives

#### Deep Dive 1: Handling Hot Keys (Celebrity / Viral Item at 500k QPS)
Even with 150 shards, a single viral key (`post:viral_123`) hashes to **one** shard and saturates its CPU/NIC.
- **Layer 1 — L1 In-Process Cache (App RAM):** Cache the top 1,000 hot keys locally in each app server with a tiny TTL (`1–5 seconds`) using `W-TinyLFU`. Cuts network traffic to the cache tier by `95%+`.
- **Layer 2 — Key Splitting (Salted Replicas) or Read Replicas:** For keys exceeding a threshold (detected via Heavy-Hitter Count-Min Sketch), either replicate the shard across read replicas or split the key across `K` suffixes (`post:viral_123#0` .. `#9`) and read a random suffix (trades write fan-out of `K` deletes for `K×` read throughput).

#### Deep Dive 2: Shard Failure — Rehash vs. Gutter Pool
- **Naive Consistent Hashing Failover:** When Shard #12 dies, immediately removing it from the hash ring shifts its keys to Shard #13. *Danger:* if Shard #12 died because of a hot key or traffic spike, moving its load to Shard #13 can **cascade-kill Shard #13**, then #14, bringing down the whole cluster!
- **Meta's Gutter Pool Pattern:** Keep Shard #12 in the ring, mark it unhealthy, and route its misses to a dedicated `2%` **Gutter Pool** with short TTLs (`10–30s`). This shields the DB from a `67k QPS` miss storm, avoids cascading overload onto neighbor shards, and skips cross-pool invalidations (short TTL bounds staleness).

#### Deep Dive 3: Multi-Tenant Isolation & Noisy Neighbors
If Tenant A runs an unindexed backfill dumping `500 GB` of one-hit-wonder keys into a shared Redis cluster, global LRU evicts Tenant B's critical auth sessions.
- **L5 Solution:** Partition memory logically into **per-tenant or per-workload pools** (e.g., separate slab pools / dedicated Redis clusters for *Wildcard/Churned* vs. *High-Value/Low-Churn* data, as Meta does with Regional Pools), enforce per-tenant key-size caps (`max 1 MB`), and alert on per-tenant eviction rate spikes.

---

### Operational Rollout & Observability

1. **Cold Cluster Warmup:** Never send 100% of production traffic to a newly provisioned empty cache cluster. Use **Mcrouter Cold-Cluster Warmup** — proxy reads to the *warm* cluster on miss and asynchronously copy results into the *cold* cluster until hit ratio crosses `90%+`.
2. **Cache-Off Load Testing:** Periodically test degraded hit-ratio scenarios (e.g., `99% → 85%`) in staging with load shedding enabled so you know your DB's exact breaking point.
3. **Golden Signals & Alerts:**
   - `cache_hit_ratio{tenant, pool}` — alert on sudden drops > 3%.
   - `cache_evictions_per_sec` & `memory_fragmentation_ratio` — catches noisy neighbors and slab calcification early.
   - `top_k_hot_keys_qps` & `gutter_pool_hit_rate` — detects hot keys and silent shard failures immediately.

---

## 4. Verified Video Talks & Engineering Blog Reading List

### Video Talks & Walkthroughs
1. **[Caching in System Design Interviews w/ Meta Staff Engineer](https://www.youtube.com/watch?v=1NngTUYPdpI)** *(Hello Interview)* — Watch for how Staff/Senior interviewers evaluate cache placement, invalidation tradeoffs, and thundering herd mitigation.
2. **[Redis Deep Dive w/ Ex-Meta Senior Manager](https://www.youtube.com/watch?v=fmT5nlEkl3U)** *(Hello Interview)* — Watch for Redis internals (single-threaded event loop, eviction policies, hot keys, and cluster sharding).
3. **[Systems Design Interview 0 to 1: Distributed Cache](https://www.youtube.com/watch?v=ULgXBImWVWQ)** *(Jordan has no life)* — Watch for consistent hashing, replication, LRU/LFU data structures, and shard failure recovery.

### Primary Engineering Papers, Blogs & Docs
1. **[Scaling Memcache at Facebook (USENIX NSDI '13 Paper)](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf)** *(Nishtala et al.)* — The single most influential caching paper in industry: read for Leases, Gutter Pools, Regional Pools, and Cold-Cluster Warmup.
2. **[Scaling Memcache at Facebook — Engineering Summary](https://engineering.fb.com/2013/04/15/core-infra/scaling-memcache-at-facebook/)** *(Engineering at Meta)* — Concise overview of how Meta scales Memcache to billions of requests/sec.
3. **[Caching Challenges and Strategies](https://aws.amazon.com/builders-library/caching-challenges-and-strategies/)** *(AWS Builders' Library)* — Read for bimodal cache addiction, negative caching, request coalescing, and backward-compatible serialization.
4. **[How to Tame the Thundering Herd Problem](https://redis.io/blog/how-to-tame-the-thundering-herd-problem/)** *(Redis Official Blog)* — Read for practical Redis patterns combining probabilistic early expiration, mutex locks, and TTL jitter.
5. **[Caching Core Concepts for System Design Interviews](https://www.hellointerview.com/learn/system-design/core-concepts/caching)** *(Hello Interview)* — Crisp reference comparing Cache-Aside, Write-Through, Write-Back, and eviction tradeoffs.
