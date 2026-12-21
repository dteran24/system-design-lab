# Week 04 Assignment: SQL Sharding & Unique ID Generation + Global URL Shortener

> **Target Level:** Senior SWE (L5 / E5) · **Recommended Time:** 60 minutes total (45 min Exercise A + 15 min Exercise B)

---

## Exercise A — Timed 45-Minute Senior SWE HLD Prompt

Set a strict **45-minute timer**. Whiteboard or write a structured design document answering the prompt below without referencing `README.md`.

### Prompt
> Design a **Global URL Shortener & Real-Time Click Analytics Platform** (similar to Bitly or TinyURL at enterprise scale) capable of generating shortened links, redirecting global web traffic with sub-15ms edge latency, and providing sub-5-second click telemetry dashboards to enterprise customers.
>
> **Explicit Constraints:**
> - **Write Traffic:** `2,500` new URL creations per second average (`7,500` peak writes/sec).
> - **Read Traffic:** `250,000` redirect requests per second average (`750,000` peak reads/sec, 100:1 read-to-write ratio).
> - **Latency SLO:** `< 15 ms` p99 redirect latency at the CDN edge; `< 35 ms` p99 on cache miss origin lookup.
> - **Storage Horizon:** 5 years of link persistence with zero planned maintenance downtime ($> 390 \text{ billion URLs}$).
> - **Custom Vanity Slugs:** Support optional user-defined custom aliases (e.g., `lnk.io/summer-sale`) alongside standard auto-generated 7-character tokens.
> - **Click Analytics:** Real-time metrics (click velocity, geographic country distribution, referrer domain, user agent/device) available on customer dashboards with $< 5\text{-second}$ data freshness, without adding latency or risk to the redirect path.

### Interviewer Curveballs (Address All 3 in Your Last 10 Minutes)

1. **Curveball 1 — NTP Backward Clock Jump & Millisecond Sequence Exhaustion:**
   A distributed fleet of 64 Snowflake generator instances experiences a sudden NTP time synchronization event where 12 instances have their system clocks stepped backward by 120 milliseconds. Concurrently, an automated marketing tool bursts 6,000 shorten requests in a single millisecond to a single generator worker ($> 4,096$ IDs/ms). How does your ID generation layer prevent duplicate ID generation, handle sequence counter overflow, and avoid dropping incoming write requests?
2. **Curveball 2 — Viral Super Bowl Link Thundering Herd:**
   A brand broadcasts a Super Bowl commercial featuring a shortened URL (`lnk.io/halftime`). Within 4 seconds, global traffic to this single short token explodes from 2 QPS to 180,000 QPS. The specific Redis cache node responsible for this key experiences 100% CPU saturation, and cache stampede queries threaten to knock down the backend PostgreSQL read replicas. How do you design edge caching, client coalescing, and hot-key protection to isolate and absorb the spike?
3. **Curveball 3 — Cross-Shard Custom Alias Collision Prevention:**
   Your PostgreSQL database is partitioned across 64 shards using the 64-bit numerical Snowflake ID as the partition key. A customer submits a request for a custom vanity slug `lnk.io/cloud-summit`. Because arbitrary string slugs cannot be mapped to a numeric shard ID without a secondary lookup, how do you enforce globally unique custom slugs across all 64 shards atomically at 5,000 QPS without executing cross-shard distributed 2-Phase Commit (2PC) transactions or locking the entire database?

---

## Exercise B — "Spot the Bottleneck" Broken-Architecture Critique

An engineering team designed a URL shortener and click analytics system intended to serve 150,000 redirect QPS. **Identify all 6 subtle production flaws** in their proposed architecture below, and specify the concrete Senior (L5) fix for each.

```text
[Incoming Clients (Global Browsers & Mobile Apps)]
   │
   ▼
[AWS ALB (Application Load Balancer)]
   │ 1. Routing: ALB round-robins requests to 40 Node.js API servers.
   │
   ▼
[API Server Fleet (40 Instances)]
   │ 2. Shorten Logic: On POST /shorten:
   │    hash = MD5(long_url).substring(0, 7)
   │    Checks DB: SELECT id FROM urls WHERE short_code = hash.
   │    If collision exists, hash = MD5(long_url + Date.now()).substring(0, 7) in while-loop!
   │ 3. Storage: Single AWS Aurora MySQL Primary instance (db.r5.4xlarge)
   │    with AUTO_INCREMENT BIGINT id as Primary Key.
   │ 4. Redirection: On GET /:code:
   │    Returns HTTP 301 Moved Permanently with Location header.
   │ 5. Analytics: Inside the GET /:code handler, before returning 301:
   │    UPDATE urls SET clicks = clicks + 1, last_clicked = NOW() WHERE short_code = :code;
   │    INSERT INTO click_logs (short_code, ip, referrer) VALUES (:code, :ip, :ref);
   │ 6. Cache: Memcached cluster with TTL = 24 hours. Cache key: MD5(short_code).
   │    On miss: queries Aurora Primary directly.
   ▼
[Aurora MySQL Primary Database]
```

<details>
<summary><strong>Click to reveal Answer Key (6 Production Flaws & L5 Fixes)</strong></summary>

1. **Synchronous Database Write & Lock Contention on the Read Redirect Path:**
   - *Flaw:* Running `UPDATE urls SET clicks = clicks + 1` and `INSERT INTO click_logs` inside the critical HTTP request handler forces the read path to wait for database disk writes. At 150,000 QPS, row-level locks on the `urls` table will cause catastrophic thread starvation, transaction queue backlogs, and multi-second p99 latencies.
   - *Senior Fix:* **Asynchronous Click Telemetry Stream.** The redirection service emits a fire-and-forget telemetry event (via an in-memory ring buffer or Kafka/Kinesis producer) and immediately returns the HTTP redirect response. Stream processors (Flink or ClickHouse Kafka Engine) consume and aggregate click data out-of-band.

2. **HTTP 301 "Moved Permanently" Blinds Click Analytics & Link Control:**
   - *Flaw:* An HTTP `301` status code instructs browsers and intermediate proxies to cache the destination URL in local disk cache permanently. Subsequent clicks by that user or network will bypass the API server entirely, resulting in massive undercounting of analytics ($> 80\%$ loss) and making it impossible to deactivate fraudulent or expired links.
   - *Senior Fix:* Return **`HTTP 302 Found`** (or `307 Temporary Redirect`) with header `Cache-Control: private, max-age=60`. This prevents double-click jitter while ensuring all distinct sessions hit the edge servers for accurate click telemetry.

3. **MD5 Truncation Collision Retry While-Loop Under Concurrency:**
   - *Flaw:* Truncating MD5 to 7 characters (42 bits) leads to frequent hash collisions due to the Birthday Paradox at scale. The iterative `SELECT` followed by `INSERT` pattern is vulnerable to race conditions (two concurrent requests generating the same salt) and creates unpredictable database query spikes.
   - *Senior Fix:* **Decoupled ID Generation via Snowflake + Base62.** Generate a coordination-free 64-bit unique integer using Twitter Snowflake or Instagram logical shard stored procedures, then convert the integer into a 7-character Base62 string. Mathematical uniqueness is guaranteed without database pre-checks.

4. **Single Monolithic Aurora Primary Database (No Sharding):**
   - *Flaw:* A single MySQL primary instance tops out around 20,000–30,000 write IOPS and will quickly hit connection pool limits and CPU saturation under 7,500 writes/sec plus synchronous analytics updates. Storage and maintenance (e.g., table alter, backups) become unmanageable past 10 TB.
   - *Senior Fix:* **Horizontally Sharded SQL Cluster.** Partition the database across 32 or 64 logical/physical shards using the 64-bit URL ID as the shard key (`shard_id = (id >> 10) % 64`). Each shard operates independently with dedicated read replicas.

5. **Cache Stampede / Thundering Herd on Cache Misses:**
   - *Flaw:* When a viral link expires or is evicted from Memcached, thousands of concurrent requests miss the cache simultaneously and fire direct queries to the Aurora primary database, causing database brownout (the classic thundering herd).
   - *Senior Fix:* Implement **Singleflight / Request Coalescing** in the application layer (e.g., Go `golang.org/x/sync/singleflight`) so that only one backend database query is fired while duplicate concurrent requests wait for the shared result. Add randomized jitter ($\pm 10\%$) to cache TTLs.

6. **Missing Edge CDN Caching Layer:**
   - *Flaw:* Routing all global requests directly through an AWS ALB to an origin API fleet in a single region incurs cross-continental network latency ($150\text{–}250\text{ ms}$ round-trip for international users), violating the sub-15ms p99 latency SLO.
   - *Senior Fix:* Deploy a **Global Anycast Edge CDN** (e.g., Cloudflare Workers or AWS CloudFront Functions) with Edge Key-Value storage (Cloudflare Workers KV) to resolve and return redirects directly from the nearest geographic Point of Presence (PoP) in $< 10\text{ ms}$.

</details>

---

## Senior SWE (L5) Self-Grading Rubric (25 Points)

Score your design doc objectively against these 5 criteria:

| Dimension | 1 pt (Needs Work) | 3 pts (Meets Mid L4) | 5 pts (Senior L5 Bar) | Score |
| :--- | :--- | :--- | :--- | :--- |
| **1. Requirements & Capacity Math** | Vague traffic guesses; misses storage sizing. | Basic QPS & 5-year storage calculated accurately; assumes 50/50 read-write split. | Explicit 100:1 read/write split; calculated 78 TB 5-yr storage; calculated 17 GB hot-cache sizing using Pareto 80/20 rule; sized Kafka streaming at 25 MB/s. | / 5 |
| **2. Architecture & ID Generation** | Recommends UUIDv4 or simple DB auto-increment without scale analysis. | Explains Base62; suggests MD5 or centralized key generation service. | Comprehensive 64-bit Snowflake anatomy (timestamp, node, sequence); proves why Base62 yields 3.52T unique combinations; explains B-Tree index sequential append vs random UUID page splits. | / 5 |
| **3. Database Sharding & Data Model** | Proposes a single database with read replicas; ignores sharding. | Recommends sharding by `user_id` without noticing redirect scatter-gather problem. | Shards by `url_id` (Snowflake ID); establishes clean logical-to-physical shard mapping; specifies separate global lookup for custom vanity slugs; uses ClickHouse columnar store for clicks. | / 5 |
| **4. Scale Tradeoffs & Redirection** | Chooses 301 blindly for caching or 302 without explaining tradeoff. | Explains 301 vs 302 difference for browser caching. | Deep trade-off evaluation: 301 vs 302 with `Cache-Control: private, max-age=60`; Edge CDN caching at PoPs; asynchronous event streaming; singleflight thundering herd suppression. | / 5 |
| **5. Resiliency, Failure Modes & Ops** | Ignores NTP clock drift and viral link traffic spikes. | Mentions retrying on clock error or adding more cache nodes. | Proactively handles NTP backward jumps (clock clamping, smooth slewing); resolves viral link hot-key CPU saturation with L1 local in-memory cache; handles sequence exhaustion within the same millisecond. | / 5 |

**Target Passing Score:** **20 / 25 points** (with no dimension scoring below 3).

---

## Submission & Feedback Workflow

1. Document your design in `weeks/week-04/submission.md` or post your answer directly as a comment on the **Week 04 GitHub Issue** (`weekly-drop`).
2. Include your:
   - Back-of-the-envelope capacity calculations
   - End-to-end component diagram / ASCII architecture
   - Answers to all 3 Interviewer Curveballs
   - Your critique of Exercise B
3. The automated study runner will evaluate your submission against the 25-point L5 rubric on the next scheduled run, post structured feedback, and add any identified gap tags to your personal `progress.json` weak-spots list!
