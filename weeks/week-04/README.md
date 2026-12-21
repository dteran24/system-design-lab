# Week 04: SQL Sharding & Unique ID Generation + Global URL Shortener & Click Analytics

> **Interactive Companion App:** [Launch Week 04 Slides, Simulator & Quiz](https://dteran24.github.io/system-design-lab/weeks/week-04/) · **Hands-On Practice:** [Week 04 L5 Assignment & Rubric](./assignment.md)

---

## 1. Executive Mental Model & Why This Matters at Senior Scale

At the mid-level (L4), engineers solve unique identifiers and partitioning with naive heuristics: *"hash the long URL using MD5, take the first 7 characters, and if there is a collision, append a salt"* or *"use auto-increment in MySQL with read replicas."* 

At **Senior SWE (L5 / E5)** scale, these textbook shortcuts immediately break down under production concurrency, write volume, and storage physics:

1. **The Hash Collision Trap:** An MD5 or SHA-256 hash yields 128 or 256 bits. Truncating to 7 characters (42 bits in Base64 or ~41.6 bits in Base62) triggers the **Birthday Paradox**: collisions begin occurring after only $\approx \sqrt{2^{42}} \approx 2 \times 10^6$ (2 million) URLs. Handling collisions via iterative database lookups (`SELECT` before `INSERT`) introduces severe write amplification, lock contention, and unpredictable latency under high-concurrency write surges.
2. **Auto-Increment & Ticket Servers Create Single Points of Failure:** Relying on a centralized database `AUTO_INCREMENT` or dual-master Flickr ticket servers (`auto-increment-increment = 2`, `auto-increment-offset = 1`) introduces cross-datacenter round-trips, fragile replication topologies, and throughput ceilings ($< 15\text{k QPS}$). Distributed systems require **stateless, uncoordinated 64-bit ID generation** (Twitter Snowflake or Instagram PostgreSQL shard-encoded IDs) that generate millions of globally unique, time-ordered IDs per second with zero network hops.
3. **Database Sharding Is Architectural Destiny:** A single PostgreSQL or MySQL primary tops out around 20,000–40,000 write IOPS and 64 TB of storage before vacuuming, B-Tree lock contention, and replication lag paralyze the engine. Sharding horizontally across 32, 64, or 480 logical schemas (as documented by Notion and Instagram) is inevitable. However, choosing the wrong shard key causes **hot partition melt-downs**, scatter-gather queries that hit all shards, and impossible cross-shard joins.
4. **The HTTP 301 vs. 302 Redirection Dilemma:** In a URL shortener, returning `301 Moved Permanently` allows client browsers and intermediate ISPs to cache the redirect indefinitely. While this eliminates backend traffic, it **completely blinds your business to click analytics, geolocation, and referrer data**, and prevents the revocation or modification of malicious links. Returning `302 Found` (or `307 Temporary Redirect`) forces all clicks through edge points-of-presence (PoPs), enabling real-time analytics aggregation without adding database query latency.

---

## 2. Part 1 — Core Building Block Deep Dive: SQL Sharding & Unique ID Generation

![SQL Sharding Strategies & Distributed Snowflake ID Generation](./assets/sql-sharding-snowflake-ids.jpg)

### Anatomy of a 64-Bit Snowflake Identifier

Pioneered by Twitter and adapted by Instagram, Sony, and Discord, the Snowflake algorithm generates 64-bit integer IDs (`BIGINT` in SQL) that are roughly time-ordered (k-sorted), coordination-free, and fit directly into a standard 8-byte CPU register or database primary key index.

```text
 0      1                                  42             52             64
+------+------------------------------------+--------------+--------------+
| 0    | 41-Bit Millisecond Timestamp       | 10-Bit Node  | 12-Bit Seq   |
| (1b) | (Custom Epoch, ~69-year lifespan)  | (1,024 nodes)| (4,096 / ms) |
+------+------------------------------------+--------------+--------------+
```

1. **1 Unused Sign Bit (Bit 63):** Reserved as `0` so the integer remains positive in signed 64-bit systems (such as Java `long` or PostgreSQL `BIGINT`).
2. **41 Timestamp Bits (Bits 62–22):** Milliseconds elapsed since a custom system epoch (e.g., `2026-01-01T00:00:00Z`). With 41 bits, $2^{41} \text{ ms} \approx 2,199,023,255,552 \text{ ms} \approx 69.73 \text{ years}$ of operational lifespan before rollover.
3. **10 Node / Worker Bits (Bits 21–12):** Identifies the physical/container worker machine or logical datacenter ($2^{10} = 1,024$ unique concurrent generator instances). Typically partitioned into 5 bits Datacenter ID + 5 bits Worker ID, or a flat 10-bit worker ID leased via Kubernetes StatefulSets or Consul/ZooKeeper.
4. **12 Sequence Counter Bits (Bits 11–0):** A local atomic integer incremented for every ID generated within the same millisecond by the same worker ($2^{12} = 4,096$ unique IDs per millisecond per node).
   - **Theoretical Cluster Throughput:** $1,024 \text{ nodes} \times 4,096 \text{ IDs/ms} \times 1,000 \text{ ms/s} \approx 4.19 \times 10^9 \text{ IDs/second}$ (over 4.1 billion IDs/sec).

#### The Instagram Variant (Stored Procedure Shard Embedding)
Instagram took a brilliant alternative approach: instead of running dedicated generator worker fleets, they embedded ID generation directly into PostgreSQL stored functions across their sharded database instances:
- **41 bits:** Milliseconds since epoch.
- **13 bits:** Logical Shard ID ($2^{13} = 8,192$ logical shards).
- **10 bits:** Auto-increment sequence per table per shard ($2^{10} = 1,024$ IDs/ms).
- **Key Advantage:** The resulting `BIGINT` ID intrinsically contains its own destination shard ID! Given any entity ID, the routing layer shifts right by 10 bits (`(id >> 10) & 0x1FFF`) to determine the exact shard without checking a routing table.

---

### Base62 Encoding Mechanics

Once a 64-bit integer ID is generated, it must be represented as a compact, URL-safe string. 

While Base64 uses `[A-Za-z0-9+/]` and often requires `=` padding, the characters `+`, `/`, and `=` have reserved syntactic meanings in URLs (e.g., path separators and query string parameters) requiring escaping (`%2B`, `%2F`, `%3D`). **Base62** uses only alphanumeric characters:
$$\Sigma = \{0\dots 9, a\dots z, A\dots Z\} \quad (|\Sigma| = 10 + 26 + 26 = 62)$$

#### Conversion Algorithm
To encode a 64-bit integer to Base62:
1. Divide the number by 62; the remainder maps to a character in $\Sigma$.
2. Set the number to `floor(number / 62)`.
3. Repeat until the quotient is zero.
4. Reverse the resulting string.

```typescript
const BASE62_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

export function encodeBase62(num: bigint): string {
  if (num === 0n) return "0";
  let result = "";
  let current = num;
  while (current > 0n) {
    const remainder = Number(current % 62n);
    result = BASE62_ALPHABET[remainder] + result;
    current = current / 62n;
  }
  return result;
}

export function decodeBase62(str: string): bigint {
  let result = 0n;
  for (let i = 0; i < str.length; i++) {
    const char = str[i];
    const val = BigInt(BASE62_ALPHABET.indexOf(char));
    if (val === -1n) throw new Error(`Invalid Base62 character: ${char}`);
    result = result * 62n + val;
  }
  return result;
}
```

#### Capacity of a 7-Character Token
$$62^7 = 3,521,614,606,208 \approx 3.52 \text{ Trillion unique URLs}$$
At a write volume of 1,000 new URLs/second ($31.5 \text{ billion/year}$), 7 Base62 characters provide **over 110 years of unique URLs** without collisions or length increases.

---

### Comparison of Unique ID Generation Schemes

| Mechanism | Size / Type | Coordination Overhead | B-Tree Index Locality | Monotonicity | Throughput Ceiling | Single Point of Failure |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **UUIDv4 (Random)** | 128 bits / String (36B) or UUID (16B) | None (Stateless) | **Catastrophic** (Random inserts cause 50% B-Tree page splits and buffer pool churn) | None | Unlimited | None |
| **UUIDv7 (Time-Ordered)** | 128 bits / UUID (16B) | None (Stateless) | Excellent (Unix ms prefix appends to end of B-Tree) | Monotonic per millisecond | Unlimited | None |
| **DB `AUTO_INCREMENT`** | 64 bits / `BIGINT` (8B) | High (Central database lock/mutex contention) | Perfect (Strict sequential append) | Strictly Monotonic | ~10k–25k writes/sec | Yes (Master DB failure halts all writes) |
| **Flickr Ticket Servers** | 64 bits / `BIGINT` (8B) | Moderate (Dual round-robin MySQL servers with step offsets) | Excellent | Roughly monotonic | ~20k–40k writes/sec | High operational fragility on master failover |
| **Twitter Snowflake** | 64 bits / `BIGINT` (8B) | None on write path (Worker ID assigned at boot via ZooKeeper/K8s) | **Excellent** (Timestamp prefix ensures sequential leaf node inserts) | Roughly monotonic (k-sorted within 1ms) | **>4M writes/sec per cluster** | None (Fully decentralized worker nodes) |

---

### SQL Sharding Topologies Comparison

```mermaid
flowchart TD
    subgraph RoutingLayer["Application / Proxy Routing Tier (Vitess / PgBouncer / App Client)"]
        Req["Incoming Query: SELECT * FROM urls WHERE id = 1849204918204"]
    end

    subgraph ShardStrategies["Sharding Strategies"]
        direction TB
        Range["1. Range-Based Sharding<br/>[ID: 0 to 1B] -> Shard 1<br/>[ID: 1B to 2B] -> Shard 2"]
        Hash["2. Hash-Based Sharding<br/>MurmurHash3(ID) % 64<br/>Uniform random distribution"]
        Dir["3. Directory / Lookup Routing<br/>Snowflake Embedded Shard ID<br/>or Global Routing Cache"]
    end

    subgraph PhysicalFleet["Physical PostgreSQL Fleet (Primary + Read Replicas)"]
        S0["Shard 0 (Primary A)"]
        S1["Shard 1 (Primary B)"]
        S2["Shard 2 (Primary C)"]
    end

    Req --> ShardStrategies
    Range -->|Hot write risk!| S0
    Hash -->|Even IOPS distribution| S1
    Dir -->|Zero scatter-gather| S2
```

1. **Range-Based Sharding (e.g., Partition by Creation Date or Numerical Range):**
   - *Mechanics:* IDs $1\text{–}10,000,000$ go to Shard 1; IDs $10,000,001\text{–}20,000,000$ go to Shard 2.
   - *Pros:* Simple query routing; range queries (`WHERE created_at BETWEEN X AND Y`) are localized to one shard.
   - *Cons:* **Extreme Hot-Spotting.** Because time-ordered IDs are written sequentially, 100% of current write traffic hits the single newest shard, while older shards sit cold and read-only.
2. **Hash-Based Sharding (e.g., `MurmurHash3(key) % N` or Consistent Hashing):**
   - *Mechanics:* Hash the entity key and mod by the total shard count.
   - *Pros:* Near-perfect uniform write and storage distribution across all physical nodes.
   - *Cons:* Range scans require querying every single shard in parallel (scatter-gather) and aggregating in memory. Resharding (changing $N$) requires massive data migration unless combined with consistent hashing virtual nodes.
3. **Directory-Based / Logical-to-Physical Lookup Routing:**
   - *Mechanics:* Maintain a fixed number of **Logical Shards** (e.g., 512 or 4,096 schemas, as done by Notion and Instagram). A centralized, rarely-changing configuration map routes `logical_shard_id -> physical_host_ip`.
   - *Pros:* Adding physical hardware is seamless: simply move 16 logical schemas from Server A to Server B and update the routing map. Zero table re-hashing.

---

### Production Failure Modes & Edge Cases

#### 1. Clock Skew & Backward NTP Jumps
Snowflake generators rely on physical wall-clock time (`gettimeofday` or `clock_gettime(CLOCK_REALTIME)`).
- **The Failure Mode:** If an NTP daemon synchronizes the system clock by stepping it backward (e.g., by 50 milliseconds) or during a leap second adjustment, the generator will produce timestamps it already used, risking **fatal duplicate primary key collisions**.
- **Senior Mitigation:**
  1. **Clock Clamping:** The generator stores `last_timestamp`. If `current_timestamp < last_timestamp`, calculate the delta $\Delta t = \text{last\_timestamp} - \text{current\_timestamp}$.
  2. If $\Delta t \le 5\text{ ms}$, busy-spin wait until the clock catches up.
  3. If $\Delta t > 5\text{ ms}$, reject ID generation with HTTP 503 / `ClockMovedBackwardsException` and alert monitoring.
  4. **Smooth NTP Slewing:** Configure NTP daemons (`chronyd` or `ntpd -x`) to *slew* the clock gradually (max $0.5\text{ ms/s}$) rather than stepping it abruptly.

#### 2. Sequence Exhaustion within the Same Millisecond
If a single generator instance receives more than 4,096 requests in a single millisecond ($> 4.096\text{M QPS}$ per single node):
- The 12-bit sequence counter overflows back to 0.
- **Senior Mitigation:** The worker detects `seq == 0` within the *same* millisecond and blocks execution until `time.now() > current_timestamp`, rolling into the next millisecond cleanly.

#### 3. Hot Partitions & Celebrity / Viral URLs
When a breaking news link or viral product launch occurs, a single short token receives 100,000+ reads/second.
- **The Failure Mode:** If all requests hit the database shard storing that URL, database connection pools exhaust, read replica CPU hits 100%, and neighbor URLs on that same shard become inaccessible (noisy neighbor collapse).
- **Senior Mitigation:** Multi-tiered caching:
  - **Tier 1:** Edge CDN (Cloudflare / CloudFront) caches `302` redirects with a short TTL (e.g., 60 seconds).
  - **Tier 2:** In-memory local cache (Golang `Ristretto` or Java `Caffeine`) on URL redirection service instances (absorbing 90% of requests for the top 100 hot keys).
  - **Tier 3:** Redis cluster cache with Mutex Locks / Singleflight to eliminate thundering herds on cache miss.

---

## 3. Part 2 — Paired HLD Case Study: Global URL Shortener & Click Analytics

![Global URL Shortener & Real-Time Click Analytics Platform](./assets/global-url-shortener-hld.jpg)

### System Requirements & Constraints

#### Functional Requirements
1. **Shorten URL:** Given a long URL (e.g., `https://example.com/products/sale?item=99&ref=campaign`), generate a unique 7-character short URL (`https://lnk.io/s8F2kQ`).
2. **Redirection:** When a user visits `https://lnk.io/s8F2kQ`, redirect them to the original long URL with minimum latency.
3. **Custom Aliases:** Users can supply an optional custom vanity slug (e.g., `lnk.io/summer-deal`).
4. **Real-Time Click Analytics:** Track aggregate clicks, country of origin, referrer domain, and device/browser category. Analytics must be available on the user dashboard within 5 seconds of the click.
5. **Link Expiration & Deletion:** Users can set an optional TTL (e.g., 30 days) or manually disable a link.

#### Non-Functional Requirements
- **Availability:** 99.999% uptime for the redirection read path (downtime $< 5.26 \text{ minutes/year}$). Redirection is mission-critical.
- **Latency:** p99 redirect latency $< 15\text{ ms}$ at CDN edge; $< 30\text{ ms}$ on origin cache miss.
- **Scale:** 100:1 read-to-write ratio.
- **Analytics Non-Blocking:** Analytics tracking must be completely decoupled from the redirect path. An analytics outage or slowdown must never degrade redirect latency.

---

### Back-of-the-Envelope Capacity Math

#### 1. Traffic Estimations
- **New Short URLs (Writes):**
  - Average: $1,000\text{ new URLs/sec}$
  - Daily writes: $1,000 \times 86,400\text{ s} \approx 86.4 \text{ Million URLs/day}$
  - Peak write QPS ($3\times$): $3,000\text{ writes/sec}$
  - Annual volume: $86.4\text{M} \times 365 \approx 31.5 \text{ Billion URLs/year}$
- **Redirect Requests (Reads, 100:1 Ratio):**
  - Average read QPS: $1,000 \times 100 = 100,000\text{ redirects/sec}$
  - Peak read QPS ($3\times$): $300,000\text{ redirects/sec}$
  - Daily redirects: $100,000 \times 86,400 \approx 8.64 \text{ Billion redirects/day}$

#### 2. Storage Sizing (5-Year Horizon)
Each URL mapping record consists of:
- `id` (`BIGINT`, primary key): 8 bytes
- `short_code` (`VARCHAR(8)`): 8 bytes
- `long_url` (`VARCHAR(2048)`, avg 200 bytes): 200 bytes
- `user_id` (`BIGINT`): 8 bytes
- `created_at` (`TIMESTAMP`): 8 bytes
- `expires_at` (`TIMESTAMP`): 8 bytes
- Indexes (`short_code` unique index, `id` primary index) + B-Tree overhead: ~260 bytes
- **Total per URL row:** $\approx 500\text{ bytes}$

$$\text{5-Year Storage} = 5 \text{ years} \times 31.536 \times 10^9 \text{ URLs/year} \times 500 \text{ bytes} \approx 78.84 \text{ TB}$$
With 64 PostgreSQL shards, each physical shard stores only $\approx 1.23 \text{ TB}$ of data over 5 years—well within comfortable NVMe SSD limits.

#### 3. In-Memory Cache Sizing (80/20 Rule)
According to the Pareto Principle, 20% of the URLs generate 80% of daily redirects:
- Daily read volume: $8.64 \text{ Billion requests}$
- Unique daily active URLs: $\approx 8.64\text{B} \times 0.20 \text{ unique proportion} \approx 1.728 \times 10^8 \text{ unique URLs}$
- Hot 20% working set: $0.20 \times 1.728 \times 10^8 \approx 34.56 \text{ Million URLs}$
$$\text{Memory Required} = 34.56 \times 10^6 \times 500 \text{ bytes} \approx 17.28 \text{ GB}$$
A cluster of **4 Redis nodes (each with 16 GB RAM)** comfortably holds the entire hot working set in memory with an $85\text{–}90\%$ cache hit ratio.

#### 4. Click Analytics Streaming Sizing
- 100,000 click events/sec.
- Event payload (JSON / Avro): `url_id` (8B) + `timestamp` (8B) + `ip_address` (4B) + `geo_country` (2B) + `referrer` (100B) + `user_agent` (100B) $\approx 250\text{ bytes}$.
$$\text{Data Ingestion Rate} = 100,000 \text{ events/sec} \times 250 \text{ bytes} = 25 \text{ MB/second} \approx 2.16 \text{ TB/day}$$
A standard **16-partition Apache Kafka topic** easily ingests 25 MB/s ($~1.56\text{ MB/s per partition}$, well below Kafka's 10–20 MB/s per partition saturation limit).

---

### Data Model & Storage Architecture

#### Relational Storage (PostgreSQL Sharded Cluster)
We partition the `urls` table across $N=64$ physical database shards.

```sql
-- Executed on each logical database shard
CREATE TABLE urls (
    id BIGINT PRIMARY KEY,              -- 64-bit Snowflake ID
    short_code VARCHAR(8) NOT NULL,      -- Base62 representation of ID
    long_url TEXT NOT NULL,              -- Original target destination
    user_id BIGINT NOT NULL,             -- Account owner
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ,              -- Optional expiration date
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT uq_short_code UNIQUE (short_code)
);

CREATE INDEX idx_urls_user_id ON urls (user_id, created_at DESC);
```

#### Custom Vanity Aliases Table
Custom aliases (e.g., `lnk.io/black-friday`) do not map to numerical Snowflake IDs. If a user chooses an arbitrary string, how do we prevent collision without querying all 64 shards?
- **Global Alias Lookup Table:** A lightweight key-value store (or dedicated Redis / CockroachDB cluster) maps `custom_alias -> shard_id`.
- Before accepting a vanity link, the API issues a conditional atomic `SETNX custom_alias:black-friday <shard_id>`. If the key exists, the alias is rejected immediately.

#### ClickHouse OLAP Columnar Table for Click Analytics
Writing 100,000 clicks/second into PostgreSQL row-by-row would destroy disk IOPS and lock tables. We buffer clicks in Kafka, batch-insert via Apache Flink or ClickHouse Kafka Engine into **ClickHouse**:

```sql
CREATE TABLE click_events (
    url_id UInt64,
    click_time DateTime64(3, 'UTC'),
    country_code LowCardinality(String),
    referrer_domain String,
    device_family LowCardinality(String),
    browser_family LowCardinality(String),
    is_bot UInt8
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(click_time)
ORDER BY (url_id, click_time);
```

---

### End-to-End Distributed Architecture Flow

```mermaid
sequenceDiagram
    autonumber
    actor User as User Browser / Client
    participant CDN as Cloudflare Edge PoP
    participant Redir as Redirection Service (Go)
    participant Redis as Redis Cache Cluster
    participant DB as Sharded DB (Read Replica)
    participant Kafka as Kafka Click Topic
    participant OLAP as ClickHouse OLAP

    Note over User, CDN: Read Path (Redirection & Tracking)
    User->>CDN: GET /s8F2kQ
    alt CDN Edge KV Cache Hit
        CDN-->>User: HTTP 302 Found (Location: target) [5ms]
        CDN-xKafka: Async Click Telemetry Beacon
    else CDN Cache Miss
        CDN->>Redir: Forward Request
        Redir->>Redis: GET url:s8F2kQ
        alt Redis Cache Hit
            Redis-->>Redir: Return long_url
        else Redis Cache Miss
            Note over Redir, DB: Decode Base62 -> Snowflake ID -> Shard Router
            Redir->>DB: SELECT long_url FROM urls WHERE id = ?
            DB-->>Redir: Return Row
            Redir->>Redis: SETEX url:s8F2kQ 86400 long_url
        end
        Redir-->>User: HTTP 302 Found (Location: target) [25ms]
        Redir-xKafka: Produce ClickEvent(s8F2kQ, IP, UA, Referrer)
    end
    Kafka->>OLAP: Micro-batch Stream Ingestion
```

---

### Senior Tradeoff Deep Dives

#### Tradeoff 1: Pre-Generated IDs (Snowflake) vs. MD5 Hash with Collision Retry
- **Option A (Hash & Truncate):** MD5(long_url) $\to$ take first 7 chars.
  - *Pitfall:* What happens when two users shorten different URLs that produce the same 7-character prefix? The system must query the database to detect collision, append a counter or salt, re-hash, and repeat. Under a burst of 3,000 writes/sec, database collision checking introduces multi-hop latency and deadlock risks. Furthermore, identical long URLs create duplicate token ambiguity.
  - *Option B (Snowflake + Base62 - Senior Choice):* Generate a globally unique 64-bit integer *before* touching the database. Convert integer to Base62. By mathematical construction, **zero collisions are possible**. Write latency is deterministic and minimal.

#### Tradeoff 2: HTTP 301 vs. HTTP 302 vs. HTTP 307
- **HTTP 301 (Moved Permanently):**
  - *Behavior:* Browsers and search engines cache the redirect response in local browser disk cache indefinitely. Subsequent user visits never hit your servers again.
  - *Pros:* Zero server load for repeated clicks; lowest possible latency.
  - *Fatal Con:* **Zero Click Analytics.** The server never sees subsequent clicks. You cannot report accurate click numbers to customers, track conversion funnels, or disable a link if it is reported for phishing.
- **HTTP 302 (Found) / 307 (Temporary Redirect - Senior Choice):**
  - *Behavior:* Forces the browser to send every click request to the edge/origin.
  - *Senior Implementation:* Return `302 Found` with `Cache-Control: private, max-age=60`. This allows the user's browser to cache the link for 60 seconds (preventing double-click spam and reload storms) while guaranteeing 99% of distinct user visits hit edge PoPs for accurate analytics logging.

#### Tradeoff 3: Sharding Key Selection (`id` vs. `user_id`)
- **Sharding by `user_id`:**
  - *Pros:* Fetching all URLs created by a user (`SELECT * FROM urls WHERE user_id = ?`) hits a single shard.
  - *Fatal Con:* When an anonymous web surfer visits `lnk.io/s8F2kQ`, the request payload contains only `short_code`, **not `user_id`**. To redirect, the routing layer must query all 64 shards in parallel (scatter-gather) on every single redirect!
- **Sharding by `id` / `short_code` (Senior Choice):**
  - *Mechanics:* Because `short_code` is the Base62 encoding of `id`, decoding the string yields the exact Snowflake ID. The routing layer extracts the logical shard ID (`(id >> 10) % 64`) and routes directly to the single target shard.
  - *Handling User Dashboard Queries:* Build an asynchronous Global Secondary Index via Kafka and Elasticsearch, or a lightweight user-to-url mapping table. Never compromise the 100,000 QPS redirect path to optimize the 10 QPS user dashboard.

#### Tradeoff 4: Click Analytics Ingestion: Synchronous Counter vs. Kafka Stream
- **Anti-Pattern (Synchronous SQL Update):** Executing `UPDATE urls SET click_count = click_count + 1 WHERE id = ?` on every redirect causes row-level write locks in PostgreSQL, destroying read concurrency and collapsing the database.
- **Senior Pattern (Asynchronous Event Sourcing):** The redirect node immediately writes a lightweight event message into a local buffer or Kafka topic and sends the `302` response. Dedicated stream consumers (Flink / Spark) perform 1-minute windowed aggregations and flush to ClickHouse. The redirect latency remains under 15ms.

---

## 4. Operational Rollout, Observability & SLOs

### Key Metrics to Monitor
1. **Redirect Latency Histogram (Edge & Origin):**
   - CDN Edge p50 $< 5\text{ ms}$, p99 $< 15\text{ ms}$.
   - Origin fallback p50 $< 10\text{ ms}$, p99 $< 35\text{ ms}$.
2. **Cache Hit Ratios:**
   - Edge CDN hit ratio: target $\ge 70\%$.
   - Redis cluster hit ratio: target $\ge 90\%$.
   - Combined database offload: $\ge 98.5\%$.
3. **Snowflake Worker Clock Drift:**
   - Alert threshold: `drift_ms > 2ms` triggers warning; `drift_ms > 5ms` triggers immediate generator node isolation.
4. **Kafka Ingestion Lag:**
   - Consumer group lag on click analytics topics; alert if lag exceeds 50,000 unread records ($> 2\text{ seconds}$ buffering).

---

## 5. Verified Video Talks & Engineering Blog Reading List

### Primary Engineering Blogs & Documentation
1. [Sharding & IDs at Instagram](https://instagram-engineering.com/sharding-ids-at-instagram-1cf5a71e5a5c) — *Instagram Engineering*
   - *What to read for:* The iconic 64-bit ID design embedding logical shard IDs directly into PostgreSQL stored functions, and how they avoided application-tier coordination.
2. [Herding Elephants: Lessons Learned from Sharding Postgres at Notion](https://www.notion.com/blog/sharding-postgres-at-notion) — *Notion Engineering*
   - *What to read for:* How Notion scaled to billions of blocks by horizontally partitioning PostgreSQL into 480 logical shards across 32 physical instances, connection pooling with PgBouncer, and migration zero-downtime cutover.
3. [Sharding Pinterest: How We Scaled Our MySQL Fleet](https://medium.com/pinterest-engineering/sharding-pinterest-how-we-scaled-our-mysql-fleet-3f341e96ca6f) — *Pinterest Engineering*
   - *What to read for:* Why Pinterest chose sharding over clustering, 64-bit ID layout, and decoupling relational links from primary object storage.
4. [Ticket Servers: Distributed Unique Primary Keys on the Cheap](https://code.flickr.net/2010/02/08/ticket-servers-distributed-unique-primary-keys-on-the-cheap/) — *Flickr Engineering*
   - *What to read for:* The historical baseline of distributed ID generation using odd/even MySQL `REPLACE INTO` auto-increments, and why modern systems evolved to Snowflake.
5. [Design a URL Shortener Like Bitly](https://www.hellointerview.com/learn/system-design/problem-breakdowns/bitly) — *Hello Interview*
   - *What to read for:* Step-by-step interview walkthrough covering Base62 vs hashing, 301 vs 302 redirection, database schema, and handling high read throughput.
6. [Vitess Sharding Architecture & Guidelines](https://vitess.io/docs/24.0/reference/features/sharding/) — *Vitess Documentation*
   - *What to read for:* How Vitess handles transparent proxy query routing (VTGate) and tablet management (VTTablet) for sharded MySQL fleets.

### Curated YouTube Technical Talks & Deep Dives
1. [Design a URL Shortener (Bitly) - System Design Interview](https://www.youtube.com/watch?v=qSJAvd5Mgio) — *Hello Interview / NeetCodeIO*
   - *What to watch for:* Clarifying requirements, capacity estimation, database indexing on short tokens, and scaling the read path with caching.
2. [Design a URL Shortener (TinyURL, Bit.ly)](https://www.youtube.com/watch?v=xFeWVugaouk) — *Jordan has no life / Hello Interview*
   - *What to watch for:* Deep dive into hash collision resolution vs. key generation services, and database partition trade-offs.
3. [How to Design a Scalable URL Shortener](https://www.youtube.com/watch?v=MGm-2bbYj9Q) — *ByteByteGo*
   - *What to watch for:* Visual step-by-step breakdown of Base62 encoding, Snowflake ID generation, and 301 vs 302 redirect mechanics.
4. [Database Sharding Explained | System Design Course #12](https://www.youtube.com/watch?v=K5WUzBp_rgQ) — *ByteByteGo*
   - *What to watch for:* Horizontal partitioning fundamentals, shard key selection, re-sharding challenges, and mitigating hot partitions.
5. [Distributed Unique ID Generator | System Design Course #23](https://www.youtube.com/watch?v=hP5gANTEa84) — *ByteByteGo*
   - *What to watch for:* Why random UUIDs destroy B-Tree index performance, and how 64-bit Snowflake layouts pack time, machine ID, and sequence bits.
