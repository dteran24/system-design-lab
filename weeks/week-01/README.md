# Week 01: Rate Limiting & Load Shedding + Distributed API Gateway

> **Interactive Companion App:** [Launch Week 01 Slides, Simulator & Quiz](https://dteran24.github.io/system-design-lab/weeks/week-01/) · **Hands-On Practice:** [Week 01 L5 Assignment & Rubric](./assignment.md)

---

## 1. Executive Mental Model & Why This Matters at Senior Scale

At junior/mid-level, a rate limiter is often framed as *"put a counter in Redis and return HTTP 429."* At **Senior SWE (L5 / E5)** scale, rate limiting and API gateway design are fundamentally about **protecting system goodput under overload**, **bounding tail latency**, and **isolating noisy neighbors** without turning the limiter itself into a global single point of failure.

Two distinctions immediately separate L5 answers from L4 answers:

1. **Rate Limiting vs. Load Shedding** (Stripe / AWS Builders' Library):
   - **Rate Limiting** is *client-centric* and *preventative*: "Tenant X gets 1,000 req/s; excess requests get `429 Too Many Requests`." It protects against runaway scripts, billing abuse, and noisy neighbors.
   - **Load Shedding** is *system-centric* and *reactive*: "My worker pool is at 90% utilization; shed low-priority `GET` and test-mode traffic with `503 Service Unavailable` so critical `POST /charges` stays fast."
2. **Data Plane vs. Control Plane Separation**:
   - The **Data Plane** (Envoy / L7 API Gateway proxies) sits on the hot path and must add `< 2–5 ms` p99 overhead. It cannot query a SQL database per request.
   - The **Control Plane** (PostgreSQL / etcd + async pub/sub push) compiles and distributes routing tables, JWT JWKS keys, and rate-limit policies asynchronously. If the control plane goes down, the data plane keeps serving traffic using its last known good snapshot.

---

## 2. Part 1 — Core Building Block Deep Dive: Rate Limiting Algorithms

![Rate Limiting Algorithms Comparison](./assets/rate-limiting-algorithms.jpg)

### Algorithm Comparison Matrix

| Algorithm | State per Key | Burst Handling | Boundary Spike Risk | Distributed Atomicity | Best Production Fit |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Token Bucket** | 2 numbers (`tokens`, `last_refill_ts`) — ~16–32 B | **Allowed up to capacity `B`**; sustains average rate `r` | Low (bounded by `B`) | Requires atomic read-modify-write (Redis Lua) | **Public APIs** (Stripe, AWS API Gateway) where legitimate traffic is bursty |
| **Leaky Bucket (GCRA / FIFO)** | Queue or virtual arrival timestamp (`tat`) | **Smoothed** to constant outflow `r` (or bounded queue) | None | Atomic Lua (GCRA needs only 1 timestamp!) | Protecting downstream **fixed-capacity consumers** (legacy DBs, partner webhooks) |
| **Fixed Window Counter** | 1 counter + TTL (`INCR` + `EXPIRE`) — ~16 B | Allows burst inside window | **High (up to 2× limit)** across window edge | Trivial (`INCR`), ultra-fast | Coarse abuse protection, simple quotas where 2× edge burst is acceptable |
| **Sliding Window Log** | Sorted Set of all request timestamps (`O(N)` memory) | Exact rolling window | **None** (exact) | Atomic Lua (`ZREMRANGEBYSCORE` + `ZCARD` + `ZADD`) | Low-limit, high-value endpoints (e.g., 5 password resets/hr, OTPs) |
| **Sliding Window Counter** | 2 counters (`prev_win`, `curr_win`) — ~32 B | Weighted approximation: `prev × (1 - elapsed%) + curr` | **Negligible** (~0.003% error per Cloudflare) | Simple `INCR` + `MGET` (no heavy locks) | **High-scale edge limiting** (Cloudflare) needing low RAM + high accuracy |

### Atomic Redis Lua Token Bucket Flow (Preventing Race Conditions)

A naive `GET` → compute in app → `SET` sequence suffers from **TOCTOU race conditions**: 20 concurrent requests across 10 gateway nodes all read `tokens = 1` and all get allowed. Redis executes Lua scripts atomically on its single-threaded event loop:

```mermaid
sequenceDiagram
    autonumber
    participant GW as API Gateway (Envoy)
    participant RLS as Rate Limiter Service
    participant R as Redis Shard (Lua Engine)

    GW->>RLS: gRPC ShouldRateLimit(tenant_id, route, cost=1)
    RLS->>R: EVALSHA token_bucket.lua [key] [rate, capacity, now_ms, cost]
    Note over R: Atomic single-threaded execution:<br/>1. Read (tokens, last_ts)<br/>2. Refill = min(cap, tokens + Δt * rate)<br/>3. If refill >= cost → decrement & allow<br/>4. Else → reject & compute Retry-After
    R-->>RLS: {allowed: 0/1, remaining, reset_ms}
    RLS-->>GW: Decision + RateLimit-* headers
    alt Allowed
        GW->>GW: Forward to upstream microservice
    else Throttled
        GW-->>GW: Short-circuit HTTP 429 + Retry-After
    end
```

### Production Failure Modes & Edge Cases

1. **Redis Hot-Key Contention**: A single mega-tenant or DDoS IP hitting 500k RPS maps to *one* Redis shard and saturates its single CPU thread.
   - *Mitigation*: **L1 Local Token Batching** (gateways lease chunks of 50–500 tokens from Redis instead of 1 per request) + **Local Negative Caching** (Cloudflare pattern: once a key is throttled for the next 45s, cache the `BLOCKED` bit locally in gateway RAM so Redis never sees another query during an attack).
2. **Clock Skew Across Nodes**: Never pass client/gateway wall-clock timestamps into Redis if gateways can drift. Either use Redis's own `TIME` command inside Lua (requires `redis.replicate_commands()`) or monotonic relative deltas.
3. **Fail-Open vs. Fail-Closed**:
   - **Fail-Open** (allow traffic if Redis times out after 10 ms): default for revenue-generating APIs (Stripe's approach) so a Redis hiccup doesn't cause a total site outage. Pair with a **local per-instance fallback limiter** so a failing Redis doesn't also expose the origin to a DDoS.
   - **Fail-Closed** (reject if Redis is unreachable): appropriate only for strict security/financial guardrails (e.g., credential-stuffing login protection, strict per-call paid LLM billing).
4. **Retry Storms (Metastable Failure)**: Returning `429` without `Retry-After` + jitter causes well-meaning SDKs to retry synchronously in lockstep, amplifying traffic 5–10×. Always return `Retry-After` and recommend capped exponential backoff with **full jitter**.

---

## 3. Part 2 — Paired HLD Case Study: Distributed API Gateway

### Requirements

**Functional Requirements**
- **L7 Routing & Protocol Translation**: Terminate TLS, route HTTP/1.1, HTTP/2, and gRPC to internal microservices based on host/path/headers.
- **AuthN / AuthZ at the Edge**: Validate JWTs locally via cached JWKS public keys; validate opaque API keys via cache-backed auth lookup.
- **Multi-Dimensional Rate Limiting**: Enforce per-tenant, per-IP, per-route, and concurrent-request limits with dynamic rule updates propagating in `< 5 seconds`.
- **Resilience Primitives**: Per-route timeouts, circuit breaking, adaptive load shedding, and standard `RateLimit-Limit`, `RateLimit-Remaining`, `Retry-After` response headers.

**Non-Functional Requirements**
- **Scale**: 500,000 average RPS, **2,000,000 peak RPS** across 3 global regions; 10M active API clients/keys.
- **Latency**: Gateway + Rate Limiter added overhead `< 5 ms` at p99 (`< 1 ms` for local L1 hits).
- **Availability**: `99.99%` (~52 min/yr downtime); zero single points of failure; graceful degradation if Redis or Control Plane fails.

---

### Back-of-the-Envelope Capacity Math

Let's size every tier explicitly (interviewers love clean, defensible arithmetic):

1. **Throughput & Gateway Fleet**:
   - Peak ingress: `2,000,000 RPS` globally (~`670,000 RPS` per region across 3 regions).
   - A well-tuned Envoy / Rust L7 proxy on an 8-vCPU node comfortably handles `25,000–40,000 RPS` (TLS termination + JWT verify + routing) at ~50% CPU headroom.
   - Nodes per region: `670,000 / 25,000 ≈ 27` nodes → provision **36–40 nodes/region** across 3 AZs (survives an entire AZ loss without crossing 75% CPU).
2. **Rate Limiter State Memory (Redis)**:
   - Active keys: `10,000,000` (tenants × routes).
   - State per key (Token Bucket hash + key string + Redis overhead): `~128 bytes`.
   - Total RAM: `10M × 128 B = 1.28 GB` of raw state! Even with 10× headroom for IP-based burst keys (`100M` keys), that's only `~12.8 GB` — **this is a CPU/OPS-bound workload, NOT a memory-bound workload**.
3. **Redis Shard Count (OPS-Bound)**:
   - Single Redis shard handles `~80,000–100,000` Lua ops/sec safely.
   - Without L1 batching: `670,000 RPS / 80,000 ≈ 9` primary shards/region (with 1 replica each = 18 nodes).
   - With L1 token batching (e.g., batch size = 10 for hot tenants, reducing Redis calls by 80%+): `~135,000` Redis ops/sec per region → **3–4 primary shards/region** easily handle peak with massive headroom.
4. **Bandwidth**:
   - Average API payload `4 KB` × `2M RPS` = `8 GB/s` (~`64 Gbps`) globally (~`21 Gbps`/region).

---

### High-Level Architecture

![Distributed API Gateway & Global Rate Limiter HLD](./assets/distributed-api-gateway-hld.jpg)

```mermaid
flowchart LR
    C[Clients: Web / Mobile / Partner APIs] --> Edge[Anycast DNS & Edge PoP / L4 NLB]
    Edge --> GW[Stateless API Gateway Fleet<br/>Envoy + L1 Local Token Cache + JWKS]

    GW -- "HTTP 429 / 503<br/>(Short-Circuit)" --> C
    GW -- "gRPC Batch / Check" --> RLS[Distributed Rate Limiter Cluster]
    RLS -- "Atomic Lua Scripts" --> Redis[(Sharded Redis Cluster<br/>Primary + Replica / Shard)]
    GW -- "Allowed Request<br/>(HTTP/2 / gRPC)" --> Up[Downstream Microservices<br/>Payments / Orders / Auth]

    CP[(Control Plane<br/>PostgreSQL + etcd)] -. "Async xDS / Pub-Sub<br/>Rule & Route Push" .-> GW
    CP -. "Policy Sync" .-> RLS
    GW -. "Async Telemetry" .-> Obs[Metrics & Logs<br/>Prometheus / Kafka]
```

### API & Rule Schema

**Rule Configuration (Control Plane — stored in PostgreSQL/etcd, pushed as versioned snapshots):**
```json
{
  "rule_id": "rl_payments_create_v3",
  "domain": "public-api",
  "match": { "method": "POST", "path_prefix": "/v1/charges" },
  "key_extractor": "jwt.claims.tenant_id",
  "algorithm": "token_bucket",
  "tiers": {
    "free":       { "refill_per_sec": 10,   "burst_capacity": 25 },
    "pro":        { "refill_per_sec": 100,  "burst_capacity": 250 },
    "enterprise": { "refill_per_sec": 1000, "burst_capacity": 2500 }
  },
  "mode": "enforce",
  "failure_policy": "fail_open_with_local_fallback"
}
```

**Standardized Client Response Headers (IETF `RateLimit` draft / RFC 6585):**
```http
HTTP/1.1 429 Too Many Requests
RateLimit-Limit: 100
RateLimit-Remaining: 0
RateLimit-Reset: 1
Retry-After: 1
Content-Type: application/json
```

---

### Senior (L5) Tradeoff Deep Dives

#### Deep Dive 1: Global vs. Regional Rate Limiting
- **Strict Global Sync** (cross-region Redis replication on the hot path) adds `50–150 ms` WAN latency and breaks availability during inter-region partitions.
- **L5 Solution**: Keep rate limiting **region-local** by default. With Anycast/Geo-DNS, a single client consistently lands in the same region. For enterprise tenants with multi-region traffic who require a global cap `G`, split quotas dynamically: either assign regional budgets (`G / R` with periodic 1–5s async gossip rebalancing from a regional aggregator) or accept small eventual-consistency drift (`< 5%`) via async CRDT-like counter sync.

#### Deep Dive 2: Sidecar/Embedded vs. Dedicated Rate Limiter Service (RLS)
- **Embedded in Gateway (e.g., Lua/Wasm inside Envoy)**: Eliminates an extra network hop (`-1 ms`), fewer moving parts, but couples Redis client libraries and connection pools to every gateway worker (connection explosion: `400 gateways × 16 workers × 10 shards = 64,000` Redis connections).
- **Dedicated RLS Cluster (Envoy Global Rate Limit pattern)**: Gateways talk to RLS over multiplexed HTTP/2 gRPC; RLS pools connections to Redis shards, implements L1 coalescing, and deploys rule-engine updates independently without restarting edge proxies.

#### Deep Dive 3: Concurrency Limiting + Priority Load Shedding
Rate limiting alone does **not** protect slow, CPU-heavy endpoints (e.g., `POST /v1/reports/export` taking 4 seconds). A client staying within `10 req/s` can still hold `40` concurrent workers hostage.
- Pair a **Request Rate Limiter** (Token Bucket) with a **Concurrent Request Limiter** (Redis Sorted Set `ZADD` with TTL on entry, `ZREM` on exit, checking `ZCARD`) and **Priority Load Shedding** (classify traffic into `P0 Critical`, `P1 Standard Writes`, `P2 Reads`, `P3 Test/Batch`; shed `P3 → P2` smoothly when gateway/upstream p99 latency or worker utilization crosses threshold, with hysteresis to prevent flapping).

---

### Operational Rollout & Observability

1. **Dark-Launch / Shadow Mode (`mode: "shadow"`)**: Always roll out new rate-limit rules in observe-only mode first. Emit `ratelimit_would_block_total{rule, tenant}` metrics to verify zero false positives on legitimate enterprise traffic before flipping `enforce`.
2. **Instant Kill Switches**: Every limiter must sit behind a dynamic feature flag pushed via the Control Plane so on-call engineers can disable a misconfigured rule in `< 5 seconds` without a code deploy.
3. **Key Dashboards & Alerts**:
   - `gateway_overhead_ms` (p50 / p95 / p99) — alert if p99 > 5 ms.
   - `ratelimit_decisions_total{outcome="allow|deny|fail_open"}` — sudden spike in `fail_open` indicates Redis degradation.
   - `redis_shard_cpu_utilization` & `top_k_throttled_tenants` — catches hot keys before they tip a shard over.

---

## 4. Verified Video Talks & Engineering Blog Reading List

### Video Talks & Walkthroughs
1. **[Design a Rate Limiter | Systems Design Interview Questions](https://www.youtube.com/watch?v=VzW41m4USGs)** *(Hello Interview / Ex-Meta Staff Engineer)* — Watch for how to structure requirements, compare algorithms concisely, and pivot cleanly into Redis atomicity and scaling.
2. **[Rate Limiter: System Design Interview (Stripe & Amazon Offers)](https://www.youtube.com/watch?v=dpEOhfEEoyw)** — Watch for the end-to-end interview pacing, rule propagation control plane, and fail-open tradeoffs.
3. **[How Tinder Implemented Envoy Global Rate Limiting at Scale](https://www.youtube.com/watch?v=2EKU8zCQAow)** *(Yuki Sawa, KubeCon / CNCF)* — Watch for real production war stories deploying Envoy's gRPC Rate Limit Service + Redis at massive QPS.
4. **[Rate Limiting — System Design Interview](https://www.youtube.com/watch?v=gVVDo2h6DwA)** *(Jordan has no life)* — Watch for deep distributed-systems edge cases: race conditions, clock drift, and multi-datacenter counter sync.

### Primary Engineering Blogs & Documentation
1. **[Scaling Your API with Rate Limiters](https://stripe.com/blog/rate-limiters)** *(Stripe Engineering Blog — Paul Tarjan)* — Read for Stripe's 4-layer defense (Request Rate Limiter, Concurrent Request Limiter, Fleet Usage Load Shedder, Worker Utilization Load Shedder) and dark-launching best practices.
2. **[How We Built Rate Limiting Capable of Scaling to Millions of Domains](https://blog.cloudflare.com/counting-things-a-lot-of-different-things/)** *(Cloudflare Blog)* — Read for the Sliding Window Counter accuracy proof (`0.003%` divergence across 400M requests), PoP-local counting via Anycast, and local negative caching during 400k RPS L7 attacks.
3. **[Global Rate Limiting Architecture Overview](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/other_features/global_rate_limiting)** *(Envoy Proxy Official Docs)* — Read for how production L7 gateways decouple local vs. global rate-limiting filters via gRPC.
4. **[Using Load Shedding to Avoid Overload](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/)** *(AWS Builders' Library)* — Read for why goodput collapses under overload (Amdahl's law + retry amplification) and how to keep dropping requests cheaper than serving them.
5. **[API Gateway Deep Dive for System Design Interviews](https://www.hellointerview.com/learn/system-design/deep-dives/api-gateway)** *(Hello Interview)* — Read for a crisp checklist of what belongs in the API Gateway (TLS, AuthN, Rate Limiting, Routing) vs. what does *not* belong there (business logic, heavy joins).
