# Week 01 Assignment: Rate Limiting & Distributed API Gateway

> **Target Level:** Senior SWE (L5 / E5) · **Recommended Time:** 60 minutes total (45 min Exercise A + 15 min Exercise B)

---

## Exercise A — Timed 45-Minute Senior SWE HLD Prompt

Set a strict **45-minute timer**. Whiteboard or write a structured design doc answering the prompt below without looking at `README.md`.

### Prompt
> Design a **Multi-Tenant Distributed API Gateway with Global Rate Limiting** for a B2B SaaS platform (similar to Stripe or Twilio) serving **10M API keys** across **3 global regions** (`us-east`, `eu-west`, `ap-south`).
>
> **Explicit Constraints:**
> - **Traffic:** 400k avg RPS, **1.5M peak RPS** globally.
> - **Latency budget:** Gateway + Rate Limiter overhead must stay `< 5 ms` at p99.
> - **Multi-tier rules:** Free (`10 req/s`, burst `20`), Pro (`200 req/s`, burst `500`), Enterprise (custom per-route quotas + concurrent request caps on expensive `POST /v1/exports`).
> - **Dynamic updates:** Quota upgrades (e.g., Free → Pro) must take effect within `5 seconds` without restarting gateways.
> - **Resilience:** A regional Redis cluster outage must **not** take down payment APIs, yet the origin must remain protected from runaway scripts.

### Interviewer Curveballs (Address All 3 in Your Last 10 Minutes)
1. **Curveball 1 — Mega-Tenant Hot Key:** One Enterprise customer launches a Black Friday campaign and sends `250,000 RPS` on a single API key, pinning one Redis shard at 100% CPU and causing timeouts for unrelated tenants hashed to that same shard. How do you redesign the hot path?
2. **Curveball 2 — Multi-Region Quota Bypass:** A clever attacker spreads requests for a single Free-tier key evenly across `us-east`, `eu-west`, and `ap-south` to get `3×` their allowed quota. How do you tighten enforcement without adding cross-region RTT to every request?
3. **Curveball 3 — Downstream Slowdown & Retry Storm:** The `Orders` microservice experiences a DB lock contention spike and p99 latency jumps from `40 ms` to `4,000 ms`. Clients are still within their RPS rate limit, yet gateway worker threads exhaust and the whole API goes down. What mechanism was missing, and how do you wire it in?

---

## Exercise B — "Spot the Bottleneck" Broken-Architecture Critique

A mid-level engineer proposed the following API Gateway + Rate Limiter architecture for a `500k RPS` multi-tenant SaaS API. **Identify all 6 subtle production flaws** and propose a concrete fix for each.

```text
[Clients]
   │ HTTPS
   ▼
[Single NGINX Cluster (20 nodes)]
   │ 1. On every request, queries PostgreSQL `api_keys` & `rate_rules` tables
   │ 2. Calls central single-node Redis:
   │      val = GET(user_id + ":" + current_minute)
   │      if val >= limit: return 429 (no headers)
   │      else: SET(user_id + ":" + current_minute, val + 1, EX=60)
   │ 3. If Redis times out (default 5s socket timeout), return HTTP 500
   │ 4. Forwards request to backend microservices
   ▼
[Downstream Services]
```

<details>
<summary><strong>Click to reveal Answer Key (6 Production Flaws & L5 Fixes)</strong></summary>

1. **Control-Plane DB on the Data-Plane Hot Path:** Querying PostgreSQL for `api_keys` and `rate_rules` on every request at `500k RPS` will instantly melt the database and blow the latency budget.
   - *Fix:* Push versioned rule/key snapshots asynchronously from the Control Plane to in-memory gateway caches (with local TTL + pub/sub invalidation) and verify JWTs locally via cached JWKS.
2. **TOCTOU Race Condition (`GET` then `SET`) + TTL Reset Bug:** Non-atomic `GET` followed by `SET` allows concurrent requests to read the same stale counter and bypass limits; worse, `SET ... EX=60` resets the 60s expiration on *every* request, potentially extending a window indefinitely!
   - *Fix:* Execute an atomic **Redis Lua script** (or `INCR` + `EXPIRE` only when count == 1 for fixed/sliding-window counters).
3. **Single-Node Redis SPOF & Throughput Ceiling:** One Redis instance caps out around `~80–100k ops/s` and is a single point of failure for a `500k RPS` gateway.
   - *Fix:* Deploy a **Sharded Redis Cluster** (consistent hashing / hash slots, primary + replica per shard) and add **L1 local token batching** + **local negative caching** on the gateway fleet.
4. **Fixed Window 2× Boundary Burst Spike:** Keying on `current_minute` allows a client to fire 100% of their quota at `00:59` and another 100% at `01:00`, sending `2×` the limit in 2 seconds.
   - *Fix:* Switch to **Token Bucket** (explicit burst control) or **Sliding Window Counter** (weighted previous + current window, `< 0.01%` error).
5. **5-Second Timeout + Fail-Closed `HTTP 500`:** A 5-second Redis socket timeout will tie up all NGINX worker connections in milliseconds during a Redis hiccup, and returning `500` causes a full outage + triggers aggressive client retries.
   - *Fix:* Enforce a strict `5–10 ms` Redis/RLS timeout, **fail open** with a **local per-node fallback limiter**, and circuit-break calls to an unhealthy Redis shard.
6. **Missing Rate-Limit Headers (`Retry-After`) & Load Shedding:** Returning bare `429` without `Retry-After` / `RateLimit-*` headers encourages clients to tight-loop retry; furthermore, there is no concurrency limiter or priority load shedder if downstream services slow down.
   - *Fix:* Emit `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`, and `Retry-After` (with jitter guidance), plus add concurrency limits and priority-based `503` load shedding.

</details>

---

## Senior SWE (L5) Self-Grading Rubric (25 Points)

Score yourself honestly from **1 to 5** on each dimension. Target **≥ 20 / 25** for a strong L5 hire signal.

| Dimension | 1–2 (L4 / Needs Work) | 3–4 (Solid Senior) | 5 (Strong L5 / Staff Signal) | Score |
| :--- | :--- | :--- | :--- | :---: |
| **1. Requirements & Capacity Math** | Vague scale; guesses server counts without math. | States RPS, latency budget, and basic Redis RAM math. | Proves workload is **OPS-bound not RAM-bound**; sizes gateway nodes for AZ failover, Redis shards with/without L1 batching, and bandwidth. | `/ 5` |
| **2. Core Architecture & Control Plane** | Puts DB on hot path or skips rule propagation entirely. | Clean stateless gateway + Redis cluster + cached rules. | Explicit **Data Plane vs. Control Plane** split (async xDS/pub-sub snapshots, local JWKS, zero hot-path DB calls, graceful degradation if control plane dies). | `/ 5` |
| **3. Algorithms & Concurrency** | Picks one algorithm blindly; misses `GET`/`SET` race condition. | Compares 4 algorithms; uses Redis Lua for atomicity. | Justifies Token Bucket vs. Sliding Window Counter vs. Concurrency Limiter; handles clock skew (`redis.TIME`), TTL hygiene, and `RateLimit-*` / `Retry-After` headers. | `/ 5` |
| **4. Scale & Tradeoffs** | Ignores hot keys or assumes synchronous global Redis. | Addresses Redis sharding and regional deployment. | Solves **mega-tenant hot keys** (L1 token batching + local negative cache), explains **regional vs. global** quota sync tradeoffs, and compares Embedded vs. Dedicated RLS. | `/ 5` |
| **5. Failure Modes & Ops** | Says "just fail open" with no safety net or rollout plan. | Mentions fail-open, timeouts, and basic Prometheus metrics. | Designs **fail-open + local fallback**, dark-launch shadow mode, instant kill switches, priority **load shedding** (`503` vs `429`) with hysteresis, and retry-storm mitigation. | `/ 5` |
| **Total** | | | **Target: ≥ 20 / 25** | **`/ 25`** |

---

## How to Submit for Automated L5 Feedback

To have your work graded against this 25-point rubric before Week 02 drops (and automatically add any gaps to next week's Spaced-Repetition Weak-Spot flashcards):

1. **Option 1 (Fastest):** Post your design outline, capacity math, curveball answers, and self-score directly as a comment on the **Week 01 GitHub Issue** (`weekly-drop`).
2. **Option 2 (Git):** Commit your written solution to `weeks/week-01/submission.md` on `main`.
3. **Optional Steering Directives** (in your Issue comment):
   - Add `burn: heavy` to trigger Heavy Burn Mode next Sunday (adds a runnable Node.js/TypeScript lab + extra failure-mode diagram).
   - Add `next-topic: <topic>` if you want to override Week 02's scheduled topic (`Caching Patterns & Distributed Cache`).
