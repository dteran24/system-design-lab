# Week 05 Assignment: Idempotency & Transactional Outbox + Stripe-Style Payment Ledger

> **Target Level:** Senior SWE (L5 / E5) · **Recommended Time:** 60 minutes total (45 min Exercise A + 15 min Exercise B)

---

## Exercise A — Timed 45-Minute Senior SWE HLD Prompt

Set a strict **45-minute timer**. Whiteboard or write a structured design document answering the prompt below without referencing `README.md`.

### Prompt
> Design a **Global Payment Orchestration & Double-Entry Ledger System** (similar to Stripe Core Payments or Uber Gulfstream) capable of processing credit card payments, enforcing strict idempotency across unreliable network boundaries, recording financial movements into an append-only double-entry ledger, and reconciling daily bank settlements.
>
> **Explicit Constraints:**
> - **Payment Traffic:** `2,500` payment requests per second average (`10,000` peak writes/sec during flash-sale events).
> - **Latency SLO:** `< 500 ms` p99 payment authorization latency (dominated by external payment processing partners); `< 25 ms` p99 internal ledger entry persistence.
> - **Financial Integrity:** Exactly $0.00$ tolerance for double-charging, lost payments, or unbalanced ledger entries.
> - **Multi-Party Settlement:** Support marketplace transactions where a single payment splits funds between a merchant payout, platform commission fee, and card processing fee.
> - **Multi-PSP Routing:** Dynamically route transactions across multiple payment processors (e.g., Visa, Mastercard, Adyen, Chase) with automated retry, intelligent routing, and fallback.
> - **Asynchronous Reconciliation:** Ingest daily bank settlement files (SFTP / CAMT.053) to reconcile internal records against banking clearing houses with automated discrepancy escalation.

---

### Interviewer Curveballs (Address All 3 in Your Last 10 Minutes)

1. **Curveball 1 — Concurrent Duplicate Requests & PSP Timeout Lease Deadlock:**
   Two identical charge requests with the exact same `Idempotency-Key: pay_abc123` arrive at two separate API gateway nodes within 4 milliseconds. Node A acquires a database lease and issues an authorization call to Adyen. Node B hits the database and detects an active lease. Concurrently, Node A's container is terminated by an AWS Spot instance eviction while waiting for Adyen's HTTP response.
   - How does your idempotency layer prevent Node B from double-charging while Node A is in-flight?
   - When Node A crashes without releasing the lease or writing the response, what happens when the client retries 15 seconds later? How do you ensure the system does not re-issue a second charge to Adyen if the first charge actually succeeded at the bank?
2. **Curveball 2 — Outbox Table Bloat & WAL Disk Saturation Under Flash-Sale Load:**
   During a 6-hour Black Friday flash sale, your system processes 10,000 writes/sec, writing 216 million rows into the PostgreSQL `outbox_events` table. Concurrently, the Debezium Kafka Connect cluster suffers a network partition and falls behind by 45 minutes.
   - The PostgreSQL primary's Write-Ahead Log (WAL) replication slot begins retaining WAL segments on disk, consuming 90% of local disk space.
   - Once Debezium reconnects, querying and deleting billions of processed outbox rows threatens to trigger catastrophic PostgreSQL table bloat, autovacuum freezes, and I/O degradation.
   - How do you architect outbox storage, partitioning, and pruning to prevent disk exhaustion and vacuum degradation?
3. **Curveball 3 — Multi-Currency Rounding Drift in Double-Entry Split:**
   A European customer purchases a product priced at €100.00 EUR from a Japanese merchant whose account settles in JPY (¥). Your platform takes a 10% fee in USD ($), and the credit card network charges a 2.5% fee in EUR. When converting currencies across 4 ledger lines, fractional currency conversions result in a 1-cent / 1-yen discrepancy where total debits do not equal total credits:
   $$\sum \text{Debits} - \sum \text{Credits} = +0.01$$
   - How does your double-entry ledger schema enforce strict mathematical balance across multi-currency splits?
   - Where does fractional rounding drift get booked to preserve the fundamental accounting equation ($\text{Assets} = \text{Liabilities} + \text{Equity}$)?

---

## Exercise B — "Spot the Bottleneck" Broken-Architecture Critique

An engineering team designed a payment processing and wallet service intended to serve 5,000 transactions per second. **Identify all 6 subtle production flaws** in their proposed architecture below, and specify the concrete Senior (L5) fix for each.

```text
[Incoming Mobile & Web Clients]
   │
   ▼
[API Gateway (Kong / NGINX)]
   │ 1. Idempotency Check: Reads Redis Cache:
   │    GET idempotency:key_123
   │    If key found, returns cached JSON response immediately.
   │
   ▼
[Payment Application Servers (Spring Boot)]
   │ 2. Dual-Write Transaction Logic:
   │    @Transactional
   │    public void processPayment(PaymentRequest req) {
   │        // Step A: Deduct customer balance
   │        Account sender = accountRepo.findById(req.senderId);
   │        sender.setBalance(sender.getBalance() - req.amount); // balance stored as DOUBLE
   │        accountRepo.save(sender);
   │
   │        // Step B: Credit merchant balance
   │        Account merchant = accountRepo.findById(req.merchantId);
   │        merchant.setBalance(merchant.getBalance() + req.amount);
   │        accountRepo.save(merchant);
   │
   │        // Step C: Publish Kafka event directly
   │        kafkaTemplate.send("payment-settled", new PaymentEvent(req));
   │    }
   │
   ▼
[Database Tier: AWS Aurora MySQL (1 Primary, 3 Read Replicas)]
   │ 3. Idempotency Key Storage:
   │    Keys are stored in a dedicated table `api_keys_idempotency` on Read Replicas
   │    to offload query traffic from the Primary DB.
   │
   ▼
[External Payment Gateway (Stripe / Adyen)]
   │ 4. Outgoing Call:
   │    RestTemplate calls Stripe POST /v1/charges with a 5-second socket timeout.
   │    If SocketTimeoutException occurs, service marks transaction as FAILED in DB
   │    and returns HTTP 500 to user.
```

<details>
<summary><strong>Answer Key — Spot the Bottleneck (Click to expand after reviewing)</strong></summary>

### Flaw 1: Caching Idempotency Keys in Transient Redis Without Payload Fingerprint Validation
- **The Flaw:** Storing idempotency keys solely in volatile Redis risks silent key eviction during memory pressure or Redis failover, leading to duplicate payment executions. Furthermore, the gateway does not validate a cryptographic hash (SHA-256) of the request payload. If a client mistakenly reuses `Idempotency-Key: 123` with altered amounts or recipient IDs, the system will return the old response without detecting the key collision.
- **Senior Fix:** Persist idempotency records in a durable relational database (or Redis with strict persistence + primary transactional commit). Store a `payload_hash` and enforce that identical keys with differing payloads trigger `400 Bad Request`.

### Flaw 2: Mutating Balance Columns (`sender.setBalance(...)`) Leading to Race Conditions & Lost Audits
- **The Flaw:** Directly mutating balances with `setBalance(balance - amount)` violates ACID concurrency unless protected by strict row-level pessimistic locks (`SELECT ... FOR UPDATE`). Under concurrent transactions, two threads reading a balance of \$100 simultaneously will overwrite each other, causing the **lost update anomaly**. Moreover, in-place mutation destroys the historical audit trail required by financial regulators.
- **Senior Fix:** Implement an **immutable double-entry ledger** using append-only `journal_entries` and `ledger_lines`. Account balance is derived as the sum of immutable ledger lines (`SUM(amount_signed)`), never updated in-place.

### Flaw 3: Floating-Point Storage (`DOUBLE`) for Financial Currency
- **The Flaw:** Using `DOUBLE` or `FLOAT` introduces IEEE 754 floating-point rounding errors (e.g., `0.1 + 0.2 = 0.30000000000000004`). In financial ledgers, accumulating rounding errors results in ledger imbalance, legal non-compliance, and real financial losses.
- **Senior Fix:** Store all currency amounts as 64-bit signed integers in the smallest currency unit (e.g., `BIGINT` representing cents for USD, or satoshis for BTC), or use exact fixed-point decimals (`DECIMAL(18, 4)`).

### Flaw 4: Dual-Write Anti-Pattern Inside `@Transactional`
- **The Flaw:** Step C sends a message to Kafka directly inside the database transaction. If Kafka is unreachable or times out, the local database transaction rolls back, but an in-flight network packet might already have been committed by the broker. Conversely, if the database crashes during `COMMIT` after Kafka accepted the message, Kafka emits an event for a payment that never committed.
- **Senior Fix:** Use the **Transactional Outbox Pattern**. Write the outgoing event into an `outbox_events` table inside the exact same database transaction as the business state. Use a Change Data Capture (CDC) tailer like Debezium or a dedicated outbox poller to stream events reliably into Kafka with at-least-once guarantees.

### Flaw 5: Reading Idempotency Records from Read Replicas
- **The Flaw:** Querying read replicas for idempotency status exposes the system to **replication lag**. If a client retries after 200ms due to a dropped packet, the replica may not have received the `INSERT` from the primary. The replica reports that the key does not exist, causing the server to process the payment a second time!
- **Senior Fix:** All idempotency checks, lease acquisitions, and status writes **must execute directly on the Primary database** (or use strong consistency reads).

### Flaw 6: Marking Transactions as FAILED on HTTP Timeout
- **The Flaw:** When an external HTTP call to Stripe/Adyen times out, the network socket was severed, but the third party may have already authorized the charge. Marking the transaction `FAILED` creates a **ghost charge**: the customer is billed, but the merchant never fulfills the purchase.
- **Senior Fix:** Transition the transaction to `PENDING_RECOVERY`. Trigger an asynchronous background worker or orchestrator to query Stripe's idempotent inquiry API (`GET /v1/charges?idempotency_key=...`) to determine true upstream state before resolving as succeeded or compensating.
</details>

---

## Senior SWE (L5) Self-Grading Rubric (25 Points)

Use this rubric to objectively evaluate your Exercise A whiteboard or design document.

| Dimension | Points | Criteria for Full Score |
| :--- | :---: | :--- |
| **1. Requirements & Back-of-the-Envelope Math** | / 5 | Calculates 10,000 peak writes/sec $\times$ 4 ledger lines = 40,000 ledger lines/sec. Quantifies daily storage (~200 GB/day) and sizes 3-year archive (~219 TB). Distinguishes P99 user-facing latency ($\le 500\text{ ms}$) from internal ledger persistence ($\le 25\text{ ms}$). |
| **2. Core Architecture & Payment Orchestration** | / 5 | Clearly articulates end-to-end data flow: Gateway $\rightarrow$ Orchestration $\rightarrow$ Primary DB $\rightarrow$ PSP Gateway $\rightarrow$ Double-Entry Ledger. Rejects 2PC across banks in favor of an Orchestrated Saga with compensating transactions. |
| **3. Idempotency Mechanics & Transactional Outbox** | / 5 | Fully diagrams idempotency state machine (`STARTED`, `PROCESSING`, `SUCCEEDED`, `FAILED`) with row-level leasing. Details SHA-256 payload fingerprinting to catch key tampering. Uses Transactional Outbox with CDC (Debezium WAL log tailing) to prevent dual-write anomalies. |
| **4. Double-Entry Ledger & Financial Invariants** | / 5 | Employs immutable append-only `journal_entries` and `ledger_lines` (no in-place mutations). Enforces zero-sum invariant ($\sum \text{Debits} = \sum \text{Credits}$). Solves high-volume account balance calculation via materialized snapshots + delta summing. Uses integer cents / `BIGINT`. |
| **5. Failure Modes, Curveballs & Reconciliation** | / 5 | Conclusively addresses all 3 curveballs: (1) Spot eviction lease expiration & PSP status inquiry; (2) Outbox table partitioning, WAL pruning & CDC backpressure; (3) Multi-currency rounding drift booked to dedicated Rounding Loss/Gain equity account. Outlines daily bank batch reconciliation. |

**Score Benchmarks:**
- **22–25 Points:** Strong L5 / E5 (Senior SWE) hire recommendation. Production-grade resilience, zero financial blind spots.
- **18–21 Points:** Solid L5 performance; minor omissions in operational reconciliation or CDC storage pruning.
- **14–17 Points:** Mid-level (L4) performance; fell into dual-write or balance mutation traps.
- **< 14 Points:** Critical conceptual gaps in distributed transactions and idempotency.

---

### How to Submit & Get Feedback
1. Post your Exercise A design outline, capacity math, and curveball solutions as a comment on this week's **GitHub Issue**.
2. Or commit your work to `weeks/week-05/submission.md` and push to `main`.
3. Next Sunday's automated study drop will grade your submission against this 25-point rubric and record targeted spaced-repetition cards for any identified gaps!
