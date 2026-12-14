# Week 03 Assignment: Consistent Hashing & Dynamo-Style Key-Value Store

> **Target Level:** Senior SWE (L5 / E5) · **Recommended Time:** 60 minutes total (45 min Exercise A + 15 min Exercise B)

---

## Exercise A — Timed 45-Minute Senior SWE HLD Prompt

Set a strict **45-minute timer**. Whiteboard or write a structured design doc answering the prompt below without referencing `README.md`.

### Prompt
> Design a **Decentralized, Highly Available Key-Value Store** (inspired by Amazon Dynamo and Apache Cassandra) capable of serving as the primary tier-1 storage engine for an e-commerce platform's shopping carts and user sessions across **3 Availability Zones** in a single primary region.
>
> **Explicit Constraints:**
> - **Traffic:** `1,500,000` peak write QPS, `6,000,000` peak read QPS.
> - **Working Set:** `40 TB` raw data footprint across 10 billion keys (average value payload: `1 KB`).
> - **Latency:** `< 5 ms` p99 write latency, `< 3 ms` p99 read latency.
> - **Decentralization:** Zero single points of failure. No centralized coordination cluster (no ZooKeeper/etcd); node discovery and health must be completely peer-to-peer.
> - **Availability:** 99.999% write availability. Writes must never fail or be rejected even if 1 full AZ loses network connectivity.

### Interviewer Curveballs (Address All 3 in Your Last 10 Minutes)
1. **Curveball 1 — Cascading Hinted Handoff Storm:** AZ-3 suffers an optical fiber cut and is isolated for 2 hours. AZ-1 and AZ-2 accumulate 80 GB of hinted handoff logs on disk. When AZ-3 connectivity restores, the surviving nodes flush all buffered hints simultaneously to AZ-3. AZ-3 disk I/O hits 100%, background LSM-tree compactions queue up indefinitely, and user reads timing out spike by 40×. How do you redesign hint replay and compaction scheduling to protect the live traffic path?
2. **Curveball 2 — Vector Clock Sibling Explosion & Truncation:** A shared flash-sale item is rapidly updated by hundreds of stateless coordinator nodes across the cluster. The object's vector clock grows to over 200 actor tuples (`[(node_1, 4), (node_82, 1), ...]`), ballooning the metadata size larger than the actual payload! If you truncate the vector clock, how do you prune entries safely without causing false concurrent conflict forks?
3. **Curveball 3 — Split-Brain Network Partition & Merkle Tree Sync:** A split-brain network partition separates the cluster into two equal halves for 4 hours. Both halves continue accepting writes under sloppy quorums. When the partition heals, millions of keys have diverged. How do the replicas discover which specific token ranges differ without streaming terabytes of data over cross-rack links, and how do you resolve divergent cart states?

---

## Exercise B — "Spot the Bottleneck" Broken-Architecture Critique

An engineering team built a distributed key-value store intended to run like Dynamo. **Identify all 6 subtle production flaws** in their proposed architecture below, and specify the concrete Senior (L5) fix for each.

```text
[App Fleet (500 instances)]
   │ 1. Routing: Client hashes key: shard_id = MurmurHash3(key) % node_count.
   │    Routes directly to node[shard_id].
   │ 2. Replication: Masterless ring with N=3. Coordinator issues writes to
   │    Node[shard_id], Node[shard_id+1], Node[shard_id+2].
   │ 3. Consistency: Configured with W=1, R=2. Coordinator returns 200 OK
   │    as soon as 1 replica acknowledges the write.
   │ 4. Conflict Resolution: Uses server wall-clock NTP timestamp (Last-Write-Wins).
   │    If timestamps match, lexicographical tie-breaker on client ID.
   │ 5. Failure Handling: If a replica fails to ACK within 50ms, write is dropped
   │    without logging a hint. Node runs full disk rsinc whenever a node reboots.
   │ 6. Storage Engine: In-memory hashmap with periodic background snapshot
   │    dumping entire memory to a single JSON file every 60 seconds.
   ▼
[Cluster: 30 Physical Bare-Metal Servers]
```

<details>
<summary><strong>Click to reveal Answer Key (6 Production Flaws & L5 Fixes)</strong></summary>

1. **Modulo Hashing (`hash % node_count`) Causes Catastrophic 97% Data Movement on Resizing:**
   - *Flaw:* Using `MurmurHash3(key) % N` means adding a 31st server changes the destination shard for $N/(N+1) \approx 96.8\%$ of all existing keys! The entire cluster must re-shuffle almost all data, taking the database down.
   - *Fix:* Use **Consistent Hashing with Virtual Nodes** (e.g., 128–256 vnodes per physical node). Adding node 31 remaps only $1/31$ (~3.2%) of keys, distributed evenly across all existing physical nodes.
2. **Sub-Quorum Configuration ($W=1, R=2 \implies W + R \le N$) Allows Permanent Stale Reads:**
   - *Flaw:* With $N=3, W=1, R=2$, the write quorum ($W=1$) and read quorum ($R=2$) sum to $3 \ngtr 3$. The 2 nodes queried during a read can completely miss the 1 node that received the latest write, serving stale data indefinitely.
   - *Fix:* Enforce **Strict Quorum Overlap ($W + R > N$)** for read-your-writes guarantees (e.g., $W=2, R=2$ with $N=3$). For critical reads, offer `LOCAL_QUORUM`.
3. **Last-Write-Wins (LWW) via Unsynchronized NTP Wall-Clocks Silently Drops Data:**
   - *Flaw:* Physical server clocks experience drift, leap seconds, and NTP adjustments (typically $\pm 10\text{–}50\text{ ms}$). If Node A's clock is 20ms slow, an update written at 12:00:00.020 will be silently discarded in favor of a stale write from Node B whose clock is fast at 12:00:00.035!
   - *Fix:* Use **Vector Clocks / Version Vectors** to track true causal ordering, or implement TrueTime / Hybrid Logical Clocks (HLC) that combine physical time with monotonic logical counters.
4. **No Hinted Handoff + Full-Disk `rsync` on Reboot Kills Network & Causes Cascading Outages:**
   - *Flaw:* Dropping failed writes without hints means temporary network hiccups permanently desynchronize replicas. Running a full-disk `rsync` on reboot transfers tens of terabytes of duplicate data over the network, saturating NICs and starving live client traffic.
   - *Fix:* Implement **Hinted Handoff** (healthy coordinator buffers write locally for up to 3 hours with rate-limited replay) and **Merkle Tree Anti-Entropy** to stream *only* the specific divergent leaf blocks rather than whole disks.
5. **Consecutive Node Replicas Violate Fault Domain / Rack Isolation:**
   - *Flaw:* Assigning replicas to `shard_id`, `shard_id+1`, `shard_id+2` on the physical ring places replicas on physically adjacent servers in the same rack or AZ. A single top-of-rack switch failure or power disruption knocks out all 3 copies simultaneously.
   - *Fix:* Implement **Rack / AZ-Aware Preference Lists** where the ring traversal skips physical nodes located in the same failure domain, ensuring the $N=3$ copies span 3 distinct AZs.
6. **In-Memory JSON Dumps Cause Up to 60s Data Loss & Stop-The-World Latency Spikes:**
   - *Flaw:* Writing directly to an in-memory map without a Write-Ahead Log (WAL) loses all writes since the last dump if a node crashes (violating durability). Serializing 40 GB of RAM to JSON every 60 seconds burns CPU, triggers severe garbage collection pauses, and exhausts disk write bandwidth.
   - *Fix:* Replace with an **LSM-Tree storage engine** (RocksDB, Cassandra SSTables): append writes immediately to a sequential disk **WAL** (durability) and an in-memory **Memtable** (SkipList), flushing immutable **SSTables** to disk asynchronously with Bloom filters and tiered background compaction.

</details>

---

## Senior SWE (L5) Self-Grading Rubric (25 Points)

Score your whiteboard/notes from **1 to 5** across each dimension. Target **≥ 20 / 25** for a strong Senior hire recommendation.

| Dimension | 1–2 (L4 / Needs Work) | 3–4 (Solid Senior) | 5 (Strong L5 / Staff Signal) | Score |
| :--- | :--- | :--- | :--- | :---: |
| **1. Requirements & Capacity Math** | Calculates basic disk storage; misses LSM compaction headroom, IOPS per node, or network bandwidth. | Accurately sizes cluster storage and QPS; calculates nodes needed and per-node IOPS. | Accounts for **LSM compaction overhead (60% max disk utilization)**, reads/writes amplification, cross-AZ coordinator bandwidth, and sizes nodes for AZ-level failure tolerance. | `/ 5` |
| **2. Consistent Hashing & Ring Topology** | Suggests basic modulo hashing or standard hash ring without virtual nodes. | Uses consistent hashing with virtual nodes; explains clockwise key routing. | Quantifies load distribution via **virtual nodes ($V \ge 128$)**, analyzes the coefficient of variation, handles heterogeneous hardware weighting, and enforces **AZ-aware replica placement**. | `/ 5` |
| **3. Quorum Mechanics & Causality** | States $W+R>N$ is "strongly consistent"; unaware of partial write failures or clock drift. | Configures $W=2, R=2, N=3$; explains the overlap principle and why Last-Write-Wins requires caution. | Articulates why **$W+R>N$ does NOT guarantee linearizability in leaderless systems** (phantom writes, sloppy quorums); contrasts **Vector Clocks vs Hybrid Logical Clocks** and designs sibling reconciliation. | `/ 5` |
| **4. Self-Healing & Decentralized Ops** | Proposes centralized master (ZooKeeper) for node health; uses full-cluster scans for drift repair. | Uses Gossip protocol (SWIM/Scuttlebutt) for failure detection; explains Hinted Handoff and Read Repair. | Details **Merkle Tree Anti-Entropy** (hierarchical key-range hashing), bounded hinted handoff storage, gossip convergence guarantees, and graceful node decommissioning (`nodetool drain`). | `/ 5` |
| **5. Curveball Resilience & Failure Modes** | Overwhelmed by hinted handoff storms; allows vector clocks to grow unbounded; full-sync over partitions. | Proposes throttling for hints; basic vector clock pruning; acknowledges split-brain healing challenges. | Solves Curveball 1 with **token-bucket hint replay rate limiting + compaction bandwidth caps**; solves Curveball 2 with **timestamp-based vector clock pruning**; solves Curveball 3 with **Merkle tree range exchange & deterministic CRDT/semantic merge**. | `/ 5` |
| **Total** | | | **Target: ≥ 20 / 25** | **`/ 25`** |

---

## How to Submit for Automated L5 Feedback

1. **Option 1 (Fastest):** Post your design outline, capacity math, curveball answers, and self-score as a comment on the **Week 03 GitHub Issue** (`weekly-drop`).
2. **Option 2 (Git):** Commit your written solution to `weeks/week-03/submission.md` on `main`.
3. **Optional Steering Directives** (in your Issue comment):
   - Add `burn: heavy` to trigger Heavy Burn Mode next Sunday.
   - Add `next-topic: <topic>` to override Week 04's scheduled topic (`SQL Sharding & Unique ID Generation + Global URL Shortener`).
