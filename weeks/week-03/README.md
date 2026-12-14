# Week 03: Consistent Hashing & Quorum Replication + Dynamo-Style Key-Value Store

> **Interactive Companion App:** [Launch Week 03 Slides, Simulator & Quiz](https://dteran24.github.io/system-design-lab/weeks/week-03/) · **Hands-On Practice:** [Week 03 L5 Assignment & Rubric](./assignment.md)

---

## 1. Executive Mental Model & Why This Matters at Senior Scale

At mid-level (L4), engineers describe replication as *"primary with read replicas"* and partitioning as *"hash the key modulo N"*. At **Senior SWE (L5 / E5)** scale, centralized coordination becomes the ultimate bottleneck. When scaling a distributed storage system to millions of writes per second across hundreds of commodity nodes with zero planned downtime, two fundamental distributed systems truths emerge:

1. **Failure Is Not an Exception; It Is Steady State:** In a 500-node cluster with 99.9% individual node uptime, at least one node is down or partitioned over 40% of the time. Systems that stop the world to elect a single Raft/Paxos leader for the whole cluster freeze up under cross-rack partitions or network blips. Amazon's Dynamo architecture pioneered the **Leaderless (Decentralized) Peer-to-Peer** paradigm where every node is equal, there is no master, and write availability is strictly prioritized over immediate consistency (AP under CAP / PACELC).
2. **Consistent Hashing Binds Partitioning & Topology:** Naive modulo hashing (`hash(key) % N`) causes `(N - 1) / N` (~90–99%) of all keys to rehash whenever a node is added or removed, causing massive data movement and cluster collapse. Consistent hashing maps both keys and node tokens to a continuous $2^{32}-1$ (or $2^{64}-1$) circular ring so that node membership changes only move $1/N$ fraction of keys between adjacent nodes.
3. **Quorums (\(W + R > N\)) Are Overlapping Sets, NOT Magic Linearizability:** Interview candidates frequently claim that configuring $W + R > N$ guarantees strong consistency. An L5/Staff engineer knows this is false in leaderless systems: concurrent writes, sloppy quorums with hinted handoff, and phantom reads under partial write failures all yield stale or divergent values unless paired with version vectors, read repair, and active anti-entropy.

---

## 2. Part 1 — Core Building Block Deep Dive: Consistent Hashing & Quorum Replication

![Consistent Hashing with Virtual Nodes & Quorum Replication](./assets/consistent-hashing-quorum.jpg)

### Consistent Hashing Mechanics & The Virtual Node Advantage

In standard consistent hashing, each physical node is assigned a single point on the ring. However, random distribution of a small number of physical nodes (e.g., 10 nodes) leads to **severe non-uniformity**:
- As proved by Cloudflare's analysis (*"Saving another 100TB of RAM with math"*), the coefficient of variation without virtual nodes is $CV = \sqrt{(N - 1) / (N + 1)}$. For $N = 100$, $CV \approx 99\%$, meaning some nodes handle **2× their expected traffic** while others sit idle!
- **Virtual Nodes (Vnodes / Tokens):** By assigning each physical server $V$ tokens (typically $V = 128 \text{ to } 256$ virtual nodes) uniformly across the ring:
  1. The load distribution variance drops dramatically ($\sigma \approx 1/\sqrt{V}$).
  2. Adding or decommissioning a node transfers small, equal slices of data across *all* existing physical nodes in parallel, rather than overloading a single direct successor neighbor.
  3. Heterogeneous hardware can be weighted naturally: a high-capacity machine with 128 GB RAM receives 256 vnodes, while a 64 GB machine receives 128 vnodes.

```mermaid
flowchart TD
    subgraph HashRing["Consistent Hash Ring (0 to 2^32 - 1)"]
        direction TB
        VN_A1["Node A - vnode 1 (0x12)"] --> VN_B1["Node B - vnode 1 (0x3F)"]
        VN_B1 --> VN_C1["Node C - vnode 1 (0x7A)"]
        VN_C1 --> VN_A2["Node A - vnode 2 (0x9E)"]
        VN_A2 --> VN_B2["Node B - vnode 2 (0xC4)"]
        VN_B2 --> VN_C2["Node C - vnode 2 (0xFA)"]
        VN_C2 --> VN_A1
    end

    Key["Incoming Key: 'user_session:9481'<br/>hash = 0x55"] -.->|Clockwise Traversal| VN_C1
    VN_C1 -->|Primary Owner| NodeC["Physical Server C"]
    VN_C1 -.->|Replica 1 (+1 hop)| NodeA["Physical Server A"]
    VN_C1 -.->|Replica 2 (+2 hops)| NodeB["Physical Server B"]
```

### Partitioning & Replication Comparison Matrix

| Mechanism | Ring / Partition Scheme | Membership Discovery | Conflict Resolution | Best Production Fit |
| :--- | :--- | :--- | :--- | :--- |
| **Dynamo / Cassandra (Token Ring)** | Consistent hash ring with 128–256 vnodes per node | Gossip Protocol (Scuttlebutt / SWIM) peer-to-peer | Vector Clocks or Last-Write-Wins (LWW) via client timestamp | **Massive write throughput & continuous availability** (Amazon Shopping Cart, Discord Messages) |
| **ScyllaDB / Modern Cassandra** | Shard-per-core architecture + Token Ring | Gossip Protocol + Seeder nodes | LWW (microsecond timestamps) + Row-level lockless compaction | **Extreme low-latency NoSQL** (Discord, game state, fraud signals) |
| **Ceph (CRUSH Algorithm)** | Deterministic pseudo-random placement map (no ring state stored) | Mon cluster (Paxos consensus) | Primary-OSD ordered replication | **Petabyte-scale object/block storage** without centralized lookup tables |
| **Google Maglev / Ketama** | Consistent hashing lookup table with prime-sized arrays | Centralized control plane / BGP ECMP | Stateless routing (no data persistence) | **L4/L7 Load balancers & distributed edge caches** (Cloudflare Pingora, Envoy) |

---

### Quorum Replication Math: The Real Tradeoffs

A quorum system is parameterized by $(N, W, R)$:
- $N$: Replication factor (number of distinct physical nodes that must store copies of each key range).
- $W$: Write quorum (number of replicas that must acknowledge a write before returning success to the client).
- $R$: Read quorum (number of replicas queried during a read operation).

$$\text{Strong Quorum Overlap Condition: } W + R > N$$

If $W + R > N$, the pigeonhole principle dictates that the set of nodes acknowledging the write and the set of nodes responding to the read must overlap by at least one node:

$$\text{Overlap Nodes} \ge (W + R) - N$$

Common configurations:
- **High Read Throughput ($N=3, W=3, R=1$):** Reads are lightning fast (single local replica hop), but any single node downtime blocks all writes.
- **Always-Writable ($N=3, W=1, R=3$):** Writes succeed as long as 1 node survives, but reads are expensive and slow (must wait for 3 nodes).
- **Balanced Production Default ($N=3, W=2, R=2$):** Tolerates 1 node failure for both reads and writes ($3 - 2 = 1$). Used by Cassandra, Dynamo, and Riak.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client / Coordinator
    participant R1 as Replica 1 (Node A)
    participant R2 as Replica 2 (Node B)
    participant R3 as Replica 3 (Node C, Slow)

    Note over C,R3: Write Operation (N=3, W=2)
    C->>R1: PUT(k, v2, vclock)
    C->>R2: PUT(k, v2, vclock)
    C->>R3: PUT(k, v2, vclock)
    R1-->>C: ACK (Write recorded)
    R2-->>C: ACK (Write recorded)
    Note over C: W=2 achieved! Return 200 OK to Client
    R3-->>C: ACK (Arrives late / dropped)

    Note over C,R3: Read Operation (N=3, R=2)
    C->>R1: GET(k)
    C->>R3: GET(k)
    R1-->>C: {v2, clock: [A:1, B:1]}
    R3-->>C: {v1, clock: [A:1]} (Stale!)
    Note over C: Coordinator detects R3 has stale v1 via vector clock
    C-->>Client: Return v2 (Freshest)
    C-)R3: Asynchronous Read Repair PUT(k, v2)
```

### Production Failure Modes & Edge Cases

1. **The Phantom Overlap Trap (Concurrent Partial Writes):** If Client 1 writes $v_1$ to Replicas $(A, B)$ and Client 2 writes $v_2$ to Replicas $(B, C)$ concurrently:
   - Replica $B$ might accept $v_2$ and overwrite $v_1$, while $A$ has $v_1$ and $C$ has $v_2$.
   - A subsequent read of $(A, C)$ with $R=2$ sees $A=v_1$ and $C=v_2$ with no common overlap!
   - *Mitigation:* Replicas must preserve causality using **Vector Clocks / Version Vectors** or monotonic coordinator timestamps.
2. **Sloppy Quorums Masking Permanent Network Partitions:** When primary replicas for key $K$ are unreachable due to a network partition, a sloppy quorum allows non-preference list nodes to accept writes with a **Hinted Handoff**.
   - If the network partition lasts for days, hints accumulate on disk, exhaust coordinator storage, and reads from the original preference list will return stale data indefinitely until the partition heals and hints replay.
   - *Mitigation:* Cap hinted handoff storage window (e.g., 3 hours); fall back to **Merkle Tree Anti-Entropy** for long-term synchronization.
3. **Compaction Storms during Hint Replay:** When a downed node reboots, tens of thousands of buffered hints are flushed to it simultaneously.
   - This causes an explosive write spike, triggers aggressive background LSM-tree / SSTable compactions, starves read IOPS, and pushes p99 latency through the roof.
   - *Mitigation:* Rate-limit hint delivery tokens and throttle compaction I/O bandwidth (`max_compaction_bytes_per_sec`).

---

## 3. Part 2 — Paired HLD Case Study: Dynamo-Style Key-Value Store

### Requirements

#### Functional Requirements
- High-performance key-value operations:
  - `GET(key) -> (value, context)`
  - `PUT(key, value, context) -> status`
  - `DELETE(key) -> status` (tombstone with TTL)
- Configurable consistency per request: `ONE`, `QUORUM` ($W+R > N$), or `ALL`.
- Automatic partitioning, continuous self-healing, and decentralized node membership without centralized masters (ZooKeeper/etcd-free).

#### Non-Functional Requirements
- **Scale:** `2,000,000` peak write QPS, `8,000,000` peak read QPS.
- **Storage:** `50 TB` raw data footprint across all keys (average payload: `1 KB`).
- **Latency:** `< 5 ms` p99 write latency, `< 3 ms` p99 read latency.
- **Availability:** `99.999%` uptime ("Always Writable"). Tolerates losing an entire Availability Zone (AZ) without read or write downtime.

---

### Back-of-the-Envelope Capacity Math

#### 1. Storage & Replication Sizing
- Raw data: $50\text{ TB}$.
- Replication factor $N = 3 \implies 50\text{ TB} \times 3 = 150\text{ TB}$ replicated data.
- Metadata overhead (keys, bloom filters, vector clocks, tombstones, index blocks) $\approx 20\% \implies 150\text{ TB} \times 1.20 = 180\text{ TB}$.
- Max target disk utilization for healthy LSM compactions is $60\%$ (compaction requires $2\times$ disk space during large sstable merges):
  $$\text{Total Disk Capacity} = \frac{180\text{ TB}}{0.60} = 300\text{ TB}$$
- Using enterprise NVMe storage nodes with $4\text{ TB}$ usable disk each:
  $$\text{Storage Nodes Needed} = \frac{300\text{ TB}}{4\text{ TB}} = 75\text{ nodes}$$

#### 2. Throughput & Network IOPS
- Peak writes: $2\text{M writes/sec} \times W(2) = 4\text{M write ops/sec}$ across cluster.
- Peak reads: $8\text{M reads/sec} \times R(2) = 16\text{M read ops/sec}$ across cluster.
- Total IOPS across cluster $= 20\text{M ops/sec}$.
- Throughput per node (for 100 nodes provisioned for AZ balance):
  $$\text{QPS per node} = \frac{20\text{M ops/sec}}{100\text{ nodes}} = 200,000\text{ ops/sec}$$
  - Handled via local LSM-Tree (RAM Memtable + concurrent SSTable disk reads filtered by Bloom Filters).
- Network Bandwidth:
  $$\text{Bandwidth} = 10\text{M user QPS} \times 1\text{ KB} \times 2\text{ (coordinator + replica hops)} = 20\text{ GB/s} = 160\text{ Gbps}$$
  $$\text{Per Node Bandwidth} = \frac{160\text{ Gbps}}{100\text{ nodes}} = 1.6\text{ Gbps/node} \quad (\ll 25\text{ Gbps NICs})$$

#### 3. Cluster Topology & AZ Distribution
- Provision **90 to 120 physical nodes** evenly split across 3 Availability Zones (AZ-1: 30, AZ-2: 30, AZ-3: 30).
- Preference list selection rule: Ensure the $N=3$ replicas for every key span **3 distinct physical AZs**.

---

### High-Level Architecture

![Dynamo-Style Key-Value Store Architecture](./assets/dynamo-kv-store-hld.jpg)

```mermaid
flowchart TB
    subgraph Clients["Client Tier"]
        C1["App Server (Smart Client)"]
        C2["App Server (Stateless Client)"]
    end

    subgraph Cluster["Distributed Dynamo P2P Ring (Token Range: 0 to 2^64 - 1)"]
        direction TB
        subgraph AZ1["Availability Zone 1"]
            N1["Storage Node 1<br/>(vnodes 0x01, 0x33)"]
            N2["Storage Node 2<br/>(vnodes 0x14, 0x8A)"]
        end
        subgraph AZ2["Availability Zone 2"]
            N3["Storage Node 3<br/>(vnodes 0x22, 0x9B)"]
            N4["Storage Node 4<br/>(vnodes 0x50, 0xCF)"]
        end
        subgraph AZ3["Availability Zone 3"]
            N5["Storage Node 5<br/>(vnodes 0x7E, 0xE1)"]
            N6["Storage Node 6<br/>(vnodes 0x8C, 0xFF)"]
        end

        N1 <-->|Gossip Protocol / SWIM| N2
        N2 <-->|Gossip Protocol| N3
        N3 <-->|Gossip Protocol| N4
        N4 <-->|Gossip Protocol| N5
        N5 <-->|Gossip Protocol| N6
        N6 <-->|Gossip Protocol| N1
    end

    C1 -->|Direct Hop to Preference List| N1
    C2 -->|Random Hop to Coordinator| N3
    N3 -->|Replicate W=2| N1
    N3 -->|Replicate W=2| N5

    subgraph InternalNode["Storage Node Internals (Node 1)"]
        WAL["Write-Ahead Log (Append-only)"]
        MemTable["Concurrent SkipList MemTable"]
        Bloom["Bloom Filters"]
        SSTable["Immutable SSTables (Disk)"]
        HH["Hinted Handoff Buffer"]
        Merkle["Merkle Tree Generator"]
    end

    N1 -.-> InternalNode
```

---

### API & Wire Protocol Primitives

```text
// Read operation with vector clock context
GET(key, consistency_level)
  -> {
       value: bytes,
       context: {
         vector_clock: { "node_id": counter, ... },
         read_timestamp: uint64
       },
       status: SUCCESS | KEY_NOT_FOUND | TIMEOUT
     }

// Write operation requiring causality context
PUT(key, value, context, consistency_level)
  -> {
       context: { vector_clock: updated_clock },
       status: STORED | CONFLICT_DETECTED | QUORUM_FAILED
     }

// Internal peer gossip message
GOSSIP_DIGEST_SYN(sender_id, generation_id, map<node_id, heartbeat_version>)
  -> GOSSIP_DIGEST_ACK(deltas_needed)
  -> GOSSIP_DIGEST_ACK2(updated_states)
```

---

### Senior (L5) Tradeoff Deep Dives

#### Deep Dive 1: Quorum Math & The Strict vs. Sloppy Quorum Trap
- **The Interviewer's Trap:** *"If $W=2, R=2, N=3$, do we have strong consistency (linearizability)?"*
- **The Senior (L5) Answer:** **No.** While the pigeonhole principle guarantees an overlap node exists, three real-world phenomena break linearizability:
  1. **Partial Write Drop:** Coordinator writes to Replica 1 (succeeds) and Replica 2 (times out). The client receives a `500 TIMEOUT / QUORUM_FAILED`. However, the value **remains written** on Replica 1! A later read querying Replica 1 and Replica 3 may read the "failed" write (dirty phantom read).
  2. **Sloppy Quorum & Hinted Handoff:** Under network partition, if 2 out of 3 preference nodes are isolated, Dynamo routes writes to healthy neighbor nodes outside the preference list (*Sloppy Quorum*). A client reading with $R=2$ from the official preference list will read **stale data** because the newest writes sit on temporary hinted handoff nodes!
  3. **Concurrent Unordered Writes:** Two writers race without a global coordinator. Node 1 accepts $W_1$ then $W_2$; Node 2 accepts $W_2$ then $W_1$. Without vector clocks or consensus, reads see conflicting values.
- **Production Decision Rule:** If absolute linearizability is required (financial balance deductions, unique email registration), do not use leaderless Dynamo quorums; use Raft/Paxos leader-based systems (Spanner, CockroachDB). Dynamo is built for **always-on shopping carts, message feeds, and time-series ingestion**.

#### Deep Dive 2: Conflict Resolution at Scale: Vector Clocks vs. LWW
- **Vector Clocks (Causal Consistency):**
  - Every update carries a vector clock $V = [(\text{node}_1, c_1), (\text{node}_2, c_2), \dots]$.
  - If clock $V_A \le V_B$ for all nodes, $V_B$ causally dominates $V_A$ (automatic overwrite).
  - If neither dominates (concurrent branching), Dynamo stores **both siblings** and returns them to the client application on `GET` for semantic reconciliation (e.g., set union of shopping cart items).
  - *Failure Mode:* A high-frequency key updated by hundreds of ephemeral coordinators causes vector clocks to explode in size. Dynamo truncates vector clocks with a threshold (e.g., 10 entries) using timestamp decay, which converts causal ordering back into rare concurrent conflicts.
- **Last-Write-Wins (LWW / Cassandra approach):**
  - Every write attaches client wall-clock time $\text{epoch\_micros}$. The highest timestamp wins; conflicts are silently dropped.
  - *Risk:* NTP clock drift of just 50 milliseconds causes valid writes to be silently deleted by a server with a clock running ahead.
  - *L5 Takeaway:* Use Vector Clocks for shopping carts and collaborative edits where data loss is unacceptable; use LWW for immutable append-only logs or time-series telemetry where clock skew error is bounded and developer simplicity is favored.

#### Deep Dive 3: Self-Healing & Drift: Read Repair vs. Merkle Tree Anti-Entropy
- **Read Repair (Reactive):** When a coordinator executes $R=2$ and detects that Replica 1 returned $v_2$ while Replica 2 returned stale $v_1$, it asynchronously sends $v_2$ to Replica 2.
  - *Limitation:* Cold keys that are never read will **never** be repaired! If a replica was down for 2 weeks and comes back up, unread keys remain indefinitely desynchronized.
- **Merkle Tree Anti-Entropy (Proactive Background Sync):**
  - Each replica maintains a hierarchical hash tree (Merkle Tree) for each token range it owns.
  - Leaves represent hashes of individual key-value pairs; parent nodes represent the cryptographic hash of their children.
  - Two replicas exchange and compare only the **root hashes** of their Merkle trees:
    - If roots match: the entire token range is 100% identical (cost: 1 network roundtrip, 32 bytes).
    - If roots differ: they traverse down the tree branches to pinpoint the exact keys that differ, transferring only the divergent key data.
  - *Production Tradeoff:* Recomputing Merkle trees requires scanning all SSTables on disk, which consumes heavy CPU and disk I/O. Modern engines (ScyllaDB/Cassandra) generate Merkle trees during off-peak maintenance hours or incrementally during SSTable flush.

---

### Operational Rollout, Resizing & Observability

1. **Adding Nodes to the Ring:**
   - When a new physical node joins, it generates $V$ tokens. It advertises its new token assignments via the Gossip protocol.
   - The joining node streams corresponding key ranges from existing successor nodes. Only after streaming completes does it begin participating in read/write quorums.
2. **Decommissioning a Node:**
   - Issue graceful drain command (`nodetool decommission`). The node streams all its locally held primary token ranges to new successors, confirms replication factor $N=3$ is maintained, and cleanly leaves the ring.
3. **Golden Signals & Production Alerts:**
   - `write_quorum_latency_ms{p99}` & `read_quorum_latency_ms{p99}` — early detection of slow replica stragglers.
   - `hinted_handoff_queue_depth` — alerts on network partitions or downed nodes before disk fills.
   - `read_repair_requests_per_sec` — spike indicates replicas are drifting or compactions are failing.
   - `gossip_unreachable_nodes_count` — alerts on cluster membership partitioning.

---

## 4. Verified Video Talks & Engineering Blog Reading List

### Video Talks & Walkthroughs
1. **[Design a Distributed Key-Value Store (Dynamo/Cassandra)](https://www.youtube.com/watch?v=veb9C66venA)** *(Coder Hero / System Design Interview)* — Watch for L5 vs L6 rubric differences, how quorums break under sloppy quorums and clocks, and why Dynamo (2007) is not single-leader DynamoDB.
2. **[Consistent Hashing: Easy Explanation for System Design Interviews](https://www.youtube.com/watch?v=vccwdhfqIrI)** *(Hello Interview)* — Watch for clear visual explanations of the hash ring, uniform distribution, and rehashing bounds when adding or removing nodes.
3. **[Amazon DynamoDB - No, It's Not Dynamo | Distributed Systems Deep Dives](https://www.youtube.com/watch?v=TtrmHQCGbb0)** *(Jordan has no life)* — Watch for the crucial architectural distinction between leaderless Dynamo (SOSP '07) and multi-Paxos DynamoDB, and how Merkle trees synchronize replica ranges.
4. **[Design a Key-Value Store, Part 1: Partitioning](https://www.youtube.com/watch?v=-EaDus4Pv9I)** *(Coder Hero)* — Watch for token placement, virtual nodes, smart clients vs coordinator proxies, and gossip protocol failure detection.
5. **[Design a Key-Value Store, Part 2: Replication](https://www.youtube.com/watch?v=UMZHcAYsb88)** *(Coder Hero)* — Watch for $W+R>N$ quorum trade-offs, read repair, Merkle tree anti-entropy, and handling partition drift.

### Primary Engineering Papers, Blogs & Docs
1. **[Dynamo: Amazon's Highly Available Key-value Store (SOSP '07 Paper)](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)** *(Giuseppe DeCandia et al.)* — The landmark distributed systems paper: read for consistent hashing with virtual nodes, vector clocks, sloppy quorums, hinted handoff, and background anti-entropy.
2. **[Amazon's Dynamo Architectural Retrospective](https://www.allthingsdistributed.com/2007/10/amazons_dynamo.html)** *(Werner Vogels, All Things Distributed)* — Werner Vogels' classic breakdown of why business SLA requirements (always-writable shopping carts) dictated an AP eventual-consistency model.
3. **[How Discord Stores Trillions of Messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)** *(Discord Engineering)* — Essential real-world case study on operating Cassandra and migrating to ScyllaDB: read for hot partitions, hinted handoff storms, compaction backlog, and token-range migrators.
4. **[Saving another 100TB of RAM with math (and Rust)](https://blog.cloudflare.com/saving-100-tb-of-ram-with-math/)** *(Cloudflare Blog)* — Deep mathematical breakdown of consistent hashing: explains the coefficient of variation ($CV \approx 99\%$ for $N=100$ without virtual nodes) and how Ketama virtual nodes reduce imbalance to $<8\%$.
5. **[High Availability Load Balancers with Maglev](https://blog.cloudflare.com/high-availability-load-balancers-with-maglev/)** *(Cloudflare Blog)* — Read for how consistent hashing powers stateless packet scheduling across distributed edge load balancers without shared connection state.
6. **[Sharding & Consistent Hashing in System Design Interviews](https://www.hellointerview.com/learn/system-design/core-concepts/sharding)** *(Hello Interview)* — Concise reference comparing range, hash, and consistent hashing partitioning models and rebalancing overhead.
