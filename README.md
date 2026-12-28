# System Design Lab — Senior SWE (L5 / E5)

An automated, 16-week **Senior Software Engineer System Design** curriculum pairing foundational distributed-systems building blocks with end-to-end High-Level Design (HLD) case studies.

- **Interactive Portal (GitHub Pages):** [https://dteran24.github.io/system-design-lab/](https://dteran24.github.io/system-design-lab/)
- **Cadence:** Weekly drops published directly to `main` with a companion GitHub Issue checklist (`weekly-drop`).
- **Structure per Week (`weeks/week-XX/`):**
  - `README.md` — Executive mental model, deep-dive comparisons, back-of-the-envelope capacity math, Mermaid & visual architecture diagrams, Senior tradeoffs, and verified videos/blogs.
  - `assignment.md` — Timed 45-minute L5 HLD prompt with interviewer curveballs, a "Spot the Bottleneck" broken-architecture critique, and a 25-point self-grading rubric.
  - `index.html` — Interactive warm-editorial web app with a keyboard-navigable slide deck, live simulator + capacity calculator, spaced-repetition flashcards + Senior MCQ quiz, and diagram lightbox.

## Curriculum Overview

| Week | Building Block | HLD Case Study | Status |
| :--- | :--- | :--- | :--- |
| **01** | Rate Limiting & Load Shedding | Distributed API Gateway | [Published](./weeks/week-01/README.md) · [Interactive App](https://dteran24.github.io/system-design-lab/weeks/week-01/) |
| **02** | Caching Patterns & Eviction | Distributed Multi-Tenant Cache | [Published](./weeks/week-02/README.md) · [Interactive App](https://dteran24.github.io/system-design-lab/weeks/week-02/) |
| **03** | Consistent Hashing & Quorum Replication | Dynamo-Style Key-Value Store | [Published](./weeks/week-03/README.md) · [Interactive App](https://dteran24.github.io/system-design-lab/weeks/week-03/) |
| **04** | SQL Sharding & Unique ID Generation | Global URL Shortener & Click Analytics | [Published](./weeks/week-04/README.md) · [Interactive App](https://dteran24.github.io/system-design-lab/weeks/week-04/) |
| **05** | Idempotency & Transactional Outbox | Stripe-Style Payment Ledger | [Published](./weeks/week-05/README.md) · [Interactive App](https://dteran24.github.io/system-design-lab/weeks/week-05/) |
| 06 | Message Queues, DLQs & Backpressure | Multi-Channel Notification & Webhook Platform | Upcoming |
| 07 | Geospatial Indexing (Quadtree / Geohash / H3) | Real-Time Driver Dispatch | Upcoming |
| 08 | Hybrid Fan-Out (Push vs Pull) | Social News Feed & Timeline Ranking | Upcoming |
| 09 | WebSockets & Connection State Management | Real-Time Chat & Online Presence | Upcoming |
| 10 | Inverted Indexes & Trie Prefix Trees | Typeahead Autocomplete & Full-Text Search | Upcoming |
| 11 | Object Storage, Multipart Uploads & CDN | Video Transcoding & Streaming Pipeline | Upcoming |
| 12 | Distributed Locks, Leases & Consensus (Raft) | Distributed Cron & Job Scheduler | Upcoming |
| 13 | Time-Series Storage & LSM Trees | Metrics, Logs & Error Telemetry Platform | Upcoming |
| 14 | Offline-First Sync & Conflict Resolution (CRDTs) | Mobile Field Operations Sync Engine | Upcoming |
| 15 | Stream Processing & Windowed Aggregations | Real-Time Ad Click & Fraud Detection Pipeline | Upcoming |
| 16 | Multi-Region Active-Active & Concurrency Control | Flash-Sale Ticket Booking Platform | Upcoming |

## Steering Next Week's Drop

Comment on the latest `weekly-drop` GitHub Issue with:
- `burn: heavy` — Enables extra runnable Node/TS labs, failure-mode diagrams, and cumulative drills.
- `next-topic: <topic>` — Overrides next week's scheduled curriculum pair.
- **Design notes or `weeks/week-XX/submission.md`** — Graded against the 25-point L5 rubric on the next run, feeding weak spots into spaced-repetition flashcards.
