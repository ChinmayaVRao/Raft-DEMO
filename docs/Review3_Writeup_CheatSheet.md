# Review 3 Handwritten Lab-Booklet Write-Up Cheat Sheet

**Course:** UG CSE 5th Semester Mini Project (`23CS5PWMIP`), B.M.S. College of Engineering  
**Team:** Chinmaya V Rao (`1WN24CS077`) | Deval Subramanya M (`1WN24CS090`) | Shreevatsa N P (`1BM25CS519`) | Dilip Naika K (`1WN24CS095`)  
**Guide:** Prof. Chaitra S P, Assistant Professor, Dept. of CSE, BMSCE  
**Estimated Writing Time:** 15–20 minutes (structured directly for the 5 mandatory BMSCE Review 3 write-up headings)

---

## 1. Project Title
**Fault-Tolerant Distributed Key-Value Store Using Raft Consensus with Adaptive Leader Elections**

*(Domain: Distributed Systems & Fault-Tolerant Computing | Primary SDG: Goal 9 — Industry, Innovation, and Infrastructure, Target 9.5)*

---

## 2. Problem Statement
- Distributed key-value stores must stay available when servers crash while keeping all acknowledged updates strongly consistent across replicas.
- In standard Raft consensus, both failure detection and election retries rely on **fixed randomized timeout windows**.
- **Core Trade-off:**
  - A **short fixed timeout** speeds up crash failover on quiet networks, but causes **false suspicions and unnecessary leader churn** during temporary network delay spikes or packet loss.
  - A **long fixed timeout** prevents false elections under jitter, but **delays client-visible recovery** after a genuine leader crash.
  - Repeated unsuccessful candidate rounds under partitions or contention waste traffic and prolong unavailability.
- **Our Approach:** Implement a crash-durable Java Raft key-value store and conduct a controlled evaluation comparing a **combined dual-timer policy** (EWMA adaptive follower failure detector + bounded randomized exponential candidate backoff) against Standard (A), Adaptive-only (B), and Backoff-only (C) baselines while keeping all Raft voting, log-matching, and commitment rules unchanged. *(Framed honestly as an engineering integration and empirical evaluation study — no "first of its kind" claim.)*

---

## 3. Objectives
1. **Build a Complete Pure Java 25 Raft KV Store:** Support 3- and 5-node clusters (`127.0.0.1:19201–19205`) with `PUT`, `DELETE`, and log-ordered `GET` operations, HTTP `307` leader redirect hints, and `{clientId, requestSeq}` retry deduplication.
2. **Ensure Crash-Safe Durability & Concurrency Hardening:** Persist `term`/`votedFor` atomically (`meta.dat`) and log entries/truncations in a CRC32-checksummed, `fsync`-backed WAL (`wal.log`) with single-owner event serialization and bounded single-in-flight `AppendEntries` per follower.
3. **Implement Four Interchangeable Timing Policies (`--policy`):**
   - **Policy A (`STANDARD` + `A_CANONICAL`):** Fixed follower $D_0 = 500\text{ ms}$, fixed candidate $R_0 = 300\text{ ms}$ (or $500\text{ ms}$).
   - **Policy B (`ADAPTIVE`):** Follower EWMA detector $D \in [150, 2000]\text{ ms}$ from scheduled heartbeats ($H = 50\text{ ms}$); fixed candidate $R_0$.
   - **Policy C (`BACKOFF`):** Fixed follower $D_0$; capped exponential candidate retry $R(f) = \min(2400,\, 300 \cdot 2^{\min(f,3)})\text{ ms}$.
   - **Policy D (`COMBINED`):** Adaptive follower $D$ + capped exponential candidate backoff $R(f)$.
4. **Verify Safety & Linearizability Gate:** Pass deterministic Java unit tests and multi-process cluster assertions (election safety, log matching, crash survival, live partition/heal, full restart, deduplication, and single-key linearizability) across all four policies.
5. **Benchmark & Demonstrate Live:** Measure client-visible recovery, election churn, throughput, and p50/p95 latency across repeatable crash, jitter/loss, partition, and disk-stall scenarios, and showcase live failover in the `RaftObservatory` Swing UI.

---

## 4. High-Level Diagram / System Design

### Easy-to-Sketch Block Diagram (Draw Neatly in Booklet with Ruler)

```text
          +--------------------------------------------------+
          |  Clients / RaftObservatory UI / Python Harness   |
          |  PUT / GET / DELETE /kv/{k}  |  /admin/faults    |
          +------------------------+-------------------------+
                                   | HTTP (307 Redirect on Follower)
                                   v
   +----------------------------------------------------------------+
   |              Raft Cluster (3 or 5 Java Processes)              |
   |                                                                |
   |   +-------------------------+      AppendEntries (H=50ms)      |
   |   |   Node 1 (LEADER)       | <==============================> |
   |   |  +-------------------+  |          RequestVote             |
   |   |  | RaftHttpServer    |  |      +--------------------+      |
   |   |  +---------+---------+  |      | Node 2 (FOLLOWER)  |      |
   |   |            v            |      | Local WAL + EWMA D |      |
   |   |  +-------------------+  |      +--------------------+      |
   |   |  | RaftCore (Single- |  |      +--------------------+      |
   |   |  |  Owner Loop)      |  | <==> | Node 3 (FOLLOWER)  |      |
   |   |  +-+-------+-------+-+  |      | Local WAL + EWMA D |      |
   |   |    |       |       |    |      +--------------------+      |
   |   |    v       v       v    |      (Optional Nodes 4 & 5)      |
   |   | [Timer] [WAL+  ] [KV + ]|                                  |
   |   | [Policy][fsync ] [Dedup]|                                  |
   |   +----+-------+------------+                                  |
   +--------|-------|-----------------------------------------------+
            v       v
    EWMA D & f   data/node1/{meta.dat, wal.log (CRC32)}
```

### Key Design Equations (Write Right Below Diagram)
- **Adaptive Detector (Policies B, D; $H=50\text{ ms}$, $\alpha=0.125$, $\beta=0.25$, 10-gap warm-up):**
  - $\mu \leftarrow (1-\alpha)\mu + \alpha g$, $\quad \text{dev} \leftarrow (1-\beta)\text{dev} + \beta|g - \text{oldMu}|$
  - $D = \max\big(\text{clamp}(\mu + 4\cdot\text{dev} + 2H,\; 150,\; 2000),\; 0.9 \cdot D_{\text{prev}}\big)$, $\quad T_{\text{follow}} \sim \text{Uniform}(D, 2D)$
- **Bounded Candidate Backoff (Policies C, D; $f \in \{0,1,2,3\}$):**
  - $R(f) = \min(2400,\; 300 \cdot 2^{\min(f,3)})$, $\quad T_{\text{cand}} \sim \text{Uniform}(R(f), 2R(f))$
  - Reset $f = 0$ **only** on valid leader contact or winning leadership (higher-term vote step-down preserves $f$).
- **Write/Read Flow:** Leader checks dedup cache $\to$ appends & `fsync`s WAL $\to$ replicates via single-in-flight `AppendEntries` $\to$ majority durable in `currentTerm` advances `commitIndex` $\to$ applies in order to `KvStateMachine` $\to$ replies `200 OK`. (`GET` uses log-ordered `READ` for linearizability.)

---

## 5. Outcomes

- **100% Verification Gate Pass (Zero Safety Violations):**
  - **25/25 deterministic Java unit tests PASS** (`PolicyUnitTest` 9/9, `StorageUnitTest` 8/8, `RaftCoreUnitTest` 8/8) with zero compiler warnings under `javac -Xlint:all -Werror`.
  - **24/24 multi-process cluster correctness assertions PASS** across Policies A, B, C, and D (62.46 s, **613 status snapshots across 16 terms, 0 safety violations**): leader crash survival (12 keys intact & repaired), live partition/heal (minority blocked, majority commits), `{clientId, seq}` deduplication & DELETE idempotency, full-cluster restart durability (18 keys intact), and exact DFS single-key linearizability (12/12 ops).
- **115-Trial Multi-Seed Benchmark Outcomes (Java 25.0.1 LTS, Python 3.13.2, Windows 11):**
  - **Faster Leader-Crash Failover:** `COMBINED` cut mean client-visible crash recovery by **44.5%** on 3-node (`720.25 ms` $\to$ **`399.94 ms`**; **-56.3%** vs. `A_CANONICAL`'s `914.73 ms`) and by **55.5%** on 5-node (`721.72 ms` $\to$ **`321.07 ms`**), as EWMA safely converged $D$ from $500\text{ ms}$ to $\sim 160\text{--}168\text{ ms}$ during healthy warm-up.
  - **Jitter & Packet-Loss Stability:** Under `70±60 ms` delay and `12%` packet loss, all policies achieved **0 false suspicions, 0 failed rounds, and 100% write success**; `ADAPTIVE` and `COMBINED` expanded $D$ smoothly up to `1975–2000 ms` to absorb the burst.
  - **Why Backoff Matters Under Combined Stress (Honest Trade-Off):** Under sudden `100 ms` WAL `fsync` stall + `40±45 ms` jitter + `8%` loss, pure `ADAPTIVE` without backoff triggered an election storm on seed `5101` (`10` elections, `8` failed rounds, `1/3` trial timed out -> `66.7%` write OK), whereas `COMBINED` kept **0 failed rounds and 100% write availability** across all 3 seeds (at the honest trade-off of slightly higher mean `PUT` p95 `424.03 ms` vs. `318–337 ms` for fixed baselines due to one clean leader transition).
  - **Partition Safety & Log-Ordered Read Cost:** Minority writes were blocked **100% (3/3)** across all policies during 4 s leader isolation, with post-heal convergence in `149–225 ms`. Healthy 3-node throughput was `68.7–92.2 ops/s` (`GET` p50 `8.0–11.9 ms` matching `PUT` p50 `8.0–12.2 ms`), quantifying the quorum-read cost before `ReadIndex`.
- **Live Interactive Demonstration (`RaftObservatory`):** Pure Java Swing UI passed **6/6 automated live demo checks** (`PUT/GET` $\to$ crash $\to$ survival $\to$ rejoin $\to$ partition $\to$ heal) with `0` orphan JVMs on exit.

---

## Quick Viva Defense Cheat Sheet (Read Before Panel Review)
- **Q: Did you invent a "first of its kind" Raft algorithm?**  
  *A: No. Prior work like Raft Refloated (2015) separated follower/candidate timers with backoff (fixed follower timeout), and Dynatune (IEEE Access 2026) adapts election parameters dynamically (resetting to defaults during elections). Our contribution is a controlled engineering integration and reproducible empirical evaluation of both mechanisms together inside one verified Java store.*
- **Q: Why does `GET` go through the Raft log instead of reading the leader's local map?**  
  *A: During a network partition, a deposed old leader may not yet know a new leader was elected. Reading its local map could return stale data, violating linearizability. Ordering `READ` through the log guarantees linearizability without clock assumptions; we report this quorum-read cost openly in our benchmarks and note `ReadIndex` as future work.*
- **Q: How do you guarantee safety is never broken by adaptive timeouts?**  
  *A: `TimerPolicy` only computes when to start an election or retry a round. All voting freshness checks `(lastLogTerm, lastLogIndex)`, single-vote-per-term `fsync`, log conflict truncation, and current-term majority commitment inside `RaftCore` remain 100% identical across Policies A, B, C, and D.*
- **Q: What Review 2 bugs did you fix in Review 3?**  
  *A: (1) Fail-safe `meta.dat`/WAL persistence before any reply or role transition, (2) single-owner `RaftCore` event loop + single-in-flight `AppendEntries` per follower (fixing unbounded queue buildup), and (3) port-availability checking before wiping per-run temporary data directories.*
