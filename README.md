# Fault-Tolerant Distributed Key-Value Store Using Raft Consensus with Adaptive Leader Elections (Review 3)

**Course:** UG CSE 5th Semester Mini Project (`23CS5PWMIP`), B.M.S. College of Engineering  
**Tech Stack:** Pure **Java 25** (zero external JAR dependencies) + **Python 3.13** (`matplotlib` + standard library for verification, benchmarking, and figure generation)

This `Review-3/` package contains the complete replicated Raft key-value store, checksummed Write-Ahead Log (WAL) persistence, all four election timer policies (`STANDARD`, `ADAPTIVE`, `BACKOFF`, `COMBINED` plus `A_CANONICAL`), live fault-injection harness, correctness & benchmark suites, and the interactive **Raft Observatory** live demonstration dashboard.

---

## Prerequisites

- **Java JDK 25** (or JDK 17+) on `PATH` (or `$env:JAVA_HOME` set)
- **Python 3.10+** with `matplotlib` (for running correctness/benchmark scripts and regenerating charts)
- Windows PowerShell (commands below are written for PowerShell from the `Review-3/` directory)

```powershell
cd "c:\Users\CHINMAYA V RAO\Downloads\Raft-Consensus\Review-3"
```

---

## 1. Build All Java Sources & Unit Tests

```powershell
.\build.ps1
```

Compiles all sources under `src/` and tests under `tests/` into `out/` with UTF-8 encoding and zero external dependencies.

---

## 2. Launch the Interactive Review 3 Live Demo (Raft Observatory)

```powershell
.\run-observatory.ps1
```

This builds the project and opens the dark-themed **Raft Observatory** Swing workbench managing real `RaftMain` Java processes on `127.0.0.1:19201`–`19205`.

### Live Demonstration Features
1. **Cluster Controls:** Switch between **3 Nodes** (triangle) or **5 Nodes** (pentagon), select any timer policy (`STANDARD`, `ADAPTIVE`, `BACKOFF`, `COMBINED`), and click **Start Cluster**, **Stop Cluster**, or **Reset Clean Data**.
2. **Automated Review 3 Demo:** One-click live verification executing all 6 milestones in sequence with real-time visual telemetry:
   - **Step 1 (`PUT/GET`):** Elects a unique leader, commits `PUT demo_key = review3_v1`, and verifies linearizable `GET`.
   - **Step 2 (`Kill Leader`):** Terminates the active leader process (`taskkill /T /F`) and observes failover re-election.
   - **Step 3 (`Survive`):** Verifies `demo_key` survives on the new leader and commits a new post-crash key.
   - **Step 4 (`Rejoin`):** Restarts the old leader with intact WAL/metadata and verifies it rejoins as `FOLLOWER` and catches up (`commitIndex` & `lastApplied`).
   - **Step 5 (`Partition`):** Symmetrically isolates the current leader via `POST /admin/faults`; confirms a **Majority PUT succeeds** while a **Minority PUT fails**.
   - **Step 6 (`Heal/Converge`):** Heals all partitions and verifies the old leader steps down, uncommitted minority entries are absent, and all nodes converge.
3. **Interactive Client KV Console:** Execute `PUT`, `GET` (log-ordered linearizable read), and `DELETE` with automatic `{clientId, seq}` generation and automatic `307` leader redirect following, showing committed `index`, `term`, `value`, and round-trip latency (ms).
4. **Interactive Fault Injection Panel:** Kill/Restart individual nodes, **Partition Leader** / **Heal All Partitions**, toggle **Network Jitter/Loss** (`baseDelayMs=80, jitterMs=60, lossRate=0.10`), and toggle **Storage Stall** (`storageStallMs=120`).
5. **Live Topology, Telemetry & KV Viewer:** Displays per-node role badges (`LEADER` / `FOLLOWER` / `CANDIDATE` / `OFFLINE`), `Term`, `C / A / L` (`commitIndex / lastApplied / logLength`), adaptive policy telemetry (`D=xxx ms`, `f=x`), dashed red partition links, live event timeline, and live leader `/kv-dump` table.
6. **Clean Teardown:** Closing the Observatory window automatically terminates all spawned `RaftMain` process trees (`taskkill /PID <pid> /T /F`) so no orphan Java processes remain.

---

## 3. Run Deterministic Java Unit Tests

After `.\build.ps1`:

```powershell
java -cp out PolicyUnitTest
java -cp out StorageUnitTest
java -cp out RaftCoreUnitTest
```

- `PolicyUnitTest`: Validates EWMA adaptive heartbeat-gap convergence, 10-sample warm-up, 10% decrease rate limit, clamping bounds (`[150, 2000] ms`), and bounded exponential candidate backoff (`f = 0..3`).
- `StorageUnitTest`: Validates atomic `meta.dat` persistence, CRC32-checksummed `wal.log` append/replay, conflict truncation records, torn-tail recovery, and mid-log corruption rejection.
- `RaftCoreUnitTest`: Validates lexicographic log freshness `(lastLogTerm, lastLogIndex)`, single vote per term, stale term/RPC rejection, and `{clientId, requestSeq}` deduplication.

---

## 4. Run the Full Cluster Correctness Verification Suite

Verifies safety and fault tolerance across **all four policies** (`STANDARD`, `ADAPTIVE`, `BACKOFF`, `COMBINED`) — election safety, log matching, acknowledged-write survival across leader crashes, live network partition/heal, full-cluster restart recovery, deduplication, and single-key linearizability:

```powershell
python scripts\correctness_suite.py
```

Outputs are written to `evidence/correctness-report.json` and `evidence/correctness-report.txt`.

---

## 5. Reproduce Multi-Seed Benchmarks & Publication Plots

Run the controlled multi-seed comparison across `STANDARD`, `A_CANONICAL`, `ADAPTIVE`, `BACKOFF`, and `COMBINED` on 3-node and 5-node clusters (healthy steady state, leader crash recovery, network jitter/loss, partition & heal, and storage stall + combined stress):

```powershell
python scripts\benchmark_suite.py
python scripts\generate_plots.py
```

Outputs are written to:
- `evidence/benchmark-raw.json`
- `evidence/benchmark-summary.csv`
- `evidence/benchmark-summary.json`
- `evidence/plots/fig1_leader_crash_recovery.png` through `fig5_adaptive_D_trace.png` (300 DPI)

---

## 6. Node CLI & HTTP API Reference

Each node runs as a standalone Java process:

```powershell
java -cp out RaftMain --id 1 --port 19201 --peers "2:19202,3:19203" --data data\node1 --policy COMBINED --seed 1001
```

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/status` | `GET` | Node role, term, leaderId, commit/applied/log metrics, policy telemetry (`estimateDMs`, `muMs`, `devMs`, `failureStreak`), WAL & election counters |
| `/kv/{key}?clientId=...&seq=...` | `PUT` | Replicated KV write (UTF-8 body = value); returns `200` on commit or `307` with `leaderPort` on follower |
| `/kv/{key}?clientId=...&seq=...` | `GET` | Log-ordered linearizable KV read |
| `/kv/{key}?clientId=...&seq=...` | `DELETE` | Replicated KV delete |
| `/kv-dump` | `GET` | Current `commitIndex`, `lastApplied`, full committed KV map, and recent log entries |
| `/admin/faults` | `GET` / `POST` | Live fault injection JSON: `{"dropPeers":[...],"baseDelayMs":0,"jitterMs":0,"lossRate":0.0,"storageStallMs":0}` |

---

## 7. Directory Structure

```text
Review-3/
├── src/
│   ├── RaftMain.java              # Node CLI launcher
│   ├── raft/                      # Consensus core, WAL, KV state machine, timer policies, transport, HTTP server
│   └── ui/RaftObservatory.java    # Interactive Java Swing Observatory live demonstration UI
├── tests/                         # Deterministic Java unit tests (Policy, Storage, RaftCore)
├── scripts/                       # Python cluster runner, correctness suite, benchmark suite, plot generator
├── evidence/                      # Correctness reports, benchmark CSV/JSON traces, and 300-DPI PNG plots
├── docs/                          # BMSCE LaTeX report, Review 3 PPTX deck, and handwritten write-up cheat sheet
├── build.ps1                      # Compiles all Java sources and tests into out/
├── run-observatory.ps1            # Builds and launches ui.RaftObservatory
└── README.md                      # This guide
```
