# Review 2 Raft election prototype — final package

Open this folder in VS Code. Requires Java JDK 17+ and Python 3.10+.

Run in PowerShell:

```powershell
python demo_test.py
```

The test starts three Java HTTP nodes on ports 19101–19103, elects a leader, kills it, checks a new leader, then verifies an isolated node cannot become leader. The test creates clean temporary state each run, checks port conflicts, and terminates its Java child processes. Results and Java logs are written to `evidence/`.

This is a **Raft election and heartbeat prototype** for Review 2, not a complete replicated key-value store. It does not implement log replication, commit indexes, snapshots, or production-grade consensus.

## Windows test
Extract this ZIP, open the inner `Raft_Review2_Final` folder in VS Code,
and run `python demo_test.py` from that folder. Java JDK 17+ and Python 3.10+ required.
The demo launches three nodes, kills the leader, verifies re-election, then
checks that one isolated node cannot elect itself. Logs are written to `evidence/`.
The Java scheduler now has two independently scheduled election checks; the
Python harness uses Windows `taskkill /T /F` for stopped nodes.
This is a leader-election demo, not a replicated key-value store.
