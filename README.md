# Review 2 Raft election prototype — final package

Open this folder in VS Code. Requires Java JDK 17+ and Python 3.10+.

## Java desktop dashboard

From this folder in PowerShell:

```powershell
.\run-dashboard.ps1
```

If your Java PATH points to an older installation, set `$env:JAVA_HOME` to
your JDK 17+ directory before launching. Set `$env:RAFT_PYTHON` to your Python
executable path if it is not available as `python`.
The Windows launcher also checks the standard `Program Files/Java` folder for
an installed JDK before falling back to PATH.

Alternatively, on any platform with Java and Python on PATH:

```text
javac -encoding UTF-8 -d out src/RaftDashboard.java
java -cp out RaftDashboard
```

Click **Run demonstration** to execute `demo_test.py` and see the three-node
diagram, roles, terms, votes, three assertion results, and event timeline.
Presentation mode adds short pauses after each successful check. The Java
interface stays responsive while Python runs and cleans up its child nodes.
Allow the run to finish before closing the window. Run only one demo at a time.
The existing command-line demo retains its original timing.

Node observations come from the actual HTTP status endpoints. Green links show
observed leader relationships, not packet traces. Once the run ends, the diagram
is explicitly labeled as the last observation, since the nodes are stopped.
This remains an election/heartbeat visualization, not a replicated-log demo.

**Load saved results** opens `evidence/demo-results.txt` (assertions and timeline)
or `evidence/dashboard-stream.txt` (also restores the final observed node state).
The dashboard stream is written after every dashboard run and replaced on the
next run. Saved records are historical, not live. No third-party Java libraries
or web server are required for the interface.

To run the dashboard integration check (opens a temporary window and executes
the real demo):

```text
javac -encoding UTF-8 -cp out -d out tests/DashboardSmokeTest.java
java -cp out DashboardSmokeTest
```

It checks live observations, all three assertions, saved-stream replay, and
failure display, and writes `evidence/dashboard-preview.png`.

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
