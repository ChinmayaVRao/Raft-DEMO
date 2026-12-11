#!/usr/bin/env python3
"""
Review 3 Correctness Verification Gate for the Raft KV Store.

Runs across ALL four core timer policies (STANDARD, ADAPTIVE, BACKOFF, COMBINED):
  1. Election safety (<= 1 leader per term), log matching, lastApplied <= commitIndex
  2. Acknowledged-write survival across leader crash & old-leader rejoin/repair
  3. Live network partition & heal (majority commits, isolated minority blocked, convergence)
  4. Full-cluster restart without deleting data/ (WAL & metadata durability)
  5. Client request deduplication (replay returns cached result without re-execution; DELETE idempotency)
  6. Bounded single-key linearizability check over concurrent client operations with retries

Saves results to:
  Review-3/evidence/correctness-report.json
  Review-3/evidence/correctness-report.txt
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import sys
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cluster_runner import (
    CORE_FOUR_POLICIES,
    EVIDENCE_DIR,
    KvClient,
    RaftCluster,
)


class SafetyMonitor:
    """Background observer checking election safety & commit/apply invariants."""

    def __init__(self, cluster: RaftCluster, poll_interval_s: float = 0.08) -> None:
        self.cluster = cluster
        self.poll_interval_s = poll_interval_s
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self.leaders_by_term: Dict[int, Set[int]] = {}
        self.violations: List[str] = []
        self.samples_collected = 0

    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    def _run(self) -> None:
        while not self._stop.is_set():
            statuses = self.cluster.get_all_statuses(timeout=0.35)
            with self._lock:
                for nid, st in statuses.items():
                    if not st:
                        continue
                    self.samples_collected += 1
                    term = int(st.get("term", 0))
                    role = st.get("role", "")
                    commit_idx = int(st.get("commitIndex", 0))
                    last_applied = int(st.get("lastApplied", 0))
                    log_len = int(st.get("logLength", 0))

                    if role == "LEADER":
                        s = self.leaders_by_term.setdefault(term, set())
                        s.add(nid)
                        if len(s) > 1:
                            msg = f"ELECTION_SAFETY_VIOLATION: term {term} had multiple leaders: {sorted(s)}"
                            if msg not in self.violations:
                                self.violations.append(msg)

                    if last_applied > commit_idx:
                        msg = (
                            f"APPLY_INVARIANT_VIOLATION: node {nid} term={term} "
                            f"lastApplied={last_applied} > commitIndex={commit_idx}"
                        )
                        if msg not in self.violations:
                            self.violations.append(msg)

                    if commit_idx > log_len:
                        msg = (
                            f"COMMIT_BOUND_VIOLATION: node {nid} term={term} "
                            f"commitIndex={commit_idx} > logLength={log_len}"
                        )
                        if msg not in self.violations:
                            self.violations.append(msg)

            self._stop.wait(self.poll_interval_s)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "samplesCollected": self.samples_collected,
                "leadersByTerm": {str(k): sorted(v) for k, v in sorted(self.leaders_by_term.items())},
                "violations": list(self.violations),
            }


@dataclass
class HistoryOp:
    op_id: int
    op: str  # PUT, GET, DELETE
    value: Optional[str]  # write value for PUT
    start_ts: float
    end_ts: float
    ok: bool
    timed_out: bool
    result_found: Optional[bool] = None
    result_value: Optional[str] = None
    result_existed: Optional[bool] = None


def check_single_key_linearizability(
    ops: List[HistoryOp], initial_value: Optional[str] = None
) -> Tuple[bool, Optional[List[int]], str]:
    """
    Exact bounded DFS+memoization linearizability checker for single-key KV ops.
    - Completed `ok=True` operations MUST be linearized in an order respecting real-time
      precedence (if A.end_ts < B.start_ts, A must precede B).
    - Timed-out / uncertain (`timed_out=True`) operations MAY either take effect at any
      valid point >= op.start_ts (respecting precedence of ops that finished before it)
      OR not take effect at all.
    - Non-timed-out failed operations (e.g., rejected 400/503 without timeout) did not take effect.
    """
    required_ops = [op for op in ops if op.ok]
    uncertain_ops = [op for op in ops if (not op.ok and op.timed_out)]
    candidates = required_ops + uncertain_ops
    n = len(candidates)
    if n == 0:
        return True, [], "Empty history (trivially linearizable)"
    if n > 20:
        raise ValueError(f"Bounded linearizability checker expects <= 20 ops, got {n}")

    req_mask = (1 << len(required_ops)) - 1

    # Precompute precedence masks: prec[i] has bit j set if candidate j MUST precede i
    # (only required ops impose a hard must-finish-before constraint; uncertain ops have no end guarantee).
    must_precede: List[int] = [0] * n
    for i in range(n):
        for j in range(len(required_ops)):
            if i != j and candidates[j].end_ts < candidates[i].start_ts:
                must_precede[i] |= 1 << j

    # Also track real-time minimum end_ts among remaining required ops:
    # We cannot linearize an op X if there is an unlinearized required op Y with Y.end_ts < X.start_ts
    # (already enforced by must_precede[X] containing Y!).
    visited: Set[Tuple[int, Optional[str]]] = set()
    order: List[int] = []

    def step_state(val: Optional[str], op: HistoryOp) -> Tuple[bool, Optional[str]]:
        if op.op == "PUT":
            return True, op.value
        if op.op == "DELETE":
            if op.ok and op.result_existed is not None:
                if op.result_existed != (val is not None):
                    return False, val
            return True, None
        if op.op == "GET":
            if op.ok:
                found = val is not None
                if op.result_found is not None and op.result_found != found:
                    return False, val
                if found and op.result_value != val:
                    return False, val
            return True, val
        return False, val

    def dfs(used_mask: int, cur_val: Optional[str]) -> bool:
        if (used_mask & req_mask) == req_mask:
            return True
        state_key = (used_mask, cur_val)
        if state_key in visited:
            return False
        visited.add(state_key)

        # Find earliest end_ts among remaining required ops to prune impossible branches
        # Any op we pick next must have all its must_precede bits already in used_mask.
        for i in range(n):
            bit = 1 << i
            if used_mask & bit:
                continue
            if (must_precede[i] & used_mask) != must_precede[i]:
                continue
            op = candidates[i]
            valid, next_val = step_state(cur_val, op)
            if not valid:
                continue
            order.append(op.op_id)
            if dfs(used_mask | bit, next_val):
                return True
            order.pop()
        return False

    ok = dfs(0, initial_value)
    if ok:
        return True, list(order), (
            f"Linearizable ({len(required_ops)} completed + {len(uncertain_ops)} uncertain ops; "
            f"visited {len(visited)} states)"
        )
    return False, None, (
        f"NON-LINEARIZABLE history ({len(required_ops)} completed + {len(uncertain_ops)} uncertain ops; "
        f"explored {len(visited)} states)"
    )


def assert_kv_match_across_nodes(
    cluster: RaftCluster, node_ids: List[int], expected_subset: Dict[str, Optional[str]]
) -> Tuple[bool, str]:
    dumps: Dict[int, Dict[str, Any]] = {}
    for nid in node_ids:
        d = cluster.get_kv_dump(nid, timeout=1.5)
        if d is None:
            return False, f"Failed to fetch /kv-dump from node {nid}"
        dumps[nid] = d

    kv_maps = {nid: d.get("kv", {}) for nid, d in dumps.items()}
    first_kv = kv_maps[node_ids[0]]
    for nid in node_ids[1:]:
        if kv_maps[nid] != first_kv:
            return False, f"KV map mismatch between node {node_ids[0]} and node {nid}"

    # Verify log entries overlap consistency where present in /kv-dump
    log_by_idx: Dict[int, Tuple[int, str]] = {}
    for nid, d in dumps.items():
        for entry in d.get("log", d.get("recentLog", [])) or []:
            if not isinstance(entry, dict):
                continue
            idx = int(entry.get("index", 0))
            term = int(entry.get("term", 0))
            op = str(entry.get("op", ""))
            if idx <= 0:
                continue
            commit_idx = int(d.get("commitIndex", 0))
            if idx <= commit_idx:
                prev = log_by_idx.get(idx)
                if prev is not None and prev != (term, op):
                    return False, (
                        f"Committed log mismatch at index {idx}: node {nid} has {(term, op)} vs {prev}"
                    )
                log_by_idx[idx] = (term, op)

    for k, exp_v in expected_subset.items():
        if exp_v is None:
            if k in first_kv:
                return False, f"Expected key {k!r} to be absent, found {first_kv[k]!r}"
        else:
            if first_kv.get(k) != exp_v:
                return False, f"Expected {k!r}={exp_v!r}, found {first_kv.get(k)!r}"

    return True, f"All {len(node_ids)} nodes converged with identical KV map ({len(first_kv)} keys)"


def run_policy_correctness(policy: str, base_seed: int) -> Dict[str, Any]:
    """Run all 6 correctness tests for a single policy."""
    t_start = time.monotonic()
    tests: List[Dict[str, Any]] = []

    def record(name: str, passed: bool, detail: str, extra: Optional[Dict[str, Any]] = None) -> None:
        item: Dict[str, Any] = {"name": name, "passed": passed, "detail": detail}
        if extra:
            item["details"] = extra
        tests.append(item)
        status_tag = "PASS" if passed else "FAIL"
        print(f"  [{policy:8s}] [{status_tag}] {name}: {detail}", flush=True)

    with RaftCluster(num_nodes=3, policy=policy, seed=base_seed, clean_data_on_close=True) as cluster:
        monitor = SafetyMonitor(cluster)
        monitor.start()
        client = KvClient(cluster, client_id=f"corr-{policy.lower()}")
        try:
            # --- Initial Election ---
            leader1 = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
            if leader1 is None:
                record("initial_election", False, "No leader elected within 10s")
                return {
                    "policy": policy,
                    "passed": False,
                    "durationSec": round(time.monotonic() - t_start, 2),
                    "tests": tests,
                    "safetyMonitor": monitor.snapshot(),
                }

            # --- Test 1: Acknowledged-Write Survival across Leader Crash & Old-Leader Rejoin ---
            try:
                expected_kv: Dict[str, Optional[str]] = {}
                for i in range(8):
                    k = f"crash_k{i}"
                    v = f"val_{policy}_{i}"
                    r = client.put(k, v, deadline_s=5.0)
                    if not r.ok:
                        raise AssertionError(f"Pre-crash PUT {k} failed: {r.error} (code={r.status_code})")
                    expected_kv[k] = v

                old_leader = client.known_leader_id or leader1
                cluster.kill_node(old_leader)

                new_leader = cluster.wait_for_leader(
                    timeout=10.0, exclude_nodes=[old_leader], require_committed_noop=True
                )
                if new_leader is None:
                    raise AssertionError("No new leader elected after leader kill")

                # Verify all 8 acknowledged writes survived
                for k, v in expected_kv.items():
                    r = client.get(k, deadline_s=5.0)
                    if not r.ok or not r.body or not r.body.get("found") or r.body.get("value") != v:
                        raise AssertionError(f"Post-crash GET {k} mismatch: {r}")

                # Write 4 more keys on new leader
                for i in range(4):
                    k = f"post_crash_k{i}"
                    v = f"after_{policy}_{i}"
                    r = client.put(k, v, deadline_s=5.0)
                    if not r.ok:
                        raise AssertionError(f"Post-crash PUT {k} failed: {r.error}")
                    expected_kv[k] = v

                # Restart old leader and wait for full repair & convergence
                cluster.restart_node(old_leader, wait_ready_s=6.0)
                if not cluster.wait_for_convergence(timeout=10.0):
                    raise AssertionError("Cluster failed to converge after old leader rejoin")

                ok_match, msg_match = assert_kv_match_across_nodes(cluster, cluster.node_ids, expected_kv)
                if not ok_match:
                    raise AssertionError(msg_match)
                record(
                    "leader_crash_survival_and_rejoin",
                    True,
                    f"Old leader {old_leader} killed -> new leader {new_leader}; 12 keys intact & repaired ({msg_match})",
                )
            except Exception as exc:
                record("leader_crash_survival_and_rejoin", False, str(exc))

            # --- Test 2: Live Network Partition & Heal ---
            try:
                cur_leader = cluster.wait_for_leader(timeout=8.0, require_committed_noop=True)
                if cur_leader is None:
                    raise AssertionError("No leader before partition test")

                r0 = client.put("part_before", "base_v0", deadline_s=5.0)
                if not r0.ok:
                    raise AssertionError(f"Pre-partition PUT failed: {r0.error}")

                isolated = cur_leader
                majority_nodes = [nid for nid in cluster.node_ids if nid != isolated]
                cluster.partition_node(isolated)

                # Minority write directly against isolated old leader MUST NOT succeed
                minority_client = KvClient(cluster, client_id=f"minority-{policy.lower()}")
                r_min = minority_client.put(
                    "part_minority_illegal",
                    "must_not_commit",
                    target_node=isolated,
                    retry=False,
                    deadline_s=2.2,
                    per_req_timeout=1.8,
                )
                if r_min.ok:
                    raise AssertionError(
                        f"SAFETY VIOLATION: Isolated minority leader {isolated} committed a write!"
                    )

                # Majority elects a new leader and commits writes
                maj_leader = cluster.wait_for_leader(
                    timeout=10.0, exclude_nodes=[isolated], require_committed_noop=True
                )
                if maj_leader is None:
                    raise AssertionError("Majority failed to elect a new leader during partition")

                maj_client = KvClient(cluster, client_id=f"majority-{policy.lower()}")
                maj_client.known_leader_id = maj_leader
                r_m1 = maj_client.put("part_maj_1", "maj_ok_1", target_node=maj_leader, deadline_s=6.0)
                r_m2 = maj_client.put("part_maj_2", "maj_ok_2", target_node=maj_leader, deadline_s=6.0)
                if not (r_m1.ok and r_m2.ok):
                    raise AssertionError(f"Majority commits failed: r_m1={r_m1}, r_m2={r_m2}")

                # Heal partition and verify convergence & isolated leader stepdown
                cluster.heal_partition()
                if not cluster.wait_for_convergence(timeout=10.0):
                    raise AssertionError("Cluster failed to converge after partition heal")

                ok_match, msg_match = assert_kv_match_across_nodes(
                    cluster,
                    cluster.node_ids,
                    {
                        "part_before": "base_v0",
                        "part_maj_1": "maj_ok_1",
                        "part_maj_2": "maj_ok_2",
                        "part_minority_illegal": None,
                    },
                )
                if not ok_match:
                    raise AssertionError(msg_match)

                iso_st = cluster.get_status(isolated)
                record(
                    "live_network_partition_and_heal",
                    True,
                    f"Isolated leader {isolated} blocked (HTTP {r_min.status_code}/{r_min.error}); "
                    f"majority leader {maj_leader} committed 2 writes; healed & converged "
                    f"(node {isolated} now {iso_st.get('role') if iso_st else '?'} term={iso_st.get('term') if iso_st else '?'})",
                )
            except Exception as exc:
                cluster.heal_partition()
                record("live_network_partition_and_heal", False, str(exc))

            # --- Test 3: Client Request Deduplication & DELETE Idempotency ---
            try:
                dedup_cli = KvClient(cluster, client_id=f"dedup-{policy.lower()}")
                r1 = dedup_cli.put("dedup_key", "v1", seq=101, deadline_s=5.0)
                if not r1.ok or not r1.body:
                    raise AssertionError(f"Initial PUT failed: {r1}")
                idx1 = r1.body.get("index")

                r2 = dedup_cli.put("dedup_key", "v2", seq=102, deadline_s=5.0)
                if not r2.ok:
                    raise AssertionError(f"Overwrite PUT failed: {r2}")

                # Replay exact (clientId, seq=101, PUT dedup_key=v1)
                r1_replay = dedup_cli.put("dedup_key", "v1", seq=101, deadline_s=5.0)
                if not r1_replay.ok or not r1_replay.body:
                    raise AssertionError(f"Replay PUT failed: {r1_replay}")

                # Verify key STILL holds v2 (replay was served from dedup cache, NOT re-executed!)
                rg = dedup_cli.get("dedup_key", seq=103, deadline_s=5.0)
                if not rg.ok or not rg.body or rg.body.get("value") != "v2":
                    raise AssertionError(
                        f"Dedup replay corrupted state! Expected 'v2', got {rg.body}"
                    )

                # DELETE idempotency on absent & present key
                rd_abs = dedup_cli.delete("never_existed_key", seq=104, deadline_s=5.0)
                if not rd_abs.ok or not rd_abs.body or rd_abs.body.get("existed") is not False:
                    raise AssertionError(f"DELETE absent key unexpected result: {rd_abs}")

                rp_del = dedup_cli.put("del_target", "bye", seq=105, deadline_s=5.0)
                if not rp_del.ok:
                    raise AssertionError(f"PUT del_target failed: {rp_del}")

                rd1 = dedup_cli.delete("del_target", seq=106, deadline_s=5.0)
                if not rd1.ok or not rd1.body or rd1.body.get("existed") is not True:
                    raise AssertionError(f"First DELETE del_target unexpected: {rd1}")

                # Replay same DELETE (seq=106) -> should return cached existed=True
                rd1_rep = dedup_cli.delete("del_target", seq=106, deadline_s=5.0)
                if not rd1_rep.ok or not rd1_rep.body or rd1_rep.body.get("existed") is not True:
                    raise AssertionError(f"Replayed DELETE del_target unexpected: {rd1_rep}")

                # Second distinct DELETE (seq=107) -> existed=False
                rd2 = dedup_cli.delete("del_target", seq=107, deadline_s=5.0)
                if not rd2.ok or not rd2.body or rd2.body.get("existed") is not False:
                    raise AssertionError(f"Second DELETE del_target unexpected: {rd2}")

                rg_del = dedup_cli.get("del_target", seq=108, deadline_s=5.0)
                if not rg_del.ok or not rg_del.body or rg_del.body.get("found") is not False:
                    raise AssertionError(f"GET after DELETE unexpected: {rg_del}")

                record(
                    "client_dedup_and_delete_idempotency",
                    True,
                    f"Replay seq=101 returned cached={r1_replay.body.get('cached')} (orig idx={idx1}) "
                    f"without overwriting v2; DELETE absent/present/replay verified",
                )
            except Exception as exc:
                record("client_dedup_and_delete_idempotency", False, str(exc))

            # --- Test 4: Full-Cluster Restart Without Deleting data/ ---
            try:
                r_a = client.put("restart_a", "alpha", deadline_s=5.0)
                r_b = client.put("restart_b", "beta", deadline_s=5.0)
                r_bd = client.delete("restart_b", deadline_s=5.0)
                r_c = client.put("restart_c", "gamma", deadline_s=5.0)
                if not all(r.ok for r in (r_a, r_b, r_bd, r_c)):
                    raise AssertionError("Pre-restart writes failed")

                if not cluster.wait_for_convergence(timeout=8.0):
                    raise AssertionError("Cluster did not converge before full restart")

                # Stop ALL 3 nodes while keeping data/ directories intact
                for nid in cluster.node_ids:
                    cluster.kill_node(nid)
                time.sleep(0.25)

                # Restart ALL 3 nodes
                cluster.start_all(wait_ready_s=8.0)
                leader_after = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
                if leader_after is None:
                    raise AssertionError("No leader elected after full-cluster restart")

                if not cluster.wait_for_convergence(timeout=10.0):
                    raise AssertionError("Cluster did not converge after full-cluster restart")

                client.known_leader_id = leader_after
                ga = client.get("restart_a", deadline_s=5.0)
                gb = client.get("restart_b", deadline_s=5.0)
                gc = client.get("restart_c", deadline_s=5.0)
                if not (ga.ok and ga.body and ga.body.get("value") == "alpha"):
                    raise AssertionError(f"restart_a lost after full restart: {ga}")
                if not (gb.ok and gb.body and gb.body.get("found") is False):
                    raise AssertionError(f"restart_b resurrected after full restart: {gb}")
                if not (gc.ok and gc.body and gc.body.get("value") == "gamma"):
                    raise AssertionError(f"restart_c lost after full restart: {gc}")

                ok_match, msg_match = assert_kv_match_across_nodes(
                    cluster,
                    cluster.node_ids,
                    {"restart_a": "alpha", "restart_b": None, "restart_c": "gamma", "dedup_key": "v2"},
                )
                if not ok_match:
                    raise AssertionError(msg_match)

                record(
                    "full_cluster_restart_durability",
                    True,
                    f"All 3 nodes stopped & restarted cleanly (leader={leader_after}); WAL & KV intact ({msg_match})",
                )
            except Exception as exc:
                record("full_cluster_restart_durability", False, str(exc))

            # --- Test 5: Bounded Single-Key Linearizability Check ---
            try:
                lin_key = "lin_single_key"
                init_r = client.put(lin_key, "init0", deadline_s=5.0)
                if not init_r.ok:
                    raise AssertionError(f"Linearizability init PUT failed: {init_r}")

                ops_history: List[HistoryOp] = []
                hist_lock = threading.Lock()
                op_counter = [0]

                def worker(worker_idx: int, plan: List[Tuple[str, Optional[str]]]) -> None:
                    w_client = KvClient(cluster, client_id=f"lin-{policy.lower()}-w{worker_idx}")
                    for op_kind, val in plan:
                        with hist_lock:
                            op_counter[0] += 1
                            oid = op_counter[0]
                        t0 = time.monotonic()
                        if op_kind == "PUT":
                            resp = w_client.put(lin_key, val or "", deadline_s=5.0)
                        elif op_kind == "DELETE":
                            resp = w_client.delete(lin_key, deadline_s=5.0)
                        else:
                            resp = w_client.get(lin_key, deadline_s=5.0)
                        t1 = time.monotonic()
                        body = resp.body or {}
                        h_op = HistoryOp(
                            op_id=oid,
                            op=op_kind,
                            value=val,
                            start_ts=t0,
                            end_ts=t1,
                            ok=resp.ok,
                            timed_out=resp.timed_out,
                            result_found=body.get("found") if op_kind == "GET" else None,
                            result_value=body.get("value") if op_kind == "GET" else None,
                            result_existed=body.get("existed") if op_kind == "DELETE" else None,
                        )
                        with hist_lock:
                            ops_history.append(h_op)
                        time.sleep(0.01)

                plans = [
                    [("PUT", "w1_a"), ("GET", None), ("PUT", "w1_b"), ("GET", None)],
                    [("GET", None), ("PUT", "w2_a"), ("GET", None), ("PUT", "w2_b")],
                    [("GET", None), ("DELETE", None), ("PUT", "w3_a"), ("GET", None)],
                ]
                with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                    futs = [pool.submit(worker, idx, p) for idx, p in enumerate(plans)]
                    for f in futs:
                        f.result()

                ok_count = sum(1 for o in ops_history if o.ok)
                if ok_count < 10:
                    raise AssertionError(
                        f"Too few completed ops for linearizability test ({ok_count}/{len(ops_history)})"
                    )

                lin_ok, lin_order, lin_msg = check_single_key_linearizability(
                    ops_history, initial_value="init0"
                )
                if not lin_ok:
                    raise AssertionError(lin_msg)

                record(
                    "bounded_single_key_linearizability",
                    True,
                    lin_msg,
                    extra={"totalOps": len(ops_history), "completedOps": ok_count, "linearOrder": lin_order},
                )
            except Exception as exc:
                record("bounded_single_key_linearizability", False, str(exc))

        finally:
            monitor.stop()

        # --- Test 6: Continuous Safety Invariants (Election Safety, Log Matching, Apply Bound) ---
        snap = monitor.snapshot()
        safety_ok = len(snap["violations"]) == 0 and snap["samplesCollected"] > 0
        record(
            "election_safety_and_apply_invariants",
            safety_ok,
            (
                f"Checked {snap['samplesCollected']} status snapshots across "
                f"{len(snap['leadersByTerm'])} terms; violations={len(snap['violations'])}"
            ),
            extra=snap,
        )

    all_passed = all(t["passed"] for t in tests)
    return {
        "policy": policy,
        "seed": base_seed,
        "passed": all_passed,
        "durationSec": round(time.monotonic() - t_start, 2),
        "tests": tests,
    }


def write_reports(report: Dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "correctness-report.json"
    txt_path = out_dir / "correctness-report.txt"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    lines = [
        "======================================================================",
        "  Review 3 Raft KV Store - Correctness Verification Gate Report",
        "======================================================================",
        f"Timestamp (UTC): {report['timestampUtc']}",
        f"Overall Status : {'PASS' if report['allPassed'] else 'FAIL'}",
        f"Total Duration : {report['totalDurationSec']:.2f}s",
        "",
    ]
    for p_res in report["policies"]:
        lines.append(
            f"Policy {p_res['policy']} (seed={p_res['seed']}): "
            f"{'PASS' if p_res['passed'] else 'FAIL'} ({p_res['durationSec']:.2f}s)"
        )
        for t in p_res["tests"]:
            tag = "PASS" if t["passed"] else "FAIL"
            lines.append(f"  [{tag}] {t['name']}: {t['detail']}")
        lines.append("")

    txt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Review 3 Raft Correctness Verification Suite")
    parser.add_argument(
        "--policies",
        nargs="+",
        default=list(CORE_FOUR_POLICIES),
        help="Policies to verify (default: STANDARD ADAPTIVE BACKOFF COMBINED)",
    )
    parser.add_argument("--seed", type=int, default=4201, help="Base RNG seed")
    parser.add_argument("--out-dir", type=Path, default=EVIDENCE_DIR, help="Evidence output directory")
    args = parser.parse_args()

    print("=== Review 3 Raft KV Store Correctness Suite ===", flush=True)
    t_all = time.monotonic()
    policy_results: List[Dict[str, Any]] = []
    for idx, pol in enumerate(args.policies):
        print(f"\n--- Verifying Policy: {pol} ---", flush=True)
        res = run_policy_correctness(pol, base_seed=args.seed + idx * 100)
        policy_results.append(res)

    all_passed = all(r["passed"] for r in policy_results)
    report = {
        "timestampUtc": datetime.now(timezone.utc).isoformat(),
        "allPassed": all_passed,
        "totalDurationSec": round(time.monotonic() - t_all, 2),
        "policies": policy_results,
    }
    write_reports(report, args.out_dir)

    print(
        f"\n=== Correctness Suite Complete: {'ALL PASSED' if all_passed else 'FAILURES DETECTED'} "
        f"({report['totalDurationSec']:.2f}s) ===",
        flush=True,
    )
    print(f"Saved: {args.out_dir / 'correctness-report.json'}", flush=True)
    print(f"Saved: {args.out_dir / 'correctness-report.txt'}", flush=True)
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
