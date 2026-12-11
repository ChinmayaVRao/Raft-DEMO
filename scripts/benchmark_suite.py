#!/usr/bin/env python3
"""
Review 3 Controlled Multi-Seed Fault-Injection Benchmark Suite.

Evaluates all five timer policies:
  STANDARD, A_CANONICAL, ADAPTIVE, BACKOFF, COMBINED
using identical seeds and fault schedules across policies, recording EVERY trial
(including timeouts and failures).

Scenarios:
  1. Healthy Cluster (3-node & 5-node): throughput, PUT vs log-ordered GET p50/p95 latency, unexpected elections
  2. Leader Crash Recovery (3-node & 5-node): client-visible recovery time & longest write gap
  3. Network Delay Step + Jitter + Loss (3-node): false suspicions, failed rounds, leader churn, latency
  4. Live Network Partition & Heal (3-node): majority recovery, minority rejection, post-heal convergence
  5. Storage Stall + Combined Stress (3-node): adaptive detector & candidate backoff interaction
  + Time-series trace of Adaptive D tracking a delay step (for Fig 5)

Outputs:
  Review-3/evidence/benchmark-raw.json
  Review-3/evidence/benchmark-summary.json
  Review-3/evidence/benchmark-summary.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cluster_runner import (
    ALL_POLICIES,
    EVIDENCE_DIR,
    KvClient,
    RaftCluster,
)


def percentile(values: Sequence[float], pct: float) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return float(s[0])
    k = (len(s) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return float(s[int(k)])
    return float(s[f] * (c - k) + s[c] * (k - f))


def summarize_metric(values: Sequence[Optional[float]]) -> Dict[str, Optional[float]]:
    clean = [float(v) for v in values if v is not None and not math.isnan(float(v))]
    if not clean:
        return {
            "n": 0,
            "mean": None,
            "sd": None,
            "median": None,
            "iqr": None,
            "p25": None,
            "p75": None,
            "p95": None,
            "min": None,
            "max": None,
        }
    p25 = percentile(clean, 25)
    p75 = percentile(clean, 75)
    return {
        "n": len(clean),
        "mean": round(statistics.mean(clean), 2),
        "sd": round(statistics.stdev(clean), 2) if len(clean) >= 2 else 0.0,
        "median": round(statistics.median(clean), 2),
        "iqr": round((p75 - p25), 2) if (p25 is not None and p75 is not None) else 0.0,
        "p25": round(p25, 2) if p25 is not None else None,
        "p75": round(p75, 2) if p75 is not None else None,
        "p95": round(percentile(clean, 95) or 0.0, 2),
        "min": round(min(clean), 2),
        "max": round(max(clean), 2),
    }


def sum_counter(statuses: Dict[int, Optional[Dict[str, Any]]], key: str) -> int:
    return sum(int(st.get(key, 0)) for st in statuses.values() if st)


def max_field(statuses: Dict[int, Optional[Dict[str, Any]]], key: str) -> float:
    vals = [float(st.get(key, 0.0)) for st in statuses.values() if st and key in st]
    return max(vals) if vals else 0.0


def avg_follower_field(statuses: Dict[int, Optional[Dict[str, Any]]], key: str) -> Optional[float]:
    vals = [
        float(st.get(key, 0.0))
        for st in statuses.values()
        if st and st.get("role") != "LEADER" and key in st
    ]
    return round(statistics.mean(vals), 2) if vals else None


def current_leader_from_statuses(statuses: Dict[int, Optional[Dict[str, Any]]]) -> Optional[int]:
    leaders = [
        (int(st.get("term", 0)), nid)
        for nid, st in statuses.items()
        if st and st.get("role") == "LEADER"
    ]
    if not leaders:
        return None
    leaders.sort(reverse=True)
    return leaders[0][1]


def detect_java_version() -> str:
    try:
        out = subprocess.run(
            ["java", "-version"], capture_output=True, text=True, timeout=5, check=False
        )
        text = (out.stderr or out.stdout or "").strip().splitlines()
        return text[0] if text else "unknown"
    except Exception:
        return "unknown"


# ==============================================================================
# Scenario 1: Healthy Cluster (3-node & 5-node)
# ==============================================================================


def run_healthy_trial(num_nodes: int, policy: str, seed: int, window_s: float = 2.5) -> Dict[str, Any]:
    scenario = f"healthy_{num_nodes}node"
    try:
        with RaftCluster(num_nodes=num_nodes, policy=policy, seed=seed, clean_data_on_close=True) as cluster:
            leader = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
            if leader is None:
                return {
                    "scenario": scenario,
                    "numNodes": num_nodes,
                    "policy": policy,
                    "seed": seed,
                    "success": False,
                    "timedOut": True,
                    "failureReason": "No initial leader elected within 10s",
                }

            # Warmup for Adaptive D stabilization
            time.sleep(1.5)
            client = KvClient(cluster, client_id=f"healthy-{policy}-{seed}")
            client.known_leader_id = leader

            # Pre-populate 10 keys for GET reads
            for i in range(10):
                client.put(f"hk_{i}", "v" * 128, deadline_s=3.0)

            st_before = cluster.get_all_statuses()
            elec_before = sum_counter(st_before, "electionAttempts")
            leader_before = current_leader_from_statuses(st_before)

            put_latencies: List[float] = []
            get_latencies: List[float] = []
            failures = 0
            op_idx = 0
            val_payload = "x" * 256

            t_start = time.monotonic()
            t_end = t_start + window_s
            while time.monotonic() < t_end:
                key = f"hk_{op_idx % 10}"
                if op_idx % 2 == 0:
                    resp = client.put(key, val_payload, deadline_s=2.0)
                    if resp.ok:
                        put_latencies.append(resp.latency_ms)
                    else:
                        failures += 1
                else:
                    resp = client.get(key, deadline_s=2.0)
                    if resp.ok:
                        get_latencies.append(resp.latency_ms)
                    else:
                        failures += 1
                op_idx += 1
            elapsed = max(0.001, time.monotonic() - t_start)

            st_after = cluster.get_all_statuses()
            elec_after = sum_counter(st_after, "electionAttempts")
            leader_after = current_leader_from_statuses(st_after)

            all_lat = put_latencies + get_latencies
            total_ok = len(all_lat)
            wal_syncs = [
                float(st.get("walAvgSyncMs", 0.0))
                for st in st_after.values()
                if st and st.get("walAvgSyncMs") is not None
            ]

            return {
                "scenario": scenario,
                "numNodes": num_nodes,
                "policy": policy,
                "seed": seed,
                "success": total_ok > 0 and failures == 0,
                "timedOut": False,
                "failureReason": None if failures == 0 else f"{failures} ops failed",
                "elapsedSec": round(elapsed, 3),
                "totalOps": total_ok,
                "putOps": len(put_latencies),
                "getOps": len(get_latencies),
                "failedOps": failures,
                "throughputOpsPerSec": round(total_ok / elapsed, 2),
                "allP50Ms": round(percentile(all_lat, 50) or 0.0, 2) if all_lat else None,
                "allP95Ms": round(percentile(all_lat, 95) or 0.0, 2) if all_lat else None,
                "putP50Ms": round(percentile(put_latencies, 50) or 0.0, 2) if put_latencies else None,
                "putP95Ms": round(percentile(put_latencies, 95) or 0.0, 2) if put_latencies else None,
                "getP50Ms": round(percentile(get_latencies, 50) or 0.0, 2) if get_latencies else None,
                "getP95Ms": round(percentile(get_latencies, 95) or 0.0, 2) if get_latencies else None,
                "unexpectedElections": max(0, elec_after - elec_before),
                "leaderChanged": 1 if (leader_before != leader_after) else 0,
                "walAvgSyncMs": round(statistics.mean(wal_syncs), 3) if wal_syncs else None,
                "finalDMs": avg_follower_field(st_after, "estimateDMs"),
            }
    except Exception as exc:
        return {
            "scenario": scenario,
            "numNodes": num_nodes,
            "policy": policy,
            "seed": seed,
            "success": False,
            "timedOut": False,
            "failureReason": str(exc),
        }


# ==============================================================================
# Scenario 2: Leader Crash Recovery (3-node & 5-node)
# ==============================================================================


def run_leader_crash_trial(num_nodes: int, policy: str, seed: int) -> Dict[str, Any]:
    scenario = f"leader_crash_{num_nodes}node"
    try:
        with RaftCluster(num_nodes=num_nodes, policy=policy, seed=seed, clean_data_on_close=True) as cluster:
            leader = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
            if leader is None:
                return {
                    "scenario": scenario,
                    "numNodes": num_nodes,
                    "policy": policy,
                    "seed": seed,
                    "success": False,
                    "timedOut": True,
                    "failureReason": "No initial leader elected",
                }

            # 1.8s warmup (~36 heartbeats at 50ms) so Adaptive D settles cleanly from 500ms
            time.sleep(1.8)
            st_pre = cluster.get_all_statuses()
            pre_d = avg_follower_field(st_pre, "estimateDMs")
            leader = current_leader_from_statuses(st_pre) or leader
            elec_pre = sum_counter(st_pre, "electionAttempts")
            failed_pre = sum_counter(st_pre, "failedRounds")

            client = KvClient(cluster, client_id=f"crash-{policy}-{seed}")
            client.known_leader_id = leader

            # Pre-crash writes to establish continuous write timestamps
            ok_timestamps: List[float] = []
            for i in range(4):
                r = client.put(f"pre_{i}", f"val_{i}", deadline_s=2.0)
                if r.ok:
                    ok_timestamps.append(time.monotonic())
                time.sleep(0.03)

            last_pre_ok = ok_timestamps[-1] if ok_timestamps else time.monotonic()

            # Inject leader crash immediately (sub-5ms kill so recovery timing is exact)
            t_kill = time.monotonic()
            cluster.kill_node(leader, wait_port_free_s=0.0, fast_crash=True)

            # Immediately drive post-fault PUTs until the FIRST committed write succeeds
            recovery_deadline = t_kill + 12.0
            first_post_ok_ts: Optional[float] = None
            post_attempts = 0
            new_leader_id: Optional[int] = None

            # Use a single client request with retries across surviving nodes so we catch
            # the exact moment the new leader commits and applies a client PUT.
            seq_post = client.next_seq()
            survivors = [nid for nid in cluster.node_ids if nid != leader]
            idx_cycle = 0
            while time.monotonic() < recovery_deadline:
                post_attempts += 1
                target = survivors[idx_cycle % len(survivors)]
                idx_cycle += 1
                resp = client.put(
                    "post_crash_probe",
                    f"recovered_{seed}",
                    seq=seq_post,
                    target_node=target,
                    retry=False,
                    deadline_s=0.45,
                    per_req_timeout=0.40,
                )
                if resp.ok:
                    first_post_ok_ts = time.monotonic()
                    new_leader_id = resp.leader_id
                    break
                # Follow redirect immediately if a survivor already knows the new leader
                if resp.status_code == 307 and isinstance(resp.body, dict):
                    lid = resp.body.get("leaderId")
                    if isinstance(lid, int) and lid in survivors:
                        resp2 = client.put(
                            "post_crash_probe",
                            f"recovered_{seed}",
                            seq=seq_post,
                            target_node=lid,
                            retry=False,
                            deadline_s=0.60,
                            per_req_timeout=0.55,
                        )
                        post_attempts += 1
                        if resp2.ok:
                            first_post_ok_ts = time.monotonic()
                            new_leader_id = resp2.leader_id
                            break
                time.sleep(0.025)

            st_post = cluster.get_all_statuses(node_ids=survivors)
            elec_post = sum_counter(st_post, "electionAttempts")
            failed_post = sum_counter(st_post, "failedRounds")

            if first_post_ok_ts is None:
                return {
                    "scenario": scenario,
                    "numNodes": num_nodes,
                    "policy": policy,
                    "seed": seed,
                    "success": False,
                    "timedOut": True,
                    "failureReason": "Failed to commit post-crash PUT within 12s",
                    "preCrashDMs": pre_d,
                    "recoveryMs": None,
                    "longestWriteGapMs": None,
                    "postAttempts": post_attempts,
                }

            recovery_ms = (first_post_ok_ts - t_kill) * 1000.0
            longest_gap_ms = (first_post_ok_ts - last_pre_ok) * 1000.0

            return {
                "scenario": scenario,
                "numNodes": num_nodes,
                "policy": policy,
                "seed": seed,
                "success": True,
                "timedOut": False,
                "failureReason": None,
                "killedLeader": leader,
                "newLeader": new_leader_id,
                "preCrashDMs": pre_d,
                "recoveryMs": round(recovery_ms, 2),
                "longestWriteGapMs": round(longest_gap_ms, 2),
                "postAttempts": post_attempts,
                "electionAttemptsDelta": max(0, elec_post - elec_pre),
                "failedRoundsDelta": max(0, failed_post - failed_pre),
            }
    except Exception as exc:
        return {
            "scenario": scenario,
            "numNodes": num_nodes,
            "policy": policy,
            "seed": seed,
            "success": False,
            "timedOut": False,
            "failureReason": str(exc),
        }


# ==============================================================================
# Scenario 3: Network Delay Step + Jitter + Loss (3-node)
# ==============================================================================


def run_network_jitter_trial(
    policy: str,
    seed: int,
    base_delay_ms: int = 70,
    jitter_ms: int = 60,
    loss_rate: float = 0.12,
    duration_s: float = 5.5,
) -> Dict[str, Any]:
    scenario = "network_jitter_3node"
    try:
        with RaftCluster(num_nodes=3, policy=policy, seed=seed, clean_data_on_close=True) as cluster:
            leader = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
            if leader is None:
                return {
                    "scenario": scenario,
                    "numNodes": 3,
                    "policy": policy,
                    "seed": seed,
                    "success": False,
                    "timedOut": True,
                    "failureReason": "No initial leader elected",
                }

            # Warmup so Adaptive settles to healthy floor BEFORE the delay step hits
            time.sleep(1.5)
            st_before = cluster.get_all_statuses()
            elec_before = sum_counter(st_before, "electionAttempts")
            failed_before = sum_counter(st_before, "failedRounds")
            term_before = max((int(st.get("term", 0)) for st in st_before.values() if st), default=0)
            prev_leader = current_leader_from_statuses(st_before)

            # Inject delay step + jitter + loss across all nodes
            cluster.set_cluster_network_faults(
                base_delay_ms=base_delay_ms,
                jitter_ms=jitter_ms,
                loss_rate=loss_rate,
                storage_stall_ms=0,
            )

            client = KvClient(cluster, client_id=f"jitter-{policy}-{seed}")
            client.known_leader_id = prev_leader

            put_latencies: List[float] = []
            writes_attempted = 0
            writes_succeeded = 0
            leader_changes = 0
            peak_d = 0.0
            max_f = 0

            stop_poll = threading.Event()

            def poller() -> None:
                nonlocal prev_leader, leader_changes, peak_d, max_f
                while not stop_poll.is_set():
                    sts = cluster.get_all_statuses(timeout=0.35)
                    cur_l = current_leader_from_statuses(sts)
                    if cur_l is not None and prev_leader is not None and cur_l != prev_leader:
                        leader_changes += 1
                    if cur_l is not None:
                        prev_leader = cur_l
                    d_val = max_field(sts, "estimateDMs")
                    if d_val > peak_d:
                        peak_d = d_val
                    f_val = int(max_field(sts, "failureStreak"))
                    if f_val > max_f:
                        max_f = f_val
                    stop_poll.wait(0.15)

            poll_t = threading.Thread(target=poller, daemon=True)
            poll_t.start()

            t_end = time.monotonic() + duration_s
            idx = 0
            while time.monotonic() < t_end:
                writes_attempted += 1
                resp = client.put(f"jk_{idx % 20}", f"jv_{idx}", deadline_s=1.8, per_req_timeout=1.2)
                if resp.ok:
                    writes_succeeded += 1
                    put_latencies.append(resp.latency_ms)
                idx += 1
                rem = t_end - time.monotonic()
                if rem > 0:
                    time.sleep(min(0.08, rem))

            stop_poll.set()
            poll_t.join(timeout=1.5)

            st_after = cluster.get_all_statuses()
            elec_after = sum_counter(st_after, "electionAttempts")
            failed_after = sum_counter(st_after, "failedRounds")
            term_after = max((int(st.get("term", 0)) for st in st_after.values() if st), default=0)

            false_suspicions = max(0, elec_after - elec_before)
            failed_rounds = max(0, failed_after - failed_before)
            term_delta = max(0, term_after - term_before)
            success_rate = (writes_succeeded / writes_attempted * 100.0) if writes_attempted else 0.0

            return {
                "scenario": scenario,
                "numNodes": 3,
                "policy": policy,
                "seed": seed,
                "success": True,
                "timedOut": writes_succeeded == 0,
                "failureReason": None if writes_succeeded > 0 else "Zero writes succeeded under jitter",
                "falseSuspicions": false_suspicions,
                "failedRounds": failed_rounds,
                "leaderChanges": leader_changes,
                "termDelta": term_delta,
                "writesAttempted": writes_attempted,
                "writesSucceeded": writes_succeeded,
                "writeSuccessRatePct": round(success_rate, 2),
                "putP50Ms": round(percentile(put_latencies, 50) or 0.0, 2) if put_latencies else None,
                "putP95Ms": round(percentile(put_latencies, 95) or 0.0, 2) if put_latencies else None,
                "peakDMs": round(peak_d, 2),
                "finalDMs": avg_follower_field(st_after, "estimateDMs"),
                "maxFailureStreak": max_f,
            }
    except Exception as exc:
        return {
            "scenario": scenario,
            "numNodes": 3,
            "policy": policy,
            "seed": seed,
            "success": False,
            "timedOut": False,
            "failureReason": str(exc),
        }


# ==============================================================================
# Scenario 4: Live Network Partition & Heal (3-node)
# ==============================================================================


def run_partition_heal_trial(
    policy: str, seed: int, partition_hold_s: float = 4.0
) -> Dict[str, Any]:
    scenario = "partition_heal_3node"
    try:
        with RaftCluster(num_nodes=3, policy=policy, seed=seed, clean_data_on_close=True) as cluster:
            leader = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
            if leader is None:
                return {
                    "scenario": scenario,
                    "numNodes": 3,
                    "policy": policy,
                    "seed": seed,
                    "success": False,
                    "timedOut": True,
                    "failureReason": "No initial leader elected",
                }

            time.sleep(1.8)
            st_pre = cluster.get_all_statuses()
            leader = current_leader_from_statuses(st_pre) or leader
            elec_pre = sum_counter(st_pre, "electionAttempts")
            failed_pre = sum_counter(st_pre, "failedRounds")

            maj_nodes = [nid for nid in cluster.node_ids if nid != leader]
            maj_client = KvClient(cluster, client_id=f"part-maj-{policy}-{seed}")
            min_client = KvClient(cluster, client_id=f"part-min-{policy}-{seed}")

            # Baseline write
            r0 = maj_client.put("p_init", "v0", deadline_s=3.0)
            if not r0.ok:
                raise RuntimeError(f"Pre-partition write failed: {r0.error}")

            # Symmetrically isolate leader
            t_part = time.monotonic()
            cluster.partition_node(leader)

            # Verify minority cannot commit (in parallel thread so it doesn't delay majority measurement!)
            minority_result: Dict[str, Any] = {"blocked": None, "status": None}

            def test_minority() -> None:
                rm = min_client.put(
                    "p_minority_illegal",
                    "nope",
                    target_node=leader,
                    retry=False,
                    deadline_s=2.0,
                    per_req_timeout=1.6,
                )
                minority_result["blocked"] = not rm.ok
                minority_result["status"] = rm.status_code

            min_t = threading.Thread(target=test_minority, daemon=True)
            min_t.start()

            # Measure majority client-visible recovery time
            maj_recovery_ms: Optional[float] = None
            seq_maj = maj_client.next_seq()
            deadline_maj = t_part + max(partition_hold_s, 6.0)
            cycle = 0
            while time.monotonic() < deadline_maj:
                target = maj_nodes[cycle % len(maj_nodes)]
                cycle += 1
                resp = maj_client.put(
                    "p_majority_ok",
                    f"maj_{seed}",
                    seq=seq_maj,
                    target_node=target,
                    retry=False,
                    deadline_s=0.45,
                    per_req_timeout=0.40,
                )
                if resp.ok:
                    maj_recovery_ms = (time.monotonic() - t_part) * 1000.0
                    break
                if resp.status_code == 307 and isinstance(resp.body, dict):
                    lid = resp.body.get("leaderId")
                    if isinstance(lid, int) and lid in maj_nodes:
                        resp2 = maj_client.put(
                            "p_majority_ok",
                            f"maj_{seed}",
                            seq=seq_maj,
                            target_node=lid,
                            retry=False,
                            deadline_s=0.60,
                            per_req_timeout=0.55,
                        )
                        if resp2.ok:
                            maj_recovery_ms = (time.monotonic() - t_part) * 1000.0
                            break
                time.sleep(0.025)

            min_t.join(timeout=3.0)

            # Hold partition until partition_hold_s elapsed from t_part
            rem_hold = (t_part + partition_hold_s) - time.monotonic()
            if rem_hold > 0:
                time.sleep(rem_hold)

            # Heal partition and measure post-heal convergence time
            t_heal = time.monotonic()
            cluster.heal_partition()
            converged = cluster.wait_for_convergence(timeout=10.0)
            heal_conv_ms = (time.monotonic() - t_heal) * 1000.0 if converged else None

            st_post = cluster.get_all_statuses()
            elec_post = sum_counter(st_post, "electionAttempts")
            failed_post = sum_counter(st_post, "failedRounds")

            ok_all = (
                maj_recovery_ms is not None
                and bool(minority_result.get("blocked"))
                and converged
            )
            return {
                "scenario": scenario,
                "numNodes": 3,
                "policy": policy,
                "seed": seed,
                "success": ok_all,
                "timedOut": (maj_recovery_ms is None or not converged),
                "failureReason": None if ok_all else (
                    f"maj_rec={maj_recovery_ms}, min_blocked={minority_result.get('blocked')}, conv={converged}"
                ),
                "isolatedLeader": leader,
                "majorityRecoveryMs": round(maj_recovery_ms, 2) if maj_recovery_ms is not None else None,
                "minorityBlocked": 1 if minority_result.get("blocked") else 0,
                "healConvergenceMs": round(heal_conv_ms, 2) if heal_conv_ms is not None else None,
                "electionAttemptsDelta": max(0, elec_post - elec_pre),
                "failedRoundsDelta": max(0, failed_post - failed_pre),
            }
    except Exception as exc:
        return {
            "scenario": scenario,
            "numNodes": 3,
            "policy": policy,
            "seed": seed,
            "success": False,
            "timedOut": False,
            "failureReason": str(exc),
        }


# ==============================================================================
# Scenario 5: Storage Stall + Combined Stress (3-node)
# ==============================================================================


def run_storage_stress_trial(
    policy: str,
    seed: int,
    storage_stall_ms: int = 100,
    base_delay_ms: int = 40,
    jitter_ms: int = 45,
    loss_rate: float = 0.08,
    duration_s: float = 5.0,
) -> Dict[str, Any]:
    scenario = "storage_stall_stress_3node"
    try:
        with RaftCluster(num_nodes=3, policy=policy, seed=seed, clean_data_on_close=True) as cluster:
            leader = cluster.wait_for_leader(timeout=10.0, require_committed_noop=True)
            if leader is None:
                return {
                    "scenario": scenario,
                    "numNodes": 3,
                    "policy": policy,
                    "seed": seed,
                    "success": False,
                    "timedOut": True,
                    "failureReason": "No initial leader elected",
                }

            time.sleep(1.5)
            st_before = cluster.get_all_statuses()
            elec_before = sum_counter(st_before, "electionAttempts")
            failed_before = sum_counter(st_before, "failedRounds")
            term_before = max((int(st.get("term", 0)) for st in st_before.values() if st), default=0)
            prev_leader = current_leader_from_statuses(st_before)

            # Inject storage stall (100ms fsync delay) + network jitter/loss
            cluster.set_cluster_network_faults(
                base_delay_ms=base_delay_ms,
                jitter_ms=jitter_ms,
                loss_rate=loss_rate,
                storage_stall_ms=storage_stall_ms,
            )

            client = KvClient(cluster, client_id=f"stress-{policy}-{seed}")
            client.known_leader_id = prev_leader

            put_latencies: List[float] = []
            writes_attempted = 0
            writes_succeeded = 0
            leader_changes = 0
            peak_d = 0.0
            max_f = 0

            stop_poll = threading.Event()

            def poller() -> None:
                nonlocal prev_leader, leader_changes, peak_d, max_f
                while not stop_poll.is_set():
                    sts = cluster.get_all_statuses(timeout=0.4)
                    cur_l = current_leader_from_statuses(sts)
                    if cur_l is not None and prev_leader is not None and cur_l != prev_leader:
                        leader_changes += 1
                    if cur_l is not None:
                        prev_leader = cur_l
                    d_val = max_field(sts, "estimateDMs")
                    if d_val > peak_d:
                        peak_d = d_val
                    f_val = int(max_field(sts, "failureStreak"))
                    if f_val > max_f:
                        max_f = f_val
                    stop_poll.wait(0.15)

            poll_t = threading.Thread(target=poller, daemon=True)
            poll_t.start()

            t_end = time.monotonic() + duration_s
            idx = 0
            while time.monotonic() < t_end:
                writes_attempted += 1
                resp = client.put(f"sk_{idx % 20}", f"sv_{idx}", deadline_s=2.2, per_req_timeout=1.5)
                if resp.ok:
                    writes_succeeded += 1
                    put_latencies.append(resp.latency_ms)
                idx += 1
                rem = t_end - time.monotonic()
                if rem > 0:
                    time.sleep(min(0.08, rem))

            stop_poll.set()
            poll_t.join(timeout=1.5)

            st_after = cluster.get_all_statuses()
            elec_after = sum_counter(st_after, "electionAttempts")
            failed_after = sum_counter(st_after, "failedRounds")
            term_after = max((int(st.get("term", 0)) for st in st_after.values() if st), default=0)
            wal_syncs = [
                float(st.get("walAvgSyncMs", 0.0))
                for st in st_after.values()
                if st and st.get("walAvgSyncMs") is not None
            ]
            success_rate = (writes_succeeded / writes_attempted * 100.0) if writes_attempted else 0.0

            return {
                "scenario": scenario,
                "numNodes": 3,
                "policy": policy,
                "seed": seed,
                "success": True,
                "timedOut": writes_succeeded == 0,
                "failureReason": None if writes_succeeded > 0 else "Zero writes succeeded under combined stress",
                "electionAttemptsDelta": max(0, elec_after - elec_before),
                "failedRoundsDelta": max(0, failed_after - failed_before),
                "leaderChanges": leader_changes,
                "termDelta": max(0, term_after - term_before),
                "writesAttempted": writes_attempted,
                "writesSucceeded": writes_succeeded,
                "writeSuccessRatePct": round(success_rate, 2),
                "putP50Ms": round(percentile(put_latencies, 50) or 0.0, 2) if put_latencies else None,
                "putP95Ms": round(percentile(put_latencies, 95) or 0.0, 2) if put_latencies else None,
                "walAvgSyncMs": round(statistics.mean(wal_syncs), 2) if wal_syncs else None,
                "peakDMs": round(peak_d, 2),
                "finalDMs": avg_follower_field(st_after, "estimateDMs"),
                "maxFailureStreak": max_f,
            }
    except Exception as exc:
        return {
            "scenario": scenario,
            "numNodes": 3,
            "policy": policy,
            "seed": seed,
            "success": False,
            "timedOut": False,
            "failureReason": str(exc),
        }


# ==============================================================================
# Adaptive D Time-Series Trace (for Fig 5)
# ==============================================================================


def collect_adaptive_d_trace(
    policies: Sequence[str] = ("STANDARD", "ADAPTIVE", "COMBINED"),
    seed: int = 9001,
) -> Dict[str, Any]:
    """
    Record a high-resolution (100ms) time-series trace of follower estimated D,
    EWMA mu, and dev across three phases:
      Phase 1 [0.0s - 2.5s]: Healthy network (0ms delay) -> Adaptive D decays from 500ms -> ~150ms
      Phase 2 [2.5s - 6.5s]: Delay step + jitter (base=80ms, jitter=50ms, loss=6%) -> Adaptive D rises rapidly
      Phase 3 [6.5s - 10.5s]: Return to healthy -> Adaptive D decays smoothly (capped 10%/heartbeat)
    """
    traces: Dict[str, List[Dict[str, Any]]] = {}
    phase_boundaries = {"delayStepStartSec": 2.5, "delayStepEndSec": 6.5, "totalSec": 10.5}

    for pol in policies:
        samples: List[Dict[str, Any]] = []
        for attempt in range(2):
            try:
                samples = []
                with RaftCluster(num_nodes=3, policy=pol, seed=seed, clean_data_on_close=True) as cluster:
                    leader = cluster.wait_for_leader(timeout=12.0, require_committed_noop=True)
                    if leader is None:
                        continue

                    t0 = time.monotonic()
                    phase_injected = False
                    phase_healed = False

                    while True:
                        t_rel = time.monotonic() - t0
                        if t_rel >= phase_boundaries["totalSec"]:
                            break

                        if t_rel >= phase_boundaries["delayStepStartSec"] and not phase_injected:
                            cluster.set_cluster_network_faults(
                                base_delay_ms=80, jitter_ms=50, loss_rate=0.06, storage_stall_ms=0
                            )
                            phase_injected = True
                        elif t_rel >= phase_boundaries["delayStepEndSec"] and not phase_healed:
                            cluster.clear_all_faults()
                            phase_healed = True

                        phase_name = (
                            "healthy_pre"
                            if not phase_injected
                            else ("delay_step" if not phase_healed else "healthy_post")
                        )
                        sts = cluster.get_all_statuses(timeout=0.3)
                        d_avg = avg_follower_field(sts, "estimateDMs")
                        mu_avg = avg_follower_field(sts, "muMs")
                        dev_avg = avg_follower_field(sts, "devMs")
                        cur_l = current_leader_from_statuses(sts)
                        cur_term = max((int(st.get("term", 0)) for st in sts.values() if st), default=0)
                        elec_tot = sum_counter(sts, "electionAttempts")
                        fail_tot = sum_counter(sts, "failedRounds")

                        samples.append(
                            {
                                "tSec": round(t_rel, 3),
                                "phase": phase_name,
                                "followerAvgDMs": d_avg,
                                "followerAvgMuMs": mu_avg,
                                "followerAvgDevMs": dev_avg,
                                "leaderId": cur_l,
                                "term": cur_term,
                                "electionAttemptsTotal": elec_tot,
                                "failedRoundsTotal": fail_tot,
                            }
                        )
                        time.sleep(0.10)
                if samples:
                    break
            except Exception as exc:
                print(f"  [trace] {pol:11s} attempt {attempt + 1} failed: {exc}", flush=True)
                time.sleep(0.5)

        traces[pol] = samples
        print(f"  [trace] {pol:11s}: collected {len(samples)} samples", flush=True)

    return {
        "seed": seed,
        "phases": phase_boundaries,
        "faultConfig": {"baseDelayMs": 80, "jitterMs": 50, "lossRate": 0.06},
        "traces": traces,
    }


# ==============================================================================
# Aggregation & Persistence
# ==============================================================================

SCENARIO_METRICS: Dict[str, List[str]] = {
    "healthy_3node": [
        "throughputOpsPerSec",
        "allP50Ms",
        "allP95Ms",
        "putP50Ms",
        "putP95Ms",
        "getP50Ms",
        "getP95Ms",
        "unexpectedElections",
        "walAvgSyncMs",
        "finalDMs",
    ],
    "healthy_5node": [
        "throughputOpsPerSec",
        "allP50Ms",
        "allP95Ms",
        "putP50Ms",
        "putP95Ms",
        "getP50Ms",
        "getP95Ms",
        "unexpectedElections",
        "walAvgSyncMs",
        "finalDMs",
    ],
    "leader_crash_3node": [
        "recoveryMs",
        "longestWriteGapMs",
        "preCrashDMs",
        "electionAttemptsDelta",
        "failedRoundsDelta",
    ],
    "leader_crash_5node": [
        "recoveryMs",
        "longestWriteGapMs",
        "preCrashDMs",
        "electionAttemptsDelta",
        "failedRoundsDelta",
    ],
    "network_jitter_3node": [
        "falseSuspicions",
        "failedRounds",
        "leaderChanges",
        "termDelta",
        "writeSuccessRatePct",
        "putP50Ms",
        "putP95Ms",
        "peakDMs",
        "finalDMs",
    ],
    "partition_heal_3node": [
        "majorityRecoveryMs",
        "healConvergenceMs",
        "minorityBlocked",
        "electionAttemptsDelta",
        "failedRoundsDelta",
    ],
    "storage_stall_stress_3node": [
        "electionAttemptsDelta",
        "failedRoundsDelta",
        "leaderChanges",
        "writeSuccessRatePct",
        "putP50Ms",
        "putP95Ms",
        "walAvgSyncMs",
        "peakDMs",
        "maxFailureStreak",
    ],
}


def aggregate_trials(trials: List[Dict[str, Any]], policies: Sequence[str]) -> Dict[str, Any]:
    grouped: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    for tr in trials:
        sc = tr["scenario"]
        pol = tr["policy"]
        grouped.setdefault(sc, {}).setdefault(pol, []).append(tr)

    summary: Dict[str, Any] = {}
    for sc, pol_map in grouped.items():
        summary[sc] = {}
        metric_keys = SCENARIO_METRICS.get(sc, [])
        for pol in policies:
            rows = pol_map.get(pol, [])
            if not rows:
                continue
            total = len(rows)
            succeeded = sum(1 for r in rows if r.get("success"))
            timed_out = sum(1 for r in rows if r.get("timedOut"))
            failed = total - succeeded

            metrics_stats = {}
            for mk in metric_keys:
                vals = [r.get(mk) for r in rows if mk in r and r.get(mk) is not None]
                metrics_stats[mk] = summarize_metric(vals)

            summary[sc][pol] = {
                "trialsTotal": total,
                "trialsSucceeded": succeeded,
                "trialsFailed": failed,
                "trialsTimedOut": timed_out,
                "metrics": metrics_stats,
            }
    return summary


def write_summary_csv(summary: Dict[str, Any], csv_path: Path) -> None:
    fieldnames = [
        "scenario",
        "policy",
        "trials_total",
        "trials_succeeded",
        "trials_failed",
        "trials_timed_out",
        "metric",
        "n",
        "mean",
        "sd",
        "median",
        "iqr",
        "p95",
        "min",
        "max",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as fp:
        writer = csv.DictWriter(fp, fieldnames=fieldnames)
        writer.writeheader()
        for sc, pol_map in summary.items():
            for pol, entry in pol_map.items():
                for mk, stats in entry["metrics"].items():
                    writer.writerow(
                        {
                            "scenario": sc,
                            "policy": pol,
                            "trials_total": entry["trialsTotal"],
                            "trials_succeeded": entry["trialsSucceeded"],
                            "trials_failed": entry["trialsFailed"],
                            "trials_timed_out": entry["trialsTimedOut"],
                            "metric": mk,
                            "n": stats["n"],
                            "mean": stats["mean"],
                            "sd": stats["sd"],
                            "median": stats["median"],
                            "iqr": stats["iqr"],
                            "p95": stats["p95"],
                            "min": stats["min"],
                            "max": stats["max"],
                        }
                    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Review 3 Controlled Multi-Seed Raft Benchmark Suite")
    parser.add_argument(
        "--policies",
        nargs="+",
        default=list(ALL_POLICIES),
        help="Policies to benchmark",
    )
    parser.add_argument("--seeds-healthy-3", type=int, default=3)
    parser.add_argument("--seeds-healthy-5", type=int, default=2)
    parser.add_argument("--seeds-crash-3", type=int, default=5)
    parser.add_argument("--seeds-crash-5", type=int, default=3)
    parser.add_argument("--seeds-jitter", type=int, default=3)
    parser.add_argument("--seeds-partition", type=int, default=3)
    parser.add_argument("--seeds-stress", type=int, default=3)
    parser.add_argument("--out-dir", type=Path, default=EVIDENCE_DIR)
    args = parser.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    policies = list(args.policies)
    trials: List[Dict[str, Any]] = []
    t_all = time.monotonic()

    print("=== Review 3 Raft KV Store Fault-Injection Benchmark Suite ===", flush=True)
    print(f"Policies: {policies}", flush=True)

    def save_checkpoint(adaptive_trace_obj: Optional[Dict[str, Any]] = None) -> None:
        total_s = round(time.monotonic() - t_all, 2)
        summ = aggregate_trials(trials, policies)
        meta_obj = {
            "timestampUtc": datetime.now(timezone.utc).isoformat(),
            "totalDurationSec": total_s,
            "platform": platform.platform(),
            "pythonVersion": platform.python_version(),
            "javaVersion": detect_java_version(),
            "policies": policies,
            "seedCounts": {
                "healthy_3node": args.seeds_healthy_3,
                "healthy_5node": args.seeds_healthy_5,
                "leader_crash_3node": args.seeds_crash_3,
                "leader_crash_5node": args.seeds_crash_5,
                "network_jitter_3node": args.seeds_jitter,
                "partition_heal_3node": args.seeds_partition,
                "storage_stall_stress_3node": args.seeds_stress,
            },
            "totalTrials": len(trials),
        }
        (args.out_dir / "benchmark-raw.json").write_text(
            json.dumps(
                {"metadata": meta_obj, "trials": trials, "adaptiveDTrace": adaptive_trace_obj or {}},
                indent=2,
            ),
            encoding="utf-8",
        )
        (args.out_dir / "benchmark-summary.json").write_text(
            json.dumps({"metadata": meta_obj, "summary": summ}, indent=2),
            encoding="utf-8",
        )
        write_summary_csv(summ, args.out_dir / "benchmark-summary.csv")

    # 1. Healthy Cluster (3-node & 5-node)
    print("\n[Scenario 1a] Healthy 3-Node Cluster", flush=True)
    for s_idx in range(args.seeds_healthy_3):
        seed = 1101 + s_idx * 17
        for pol in policies:
            tr = run_healthy_trial(3, pol, seed, window_s=2.2)
            trials.append(tr)
            print(
                f"  healthy_3node {pol:11s} seed={seed}: ok={tr['success']} "
                f"tput={tr.get('throughputOpsPerSec')} ops/s putP50={tr.get('putP50Ms')}ms "
                f"getP50={tr.get('getP50Ms')}ms elec={tr.get('unexpectedElections')}",
                flush=True,
            )

    print("\n[Scenario 1b] Healthy 5-Node Cluster", flush=True)
    for s_idx in range(args.seeds_healthy_5):
        seed = 1501 + s_idx * 17
        for pol in policies:
            tr = run_healthy_trial(5, pol, seed, window_s=2.2)
            trials.append(tr)
            print(
                f"  healthy_5node {pol:11s} seed={seed}: ok={tr['success']} "
                f"tput={tr.get('throughputOpsPerSec')} ops/s putP50={tr.get('putP50Ms')}ms "
                f"getP50={tr.get('getP50Ms')}ms elec={tr.get('unexpectedElections')}",
                flush=True,
            )
    save_checkpoint()

    # 2. Leader Crash Recovery (3-node & 5-node)
    print("\n[Scenario 2a] Leader Crash Recovery (3-Node)", flush=True)
    for s_idx in range(args.seeds_crash_3):
        seed = 2101 + s_idx * 23
        for pol in policies:
            tr = run_leader_crash_trial(3, pol, seed)
            trials.append(tr)
            print(
                f"  crash_3node   {pol:11s} seed={seed}: ok={tr['success']} "
                f"rec={tr.get('recoveryMs')}ms gap={tr.get('longestWriteGapMs')}ms "
                f"preD={tr.get('preCrashDMs')}ms",
                flush=True,
            )

    print("\n[Scenario 2b] Leader Crash Recovery (5-Node)", flush=True)
    for s_idx in range(args.seeds_crash_5):
        seed = 2501 + s_idx * 23
        for pol in policies:
            tr = run_leader_crash_trial(5, pol, seed)
            trials.append(tr)
            print(
                f"  crash_5node   {pol:11s} seed={seed}: ok={tr['success']} "
                f"rec={tr.get('recoveryMs')}ms gap={tr.get('longestWriteGapMs')}ms "
                f"preD={tr.get('preCrashDMs')}ms",
                flush=True,
            )
    save_checkpoint()

    # 3. Network Delay Step + Jitter + Loss (3-node)
    print("\n[Scenario 3] Network Delay Step + Jitter + Loss (base=70ms, jitter=60ms, loss=12%)", flush=True)
    for s_idx in range(args.seeds_jitter):
        seed = 3101 + s_idx * 29
        for pol in policies:
            tr = run_network_jitter_trial(pol, seed, base_delay_ms=70, jitter_ms=60, loss_rate=0.12, duration_s=5.0)
            trials.append(tr)
            print(
                f"  jitter_3node  {pol:11s} seed={seed}: susp={tr.get('falseSuspicions')} "
                f"failedR={tr.get('failedRounds')} lChg={tr.get('leaderChanges')} "
                f"okRate={tr.get('writeSuccessRatePct')}% peakD={tr.get('peakDMs')}ms",
                flush=True,
            )
    save_checkpoint()

    # 4. Live Network Partition & Heal (3-node)
    print("\n[Scenario 4] Live Network Partition & Heal (4.0s isolation)", flush=True)
    for s_idx in range(args.seeds_partition):
        seed = 4101 + s_idx * 31
        for pol in policies:
            tr = run_partition_heal_trial(pol, seed, partition_hold_s=4.0)
            trials.append(tr)
            print(
                f"  part_3node    {pol:11s} seed={seed}: ok={tr['success']} "
                f"majRec={tr.get('majorityRecoveryMs')}ms minBlk={tr.get('minorityBlocked')} "
                f"healConv={tr.get('healConvergenceMs')}ms",
                flush=True,
            )
    save_checkpoint()

    # 5. Storage Stall + Combined Stress (3-node)
    print("\n[Scenario 5] Storage Stall (100ms) + Network Jitter Stress", flush=True)
    for s_idx in range(args.seeds_stress):
        seed = 5101 + s_idx * 37
        for pol in policies:
            tr = run_storage_stress_trial(
                pol, seed, storage_stall_ms=100, base_delay_ms=40, jitter_ms=45, loss_rate=0.08, duration_s=4.5
            )
            trials.append(tr)
            print(
                f"  stress_3node  {pol:11s} seed={seed}: elec={tr.get('electionAttemptsDelta')} "
                f"failedR={tr.get('failedRoundsDelta')} lChg={tr.get('leaderChanges')} "
                f"okRate={tr.get('writeSuccessRatePct')}% putP50={tr.get('putP50Ms')}ms",
                flush=True,
            )
    save_checkpoint()

    # 6. High-Resolution Adaptive D Delay-Step Trace
    print("\n[Trace] Adaptive D Delay-Step Time-Series Trace", flush=True)
    trace_pols = [p for p in ("STANDARD", "ADAPTIVE", "COMBINED") if p in policies]
    adaptive_trace = collect_adaptive_d_trace(policies=trace_pols, seed=9001)

    total_sec = round(time.monotonic() - t_all, 2)
    summary = aggregate_trials(trials, policies)

    meta = {
        "timestampUtc": datetime.now(timezone.utc).isoformat(),
        "totalDurationSec": total_sec,
        "platform": platform.platform(),
        "pythonVersion": platform.python_version(),
        "javaVersion": detect_java_version(),
        "policies": policies,
        "seedCounts": {
            "healthy_3node": args.seeds_healthy_3,
            "healthy_5node": args.seeds_healthy_5,
            "leader_crash_3node": args.seeds_crash_3,
            "leader_crash_5node": args.seeds_crash_5,
            "network_jitter_3node": args.seeds_jitter,
            "partition_heal_3node": args.seeds_partition,
            "storage_stall_stress_3node": args.seeds_stress,
        },
        "totalTrials": len(trials),
    }

    raw_doc = {
        "metadata": meta,
        "trials": trials,
        "adaptiveDTrace": adaptive_trace,
    }
    summary_doc = {
        "metadata": meta,
        "summary": summary,
    }

    raw_path = args.out_dir / "benchmark-raw.json"
    summary_json_path = args.out_dir / "benchmark-summary.json"
    summary_csv_path = args.out_dir / "benchmark-summary.csv"

    raw_path.write_text(json.dumps(raw_doc, indent=2), encoding="utf-8")
    summary_json_path.write_text(json.dumps(summary_doc, indent=2), encoding="utf-8")
    write_summary_csv(summary, summary_csv_path)

    print(f"\n=== Benchmark Suite Complete ({total_sec:.1f}s, {len(trials)} trials) ===", flush=True)
    print(f"Saved: {raw_path}", flush=True)
    print(f"Saved: {summary_json_path}", flush=True)
    print(f"Saved: {summary_csv_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
