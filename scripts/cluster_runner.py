#!/usr/bin/env python3
"""
Reusable Raft cluster lifecycle manager, fault controller, and KV HTTP client
for Review 3 correctness verification and fault-injection benchmarks.

Uses Python 3 standard library only (zero external dependencies).
"""

from __future__ import annotations

import atexit
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

REVIEW3_ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = REVIEW3_ROOT / "out"
EVIDENCE_DIR = REVIEW3_ROOT / "evidence"
PLOTS_DIR = EVIDENCE_DIR / "plots"

ALL_POLICIES = ("STANDARD", "A_CANONICAL", "ADAPTIVE", "BACKOFF", "COMBINED")
CORE_FOUR_POLICIES = ("STANDARD", "ADAPTIVE", "BACKOFF", "COMBINED")

_ACTIVE_CLUSTERS: List["RaftCluster"] = []


def _cleanup_active_clusters() -> None:
    for cluster in list(_ACTIVE_CLUSTERS):
        try:
            cluster.stop_all(clean_data=False)
        except Exception:
            pass


atexit.register(_cleanup_active_clusters)


def resolve_java_exe() -> str:
    """Resolve direct JDK java.exe (avoiding Oracle javapath shim wrappers on Windows)."""
    if os.name == "nt":
        java_home = os.environ.get("JAVA_HOME")
        if java_home:
            cand = Path(java_home) / "bin" / "java.exe"
            if cand.exists():
                return str(cand)
        java_root = Path(r"C:\Program Files\Java")
        if java_root.exists():
            jdks = sorted(java_root.glob("jdk-*"), reverse=True)
            for jdk in jdks:
                cand = jdk / "bin" / "java.exe"
                if cand.exists():
                    return str(cand)
    return shutil.which("java") or "java"


JAVA_EXE = resolve_java_exe()


def is_port_free(port: int, host: str = "127.0.0.1") -> bool:
    """Return True if TCP port can be bound exclusively on host (fast, <1ms on Windows)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as binder:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            try:
                binder.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            except OSError:
                pass
        try:
            binder.bind((host, port))
            return True
        except OSError:
            return False


def check_ports_free(ports: Sequence[int], host: str = "127.0.0.1") -> List[int]:
    """Return list of busy ports from `ports`."""
    return [p for p in ports if not is_port_free(p, host=host)]


def find_free_port_block(
    count: int,
    start_port: int = 19401,
    max_port: int = 29000,
    host: str = "127.0.0.1",
) -> List[int]:
    """Find `count` contiguous free TCP ports starting at `start_port`."""
    port = start_port
    while port + count <= max_port:
        candidate = list(range(port, port + count))
        if not check_ports_free(candidate, host=host):
            return candidate
        port += count + 1
    raise RuntimeError(f"Could not find {count} free ports between {start_port} and {max_port}")


def kill_process_tree(proc: subprocess.Popen[Any]) -> None:
    """Force-terminate a subprocess and its process tree cleanly on Windows/POSIX."""
    if proc is None:
        return
    if proc.poll() is None:
        if os.name == "nt":
            try:
                subprocess.run(
                    ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                    check=False,
                )
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        else:
            try:
                proc.kill()
            except Exception:
                pass
        try:
            proc.wait(timeout=3.0)
        except Exception:
            pass


def http_json_request(
    port: int,
    method: str,
    path: str,
    body: Optional[bytes] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 2.0,
    host: str = "127.0.0.1",
) -> Tuple[int, Optional[Dict[str, Any]], str]:
    """
    Execute a single HTTP request against 127.0.0.1:<port>.
    Returns (status_code, parsed_json_or_none, raw_text).
    Raises OSError / http.client.HTTPException / TimeoutError on transport failure.
    """
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        req_headers = {"Connection": "close"}
        if headers:
            req_headers.update(headers)
        conn.request(method, path, body=body, headers=req_headers)
        resp = conn.getresponse()
        raw_bytes = resp.read()
        raw_text = raw_bytes.decode("utf-8", errors="replace")
        parsed = None
        if raw_text.strip():
            try:
                parsed = json.loads(raw_text)
            except json.JSONDecodeError:
                parsed = None
        return resp.status, parsed, raw_text
    finally:
        try:
            conn.close()
        except Exception:
            pass


@dataclass
class KvResponse:
    ok: bool
    status_code: int
    body: Optional[Dict[str, Any]]
    latency_ms: float
    attempts: int
    timed_out: bool = False
    error: Optional[str] = None
    leader_id: Optional[int] = None
    raw_text: str = ""


class RaftCluster:
    """Manages a local 3-node or 5-node Java RaftMain cluster."""

    def __init__(
        self,
        num_nodes: int = 3,
        policy: str = "STANDARD",
        seed: int = 1001,
        base_port: Optional[int] = None,
        data_root: Optional[Path] = None,
        out_dir: Path = OUT_DIR,
        extra_args: Optional[Sequence[str]] = None,
        clean_data_on_close: bool = True,
    ) -> None:
        if num_nodes not in (3, 5):
            raise ValueError(f"num_nodes must be 3 or 5, got {num_nodes}")
        self.num_nodes = num_nodes
        self.policy = policy
        self.seed = seed
        self.out_dir = Path(out_dir)
        self.extra_args = list(extra_args or [])
        self.clean_data_on_close = clean_data_on_close

        if base_port is not None:
            ports = [base_port + i for i in range(num_nodes)]
            busy = check_ports_free(ports)
            if busy:
                raise RuntimeError(
                    f"Refusing to start cluster or touch data dirs: ports already in use: {busy}"
                )
        else:
            ports = find_free_port_block(num_nodes, start_port=19401)

        self.node_ids: List[int] = list(range(1, num_nodes + 1))
        self.ports: Dict[int, int] = {nid: ports[idx] for idx, nid in enumerate(self.node_ids)}
        self.port_to_id: Dict[int, int] = {p: nid for nid, p in self.ports.items()}

        # Only create/clear temp data directories AFTER ports are verified free.
        self._owns_temp_root = data_root is None
        if data_root is None:
            self.data_root = Path(
                tempfile.mkdtemp(prefix=f"raft_r3_{policy.lower()}_n{num_nodes}_s{seed}_")
            )
        else:
            self.data_root = Path(data_root)
            if self.data_root.exists():
                shutil.rmtree(self.data_root)
            self.data_root.mkdir(parents=True, exist_ok=True)

        self.node_dirs: Dict[int, Path] = {}
        for nid in self.node_ids:
            ndir = self.data_root / f"node{nid}"
            ndir.mkdir(parents=True, exist_ok=True)
            self.node_dirs[nid] = ndir

        self.procs: Dict[int, subprocess.Popen[Any]] = {}
        self._log_handles: Dict[int, Any] = {}
        self._fault_state: Dict[int, Dict[str, Any]] = {
            nid: {
                "dropPeers": [],
                "baseDelayMs": 0,
                "jitterMs": 0,
                "lossRate": 0.0,
                "storageStallMs": 0,
            }
            for nid in self.node_ids
        }
        _ACTIVE_CLUSTERS.append(self)

    def __enter__(self) -> "RaftCluster":
        try:
            self.start_all()
            return self
        except Exception:
            self.stop_all(clean_data=self.clean_data_on_close)
            raise

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop_all(clean_data=self.clean_data_on_close)

    def peers_spec(self, node_id: int) -> str:
        # Include all cluster members (id:port,...); RaftConfig handles full-cluster peer maps.
        return ",".join(f"{nid}:{self.ports[nid]}" for nid in self.node_ids)

    def build_command(self, node_id: int) -> List[str]:
        node_seed = self.seed * 31 + node_id
        cmd = [
            JAVA_EXE,
            "-Xms32m",
            "-Xmx96m",
            "-XX:+UseSerialGC",
            f"-Djdk.net.unixdomain.tmpdir={self.out_dir}",
            "-cp",
            str(self.out_dir),
            "RaftMain",
            "--id",
            str(node_id),
            "--port",
            str(self.ports[node_id]),
            "--peers",
            self.peers_spec(node_id),
            "--data",
            str(self.node_dirs[node_id]),
            "--policy",
            self.policy,
            "--seed",
            str(node_seed),
        ]
        cmd.extend(self.extra_args)
        return cmd

    def start_node(self, node_id: int, wait_ready_s: float = 12.0) -> None:
        if node_id in self.procs and self.procs[node_id].poll() is None:
            return
        if not is_port_free(self.ports[node_id]):
            raise RuntimeError(
                f"Cannot start node {node_id}: port {self.ports[node_id]} is still busy"
            )
        log_path = self.data_root / f"node{node_id}.log"
        log_fp = open(log_path, "ab")
        self._log_handles[node_id] = log_fp
        cmd = self.build_command(node_id)
        creationflags = 0
        if os.name == "nt":
            creationflags = subprocess.CREATE_NEW_PROCESS_GROUP
        proc = subprocess.Popen(
            cmd,
            cwd=str(REVIEW3_ROOT),
            stdout=log_fp,
            stderr=subprocess.STDOUT,
            creationflags=creationflags,
        )
        self.procs[node_id] = proc
        if wait_ready_s > 0:
            self.wait_node_up(node_id, timeout=wait_ready_s)

    def start_all(self, wait_ready_s: float = 15.0) -> None:
        for nid in self.node_ids:
            self.start_node(nid, wait_ready_s=0.0)
        deadline = time.monotonic() + wait_ready_s
        for nid in self.node_ids:
            rem = max(0.2, deadline - time.monotonic())
            self.wait_node_up(nid, timeout=rem)

    def wait_node_up(self, node_id: int, timeout: float = 5.0) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        last_err: Optional[str] = None
        while time.monotonic() < deadline:
            proc = self.procs.get(node_id)
            if proc is not None and proc.poll() is not None:
                tail = self.read_node_log_tail(node_id, max_chars=800)
                raise RuntimeError(
                    f"Node {node_id} exited prematurely with code {proc.returncode}.\nLog tail:\n{tail}"
                )
            st = self.get_status(node_id, timeout=0.4)
            if st is not None:
                return st
            time.sleep(0.05)
        tail = self.read_node_log_tail(node_id, max_chars=800)
        raise RuntimeError(
            f"Node {node_id} on port {self.ports[node_id]} did not become ready within {timeout}s. "
            f"Last err={last_err}\nLog tail:\n{tail}"
        )

    def kill_node(
        self, node_id: int, wait_port_free_s: float = 2.0, fast_crash: bool = False
    ) -> None:
        proc = self.procs.pop(node_id, None)
        if proc is not None:
            if fast_crash:
                try:
                    proc.kill()
                except Exception:
                    pass
                try:
                    proc.wait(timeout=2.0)
                except Exception:
                    kill_process_tree(proc)
            else:
                kill_process_tree(proc)
        fp = self._log_handles.pop(node_id, None)
        if fp is not None:
            try:
                fp.close()
            except Exception:
                pass
        if wait_port_free_s > 0:
            deadline = time.monotonic() + wait_port_free_s
            while time.monotonic() < deadline:
                if is_port_free(self.ports[node_id]):
                    return
                time.sleep(0.03)

    def restart_node(self, node_id: int, wait_ready_s: float = 5.0) -> None:
        self.kill_node(node_id)
        # Preserve node data directory!
        self._fault_state[node_id] = {
            "dropPeers": [],
            "baseDelayMs": 0,
            "jitterMs": 0,
            "lossRate": 0.0,
            "storageStallMs": 0,
        }
        self.start_node(node_id, wait_ready_s=wait_ready_s)

    def stop_all(self, clean_data: bool = False) -> None:
        procs_snapshot = list(self.procs.items())
        self.procs.clear()
        for _, proc in procs_snapshot:
            if proc.poll() is None:
                try:
                    proc.kill()
                except Exception:
                    pass
        for _, proc in procs_snapshot:
            try:
                proc.wait(timeout=1.5)
            except Exception:
                kill_process_tree(proc)
        for nid, fp in list(self._log_handles.items()):
            try:
                fp.close()
            except Exception:
                pass
            self._log_handles.pop(nid, None)
        # Wait briefly for all ports to release
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if not check_ports_free(list(self.ports.values())):
                break
            time.sleep(0.03)
        if clean_data and self.data_root.exists():
            try:
                shutil.rmtree(self.data_root, ignore_errors=True)
            except Exception:
                pass
        if self in _ACTIVE_CLUSTERS:
            _ACTIVE_CLUSTERS.remove(self)

    def is_node_running(self, node_id: int) -> bool:
        proc = self.procs.get(node_id)
        return proc is not None and proc.poll() is None

    def running_node_ids(self) -> List[int]:
        return [nid for nid in self.node_ids if self.is_node_running(nid)]

    def read_node_log_tail(self, node_id: int, max_chars: int = 1200) -> str:
        log_path = self.data_root / f"node{node_id}.log"
        if not log_path.exists():
            return ""
        try:
            text = log_path.read_text(encoding="utf-8", errors="replace")
            return text[-max_chars:]
        except Exception:
            return ""

    # -------- Status & Diagnostics --------

    def get_status(self, node_id: int, timeout: float = 0.8) -> Optional[Dict[str, Any]]:
        try:
            code, parsed, _ = http_json_request(
                self.ports[node_id], "GET", "/status", timeout=timeout
            )
            if code == 200 and isinstance(parsed, dict):
                return parsed
        except Exception:
            return None
        return None

    def get_all_statuses(
        self, node_ids: Optional[Iterable[int]] = None, timeout: float = 0.8
    ) -> Dict[int, Optional[Dict[str, Any]]]:
        ids = list(node_ids) if node_ids is not None else self.node_ids
        return {nid: self.get_status(nid, timeout=timeout) for nid in ids}

    def get_kv_dump(self, node_id: int, timeout: float = 1.5) -> Optional[Dict[str, Any]]:
        try:
            code, parsed, _ = http_json_request(
                self.ports[node_id], "GET", "/kv-dump", timeout=timeout
            )
            if code == 200 and isinstance(parsed, dict):
                return parsed
        except Exception:
            return None
        return None

    def wait_for_leader(
        self,
        timeout: float = 10.0,
        exclude_nodes: Optional[Iterable[int]] = None,
        min_term: int = 0,
        require_committed_noop: bool = True,
    ) -> Optional[int]:
        excluded = set(exclude_nodes or [])
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            candidates: List[Tuple[int, int]] = []
            for nid in self.node_ids:
                if nid in excluded or not self.is_node_running(nid):
                    continue
                st = self.get_status(nid, timeout=0.5)
                if not st:
                    continue
                if st.get("role") == "LEADER" and int(st.get("term", 0)) >= min_term:
                    if not require_committed_noop or int(st.get("commitIndex", 0)) >= 1:
                        candidates.append((int(st.get("term", 0)), nid))
            if candidates:
                candidates.sort(reverse=True)
                return candidates[0][1]
            time.sleep(0.06)
        return None

    def wait_for_convergence(
        self,
        node_ids: Optional[Sequence[int]] = None,
        min_commit_index: Optional[int] = None,
        timeout: float = 10.0,
    ) -> bool:
        ids = list(node_ids) if node_ids is not None else self.running_node_ids()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            statuses = [self.get_status(nid, timeout=0.6) for nid in ids]
            if any(st is None for st in statuses):
                time.sleep(0.08)
                continue
            terms = {int(st["term"]) for st in statuses if st is not None}
            commits = {int(st["commitIndex"]) for st in statuses if st is not None}
            applied_ok = all(
                int(st["lastApplied"]) == int(st["commitIndex"])
                for st in statuses
                if st is not None
            )
            if len(terms) == 1 and len(commits) == 1 and applied_ok:
                c_idx = next(iter(commits))
                if min_commit_index is None or c_idx >= min_commit_index:
                    dumps = [self.get_kv_dump(nid, timeout=1.0) for nid in ids]
                    if all(d is not None for d in dumps):
                        kv_maps = [d.get("kv", {}) for d in dumps if d is not None]
                        if all(m == kv_maps[0] for m in kv_maps):
                            return True
            time.sleep(0.08)
        return False

    # -------- Fault Injection --------

    def set_faults(
        self,
        node_id: int,
        drop_peers: Optional[Sequence[int]] = None,
        base_delay_ms: Optional[int] = None,
        jitter_ms: Optional[int] = None,
        loss_rate: Optional[float] = None,
        storage_stall_ms: Optional[int] = None,
        timeout: float = 1.5,
    ) -> bool:
        cfg = dict(self._fault_state[node_id])
        if drop_peers is not None:
            cfg["dropPeers"] = sorted(set(int(p) for p in drop_peers))
        if base_delay_ms is not None:
            cfg["baseDelayMs"] = int(base_delay_ms)
        if jitter_ms is not None:
            cfg["jitterMs"] = int(jitter_ms)
        if loss_rate is not None:
            cfg["lossRate"] = float(loss_rate)
        if storage_stall_ms is not None:
            cfg["storageStallMs"] = int(storage_stall_ms)

        payload = json.dumps(cfg).encode("utf-8")
        try:
            code, _, _ = http_json_request(
                self.ports[node_id],
                "POST",
                "/admin/faults",
                body=payload,
                headers={"Content-Type": "application/json"},
                timeout=timeout,
            )
            if code == 200:
                self._fault_state[node_id] = cfg
                return True
        except Exception:
            return False
        return False

    def clear_all_faults(self) -> None:
        for nid in self.running_node_ids():
            self.set_faults(
                nid,
                drop_peers=[],
                base_delay_ms=0,
                jitter_ms=0,
                loss_rate=0.0,
                storage_stall_ms=0,
            )

    def partition_node(self, isolated_id: int) -> None:
        """Symmetrically isolate `isolated_id` from all other nodes."""
        others = [nid for nid in self.node_ids if nid != isolated_id]
        if self.is_node_running(isolated_id):
            self.set_faults(isolated_id, drop_peers=others)
        for nid in others:
            if self.is_node_running(nid):
                existing = set(self._fault_state[nid]["dropPeers"])
                existing.add(isolated_id)
                self.set_faults(nid, drop_peers=sorted(existing))

    def heal_partition(self) -> None:
        """Clear peer drop lists on all running nodes."""
        for nid in self.running_node_ids():
            self.set_faults(nid, drop_peers=[])

    def set_cluster_network_faults(
        self,
        base_delay_ms: int = 0,
        jitter_ms: int = 0,
        loss_rate: float = 0.0,
        storage_stall_ms: int = 0,
        node_ids: Optional[Sequence[int]] = None,
    ) -> None:
        targets = list(node_ids) if node_ids is not None else self.running_node_ids()
        for nid in targets:
            self.set_faults(
                nid,
                base_delay_ms=base_delay_ms,
                jitter_ms=jitter_ms,
                loss_rate=loss_rate,
                storage_stall_ms=storage_stall_ms,
            )


class KvClient:
    """Raft KV HTTP client supporting clientId/seq idempotency and 307 redirects."""

    def __init__(self, cluster: RaftCluster, client_id: str = "client-1") -> None:
        self.cluster = cluster
        self.client_id = client_id
        self._seq = 0
        self.known_leader_id: Optional[int] = None

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def put(
        self,
        key: str,
        value: str,
        client_id: Optional[str] = None,
        seq: Optional[int] = None,
        target_node: Optional[int] = None,
        deadline_s: float = 5.0,
        retry: bool = True,
        per_req_timeout: float = 2.0,
    ) -> KvResponse:
        return self.request(
            "PUT",
            key,
            value=value,
            client_id=client_id,
            seq=seq,
            target_node=target_node,
            deadline_s=deadline_s,
            retry=retry,
            per_req_timeout=per_req_timeout,
        )

    def get(
        self,
        key: str,
        client_id: Optional[str] = None,
        seq: Optional[int] = None,
        target_node: Optional[int] = None,
        deadline_s: float = 5.0,
        retry: bool = True,
        per_req_timeout: float = 2.0,
    ) -> KvResponse:
        return self.request(
            "GET",
            key,
            value=None,
            client_id=client_id,
            seq=seq,
            target_node=target_node,
            deadline_s=deadline_s,
            retry=retry,
            per_req_timeout=per_req_timeout,
        )

    def delete(
        self,
        key: str,
        client_id: Optional[str] = None,
        seq: Optional[int] = None,
        target_node: Optional[int] = None,
        deadline_s: float = 5.0,
        retry: bool = True,
        per_req_timeout: float = 2.0,
    ) -> KvResponse:
        return self.request(
            "DELETE",
            key,
            value=None,
            client_id=client_id,
            seq=seq,
            target_node=target_node,
            deadline_s=deadline_s,
            retry=retry,
            per_req_timeout=per_req_timeout,
        )

    def request(
        self,
        method: str,
        key: str,
        value: Optional[str] = None,
        client_id: Optional[str] = None,
        seq: Optional[int] = None,
        target_node: Optional[int] = None,
        deadline_s: float = 5.0,
        retry: bool = True,
        per_req_timeout: float = 2.0,
    ) -> KvResponse:
        cid = client_id if client_id is not None else self.client_id
        req_seq = seq if seq is not None else self.next_seq()
        encoded_key = urllib.parse.quote(key, safe="")
        query = urllib.parse.urlencode({"clientId": cid, "seq": str(req_seq)})
        path = f"/kv/{encoded_key}?{query}"
        body_bytes = value.encode("utf-8") if (method == "PUT" and value is not None) else b""

        t0 = time.monotonic()
        deadline = t0 + deadline_s
        attempts = 0
        last_status = 0
        last_body: Optional[Dict[str, Any]] = None
        last_err: Optional[str] = None
        last_raw = ""

        # Determine initial target ordering
        if target_node is not None:
            current_target = target_node
        elif self.known_leader_id is not None:
            current_target = self.known_leader_id
        else:
            current_target = self.cluster.node_ids[0]

        node_cycle_idx = 0
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 and attempts > 0:
                return KvResponse(
                    ok=False,
                    status_code=last_status,
                    body=last_body,
                    latency_ms=(time.monotonic() - t0) * 1000.0,
                    attempts=attempts,
                    timed_out=True,
                    error=last_err or "DEADLINE_EXCEEDED",
                    raw_text=last_raw,
                )

            attempts += 1
            port = self.cluster.ports[current_target]
            req_timeout = min(per_req_timeout, max(0.15, remaining))
            try:
                code, parsed, raw = http_json_request(
                    port,
                    method,
                    path,
                    body=body_bytes if method == "PUT" else None,
                    headers={"Content-Type": "text/plain; charset=utf-8"} if method == "PUT" else None,
                    timeout=req_timeout,
                )
                last_status = code
                last_body = parsed
                last_raw = raw

                if code == 200 and isinstance(parsed, dict) and parsed.get("ok"):
                    lid = parsed.get("leaderId")
                    if isinstance(lid, int) and lid in self.cluster.ports:
                        self.known_leader_id = lid
                    else:
                        self.known_leader_id = current_target
                    return KvResponse(
                        ok=True,
                        status_code=code,
                        body=parsed,
                        latency_ms=(time.monotonic() - t0) * 1000.0,
                        attempts=attempts,
                        timed_out=False,
                        leader_id=self.known_leader_id,
                        raw_text=raw,
                    )

                # Non-retryable client error (e.g. 400 / 409 mismatch)
                if code in (400, 405, 409):
                    return KvResponse(
                        ok=False,
                        status_code=code,
                        body=parsed,
                        latency_ms=(time.monotonic() - t0) * 1000.0,
                        attempts=attempts,
                        timed_out=False,
                        error=(parsed or {}).get("error") if isinstance(parsed, dict) else f"HTTP_{code}",
                        raw_text=raw,
                    )

                if not retry:
                    return KvResponse(
                        ok=False,
                        status_code=code,
                        body=parsed,
                        latency_ms=(time.monotonic() - t0) * 1000.0,
                        attempts=attempts,
                        timed_out=(code == 504),
                        error=(parsed or {}).get("error") if isinstance(parsed, dict) else f"HTTP_{code}",
                        raw_text=raw,
                    )

                # Follow 307 redirect hints when available
                redirected = False
                if code == 307 and isinstance(parsed, dict):
                    lport = parsed.get("leaderPort")
                    lid = parsed.get("leaderId")
                    if isinstance(lport, int) and lport in self.cluster.port_to_id:
                        next_target = self.cluster.port_to_id[lport]
                        if next_target != current_target:
                            current_target = next_target
                            self.known_leader_id = next_target
                            redirected = True
                    elif isinstance(lid, int) and lid in self.cluster.ports and lid != current_target:
                        current_target = lid
                        self.known_leader_id = lid
                        redirected = True

                last_err = (
                    (parsed or {}).get("error") if isinstance(parsed, dict) else f"HTTP_{code}"
                )
                if not redirected:
                    # Cycle to another node
                    if target_node is None:
                        node_cycle_idx = (node_cycle_idx + 1) % len(self.cluster.node_ids)
                        current_target = self.cluster.node_ids[node_cycle_idx]
                        self.known_leader_id = None
                    time.sleep(min(0.05, max(0.01, deadline - time.monotonic())))

            except (OSError, http.client.HTTPException, TimeoutError) as exc:
                last_err = f"{type(exc).__name__}: {exc}"
                last_status = 0
                if not retry:
                    return KvResponse(
                        ok=False,
                        status_code=0,
                        body=None,
                        latency_ms=(time.monotonic() - t0) * 1000.0,
                        attempts=attempts,
                        timed_out=isinstance(exc, (TimeoutError, socket.timeout)),
                        error=last_err,
                    )
                if target_node is None:
                    node_cycle_idx = (node_cycle_idx + 1) % len(self.cluster.node_ids)
                    current_target = self.cluster.node_ids[node_cycle_idx]
                    self.known_leader_id = None
                sleep_s = min(0.06, max(0.01, deadline - time.monotonic()))
                if sleep_s > 0:
                    time.sleep(sleep_s)
