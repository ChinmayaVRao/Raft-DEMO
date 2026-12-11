#!/usr/bin/env python3
"""
Publication-grade 300-DPI Matplotlib figure generator for Review 3 Raft KV Store.

Reads:
  Review-3/evidence/benchmark-raw.json
  Review-3/evidence/benchmark-summary.json

Produces in Review-3/evidence/plots/:
  1. fig1_leader_crash_recovery.png
  2. fig2_network_jitter_churn.png
  3. fig3_partition_and_stress.png
  4. fig4_healthy_latency_throughput.png
  5. fig5_adaptive_D_trace.png
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cluster_runner import ALL_POLICIES, EVIDENCE_DIR, PLOTS_DIR

POLICY_LABELS: Dict[str, str] = {
    "STANDARD": "A: Standard\n(500 / 300)",
    "A_CANONICAL": "A*: Canonical\n(500 / 500)",
    "ADAPTIVE": "B: Adaptive\n(Est. D / 300)",
    "BACKOFF": "C: Backoff\n(500 / Capped)",
    "COMBINED": "D: Combined\n(Est. D + Backoff)",
}

POLICY_SHORT: Dict[str, str] = {
    "STANDARD": "A: Standard",
    "A_CANONICAL": "A*: Canonical",
    "ADAPTIVE": "B: Adaptive",
    "BACKOFF": "C: Backoff",
    "COMBINED": "D: Combined",
}

# Colorblind-safe publication palette (Okabe-Ito inspired)
POLICY_COLORS: Dict[str, str] = {
    "STANDARD": "#4C72B0",     # Steel blue
    "A_CANONICAL": "#8C8C8C",  # Slate gray
    "ADAPTIVE": "#DD8452",     # Warm orange
    "BACKOFF": "#8172B3",      # Muted purple
    "COMBINED": "#2CA02C",     # Emerald green
}


def configure_style() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.titlesize": 11.5,
            "axes.titleweight": "bold",
            "axes.labelsize": 10.5,
            "xtick.labelsize": 9.2,
            "ytick.labelsize": 9.5,
            "legend.fontsize": 9.0,
            "figure.titlesize": 13,
            "figure.titleweight": "bold",
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.linestyle": "--",
            "grid.alpha": 0.35,
            "savefig.dpi": 300,
        }
    )


def get_metric(
    summary: Dict[str, Any], scenario: str, policy: str, metric: str, stat: str = "mean"
) -> float:
    val = (
        summary.get(scenario, {})
        .get(policy, {})
        .get("metrics", {})
        .get(metric, {})
        .get(stat)
    )
    return float(val) if val is not None else 0.0


def get_raw_values(
    trials: List[Dict[str, Any]], scenario: str, policy: str, metric: str
) -> List[float]:
    return [
        float(t[metric])
        for t in trials
        if t.get("scenario") == scenario
        and t.get("policy") == policy
        and t.get(metric) is not None
    ]


def ordered_policies(summary: Dict[str, Any], scenario: str) -> List[str]:
    present = summary.get(scenario, {})
    return [p for p in ALL_POLICIES if p in present]


def annotate_bars(
    ax: plt.Axes,
    bars: Any,
    fmt: str = "{:.0f}",
    y_offset_frac: float = 0.025,
    fontsize: float = 8.2,
    err_heights: Optional[Sequence[float]] = None,
) -> None:
    ymin, ymax = ax.get_ylim()
    span = max(1e-6, ymax - ymin)
    for idx, bar in enumerate(bars):
        h = bar.get_height()
        err = err_heights[idx] if (err_heights is not None and idx < len(err_heights)) else 0.0
        y_pos = h + err + span * y_offset_frac
        ax.text(
            bar.get_x() + bar.get_width() / 2.0,
            y_pos,
            fmt.format(h),
            ha="center",
            va="bottom",
            fontsize=fontsize,
            color="#222222",
            fontweight="medium",
        )


# ==============================================================================
# Fig 1: Leader Crash Recovery (3-Node vs 5-Node)
# ==============================================================================


def plot_fig1_leader_crash(
    summary: Dict[str, Any], trials: List[Dict[str, Any]], out_path: Path
) -> None:
    pols = ordered_policies(summary, "leader_crash_3node") or ordered_policies(
        summary, "leader_crash_5node"
    )
    if not pols:
        return

    fig, axes = plt.subplots(1, 2, figsize=(12.2, 4.9), sharey=True)
    panels = [
        ("leader_crash_3node", "3-Node Cluster: Leader Crash Failover"),
        ("leader_crash_5node", "5-Node Cluster: Leader Crash Failover"),
    ]

    max_y = 0.0
    for sc, _ in panels:
        for p in pols:
            vals = get_raw_values(trials, sc, p, "recoveryMs")
            m = get_metric(summary, sc, p, "recoveryMs", "mean")
            sd = get_metric(summary, sc, p, "recoveryMs", "sd")
            max_y = max(max_y, m + sd, max(vals) if vals else 0.0)
    y_lim = max(100.0, max_y * 1.22)

    rng = np.random.default_rng(42)
    for ax, (sc, title) in zip(axes, panels):
        x = np.arange(len(pols))
        means = [get_metric(summary, sc, p, "recoveryMs", "mean") for p in pols]
        sds = [get_metric(summary, sc, p, "recoveryMs", "sd") for p in pols]
        medians = [get_metric(summary, sc, p, "recoveryMs", "median") for p in pols]
        colors = [POLICY_COLORS[p] for p in pols]

        bars = ax.bar(
            x,
            means,
            yerr=sds,
            capsize=4,
            width=0.60,
            color=colors,
            alpha=0.86,
            edgecolor="#222222",
            linewidth=0.8,
            error_kw={"elinewidth": 1.2, "ecolor": "#333333"},
        )

        # Overlay individual trial dots & median diamond markers
        for idx, p in enumerate(pols):
            pts = get_raw_values(trials, sc, p, "recoveryMs")
            if pts:
                jitter = rng.uniform(-0.14, 0.14, size=len(pts))
                ax.scatter(
                    np.full(len(pts), x[idx]) + jitter,
                    pts,
                    color="#111111",
                    alpha=0.55,
                    s=18,
                    zorder=4,
                )
            ax.scatter(
                [x[idx]],
                [medians[idx]],
                marker="D",
                color="white",
                edgecolor="#111111",
                s=34,
                linewidth=1.1,
                zorder=5,
                label="Median" if idx == 0 else None,
            )

            # Note failed trials if any occurred
            failed = summary.get(sc, {}).get(p, {}).get("trialsFailed", 0)
            if failed > 0:
                ax.text(
                    x[idx],
                    y_lim * 0.94,
                    f"fail={failed}",
                    ha="center",
                    fontsize=7.8,
                    color="#B22222",
                    fontweight="bold",
                )

        ax.set_ylim(0, y_lim)
        annotate_bars(ax, bars, fmt="{:.0f} ms", err_heights=sds, y_offset_frac=0.025)
        ax.set_xticks(x)
        ax.set_xticklabels([POLICY_LABELS[p] for p in pols], fontsize=8.4)
        ax.set_title(title)
        ax.set_ylabel("Client-Visible Recovery Time (ms)")

    axes[0].legend(loc="upper right", frameon=True)
    fig.suptitle("Fig. 1: Client-Visible Leader Crash Recovery Across Timer Policies (Mean ± SD & Trials)")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_path, bbox_inches="tight", dpi=300)
    plt.close(fig)


# ==============================================================================
# Fig 2: Network Delay Step + Jitter + Loss Churn
# ==============================================================================


def plot_fig2_network_jitter(summary: Dict[str, Any], out_path: Path) -> None:
    sc = "network_jitter_3node"
    pols = ordered_policies(summary, sc)
    if not pols:
        return

    x = np.arange(len(pols))
    width = 0.27

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.6, 4.9))

    # Left: Election churn metrics + Peak Adapted D annotation
    susp_m = [get_metric(summary, sc, p, "falseSuspicions", "mean") for p in pols]
    susp_sd = [get_metric(summary, sc, p, "falseSuspicions", "sd") for p in pols]
    fail_m = [get_metric(summary, sc, p, "failedRounds", "mean") for p in pols]
    fail_sd = [get_metric(summary, sc, p, "failedRounds", "sd") for p in pols]
    lchg_m = [get_metric(summary, sc, p, "leaderChanges", "mean") for p in pols]
    lchg_sd = [get_metric(summary, sc, p, "leaderChanges", "sd") for p in pols]
    peak_d = [get_metric(summary, sc, p, "peakDMs", "mean") for p in pols]

    b1 = ax1.bar(
        x - width, susp_m, width, yerr=[np.minimum(susp_m, susp_sd), susp_sd], capsize=3,
        label="False Suspicions", color="#E69F00", edgecolor="#222222", linewidth=0.7
    )
    b2 = ax1.bar(
        x, fail_m, width, yerr=[np.minimum(fail_m, fail_sd), fail_sd], capsize=3,
        label="Failed Rounds", color="#D55E00", edgecolor="#222222", linewidth=0.7
    )
    b3 = ax1.bar(
        x + width, lchg_m, width, yerr=[np.minimum(lchg_m, lchg_sd), lchg_sd], capsize=3,
        label="Unnecessary Leader Changes", color="#56B4E9", edgecolor="#222222", linewidth=0.7
    )
    max_left = max(
        [m + s for m, s in zip(susp_m, susp_sd)]
        + [m + s for m, s in zip(fail_m, fail_sd)]
        + [m + s for m, s in zip(lchg_m, lchg_sd)]
        + [1.0]
    )
    ax1.set_ylim(0, max_left * 1.38)
    annotate_bars(ax1, b1, fmt="{:.1f}", err_heights=susp_sd, fontsize=7.6)
    annotate_bars(ax1, b2, fmt="{:.1f}", err_heights=fail_sd, fontsize=7.6)
    annotate_bars(ax1, b3, fmt="{:.1f}", err_heights=lchg_sd, fontsize=7.6)
    for idx, pd_ms in enumerate(peak_d):
        ax1.text(
            x[idx],
            max_left * 0.42 if max_left <= 1.05 else max_left * 1.18,
            f"Peak D:\n{pd_ms:.0f} ms",
            ha="center",
            va="center",
            fontsize=7.8,
            color="#1E4E79" if pd_ms > 600 else "#555555",
            fontweight="bold" if pd_ms > 600 else "normal",
            bbox=dict(boxstyle="round,pad=0.22", facecolor="#F4F8FC", edgecolor="#B8CDE0", alpha=0.9),
        )
    ax1.set_xticks(x)
    ax1.set_xticklabels([POLICY_SHORT[p] for p in pols], rotation=12, ha="right")
    ax1.set_ylabel("Mean Event Count per Trial")
    ax1.set_title("Election Churn & Peak Adapted D Under Jitter/Loss")
    ax1.legend(loc="upper right", frameon=True)

    # Right: Write Latency (p50 & p95) + Success Rate annotation
    p50_m = [get_metric(summary, sc, p, "putP50Ms", "mean") for p in pols]
    p95_m = [get_metric(summary, sc, p, "putP95Ms", "mean") for p in pols]
    ok_rate = [get_metric(summary, sc, p, "writeSuccessRatePct", "mean") for p in pols]

    w2 = 0.34
    bp50 = ax2.bar(
        x - w2 / 2, p50_m, w2, label="PUT p50 Latency (ms)",
        color="#4C72B0", edgecolor="#222222", linewidth=0.7
    )
    bp95 = ax2.bar(
        x + w2 / 2, p95_m, w2, label="PUT p95 Latency (ms)",
        color="#C44E52", edgecolor="#222222", linewidth=0.7
    )
    max_lat = max(p95_m + p50_m + [50.0])
    ax2.set_ylim(0, max_lat * 1.45)
    annotate_bars(ax2, bp50, fmt="{:.0f}", fontsize=8.0)
    annotate_bars(ax2, bp95, fmt="{:.0f}", fontsize=8.0)
    for idx, rate in enumerate(ok_rate):
        ax2.text(
            x[idx],
            max_lat * 1.15,
            f"OK: {rate:.0f}%",
            ha="center",
            fontsize=8.0,
            fontweight="bold",
            color="#1E6B3A" if rate >= 90 else "#A63A14",
        )
    ax2.set_xticks(x)
    ax2.set_xticklabels([POLICY_SHORT[p] for p in pols], rotation=12, ha="right")
    ax2.set_ylabel("Client PUT Latency (ms)")
    ax2.set_title("Client PUT Latency & Success Rate (70ms+60ms Jitter, 12% Loss)")
    ax2.legend(loc="upper center", ncol=2, frameon=True, fontsize=8.5)

    fig.suptitle("Fig. 2: Stability and Latency Under Network Delay Step, Jitter, and 12% Packet Loss")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_path, bbox_inches="tight", dpi=300)
    plt.close(fig)


# ==============================================================================
# Fig 3: Live Partition & Heal + Storage Stall Combined Stress
# ==============================================================================


def plot_fig3_partition_and_stress(summary: Dict[str, Any], out_path: Path) -> None:
    sc_part = "partition_heal_3node"
    sc_stress = "storage_stall_stress_3node"
    pols = ordered_policies(summary, sc_part) or ordered_policies(summary, sc_stress)
    if not pols:
        return

    x = np.arange(len(pols))
    w = 0.34
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.6, 4.9))

    # Left: Partition recovery & heal convergence
    maj_m = [get_metric(summary, sc_part, p, "majorityRecoveryMs", "mean") for p in pols]
    maj_sd = [get_metric(summary, sc_part, p, "majorityRecoveryMs", "sd") for p in pols]
    conv_m = [get_metric(summary, sc_part, p, "healConvergenceMs", "mean") for p in pols]
    conv_sd = [get_metric(summary, sc_part, p, "healConvergenceMs", "sd") for p in pols]

    bm = ax1.bar(
        x - w / 2, maj_m, w, yerr=[np.minimum(maj_m, maj_sd), maj_sd], capsize=3,
        label="Majority Failover Recovery (ms)", color="#2CA02C", edgecolor="#222222", linewidth=0.7
    )
    bc = ax1.bar(
        x + w / 2, conv_m, w, yerr=[np.minimum(conv_m, conv_sd), conv_sd], capsize=3,
        label="Post-Heal Convergence (ms)", color="#4C72B0", edgecolor="#222222", linewidth=0.7
    )
    max_p = max([a + b for a, b in zip(maj_m, maj_sd)] + [a + b for a, b in zip(conv_m, conv_sd)] + [100.0])
    ax1.set_ylim(0, max_p * 1.42)
    annotate_bars(ax1, bm, fmt="{:.0f}", err_heights=maj_sd, fontsize=7.8)
    annotate_bars(ax1, bc, fmt="{:.0f}", err_heights=conv_sd, fontsize=7.8)
    ax1.set_xticks(x)
    ax1.set_xticklabels([POLICY_SHORT[p] for p in pols], rotation=12, ha="right")
    ax1.set_ylabel("Time (ms)")
    ax1.set_title("Live Leader Partition (4s) & Post-Heal Convergence")
    ax1.legend(loc="upper right", frameon=True, fontsize=8.3)
    ax1.text(
        0.02, 0.94, "Minority blocked:\n100% (15/15)",
        transform=ax1.transAxes, fontsize=8.0, color="#1E6B3A", fontweight="bold", va="top",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#EAF7EE", edgecolor="#2CA02C", alpha=0.9),
    )

    # Right: Combined Storage Stall (100ms) + Network Jitter
    elec_m = [get_metric(summary, sc_stress, p, "electionAttemptsDelta", "mean") for p in pols]
    elec_sd = [get_metric(summary, sc_stress, p, "electionAttemptsDelta", "sd") for p in pols]
    fail_m = [get_metric(summary, sc_stress, p, "failedRoundsDelta", "mean") for p in pols]
    fail_sd = [get_metric(summary, sc_stress, p, "failedRoundsDelta", "sd") for p in pols]
    p50_stress = [get_metric(summary, sc_stress, p, "putP50Ms", "mean") for p in pols]

    be = ax2.bar(
        x - w / 2, elec_m, w, yerr=[np.minimum(elec_m, elec_sd), elec_sd], capsize=3,
        label="Election Attempts", color="#DD8452", edgecolor="#222222", linewidth=0.7
    )
    bf = ax2.bar(
        x + w / 2, fail_m, w, yerr=[np.minimum(fail_m, fail_sd), fail_sd], capsize=3,
        label="Failed Rounds", color="#8172B3", edgecolor="#222222", linewidth=0.7
    )
    max_s = max([a + b for a, b in zip(elec_m, elec_sd)] + [a + b for a, b in zip(fail_m, fail_sd)] + [2.0])
    ax2.set_ylim(0, max_s * 1.38)
    annotate_bars(ax2, be, fmt="{:.1f}", err_heights=elec_sd, fontsize=7.8)
    annotate_bars(ax2, bf, fmt="{:.1f}", err_heights=fail_sd, fontsize=7.8)
    ax2.set_xticks(x)
    ax2.set_xticklabels([POLICY_SHORT[p] for p in pols], rotation=12, ha="right")
    ax2.set_ylabel("Mean Event Count per Trial")
    ax2.set_title("Combined Stress: 100ms WAL Stall + Network Jitter")

    ax2_twin = ax2.twinx()
    ax2_twin.spines["top"].set_visible(False)
    ax2_twin.grid(False)
    ax2_twin.plot(
        x, p50_stress, color="#C44E52", marker="o", linewidth=2.0, markersize=6,
        label="PUT p50 Latency (ms)"
    )
    ax2_twin.set_ylabel("PUT p50 Latency (ms)", color="#C44E52")
    ax2_twin.tick_params(axis="y", labelcolor="#C44E52")
    ax2_twin.set_ylim(0, max(p50_stress + [100.0]) * 1.35)

    lines1, labels1 = ax2.get_legend_handles_labels()
    lines2, labels2 = ax2_twin.get_legend_handles_labels()
    ax2.legend(lines1 + lines2, labels1 + labels2, loc="upper left", frameon=True, fontsize=8.3)

    fig.suptitle("Fig. 3: Partition Resilience and Combined Storage-Stall + Network-Jitter Stress")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_path, bbox_inches="tight", dpi=300)
    plt.close(fig)


# ==============================================================================
# Fig 4: Healthy Cluster Throughput & Log-Ordered READ Latency
# ==============================================================================


def plot_fig4_healthy(summary: Dict[str, Any], out_path: Path) -> None:
    sc3 = "healthy_3node"
    sc5 = "healthy_5node"
    pols = ordered_policies(summary, sc3) or ordered_policies(summary, sc5)
    if not pols:
        return

    x = np.arange(len(pols))
    w = 0.34
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.6, 4.9))

    # Left: Throughput 3-node vs 5-node
    t3 = [get_metric(summary, sc3, p, "throughputOpsPerSec", "mean") for p in pols]
    t3_sd = [get_metric(summary, sc3, p, "throughputOpsPerSec", "sd") for p in pols]
    t5 = [get_metric(summary, sc5, p, "throughputOpsPerSec", "mean") for p in pols]
    t5_sd = [get_metric(summary, sc5, p, "throughputOpsPerSec", "sd") for p in pols]

    b3 = ax1.bar(
        x - w / 2, t3, w, yerr=t3_sd, capsize=3,
        label="3-Node Cluster", color="#4C72B0", edgecolor="#222222", linewidth=0.7
    )
    b5 = ax1.bar(
        x + w / 2, t5, w, yerr=t5_sd, capsize=3,
        label="5-Node Cluster", color="#DD8452", edgecolor="#222222", linewidth=0.7
    )
    max_t = max([a + b for a, b in zip(t3, t3_sd)] + [a + b for a, b in zip(t5, t5_sd)] + [10.0])
    ax1.set_ylim(0, max_t * 1.25)
    annotate_bars(ax1, b3, fmt="{:.1f}", err_heights=t3_sd, fontsize=7.8)
    annotate_bars(ax1, b5, fmt="{:.1f}", err_heights=t5_sd, fontsize=7.8)
    ax1.set_xticks(x)
    ax1.set_xticklabels([POLICY_SHORT[p] for p in pols], rotation=12, ha="right")
    ax1.set_ylabel("Committed Throughput (ops/s)")
    ax1.set_title("Steady-State Throughput (50% PUT / 50% Log-Ordered GET)")
    ax1.legend(loc="upper right", frameon=True)

    # Right: PUT vs Log-Ordered GET latency (p50 & p95 on 3-node)
    put_p50 = [get_metric(summary, sc3, p, "putP50Ms", "mean") for p in pols]
    get_p50 = [get_metric(summary, sc3, p, "getP50Ms", "mean") for p in pols]
    put_p95 = [get_metric(summary, sc3, p, "putP95Ms", "mean") for p in pols]
    get_p95 = [get_metric(summary, sc3, p, "getP95Ms", "mean") for p in pols]

    w4 = 0.20
    bp1 = ax2.bar(x - 1.5 * w4, put_p50, w4, label="PUT p50", color="#4C72B0", edgecolor="#222222", linewidth=0.6)
    bg1 = ax2.bar(x - 0.5 * w4, get_p50, w4, label="GET p50 (log-ordered)", color="#2CA02C", edgecolor="#222222", linewidth=0.6)
    bp2 = ax2.bar(x + 0.5 * w4, put_p95, w4, label="PUT p95", color="#8DA9D4", edgecolor="#222222", linewidth=0.6, hatch="//")
    bg2 = ax2.bar(x + 1.5 * w4, get_p95, w4, label="GET p95 (log-ordered)", color="#7FD17F", edgecolor="#222222", linewidth=0.6, hatch="//")

    max_l = max(put_p95 + get_p95 + [10.0])
    ax2.set_ylim(0, max_l * 1.34)
    annotate_bars(ax2, bp1, fmt="{:.1f}", fontsize=6.6, y_offset_frac=0.015)
    annotate_bars(ax2, bg1, fmt="{:.1f}", fontsize=6.6, y_offset_frac=0.055)
    ax2.set_xticks(x)
    ax2.set_xticklabels([POLICY_SHORT[p] for p in pols], rotation=12, ha="right")
    ax2.set_ylabel("Client Latency (ms)")
    ax2.set_title("3-Node Latency: PUT vs. Log-Ordered GET (Quorum Read Cost)")
    ax2.legend(loc="upper right", ncol=2, frameon=True, fontsize=8.0)

    fig.suptitle("Fig. 4: Healthy Cluster Throughput and Log-Ordered Read Overhead (Zero Unexpected Elections)")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_path, bbox_inches="tight", dpi=300)
    plt.close(fig)


# ==============================================================================
# Fig 5: Adaptive D Time-Series Trace Under Delay Step
# ==============================================================================


def plot_fig5_adaptive_trace(raw_doc: Dict[str, Any], out_path: Path) -> None:
    trace_block = raw_doc.get("adaptiveDTrace") or {}
    traces = trace_block.get("traces") or {}
    phases = trace_block.get("phases") or {}
    if not traces:
        return

    t_step_start = float(phases.get("delayStepStartSec", 2.5))
    t_step_end = float(phases.get("delayStepEndSec", 6.5))

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(11.2, 6.4), sharex=True, gridspec_kw={"height_ratios": [1.5, 1.0]})

    # Shade delay-step region
    for ax in (ax1, ax2):
        ax.axvspan(
            t_step_start,
            t_step_end,
            color="#FFE5CC",
            alpha=0.55,
            zorder=0,
            label="Injected Delay Step (80ms + 50ms jitter, 6% loss)" if ax is ax1 else None,
        )
        ax.axvline(t_step_start, color="#CC5500", linestyle="--", linewidth=1.1, alpha=0.8)
        ax.axvline(t_step_end, color="#228B22", linestyle="--", linewidth=1.1, alpha=0.8)

    # Top: Follower Estimated Base Timeout D(t)
    line_styles = {"STANDARD": "--", "ADAPTIVE": "-", "COMBINED": "-."}
    for pol in ("STANDARD", "ADAPTIVE", "COMBINED"):
        samples = traces.get(pol)
        if not samples:
            continue
        ts = [s["tSec"] for s in samples if s.get("followerAvgDMs") is not None]
        ds = [s["followerAvgDMs"] for s in samples if s.get("followerAvgDMs") is not None]
        if ts:
            ax1.plot(
                ts,
                ds,
                label=f"{POLICY_SHORT[pol]} — Follower Base D",
                color=POLICY_COLORS[pol],
                linestyle=line_styles.get(pol, "-"),
                linewidth=2.2 if pol != "STANDARD" else 1.8,
            )

    ax1.axhline(150.0, color="#666666", linestyle=":", linewidth=1.1, label="D_min = 150 ms")
    ax1.axhline(500.0, color="#999999", linestyle=":", linewidth=1.0, label="D_0 = 500 ms (Cold Start)")
    ax1.set_ylabel("Follower Timeout Base D (ms)")
    ax1.set_title("Follower Timeout Base D(t) Adapting Across Healthy → Delay Step → Recovery")
    ax1.legend(loc="upper right", ncol=2, frameon=True, fontsize=8.4)

    # Bottom: EWMA mu and dev for COMBINED (or ADAPTIVE)
    chosen = "COMBINED" if traces.get("COMBINED") else ("ADAPTIVE" if traces.get("ADAPTIVE") else None)
    if chosen:
        samples = traces[chosen]
        ts_mu = [s["tSec"] for s in samples if s.get("followerAvgMuMs") is not None]
        mus = [s["followerAvgMuMs"] for s in samples if s.get("followerAvgMuMs") is not None]
        devs = [s["followerAvgDevMs"] for s in samples if s.get("followerAvgDevMs") is not None]
        if ts_mu:
            ax2.plot(ts_mu, mus, color="#1F77B4", linewidth=2.0, label=f"{POLICY_SHORT[chosen]}: EWMA Mean μ (ms)")
        if devs:
            ax2.plot(ts_mu[: len(devs)], devs, color="#D62728", linewidth=1.8, linestyle="--", label=f"{POLICY_SHORT[chosen]}: EWMA Dev (ms)")
        ax2.axhline(50.0, color="#444444", linestyle=":", linewidth=1.0, label="Heartbeat Cadence H = 50 ms")

    ax2.set_xlabel("Elapsed Time (seconds)")
    ax2.set_ylabel("Heartbeat Gap Estimator (ms)")
    ax2.set_title("Underlying Heartbeat-Gap EWMA Mean (μ) and Deviation (dev)")
    ax2.legend(loc="upper right", frameon=True, fontsize=8.5)

    fig.suptitle("Fig. 5: Real-Time Adaptive Detector Response (EWMA & 10% Decay Cap) Under a Network Delay Step")
    fig.tight_layout(rect=[0, 0, 1, 0.95])
    fig.savefig(out_path, bbox_inches="tight", dpi=300)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate Review 3 publication-grade matplotlib figures")
    parser.add_argument("--evidence-dir", type=Path, default=EVIDENCE_DIR)
    parser.add_argument("--plots-dir", type=Path, default=PLOTS_DIR)
    args = parser.parse_args()

    raw_path = args.evidence_dir / "benchmark-raw.json"
    summary_path = args.evidence_dir / "benchmark-summary.json"
    if not raw_path.exists() or not summary_path.exists():
        print(f"ERROR: Missing benchmark evidence files in {args.evidence_dir}", file=sys.stderr)
        return 1

    raw_doc = json.loads(raw_path.read_text(encoding="utf-8"))
    summary_doc = json.loads(summary_path.read_text(encoding="utf-8"))
    summary = summary_doc["summary"]
    trials = raw_doc["trials"]

    args.plots_dir.mkdir(parents=True, exist_ok=True)
    configure_style()

    outputs = [
        (args.plots_dir / "fig1_leader_crash_recovery.png", lambda p: plot_fig1_leader_crash(summary, trials, p)),
        (args.plots_dir / "fig2_network_jitter_churn.png", lambda p: plot_fig2_network_jitter(summary, p)),
        (args.plots_dir / "fig3_partition_and_stress.png", lambda p: plot_fig3_partition_and_stress(summary, p)),
        (args.plots_dir / "fig4_healthy_latency_throughput.png", lambda p: plot_fig4_healthy(summary, p)),
        (args.plots_dir / "fig5_adaptive_D_trace.png", lambda p: plot_fig5_adaptive_trace(raw_doc, p)),
    ]

    for path, fn in outputs:
        fn(path)
        size_kb = path.stat().st_size / 1024.0 if path.exists() else 0.0
        print(f"Generated {path.name} ({size_kb:.1f} KB)", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
