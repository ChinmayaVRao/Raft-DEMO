"""Generate crisp 300-DPI academic diagrams for Review 3 LaTeX report and PPTX."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT_DIR = os.path.join(os.path.dirname(__file__), "diagrams")
LATEX_FIG_DIR = os.path.join(os.path.dirname(__file__), "latex-report", "figures")
os.makedirs(OUT_DIR, exist_ok=True)
os.makedirs(LATEX_FIG_DIR, exist_ok=True)

# Clean academic palette (high contrast on white for LaTeX & slides)
NAVY = "#1B365D"
BLUE = "#2B6CB0"
TEAL = "#0D9488"
AMBER = "#D97706"
CRIMSON = "#B91C1C"
SLATE = "#334155"
MUTED = "#64748B"
BG_LIGHT = "#F8FAFC"
BG_BLUE = "#EFF6FF"
BG_TEAL = "#F0FDFA"
BG_AMBER = "#FFFBEB"
BG_RED = "#FEF2F2"
BG_GRAY = "#F1F5F9"


def box(ax, x, y, w, h, title, body="", fc="#FFFFFF", ec=NAVY, lw=1.6, title_color=NAVY, title_size=10, body_size=8.2, radius=0.018):
    p = FancyBboxPatch(
        (x, y), w, h,
        boxstyle=f"round,pad=0.008,rounding_size={radius}",
        facecolor=fc, edgecolor=ec, linewidth=lw, zorder=3
    )
    ax.add_patch(p)
    if body:
        ax.text(x + w / 2, y + h * 0.72, title, ha="center", va="center",
                fontsize=title_size, fontweight="bold", color=title_color, zorder=4)
        ax.text(x + w / 2, y + h * 0.30, body, ha="center", va="center",
                fontsize=body_size, color=SLATE, linespacing=1.35, zorder=4)
    else:
        ax.text(x + w / 2, y + h / 2, title, ha="center", va="center",
                fontsize=title_size, fontweight="bold", color=title_color, linespacing=1.25, zorder=4)


def arrow(ax, x1, y1, x2, y2, label="", color=SLATE, lw=1.4, style="-|>", rad=0.0, ls="-", label_pos=(0, 0), fontsize=8, text_color=None):
    a = FancyArrowPatch(
        (x1, y1), (x2, y2),
        arrowstyle=style, mutation_scale=13,
        connectionstyle=f"arc3,rad={rad}",
        color=color, linewidth=lw, linestyle=ls, zorder=5
    )
    ax.add_patch(a)
    if label:
        mx = (x1 + x2) / 2 + label_pos[0]
        my = (y1 + y2) / 2 + label_pos[1]
        ax.text(mx, my, label, ha="center", va="center", fontsize=fontsize,
                color=text_color or color, fontweight="bold",
                bbox=dict(boxstyle="round,pad=0.18", fc="white", ec="none", alpha=0.92), zorder=6)


def make_architecture():
    fig, ax = plt.subplots(figsize=(11.5, 6.8), dpi=300)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    # Title bar
    ax.text(0.5, 0.965, "System Architecture: Fault-Tolerant Distributed KV Store (Review 3)",
            ha="center", va="center", fontsize=13.5, fontweight="bold", color=NAVY)
    ax.text(0.5, 0.930, "Pure Java 25 Cluster (3 or 5 Processes on 127.0.0.1:19201-19205) + Python Fault & Benchmark Harness",
            ha="center", va="center", fontsize=9.2, color=MUTED)

    # Top tier: Clients / Drivers
    box(ax, 0.03, 0.80, 0.28, 0.10, "RaftObservatory (Java Swing UI)",
        "Live 3/5-Node Topology, KV Console,\nFault Controls & Real-Time D / f Telemetry",
        fc=BG_BLUE, ec=BLUE, title_color=NAVY)
    box(ax, 0.36, 0.80, 0.28, 0.10, "Python Benchmark & Verification Suite",
        "cluster_runner.py | correctness_suite.py\nbenchmark_suite.py | generate_plots.py",
        fc=BG_TEAL, ec=TEAL, title_color="#0F766E")
    box(ax, 0.69, 0.80, 0.28, 0.10, "HTTP Client API & Admin Hooks",
        "PUT/GET/DELETE /kv/{key}?clientId&seq\nGET /status, /kv-dump | POST /admin/faults",
        fc=BG_AMBER, ec=AMBER, title_color="#B45309")

    # Cluster outer box
    cluster = FancyBboxPatch((0.025, 0.03), 0.95, 0.66,
                             boxstyle="round,pad=0.01,rounding_size=0.015",
                             facecolor=BG_LIGHT, edgecolor="#94A3B8", linewidth=1.4, linestyle="--", zorder=1)
    ax.add_patch(cluster)
    ax.text(0.045, 0.672, "Replicated Raft Cluster (Fixed 3- or 5-Node Membership; Isolated per-run data/nodeX/ Directories)",
            ha="left", va="center", fontsize=8.9, fontweight="bold", color=SLATE, zorder=2)

    # Detailed Leader Node Box (left/center)
    leader_bg = FancyBboxPatch((0.045, 0.055), 0.56, 0.585,
                               boxstyle="round,pad=0.008,rounding_size=0.015",
                               facecolor="#FFFFFF", edgecolor=NAVY, linewidth=2.0, zorder=2)
    ax.add_patch(leader_bg)
    ax.text(0.325, 0.620, "Node 1 (Elected Leader) — Internal Java 25 Architecture",
            ha="center", va="center", fontsize=10.0, fontweight="bold", color=NAVY, zorder=3)

    # Internal modules of Node 1
    box(ax, 0.065, 0.475, 0.24, 0.105, "RaftHttpServer",
        "JDK com.sun.net.httpserver\nClient KV, /status, /raft/*, 307 Hints",
        fc=BG_BLUE, ec=BLUE, title_size=9.2, body_size=7.6)
    box(ax, 0.345, 0.475, 0.24, 0.105, "RpcTransport & FaultController",
        "Single-in-flight AppendEntries/peer\nPartition, Delay, Jitter, Loss Hooks",
        fc=BG_RED, ec=CRIMSON, title_color=CRIMSON, title_size=9.2, body_size=7.6)

    box(ax, 0.13, 0.305, 0.39, 0.125, "RaftCore (Single-Owner Event Loop)",
        "Serialized State Transitions | Generation-Stamped Timers\nElection Freshness | Log Matching | Majority Commit | Apply",
        fc="#E0F2FE", ec=NAVY, lw=1.8, title_size=9.6, body_size=7.8)

    box(ax, 0.065, 0.08, 0.16, 0.175, "TimerPolicy",
        "Policies A / B / C / D\nEWMA (mu, dev, D)\nBounded Backoff\nR0*2^min(f,3)",
        fc=BG_AMBER, ec=AMBER, title_color="#B45309", title_size=9.0, body_size=7.4)
    box(ax, 0.245, 0.08, 0.165, 0.175, "WalStorage",
        "Atomic meta.dat\nCRC32 wal.log\nAPPEND / TRUNCATE\nfsync + Stall Hook",
        fc=BG_TEAL, ec=TEAL, title_color="#0F766E", title_size=9.0, body_size=7.4)
    box(ax, 0.43, 0.08, 0.155, 0.175, "KvStateMachine",
        "Deterministic Map\nPUT/DELETE/READ\n{clientId, reqSeq}\nDedup Cache",
        fc=BG_GRAY, ec=SLATE, title_color=SLATE, title_size=9.0, body_size=7.4)

    # Internal arrows inside Node 1
    arrow(ax, 0.185, 0.475, 0.24, 0.43, "", color=BLUE, lw=1.3, style="<|-|>")
    arrow(ax, 0.465, 0.475, 0.41, 0.43, "", color=CRIMSON, lw=1.3, style="<|-|>")
    arrow(ax, 0.23, 0.305, 0.15, 0.255, "", color=AMBER, lw=1.3, style="<|-|>")
    arrow(ax, 0.325, 0.305, 0.325, 0.255, "", color=TEAL, lw=1.3, style="<|-|>")
    arrow(ax, 0.42, 0.305, 0.50, 0.255, "", color=SLATE, lw=1.3, style="<|-|>")

    # Peer Followers on right
    box(ax, 0.67, 0.46, 0.28, 0.16, "Node 2 (Follower — :19202)",
        "Same RaftMain Binary & Modules\nLocal WAL (data/node2/) + EWMA Detector\nRedirects Client Writes -> HTTP 307",
        fc="#FFFFFF", ec=TEAL, title_color="#0F766E", title_size=9.4, body_size=7.8)
    box(ax, 0.67, 0.26, 0.28, 0.16, "Node 3 (Follower — :19203)",
        "Same RaftMain Binary & Modules\nLocal WAL (data/node3/) + EWMA Detector\nApplies Committed Prefix in Order",
        fc="#FFFFFF", ec=TEAL, title_color="#0F766E", title_size=9.4, body_size=7.8)
    box(ax, 0.67, 0.08, 0.28, 0.13, "Nodes 4 & 5 (5-Node Mode)",
        "Optional Extended Quorum (:19204, :19205)\nTolerates 2 Crashes (Majority = 3 of 5)",
        fc=BG_GRAY, ec="#64748B", lw=1.3, title_color=SLATE, title_size=9.0, body_size=7.6)

    # Inter-tier arrows
    arrow(ax, 0.17, 0.80, 0.17, 0.648, "HTTP /kv & /status", color=BLUE, lw=1.4, label_pos=(0.0, 0.025), fontsize=7.8)
    arrow(ax, 0.50, 0.80, 0.50, 0.648, "/admin/faults & load", color=TEAL, lw=1.4, label_pos=(0.0, 0.025), fontsize=7.8)
    arrow(ax, 0.83, 0.80, 0.81, 0.625, "307 Redirect Hint", color=AMBER, lw=1.3, ls="--", label_pos=(0.0, 0.035), fontsize=7.6)

    # Raft RPC arrows between Leader and Followers
    arrow(ax, 0.585, 0.535, 0.67, 0.535, "AppendEntries\nRequestVote", color=CRIMSON, lw=1.5, style="<|-|>", label_pos=(0.0, 0.042), fontsize=7.5)
    arrow(ax, 0.585, 0.505, 0.67, 0.35, "Heartbeats (H=50ms)\n+ Log Entries", color=NAVY, lw=1.4, style="<|-|>", rad=-0.12, label_pos=(-0.015, -0.02), fontsize=7.5)
    arrow(ax, 0.585, 0.485, 0.67, 0.15, "", color=MUTED, lw=1.2, ls="--", style="<|-|>", rad=-0.15)

    plt.tight_layout(pad=0.2)
    for d in (OUT_DIR, LATEX_FIG_DIR):
        fig.savefig(os.path.join(d, "fig_architecture.png"), dpi=300, bbox_inches="tight")
    plt.close(fig)


def make_fsm():
    fig, ax = plt.subplots(figsize=(11.0, 6.2), dpi=300)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(0.5, 0.96, "Raft Role Transitions and Dual-Timer Adaptive / Backoff Policy FSM",
            ha="center", va="center", fontsize=13.2, fontweight="bold", color=NAVY)
    ax.text(0.5, 0.922, "Strict Separation of Follower Failure Detection (D) and Candidate Retry Backoff (f) While Preserving Raft Safety",
            ha="center", va="center", fontsize=9.0, color=MUTED)

    # Three main states
    box(ax, 0.05, 0.50, 0.25, 0.24, "FOLLOWER",
        "Initial & Restart State\nArm timer ~ Uniform(D, 2D)\n\nScheduled Heartbeat (seq > 0):\nUpdate EWMA (mu, dev) -> D\nReset f = 0 on valid leader",
        fc=BG_BLUE, ec=BLUE, lw=2.0, title_color=NAVY, title_size=11.5, body_size=8.0)

    box(ax, 0.375, 0.50, 0.25, 0.24, "CANDIDATE",
        "term++, votedFor = self\nPersist meta.dat (fsync) FIRST\nSend RequestVote(lastTerm, lastIdx)\n\nArm retry ~ Uniform(R(f), 2R(f))\nR(f) = min(2400, 300 * 2^min(f,3))",
        fc=BG_AMBER, ec=AMBER, lw=2.0, title_color="#B45309", title_size=11.5, body_size=8.0)

    box(ax, 0.70, 0.50, 0.25, 0.24, "LEADER",
        "Reset f = 0; append & fsync NOOP\nInit nextIndex / matchIndex\n\nSend scheduled heartbeats\nevery H = 50 ms (monotonic seq)\nCommit majority current-term entries",
        fc=BG_TEAL, ec=TEAL, lw=2.0, title_color="#0F766E", title_size=11.5, body_size=8.0)

    # Startup arrow
    arrow(ax, 0.01, 0.79, 0.11, 0.74, "Boot / Crash Restart\n(replay WAL, f=0, D=D0)", color=SLATE, lw=1.5, label_pos=(0.07, 0.045), fontsize=7.8)

    # Follower -> Candidate
    arrow(ax, 0.30, 0.655, 0.375, 0.655, "Follower deadline\nexpires (no leader)", color=AMBER, lw=1.8, label_pos=(0.0, 0.058), fontsize=8.0)

    # Candidate -> Follower (valid leader or higher term)
    arrow(ax, 0.375, 0.555, 0.30, 0.555, "Valid AppendEntries (f=0)\nor Higher-Term Vote (keep f)", color=BLUE, lw=1.7, label_pos=(0.0, -0.068), fontsize=7.6)

    # Candidate -> Leader
    arrow(ax, 0.625, 0.655, 0.70, 0.655, "Majority distinct\nvotes in term", color=TEAL, lw=1.8, label_pos=(0.0, 0.055), fontsize=8.0)

    # Leader -> Follower
    arrow(ax, 0.825, 0.50, 0.175, 0.50, "Discovers higher term in RPC / Response -> persist & stepDown()",
          color=CRIMSON, lw=1.7, rad=-0.22, label_pos=(0.0, -0.105), fontsize=8.2)

    # Candidate self-loop (retry backoff)
    arrow(ax, 0.45, 0.74, 0.55, 0.74, "Round expires without quorum:\nf = min(f + 1, 3) [Policies C, D]\nStart new term immediately",
          color=CRIMSON, lw=1.7, rad=-0.75, label_pos=(0.0, 0.11), fontsize=7.8)

    # Policy Matrix Box at bottom
    policy_bg = FancyBboxPatch((0.05, 0.05), 0.90, 0.27,
                               boxstyle="round,pad=0.008,rounding_size=0.015",
                               facecolor=BG_LIGHT, edgecolor="#94A3B8", linewidth=1.3, zorder=2)
    ax.add_patch(policy_bg)
    ax.text(0.50, 0.292, "Controlled Policy Comparison Matrix (Identical Voting, Log Matching, Commitment & H = 50 ms Heartbeats)",
            ha="center", va="center", fontsize=9.5, fontweight="bold", color=NAVY, zorder=3)

    cols = [
        ("Policy A: STANDARD", "Follower: Fixed D0 = 500 ms\nCandidate: Fixed R0 = 300 ms\n(A_CANONICAL: R0 = D0 = 500 ms)", BG_GRAY, SLATE),
        ("Policy B: ADAPTIVE", "Follower: EWMA D in [150, 2000] ms\n  mu, dev (alpha=0.125, beta=0.25)\nCandidate: Fixed R0 = 300 ms", BG_BLUE, BLUE),
        ("Policy C: BACKOFF", "Follower: Fixed D0 = 500 ms\nCandidate: Capped Backoff\n  R(f)=min(2400, 300*2^f), f<=3", BG_AMBER, AMBER),
        ("Policy D: COMBINED", "Follower: EWMA D in [150, 2000] ms\n  10-gap warmup, <=10% decay/step\nCandidate: Capped Backoff R(f)", BG_TEAL, TEAL),
    ]
    for i, (t, b, fc, ec) in enumerate(cols):
        box(ax, 0.068 + i * 0.224, 0.072, 0.192, 0.185, t, b, fc=fc, ec=ec, lw=1.4, title_size=8.6, body_size=7.2)

    plt.tight_layout(pad=0.2)
    for d in (OUT_DIR, LATEX_FIG_DIR):
        fig.savefig(os.path.join(d, "fig_raft_fsm.png"), dpi=300, bbox_inches="tight")
    plt.close(fig)


def make_write_sequence():
    fig, ax = plt.subplots(figsize=(11.0, 6.6), dpi=300)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(0.5, 0.965, "Replicated Write, Commitment, Deduplication & Log-Ordered Read Flow",
            ha="center", va="center", fontsize=13.0, fontweight="bold", color=NAVY)
    ax.text(0.5, 0.930, "Fail-Safe Durability Before Reply (Algorithm 2, 3 & 5) with Bounded Single-in-Flight Replication per Peer",
            ha="center", va="center", fontsize=8.8, color=MUTED)

    xs = [0.10, 0.30, 0.50, 0.70, 0.90]
    actors = [
        ("Client / Driver", BG_BLUE, BLUE),
        ("Leader\n(RaftCore)", BG_TEAL, TEAL),
        ("Leader WAL\n(wal.log)", BG_AMBER, AMBER),
        ("Followers\n(Majority)", BG_GRAY, SLATE),
        ("KvStateMachine\n+ Dedup Cache", "#F3E8FF", "#7E22CE"),
    ]
    for x, (name, fc, ec) in zip(xs, actors):
        box(ax, x - 0.08, 0.81, 0.16, 0.085, name, "", fc=fc, ec=ec, lw=1.6, title_color=NAVY, title_size=8.8)
        ax.plot([x, x], [0.06, 0.81], color="#CBD5E1", linestyle="--", linewidth=1.3, zorder=1)

    steps = [
        (0.74, 0, 1, "1. PUT /kv/{key}?clientId=c1&seq=7 (or GET / DELETE)", BLUE, "-"),
        (0.66, 1, 4, "2. lookupCached(c1, 7) -> miss (if hit, return cached result immediately)", "#7E22CE", "-"),
        (0.58, 1, 2, "3. appendEntry(index, term, op, k, v, c1, 7) + CRC32 + fsync()", AMBER, "-"),
        (0.51, 2, 1, "4. Durable ACK (fail-safe: abort & return 500 on I/O failure)", AMBER, "--"),
        (0.44, 1, 3, "5. AppendEntries(term, prevIdx, prevTerm, entries, leaderCommit, rpcID)", CRIMSON, "-"),
        (0.365, 3, 3, "", SLATE, "-"),  # annotation box on follower
        (0.27, 3, 1, "6. Reply {term, success=true, matchedIndex, rpcID} after follower WAL fsync", TEAL, "--"),
        (0.20, 1, 4, "7. Majority durable in currentTerm -> commitIndex=n -> apply(entry) & cache", "#7E22CE", "-"),
        (0.12, 1, 0, "8. HTTP 200 OK {ok:true, index, term, value, leaderId} (307 if follower)", NAVY, "--"),
    ]

    for y, s_idx, d_idx, lbl, col, ls in steps:
        if s_idx == d_idx:
            box(ax, xs[3] - 0.125, y - 0.032, 0.25, 0.064,
                "Follower checks prevLog match,\ntruncates conflict if needed, persists WAL",
                "", fc=BG_LIGHT, ec=SLATE, lw=1.1, title_color=SLATE, title_size=7.4)
        else:
            x1, x2 = xs[s_idx], xs[d_idx]
            arrow(ax, x1, y, x2, y, lbl, color=col, lw=1.5, ls=ls, label_pos=(0, 0.023), fontsize=7.8)

    # Note footer
    ax.text(0.5, 0.03,
            "Note: GET /kv/{key} also commits a log-ordered READ entry so linearizability holds even during stale-leader partitions (no unsafe local reads).",
            ha="center", va="center", fontsize=8.1, style="italic", color=SLATE,
            bbox=dict(boxstyle="round,pad=0.35", fc=BG_AMBER, ec=AMBER, lw=0.9))

    plt.tight_layout(pad=0.2)
    for d in (OUT_DIR, LATEX_FIG_DIR):
        fig.savefig(os.path.join(d, "fig_write_sequence.png"), dpi=300, bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    make_architecture()
    make_fsm()
    make_write_sequence()
    print("Generated all 3 diagrams in", OUT_DIR, "and", LATEX_FIG_DIR)
