package raft;

import java.util.Objects;
import java.util.Random;

/**
 * Deterministic Raft timer policy implementing:
 * - Adaptive EWMA heartbeat-gap failure detector (Policies B & D)
 * - Bounded randomized candidate election backoff (Policies C & D)
 * - Fixed randomized timers (Policies A & A_CANONICAL)
 */
public final class TimerPolicy {

    public static final int MAX_FAILURE_STREAK = 3;
    public static final double DECREASE_FLOOR_FACTOR = 0.9;

    private final RaftConfig config;
    private final Random rng;

    // Adaptive detector state
    private double currentDMs;
    private double muMs;
    private double devMs;
    private int sampleCount;

    // Anchor for strictly increasing scheduled heartbeats from same leader & term
    private boolean hasAnchor;
    private int lastTerm;
    private int lastLeaderId;
    private long lastHeartbeatSeq;
    private long lastHeartbeatNanos;

    // Bounded exponential backoff state
    private int failureStreak;

    public TimerPolicy(RaftConfig config) {
        this(config, Objects.requireNonNull(config, "config").seed);
    }

    public TimerPolicy(RaftConfig config, long seed) {
        this.config = Objects.requireNonNull(config, "config");
        this.rng = new Random(seed);
        this.currentDMs = config.d0Ms;
        this.muMs = 0.0;
        this.devMs = 0.0;
        this.sampleCount = 0;
        this.hasAnchor = false;
        this.lastTerm = -1;
        this.lastLeaderId = -1;
        this.lastHeartbeatSeq = 0L;
        this.lastHeartbeatNanos = -1L;
        this.failureStreak = 0;
    }

    public RaftConfig.Policy getPolicy() {
        return config.policy;
    }

    public double getCurrentDMs() {
        return currentDMs;
    }

    public double getMuMs() {
        return muMs;
    }

    public double getDevMs() {
        return devMs;
    }

    public int getSampleCount() {
        return sampleCount;
    }

    public int getFailureStreak() {
        return failureStreak;
    }

    /**
     * Returns the current candidate retry base in milliseconds:
     * R0 when backoff is disabled; min(Rmax, R0 * 2^min(f, 3)) when backoff is enabled.
     */
    public long getRetryBaseMs() {
        if (!config.policy.isBackoff()) {
            return config.r0Ms;
        }
        int capped = Math.min(Math.max(failureStreak, 0), MAX_FAILURE_STREAK);
        long scaled = ((long) config.r0Ms) << capped;
        return Math.min(config.rMaxMs, scaled);
    }

    /**
     * Draws a follower failure-detection timeout uniformly in [D, 2*D].
     */
    public long nextFollowerTimeoutMs() {
        double base = config.policy.isAdaptive() ? currentDMs : config.d0Ms;
        double sample = base + rng.nextDouble() * base;
        return Math.max(1L, Math.round(sample));
    }

    /**
     * Draws a candidate election-retry timeout uniformly in [retryBase(f), 2*retryBase(f)].
     */
    public long nextCandidateTimeoutMs() {
        long base = getRetryBaseMs();
        double sample = base + rng.nextDouble() * base;
        return Math.max(1L, Math.round(sample));
    }

    /**
     * Feeds a scheduled heartbeat arrival timestamp (monotonic nanoseconds) into the EWMA estimator.
     * Ordinary replication traffic (heartbeatSeq <= 0) is ignored.
     * Duplicate or out-of-order sequence numbers are ignored.
     * Leader or term changes clear prior sampling history before establishing a new anchor.
     */
    public void onScheduledHeartbeat(int term, int leaderId, long heartbeatSeq, long nowNanos) {
        if (heartbeatSeq <= 0L) {
            return;
        }
        if (hasAnchor && (term != lastTerm || leaderId != lastLeaderId)) {
            clearSamplingHistory();
        }
        if (!hasAnchor) {
            hasAnchor = true;
            lastTerm = term;
            lastLeaderId = leaderId;
            lastHeartbeatSeq = heartbeatSeq;
            lastHeartbeatNanos = nowNanos;
            return;
        }
        if (heartbeatSeq <= lastHeartbeatSeq) {
            // Ignore duplicate or out-of-order heartbeat sequence numbers
            return;
        }
        long deltaNanos = nowNanos - lastHeartbeatNanos;
        if (deltaNanos < 0L) {
            return;
        }

        double gapMs = deltaNanos / 1_000_000.0;
        lastHeartbeatSeq = heartbeatSeq;
        lastHeartbeatNanos = nowNanos;

        sampleCount++;
        if (sampleCount == 1) {
            muMs = gapMs;
            devMs = gapMs / 2.0;
        } else {
            double oldMu = muMs;
            muMs = (1.0 - config.alpha) * muMs + config.alpha * gapMs;
            devMs = (1.0 - config.beta) * devMs + config.beta * Math.abs(gapMs - oldMu);
        }

        if (config.policy.isAdaptive() && sampleCount >= config.warmupSamples) {
            double unclamped = muMs + 4.0 * devMs + 2.0 * config.heartbeatMs;
            double raw = clamp(unclamped, config.dMinMs, config.dMaxMs);
            currentDMs = Math.max(raw, DECREASE_FLOOR_FACTOR * currentDMs);
        }
    }

    /**
     * Records a failed candidate election round (candidate deadline expired without majority).
     */
    public void onElectionFailure() {
        if (config.policy.isBackoff()) {
            failureStreak = Math.min(failureStreak + 1, MAX_FAILURE_STREAK);
        }
    }

    /**
     * Resets candidate election failure streak upon valid current/higher-term leader contact
     * or election win.
     */
    public void onValidLeaderContact() {
        failureStreak = 0;
    }

    /**
     * Clears heartbeat sampling history on leader/term change, entry into candidacy, or higher-term
     * vote stepdown. Intentionally preserves failureStreak (f) because a higher-term vote stepdown
     * without valid leader contact is not evidence of cluster recovery.
     */
    public void onTermOrRoleReset() {
        clearSamplingHistory();
    }

    /**
     * Full policy reset for node restart (Algorithm 6): clears sampling history and resets f = 0.
     */
    public void onRestart() {
        clearSamplingHistory();
        failureStreak = 0;
    }

    private void clearSamplingHistory() {
        currentDMs = config.d0Ms;
        muMs = 0.0;
        devMs = 0.0;
        sampleCount = 0;
        hasAnchor = false;
        lastTerm = -1;
        lastLeaderId = -1;
        lastHeartbeatSeq = 0L;
        lastHeartbeatNanos = -1L;
    }

    private static double clamp(double value, double min, double max) {
        return Math.max(min, Math.min(max, value));
    }
}
