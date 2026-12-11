package raft;

import java.util.Collections;
import java.util.Locale;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

/**
 * Thread-safe runtime fault-injection controller for network partitions,
 * message delay/jitter, packet loss, and durable storage stalls.
 */
public final class FaultController {

    private final Random rng;

    private Set<Integer> dropPeers = Collections.emptySet();
    private int baseDelayMs = 0;
    private int jitterMs = 0;
    private double lossRate = 0.0;
    private int storageStallMs = 0;

    public FaultController() {
        this(System.nanoTime());
    }

    public FaultController(long seed) {
        this.rng = new Random(seed);
    }

    public synchronized void update(
            Set<Integer> dropPeers,
            int baseDelayMs,
            int jitterMs,
            double lossRate,
            int storageStallMs
    ) {
        if (dropPeers == null || dropPeers.isEmpty()) {
            this.dropPeers = Collections.emptySet();
        } else {
            this.dropPeers = Collections.unmodifiableSet(new TreeSet<>(dropPeers));
        }
        this.baseDelayMs = Math.max(0, baseDelayMs);
        this.jitterMs = Math.max(0, jitterMs);
        if (Double.isNaN(lossRate) || lossRate <= 0.0) {
            this.lossRate = 0.0;
        } else if (lossRate >= 1.0) {
            this.lossRate = 1.0;
        } else {
            this.lossRate = lossRate;
        }
        this.storageStallMs = Math.max(0, storageStallMs);
    }

    public synchronized void reset() {
        this.dropPeers = Collections.emptySet();
        this.baseDelayMs = 0;
        this.jitterMs = 0;
        this.lossRate = 0.0;
        this.storageStallMs = 0;
    }

    public synchronized boolean shouldDropPeer(int peerId) {
        return dropPeers.contains(peerId);
    }

    public synchronized boolean shouldDropPacket() {
        if (lossRate <= 0.0) {
            return false;
        }
        if (lossRate >= 1.0) {
            return true;
        }
        return rng.nextDouble() < lossRate;
    }

    public synchronized int computeDelayMs() {
        if (baseDelayMs == 0 && jitterMs == 0) {
            return 0;
        }
        if (jitterMs == 0) {
            return baseDelayMs;
        }
        return baseDelayMs + rng.nextInt(jitterMs + 1);
    }

    public synchronized int getStorageStallMs() {
        return storageStallMs;
    }

    public synchronized Set<Integer> getDropPeers() {
        return dropPeers;
    }

    public synchronized int getBaseDelayMs() {
        return baseDelayMs;
    }

    public synchronized int getJitterMs() {
        return jitterMs;
    }

    public synchronized double getLossRate() {
        return lossRate;
    }

    public synchronized String toJson() {
        StringBuilder sb = new StringBuilder(128);
        sb.append("{\"dropPeers\":[");
        boolean first = true;
        for (Integer peer : dropPeers) {
            if (!first) {
                sb.append(',');
            }
            sb.append(peer);
            first = false;
        }
        sb.append("],\"baseDelayMs\":").append(baseDelayMs);
        sb.append(",\"jitterMs\":").append(jitterMs);
        sb.append(",\"lossRate\":").append(String.format(Locale.ROOT, "%.4f", lossRate));
        sb.append(",\"storageStallMs\":").append(storageStallMs);
        sb.append('}');
        return sb.toString();
    }
}
