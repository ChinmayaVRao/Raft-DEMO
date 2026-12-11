import raft.FaultController;
import raft.RaftConfig;
import raft.RaftConfig.Policy;
import raft.TimerPolicy;

import java.util.Set;

/**
 * Pure deterministic unit tests for RaftConfig, TimerPolicy, and FaultController (zero real sleeps).
 */
public final class PolicyUnitTest {

    private static int passed = 0;

    public static void main(String[] args) {
        testConfigParsingAndDefaults();
        testDeterministicRngSequence();
        testStandardAndCanonicalPolicies();
        testAdaptiveWarmupAndExactEwmaMath();
        testAdaptiveDecreaseCapSpikeAndBounds();
        testAdaptiveFilteringAndResetRules();
        testBackoffEscalationAndResetRules();
        testCombinedPolicyInteraction();
        testFaultControllerBehavior();
        System.out.println("PolicyUnitTest: ALL " + passed + " tests PASSED.");
    }

    private static void testConfigParsingAndDefaults() {
        assertEquals(Policy.STANDARD, Policy.parse("A"), "alias A");
        assertEquals(Policy.STANDARD, Policy.parse("standard"), "alias standard");
        assertEquals(Policy.A_CANONICAL, Policy.parse("A_CANONICAL"), "alias A_CANONICAL");
        assertEquals(Policy.A_CANONICAL, Policy.parse("canonical"), "alias canonical");
        assertEquals(Policy.ADAPTIVE, Policy.parse("B"), "alias B");
        assertEquals(Policy.ADAPTIVE, Policy.parse("adaptive"), "alias adaptive");
        assertEquals(Policy.BACKOFF, Policy.parse("C"), "alias C");
        assertEquals(Policy.BACKOFF, Policy.parse("backoff"), "alias backoff");
        assertEquals(Policy.COMBINED, Policy.parse("D"), "alias D");
        assertEquals(Policy.COMBINED, Policy.parse("combined"), "alias combined");

        boolean threw = false;
        try {
            Policy.parse("INVALID_POLICY");
        } catch (IllegalArgumentException expected) {
            threw = true;
        }
        assertTrue(threw, "unknown policy must throw");

        RaftConfig std = RaftConfig.fromArgs(new String[]{
                "--id", "2",
                "--port", "19202",
                "--peers", "1:19201,2:19202,3:19203",
                "--data", "tmp/node2",
                "--policy", "D",
                "--seed", "4242"
        });
        assertEquals(2, std.nodeId, "nodeId");
        assertEquals(19202, std.port, "port");
        assertEquals(3, std.clusterSize(), "3-node cluster size");
        assertEquals(2, std.majority(), "3-node majority");
        assertEquals(2, std.peers.size(), "remote peers exclude self");
        assertTrue(!std.peers.containsKey(2), "remote peers do not contain self");
        assertEquals(Policy.COMBINED, std.policy, "parsed policy D");
        assertEquals(4242L, std.seed, "seed");
        assertEquals(50, std.heartbeatMs, "default H");
        assertEquals(500, std.d0Ms, "default D0");
        assertEquals(300, std.r0Ms, "default R0");
        assertEquals(150, std.dMinMs, "default Dmin");
        assertEquals(2000, std.dMaxMs, "default Dmax");
        assertEquals(2400, std.rMaxMs, "default Rmax");
        assertNear(0.125, std.alpha, 1e-12, "default alpha");
        assertNear(0.25, std.beta, 1e-12, "default beta");
        assertEquals(10, std.warmupSamples, "default warmup");
        assertEquals(300, std.rpcTimeoutMs, "default rpcTimeoutMs");
        assertEquals(5000, std.clientTimeoutMs, "default clientTimeoutMs");

        // 5-node cluster with remote-only peer list + A_CANONICAL default R0 = D0 = 500
        RaftConfig canon = RaftConfig.fromArgs(new String[]{
                "--id", "1",
                "--port", "19201",
                "--peers", "2:19202,3:19203,4:19204,5:19205",
                "--policy", "A_CANONICAL",
                "--seed", "77"
        });
        assertEquals(5, canon.clusterSize(), "5-node cluster size");
        assertEquals(3, canon.majority(), "5-node majority");
        assertEquals(500, canon.d0Ms, "A_CANONICAL D0");
        assertEquals(500, canon.r0Ms, "A_CANONICAL R0 equals D0");

        // Explicit --r0-ms override on A_CANONICAL is respected
        RaftConfig canonOverride = RaftConfig.fromArgs(new String[]{
                "--id", "1",
                "--policy", "A_CANONICAL",
                "--d0-ms", "600",
                "--r0-ms", "450"
        });
        assertEquals(600, canonOverride.d0Ms, "override D0");
        assertEquals(450, canonOverride.r0Ms, "explicit R0 override");

        pass("testConfigParsingAndDefaults");
    }

    private static void testDeterministicRngSequence() {
        RaftConfig cfg = RaftConfig.forTest(1, Policy.COMBINED, 987654321L);
        TimerPolicy p1 = new TimerPolicy(cfg);
        TimerPolicy p2 = new TimerPolicy(cfg);

        for (int i = 0; i < 50; i++) {
            assertEquals(p1.nextFollowerTimeoutMs(), p2.nextFollowerTimeoutMs(), "deterministic follower draw " + i);
            assertEquals(p1.nextCandidateTimeoutMs(), p2.nextCandidateTimeoutMs(), "deterministic candidate draw " + i);
        }
        pass("testDeterministicRngSequence");
    }

    private static void testStandardAndCanonicalPolicies() {
        RaftConfig cfgA = RaftConfig.forTest(1, Policy.STANDARD, 101L);
        TimerPolicy policyA = new TimerPolicy(cfgA);

        long now = 1_000_000_000L;
        for (int seq = 1; seq <= 25; seq++) {
            policyA.onScheduledHeartbeat(1, 2, seq, now);
            now += 50_000_000L;
        }
        assertNear(500.0, policyA.getCurrentDMs(), 1e-9, "STANDARD keeps D=D0");

        policyA.onElectionFailure();
        policyA.onElectionFailure();
        assertEquals(0, policyA.getFailureStreak(), "STANDARD keeps f=0");
        assertEquals(300L, policyA.getRetryBaseMs(), "STANDARD retryBase=300");

        for (int i = 0; i < 100; i++) {
            long ft = policyA.nextFollowerTimeoutMs();
            long ct = policyA.nextCandidateTimeoutMs();
            assertTrue(ft >= 500 && ft <= 1000, "STANDARD follower timeout in [500, 1000]: " + ft);
            assertTrue(ct >= 300 && ct <= 600, "STANDARD candidate timeout in [300, 600]: " + ct);
        }

        RaftConfig cfgCanon = RaftConfig.forTest(1, Policy.A_CANONICAL, 102L);
        TimerPolicy policyCanon = new TimerPolicy(cfgCanon);
        assertEquals(500L, policyCanon.getRetryBaseMs(), "A_CANONICAL retryBase=500");
        for (int i = 0; i < 100; i++) {
            long ct = policyCanon.nextCandidateTimeoutMs();
            assertTrue(ct >= 500 && ct <= 1000, "A_CANONICAL candidate timeout in [500, 1000]: " + ct);
        }
        pass("testStandardAndCanonicalPolicies");
    }

    private static void testAdaptiveWarmupAndExactEwmaMath() {
        RaftConfig cfg = RaftConfig.forTest(2, Policy.ADAPTIVE, 202L);
        TimerPolicy tp = new TimerPolicy(cfg);

        long tNanos = 10_000_000_000L;
        // Anchor heartbeat (seq=1): 0 samples
        tp.onScheduledHeartbeat(1, 1, 1L, tNanos);
        assertEquals(0, tp.getSampleCount(), "anchor yields 0 samples");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "cold start D0");

        // Gap 1 = 60ms -> mu = 60, dev = 30
        tNanos += 60_000_000L;
        tp.onScheduledHeartbeat(1, 1, 2L, tNanos);
        assertEquals(1, tp.getSampleCount(), "1st gap");
        assertNear(60.0, tp.getMuMs(), 1e-9, "1st gap mu");
        assertNear(30.0, tp.getDevMs(), 1e-9, "1st gap dev");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "still D0 during warmup");

        // Gap 2 = 100ms -> oldMu=60, mu = 0.875*60 + 0.125*100 = 65.0, dev = 0.75*30 + 0.25*|100-60| = 32.5
        tNanos += 100_000_000L;
        tp.onScheduledHeartbeat(1, 1, 3L, tNanos);
        assertEquals(2, tp.getSampleCount(), "2nd gap");
        assertNear(65.0, tp.getMuMs(), 1e-9, "2nd gap mu");
        assertNear(32.5, tp.getDevMs(), 1e-9, "2nd gap dev uses oldMu");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "still D0 at sample 2");

        // Feed gaps 3..9 (each 50ms): must still hold D0 through sample 9
        double expectedMu = 65.0;
        double expectedDev = 32.5;
        for (int s = 3; s <= 9; s++) {
            tNanos += 50_000_000L;
            tp.onScheduledHeartbeat(1, 1, s + 1L, tNanos);
            double oldMu = expectedMu;
            expectedMu = 0.875 * expectedMu + 0.125 * 50.0;
            expectedDev = 0.75 * expectedDev + 0.25 * Math.abs(50.0 - oldMu);
            assertEquals(s, tp.getSampleCount(), "sample " + s);
            assertNear(500.0, tp.getCurrentDMs(), 1e-9, "D stays D0 at sample " + s);
        }

        // Gap 10 = 50ms -> warmup reached, D updates with 10% decrease floor from 500 -> 450
        tNanos += 50_000_000L;
        tp.onScheduledHeartbeat(1, 1, 11L, tNanos);
        double oldMu = expectedMu;
        expectedMu = 0.875 * expectedMu + 0.125 * 50.0;
        expectedDev = 0.75 * expectedDev + 0.25 * Math.abs(50.0 - oldMu);
        assertEquals(10, tp.getSampleCount(), "sample 10");
        assertNear(expectedMu, tp.getMuMs(), 1e-9, "sample 10 mu");
        assertNear(expectedDev, tp.getDevMs(), 1e-9, "sample 10 dev");
        assertNear(450.0, tp.getCurrentDMs(), 1e-9, "10% decrease cap on sample 10");

        pass("testAdaptiveWarmupAndExactEwmaMath");
    }

    private static void testAdaptiveDecreaseCapSpikeAndBounds() {
        RaftConfig cfg = RaftConfig.forTest(2, Policy.ADAPTIVE, 303L);
        TimerPolicy tp = new TimerPolicy(cfg);

        long tNanos = 1_000_000_000L;
        long seq = 1L;
        tp.onScheduledHeartbeat(1, 1, seq++, tNanos);

        // 40 steady 50ms gaps: verify monotonic 10% decay floor down to Dmin = 150
        double prevD = 500.0;
        for (int i = 1; i <= 40; i++) {
            tNanos += 50_000_000L;
            tp.onScheduledHeartbeat(1, 1, seq++, tNanos);
            double d = tp.getCurrentDMs();
            assertTrue(d >= 0.9 * prevD - 1e-9, "decrease never exceeds 10% per heartbeat");
            assertTrue(d >= 150.0 - 1e-9 && d <= 2000.0 + 1e-9, "D stays within [Dmin, Dmax]");
            prevD = d;
        }
        assertNear(150.0, tp.getCurrentDMs(), 0.5, "converges near Dmin=150 under steady 50ms gaps");

        for (int i = 0; i < 100; i++) {
            long ft = tp.nextFollowerTimeoutMs();
            long expectedMin = Math.round(tp.getCurrentDMs());
            long expectedMax = Math.round(2.0 * tp.getCurrentDMs());
            assertTrue(ft >= expectedMin - 1 && ft <= expectedMax + 1, "follower timeout in [D, 2D]");
        }

        // Sudden delay spike of 800ms: must jump UP immediately without 10% cap
        double beforeSpike = tp.getCurrentDMs();
        tNanos += 800_000_000L;
        tp.onScheduledHeartbeat(1, 1, seq++, tNanos);
        assertTrue(tp.getCurrentDMs() > beforeSpike * 3.0, "immediate upward jump on delay spike");

        // Extreme delay gaps must clamp at Dmax = 2000
        for (int i = 0; i < 5; i++) {
            tNanos += 2500_000_000L;
            tp.onScheduledHeartbeat(1, 1, seq++, tNanos);
        }
        assertNear(2000.0, tp.getCurrentDMs(), 1e-9, "clamped at Dmax=2000");

        pass("testAdaptiveDecreaseCapSpikeAndBounds");
    }

    private static void testAdaptiveFilteringAndResetRules() {
        RaftConfig cfg = RaftConfig.forTest(2, Policy.ADAPTIVE, 404L);
        TimerPolicy tp = new TimerPolicy(cfg);

        long tNanos = 1_000_000_000L;
        // Non-scheduled traffic (heartbeatSeq <= 0) must be ignored
        tp.onScheduledHeartbeat(1, 1, 0L, tNanos);
        tp.onScheduledHeartbeat(1, 1, -5L, tNanos + 50_000_000L);
        assertEquals(0, tp.getSampleCount(), "heartbeatSeq <= 0 ignored");

        // Anchor at seq=1, then seq=2..11 (10 gaps of 50ms)
        tp.onScheduledHeartbeat(1, 1, 1L, tNanos);
        for (long seq = 2; seq <= 11; seq++) {
            tNanos += 50_000_000L;
            tp.onScheduledHeartbeat(1, 1, seq, tNanos);
        }
        assertEquals(10, tp.getSampleCount(), "10 valid gaps");
        double dAfter10 = tp.getCurrentDMs();
        assertNear(450.0, dAfter10, 1e-9, "D updated after 10 gaps");

        // Duplicate (seq=11) and out-of-order (seq=9) must be ignored completely
        tp.onScheduledHeartbeat(1, 1, 11L, tNanos + 900_000_000L);
        tp.onScheduledHeartbeat(1, 1, 9L, tNanos + 950_000_000L);
        assertEquals(10, tp.getSampleCount(), "duplicate/out-of-order ignored");
        assertNear(dAfter10, tp.getCurrentDMs(), 1e-9, "D unchanged by duplicate/out-of-order");

        // Lost scheduled heartbeat (seq jumps from 11 to 14 after 300ms): gap MUST be preserved
        tNanos += 300_000_000L;
        tp.onScheduledHeartbeat(1, 1, 14L, tNanos);
        assertEquals(11, tp.getSampleCount(), "lost-heartbeat gap accepted");
        assertTrue(tp.getMuMs() > 50.0, "mu increased by preserved long gap");

        // Leader change in same term resets sampling history and establishes new anchor
        tNanos += 50_000_000L;
        tp.onScheduledHeartbeat(1, 3, 1L, tNanos);
        assertEquals(0, tp.getSampleCount(), "leader change clears samples");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "leader change resets D to D0");

        // Next heartbeat from leader 3 produces sample 1
        tNanos += 50_000_000L;
        tp.onScheduledHeartbeat(1, 3, 2L, tNanos);
        assertEquals(1, tp.getSampleCount(), "sample 1 for new leader");

        // Term change clears samples
        tNanos += 50_000_000L;
        tp.onScheduledHeartbeat(2, 3, 1L, tNanos);
        assertEquals(0, tp.getSampleCount(), "term change clears samples");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "term change resets D to D0");

        // Explicit onTermOrRoleReset clears samples
        tNanos += 50_000_000L;
        tp.onScheduledHeartbeat(2, 3, 2L, tNanos);
        assertEquals(1, tp.getSampleCount(), "sample 1 before reset");
        tp.onTermOrRoleReset();
        assertEquals(0, tp.getSampleCount(), "onTermOrRoleReset clears samples");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "onTermOrRoleReset resets D to D0");
        assertNear(0.0, tp.getMuMs(), 1e-9, "mu reset to 0");
        assertNear(0.0, tp.getDevMs(), 1e-9, "dev reset to 0");

        pass("testAdaptiveFilteringAndResetRules");
    }

    private static void testBackoffEscalationAndResetRules() {
        RaftConfig cfg = RaftConfig.forTest(3, Policy.BACKOFF, 505L);
        TimerPolicy tp = new TimerPolicy(cfg);

        // Follower timeout remains fixed at D0=500 even after many heartbeats
        long tNanos = 1_000_000_000L;
        for (long seq = 1; seq <= 20; seq++) {
            tp.onScheduledHeartbeat(1, 1, seq, tNanos);
            tNanos += 50_000_000L;
        }
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "BACKOFF keeps D=D0");

        // f = 0 -> 300, [300, 600]
        assertEquals(0, tp.getFailureStreak(), "initial f=0");
        assertEquals(300L, tp.getRetryBaseMs(), "f=0 retryBase=300");
        checkCandidateRange(tp, 300, 600);

        // f = 1 -> 600, [600, 1200]
        tp.onElectionFailure();
        assertEquals(1, tp.getFailureStreak(), "f=1");
        assertEquals(600L, tp.getRetryBaseMs(), "f=1 retryBase=600");
        checkCandidateRange(tp, 600, 1200);

        // f = 2 -> 1200, [1200, 2400]
        tp.onElectionFailure();
        assertEquals(2, tp.getFailureStreak(), "f=2");
        assertEquals(1200L, tp.getRetryBaseMs(), "f=2 retryBase=1200");
        checkCandidateRange(tp, 1200, 2400);

        // f = 3 -> 2400, [2400, 4800]
        tp.onElectionFailure();
        assertEquals(3, tp.getFailureStreak(), "f=3");
        assertEquals(2400L, tp.getRetryBaseMs(), "f=3 retryBase=2400");
        checkCandidateRange(tp, 2400, 4800);

        // Additional failures cap at f=3 and Rmax=2400
        tp.onElectionFailure();
        tp.onElectionFailure();
        assertEquals(3, tp.getFailureStreak(), "f capped at 3");
        assertEquals(2400L, tp.getRetryBaseMs(), "retryBase capped at Rmax=2400");

        // Higher-term vote stepdown (onTermOrRoleReset) must NOT reset f!
        tp.onTermOrRoleReset();
        assertEquals(3, tp.getFailureStreak(), "higher-term vote stepdown preserves f");
        assertEquals(2400L, tp.getRetryBaseMs(), "retryBase preserved after stepdown");

        // Valid leader contact resets f = 0
        tp.onValidLeaderContact();
        assertEquals(0, tp.getFailureStreak(), "valid leader contact resets f=0");
        assertEquals(300L, tp.getRetryBaseMs(), "retryBase returns to R0=300");

        pass("testBackoffEscalationAndResetRules");
    }

    private static void testCombinedPolicyInteraction() {
        RaftConfig cfg = RaftConfig.forTest(1, Policy.COMBINED, 606L);
        TimerPolicy tp = new TimerPolicy(cfg);

        // Warm up adaptive detector
        long tNanos = 1_000_000_000L;
        for (long seq = 1; seq <= 25; seq++) {
            tp.onScheduledHeartbeat(1, 2, seq, tNanos);
            tNanos += 50_000_000L;
        }
        assertTrue(tp.getCurrentDMs() < 200.0, "COMBINED adapts D downward");

        // Enter candidacy and fail two rounds
        tp.onTermOrRoleReset();
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "candidacy resets D to D0");
        tp.onElectionFailure();
        tp.onElectionFailure();
        assertEquals(2, tp.getFailureStreak(), "COMBINED tracks f=2");
        assertEquals(1200L, tp.getRetryBaseMs(), "COMBINED retryBase=1200");

        // Higher-term vote stepdown keeps f=2
        tp.onTermOrRoleReset();
        assertEquals(2, tp.getFailureStreak(), "COMBINED preserves f on stepdown");

        // Full restart resets both D and f
        tp.onRestart();
        assertEquals(0, tp.getFailureStreak(), "onRestart resets f=0");
        assertNear(500.0, tp.getCurrentDMs(), 1e-9, "onRestart resets D=D0");
        assertEquals(0, tp.getSampleCount(), "onRestart clears samples");

        pass("testCombinedPolicyInteraction");
    }

    private static void testFaultControllerBehavior() {
        FaultController fc = new FaultController(12345L);
        assertEquals("{\"dropPeers\":[],\"baseDelayMs\":0,\"jitterMs\":0,\"lossRate\":0.0000,\"storageStallMs\":0}",
                fc.toJson(), "initial FaultController json");
        assertTrue(!fc.shouldDropPeer(2), "initial dropPeer false");
        assertTrue(!fc.shouldDropPacket(), "initial dropPacket false");
        assertEquals(0, fc.computeDelayMs(), "initial delay 0");
        assertEquals(0, fc.getStorageStallMs(), "initial stall 0");

        fc.update(Set.of(3, 1), 80, 60, 1.0, 120);
        assertTrue(fc.shouldDropPeer(1) && fc.shouldDropPeer(3) && !fc.shouldDropPeer(2), "dropPeers set");
        assertTrue(fc.shouldDropPacket(), "lossRate=1.0 always drops");
        assertEquals(120, fc.getStorageStallMs(), "storageStallMs=120");
        for (int i = 0; i < 100; i++) {
            int delay = fc.computeDelayMs();
            assertTrue(delay >= 80 && delay <= 140, "delay in [80, 140]: " + delay);
        }
        assertEquals("{\"dropPeers\":[1,3],\"baseDelayMs\":80,\"jitterMs\":60,\"lossRate\":1.0000,\"storageStallMs\":120}",
                fc.toJson(), "updated FaultController json");

        fc.reset();
        assertTrue(!fc.shouldDropPeer(1) && !fc.shouldDropPacket(), "reset clears faults");
        assertEquals(0, fc.computeDelayMs(), "reset delay 0");
        assertEquals(0, fc.getStorageStallMs(), "reset stall 0");

        pass("testFaultControllerBehavior");
    }

    private static void checkCandidateRange(TimerPolicy tp, long min, long max) {
        for (int i = 0; i < 100; i++) {
            long ct = tp.nextCandidateTimeoutMs();
            assertTrue(ct >= min && ct <= max, "candidate timeout in [" + min + ", " + max + "]: " + ct);
        }
    }

    private static void pass(String name) {
        passed++;
        System.out.println("  [PASS] " + name);
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("Assertion failed: " + msg);
        }
    }

    private static void assertEquals(Object expected, Object actual, String msg) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError("Assertion failed (" + msg + "): expected=" + expected + ", actual=" + actual);
        }
    }

    private static void assertNear(double expected, double actual, double eps, String msg) {
        if (Math.abs(expected - actual) > eps) {
            throw new AssertionError("Assertion failed (" + msg + "): expected=" + expected + ", actual=" + actual);
        }
    }
}
