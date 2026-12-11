import raft.FaultController;
import raft.KvStateMachine;
import raft.LogEntry;
import raft.RaftConfig;
import raft.RaftCore;
import raft.RaftHttpServer;
import raft.RpcTransport;
import raft.TimerPolicy;
import raft.WalStorage;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Deterministic unit tests for RaftCore + end-to-end HTTP/transport verification:
 * - Lexicographic (lastLogTerm, lastLogIndex) log freshness
 * - Single vote per term & durable metadata persistence
 * - Stale term, stale vote, and stale rpcId rejection
 * - Bounded single-in-flight AppendEntries per follower
 * - Conflict truncation, log repair, and current-term commit rule
 * - Client {clientId, requestSeq} deduplication & conflict rejection
 * - Algorithm 6 restart recovery (volatile commitIndex=0 until leaderCommit)
 * - Fail-safe persistence abort on WAL/metadata IO failure
 * - Live 3-node HTTP/RpcTransport integration smoke test (status, KV, 307 redirect, kv-dump, faults)
 */
public final class RaftCoreUnitTest {

    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) {
        run("testLogFreshnessOrdering", RaftCoreUnitTest::testLogFreshnessOrdering);
        run("testSingleVotePerTermAndDurability", RaftCoreUnitTest::testSingleVotePerTermAndDurability);
        run("testStaleRpcAndSingleInFlight", RaftCoreUnitTest::testStaleRpcAndSingleInFlight);
        run("testConflictTruncationAndLogRepair", RaftCoreUnitTest::testConflictTruncationAndLogRepair);
        run("testClientDeduplicationAndConflict", RaftCoreUnitTest::testClientDeduplicationAndConflict);
        run("testRestartRecoveryAlgorithm6", RaftCoreUnitTest::testRestartRecoveryAlgorithm6);
        run("testFailSafePersistenceAbort", RaftCoreUnitTest::testFailSafePersistenceAbort);
        run("testLiveThreeNodeHttpCluster", RaftCoreUnitTest::testLiveThreeNodeHttpCluster);

        System.out.println("RaftCoreUnitTest summary: " + passed + " passed, " + failed + " failed.");
        if (failed > 0) {
            System.exit(1);
        }
    }

    @FunctionalInterface
    private interface TestCase {
        void run() throws Exception;
    }

    private static void run(String name, TestCase tc) {
        try {
            tc.run();
            passed++;
            System.out.println("  [PASS] " + name);
        } catch (Throwable t) {
            failed++;
            System.err.println("  [FAIL] " + name + ": " + t);
            t.printStackTrace(System.err);
        }
    }

    // -------------------------------------------------------------------------
    // 1. Lexicographic Log Freshness Ordering: (lastLogTerm, lastLogIndex)
    // -------------------------------------------------------------------------

    private static void testLogFreshnessOrdering() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-fresh-");
        try {
            RaftConfig cfg = threeNodeConfig(1, 29101, dir, RaftConfig.Policy.COMBINED, 11L);
            WalStorage wal = new WalStorage(dir);
            // Voter has 3 entries in term 2: (lastLogTerm=2, lastLogIndex=3)
            wal.saveMetadata(2, -1);
            wal.appendEntries(List.of(
                    LogEntry.put(1, 1, "k1", "v1", "c1", 1),
                    LogEntry.put(2, 2, "k2", "v2", "c1", 2),
                    LogEntry.put(3, 2, "k3", "v3", "c1", 3)
            ));

            try (RaftCore core = new RaftCore(cfg, wal, new TimerPolicy(cfg), new KvStateMachine(), new MockRpcClient())) {
                core.start(false);

                // Candidate with lower lastLogTerm=1 even though longer log (index=10) -> REJECT
                RpcTransport.VoteResponse r1 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(3, 2, 10, 1)).get(2, TimeUnit.SECONDS);
                assertEq(3, r1.term(), "Voter adopts higher term 3");
                assertFalse(r1.voteGranted(), "Lower lastLogTerm must be rejected despite higher index");

                // Candidate with same lastLogTerm=2 but shorter index=2 -> REJECT
                RpcTransport.VoteResponse r2 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(3, 2, 2, 2)).get(2, TimeUnit.SECONDS);
                assertFalse(r2.voteGranted(), "Same term with shorter index must be rejected");

                // Candidate with higher lastLogTerm=3 even with shorter index=1 -> GRANT
                RpcTransport.VoteResponse r3 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(3, 2, 1, 3)).get(2, TimeUnit.SECONDS);
                assertTrue(r3.voteGranted(), "Higher lastLogTerm must be granted even with shorter index");

                // Next term: equal (lastLogTerm=2, lastLogIndex=3) -> GRANT
                RpcTransport.VoteResponse r4 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(4, 3, 3, 2)).get(2, TimeUnit.SECONDS);
                assertTrue(r4.voteGranted(), "Equal (lastLogTerm, lastLogIndex) must be granted");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 2. Single Vote Per Term & Durable Metadata Persistence
    // -------------------------------------------------------------------------

    private static void testSingleVotePerTermAndDurability() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-vote-");
        try {
            RaftConfig cfg = threeNodeConfig(1, 29111, dir, RaftConfig.Policy.STANDARD, 22L);
            WalStorage wal = new WalStorage(dir);

            try (RaftCore core = new RaftCore(cfg, wal, new TimerPolicy(cfg), new KvStateMachine(), new MockRpcClient())) {
                core.start(false);

                // Grant vote to candidate 2 in term 5
                RpcTransport.VoteResponse r1 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(5, 2, 0, 0)).get(2, TimeUnit.SECONDS);
                assertTrue(r1.voteGranted(), "First vote in term 5 granted to node 2");
                assertEq(5, r1.term(), "Term updated to 5");

                // Verify metadata persisted durably before reply
                WalStorage.Metadata meta = wal.loadMetadata();
                assertEq(5, meta.currentTerm(), "meta.dat term == 5");
                assertEq(2, meta.votedFor(), "meta.dat votedFor == 2");

                // Reject different candidate 3 in same term 5
                RpcTransport.VoteResponse r2 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(5, 3, 10, 5)).get(2, TimeUnit.SECONDS);
                assertFalse(r2.voteGranted(), "Second candidate in same term must be rejected");

                // Idempotent retry from candidate 2 in same term 5 -> granted
                RpcTransport.VoteResponse r3 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(5, 2, 0, 0)).get(2, TimeUnit.SECONDS);
                assertTrue(r3.voteGranted(), "Idempotent vote retry from same candidate granted");

                // Stale lower term 4 -> rejected
                RpcTransport.VoteResponse r4 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(4, 3, 10, 4)).get(2, TimeUnit.SECONDS);
                assertFalse(r4.voteGranted(), "Lower-term RequestVote rejected");
                assertEq(5, r4.term(), "Reply carries current term 5");

                // Higher term 6 clears votedFor and grants to candidate 3
                RpcTransport.VoteResponse r5 = core.handleRequestVote(
                        new RpcTransport.VoteRequest(6, 3, 0, 0)).get(2, TimeUnit.SECONDS);
                assertTrue(r5.voteGranted(), "Higher term 6 allows voting for candidate 3");
                assertEq(3, wal.loadMetadata().votedFor(), "meta.dat updated votedFor == 3");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 3. Stale RPC Rejection & Bounded Single-In-Flight AppendEntries
    // -------------------------------------------------------------------------

    private static void testStaleRpcAndSingleInFlight() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-stale-");
        try {
            RaftConfig cfg = threeNodeConfig(1, 29121, dir, RaftConfig.Policy.BACKOFF, 33L);
            WalStorage wal = new WalStorage(dir);
            MockRpcClient mock = new MockRpcClient();

            try (RaftCore core = new RaftCore(cfg, wal, new TimerPolicy(cfg), new KvStateMachine(), mock)) {
                core.start(false);

                // Start election #1 (term 1): leave peer 2 & 3 vote futures pending
                core.triggerElectionTimeoutForTest().get(2, TimeUnit.SECONDS);
                assertEq(2, mock.voteCalls.size(), "Sent RequestVote to 2 peers in term 1");
                MockRpcClient.VoteCall term1VotePeer2 = mock.voteCalls.get(0);
                assertEq(1, term1VotePeer2.req.term(), "Campaign term is 1");

                // Candidate times out without majority -> starts election #2 (term 2), increments f=1
                core.triggerElectionTimeoutForTest().get(2, TimeUnit.SECONDS);
                RaftCore.StatusSnapshot s2 = core.getStatusSnapshot().get(2, TimeUnit.SECONDS);
                assertEq(2, s2.term(), "Term incremented to 2");
                assertEq(1, s2.failureStreak(), "Backoff failureStreak == 1");
                assertEq(1L, s2.failedRounds(), "failedRounds == 1");

                // Complete STALE term-1 vote response -> must be ignored!
                term1VotePeer2.future.complete(new RpcTransport.VoteResponse(1, true));
                core.flushEventLoopForTest().get(2, TimeUnit.SECONDS);
                assertEq("CANDIDATE", core.getStatusSnapshot().get(2, TimeUnit.SECONDS).role(),
                        "Stale term-1 vote must NOT elect candidate in term 2");

                // Complete term-2 vote from peer 2 -> achieves majority (self + peer 2 = 2/3) -> LEADER
                MockRpcClient.VoteCall term2VotePeer2 = mock.voteCalls.get(2);
                assertEq(2, term2VotePeer2.req.term(), "Second campaign term is 2");
                term2VotePeer2.future.complete(new RpcTransport.VoteResponse(2, true));
                core.flushEventLoopForTest().get(2, TimeUnit.SECONDS);

                RaftCore.StatusSnapshot leaderSnap = core.getStatusSnapshot().get(2, TimeUnit.SECONDS);
                assertEq("LEADER", leaderSnap.role(), "Node elected leader in term 2");
                assertEq(0, leaderSnap.failureStreak(), "Election win resets failureStreak=0");
                assertEq(1, leaderSnap.logLength(), "Leader appended current-term NOOP at index 1");
                assertEq(0, leaderSnap.commitIndex(), "NOOP not committed yet without majority ack");

                // Leader sent 1 initial AppendEntries per peer (total 2 in-flight)
                assertEq(2, mock.appendCalls.size(), "Initial AppendEntries dispatched to both peers");

                // Fire 5 more heartbeat ticks while both peers still have in-flight RPCs -> MUST NOT send duplicates!
                for (int i = 0; i < 5; i++) {
                    core.triggerHeartbeatTickForTest().get(2, TimeUnit.SECONDS);
                }
                assertEq(2, mock.appendCalls.size(), "Single-in-flight rule prevents duplicate concurrent RPCs");

                // Complete peer 2's AppendEntries with WRONG rpcId -> MUST be ignored!
                MockRpcClient.AppendCall peer2Call = mock.findAppendCallForPeer(2, 0);
                peer2Call.future.complete(new RpcTransport.AppendResponse(2, true, 1, peer2Call.req.rpcId() + 999L));
                core.flushEventLoopForTest().get(2, TimeUnit.SECONDS);
                assertEq(0, core.getStatusSnapshot().get(2, TimeUnit.SECONDS).commitIndex(),
                        "Response with mismatched rpcId must NOT advance commitIndex");

                // Now fire a heartbeat tick: peer 2's slot cleared after completion, so peer 2 gets new RPC (peer 3 still blocked)
                core.triggerHeartbeatTickForTest().get(2, TimeUnit.SECONDS);
                assertEq(3, mock.appendCalls.size(), "Peer 2 gets next RPC after prior slot cleared; peer 3 still single-in-flight");

                // Complete peer 2's new RPC with matching rpcId -> commits NOOP at index 1!
                MockRpcClient.AppendCall peer2Call2 = mock.findAppendCallForPeer(2, 1);
                peer2Call2.future.complete(new RpcTransport.AppendResponse(2, true, 1, peer2Call2.req.rpcId()));
                core.flushEventLoopForTest().get(2, TimeUnit.SECONDS);
                RaftCore.StatusSnapshot committed = core.getStatusSnapshot().get(2, TimeUnit.SECONDS);
                assertEq(1, committed.commitIndex(), "Valid rpcId majority ack commits NOOP at index 1");
                assertEq(1, committed.lastApplied(), "NOOP applied");

                // Stale lower-term AppendEntries to this leader must be rejected without stepdown
                RpcTransport.AppendResponse staleAe = core.handleAppendEntries(
                        new RpcTransport.AppendRequest(1, 3, 0, 0, List.of(), 0, 77L, 1L)
                ).get(2, TimeUnit.SECONDS);
                assertFalse(staleAe.success(), "Lower-term AppendEntries rejected");
                assertEq(2, staleAe.term(), "Returns current term 2");
                assertEq("LEADER", core.getStatusSnapshot().get(2, TimeUnit.SECONDS).role(), "Remains leader");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 4. Conflict Truncation & Log Repair on Follower
    // -------------------------------------------------------------------------

    private static void testConflictTruncationAndLogRepair() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-trunc-");
        try {
            RaftConfig cfg = threeNodeConfig(2, 29132, dir, RaftConfig.Policy.ADAPTIVE, 44L);
            WalStorage wal = new WalStorage(dir);
            wal.saveMetadata(2, -1);
            // Follower has index 1 (term 1, committed later) and conflicting uncommitted indices 2, 3 (term 1)
            wal.appendEntries(List.of(
                    LogEntry.put(1, 1, "a", "1", "c1", 1),
                    LogEntry.put(2, 1, "stale", "bad1", "c1", 2),
                    LogEntry.put(3, 1, "stale2", "bad2", "c1", 3)
            ));

            try (RaftCore core = new RaftCore(cfg, wal, new TimerPolicy(cfg), new KvStateMachine(), new MockRpcClient())) {
                core.start(false);

                // Leader in term 3 tries prevLogIndex=3, prevLogTerm=3 -> mismatch!
                RpcTransport.AppendResponse mismatch = core.handleAppendEntries(
                        new RpcTransport.AppendRequest(3, 1, 3, 3, List.of(), 0, 10L, 1L)
                ).get(2, TimeUnit.SECONDS);
                assertFalse(mismatch.success(), "Mismatched prevLogTerm rejected");
                assertEq(1, mismatch.conflictTerm(), "Reports conflictTerm=1");
                assertEq(1, mismatch.conflictIndex(), "Reports conflictIndex=1");

                // Leader sends prevLogIndex=1, prevLogTerm=1 with new term-3 entry at index 2 and leaderCommit=2
                LogEntry replacement = LogEntry.put(2, 3, "good", "ok", "c2", 1);
                RpcTransport.AppendResponse repaired = core.handleAppendEntries(
                        new RpcTransport.AppendRequest(3, 1, 1, 1, List.of(replacement), 2, 11L, 2L)
                ).get(2, TimeUnit.SECONDS);
                assertTrue(repaired.success(), "Conflict truncated and replacement appended");
                assertEq(2, repaired.matchedIndex(), "matchedIndex == 2");

                RaftCore.KvDumpSnapshot dump = core.getKvDumpSnapshot().get(2, TimeUnit.SECONDS);
                assertEq(2, dump.commitIndex(), "commitIndex == 2");
                assertEq(2, dump.lastApplied(), "lastApplied == 2");
                assertEq("1", dump.kv().get("a"), "Key 'a' applied");
                assertEq("ok", dump.kv().get("good"), "Replacement key 'good' applied");
                assertFalse(dump.kv().containsKey("stale"), "Conflicting uncommitted key 'stale' truncated");

                // Verify WAL replay matches repaired log cleanly!
                List<LogEntry> replayed = wal.replayLog();
                assertEq(2, replayed.size(), "WAL durably truncated to 2 entries");
                assertEq("good", replayed.get(1).key(), "WAL index 2 is replacement entry");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 5. Client {clientId, requestSeq} Deduplication & Conflict Rejection
    // -------------------------------------------------------------------------

    private static void testClientDeduplicationAndConflict() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-dedup-");
        try {
            // Single-node cluster for clean immediate commit of client commands
            RaftConfig cfg = RaftConfig.builder()
                    .nodeId(1)
                    .port(29141)
                    .dataDir(dir)
                    .policy(RaftConfig.Policy.STANDARD)
                    .seed(55L)
                    .build();
            WalStorage wal = new WalStorage(dir);

            try (RaftCore core = new RaftCore(cfg, wal, new TimerPolicy(cfg), new KvStateMachine(), new MockRpcClient())) {
                core.start(false);
                // Elect single node as leader (commits NOOP at index 1 immediately)
                core.triggerElectionTimeoutForTest().get(2, TimeUnit.SECONDS);
                assertEq("LEADER", core.getStatusSnapshot().get(2, TimeUnit.SECONDS).role(), "Single node elected leader");

                // 1. PUT k1=alpha (clientA, seq=1)
                RaftCore.ClientResponse put1 = core.submitClientCommand(LogEntry.OP_PUT, "k1", "alpha", "clientA", 1L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(put1.ok(), "PUT succeeds");
                assertFalse(put1.cached(), "First PUT is not cached");
                assertEq(2, put1.index(), "PUT at index 2");

                int logLenBeforeRetry = core.getStatusSnapshot().get(2, TimeUnit.SECONDS).logLength();

                // 2. Duplicate retry of PUT k1=alpha (clientA, seq=1) -> cached=true, no new log entry!
                RaftCore.ClientResponse put1Dup = core.submitClientCommand(LogEntry.OP_PUT, "k1", "alpha", "clientA", 1L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(put1Dup.ok(), "Duplicate PUT succeeds");
                assertTrue(put1Dup.cached(), "Duplicate PUT returns cached=true");
                assertEq(put1.index(), put1Dup.index(), "Returns original index 2");
                assertEq(logLenBeforeRetry, core.getStatusSnapshot().get(2, TimeUnit.SECONDS).logLength(),
                        "Cached duplicate does not append extra log entry");

                // 3. Reusing (clientA, seq=1) with DIFFERENT value -> 409 conflict!
                RaftCore.ClientResponse conflict = core.submitClientCommand(LogEntry.OP_PUT, "k1", "beta", "clientA", 1L)
                        .get(2, TimeUnit.SECONDS);
                assertFalse(conflict.ok(), "Conflicting reuse rejected");
                assertEq(409, conflict.httpStatus(), "HTTP 409 on conflict");
                assertEq(KvStateMachine.ERR_CLIENT_REQUEST_CONFLICT, conflict.error(), "Conflict error code");

                // 4. Log-ordered READ (clientA, seq=2)
                RaftCore.ClientResponse read1 = core.submitClientCommand(LogEntry.OP_READ, "k1", "", "clientA", 2L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(read1.ok() && read1.found(), "READ finds k1");
                assertEq("alpha", read1.value(), "READ returns 'alpha'");

                // 5. DELETE k1 (clientA, seq=3) -> existed=true; retry returns cached=true, existed=true
                RaftCore.ClientResponse del1 = core.submitClientCommand(LogEntry.OP_DELETE, "k1", "", "clientA", 3L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(del1.ok() && del1.existed(), "First DELETE existed=true");

                RaftCore.ClientResponse del1Dup = core.submitClientCommand(LogEntry.OP_DELETE, "k1", "", "clientA", 3L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(del1Dup.ok() && del1Dup.cached() && del1Dup.existed(),
                        "Retried DELETE returns cached=true, existed=true");

                // 6. Second DELETE with new seq=4 -> existed=false
                RaftCore.ClientResponse del2 = core.submitClientCommand(LogEntry.OP_DELETE, "k1", "", "clientA", 4L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(del2.ok() && !del2.existed(), "Second DELETE on absent key existed=false");

                // 7. READ after delete -> found=false
                RaftCore.ClientResponse read2 = core.submitClientCommand(LogEntry.OP_READ, "k1", "", "clientA", 5L)
                        .get(2, TimeUnit.SECONDS);
                assertTrue(read2.ok() && !read2.found(), "READ after DELETE returns found=false");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 6. Restart Recovery (Algorithm 6)
    // -------------------------------------------------------------------------

    private static void testRestartRecoveryAlgorithm6() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-restart-");
        try {
            RaftConfig cfg = threeNodeConfig(1, 29151, dir, RaftConfig.Policy.COMBINED, 66L);

            // First boot: populate durable term/vote and WAL entries
            try (WalStorage wal1 = new WalStorage(dir)) {
                wal1.saveMetadata(4, 2);
                wal1.appendEntries(List.of(
                        LogEntry.noop(1, 1),
                        LogEntry.put(2, 2, "x", "100", "c1", 1),
                        LogEntry.put(3, 4, "y", "200", "c1", 2)
                ));
            }

            // Restart node with existing dataDir
            WalStorage wal2 = new WalStorage(dir);
            try (RaftCore core = new RaftCore(cfg, wal2, new TimerPolicy(cfg), new KvStateMachine(), new MockRpcClient())) {
                core.start(false);

                // Immediately after restart: FOLLOWER, commitIndex=0, lastApplied=0, kvSize=0!
                RaftCore.StatusSnapshot s0 = core.getStatusSnapshot().get(2, TimeUnit.SECONDS);
                assertEq("FOLLOWER", s0.role(), "Restarted node starts as FOLLOWER");
                assertEq(4, s0.term(), "Restored currentTerm=4");
                assertEq(2, s0.votedFor(), "Restored votedFor=2");
                assertEq(3, s0.logLength(), "Restored 3 WAL entries");
                assertEq(0, s0.commitIndex(), "Volatile commitIndex=0 on restart");
                assertEq(0, s0.lastApplied(), "Volatile lastApplied=0 on restart");
                assertEq(0, s0.kvSize(), "KV map empty until leaderCommit received");

                // Leader advertises leaderCommit=2 (entry 3 not committed yet)
                RpcTransport.AppendResponse r = core.handleAppendEntries(
                        new RpcTransport.AppendRequest(4, 2, 3, 4, List.of(), 2, 1L, 1L)
                ).get(2, TimeUnit.SECONDS);
                assertTrue(r.success(), "AppendEntries accepted");

                RaftCore.KvDumpSnapshot dump = core.getKvDumpSnapshot().get(2, TimeUnit.SECONDS);
                assertEq(2, dump.commitIndex(), "commitIndex advanced to 2");
                assertEq(2, dump.lastApplied(), "lastApplied advanced to 2");
                assertEq("100", dump.kv().get("x"), "Committed key 'x' reconstructed");
                assertFalse(dump.kv().containsKey("y"), "Uncommitted key 'y' NOT applied prematurely");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 7. Fail-Safe Persistence Abort on IO Error
    // -------------------------------------------------------------------------

    private static void testFailSafePersistenceAbort() throws Exception {
        Path dir = Files.createTempDirectory("raft-test-failsafe-");
        try {
            RaftConfig cfg = threeNodeConfig(1, 29161, dir, RaftConfig.Policy.STANDARD, 77L);
            WalStorage wal = new WalStorage(dir);

            try (RaftCore core = new RaftCore(cfg, wal, new TimerPolicy(cfg), new KvStateMachine(), new MockRpcClient())) {
                core.start(false);
                // Close underlying WAL to force IOException on any persistence attempt
                wal.close();

                // Election attempt must abort WITHOUT changing term or role!
                core.triggerElectionTimeoutForTest().get(2, TimeUnit.SECONDS);
                RaftCore.StatusSnapshot snap = core.getStatusSnapshot().get(2, TimeUnit.SECONDS);
                assertEq("FOLLOWER", snap.role(), "Role remains FOLLOWER when saveMetadata fails");
                assertEq(0, snap.term(), "Term remains 0 when saveMetadata fails");
                assertEq(-1, snap.votedFor(), "votedFor remains -1 when saveMetadata fails");

                // Incoming RequestVote requiring saveMetadata must fail exceptionally rather than granting vote!
                boolean threw = false;
                try {
                    core.handleRequestVote(new RpcTransport.VoteRequest(2, 2, 0, 0)).get(2, TimeUnit.SECONDS);
                } catch (ExecutionException ee) {
                    threw = (ee.getCause() instanceof IOException);
                }
                assertTrue(threw, "handleRequestVote throws IOException instead of unsafe grant");
            }
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // 8. Live 3-Node HTTP + RpcTransport End-to-End Smoke Test
    // -------------------------------------------------------------------------

    private static void testLiveThreeNodeHttpCluster() throws Exception {
        Path baseDir = Files.createTempDirectory("raft-test-live3-");
        int[] ports = {29301, 29302, 29303};
        List<RaftHttpServer> servers = new ArrayList<>();
        List<RaftCore> cores = new ArrayList<>();
        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();

        try {
            String peerSpec = "1:" + ports[0] + ",2:" + ports[1] + ",3:" + ports[2];
            for (int i = 0; i < 3; i++) {
                int id = i + 1;
                RaftConfig cfg = RaftConfig.fromArgs(new String[]{
                        "--id", String.valueOf(id),
                        "--port", String.valueOf(ports[i]),
                        "--peers", peerSpec,
                        "--data", baseDir.resolve("node" + id).toString(),
                        "--policy", "COMBINED",
                        "--seed", String.valueOf(1000 + id),
                        "--d0-ms", "250",
                        "--r0-ms", "200"
                });
                FaultController fc = new FaultController(2000L + id);
                WalStorage wal = new WalStorage(cfg.dataDir, fc);
                TimerPolicy tp = new TimerPolicy(cfg, cfg.seed);
                KvStateMachine kv = new KvStateMachine();
                RpcTransport transport = new RpcTransport(cfg, fc);
                RaftCore core = new RaftCore(cfg, wal, tp, kv, transport);
                RaftHttpServer server = new RaftHttpServer(cfg, core, fc);
                core.start();
                server.start();
                cores.add(core);
                servers.add(server);
            }

            // Wait up to 6s for a single leader to emerge
            int leaderPort = -1;
            int followerPort = -1;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
            while (System.nanoTime() < deadline && leaderPort == -1) {
                for (int p : ports) {
                    HttpResponse<String> r = httpGet(client, "http://127.0.0.1:" + p + "/status");
                    if (r.statusCode() == 200 && r.body().contains("\"role\":\"LEADER\"")) {
                        leaderPort = p;
                    } else if (r.statusCode() == 200 && r.body().contains("\"role\":\"FOLLOWER\"")) {
                        followerPort = p;
                    }
                }
                if (leaderPort == -1) {
                    Thread.sleep(100);
                }
            }
            assertTrue(leaderPort > 0, "3-node live HTTP cluster elected a leader");
            if (followerPort == -1) {
                for (int p : ports) {
                    if (p != leaderPort) {
                        followerPort = p;
                        break;
                    }
                }
            }

            // Verify PUT on leader succeeds with 200
            HttpResponse<String> putResp = httpPut(
                    client,
                    "http://127.0.0.1:" + leaderPort + "/kv/hello?clientId=smoke&seq=1",
                    "world-raft"
            );
            assertEq(200, putResp.statusCode(), "PUT on leader returns 200: " + putResp.body());
            assertTrue(putResp.body().contains("\"ok\":true") && putResp.body().contains("\"value\":\"world-raft\""),
                    "PUT response JSON valid: " + putResp.body());

            // Verify PUT on follower returns 307 redirect with leaderPort
            HttpResponse<String> redirResp = httpPut(
                    client,
                    "http://127.0.0.1:" + followerPort + "/kv/hello2?clientId=smoke&seq=2",
                    "v2"
            );
            assertEq(307, redirResp.statusCode(), "Follower returns 307 redirect: " + redirResp.body());
            assertTrue(redirResp.body().contains("\"leaderPort\":" + leaderPort),
                    "307 body contains leaderPort: " + redirResp.body());

            // Verify log-ordered GET on leader returns world-raft
            HttpResponse<String> getResp = httpGet(
                    client,
                    "http://127.0.0.1:" + leaderPort + "/kv/hello?clientId=smoke&seq=3"
            );
            assertEq(200, getResp.statusCode(), "GET on leader returns 200");
            assertTrue(getResp.body().contains("\"found\":true") && getResp.body().contains("\"value\":\"world-raft\""),
                    "GET returns committed value: " + getResp.body());

            // Verify GET /kv-dump on leader
            HttpResponse<String> dumpResp = httpGet(client, "http://127.0.0.1:" + leaderPort + "/kv-dump");
            assertEq(200, dumpResp.statusCode(), "GET /kv-dump returns 200");
            assertTrue(dumpResp.body().contains("\"hello\":\"world-raft\""),
                    "/kv-dump contains committed KV entry: " + dumpResp.body());

            // Verify POST /admin/faults and GET /admin/faults
            HttpResponse<String> faultPost = httpPost(
                    client,
                    "http://127.0.0.1:" + followerPort + "/admin/faults",
                    "{\"dropPeers\":[1],\"baseDelayMs\":10,\"jitterMs\":5,\"lossRate\":0.05,\"storageStallMs\":0}"
            );
            assertEq(200, faultPost.statusCode(), "POST /admin/faults returns 200");
            assertTrue(faultPost.body().contains("\"dropPeers\":[1]") && faultPost.body().contains("\"baseDelayMs\":10"),
                    "Fault state reflected: " + faultPost.body());

            // Reset faults cleanly
            HttpResponse<String> faultReset = httpPost(
                    client,
                    "http://127.0.0.1:" + followerPort + "/admin/faults",
                    "{\"dropPeers\":[],\"baseDelayMs\":0,\"jitterMs\":0,\"lossRate\":0.0,\"storageStallMs\":0}"
            );
            assertEq(200, faultReset.statusCode(), "Reset faults returns 200");
            assertTrue(faultReset.body().contains("\"dropPeers\":[]"), "Faults cleared");
        } finally {
            for (RaftHttpServer s : servers) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }
            for (RaftCore c : cores) {
                try {
                    c.close();
                } catch (Exception ignored) {
                }
            }
            try {
                client.close();
            } catch (Exception ignored) {
            }
            deleteRecursive(baseDir);
        }
    }

    // -------------------------------------------------------------------------
    // Test Helpers & MockRpcClient
    // -------------------------------------------------------------------------

    private static final class MockRpcClient implements RaftCore.RpcClient {
        static final class VoteCall {
            final int peerId;
            final RpcTransport.VoteRequest req;
            final CompletableFuture<RpcTransport.VoteResponse> future = new CompletableFuture<>();

            VoteCall(int peerId, RpcTransport.VoteRequest req) {
                this.peerId = peerId;
                this.req = req;
            }
        }

        static final class AppendCall {
            final int peerId;
            final RpcTransport.AppendRequest req;
            final CompletableFuture<RpcTransport.AppendResponse> future = new CompletableFuture<>();

            AppendCall(int peerId, RpcTransport.AppendRequest req) {
                this.peerId = peerId;
                this.req = req;
            }
        }

        final List<VoteCall> voteCalls = new CopyOnWriteArrayList<>();
        final List<AppendCall> appendCalls = new CopyOnWriteArrayList<>();
        final Map<Integer, List<AppendCall>> appendsByPeer = new ConcurrentHashMap<>();

        @Override
        public CompletableFuture<RpcTransport.VoteResponse> sendRequestVote(int peerId, int peerPort, RpcTransport.VoteRequest req) {
            VoteCall vc = new VoteCall(peerId, req);
            voteCalls.add(vc);
            return vc.future;
        }

        @Override
        public CompletableFuture<RpcTransport.AppendResponse> sendAppendEntries(int peerId, int peerPort, RpcTransport.AppendRequest req) {
            AppendCall ac = new AppendCall(peerId, req);
            appendCalls.add(ac);
            appendsByPeer.computeIfAbsent(peerId, k -> new CopyOnWriteArrayList<>()).add(ac);
            return ac.future;
        }

        AppendCall findAppendCallForPeer(int peerId, int occurrence) {
            List<AppendCall> list = appendsByPeer.getOrDefault(peerId, List.of());
            if (occurrence >= list.size()) {
                throw new AssertionError("Missing AppendCall #" + occurrence + " for peer " + peerId + " (size=" + list.size() + ")");
            }
            return list.get(occurrence);
        }
    }

    private static RaftConfig threeNodeConfig(int nodeId, int port, Path dataDir, RaftConfig.Policy policy, long seed) {
        return RaftConfig.builder()
                .nodeId(nodeId)
                .port(port)
                .addPeer(1, port - nodeId + 1)
                .addPeer(2, port - nodeId + 2)
                .addPeer(3, port - nodeId + 3)
                .dataDir(dataDir)
                .policy(policy)
                .seed(seed)
                .build();
    }

    private static HttpResponse<String> httpGet(HttpClient client, String url) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(4))
                .GET()
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static HttpResponse<String> httpPut(HttpClient client, String url, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(4))
                .PUT(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static HttpResponse<String> httpPost(HttpClient client, String url, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(4))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static void deleteRecursive(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> s = Files.walk(root)) {
            s.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("Assertion failed: " + msg);
        }
    }

    private static void assertFalse(boolean cond, String msg) {
        if (cond) {
            throw new AssertionError("Assertion failed (expected false): " + msg);
        }
    }

    private static void assertEq(Object expected, Object actual, String msg) {
        if ((expected == null && actual != null) || (expected != null && !expected.equals(actual))) {
            throw new AssertionError(msg + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }
}
