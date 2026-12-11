package raft;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Single-owner Raft consensus engine implementing:
 * - Election with lexicographic (lastLogTerm, lastLogIndex) freshness & single vote per term
 * - Fail-safe WAL/metadata persistence before role transitions and RPC replies
 * - Generation-stamped follower & candidate timers integrated with TimerPolicy
 * - Bounded single-in-flight AppendEntries per follower with rpcId/range validation & fast backtrack
 * - Current-term majority commitment, ordered KvStateMachine apply, and client deduplication
 * - Crash-recovery restart without snapshots (Algorithm 6)
 */
public final class RaftCore implements AutoCloseable {

    public enum Role {
        FOLLOWER,
        CANDIDATE,
        LEADER
    }

    /**
     * Abstraction for sending Raft peer RPCs (implemented by RpcTransport in production
     * and by deterministic mocks in unit tests).
     */
    public interface RpcClient extends AutoCloseable {
        CompletableFuture<RpcTransport.VoteResponse> sendRequestVote(
                int peerId, int peerPort, RpcTransport.VoteRequest req);

        CompletableFuture<RpcTransport.AppendResponse> sendAppendEntries(
                int peerId, int peerPort, RpcTransport.AppendRequest req);

        @Override
        default void close() {}
    }

    public record StatusSnapshot(
            int id,
            int port,
            String role,
            int term,
            int leaderId,
            int votedFor,
            int commitIndex,
            int lastApplied,
            int logLength,
            int lastLogTerm,
            String policy,
            double estimateDMs,
            double muMs,
            double devMs,
            int sampleCount,
            int failureStreak,
            long electionAttempts,
            long failedRounds,
            long falseSuspicions,
            long splitVotes,
            long leaderStepdowns,
            long walSyncCount,
            double walAvgSyncMs,
            int kvSize
    ) {}

    public record KvDumpSnapshot(
            int id,
            String role,
            int term,
            int commitIndex,
            int lastApplied,
            Map<String, String> kv,
            List<LogEntry> recentLog
    ) {}

    public record ClientResponse(
            int httpStatus,
            boolean ok,
            String op,
            String key,
            String value,
            boolean found,
            boolean existed,
            int index,
            int term,
            int leaderId,
            int leaderPort,
            boolean cached,
            String error
    ) {
        static ClientResponse fromApply(KvStateMachine.ApplyResult r, int leaderId, int leaderPort) {
            if (!r.ok()) {
                return new ClientResponse(
                        409, false, r.op(), r.key(), "", false, false,
                        r.index(), r.term(), leaderId, leaderPort, false, r.error()
                );
            }
            return new ClientResponse(
                    200, true, r.op(), r.key(), r.value(), r.found(), r.existed(),
                    r.index(), r.term(), leaderId, leaderPort, r.cached(), ""
            );
        }

        static ClientResponse notLeader(int leaderId, int leaderPort) {
            if (leaderId > 0 && leaderPort > 0) {
                return new ClientResponse(
                        307, false, "", "", "", false, false,
                        0, 0, leaderId, leaderPort, false, "NOT_LEADER"
                );
            }
            return new ClientResponse(
                    503, false, "", "", "", false, false,
                    0, 0, -1, -1, false, "NO_LEADER"
            );
        }

        static ClientResponse timeout(int leaderId, int leaderPort) {
            return new ClientResponse(
                    504, false, "", "", "", false, false,
                    0, 0, leaderId, leaderPort, false, "TIMEOUT"
            );
        }

        static ClientResponse badRequest(String error) {
            return new ClientResponse(
                    400, false, "", "", "", false, false,
                    0, 0, -1, -1, false, error
            );
        }

        static ClientResponse conflict(String error) {
            return new ClientResponse(
                    409, false, "", "", "", false, false,
                    0, 0, -1, -1, false, error
            );
        }

        static ClientResponse storageError(String error) {
            return new ClientResponse(
                    500, false, "", "", "", false, false,
                    0, 0, -1, -1, false, error
            );
        }
    }

    private static final class PendingClient {
        final int index;
        final int term;
        final String op;
        final String key;
        final String value;
        final String clientId;
        final long requestSeq;
        final List<CompletableFuture<ClientResponse>> futures = new ArrayList<>(1);
        ScheduledFuture<?> timeoutTask;

        PendingClient(int index, int term, String op, String key, String value, String clientId, long requestSeq) {
            this.index = index;
            this.term = term;
            this.op = op;
            this.key = key;
            this.value = value;
            this.clientId = clientId;
            this.requestSeq = requestSeq;
        }

        void completeAll(ClientResponse resp) {
            if (timeoutTask != null) {
                timeoutTask.cancel(false);
                timeoutTask = null;
            }
            for (CompletableFuture<ClientResponse> f : futures) {
                f.complete(resp);
            }
            futures.clear();
        }
    }

    private static final int MAX_ENTRIES_PER_RPC = 64;

    private final RaftConfig config;
    private final WalStorage storage;
    private final TimerPolicy timerPolicy;
    private final KvStateMachine stateMachine;
    private final RpcClient rpcClient;
    private final ScheduledExecutorService eventLoop;

    // Durable state mirrored in memory (mutated only on eventLoop)
    private int currentTerm = 0;
    private int votedFor = -1;
    private final List<LogEntry> log = new ArrayList<>();

    // Volatile Raft state
    private Role role = Role.FOLLOWER;
    private int leaderId = -1;
    private int commitIndex = 0;
    private int lastApplied = 0;
    private int leaderNoopIndex = -1;

    // Candidate state
    private final Set<Integer> votesGranted = new HashSet<>();
    private int voteRejectionsThisTerm = 0;

    // Leader replication state (bounded: at most 1 AppendEntries in flight per follower)
    private final Map<Integer, Integer> nextIndex = new HashMap<>();
    private final Map<Integer, Integer> matchIndex = new HashMap<>();
    private final Map<Integer, Long> inFlightRpcId = new HashMap<>();
    private final Map<Integer, Integer> inFlightSentPrev = new HashMap<>();
    private final Map<Integer, Integer> inFlightSentLast = new HashMap<>();
    private final Map<Integer, Boolean> needsFollowUp = new HashMap<>();
    private long nextRpcId = 0L;
    private long heartbeatSeq = 0L;

    // Pending client commands keyed by log index
    private final Map<Integer, PendingClient> pendingClients = new LinkedHashMap<>();

    // Generation-stamped timers
    private long timerGen = 0L;
    private ScheduledFuture<?> electionTask;
    private ScheduledFuture<?> heartbeatTask;
    private boolean autoTimersEnabled = true;
    private volatile boolean started = false;
    private volatile boolean stopped = false;

    // Telemetry counters
    private long electionAttempts = 0L;
    private long failedRounds = 0L;
    private long falseSuspicions = 0L;
    private long splitVotes = 0L;
    private long leaderStepdowns = 0L;

    public RaftCore(
            RaftConfig config,
            WalStorage storage,
            TimerPolicy timerPolicy,
            KvStateMachine stateMachine,
            RpcClient rpcClient
    ) {
        this.config = Objects.requireNonNull(config, "config");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.timerPolicy = Objects.requireNonNull(timerPolicy, "timerPolicy");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.rpcClient = Objects.requireNonNull(rpcClient, "rpcClient");
        this.log.add(LogEntry.SENTINEL);
        this.eventLoop = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-core-n" + config.nodeId);
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Recovers durable metadata and WAL (Algorithm 6) and starts protocol timers.
     */
    public void start() throws IOException {
        start(true);
    }

    /**
     * Recovers durable state (Algorithm 6). Pass enableTimers=false in deterministic unit tests.
     */
    public void start(boolean enableTimers) throws IOException {
        CompletableFuture<Void> initFuture = new CompletableFuture<>();
        eventLoop.execute(() -> {
            try {
                if (started) {
                    initFuture.complete(null);
                    return;
                }
                this.autoTimersEnabled = enableTimers;
                recoverFromStorage();
                this.started = true;
                armFollowerTimer();
                initFuture.complete(null);
            } catch (Throwable t) {
                initFuture.completeExceptionally(t);
            }
        });
        try {
            initFuture.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during RaftCore startup", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException ioe) {
                throw ioe;
            }
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IOException("Failed to start RaftCore", cause);
        }
    }

    private void recoverFromStorage() throws IOException {
        WalStorage.Metadata meta = storage.loadMetadata();
        List<LogEntry> replayed = storage.replayLog();

        this.currentTerm = meta.currentTerm();
        this.votedFor = meta.votedFor();
        this.log.clear();
        this.log.add(LogEntry.SENTINEL);
        for (int i = 0; i < replayed.size(); i++) {
            LogEntry entry = replayed.get(i);
            int expectedIndex = i + 1;
            if (entry.index() != expectedIndex) {
                throw new IOException("Corrupt replayed WAL index: expected " + expectedIndex + ", got " + entry.index());
            }
            this.log.add(entry);
        }

        // Algorithm 6: start as follower, volatile commit/apply = 0, clear KV & dedup, clear policy
        this.role = Role.FOLLOWER;
        this.leaderId = -1;
        this.commitIndex = 0;
        this.lastApplied = 0;
        this.leaderNoopIndex = -1;
        this.votesGranted.clear();
        this.voteRejectionsThisTerm = 0;
        this.stateMachine.clear();
        this.timerPolicy.onRestart();
    }

    // -------------------------------------------------------------------------
    // Public Async Entry Points (All serialized onto eventLoop)
    // -------------------------------------------------------------------------

    public CompletableFuture<RpcTransport.VoteResponse> handleRequestVote(RpcTransport.VoteRequest req) {
        Objects.requireNonNull(req, "req");
        CompletableFuture<RpcTransport.VoteResponse> future = new CompletableFuture<>();
        if (stopped) {
            future.completeExceptionally(new IOException("RaftCore stopped"));
            return future;
        }
        eventLoop.execute(() -> {
            try {
                if (stopped) {
                    future.completeExceptionally(new IOException("RaftCore stopped"));
                    return;
                }
                future.complete(onRequestVote(req));
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    public CompletableFuture<RpcTransport.AppendResponse> handleAppendEntries(RpcTransport.AppendRequest req) {
        Objects.requireNonNull(req, "req");
        final long receiveNanos = System.nanoTime();
        CompletableFuture<RpcTransport.AppendResponse> future = new CompletableFuture<>();
        if (stopped) {
            future.completeExceptionally(new IOException("RaftCore stopped"));
            return future;
        }
        eventLoop.execute(() -> {
            try {
                if (stopped) {
                    future.completeExceptionally(new IOException("RaftCore stopped"));
                    return;
                }
                future.complete(onAppendEntries(req, receiveNanos));
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    public CompletableFuture<ClientResponse> submitClientCommand(
            String op,
            String key,
            String value,
            String clientId,
            long requestSeq
    ) {
        CompletableFuture<ClientResponse> future = new CompletableFuture<>();
        if (stopped) {
            future.complete(ClientResponse.notLeader(-1, -1));
            return future;
        }
        eventLoop.execute(() -> {
            try {
                if (stopped) {
                    future.complete(ClientResponse.notLeader(-1, -1));
                    return;
                }
                onClientCommand(op, key, value, clientId, requestSeq, future);
            } catch (Throwable t) {
                future.complete(ClientResponse.storageError("INTERNAL_ERROR: " + t.getMessage()));
            }
        });
        return future;
    }

    public CompletableFuture<StatusSnapshot> getStatusSnapshot() {
        CompletableFuture<StatusSnapshot> future = new CompletableFuture<>();
        if (stopped) {
            future.completeExceptionally(new IOException("RaftCore stopped"));
            return future;
        }
        eventLoop.execute(() -> future.complete(buildStatusSnapshot()));
        return future;
    }

    public CompletableFuture<KvDumpSnapshot> getKvDumpSnapshot() {
        CompletableFuture<KvDumpSnapshot> future = new CompletableFuture<>();
        if (stopped) {
            future.completeExceptionally(new IOException("RaftCore stopped"));
            return future;
        }
        eventLoop.execute(() -> future.complete(buildKvDumpSnapshot()));
        return future;
    }

    /**
     * Deterministic test hook: simulates firing the current armed election timer.
     */
    public CompletableFuture<Void> triggerElectionTimeoutForTest() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        eventLoop.execute(() -> {
            try {
                onElectionTimerFired(timerGen);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    /**
     * Deterministic test hook: triggers one scheduled heartbeat tick if leader.
     */
    public CompletableFuture<Void> triggerHeartbeatTickForTest() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        eventLoop.execute(() -> {
            try {
                onHeartbeatTick();
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        return future;
    }

    /**
     * Deterministic test hook: returns a copy of the current in-memory log (including sentinel at 0).
     */
    public CompletableFuture<List<LogEntry>> getLogSnapshotForTest() {
        CompletableFuture<List<LogEntry>> future = new CompletableFuture<>();
        eventLoop.execute(() -> future.complete(List.copyOf(log)));
        return future;
    }

    /**
     * Deterministic test hook: runs a barrier task on the event loop to flush pending callbacks.
     */
    public CompletableFuture<Void> flushEventLoopForTest() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        eventLoop.execute(() -> future.complete(null));
        return future;
    }

    @Override
    public void close() {
        if (stopped) {
            return;
        }
        stopped = true;
        CompletableFuture<Void> done = new CompletableFuture<>();
        try {
            eventLoop.execute(() -> {
                cancelElectionTimer();
                cancelHeartbeatTimer();
                failAllPendingClients(-1);
                done.complete(null);
            });
            done.get(1, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // Best-effort graceful drain
        }
        eventLoop.shutdownNow();
        try {
            rpcClient.close();
        } catch (Exception ignored) {
            // Best-effort
        }
        try {
            storage.close();
        } catch (IOException ignored) {
            // Best-effort
        }
    }

    // -------------------------------------------------------------------------
    // Election & Voting (Algorithm 1 & Algorithm 4)
    // -------------------------------------------------------------------------

    private void onElectionTimerFired(long firedGen) {
        if (stopped || firedGen != timerGen || role == Role.LEADER) {
            return;
        }
        if (role == Role.CANDIDATE) {
            failedRounds++;
            if (voteRejectionsThisTerm > 0) {
                splitVotes++;
            }
            timerPolicy.onElectionFailure();
        }
        startElection();
    }

    private void startElection() {
        int nextTerm = currentTerm + 1;
        // Fail-safe persistence BEFORE mutating term/vote/role or requesting votes
        try {
            storage.saveMetadata(nextTerm, config.nodeId);
        } catch (IOException e) {
            System.err.println("[Node " + config.nodeId + "] FAIL-SAFE: saveMetadata failed on election start: " + e.getMessage());
            armFollowerTimer();
            return;
        }

        role = Role.CANDIDATE;
        leaderId = -1;
        currentTerm = nextTerm;
        votedFor = config.nodeId;
        votesGranted.clear();
        votesGranted.add(config.nodeId);
        voteRejectionsThisTerm = 0;
        electionAttempts++;

        // Clear heartbeat sampling history on entering candidacy; keep failureStreak (f)
        timerPolicy.onTermOrRoleReset();
        armCandidateTimer();

        if (votesGranted.size() >= config.majority()) {
            becomeLeader();
            return;
        }

        final int campaignTerm = currentTerm;
        RpcTransport.VoteRequest req = new RpcTransport.VoteRequest(
                campaignTerm,
                config.nodeId,
                lastLogIndex(),
                lastLogTerm()
        );

        for (RaftConfig.PeerInfo peer : config.peers.values()) {
            final int peerId = peer.id();
            rpcClient.sendRequestVote(peerId, peer.port(), req)
                    .whenComplete((resp, err) -> {
                        if (!stopped) {
                            eventLoop.execute(() -> onVoteResponse(peerId, campaignTerm, resp, err));
                        }
                    });
        }
    }

    private RpcTransport.VoteResponse onRequestVote(RpcTransport.VoteRequest req) throws IOException {
        if (req.term() > currentTerm) {
            boolean wasLeader = (role == Role.LEADER);
            adoptHigherTerm(req.term());
            if (wasLeader) {
                leaderStepdowns++;
                falseSuspicions++;
            }
        }
        if (req.term() < currentTerm) {
            return new RpcTransport.VoteResponse(currentTerm, false);
        }

        boolean upToDate = isCandidateLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
        boolean voteAvailable = (votedFor == -1 || votedFor == req.candidateId());
        boolean grant = upToDate && voteAvailable;

        if (grant) {
            if (votedFor != req.candidateId()) {
                // Fail-safe: persist vote BEFORE updating state or replying true
                storage.saveMetadata(currentTerm, req.candidateId());
                votedFor = req.candidateId();
            }
            role = Role.FOLLOWER;
            leaderId = -1;
            armFollowerTimer(); // Granting a vote refreshes follower timer (without heartbeat sample)
        }
        return new RpcTransport.VoteResponse(currentTerm, grant);
    }

    private void onVoteResponse(int peerId, int campaignTerm, RpcTransport.VoteResponse resp, Throwable err) {
        if (stopped || err != null || resp == null) {
            return;
        }
        if (resp.term() > currentTerm) {
            try {
                // Higher-term vote response without leader contact: step down, keep f
                adoptHigherTerm(resp.term());
            } catch (IOException e) {
                System.err.println("[Node " + config.nodeId + "] FAIL-SAFE: saveMetadata failed on higher-term vote response: " + e.getMessage());
            }
            return;
        }
        if (role != Role.CANDIDATE || campaignTerm != currentTerm || resp.term() != currentTerm) {
            return;
        }
        if (resp.voteGranted()) {
            if (votesGranted.add(peerId) && votesGranted.size() >= config.majority()) {
                becomeLeader();
            }
        } else {
            voteRejectionsThisTerm++;
        }
    }

    private boolean isCandidateLogUpToDate(int candLastTerm, int candLastIndex) {
        int myLastTerm = lastLogTerm();
        if (candLastTerm != myLastTerm) {
            return candLastTerm > myLastTerm;
        }
        return candLastIndex >= lastLogIndex();
    }

    private void becomeLeader() {
        int noopIdx = lastLogIndex() + 1;
        LogEntry noop = LogEntry.noop(noopIdx, currentTerm);
        // Fail-safe: append & fsync current-term NOOP BEFORE assuming leadership
        try {
            storage.appendEntry(noop);
        } catch (IOException e) {
            System.err.println("[Node " + config.nodeId + "] FAIL-SAFE: appendEntry(NOOP) failed on becomeLeader: " + e.getMessage());
            role = Role.FOLLOWER;
            leaderId = -1;
            votesGranted.clear();
            armFollowerTimer();
            return;
        }

        log.add(noop);
        role = Role.LEADER;
        leaderId = config.nodeId;
        leaderNoopIndex = noopIdx;
        votesGranted.clear();
        voteRejectionsThisTerm = 0;
        cancelElectionTimer();

        // Reset failure streak (f = 0) and clear follower sampling history
        timerPolicy.onValidLeaderContact();
        timerPolicy.onTermOrRoleReset();

        // Initialize leader replication tracking
        nextIndex.clear();
        matchIndex.clear();
        inFlightRpcId.clear();
        inFlightSentPrev.clear();
        inFlightSentLast.clear();
        needsFollowUp.clear();
        int initialNext = lastLogIndex() + 1;
        for (int peerId : config.peers.keySet()) {
            nextIndex.put(peerId, initialNext);
            matchIndex.put(peerId, 0);
            inFlightRpcId.put(peerId, 0L);
            inFlightSentPrev.put(peerId, 0);
            inFlightSentLast.put(peerId, 0);
            needsFollowUp.put(peerId, false);
        }
        heartbeatSeq = 0L;

        // Single-node cluster commits NOOP immediately
        advanceLeaderCommitIndex();

        // Immediate initial AppendEntries (tagged as first scheduled heartbeat)
        long seq = ++heartbeatSeq;
        broadcastAppendEntries(seq);
        startHeartbeatTimer();
    }

    // -------------------------------------------------------------------------
    // Log Replication & Commitment (Algorithms 2 & 3)
    // -------------------------------------------------------------------------

    private void onHeartbeatTick() {
        if (stopped || role != Role.LEADER) {
            return;
        }
        long seq = ++heartbeatSeq;
        broadcastAppendEntries(seq);
    }

    private void broadcastAppendEntries(long scheduledHeartbeatSeq) {
        if (role != Role.LEADER) {
            return;
        }
        for (int peerId : config.peers.keySet()) {
            maybeSendAppendEntries(peerId, scheduledHeartbeatSeq);
        }
    }

    private void maybeSendAppendEntries(int peerId, long scheduledHeartbeatSeq) {
        if (stopped || role != Role.LEADER) {
            return;
        }
        RaftConfig.PeerInfo peer = config.peers.get(peerId);
        if (peer == null) {
            return;
        }
        // Bounded outbound work: strictly at most ONE AppendEntries in flight per follower
        if (inFlightRpcId.getOrDefault(peerId, 0L) != 0L) {
            if (scheduledHeartbeatSeq == 0L) {
                needsFollowUp.put(peerId, true);
            }
            return;
        }

        int nIdx = nextIndex.getOrDefault(peerId, lastLogIndex() + 1);
        if (nIdx < 1) {
            nIdx = 1;
            nextIndex.put(peerId, 1);
        }
        if (nIdx > lastLogIndex() + 1) {
            nIdx = lastLogIndex() + 1;
            nextIndex.put(peerId, nIdx);
        }

        int prevIdx = nIdx - 1;
        int prevTerm = log.get(prevIdx).term();
        List<LogEntry> batch;
        if (nIdx <= lastLogIndex()) {
            int endIdx = Math.min(lastLogIndex(), nIdx + MAX_ENTRIES_PER_RPC - 1);
            batch = List.copyOf(log.subList(nIdx, endIdx + 1));
        } else {
            batch = List.of();
        }

        long rpcId = ++nextRpcId;
        int sendTerm = currentTerm;
        inFlightRpcId.put(peerId, rpcId);
        inFlightSentPrev.put(peerId, prevIdx);
        inFlightSentLast.put(peerId, prevIdx + batch.size());
        needsFollowUp.put(peerId, false);

        RpcTransport.AppendRequest req = new RpcTransport.AppendRequest(
                sendTerm,
                config.nodeId,
                prevIdx,
                prevTerm,
                batch,
                commitIndex,
                rpcId,
                scheduledHeartbeatSeq
        );

        rpcClient.sendAppendEntries(peerId, peer.port(), req)
                .whenComplete((resp, err) -> {
                    if (!stopped) {
                        eventLoop.execute(() -> onAppendResponse(peerId, sendTerm, rpcId, resp, err));
                    }
                });
    }

    private void onAppendResponse(
            int peerId,
            int sendTerm,
            long rpcId,
            RpcTransport.AppendResponse resp,
            Throwable err
    ) {
        if (stopped) {
            return;
        }
        if (resp != null && resp.term() > currentTerm) {
            boolean wasLeader = (role == Role.LEADER);
            try {
                adoptHigherTerm(resp.term());
                if (wasLeader) {
                    leaderStepdowns++;
                    falseSuspicions++;
                }
            } catch (IOException e) {
                System.err.println("[Node " + config.nodeId + "] FAIL-SAFE: saveMetadata failed on higher-term append response: " + e.getMessage());
            }
            return;
        }

        if (role != Role.LEADER || sendTerm != currentTerm) {
            return;
        }
        // Validate rpcId matches the active in-flight RPC for this peer
        if (inFlightRpcId.getOrDefault(peerId, 0L) != rpcId) {
            return;
        }

        int sentPrev = inFlightSentPrev.getOrDefault(peerId, 0);
        int sentLast = inFlightSentLast.getOrDefault(peerId, 0);
        inFlightRpcId.put(peerId, 0L);

        if (err != null || resp == null) {
            // Transport failure/timeout: do not spin-retry immediately; next 50ms heartbeat tick retries
            return;
        }
        if (resp.rpcId() != rpcId || resp.term() != currentTerm) {
            return;
        }

        if (resp.success()) {
            // Validate matchedIndex lies within the sent range
            int reported = resp.matchedIndex();
            if (reported < sentPrev || reported > sentLast) {
                reported = Math.max(sentPrev, Math.min(reported, sentLast));
            }
            int prevMatch = matchIndex.getOrDefault(peerId, 0);
            int newMatch = Math.max(prevMatch, reported);
            matchIndex.put(peerId, newMatch);
            nextIndex.put(peerId, newMatch + 1);

            advanceLeaderCommitIndex();

            if (nextIndex.get(peerId) <= lastLogIndex() || Boolean.TRUE.equals(needsFollowUp.get(peerId))) {
                maybeSendAppendEntries(peerId, 0L);
            }
        } else {
            // Log conflict: fast backtrack with guaranteed strict decrement >= 1
            int oldNext = nextIndex.getOrDefault(peerId, 1);
            int newNext = oldNext - 1;
            if (resp.conflictTerm() > 0) {
                int lastIdxOfTerm = findLastIndexOfTerm(resp.conflictTerm());
                if (lastIdxOfTerm > 0) {
                    newNext = lastIdxOfTerm + 1;
                } else if (resp.conflictIndex() > 0) {
                    newNext = resp.conflictIndex();
                }
            } else if (resp.conflictIndex() > 0) {
                newNext = resp.conflictIndex();
            }
            newNext = Math.max(1, Math.min(newNext, Math.max(1, oldNext - 1)));
            nextIndex.put(peerId, newNext);

            // Immediately repair follower log
            maybeSendAppendEntries(peerId, 0L);
        }
    }

    private RpcTransport.AppendResponse onAppendEntries(RpcTransport.AppendRequest req, long receiveNanos) throws IOException {
        if (req.term() < currentTerm) {
            return new RpcTransport.AppendResponse(currentTerm, false, 0, req.rpcId());
        }

        boolean wasCandidate = (role == Role.CANDIDATE);
        boolean wasLeader = (role == Role.LEADER);

        if (req.term() > currentTerm) {
            adoptHigherTerm(req.term());
            if (wasLeader) {
                leaderStepdowns++;
                falseSuspicions++;
            } else if (wasCandidate) {
                falseSuspicions++;
            }
        } else if (wasCandidate) {
            // Candidate received AppendEntries from valid leader in the same term
            falseSuspicions++;
            role = Role.FOLLOWER;
            votesGranted.clear();
            voteRejectionsThisTerm = 0;
            timerPolicy.onTermOrRoleReset();
        } else if (wasLeader) {
            // Defensive stepdown (should never happen in same term under Election Safety)
            role = Role.FOLLOWER;
            clearLeaderReplicationState();
            cancelHeartbeatTimer();
            failAllPendingClients(req.leaderId());
            timerPolicy.onTermOrRoleReset();
        }

        // Valid current/higher-term leader contact: reset f = 0 and refresh follower deadline
        // even if prevLog matching fails below (Algorithm 2).
        leaderId = req.leaderId();
        timerPolicy.onValidLeaderContact();
        if (req.heartbeatSeq() > 0L) {
            timerPolicy.onScheduledHeartbeat(currentTerm, req.leaderId(), req.heartbeatSeq(), receiveNanos);
        }
        armFollowerTimer();

        // Previous-log matching check
        if (req.prevLogIndex() < 0) {
            return new RpcTransport.AppendResponse(currentTerm, false, 0, req.rpcId(), -1, 1);
        }
        if (req.prevLogIndex() > lastLogIndex()) {
            return new RpcTransport.AppendResponse(currentTerm, false, 0, req.rpcId(), -1, lastLogIndex() + 1);
        }
        if (log.get(req.prevLogIndex()).term() != req.prevLogTerm()) {
            int conflictTerm = log.get(req.prevLogIndex()).term();
            int conflictIndex = findFirstIndexOfTerm(conflictTerm);
            return new RpcTransport.AppendResponse(currentTerm, false, 0, req.rpcId(), conflictTerm, conflictIndex);
        }

        // Validate incoming entries and locate any conflict or new suffix
        List<LogEntry> incoming = req.entries();
        int truncateFromIndex = -1;
        List<LogEntry> toAppend = null;
        int expectedIdx = req.prevLogIndex() + 1;

        for (LogEntry entry : incoming) {
            if (entry.index() != expectedIdx) {
                throw new IllegalArgumentException(
                        "Non-contiguous AppendEntries index: expected " + expectedIdx + ", got " + entry.index());
            }
            if (truncateFromIndex == -1 && expectedIdx <= lastLogIndex()) {
                LogEntry local = log.get(expectedIdx);
                if (local.term() != entry.term()) {
                    if (expectedIdx <= commitIndex) {
                        throw new IllegalStateException(
                                "Raft safety violation: conflicting term at committed index " + expectedIdx
                                        + " (commitIndex=" + commitIndex + ")");
                    }
                    truncateFromIndex = expectedIdx;
                    toAppend = new ArrayList<>();
                    toAppend.add(entry);
                }
            } else {
                if (toAppend == null) {
                    toAppend = new ArrayList<>();
                }
                toAppend.add(entry);
            }
            expectedIdx++;
        }

        // Fail-safe persistence: truncate and/or append + fsync BEFORE mutating in-memory log or replying success
        if (truncateFromIndex != -1) {
            storage.truncateFrom(truncateFromIndex);
            log.subList(truncateFromIndex, log.size()).clear();
        }
        if (toAppend != null && !toAppend.isEmpty()) {
            storage.appendEntries(toAppend);
            log.addAll(toAppend);
        }

        int matched = req.prevLogIndex() + incoming.size();
        if (req.leaderCommit() > commitIndex) {
            int newCommit = Math.min(req.leaderCommit(), matched);
            if (newCommit > commitIndex) {
                commitIndex = newCommit;
                applyCommittedEntries();
            }
        }

        return new RpcTransport.AppendResponse(currentTerm, true, matched, req.rpcId());
    }

    private void advanceLeaderCommitIndex() {
        if (role != Role.LEADER) {
            return;
        }
        int majority = config.majority();
        int advancedTo = commitIndex;

        for (int n = lastLogIndex(); n > commitIndex; n--) {
            // Never commit old-term entries solely by replica count; require currentTerm entry
            if (log.get(n).term() != currentTerm) {
                continue;
            }
            // Count leader itself (already WAL-synced before entering log)
            int replicas = 1;
            for (int peerId : config.peers.keySet()) {
                if (matchIndex.getOrDefault(peerId, 0) >= n) {
                    replicas++;
                }
            }
            if (replicas >= majority) {
                advancedTo = n;
                break;
            }
        }

        if (advancedTo > commitIndex) {
            commitIndex = advancedTo;
            applyCommittedEntries();
            // Notify followers promptly of updated commitIndex (non-heartbeat RPC)
            broadcastAppendEntries(0L);
        }
    }

    private void applyCommittedEntries() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = log.get(lastApplied);
            KvStateMachine.ApplyResult result = stateMachine.apply(entry);

            PendingClient pending = pendingClients.remove(lastApplied);
            if (pending != null) {
                if (pending.term == entry.term()
                        && pending.op.equals(entry.op())
                        && pending.key.equals(entry.key())) {
                    pending.completeAll(ClientResponse.fromApply(result, config.nodeId, config.port));
                } else {
                    pending.completeAll(ClientResponse.notLeader(leaderId, peerPortOf(leaderId)));
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Client Request Handling (Algorithm 5)
    // -------------------------------------------------------------------------

    private void onClientCommand(
            String op,
            String key,
            String value,
            String clientId,
            long requestSeq,
            CompletableFuture<ClientResponse> future
    ) {
        if (op == null || (!LogEntry.OP_PUT.equals(op) && !LogEntry.OP_DELETE.equals(op) && !LogEntry.OP_READ.equals(op))) {
            future.complete(ClientResponse.badRequest("INVALID_OP"));
            return;
        }
        if (key == null || key.isEmpty()) {
            future.complete(ClientResponse.badRequest("EMPTY_KEY"));
            return;
        }
        String normVal = (value == null) ? "" : value;
        String normCid = (clientId == null) ? "" : clientId;

        if (role != Role.LEADER) {
            future.complete(ClientResponse.notLeader(leaderId, peerPortOf(leaderId)));
            return;
        }

        // Only serve from dedup cache once this leader has applied through its current-term NOOP
        // (ensuring the state machine & dedup cache are rebuilt after restart).
        boolean hasIdentity = !normCid.isEmpty() && requestSeq > 0L;
        if (hasIdentity && leaderNoopIndex > 0 && lastApplied >= leaderNoopIndex) {
            KvStateMachine.ApplyResult cached = stateMachine.lookupCached(normCid, requestSeq, op, key, normVal);
            if (cached != null) {
                future.complete(ClientResponse.fromApply(cached, config.nodeId, config.port));
                return;
            }
        }

        // Coalesce concurrent retries of an already-in-flight {clientId, requestSeq} in this term
        if (hasIdentity) {
            for (PendingClient existing : pendingClients.values()) {
                if (existing.term == currentTerm
                        && existing.clientId.equals(normCid)
                        && existing.requestSeq == requestSeq) {
                    if (existing.op.equals(op) && existing.key.equals(key) && existing.value.equals(normVal)) {
                        existing.futures.add(future);
                    } else {
                        future.complete(ClientResponse.conflict(KvStateMachine.ERR_CLIENT_REQUEST_CONFLICT));
                    }
                    return;
                }
            }
        }

        int idx = lastLogIndex() + 1;
        LogEntry entry = new LogEntry(idx, currentTerm, op, key, normVal, normCid, requestSeq);
        // Fail-safe persistence FIRST before mutating log or replicating
        try {
            storage.appendEntry(entry);
        } catch (IOException e) {
            System.err.println("[Node " + config.nodeId + "] FAIL-SAFE: appendEntry failed for client " + op + ": " + e.getMessage());
            future.complete(ClientResponse.storageError("STORAGE_ERROR: " + e.getMessage()));
            return;
        }

        log.add(entry);
        PendingClient pending = new PendingClient(idx, currentTerm, op, key, normVal, normCid, requestSeq);
        pending.futures.add(future);
        pendingClients.put(idx, pending);

        pending.timeoutTask = eventLoop.schedule(() -> {
            PendingClient removed = pendingClients.remove(idx);
            if (removed != null) {
                removed.completeAll(ClientResponse.timeout(leaderId, peerPortOf(leaderId)));
            }
        }, config.clientTimeoutMs, TimeUnit.MILLISECONDS);

        // Single-node cluster can commit immediately
        advanceLeaderCommitIndex();

        // Replicate to followers immediately (non-heartbeat RPC: heartbeatSeq = 0)
        if (pendingClients.containsKey(idx)) {
            broadcastAppendEntries(0L);
        }
    }

    // -------------------------------------------------------------------------
    // Term Adoption, Timers & Helpers
    // -------------------------------------------------------------------------

    private void adoptHigherTerm(int newTerm) throws IOException {
        // Fail-safe persistence BEFORE updating term, clearing vote, or changing role
        storage.saveMetadata(newTerm, -1);

        currentTerm = newTerm;
        votedFor = -1;
        role = Role.FOLLOWER;
        leaderId = -1;
        leaderNoopIndex = -1;
        votesGranted.clear();
        voteRejectionsThisTerm = 0;

        clearLeaderReplicationState();
        cancelHeartbeatTimer();
        failAllPendingClients(-1);

        // Clears heartbeat sampling history while intentionally preserving failureStreak (f)
        timerPolicy.onTermOrRoleReset();
        armFollowerTimer();
    }

    private void clearLeaderReplicationState() {
        nextIndex.clear();
        matchIndex.clear();
        inFlightRpcId.clear();
        inFlightSentPrev.clear();
        inFlightSentLast.clear();
        needsFollowUp.clear();
    }

    private void failAllPendingClients(int hintLeaderId) {
        if (pendingClients.isEmpty()) {
            return;
        }
        ClientResponse resp = ClientResponse.notLeader(hintLeaderId, peerPortOf(hintLeaderId));
        List<PendingClient> copy = new ArrayList<>(pendingClients.values());
        pendingClients.clear();
        for (PendingClient p : copy) {
            p.completeAll(resp);
        }
    }

    private void armFollowerTimer() {
        long gen = ++timerGen;
        if (electionTask != null) {
            electionTask.cancel(false);
            electionTask = null;
        }
        if (!autoTimersEnabled || stopped) {
            return;
        }
        long delayMs = timerPolicy.nextFollowerTimeoutMs();
        electionTask = eventLoop.schedule(() -> onElectionTimerFired(gen), delayMs, TimeUnit.MILLISECONDS);
    }

    private void armCandidateTimer() {
        long gen = ++timerGen;
        if (electionTask != null) {
            electionTask.cancel(false);
            electionTask = null;
        }
        if (!autoTimersEnabled || stopped) {
            return;
        }
        long delayMs = timerPolicy.nextCandidateTimeoutMs();
        electionTask = eventLoop.schedule(() -> onElectionTimerFired(gen), delayMs, TimeUnit.MILLISECONDS);
    }

    private void cancelElectionTimer() {
        timerGen++;
        if (electionTask != null) {
            electionTask.cancel(false);
            electionTask = null;
        }
    }

    private void startHeartbeatTimer() {
        cancelHeartbeatTimer();
        if (!autoTimersEnabled || stopped) {
            return;
        }
        heartbeatTask = eventLoop.scheduleAtFixedRate(
                this::onHeartbeatTick,
                config.heartbeatMs,
                config.heartbeatMs,
                TimeUnit.MILLISECONDS
        );
    }

    private void cancelHeartbeatTimer() {
        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
            heartbeatTask = null;
        }
    }

    private int lastLogIndex() {
        return log.size() - 1;
    }

    private int lastLogTerm() {
        return log.get(log.size() - 1).term();
    }

    private int findFirstIndexOfTerm(int term) {
        for (int i = 1; i < log.size(); i++) {
            if (log.get(i).term() == term) {
                return i;
            }
        }
        return 1;
    }

    private int findLastIndexOfTerm(int term) {
        for (int i = log.size() - 1; i >= 1; i--) {
            if (log.get(i).term() == term) {
                return i;
            }
        }
        return -1;
    }

    private int peerPortOf(int nodeId) {
        if (nodeId <= 0) {
            return -1;
        }
        RaftConfig.PeerInfo info = config.getPeer(nodeId);
        return (info != null) ? info.port() : -1;
    }

    private StatusSnapshot buildStatusSnapshot() {
        return new StatusSnapshot(
                config.nodeId,
                config.port,
                role.name(),
                currentTerm,
                leaderId,
                votedFor,
                commitIndex,
                lastApplied,
                lastLogIndex(),
                lastLogTerm(),
                config.policy.name(),
                timerPolicy.getCurrentDMs(),
                timerPolicy.getMuMs(),
                timerPolicy.getDevMs(),
                timerPolicy.getSampleCount(),
                timerPolicy.getFailureStreak(),
                electionAttempts,
                failedRounds,
                falseSuspicions,
                splitVotes,
                leaderStepdowns,
                storage.getSyncCount(),
                storage.getAvgSyncMs(),
                stateMachine.size()
        );
    }

    private KvDumpSnapshot buildKvDumpSnapshot() {
        int totalEntries = log.size() - 1; // exclude sentinel 0
        int start = Math.max(1, log.size() - 20);
        List<LogEntry> recent = (totalEntries <= 0)
                ? Collections.emptyList()
                : List.copyOf(log.subList(start, log.size()));
        return new KvDumpSnapshot(
                config.nodeId,
                role.name(),
                currentTerm,
                commitIndex,
                lastApplied,
                stateMachine.snapshotMap(),
                recent
        );
    }
}
