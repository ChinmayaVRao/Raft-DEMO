package raft;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Embedded HTTP/JSON server exposing:
 * - Client KV API: PUT/DELETE/GET /kv/{key}?clientId=...&seq=...
 * - Diagnostics: GET /status, GET /metrics, GET /kv-dump
 * - Fault injection: GET/POST/DELETE /admin/faults
 * - Raft peer RPCs: POST /raft/vote, POST /raft/append (with inbound dropPeers filtering)
 */
public final class RaftHttpServer implements AutoCloseable {

    private static final int MAX_BODY_BYTES = 4 * 1024 * 1024; // 4 MiB

    private final RaftConfig config;
    private final RaftCore core;
    private final FaultController faultController;
    private final HttpServer server;
    private final ExecutorService httpPool;
    private final AtomicLong autoSeq = new AtomicLong(1L);

    public RaftHttpServer(RaftConfig config, RaftCore core, FaultController faultController) throws IOException {
        this.config = Objects.requireNonNull(config, "config");
        this.core = Objects.requireNonNull(core, "core");
        this.faultController = Objects.requireNonNull(faultController, "faultController");

        this.server = HttpServer.create(new InetSocketAddress(config.host, config.port), 128);

        int threads = Math.max(16, config.clusterSize() * 6);
        AtomicInteger tid = new AtomicInteger(1);
        ThreadFactory tf = r -> {
            Thread t = new Thread(r, "raft-http-n" + config.nodeId + "-" + tid.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
        this.httpPool = new ThreadPoolExecutor(
                threads,
                threads * 2,
                60L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(256),
                tf,
                new ThreadPoolExecutor.AbortPolicy()
        );
        this.server.setExecutor(this.httpPool);

        this.server.createContext("/status", this::handleStatus);
        this.server.createContext("/metrics", this::handleStatus);
        this.server.createContext("/kv-dump", this::handleKvDump);
        this.server.createContext("/kv/", this::handleKv);
        this.server.createContext("/admin/faults", this::handleFaults);
        this.server.createContext("/raft/vote", this::handleVote);
        this.server.createContext("/raft/append", this::handleAppend);
    }

    public void start() {
        server.start();
    }

    @Override
    public void close() {
        server.stop(0);
        httpPool.shutdownNow();
    }

    // -------------------------------------------------------------------------
    // Diagnostics: /status & /kv-dump
    // -------------------------------------------------------------------------

    private void handleStatus(HttpExchange ex) throws IOException {
        try {
            drainBody(ex);
            if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
                sendJson(ex, 405, "{\"ok\":false,\"error\":\"METHOD_NOT_ALLOWED\"}");
                return;
            }
            RaftCore.StatusSnapshot s = core.getStatusSnapshot().get(2, TimeUnit.SECONDS);
            StringBuilder sb = new StringBuilder(384);
            sb.append("{\"id\":").append(s.id());
            sb.append(",\"port\":").append(s.port());
            sb.append(",\"role\":");
            RpcTransport.MiniJson.appendQuoted(sb, s.role());
            sb.append(",\"term\":").append(s.term());
            sb.append(",\"leaderId\":").append(s.leaderId());
            sb.append(",\"votedFor\":").append(s.votedFor());
            sb.append(",\"commitIndex\":").append(s.commitIndex());
            sb.append(",\"lastApplied\":").append(s.lastApplied());
            sb.append(",\"logLength\":").append(s.logLength());
            sb.append(",\"lastLogTerm\":").append(s.lastLogTerm());
            sb.append(",\"policy\":");
            RpcTransport.MiniJson.appendQuoted(sb, s.policy());
            sb.append(",\"estimateDMs\":").append(fmtDouble(s.estimateDMs()));
            sb.append(",\"muMs\":").append(fmtDouble(s.muMs()));
            sb.append(",\"devMs\":").append(fmtDouble(s.devMs()));
            sb.append(",\"sampleCount\":").append(s.sampleCount());
            sb.append(",\"failureStreak\":").append(s.failureStreak());
            sb.append(",\"electionAttempts\":").append(s.electionAttempts());
            sb.append(",\"failedRounds\":").append(s.failedRounds());
            sb.append(",\"falseSuspicions\":").append(s.falseSuspicions());
            sb.append(",\"splitVotes\":").append(s.splitVotes());
            sb.append(",\"leaderStepdowns\":").append(s.leaderStepdowns());
            sb.append(",\"walSyncCount\":").append(s.walSyncCount());
            sb.append(",\"walAvgSyncMs\":").append(fmtDouble(s.walAvgSyncMs()));
            sb.append(",\"kvSize\":").append(s.kvSize());
            sb.append('}');
            sendJson(ex, 200, sb.toString());
        } catch (Exception e) {
            sendError(ex, 500, e);
        }
    }

    private void handleKvDump(HttpExchange ex) throws IOException {
        try {
            drainBody(ex);
            if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
                sendJson(ex, 405, "{\"ok\":false,\"error\":\"METHOD_NOT_ALLOWED\"}");
                return;
            }
            RaftCore.KvDumpSnapshot d = core.getKvDumpSnapshot().get(2, TimeUnit.SECONDS);
            StringBuilder sb = new StringBuilder(512);
            sb.append("{\"id\":").append(d.id());
            sb.append(",\"role\":");
            RpcTransport.MiniJson.appendQuoted(sb, d.role());
            sb.append(",\"term\":").append(d.term());
            sb.append(",\"commitIndex\":").append(d.commitIndex());
            sb.append(",\"lastApplied\":").append(d.lastApplied());
            sb.append(",\"kv\":{");
            boolean first = true;
            for (Map.Entry<String, String> entry : d.kv().entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                RpcTransport.MiniJson.appendQuoted(sb, entry.getKey());
                sb.append(':');
                RpcTransport.MiniJson.appendQuoted(sb, entry.getValue());
            }
            sb.append("},\"recentLog\":[");
            first = true;
            for (LogEntry le : d.recentLog()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                RpcTransport.appendLogEntryJson(sb, le);
            }
            sb.append("]}");
            sendJson(ex, 200, sb.toString());
        } catch (Exception e) {
            sendError(ex, 500, e);
        }
    }

    // -------------------------------------------------------------------------
    // Client KV API: PUT / DELETE / GET /kv/{key}?clientId=...&seq=...
    // -------------------------------------------------------------------------

    private void handleKv(HttpExchange ex) throws IOException {
        try {
            String method = ex.getRequestMethod().toUpperCase(Locale.ROOT);
            String body = readBodyUtf8(ex);

            String op = switch (method) {
                case "PUT" -> LogEntry.OP_PUT;
                case "DELETE" -> LogEntry.OP_DELETE;
                case "GET" -> LogEntry.OP_READ;
                default -> null;
            };
            if (op == null) {
                sendJson(ex, 405, "{\"ok\":false,\"error\":\"METHOD_NOT_ALLOWED\"}");
                return;
            }

            URI uri = ex.getRequestURI();
            String rawPath = uri.getRawPath();
            String keyRaw = rawPath.startsWith("/kv/") ? rawPath.substring(4) : "";
            String key = URLDecoder.decode(keyRaw, StandardCharsets.UTF_8);
            if (key.isEmpty()) {
                sendJson(ex, 400, "{\"ok\":false,\"error\":\"EMPTY_KEY\"}");
                return;
            }

            QueryParams qp = parseQuery(uri.getRawQuery());
            String clientId = qp.get("clientId");
            if (clientId == null || clientId.isEmpty()) {
                clientId = ex.getRequestHeaders().getFirst("X-Client-Id");
            }
            String seqRaw = qp.get("seq");
            if (seqRaw == null || seqRaw.isEmpty()) {
                seqRaw = qp.get("requestSeq");
            }
            if (seqRaw == null || seqRaw.isEmpty()) {
                seqRaw = ex.getRequestHeaders().getFirst("X-Request-Seq");
            }

            long requestSeq = 0L;
            if (seqRaw != null && !seqRaw.isEmpty()) {
                try {
                    requestSeq = Long.parseLong(seqRaw.trim());
                } catch (NumberFormatException nfe) {
                    sendJson(ex, 400, "{\"ok\":false,\"error\":\"INVALID_SEQ\"}");
                    return;
                }
            }
            if (clientId == null || clientId.isEmpty()) {
                clientId = "auto-n" + config.nodeId;
                if (requestSeq <= 0L) {
                    requestSeq = autoSeq.getAndIncrement();
                }
            }

            String value = LogEntry.OP_PUT.equals(op) ? body : "";
            long waitMs = config.clientTimeoutMs + 1000L;
            RaftCore.ClientResponse resp;
            try {
                resp = core.submitClientCommand(op, key, value, clientId, requestSeq)
                        .get(waitMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException te) {
                resp = RaftCore.ClientResponse.timeout(-1, -1);
            }

            if (resp.httpStatus() == 307 && resp.leaderPort() > 0) {
                String querySuffix = (uri.getRawQuery() != null && !uri.getRawQuery().isEmpty())
                        ? ("?" + uri.getRawQuery())
                        : "";
                String location = "http://127.0.0.1:" + resp.leaderPort() + uri.getRawPath() + querySuffix;
                ex.getResponseHeaders().set("Location", location);
            }

            sendJson(ex, resp.httpStatus(), formatClientResponse(resp));
        } catch (Exception e) {
            sendError(ex, 500, e);
        }
    }

    private static String formatClientResponse(RaftCore.ClientResponse r) {
        StringBuilder sb = new StringBuilder(192);
        if (!r.ok()) {
            sb.append("{\"ok\":false,\"error\":");
            RpcTransport.MiniJson.appendQuoted(sb, r.error());
            sb.append(",\"leaderId\":").append(r.leaderId());
            sb.append(",\"leaderPort\":").append(r.leaderPort());
            sb.append('}');
            return sb.toString();
        }
        sb.append("{\"ok\":true,\"op\":");
        RpcTransport.MiniJson.appendQuoted(sb, r.op());
        sb.append(",\"key\":");
        RpcTransport.MiniJson.appendQuoted(sb, r.key());
        switch (r.op()) {
            case LogEntry.OP_PUT -> {
                sb.append(",\"value\":");
                RpcTransport.MiniJson.appendQuoted(sb, r.value());
            }
            case LogEntry.OP_DELETE -> sb.append(",\"existed\":").append(r.existed());
            case LogEntry.OP_READ -> {
                sb.append(",\"found\":").append(r.found());
                sb.append(",\"value\":");
                if (r.found()) {
                    RpcTransport.MiniJson.appendQuoted(sb, r.value());
                } else {
                    sb.append("null");
                }
            }
            default -> {
                // NOOP
            }
        }
        sb.append(",\"index\":").append(r.index());
        sb.append(",\"term\":").append(r.term());
        sb.append(",\"leaderId\":").append(r.leaderId());
        sb.append(",\"cached\":").append(r.cached());
        sb.append('}');
        return sb.toString();
    }

    // -------------------------------------------------------------------------
    // Admin Fault Injection: GET / POST / DELETE /admin/faults
    // -------------------------------------------------------------------------

    private void handleFaults(HttpExchange ex) throws IOException {
        try {
            String method = ex.getRequestMethod().toUpperCase(Locale.ROOT);
            if ("GET".equals(method)) {
                drainBody(ex);
                sendJson(ex, 200, faultController.toJson());
                return;
            }
            if ("DELETE".equals(method)) {
                drainBody(ex);
                faultController.reset();
                sendJson(ex, 200, faultController.toJson());
                return;
            }
            if (!"POST".equals(method)) {
                drainBody(ex);
                sendJson(ex, 405, "{\"ok\":false,\"error\":\"METHOD_NOT_ALLOWED\"}");
                return;
            }

            String body = readBodyUtf8(ex);
            Map<String, Object> m = RpcTransport.MiniJson.parseObject(body);

            Set<Integer> dropPeers;
            if (m.containsKey("dropPeers")) {
                dropPeers = new HashSet<>();
                Object raw = m.get("dropPeers");
                if (raw instanceof List<?> list) {
                    for (Object item : list) {
                        if (item instanceof Number n) {
                            dropPeers.add(n.intValue());
                        } else if (item instanceof String s && !s.isBlank()) {
                            dropPeers.add(Integer.parseInt(s.trim()));
                        }
                    }
                }
            } else {
                dropPeers = faultController.getDropPeers();
            }

            int baseDelayMs = m.containsKey("baseDelayMs")
                    ? RpcTransport.MiniJson.getInt(m, "baseDelayMs", 0)
                    : faultController.getBaseDelayMs();
            int jitterMs = m.containsKey("jitterMs")
                    ? RpcTransport.MiniJson.getInt(m, "jitterMs", 0)
                    : faultController.getJitterMs();
            double lossRate = m.containsKey("lossRate")
                    ? RpcTransport.MiniJson.getDouble(m, "lossRate", 0.0)
                    : faultController.getLossRate();
            int storageStallMs = m.containsKey("storageStallMs")
                    ? RpcTransport.MiniJson.getInt(m, "storageStallMs", 0)
                    : faultController.getStorageStallMs();

            faultController.update(dropPeers, baseDelayMs, jitterMs, lossRate, storageStallMs);
            sendJson(ex, 200, faultController.toJson());
        } catch (Exception e) {
            sendError(ex, 400, e);
        }
    }

    // -------------------------------------------------------------------------
    // Raft Peer RPC Endpoints: POST /raft/vote & POST /raft/append
    // -------------------------------------------------------------------------

    private void handleVote(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                drainBody(ex);
                sendJson(ex, 405, "{\"ok\":false,\"error\":\"METHOD_NOT_ALLOWED\"}");
                return;
            }
            String body = readBodyUtf8(ex);
            RpcTransport.VoteRequest req = RpcTransport.decodeVoteRequest(body);

            // Enforce symmetric partition: drop inbound Raft RPCs from dropped peers
            if (faultController.shouldDropPeer(req.candidateId())) {
                sendJson(ex, 503, "{\"error\":\"PARTITION_DROPPED\"}");
                return;
            }

            long timeoutMs = Math.max(2000L, config.rpcTimeoutMs * 4L + faultController.getStorageStallMs() * 2L);
            RpcTransport.VoteResponse resp = core.handleRequestVote(req).get(timeoutMs, TimeUnit.MILLISECONDS);
            sendJson(ex, 200, RpcTransport.encodeVoteResponse(resp));
        } catch (ExecutionException ee) {
            sendError(ex, 500, ee.getCause() != null ? ee.getCause() : ee);
        } catch (Exception e) {
            sendError(ex, 500, e);
        }
    }

    private void handleAppend(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                drainBody(ex);
                sendJson(ex, 405, "{\"ok\":false,\"error\":\"METHOD_NOT_ALLOWED\"}");
                return;
            }
            String body = readBodyUtf8(ex);
            RpcTransport.AppendRequest req = RpcTransport.decodeAppendRequest(body);

            // Enforce symmetric partition: drop inbound Raft RPCs from dropped peers
            if (faultController.shouldDropPeer(req.leaderId())) {
                sendJson(ex, 503, "{\"error\":\"PARTITION_DROPPED\"}");
                return;
            }

            long timeoutMs = Math.max(2000L, config.rpcTimeoutMs * 4L + faultController.getStorageStallMs() * 2L);
            RpcTransport.AppendResponse resp = core.handleAppendEntries(req).get(timeoutMs, TimeUnit.MILLISECONDS);
            sendJson(ex, 200, RpcTransport.encodeAppendResponse(resp));
        } catch (ExecutionException ee) {
            sendError(ex, 500, ee.getCause() != null ? ee.getCause() : ee);
        } catch (Exception e) {
            sendError(ex, 500, e);
        }
    }

    // -------------------------------------------------------------------------
    // HTTP Helpers
    // -------------------------------------------------------------------------

    private static String fmtDouble(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return "0.0";
        }
        return String.format(Locale.ROOT, "%.3f", value);
    }

    private static void drainBody(HttpExchange ex) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            byte[] buf = new byte[512];
            while (is.read(buf) != -1) {
                // drain
            }
        }
    }

    private static String readBodyUtf8(HttpExchange ex) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            byte[] data = is.readNBytes(MAX_BODY_BYTES + 1);
            if (data.length > MAX_BODY_BYTES) {
                throw new IOException("Request body exceeds limit of " + MAX_BODY_BYTES + " bytes");
            }
            return new String(data, StandardCharsets.UTF_8);
        }
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void sendError(HttpExchange ex, int status, Throwable t) {
        try {
            String msg = (t == null || t.getMessage() == null) ? "INTERNAL_ERROR" : t.getMessage();
            String json = "{\"ok\":false,\"error\":" + RpcTransport.MiniJson.quote(msg) + "}";
            sendJson(ex, status, json);
        } catch (IOException ignored) {
            // Client already closed socket
        }
    }

    private static final class QueryParams {
        private final Map<String, String> map;

        QueryParams(Map<String, String> map) {
            this.map = map;
        }

        String get(String key) {
            return map.get(key);
        }
    }

    private static QueryParams parseQuery(String rawQuery) {
        java.util.HashMap<String, String> map = new java.util.HashMap<>();
        if (rawQuery != null && !rawQuery.isEmpty()) {
            for (String pair : rawQuery.split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int eq = pair.indexOf('=');
                if (eq >= 0) {
                    String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                    String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                    map.put(k, v);
                } else {
                    String k = URLDecoder.decode(pair, StandardCharsets.UTF_8);
                    map.put(k, "");
                }
            }
        }
        return new QueryParams(map);
    }
}
