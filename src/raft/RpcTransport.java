package raft;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bounded HTTP/JSON transport for Raft peer RPCs (/raft/vote and /raft/append)
 * with FaultController integration (dropPeers, baseDelayMs, jitterMs, lossRate).
 */
public final class RpcTransport implements RaftCore.RpcClient {

    public record VoteRequest(
            int term,
            int candidateId,
            int lastLogIndex,
            int lastLogTerm
    ) {}

    public record VoteResponse(
            int term,
            boolean voteGranted
    ) {}

    public record AppendRequest(
            int term,
            int leaderId,
            int prevLogIndex,
            int prevLogTerm,
            List<LogEntry> entries,
            int leaderCommit,
            long rpcId,
            long heartbeatSeq
    ) {
        public AppendRequest {
            entries = (entries == null) ? List.of() : List.copyOf(entries);
        }
    }

    public record AppendResponse(
            int term,
            boolean success,
            int matchedIndex,
            long rpcId,
            int conflictTerm,
            int conflictIndex
    ) {
        public AppendResponse(int term, boolean success, int matchedIndex, long rpcId) {
            this(term, success, matchedIndex, rpcId, -1, -1);
        }
    }

    private final RaftConfig config;
    private final FaultController faultController;
    private final ExecutorService workerPool;
    private final HttpClient httpClient;
    private volatile boolean closed;

    public RpcTransport(RaftConfig config, FaultController faultController) {
        this.config = Objects.requireNonNull(config, "config");
        this.faultController = Objects.requireNonNull(faultController, "faultController");

        int peerCount = Math.max(1, config.peers.size());
        int coreThreads = Math.max(8, peerCount * 4);
        int maxThreads = Math.max(16, peerCount * 6);
        AtomicInteger tid = new AtomicInteger(1);
        ThreadFactory tf = r -> {
            Thread t = new Thread(r, "raft-rpc-n" + config.nodeId + "-" + tid.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
        this.workerPool = new ThreadPoolExecutor(
                coreThreads,
                maxThreads,
                60L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(128),
                tf,
                new ThreadPoolExecutor.AbortPolicy()
        );
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(config.rpcTimeoutMs))
                .executor(workerPool)
                .build();
        this.closed = false;
    }

    @Override
    public CompletableFuture<VoteResponse> sendRequestVote(int peerId, int peerPort, VoteRequest req) {
        return sendAsync(peerId, peerPort, "/raft/vote", encodeVoteRequest(req), RpcTransport::decodeVoteResponse);
    }

    @Override
    public CompletableFuture<AppendResponse> sendAppendEntries(int peerId, int peerPort, AppendRequest req) {
        return sendAsync(peerId, peerPort, "/raft/append", encodeAppendRequest(req), RpcTransport::decodeAppendResponse);
    }

    @FunctionalInterface
    private interface ResponseDecoder<T> {
        T decode(String json) throws IOException;
    }

    private <T> CompletableFuture<T> sendAsync(
            int peerId,
            int peerPort,
            String path,
            String jsonBody,
            ResponseDecoder<T> decoder
    ) {
        if (closed) {
            return CompletableFuture.failedFuture(new IOException("RpcTransport closed"));
        }
        // Fail fast before queueing if outbound peer is partitioned or packet is dropped
        if (faultController.shouldDropPeer(peerId)) {
            return CompletableFuture.failedFuture(new IOException("Dropped outbound RPC to partitioned peer " + peerId));
        }
        if (faultController.shouldDropPacket()) {
            return CompletableFuture.failedFuture(new IOException("Dropped outbound RPC due to injected loss"));
        }

        CompletableFuture<T> future = new CompletableFuture<>();
        try {
            workerPool.execute(() -> {
                try {
                    if (closed) {
                        future.completeExceptionally(new IOException("RpcTransport closed"));
                        return;
                    }
                    int delayMs = faultController.computeDelayMs();
                    if (delayMs > 0) {
                        Thread.sleep(delayMs);
                    }
                    // Re-check partition after delay
                    if (faultController.shouldDropPeer(peerId)) {
                        future.completeExceptionally(new IOException("Dropped outbound RPC to partitioned peer " + peerId));
                        return;
                    }
                    String host = resolveHost(peerId);
                    URI uri = URI.create("http://" + host + ":" + peerPort + path);
                    HttpRequest httpReq = HttpRequest.newBuilder(uri)
                            .timeout(Duration.ofMillis(config.rpcTimeoutMs))
                            .header("Content-Type", "application/json; charset=utf-8")
                            .POST(HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8))
                            .build();
                    HttpResponse<String> resp = httpClient.send(httpReq, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                    if (resp.statusCode() != 200) {
                        future.completeExceptionally(new IOException("HTTP " + resp.statusCode() + " from peer " + peerId));
                        return;
                    }
                    T decoded = decoder.decode(resp.body());
                    future.complete(decoded);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    future.completeExceptionally(e);
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            });
        } catch (RejectedExecutionException rex) {
            future.completeExceptionally(rex);
        }
        return future;
    }

    private String resolveHost(int peerId) {
        RaftConfig.PeerInfo info = config.getPeer(peerId);
        return (info != null && info.host() != null && !info.host().isBlank()) ? info.host() : "127.0.0.1";
    }

    @Override
    public void close() {
        closed = true;
        workerPool.shutdownNow();
        try {
            httpClient.close();
        } catch (Exception ignored) {
            // Best-effort shutdown
        }
    }

    // -------------------------------------------------------------------------
    // JSON Encoding & Decoding for Raft RPCs
    // -------------------------------------------------------------------------

    public static String encodeVoteRequest(VoteRequest req) {
        return "{\"term\":" + req.term()
                + ",\"candidateId\":" + req.candidateId()
                + ",\"lastLogIndex\":" + req.lastLogIndex()
                + ",\"lastLogTerm\":" + req.lastLogTerm()
                + '}';
    }

    public static VoteRequest decodeVoteRequest(String json) throws IOException {
        Map<String, Object> m = MiniJson.parseObject(json);
        return new VoteRequest(
                MiniJson.getInt(m, "term", 0),
                MiniJson.getInt(m, "candidateId", -1),
                MiniJson.getInt(m, "lastLogIndex", 0),
                MiniJson.getInt(m, "lastLogTerm", 0)
        );
    }

    public static String encodeVoteResponse(VoteResponse resp) {
        return "{\"term\":" + resp.term()
                + ",\"voteGranted\":" + resp.voteGranted()
                + '}';
    }

    public static VoteResponse decodeVoteResponse(String json) throws IOException {
        Map<String, Object> m = MiniJson.parseObject(json);
        return new VoteResponse(
                MiniJson.getInt(m, "term", 0),
                MiniJson.getBoolean(m, "voteGranted", false)
        );
    }

    public static String encodeAppendRequest(AppendRequest req) {
        StringBuilder sb = new StringBuilder(128 + req.entries().size() * 64);
        sb.append("{\"term\":").append(req.term());
        sb.append(",\"leaderId\":").append(req.leaderId());
        sb.append(",\"prevLogIndex\":").append(req.prevLogIndex());
        sb.append(",\"prevLogTerm\":").append(req.prevLogTerm());
        sb.append(",\"leaderCommit\":").append(req.leaderCommit());
        sb.append(",\"rpcId\":").append(req.rpcId());
        sb.append(",\"heartbeatSeq\":").append(req.heartbeatSeq());
        sb.append(",\"entries\":[");
        boolean first = true;
        for (LogEntry e : req.entries()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            appendLogEntryJson(sb, e);
        }
        sb.append("]}");
        return sb.toString();
    }

    public static AppendRequest decodeAppendRequest(String json) throws IOException {
        Map<String, Object> m = MiniJson.parseObject(json);
        List<LogEntry> entries = new ArrayList<>();
        Object rawEntries = m.get("entries");
        if (rawEntries instanceof List<?> list) {
            for (Object item : list) {
                if (!(item instanceof Map<?, ?> rawMap)) {
                    throw new IOException("Expected JSON object in entries array");
                }
                Map<String, Object> em = MiniJson.asStringObjectMap(rawMap);
                entries.add(new LogEntry(
                        MiniJson.getInt(em, "index", 0),
                        MiniJson.getInt(em, "term", 0),
                        MiniJson.getString(em, "op", LogEntry.OP_NOOP),
                        MiniJson.getString(em, "key", ""),
                        MiniJson.getString(em, "value", ""),
                        MiniJson.getString(em, "clientId", ""),
                        MiniJson.getLong(em, "requestSeq", 0L)
                ));
            }
        }
        return new AppendRequest(
                MiniJson.getInt(m, "term", 0),
                MiniJson.getInt(m, "leaderId", -1),
                MiniJson.getInt(m, "prevLogIndex", 0),
                MiniJson.getInt(m, "prevLogTerm", 0),
                entries,
                MiniJson.getInt(m, "leaderCommit", 0),
                MiniJson.getLong(m, "rpcId", 0L),
                MiniJson.getLong(m, "heartbeatSeq", 0L)
        );
    }

    public static String encodeAppendResponse(AppendResponse resp) {
        return "{\"term\":" + resp.term()
                + ",\"success\":" + resp.success()
                + ",\"matchedIndex\":" + resp.matchedIndex()
                + ",\"rpcId\":" + resp.rpcId()
                + ",\"conflictTerm\":" + resp.conflictTerm()
                + ",\"conflictIndex\":" + resp.conflictIndex()
                + '}';
    }

    public static AppendResponse decodeAppendResponse(String json) throws IOException {
        Map<String, Object> m = MiniJson.parseObject(json);
        return new AppendResponse(
                MiniJson.getInt(m, "term", 0),
                MiniJson.getBoolean(m, "success", false),
                MiniJson.getInt(m, "matchedIndex", 0),
                MiniJson.getLong(m, "rpcId", 0L),
                MiniJson.getInt(m, "conflictTerm", -1),
                MiniJson.getInt(m, "conflictIndex", -1)
        );
    }

    static void appendLogEntryJson(StringBuilder sb, LogEntry e) {
        sb.append("{\"index\":").append(e.index());
        sb.append(",\"term\":").append(e.term());
        sb.append(",\"op\":");
        MiniJson.appendQuoted(sb, e.op());
        sb.append(",\"key\":");
        MiniJson.appendQuoted(sb, e.key());
        sb.append(",\"value\":");
        MiniJson.appendQuoted(sb, e.value());
        sb.append(",\"clientId\":");
        MiniJson.appendQuoted(sb, e.clientId());
        sb.append(",\"requestSeq\":").append(e.requestSeq());
        sb.append('}');
    }

    // -------------------------------------------------------------------------
    // Minimal, Zero-Dependency RFC-8259 JSON Utility
    // -------------------------------------------------------------------------

    static final class MiniJson {
        private final String src;
        private int pos;

        private MiniJson(String src) {
            this.src = src;
            this.pos = 0;
        }

        static String quote(String s) {
            if (s == null) {
                return "null";
            }
            StringBuilder sb = new StringBuilder(s.length() + 4);
            appendQuoted(sb, s);
            return sb.toString();
        }

        static void appendQuoted(StringBuilder sb, String s) {
            if (s == null) {
                sb.append("null");
                return;
            }
            sb.append('"');
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"' -> sb.append("\\\"");
                    case '\\' -> sb.append("\\\\");
                    case '\b' -> sb.append("\\b");
                    case '\f' -> sb.append("\\f");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            sb.append(String.format("\\u%04x", (int) c));
                        } else {
                            sb.append(c);
                        }
                    }
                }
            }
            sb.append('"');
        }

        static Map<String, Object> parseObject(String json) throws IOException {
            if (json == null) {
                throw new IOException("Null JSON input");
            }
            MiniJson p = new MiniJson(json);
            p.skipWhitespace();
            Object val = p.parseValue();
            p.skipWhitespace();
            if (p.pos != p.src.length()) {
                throw new IOException("Trailing characters in JSON at position " + p.pos);
            }
            if (!(val instanceof Map<?, ?> raw)) {
                throw new IOException("Expected top-level JSON object");
            }
            return asStringObjectMap(raw);
        }

        static Map<String, Object> asStringObjectMap(Map<?, ?> raw) {
            Map<String, Object> result = new LinkedHashMap<>(raw.size());
            for (Map.Entry<?, ?> e : raw.entrySet()) {
                result.put(String.valueOf(e.getKey()), e.getValue());
            }
            return result;
        }

        static int getInt(Map<String, Object> m, String key, int def) {
            Object v = m.get(key);
            if (v instanceof Number n) {
                return n.intValue();
            }
            if (v instanceof String s) {
                try {
                    return Integer.parseInt(s.trim());
                } catch (NumberFormatException ignored) {
                    return def;
                }
            }
            return def;
        }

        static long getLong(Map<String, Object> m, String key, long def) {
            Object v = m.get(key);
            if (v instanceof Number n) {
                return n.longValue();
            }
            if (v instanceof String s) {
                try {
                    return Long.parseLong(s.trim());
                } catch (NumberFormatException ignored) {
                    return def;
                }
            }
            return def;
        }

        static double getDouble(Map<String, Object> m, String key, double def) {
            Object v = m.get(key);
            if (v instanceof Number n) {
                return n.doubleValue();
            }
            if (v instanceof String s) {
                try {
                    return Double.parseDouble(s.trim());
                } catch (NumberFormatException ignored) {
                    return def;
                }
            }
            return def;
        }

        static boolean getBoolean(Map<String, Object> m, String key, boolean def) {
            Object v = m.get(key);
            if (v instanceof Boolean b) {
                return b;
            }
            if (v instanceof String s) {
                return Boolean.parseBoolean(s.trim());
            }
            return def;
        }

        static String getString(Map<String, Object> m, String key, String def) {
            Object v = m.get(key);
            if (v == null) {
                return def;
            }
            return String.valueOf(v);
        }

        private Object parseValue() throws IOException {
            skipWhitespace();
            if (pos >= src.length()) {
                throw new IOException("Unexpected end of JSON");
            }
            char c = src.charAt(pos);
            return switch (c) {
                case '{' -> parseObjectInternal();
                case '[' -> parseArrayInternal();
                case '"' -> parseString();
                case 't' -> parseLiteral("true", Boolean.TRUE);
                case 'f' -> parseLiteral("false", Boolean.FALSE);
                case 'n' -> parseLiteral("null", null);
                default -> {
                    if (c == '-' || (c >= '0' && c <= '9')) {
                        yield parseNumber();
                    }
                    throw new IOException("Unexpected character '" + c + "' at position " + pos);
                }
            };
        }

        private Map<String, Object> parseObjectInternal() throws IOException {
            expect('{');
            skipWhitespace();
            if (peek('}')) {
                pos++;
                return Collections.emptyMap();
            }
            Map<String, Object> map = new LinkedHashMap<>();
            while (true) {
                skipWhitespace();
                String key = parseString();
                skipWhitespace();
                expect(':');
                Object val = parseValue();
                map.put(key, val);
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else if (peek('}')) {
                    pos++;
                    return map;
                } else {
                    throw new IOException("Expected ',' or '}' at position " + pos);
                }
            }
        }

        private List<Object> parseArrayInternal() throws IOException {
            expect('[');
            skipWhitespace();
            if (peek(']')) {
                pos++;
                return Collections.emptyList();
            }
            List<Object> list = new ArrayList<>();
            while (true) {
                list.add(parseValue());
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else if (peek(']')) {
                    pos++;
                    return list;
                } else {
                    throw new IOException("Expected ',' or ']' at position " + pos);
                }
            }
        }

        private String parseString() throws IOException {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < src.length()) {
                char c = src.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= src.length()) {
                        throw new IOException("Unterminated escape sequence");
                    }
                    char esc = src.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > src.length()) {
                                throw new IOException("Invalid unicode escape at position " + pos);
                            }
                            String hex = src.substring(pos, pos + 4);
                            pos += 4;
                            try {
                                sb.append((char) Integer.parseInt(hex, 16));
                            } catch (NumberFormatException e) {
                                throw new IOException("Invalid unicode escape \\u" + hex, e);
                            }
                        }
                        default -> throw new IOException("Invalid escape \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IOException("Unterminated JSON string");
        }

        private Number parseNumber() throws IOException {
            int start = pos;
            if (peek('-')) {
                pos++;
            }
            while (pos < src.length() && Character.isDigit(src.charAt(pos))) {
                pos++;
            }
            boolean isFloat = false;
            if (peek('.')) {
                isFloat = true;
                pos++;
                while (pos < src.length() && Character.isDigit(src.charAt(pos))) {
                    pos++;
                }
            }
            if (peek('e') || peek('E')) {
                isFloat = true;
                pos++;
                if (peek('+') || peek('-')) {
                    pos++;
                }
                while (pos < src.length() && Character.isDigit(src.charAt(pos))) {
                    pos++;
                }
            }
            String token = src.substring(start, pos);
            try {
                if (isFloat) {
                    return Double.parseDouble(token);
                }
                return Long.parseLong(token);
            } catch (NumberFormatException e) {
                throw new IOException("Invalid JSON number: " + token, e);
            }
        }

        private Object parseLiteral(String expected, Object value) throws IOException {
            if (!src.startsWith(expected, pos)) {
                throw new IOException("Expected '" + expected + "' at position " + pos);
            }
            pos += expected.length();
            return value;
        }

        private void skipWhitespace() {
            while (pos < src.length()) {
                char c = src.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        private boolean peek(char expected) {
            return pos < src.length() && src.charAt(pos) == expected;
        }

        private void expect(char expected) throws IOException {
            if (pos >= src.length() || src.charAt(pos) != expected) {
                throw new IOException("Expected '" + expected + "' at position " + pos);
            }
            pos++;
        }
    }
}
