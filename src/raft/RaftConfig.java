package raft;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Immutable cluster, storage, and timer-policy configuration for a Raft node.
 */
public final class RaftConfig {

    public enum Policy {
        STANDARD("A"),
        A_CANONICAL("A_CANONICAL"),
        ADAPTIVE("B"),
        BACKOFF("C"),
        COMBINED("D");

        private final String shortCode;

        Policy(String shortCode) {
            this.shortCode = shortCode;
        }

        public String shortCode() {
            return shortCode;
        }

        public boolean isAdaptive() {
            return this == ADAPTIVE || this == COMBINED;
        }

        public boolean isBackoff() {
            return this == BACKOFF || this == COMBINED;
        }

        public static Policy parse(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("Policy cannot be null or blank");
            }
            String normalized = raw.trim().toUpperCase(Locale.ROOT).replace('-', '_');
            return switch (normalized) {
                case "A", "STANDARD", "A_STANDARD" -> STANDARD;
                case "A_CANONICAL", "CANONICAL" -> A_CANONICAL;
                case "B", "ADAPTIVE", "B_ADAPTIVE" -> ADAPTIVE;
                case "C", "BACKOFF", "C_BACKOFF" -> BACKOFF;
                case "D", "COMBINED", "D_COMBINED" -> COMBINED;
                default -> throw new IllegalArgumentException("Unknown policy: " + raw);
            };
        }
    }

    public record PeerInfo(int id, String host, int port) {
        public PeerInfo {
            if (id <= 0) {
                throw new IllegalArgumentException("Peer id must be positive: " + id);
            }
            if (host == null || host.isBlank()) {
                host = "127.0.0.1";
            }
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("Invalid port: " + port);
            }
        }

        public String baseUrl() {
            return "http://" + host + ":" + port;
        }
    }

    public static final int DEFAULT_HEARTBEAT_MS = 50;
    public static final int DEFAULT_D0_MS = 500;
    public static final int DEFAULT_R0_MS = 300;
    public static final int DEFAULT_DMIN_MS = 150;
    public static final int DEFAULT_DMAX_MS = 2000;
    public static final int DEFAULT_RMAX_MS = 2400;
    public static final double DEFAULT_ALPHA = 0.125;
    public static final double DEFAULT_BETA = 0.25;
    public static final int DEFAULT_WARMUP_SAMPLES = 10;
    public static final int DEFAULT_RPC_TIMEOUT_MS = 300;
    public static final int DEFAULT_CLIENT_TIMEOUT_MS = 5000;

    public final int nodeId;
    public final String host;
    public final int port;
    public final Map<Integer, PeerInfo> peers;        // remote peers (excluding self)
    public final Map<Integer, PeerInfo> clusterNodes; // all cluster nodes (including self)
    public final Path dataDir;
    public final Policy policy;
    public final long seed;

    public final int heartbeatMs;
    public final int d0Ms;
    public final int r0Ms;
    public final int dMinMs;
    public final int dMaxMs;
    public final int rMaxMs;
    public final double alpha;
    public final double beta;
    public final int warmupSamples;
    public final int rpcTimeoutMs;
    public final int clientTimeoutMs;

    private RaftConfig(Builder b) {
        if (b.nodeId <= 0) {
            throw new IllegalArgumentException("nodeId must be positive: " + b.nodeId);
        }
        if (b.port <= 0 || b.port > 65535) {
            throw new IllegalArgumentException("port must be in 1..65535: " + b.port);
        }
        if (b.heartbeatMs <= 0) {
            throw new IllegalArgumentException("heartbeatMs must be positive: " + b.heartbeatMs);
        }
        if (b.dMinMs <= 0 || b.dMaxMs < b.dMinMs) {
            throw new IllegalArgumentException("Invalid D bounds: [" + b.dMinMs + ", " + b.dMaxMs + "]");
        }
        if (b.d0Ms <= 0) {
            throw new IllegalArgumentException("d0Ms must be positive: " + b.d0Ms);
        }
        if (b.r0Ms <= 0 || b.rMaxMs < b.r0Ms) {
            throw new IllegalArgumentException("Invalid R bounds: r0=" + b.r0Ms + ", rMax=" + b.rMaxMs);
        }
        if (b.alpha <= 0.0 || b.alpha > 1.0) {
            throw new IllegalArgumentException("alpha must be in (0, 1]: " + b.alpha);
        }
        if (b.beta <= 0.0 || b.beta > 1.0) {
            throw new IllegalArgumentException("beta must be in (0, 1]: " + b.beta);
        }
        if (b.warmupSamples <= 0) {
            throw new IllegalArgumentException("warmupSamples must be positive: " + b.warmupSamples);
        }
        if (b.rpcTimeoutMs <= 0 || b.clientTimeoutMs <= 0) {
            throw new IllegalArgumentException("Timeouts must be positive");
        }

        this.nodeId = b.nodeId;
        this.host = (b.host == null || b.host.isBlank()) ? "127.0.0.1" : b.host;
        this.port = b.port;
        this.dataDir = Objects.requireNonNull(b.dataDir, "dataDir");
        this.policy = Objects.requireNonNull(b.policy, "policy");
        this.seed = b.seed;

        this.heartbeatMs = b.heartbeatMs;
        this.d0Ms = b.d0Ms;
        this.r0Ms = b.r0Ms;
        this.dMinMs = b.dMinMs;
        this.dMaxMs = b.dMaxMs;
        this.rMaxMs = b.rMaxMs;
        this.alpha = b.alpha;
        this.beta = b.beta;
        this.warmupSamples = b.warmupSamples;
        this.rpcTimeoutMs = b.rpcTimeoutMs;
        this.clientTimeoutMs = b.clientTimeoutMs;

        TreeMap<Integer, PeerInfo> all = new TreeMap<>();
        all.put(this.nodeId, new PeerInfo(this.nodeId, this.host, this.port));
        for (PeerInfo p : b.peerMap.values()) {
            all.put(p.id(), p);
        }
        // Ensure self matches configured host/port
        all.put(this.nodeId, new PeerInfo(this.nodeId, this.host, this.port));

        TreeMap<Integer, PeerInfo> remote = new TreeMap<>(all);
        remote.remove(this.nodeId);

        this.clusterNodes = Collections.unmodifiableMap(all);
        this.peers = Collections.unmodifiableMap(remote);
    }

    public int clusterSize() {
        return clusterNodes.size();
    }

    public int majority() {
        return (clusterNodes.size() / 2) + 1;
    }

    public PeerInfo getPeer(int id) {
        return clusterNodes.get(id);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static RaftConfig forTest(int nodeId, Policy policy, long seed) {
        int r0 = (policy == Policy.A_CANONICAL) ? DEFAULT_D0_MS : DEFAULT_R0_MS;
        return builder()
                .nodeId(nodeId)
                .port(19200 + nodeId)
                .dataDir(Paths.get("data", "node" + nodeId))
                .policy(policy)
                .seed(seed)
                .r0Ms(r0)
                .build();
    }

    /**
     * Parses CLI arguments:
     * --id, --host, --port, --peers (id:port,... or id:host:port,...), --data,
     * --policy, --seed, --heartbeat-ms, --d0-ms, --r0-ms, --dmin-ms, --dmax-ms,
     * --rmax-ms, --alpha, --beta, --warmup, --rpc-timeout-ms, --client-timeout-ms.
     */
    public static RaftConfig fromArgs(String[] args) {
        Builder b = builder();
        boolean portSet = false;
        boolean dataSet = false;
        boolean seedSet = false;
        boolean r0Set = false;

        if (args != null) {
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                String value = null;
                int eq = arg.indexOf('=');
                if (eq > 0 && arg.startsWith("--")) {
                    value = arg.substring(eq + 1);
                    arg = arg.substring(0, eq);
                } else if (arg.startsWith("--")) {
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("Missing value for argument: " + arg);
                    }
                    value = args[++i];
                } else {
                    throw new IllegalArgumentException("Unexpected positional argument: " + arg);
                }

                switch (arg) {
                    case "--id" -> b.nodeId(Integer.parseInt(value));
                    case "--host" -> b.host(value);
                    case "--port" -> {
                        b.port(Integer.parseInt(value));
                        portSet = true;
                    }
                    case "--peers" -> parsePeersInto(value, b);
                    case "--data" -> {
                        b.dataDir(Paths.get(value));
                        dataSet = true;
                    }
                    case "--policy" -> b.policy(Policy.parse(value));
                    case "--seed" -> {
                        b.seed(Long.parseLong(value));
                        seedSet = true;
                    }
                    case "--heartbeat-ms" -> b.heartbeatMs(Integer.parseInt(value));
                    case "--d0-ms" -> b.d0Ms(Integer.parseInt(value));
                    case "--r0-ms" -> {
                        b.r0Ms(Integer.parseInt(value));
                        r0Set = true;
                    }
                    case "--dmin-ms" -> b.dMinMs(Integer.parseInt(value));
                    case "--dmax-ms" -> b.dMaxMs(Integer.parseInt(value));
                    case "--rmax-ms" -> b.rMaxMs(Integer.parseInt(value));
                    case "--alpha" -> b.alpha(Double.parseDouble(value));
                    case "--beta" -> b.beta(Double.parseDouble(value));
                    case "--warmup" -> b.warmupSamples(Integer.parseInt(value));
                    case "--rpc-timeout-ms" -> b.rpcTimeoutMs(Integer.parseInt(value));
                    case "--client-timeout-ms" -> b.clientTimeoutMs(Integer.parseInt(value));
                    default -> throw new IllegalArgumentException("Unknown argument: " + arg);
                }
            }
        }

        if (!portSet) {
            b.port(19200 + b.nodeId);
        }
        if (!dataSet) {
            b.dataDir(Paths.get("data", "node" + b.nodeId));
        }
        if (!seedSet) {
            b.seed(1000L + b.nodeId);
        }
        if (!r0Set && b.policy == Policy.A_CANONICAL) {
            b.r0Ms(b.d0Ms);
        }

        return b.build();
    }

    private static void parsePeersInto(String spec, Builder b) {
        if (spec == null || spec.isBlank()) {
            return;
        }
        for (String token : spec.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String[] parts = trimmed.split(":");
            if (parts.length == 2) {
                int id = Integer.parseInt(parts[0].trim());
                int port = Integer.parseInt(parts[1].trim());
                b.addPeer(new PeerInfo(id, "127.0.0.1", port));
            } else if (parts.length == 3) {
                int id = Integer.parseInt(parts[0].trim());
                String host = parts[1].trim();
                int port = Integer.parseInt(parts[2].trim());
                b.addPeer(new PeerInfo(id, host, port));
            } else {
                throw new IllegalArgumentException("Invalid peer spec (expected id:port or id:host:port): " + trimmed);
            }
        }
    }

    @Override
    public String toString() {
        return "RaftConfig{nodeId=" + nodeId
                + ", host='" + host + '\''
                + ", port=" + port
                + ", peers=" + peers.keySet()
                + ", dataDir=" + dataDir
                + ", policy=" + policy
                + ", seed=" + seed
                + ", H=" + heartbeatMs
                + ", D0=" + d0Ms
                + ", R0=" + r0Ms
                + '}';
    }

    public static final class Builder {
        private int nodeId = 1;
        private String host = "127.0.0.1";
        private int port = 19201;
        private final Map<Integer, PeerInfo> peerMap = new TreeMap<>();
        private Path dataDir = Paths.get("data", "node1");
        private Policy policy = Policy.STANDARD;
        private long seed = 1001L;

        private int heartbeatMs = DEFAULT_HEARTBEAT_MS;
        private int d0Ms = DEFAULT_D0_MS;
        private int r0Ms = DEFAULT_R0_MS;
        private int dMinMs = DEFAULT_DMIN_MS;
        private int dMaxMs = DEFAULT_DMAX_MS;
        private int rMaxMs = DEFAULT_RMAX_MS;
        private double alpha = DEFAULT_ALPHA;
        private double beta = DEFAULT_BETA;
        private int warmupSamples = DEFAULT_WARMUP_SAMPLES;
        private int rpcTimeoutMs = DEFAULT_RPC_TIMEOUT_MS;
        private int clientTimeoutMs = DEFAULT_CLIENT_TIMEOUT_MS;

        public Builder nodeId(int nodeId) {
            this.nodeId = nodeId;
            return this;
        }

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder addPeer(PeerInfo peer) {
            Objects.requireNonNull(peer, "peer");
            this.peerMap.put(peer.id(), peer);
            return this;
        }

        public Builder addPeer(int id, int port) {
            return addPeer(new PeerInfo(id, "127.0.0.1", port));
        }

        public Builder peers(Map<Integer, PeerInfo> peers) {
            this.peerMap.clear();
            if (peers != null) {
                this.peerMap.putAll(peers);
            }
            return this;
        }

        public Builder dataDir(Path dataDir) {
            this.dataDir = dataDir;
            return this;
        }

        public Builder policy(Policy policy) {
            this.policy = policy;
            return this;
        }

        public Builder seed(long seed) {
            this.seed = seed;
            return this;
        }

        public Builder heartbeatMs(int heartbeatMs) {
            this.heartbeatMs = heartbeatMs;
            return this;
        }

        public Builder d0Ms(int d0Ms) {
            this.d0Ms = d0Ms;
            return this;
        }

        public Builder r0Ms(int r0Ms) {
            this.r0Ms = r0Ms;
            return this;
        }

        public Builder dMinMs(int dMinMs) {
            this.dMinMs = dMinMs;
            return this;
        }

        public Builder dMaxMs(int dMaxMs) {
            this.dMaxMs = dMaxMs;
            return this;
        }

        public Builder rMaxMs(int rMaxMs) {
            this.rMaxMs = rMaxMs;
            return this;
        }

        public Builder alpha(double alpha) {
            this.alpha = alpha;
            return this;
        }

        public Builder beta(double beta) {
            this.beta = beta;
            return this;
        }

        public Builder warmupSamples(int warmupSamples) {
            this.warmupSamples = warmupSamples;
            return this;
        }

        public Builder rpcTimeoutMs(int rpcTimeoutMs) {
            this.rpcTimeoutMs = rpcTimeoutMs;
            return this;
        }

        public Builder clientTimeoutMs(int clientTimeoutMs) {
            this.clientTimeoutMs = clientTimeoutMs;
            return this;
        }

        public RaftConfig build() {
            return new RaftConfig(this);
        }
    }
}
