package raft;

import java.util.Objects;

/**
 * Immutable replicated Raft log entry.
 */
public record LogEntry(
        int index,
        int term,
        String op,
        String key,
        String value,
        String clientId,
        long requestSeq
) {
    public static final String OP_NOOP = "NOOP";
    public static final String OP_PUT = "PUT";
    public static final String OP_DELETE = "DELETE";
    public static final String OP_READ = "READ";

    /**
     * Sentinel entry at index 0, term 0.
     */
    public static final LogEntry SENTINEL = new LogEntry(0, 0, OP_NOOP, "", "", "", 0L);

    public LogEntry {
        if (index < 0) {
            throw new IllegalArgumentException("Log index must be non-negative: " + index);
        }
        if (term < 0) {
            throw new IllegalArgumentException("Log term must be non-negative: " + term);
        }
        Objects.requireNonNull(op, "op");
        if (!isValidOp(op)) {
            throw new IllegalArgumentException("Unsupported log op: " + op);
        }
        key = (key == null) ? "" : key;
        value = (value == null) ? "" : value;
        clientId = (clientId == null) ? "" : clientId;
        if (requestSeq < 0) {
            throw new IllegalArgumentException("requestSeq must be non-negative: " + requestSeq);
        }
    }

    public static boolean isValidOp(String op) {
        return OP_NOOP.equals(op)
                || OP_PUT.equals(op)
                || OP_DELETE.equals(op)
                || OP_READ.equals(op);
    }

    public static LogEntry noop(int index, int term) {
        return new LogEntry(index, term, OP_NOOP, "", "", "", 0L);
    }

    public static LogEntry put(int index, int term, String key, String value, String clientId, long requestSeq) {
        return new LogEntry(index, term, OP_PUT, key, value, clientId, requestSeq);
    }

    public static LogEntry delete(int index, int term, String key, String clientId, long requestSeq) {
        return new LogEntry(index, term, OP_DELETE, key, "", clientId, requestSeq);
    }

    public static LogEntry read(int index, int term, String key, String clientId, long requestSeq) {
        return new LogEntry(index, term, OP_READ, key, "", clientId, requestSeq);
    }

    public boolean hasClientIdentity() {
        return !clientId.isEmpty() && requestSeq > 0L;
    }

    public boolean matchesCommand(String otherOp, String otherKey, String otherValue) {
        String normKey = (otherKey == null) ? "" : otherKey;
        String normVal = (otherValue == null) ? "" : otherValue;
        return op.equals(otherOp) && key.equals(normKey) && value.equals(normVal);
    }

    public boolean matchesCommand(LogEntry other) {
        return other != null && matchesCommand(other.op, other.key, other.value);
    }
}
