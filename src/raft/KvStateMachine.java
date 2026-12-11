package raft;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic in-memory Key-Value state machine with {clientId, requestSeq} deduplication cache.
 * Rebuilt cleanly on restart by replaying committed log entries in index order.
 */
public final class KvStateMachine {

    public static final String ERR_CLIENT_REQUEST_CONFLICT = "CLIENT_REQUEST_CONFLICT";

    public record ApplyResult(
            boolean ok,
            String op,
            String key,
            String value,
            boolean found,
            boolean existed,
            int index,
            int term,
            boolean cached,
            String error
    ) {
        public ApplyResult asCached() {
            return new ApplyResult(ok, op, key, value, found, existed, index, term, true, error);
        }

        public static ApplyResult conflict(String op, String key, int index, int term) {
            return new ApplyResult(false, op, key, "", false, false, index, term, false, ERR_CLIENT_REQUEST_CONFLICT);
        }
    }

    public record ClientRequestKey(String clientId, long requestSeq) {
        public ClientRequestKey {
            Objects.requireNonNull(clientId, "clientId");
        }
    }

    private record CachedEntry(String op, String key, String value, ApplyResult result) {
        boolean matches(String otherOp, String otherKey, String otherValue) {
            String k = (otherKey == null) ? "" : otherKey;
            String v = (otherValue == null) ? "" : otherValue;
            return op.equals(otherOp) && key.equals(k) && value.equals(v);
        }
    }

    private final Map<String, String> store = new LinkedHashMap<>();
    private final Map<ClientRequestKey, CachedEntry> dedupCache = new HashMap<>();

    /**
     * Applies a committed log entry deterministically in log order.
     * Reuses cached results for duplicate {clientId, requestSeq} identities carrying the same command,
     * and rejects reuse of an identity with mismatched command content.
     */
    public synchronized ApplyResult apply(LogEntry entry) {
        Objects.requireNonNull(entry, "entry");

        if (LogEntry.OP_NOOP.equals(entry.op())) {
            return new ApplyResult(true, LogEntry.OP_NOOP, "", "", false, false, entry.index(), entry.term(), false, "");
        }

        if (entry.hasClientIdentity()) {
            ClientRequestKey reqKey = new ClientRequestKey(entry.clientId(), entry.requestSeq());
            CachedEntry existing = dedupCache.get(reqKey);
            if (existing != null) {
                if (!existing.matches(entry.op(), entry.key(), entry.value())) {
                    return ApplyResult.conflict(entry.op(), entry.key(), entry.index(), entry.term());
                }
                return existing.result().asCached();
            }
        }

        ApplyResult result;
        switch (entry.op()) {
            case LogEntry.OP_PUT -> {
                String prev = store.put(entry.key(), entry.value());
                result = new ApplyResult(
                        true,
                        LogEntry.OP_PUT,
                        entry.key(),
                        entry.value(),
                        true,
                        prev != null,
                        entry.index(),
                        entry.term(),
                        false,
                        ""
                );
            }
            case LogEntry.OP_DELETE -> {
                String prev = store.remove(entry.key());
                result = new ApplyResult(
                        true,
                        LogEntry.OP_DELETE,
                        entry.key(),
                        "",
                        false,
                        prev != null,
                        entry.index(),
                        entry.term(),
                        false,
                        ""
                );
            }
            case LogEntry.OP_READ -> {
                boolean found = store.containsKey(entry.key());
                String val = found ? store.get(entry.key()) : "";
                result = new ApplyResult(
                        true,
                        LogEntry.OP_READ,
                        entry.key(),
                        val,
                        found,
                        found,
                        entry.index(),
                        entry.term(),
                        false,
                        ""
                );
            }
            default -> throw new IllegalArgumentException("Unsupported log op: " + entry.op());
        }

        if (entry.hasClientIdentity()) {
            ClientRequestKey reqKey = new ClientRequestKey(entry.clientId(), entry.requestSeq());
            dedupCache.put(reqKey, new CachedEntry(entry.op(), entry.key(), entry.value(), result));
        }

        return result;
    }

    /**
     * Looks up a previously applied client request by {clientId, requestSeq}.
     * Returns null if not cached; otherwise returns the cached ApplyResult with cached=true.
     */
    public synchronized ApplyResult lookupCached(String clientId, long requestSeq) {
        if (clientId == null || clientId.isEmpty() || requestSeq <= 0L) {
            return null;
        }
        CachedEntry existing = dedupCache.get(new ClientRequestKey(clientId, requestSeq));
        return existing == null ? null : existing.result().asCached();
    }

    /**
     * Looks up a previously applied client request and verifies command content matches.
     * Returns null if absent, cached ApplyResult (cached=true) if identical, or a conflict
     * ApplyResult (ok=false, error=CLIENT_REQUEST_CONFLICT) if reused with different content.
     */
    public synchronized ApplyResult lookupCached(
            String clientId,
            long requestSeq,
            String op,
            String key,
            String value
    ) {
        if (clientId == null || clientId.isEmpty() || requestSeq <= 0L) {
            return null;
        }
        CachedEntry existing = dedupCache.get(new ClientRequestKey(clientId, requestSeq));
        if (existing == null) {
            return null;
        }
        if (!existing.matches(op, key, value)) {
            return ApplyResult.conflict(op, key == null ? "" : key, existing.result().index(), existing.result().term());
        }
        return existing.result().asCached();
    }

    public synchronized Map<String, String> snapshotMap() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(store));
    }

    public synchronized int size() {
        return store.size();
    }

    public synchronized int dedupCacheSize() {
        return dedupCache.size();
    }

    public synchronized void clear() {
        store.clear();
        dedupCache.clear();
    }
}
