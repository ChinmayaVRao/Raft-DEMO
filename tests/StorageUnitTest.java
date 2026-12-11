import raft.FaultController;
import raft.KvStateMachine;
import raft.KvStateMachine.ApplyResult;
import raft.LogEntry;
import raft.WalStorage;
import raft.WalStorage.Metadata;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Deterministic unit tests for WalStorage (atomic metadata, CRC32 WAL, truncation,
 * torn-tail recovery, mid-log corruption rejection) and KvStateMachine (CRUD + dedup).
 */
public final class StorageUnitTest {

    private static int passed = 0;

    public static void main(String[] args) throws Exception {
        testMetadataPersistenceAndCorruption();
        testWalAppendBatchAndReplay();
        testWalConflictTruncationPersistence();
        testWalTornFinalRecordRecovery();
        testWalMidLogCrcCorruptionThrows();
        testWalSyncMetricsAndClosedGuard();
        testKvStateMachineCrudAndDedup();
        testKvStateMachineReplayReconstruction();
        System.out.println("StorageUnitTest: ALL " + passed + " tests PASSED.");
    }

    private static void testMetadataPersistenceAndCorruption() throws IOException {
        Path dir = createTempDir("meta");
        try {
            try (WalStorage wal = new WalStorage(dir)) {
                Metadata initial = wal.loadMetadata();
                assertEquals(0, initial.currentTerm(), "default term");
                assertEquals(-1, initial.votedFor(), "default votedFor");

                wal.saveMetadata(4, 2);
                assertTrue(!Files.exists(dir.resolve("meta.dat.tmp")), "no leftover temp file");
                Metadata loaded = wal.loadMetadata();
                assertEquals(4, loaded.currentTerm(), "saved term");
                assertEquals(2, loaded.votedFor(), "saved votedFor");

                wal.saveMetadata(5, -1);
            }

            // Reopen and verify durability
            try (WalStorage wal = new WalStorage(dir)) {
                Metadata reloaded = wal.loadMetadata();
                assertEquals(5, reloaded.currentTerm(), "reloaded term");
                assertEquals(-1, reloaded.votedFor(), "reloaded votedFor");
            }

            // Corrupt a byte in meta.dat -> must throw IOException
            Path metaPath = dir.resolve("meta.dat");
            byte[] metaBytes = Files.readAllBytes(metaPath);
            metaBytes[5] ^= (byte) 0xFF;
            Files.write(metaPath, metaBytes);

            try (WalStorage wal = new WalStorage(dir)) {
                boolean threw = false;
                try {
                    wal.loadMetadata();
                } catch (IOException expected) {
                    threw = true;
                }
                assertTrue(threw, "corrupt meta.dat must throw IOException");
            }
            pass("testMetadataPersistenceAndCorruption");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void testWalAppendBatchAndReplay() throws IOException {
        Path dir = createTempDir("append");
        try {
            List<LogEntry> expected = List.of(
                    LogEntry.noop(1, 1),
                    LogEntry.put(2, 1, "alpha", "hello-utf8-✓", "c1", 1L),
                    LogEntry.put(3, 1, "emptyVal", "", "c1", 2L),
                    LogEntry.read(4, 2, "alpha", "c2", 1L),
                    LogEntry.delete(5, 2, "alpha", "c1", 3L)
            );

            try (WalStorage wal = new WalStorage(dir)) {
                wal.appendEntry(expected.get(0));
                wal.appendEntries(expected.subList(1, expected.size()));
                assertEquals(2L, wal.getSyncCount(), "1 single + 1 batch sync");
            }

            try (WalStorage wal = new WalStorage(dir)) {
                List<LogEntry> replayed = wal.replayLog();
                assertEquals(expected, replayed, "replayed log matches written entries exactly");
            }
            pass("testWalAppendBatchAndReplay");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void testWalConflictTruncationPersistence() throws IOException {
        Path dir = createTempDir("truncate");
        try {
            try (WalStorage wal = new WalStorage(dir)) {
                wal.appendEntries(List.of(
                        LogEntry.noop(1, 1),
                        LogEntry.put(2, 1, "k1", "v1", "c1", 1L),
                        LogEntry.put(3, 1, "k2", "old-v2", "c1", 2L),
                        LogEntry.put(4, 1, "k3", "old-v3", "c1", 3L)
                ));

                // Leader conflict at index 3: durably truncate from 3 and append replacements in term 2
                wal.truncateFrom(3);
                wal.appendEntries(List.of(
                        LogEntry.put(3, 2, "k2", "new-v2", "c2", 1L),
                        LogEntry.delete(4, 2, "k1", "c2", 2L)
                ));
            }

            // Reopen and verify conflict repair survived crash/restart
            try (WalStorage wal = new WalStorage(dir)) {
                List<LogEntry> replayed = wal.replayLog();
                assertEquals(4, replayed.size(), "replayed size after truncation + replace");
                assertEquals(1, replayed.get(0).term(), "index 1 term");
                assertEquals(1, replayed.get(1).term(), "index 2 term");
                assertEquals(2, replayed.get(2).term(), "index 3 replaced term");
                assertEquals("new-v2", replayed.get(2).value(), "index 3 replaced value");
                assertEquals(LogEntry.OP_DELETE, replayed.get(3).op(), "index 4 replaced op");

                // Truncating beyond end is safe no-op; truncating from 1 clears entire log
                wal.truncateFrom(99);
                assertEquals(4, wal.replayLog().size(), "truncate beyond end is no-op");
                wal.truncateFrom(1);
                assertEquals(0, wal.replayLog().size(), "truncateFrom(1) empties log");
            }
            pass("testWalConflictTruncationPersistence");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void testWalTornFinalRecordRecovery() throws IOException {
        Path dir = createTempDir("torn");
        try {
            LogEntry e1 = LogEntry.put(1, 1, "k1", "v1", "c1", 1L);
            LogEntry e2 = LogEntry.put(2, 1, "k2", "v2", "c1", 2L);
            LogEntry e3 = LogEntry.put(3, 1, "k3", "a-much-longer-value-to-tear", "c1", 3L);

            long sizeAfter2;
            try (WalStorage wal = new WalStorage(dir)) {
                wal.appendEntry(e1);
                wal.appendEntry(e2);
                sizeAfter2 = Files.size(wal.getWalPath());
                wal.appendEntry(e3);
            }

            // Case 1: Torn final payload (truncate 7 bytes off the end of e3)
            Path walFile = dir.resolve("wal.log");
            long fullSize = Files.size(walFile);
            try (FileChannel ch = FileChannel.open(walFile, StandardOpenOption.WRITE)) {
                ch.truncate(fullSize - 7);
            }

            try (WalStorage wal = new WalStorage(dir)) {
                List<LogEntry> recovered = wal.replayLog();
                assertEquals(List.of(e1, e2), recovered, "torn payload recovers complete prefix");
                assertEquals(sizeAfter2, Files.size(walFile), "torn payload physically truncated to clean boundary");

                // Subsequent append after recovery must persist cleanly
                LogEntry e3New = LogEntry.put(3, 2, "k3", "repaired", "c2", 1L);
                wal.appendEntry(e3New);
            }

            // Case 2: Torn final header (append 5 partial bytes at EOF)
            long cleanSizeAfter3 = Files.size(walFile);
            try (FileChannel ch = FileChannel.open(walFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ch.write(ByteBuffer.wrap(new byte[]{0x52, 0x57, 0x41, 0x4C, 0x00}));
            }
            try (WalStorage wal = new WalStorage(dir)) {
                List<LogEntry> recovered = wal.replayLog();
                assertEquals(3, recovered.size(), "torn header recovers all 3 valid entries");
                assertEquals("repaired", recovered.get(2).value(), "entry 3 intact");
                assertEquals(cleanSizeAfter3, Files.size(walFile), "torn header physically truncated");
            }

            // Case 3: Pre-allocated zero tail at EOF (20 zero bytes)
            try (FileChannel ch = FileChannel.open(walFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ch.write(ByteBuffer.wrap(new byte[20]));
            }
            try (WalStorage wal = new WalStorage(dir)) {
                List<LogEntry> recovered = wal.replayLog();
                assertEquals(3, recovered.size(), "zero tail recovers all 3 valid entries");
                assertEquals(cleanSizeAfter3, Files.size(walFile), "zero tail physically truncated");
            }

            pass("testWalTornFinalRecordRecovery");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void testWalMidLogCrcCorruptionThrows() throws IOException {
        Path dir = createTempDir("corrupt");
        try {
            long endOfRecord1;
            long endOfRecord2;
            try (WalStorage wal = new WalStorage(dir)) {
                wal.appendEntry(LogEntry.put(1, 1, "k1", "value-one", "c1", 1L));
                endOfRecord1 = Files.size(wal.getWalPath());
                wal.appendEntry(LogEntry.put(2, 1, "k2", "value-two-corrupt-me", "c1", 2L));
                endOfRecord2 = Files.size(wal.getWalPath());
                wal.appendEntry(LogEntry.put(3, 1, "k3", "value-three", "c1", 3L));
                wal.appendEntry(LogEntry.put(4, 1, "k4", "value-four", "c1", 4L));
            }

            // Flip a byte inside record #2 payload (mid-log!)
            Path walFile = dir.resolve("wal.log");
            byte[] all = Files.readAllBytes(walFile);
            int corruptPos = (int) (endOfRecord1 + ((endOfRecord2 - endOfRecord1) / 2));
            all[corruptPos] ^= (byte) 0x5A;
            Files.write(walFile, all);

            try (WalStorage wal = new WalStorage(dir)) {
                boolean threw = false;
                try {
                    wal.replayLog();
                } catch (IOException expected) {
                    threw = true;
                    assertTrue(expected.getMessage().contains("CRC32"), "mentions CRC32: " + expected.getMessage());
                }
                assertTrue(threw, "mid-log CRC corruption MUST throw IOException");
            }

            pass("testWalMidLogCrcCorruptionThrows");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void testWalSyncMetricsAndClosedGuard() throws IOException {
        Path dir = createTempDir("metrics");
        try {
            FaultController fc = new FaultController(1L);
            WalStorage wal = new WalStorage(dir, fc);
            assertEquals(0L, wal.getSyncCount(), "initial syncCount");
            assertNear(0.0, wal.getAvgSyncMs(), 1e-9, "initial avgSyncMs");

            wal.saveMetadata(1, 1);
            wal.appendEntry(LogEntry.noop(1, 1));
            wal.truncateFrom(1);
            assertEquals(3L, wal.getSyncCount(), "3 fsync operations tracked");
            assertTrue(wal.getAvgSyncMs() >= 0.0, "avgSyncMs non-negative");

            wal.close();
            boolean threw = false;
            try {
                wal.appendEntry(LogEntry.noop(1, 1));
            } catch (IOException expected) {
                threw = true;
            }
            assertTrue(threw, "closed WalStorage must reject writes with IOException");

            pass("testWalSyncMetricsAndClosedGuard");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void testKvStateMachineCrudAndDedup() {
        KvStateMachine kv = new KvStateMachine();
        assertEquals(0, kv.size(), "initial size 0");

        // NOOP
        ApplyResult noopRes = kv.apply(LogEntry.noop(1, 1));
        assertTrue(noopRes.ok() && LogEntry.OP_NOOP.equals(noopRes.op()), "NOOP result");
        assertEquals(0, kv.dedupCacheSize(), "NOOP not cached");

        // PUT x = 100 (c1, seq=1)
        ApplyResult put1 = kv.apply(LogEntry.put(2, 1, "x", "100", "c1", 1L));
        assertTrue(put1.ok() && !put1.cached() && !put1.existed(), "first PUT x");
        assertEquals("100", put1.value(), "PUT value");
        assertEquals(2, put1.index(), "PUT index");
        assertEquals(1, kv.size(), "size 1");

        // READ x (c2, seq=1) captures "100" at index 3
        ApplyResult read1 = kv.apply(LogEntry.read(3, 1, "x", "c2", 1L));
        assertTrue(read1.ok() && read1.found() && !read1.cached(), "READ x found");
        assertEquals("100", read1.value(), "READ captured 100");

        // Overwrite PUT x = 200 (c1, seq=2)
        ApplyResult put2 = kv.apply(LogEntry.put(4, 1, "x", "200", "c1", 2L));
        assertTrue(put2.ok() && put2.existed(), "overwrite PUT existed=true");

        // Retried READ (c2, seq=1) MUST return original captured value "100" from index 3, NOT "200"!
        ApplyResult cachedRead = kv.apply(LogEntry.read(5, 1, "x", "c2", 1L));
        assertTrue(cachedRead.ok() && cachedRead.cached() && cachedRead.found(), "retried READ cached");
        assertEquals("100", cachedRead.value(), "retried READ returns original linearizable value");
        assertEquals(3, cachedRead.index(), "retried READ preserves original index");

        // Retried PUT (c1, seq=1) with identical command MUST NOT overwrite x back to "100"!
        ApplyResult cachedPut = kv.apply(LogEntry.put(6, 1, "x", "100", "c1", 1L));
        assertTrue(cachedPut.ok() && cachedPut.cached(), "retried PUT cached");
        assertEquals(2, cachedPut.index(), "retried PUT preserves original index");
        assertEquals("200", kv.snapshotMap().get("x"), "x remains 200 (not re-executed)");

        // Mismatched reuse of (c1, seq=1) with different value or key MUST be rejected!
        ApplyResult lookupConflict = kv.lookupCached("c1", 1L, LogEntry.OP_PUT, "x", "999");
        assertTrue(lookupConflict != null && !lookupConflict.ok(), "lookupCached rejects conflict");
        assertEquals(KvStateMachine.ERR_CLIENT_REQUEST_CONFLICT, lookupConflict.error(), "conflict error code");

        ApplyResult applyConflict = kv.apply(LogEntry.put(7, 1, "x", "999", "c1", 1L));
        assertTrue(!applyConflict.ok(), "apply rejects mismatched command reuse");
        assertEquals(KvStateMachine.ERR_CLIENT_REQUEST_CONFLICT, applyConflict.error(), "apply conflict code");
        assertEquals("200", kv.snapshotMap().get("x"), "state untouched after conflict");

        // lookupCached(clientId, seq) returns cached result
        ApplyResult directLookup = kv.lookupCached("c1", 1L);
        assertTrue(directLookup != null && directLookup.cached() && "100".equals(directLookup.value()), "direct lookup");
        assertTrue(kv.lookupCached("c1", 999L) == null, "absent lookup returns null");

        // DELETE existing key and absent key
        ApplyResult delExisting = kv.apply(LogEntry.delete(8, 1, "x", "c1", 3L));
        assertTrue(delExisting.ok() && delExisting.existed(), "DELETE existing key");
        assertEquals(0, kv.size(), "size 0 after delete");

        ApplyResult delAbsent = kv.apply(LogEntry.delete(9, 1, "x", "c1", 4L));
        assertTrue(delAbsent.ok() && !delAbsent.existed(), "DELETE absent key");

        // READ absent key
        ApplyResult readAbsent = kv.apply(LogEntry.read(10, 1, "missing", "c2", 2L));
        assertTrue(readAbsent.ok() && !readAbsent.found() && "".equals(readAbsent.value()), "READ absent key");

        // snapshotMap is unmodifiable
        boolean unmodThrew = false;
        try {
            kv.snapshotMap().put("hack", "no");
        } catch (UnsupportedOperationException expected) {
            unmodThrew = true;
        }
        assertTrue(unmodThrew, "snapshotMap must be unmodifiable");

        pass("testKvStateMachineCrudAndDedup");
    }

    private static void testKvStateMachineReplayReconstruction() throws IOException {
        Path dir = createTempDir("replay-kv");
        try {
            List<LogEntry> committed = List.of(
                    LogEntry.noop(1, 1),
                    LogEntry.put(2, 1, "a", "1", "c1", 1L),
                    LogEntry.put(3, 1, "b", "2", "c1", 2L),
                    LogEntry.delete(4, 1, "a", "c1", 3L),
                    LogEntry.put(5, 1, "c", "3", "c2", 1L)
            );
            try (WalStorage wal = new WalStorage(dir)) {
                wal.appendEntries(committed);
            }

            KvStateMachine kv1 = new KvStateMachine();
            for (LogEntry e : committed) {
                kv1.apply(e);
            }
            Map<String, String> snapBefore = kv1.snapshotMap();

            // Simulate restart: clear state machine, replay WAL, rebuild identical map & dedup cache
            kv1.clear();
            assertEquals(0, kv1.size(), "cleared size");
            assertEquals(0, kv1.dedupCacheSize(), "cleared dedup cache");

            try (WalStorage wal = new WalStorage(dir)) {
                for (LogEntry e : wal.replayLog()) {
                    kv1.apply(e);
                }
            }
            assertEquals(snapBefore, kv1.snapshotMap(), "reconstructed KV map matches exactly");
            ApplyResult dedupCheck = kv1.lookupCached("c1", 3L, LogEntry.OP_DELETE, "a", "");
            assertTrue(dedupCheck != null && dedupCheck.ok() && dedupCheck.existed() && dedupCheck.cached(),
                    "reconstructed dedup cache remembers prior DELETE existed=true");

            pass("testKvStateMachineReplayReconstruction");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static Path createTempDir(String prefix) throws IOException {
        return Files.createTempDirectory("raft-storage-test-" + prefix + "-");
    }

    private static void deleteRecursively(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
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
