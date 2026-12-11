package raft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Durable Raft storage layer:
 * - Atomic meta.dat (temp file + fsync + ATOMIC_MOVE fallback REPLACE_EXISTING) for term and votedFor.
 * - Length-prefixed binary wal.log with CRC32 checksums supporting APPEND and TRUNCATE records.
 * - Enforces FileChannel.force(true) with optional FaultController storage stall hook before sync.
 * - Cleanly truncates torn final records on replay; throws IOException on mid-log CRC corruption.
 */
public final class WalStorage implements AutoCloseable {

    public record Metadata(int currentTerm, int votedFor) {}

    private static final int META_MAGIC = 0x524D4554; // "RMET"
    private static final int META_FILE_BYTES = 16;

    private static final int WAL_MAGIC = 0x5257414C;  // "RWAL"
    private static final int WAL_HEADER_BYTES = 12;   // magic (4) + payloadLen (4) + crc32 (4)
    private static final int MAX_RECORD_BYTES = 16 * 1024 * 1024; // 16 MiB safety bound

    private static final byte RECORD_APPEND = 1;
    private static final byte RECORD_TRUNCATE = 2;

    private final Path dataDir;
    private final Path metaPath;
    private final Path metaTmpPath;
    private final Path walPath;
    private final FaultController faultController;

    private FileChannel walChannel;
    private boolean closed;

    private long syncCount;
    private long totalSyncNanos;

    public WalStorage(Path dataDir) throws IOException {
        this(dataDir, null);
    }

    public WalStorage(Path dataDir, FaultController faultController) throws IOException {
        this.dataDir = Objects.requireNonNull(dataDir, "dataDir");
        this.faultController = faultController;
        Files.createDirectories(this.dataDir);
        this.metaPath = this.dataDir.resolve("meta.dat");
        this.metaTmpPath = this.dataDir.resolve("meta.dat.tmp");
        this.walPath = this.dataDir.resolve("wal.log");
        this.walChannel = FileChannel.open(
                this.walPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        this.walChannel.position(this.walChannel.size());
        this.closed = false;
    }

    public Path getDataDir() {
        return dataDir;
    }

    public Path getMetaPath() {
        return metaPath;
    }

    public Path getWalPath() {
        return walPath;
    }

    /**
     * Atomically persists currentTerm and votedFor via temp file + fsync + atomic rename.
     */
    public synchronized void saveMetadata(int term, int votedFor) throws IOException {
        ensureOpen();
        if (term < 0) {
            throw new IllegalArgumentException("Term must be non-negative: " + term);
        }

        ByteBuffer buf = ByteBuffer.allocate(META_FILE_BYTES);
        buf.putInt(META_MAGIC);
        buf.putInt(term);
        buf.putInt(votedFor);
        CRC32 crc = new CRC32();
        crc.update(buf.array(), 0, 12);
        buf.putInt((int) crc.getValue());
        buf.flip();

        long startNanos = System.nanoTime();
        applyStorageStall();

        try (FileChannel tmpChannel = FileChannel.open(
                metaTmpPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING
        )) {
            writeFully(tmpChannel, buf);
            tmpChannel.force(true);
        }

        try {
            Files.move(metaTmpPath, metaPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(metaTmpPath, metaPath, StandardCopyOption.REPLACE_EXISTING);
        }

        recordSync(System.nanoTime() - startNanos);
    }

    /**
     * Loads durable metadata from meta.dat, returning (0, -1) if not yet initialized.
     * Throws IOException if meta.dat is truncated or fails magic/CRC verification.
     */
    public synchronized Metadata loadMetadata() throws IOException {
        ensureOpen();
        if (!Files.exists(metaPath)) {
            return new Metadata(0, -1);
        }
        byte[] bytes = Files.readAllBytes(metaPath);
        if (bytes.length != META_FILE_BYTES) {
            throw new IOException("Corrupt meta.dat: unexpected length " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        int magic = buf.getInt();
        int term = buf.getInt();
        int votedFor = buf.getInt();
        int storedCrc = buf.getInt();

        if (magic != META_MAGIC) {
            throw new IOException("Corrupt meta.dat: invalid magic 0x" + Integer.toHexString(magic));
        }
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, 12);
        if ((int) crc.getValue() != storedCrc) {
            throw new IOException("Corrupt meta.dat: CRC32 mismatch");
        }
        if (term < 0) {
            throw new IOException("Corrupt meta.dat: negative term " + term);
        }
        return new Metadata(term, votedFor);
    }

    /**
     * Appends a single log entry to wal.log and fsyncs to disk.
     */
    public synchronized void appendEntry(LogEntry entry) throws IOException {
        Objects.requireNonNull(entry, "entry");
        appendEntries(List.of(entry));
    }

    /**
     * Appends a batch of log entries to wal.log and fsyncs once to disk.
     */
    public synchronized void appendEntries(List<LogEntry> entries) throws IOException {
        ensureOpen();
        if (entries == null || entries.isEmpty()) {
            return;
        }
        ByteArrayOutputStream batchOut = new ByteArrayOutputStream();
        for (LogEntry entry : entries) {
            Objects.requireNonNull(entry, "entry");
            if (entry.index() <= 0) {
                throw new IllegalArgumentException("Cannot append sentinel or non-positive index: " + entry.index());
            }
            byte[] payload = encodeAppendPayload(entry);
            writeFrame(batchOut, payload);
        }
        writeBatchAndSync(batchOut.toByteArray());
    }

    /**
     * Appends a durable TRUNCATE(fromIndex) record (removing entries with index >= fromIndex) and fsyncs.
     */
    public synchronized void truncateFrom(int fromIndex) throws IOException {
        ensureOpen();
        if (fromIndex <= 0) {
            throw new IllegalArgumentException("fromIndex must be >= 1: " + fromIndex);
        }
        byte[] payload = encodeTruncatePayload(fromIndex);
        ByteArrayOutputStream out = new ByteArrayOutputStream(WAL_HEADER_BYTES + payload.length);
        writeFrame(out, payload);
        writeBatchAndSync(out.toByteArray());
    }

    /**
     * Replays wal.log from byte 0, applying APPEND and TRUNCATE records in order.
     * - A torn final record (incomplete header/payload or zero-filled tail) is truncated cleanly.
     * - Any mid-log corruption or CRC32 mismatch throws IOException.
     * Leaves the WAL channel positioned at the end of the verified prefix.
     */
    public synchronized List<LogEntry> replayLog() throws IOException {
        ensureOpen();
        long fileSize = walChannel.size();
        long pos = 0L;
        List<LogEntry> replayed = new ArrayList<>();
        ByteBuffer headerBuf = ByteBuffer.allocate(WAL_HEADER_BYTES);
        boolean truncatedTail = false;

        while (pos < fileSize) {
            long remaining = fileSize - pos;
            if (remaining < WAL_HEADER_BYTES) {
                // Torn final header
                truncatedTail = true;
                break;
            }

            headerBuf.clear();
            readFullyAt(walChannel, headerBuf, pos);
            headerBuf.flip();

            int magic = headerBuf.getInt();
            int payloadLen = headerBuf.getInt();
            int storedCrc = headerBuf.getInt();

            if (magic != WAL_MAGIC) {
                if (isAllZeroFrom(walChannel, pos, remaining)) {
                    // Pre-allocated zero-filled tail after crash
                    truncatedTail = true;
                    break;
                }
                throw new IOException("Corrupt WAL record magic at offset " + pos
                        + ": 0x" + Integer.toHexString(magic));
            }

            if (payloadLen <= 0 || payloadLen > MAX_RECORD_BYTES) {
                throw new IOException("Corrupt WAL record length at offset " + pos + ": " + payloadLen);
            }

            long frameEnd = pos + WAL_HEADER_BYTES + (long) payloadLen;
            if (frameEnd > fileSize) {
                // Torn final payload
                truncatedTail = true;
                break;
            }

            byte[] payload = new byte[payloadLen];
            readFullyAt(walChannel, ByteBuffer.wrap(payload), pos + WAL_HEADER_BYTES);

            int actualCrc = computeRecordCrc(magic, payloadLen, payload);
            if (actualCrc != storedCrc) {
                String location = (frameEnd < fileSize) ? "Mid-log" : "Final record";
                throw new IOException(location + " WAL CRC32 mismatch at offset " + pos
                        + " (expected=0x" + Integer.toHexString(storedCrc)
                        + ", actual=0x" + Integer.toHexString(actualCrc) + ")");
            }

            applyRecord(payload, replayed, pos);
            pos = frameEnd;
        }

        if (truncatedTail) {
            walChannel.truncate(pos);
            walChannel.force(true);
        }
        walChannel.position(pos);
        return replayed;
    }

    public synchronized long getSyncCount() {
        return syncCount;
    }

    public synchronized double getAvgSyncMs() {
        if (syncCount == 0L) {
            return 0.0;
        }
        return (totalSyncNanos / 1_000_000.0) / syncCount;
    }

    @Override
    public synchronized void close() throws IOException {
        if (!closed) {
            closed = true;
            if (walChannel != null && walChannel.isOpen()) {
                walChannel.close();
            }
        }
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("WalStorage is closed");
        }
    }

    private void applyStorageStall() throws IOException {
        int stallMs = (faultController == null) ? 0 : faultController.getStorageStallMs();
        if (stallMs > 0) {
            try {
                Thread.sleep(stallMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted during injected storage stall", e);
            }
        }
    }

    private void recordSync(long elapsedNanos) {
        syncCount++;
        totalSyncNanos += Math.max(0L, elapsedNanos);
    }

    private void writeBatchAndSync(byte[] bytes) throws IOException {
        long startNanos = System.nanoTime();
        applyStorageStall();
        walChannel.position(walChannel.size());
        writeFully(walChannel, ByteBuffer.wrap(bytes));
        walChannel.force(true);
        recordSync(System.nanoTime() - startNanos);
    }

    private static void writeFrame(ByteArrayOutputStream out, byte[] payload) throws IOException {
        int crc = computeRecordCrc(WAL_MAGIC, payload.length, payload);
        ByteBuffer header = ByteBuffer.allocate(WAL_HEADER_BYTES);
        header.putInt(WAL_MAGIC);
        header.putInt(payload.length);
        header.putInt(crc);
        out.write(header.array());
        out.write(payload);
    }

    private static int computeRecordCrc(int magic, int payloadLen, byte[] payload) {
        ByteBuffer prefix = ByteBuffer.allocate(8);
        prefix.putInt(magic);
        prefix.putInt(payloadLen);
        CRC32 crc = new CRC32();
        crc.update(prefix.array());
        crc.update(payload);
        return (int) crc.getValue();
    }

    private static byte[] encodeAppendPayload(LogEntry entry) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(64);
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeByte(RECORD_APPEND);
        dos.writeInt(entry.index());
        dos.writeInt(entry.term());
        writeUtf8(dos, entry.op());
        writeUtf8(dos, entry.key());
        writeUtf8(dos, entry.value());
        writeUtf8(dos, entry.clientId());
        dos.writeLong(entry.requestSeq());
        dos.flush();
        return bos.toByteArray();
    }

    private static byte[] encodeTruncatePayload(int fromIndex) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(5);
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeByte(RECORD_TRUNCATE);
        dos.writeInt(fromIndex);
        dos.flush();
        return bos.toByteArray();
    }

    private static void applyRecord(byte[] payload, List<LogEntry> replayed, long offset) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(payload));
        byte type = dis.readByte();
        switch (type) {
            case RECORD_APPEND -> {
                int index = dis.readInt();
                int term = dis.readInt();
                String op = readUtf8(dis);
                String key = readUtf8(dis);
                String value = readUtf8(dis);
                String clientId = readUtf8(dis);
                long requestSeq = dis.readLong();
                if (dis.available() != 0) {
                    throw new IOException("Trailing bytes in APPEND record at offset " + offset);
                }
                LogEntry entry;
                try {
                    entry = new LogEntry(index, term, op, key, value, clientId, requestSeq);
                } catch (IllegalArgumentException e) {
                    throw new IOException("Invalid LogEntry in WAL at offset " + offset, e);
                }
                int expectedIndex = replayed.size() + 1;
                if (index == expectedIndex) {
                    replayed.add(entry);
                } else if (index > 0 && index <= replayed.size() && replayed.get(index - 1).equals(entry)) {
                    // Idempotent duplicate of identical entry
                } else {
                    throw new IOException("Discontinuous WAL entry index " + index
                            + " (expected " + expectedIndex + ") at offset " + offset);
                }
            }
            case RECORD_TRUNCATE -> {
                int fromIndex = dis.readInt();
                if (dis.available() != 0) {
                    throw new IOException("Trailing bytes in TRUNCATE record at offset " + offset);
                }
                if (fromIndex <= 0) {
                    throw new IOException("Invalid TRUNCATE fromIndex " + fromIndex + " at offset " + offset);
                }
                while (!replayed.isEmpty() && replayed.get(replayed.size() - 1).index() >= fromIndex) {
                    replayed.remove(replayed.size() - 1);
                }
            }
            default -> throw new IOException("Unknown WAL record type " + type + " at offset " + offset);
        }
    }

    private static void writeUtf8(DataOutputStream dos, String s) throws IOException {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        dos.writeInt(bytes.length);
        dos.write(bytes);
    }

    private static String readUtf8(DataInputStream dis) throws IOException {
        int len = dis.readInt();
        if (len < 0 || len > MAX_RECORD_BYTES) {
            throw new IOException("Invalid UTF-8 field length in WAL: " + len);
        }
        byte[] bytes = new byte[len];
        dis.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeFully(FileChannel channel, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            int written = channel.write(buf);
            if (written <= 0) {
                throw new IOException("Short write to channel");
            }
        }
    }

    private static void readFullyAt(FileChannel channel, ByteBuffer buf, long pos) throws IOException {
        long offset = pos;
        while (buf.hasRemaining()) {
            int read = channel.read(buf, offset);
            if (read < 0) {
                throw new EOFException("Unexpected EOF at offset " + offset);
            }
            offset += read;
        }
    }

    private static boolean isAllZeroFrom(FileChannel channel, long pos, long remaining) throws IOException {
        if (remaining > 65536L) {
            return false;
        }
        ByteBuffer buf = ByteBuffer.allocate((int) remaining);
        readFullyAt(channel, buf, pos);
        for (byte b : buf.array()) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }
}
