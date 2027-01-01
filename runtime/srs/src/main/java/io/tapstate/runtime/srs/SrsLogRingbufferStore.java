package io.tapstate.runtime.srs;

import com.hazelcast.ringbuffer.RingbufferStore;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.lifecycle.SrsReadAheadInvalidation;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLoadCommands;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.StoreRoundTrips;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The hook the change ring calls to write a change down, bound to one ring. It carries no logic of its
 * own beyond naming the ring and converting between the ring's item and the log's record: the store
 * behind it decides how a change is persisted, and the ring decides when.
 *
 * <p><strong>The ring calls this before it admits the change</strong>, on both of its write paths, and a
 * throw here keeps the change out. That ordering is what lets "in the ring" mean "already written down"
 * with no reconciliation pass of our own -- and it is the ring's own guarantee, not one this class
 * arranges.
 *
 * <p>A rebuilt ring numbers on from {@link #getLargestSequence()} instead of reusing retired sequences.
 * Consumer readers replay retained records below the hot ring head in bounded durable batches, keeping
 * their original capture epoch. Each consumer's confirmed table cursor, rather than the shared capture
 * checkpoint or an unconfirmed read cursor, determines where its recovery begins.
 *
 * <p>The position crosses as its opaque token. The item holds it as a source position; the log holds the
 * token alone, because a record outlives the process that wrote it and only the connector that issued
 * the offset can interpret it.
 *
 * <p><strong>Typed over {@code Object}, and it has to be.</strong> The ring's batch path builds its own
 * array and hands it over as the store's element type, but the array it built is not of that type -- so a
 * store declared over the item type has the compiler insert a cast that fails on every batch write, while
 * the single-item path works. Measured against Hazelcast 5.7.0: a batch of three items reaches a
 * {@code RingbufferStore<SrsItem>} as an array whose runtime component type is not {@code SrsItem}, and
 * the call dies inside the ring rather than here. Declaring the element type as {@code Object} and
 * casting each item is what makes the batch path usable at all, and the batch path is the whole point:
 * the cost of writing a change down is per call, not per byte.
 *
 * <p><strong>A read back reads ahead.</strong> The ring asks for records below its head one sequence at a time,
 * in order, so a read that misses asks the log for a batch from that sequence and keeps it: the following
 * reads are answered from memory with no store round trip. The batch holds at most {@link #READ_AHEAD_RECORDS}
 * records and {@link #READ_AHEAD_BYTES} of row payload, each under its exact sequence, so a missing record
 * stays missing. A batch the log cannot read because a record in it is unreadable is not kept: the requested
 * record is read on its own, and so is every later one in that batch's range until a write lands there, so a
 * bad record neither blocks the ones before it nor is skipped. Any other failure of the batch read is raised.
 *
 * <p>A kept record stays valid only while this store is the only writer of its ring, which holds when the ring
 * keeps no backup: the ring then lives on its partition's owner alone, a partition that moves gets a new ring
 * and a new store on its new owner, numbering above what the log holds, and every append, the duplicate-key
 * redo included, reaches the log through the owner's {@code store} or {@code storeAll}. Each of those drops a
 * batch it overlaps, even when it fails, since a failed write may still have landed. A ring with a backup does
 * not have that: the backup keeps a store of its own that no write reaches, and can be promoted again with
 * what it read ahead as owner, so such a ring's factory builds stores that read exactly
 * ({@link SrsLogRingbufferStoreFactory#withoutReadAhead()}). The ring calls its store only on its partition
 * thread, for appends and read backs alike, so no write lands while a batch is being read.
 *
 * <p>Serving a kept record costs no round trip. The log's local {@link SrsLogStore#checkActive} check runs on
 * every one; trim, expiry, chain isolation and a new CACHE incarnation are caught as they are for the records
 * the ring holds in memory: the reader checks retention at the start of every batch, and its verifier checks
 * each record it emits against the record's model and chain, within its read lease. So a record trimmed after a
 * batch's retention check can still be served in that batch, as the ring's own copy of it can.
 *
 * <p>A batch write and a read back from the log are each timed into the ring's {@link SrsStoreStats.Ring},
 * and a read back also counts the store round trips it cost. Both run on the partition thread, so these are
 * what the ring waits on its store; a call that throws is not counted. The ring's counts also say what
 * reading ahead saved and cost: the reads it answered, how much of what it read was served, why kept batches
 * were dropped, how long each batch read took and how much row payload the batch holds.
 */
final class SrsLogRingbufferStore implements RingbufferStore<Object> {

    /** How many records a read that misses asks the log for, starting at the requested one. */
    static final int READ_AHEAD_RECORDS = 100;
    /** The most row payload a batch keeps, by {@link PayloadBytes}; the requested record is always kept. */
    static final long READ_AHEAD_BYTES = 1L << 20;

    /** What a batch read fails with when one of its records cannot be read, rather than the ring or the store. */
    private static final Set<TapstateErrorCode> UNREADABLE_RECORD =
            Set.of(IoError.DOCUMENT_UNREADABLE, IoError.SRS_EVENT_MODEL_UNAVAILABLE);

    private final SrsLogStore log;
    private final String ring;
    private final SrsStoreStats.Ring stats;
    private final boolean readsAhead;
    // Touched only on the ring's partition thread.
    /** The batch the last miss read, or null; replaced whole, and only which of its records were served changes. */
    private ReadAhead readAhead;
    /** The range of a batch that failed on an unreadable record, read exactly until a write lands in it. */
    private long unreadableFrom = -1L;
    private long unreadableUntil = -1L;
    // Benchmark only, for SrsReadAheadProbe: what happened since this store's last batch append.
    private boolean readAheadSinceAppend;
    private boolean readExactSinceAppend;
    private boolean droppedByWrite;

    SrsLogRingbufferStore(SrsLogStore log, String ring, SrsStoreStats.Ring stats, boolean readsAhead) {
        this.log = Objects.requireNonNull(log, "log");
        this.ring = Objects.requireNonNull(ring, "ring");
        this.stats = Objects.requireNonNull(stats, "stats");
        this.readsAhead = readsAhead;
    }

    @Override
    public void store(long sequence, Object data) {
        SrsLogRecord record = toRecord((SrsItem) data);
        try {
            log.store(ring, sequence, record);
        } finally {
            written(sequence, sequence);
        }
    }

    @Override
    public void storeAll(long firstItemSequence, Object[] items) {
        long began = System.nanoTime();
        List<SrsLogRecord> records = new ArrayList<>(items.length);
        for (Object item : items) {
            records.add(toRecord((SrsItem) item));
        }
        droppedByWrite = false;
        try {
            log.storeAll(ring, firstItemSequence, records);
        } finally {
            written(firstItemSequence, firstItemSequence + items.length - 1L);
        }
        long appended = System.nanoTime() - began;
        stats.appended(appended);
        SrsReadAheadProbe.appended(droppedByWrite, readAheadSinceAppend, readExactSinceAppend, appended);
        readAheadSinceAppend = false;
        readExactSinceAppend = false;
    }

    @Override
    public Object load(long sequence) {
        long lookedUp = System.nanoTime();
        ReadAhead held = readAhead;
        SrsLogRecord record = held == null ? null : held.at(sequence);
        if (record != null) {
            long hitRoundTrips;
            try (StoreRoundTrips.Count hitCount = StoreRoundTrips.count()) {
                log.checkActive(ring);
                hitRoundTrips = hitCount.roundTrips();
            }
            SrsReadAheadProbe.hit(hitRoundTrips, System.nanoTime() - lookedUp);
            stats.readAhead().hit(held.serve(sequence));
            return toItem(record);
        }
        long began = System.nanoTime();
        long roundTrips;
        try (StoreRoundTrips.Count count = StoreRoundTrips.count();
                SrsLoadCommands.Scope ignored = SrsLoadCommands.open()) {
            record = readsAhead && (sequence < unreadableFrom || sequence >= unreadableUntil)
                    ? readAhead(sequence) : loadExact(sequence);
            roundTrips = count.roundTrips();
        }
        stats.loaded(roundTrips, System.nanoTime() - began);
        return record == null ? null : toItem(record);
    }

    /** Reads a batch from {@code sequence}, keeps it in place of the last one, and returns that record. */
    private SrsLogRecord readAhead(long sequence) {
        boolean replacing = readAhead != null;
        release();
        long began = System.nanoTime();
        SrsLogBatch batch;
        readAheadSinceAppend = true;
        try (SrsLoadCommands.Kind ignored = SrsLoadCommands.kind("readAhead")) {
            batch = log.readBatch(ring, sequence, READ_AHEAD_RECORDS);
        } catch (TapstateException failure) {
            if (!UNREADABLE_RECORD.contains(failure.code())) {
                throw failure;
            }
            if (replacing) {
                stats.readAhead().invalidated(SrsReadAheadInvalidation.UNREADABLE);
            }
            unreadableFrom = sequence;
            unreadableUntil = sequence + READ_AHEAD_RECORDS;
            return exactAfter(sequence, failure);
        }
        stats.readAhead().read(System.nanoTime() - began);
        ReadAhead read = ReadAhead.of(sequence, batch.records());
        read.serve(sequence);
        stats.readAhead().unused(read.leftOutBytes, false);
        readAhead = read;
        SrsReadAheadProbe.held(read.heldBytes);
        stats.readAhead().kept(read.prefetched(), read.heldBytes);
        return read.at(sequence);
    }

    /** Reads the requested record on its own after its batch failed; a failure of its own carries the batch's. */
    private SrsLogRecord exactAfter(long sequence, TapstateException batchFailure) {
        try {
            return loadExact(sequence);
        } catch (RuntimeException exact) {
            if (exact != batchFailure) {
                exact.addSuppressed(batchFailure);
            }
            throw exact;
        }
    }

    /** Benchmark only: the log's exact read, marked for SrsLoadCommands and SrsReadAheadProbe. */
    private SrsLogRecord loadExact(long sequence) {
        readExactSinceAppend = true;
        try (SrsLoadCommands.Kind ignored = SrsLoadCommands.kind("exact")) {
            return log.load(ring, sequence).orElse(null);
        }
    }

    private void release() {
        ReadAhead held = readAhead;
        if (held != null) {
            readAhead = null;
            SrsReadAheadProbe.held(-held.heldBytes);
            stats.readAhead().unused(held.unservedBytes(), true);
        }
    }

    private void written(long first, long last) {
        long checked = System.nanoTime();
        if (first < unreadableUntil && last >= unreadableFrom) {
            unreadableFrom = -1L;
            unreadableUntil = -1L;
        }
        ReadAhead held = readAhead;
        if (held != null && held.overlaps(first, last)) {
            readAhead = null;
            droppedByWrite = true;
            SrsReadAheadProbe.held(-held.heldBytes);
            stats.readAhead().invalidated(SrsReadAheadInvalidation.WRITE);
            stats.readAhead().unused(held.unservedBytes(), true);
        }
        SrsReadAheadProbe.writeChecked(System.nanoTime() - checked);
    }

    @Override
    public long getLargestSequence() {
        return log.ringInitializationBounds(ring).largestSequence();
    }

    private static SrsLogRecord toRecord(SrsItem item) {
        SourcePosition position = item.srcPos();
        return new SrsLogRecord(
                position == null ? null : position.token(),
                item.op(),
                item.ts(),
                item.before(),
                item.after(),
                item.schemaVer(),
                item.captureFence(), item.epoch(), item.rowDelta());
    }

    private static SrsItem toItem(SrsLogRecord record) {
        return new SrsItem(
                record.srcToken() == null ? null : new SourcePosition(record.srcToken()),
                record.op(),
                record.ts(),
                record.before(),
                record.after(),
                record.schemaVer(),
                record.captureFence(), record.epoch(), record.rowDelta());
    }

    /**
     * Records read from {@code first} on, each at its offset from it; a record the log does not hold is null. Which
     * have been served is marked here, on the partition thread, so what a batch read and never used is known.
     */
    private static final class ReadAhead {

        private final long first;
        private final SrsLogRecord[] records;
        private final long[] bytes;
        private final boolean[] served;
        private final long heldBytes;
        /** The payload read past the byte limit: read from the log, but never kept. */
        private final long leftOutBytes;

        private ReadAhead(long first, SrsLogRecord[] records, long[] bytes, long heldBytes, long leftOutBytes) {
            this.first = first;
            this.records = records;
            this.bytes = bytes;
            this.served = new boolean[records.length];
            this.heldBytes = heldBytes;
            this.leftOutBytes = leftOutBytes;
        }

        static ReadAhead of(long first, Map<Long, SrsLogRecord> read) {
            SrsLogRecord[] records = new SrsLogRecord[READ_AHEAD_RECORDS];
            long[] bytes = new long[READ_AHEAD_RECORDS];
            int length = 0;
            long held = 0L;
            long leftOut = 0L;
            boolean full = false;
            for (int offset = 0; offset < records.length; offset++) {
                SrsLogRecord record = read.get(first + offset);
                if (record == null) {
                    continue;
                }
                long size = PayloadBytes.ofRow(record.before()) + PayloadBytes.ofRow(record.after());
                full |= offset > 0 && held + size > READ_AHEAD_BYTES;
                if (full) {
                    leftOut += size;
                    continue;
                }
                records[offset] = record;
                bytes[offset] = size;
                held += size;
                length = offset + 1;
            }
            return new ReadAhead(first, Arrays.copyOf(records, length), Arrays.copyOf(bytes, length), held, leftOut);
        }

        SrsLogRecord at(long sequence) {
            long offset = sequence - first;
            return offset >= 0 && offset < records.length ? records[(int) offset] : null;
        }

        /** Marks the record at {@code sequence} served, and says whether this was the first time. */
        boolean serve(long sequence) {
            if (at(sequence) == null || served[(int) (sequence - first)]) {
                return false;
            }
            served[(int) (sequence - first)] = true;
            return true;
        }

        /** The records kept besides the one this batch's read asked for. */
        int prefetched() {
            int kept = 0;
            for (int offset = 1; offset < records.length; offset++) {
                if (records[offset] != null) {
                    kept++;
                }
            }
            return kept;
        }

        long unservedBytes() {
            long unserved = 0L;
            for (int offset = 0; offset < records.length; offset++) {
                if (!served[offset]) {
                    unserved += bytes[offset];
                }
            }
            return unserved;
        }

        boolean overlaps(long from, long through) {
            return from < first + records.length && through >= first;
        }
    }
}
