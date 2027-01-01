package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;

import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** A change log in memory that counts which of its paths a ring took and can be made to fail or race them. */
final class RecordingSrsLog implements SrsLogStore {

    final Map<String, NavigableMap<Long, SrsLogRecord>> rings = new ConcurrentHashMap<>();
    private final Map<String, Long> largest = new ConcurrentHashMap<>();
    private final Map<String, Long> trimmed = new ConcurrentHashMap<>();
    int storeCalls;
    int storeAllCalls;
    volatile int readBatchCalls;
    volatile int loadCalls;
    int trimmedThroughCalls;
    /** Where each batch read began, in order. */
    final List<Long> batchStarts = new CopyOnWriteArrayList<>();
    /** Trims through this sequence just before the next batch read, which then sees the trim. */
    Long trimOnNextBatch;
    /** Runs once the next batch read has taken its records, as a write landing during that read would. */
    Runnable whileNextBatchReads;
    /** A record no read can decode: an exact read of it, and a batch read covering it, fail as unreadable. */
    Long unreadable;
    /** When set, every read fails with it, as a read refused by the store's checks does. */
    RuntimeException refusal;
    /** When set, the local check before serving a record read earlier fails with it. */
    RuntimeException inactive;
    /** When set, the next write lands and then fails with it, as a write whose commit outcome is unknown does. */
    RuntimeException afterNextWrite;
    SrsLogBounds reportedBounds;

    @Override
    public void store(String ring, long seq, SrsLogRecord record) {
        storeCalls++;
        rings.computeIfAbsent(ring, name -> new ConcurrentSkipListMap<>()).put(seq, record);
        largest.merge(ring, seq, Math::max);
        failAfterWrite();
    }

    @Override
    public void storeAll(String ring, long firstSeq, List<SrsLogRecord> records) {
        storeAllCalls++;
        long seq = firstSeq;
        for (SrsLogRecord record : records) {
            rings.computeIfAbsent(ring, name -> new ConcurrentSkipListMap<>()).put(seq++, record);
        }
        if (!records.isEmpty()) {
            largest.merge(ring, seq - 1L, Math::max);
        }
        failAfterWrite();
    }

    private void failAfterWrite() {
        RuntimeException failure = afterNextWrite;
        afterNextWrite = null;
        if (failure != null) throw failure;
    }

    @Override
    public Optional<SrsLogRecord> load(String ring, long seq) {
        loadCalls++;
        refuseIfAsked();
        if (unreadable != null && unreadable == seq) throw unreadableRecord();
        NavigableMap<Long, SrsLogRecord> entries = rings.get(ring);
        return entries == null ? Optional.empty() : Optional.ofNullable(entries.get(seq));
    }

    @Override
    public long largestSequence(String ring) {
        return largest.getOrDefault(ring, -1L);
    }

    @Override
    public SrsLogBounds bounds(String ring) {
        if (reportedBounds != null) return reportedBounds;
        return new SrsLogBounds(largestSequence(ring), trimmed.getOrDefault(ring, -1L));
    }

    @Override
    public long trimmedThrough(String ring) {
        trimmedThroughCalls++;
        return bounds(ring).trimmedThrough();
    }

    @Override
    public SrsLogBatch readBatch(String ring, long firstSeq, int maxSize) {
        readBatchCalls++;
        batchStarts.add(firstSeq);
        Long cut = trimOnNextBatch;
        trimOnNextBatch = null;
        if (cut != null) trim(ring, cut);
        refuseIfAsked();
        if (unreadable != null && unreadable >= firstSeq && unreadable < firstSeq + maxSize) {
            throw unreadableRecord();
        }
        NavigableMap<Long, SrsLogRecord> records = rings.get(ring);
        SrsLogBatch batch = new SrsLogBatch(bounds(ring), records == null ? Map.of()
                : records.subMap(firstSeq, true, firstSeq + maxSize, false));
        Runnable landing = whileNextBatchReads;
        whileNextBatchReads = null;
        if (landing != null) landing.run();
        return batch;
    }

    private TapstateException unreadableRecord() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-log", "field", "event"), null);
    }

    @Override
    public void checkActive(String ring) {
        if (inactive != null) throw inactive;
    }

    private void refuseIfAsked() {
        if (refusal != null) throw refusal;
    }

    @Override
    public void trim(String ring, long throughSeq) {
        trimmed.merge(ring, Math.min(throughSeq, largestSequence(ring)), Math::max);
        NavigableMap<Long, SrsLogRecord> entries = rings.get(ring);
        if (entries != null) {
            entries.headMap(throughSeq, true).clear();
        }
    }
}
