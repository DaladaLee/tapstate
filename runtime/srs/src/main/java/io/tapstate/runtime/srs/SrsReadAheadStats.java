package io.tapstate.runtime.srs;

import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.HistogramCounter;
import io.tapstate.core.lifecycle.SrsReadAheadInvalidation;
import io.tapstate.core.lifecycle.SrsReadAheadReading;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** What reading ahead did for the store behind one change ring; recorded on its partition thread with adders. */
final class SrsReadAheadStats {

    private final LongAdder hits = new LongAdder();
    private final LongAdder records = new LongAdder();
    private final LongAdder served = new LongAdder();
    private final LongAdder unusedBytes = new LongAdder();
    private final Map<SrsReadAheadInvalidation, LongAdder> invalidations =
            new EnumMap<>(SrsReadAheadInvalidation.class);
    private final HistogramCounter duration = new HistogramCounter(HistogramBounds.SRS_READ_AHEAD_DURATION);
    private volatile long heldBytes;

    SrsReadAheadStats() {
        for (SrsReadAheadInvalidation cause : SrsReadAheadInvalidation.values()) {
            invalidations.put(cause, new LongAdder());
        }
    }

    /** One read answered from the kept batch; {@code firstServed} on its record's first. */
    void hit(boolean firstServed) {
        hits.increment();
        if (firstServed) {
            served.increment();
        }
    }

    /** One batch read from the log in {@code nanos}. */
    void read(long nanos) {
        duration.observe(nanos / 1_000_000_000.0, nanos);
    }

    /** A batch kept with {@code kept} records besides the requested one, now holding {@code bytes}. */
    void kept(int kept, long bytes) {
        records.add(kept);
        heldBytes = bytes;
    }

    /** Row payload read ahead that will now never be served; {@code released} when the kept batch went too. */
    void unused(long bytes, boolean released) {
        unusedBytes.add(bytes);
        if (released) {
            heldBytes = 0L;
        }
    }

    void invalidated(SrsReadAheadInvalidation cause) {
        invalidations.get(cause).increment();
    }

    SrsReadAheadReading reading() {
        Map<SrsReadAheadInvalidation, Long> counted = new EnumMap<>(SrsReadAheadInvalidation.class);
        invalidations.forEach((cause, count) -> counted.put(cause, count.sum()));
        HistogramBounds bounds = HistogramBounds.SRS_READ_AHEAD_DURATION;
        List<Long> buckets = new ArrayList<>(bounds.buckets());
        for (long count : duration.read()) {
            buckets.add(count);
        }
        return new SrsReadAheadReading(hits.sum(), records.sum(), served.sum(), unusedBytes.sum(), counted,
                bounds.value(duration.count(), duration.sum() / 1_000_000_000.0, buckets), heldBytes);
    }
}
