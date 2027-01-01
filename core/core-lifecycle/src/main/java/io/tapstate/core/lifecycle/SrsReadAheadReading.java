package io.tapstate.core.lifecycle;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * What reading ahead did for the store behind one change ring. A reload is a read the kept batch could not
 * answer, so the store's reloads are these reads' misses; {@code served} over {@code records} is the fraction
 * of what was read ahead that was used.
 *
 * <p>It crosses a job's statistics as the named counts {@link #measurements()} gives, and is read back from them
 * by {@link #of(Map)}, so the two ends of that contract sit here.
 *
 * @param hits reads answered from a kept batch, with no store round trip
 * @param records records kept in a batch besides the one its read asked for
 * @param served those a later read asked for, each counted once
 * @param unusedBytes row payload read ahead and never served: left out of a batch by its byte limit, or in a batch
 *     dropped, replaced or not kept before a read asked for it
 * @param invalidations kept batches dropped, by cause; every cause is present
 * @param duration seconds per batch read, over the registered bounds
 * @param heldBytes the row payload the ring's batch holds now, by {@code PayloadBytes}; not the heap it takes
 */
public record SrsReadAheadReading(long hits, long records, long served, long unusedBytes,
        Map<SrsReadAheadInvalidation, Long> invalidations, HistogramValue duration, long heldBytes) {

    static final String HITS = "srsReadAheadHits";
    static final String RECORDS = "srsReadAheadRecords";
    static final String SERVED = "srsReadAheadServed";
    static final String UNUSED_BYTES = "srsReadAheadUnusedBytes";
    /** Each cause's count is this name and then the cause's name. */
    static final String INVALIDATIONS = "srsReadAheadInvalidations";
    /** The batch reads' nanoseconds; each bucket is this name and then its index. */
    static final String NANOS = "srsReadAheadNanos";
    static final String HELD_BYTES = "srsReadAheadHeldBytes";

    public SrsReadAheadReading {
        Objects.requireNonNull(duration, "duration");
        invalidations = Map.copyOf(new EnumMap<>(Objects.requireNonNull(invalidations, "invalidations")));
        if (invalidations.size() != SrsReadAheadInvalidation.values().length) {
            throw new IllegalArgumentException("every read-ahead invalidation cause needs a count");
        }
    }

    /** These counts by the names they cross a job's statistics under. */
    public Map<String, Long> measurements() {
        Map<String, Long> named = new LinkedHashMap<>();
        named.put(HITS, hits);
        named.put(RECORDS, records);
        named.put(SERVED, served);
        named.put(UNUSED_BYTES, unusedBytes);
        invalidations.forEach((cause, count) -> named.put(INVALIDATIONS + cause.name(), count));
        named.put(NANOS, Math.round(duration.sum() * 1_000_000_000.0));
        for (int i = 0; i < duration.bucketCounts().size(); i++) {
            named.put(NANOS + i, duration.bucketCounts().get(i));
        }
        named.put(HELD_BYTES, heldBytes);
        return named;
    }

    /** The reading {@code values} names, or null when a count of it is missing. */
    public static SrsReadAheadReading of(Map<String, Long> values) {
        HistogramBounds bounds = HistogramBounds.SRS_READ_AHEAD_DURATION;
        List<Long> buckets = new ArrayList<>(bounds.buckets());
        for (int i = 0; i < bounds.buckets(); i++) {
            buckets.add(values.get(NANOS + i));
        }
        Map<SrsReadAheadInvalidation, Long> invalidations = new EnumMap<>(SrsReadAheadInvalidation.class);
        for (SrsReadAheadInvalidation cause : SrsReadAheadInvalidation.values()) {
            invalidations.put(cause, values.get(INVALIDATIONS + cause.name()));
        }
        List<Long> counts = new ArrayList<>(buckets);
        counts.addAll(invalidations.values());
        counts.addAll(List.of(HITS, RECORDS, SERVED, UNUSED_BYTES, NANOS, HELD_BYTES).stream()
                .map(values::get).toList());
        if (counts.contains(null)) {
            return null;
        }
        return new SrsReadAheadReading(values.get(HITS), values.get(RECORDS), values.get(SERVED),
                values.get(UNUSED_BYTES), invalidations,
                bounds.value(buckets.stream().mapToLong(Long::longValue).sum(), values.get(NANOS) / 1_000_000_000.0,
                        buckets),
                values.get(HELD_BYTES));
    }
}
