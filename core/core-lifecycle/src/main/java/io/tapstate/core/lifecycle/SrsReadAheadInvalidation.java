package io.tapstate.core.lifecycle;

import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/** Why a change ring's store dropped the batch it had read ahead. */
public enum SrsReadAheadInvalidation {
    /** A write through the store overlapped the kept batch. */
    WRITE,
    /** The batch read to replace it failed on an unreadable record, so the requested record was read on its own. */
    UNREADABLE;

    /** The spelling this cause has as an attribute value: the lower-case name. */
    public String attributeValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** Every value the {@code cause} attribute may carry. */
    public static Set<String> attributeValues() {
        return Arrays.stream(values()).map(SrsReadAheadInvalidation::attributeValue)
                .collect(Collectors.toUnmodifiableSet());
    }
}
