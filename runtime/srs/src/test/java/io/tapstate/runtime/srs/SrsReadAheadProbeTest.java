package io.tapstate.runtime.srs;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Benchmark only: which bucket bound a printed append quantile names. */
class SrsReadAheadProbeTest {

    @Test
    void namesTheUpperBoundOfTheBucketHoldingTheQuantile() {
        List<Double> bounds = List.of(0.001, 0.01, 0.1);
        long[] buckets = {50, 45, 4, 1};

        assertThat(SrsReadAheadProbe.upper(buckets, bounds, 0.50)).isEqualTo("0.001");
        assertThat(SrsReadAheadProbe.upper(buckets, bounds, 0.95)).isEqualTo("0.01");
        assertThat(SrsReadAheadProbe.upper(buckets, bounds, 0.99)).isEqualTo("0.1");
        assertThat(SrsReadAheadProbe.upper(new long[] {0, 0, 0, 2}, bounds, 0.50)).isEqualTo("inf");
        assertThat(SrsReadAheadProbe.upper(new long[4], bounds, 0.50)).isEqualTo("none");
    }
}
