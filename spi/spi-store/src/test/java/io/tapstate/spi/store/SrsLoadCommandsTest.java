package io.tapstate.spi.store;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Benchmark only: what one read back's commands add to the JVM's totals. */
class SrsLoadCommandsTest {

    @BeforeEach
    void startFromEmptyTotals() {
        SrsLoadCommands.TOTALS = new SrsLoadCommands.Totals();
    }

    @Test
    void countsTheCommandsOfAnOpenReadBackByNameAndItsTransactions() {
        SrsLoadCommands.started("find", "outside");
        try (SrsLoadCommands.Scope ignored = SrsLoadCommands.open()) {
            assertThat(SrsLoadCommands.observing()).isTrue();
            SrsLoadCommands.started("find", "s1/1");
            SrsLoadCommands.failed("find");
            SrsLoadCommands.started("find", "s1/2");
            SrsLoadCommands.started("commitTransaction", "s1/2");
            SrsLoadCommands.started("endSessions", null);
        }
        SrsLoadCommands.started("find", "between");
        try (SrsLoadCommands.Scope ignored = SrsLoadCommands.open()) {
            SrsLoadCommands.started("find", "s2/1");
        }
        SrsLoadCommands.started("find", "after");

        assertThat(SrsLoadCommands.observing()).isFalse();
        String line = SrsLoadCommands.TOTALS.line();
        assertThat(line).isNotNull().endsWith(" loads=2 transactions=3 retriedLoads=1"
                + " started.commitTransaction=1 started.endSessions=1 started.find=3 failed.find=1");
        assertThat(SrsLoadCommands.TOTALS.line()).isNull();
    }

    @Test
    void countsEachKindOfAReadBackOnItsOwn() {
        try (SrsLoadCommands.Scope ignored = SrsLoadCommands.open()) {
            try (SrsLoadCommands.Kind kind = SrsLoadCommands.kind("readAhead")) {
                SrsLoadCommands.started("find", "s3/1");
                SrsLoadCommands.failed("find");
            }
            try (SrsLoadCommands.Kind kind = SrsLoadCommands.kind("exact")) {
                SrsLoadCommands.started("find", "s3/2");
                SrsLoadCommands.started("commitTransaction", "s3/2");
            }
            SrsLoadCommands.started("endSessions", null);
        }

        String[] lines = SrsLoadCommands.TOTALS.line().split(System.lineSeparator());
        assertThat(lines).hasSize(3);
        assertThat(lines[1]).startsWith("SRS_LOAD_COMMANDS_KIND ")
                .endsWith(" kind=exact loads=1 transactions=1 started.commitTransaction=1 started.find=1");
        assertThat(lines[2]).startsWith("SRS_LOAD_COMMANDS_KIND ")
                .endsWith(" kind=readAhead loads=1 transactions=1 started.find=1 failed.find=1");
    }
}
