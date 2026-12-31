package io.tapstate.spi.store;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark only: the backend commands an SRS ring's read back sends, by command name. The ring store opens a scope
 * around each read back on the partition thread; a store adapter reports every command it sends and every command
 * that fails on that thread while a scope is open, with the transaction (session and transaction number) it belongs
 * to. Closed scopes add up for this JVM, including a read back that threw, which the product's load count leaves out,
 * and one cumulative SRS_LOAD_COMMANDS line goes to stdout every 5 s while the totals change, so the last line holds
 * the totals of the JVM's run.
 */
public final class SrsLoadCommands {

    private static final ThreadLocal<Scope> OPEN = new ThreadLocal<>();
    static final Totals TOTALS = new Totals();

    static {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "srs-load-commands");
            thread.setDaemon(true);
            return thread;
        });
        timer.scheduleAtFixedRate(SrsLoadCommands::print, 5, 5, TimeUnit.SECONDS);
    }

    private SrsLoadCommands() {
    }

    /** Opens a scope for one read back on this thread; close it when the read back returns or throws. */
    public static Scope open() {
        Scope scope = new Scope();
        OPEN.set(scope);
        return scope;
    }

    /** Whether a read back is open on this thread, so an adapter builds a report only when one is. */
    public static boolean observing() {
        return OPEN.get() != null;
    }

    /** Reports one command sent; {@code transaction} names its session and transaction number, null outside one. */
    public static void started(String command, String transaction) {
        Scope scope = OPEN.get();
        if (scope == null) return;
        scope.started.merge(command, 1L, Long::sum);
        if (transaction != null) scope.transactions.add(transaction);
    }

    /** Reports one command that failed. */
    public static void failed(String command) {
        Scope scope = OPEN.get();
        if (scope != null) scope.failed.merge(command, 1L, Long::sum);
    }

    private static void print() {
        String line = TOTALS.line();
        if (line != null) System.out.println(line);
    }

    /** One read back's commands. */
    public static final class Scope implements AutoCloseable {

        private final Map<String, Long> started = new TreeMap<>();
        private final Map<String, Long> failed = new TreeMap<>();
        private final Set<String> transactions = new HashSet<>();

        private Scope() {
        }

        @Override
        public void close() {
            OPEN.remove();
            TOTALS.add(this);
        }
    }

    /** The closed scopes of this JVM. */
    static final class Totals {

        private final Map<String, Long> started = new TreeMap<>();
        private final Map<String, Long> failed = new TreeMap<>();
        private long loads;
        private long transactions;
        private long retriedLoads;
        private long printedLoads;

        synchronized void add(Scope scope) {
            loads++;
            transactions += scope.transactions.size();
            if (scope.transactions.size() > 1) retriedLoads++;
            scope.started.forEach((command, count) -> started.merge(command, count, Long::sum));
            scope.failed.forEach((command, count) -> failed.merge(command, count, Long::sum));
        }

        /** The cumulative line, or null when no read back closed since the last one. */
        synchronized String line() {
            if (loads == printedLoads) return null;
            printedLoads = loads;
            StringBuilder line = new StringBuilder("SRS_LOAD_COMMANDS atMs=").append(System.currentTimeMillis())
                    .append(" loads=").append(loads).append(" transactions=").append(transactions)
                    .append(" retriedLoads=").append(retriedLoads);
            started.forEach((command, count) -> line.append(" started.").append(command).append('=').append(count));
            failed.forEach((command, count) -> line.append(" failed.").append(command).append('=').append(count));
            return line.toString();
        }
    }
}
