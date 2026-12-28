package io.tapstate.e2e;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.testsupport.DockerGate;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A change made while the server was down crosses within seconds of the restart, even when the restarted
 * member is not yet admitted to work the first time its saved Source asks for the capture.
 *
 * <p>After a restart the saved shared Source asks for its capture permit about a second after the member
 * starts. The permit also needs the data plane to admit the member, and the cluster library recomputes that
 * answer on its heartbeat timer, so the first ask can be refused although nothing is wrong. The full pass
 * over saved Sources runs every 10 s; between full passes a refused Source is asked again about 1, 3 and 7 s
 * after the first refusal.
 *
 * <p>What the assertions have to discriminate:
 * <ul>
 *   <li><b>A refusal is proven, not assumed.</b> The data plane's answer is held at no for the first
 *       {@link #HELD} after the restarted member is built, and the heartbeat is 1 s, so the window does not
 *       depend on when the library's timer happens to fire. The case also counts the saved Source's permit
 *       asks that the hold refused and requires at least one: if the context took longer to start than the
 *       hold, nothing would be refused and a green would say nothing about the retry.</li>
 *   <li><b>The change is waiting at the source before the server starts</b>, as a backlog is. The target
 *       can only receive it once the shared capture runs, so the time it takes to arrive measures the
 *       capture start and not a pipeline that was already reading.</li>
 *   <li><b>The bound sits between the two schedules.</b> Estimated, not measured: with the retry the
 *       capture starts at the first retry after the hold, about 4 s after the member is built; with the full
 *       pass alone, at the next full pass, about 11 s after it. {@link #WITHIN} is 8 s, counted from the
 *       restarted server listening, which is later than the start of the hold.</li>
 * </ul>
 */
class ASharedCaptureStartsSoonAfterItsMemberIsAdmittedIT {

    private static final Duration HELD = Duration.ofSeconds(3);
    private static final Duration WITHIN = Duration.ofSeconds(8);
    private static final String HEARTBEAT = "--tapstate.hz.heartbeat-interval=1s";

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void aChangeMadeWhileTheServerWasDownCrossesSoonAfterTheRestart() throws Exception {
        Path directory = Files.createTempDirectory("shared-capture-after-admission");
        try (PreparedNativeStore storage = PreparedNativeStore.create().retainingConnectorDirectory()) {
            RunningPipeline running;
            long carried;
            try (ServerHandle first = InProcessServer.startPrepared(storage, List.of(HEARTBEAT))) {
                running = RunningPipeline.started(first, directory, storage);
                carried = awaitAtLeast(running, RunningPipeline.SEEDED_ROWS, "every seeded row to reach the target");
            }

            running.insertAtSource(1);
            HeldDataPlane.arm(HELD);
            try (ServerHandle second = InProcessServer.startPrepared(storage,
                    List.of(HEARTBEAT, "--spring.main.sources=" + HeldDataPlane.class.getName()))) {
                long started = System.nanoTime();
                assertThat(HeldDataPlane.held()).as("the restarted member's data plane answer was held").isTrue();

                awaitAtLeast(running, carried + 1, "the change made while the server was down");

                assertThat(Duration.ofNanos(System.nanoTime() - started))
                        .as("time from the restarted server listening to the change reaching the target")
                        .isLessThan(WITHIN);
                assertThat(HeldDataPlane.refusedCaptureAsks())
                        .as("permit asks of the saved Source that the hold refused").isPositive();
            }
        }
    }

    private static long awaitAtLeast(RunningPipeline running, long rows, String what) {
        long[] reading = {0};
        Await.until(what, () -> (reading[0] = running.rowsAtTarget()) >= rows, () -> reading[0] + " rows");
        return reading[0];
    }

    /** Holds the data plane's admission answer at no for a while after the member starts, once per arming. */
    @Configuration(proxyBeanMethods = false)
    static class HeldDataPlane {
        private static final AtomicReference<Duration> ARMED = new AtomicReference<>();
        private static final AtomicBoolean HELD_ONCE = new AtomicBoolean();
        private static final AtomicInteger REFUSED_CAPTURE_ASKS = new AtomicInteger();

        static void arm(Duration hold) {
            HELD_ONCE.set(false);
            REFUSED_CAPTURE_ASKS.set(0);
            ARMED.set(hold);
        }

        static int refusedCaptureAsks() {
            return REFUSED_CAPTURE_ASKS.get();
        }

        static boolean held() {
            return HELD_ONCE.get();
        }

        @Bean
        static BeanPostProcessor holdTheDataPlaneAfterTheMemberStarts(BeanFactory factory) {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String name) {
                    if (bean instanceof HazelcastInstance) hold(factory);
                    return bean;
                }
            };
        }

        // The member's own answer is bound while the member bean is built, so it is wrapped after that.
        @SuppressWarnings("unchecked")
        private static void hold(BeanFactory factory) {
            Duration hold = ARMED.getAndSet(null);
            if (hold == null) return;
            try {
                Class<?> gate = Class.forName("io.tapstate.app.ClusterMembershipGate");
                Field field = gate.getDeclaredField("dataPlane");
                field.setAccessible(true);
                var answer = (AtomicReference<BooleanSupplier>) field.get(factory.getBean(gate));
                BooleanSupplier admits = answer.get();
                long until = System.nanoTime() + hold.toNanos();
                answer.set(() -> {
                    if (System.nanoTime() - until >= 0) return admits.getAsBoolean();
                    if (askedForTheSavedSourcesPermit()) REFUSED_CAPTURE_ASKS.incrementAndGet();
                    return false;
                });
                HELD_ONCE.set(true);
            } catch (ReflectiveOperationException unreachable) {
                throw new IllegalStateException("the membership gate no longer has the data plane answer", unreachable);
            }
        }

        // The permit acquisition itself, not the admission reads admitSourceLog makes around it.
        private static boolean askedForTheSavedSourcesPermit() {
            return StackWalker.getInstance().walk(frames -> {
                boolean[] seen = new boolean[2];
                frames.forEach(frame -> {
                    if (frame.getClassName().equals("io.tapstate.app.CaptureOwnership")
                            && frame.getMethodName().equals("acquire")) seen[0] = true;
                    if (frame.getClassName().equals("io.tapstate.app.ScopedPipelineCaptureCoordinator")
                            && frame.getMethodName().equals("admitSourceLog")) seen[1] = true;
                });
                return seen[0] && seen[1];
            });
        }
    }
}
