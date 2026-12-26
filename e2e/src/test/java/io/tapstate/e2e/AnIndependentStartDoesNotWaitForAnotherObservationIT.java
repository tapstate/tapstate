package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.runtime.scheduler.CaptureMeasurements;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.testsupport.RequiresDocker;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Holding one real observation read has no declarative word; HTTP and the real PDK path stay intact. */
@RequiresDocker
class AnIndependentStartDoesNotWaitForAnotherObservationIT {
    @TempDir Path directory;

    @Test void aSecondPipelineStartsAndDeliversBeforeTheFirstPositionReaderIsReleased() throws Exception {
        var input = EndpointAddress.uri(Files.createDirectory(directory.resolve("input")).toString());
        var first = EndpointAddress.uri(Files.createDirectory(directory.resolve("first")).toString());
        var second = EndpointAddress.uri(Files.createDirectory(directory.resolve("second")).toString());
        var endpoints = new FileEndpoints();
        List<Map<String,Object>> rows = List.of(Map.of("id",1L,"seq",7L),Map.of("id",2L,"seq",11L));
        endpoints.seed(input,"orders",rows);
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            boolean serial = Boolean.getBoolean("tapstate.e2e.mutate.serial-convergence");
            try (var mutation = serial ? server.serializeConvergenceAndObservations() : null;
                    var barrier = new PositionReadBarrier(server.observationPublisher(), "slow_observation")) {
                verifyIndependentStart(server, control, endpoints, input, first, second, rows, serial, barrier);
            }
        }
    }

    private static void verifyIndependentStart(InProcessServer server, ControlPlane control, FileEndpoints endpoints,
            EndpointAddress input, EndpointAddress first, EndpointAddress second, List<Map<String, Object>> rows,
            boolean serial, PositionReadBarrier barrier) throws Exception {
        control.apply(Map.of(
                "input.tap.yml", source("input", input) + "mode: cdc\ntables: [orders]\n",
                "first.tap.yml", source("first_target", first),
                "second.tap.yml", source("second_target", second),
                "first-pipeline.tap.yml", pipeline("slow_observation", "first_target"),
                "second-pipeline.tap.yml", pipeline("independent_start", "second_target")));
        control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, input.settings());
        control.lifecycle("slow_observation", LifecycleVerb.START);
        Await.until("the first real Pipeline to run and deliver", Duration.ofSeconds(90),
                () -> "RUNNING".equals(control.pipelineStatus("slow_observation").get("state"))
                        && endpoints.count(first, "orders") == 2,
                () -> String.valueOf(control.pipelineStatus("slow_observation")));

        barrier.armed.set(true);
        // A successful combined sample bypasses the capture-measurements reader. An in-flight
        // publication can restore the combined witness, so invalidate it until the reader is entered.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        boolean entered = false;
        for (long remaining; (remaining = deadline - System.nanoTime()) > 0 && !entered;) {
            server.forgetCombinedObservation("slow_observation");
            entered = barrier.entered.await(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(250)),
                    TimeUnit.NANOSECONDS);
        }
        assertThat(entered).as("the actual publisher must reach the held position supplier").isTrue();
        assertThat(barrier.worker).startsWith(serial ? "tapstate-pipeline-convergence-" : "tapstate-periodic-observation-");

        long started = System.nanoTime();
        control.lifecycle("independent_start", LifecycleVerb.START);
        try {
            awaitSecondDelivery(control, endpoints, second, "the independent engine and target while the original read is still held");
        } catch (AssertionError failure) {
            if (serial) {
                assertHeld(barrier);
                assertThat(endpoints.count(second, "orders")).isZero();
                barrier.release.countDown();
                awaitSecondDelivery(control, endpoints, second, "the independent engine and target after the reader is released");
                assertRows(endpoints, second, rows);
                System.out.println("SERIAL_CONVERGENCE_DELIVERED_AFTER_RELEASE " + barrier.worker);
            }
            throw failure;
        }
        assertHeld(barrier);
        assertRows(endpoints, second, rows);
        System.out.println("INDEPENDENT_E2E_START_AND_TARGET_MS "
                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
    }

    private static void assertHeld(PositionReadBarrier barrier) {
        assertThat(barrier.release.getCount()).isEqualTo(1);
        assertThat(barrier.blocked.get()).isTrue();
        assertThat(barrier.prematureExit.get()).isFalse();
    }

    private static void awaitSecondDelivery(ControlPlane control, FileEndpoints endpoints, EndpointAddress target,
            String description) {
        Await.until(description, Duration.ofSeconds(90),
                () -> "RUNNING".equals(control.pipelineStatus("independent_start").get("state"))
                        && endpoints.count(target, "orders") == 2,
                () -> String.valueOf(control.pipelineStatus("independent_start")));
    }

    private static void assertRows(FileEndpoints endpoints, EndpointAddress target, List<Map<String, Object>> rows) {
        assertThat(endpoints.fetch(target, "orders", Map.of("id", 1L))).contains(rows.getFirst());
        assertThat(endpoints.fetch(target, "orders", Map.of("id", 2L))).contains(rows.getLast());
    }

    private static String source(String id,EndpointAddress endpoint) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s" }
                """.formatted(id,E2eConnectorJar.CONNECTOR_ID,endpoint.text("uri"));
    }

    private static String pipeline(String id,String target) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: input
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: %s
                """.formatted(id,target);
    }

    private static final class PositionReadBarrier implements AutoCloseable {
        final AtomicBoolean armed = new AtomicBoolean();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean blocked = new AtomicBoolean();
        final AtomicBoolean prematureExit = new AtomicBoolean();
        private final Object publisher;
        private final Field field;
        private final BiFunction<String, Instant, CaptureMeasurements> original;
        private String worker;

        @SuppressWarnings("unchecked")
        PositionReadBarrier(Object publisher, String pipeline) throws ReflectiveOperationException {
            this.publisher = publisher;
            field = ObservationPublisher.class.getDeclaredField("captureMeasurements");
            field.setAccessible(true);
            original = (BiFunction<String, Instant, CaptureMeasurements>) field.get(publisher);
            BiFunction<String, Instant, CaptureMeasurements> held = (id, at) -> {
                if (id.equals(pipeline) && armed.compareAndSet(true, false)) {
                    worker = Thread.currentThread().getName();
                    blocked.set(true);
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException stopped) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(stopped);
                    } finally {
                        if (release.getCount() != 0) prematureExit.set(true);
                        blocked.set(false);
                    }
                }
                return original.apply(id, at);
            };
            field.set(publisher, held);
        }

        @Override public void close() throws IllegalAccessException {
            armed.set(false);
            release.countDown();
            field.set(publisher, original);
        }
    }
}
