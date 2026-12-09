package io.tapstate.app;

import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.metrics.MetricsExport;
import io.tapstate.spi.store.StorageConnectionProbe.Ping;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CacheRttMonitorTest {
    @Test void startsOnAdmissionAndRejectsTheOriginalPublisherAfterATakeover() {
        var t = Instant.parse("2026-01-01T00:00:00Z");
        var now = new AtomicReference<>(t);
        var selection = new AtomicReference<WorkloadClaimFence>();
        var n1 = node("n1");
        var n2 = node("n2");
        var input = new ArrayList<AlertInput.CacheLatency>();
        var proof = new ArrayList<Runnable>();
        var evaluatorReady = new AtomicBoolean();
        var attempts = new AtomicInteger();
        var closes = new AtomicInteger();
        Clock clock = new Clock() {
            public ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(ZoneId zone) { return this; }
            public Instant instant() { return now.get(); }
        };
        try (var monitor = new CacheRttMonitor(clock, selection::get, () -> {
            int round = attempts.incrementAndGet();
            if (round == 2) selection.set(n2);
            return round == 3 ? new Ping(2, 5, 3, null) : new Ping(5, 5, 3, 12_000_000L);
        }, closes::incrementAndGet, "binding", MetricsExport.none(), (sample, guard) -> {
            if (!evaluatorReady.get()) return false;
            input.add(sample);
            proof.add(guard);
            return true;
        })) {
            monitor.runOnce();
            assertThat(attempts).hasValue(0);
            selection.set(n1);
            monitor.runOnce();
            assertThat(input).isEmpty();
            evaluatorReady.set(true);
            monitor.runOnce();
            assertThat(attempts).hasValue(1);
            assertThat(monitor.diagnostics()).containsEntry("status", "COMPLETE");
            now.set(t.plusSeconds(300));
            monitor.runOnce();
            assertThat(input).hasSize(1);
            assertThatThrownBy(proof.getFirst()::run).isInstanceOf(TapstateException.class);
            monitor.runOnce();
            assertThat(input).hasSize(2);
            assertThat(input.getLast()).extracting(AlertInput.CacheLatency::nodeId, AlertInput.CacheLatency::newPublisher)
                    .containsExactly("n2", true);
            assertThat(monitor.diagnostics()).containsEntry("status", "PARTIAL").containsEntry("samples", 2);
            now.set(t.plusSeconds(1201));
            assertThat(monitor.diagnostics()).containsEntry("status", "STALE");
            selection.set(null);
            monitor.runOnce();
            assertThat(monitor.diagnostics()).containsEntry("status", "UNAVAILABLE");
            assertThat(closes).hasValue(2);
        }
    }

    @Test void replacingARefusedReadingCarriesThePublisherResetUntilAdmission() {
        var now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
        var clock = org.mockito.Mockito.mock(Clock.class);
        org.mockito.Mockito.when(clock.instant()).thenAnswer(call -> now.get());
        var selected = node("n1");
        var accepted = new AtomicBoolean();
        var offered = new ArrayList<Boolean>();
        try (var monitor = new CacheRttMonitor(clock, () -> selected, () -> new Ping(5, 5, 3, 12_000_000L),
                () -> {}, "binding", MetricsExport.none(), (sample, guard) -> {
                    offered.add(sample.newPublisher());
                    return accepted.get();
                })) {
            monitor.runOnce();
            now.updateAndGet(at -> at.plusSeconds(300));
            accepted.set(true);
            monitor.runOnce();
            now.updateAndGet(at -> at.plusSeconds(300));
            monitor.runOnce();
            assertThat(offered).containsExactly(true, true, false);
        }
    }

    private static WorkloadClaimFence node(String node) {
        return new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, node),
                new WorkloadOwner(node, node + "-boot"), 1, 0, 1);
    }
}
