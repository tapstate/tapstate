package io.tapstate.app;

import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.SinkAck;
import io.tapstate.runtime.engine.SinkAckFactory;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class ValidationInitialLoadStateTest {
    private static final ValidationInitialLoadState.Attempt ATTEMPT = new ValidationInitialLoadState.Attempt(31, 42);
    @Test void selectedOutputWaitsForAllOfItsActualWritersIncludingTheZeroRowWriter() {
        var state = state(1); state.source(ATTEMPT, "orders", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.SNAPSHOT, 7));
        state.writerStarted(ATTEMPT, "serve.orders#0"); state.writerStarted(ATTEMPT, "serve.orders#1");
        state.bound(ATTEMPT, "orders", "serve.orders#0", SourceOrder.snapshotRow(7));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.WAITING);
        state.bound(ATTEMPT, "orders", "serve.orders#1", SourceOrder.snapshotRow(7));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.READY);
        assertThat(state.status(Set.of("serve.unrelated")).state()).isEqualTo(ValidationInitialLoadState.State.WAITING);
    }

    @Test void unrelatedSourceFailureDoesNotRejectTheSelectedOutput() {
        var state = state(1); state.source(ATTEMPT, "elsewhere", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.UNKNOWN, 0));
        state.source(ATTEMPT, "orders", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.NO_INITIAL_LOAD, 0));
        state.writerStarted(ATTEMPT, "serve.orders#0"); state.writerStarted(ATTEMPT, "serve.orders#1");
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.READY);
        assertThat(state.status(Set.of("serve.unrelated")).state()).isEqualTo(ValidationInitialLoadState.State.UNAVAILABLE);
    }

    @Test void noInitialLoadNeedsActualProducerAndWriterInitializationRatherThanAnEmptyResult() {
        var state = state(2); state.writerStarted(ATTEMPT, "serve.orders#0"); state.writerStarted(ATTEMPT, "serve.orders#1");
        state.source(ATTEMPT, "orders", producer(7), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.NO_INITIAL_LOAD, 0));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.WAITING);
        state.source(ATTEMPT, "orders", producer(8), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.NO_INITIAL_LOAD, 0));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.READY);
        state.source(ATTEMPT, "orders", producer(8), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.SNAPSHOT, 9));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.UNAVAILABLE);
    }

    @Test void aCdcWatermarkOrAnotherEpochCannotProveSnapshotLanding() {
        var state = state(1); state.source(ATTEMPT, "orders", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.SNAPSHOT, 7));
        state.writerStarted(ATTEMPT, "serve.orders#0"); state.writerStarted(ATTEMPT, "serve.orders#1");
        state.bound(ATTEMPT, "orders", "serve.orders#0", new SourceOrder(7, 100));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.WAITING);
        state.bound(ATTEMPT, "orders", "serve.orders#0", SourceOrder.snapshotRow(8)); state.bound(ATTEMPT, "orders", "serve.orders#1", SourceOrder.snapshotRow(7));
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.UNAVAILABLE);
    }
    @Test void aPreviousJetAttemptCannotContributeProducerWriterOrCommitFacts() {
        var state = state(1); var stale = new ValidationInitialLoadState.Attempt(31, 41);
        assertThat(state.source(stale, "orders", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.NO_INITIAL_LOAD, 0))).isFalse();
        assertThat(state.writerStarted(stale, "serve.orders#0")).isFalse();
        assertThat(state.bound(stale, "orders", "serve.orders#0", SourceOrder.snapshotRow(7))).isFalse();
        assertThat(state.status(Set.of("serve.orders")).state()).isEqualTo(ValidationInitialLoadState.State.WAITING);
    }

    @Test void overlappingTablesCloseOneWindowFromTheLatestTotalOfEachWriter() {
        var writers = Map.of("alpha", List.of("sink#0", "sink#1"), "beta", List.of("sink#0", "sink#1"));
        var state = new ValidationInitialLoadState(new SinkAckFactory.ExecutionWriters(31, 42,
                new SinkAckFactory.RunWriters(writers, Map.of("sink", writers))),
                Map.of("alpha", 1, "beta", 1), 65536, () -> {});
        state.source(ATTEMPT, "alpha", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.SNAPSHOT, 7));
        state.source(ATTEMPT, "beta", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.SNAPSHOT, 8));
        state.writerStarted(ATTEMPT, "sink#0", 10);
        assertThat(state.outputWindow()).isNull();
        assertThat(state.writerStarted(new ValidationInitialLoadState.Attempt(31, 41), "sink#1", 11)).isFalse();
        assertThat(state.outputWindow()).isNull();
        state.writerStarted(ATTEMPT, "sink#1", 12);
        assertThat(state.outputWindow()).isEqualTo(new ValidationInitialLoadState.OutputWindow(10, 12, null));

        state.bound(ATTEMPT, "alpha", "sink#0", SourceOrder.snapshotRow(7), new SinkAck.Output(20, 1, 10, 0, 0));
        state.bound(ATTEMPT, "beta", "sink#1", SourceOrder.snapshotRow(8), new SinkAck.Output(28, 0, 0, 0, 0));
        state.bound(ATTEMPT, "beta", "sink#0", SourceOrder.snapshotRow(8), new SinkAck.Output(30, 3, 33, 1, 15));
        assertThat(state.outputWindow().confirmed()).isNull();
        state.bound(ATTEMPT, "alpha", "sink#1", SourceOrder.snapshotRow(7), new SinkAck.Output(25, 0, 0, 0, 0));
        var completed = state.outputWindow();
        assertThat(completed.confirmed()).isEqualTo(new SinkAck.Output(30, 3, 33, 1, 15));
        state.bound(ATTEMPT, "beta", "sink#0", SourceOrder.snapshotRow(8), new SinkAck.Output(40, 4, 50, 2, 25));
        assertThat(state.outputWindow()).isEqualTo(completed);
    }

    @Test void confirmedCoverageCannotReplaceAnUnverifiedWriterStart() {
        var state = state(1);
        state.source(ATTEMPT, "orders", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.SNAPSHOT, 7));
        state.source(ATTEMPT, "elsewhere", producer(0), new ValidationInitialLoadState.Source(ValidationInitialLoadState.Mode.NO_INITIAL_LOAD, 0));
        state.writerStarted(ATTEMPT, "serve.orders#0", 10);
        state.writerStarted(ATTEMPT, "serve.orders#1");
        state.writerStarted(ATTEMPT, "serve.unrelated#0", 11);
        state.bound(ATTEMPT, "orders", "serve.orders#0", SourceOrder.snapshotRow(7), new SinkAck.Output(20, 1, 10, 0, 0));
        state.bound(ATTEMPT, "orders", "serve.orders#1", SourceOrder.snapshotRow(7), new SinkAck.Output(21, 1, 10, 0, 0));
        assertThat(state.status(Set.of("serve.orders", "serve.unrelated")).state()).isEqualTo(ValidationInitialLoadState.State.READY);
        assertThat(state.outputWindow()).isNull();
    }

    private static ValidationInitialLoadState state(int count) {
        var writers = new SinkAckFactory.RunWriters(Map.of("orders", List.of("serve.orders#0", "serve.orders#1"), "elsewhere", List.of("serve.unrelated#0")),
                Map.of("serve.orders", Map.of("orders", List.of("serve.orders#0", "serve.orders#1")), "serve.unrelated", Map.of("elsewhere", List.of("serve.unrelated#0"))));
        return new ValidationInitialLoadState(new SinkAckFactory.ExecutionWriters(31, 42, writers), Map.of("orders", count, "elsewhere", 1), 65536, () -> {});
    }
    private static ValidationInitialLoadState.Producer producer(int index) { return new ValidationInitialLoadState.Producer("node", "boot", new UUID(1, 1), index); }
}
