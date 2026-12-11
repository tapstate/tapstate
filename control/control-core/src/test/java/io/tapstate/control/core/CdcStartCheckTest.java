package io.tapstate.control.core;

import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.StartLoad;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;


class CdcStartCheckTest {
    private static Stream<Arguments> outputs() {
        String sink = "serve: {from: orders, sync: [{source: warehouse%s}]}";
        return Stream.of(
                Arguments.of("settings: {read_mode: snapshot_only}\n" + sink.formatted(""), false),
                Arguments.of(sink.formatted(", write_mode: append"), false),
                Arguments.of(sink.formatted(", write_mode: upsert"), true),
                Arguments.of(sink.formatted(""), true),
                Arguments.of("settings: {read_mode: cdc_only}\nserve: {use: saved_output, from: orders}", true),
                Arguments.of("transforms: [{id: mapped, from: orders, type: filter, expr: \"after.id == 'x'\"}]\n"
                        + sink.formatted(", write_mode: append"), true),
                Arguments.of("view: {id: selected, from: orders, primary_key: id}", true),
                Arguments.of("", false));
    }

    @ParameterizedTest
    @MethodSource("outputs")
    void selectsOnlyPipelinesWhoseOutcomeCanDependOnTheOldImage(String output, boolean applicable) {
        var definition = (PipelineResource) new DslParser().parse(
                "version: tapstate/v1\nkind: pipeline\nid: candidate\nsource: [input]\n" + output + "\n");
        assertThat(new CdcStartCheck().mayApply(definition)).isEqualTo(applicable);
    }

    @Test
    void delegatesToThePlanCapturedForThisStartAttempt() {
        var bench = new StartChecksBench();
        try (var executor = bench.executor) {
            bench.artifacts.put(StartChecksBench.pipeline(null));
            var observed = new AtomicReference<StartCheckContext>();
            var plan = new StartPlan(StartLoad.CDC_ONLY, List.of(), Optional::empty, id -> Optional.empty(), actual -> {
                observed.set(actual);
                return List.of();
            }, false);
            var clock = StartChecksBench.CLOCK;
            var context = new StartCheckContext("pl", StartIntent.START, bench.stored("pl"), bench.hash("pl"),
                    plan, null, (connection, table) -> TargetProbe.TargetRows.EMPTY, executor, clock,
                    clock.instant().plusSeconds(2), Duration.ofSeconds(1), coded -> coded.code().code());
            assertThat(new CdcStartCheck().evaluate(context)).isEmpty();
            assertThat(observed.get()).isSameAs(context);
        }
    }
}
