package io.tapstate.control.core;

import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.StartLoad;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;


class CdcStartCheckTest {
    @ParameterizedTest
    @CsvSource({"snapshot,false", "append,false", "upsert,true", "default,true",
            "reference,true", "filter,true", "view,true", "empty,false"})
    void selectsOnlyPipelinesWhoseOutcomeCanDependOnTheOldImage(String scenario, boolean applicable) {
        String sink = "serve: {from: orders, sync: [{source: warehouse%s}]}";
        String output = switch (scenario) {
            case "snapshot" -> "settings: {read_mode: snapshot_only}\n" + sink.formatted("");
            case "append" -> sink.formatted(", write_mode: append");
            case "upsert" -> sink.formatted(", write_mode: upsert");
            case "default" -> sink.formatted("");
            case "reference" -> "settings: {read_mode: cdc_only}\nserve: {use: saved_output, from: orders}";
            case "filter" -> "transforms: [{id: mapped, from: orders, type: filter, expr: \"after.id == 'x'\"}]\n"
                    + sink.formatted(", write_mode: append");
            case "view" -> "view: {id: selected, from: orders, primary_key: id}";
            case "empty" -> "";
            default -> throw new AssertionError(scenario);
        };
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
