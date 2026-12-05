package io.tapstate.app;

import io.tapstate.adapters.transform.JsOutputAnalysis;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class DraftModelScriptTest {
    @Test void twoTablesShareOneParsedScriptAndKeepSeparateOutputModels() {
        var store = new InMemoryStorePort();
        var names = List.of("orders", "contacts");
        store.artifacts().save(new SourceResource("input", null, "mysql", Map.of("host", "fixture"), SourceMode.CDC,
                names.stream().<TableRef>map(TableRef::literal).toList(), null, null));
        store.schemas().save(new DiscoveredSourceModel("input", "mysql", 1, new SourceModel(names.stream().map(name ->
                new SourceTable(name, List.of(new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField(name + "_only", "varchar", TapstateType.STRING)), List.of("id"), List.of())).toList())));
        String script = "function process(r){if(r.after){r.after.flag=true;} return r;}";
        var nodes = List.of(
                new PipelineDraft.Node("a", "source", "input", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("b", "source", "input", "contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("script", "js", null, null, Map.of("script", script), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of()));
        var graph = new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("a-js", "a", "script"),
                new PipelineDraft.Edge("b-js", "b", "script"), new PipelineDraft.Edge("js-target", "script", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("shared_js", 1, 1, PipelineDraft.Mode.DAG, "shared", null, graph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        try (var parsing = Mockito.mockStatic(JsOutputAnalysis.class, Mockito.CALLS_REAL_METHODS)) {
            var plans = new DraftModelPlanner(store).plan(draft, Set.of("target"));
            assertThat(plans).hasSize(2);
            for (var plan : plans) {
                var json = (Map<?, ?>) JsonReader.parse(plan.deriveJson().get());
                assertThat(((Map<?, ?>) json.get("fieldEvidence")).keySet())
                        .isEqualTo(Set.of("id", "flag", plan.output().stream() + "_only"));
                assertThat((List<?>) json.get("candidateKeys")).hasSize(1);
            }
            parsing.verify(() -> JsOutputAnalysis.prepare(script), Mockito.times(1));
        }
    }
}
