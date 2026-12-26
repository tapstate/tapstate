package io.tapstate.control.restapi;

import org.junit.jupiter.api.Test;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import static org.assertj.core.api.Assertions.*;

class AssistantWizardJsonTest {
    @Test void postAssemblyObjectProjectionSurvivesTheActualWizardWireAndCompilerRoundTrip() {
        var customer = new LinkedHashMap<>(relation("customer", List.of()));
        customer.put("table", "customers");
        customer.put("conditions", List.of(Map.of("childKey", "id", "parentKey", "customer_id")));
        var items = new LinkedHashMap<>(relation("items", List.of()));
        items.put("type", "sub_array");
        items.put("conditions", List.of(Map.of("childKey", "order_id", "parentKey", "id")));
        var candidate = new LinkedHashMap<>(view(List.of(customer, items)));
        candidate.put("destinationSourceId", "dst");
        candidate.put("destinationTable", "order_view");
        candidate.put("transforms", List.of(Map.of("id", "customer-fields", "type", "map", "config", Map.of(
                "map", Map.of("passthroughUnlisted", true, "fields", List.of(Map.of("id", "customer-rule",
                        "outputField", "customer", "ruleType", "compute", "value",
                        "=has(after.customer) ? {'name': after.customer.name, 'phone': after.customer.phone} : dyn(null)")))))));
        AssistantWizardJson.validateViewShape(candidate);
        var wire = AssistantWizardJson.wire(candidate, Map.of());
        var returned = AssistantWizardJson.candidateView(wire);
        assertThat(AssistantWizardJson.wire(returned, wire)).isEqualTo(wire);
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        var draft = PipelineDraftJson.read(mapper, Map.of("pipelineId", "orders-projection", "mode", "wizard",
                "wizard", wire), "orders-projection", 1, "test");
        var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
        assertThat(compiled.transforms()).hasSize(2);
        assertThat(((io.tapstate.core.model.Step.Inline) compiled.transforms().getFirst()).body())
                .isInstanceOf(io.tapstate.core.model.TransformBody.Nest.class);
        var projection = (io.tapstate.core.model.TransformBody.MapProjection)
                ((io.tapstate.core.model.Step.Inline) compiled.transforms().getLast()).body();
        assertThat(projection.fields()).containsExactlyEntriesOf(Map.of("customer",
                io.tapstate.core.model.FieldRule.computed("has(after.customer) ? {'name': after.customer.name, 'phone': after.customer.phone} : dyn(null)")));
        var canonical = new io.tapstate.core.model.canonical.CanonicalWriter().write(compiled);
        assertThat(new io.tapstate.core.model.canonical.CanonicalWriter().write(
                new io.tapstate.core.dsl.DslParser().parse(canonical))).isEqualTo(canonical);
        assertThat(draft.wizard().related()).allSatisfy(relation -> assertThat(relation.preTransforms()).isEmpty());
    }

    @Test void anUnrelatedAssistantEditPreservesOrderedFallbacksInTheWireAndReturnedCandidate() {
        var alternatives = List.of(Map.of("hub_id", "hub_ref"),
                Map.of("legacy_id", "legacy_ref", "tenant", "tenant"));
        var original = AssistantWizardJson.wire(view(List.of(relation("location", List.of()),
                relation("other", List.of()))), Map.of());
        var originalRows = AssistantWizardJson.list(original.get("related"));
        AssistantWizardJson.object(AssistantWizardJson.object(originalRows.getFirst()).get("relation"))
                .put("orOn", alternatives);

        var proposal = AssistantWizardJson.view(original);
        proposal.put("destinationTable", "archived_orders");
        var candidate = AssistantWizardJson.wire(proposal, original);
        var candidateRows = AssistantWizardJson.list(candidate.get("related"));
        assertThat(AssistantWizardJson.object(AssistantWizardJson.object(candidateRows.getFirst()).get("relation")))
                .containsEntry("orOn", alternatives);
        assertThat(AssistantWizardJson.object(AssistantWizardJson.object(candidateRows.getLast()).get("relation")))
                .doesNotContainKey("orOn");

        var response = AssistantWizardJson.candidateView(candidate);
        assertThat(response).containsEntry("destinationTable", "archived_orders");
        var location = AssistantWizardJson.object(AssistantWizardJson.list(response.get("relations")).getFirst());
        var groups = AssistantWizardJson.list(location.get("fallbackGroups"));
        assertThat(groups).hasSize(2);
        assertThat(AssistantWizardJson.list(AssistantWizardJson.object(groups.getFirst()).get("rows")))
                .singleElement().satisfies(row -> assertThat(AssistantWizardJson.object(row))
                        .containsEntry("childKey", "hub_id").containsEntry("parentKey", "hub_ref"));
        assertThat(AssistantWizardJson.list(AssistantWizardJson.object(groups.getLast()).get("rows")))
                .hasSize(2);
        assertThat(AssistantWizardJson.candidateView(candidate)).isEqualTo(response);
        assertThat(AssistantWizardJson.wire(response, original)).isEqualTo(candidate);
    }

    @Test void viewRoundTripPreservesDomainFieldsAndNestedRelationKeys() {
        Map<String, Object> wizard = Map.of("root", Map.of("id", "root", "sourceId", "orders", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                "related", List.of(Map.of("id", "items", "parentId", "root", "sourceId", "orders", "table", "items", "preTransforms", List.of(),
                        "relation", Map.of("shape", "array", "path", "items", "key", List.of("id"), "arrayKey", List.of("id"), "on", List.of(Map.of("childField", "order_id", "parentField", "id"))))),
                "transforms", List.of(Map.of("id", "filter", "type", "filter", "fields", Map.of("expr", "id > 0"))),
                "output", Map.of("kind", "atlas", "config", Map.of("sourceId", "target", "table", "view", "inputTable", "orders", "writeMode", "upsert")));
        assertThat(AssistantWizardJson.wire(AssistantWizardJson.view(wizard), wizard)).isEqualTo(wizard);
    }
    @Test void relationAndArrayKeysRoundTripIndependently() {
        for (List<String> relationKey : List.of(List.of("relation_id"), List.<String>of())) {
            Map<String, Object> wizard = Map.of("root", Map.of("id", "root", "sourceId", "orders", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                    "related", List.of(Map.of("id", "items", "parentId", "root", "sourceId", "orders", "table", "items", "preTransforms", List.of(),
                            "relation", Map.of("shape", "array", "path", "items", "key", relationKey, "arrayKey", List.of("element_id"), "on", List.of(Map.of("childField", "order_id", "parentField", "id"))))),
                    "transforms", List.of(), "output", Map.of("kind", "atlas", "config", Map.of("sourceId", "target", "table", "view", "inputTable", "orders", "writeMode", "upsert")));
            assertThat(AssistantWizardJson.wire(AssistantWizardJson.view(wizard), wizard)).isEqualTo(wizard);
        }
    }

    @Test void defaultsUnknownRelationsToObjectsAndBuildsTheLegacyJoinCondition() {
        Map<String, Object> view = Map.of("root", Map.of("source", "src", "table", "orders",
                        "keys", List.of("id"), "transforms", List.of()),
                "relations", List.of(Map.ofEntries(Map.entry("id", "items"), Map.entry("type", "sub_doc"),
                        Map.entry("source", "src"), Map.entry("table", "items"), Map.entry("targetField", "items"),
                        Map.entry("primaryKey", List.of("order_id")), Map.entry("arrayKey", List.of()),
                        Map.entry("key", "order_id"), Map.entry("parentKey", "id"),
                        Map.entry("transforms", List.of()), Map.entry("children", List.of()))),
                "transforms", List.of(), "destinationSourceId", "target", "destinationTable", "view",
                "destinationWriteMode", "upsert");
        Map<String, Object> original = Map.of("output", Map.of("kind", "atlas", "config", Map.of()));

        Map<String, Object> relation = AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.wire(view, original).get("related")).getFirst());
        Map<String, Object> relationContract = AssistantWizardJson.object(relation.get("relation"));

        assertThat(relationContract).containsEntry("shape", "object")
                .containsEntry("on", List.of(Map.of("childField", "order_id", "parentField", "id")));
    }

    @Test void roundTripsJavascriptAndUnwindTransforms() {
        List<Map<String, Object>> transforms = List.of(
                Map.of("id", "script", "type", "js", "fields", Map.of("script", "return record;")),
                Map.of("id", "expand", "type", "unwind", "fields", Map.of("path", "items")));

        assertThat(AssistantWizardJson.writeTransforms(AssistantWizardJson.readTransforms(transforms)))
                .containsExactly(Map.of("id", "script", "type", "js", "fields", Map.of("script", "return record;")),
                        Map.of("id", "expand", "type", "unwind", "fields", Map.of("path", "items")));
    }
    @Test void roundTripsUnionInputReferencesForWizardCandidates() {
        List<Map<String, Object>> transforms = List.of(Map.of("id", "union-orders", "type", "union",
                "fields", Map.of("from", List.of("src.archive_orders"))));

        List<Map<String, Object>> candidate = AssistantWizardJson.readTransforms(transforms);
        assertThat(AssistantWizardJson.writeTransforms(candidate)).containsExactly(Map.of(
                "id", "union-orders", "type", "union", "fields", Map.of("from", List.of("src.archive_orders"))));
    }
    @Test void roundTripsAggregateTransformForWizardCandidates() {
        Map<String, Object> aggregate = Map.of(
                "key", List.of("id"),
                "where", "=after.status != 'cancelled'",
                "groupBy", Map.of("region", "$region"),
                "fields", Map.of("order_count", Map.of("count", true)));
        List<Map<String, Object>> transforms = List.of(Map.of(
                "id", "sales-by-region", "type", "aggregate", "fields", aggregate));

        List<Map<String, Object>> candidate = AssistantWizardJson.readTransforms(transforms);
        assertThat(AssistantWizardJson.writeTransforms(candidate)).containsExactly(Map.of(
                "id", "sales-by-region", "type", "aggregate", "fields", aggregate));
    }

    @Test void roundTripsAndPreservesDestinationOnFullLoadWithoutAutoClearing() {
        Map<String, Object> baseWizard = Map.of(
                "root", Map.of("id", "root", "sourceId", "orders", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                "related", List.of(),
                "transforms", List.of(),
                "output", Map.of("kind", "atlas", "config", Map.of(
                        "sourceId", "target", "table", "view", "inputTable", "orders",
                        "writeMode", "upsert", "onFullLoad", "fail")));

        Map<String, Object> readView = AssistantWizardJson.view(baseWizard);
        assertThat(readView).containsEntry("destinationOnFullLoad", "fail");
        assertThatCode(() -> AssistantWizardJson.validateViewShape(readView)).doesNotThrowAnyException();
        assertThat(AssistantWizardJson.wire(readView, baseWizard)).isEqualTo(baseWizard);

        Map<String, Object> omittedPolicyView = new LinkedHashMap<>(readView);
        omittedPolicyView.remove("destinationOnFullLoad");
        assertThat(AssistantWizardJson.wire(omittedPolicyView, baseWizard)).isEqualTo(baseWizard);

        Map<String, Object> explicitClearView = new LinkedHashMap<>(readView);
        explicitClearView.put("destinationOnFullLoad", "clear");
        Map<String, Object> clearedOutput = AssistantWizardJson.object(
                AssistantWizardJson.object(AssistantWizardJson.wire(explicitClearView, baseWizard).get("output")).get("config"));
        assertThat(clearedOutput).containsEntry("onFullLoad", "clear");

        Map<String, Object> invalidPolicyView = new LinkedHashMap<>(readView);
        invalidPolicyView.put("destinationOnFullLoad", "drop");
        assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(invalidPolicyView))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("destinationOnFullLoad");
    }

    @Test void roundTripsPreservesAndClearsDestinationMatchFieldsAndTableOverrides() {
        Map<String, Object> baseWizard = Map.of(
                "root", Map.of("id", "root", "sourceId", "orders", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                "related", List.of(),
                "transforms", List.of(),
                "output", Map.of("kind", "atlas", "config", Map.of(
                        "sourceId", "target", "table", "view", "inputTable", "orders",
                        "writeMode", "upsert",
                        "matchFields", List.of("tenant_id", "order_no"),
                        "matchFieldsByTable", Map.of("view", List.of("tenant_id", "order_no")))));

        Map<String, Object> readView = AssistantWizardJson.view(baseWizard);
        assertThat(readView)
                .containsEntry("destinationMatchFields", List.of("tenant_id", "order_no"))
                .containsEntry("destinationMatchFieldsByTable", Map.of("view", List.of("tenant_id", "order_no")));
        assertThatCode(() -> AssistantWizardJson.validateViewShape(readView)).doesNotThrowAnyException();
        assertThat(AssistantWizardJson.wire(readView, baseWizard)).isEqualTo(baseWizard);

        Map<String, Object> snakeWizard = Map.of(
                "root", baseWizard.get("root"),
                "related", List.of(),
                "transforms", List.of(),
                "output", Map.of("kind", "atlas", "config", Map.of(
                        "sourceId", "target", "table", "view", "inputTable", "orders",
                        "writeMode", "upsert",
                        "match_fields", List.of("tenant_id", "order_no"),
                        "match_fields_by_table", Map.of("view", List.of("tenant_id", "order_no")))));
        Map<String, Object> snakeView = AssistantWizardJson.view(snakeWizard);
        assertThat(snakeView)
                .containsEntry("destinationMatchFields", List.of("tenant_id", "order_no"))
                .containsEntry("destinationMatchFieldsByTable", Map.of("view", List.of("tenant_id", "order_no")));
        assertThat(AssistantWizardJson.wire(snakeView, snakeWizard)).isEqualTo(baseWizard);

        Map<String, Object> omittedView = new LinkedHashMap<>(readView);
        omittedView.remove("destinationMatchFields");
        omittedView.remove("destinationMatchFieldsByTable");
        assertThatCode(() -> AssistantWizardJson.validateViewShape(omittedView)).doesNotThrowAnyException();
        assertThat(AssistantWizardJson.wire(omittedView, baseWizard)).isEqualTo(baseWizard);

        Map<String, Object> nullView = new LinkedHashMap<>(omittedView);
        nullView.put("destinationMatchFields", null);
        nullView.put("destinationMatchFieldsByTable", null);
        assertThatCode(() -> AssistantWizardJson.validateViewShape(nullView)).doesNotThrowAnyException();
        assertThat(AssistantWizardJson.wire(nullView, baseWizard)).isEqualTo(baseWizard);

        Map<String, Object> clearedView = new LinkedHashMap<>(readView);
        clearedView.put("destinationMatchFields", List.of());
        clearedView.put("destinationMatchFieldsByTable", Map.of());
        assertThatCode(() -> AssistantWizardJson.validateViewShape(clearedView)).doesNotThrowAnyException();
        Map<String, Object> clearedWire = AssistantWizardJson.wire(clearedView, snakeWizard);
        Map<String, Object> clearedConfig = AssistantWizardJson.object(
                AssistantWizardJson.object(clearedWire.get("output")).get("config"));
        assertThat(clearedConfig)
                .doesNotContainKeys("matchFields", "match_fields", "matchFieldsByTable", "match_fields_by_table");
        assertThat(AssistantWizardJson.view(clearedWire))
                .doesNotContainKeys("destinationMatchFields", "destinationMatchFieldsByTable");
        Map<String, Object> clearedCandidate = AssistantWizardJson.candidateView(clearedWire);
        assertThat(clearedCandidate)
                .containsEntry("destinationMatchFields", List.of())
                .containsEntry("destinationMatchFieldsByTable", Map.of());
        assertThat(AssistantWizardJson.object(AssistantWizardJson.object(
                AssistantWizardJson.wire(clearedCandidate, baseWizard).get("output")).get("config")))
                .doesNotContainKeys("matchFields", "match_fields", "matchFieldsByTable", "match_fields_by_table");

        for (Object invalidFields : List.of("tenant_id", List.of(123), List.of("  "), List.of("id", "id"))) {
            Map<String, Object> badView = new LinkedHashMap<>(readView);
            badView.put("destinationMatchFields", invalidFields);
            assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(badView))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("destinationMatchFields");
        }
        Map<Object, Object> nonStringKeyMap = new LinkedHashMap<>();
        nonStringKeyMap.put(1, List.of("id"));
        for (Object invalidByTable : List.of(List.of("id"), nonStringKeyMap,
                Map.of("  ", List.of("id")), Map.of("view", List.of()), Map.of("view", "id"),
                Map.of("view", List.of("id", "id")))) {
            Map<String, Object> badView = new LinkedHashMap<>(readView);
            badView.put("destinationMatchFieldsByTable", invalidByTable);
            assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(badView))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("destinationMatchFieldsByTable");
        }
    }

    @Test void roundTripsValidatesAndClearsDestinationCreateMatchIndex() {
        Map<String, Object> root = Map.of("id", "root", "sourceId", "orders", "table", "orders",
                "key", List.of("id"), "preTransforms", List.of());
        Map<String, Object> indexedWizard = Map.of(
                "root", root,
                "related", List.of(),
                "transforms", List.of(),
                "output", Map.of("kind", "atlas", "config", Map.of(
                        "sourceId", "target", "table", "view", "inputTable", "orders",
                        "writeMode", "upsert", "create_match_index", true)));
        Map<String, Object> indexedView = AssistantWizardJson.view(indexedWizard);
        assertThat(indexedView).containsEntry("destinationCreateMatchIndex", true);
        assertThatCode(() -> AssistantWizardJson.validateViewShape(indexedView)).doesNotThrowAnyException();
        Map<String, Object> wiredEnabled = AssistantWizardJson.object(
                AssistantWizardJson.object(AssistantWizardJson.wire(indexedView, indexedWizard).get("output")).get("config"));
        assertThat(wiredEnabled).containsEntry("createMatchIndex", true).doesNotContainKey("create_match_index");

        Map<String, Object> disabledView = new LinkedHashMap<>(indexedView);
        disabledView.put("destinationCreateMatchIndex", false);
        Map<String, Object> disabledWire = AssistantWizardJson.wire(disabledView, indexedWizard);
        Map<String, Object> wiredDisabled = AssistantWizardJson.object(
                AssistantWizardJson.object(disabledWire.get("output")).get("config"));
        assertThat(wiredDisabled).doesNotContainKeys("createMatchIndex", "create_match_index");

        // candidateView preserves disabled flag so resubmitting candidateWizard does not restore original true.
        Map<String, Object> disabledCandidate = AssistantWizardJson.candidateView(disabledWire);
        assertThat(disabledCandidate).containsEntry("destinationCreateMatchIndex", false);
        Map<String, Object> resubmittedConfig = AssistantWizardJson.object(
                AssistantWizardJson.object(AssistantWizardJson.wire(disabledCandidate, indexedWizard).get("output")).get("config"));
        assertThat(resubmittedConfig).doesNotContainKeys("createMatchIndex", "create_match_index");

        // Omitting destinationCreateMatchIndex in an incoming proposal still preserves original true.
        Map<String, Object> omittedView = new LinkedHashMap<>(indexedView);
        omittedView.remove("destinationCreateMatchIndex");
        Map<String, Object> preservedWire = AssistantWizardJson.wire(omittedView, indexedWizard);
        assertThat(AssistantWizardJson.view(preservedWire)).containsEntry("destinationCreateMatchIndex", true);

        Map<String, Object> badCreateIndex = new LinkedHashMap<>(indexedView);
        badCreateIndex.put("destinationCreateMatchIndex", "yes");
        assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(badCreateIndex))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("destinationCreateMatchIndex");
    }

    @Test void acceptsRelationsWithCanonicalPrimaryKeyAndNoLegacyArrayKey() {
        Map<String, Object> canonicalRelation = new LinkedHashMap<>(Map.ofEntries(
                Map.entry("id", "items"), Map.entry("source", "src"), Map.entry("table", "order_items"),
                Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("item_id")),
                Map.entry("targetField", "items"), Map.entry("key", "order_id"), Map.entry("parentKey", "id"),
                Map.entry("parentTable", "orders"),
                Map.entry("conditions", List.of(Map.of("childKey", "order_id", "parentKey", "id"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of())));
        Map<String, Object> proposal = view(List.of(canonicalRelation));
        assertThatCode(() -> AssistantWizardJson.validateViewShape(proposal)).doesNotThrowAnyException();

        Map<String, Object> wire = AssistantWizardJson.wire(proposal, Map.of("output", Map.of("kind", "atlas", "config", Map.of())));
        Map<String, Object> relationWire = AssistantWizardJson.object(
                AssistantWizardJson.object(AssistantWizardJson.list(wire.get("related")).getFirst()).get("relation"));
        assertThat(relationWire).containsEntry("key", List.of("item_id")).containsEntry("arrayKey", List.of());

        Map<String, Object> roundTrippedView = AssistantWizardJson.view(wire);
        Map<String, Object> roundTrippedRelation = AssistantWizardJson.object(
                AssistantWizardJson.list(roundTrippedView.get("relations")).getFirst());
        assertThat(roundTrippedRelation).containsEntry("primaryKey", List.of("item_id"))
                .doesNotContainKey("arrayKey");

        Map<String, Object> nullArrayKeyRelation = new LinkedHashMap<>(canonicalRelation);
        nullArrayKeyRelation.put("arrayKey", null);
        assertThatCode(() -> AssistantWizardJson.validateViewShape(view(List.of(nullArrayKeyRelation))))
                .doesNotThrowAnyException();

        Map<String, Object> invalidArrayKeyRelation = new LinkedHashMap<>(canonicalRelation);
        invalidArrayKeyRelation.put("arrayKey", "item_id");
        assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(view(List.of(invalidArrayKeyRelation))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("arrayKey");
    }

    @Test void preservesRollupShapeRollupFieldsTrackKeyChangesAndLegacyArrayKeyOnUnrelatedEdits() {
        Map<String, Object> rollupSpec = Map.of("item_count", Map.of("count", true));
        Map<String, Object> rollupRelation = new LinkedHashMap<>();
        rollupRelation.put("shape", "rollup");
        rollupRelation.put("path", null);
        rollupRelation.put("key", List.of());
        rollupRelation.put("arrayKey", List.of("item_id"));
        rollupRelation.put("rollup", rollupSpec);
        rollupRelation.put("trackKeyChanges", false);
        rollupRelation.put("on", List.of(Map.of("childField", "order_id", "parentField", "id")));

        Map<String, Object> arrayRelation = new LinkedHashMap<>();
        arrayRelation.put("shape", "array");
        arrayRelation.put("path", "items");
        arrayRelation.put("key", List.of("line_id"));
        arrayRelation.put("arrayKey", List.of());
        arrayRelation.put("rollup", rollupSpec);
        arrayRelation.put("trackKeyChanges", true);
        arrayRelation.put("on", List.of(Map.of("childField", "order_id", "parentField", "id")));

        Map<String, Object> original = Map.of(
                "root", Map.of("id", "root", "sourceId", "src", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                "related", List.of(
                        Map.of("id", "item_stats", "parentId", "root", "sourceId", "src", "table", "order_items",
                                "relation", rollupRelation, "preTransforms", List.of()),
                        Map.of("id", "item_rows", "parentId", "root", "sourceId", "src", "table", "order_items",
                                "relation", arrayRelation, "preTransforms", List.of())),
                "transforms", List.of(),
                "output", Map.of("kind", "atlas", "config", Map.of(
                        "sourceId", "dst", "table", "orders", "inputTable", "orders", "writeMode", "upsert")));

        Map<String, Object> providerView = AssistantWizardJson.view(original);
        List<Object> relations = AssistantWizardJson.list(providerView.get("relations"));
        Map<String, Object> statsView = AssistantWizardJson.object(relations.getFirst());
        assertThat(statsView)
                .containsEntry("type", "sub_rollup")
                .containsEntry("primaryKey", List.of())
                .containsEntry("arrayKey", List.of("item_id"))
                .doesNotContainKey("trackKeyChanges");

        providerView.put("destinationTable", "orders_enriched");
        Map<String, Object> wired = AssistantWizardJson.wire(providerView, original);
        List<Object> wiredRows = AssistantWizardJson.list(wired.get("related"));
        assertThat(AssistantWizardJson.object(AssistantWizardJson.object(wiredRows.getFirst()).get("relation")))
                .isEqualTo(rollupRelation);
        assertThat(AssistantWizardJson.object(AssistantWizardJson.object(wiredRows.getLast()).get("relation")))
                .isEqualTo(arrayRelation);

        Map<String, Object> candidate = AssistantWizardJson.candidateView(wired);
        Map<String, Object> candidateStats = AssistantWizardJson.object(
                AssistantWizardJson.list(candidate.get("relations")).getFirst());
        assertThat(candidateStats)
                .containsEntry("type", "sub_rollup")
                .containsEntry("arrayKey", List.of("item_id"))
                .containsEntry("trackKeyChanges", false);
        assertThat(AssistantWizardJson.wire(candidate, original)).isEqualTo(wired);

        // If a model still projects an existing rollup as sub_doc with blank targetField, restore rollup intact.
        Map<String, Object> downgradedStats = new LinkedHashMap<>(statsView);
        downgradedStats.put("type", "sub_doc");
        downgradedStats.put("targetField", "");
        downgradedStats.remove("arrayKey");
        Map<String, Object> downgradedView = new LinkedHashMap<>(providerView);
        downgradedView.put("relations", List.of(downgradedStats, relations.getLast()));
        Map<String, Object> restored = AssistantWizardJson.wire(downgradedView, original);
        assertThat(AssistantWizardJson.object(AssistantWizardJson.object(
                AssistantWizardJson.list(restored.get("related")).getFirst()).get("relation")))
                .isEqualTo(rollupRelation);

        // An intentional conversion from rollup to sub_doc with a concrete targetField becomes object without rollup.
        Map<String, Object> convertedStats = new LinkedHashMap<>(statsView);
        convertedStats.put("type", "sub_doc");
        convertedStats.put("targetField", "summary_doc");
        convertedStats.put("primaryKey", List.of("item_id"));
        Map<String, Object> convertedView = new LinkedHashMap<>(providerView);
        convertedView.put("relations", List.of(convertedStats, relations.getLast()));
        Map<String, Object> convertedRelation = AssistantWizardJson.object(AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.wire(convertedView, original).get("related")).getFirst())
                .get("relation"));
        assertThat(convertedRelation)
                .containsEntry("shape", "object")
                .containsEntry("path", "summary_doc")
                .containsEntry("arrayKey", List.of())
                .containsEntry("trackKeyChanges", false)
                .doesNotContainKey("rollup");

        Map<String, Object> invalidTypeStats = new LinkedHashMap<>(statsView);
        invalidTypeStats.put("type", "unknown_kind");
        Map<String, Object> invalidTypeView = new LinkedHashMap<>(providerView);
        invalidTypeView.put("relations", List.of(invalidTypeStats));
        assertThatThrownBy(() -> AssistantWizardJson.wire(invalidTypeView, original))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid relation kind");
    }

    @Test void preservesExistingArrayKeyOnRowHoldingRelationsWhenCandidateOmitsIt() {
        for (List<String> relationKey : List.of(List.of("order_id"), List.<String>of())) {
            Map<String, Object> arrayRelation = Map.of("shape", "array", "path", "items",
                    "key", relationKey, "arrayKey", List.of("item_id"),
                    "on", List.of(Map.of("childField", "order_id", "parentField", "id")));
            Map<String, Object> original = Map.of(
                    "root", Map.of("id", "root", "sourceId", "src", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                    "related", List.of(Map.of("id", "items", "parentId", "root", "sourceId", "src", "table", "order_items",
                            "relation", arrayRelation, "preTransforms", List.of())),
                    "transforms", List.of(),
                    "output", Map.of("kind", "atlas", "config", Map.of(
                            "sourceId", "dst", "table", "orders", "inputTable", "orders", "writeMode", "upsert")));

            Map<String, Object> proposal = AssistantWizardJson.view(original);
            Map<String, Object> itemView = new LinkedHashMap<>(AssistantWizardJson.object(
                    AssistantWizardJson.list(proposal.get("relations")).getFirst()));
            itemView.remove("arrayKey");
            proposal.put("relations", List.of(itemView));

            Map<String, Object> wired = AssistantWizardJson.wire(proposal, original);
            Map<String, Object> wiredRelation = AssistantWizardJson.object(
                    AssistantWizardJson.object(AssistantWizardJson.list(wired.get("related")).getFirst()).get("relation"));
            assertThat(wiredRelation).containsEntry("key", relationKey)
                    .containsEntry("arrayKey", List.of("item_id"));

            Map<String, Object> replaced = new LinkedHashMap<>(itemView);
            replaced.put("arrayKey", List.of("line_no"));
            Map<String, Object> replacedProposal = new LinkedHashMap<>(proposal);
            replacedProposal.put("relations", List.of(replaced));
            Map<String, Object> replacedRelation = AssistantWizardJson.object(AssistantWizardJson.object(
                    AssistantWizardJson.list(AssistantWizardJson.wire(replacedProposal, original).get("related"))
                            .getFirst()).get("relation"));
            assertThat(replacedRelation).containsEntry("arrayKey", List.of("line_no"));

            Map<String, Object> cleared = new LinkedHashMap<>(itemView);
            cleared.put("arrayKey", List.of());
            Map<String, Object> clearedProposal = new LinkedHashMap<>(proposal);
            clearedProposal.put("relations", List.of(cleared));
            Map<String, Object> clearedWire = AssistantWizardJson.wire(clearedProposal, original);
            Map<String, Object> clearedRelation = AssistantWizardJson.object(AssistantWizardJson.object(
                    AssistantWizardJson.list(clearedWire.get("related")).getFirst()).get("relation"));
            assertThat(clearedRelation).containsEntry("key", relationKey).containsEntry("arrayKey", List.of());

            Map<String, Object> clearedCandidate = AssistantWizardJson.candidateView(clearedWire);
            assertThat(AssistantWizardJson.object(AssistantWizardJson.list(clearedCandidate.get("relations")).getFirst()))
                    .containsEntry("arrayKey", List.of());
            assertThat(AssistantWizardJson.wire(clearedCandidate, original)).isEqualTo(clearedWire);
        }
    }
    @Test void mapTransformsRoundTripLiteralRenameComputeAndDeleteValues() {
        Map<String, Object> wizard = Map.of("root", Map.of("id", "root", "sourceId", "orders", "table", "orders", "key", List.of("id"), "preTransforms", List.of()),
                "related", List.of(),
                "transforms", List.of(Map.of("id", "map", "type", "map", "fields", Map.of(
                        "literalNumber", 42L, "literalText", "hello", "renamed", "$old_name", "computed", "=amount + 1", "removed", false))),
                "output", Map.of("kind", "atlas", "config", Map.of("sourceId", "target", "table", "view", "inputTable", "orders", "writeMode", "upsert")));

        assertThat(AssistantWizardJson.wire(AssistantWizardJson.view(wizard), wizard)).isEqualTo(wizard);
    }
    @Test void mapTransformsRoundTripMarkerOnlyAndLegacyMaps() {
        var markerOnly = Map.<String, Object>of("id", "mark-deleted", "type", "map", "fields", Map.of(),
                "softDelete", " is_deleted ");
        var legacy = Map.<String, Object>of("id", "mapping", "type", "map", "fields", Map.of("softDelete", "$flag"));

        var candidate = AssistantWizardJson.readTransforms(List.of(markerOnly, legacy));

        assertThat(AssistantWizardJson.writeTransforms(candidate)).containsExactly(markerOnly, legacy);
    }
    @Test void explicitlyClearedMarkerDoesNotReturnToTheWire() {
        var map = new LinkedHashMap<String, Object>(Map.of("fields", List.of(), "passthroughUnlisted", true));
        var candidate = List.of(Map.of("id", "mark-deleted", "type", "map", "config", Map.of("map", map)));
        var cleared = Map.of("id", "mark-deleted", "type", "map", "fields", Map.of());

        for (String disabled : java.util.Arrays.asList(null, "", "  ", "\u00A0\uFEFF")) {
            map.put("softDelete", disabled);
            assertThat(AssistantWizardJson.writeTransforms(candidate)).containsExactly(cleared);
        }
    }
    @Test void mapTransformRejectsUnknownRuleTypeAndKeepsInvalidLiteralAsText() {
        List<Map<String, Object>> unknownRule = List.of(Map.of("id", "map", "type", "map",
                "config", Map.of("map", Map.of("fields", List.of(Map.of("outputField", "value", "ruleType", "unknown", "value", "x"))))));
        assertThatThrownBy(() -> AssistantWizardJson.writeTransforms(unknownRule))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(AssistantWizardJson.writeTransforms(List.of(Map.of("id", "map", "type", "map",
                "config", Map.of("map", Map.of("fields", List.of(Map.of("outputField", "value", "ruleType", "literal", "value", "not-json"))))))))
                .containsExactly(Map.of("id", "map", "type", "map", "fields", Map.of("value", "not-json")));
    }
    @Test void unsupportedTransformAndExcessiveNestingCannotBecomeCandidate() {
        List<Map<String, Object>> unsupported = List.of(Map.of("id", "bad", "type", "sql", "config", Map.of()));
        assertThatThrownBy(() -> AssistantWizardJson.writeTransforms(unsupported))
                .isInstanceOfSatisfying(AssistantWizardJson.InvalidField.class, invalid -> {
                    assertThat(invalid.path()).isEqualTo("transforms[0].type");
                    assertThat(invalid.reasonId()).isEqualTo("unsupported-transform-type");
                    assertThat(invalid.safeReason()).contains("unsupported transform kind").doesNotContain("sql");
                });

        Map<String, Object> missingRoot = new LinkedHashMap<>(view(List.of()));
        missingRoot.put("root", null);
        assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(missingRoot))
                .isInstanceOfSatisfying(AssistantWizardJson.InvalidField.class, invalid -> {
                    assertThat(invalid.path()).isEqualTo("root");
                    assertThat(invalid.reasonId()).isEqualTo("expected-object");
                });

        Map<String, Object> badRelationType = new LinkedHashMap<>(relation("items", List.of()));
        badRelationType.put("type", "invalid-kind");
        assertThatThrownBy(() -> AssistantWizardJson.wire(view(List.of(badRelationType)),
                Map.of("output", Map.of("kind", "atlas", "config", Map.of()))))
                .isInstanceOfSatisfying(AssistantWizardJson.InvalidField.class, invalid -> {
                    assertThat(invalid.path()).isEqualTo("relations[0].type");
                    assertThat(invalid.reasonId()).isEqualTo("invalid-relation-type");
                    assertThat(invalid.safeReason()).doesNotContain("invalid-kind");
                });
    }
    @Test void matchesTheCompilerRelationDepthAndCountLimits() {
        Map<String, Object> deepest = relation("relation-128", List.of());
        for (int index = 127; index >= 0; index--) deepest = relation("relation-" + index, List.of(deepest));
        Map<String, Object> maxDepth = deepest;
        Map<String, Object> view = view(List.of(maxDepth));

        assertThatCode(() -> AssistantWizardJson.validateViewShape(view)).doesNotThrowAnyException();
        Map<String, Object> wire = AssistantWizardJson.wire(view, Map.of("output", Map.of("kind", "atlas", "config", Map.of())));
        assertThat(AssistantWizardJson.list(AssistantWizardJson.view(wire).get("relations"))).hasSize(1);
        assertThat(AssistantWizardJson.list(wire.get("related"))).hasSize(129);
        assertThatThrownBy(() -> AssistantWizardJson.validateViewShape(view(List.of(
                relation("too-deep", List.of(maxDepth))))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AssistantWizardJson.wire(
                view(List.of(relation("too-deep", List.of(maxDepth)))),
                Map.of("output", Map.of("kind", "atlas", "config", Map.of()))))
                .isInstanceOf(IllegalArgumentException.class);

        List<Map<String, Object>> tooMany = new java.util.ArrayList<>();
        for (int index = 0; index < 512; index++) tooMany.add(relation("flat-" + index, List.of()));
        Map<String, Object> flatWire = AssistantWizardJson.wire(view(tooMany),
                Map.of("output", Map.of("kind", "atlas", "config", Map.of())));
        assertThat(AssistantWizardJson.list(flatWire.get("related"))).hasSize(512);
        tooMany.add(relation("flat-512", List.of()));
        assertThatThrownBy(() -> AssistantWizardJson.wire(view(tooMany),
                Map.of("output", Map.of("kind", "atlas", "config", Map.of()))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Map<String, Object> view(List<Map<String, Object>> relations) {
        return Map.of("root", Map.of("source", "src", "table", "orders", "keys", List.of("id"),
                        "columns", List.of(), "transforms", List.of()),
                "relations", relations, "transforms", List.of(), "destinationSourceId", "",
                "destinationTable", "", "destinationWriteMode", "upsert");
    }

    private static Map<String, Object> relation(String id, List<Map<String, Object>> children) {
        return Map.ofEntries(Map.entry("id", id), Map.entry("source", "src"), Map.entry("table", "items"),
                Map.entry("type", "sub_doc"), Map.entry("primaryKey", List.of("id")),
                Map.entry("arrayKey", List.of()), Map.entry("targetField", id), Map.entry("key", "id"),
                Map.entry("parentKey", "id"), Map.entry("parentTable", "orders"),
                Map.entry("conditions", List.of(Map.of("childKey", "id", "parentKey", "id"))),
                Map.entry("transforms", List.of()), Map.entry("children", children));
    }
}
