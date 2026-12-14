package io.tapstate.app;

import io.tapstate.adapters.transform.JsOutputAnalysis;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactDraft;
import io.tapstate.control.core.ArtifactOutcome;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.DerivedSchemas;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.DerivedSchema;
import io.tapstate.spi.store.DerivedSchemaStore;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorePort;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SchemaRefreshAllNodesTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publicationQueryAndStartUseTheSameMapModelAndRetainLegacyScriptHistory(boolean script) {
        InMemoryStorePort store = new InMemoryStorePort();
        DslParser parser = new DslParser();
        DRAFTS.subList(0, 2).forEach(draft -> store.artifacts().save(parser.parse(draft.content())));
        String pipelineText = """
                version: tapstate/v1
                kind: pipeline
                id: shared_models
                source: orders_src
                transforms:
                  - { id: mapped, from: orders_src, type: map, fields: { order_no: "$id" } }
                serve:
                  from: mapped
                  sync: [{ source: views }]
                """;
        if (script) {
            pipelineText = pipelineText.replace("transforms:\n", "transforms:\n  - { id: legacy_script, from: orders_src, type: js, script: 'function process(record) { return record; }' }\n")
                    .replace("id: mapped, from: orders_src", "id: mapped, from: legacy_script");
        }
        store.artifacts().save(parser.parse(pipelineText));
        discover(store, false);
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var schemas = new StoreBackedDerivedSchemas(store, audit);
        var source = new StoreBackedDagSource(store);

        DerivedSchema oldPin = null;
        if (script) {
            // File the version using the pre-AST derivation and the original history writer.
            var resource = (PipelineResource) store.artifacts().get("shared_models").orElseThrow();
            var table = store.schemas().get("orders_src").orElseThrow().model().tables().getFirst();
            var vertex = new NodeModelDerivation.SourceNode("orders_src.orders", "orders_src", "orders_src",
                    "orders", "orders", NodeColumns.known(SourceSchemaCopy.columnsOf(table)));
            var prior = NodeModelDerivation.derive(resource, List.of(vertex), java.util.Set.of("orders_src"),
                    Map.of(), false).nodes().get("legacy_script");
            var history = store.derivedSchemas();
            new StepSchemaRecord(history).record("shared_models", "legacy_script", prior.output(), prior.inputs(),
                    prior.authored(), prior.inherited());
            oldPin = history.latest("shared_models", "legacy_script").orElseThrow();
            history.pin("shared_models", "legacy_script", oldPin.version());
        }
        String process = "function process(record) { return record; }";
        try (var derivation = org.mockito.Mockito.mockStatic(NodeModelDerivation.class, org.mockito.Mockito.CALLS_REAL_METHODS);
                var parsing = org.mockito.Mockito.mockStatic(JsOutputAnalysis.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
            var answers = new ArrayList<NodeModelDerivation.EvidenceResult>();
            if (script) {
                derivation.when(() -> NodeModelDerivation.deriveForRecording(any(), any(), any(), any(),
                        org.mockito.ArgumentMatchers.anyBoolean(), any(), any())).thenAnswer(call -> {
                    var answer = (NodeModelDerivation.EvidenceResult) call.callRealMethod();
                    answers.add(answer);
                    return answer;
                });
            }
            schemas.derive("shared_models");
            if (script) {
                parsing.verify(() -> JsOutputAnalysis.prepare(process));
                assertThat(answers).singleElement().satisfies(answer -> {
                    assertThat(answer.outputs().get("legacy_script").identities())
                            .anyMatch(candidate -> candidate.matches(List.of("id")));
                    assertThat(answer.outputs().get("mapped").identities())
                            .anyMatch(candidate -> candidate.matches(List.of("order_no")));
                });
            } else {
                parsing.verifyNoInteractions();
                derivation.verify(() -> NodeModelDerivation.derive(any(), any(), any(), any(),
                        org.mockito.ArgumentMatchers.anyBoolean()));
            }
        }
        var published = store.derivedSchemas().latest("shared_models", "mapped").orElseThrow();
        assertThat(published.schema()).containsKey("order_no").doesNotContainKey("id");
        var historicalScript = store.derivedSchemas().latest("shared_models", "legacy_script");
        if (script) {
            assertThat(historicalScript).contains(oldPin);
            assertThat(store.derivedSchemas().pinned("shared_models", "legacy_script")).contains(oldPin);
            assertThat(historicalScript).get().extracting(DerivedSchema::derivedBy).isEqualTo("carried-through-1");
            var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
            var saved = (io.tapstate.core.model.PipelineResource) store.artifacts().get("shared_models").orElseThrow();
            var branch = new io.tapstate.control.core.PipelineDraftCompiler.ModelBranch(saved,
                    List.of(io.tapstate.core.model.FromRef.literal("legacy_script")), null);
            var plan = source.forDraftModels(inputs).draftModelOutputs("legacy_script", branch, inputs, null).getFirst();
            var edit = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(plan.deriveJson().get());
            assertThat(((Map<?, ?>) edit.get("fieldEvidence")).keySet()).isEqualTo(historicalScript.orElseThrow().schema().keySet());
            var cases = (Map<?, ?>) ((Map<?, ?>) edit.get("scriptExits")).get("legacy_script");
            assertThat(((Number) ((Map<?, ?>) cases.get("INSERT")).get("maxEmissions")).intValue()).isOne();
            schemas.derive("shared_models");
            assertThat(store.derivedSchemas().latest("shared_models", "legacy_script")).isEqualTo(historicalScript);
            assertThat(store.derivedSchemas().pinned("shared_models", "legacy_script")).contains(oldPin);
        }
        assertThat(source.derivedNodesOf("shared_models").get("mapped").columns()).isEqualTo(published.schema());
        assertThat(store.derivedSchemas().latest("shared_models", "mapped")).contains(published);
        assertThat(store.derivedSchemas().pinned("shared_models", "mapped")).isEmpty();

        OpenRingGenerations.forSources(store, "orders_src");
        try (var parsing = org.mockito.Mockito.mockStatic(JsOutputAnalysis.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
            source.dagFor("shared_models");
            if (script) parsing.verify(() -> JsOutputAnalysis.prepare(process));
            else parsing.verifyNoInteractions();
        }

        assertThat(store.derivedSchemas().latest("shared_models", "mapped")).contains(published);
        assertThat(store.derivedSchemas().pinned("shared_models", "mapped")).contains(published);
        assertThat(source.derivedNodesOf("shared_models").get("mapped").columns()).isEqualTo(published.schema());
        if (script) {
            assertThat(store.derivedSchemas().latest("shared_models", "legacy_script")).isEqualTo(historicalScript);
            assertThat(store.derivedSchemas().pinned("shared_models", "legacy_script")).isEqualTo(historicalScript);
        }
    }

    @Test
    void separateWritersCannotReplayTheSameMoveThroughTwoNamesForOneCollection() {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, store.schemas(),
                PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
        var parser = new DslParser();
        store.artifacts().save(parser.parse(DRAFTS.getFirst().content()));
        var target = DRAFTS.get(1).content();
        store.artifacts().save(parser.parse(target.replace("uri: u", "uri: 'mongodb://a,b/orders'")));
        store.artifacts().save(parser.parse(target.replace("id: views", "id: peer")
                .replace("uri: u", "uri: 'mongodb://B:27017,c/orders'")));
        discover(store, false);
        String definition = """
                version: tapstate/v1
                kind: pipeline
                id: replicated_orders
                source: orders_src
                serve:
                  from: orders
                  sync:
                    - { id: legacy, source: peer, rename: { map: { orders: live_orders } } }
                    - { id: selected, source: views, rename: { prefix: live_ }, match_fields: [id] }
                """;
        var pipeline = (PipelineResource) parser.parse(definition);
        // Shared physical target downgrades unique proof to plain non-unique upsert rather than refusing publication.
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
        store.artifacts().save(pipeline);
        OpenRingGenerations.forSources(store, "orders_src");
        var planned = new StoreBackedDagSource(store).plannedDagFor(pipeline.id(), null);
        assertThat(planned.shape().sinkTargetsOf("serve.selected").get("orders").explicitMatchFields()).isFalse();
        assertThat(planned.shape().sinkTargetsOf("serve.selected").get("orders").nonUniqueMatchFields()).isTrue();
        var independent = parser.parse(definition.replace("orders: live_orders", "orders: archive_orders"));
        assertThat(apply.planDraftPublication("alice", independent).artifacts()).hasSize(1);
        for (String alias : List.of("mongodb://c/orders", "mongodb://c")) {
            store.artifacts().save(parser.parse(target.replace("id: views", "id: peer")
                    .replace("uri: u", "uri: '" + alias + "'")));
            assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
            assertThat(apply.planDraftPublication("alice", independent).artifacts()).hasSize(1);
        }
        store.artifacts().save(parser.parse(target.replace("id: views", "id: peer")
                .replace("uri: u", "uri: 'mongodb://b/other'")));
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void movingOnlyThePeerConnectionCannotMakeTwoWritersShareTheSameCollection(boolean typed) {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var schemas = org.mockito.Mockito.spy(new StoreBackedDerivedSchemas(store, audit));
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, store.schemas(),
                PlanAdvisories.none(), schemas);
        var parser = new DslParser();
        store.artifacts().save(parser.parse(DRAFTS.getFirst().content()));
        var target = DRAFTS.get(1).content().replace("uri: u", "uri: 'mongodb://a/orders'");
        store.artifacts().save(parser.parse(target));
        var peer = target.replace("id: views", "id: peer").replace("a/orders", "b/archive");
        var original = parser.parse(peer);
        store.artifacts().save(original);
        discover(store, false);
        String delivery = """
                sync:
                  - {id: legacy, source: peer, rename: {map: {orders: live_orders}}}
                  - {id: selected, source: views, rename: {prefix: live_}, match_fields: [id]}
                """;
        if (!typed) store.artifacts().save(parser.parse("version: tapstate/v1\nkind: serve\nid: delivery\n" + delivery));
        String definition = """
                version: tapstate/v1
                kind: pipeline
                id: replicated_orders
                source: orders_src
                serve:
                  from: orders
                """ + (typed ? delivery.indent(2) : "  use: delivery\n");
        var pipeline = parser.parse(definition);
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
        store.artifacts().save(pipeline);
        var upstream = DRAFTS.getFirst().content().replace("host: h", "host: another");
        apply.plan(List.of(new ArtifactDraft("orders_src", upstream)));
        org.mockito.Mockito.verify(schemas, org.mockito.Mockito.never()).sameTargetDatabase(any(), any());
        var changed = peer.replace("b/archive", "b/orders");
        // Moving peer onto the same database downgrades the colliding selection to plain upsert without blocking save.
        if (typed) apply.replace("alice", parser.parse(changed), io.tapstate.core.model.canonical.CanonicalHash.of(original));
        else apply.apply("alice", List.of(new ArtifactDraft("peer", changed)));
        OpenRingGenerations.forSources(store, "orders_src");
        var sharedPlanned = new StoreBackedDagSource(store).plannedDagFor("replicated_orders", null);
        assertThat(sharedPlanned.shape().sinkTargetsOf("serve.selected").get("orders").explicitMatchFields()).isFalse();
        assertThat(sharedPlanned.shape().sinkTargetsOf("serve.selected").get("orders").nonUniqueMatchFields()).isTrue();
        store.artifacts().save(original);

        var distinct = peer.replace("b/archive", "b/history");
        var plan = apply.plan(List.of(new ArtifactDraft("peer", distinct)));
        assertThat(plan.workspacePreconditions()).containsKeys("replicated_orders", "orders_src", "views");
        if (!typed) assertThat(plan.workspacePreconditions()).containsKey("delivery");
        var rotated = peer.replace("b/archive", "writer:rotated@b/archive");
        assertThat(apply.plan(List.of(new ArtifactDraft("peer", rotated))).workspacePreconditions()).isEmpty();
        if (typed) apply.replace("alice", parser.parse(rotated), io.tapstate.core.model.canonical.CanonicalHash.of(original));
        else apply.apply("alice", List.of(new ArtifactDraft("peer", rotated)));
        assertThat(((SourceResource) store.artifacts().get("peer").orElseThrow()).config())
                .isEqualTo(((SourceResource) parser.parse(rotated)).config());
    }

    @Test
    void explicitTableMatchesAllowANonPrimaryUniqueKeyAndKeepTheDefaultGateOnEveryOtherTable() {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, store.schemas(),
                PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
        var parser = new DslParser();
        store.artifacts().save(parser.parse(DRAFTS.getFirst().content().replace("[orders]", "[orders, customers]")));
        store.artifacts().save(parser.parse(DRAFTS.get(1).content()));
        var fields = List.of(new SourceField("id", "bigint", TapstateType.INT64));
        var key = List.of("id");
        var unique = List.of(new io.tapstate.spi.store.SourceIndex("uq_id", key, true));
        var orders = new SourceTable("orders", fields, List.of(), unique, null, List.of(key));
        var customers = new SourceTable("customers", fields, key, List.of());
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 1, new SourceModel(List.of(orders, customers))));
        String text = """
                version: tapstate/v1
                kind: pipeline
                id: mixed_keys
                source: orders_src
                serve:
                  from: [orders, customers]
                  sync:
                    - { id: out, source: views, rename: { prefix: archive_ }, match_fields_by_table: { archive_orders: [id] } }
                """;
        var pipeline = parser.parse(text);
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
        var implicit = parser.parse(text.replace(", match_fields_by_table: { archive_orders: [id] }", ""));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> apply.planDraftPublication("alice", implicit))
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class, error ->
                        assertThat(error.args()).containsEntry("table", "orders"));
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 2,
                new SourceModel(List.of(orders, new SourceTable("customers", fields, List.of(), unique, null, List.of(key))))));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> apply.planDraftPublication("alice", pipeline))
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class, error ->
                        assertThat(error.args()).containsEntry("table", "customers"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void changingAReusableServeChecksTheKeyAgainstEveryStoredConsumerBeforeWriting(boolean typed) {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var discovery = org.mockito.Mockito.spy(store.schemas());
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, discovery,
                PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
        var parser = new DslParser();
        DRAFTS.subList(0, 2).forEach(draft -> store.artifacts().save(parser.parse(draft.content())));
        discover(store, false);
        String serve = """
                version: tapstate/v1
                kind: serve
                id: shared_output
                sync: [{id: out, source: views, rename: {prefix: live_}}]
                """;
        var original = parser.parse(serve);
        store.artifacts().save(original);
        String consumer = """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: orders_src
                transforms:
                  - {id: projected, from: orders_src.orders, type: map, fields: {number: "$%s"}}
                serve: {use: shared_output, from: projected}
                """;
        store.artifacts().save(parser.parse(consumer.formatted("first", "id")));
        store.artifacts().save(parser.parse(consumer.formatted("second", "id").replace("number: \"$id\"", "other: \"$secret\"")));
        String changed = serve.replace("{prefix: live_}", "{prefix: live_}, match_fields: [number]");
        Runnable publish = () -> {
            if (typed) apply.replace("alice", parser.parse(changed), io.tapstate.core.model.canonical.CanonicalHash.of(original));
            else apply.apply("alice", List.of(DRAFTS.get(1), new ArtifactDraft("serve", changed)));
        };
        org.assertj.core.api.Assertions.assertThatThrownBy(publish::run)
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class,
                        error -> assertThat(error.path()).isEqualTo("out.live_orders.match_fields"));
        assertThat(store.artifacts().get("shared_output")).contains(original);
        assertThat(store.derivedSchemas().latest("first", "projected")).isEmpty();
        store.artifacts().save(parser.parse(consumer.formatted("second", "id")));
        org.mockito.Mockito.clearInvocations(discovery);
        publish.run();
        org.mockito.Mockito.verify(discovery).get("orders_src");
        assertThat(store.artifacts().get("shared_output")).contains(parser.parse(changed));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void changingAReusableViewReverifiesStoredMatchFieldConsumersBeforeWriting(boolean typed) {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, store.schemas(),
                PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
        var parser = new DslParser();
        store.artifacts().save(parser.parse(DRAFTS.getFirst().content()));
        var target = DRAFTS.get(1).content().replace("uri: u", "uri: 'mongodb://a/orders'");
        store.artifacts().save(parser.parse(target));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: atlas-store
                connector: mongodb
                config:
                  uri: 'mongodb://a/orders'
                """));
        discover(store, false);
        String viewYaml = """
                version: tapstate/v1
                kind: view
                id: shared_view
                primary_key: id
                storage:
                  warm:
                    collection: view_orders
                """;
        var original = parser.parse(viewYaml);
        store.artifacts().save(original);
        var consumer = parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: view_and_sync
                source: orders_src
                view:
                  use: shared_view
                  from: orders
                serve:
                  from: orders
                  sync:
                    - { id: out, source: views, match_fields: [id] }
                """);
        assertThat(apply.planDraftPublication("alice", consumer).artifacts()).hasSize(1);
        store.artifacts().save(consumer);

        String colliding = viewYaml.replace("collection: view_orders", "collection: orders");
        if (typed) apply.replace("alice", parser.parse(colliding), io.tapstate.core.model.canonical.CanonicalHash.of(original));
        else apply.apply("alice", List.of(new ArtifactDraft("view", colliding)));
        OpenRingGenerations.forSources(store, "orders_src");
        var collidingPlan = new StoreBackedDagSource(store).plannedDagFor("view_and_sync", null);
        assertThat(collidingPlan.shape().sinkTargetsOf("serve.out").get("orders").explicitMatchFields()).isFalse();
        assertThat(collidingPlan.shape().sinkTargetsOf("serve.out").get("orders").nonUniqueMatchFields()).isTrue();
        store.artifacts().save(original);

        String metadataOnly = viewYaml.replace("id: shared_view", "id: shared_view\nmetadata:\n  description: renamed");
        assertThat(apply.plan(List.of(new ArtifactDraft("view", metadataOnly))).workspacePreconditions()).isEmpty();

        String changedPrimaryKey = viewYaml.replace("primary_key: id", "primary_key: secret");
        assertThat(apply.plan(List.of(new ArtifactDraft("view", changedPrimaryKey))).workspacePreconditions())
                .containsKeys("view_and_sync", "orders_src", "views", "atlas-store");

        String safeChange = viewYaml.replace("collection: view_orders", "collection: view_orders_v2");
        var plan = apply.plan(List.of(new ArtifactDraft("view", safeChange)));
        assertThat(plan.workspacePreconditions()).containsKeys("view_and_sync", "orders_src", "views", "atlas-store");
        if (typed) apply.replace("alice", parser.parse(safeChange), io.tapstate.core.model.canonical.CanonicalHash.of(original));
        else apply.apply("alice", List.of(new ArtifactDraft("view", safeChange)));
        assertThat(store.artifacts().get("shared_view")).contains(parser.parse(safeChange));
    }

    @Test
    void sharedMapUsesTheCapturedDefinitionForPublicationAndRechecksItOnStart() {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var schemas = new StoreBackedDerivedSchemas(store, audit);
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, store.schemas(),
                PlanAdvisories.none(), schemas);
        var parser = new DslParser();
        DRAFTS.subList(0, 2).forEach(draft -> store.artifacts().save(parser.parse(draft.content())));
        discover(store, false);
        String mapping = """
                version: tapstate/v1
                kind: transform
                id: expose_number
                type: map
                fields: {number: "$id"}
                """;
        var original = parser.parse(mapping);
        store.artifacts().save(original);
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: keyed
                source: orders_src
                transforms: [{id: projected, use: expose_number, from: orders_src.orders}]
                serve:
                  from: projected
                  sync: [{id: out, source: views, match_fields: [number]}]
                """);
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
        store.artifacts().save(pipeline);
        schemas.derive("keyed");
        var recorded = store.derivedSchemas().latest("keyed", "projected").orElseThrow();
        assertThat(recorded.schema()).containsKey("number");
        var changed = parser.parse(mapping.replace("number: \"$id\"", "other: \"$secret\""));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> apply.replace("alice", changed,
                io.tapstate.core.model.canonical.CanonicalHash.of(original)))
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class,
                        failure -> assertThat(failure.path()).isEqualTo("out.orders.match_fields"));
        assertThat(store.artifacts().get("expose_number")).contains(original);
        // An older server could already have published an invalid shared definition.
        store.artifacts().save(changed);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new StoreBackedDagSource(store).prepareStart("keyed", "default"))
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class,
                        failure -> assertThat(failure.path()).isEqualTo("out.orders.match_fields"));
        assertThat(store.derivedSchemas().latest("keyed", "projected")).contains(recorded);
    }

    @Test
    void publicationChecksTheRenamedKeyAgainstCurrentSourceEvidenceBeforeWriting() {
        var store = new InMemoryStorePort();
        var audit = new AuditGate(record -> {}, Clock.systemUTC());
        var discovery = org.mockito.Mockito.spy(store.schemas());
        var apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit, discovery,
                PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
        DRAFTS.subList(0, 2).forEach(draft -> store.artifacts().save(new DslParser().parse(draft.content())));
        discover(store, false);
        String text = """
                version: tapstate/v1
                kind: pipeline
                id: keyed
                source: orders_src
                transforms:
                  - { id: projected, from: orders_src.orders, type: map, fields: { order_no: "$id" } }
                serve:
                  from: projected
                  sync:
                    - { id: out, source: views, rename: { prefix: archive_ }, match_fields_by_table: { archive_orders: [order_no] } }
                """;
        PipelineResource pipeline = (PipelineResource) new DslParser().parse(text);
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
        org.mockito.Mockito.verify(discovery).get("orders_src");
        var fields = store.schemas().get("orders_src").orElseThrow().model().tables().getFirst().fields();
        // Swapping PK to another column keeps order_no ($id) valid as a non-unique scalar match field.
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 2,
                new SourceModel(List.of(new SourceTable("orders", fields, List.of("secret"), List.of())))));
        assertThat(apply.planDraftPublication("alice", pipeline).artifacts()).hasSize(1);
        // Changing the underlying column to a container type is still refused before writing.
        var containerFields = List.of(
                new SourceField("id", "json", TapstateType.MAP),
                new SourceField("secret", "varchar", TapstateType.STRING));
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 3,
                new SourceModel(List.of(new SourceTable("orders", containerFields, List.of("secret"), List.of())))));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> apply.planDraftPublication("alice", pipeline))
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class,
                        error -> assertThat(error.path()).contains("archive_orders.match_fields"));
        assertThat(store.artifacts().get("keyed")).isEmpty();
        assertThat(store.derivedSchemas().latest("keyed", "projected")).isEmpty();
    }

    @Test
    void aRealMidRefreshStoreFailureIsVisibleAndAnUnchangedApplyRepairsIt() {
        InMemoryStorePort backing = new InMemoryStorePort();
        StorePort store = mock(StorePort.class, delegatesTo(backing));
        DerivedSchemaStore models = mock(DerivedSchemaStore.class, delegatesTo(backing.derivedSchemas()));
        when(store.derivedSchemas()).thenReturn(models);
        AuditGate audit = new AuditGate(record -> {}, Clock.systemUTC());
        StoreBackedDerivedSchemas schemas = new StoreBackedDerivedSchemas(store, audit);
        ApplyService apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit,
                store.schemas(), PlanAdvisories.none(), schemas);
        discover(backing, false);
        apply.apply("alice", DRAFTS);
        OpenRingGenerations.forSources(backing, "orders_src");
        new StoreBackedDagSource(backing).dagFor("orders_pipeline");
        Map<String, DerivedSchema> original = records(backing);
        discover(backing, true);
        boolean[] fail = {true};
        doAnswer(call -> {
            if (fail[0] && call.getArgument(1).equals("trimmed")) {
                fail[0] = false;
                throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "test outage"), null);
            }
            backing.derivedSchemas().record(call.getArgument(0), call.getArgument(1), call.getArgument(2),
                    call.getArgument(3), call.getArgument(4), call.getArgument(5));
            return null;
        }).when(models).record(anyString(), anyString(), any(), anyString(), anyString(), anyString());

        var partial = apply.apply("alice", DRAFTS);

        assertThat(partial.outcomes()).hasSize(DRAFTS.size()).allSatisfy(outcome ->
                assertThat(outcome.change()).isEqualTo(ArtifactOutcome.Change.UNCHANGED));
        assertThat(partial.warnings()).singleElement().satisfies(warning -> {
            assertThat(warning.code()).isEqualTo("TS0210016");
            assertThat(warning.params()).containsEntry("pipeline", "orders_pipeline")
                    .containsEntry("causeCode", "TS0480001");
        });
        assertThat(records(backing).get("snapshot_rows").schema()).containsKey("region");
        assertThat(records(backing).get("trimmed")).isEqualTo(original.get("trimmed"));
        assertThat(schemas.compare("orders_pipeline")).hasSize(NODES.size())
                .filteredOn(step -> step.step().equals("trimmed")).singleElement()
                .satisfies(step -> assertThat(step.columns()).anyMatch(DerivedSchemas.ColumnReport::drifted));

        var repaired = apply.apply("alice", DRAFTS);

        assertThat(repaired.warnings()).isEmpty();
        assertThat(records(backing)).hasSize(NODES.size());
        records(backing).forEach((node, record) -> {
            assertThat(record.schema()).containsKey("region");
            assertThat(backing.derivedSchemas().pinned("orders_pipeline", node)).contains(original.get(node));
        });
        assertThat(schemas.compare("orders_pipeline")).hasSize(NODES.size()).allSatisfy(step ->
                assertThat(step.columns()).isNotEmpty().noneMatch(DerivedSchemas.ColumnReport::drifted));
    }

    @ParameterizedTest
    @MethodSource("liveStates")
    void applyingWhileARunExistsWarnsWithoutMovingItsModelsOrBlockingOtherArtifacts(PipelineState state) {
        InMemoryStorePort store = new InMemoryStorePort();
        AuditGate audit = new AuditGate(record -> {}, Clock.systemUTC());
        StoreBackedDerivedSchemas schemas = new StoreBackedDerivedSchemas(store, audit);
        ApplyService apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit,
                store.schemas(), PlanAdvisories.none(), schemas);
        discover(store, false);
        apply.apply("alice", DRAFTS);
        OpenRingGenerations.forSources(store, "orders_src");
        new StoreBackedDagSource(store).dagFor("orders_pipeline");
        Map<String, DerivedSchema> original = records(store);
        store.state().create("orders_pipeline", StateJson.of(state), Instant.EPOCH);
        store.desired().save(new DesiredState("orders_pipeline", state, "revision"));
        discover(store, true);
        List<ArtifactDraft> changed = new ArrayList<>(DRAFTS);
        changed.set(1, new ArtifactDraft("views", DRAFTS.get(1).content().replace("uri: u", "uri: updated")));

        var result = apply.apply("alice", changed);

        assertThat(result.outcomes()).hasSize(3);
        assertThat(result.outcomes().get(1).change()).isEqualTo(ArtifactOutcome.Change.UPDATED);
        assertThat(((SourceResource) store.artifacts().get("views").orElseThrow()).config())
                .containsEntry("uri", "updated");
        assertThat(result.warnings()).singleElement().satisfies(warning -> {
            assertThat(warning.code()).isEqualTo("TS0210016");
            assertThat(warning.params()).containsEntry("pipeline", "orders_pipeline")
                    .containsEntry("causeCode", "TS0360027");
        });
        assertThat(records(store)).isEqualTo(original);
        original.forEach((node, record) ->
                assertThat(store.derivedSchemas().pinned("orders_pipeline", node)).contains(record));
    }

    private static Stream<PipelineState> liveStates() {
        return Stream.of(PipelineState.RUNNING, PipelineState.PAUSED);
    }

    @Test
    void apply_refreshes_a_joins_downstream_nodes_without_accepting_its_drift_baseline() {
        InMemoryStorePort store = new InMemoryStorePort();
        DslParser parser = new DslParser();
        DRAFTS.subList(0, 2).forEach(draft -> store.artifacts().save(parser.parse(draft.content())));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: customers_src
                connector: mysql
                config: { host: h }
                mode: cdc
                tables: [customers]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: joined
                source: [orders_src, customers_src]
                transforms:
                  - id: customer_orders
                    from: { o: orders, c: customers }
                    type: join
                    engine: builtin
                    sql: SELECT o.id AS order_id, c.name AS customer_name FROM o LEFT JOIN c ON o.id = c.id
                  - { id: positive_orders, from: customer_orders, type: filter, expr: "after.order_id > 0" }
                view:
                  id: joined_view
                  from: positive_orders
                  primary_key: order_id
                  storage: { warm: { collection: joined_view } }
                """));
        discover(store, false);
        store.schemas().save(new DiscoveredSourceModel("customers_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("customers", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("name", "varchar", TapstateType.STRING)), List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "orders_src", "customers_src");
        new StoreBackedDagSource(store).dagFor("joined");
        DerivedSchema baseline = store.derivedSchemas().latest("joined", "customer_orders").orElseThrow();
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 2L,
                new SourceModel(List.of(new SourceTable("orders", List.of(
                        new SourceField("id", "decimal", TapstateType.DECIMAL)), List.of("id"), List.of())))));
        StoreBackedDerivedSchemas schemas = new StoreBackedDerivedSchemas(store,
                new AuditGate(record -> {}, Clock.systemUTC()));

        schemas.derive("joined");

        assertThat(store.derivedSchemas().latest("joined", "customer_orders")).contains(baseline);
        for (String node : List.of("positive_orders", "joined_view")) {
            assertThat(store.derivedSchemas().latest("joined", node)).get()
                    .satisfies(recorded -> assertThat(recorded.schema()).containsEntry("order_id", "DECIMAL NULL"));
            assertThat(store.derivedSchemas().pinned("joined", node)).get()
                    .satisfies(recorded -> assertThat(recorded.schema()).containsEntry("order_id", "INT64 NULL"));
        }
        schemas.accept("alice", "joined");

        assertThat(store.derivedSchemas().latest("joined", "customer_orders")).get()
                .satisfies(recorded -> assertThat(recorded.schema()).containsEntry("order_id", "DECIMAL NULL"));
        assertThat(store.derivedSchemas().pinned("joined", "customer_orders")).contains(baseline);
        assertThat(schemas.compare("joined")).hasSize(5).allSatisfy(step ->
                assertThat(step.columns()).isNotEmpty().noneMatch(DerivedSchemas.ColumnReport::drifted));
    }

    @ParameterizedTest
    @MethodSource("undiscoveredSelections")
    void an_undiscovered_sibling_does_not_block_refresh_of_the_known_branch(List<TableRef> selection) {
        InMemoryStorePort store = new InMemoryStorePort();
        DslParser parser = new DslParser();
        DRAFTS.forEach(draft -> store.artifacts().save(parser.parse(draft.content()
                .replace("source: [orders_src]", "source: [orders_src, pending]")
                .replace("transforms:\n", "transforms:\n"
                        + "  - { id: pending_rows, from: pending, type: filter, expr: true }\n"
                        + "  - { id: all_tables, from: /.*orders/, type: union }\n"))));
        store.artifacts().save(new SourceResource("pending", null, "mongodb", Map.of("uri", "u"),
                SourceMode.CDC, selection, null, null));
        StoreBackedDerivedSchemas schemas = new StoreBackedDerivedSchemas(store,
                new AuditGate(record -> {}, Clock.systemUTC()));
        discover(store, false);
        schemas.derive("orders_pipeline");
        discover(store, true);

        schemas.derive("orders_pipeline");

        assertThat(records(store)).hasSize(NODES.size()).allSatisfy((node, recorded) ->
                assertThat(recorded.schema()).as("known branch %s", node).containsKey("region"));
        assertThat(store.derivedSchemas().latest("orders_pipeline", "pending_rows")).isEmpty();
        // The regex already matches the known table, but could also match an undiscovered one.
        // Recording that partial union would claim its input model was complete.
        assertThat(store.derivedSchemas().latest("orders_pipeline", "all_tables")).isEmpty();

        store.schemas().save(new DiscoveredSourceModel("pending", "mongodb", 1L,
                new SourceModel(List.of(new SourceTable("pending_orders", List.of(
                        new SourceField("pending_value", "varchar", TapstateType.STRING)), List.of(), List.of())))));
        schemas.derive("orders_pipeline");

        assertThat(store.derivedSchemas().latest("orders_pipeline", "pending_rows")).get()
                .satisfies(recorded -> assertThat(recorded.schema()).containsKey("pending_value"));
        assertThat(store.derivedSchemas().latest("orders_pipeline", "all_tables")).get()
                .satisfies(recorded -> assertThat(recorded.schema()).containsKeys("region", "pending_value"));
    }

    private static Stream<List<TableRef>> undiscoveredSelections() {
        return Stream.of(null, List.of(TableRef.literal("pending_orders")), List.of(TableRef.regex(".*")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicit_refresh_records_every_nodes_new_shape_without_moving_run_pins(boolean accept) {
        InMemoryStorePort store = new InMemoryStorePort();
        AuditGate audit = new AuditGate(record -> {}, Clock.systemUTC());
        StoreBackedDerivedSchemas schemas = new StoreBackedDerivedSchemas(store, audit);
        ApplyService apply = new ApplyService(TapstateCatalog::load, store.artifacts(), audit,
                store.schemas(), PlanAdvisories.none(), schemas);
        discover(store, false);
        apply.apply("alice", DRAFTS);
        OpenRingGenerations.forSources(store, "orders_src");
        new StoreBackedDagSource(store).dagFor("orders_pipeline");
        Map<String, DerivedSchema> original = records(store);

        discover(store, true);
        assertThat(records(store)).isEqualTo(original);
        refresh(accept, schemas, apply);

        Map<String, DerivedSchema> refreshed = records(store);
        original.forEach((node, previous) -> {
            DerivedSchema current = refreshed.get(node);
            assertThat(current.schema()).as("new columns at %s", node)
                    .containsEntry("region", "STRING NULL");
            assertThat(current.version()).as("one new version at %s", node)
                    .isEqualTo(previous.version() + 1);
            assertThat(current.statement()).isEqualTo(previous.statement());
            assertThat(current.derivedFrom()).isNotEqualTo(previous.derivedFrom());
            assertThat(store.derivedSchemas().pinned("orders_pipeline", node)).contains(previous);
        });
        assertThat(refreshed.get("orders_src.orders").schema()).containsKey("secret");
        assertThat(refreshed.get("snapshot_rows").schema()).containsKey("secret");
        for (String node : List.of("trimmed", "positive_id", "order_state")) {
            assertThat(refreshed.get(node).schema()).containsExactly(
                    Map.entry("id", "INT64 NULL"), Map.entry("region", "STRING NULL"));
        }
        assertThat(schemas.compare("orders_pipeline")).hasSize(NODES.size())
                .allSatisfy(step -> assertThat(step.columns()).isNotEmpty()
                        .noneMatch(DerivedSchemas.ColumnReport::drifted));

        refresh(accept, schemas, apply);
        assertThat(records(store)).isEqualTo(refreshed);
    }

    private static void refresh(boolean accept, StoreBackedDerivedSchemas schemas, ApplyService apply) {
        if (accept) {
            schemas.accept("alice", "orders_pipeline");
        } else {
            assertThat(apply.apply("alice", DRAFTS).outcomes())
                    .hasSize(DRAFTS.size())
                    .allSatisfy(outcome -> assertThat(outcome.change()).isEqualTo(ArtifactOutcome.Change.UNCHANGED));
        }
    }

    private static Map<String, DerivedSchema> records(InMemoryStorePort store) {
        Map<String, DerivedSchema> records = new LinkedHashMap<>();
        NODES.forEach(node -> records.put(node,
                store.derivedSchemas().latest("orders_pipeline", node).orElseThrow()));
        return records;
    }

    private static void discover(InMemoryStorePort store, boolean region) {
        List<SourceField> fields = new ArrayList<>(List.of(
                new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("secret", "varchar", TapstateType.STRING)));
        if (region) {
            fields.add(new SourceField("region", "varchar", TapstateType.STRING));
        }
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", region ? 2L : 1L,
                new SourceModel(List.of(new SourceTable("orders", fields, List.of("id"), List.of())))));
    }

    private static final List<String> NODES =
            List.of("orders_src.orders", "snapshot_rows", "trimmed", "positive_id", "order_state");

    private static final List<ArtifactDraft> DRAFTS = List.of(
            new ArtifactDraft("source", """
                    version: tapstate/v1
                    kind: source
                    id: orders_src
                    connector: mysql
                    config: { host: h }
                    mode: cdc
                    tables: [orders]
                    """),
            new ArtifactDraft("views", """
                    version: tapstate/v1
                    kind: source
                    id: views
                    connector: mongodb
                    config: { uri: u }
                    """),
            new ArtifactDraft("pipeline", """
                    version: tapstate/v1
                    kind: pipeline
                    id: orders_pipeline
                    source: [orders_src]
                    transforms:
                      - { id: snapshot_rows, from: orders, type: filter, expr: "op == 'r'" }
                      - { id: trimmed, from: snapshot_rows, type: map, fields: { secret: false } }
                      - { id: positive_id, from: trimmed, type: filter, expr: "after.id > 0" }
                    view:
                      id: order_state
                      from: positive_id
                      primary_key: id
                      storage: { warm: { collection: order_state } }
                    """));
}
