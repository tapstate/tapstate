package io.tapstate.app;

import com.hazelcast.function.SupplierEx;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.ParallelismBudget;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.SinkAckFactory;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StoreBackedDagSourceScopedModelTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster-a", 1, "cache-a", "p", 7);
    private static final WorkloadClaimFence ORIGINAL = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "p"), new WorkloadOwner("node-a", "boot-a"), 3, 0, 1);

    @Test
    void stoppedInferredRosterCanPlanFirstSelectionOnlyWithEveryOriginalReceipt() {
        var f = fixture(false);
        var parser = new io.tapstate.core.dsl.DslParser();
        var text = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                serve:
                  from: orders
                  sync:
                    - {id: first, source: dest}
                    - {id: peer, source: dest, rename: {prefix: copy_}}
                """;
        f.store.artifacts().save(parser.parse(text));
        var id = new SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var model = new SourceModel(List.of(new SourceTable("orders", List.of(id), List.of("id"), List.of())));
        f.store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1, model));
        var source = StoredArtifacts.requireSource(f.store.artifacts(), "src");
        var snapshot = SourceModelSnapshot.capture("p", List.of(source), f.store.schemas());
        var scope = new PipelineIntentScope("cluster-a", 1, "cache-a", "p", 1);
        var physical = TargetModelResolver.resolveAll(source, model).get("orders");
        var old = new ArrayList<SinkPreparationStore.Input>();
        for (var node : List.of("first", "peer")) {
            var table = node.equals("first") ? "orders" : "copy_orders";
            var target = new io.tapstate.spi.sink.TargetTable(table, physical.fields(), physical.indexes());
            old.add(new SinkPreparationStore.Input(new SinkPreparationStore.Key(scope,
                    io.tapstate.core.model.PipelineNode.Purpose.SYNC, node, table),
                    io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(target),
                    io.tapstate.core.model.OnFullLoad.APPEND, true));
        }
        var proposal = (PipelineResource) parser.parse(text.replace("id: first,", "id: first, match_fields: [id],"));
        var plan = f.source.stoppedSyncPlan(scope, snapshot, old.reversed(), proposal);
        assertThat(plan.streams()).singleElement().satisfies(stream -> {
            assertThat(stream.destinations()).hasSize(2);
            assertThat(stream.destinations()).allSatisfy(d -> assertThat(d.previous().key()).containsExactly("id"));
        });
        var result = plan.preparations();
        assertThat(result.getFirst()).isEqualTo(old.getLast());
        assertThat(result.getLast().matchFields()).containsExactly("id");
        assertThat(result.getLast().matchOriginHash()).isNotBlank();
        for (var partial : List.of(List.of(old.getFirst()), List.of(old.getFirst(), old.getFirst()))) {
            assertThatThrownBy(() -> f.source.stoppedSyncPlan(scope, snapshot, partial, proposal))
                    .isInstanceOf(TapstateException.class);
        }
        assertThat(f.views.models.latest("p", "orders")).isEmpty();
    }

    @Test
    void retainedSwitchRefusesNonUniqueMatchSelectionWhileUnchangedAndFreshGenerationsSucceed() {
        var f = fixture(false);
        var parser = new io.tapstate.core.dsl.DslParser();
        var template = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                serve:
                  from: orders
                  sync:
                    - {id: first, source: dest, on_full_load: clear%s}
                """;
        var id = new SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var customerId = new SourceField("customer_id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var model = new SourceModel(List.of(new SourceTable("orders", List.of(id, customerId),
                List.of("id"), List.of())));
        f.store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1, model));
        var source = StoredArtifacts.requireSource(f.store.artifacts(), "src");
        var snapshot = SourceModelSnapshot.capture("p", List.of(source), f.store.schemas());
        // Generation > 1 with on_full_load: clear routes through the retained switch planner.
        var scope = new PipelineIntentScope("cluster-a", 1, "cache-a", "p", 2);
        var physical = TargetModelResolver.resolveAll(source, model).get("orders");

        var inferredPipeline = (PipelineResource) parser.parse(template.formatted(""));
        var uniqueIdPipeline = (PipelineResource) parser.parse(template.formatted(", match_fields: [id]"));
        var nonUniquePipeline = (PipelineResource) parser.parse(template.formatted(", match_fields: [customer_id]"));

        // 1. Inferred -> unique succeeds, whereas inferred -> non-unique is refused with SYNC_MATCH_CHANGE_UNVERIFIED.
        f.store.artifacts().save(inferredPipeline);
        var inferredReceipt = new SinkPreparationStore.Input(
                new SinkPreparationStore.Key(scope, io.tapstate.core.model.PipelineNode.Purpose.SYNC, "first", "orders"),
                io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(
                        new io.tapstate.spi.sink.TargetTable("orders", physical.fields(), physical.indexes())),
                io.tapstate.core.model.OnFullLoad.CLEAR, true);
        var uniquePlan = f.source.stoppedSyncPlan(scope, snapshot, List.of(inferredReceipt), uniqueIdPipeline);
        assertThat(uniquePlan.preparations()).singleElement()
                .satisfies(input -> assertThat(input.matchFields()).containsExactly("id"));
        assertThatThrownBy(() -> f.source.stoppedSyncPlan(scope, snapshot, List.of(inferredReceipt), nonUniquePipeline))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                    assertThat(failure.args())
                            .containsEntry("pipeline", "p")
                            .containsEntry("node", "first")
                            .containsEntry("table", "orders");
                });

        // 2. Proven unique -> non-unique is refused with SYNC_MATCH_CHANGE_UNVERIFIED, while unique -> inferred succeeds.
        f.store.artifacts().save(uniqueIdPipeline);
        var uniqueReceipt = uniquePlan.preparations().getFirst();
        var uniqueToInferred = f.source.stoppedSyncPlan(scope, snapshot, List.of(uniqueReceipt), inferredPipeline);
        assertThat(uniqueToInferred.preparations()).singleElement()
                .satisfies(input -> assertThat(input.matchFields()).isEmpty());
        assertThatThrownBy(() -> f.source.stoppedSyncPlan(scope, snapshot, List.of(uniqueReceipt), nonUniquePipeline))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));

        // 3. Non-unique -> proven unique or inferred is refused with SYNC_MATCH_CHANGE_UNVERIFIED.
        f.store.artifacts().save(nonUniquePipeline);
        String nonUniqueHash = CanonicalHash.ofText(io.tapstate.core.common.JsonWriter.write(
                List.of("match-non-unique-v1", "first", "orders", List.of("customer_id"))));
        var nonUniqueTarget = new io.tapstate.spi.sink.TargetTable("orders", physical.fields(), physical.indexes(),
                null, List.of("customer_id"), nonUniqueHash, false, false);
        var nonUniqueReceipt = new SinkPreparationStore.Input(
                new SinkPreparationStore.Key(scope, io.tapstate.core.model.PipelineNode.Purpose.SYNC, "first", "orders"),
                io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(nonUniqueTarget),
                io.tapstate.core.model.OnFullLoad.CLEAR, true, List.of("customer_id"), nonUniqueHash);
        for (var candidate : List.of(uniqueIdPipeline, inferredPipeline)) {
            assertThatThrownBy(() -> f.source.stoppedSyncPlan(scope, snapshot, List.of(nonUniqueReceipt), candidate))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
        }

        // 4. Unchanged non-unique stop/start keeps the original receipt without triggering a switch,
        // and a fresh generation with no retained receipts plans the non-unique pipeline cleanly.
        NativePipelineRecovery.requireOriginalMatchFields(nonUniquePipeline, List.of(nonUniqueReceipt));
        var freshRoster = prepareNativeRoster(f, nonUniquePipeline, mock(RequiredNoteStore.class));
        assertThat(freshRoster.sourceModels()).isPresent();
        assertThat(f.views.targetRosters.getLast()).singleElement()
                .satisfies(input -> {
                    assertThat(input.matchFields()).containsExactly("customer_id");
                    assertThat(input.matchOriginHash()).isEqualTo(nonUniqueHash);
                });

        // 5. Stopped Nest candidate also refuses switching to a non-unique match selection.
        var nestText = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}, {id: customers_src, srs: true}]
                transforms:
                  - id: nested
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed:
                        - from: c
                          on: {id: customer_id}
                          as: object
                          path: customer
                serve:
                  from: nested
                  sync:
                    - {id: first, source: dest%s}
                """;
        var nestInferred = (PipelineResource) parser.parse(nestText.formatted(""));
        f.store.artifacts().save(nestInferred);
        f.views.targetRosters.clear();
        f.views.current.set(ORIGINAL);
        var nestModels = prepareNativeRoster(f, nestInferred, mock(RequiredNoteStore.class)).sourceModels().orElseThrow();
        var nestReceipts = f.views.targetRosters.getFirst();
        var positions = mock(StoppedWriterCoverage.class);
        var point = new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1, 8), "cut");
        when(positions.confirmed("src", "orders")).thenReturn(point);
        when(positions.confirmed("customers_src", "customers")).thenReturn(point);
        var nestOriginal = f.source.stoppedNestOutputs(SCOPE, nestInferred, nestModels, nestReceipts, "default", positions);
        var nestNonUnique = (PipelineResource) parser.parse(nestText.formatted(", match_fields: [customer_id]"));
        assertThatThrownBy(() -> f.source.stoppedNestCandidate(nestOriginal, nestModels, nestNonUnique))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
    }

    @Test
    void stoppedSyncTargetVerificationRefusesNonUniqueCandidateEvenWithPhysicalUniqueIndex() {
        var fields = List.of(
                new io.tapstate.spi.sink.TargetField("id", "BIGINT", true, io.tapstate.core.common.TapstateType.INT64),
                new io.tapstate.spi.sink.TargetField("order_no", "VARCHAR", false, io.tapstate.core.common.TapstateType.STRING),
                new io.tapstate.spi.sink.TargetField("customer_id", "BIGINT", false, io.tapstate.core.common.TapstateType.INT64));
        var previous = new StoppedKeyPairs.Identity("first", "orders", List.of("order_no"), List.of());
        var nonUniqueTarget = new io.tapstate.spi.sink.TargetTable("orders", fields, List.of(), null,
                List.of("customer_id"), "hash", false, false);
        var nonUniqueDestination = new StoppedSyncTargets.Destination(previous, nonUniqueTarget);

        // Refuses non-unique candidates before opening a connector or inspecting indexes.
        assertThatThrownBy(() -> nonUniqueDestination.requireIndexes("p", null, null, () -> {}, null))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                    assertThat(failure.args())
                            .containsEntry("pipeline", "p")
                            .containsEntry("node", "first")
                            .containsEntry("table", "orders");
                });

        // Refuses both when no unique index exists on customer_id and when a physical unique index does exist.
        var withoutCustomerUnique = new io.tapstate.spi.sink.TargetKeyConstraints(
                List.of(List.of("id"), List.of("order_no")), true, false,
                Map.of("id", io.tapstate.core.common.TapstateType.INT64,
                        "order_no", io.tapstate.core.common.TapstateType.STRING,
                        "customer_id", io.tapstate.core.common.TapstateType.INT64), true);
        var withCustomerUnique = new io.tapstate.spi.sink.TargetKeyConstraints(
                List.of(List.of("id"), List.of("order_no"), List.of("customer_id")), true, false,
                Map.of("id", io.tapstate.core.common.TapstateType.INT64,
                        "order_no", io.tapstate.core.common.TapstateType.STRING,
                        "customer_id", io.tapstate.core.common.TapstateType.INT64), true);
        for (var facts : List.of(withoutCustomerUnique, withCustomerUnique)) {
            assertThatThrownBy(() -> nonUniqueDestination.verifyUniqueIndexes("p", facts))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
        }

        // Proven-unique and inferred candidates still verify against physical unique indexes via COORDINATED_UNIQUE.
        var uniqueTarget = new io.tapstate.spi.sink.TargetTable("orders", fields, List.of(), null,
                List.of("id"), "hash", true, false);
        var uniqueDestination = new StoppedSyncTargets.Destination(previous, uniqueTarget);
        uniqueDestination.verifyUniqueIndexes("p", withoutCustomerUnique);

        var inferredTarget = new io.tapstate.spi.sink.TargetTable("orders", fields, List.of());
        var inferredDestination = new StoppedSyncTargets.Destination(previous, inferredTarget);
        inferredDestination.verifyUniqueIndexes("p", withoutCustomerUnique);

        var missingIdUnique = new io.tapstate.spi.sink.TargetKeyConstraints(
                List.of(List.of("order_no")), true, false,
                Map.of("id", io.tapstate.core.common.TapstateType.INT64,
                        "order_no", io.tapstate.core.common.TapstateType.STRING), true);
        assertThatThrownBy(() -> uniqueDestination.verifyUniqueIndexes("p", missingIdUnique))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.runtime.engine.EngineError.TARGET_KEY_ORDER_UNKNOWN));
    }

    @Test
    void publicationUsesCapturedModelsAndLeavesOnlyTheMissingBranchUnresolved() {
        var f = fixture(false);
        var pending = new SourceResource("pending", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("pending_orders")), null, null);
        var old = f.pipeline;
        var transforms = new ArrayList<>(old.transforms());
        transforms.add(io.tapstate.core.model.Step.inline("waiting",
                io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("pending.pending_orders")),
                new io.tapstate.core.model.TransformBody.Filter("true"), null));
        var pipeline = new PipelineResource("p", null,
                List.of(io.tapstate.core.model.SourceRef.bare("src"), io.tapstate.core.model.SourceRef.bare("pending")),
                transforms, null, old.serve(), null, null);
        var definitions = new java.util.LinkedHashMap<String, io.tapstate.core.model.Resource>();
        f.store.artifacts().list().forEach(resource -> definitions.put(resource.id(), resource));
        definitions.put("p", pipeline);
        definitions.put("pending", pending);
        var captured = new io.tapstate.control.core.SchemaDerivation.PublishedInputs(definitions,
                Map.of("src", f.store.schemas().get("src"), "pending", Optional.empty()), Optional.empty());
        var guarded = mock(StorePort.class, org.mockito.AdditionalAnswers.delegatesTo(f.store));
        org.mockito.Mockito.doThrow(new AssertionError("publication must use captured source models")).when(guarded).schemas();
        var source = new StoreBackedDagSource(guarded, f.source.sinkWriterBinder());

        source.recordPublishedModels("p", captured, f.views.models);

        assertThat(f.views.models.latest("p", "original_step")).get()
                .satisfies(model -> assertThat(model.schema()).containsOnlyKeys("id", "customer_ref"));
        assertThat(f.views.models.latest("p", "waiting")).isEmpty();
        assertThat(f.views.models.latest("p", "pending.pending_orders")).isEmpty();
        assertThat(f.store.derivedSchemas().latest("p", "original_step")).isEmpty();
        org.mockito.Mockito.verify(guarded, org.mockito.Mockito.never()).schemas();
    }

    @Test
    void publicationRefreshesSupportedBranchesOfAStoredJoinThatReadsAStep() {
        var f = fixture(true);
        var supportedJoin = (Step.Inline) f.pipeline.transforms().getFirst();
        var filtered = Step.inline("filtered", FromClause.list(FromRef.literal("src.orders")),
                new TransformBody.Filter("true"), null);
        var legacyJoin = Step.inline("legacy_join", FromClause.aliases(Map.of(
                "o", FromRef.literal("filtered"), "c", FromRef.literal("customers"))), supportedJoin.body(), null);
        var dependent = Step.inline("legacy_dependent", FromClause.list(FromRef.literal("legacy_join")),
                new TransformBody.Filter("true"), null);
        var transforms = new ArrayList<>(f.pipeline.transforms());
        transforms.addAll(List.of(filtered, legacyJoin, dependent));
        var stored = new PipelineResource("p", null, f.pipeline.sources(), transforms,
                null, f.pipeline.serve(), null, null);
        f.store.artifacts().save(stored);
        var definitions = new LinkedHashMap<String, io.tapstate.core.model.Resource>();
        f.store.artifacts().list().forEach(resource -> definitions.put(resource.id(), resource));
        var captured = new io.tapstate.control.core.SchemaDerivation.PublishedInputs(definitions,
                Map.of("src", f.store.schemas().get("src"), "customers_src", f.store.schemas().get("customers_src")),
                Optional.empty());

        f.source.recordPublishedModels("p", captured, f.store.derivedSchemas());

        assertThat(f.store.derivedSchemas().latest("p", "filtered")).get()
                .satisfies(model -> assertThat(model.schema()).containsOnlyKeys("id", "customer_ref"));
        assertThat(f.store.derivedSchemas().latest("p", "after_join")).get()
                .satisfies(model -> assertThat(model.schema()).containsOnlyKeys("order_id", "customer_name"));
        assertThat(f.store.derivedSchemas().latest("p", "legacy_join")).isEmpty();
        assertThat(f.store.derivedSchemas().latest("p", "legacy_dependent")).isEmpty();
        assertThatThrownBy(() -> f.source.prepareStart("p", "default").plan().build(new ExecutionFence(SCOPE, advance(1))))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ActuationError.JOIN_INPUT_NOT_A_TABLE);
                    assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                            Map.of("step", "legacy_join", "alias", "o", "ref", "filtered"));
                });
    }

    @Test void actualSourceJoinStepRecordsAndPinsUseOnlyTheAdvancedOriginalPass() {
        var f = fixture(true); var pass = f.pass(() -> {});
        f.store.derivedSchemas().record("p", "widen", Map.of("legacy_only", "INT"), "legacy", "legacy", "legacy");
        var prepared = f.source.prepareStart(pass, "default");
        assertThat(f.views.writes).isEmpty();
        WorkloadClaimFence next = advance(1); f.views.current.set(next); pass.advanced(next);
        bindCapturedSources(prepared,pass); prepared.plan().build(new ExecutionFence(SCOPE,advance(1)));
        assertThat(f.views.writes).isNotEmpty().containsOnly(next);
        assertThat(f.views.scopes).containsOnly(SCOPE);
        assertThat(f.views.models.latest("p", "src.orders")).isPresent();
        assertThat(f.views.models.pinned("p", "widen")).isPresent();
        assertThat(f.views.models.pinned("p", "after_join")).isPresent();
        assertThat(f.views.models.latest("p", "widen").orElseThrow().schema()).containsOnlyKeys("order_id", "customer_name");
        assertThat(f.store.derivedSchemas().latest("p", "widen").orElseThrow().schema()).containsOnlyKeys("legacy_only");
        assertThat(f.store.derivedSchemas().latest("p", "src.orders")).isEmpty();
        assertThat(f.store.derivedSchemas().pinned("p", "widen")).isEmpty();
    }

    @Test void connectorReadinessUsesTheValidatedCapturedSinkSetOnce() {
        var f = fixture(false);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var selected = new AtomicReference<java.util.Set<String>>();
        var prepared = f.source.prepareStart(f.pass(() -> {}), "default", (connectors, hashes) -> {
            calls.incrementAndGet();
            selected.set(connectors);
            assertThat(connectors).containsExactly("mongodb");
            assertThat(hashes).isEmpty();
            assertThat(f.views.writes).isEmpty();
            f.store.artifacts().save(new SourceResource("dest", null, "replacement", Map.of(),
                    null, null, null, null));
        });
        assertThat(calls).hasValue(1);
        assertThat(prepared.sinkConnectors().values()).containsExactlyElementsOf(selected.get());
        assertThat(prepared.artifactSnapshot().orElseThrow().get("dest")).get()
                .isInstanceOfSatisfying(SourceResource.class, target -> assertThat(target.connector()).isEqualTo("mongodb"));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aScopedJoinPlansCapacityBeforeAllocatingExecutionOrWritingModels(boolean captureBoundKnown) {
        var f = fixture(true);
        var pass = f.pass(() -> {});
        var bound = captureBoundKnown ? java.util.OptionalLong.of(1000) : java.util.OptionalLong.empty();
        var source = f.source.withCapacitySizing(new DagCapacityInspection.Sizing(4, 16, 32, bound));

        var planned = source.prepareStart(pass, "default").plan();

        if (captureBoundKnown) {
            assertThat(planned.capacityDemand()).hasValueSatisfying(demand -> {
                assertThat(demand.processors()).isGreaterThan(0);
                assertThat(demand.connectorInstances()).isGreaterThan(0);
                assertThat(demand.edgeQueueRecords()).isGreaterThan(0);
            });
        } else {
            assertThat(planned.capacityDemand()).isEmpty();
        }
        assertThat(pass.claim()).isEqualTo(advance(0));
        assertThat(f.views.writes).isEmpty();
    }

    @Test void aReplacedDefinitionCannotDispatchConnectorReadiness() {
        var f = fixture(false);
        var pass = f.pass(() -> {});
        f.store.artifacts().save(pipeline(false, "replacement"));
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        assertThatThrownBy(() -> f.source.prepareStart(pass, "default", (connectors, hashes) -> calls.incrementAndGet()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(calls).hasValue(0);
    }

    @Test void aSourceVersionConflictRequiresProofOfTheUnstartedClearSuccessor() {
        var f = fixture(false);
        var pass = f.pass(() -> {});
        var port = mock(ThreeLayerStorePort.class);
        when(port.artifacts()).thenReturn(f.store.artifacts());
        when(port.startSchemas()).thenReturn(f.store.schemas());
        when(port.forPass(pass)).thenReturn(port);
        when(port.isUnstartedClearSuccessor()).thenReturn(true, false);
        var changed = new PipelineCachePreparations.BoundSourceRevisionChanged(SCOPE.pipelineId(),
                CanonicalHash.ofText("original-source"), CanonicalHash.ofText("edited-source"));
        var source = StoreBackedDagSource.scopedRoot(port, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false, () -> List.of(ORIGINAL.owner().nodeId()), ParallelismBudget.DEFAULTS,
                mock(RequiredNoteStore.class), mock(ConnectorProvisioner.class), f.store.artifacts(), ignored -> false,
                (fence, epochs) -> SinkAckFactory.NONE, (scopePass, snapshot, models) -> { throw changed; });
        assertThatThrownBy(() -> source.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARED_PIPELINE_START_VERSION_CONFLICT);
                    assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                            Map.of("pipeline", SCOPE.pipelineId(), "requested", changed.requested(), "latest", changed.latest()));
                });
        assertThatThrownBy(() -> source.prepareStart(pass, "default")).isSameAs(changed);
    }

    @Test void theReadinessOverloadPreservesExistingScopedDagImplementations() {
        var f = fixture(false);
        var pass = f.pass(() -> {});
        var prepared = f.source.prepareStart(pass, "default");
        var legacy = org.mockito.Mockito.mock(DagSource.class, org.mockito.Mockito.CALLS_REAL_METHODS);
        org.mockito.Mockito.doReturn(prepared).when(legacy).prepareStart(pass, "default");
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        assertThat(legacy.prepareStart(pass, "default", (connectors, hashes) -> {
            calls.incrementAndGet();
            assertThat(connectors).containsExactly("mongodb");
            assertThat(hashes).isEqualTo(prepared.connectorHashes());
        })).isSameAs(prepared);
        assertThat(calls).hasValue(1);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "1, snapshot_and_cdc, append, append, true",
            "2, snapshot_and_cdc, clear, clear, true",
            "3, snapshot_only, clear, clear, true",
            "2, snapshot_and_cdc, clear, append, false",
            "2, snapshot_and_cdc, append, clear, false",
            "2, cdc_only, clear, clear, false"
    })
    void twoRenamedTargetsUseTheValidatedStreamWithoutASecondTerminalWalk(
            long generation, String mode, String firstPolicy, String secondPolicy, boolean admitted) {
        var f = fixture(false);
        var id = new SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        f.store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1,
                new SourceModel(List.of(new SourceTable("orders", List.of(id), List.of("id"), List.of())))));
        var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                settings: {read_mode: %s}
                transforms:
                  - {id: projected, from: orders, type: map, fields: {number: "$id"}}
                serve:
                  from: projected
                  sync:
                    - {id: first, source: dest, rename: {prefix: live_}, match_fields: [number], on_full_load: %s}
                    - {id: second, source: dest, rename: {prefix: copy_}, match_fields_by_table: {copy_orders: [number]}, on_full_load: %s}
                """.formatted(mode, firstPolicy, secondPolicy));
        f.store.artifacts().save(pipeline);
        var pass = mock(PipelineConvergencePass.class);
        var scope = new PipelineIntentScope("cluster-a", 1, "cache-a", "p", generation);
        when(pass.scope()).thenReturn(scope);
        when(pass.intent()).thenReturn(new PipelineIntentSnapshot(scope, 1,
                new DesiredState("p", PipelineState.RUNNING, CanonicalHash.of(pipeline))));
        when(pass.derivedSchemas()).thenReturn(f.views.models);
        if (!admitted) {
            assertThatThrownBy(() -> f.source.prepareStart(pass, "default"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ActuationError.SYNC_MATCH_PLAN_UNVERIFIED));
            assertThat(f.views.models.latest("p", "projected")).isEmpty();
            return;
        }
        try (var models = org.mockito.Mockito.mockStatic(NodeModelDerivation.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
            f.source.prepareStart(pass, "default").plan();
            models.verify(() -> NodeModelDerivation.prepareEdit(org.mockito.ArgumentMatchers.any(),
                    org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()), org.mockito.Mockito.times(1));
            models.verify(() -> NodeModelDerivation.prepareStreams(org.mockito.ArgumentMatchers.any(),
                    org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()), org.mockito.Mockito.never());
        }
        assertThat(f.views.models.pinned("p", "projected")).isPresent();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "old_orders, new_orders",
            "new_orders, unchanged",
            "new_orders+retired_orders, retired_orders"
    })
    void renamedPhysicalTargetCannotInheritAnUnverifiedDefault(String originalTables, String outcome) {
        var f = fixture(false);
        var id = new SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        f.store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1,
                new SourceModel(List.of(new SourceTable("orders", List.of(id), List.of("id"), List.of())))));
        var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                serve:
                  from: orders
                  sync:
                    - {id: first, source: dest, rename: {prefix: new_}, match_fields: [id], on_full_load: clear}
                """);
        f.store.artifacts().save(pipeline);
        var pass = new Fixture(f.store, pipeline, f.source, f.views).pass(() -> {});
        var old = java.util.Arrays.stream(originalTables.split("[+]"))
                .map(table -> new SinkPreparationStore.Key(SCOPE, io.tapstate.core.model.PipelineNode.Purpose.SYNC, "first", table))
                .map(key -> new SinkPreparationStore.Input(key, "a".repeat(64), io.tapstate.core.model.OnFullLoad.CLEAR, true, List.of("id"),
                        CanonicalHash.ofText(io.tapstate.core.common.JsonWriter.write(
                                List.of("match-origin-v1", List.of(List.of("src", "src", "orders", "id")))))))
                .toList();
        var source = StoreBackedDagSource.scopedRoot(f.store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false, () -> List.of(ORIGINAL.owner().nodeId()), ParallelismBudget.DEFAULTS,
                mock(RequiredNoteStore.class), mock(ConnectorProvisioner.class), f.store.artifacts(), ignored -> false,
                (fence, epochs) -> SinkAckFactory.NONE, (scopePass, snapshot, models) -> {
                    NativePipelineRecovery.requireOriginalMatchFields(pipeline, old);
                    return new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), models, old);
                });
        if (outcome.equals("unchanged")) {
            source.prepareStart(pass, "default");
            return;
        }
        assertThatThrownBy(() -> source.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).as("%s", failure.args()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                    assertThat(failure.args()).containsEntry("table", outcome);
                });
        assertThat(f.views.writes).isEmpty();
    }

    @Test void startRetainsTheDefinitionCapturedBeforeAnotherApply() {
        var f = fixture(false); var pass = f.pass(() -> {});
        var prepared = f.source.prepareStart(pass, "default");
        f.store.artifacts().save(pipeline(false, "newer_step"));
        f.views.current.set(advance(1)); pass.advanced(advance(1));
        prepared.plan();
        assertThat(f.views.models.pinned("p", "original_step")).isPresent();
        assertThat(f.views.models.latest("p", "newer_step")).isEmpty();
        assertThat(prepared.artifactSnapshot().orElseThrow().get("p")).contains(f.pipeline);
    }

    @Test void discoveryChosenAtPreparationCannotChangeWhileTheOriginalExecutionIsBeingAllocated() {
        var f = fixture(false); var pass = f.pass(() -> {});
        var prepared = f.source.prepareStart(pass,"default");
        f.store.schemas().save(new DiscoveredSourceModel("src","mysql",1,new SourceModel(List.of(new SourceTable("orders",
                List.of(new SourceField("replacement","INT")),List.of("replacement"),List.of())))));
        var advanced = advance(1); f.views.current.set(advanced); pass.advanced(advanced);
        bindCapturedSources(prepared,pass); prepared.plan().build(new ExecutionFence(SCOPE,advance(1)));
        assertThat(f.views.models.latest("p","src.orders").orElseThrow().schema()).containsOnlyKeys("id","customer_ref");
        assertThat(f.store.schemas().get("src").orElseThrow().model().tables().getFirst().primaryKey()).containsExactly("replacement");
    }

    @Test void aPassWhoseRequestedDefinitionIsAlreadyReplacedNeverRecordsNewerModels() {
        var f = fixture(false); var pass = f.pass(() -> {});
        f.store.artifacts().save(pipeline(false, "newer_step"));
        assertThatThrownBy(() -> f.source.prepareStart(pass, "default")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(f.views.writes).isEmpty(); assertThat(f.views.scopes).isEmpty();
        assertThat(f.store.derivedSchemas().latest("p", "newer_step")).isEmpty();
    }

    @Test void anExpiredPreparationCannotAdoptAnotherPassClaimWhenPlanningFinallyRuns() {
        var f = fixture(false); var pass = f.pass(() -> {});
        var prepared = f.source.prepareStart(pass, "default");
        f.views.current.set(advance(2));
        assertThatThrownBy(prepared::plan).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(f.views.writes).containsExactly(ORIGINAL);
        assertThat(f.views.models.latest("p", "src.orders")).isEmpty();
    }

    @Test void theOriginalLifecycleGuardAlsoProtectsDeferredModelWrites() {
        var f = fixture(false); var active = new AtomicBoolean(true);
        var pass = f.pass(() -> { if (!active.get()) throw fenced(); });
        var prepared = f.source.prepareStart(pass, "default"); active.set(false);
        assertThatThrownBy(prepared::plan).isInstanceOf(TapstateException.class);
        assertThat(f.views.writes).isEmpty();
    }

    @Test void anUnscopedDagStandInNeverReceivesAFallbackFromTheScopedEntry() {
        var f = fixture(false);
        DagSource unknown = new DagSource() {
            @Override public com.hazelcast.jet.core.DAG dagFor(String id) { throw new AssertionError("bare Pipeline id fallback"); }
            @Override public NestCapacity capacityOf(String id) { throw new AssertionError("bare capacity fallback"); }
            @Override public List<io.tapstate.core.lifecycle.PipelineStateHolding> stateHeldBy(String id) { throw new AssertionError("bare state fallback"); }
        };
        assertThatThrownBy(() -> unknown.prepareStart(f.pass(() -> {}), "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
    }

    @Test void nestedLiteralValuesRemainFrozenAgainstInputAndReturnedSnapshotMutation() {
        var f = fixture(false); var values = new ArrayList<>(List.of("original"));
        var body = new io.tapstate.core.model.TransformBody.MapProjection(Map.of("payload", io.tapstate.core.model.FieldRule.literal(values)));
        var original = new PipelineResource("p", null, f.pipeline.sources(), List.of(io.tapstate.core.model.Step.inline("original_step",
                io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("src")), body, null)), null, f.pipeline.serve(), null, null);
        f.store.artifacts().save(original); var mutable = new Fixture(f.store, original, f.source, f.views);
        String expected = CanonicalHash.of(original);
        var prepared = f.source.prepareStart(mutable.pass(() -> {}), "default");
        values.add("changed-input");
        PipelineResource exposed = (PipelineResource) prepared.artifactSnapshot().orElseThrow().get("p").orElseThrow();
        var projection = (io.tapstate.core.model.TransformBody.MapProjection) ((io.tapstate.core.model.Step.Inline) exposed.transforms().getFirst()).body();
        Object value = ((io.tapstate.core.model.FieldRule.Literal) projection.fields().get("payload")).value();
        @SuppressWarnings("unchecked") var exposedValues = (List<Object>) value;
        try { exposedValues.add("changed-result"); } catch (UnsupportedOperationException immutable) { /* A detached or immutable result is safe. */ }
        assertThat(CanonicalHash.of(prepared.artifactSnapshot().orElseThrow().get("p").orElseThrow())).isEqualTo(expected);
        assertThat(CanonicalHash.of(prepared.artifactSnapshot().orElseThrow().list().stream().filter(row -> row.id().equals("p")).findFirst().orElseThrow())).isEqualTo(expected);
        prepared.plan();
        assertThat(f.views.models.latest("p", "original_step")).isPresent();
    }

    @Test void nestedConnectionConfigPassedToTheRealBinderIsFrozenAndNeverExposesItsStoredTree() {
        var f = fixture(false); var nested = new java.util.LinkedHashMap<String, Object>(Map.of("label", "original"));
        f.store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u", "extra", nested), null, null, null, null));
        var bound = new ArrayList<Map<String, Object>>();
        StoreBackedDagSource.SinkWriterBinder binder = (connector, settings, mode, ddl, target, node) -> {
            bound.add(settings); return (SupplierEx<SinkWriter>) () -> null;
        };
        var source = new StoreBackedDagSource(f.store, binder);
        var pass = f.pass(() -> {});
        var prepared = source.prepareStart(pass,"default"); nested.put("label","changed-input");
        f.views.current.set(advance(1)); pass.advanced(advance(1));
        SourceResource exposed = (SourceResource) prepared.artifactSnapshot().orElseThrow().list().stream().filter(row -> row.id().equals("dest")).findFirst().orElseThrow();
        @SuppressWarnings("unchecked") var extra = (Map<String, Object>) exposed.config().get("extra");
        try { extra.put("label", "changed-result"); } catch (UnsupportedOperationException immutable) { /* A detached or immutable result is safe. */ }
        bindCapturedSources(prepared,pass); prepared.plan().build(new ExecutionFence(SCOPE,advance(1)));
        assertThat(bound).isNotEmpty(); assertThat(bound.getLast()).containsEntry("extra", Map.of("label", "original"));
    }

    @Test void actualScopedNestUsesItsCapturedTypedPlanAndOriginalShapeClaimWithoutLegacyLocations() {
        var f = nestFixture(); var pass = f.pass(() -> {}); var prepared = f.source.prepareStart(pass,"cache");
        var plan = prepared.operatorPlan().orElseThrow();
        assertThat(prepared.capacity().mapDatabases()).isEmpty(); assertThat(prepared.stateLocations()).isEmpty();
        assertThat(plan.placements()).hasSize(4).allMatch(p -> p.database().equals("extra-cache"));
        assertThat(plan.nests().get("doc").shape()).containsExactlyInAnyOrder("[]","[\"customer\"]");
        assertThat(f.views.writes).isEmpty(); assertThat(f.views.shapes).isEmpty();
        var advanced = advance(1); f.views.current.set(advanced); pass.advanced(advanced);
        f.store.artifacts().save(pipeline(false,"later"));
        var planned = prepared.plan();
        assertThatThrownBy(() -> planned.build(new ExecutionFence("p",3,1))).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(f.views.shapes).isEmpty();
        bindCapturedSources(prepared,pass); var built = planned.build(new ExecutionFence(SCOPE,advanced));
        var vertices = new ArrayList<String>(); built.dag().forEach(vertex -> vertices.add(vertex.getName()));
        assertThat(vertices).contains("nest:doc");
        assertThat(f.views.shapes).containsEntry("extra-cache/doc",plan.nests().get("doc").shape());
        assertThat(f.views.writes).containsOnly(advanced);
        assertThat(f.views.scopes).containsOnly(SCOPE);
    }

    @Test void anOperatorCandidateCannotBeBuiltBeforeItsOriginalExecutionWasAllocated() {
        var f = nestFixture(); var pass = f.pass(() -> {}); var planned = f.source.prepareStart(pass,"cache").plan();
        assertThatThrownBy(() -> planned.build(new ExecutionFence(SCOPE,advance(1))))
                .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(f.views.shapes).isEmpty();
    }

    @Test void keylessJoinDimensionsStillHaveTheirOwnTypedMirrorAndReverseIndex() {
        var f = fixture(true);
        f.store.schemas().save(new DiscoveredSourceModel("customers_src","mysql",1,new SourceModel(List.of(new SourceTable("customers",
                List.of(new SourceField("id","INT"),new SourceField("name","VARCHAR")),List.of(),List.of())))));
        var prepared = f.source.prepareStart(f.pass(() -> {}),"cache");
        assertThat(prepared.operatorPlan().orElseThrow().placements()).contains(
                io.tapstate.runtime.engine.OperatorMapCoordinates.join(SCOPE,"cache","widen",OperatorPlacement.Resource.JOIN_DIMENSIONS,"c"),
                io.tapstate.runtime.engine.OperatorMapCoordinates.join(SCOPE,"cache","widen",OperatorPlacement.Resource.JOIN_INDEXES,"c"));
        var plan = prepared.operatorPlan().orElseThrow(); var manifest = plan.bind(new ExecutionFence(SCOPE,advance(1)));
        var config = new com.hazelcast.config.Config().setClusterName("keyless-join-"+java.util.UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled","false"); config.setProperty("hazelcast.shutdownhook.enabled","false");
        config.setProperty("hazelcast.logging.type","none"); config.setProperty("hazelcast.operation.thread.count","2");
        config.setProperty("hazelcast.operation.generic.thread.count","2"); config.setProperty("hazelcast.io.input.thread.count","1");
        config.setProperty("hazelcast.io.output.thread.count","1");
        var network = config.getNetworkConfig(); network.setPort(0).setPortAutoIncrement(false);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var join = network.getJoin(); join.getMulticastConfig().setEnabled(false); join.getTcpIpConfig().setEnabled(false); join.getAutoDetectionConfig().setEnabled(false);
        plan.configurations(null).forEach(config::addMapConfig);
        var member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
        try (var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member,(binding,active) -> f.store.keyedState())) {
            registry.install(manifest.bindings());
            var stores = io.tapstate.runtime.engine.join.JoinStoresBinding.onTheCluster(manifest).bind(member,"p","widen");
            stores.putDimensionRow("c","d",Map.of("id",1,"name","customer")); stores.indexAdd("c","d","fact-1");
            assertThat(stores.dimensionRow("c","d")).containsEntry("name","customer");
            assertThat(stores.indexPage("c","d",0)).containsExactly("fact-1");
            for (var binding : manifest.bindings()) member.getMap(binding.mapName()).evictAll();
            assertThat(stores.dimensionRow("c","d")).containsEntry("name","customer");
            assertThat(stores.indexPage("c","d",0)).containsExactly("fact-1");
        } finally { member.shutdown(); }
    }

    @Test void aLateDrawCannotBorrowTheNextExecutionClaimFromItsMutablePassForShapePublication() {
        var f = nestFixture(); var originalPass = new AtomicReference<PipelineConvergencePass>();
        var guardCalls = new java.util.concurrent.atomic.AtomicInteger(); var drawing = new AtomicBoolean();
        var pass = f.pass(() -> {
            if (drawing.get() && guardCalls.incrementAndGet() == 2) {
                f.views.current.set(advance(2)); originalPass.get().advanced(advance(2));
            }
        });
        originalPass.set(pass);
        var prepared = f.source.prepareStart(pass,"cache"); f.views.current.set(advance(1)); pass.advanced(advance(1));
        var planned = prepared.plan(); drawing.set(true);
        assertThatThrownBy(() -> planned.build(new ExecutionFence(SCOPE,advance(1))))
                .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(pass.claim()).isEqualTo(advance(2));
        assertThat(f.views.shapes).isEmpty(); assertThat(f.views.writes).doesNotContain(advance(2));
    }

    @Test void scopedTopologyNeverConsultsLegacyMetaKeyedStateOrOperatorStores() {
        var f = nestFixture();
        var guarded = org.mockito.Mockito.mock(StorePort.class,org.mockito.AdditionalAnswers.delegatesTo(f.store));
        org.mockito.Mockito.doThrow(new AssertionError("legacy SRS meta must not serve a scoped run")).when(guarded).meta();
        org.mockito.Mockito.doThrow(new AssertionError("legacy state must not serve a scoped run")).when(guarded).keyedState();
        org.mockito.Mockito.doThrow(new AssertionError("legacy operator routes must not serve a scoped run")).when(guarded).operatorStateStores();
        org.mockito.Mockito.doThrow(new AssertionError("unscoped derivations must not be opened before a scoped pass")).when(guarded).derivedSchemas();
        var source = new StoreBackedDagSource(guarded,f.source.sinkWriterBinder()); var pass = f.pass(() -> {});
        var prepared = source.prepareStart(pass,"cache"); f.views.current.set(advance(1)); pass.advanced(advance(1));
        bindCapturedSources(prepared,pass); assertThat(prepared.plan().build(new ExecutionFence(SCOPE,advance(1))).dag()).isNotNull();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).meta();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).keyedState();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).operatorStateStores();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).derivedSchemas();
    }

    @Test void aScopedBoundedSourceUsesItsAssignedOrderWithoutLegacyStateOrSrsProgress() {
        var f=fixture(false); var old=f.pipeline;
        var bounded=new PipelineResource(old.id(),old.metadata(),old.sources(),old.transforms(),old.view(),old.serve(),
                new io.tapstate.core.model.Settings(null,null,null,null,io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY,null),old.experimental());
        f.store.artifacts().save(bounded); var guarded=org.mockito.Mockito.spy(f.store);
        org.mockito.Mockito.doThrow(new AssertionError("bounded capture cannot use legacy progress")).when(guarded).meta();
        org.mockito.Mockito.doThrow(new AssertionError("bounded capture cannot allocate legacy order")).when(guarded).keyedState();
        var source=new StoreBackedDagSource(guarded,f.source.sinkWriterBinder());
        var pass=new PipelineConvergencePass(new PipelineIntentSnapshot(SCOPE,1,new DesiredState("p",PipelineState.RUNNING,CanonicalHash.of(bounded))),ORIGINAL,f.views,() -> {});
        var prepared=source.prepareStart(pass,"cache"); f.views.current.set(advance(1)); pass.advanced(advance(1));
        var artifact=(SourceResource)prepared.artifactSnapshot().orElseThrow().get("src").orElseThrow();
        var resolution=SourceCaptureResolution.forPipeline(bounded,artifact,prepared.sourceModels().orElseThrow().model(artifact)).orElseThrow();
        var original=new ExecutionFence(SCOPE,advance(1));
        var fixed=new PipelineCaptureBindings.SnapshotOnlySource(resolution.chainId().value(),java.util.Set.copyOf(resolution.tables()),11);
        pass.bindCapture(advance(1),new PipelineCaptureBindings(original,Map.of(),Map.of(),Map.of("src",fixed),true));
        assertThat(prepared.plan().build(original).dag()).isNotNull();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).meta();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).keyedState();
    }

    @Test void aScopedPrivateSourceBuildsFromItsFixedDirectBindingWithoutReadingLegacyProgress() {
        var f = fixture(false); var old = f.pipeline;
        var direct = new PipelineResource(old.id(),old.metadata(),List.of(io.tapstate.core.model.SourceRef.spec("src",false)),
                old.transforms(),old.view(),old.serve(),old.settings(),old.experimental());
        f.store.artifacts().save(direct);
        var guarded = org.mockito.Mockito.spy(f.store);
        org.mockito.Mockito.doThrow(new AssertionError("private capture cannot read legacy SRS progress")).when(guarded).meta();
        org.mockito.Mockito.doThrow(new AssertionError("private capture cannot read legacy state")).when(guarded).keyedState();
        var source = new StoreBackedDagSource(guarded,f.source.sinkWriterBinder());
        var pass = new PipelineConvergencePass(new PipelineIntentSnapshot(SCOPE,1,new DesiredState("p",PipelineState.RUNNING,CanonicalHash.of(direct))),ORIGINAL,f.views,() -> {});
        var prepared = source.prepareStart(pass,"cache"); f.views.current.set(advance(1)); pass.advanced(advance(1));
        var artifact = (SourceResource)prepared.artifactSnapshot().orElseThrow().get("src").orElseThrow();
        var resolution = SourceCaptureResolution.forPipeline(direct,artifact,prepared.sourceModels().orElseThrow().model(artifact)).orElseThrow();
        var context = DirectChannelPreparation.of(SCOPE,artifact,io.tapstate.core.model.ReadMode.CDC_ONLY,"latest",resolution.tables()).context();
        var capture = new WorkloadClaimFence(new WorkloadClaimKey(SCOPE.clusterId(),WorkloadClaimType.CAPTURE,context.captureId()),ORIGINAL.owner(),1,0,1);
        var opened = new DirectChannelProgress(context,java.util.Set.copyOf(resolution.tables()),1,
                new DirectCaptureWindow(1,capture,advance(1),null,0,0,null,null),null,
                new ConsumerOffset(context.consumerId(),Map.of(),null,List.of(),null,0,Map.of(),ConsumerProgressKind.DIRECT_SOURCE),null);
        var original = new ExecutionFence(SCOPE,advance(1));
        pass.bindCapture(advance(1),new PipelineCaptureBindings(original,Map.of(),Map.of("src",DirectSourceRun.of(original,opened)),false));
        assertThat(prepared.plan().build(original).dag()).isNotNull();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).meta();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).keyedState();
    }

    @Test void aScopedSourceMissingItsOriginalCaptureResultCannotBuildFromLegacyProgress() {
        var f = fixture(false); var pass = f.pass(() -> {}); var prepared = f.source.prepareStart(pass,"cache");
        f.views.current.set(advance(1)); pass.advanced(advance(1));
        pass.bindCapture(advance(1),new PipelineCaptureBindings(new ExecutionFence(SCOPE,advance(1)),Map.of(),false));
        assertThatThrownBy(() -> prepared.plan().build(new ExecutionFence(SCOPE,advance(1))))
                .isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
    }

    @Test void aScopedRecoveredSharedSourceBuildsFromItsPhysicalBindingWithoutLegacyProgress() {
        var f=fixture(false);var guarded=org.mockito.Mockito.spy(f.store);
        org.mockito.Mockito.doThrow(new AssertionError("scoped replacement cannot read legacy progress")).when(guarded).meta();
        org.mockito.Mockito.doThrow(new AssertionError("scoped replacement cannot read legacy state")).when(guarded).keyedState();
        var source=new StoreBackedDagSource(guarded,f.source.sinkWriterBinder());
        var pass=f.pass(() -> {});var prepared=source.prepareStart(pass,"cache");
        f.views.current.set(advance(1));pass.advanced(advance(1));
        var artifact=(SourceResource)prepared.artifactSnapshot().orElseThrow().get("src").orElseThrow();
        var resolution=SourceCaptureResolution.forPipeline(f.pipeline,artifact,prepared.sourceModels().orElseThrow().model(artifact)).orElseThrow();
        String physical="srs-recovery-"+"b".repeat(64);
        var context=new SrsConsumerContext(new SrsConsumerKey(physical,"p","src"),SCOPE.stateGeneration());
        var member=new SrsConsumerMembership(context,1,false,java.util.Set.of("orders"),advance(1));
        var binding=new PipelineCaptureBindings.LoggedSource(SrsConsumerRun.of(SCOPE,member),5,Map.of("orders",13L),resolution.chainId().value());
        var original=new ExecutionFence(SCOPE,advance(1));
        var captures=new PipelineCaptureBindings(original,Map.of("src",binding),false);pass.bindCapture(advance(1),captures);
        assertThat(prepared.plan().build(original).dag()).isNotNull();
        assertThat(captures.require("src",physical,"orders").snapshotEpoch()).isEqualTo(5);
        assertThat(captures.require("src",physical,"orders").recoveryAfter()).containsExactly(Map.entry("orders",13L));
        assertThat(captures.logged().get("src").canonicalChainId()).isEqualTo(resolution.chainId().value());
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).meta();
        org.mockito.Mockito.verify(guarded,org.mockito.Mockito.never()).keyedState();
    }

    @Test void aScopedPhysicalBindingCannotClaimAnotherAuthoredCanonicalSource() {
        var f=fixture(false);var pass=f.pass(() -> {});var prepared=f.source.prepareStart(pass,"cache");
        f.views.current.set(advance(1));pass.advanced(advance(1));
        var context=new SrsConsumerContext(new SrsConsumerKey("srs-recovery-"+"b".repeat(64),"p","src"),SCOPE.stateGeneration());
        var member=new SrsConsumerMembership(context,1,false,java.util.Set.of("orders"),advance(1));
        var binding=new PipelineCaptureBindings.LoggedSource(SrsConsumerRun.of(SCOPE,member),5,Map.of("orders",13L),"other-canonical");
        var original=new ExecutionFence(SCOPE,advance(1));pass.bindCapture(advance(1),new PipelineCaptureBindings(original,Map.of("src",binding),false));
        assertThatThrownBy(() -> prepared.plan().build(original)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
    }

    private static void bindCapturedSources(DagSource.StartPreparation prepared,PipelineConvergencePass pass) {
        var artifacts = prepared.artifactSnapshot().orElseThrow();
        var pipeline = (PipelineResource) artifacts.get(pass.scope().pipelineId()).orElseThrow();
        var sources = new java.util.LinkedHashMap<String,PipelineCaptureBindings.LoggedSource>();
        for (String id : pipeline.sourceIds()) {
            var source = (SourceResource) artifacts.get(id).orElseThrow();
            var resolution = SourceCaptureResolution.forPipeline(pipeline,source,prepared.sourceModels().orElseThrow().model(source)).orElseThrow();
            var context = new SrsConsumerContext(new SrsConsumerKey(resolution.chainId().value(),pipeline.id(),id),pass.scope().stateGeneration());
            var membership = new SrsConsumerMembership(context,1,false,java.util.Set.copyOf(resolution.tables()),pass.claim());
            var floors = new java.util.LinkedHashMap<String,Long>(); resolution.tables().forEach(table -> floors.put(table,-1L));
            sources.put(id,new PipelineCaptureBindings.LoggedSource(SrsConsumerRun.of(pass.scope(),membership),1,floors));
        }
        pass.bindCapture(pass.claim(),new PipelineCaptureBindings(new ExecutionFence(pass.scope(),pass.claim()),sources,true));
    }

    private static Fixture nestFixture() {
        var f = fixture(false);
        var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, customers_src]
                transforms:
                  - id: doc
                    type: nest
                    from: {o: orders, c: customers}
                    state: {database: extra-cache}
                    root:
                      from: o
                      key: [id]
                      embed:
                        - from: c
                          on: {id: customer_ref}
                          as: object
                          path: customer
                serve:
                  from: doc
                  sync: [{id: sync_1, source: dest}]
                """);
        f.store.artifacts().save(pipeline); return new Fixture(f.store,pipeline,f.source,f.views);
    }

    private static DagSource.StartPreparation prepareNativeRoster(Fixture f, PipelineResource pipeline, RequiredNoteStore notes) {
        return prepareNativeRoster(f, pipeline, notes, List.of());
    }

    private static DagSource.StartPreparation prepareNativeRoster(Fixture f, PipelineResource pipeline, RequiredNoteStore notes,
            List<SinkPreparationStore.Input> retained) {
        org.mockito.Mockito.when(notes.guardedBy(org.mockito.ArgumentMatchers.any())).thenReturn(notes);
        org.mockito.Mockito.when(notes.open(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0),5));
        org.mockito.Mockito.when(notes.openPipelineScopes(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any())).thenCallRealMethod();
        org.mockito.Mockito.when(notes.prepareOrigin(org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any())).thenAnswer(call -> call.getArgument(1));
        var ref=new io.tapstate.adapters.pdk.ConnectorRef(List.of(),"synthetic.NotLoaded","2.0.8",null,null,"a".repeat(64),false);
        var source = retained.isEmpty()
                ? new StoreBackedDagSource(f.store, new StoreBackedDagSource.PdkSinkWriterBinder(notes, id -> ref))
                : StoreBackedDagSource.scopedRoot(f.store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                        SourcePlacement.anyMember(), false, () -> List.of(ORIGINAL.owner().nodeId()), ParallelismBudget.DEFAULTS,
                        notes, id -> ref, f.store.artifacts(), ignored -> false, (fence, epochs) -> SinkAckFactory.NONE,
                        (pass, snapshot, models) -> new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), models, retained));
        f.views.current.set(ORIGINAL);
        var pass=new PipelineConvergencePass(new PipelineIntentSnapshot(SCOPE,1,new DesiredState("p",PipelineState.RUNNING,CanonicalHash.of(pipeline))),ORIGINAL,f.views,() -> {});
        var prepared=source.prepareStart(pass,"default");f.views.current.set(advance(1));pass.advanced(advance(1));bindCapturedSources(prepared,pass);
        prepared.plan().build(new ExecutionFence(SCOPE,advance(1)));
        return prepared;
    }

    @Test void stoppedNestRequiresOneOriginalReceiptPerDestinationAndBothSourcePositions() {
        var f = fixture(false);
        var parser = new io.tapstate.core.dsl.DslParser();
        var text = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}, {id: customers_src, srs: true}]
                transforms:
                  - id: doc
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed:
                        - from: c
                          on: {id: customer_ref}
                          as: object
                          path: customer
                  - {id: mapped, from: doc, type: map, fields: {renamed_ref: $customer_ref}}
                  - {id: visible, from: mapped, type: filter, expr: "after.id >= 0"}
                serve:
                  from: visible
                  sync:
                    - {id: first, source: dest}
                    - {id: peer, source: dest, rename: {prefix: copy_}}
                """;
        var pipeline = (PipelineResource) parser.parse(text);
        f.store.artifacts().save(pipeline);
        var id = new SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var ref = new SourceField("customer_ref", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        f.store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1,
                new SourceModel(List.of(new SourceTable("orders", List.of(id, ref), List.of("id"), List.of())))));
        f.store.schemas().save(new DiscoveredSourceModel("customers_src", "mysql", 1,
                new SourceModel(List.of(new SourceTable("customers", List.of(id), List.of("id"), List.of())))));
        var models = prepareNativeRoster(f, pipeline, mock(RequiredNoteStore.class)).sourceModels().orElseThrow();
        var receipts = f.views.targetRosters.getFirst();
        assertThat(receipts).hasSize(2);
        var positions = mock(StoppedWriterCoverage.class);
        var point = new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1, 8), "cut");
        when(positions.confirmed("src", "orders")).thenReturn(point);
        assertThatThrownBy(() -> f.source.stoppedNestOutputs(SCOPE, pipeline, models, receipts, "default", positions))
                .isInstanceOf(TapstateException.class);
        when(positions.confirmed("customers_src", "customers")).thenReturn(point);
        var original = f.source.stoppedNestOutputs(SCOPE, pipeline, models, receipts.reversed(), "default", positions);
        assertThat(original.confirmations()).containsOnlyKeys("orders", "customers");
        var counts = Map.of(original.root(), 0L);
        assertThat(original.candidates(visitor -> counts, (key, row) -> { throw new AssertionError(key); })).isEqualTo(counts);
        assertThatThrownBy(() -> original.candidates(visitor -> Map.of(), (key, row) -> {}))
                .isInstanceOf(TapstateException.class);
        var selected = (PipelineResource) parser.parse(text.replace("id: first,", "id: first, match_fields: [id],"));
        var next = f.source.stoppedNestCandidate(original, models, selected);
        assertThat(next.inferred()).isFalse();
        assertThat(next.tables().get("first").preparation().matchFields()).containsExactly("id");
        assertThat(next.outputs()).extracting(output -> output.table()).containsExactlyInAnyOrder("orders", "copy_orders");
        var chosen = next.tables().values().stream().map(StoreBackedDagSource.StoppedNestTable::preparation).toList();
        assertThat(chosen).extracting(SinkPreparationStore.Input::modelHash)
                .containsExactlyInAnyOrderElementsOf(receipts.stream().map(SinkPreparationStore.Input::modelHash).toList());
        f.store.artifacts().save(selected);
        var chosenPlan = f.source.stoppedNestOutputs(SCOPE, selected, models, chosen, "default", positions);
        var reverted = f.source.stoppedNestCandidate(chosenPlan, models, pipeline);
        assertThat(reverted.inferred()).isTrue();
        assertThat(reverted.tables().values()).extracting(StoreBackedDagSource.StoppedNestTable::preparation)
                .containsExactlyInAnyOrderElementsOf(receipts);

        var explicitHashes = new java.util.HashMap<String, String>();
        f.source.writeTargets(selected, (coordinate, stream, target) -> explicitHashes.put(coordinate.element(),
                io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(target)));
        var explicitReceipts = chosen.stream().map(input -> new SinkPreparationStore.Input(input.key(),
                explicitHashes.get(input.key().nodeId()), input.policy(), input.fullLoad(), input.matchFields(),
                input.matchOriginHash())).toList();
        assertThat(explicitReceipts).extracting(SinkPreparationStore.Input::modelHash)
                .doesNotContainAnyElementsOf(receipts.stream().map(SinkPreparationStore.Input::modelHash).toList());
        var explicitPlan = f.source.stoppedNestOutputs(SCOPE, selected, models, explicitReceipts, "default", positions);
        var removal = f.source.stoppedNestCandidate(explicitPlan, models, pipeline);
        var removed = removal.tables().values().stream().map(StoreBackedDagSource.StoppedNestTable::preparation).toList();
        assertThat(removed).allSatisfy(input -> assertThat(input.matchFields()).isEmpty());
        assertThat(removed).extracting(SinkPreparationStore.Input::modelHash)
                .containsExactlyInAnyOrderElementsOf(explicitReceipts.stream().map(SinkPreparationStore.Input::modelHash).toList());
        f.store.artifacts().save(pipeline);
        prepareNativeRoster(f, pipeline, mock(RequiredNoteStore.class), removed);
        assertThat(f.views.targetRosters.getLast()).containsExactlyInAnyOrderElementsOf(removed);

        var duplicate = List.of(receipts.getFirst(), receipts.getFirst());
        assertThatThrownBy(() -> f.source.stoppedNestOutputs(SCOPE, pipeline, models, duplicate, "default", positions))
                .isInstanceOf(TapstateException.class);
    }

    @Test void stoppedInferredNestRefusesARebuiltKeyDifferentFromTheOriginalWriterKey() {
        var f = fixture(false);
        var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}, {id: customers_src, srs: true}]
                transforms:
                  - id: doc
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed:
                        - {from: c, on: {customer_id: customer_ref}, as: flat}
                  - {id: aliases, from: doc, type: map, fields: {id_a: $id, id_b: $id}}
                  - {id: replaced, from: aliases, type: map, fields: {id_b: $child_ref}}
                serve:
                  from: replaced
                  sync: [{id: first, source: dest}]
                """);
        f.store.artifacts().save(pipeline);
        var id = new SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var ref = new SourceField("customer_ref", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var customer = new SourceField("customer_id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var child = new SourceField("child_ref", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        f.store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1,
                new SourceModel(List.of(new SourceTable("orders", List.of(id, ref), List.of("id"), List.of())))));
        f.store.schemas().save(new DiscoveredSourceModel("customers_src", "mysql", 1,
                new SourceModel(List.of(new SourceTable("customers", List.of(customer, child), List.of("customer_id"), List.of())))));
        var models = prepareNativeRoster(f, pipeline, mock(RequiredNoteStore.class)).sourceModels().orElseThrow();
        var receipts = f.views.targetRosters.getFirst();
        var writeKeys = new java.util.ArrayList<List<String>>();
        f.source.writeTargets(pipeline, (coordinate, stream, model) -> writeKeys.add(model.writeKey()));
        assertThat(writeKeys).containsExactly(List.of("id_b"));
        var positions = mock(StoppedWriterCoverage.class);
        var point = new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1, 8), "cut");
        when(positions.confirmed("src", "orders")).thenReturn(point);
        when(positions.confirmed("customers_src", "customers")).thenReturn(point);
        assertThatThrownBy(() -> f.source.stoppedNestOutputs(SCOPE, pipeline, models, receipts, "default", positions))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
    }

    @Test void scopedCopyBindsOnlyTheTwoQualifiedOutputs() {
        var f = fixture(false);
        var parser = new io.tapstate.core.dsl.DslParser();
        for (var name : List.of("other", "third")) {
            var table = name.equals("other") ? "orders" : "src.orders";
            f.store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: " + name
                    + "\nconnector: mysql\nconfig: {host: " + name + "}\nmode: cdc\ntables: [" + table + "]"));
            f.store.schemas().save(new DiscoveredSourceModel(name, "mysql", 0, new SourceModel(List.of(
                    new SourceTable(table, List.of(new SourceField("id", "INT")), List.of("id"), List.of())))));
            OpenRingGenerations.forSources(f.store, name);
        }
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, other, third]
                serve:
                  from: [src.orders, other.orders]
                  sync: [{id: sink, source: dest, rename: {map: {other.orders: sibling}, prefix: live_}}]
                """);
        f.store.artifacts().save(pipeline);
        prepareNativeRoster(f, pipeline, mock(RequiredNoteStore.class));
        assertThat(f.views.targetRosters).singleElement().satisfies(roster ->
                assertThat(roster).extracting(input -> input.key().target()).containsExactlyInAnyOrder("live_orders", "sibling"));
    }

    @Test void actualNativeDagFreezesAllTerminalModelsOnceUnderTheOriginalPass() {
        var f=fixture(false);
        var pipeline=(PipelineResource)new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src]
                serve:
                  from: src
                  sync:
                    - {id: first, source: dest, on_full_load: clear}
                    - {id: second, source: dest, on_full_load: append}
                """);
        f.store.artifacts().save(pipeline);
        var notes=org.mockito.Mockito.mock(RequiredNoteStore.class);
        prepareNativeRoster(f, pipeline, notes);
        assertThat(f.views.targetRosters).hasSize(1);var roster=f.views.targetRosters.getFirst();assertThat(roster).hasSize(2);
        assertThat(roster).extracting(input -> input.key().nodeId()).containsExactlyInAnyOrder("first","second");
        assertThat(roster).allSatisfy(input -> {assertThat(input.key().scope()).isEqualTo(SCOPE);assertThat(input.key().purpose()).isEqualTo(io.tapstate.core.model.PipelineNode.Purpose.SYNC);assertThat(input.key().target()).isEqualTo("orders");assertThat(input.modelHash()).matches("[a-f0-9]{64}");});
        assertThat(roster).extracting(SinkPreparationStore.Input::policy).containsExactlyInAnyOrder(io.tapstate.core.model.OnFullLoad.CLEAR,io.tapstate.core.model.OnFullLoad.APPEND);
        org.mockito.Mockito.verify(notes,org.mockito.Mockito.never()).initialize(org.mockito.ArgumentMatchers.any());
        org.mockito.Mockito.verify(notes,org.mockito.Mockito.times(2)).prepareOrigin(org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any());
    }

    private static Fixture fixture(boolean join) {
        var store = new InMemoryStorePort(); var parser = new io.tapstate.core.dsl.DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nconfig: {host: h}\nmode: cdc\ntables: [orders]\n"));
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: customers_src\nconnector: mysql\nconfig: {host: h}\nmode: cdc\ntables: [customers]\n"));
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: dest\nconnector: mongodb\nconfig: {uri: u}\n"));
        PipelineResource pipeline = pipeline(join, "original_step"); store.artifacts().save(pipeline);
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 0, new SourceModel(List.of(new SourceTable("orders",
                List.of(new SourceField("id", "INT"), new SourceField("customer_ref", "INT")), List.of("id"), List.of())))));
        store.schemas().save(new DiscoveredSourceModel("customers_src", "mysql", 0, new SourceModel(List.of(new SourceTable("customers",
                List.of(new SourceField("id", "INT"), new SourceField("name", "VARCHAR")), List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "src", "customers_src");
        StoreBackedDagSource.SinkWriterBinder binder = (connector, settings, mode, ddl, target, node) -> (SupplierEx<SinkWriter>) () -> null;
        return new Fixture(store, pipeline, new StoreBackedDagSource(store, binder), new Views());
    }

    private static PipelineResource pipeline(boolean join, String step) {
        String transforms = join ? """
                transforms:
                  - id: widen
                    type: join
                    from: {o: orders, c: customers}
                    engine: builtin
                    sql: SELECT o.id AS order_id, c.name AS customer_name FROM o LEFT JOIN c ON o.customer_ref = c.id
                  - id: after_join
                    type: filter
                    from: widen
                    expr: "true"
                """ : """
                transforms:
                  - id: %s
                    type: filter
                    from: src
                    expr: "true"
                """.formatted(step);
        return (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: "
                + (join ? "[src, customers_src]\n" : "[src]\n") + transforms + "serve:\n  from: " + (join ? "after_join" : step) + "\n  sync: [{id: sync_1, source: dest}]\n");
    }

    private record Fixture(InMemoryStorePort store, PipelineResource pipeline, StoreBackedDagSource source, Views views) {
        PipelineConvergencePass pass(Runnable active) {
            return new PipelineConvergencePass(new PipelineIntentSnapshot(SCOPE, 1,
                    new DesiredState("p", PipelineState.RUNNING, CanonicalHash.of(pipeline))), ORIGINAL, views, active);
        }
    }
    private static final class Views implements PipelineStoreViews {
        final List<List<SinkPreparationStore.Input>> targetRosters=new ArrayList<>();
        @Override public SinkPreparationStore sinkPreparations(PipelineIntentScope scope,WorkloadClaimFence original,Runnable active) {
            return new SinkPreparationStore() {
                public void prepareTargets(List<Input> targets){active.run();scopes.add(scope);writes.add(original);if(!scope.equals(SCOPE)||!original.equals(current.get()))throw fenced();targetRosters.add(List.copyOf(targets));}
                @Override public void prepareTargets(List<Input> targets, List<Prepared> models, List<MatchLayout> layout){prepareTargets(targets);}
                public Snapshot load(Input input){throw new AssertionError("model planning opens no target");}
                public Attempt begin(Input input){throw new AssertionError("model planning opens no target");}
                public Snapshot complete(Attempt attempt,Result result){throw new AssertionError("model planning opens no target");}
            };
        }
        final InMemoryDerivedSchemaStore models = new InMemoryDerivedSchemaStore();
        final Map<String,java.util.Set<String>> shapes = new java.util.LinkedHashMap<>();
        @Override public NestShapeStore nestShapes(PipelineIntentScope scope,String database) {
            scopes.add(scope); return new NestShapeStore() {
                @Override public Optional<java.util.Set<String>> read(String step) { return Optional.ofNullable(shapes.get(database+"/"+step)); }
                @Override public Optional<java.util.Set<String>> recordIfAbsent(String step,java.util.Set<String> paths) { throw new AssertionError("read view"); }
            };
        }
        @Override public NestShapeStore nestShapes(PipelineIntentScope scope,String database,WorkloadClaimFence original,Runnable active) {
            scopes.add(scope); return new NestShapeStore() {
                @Override public Optional<java.util.Set<String>> read(String step) { return Optional.ofNullable(shapes.get(database+"/"+step)); }
                @Override public Optional<java.util.Set<String>> recordIfAbsent(String step,java.util.Set<String> paths) {
                    active.run(); writes.add(original); if (!scope.equals(SCOPE) || !original.equals(current.get())) throw fenced();
                    return Optional.ofNullable(shapes.putIfAbsent(database+"/"+step,java.util.Set.copyOf(paths)));
                }
            };
        }
        final AtomicReference<WorkloadClaimFence> current = new AtomicReference<>(ORIGINAL);
        final List<WorkloadClaimFence> writes = new ArrayList<>(); final List<PipelineIntentScope> scopes = new ArrayList<>();
        @Override public DerivedSchemaStore pipelineDerivedSchemas(PipelineIntentScope scope) { scopes.add(scope); return models; }
        @Override public DerivedSchemaStore pipelineDerivedSchemas(PipelineIntentScope scope, WorkloadClaimFence original, Runnable active) {
            scopes.add(scope);
            return new DerivedSchemaStore() {
                private void prove() { active.run(); writes.add(original); if (!scope.equals(SCOPE) || !original.equals(current.get())) throw fenced(); }
                @Override public Optional<DerivedSchema> latest(String id, String step) { return models.latest(id, step); }
                @Override public void record(String id, String step, Map<String, String> schema, String statement, String from, String by) { prove(); models.record(id, step, schema, statement, from, by); }
                @Override public void pin(String id, String step, long version) { prove(); models.pin(id, step, version); }
                @Override public Optional<DerivedSchema> pinned(String id, String step) { return models.pinned(id, step); }
                @Override public void delete(String id) { throw new AssertionError("ordinary planning must not delete models"); }
            };
        }
        @Override public StateStore pipelineStates(PipelineIntentScope scope) { throw new AssertionError("unrelated state"); }
        @Override public StateStore pipelineStates(PipelineIntentScope scope, WorkloadClaimFence original, Runnable active) { throw new AssertionError("unrelated state"); }
        @Override public ObservationStore pipelineObservations(PipelineIntentScope scope) { throw new AssertionError("unrelated observations"); }
        @Override public ObservationStore pipelineObservations(PipelineIntentScope scope, WorkloadClaimFence original, Runnable active) { throw new AssertionError("unrelated observations"); }
    }
    private static WorkloadClaimFence advance(long execution) { return new WorkloadClaimFence(ORIGINAL.key(), ORIGINAL.owner(), ORIGINAL.claimGeneration(), execution, ORIGINAL.topologyRevision()); }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
}
