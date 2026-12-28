package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.function.SupplierEx;
import io.tapstate.core.common.NumericType;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.SinkTarget;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * A nest with nothing to assemble passes its root's rows on as they are, under their own stream, and they land
 * where the nest's documents land: in the root's table, matched on the root's key, and routed among a sink's
 * writers by that table and key.
 *
 * <p>The sink must resolve the model by the original stream ID on each forwarded row. Otherwise,
 * the writers fall back to a bare table name carrying no key, and a sink running several writers
 * has no target to route the rows by.
 *
 * <p>The root's key here is not the table's primary key, so a sink that took the table's own model for these rows
 * - matching re-sent rows on a key the nest did not declare - is told apart from one that lands them as the nest's
 * documents.
 */
class ANestWithNothingToAssembleLandsItsRowsWhereItsDocumentsLandTest {

    private static final String SOURCE = "src_customers";
    private static final String TABLE = "customers";
    private static final String DEST_ID = "tgt";
    private static final String STEP = "pass";
    private static final String PIPELINE = "pass_customers";
    private static final String SINK = "serve.sync_1";

    @Test
    void theRootsRowsAreWrittenAndRoutedAsTheNestsDocuments() {
        AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();

        DagSource.PlannedDag planned = new StoreBackedDagSource(seedStore(), capturing(bound))
                .plannedDagFor(PIPELINE, null);

        assertThat(bound.get()).as("the streams the sink's writers have a target for").containsKey(TABLE);
        TargetTable landing = bound.get().get(TABLE);
        assertThat(landing.name()).as("the table the rows land in, the root's").isEqualTo(TABLE);
        assertThat(landing.fields().stream().filter(TargetField::primaryKey).map(TargetField::name))
                .as("the key a re-sent row is matched on: the root's, as for the nest's documents")
                .containsExactly("cust_no");
        assertThat(planned.shape().isNative(SINK)).as("the sink runs its default several writers").isTrue();
        assertThat(planned.shape().sinkTargetsOf(SINK))
                .as("what the edge into the sink's writers routes each row by")
                .containsEntry(TABLE, new SinkTarget(TABLE, List.of("cust_no")));
    }

    /**
     * One sink names one target per stream, so a stream reaching it both as a nest's documents and another way -
     * as itself, through a step that took the key away, or as another such nest's documents - can land only one
     * way. Where the two ways land on different tables or keys, the rows of one of them would be routed and
     * matched on a key they were not given, so the start is refused before anything opens.
     */
    @Test
    void aStreamReachingOneSinkToLandTwoWaysIsRefusedBeforeAnythingStarts() {
        Step clip = Step.inline("clip", FromClause.list(FromRef.literal(STEP)),
                new TransformBody.MapProjection(Map.of("id", FieldRule.drop())), null);
        assertRefused(seedStore(List.of(rootOnly(STEP, "cust_no"), clip),
                FromClause.list(FromRef.literal(TABLE), FromRef.literal("clip"))), STEP, TABLE);
        assertRefused(seedStore(List.of(rootOnly(STEP, "cust_no"), rootOnly("by_name", "name")),
                FromClause.list(FromRef.literal(STEP), FromRef.literal("by_name"))), "by_name", STEP);
    }

    @Test
    void catalogCombinesTheForwardedAndDirectRouteWithoutLosingItsInput() {
        var prefix = new io.tapstate.core.model.RenameSpec(null, null, "live_", null);
        for (var from : List.of(FromClause.list(FromRef.literal(TABLE), FromRef.literal(STEP)),
                FromClause.list(FromRef.literal(STEP), FromRef.literal(TABLE)))) {
            var store = seedStore(List.of(rootOnly(STEP, "id")), from, List.of("id"), prefix);
            var pipeline = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
            var catalog = new StoreBackedPipelineOutputNames(store, false);
            var details = catalog.describe(pipeline, store.artifacts().list().stream()
                    .collect(java.util.stream.Collectors.toMap(resource -> resource.id(), resource -> resource)));
            assertThat(details.names().unresolved()).isEmpty();
            assertThat(details.names().outputs()).singleElement().satisfies(output -> {
                assertThat(output.table()).isEqualTo("live_customers");
                assertThat(details.inputs().get(output.identity())).singleElement().satisfies(input -> {
                    assertThat(input.source()).isEqualTo(SOURCE);
                    assertThat(input.table()).isEqualTo(TABLE);
                });
                assertThat(details.nestMeasurements().get(output.identity()).key()).isEqualTo(TABLE);
            });
            assertThat(catalog.resolve(pipeline)).isEqualTo(details.names());
        }
    }

    @Test
    void aSecondNestWritesTheFirstStepsNameWhileOneNestWritesThePhysicalRoot() {
        var first = rootOnly("old_summary", "id");
        var second = Step.inline("final", FromClause.aliases(Map.of("previous", FromRef.literal("old_summary"))),
                new TransformBody.Nest(null, null, new NestRoot("previous", List.of("id"), null, null, List.of())), null);
        var rename = new io.tapstate.core.model.RenameSpec(null, null, null, null,
                new io.tapstate.core.model.RenameSpec.Replacement("old_", ""));
        for (List<Step> steps : List.of(List.of(first), List.of(first, second))) {
            var store = seedStore(steps, FromClause.list(FromRef.literal(steps.getLast().id())), List.of("id"), rename);
            io.tapstate.core.dsl.Workspace.of(store.artifacts().list());
            var bound = new AtomicReference<Map<String, TargetTable>>();
            new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null);
            String expected = steps.size() == 1 ? TABLE : "summary";
            assertThat(bound.get().values()).extracting(TargetTable::name).containsExactly(expected);
            var pipeline = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
            assertThat(new StoreBackedPipelineOutputNames(store, false).resolve(pipeline).outputs())
                    .extracting(output -> output.table()).containsExactly(expected);
        }
    }

    @Test
    void catalogAndWriterKeepPhysicalNestRootsWhenBothEmbeddedStagesAreServed() {
        var embedded = new Embed("child", Map.of("id", "id"), EmbedAs.ARRAY, "children",
                List.of("id"), List.of("id"), null, null, List.of());
        var first = Step.inline("old_summary", FromClause.aliases(Map.of("root", FromRef.literal(TABLE),
                        "child", FromRef.literal(TABLE))),
                new TransformBody.Nest(null, null, new NestRoot("root", List.of("id"), null, null, List.of(embedded))), null);
        var second = Step.inline("final", FromClause.aliases(Map.of("previous", FromRef.literal("old_summary"),
                        "child", FromRef.literal(TABLE))),
                new TransformBody.Nest(null, null, new NestRoot("previous", List.of("id"), null, null, List.of(embedded))), null);
        var rename = new io.tapstate.core.model.RenameSpec(null, null, null, null,
                new io.tapstate.core.model.RenameSpec.Replacement("old_", ""));
        for (var order : List.of(List.of("old_summary", "final"), List.of("final", "old_summary"))) {
            var from = FromClause.list(FromRef.literal(order.getFirst()), FromRef.literal(order.getLast()));
            var store = seedStore(List.of(first, second), from, List.of("id"), rename);
            AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();
            new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null);
            assertThat(bound.get().values()).extracting(TargetTable::name).containsExactlyInAnyOrder(TABLE, "summary");
            var pipeline = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
            var outputs = new StoreBackedPipelineOutputNames(store, false).resolve(pipeline);
            assertThat(outputs.unresolved()).isEmpty();
            assertThat(outputs.outputs()).extracting(output -> output.table()).containsExactlyInAnyOrder(TABLE, "summary");
        }
    }

    @Test
    void incompatibleNestKeysStayDiagnosedWhenBothRoutesAreCataloged() {
        var first = rootOnly("old_summary", "id");
        var rename = new io.tapstate.core.model.RenameSpec(null, null, null, null,
                new io.tapstate.core.model.RenameSpec.Replacement("old_", ""));
        for (String secondKey : List.of("id", "cust_no")) {
            var second = Step.inline("final", FromClause.aliases(Map.of("previous", FromRef.literal("old_summary"))),
                    new TransformBody.Nest(null, null, new NestRoot("previous", List.of(secondKey), null, null, List.of())), null);
            for (var order : List.of(List.of("old_summary", "final"), List.of("final", "old_summary"))) {
                var from = FromClause.list(FromRef.literal(order.getFirst()), FromRef.literal(order.getLast()),
                        FromRef.literal("other.orders"));
                var store = seedStore(List.of(first, second), from, List.of("id"), rename);
                var pipeline = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
                store.artifacts().save(new SourceResource("other", null, "fake", Map.of("host", "other"), SourceMode.CDC,
                        List.of(TableRef.literal("orders")), null, null));
                store.schemas().save(new DiscoveredSourceModel("other", "fake", 0L, new SourceModel(List.of(
                        new SourceTable("orders", List.of(new SourceField("id", "int")), List.of("id"), List.of())))));
                var served = new PipelineResource(PIPELINE, null, List.of(SourceRef.spec(SOURCE, true), SourceRef.spec("other", true)),
                        pipeline.transforms(), null, pipeline.serve(), pipeline.settings(), null);
                store.artifacts().save(served);
                assertRefused(store, order.getLast(), order.getFirst());
                var result = new StoreBackedPipelineOutputNames(store, false).resolve(served);
                assertThat(result.unresolved()).anySatisfy(problem ->
                        assertThat(problem.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS.code()));
                assertThat(result.outputs()).extracting(output -> output.table()).containsExactly("orders");
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void explicitMatchFieldsDoNotReplaceNestLandingDiagnostic(boolean renamed) {
        var prefix = renamed ? new io.tapstate.core.model.RenameSpec(null, null, "live_", null) : null;
        var store = seedStore(List.of(rootOnly(STEP, "cust_no")),
                FromClause.list(FromRef.literal(TABLE), FromRef.literal(STEP)), List.of("id"), prefix);
        store.artifacts().save(new SourceResource("other_target", null, "fake", Map.of("host", "other"), null,
                null, null, null));
        var prior = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
        var first = new SyncElement("sync_1", DEST_ID, null, prefix, null, null, null, List.of("id"), null);
        var second = new SyncElement("sync_2", "other_target", null, prefix, null, null, null, List.of("cust_no"), null);
        var pipeline = new PipelineResource(PIPELINE, null, prior.sources(), prior.transforms(), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal(TABLE), FromRef.literal(STEP)),
                        List.of(first, second), null, null), prior.settings(), null);
        store.artifacts().save(pipeline);
        var bound = new AtomicReference<Map<String, TargetTable>>();
        assertThatThrownBy(() -> new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS);
                    assertThat(failure.args()).containsEntry("pipeline", PIPELINE)
                            .containsEntry("stream", TABLE).containsEntry("nest", STEP);
                });
        assertThat(bound.get()).isNull();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"id,false", "cust_no,false", "id,true", "cust_no,true"})
    void unresolvedSiblingDoesNotEraseIndependentCatalogRows(String key, boolean filtered) {
        var from = FromClause.list(FromRef.literal(SOURCE + ".customers"), FromRef.literal(STEP),
                FromRef.literal(SOURCE + ".orders"), FromRef.literal(SOURCE + ".missing"));
        var root = rootOnly(STEP, key);
        var filter = Step.inline("filtered", from, new TransformBody.Filter("after.id > 0"), null);
        var store = seedStore(filtered ? List.of(root, filter) : List.of(root),
                filtered ? FromClause.list(FromRef.literal("filtered")) : from, List.of("id"),
                new io.tapstate.core.model.RenameSpec(null, null, "live_", null));
        store.artifacts().save(new SourceResource(SOURCE, null, "fake", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal(TABLE), TableRef.literal("orders"), TableRef.literal("missing")), null, null));
        var customers = new SourceTable(TABLE, List.of(new SourceField("id", "int"), new SourceField("cust_no", "string")),
                List.of("id"), List.of());
        var orders = new SourceTable("orders", List.of(new SourceField("id", "int")), List.of("id"), List.of());
        store.schemas().save(new DiscoveredSourceModel(SOURCE, "fake", 1L, new SourceModel(List.of(customers, orders))));
        var pipeline = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
        var result = new StoreBackedPipelineOutputNames(store, false).resolve(pipeline);
        assertThat(result.outputs()).extracting(output -> output.table())
                .containsExactlyInAnyOrderElementsOf(key.equals("id") ? List.of("live_customers", "live_orders") : List.of("live_orders"));
        assertThat(result.unresolved()).anySatisfy(issue ->
                assertThat(issue.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code()));
        assertThat(result.unresolved().stream().anyMatch(issue ->
                issue.code().equals(ActuationError.STREAM_LANDS_TWO_WAYS.code()))).isEqualTo(!key.equals("id"));
    }

    @Test
    void renamedDirectAndForwardedRoutesShareOnePhysicalWriterOnlyWithCompatibleKeys() {
        var from = FromClause.list(FromRef.literal(TABLE), FromRef.literal(STEP));
        var prefix = new io.tapstate.core.model.RenameSpec(null, null, "live_", null);
        var store = seedStore(List.of(rootOnly(STEP, "id")), from, List.of("id"), prefix);
        io.tapstate.core.dsl.Workspace.of(store.artifacts().list());
        AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();
        var planned = new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null);
        assertThat(planned.shape().sinkTargetsOf(SINK)).containsEntry(TABLE, new SinkTarget("live_customers", List.of("id")));
        assertThat(bound.get()).containsOnlyKeys(TABLE);
        assertThat(bound.get().get(TABLE).name()).isEqualTo("live_customers");
        var incompatible = seedStore(List.of(rootOnly(STEP, "cust_no")), from, List.of("id"), prefix);
        var pipeline = (PipelineResource) incompatible.artifacts().get(PIPELINE).orElseThrow();
        var catalog = new StoreBackedPipelineOutputNames(incompatible, false);
        var names = catalog.resolve(pipeline);
        assertThat(names.outputs()).isEmpty();
        assertThat(names.unresolved()).anySatisfy(problem ->
                assertThat(problem.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS.code()));
        assertRefused(incompatible, STEP, TABLE);
    }

    @Test
    void aStreamReachingOneSinkTwoWaysThatLandTheSameWayIsPlanned() {
        DagSource.PlannedDag planned = new StoreBackedDagSource(
                seedStore(List.of(rootOnly(STEP, "id")), FromClause.list(FromRef.literal(TABLE), FromRef.literal(STEP))),
                capturing(new AtomicReference<>())).plannedDagFor(PIPELINE, null);

        assertThat(planned.shape().sinkTargetsOf(SINK)).containsEntry(TABLE, new SinkTarget(TABLE, List.of("id")));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void preparesOneTargetForTheDirectAndProjectedNestRoutes(boolean rename) {
        Map<String, FieldRule> rules = rename ? Map.of("display_name", FieldRule.rename("name"))
                : Map.of("name", FieldRule.drop());
        Step project = Step.inline("project", FromClause.list(FromRef.literal(STEP)),
                new TransformBody.MapProjection(rules), null);
        InMemoryStorePort store = seedStore(List.of(rootOnly(STEP, "id"), project),
                FromClause.list(FromRef.literal(TABLE), FromRef.literal("project")));
        AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();
        DagSource.PlannedDag planned = new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null);

        var factory = new PdkSinkWriterFactory("fake", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL,
                bound.get(), new PipelineNode(PIPELINE, "sync_1"));
        assertThat(factory.preparationInputs(new PipelineIntentScope("cluster", 1L, "cache", PIPELINE, 1L)))
                .as("the physical target roster for both routes").hasSize(1);
        assertThat(bound.get()).containsOnlyKeys(TABLE);
        List<String> fields = rename ? List.of("id", "cust_no", "name", "display_name")
                : List.of("id", "cust_no", "name");
        assertThat(bound.get().get(TABLE).fields()).extracting(TargetField::name).containsExactlyElementsOf(fields);
        assertThat(planned.shape().sinkTargetsOf(SINK))
                .containsOnly(Map.entry(TABLE, new SinkTarget(TABLE, List.of("id"))));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void conflictingDecimalDescriptorsCannotFallBackToOneRoutesSpelling(boolean directFirst) {
        Step project = Step.inline("project", FromClause.list(FromRef.literal(STEP)),
                new TransformBody.MapProjection(Map.of("amount", FieldRule.computed("after.other_amount"))), null);
        FromRef direct = FromRef.literal(TABLE);
        FromRef projected = FromRef.literal("project");
        InMemoryStorePort store = seedStore(List.of(rootOnly(STEP, "id"), project),
                directFirst ? FromClause.list(direct, projected) : FromClause.list(projected, direct));
        NumericType wider = new NumericType(null, true, false, null, null, null, 12, 3);
        store.schemas().save(new DiscoveredSourceModel(SOURCE, "fake", 1L, new SourceModel(List.of(
                new SourceTable(TABLE, List.of(new SourceField("id", "int"),
                        new SourceField("amount", "decimal(10,2)", TapstateType.DECIMAL),
                        new SourceField("other_amount", "decimal(12,3)", TapstateType.DECIMAL, null, wider)),
                        List.of("id"), List.of())))));
        AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();
        new StoreBackedDagSource(store, capturing(bound)).dagFor(PIPELINE);

        assertThat(bound.get().get(TABLE).fields()).filteredOn(field -> field.name().equals("amount"))
                .singleElement().satisfies(field -> {
                    assertThat(field.inferredType()).isEqualTo(TapstateType.DECIMAL);
                    assertThat(field.type()).isNull();
                    assertThat(field.numericType()).isNull();
                });
    }

    @Test
    void aProjectionAfterNestPreservesTheDeclaredCompositeKeyOrder() {
        List<String> key = List.of("id", "cust_no");
        Step project = Step.inline("project", FromClause.list(FromRef.literal(STEP)),
                new TransformBody.MapProjection(Map.of("cust_no", FieldRule.computed("after.cust_no"))), null);
        InMemoryStorePort store = seedStore(List.of(rootOnly(STEP, "id", "cust_no"), project),
                FromClause.list(FromRef.literal(TABLE), FromRef.literal("project")), key);
        AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();

        DagSource.PlannedDag planned = new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null);

        assertThat(bound.get()).containsOnlyKeys(TABLE);
        assertThat(bound.get().get(TABLE).fields().stream().filter(TargetField::primaryKey).map(TargetField::name))
                .containsExactlyElementsOf(key);
        assertThat(planned.shape().sinkTargetsOf(SINK)).containsEntry(TABLE, new SinkTarget(TABLE, key));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void targetInspectionUsesTheSameQualifiedRootLandingAndRenamesAsTheSink(boolean serveLeft) {
        InMemoryStorePort store = seedStore();
        store.artifacts().save(new SourceResource("right", null, "fake", Map.of("host", "right"), SourceMode.CDC,
                List.of(TableRef.literal(TABLE)), null, null));
        store.schemas().save(new DiscoveredSourceModel("right", "fake", 0L, new SourceModel(List.of(
                new SourceTable(TABLE, List.of(new SourceField("id", "int"), new SourceField("cust_no", "string")),
                        List.of("id"), List.of())))));
        Step nest = Step.inline(STEP, FromClause.aliases(Map.of("c", FromRef.literal("right." + TABLE))),
                new TransformBody.Nest(null, null, new NestRoot("c", List.of("cust_no"), null, null, List.of())), null);
        SyncElement sync = new SyncElement("sync_1", DEST_ID, null,
                new io.tapstate.core.model.RenameSpec(Map.of(SOURCE + "." + TABLE, "left_customers",
                        "right." + TABLE, "right_customers"), null, null, null), null);
        PipelineResource pipeline = new PipelineResource(PIPELINE, null,
                List.of(SourceRef.spec(SOURCE, true), SourceRef.spec("right", true)), List.of(nest), null,
                new ServeBlock.Inline(null, serveLeft
                        ? FromClause.list(FromRef.literal(STEP), FromRef.literal(SOURCE + "." + TABLE))
                        : FromClause.list(FromRef.literal(STEP)), List.of(sync), null, null), null, null);
        store.artifacts().save(pipeline);
        AtomicReference<Map<String, TargetTable>> bound = new AtomicReference<>();
        new StoreBackedDagSource(store, capturing(bound)).plannedDagFor(PIPELINE, null);
        assertThat(bound.get().values()).extracting(TargetTable::name).contains("right_customers");
        if (!serveLeft) {
            assertThat(bound.get().values().stream().map(TargetTable::name).distinct())
                    .as("an unused source must not contribute another renamed target").containsExactly("right_customers");
        }

        assertThat(new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table)
                .containsExactlyInAnyOrderElementsOf(bound.get().values().stream().map(TargetTable::name).distinct().toList());
    }

    private static void assertRefused(InMemoryStorePort store, String nest, String other) {
        PipelineResource pipeline = (PipelineResource) store.artifacts().get(PIPELINE).orElseThrow();
        assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .isInstanceOfSatisfying(TapstateException.class,
                        refused -> assertThat(refused.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS));
        var bound = new AtomicReference<Map<String, TargetTable>>();
        assertThatThrownBy(() -> new StoreBackedDagSource(store, capturing(bound))
                .plannedDagFor(PIPELINE, null))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS);
                    assertThat(refused.args()).containsEntry("pipeline", PIPELINE).containsEntry("stream", TABLE)
                            .containsEntry("nest", nest).containsEntry("other", other);
                });
        assertThat(bound.get()).isNull();
    }

    /** Records the map handed to the sink binder without building a writer. */
    private static StoreBackedDagSource.SinkWriterBinder capturing(
            AtomicReference<Map<String, TargetTable>> bound) {
        return new StoreBackedDagSource.SinkWriterBinder() {

            @Override
            public SupplierEx<SinkWriter> bind(String connectorId, Map<String, Object> settings,
                    WriteMode writeMode, DdlPolicy ddl, TargetTable target, PipelineNode node) {
                return (SupplierEx<SinkWriter>) () -> null;
            }

            @Override
            public SupplierEx<SinkWriter> bind(String connectorId, Map<String, Object> settings,
                    WriteMode writeMode, DdlPolicy ddl, Map<String, TargetTable> targets, PipelineNode node) {
                bound.set(targets);
                return (SupplierEx<SinkWriter>) () -> null;
            }
        };
    }

    /** One source table whose primary key is not the nest's root key, and a root-only nest served to one sink. */
    private static InMemoryStorePort seedStore() {
        return seedStore(List.of(rootOnly(STEP, "cust_no")), FromClause.list(FromRef.literal(STEP)));
    }

    /** A nest over the table with nothing to assemble, keyed on {@code key}. */
    private static Step rootOnly(String id, String... key) {
        return Step.inline(id, FromClause.aliases(Map.of("c", FromRef.literal(TABLE))),
                new TransformBody.Nest(null, null, new NestRoot("c", List.of(key), null, null, List.of())), null);
    }

    private static InMemoryStorePort seedStore(List<Step> steps, FromClause served) {
        return seedStore(steps, served, List.of("id"));
    }

    private static InMemoryStorePort seedStore(List<Step> steps, FromClause served, List<String> key) {
        return seedStore(steps, served, key, null);
    }

    private static InMemoryStorePort seedStore(List<Step> steps, FromClause served, List<String> key,
            io.tapstate.core.model.RenameSpec rename) {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        artifacts.save(new SourceResource(SOURCE, null, "fake", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal(TABLE)), null, null));
        artifacts.save(new SourceResource(DEST_ID, null, "fake", Map.of("host", "d"), null, null, null, null));
        artifacts.save(new PipelineResource(PIPELINE, null, List.of(SourceRef.spec(SOURCE, true)), steps,
                null,
                new ServeBlock.Inline(null, served,
                        List.of(new SyncElement("sync_1", DEST_ID, null, rename, null)), null, null),
                new Settings(null, null, null, null, ReadMode.SNAPSHOT_AND_CDC, "earliest"), null));

        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        store.schemas().save(new DiscoveredSourceModel(SOURCE, "fake", 0L, new SourceModel(List.of(
                new SourceTable(TABLE, List.of(new SourceField("id", "int"), new SourceField("cust_no", "string"),
                        new SourceField("name", "string")), key, List.of())))));
        return store;
    }
}
