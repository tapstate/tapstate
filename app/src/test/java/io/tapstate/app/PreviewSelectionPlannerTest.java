package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.capture.BoundedQueryCancellation;
import io.tapstate.spi.capture.BoundedSnapshotQueryPort;
import io.tapstate.spi.capture.BoundedSnapshotQueryResult;
import io.tapstate.spi.capture.FieldSchema;
import io.tapstate.spi.capture.TableSchema;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PreviewSelectionPlannerTest {

    private static final Instant NOW = Instant.parse("2026-10-03T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final PipelineResource PIPELINE = new PipelineResource("pipeline", null,
            List.of(SourceRef.spec("orders_src", true)), List.of(),
            new ViewBlock.Inline("orders_view", io.tapstate.core.model.FromRef.literal("orders_src.orders"),
                    "id", null), null, null, null);

    @Test
    void readsBoundedRootsSequencesRowsAndServesTheNextReadFromCache() throws Exception {
        withPlanner(oneSource(), (request, calls) -> result(request.limit(), false), (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample first = planner.load("author", "pipeline", "sample-a", PIPELINE,
                    null, 2, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(first.rootRows()).isEqualTo(2);
            assertThat(first.inputRows()).isEqualTo(2);
            assertThat(first.rootSourceKeys()).containsExactly("orders_src.orders");
            assertThat(first.rowsBySourceKey().get("orders_src.orders"))
                    .extracting(Envelope::position)
                    .extracting(io.tapstate.core.event.ChainPosition::order)
                    .containsExactly(new SourceOrder(0, 0), new SourceOrder(0, 1));
            assertThat(first.cacheHit()).isFalse();
            assertThat(calls).hasValue(1);

            PreviewSelectionPlanner.Sample cached = planner.load("author", "pipeline", "sample-a", PIPELINE,
                    null, 2, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(cached.cacheHit()).isTrue();
            assertThat(cached.cachedReads()).isEqualTo(1);
            assertThat(calls).hasValue(1);
        });
    }

    @Test
    void rejectsExpiredCancelledAndUnanchoredSamplesBeforeReading() throws Exception {
        withPlanner(oneSource(), (request, calls) -> result(request.limit(), false), (planner, member, calls) -> {
            assertThatThrownBy(() -> planner.load("author", "pipeline", "expired", PIPELINE,
                    null, 1, NOW, new BoundedQueryCancellation()))
                    .isInstanceOf(TapstateException.class);
            BoundedQueryCancellation cancellation = new BoundedQueryCancellation();
            cancellation.cancel();
            assertThatThrownBy(() -> planner.load("author", "pipeline", "cancelled", PIPELINE,
                    null, 1, NOW.plusSeconds(10), cancellation))
                    .isInstanceOf(IllegalStateException.class);
            PreviewSelectionPlanner.SourceView noInputs = new PreviewSelectionPlanner.SourceView() {
                @Override
                public List<PreviewSourceTable> sourceTables(PipelineResource pipeline) {
                    return List.of(table());
                }

                @Override
                public Set<String> inputSourceKeys(PipelineResource pipeline) {
                    return Set.of();
                }
            };
            PreviewSelectionPlanner unanchored = new PreviewSelectionPlanner(
                    request -> result(request.limit(), false), new PreviewSampleCache(member), CLOCK, noInputs);
            assertThatThrownBy(() -> unanchored.load("author", "pipeline", "unanchored", PIPELINE,
                    null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation()))
                    .isInstanceOf(TapstateException.class);
            assertThat(calls).hasValue(0);
        });
    }

    @Test
    void refusesTruncatedRootSelectionAndTooManyRootSources() throws Exception {
        withPlanner(oneSource(), (request, calls) -> result(request.limit(), true), (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample truncated = planner.load("author", "pipeline", "truncated", PIPELINE,
                    null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(truncated.rootTruncated()).isTrue();

            PreviewSelectionPlanner.SourceView twoRoots = new PreviewSelectionPlanner.SourceView() {
                @Override
                public List<PreviewSourceTable> sourceTables(PipelineResource pipeline) {
                    return List.of(table(), table("archive_src.orders", "archive_src"));
                }

                @Override
                public Set<String> inputSourceKeys(PipelineResource pipeline) {
                    return Set.of("orders_src.orders", "archive_src.orders");
                }
            };
            PreviewSelectionPlanner plannerWithTwoRoots = new PreviewSelectionPlanner(
                    request -> result(request.limit(), false), new PreviewSampleCache(member), CLOCK, twoRoots);
            assertThatThrownBy(() -> plannerWithTwoRoots.load("author", "pipeline", "roots", PIPELINE,
                    null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation()))
                    .isInstanceOf(TapstateException.class);
        });
    }

    @Test
    void loadsOnlyExactNestedRelationTuplesAndRefusesRelationsWithoutJoinKeys() throws Exception {
        PipelineResource nested = nestedPipeline(Map.of("parent_id", "id"));
        PreviewSelectionPlanner.SourceView sourceView = sourceView(
                List.of(table(), childTable()), Set.of("orders_src.orders", "orders_src.items"));
        withPlanner(sourceView, (request, calls) -> {
            if (request.selection() instanceof io.tapstate.spi.capture.BoundedSnapshotQueryRequest.AllRows) {
                return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.orders", Map.of("id", 7), Map.of())));
            }
            var exact = (io.tapstate.spi.capture.BoundedSnapshotQueryRequest.ExactTuples) request.selection();
            assertThat(exact.tuples()).containsExactly(Map.of("parent_id", 7));
            return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.items",
                    Map.of("parent_id", 7, "label", "priority"), Map.of())));
        }, (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample sample = planner.load("author", "pipeline", "nested", nested,
                    null, 2, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(sample.rootSourceKeys()).containsExactly("orders_src.orders");
            assertThat(sample.queryCount()).isEqualTo(2);
            assertThat(sample.rowsBySourceKey().get("orders_src.items")).hasSize(1);
            assertThat(calls).hasValue(2);
        });

        PipelineResource invalid = nestedPipeline(Map.of());
        withPlanner(sourceView, (request, calls) -> rows(List.of()), (planner, member, calls) ->
                assertThatThrownBy(() -> planner.load("author", "pipeline", "invalid-nest", invalid,
                        null, 2, NOW.plusSeconds(10), new BoundedQueryCancellation()))
                        .isInstanceOf(TapstateException.class));
    }

    @Test
    void refusesADroppedCompositeAssociationKeyBeforeReadingAnySamples() throws Exception {
        String source = "banking";
        String orders = "banking.bmsql_oorder";
        String customers = "banking.bmsql_customer";
        Map<String, String> joinKeys = Map.of("c_w_id", "o_w_id", "c_d_id", "o_d_id", "c_id", "o_c_id");
        var sourceView = sourceView(List.of(
                bankingTable(source, "bmsql_oorder", List.of("o_w_id", "o_d_id", "o_id", "o_c_id"),
                        List.of("o_w_id", "o_d_id", "o_id")),
                bankingTable(source, "bmsql_customer", List.of("c_w_id", "c_d_id", "c_id", "c_credit"),
                        List.of("c_w_id", "c_d_id", "c_id"))), Set.of(orders, customers));

        for (String droppedKey : List.of("c_w_id", "c_d_id", "c_id")) {
            Step map = Step.inline("customer_pre", FromClause.list(FromRef.literal(customers)),
                    new TransformBody.MapProjection(Map.of(droppedKey, FieldRule.drop()), null), null);
            var customer = new Embed("customer", joinKeys, EmbedAs.FLAT, null,
                    List.of("c_w_id", "c_d_id", "c_id"), null, null, null, null);
            Step nest = Step.inline("nest", FromClause.aliases(Map.of(
                    "root", FromRef.literal(orders), "customer", FromRef.literal("customer_pre"))),
                    new TransformBody.Nest(null, null, new NestRoot("root",
                            List.of("o_w_id", "o_d_id", "o_id"), null, null, List.of(customer))), null);
            PipelineResource pipeline = new PipelineResource("pipeline", null,
                    List.of(SourceRef.spec(source, true)), List.of(map, nest),
                    new ViewBlock.Inline("orders_view", FromRef.literal("nest"), "o_id", null), null, null, null);
            withPlanner(sourceView, (request, calls) -> rows(List.of(Envelope.read(NOW.toEpochMilli(), orders,
                    Map.of("o_w_id", 1, "o_d_id", 2, "o_id", 3, "o_c_id", 4), Map.of()))),
                    (planner, member, calls) -> {
                        assertThatThrownBy(() -> planner.load("author", "pipeline", "dropped-" + droppedKey,
                                pipeline, null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation()))
                                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                                    assertThat(failure.code())
                                            .isEqualTo(ActuationError.PREVIEW_ASSOCIATION_KEY_DROPPED);
                                    assertThat(failure.args()).isEqualTo(Map.of("relation", "customer",
                                            "field", droppedKey, "transform", "customer_pre", "droppedField", droppedKey));
                                });
                        assertThat(calls).as("sample reads before refusing dropped key %s", droppedKey).hasValue(0);
                    });
        }
    }

    private static PreviewSourceTable bankingTable(String source, String name, List<String> columns,
            List<String> key) {
        return new PreviewSourceTable(source + "." + name, source, "test", Map.of(),
                new TableSchema(name, columns.stream().map(field -> new FieldSchema(field, "integer")).toList()),
                new SourceTable(name, columns.stream().map(field -> new SourceField(field, "integer")).toList(),
                        key, List.of()));
    }

    @Test
    void mergesRepeatedSourceReadsByDiscoveredPrimaryKey() throws Exception {
        withPlanner(oneSource(), (request, calls) -> rows(List.of()), (planner, member, calls) -> {
            Object context = context(planner, PIPELINE, oneSource());
            Envelope first = Envelope.read(NOW.toEpochMilli(), "orders_src.orders", Map.of("id", 1), Map.of());
            Envelope duplicate = Envelope.read(NOW.toEpochMilli(), "orders_src.orders", Map.of("id", 1), Map.of());
            Envelope second = Envelope.read(NOW.toEpochMilli(), "orders_src.orders", Map.of("id", 2), Map.of());
            invoke(context, "append", new Class<?>[] {String.class, List.class, List.class},
                    "orders_src.orders", List.of(first), List.of("id"));
            invoke(context, "append", new Class<?>[] {String.class, List.class, List.class},
                    "orders_src.orders", List.of(duplicate, second), List.of("id"));

            @SuppressWarnings("unchecked")
            Map<String, List<Envelope>> sampled = getField(context, "rows");
            assertThat(sampled.get("orders_src.orders")).containsExactly(first, second);
            assertThatThrownBy(() -> invoke(context, "append", new Class<?>[] {String.class, List.class,
                    List.class}, "orders_src.orders", List.of(second), List.of()))
                    .isInstanceOf(TapstateException.class);
            Envelope missingKey = Envelope.read(NOW.toEpochMilli(), "orders_src.orders", Map.of("other", 3), Map.of());
            assertThatThrownBy(() -> invoke(context, "append", new Class<?>[] {String.class, List.class,
                    List.class}, "orders_src.orders", List.of(missingKey), List.of("id")))
                    .isInstanceOf(TapstateException.class);
        });
    }

    @Test
    void resolvesExactJoinKeysThroughMapFilterAndUnwindLineage() throws Exception {
        PipelineResource pipeline = nestedPipelineWithProjection();
        PreviewSelectionPlanner.SourceView sourceView = sourceView(
                List.of(table(), childTable()), Set.of("orders_src.orders", "orders_src.items"));
        withPlanner(sourceView, (request, calls) -> {
            if (request.selection() instanceof io.tapstate.spi.capture.BoundedSnapshotQueryRequest.AllRows) {
                return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.orders",
                        Map.of("id", 7), Map.of())));
            }
            var exact = (io.tapstate.spi.capture.BoundedSnapshotQueryRequest.ExactTuples) request.selection();
            assertThat(exact.tuples()).containsExactly(Map.of("parent_id", 7));
            return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.items",
                    Map.of("parent_id", 7, "label", "priority"), Map.of())));
        }, (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample sample = planner.load("author", "pipeline", "lineage", pipeline,
                    null, 2, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(sample.rowsBySourceKey().get("orders_src.items")).hasSize(1);
            assertThat(calls).hasValue(2);
        });

    }

    @Test
    void skipsExactRelationReadsWhenRootKeysAreNullAndRejectsAmbiguousTableNames() throws Exception {
        PipelineResource nested = nestedPipeline(Map.of("parent_id", "id"));
        PreviewSelectionPlanner.SourceView sources = sourceView(
                List.of(table(), childTable()), Set.of("orders_src.orders", "orders_src.items"));
        withPlanner(sources, (request, calls) -> {
            assertThat(request.selection()).isInstanceOf(io.tapstate.spi.capture.BoundedSnapshotQueryRequest.AllRows.class);
            Map<String, Object> missingKey = new java.util.LinkedHashMap<>();
            missingKey.put("id", null);
            return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.orders", missingKey, Map.of())));
        }, (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample sample = planner.load("author", "pipeline", "null-key", nested,
                    null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(sample.rowsBySourceKey().get("orders_src.items")).isEmpty();
            assertThat(calls).hasValue(1);
        });

        Map<String, FromRef> aliases = Map.of("root", FromRef.literal("orders"));
        Step nest = Step.inline("ambiguous_nest", FromClause.aliases(aliases),
                new TransformBody.Nest(null, null,
                        new NestRoot("root", List.of("id"), null, null, List.of())), null);
        PipelineResource ambiguous = new PipelineResource("pipeline", null,
                List.of(SourceRef.spec("orders_src", true), SourceRef.spec("archive_src", true)), List.of(nest),
                new ViewBlock.Inline("orders_view", FromRef.literal("ambiguous_nest"), "id", null),
                null, null, null);
        PreviewSelectionPlanner.SourceView ambiguousSources = sourceView(
                List.of(table(), table("archive_src.orders", "archive_src")),
                Set.of("orders_src.orders", "archive_src.orders"));
        withPlanner(ambiguousSources, (request, calls) -> result(request.limit(), false), (planner, member, calls) ->
                assertThatThrownBy(() -> planner.load("author", "pipeline", "ambiguous", ambiguous,
                        null, 2, NOW.plusSeconds(10), new BoundedQueryCancellation()))
                        .isInstanceOf(TapstateException.class));
    }

    @Test
    void loadsJoinDimensionsFromSampledFactKeys() throws Exception {
        Map<String, FromRef> aliases = Map.of(
                "fact", FromRef.literal("orders_src.orders"),
                "dimension", FromRef.literal("orders_src.items"));
        TransformBody.Join body = new TransformBody.Join(io.tapstate.core.model.JoinEngine.BUILTIN,
                "SELECT fact.id FROM orders fact JOIN items dimension ON fact.id = dimension.parent_id");
        Step joinStep = Step.inline("joined", FromClause.aliases(aliases), body, null);
        PipelineResource pipeline = new PipelineResource("pipeline", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(joinStep),
                new ViewBlock.Inline("joined_view", FromRef.literal("joined"), "id", null), null, null, null);
        io.tapstate.core.sql.JoinTree.Source fact = new io.tapstate.core.sql.JoinTree.Source("fact", "orders");
        io.tapstate.core.sql.JoinTree.Source dimension = new io.tapstate.core.sql.JoinTree.Source("dimension", "items");
        io.tapstate.core.sql.JoinTree.Join tree = new io.tapstate.core.sql.JoinTree.Join(fact, dimension,
                io.tapstate.core.sql.JoinKind.INNER,
                List.of(new io.tapstate.core.sql.JoinTree.KeyPair(
                        new io.tapstate.core.sql.JoinTree.ColumnRef("fact", "id"),
                        new io.tapstate.core.sql.JoinTree.ColumnRef("dimension", "parent_id"))), false);
        io.tapstate.core.sql.JoinPlan plan = new io.tapstate.core.sql.JoinPlan(
                List.of(new io.tapstate.core.sql.OutputField("id", io.tapstate.core.common.TapstateType.INT64,
                        false, new io.tapstate.core.sql.Expr.Column(
                                new io.tapstate.core.sql.JoinTree.ColumnRef("fact", "id")))), tree,
                Map.of("fact", List.of("id"), "dimension", List.of("parent_id")));
        StoreBackedDagSource.CompiledJoin compiled = new StoreBackedDagSource.CompiledJoin(plan, List.of("id"),
                Map.of("dimension", List.of("parent_id")), Map.of("fact", "orders", "dimension", "items"),
                body, List.of());
        PreviewSelectionPlanner.SourceView sourceView = new PreviewSelectionPlanner.SourceView() {
            @Override
            public List<PreviewSourceTable> sourceTables(PipelineResource candidate) {
                return List.of(table(), childTable());
            }

            @Override
            public Set<String> inputSourceKeys(PipelineResource candidate) {
                return Set.of("orders_src.orders", "orders_src.items");
            }

            @Override
            public Map<String, StoreBackedDagSource.CompiledJoin> compiledJoins(PipelineResource candidate) {
                return Map.of("joined", compiled);
            }
        };
        withPlanner(sourceView, (request, calls) -> {
            if (request.selection() instanceof io.tapstate.spi.capture.BoundedSnapshotQueryRequest.AllRows) {
                return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.orders",
                        Map.of("id", 9), Map.of())));
            }
            var exact = (io.tapstate.spi.capture.BoundedSnapshotQueryRequest.ExactTuples) request.selection();
            assertThat(exact.tuples()).containsExactly(Map.of("parent_id", 9));
            return rows(List.of(Envelope.read(NOW.toEpochMilli(), "orders_src.items",
                    Map.of("parent_id", 9, "label", "priority"), Map.of())));
        }, (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample sample = planner.load("author", "pipeline", "join", pipeline,
                    null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(sample.rootSourceKeys()).containsExactly("orders_src.orders");
            assertThat(sample.rowsBySourceKey().get("orders_src.items")).hasSize(1);
            assertThat(calls).hasValue(2);
        });

        io.tapstate.core.sql.JoinTree.Join unsafeTree = new io.tapstate.core.sql.JoinTree.Join(fact, dimension,
                io.tapstate.core.sql.JoinKind.INNER,
                List.of(new io.tapstate.core.sql.JoinTree.KeyPair(
                        new io.tapstate.core.sql.JoinTree.ColumnRef("fact", "id"),
                        new io.tapstate.core.sql.JoinTree.ColumnRef("dimension", "parent_id"))), true);
        StoreBackedDagSource.CompiledJoin unsafe = new StoreBackedDagSource.CompiledJoin(
                new io.tapstate.core.sql.JoinPlan(plan.outputFields(), unsafeTree, plan.readColumns()),
                List.of("id"), Map.of("dimension", List.of("parent_id")),
                Map.of("fact", "orders", "dimension", "items"), body, List.of());
        PreviewSelectionPlanner.SourceView unsafeSources = new PreviewSelectionPlanner.SourceView() {
            @Override
            public List<PreviewSourceTable> sourceTables(PipelineResource candidate) {
                return List.of(table(), childTable());
            }

            @Override
            public Set<String> inputSourceKeys(PipelineResource candidate) {
                return Set.of("orders_src.orders", "orders_src.items");
            }

            @Override
            public Map<String, StoreBackedDagSource.CompiledJoin> compiledJoins(PipelineResource candidate) {
                return Map.of("joined", unsafe);
            }
        };
        withPlanner(unsafeSources, (request, calls) -> rows(List.of(Envelope.read(NOW.toEpochMilli(),
                "orders_src.orders", Map.of("id", 9), Map.of()))), (planner, member, calls) ->
                assertThatThrownBy(() -> planner.load("author", "pipeline", "unsafe-join", pipeline,
                        null, 1, NOW.plusSeconds(10), new BoundedQueryCancellation()))
                        .isInstanceOf(TapstateException.class));
    }

    private static void withPlanner(PreviewSelectionPlanner.SourceView sourceView, Query query, PlannerCase test)
            throws Exception {
        HazelcastProperties properties = new HazelcastProperties();
        properties.setClusterName("preview-planner-test-" + UUID.randomUUID());
        properties.setMemberPort(0);
        Config config = HazelcastConfiguration.memberConfig(properties);
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
        try {
            AtomicInteger calls = new AtomicInteger();
            BoundedSnapshotQueryPort port = new BoundedSnapshotQueryPort() {
                @Override
                public String cacheIdentity(io.tapstate.spi.capture.BoundedSnapshotQueryRequest request) {
                    return "test-connector-v1";
                }

                @Override
                public BoundedSnapshotQueryResult query(
                        io.tapstate.spi.capture.BoundedSnapshotQueryRequest request) {
                    calls.incrementAndGet();
                    return query.run(request, calls);
                }
            };
            PreviewSelectionPlanner planner = new PreviewSelectionPlanner(
                    port, new PreviewSampleCache(member), CLOCK, sourceView);
            test.run(planner, member, calls);
        } finally {
            member.shutdown();
        }
    }

    private static Object context(PreviewSelectionPlanner planner, PipelineResource pipeline,
            PreviewSelectionPlanner.SourceView sourceView) throws Exception {
        Class<?> contextType = java.util.Arrays.stream(PreviewSelectionPlanner.class.getDeclaredClasses())
                .filter(type -> type.getSimpleName().equals("Context")).findFirst().orElseThrow();
        var constructor = contextType.getDeclaredConstructor(PreviewSelectionPlanner.class, String.class,
                String.class, String.class, PipelineResource.class, PreviewSelectionPlanner.SourceView.class,
                Instant.class, BoundedQueryCancellation.class);
        constructor.setAccessible(true);
        return constructor.newInstance(planner, "author", "pipeline", "append", pipeline, sourceView,
                NOW.plusSeconds(10), new BoundedQueryCancellation());
    }

    private static Object invoke(Object target, String name, Class<?>[] parameterTypes, Object... arguments)
            throws Exception {
        var method = target.getClass().getDeclaredMethod(name, parameterTypes);
        method.setAccessible(true);
        try {
            return method.invoke(target, arguments);
        } catch (java.lang.reflect.InvocationTargetException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            throw failure;
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String name) throws Exception {
        var field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return (T) field.get(target);
    }

    private static PreviewSourceTable table() {
        return table("orders_src.orders", "orders_src");
    }

    private static PreviewSourceTable table(String key, String sourceId) {
        SourceTable model = new SourceTable("orders", List.of(new SourceField("id", "integer")), List.of("id"),
                List.of());
        return new PreviewSourceTable(key, sourceId, "test", Map.of(),
                new TableSchema("orders", List.of(new FieldSchema("id", "integer"))), model);
    }

    private static PreviewSourceTable childTable() {
        SourceTable model = new SourceTable("items", List.of(
                new SourceField("parent_id", "integer"), new SourceField("label", "varchar")),
                List.of("parent_id", "label"), List.of());
        return new PreviewSourceTable("orders_src.items", "orders_src", "test", Map.of(),
                new TableSchema("items", List.of(new FieldSchema("parent_id", "integer"),
                        new FieldSchema("label", "varchar"))), model);
    }

    private static PreviewSelectionPlanner.SourceView oneSource() {
        return sourceView(List.of(table()), Set.of("orders_src.orders"));
    }

    private static PreviewSelectionPlanner.SourceView sourceView(List<PreviewSourceTable> tables, Set<String> keys) {
        return new PreviewSelectionPlanner.SourceView() {
            @Override
            public List<PreviewSourceTable> sourceTables(PipelineResource pipeline) {
                return tables;
            }

            @Override
            public Set<String> inputSourceKeys(PipelineResource pipeline) {
                return keys;
            }
        };
    }

    private static PipelineResource nestedPipeline(Map<String, String> joinKeys) {
        Embed items = new Embed("items", joinKeys, EmbedAs.ARRAY, "items", null, null, null, null, null);
        Map<String, FromRef> aliases = Map.of(
                "root", FromRef.literal("orders_src.orders"), "items", FromRef.literal("orders_src.items"));
        Step nest = Step.inline("nest", FromClause.aliases(aliases),
                new TransformBody.Nest(null, null, new NestRoot("root", List.of("id"), null, null, List.of(items))),
                null);
        return new PipelineResource("pipeline", null, List.of(SourceRef.spec("orders_src", true)), List.of(nest),
                new ViewBlock.Inline("orders_view", FromRef.literal("nest"), "id", null), null, null, null);
    }

    private static PipelineResource nestedPipelineWithProjection() {
        Map<String, FieldRule> rules = new java.util.LinkedHashMap<>();
        rules.put("renamed_id", FieldRule.rename("id"));
        rules.put("literal", FieldRule.literal("constant"));
        rules.put("computed", FieldRule.computed("1 + 1"));
        rules.put("secret", FieldRule.drop());
        Step map = Step.inline("mapped", FromClause.list(FromRef.literal("orders_src.orders")),
                new TransformBody.MapProjection(rules), null);
        Step filter = Step.inline("filtered", FromClause.list(FromRef.literal("mapped")),
                new TransformBody.Filter("true"), null);
        Step unwind = Step.inline("unwound", FromClause.list(FromRef.literal("filtered")),
                new TransformBody.Unwind("items", "idx", false, "element", null), null);
        Embed items = new Embed("items", Map.of("parent_id", "renamed_id"), EmbedAs.ARRAY, "items",
                null, null, null, null, null);
        Map<String, FromRef> aliases = Map.of(
                "root", FromRef.literal("unwound"), "items", FromRef.literal("orders_src.items"));
        Step nest = Step.inline("nest", FromClause.aliases(aliases),
                new TransformBody.Nest(null, null,
                        new NestRoot("root", List.of("renamed_id"), null, null, List.of(items))), null);
        return new PipelineResource("pipeline", null, List.of(SourceRef.spec("orders_src", true)),
                List.of(map, filter, unwind, nest),
                new ViewBlock.Inline("orders_view", FromRef.literal("nest"), "id", null), null, null, null);
    }

    @Test
    void resolvesSingleTableAliasedSourceReferencesUsingPhysicalSourceIdAndOwnNodeConfig() throws Exception {
        InMemoryStorePort store = new InMemoryStorePort();
        var parser = new io.tapstate.core.dsl.DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: HPI
                connector: postgres
                config: { host: localhost, username: u, password: p }
                mode: cdc
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: atlas_store
                connector: mongodb
                config: { uri: mongodb://localhost:27017/test }
                """));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("HPI", "postgres", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new SourceTable("cpi_case", List.of(
                                new SourceField("hospital_code", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new SourceField("case_no", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new SourceField("patient_key", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("hospital_code", "case_no"), List.of()),
                        new SourceTable("cpi_patient", List.of(
                                new SourceField("patient_key", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new SourceField("name", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("patient_key"), List.of()),
                        new SourceTable("cpi_patient_hospital_data", List.of(
                                new SourceField("patient_key", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new SourceField("hospital_code", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("patient_key", "hospital_code"), List.of()),
                        new SourceTable("discharge_information", List.of(
                                new SourceField("hospital_code", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new SourceField("case_no", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("hospital_code", "case_no"), List.of())))));

        PipelineResource pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: mdm_case
                source:
                  - id: HPI
                    as: input_root
                    srs: true
                    nodeConfig:
                      batchReadThreadSize: 4
                  - id: HPI
                    srs: true
                  - id: HPI
                    as: input_hosp
                    srs: true
                    nodeConfig:
                      batchReadThreadSize: 8
                transforms:
                  - id: mdm_case_nest
                    type: nest
                    from:
                      root: input_root.cpi_case
                      patient: HPI.cpi_patient
                      hosp: input_hosp.cpi_patient_hospital_data
                      discharge: HPI.discharge_information
                    root:
                      from: root
                      key: [hospital_code, case_no]
                      embed:
                        - from: patient
                          on: { patient_key: patient_key }
                          as: object
                          path: cpi_patient
                          key: [patient_key]
                          embed:
                            - from: hosp
                              on: { patient_key: patient_key }
                              as: array
                              path: hospital_data
                              key: [patient_key, hospital_code]
                        - from: discharge
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: array
                          path: discharge_information
                          key: [hospital_code, case_no]
                serve:
                  from: mdm_case_nest
                  sync:
                    - id: out
                      source: atlas_store
                """);

        StoreBackedDagSource dagSource = new StoreBackedDagSource(store);
        var requests = new java.util.ArrayList<io.tapstate.spi.capture.BoundedSnapshotQueryRequest>();
        PreviewSelectionPlanner.SourceView dagView = new PreviewSelectionPlanner.SourceView() {
            @Override
            public List<PreviewSourceTable> sourceTables(PipelineResource candidate) {
                return dagSource.previewSourceTables(candidate);
            }

            @Override
            public Set<String> inputSourceKeys(PipelineResource candidate) {
                return dagSource.previewInputSourceKeys(candidate);
            }
        };
        withPlanner(dagView, (request, calls) -> {
            requests.add(request);
            return switch (request.table().name()) {
                case "cpi_case" -> rows(List.of(Envelope.read(NOW.toEpochMilli(), "cpi_case",
                        Map.of("hospital_code", "H1", "case_no", "C1", "patient_key", "P1"), Map.of())));
                case "cpi_patient" -> rows(List.of(Envelope.read(NOW.toEpochMilli(), "cpi_patient",
                        Map.of("patient_key", "P1", "name", "Ada"), Map.of())));
                case "cpi_patient_hospital_data" -> rows(List.of(Envelope.read(NOW.toEpochMilli(),
                        "cpi_patient_hospital_data",
                        Map.of("patient_key", "P1", "hospital_code", "H1"), Map.of())));
                case "discharge_information" -> rows(List.of(Envelope.read(NOW.toEpochMilli(),
                        "discharge_information",
                        Map.of("hospital_code", "H1", "case_no", "C1"), Map.of())));
                default -> rows(List.of());
            };
        }, (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample sample = planner.load("author", "mdm_case", "aliased", pipeline,
                    dagSource, 2, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(sample.rootSourceKeys()).containsExactly("input_root");
            assertThat(sample.rowsBySourceKey().keySet()).containsExactlyInAnyOrder(
                    "input_root", "HPI.cpi_patient", "input_hosp", "HPI.discharge_information");
            assertThat(requests).allSatisfy(request -> assertThat(request.sourceId()).isEqualTo("HPI"));
            assertThat(requests).filteredOn(r -> r.table().name().equals("cpi_case"))
                    .singleElement().satisfies(r -> assertThat(r.nodeConfig()).containsEntry("batchReadThreadSize", 4));
            assertThat(requests).filteredOn(r -> r.table().name().equals("cpi_patient_hospital_data"))
                    .singleElement().satisfies(r -> {
                        assertThat(r.nodeConfig()).containsEntry("batchReadThreadSize", 8);
                        var tuples = (io.tapstate.spi.capture.BoundedSnapshotQueryRequest.ExactTuples) r.selection();
                        assertThat(tuples.tuples()).containsExactly(Map.of("patient_key", "P1"));
                    });
            assertThat(requests).filteredOn(r -> r.table().name().equals("cpi_patient"))
                    .singleElement().satisfies(r -> assertThat(r.nodeConfig()).isEmpty());
        });

        // Two bindings of the same physical source selecting the same table keep their own coordinates.
        PipelineResource dualBinding = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: dual_binding
                source:
                  - id: HPI
                    srs: true
                  - id: HPI
                    as: input_alt
                    srs: true
                    nodeConfig:
                      batchReadThreadSize: 2
                transforms:
                  - id: pair_nest
                    type: nest
                    from:
                      root: HPI.cpi_case
                      alt: input_alt.cpi_case
                    root:
                      from: root
                      key: [hospital_code, case_no]
                      embed:
                        - from: alt
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: object
                          path: mirror
                          key: [hospital_code, case_no]
                serve:
                  from: pair_nest
                  sync:
                    - id: out
                      source: atlas_store
                """);
        requests.clear();
        withPlanner(dagView, (request, calls) -> {
            requests.add(request);
            return rows(List.of(Envelope.read(NOW.toEpochMilli(), "cpi_case",
                    Map.of("hospital_code", "H1", "case_no", "C1", "patient_key", "P1"), Map.of())));
        }, (planner, member, calls) -> {
            PreviewSelectionPlanner.Sample sample = planner.load("author", "dual_binding", "dual",
                    dualBinding, dagSource, 2, NOW.plusSeconds(10), new BoundedQueryCancellation());
            assertThat(sample.rootSourceKeys()).containsExactly("HPI");
            assertThat(sample.rowsBySourceKey().keySet()).containsExactlyInAnyOrder("HPI", "input_alt");
            assertThat(requests).hasSize(2);
            assertThat(requests.get(0).nodeConfig()).isEmpty();
            assertThat(requests.get(1).nodeConfig()).containsEntry("batchReadThreadSize", 2);
        });
    }

    private static BoundedSnapshotQueryResult rows(List<Envelope> rows) {
        return new BoundedSnapshotQueryResult(rows, true, false, true, 1, NOW);
    }

    private static BoundedSnapshotQueryResult result(int limit, boolean hasMore) {
        List<Envelope> rows = java.util.stream.IntStream.range(0, limit)
                .mapToObj(id -> Envelope.read(NOW.toEpochMilli(), "orders_src.orders", Map.of("id", id), Map.of()))
                .toList();
        return new BoundedSnapshotQueryResult(rows, !hasMore, hasMore, true, 1, NOW);
    }

    @FunctionalInterface
    private interface Query {
        BoundedSnapshotQueryResult run(
                io.tapstate.spi.capture.BoundedSnapshotQueryRequest request, AtomicInteger calls);
    }

    @FunctionalInterface
    private interface PlannerCase {
        void run(PreviewSelectionPlanner planner, HazelcastInstance member, AtomicInteger calls) throws Exception;
    }
}
