package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.IdentityConnectorFixture;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.PipelineLifecycleService;
import io.tapstate.control.core.PipelineStartService;
import io.tapstate.control.core.StartCheckEvaluator;
import io.tapstate.control.core.StartCheckReport;
import io.tapstate.control.core.StartDefinitionWriter;
import io.tapstate.control.core.StartIntent;
import io.tapstate.control.core.StartPlanner;
import io.tapstate.control.core.StartRefusal;
import io.tapstate.control.core.TargetProbe;
import io.tapstate.control.core.UnwindTargetIdentityCheck;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.core.common.TapstateType;
import io.tapstate.spi.store.AuditRecord;
import io.tapstate.spi.store.DiscoveredSourceModel;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class AnUnwindTargetConflictBlocksStartTest {
    @TempDir static Path directory;
    private static ConnectorRef connector;
    private final InMemoryStorePort store = new InMemoryStorePort();
    private final List<AuditRecord> audit = new ArrayList<>();
    private final DslParser parser = new DslParser();

    @BeforeAll
    static void connector() { connector = IdentityConnectorFixture.ref(directory); }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false, false", "true, false", "true, true"})
    void renamedOverlapCannotCreateStartIntentOrAudit(boolean renamedFirst, boolean blank) {
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dest
                connector: mongodb
                config: {exists: false}
                """));
        String plain = "{id: first, source: dest}, {id: second, source: dest}";
        String renamed = blank ? "{id: third, source: dest, rename: {replace: {from: orders, to: ''}}}"
                : "{id: third, source: dest, rename: {prefix: live_}}";
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                serve: {from: '/.*/', sync: [%s]}
                """.formatted(renamedFirst ? renamed + ", " + plain : plain + ", " + renamed));
        store.artifacts().save(pipeline);
        store.artifacts().save(new io.tapstate.core.model.SourceResource("src", null, "mongodb", Map.of(),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.regex(".*")), null, null));
        var tables = List.of("orders", "live_orders").stream().map(name -> new SourceTable(name, List.of(
                new SourceField("_id", "string", TapstateType.STRING)), List.of("_id"), List.of())).toList();
        store.schemas().save(new DiscoveredSourceModel("src", "mongodb", 2L, new SourceModel(tables)));
        withStart(pipeline, true, service -> {
            var refusal = catchThrowableOfType(StartRefusal.class, () -> service.start("alice", "p", List.of(), null));
            assertThat(refusal).isNotNull();
            assertThat(refusal.report().outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
            var error = blank ? io.tapstate.core.dsl.DslError.ILLEGAL_VALUE : io.tapstate.core.dsl.DslError.COMPOSITION;
            assertThat(refusal.report().findings()).singleElement().satisfies(finding -> {
                assertThat(finding.params()).containsEntry("reasonCode", error.code());
                assertThat(finding.message()).contains("serve.sync.rename", (String) finding.params().get("reason"));
                if (blank) assertThat(finding.message()).contains("orders", "a non-blank target table name");
                else assertThat(finding.message()).contains("live_orders", "dest", "without a shared Union");
                assertThat(finding.actions()).isEmpty();
            });
            assertThat(store.desired().pipelineIds()).isEmpty();
            assertThat(audit).isEmpty();
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"id,false", "cust_no,false", "cust_no,true"})
    void directAndForwardedStartRequireCompatiblePhysicalKeys(String key, boolean explicit) {
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: other
                connector: mongodb
                config: {exists: false, host: other}
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dest
                connector: mongodb
                config: {exists: false}
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mysql
                mode: cdc
                tables: [customers]
                """));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                transforms:
                  - id: forwarded
                    type: nest
                    from: {c: customers}
                    root: {from: c, key: [%s], embed: []}
                serve: {from: [customers, forwarded], sync: [%s]}
                """.formatted(key, explicit
                        ? "{id: sink, source: dest, match_fields: [id]}, {id: sink2, source: other, match_fields: [cust_no]}"
                        : "{id: sink, source: dest, rename: {prefix: live_}}"));
        store.artifacts().save(pipeline);
        var customer = new SourceTable("customers", List.of(new SourceField("id", "int"),
                new SourceField("cust_no", "string")), List.of("id"), List.of());
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 2L, new SourceModel(List.of(customer))));
        withStart(pipeline, true, service -> {
            if (key.equals("id")) {
                var started = service.start("alice", "p", List.of(), null);
                assertThat(started.report().outcome()).isEqualTo(StartCheckReport.Outcome.READY);
                assertThat(store.desired().pipelineIds()).containsExactly("p");
                assertThat(audit).extracting(AuditRecord::operationId).containsExactly("pipeline.start");
                return;
            }
            var refusal = catchThrowableOfType(StartRefusal.class, () -> service.start("alice", "p", List.of(), null));
            assertThat(refusal).isNotNull();
            assertThat(refusal.report().outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
            assertThat(refusal.report().findings()).singleElement().satisfies(finding -> {
                assertThat(finding.params()).containsEntry("reasonCode", ActuationError.STREAM_LANDS_TWO_WAYS.code());
                assertThat(finding.message()).contains("Pipeline p", "customers", "forwarded", "different keys");
                assertThat(finding.actions()).isEmpty();
            });
            assertThat(store.desired().pipelineIds()).isEmpty();
            assertThat(audit).isEmpty();
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"missing", "shared", "field"})
    void invalidMatchTargetsCannotCreateIntentUntilDiscoveryIsRestored(String problem) {
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dest
                connector: mongodb
                config: {exists: false}
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mysql
                mode: cdc
                tables: ['/.*orders/']
                """));
        boolean shared = problem.equals("shared");
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                serve:
                  from: '/.*orders/'
                  sync:
                    - id: sink
                      source: dest
                      rename: %s
                      match_fields_by_table: {special: [id]}
                """.formatted(shared ? "{map: {orders: special, other_orders: special}}"
                        : "{prefix: live_, literalTables: [src.orders], map: {src.orders: special}}"));
        store.artifacts().save(pipeline);
        for (boolean restored : List.of(false, true)) {
            var tables = new ArrayList<SourceTable>();
            tables.add(new SourceTable("orders", List.of(new SourceField("id", "int", TapstateType.INT64),
                    new SourceField("tag", "string", TapstateType.STRING)), List.of("id"), List.of()));
            if (restored || !problem.equals("missing")) {
                String key = !restored && problem.equals("field") ? "other_id" : "id";
                var tag = !restored && shared ? new SourceField("tag", "int", TapstateType.INT64)
                        : new SourceField("tag", "string", TapstateType.STRING);
                tables.add(new SourceTable(shared ? "other_orders" : "src.orders", List.of(
                        new SourceField(key, "int", TapstateType.INT64), tag), List.of(key), List.of()));
            }
            store.schemas().save(new DiscoveredSourceModel("src", "mysql", restored ? 3L : 2L, new SourceModel(tables)));
            withStart(pipeline, true, service -> {
                if (restored) {
                    var started = service.start("alice", "p", List.of(), null);
                    assertThat(started.report().outcome()).isEqualTo(StartCheckReport.Outcome.READY);
                    assertThat(started.report().plan()).anySatisfy(entry -> assertThat(entry.target().table()).isEqualTo("special"));
                    assertThat(store.desired().pipelineIds()).containsExactly("p");
                    assertThat(audit).extracting(AuditRecord::operationId).containsExactly("pipeline.start");
                    return;
                }
                var refusal = catchThrowableOfType(StartRefusal.class, () -> service.start("alice", "p", List.of(), null));
                assertThat(refusal).isNotNull();
                assertThat(refusal.report().outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
                assertThat(refusal.report().findings()).singleElement().satisfies(finding -> {
                    String code = problem.equals("missing") ? ActuationError.SYNC_MATCH_TABLE_UNKNOWN.code()
                            : io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code();
                    assertThat(finding.params()).containsEntry("reasonCode", code);
                    assertThat(finding.message()).contains("special", "sink");
                    if (shared) assertThat(finding.message()).contains("incompatible-field:tag");
                    if (problem.equals("field")) assertThat(finding.message()).contains("'id'", "top-level");
                    assertThat(finding.actions()).isEmpty();
                });
                assertThat(store.desired().pipelineIds()).isEmpty();
                assertThat(audit).isEmpty();
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"compatible", "field", "key"})
    void renamedUnionMustHaveCompatibleTargetsBeforeStart(String difference) {
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dest
                connector: mongodb
                config: {exists: false}
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mysql
                mode: cdc
                tables: [old_orders, orders]
                """));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                transforms: [{id: merged, type: union, from: [src.old_orders, src.orders]}]
                serve: {from: merged, sync: [{id: sink, source: dest, rename: {replace: {from: old_, to: ''}}}]}
                """);
        store.artifacts().save(pipeline);
        var tables = List.of("old_orders", "orders").stream().map(name -> {
            boolean changed = name.equals("orders");
            var fields = List.of(new SourceField("id", "int", TapstateType.INT64),
                    changed && difference.equals("field") ? new SourceField("external", "int", TapstateType.INT64)
                            : new SourceField("external", "string", TapstateType.STRING));
            return new SourceTable(name, fields, List.of(changed && difference.equals("key") ? "external" : "id"), List.of());
        }).toList();
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 2L, new SourceModel(tables)));
        withStart(pipeline, true, service -> {
            if (difference.equals("compatible")) {
                var started = service.start("alice", "p", List.of(), null);
                assertThat(started.report().outcome()).isEqualTo(StartCheckReport.Outcome.READY);
                assertThat(started.report().plan()).singleElement().satisfies(entry -> assertThat(entry.target().table()).isEqualTo("orders"));
                assertThat(store.desired().pipelineIds()).containsExactly("p");
                assertThat(audit).extracting(AuditRecord::operationId).containsExactly("pipeline.start");
                return;
            }
            var refusal = catchThrowableOfType(StartRefusal.class, () -> service.start("alice", "p", List.of(), null));
            assertThat(refusal).isNotNull();
            assertThat(refusal.report().outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
            assertThat(refusal.report().findings()).singleElement().satisfies(finding -> {
                assertThat(finding.params()).containsEntry("reasonCode", io.tapstate.core.dsl.DslError.COMPOSITION.code());
                assertThat(finding.message()).contains("serve.sync", "incompatible models for target orders");
                assertThat(finding.actions()).isEmpty();
            });
            assertThat(store.desired().pipelineIds()).isEmpty();
            assertThat(audit).isEmpty();
        });
    }

    @Test
    void twoStreamsInOneSinkReturnARefusalBeforeAnyDesiredOrAuditWrite() {
        var pipeline = pipeline("orders", "mongodb", "original_b");
        withStart(pipeline, service -> {
            var checks = service.checks(pipeline.id(), StartIntent.START);
            assertThat(checks.outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
            var refusal = catchThrowableOfType(StartRefusal.class,
                    () -> service.start("alice", pipeline.id(), List.of(), null));
            assertThat(refusal.report().outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
            assertThat(refusal.report().findings()).hasSize(2).allSatisfy(finding -> {
                assertThat(finding.code()).isEqualTo("TS0290003");
                assertThat(finding.params()).containsEntry("reason", "target-key-conflict");
            });
            assertThat(refusal.report().findings()).extracting(StartCheckReport.Finding::key).doesNotHaveDuplicates();
            assertThat(refusal.report().findings()).extracting(finding -> finding.params().get("stream"))
                    .containsExactlyInAnyOrder("a.orders", "b.orders");
            assertThat(refusal.report().findings()).allSatisfy(finding ->
                    assertThat(finding.subject().label()).contains(finding.params().get("stream").toString()));
            assertThat(store.desired().pipelineIds()).isEmpty();
            assertThat(audit).isEmpty();
        });
    }

    @Test
    void separatorsInSourceAndSinkIdsCannotCollapseDistinctFindings() {
        var pipeline = pipeline("orders", "mongodb", "original_b", "y/z", "z",
                "[{id: out, source: dest}, {id: out/y, source: dest}]");
        withStart(pipeline, service -> {
            var refusal = catchThrowableOfType(StartRefusal.class,
                    () -> service.start("alice", pipeline.id(), List.of(), null));
            assertThat(refusal.report().outcome()).isEqualTo(StartCheckReport.Outcome.BLOCKED);
            assertThat(refusal.report().findings()).hasSize(4).allSatisfy(finding -> {
                assertThat(finding.code()).isEqualTo("TS0290003");
                assertThat(finding.params()).containsEntry("reason", "target-key-conflict");
            });
            assertThat(refusal.report().findings()).extracting(StartCheckReport.Finding::key).doesNotHaveDuplicates();
            assertThat(store.desired().pipelineIds()).isEmpty();
            assertThat(audit).isEmpty();
        });
    }

    @Test
    void twoStreamsWithTheSameAutomaticMappingCanStart() {
        accepts(pipeline("orders", "mongodb", "original_a"), "automatic");
    }

    @Test
    void differentTargetTablesKeepTheirIndependentMappings() {
        accepts(pipeline("other_orders", "mongodb", "original_b"), "automatic");
    }

    @Test
    void compatibleTargetsDoNotRejectUnusedPreservedFieldDifferences() {
        accepts(pipeline("orders", "postgresql", "original_b"), "not-required");
    }

    private void accepts(PipelineResource pipeline, String status) {
        withStart(pipeline, service -> {
            var outcome = service.start("alice", pipeline.id(), List.of(), null);
            assertThat(outcome.report().outcome()).isEqualTo(StartCheckReport.Outcome.READY);
            assertThat(outcome.report().findings()).hasSize(2).allSatisfy(finding ->
                    assertThat(finding.params()).containsEntry("identityStatus", status));
            assertThat(outcome.report().findings()).extracting(StartCheckReport.Finding::key).doesNotHaveDuplicates();
            assertThat(store.desired().read(pipeline.id())).isPresent();
            assertThat(audit).extracting(AuditRecord::operationId).containsExactly("pipeline.start");
        });
    }

    private void withStart(PipelineResource pipeline, java.util.function.Consumer<PipelineStartService> assertion) {
        withStart(pipeline, false, assertion);
    }

    private void withStart(PipelineResource pipeline, boolean registered, java.util.function.Consumer<PipelineStartService> assertion) {
        var identities = new StoreBackedTargetIdentities(store, id -> connector);
        var dag = new StoreBackedDagSource(store);
        var clock = Clock.systemUTC();
        var lifecycle = new PipelineLifecycleService(new ArtifactQueryService(store.artifacts()), store.desired(),
                new AuditGate(audit::add, clock), store.state()::read);
        var catalog = io.tapstate.messages.MessageCatalog.bundled();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var evaluator = new StartCheckEvaluator(registered
                    ? io.tapstate.control.core.StartChecks.registered(identities)
                    : List.of(new UnwindTargetIdentityCheck(identities)),
                    new StartPlanner(id -> List.of(), store.meta(), dag::writeTargets),
                    (connection, table) -> TargetProbe.TargetRows.EMPTY, (code, params) -> catalog.render(code, params).message(),
                    executor, clock, Duration.ofSeconds(10), Duration.ofSeconds(2));
            StartDefinitionWriter definitions = (principal, changed, hash, changes) -> {
                throw new AssertionError("identity findings must not rewrite the definition");
            };
            assertion.accept(new PipelineStartService(lifecycle, evaluator, definitions));
        }
        assertThat(store.artifacts().get(pipeline.id())).contains(pipeline);
    }

    private PipelineResource pipeline(String secondTable, String targetConnector, String secondField) {
        return pipeline(secondTable, targetConnector, secondField, "a", "b", "[{id: out, source: dest}]");
    }

    private PipelineResource pipeline(String secondTable, String targetConnector, String secondField,
            String firstSource, String secondSource, String sinks) {
        source(firstSource, "orders");
        source(secondSource, secondTable);
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dest
                connector: %s
                config: {exists: false}
                """.formatted(targetConnector)));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [%s, %s]
                transforms:
                  - {id: ua, type: unwind, from: %s.orders, path: items, include_array_index: position, source_id_field: original_a}
                  - {id: ub, type: unwind, from: %s.%s, path: items, include_array_index: position, source_id_field: %s}
                  - {id: combined, type: union, from: [ua, ub]}
                serve: {from: combined, sync: %s}
                """.formatted(firstSource, secondSource, firstSource, secondSource, secondTable, secondField, sinks));
        store.artifacts().save(pipeline);
        return pipeline;
    }

    private void source(String id, String table) {
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                mode: cdc
                tables: [%s]
                """.formatted(id, table)));
        store.schemas().save(new DiscoveredSourceModel(id, "mongodb", 1L, new SourceModel(List.of(
                new SourceTable(table, List.of(new SourceField("_id", "string", TapstateType.STRING),
                        new SourceField("items", "array", TapstateType.JSON)), List.of("_id"), List.of())))));
    }
}
