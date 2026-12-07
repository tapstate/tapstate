package io.tapstate.adapters.pdk;

import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;
import io.tapstate.core.common.NumericType;
import io.tapstate.core.common.StringType;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.sink.*;
import io.tapstate.spi.store.*;
import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class ScopedTargetPreparationTest {
    @Test
    void onlyAFreshPreparationCanCreateAMissingSelectedTable(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
            throws Throwable {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("id"));
        var store = new Receipts(new ArrayList<>(), target);
        var receipts = binding(store);
        var targets = Map.of("orders_stream", target);
        Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks = Map.of("orders_stream", evidence -> {});
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of("exists", false))) {
            assertThat(PdkSinkKeyConstraints.checkExisting(connector, targets, checks, receipts, false))
                    .containsExactly("orders");
            receipts.complete(receipts.begin(target), true);
            assertThatThrownBy(() -> PdkSinkKeyConstraints.checkExisting(connector, targets, checks, binding(store), false))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failure.args()).containsEntry("table", "orders");
                    });
        }
    }

    @Test
    void checksStoredKeyTypesOnceAndSkipsTheTargetQueryOnResume(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
            throws Throwable {
        var target = new TargetTable("orders", List.of(
                new TargetField("id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("tenant", "text", false, io.tapstate.core.common.TapstateType.STRING)),
                List.of(), null, List.of("tenant", "id"));
        var store = new Receipts(new ArrayList<>(), target);
        var receipts = binding(store);
        var calls = new ArrayList<String>();
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                calls.add(command.getCommand());
                assertThat(command.getParams().get("pipeline").toString()).contains("$tenant", "$id", "string", "int", "long");
                out.accept(new io.tapdata.pdk.apis.entity.ExecuteResult<>().result(List.of(Map.of("invalid", List.of()))));
            });
            PdkSinkKeyConstraints.verifyStoredKeys(connector, List.of(target), receipts);
            receipts.complete(receipts.begin(target), false);
            PdkSinkKeyConstraints.verifyStoredKeys(connector, List.of(target), binding(store));
            assertThat(calls).containsExactly("aggregate");
        }
    }

    private static final PipelineIntentScope SCOPE=new PipelineIntentScope("cluster",1,"cache","pipeline",7);
    private static final PipelineNode NODE=new PipelineNode("pipeline","sink");
    private static final WorkloadClaimFence CLAIM=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"pipeline"),new WorkloadOwner("node","boot"),3,4,1);
    private static final TargetTable TARGET=new TargetTable("orders",List.of(new TargetField("id","bigint",true)),List.of(new TargetIndex(List.of("id"),true)));
    private static final TargetTable DEFERRED = new TargetTable("orders", List.of(
            new TargetField("id", "bigint", true), TargetField.deferredDecimal("amount", decimalType())),
            List.of(new TargetIndex(List.of("id"), true)));

    @Test
    void closeWaitsForAnActiveSnapshotPreparation(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var connectorCleanup = new java.util.concurrent.CountDownLatch(1);
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        var connector = PdkConnector.open("demo", new ConnectorRef(List.of(Synthetic.countingSink(directory)),
                "synthetic.CountingSink", "2.0.8", null), Map.of());
        connector.functions().supportCreateTableV2(functions(calls).getCreateTableV2Function());
        connector.functions().supportClearTable((context, event) -> {
            entered.countDown();
            boolean interrupted = false;
            while (release.getCount() != 0) {
                try {
                    release.await();
                } catch (InterruptedException stopping) {
                    interrupted = true;
                }
            }
            if (interrupted) throw new InterruptedException("held preparation interrupted");
        });
        var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                NODE, OnFullLoad.CLEAR, true);
        try (var tasks = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
                var writer = new PdkSinkWriter(connector, connector.functions().getWriteRecordFunction(), config,
                        Map.of("input", DEFERRED), null, true, connectorCleanup::countDown,
                        PipelineNode.Purpose.SYNC, binding(store))) {
            var preparing = tasks.submit(() -> writer.snapshotDelivered("input"));
            try {
                assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var closing = tasks.submit(writer::close);
                assertThat(connectorCleanup.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> closing.get(200, java.util.concurrent.TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                release.countDown();
                closing.get(5, java.util.concurrent.TimeUnit.SECONDS);
                assertThatThrownBy(() -> preparing.get(5, java.util.concurrent.TimeUnit.SECONDS))
                        .hasCauseInstanceOf(TapstateException.class);
            } finally {
                release.countDown();
            }
        } finally {
            connector.close();
        }
    }

    @Test
    void aNewDeferredUnwindTargetVerifiesItsLogicalIndexAfterPreparation(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var calls = new ArrayList<String>();
        var indexes = new ArrayList<io.tapdata.entity.schema.TapIndex>();
        var deferredUnwind = new TargetTable("orders", List.of(
                new TargetField("_id", "string", true, io.tapstate.core.common.TapstateType.STRING),
                new TargetField("position", "long", true, io.tapstate.core.common.TapstateType.INT64),
                TargetField.deferredDecimal("amount", decimalType())),
                List.of(new TargetIndex(List.of("_id", "position"), true)),
                new UnwindIdentity(List.of("_id"), "_unwind_source_id"));
        var targets = Map.of("expanded", deferredUnwind);
        var config = new SinkConfig("mongodb", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                NODE, OnFullLoad.CLEAR, true);
        var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of());
        connector.functions().supportGetTableNamesFunction((context, size, out) ->
                out.accept(indexes.isEmpty() ? List.of() : List.of("orders")));
        connector.functions().supportClearTable((context, event) -> calls.add("clear"));
        connector.functions().supportCreateIndex((context, model, event) -> indexes.addAll(event.getIndexList()));
        connector.functions().supportQueryIndexes((context, table, out) -> out.accept(List.copyOf(indexes)));
        var frozen = PdkTargetIdentityPlanner.assess(connector, config, targets);
        var store = new Receipts(calls, frozen.get("expanded").target());
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            throw new AssertionError("the empty snapshot cannot write rows");
        }, config, targets, null, true, null, PipelineNode.Purpose.SYNC, binding(store), frozen)) {
            writer.prepareTargets();
            assertThat(indexes).isEmpty();
            assertThat(calls).isEmpty();

            writer.snapshotDelivered("expanded");

            assertThat(indexes).anySatisfy(index -> {
                assertThat(index.getUnique()).isTrue();
                assertThat(index.getIndexFields()).extracting(io.tapdata.entity.schema.TapIndexField::getName)
                        .containsExactly("_unwind_source_id", "position");
            });
            assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.READY);
        }
    }

    @Test
    void emptyDeferredSnapshotPreparesAtTheDeliveredBoundaryWithoutWritingRows(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        var connector = PdkConnector.open("demo", new ConnectorRef(List.of(Synthetic.countingSink(directory)),
                "synthetic.CountingSink", "2.0.8", null), Map.of());
        var configured = functions(calls);
        connector.functions().supportCreateTableV2(configured.getCreateTableV2Function());
        connector.functions().supportClearTable(configured.getClearTableFunction());
        connector.functions().supportCreateIndex(configured.getCreateIndexFunction());
        var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                NODE, OnFullLoad.CLEAR, true);
        try (var writer = new PdkSinkWriter(connector,
                (context, events, table, result) -> { throw new AssertionError("an empty snapshot cannot write rows"); },
                config, Map.of("input", DEFERRED), null, true, null, PipelineNode.Purpose.SYNC, binding(store))) {
            writer.prepareTargets();
            assertThat(calls).isEmpty();
            writer.snapshotDelivered("input");
            writer.snapshotDelivered("input");
            assertThat(calls).containsExactly("issued", "create", "clear", "ready", "index");
            assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.READY);
        }
    }

    @Test
    void invalidDeferredValuesCannotClearOrWriteTheTarget(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        var connector = PdkConnector.open("demo", new ConnectorRef(List.of(Synthetic.countingSink(directory)),
                "synthetic.CountingSink", "2.0.8", null), Map.of());
        connector.functions().supportClearTable((context, event) -> calls.add("clear"));
        var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                NODE, OnFullLoad.CLEAR, true);
        var event = io.tapstate.core.event.Envelope.insert(1L, "input", Map.of("id", 1L, "amount", new BigDecimal("1.25")), null);
        try (var writer = new PdkSinkWriter(connector,
                (context, events, table, result) -> { throw new AssertionError("unvalidated output cannot be written"); },
                config, Map.of("input", DEFERRED), null, true, null, PipelineNode.Purpose.SYNC, binding(store))) {
            assertThatThrownBy(() -> writer.write(List.of(event)).toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("matching source numeric descriptor");
            assertThat(calls).isEmpty();
            assertThat(store.held.revision()).isZero();
        }
    }

    @Test
    void deferredWritesPrepareOnceAfterBothImagesHaveBeenValidated(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        var connector = PdkConnector.open("demo", new ConnectorRef(List.of(Synthetic.countingSink(directory)),
                "synthetic.CountingSink", "2.0.8", null), Map.of());
        var configured = functions(calls);
        connector.functions().supportCreateTableV2(configured.getCreateTableV2Function());
        connector.functions().supportClearTable(configured.getClearTableFunction());
        connector.functions().supportCreateIndex(configured.getCreateIndexFunction());
        var number = decimalType();
        var type = new io.tapdata.entity.schema.type.TapNumber().fixed(number.fixed()).precision(number.precision())
                .scale(number.scale()).minValue(number.minValue()).maxValue(number.maxValue());
        var original = new io.tapstate.core.event.ConvertedValue(new BigDecimal("1.25"), "DECIMAL128",
                "TapNumberValue", PdkJsonProvider.parser().toJson(type), null);
        var event = io.tapstate.core.event.Envelope.update(1L, "input",
                Map.of("id", 1L, "amount", original), Map.of("id", 1L, "amount", "changed"), null);
        var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                NODE, OnFullLoad.CLEAR, true);
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.READY);
            assertThat(table.getNameFieldMap()).containsOnlyKeys("id");
            var update = (io.tapdata.entity.event.dml.TapUpdateRecordEvent) events.getFirst();
            assertThat(update.getBefore()).containsEntry("amount", new BigDecimal("1.25"));
            assertThat(update.getAfter()).containsEntry("amount", "changed");
            calls.add("write");
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, 1L, 0L));
        }, config, Map.of("input", DEFERRED), null, true, null, PipelineNode.Purpose.SYNC, binding(store))) {
            assertThat(writer.write(List.of(event)).toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS).written())
                    .isEqualTo(1);
            assertThat(writer.write(List.of(event)).toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS).written())
                    .isEqualTo(1);
        }
        assertThat(calls).containsExactly("issued", "create", "clear", "ready", "index", "write", "write");
    }

    @Test
    void theEmptySnapshotBoundaryRetainsCodedFailuresAndCodesConnectorFailures(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var ref = new ConnectorRef(List.of(Synthetic.countingSink(directory)), "synthetic.CountingSink", "2.0.8", null);
        var coded = new TapstateException(ConnectorError.WRITE_FAILED, Map.of("connector", "demo"), null);
        for (var failure : List.of(coded, new IllegalStateException("clear failed"))) {
            var calls = new ArrayList<String>();
            var store = new Receipts(calls, DEFERRED);
            var connector = PdkConnector.open("demo", ref, Map.of());
            connector.functions().supportCreateTableV2((context, event) -> CreateTableOptions.create().tableExists(true));
            connector.functions().supportClearTable((context, event) -> { throw failure; });
            var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                    NODE, OnFullLoad.CLEAR, true);
            try (var writer = new PdkSinkWriter(connector,
                    (context, events, table, result) -> { throw new AssertionError("no rows expected"); },
                    config, Map.of("input", DEFERRED), null, true, null, PipelineNode.Purpose.SYNC, binding(store))) {
                if (failure == coded) {
                    assertThatThrownBy(() -> writer.snapshotDelivered("input")).isSameAs(coded);
                } else {
                    assertThatThrownBy(() -> writer.snapshotDelivered("input"))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    error -> assertThat(error.code()).isEqualTo(ConnectorError.WRITE_FAILED))
                            .hasCause(failure);
                }
                assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.PREPARING);
            }
        }
    }

    @Test
    void aDeferredPreparedWriterClaimsClearOnceAndReusesTheConfirmedReceipt() throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        var functions = functions(calls);
        var first = deferredPreparation(functions, store, () -> {});

        first.prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED));
        int readsAfterPreparing = store.reads;
        first.prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED));
        assertThat(store.reads).isEqualTo(readsAfterPreparing);
        assertThat(calls).containsExactly("issued", "clear", "create", "ready", "index");
        assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.READY);

        calls.clear();
        deferredPreparation(functions, store, () -> {}).prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED));
        assertThat(calls).containsExactly("index");
    }

    @Test
    void aDeferredWriterLosingTheClaimUsesTheOtherWritersReadyReceipt() throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        store.beforeBegin = () -> {
            store.held = new SinkPreparationStore.Snapshot(store.held.input(), store.held.operationId(), 2,
                    SinkPreparationStore.Phase.READY, CLAIM, new SinkPreparationStore.Result(false));
        };

        deferredPreparation(functions(calls), store, () -> {}).prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED));

        assertThat(calls).containsExactly("index");
        assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.READY);
    }

    @Test
    void anInterruptedDeferredWaitDoesNotReplayAnUnknownClear() {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        store.begin(store.held.input());
        calls.clear();
        var preparation = deferredPreparation(functions(calls), store, () -> {});
        var table = TargetTapTable.build(DEFERRED);
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> preparation.prepareForWrite(DEFERRED, table))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(store.held.revision()).isEqualTo(1);
            assertThat(calls).isEmpty();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void waitingDeferredWritersObserveTheFirstWritersCompletion() throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        store.begin(store.held.input());
        calls.clear();
        var waitingReads = new java.util.concurrent.CountDownLatch(1);
        store.onLoad = () -> {
            if (store.reads >= 3) waitingReads.countDown();
        };
        try (var workers = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var waiting = workers.submit(() -> org.junit.jupiter.api.Assertions.assertDoesNotThrow(() ->
                    deferredPreparation(functions(calls), store, () -> {})
                            .prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED))));
            try {
                assertThat(waitingReads.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(waiting).isNotDone();
                store.complete(new Receipts.Original(store.held), new SinkPreparationStore.Result(false));
                waiting.get(3, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                waiting.cancel(true);
            }
        }
        assertThat(calls).containsExactly("ready", "index");
    }

    @Test
    void aNewExecutionRefusesAnUnconfirmedClearFromItsPredecessor() {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        store.begin(store.held.input());
        calls.clear();
        var next = new WorkloadClaimFence(CLAIM.key(), CLAIM.owner(), CLAIM.claimGeneration() + 1,
                CLAIM.executionGeneration() + 1, CLAIM.topologyRevision());
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var preparation = deferredPreparation(functions(calls), store, () -> {
            if (checks.incrementAndGet() > 2) throw new AssertionError("waiting on a former execution");
        }, next);

        assertThatThrownBy(() -> preparation.prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED)))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        assertThat(store.held.revision()).isEqualTo(1);
        assertThat(calls).isEmpty();
    }

    @Test
    void aWaitingWriterStopsWhenItsExecutionIsFenced() {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls, DEFERRED);
        store.begin(store.held.input());
        calls.clear();
        var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var preparation = deferredPreparation(functions(calls), store, () -> {
            if (checks.incrementAndGet() == 3) throw fenced;
        });

        assertThatThrownBy(() -> preparation.prepareForWrite(DEFERRED, TargetTapTable.build(DEFERRED)))
                .isSameAs(fenced);
        assertThat(store.held.revision()).isEqualTo(1);
        assertThat(calls).isEmpty();
    }

    private static NumericType decimalType() {
        return new NumericType(null, true, null, null, new BigDecimal("-99999999.99"),
                new BigDecimal("99999999.99"), 10, 2);
    }

    private static PdkTargetPreparation deferredPreparation(ConnectorFunctions functions, Receipts store, Runnable active) {
        return deferredPreparation(functions, store, active, CLAIM);
    }

    private static PdkTargetPreparation deferredPreparation(ConnectorFunctions functions, Receipts store, Runnable active,
            WorkloadClaimFence execution) {
        var bound = new PdkSinkPreparations(store, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true)
                .forExecution(execution);
        return new PdkTargetPreparation("mongodb", null, functions, OnFullLoad.CLEAR, true,
                NODE, null, true, PipelineNode.Purpose.SYNC, active, bound);
    }
    @Test void knownPreparationIsPublishedBeforeIndexAndRestartNeverClearsOrCreatesAgain()throws Throwable {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var functions=functions(calls);
        functions.supportCreateIndex((context,table,event) -> {assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.READY);calls.add("index-failed");throw new IllegalStateException("index failed");});
        assertThatThrownBy(() -> preparation("mysql",functions,store,() -> {}).prepare(TARGET,TargetTapTable.build(TARGET))).hasMessage("index failed");
        assertThat(calls).containsExactly("issued","create","clear","ready","index-failed");calls.clear();
        functions.supportCreateIndex((context,table,event) -> calls.add("index"));
        preparation("mysql",functions,store,() -> {}).prepare(TARGET,TargetTapTable.build(TARGET));assertThat(calls).containsExactly("index");
    }
    @Test void unknownExternalClearCannotBeIssuedAgainAfterReopening()throws Throwable {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var functions=functions(calls);
        functions.supportClearTable((context,event) -> {calls.add("clear-unknown");throw new IllegalStateException("response lost");});
        assertThatThrownBy(() -> preparation("mongodb",functions,store,() -> {}).prepare(TARGET,TargetTapTable.build(TARGET))).hasMessage("response lost");
        assertThat(calls).containsExactly("issued","clear-unknown");calls.clear();
        assertThatThrownBy(() -> preparation("mongodb",functions,store,() -> {}).prepare(TARGET,TargetTapTable.build(TARGET))).isInstanceOf(TapstateException.class);
        assertThat(calls).isEmpty();assertThat(store.held.revision()).isEqualTo(1);
    }
    @Test void losingOriginalAuthorityAfterTargetClearCannotPublishReady()throws Throwable {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var active=new AtomicBoolean(true);var functions=functions(calls);
        functions.supportClearTable((context,event) -> {calls.add("clear");active.set(false);});
        assertThatThrownBy(() -> preparation("mysql",functions,store,() -> {if(!active.get())throw refused();}).prepare(TARGET,TargetTapTable.build(TARGET))).isInstanceOf(TapstateException.class);
        assertThat(calls).containsExactly("issued","create","clear");assertThat(store.held.phase()).isEqualTo(SinkPreparationStore.Phase.PREPARING);
    }
    @Test void preparedWriterRequiresReadyWithoutEverPreparingTheTarget() {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var binding=binding(store);
        assertThatThrownBy(() -> binding.requireReady(TARGET)).isInstanceOf(TapstateException.class);assertThat(calls).isEmpty();
        var attempt=store.begin(store.held.input());store.complete(attempt,new SinkPreparationStore.Result(true));calls.clear();binding.requireReady(TARGET);assertThat(calls).isEmpty();
    }
    @Test void preparedWritesReuseOnlyTheExactReadyModel() throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls);
        store.complete(store.begin(store.held.input()), new SinkPreparationStore.Result(true));
        calls.clear();
        var preparation = new PdkTargetPreparation("demo", null, functions(calls), OnFullLoad.CLEAR, true,
                NODE, null, true, PipelineNode.Purpose.SYNC, () -> {}, binding(store));

        preparation.prepare(TARGET, TargetTapTable.build(TARGET));
        int readsAtOpen = store.reads;
        preparation.prepareForWrite(TARGET, TargetTapTable.build(TARGET));
        preparation.prepareForWrite(TARGET, TargetTapTable.build(TARGET));
        assertThat(store.reads).isEqualTo(readsAtOpen);
        assertThat(calls).isEmpty();

        var changed = new TargetTable(TARGET.name(), List.of(new TargetField("different", "bigint", true)));
        assertThatThrownBy(() -> preparation.prepareForWrite(changed, TargetTapTable.build(changed)))
                .isInstanceOf(TapstateException.class);
        assertThat(store.reads).isEqualTo(readsAtOpen + 1);
    }

    @Test void createdPrimaryKeyResultIsReusedWhenIndexRetryOpensAgain()throws Throwable {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var functions=functions(calls);
        functions.supportCreateTableV2((context,event) -> {calls.add("create-new");return new CreateTableOptions().tableExists(false);});
        preparation("mysql",functions,store,() -> {}).prepare(TARGET,TargetTapTable.build(TARGET));assertThat(calls).containsExactly("issued","create-new","ready");calls.clear();
        preparation("mysql",functions,store,() -> {}).prepare(TARGET,TargetTapTable.build(TARGET));assertThat(calls).isEmpty();assertThat(store.held.result().created()).isTrue();
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"policy","node","purpose","mode"})
    void differentActualPreparationCannotConsumeTheOriginalReceipt(String change) {
        var calls=new ArrayList<String>();var store=new Receipts(calls);
        assertThatThrownBy(() -> new PdkTargetPreparation("mysql",null,functions(calls),
                change.equals("policy")?OnFullLoad.APPEND:OnFullLoad.CLEAR,!change.equals("mode"),
                change.equals("node")?new PipelineNode("pipeline","other"):NODE,null,false,
                change.equals("purpose")?PipelineNode.Purpose.VIEW:PipelineNode.Purpose.SYNC,() -> {},binding(store))
                .prepare(TARGET,TargetTapTable.build(TARGET))).isInstanceOf(TapstateException.class);
        assertThat(calls).isEmpty();assertThat(store.held.revision()).isZero();
    }
    @Test void openingReceiptMemoRejectsChangedModelsAndRunsTheActiveGuard() throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls);
        store.complete(store.begin(store.held.input()), new SinkPreparationStore.Result(true));
        var receipts = binding(store);
        receipts.requireReady(List.of(TARGET));
        var active = new AtomicBoolean(true);
        var preparation = new PdkTargetPreparation("demo", null, functions(calls), OnFullLoad.CLEAR, true,
                NODE, null, true, PipelineNode.Purpose.SYNC, () -> { if (!active.get()) throw refused(); }, receipts);
        int before = store.reads;
        preparation.prepareAtOpen(TARGET, TargetTapTable.build(TARGET));
        assertThat(store.reads).isEqualTo(before);
        var changed = new TargetTable(TARGET.name(), List.of(new TargetField("changed", "int", true)));
        assertThatThrownBy(() -> preparation.prepareAtOpen(changed, TargetTapTable.build(changed)))
                .isInstanceOf(TapstateException.class);
        assertThat(store.reads).isEqualTo(before + 1);
        active.set(false);
        assertThatThrownBy(() -> preparation.prepareAtOpen(TARGET, TargetTapTable.build(TARGET)))
                .isInstanceOf(TapstateException.class);
        assertThat(store.reads).isEqualTo(before + 1);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aNewOpeningRejectsUnavailableReceiptsAndRuntimePreparationStillReads(boolean missing) throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls);
        store.complete(store.begin(store.held.input()), new SinkPreparationStore.Result(true));
        var first = binding(store);
        first.requireReady(List.of(TARGET));
        var row = store.held;
        store.held = new SinkPreparationStore.Snapshot(row.input(), row.operationId(), 1,
                SinkPreparationStore.Phase.PREPARING, row.originalClaim(), null);
        SinkPreparationStore unavailable = missing ? org.mockito.Mockito.mock(SinkPreparationStore.class) : store;
        if (missing) org.mockito.Mockito.when(unavailable.load(org.mockito.ArgumentMatchers.any())).thenThrow(refused());
        var fresh = new PdkSinkPreparations(unavailable, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true);
        var freshPreparation = new PdkTargetPreparation("demo", null, functions(calls), OnFullLoad.CLEAR, true,
                NODE, null, true, PipelineNode.Purpose.SYNC, () -> {}, fresh);
        assertThatThrownBy(() -> freshPreparation.prepareAtOpen(TARGET, TargetTapTable.build(TARGET)))
                .isInstanceOf(TapstateException.class);
        var runtimePreparation = new PdkTargetPreparation("demo", null, functions(calls), OnFullLoad.CLEAR, true,
                NODE, null, true, PipelineNode.Purpose.SYNC, () -> {}, first);
        int before = store.reads;
        assertThatThrownBy(() -> runtimePreparation.prepareForWrite(TARGET, TargetTapTable.build(TARGET)))
                .isInstanceOf(TapstateException.class);
        assertThat(store.reads).isEqualTo(before + 1);
    }

    @Test void independentWritersReuseOnlyTheirExactOpeningReceipt(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var calls = new ArrayList<String>();
        var store = new Receipts(calls);
        store.complete(store.begin(store.held.input()), new SinkPreparationStore.Result(true));
        var opening = new PdkSinkPreparations.OpeningFacts();
        var ref = new ConnectorRef(List.of(Synthetic.countingSink(directory)), "synthetic.CountingSink", "2.0.8", null);
        var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null, NODE, OnFullLoad.CLEAR, true);
        int before = store.reads;
        for (int i = 0; i < 4; i++) {
            var receipts = new PdkSinkPreparations(store, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true, opening);
            receipts.requireReady(List.of(TARGET));
            var connector = PdkConnector.open("demo", ref, Map.of());
            try (var writer = new PdkSinkWriter(connector, (context, rows, table, result) -> {}, config,
                    Map.of("known", TARGET), null, true, null, PipelineNode.Purpose.SYNC, receipts)) {
                writer.prepareTargets();
            }
        }
        assertThat(store.reads - before).isEqualTo(1);
    }

    @Test void concurrentWarmOpeningRetainsFourIndependentPdkInstancesAndOneExactReadyRead(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var calls = new ArrayList<String>(); var store = new Receipts(calls);
        store.complete(store.begin(store.held.input()), new SinkPreparationStore.Result(true));
        var opening = new PdkSinkPreparations.OpeningFacts();
        var ref = new ConnectorRef(List.of(Synthetic.countingSink(directory)), "synthetic.CountingSink", "2.0.8", null);
        var config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null, NODE, OnFullLoad.CLEAR, true);
        var opened = new java.util.concurrent.CopyOnWriteArrayList<PdkSinkWriter>();
        java.util.concurrent.Callable<PdkSinkWriter> create = () -> {
            var receipts = new PdkSinkPreparations(store, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true, opening);
            receipts.requireReady(List.of(TARGET));
            var connector = PdkConnector.open("demo", ref, Map.of());
            var writer = new PdkSinkWriter(connector, (context, rows, table, result) -> {}, config,
                    Map.of("known", TARGET), null, true, null, PipelineNode.Purpose.SYNC, receipts);
            try { writer.prepareTargets(); }
            catch (Throwable failure) { writer.close(); throw new AssertionError(failure); }
            opened.add(writer); return writer;
        };
        int before = store.reads;
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            create.call();
            var pending = new ArrayList<java.util.concurrent.Future<PdkSinkWriter>>();
            for (int i = 1; i < 4; i++) pending.add(pool.submit(create));
            for (var future : pending) future.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(opened).hasSize(4);
            var instances = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<PdkConnector, Boolean>());
            opened.forEach(writer -> instances.add(writer.connector()));
            assertThat(instances).hasSize(4);
            assertThat(store.reads - before).isEqualTo(1);
        } finally { opened.forEach(PdkSinkWriter::close); }
    }

    @Test void sameNamedAliasWithAnotherModelCannotBypassThePreparedMemo()throws Throwable {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var preparation=preparation("mysql",functions(calls),store,() -> {});
        preparation.prepare(TARGET,TargetTapTable.build(TARGET));calls.clear();
        var changed=new TargetTable(TARGET.name(),List.of(new TargetField("another","bigint",true)));
        assertThatThrownBy(() -> preparation.prepare(changed,TargetTapTable.build(changed))).isInstanceOf(TapstateException.class);assertThat(calls).isEmpty();
    }
    @Test void nativeWriterCannotWriteAnUnmappedInputStream(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)throws Throwable {
        var calls=new ArrayList<String>();var store=new Receipts(calls);var writes=new java.util.concurrent.atomic.AtomicInteger();
        var ref=new ConnectorRef(List.of(Synthetic.countingSink(directory)),"synthetic.CountingSink","2.0.8",null);
        var connector=PdkConnector.open("demo",ref,Map.of());
        var config=new SinkConfig("demo",Map.of(),WriteMode.UPSERT,DdlPolicy.FAIL,null,NODE,OnFullLoad.CLEAR,true);
        try(var writer=new PdkSinkWriter(connector,(context,rows,table,result) -> {writes.incrementAndGet();result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L,0L,0L));},config,Map.of("known",TARGET),null,true,null,PipelineNode.Purpose.SYNC,binding(store))) {
            assertThatThrownBy(() -> writer.write(List.of(io.tapstate.core.event.Envelope.insert(1,"unmapped",Map.of("id",1),null))).toCompletableFuture().get(5,java.util.concurrent.TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TapstateException.class);assertThat(writes).hasValue(0);
        }
    }
    @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
    void hostReceiptErrorKeepsItsIdentityThroughTheActualAsyncWriter(boolean fatal,@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)throws Throwable {
        Throwable failure=fatal?new AssertionError("host invariant"):new IllegalStateException("host invariant");
        SinkPreparationStore broken=(SinkPreparationStore)java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),new Class<?>[]{SinkPreparationStore.class},(proxy,method,args) -> {throw failure;});
        var receipts=new PdkSinkPreparations(broken,SCOPE,NODE,PipelineNode.Purpose.SYNC,OnFullLoad.CLEAR,true);
        var connector=PdkConnector.open("demo",new ConnectorRef(List.of(Synthetic.countingSink(directory)),"synthetic.CountingSink","2.0.8",null),Map.of());
        var config=new SinkConfig("demo",Map.of(),WriteMode.UPSERT,DdlPolicy.FAIL,null,NODE,OnFullLoad.CLEAR,true);
        try(var writer=new PdkSinkWriter(connector,(context,rows,table,result) -> {throw new AssertionError("no target write is allowed");},config,Map.of("known",TARGET),null,false,null,PipelineNode.Purpose.SYNC,receipts)) {
            assertThatThrownBy(() -> writer.write(List.of(io.tapstate.core.event.Envelope.insert(1,"known",Map.of("id",1),null))).toCompletableFuture().get(5,java.util.concurrent.TimeUnit.SECONDS))
                    .cause().isSameAs(failure);
        }
    }
    @Test void targetHashRetainsAllOrderedFieldsIndexesAttributesAndLosslessText() {
        String original=PdkSinkPreparations.modelHash(TARGET);assertThat(original).matches("[0-9a-f]{64}");
        assertThat(PdkSinkPreparations.modelHash(new TargetTable(TARGET.name(),TARGET.fields(),TARGET.indexes()))).isEqualTo(original);
        var variants=List.of(new TargetTable("orders2",TARGET.fields(),TARGET.indexes()),new TargetTable("orders",List.of(new TargetField("id","bigint",false)),TARGET.indexes()),
                new TargetTable("orders",TARGET.fields(),List.of(new TargetIndex(List.of("id"),false))),new TargetTable("orders",List.of(new TargetField("id",null,true)),TARGET.indexes()),
                new TargetTable("orders",List.of(new TargetField("id","bigint",true,null,new NumericType(64,true,false,false,BigDecimal.ZERO,BigDecimal.TEN,18,0),null)),TARGET.indexes()),
                new TargetTable("orders",List.of(new TargetField("id","bigint",true,null,null,new StringType(4L,false,false,1L,2))),TARGET.indexes()));
        for(var target:variants)assertThat(PdkSinkPreparations.modelHash(target)).isNotEqualTo(original);
        assertThat(PdkSinkPreparations.modelHash(new TargetTable("x\ud800",List.of()))).isNotEqualTo(PdkSinkPreparations.modelHash(new TargetTable("x\udc00",List.of())));
        assertThat(PdkSinkPreparations.modelHash(new TargetTable("a",List.of(new TargetField("b:c","d",false))))).isNotEqualTo(PdkSinkPreparations.modelHash(new TargetTable("a",List.of(new TargetField("b","c:d",false)))));
    }
    @Test
    void missingDeferredSelectedTargetIsExcludedFromVerifyAndFinishUntilWritePreparation(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) {
        var ref = IdentityConnectorFixture.ref(directory);
        var eager = new TargetTable("orders", List.of(
                new TargetField("id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("owner", "varchar", false, io.tapstate.core.common.TapstateType.STRING)),
                List.of(new TargetIndex(List.of("owner"), true)), null, List.of("owner"));
        var deferred = new TargetTable("ledger", List.of(
                new TargetField("id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("owner", "varchar", false, io.tapstate.core.common.TapstateType.STRING),
                TargetField.deferredDecimal("amount", decimalType())),
                List.of(new TargetIndex(List.of("owner"), true)), null, List.of("owner"));
        var validCatalog = List.of(Map.of(
                "shardFieldType", "missing",
                "metadata", Map.of("options", Map.of(), "indexes", List.of(
                        Map.of("ready", true, "multikey", false, "spec", Map.of("name", "_id_", "key", Map.of("_id", 1))),
                        Map.of("ready", true, "multikey", false, "spec", Map.of("name", "owner_1", "key", Map.of("owner", 1), "unique", true))))));
        var collections = new ArrayList<String>();
        var settings = new LinkedHashMap<String, Object>();
        settings.put("collections", collections);
        settings.put("rows", validCatalog);
        settings.put("missingCatalogFor", "ledger");
        var calls = new ArrayList<String>();
        var store = new MultiReceipts(calls, List.of(eager, deferred));
        var receipts = new PdkSinkPreparations(store, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true);
        var writes = new ArrayList<String>();
        var port = PdkSinkPort.withScopedState(id -> ref, null, PipelineNode.Purpose.SYNC,
                noteScopes("mongodb-atlas", ref, settings), CLAIM, receipts)
                .withOperationObserver(new io.tapstate.spi.capture.SourceOperationObserver() {
                    @Override public void completed(Capability capability, Throwable failure) {}
                    @Override public void completed(String table, Capability capability, Throwable failure) {
                        if (capability == Capability.TARGET_WRITE) writes.add(table);
                    }
                });
        var config = new SinkConfig("mongodb-atlas", settings, WriteMode.UPSERT, DdlPolicy.FAIL, null, NODE, OnFullLoad.CLEAR, true);
        var targets = new LinkedHashMap<String, TargetTable>();
        targets.put("orders_stream", eager);
        targets.put("ledger_stream", deferred);
        var checked = new ArrayList<String>();
        Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks = new LinkedHashMap<>();
        checks.put("orders_stream", proof -> {
            checked.add("orders_stream");
            assertThat(proof.provesTableWideUniqueness()).isTrue();
            assertThat(proof.uniqueKeys()).contains(List.of("owner"));
        });
        checks.put("ledger_stream", proof -> {
            checked.add("ledger_stream");
            if (!proof.provesTableWideUniqueness() || !proof.uniqueKeys().contains(List.of("owner"))) {
                throw new IllegalStateException("unproven deferred catalog");
            }
        });

        // VERIFY must create and verify only the eager target, excluding the uncreated deferred target.
        var created = port.verifySelectedTables(config, targets, checks);
        assertThat(created).containsExactly("orders");
        assertThat(checked).containsExactly("orders_stream");
        assertThat(writes).contains("orders").doesNotContain("ledger");
        assertThat(store.snapshot("ledger").revision()).isZero();

        // FINISH must see the eager target as present and must NOT treat the uncreated deferred target as lost.
        collections.add("orders");
        checked.clear();
        port.finishVerifiedPreparation(config, targets, checks, created);
        assertThat(checked).containsExactly("orders_stream");
        assertThat(store.snapshot("ledger").revision()).isZero();

        // COMPLETE pass with only the missing deferred target also succeeds without probing the absent collection.
        checked.clear();
        port.prepare(config, Map.of("ledger_stream", deferred), Map.of("ledger_stream", checks.get("ledger_stream")));
        assertThat(checked).isEmpty();

        // If the deferred target ALREADY exists with an invalid catalog, VERIFY refuses before touching peers.
        collections.add("ledger");
        checked.clear();
        assertThatThrownBy(() -> port.verifySelectedTables(config, targets, checks))
                .hasRootCauseMessage("unproven deferred catalog");
        assertThat(checked).contains("ledger_stream");

        // If the deferred target already has a READY receipt and disappears, VERIFY/FINISH still fail closed.
        collections.remove("ledger");
        store.complete(store.begin(store.snapshot("ledger").input()), new SinkPreparationStore.Result(true));
        assertThatThrownBy(() -> port.verifySelectedTables(config, targets, checks))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                    assertThat(failure.args()).containsEntry("table", "ledger");
                });
    }

    @Test
    void deferredSelectedTargetVerifiesCatalogAtWriteAndSnapshotBoundaries(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Throwable {
        var deferred = new TargetTable("ledger", List.of(
                new TargetField("id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("owner", "varchar", false, io.tapstate.core.common.TapstateType.STRING),
                TargetField.deferredDecimal("amount", decimalType())),
                List.of(new TargetIndex(List.of("owner", "id"), true)), null, List.of("owner", "id"));
        var compoundKey = new LinkedHashMap<String, Object>();
        compoundKey.put("owner", 1);
        compoundKey.put("id", 1);
        var validCatalog = List.<Map<Object, Object>>of(Map.of(
                "shardFieldType", "missing",
                "metadata", Map.of("options", Map.of(), "indexes", List.of(
                        Map.of("ready", true, "multikey", false, "spec", Map.of("name", "_id_", "key", Map.of("_id", 1))),
                        Map.of("ready", true, "multikey", false, "spec", Map.of("name", "owner_id_1", "key", compoundKey, "unique", true))))));
        var wrongKeyCatalog = List.<Map<Object, Object>>of(Map.of(
                "shardFieldType", "missing",
                "metadata", Map.of("options", Map.of(), "indexes", List.of(
                        Map.of("ready", true, "multikey", false, "spec", Map.of("name", "_id_", "key", Map.of("_id", 1))),
                        Map.of("ready", true, "multikey", false, "spec", Map.of("name", "id_1", "key", Map.of("id", 1), "unique", true))))));
        var config = new SinkConfig("mongodb-atlas", Map.of("exists", false), WriteMode.UPSERT, DdlPolicy.FAIL, null,
                NODE, OnFullLoad.CLEAR, true);
        var event = io.tapstate.core.event.Envelope.insert(1L, "ledger_stream",
                Map.of("id", 1L, "owner", "alice", "amount", "plain-string"), null);

        // 1. Write-time refusal before any row is written when catalog lacks the selected unique key.
        var failCalls = new ArrayList<String>();
        var failStore = new MultiReceipts(failCalls, List.of(deferred));
        var writesOnFailure = new java.util.concurrent.atomic.AtomicInteger();
        var connector = PdkConnector.open("mongodb-atlas", IdentityConnectorFixture.ref(directory), Map.of("exists", false));
        connector.functions().supportExecuteCommandFunction((context, command, out) -> {
            if ("delete".equals(command.getParams().get("op"))) {
                out.accept(new io.tapdata.pdk.apis.entity.ExecuteResult<>().result(0L));
            } else {
                out.accept(new io.tapdata.pdk.apis.entity.ExecuteResult<>().result(wrongKeyCatalog));
            }
        });
        try (var writer = new PdkSinkWriter(connector, (context, rows, table, result) -> {
            writesOnFailure.incrementAndGet();
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) rows.size(), 0L, 0L));
        }, config, Map.of("ledger_stream", deferred), null, true, null, PipelineNode.Purpose.SYNC,
                new PdkSinkPreparations(failStore, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true))) {
            assertThatThrownBy(() -> writer.write(List.of(event)).toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TapstateException.class)
                    .cause().satisfies(failure -> {
                        var coded = (TapstateException) failure;
                        assertThat(coded.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(coded.args()).containsEntry("table", "ledger");
                    });
            assertThat(writesOnFailure).hasValue(0);
            assertThatThrownBy(() -> writer.snapshotDelivered("ledger_stream"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            coded -> assertThat(coded.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
        }

        // 2. Write-time verification through catalog fallback succeeds once and caches across subsequent writes.
        var okCalls = new ArrayList<String>();
        var okStore = new MultiReceipts(okCalls, List.of(deferred));
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var fallbackCalls = new java.util.concurrent.atomic.AtomicInteger();
        var okConnector = PdkConnector.open("mongodb-atlas", IdentityConnectorFixture.ref(directory), Map.of("exists", false));
        okConnector.functions().supportExecuteCommandFunction((context, command, out) -> {
            if ("delete".equals(command.getParams().get("op"))) {
                out.accept(new io.tapdata.pdk.apis.entity.ExecuteResult<>().result(0L));
            } else {
                out.accept(new io.tapdata.pdk.apis.entity.ExecuteResult<>().error(
                        new RuntimeException("Command failed with error 8000 (AtlasError): '$listCatalog is not allowed'")));
            }
        });
        try (var writer = new PdkSinkWriter(okConnector, (context, rows, table, result) -> {
            writes.incrementAndGet();
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) rows.size(), 0L, 0L));
        }, config, Map.of("ledger_stream", deferred), null, true, null, PipelineNode.Purpose.SYNC,
                new PdkSinkPreparations(okStore, SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true))
                .withCatalogFallback((settings, table) -> {
                    fallbackCalls.incrementAndGet();
                    return validCatalog;
                })) {
            assertThat(writer.write(List.of(event)).toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS).acknowledgedRows())
                    .isEqualTo(1L);
            assertThat(writer.write(List.of(event)).toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS).acknowledgedRows())
                    .isEqualTo(1L);
            writer.snapshotDelivered("ledger_stream");
            assertThat(writes).hasValue(2);
            assertThat(fallbackCalls).hasValue(1);
            assertThat(okStore.snapshot("ledger").phase()).isEqualTo(SinkPreparationStore.Phase.READY);
        }
    }

    private static ConnectorNoteScopes noteScopes(String connectorId, ConnectorRef ref, Map<String, Object> settings) {
        var local = new RequiredNoteScope(RequiredNoteOwner.forNode(1, NODE, PipelineNode.Purpose.SYNC, 1), 1);
        var global = new RequiredNoteScope(new RequiredNoteOwner(
                1, ConnectorStateNamespace.GLOBAL, RequiredNoteOwner.Kind.GLOBAL, "cluster", 0), 1);
        var store = (RequiredNoteStore) java.lang.reflect.Proxy.newProxyInstance(
                RequiredNoteStore.class.getClassLoader(),
                new Class<?>[]{RequiredNoteStore.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "guardedBy" -> proxy;
                    case "origin" -> ConnectorNoteOrigin.capture(connectorId, ref.contentHash(), settings);
                    default -> throw new AssertionError("unexpected notes access: " + method.getName());
                });
        return ConnectorNoteScopes.of(store,
                namespace -> namespace.equals(local.owner().namespace()) ? local : global, () -> {});
    }

    private static final class MultiReceipts implements SinkPreparationStore {
        private final List<String> calls;
        private final Map<Input, Snapshot> byInput = new LinkedHashMap<>();
        private final Map<String, Input> byTable = new LinkedHashMap<>();

        MultiReceipts(List<String> calls, List<TargetTable> targets) {
            this.calls = calls;
            for (var target : targets) {
                var input = PdkSinkPreparations.input(SCOPE, NODE, PipelineNode.Purpose.SYNC, OnFullLoad.CLEAR, true, target);
                byInput.put(input, new Snapshot(input, UUID.randomUUID().toString(), 0, Phase.PREPARING, null, null));
                byTable.put(target.name(), input);
            }
        }

        synchronized Snapshot snapshot(String table) {
            return byInput.get(byTable.get(table));
        }

        @Override public void prepareTargets(List<Input> inputs) {
            throw new AssertionError("plugin code cannot grant its own preparation roster");
        }

        @Override public synchronized Snapshot load(Input input) {
            var current = byInput.get(input);
            if (current == null) throw refused();
            return current;
        }

        @Override public synchronized Attempt begin(Input input) {
            var current = load(input);
            if (current.revision() != 0) throw refused();
            var next = new Snapshot(input, current.operationId(), 1, Phase.PREPARING, CLAIM, null);
            byInput.put(input, next);
            calls.add("issued:" + input.key().target());
            return () -> next;
        }

        @Override public synchronized Snapshot complete(Attempt attempt, Result result) {
            var current = byInput.get(attempt.original().input());
            assertThat(attempt.original()).isEqualTo(current);
            var next = new Snapshot(current.input(), current.operationId(), 2, Phase.READY, CLAIM, result);
            byInput.put(current.input(), next);
            calls.add("ready:" + current.input().key().target());
            return next;
        }
    }

    private static PdkSinkPreparations binding(Receipts store){return new PdkSinkPreparations(store,SCOPE,NODE,PipelineNode.Purpose.SYNC,OnFullLoad.CLEAR,true);}
    private static PdkTargetPreparation preparation(String id,ConnectorFunctions functions,Receipts store,Runnable active){return new PdkTargetPreparation(id,null,functions,OnFullLoad.CLEAR,true,NODE,null,false,PipelineNode.Purpose.SYNC,active,binding(store));}
    private static ConnectorFunctions functions(List<String> calls){var functions=new ConnectorFunctions();functions.supportCreateTableV2((context,event) -> {calls.add("create");return new CreateTableOptions().tableExists(true);});functions.supportClearTable((context,event) -> calls.add("clear"));functions.supportCreateIndex((context,table,event) -> calls.add("index"));return functions;}
    private static TapstateException refused(){return new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",SCOPE.pipelineId()),null);}
    private static final class Receipts implements SinkPreparationStore {
        private final List<String> calls;private volatile Snapshot held;private int reads;
        private Runnable beforeBegin = () -> {};
        private Runnable onLoad = () -> {};
        Receipts(List<String> calls){this(calls, TARGET);}
        Receipts(List<String> calls, TargetTable target){this.calls=calls;held=new Snapshot(PdkSinkPreparations.input(SCOPE,NODE,PipelineNode.Purpose.SYNC,OnFullLoad.CLEAR,true,target),UUID.randomUUID().toString(),0,Phase.PREPARING,null,null);}
        public void prepareTargets(List<Input> inputs){throw new AssertionError("plugin code cannot grant its own preparation roster");}
        public synchronized Snapshot load(Input input){reads++;if(!input.equals(held.input()))throw refused();onLoad.run();return held;}
        public synchronized Attempt begin(Input input){beforeBegin.run();load(input);if(held.revision()!=0)throw refused();held=new Snapshot(input,held.operationId(),1,Phase.PREPARING,CLAIM,null);calls.add("issued");return new Original(held);}
        public synchronized Snapshot complete(Attempt attempt,Result result){assertThat(attempt.original()).isEqualTo(held);held=new Snapshot(held.input(),held.operationId(),2,Phase.READY,CLAIM,result);calls.add("ready");return held;}
        private record Original(Snapshot original)implements Attempt{}
    }
}
