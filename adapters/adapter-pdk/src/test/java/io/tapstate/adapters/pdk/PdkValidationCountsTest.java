package io.tapstate.adapters.pdk;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.spi.store.ConnectionConfig;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.assertj.core.api.Assertions.*;

class PdkValidationCountsTest {
    @TempDir static Path directory;
    static ConnectorRef artifact;
    @BeforeAll static void fixture() {
        var jar = SyntheticJar.compileToJar(directory, "synthetic.NativeCount", """
            package synthetic;
            import io.tapdata.pdk.apis.TapConnector;
            import io.tapdata.pdk.apis.functions.ConnectorFunctions;
            import io.tapdata.entity.codec.TapCodecsRegistry;
            import io.tapdata.entity.schema.TapTable;
            import io.tapdata.pdk.apis.context.TapConnectionContext;
            import io.tapdata.pdk.apis.context.TapConnectorContext;
            import io.tapdata.pdk.apis.entity.ConnectionOptions;
            import io.tapdata.pdk.apis.entity.TestItem;
            import io.tapdata.pdk.apis.entity.ExecuteResult;
            import io.tapdata.pdk.apis.functions.connection.TableInfo;
            import java.util.*;
            import java.util.concurrent.*;
            import java.util.concurrent.atomic.AtomicInteger;
            import java.util.function.Consumer;
            public class NativeCount implements TapConnector {
                private void loader() {
                    if (Thread.currentThread().getContextClassLoader() != getClass().getClassLoader())
                        throw new AssertionError("wrong loader");
                }
                private String mode(TapConnectionContext c) { return c.getConnectionConfig().getString("mode"); }
                private void called(TapConnectionContext c, String name) {
                    ((AtomicInteger)c.getConnectionConfig().get(name)).incrementAndGet();
                }
                public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry codecs) {
                    loader();
                    f.supportGetTableNamesFunction((c,batch,sink) -> {
                        loader(); called(c,"metadata");
                        if (batch!=64) throw new AssertionError("metadata batch");
                        sink.accept(mode(c).equals("missing")?List.of():mode(c).equals("catalog")?List.of("records","other_records"):List.of("records"));
                    });
                    f.supportBatchCount((c,t) -> { throw new AssertionError("estimate fallback"); });
                    f.supportBatchRead((c,t,offset,size,consumer) -> {
                        loader();
                        if (offset != null || size != 64) throw new AssertionError("wrong batch scope");
                        if (t.getNameFieldMap() == null || t.getNameFieldMap().get("id").getTapType() == null
                                || c.getTableMap().get("records") != t)
                            throw new AssertionError("batch requires the discovered, typed table in its own context");
                        if (mode(c).equals("batch-changed")) t.setId("other");
                        String eventTable = switch (mode(c)) {
                            case "wrong" -> "other";
                            case "batch-name", "batch-request" -> "records";
                            case "batch-blank" -> " ";
                            case "batch-null" -> null;
                            default -> t.getId();
                        };
                        var row = io.tapdata.entity.event.dml.TapInsertRecordEvent.create()
                                .table(eventTable).after(Map.of("id", 1L));
                        if (mode(c).equals("empty")) return;
                        try {
                            consumer.accept(Collections.nCopies(mode(c).equals("oversized") ? 65 : 64, row), 1L);
                        } catch (RuntimeException ignored) { return; }
                        if (mode(c).equals("partial")) throw new java.io.IOException("source stopped");
                        if (mode(c).equals("wait")) {
                            ((CountDownLatch)c.getConnectionConfig().get("entered")).countDown();
                            ((CountDownLatch)c.getConnectionConfig().get("release")).await();
                        }
                        consumer.accept(List.of(), 2L);
                        for (int i=0; i<4; i++) consumer.accept(Collections.nCopies(64, row), i+3L);
                        consumer.accept(Collections.nCopies(29, row), null);
                    });
                    f.supportCountByPartitionFilterFunction((c,t,q) -> {
                        loader(); called(c,"counts");
                        if (!t.getId().equals("records") || q.getLimit()!=null || q.getSkip()!=null)
                            throw new AssertionError("wrong count scope");
                        if (mode(c).equals("range")) {
                            if (q.getOperators().size()!=1) throw new AssertionError("expected one comparison");
                            var op=q.getOperators().get(0);
                            if (!"amount".equals(op.getKey()) || !Long.valueOf(10L).equals(op.getValue()))
                                throw new AssertionError("wrong range operand");
                            return op.getOperator()==io.tapdata.pdk.apis.entity.QueryOperator.GTE ? 2L : 1L;
                        }
                        if (mode(c).equals("missing")) throw new Exception("missing namespace");
                        if (mode(c).equals("fail") || mode(c).equals("fatal-cleanup")) throw new Exception("native count failed");
                        if (mode(c).equals("fatal-body")) throw new AssertionError("fatal count failed");
                        return mode(c).equals("zero") ? 0L : 9007199254740993L;
                    });
                    f.supportGetTableInfoFunction((c,t) -> {
                        loader(); called(c,"metadata");
                        if (mode(c).equals("missing")) throw new Exception("missing namespace");
                        throw new AssertionError("statistics cannot prove existence");
                    });
                    f.supportExecuteCommandFunction((c,command,sink) -> {
                        loader(); called(c,"counts");
                        if (mode(c).equals("protocol")) throw new AssertionError("a logical id cannot select a document protocol");
                        if (!command.getCommand().equals("count") || !command.getParams().get("database").equals("db")
                            || !command.getParams().get("collection").equals("records")
                            || !((Map)command.getParams().get("filter")).isEmpty()) throw new AssertionError("wrong count command");
                        sink.accept(new ExecuteResult<Long>().result(9007199254740993L));
                    });
                }
                public void init(TapConnectionContext c) throws Throwable {
                    loader(); called(c,"inits");
                    if (mode(c).equals("blocked")) {
                        ((CountDownLatch)c.getConnectionConfig().get("entered")).countDown();
                        ((CountDownLatch)c.getConnectionConfig().get("release")).await();
                    }
                }
                public void stop(TapConnectionContext c) throws Throwable {
                    loader(); called(c,"stops");
                    if (mode(c).equals("fatal-cleanup") && ((AtomicInteger)c.getConnectionConfig().get("stops")).get()==1)
                        throw new AssertionError("fatal cleanup failed");
                    if ((mode(c).equals("cleanup") || mode(c).equals("fatal-body")) && ((AtomicInteger)c.getConnectionConfig().get("stops")).get()==1)
                        throw new Exception("first cleanup failed");
                }
                public void discoverSchema(TapConnectionContext c,List<String> t,int n,Consumer<List<TapTable>> sink) {
                    if (mode(c).startsWith("range") || mode(c).equals("fail")) {
                        loader();
                        called(c, "metadata");
                        if (!t.equals(List.of("records")) || n != 2) throw new AssertionError("unexpected range scope");
                        var field = new io.tapdata.entity.schema.TapField("amount", "BIGINT")
                                .tapType(new io.tapdata.entity.schema.type.TapNumber().scale(0))
                                .nullable(mode(c).equals("range-nullable"));
                        if (mode(c).equals("range-type")) field.tapType(new io.tapdata.entity.schema.type.TapString());
                        if (mode(c).equals("range-unknown")) field.setNullable(null);
                        var model = new TapTable("records").add(mode(c).equals("range-missing")
                                ? new io.tapdata.entity.schema.TapField("id", "BIGINT") : field);
                        sink.accept(List.of(model));
                        if (mode(c).equals("range-blocked")) {
                            ((CountDownLatch)c.getConnectionConfig().get("entered")).countDown();
                            try { ((CountDownLatch)c.getConnectionConfig().get("release")).await(); }
                            catch (InterruptedException e) { throw new AssertionError(e); }
                        }
                        if (mode(c).equals("range-duplicate")) sink.accept(List.of(model));
                        return;
                    }
                    if (!mode(c).startsWith("batch-") && !Set.of("batch", "wrong", "empty", "oversized", "partial", "wait").contains(mode(c)))
                        throw new AssertionError("native count must not discover or sample business values");
                    loader();
                    if (!t.equals(List.of("records"))) throw new AssertionError("unexpected discovery scope");
                    var table = new TapTable("records").add(new io.tapdata.entity.schema.TapField("id","BIGINT")
                            .tapType(new io.tapdata.entity.schema.type.TapNumber().fixed(true)));
                    switch (mode(c)) {
                        case "batch-name", "batch-null" -> table.setId(null);
                        case "batch-id", "batch-request", "batch-changed" -> table.setId("catalog_42");
                        case "batch-blank" -> table.setId(" ");
                        case "batch-foreign" -> { table.setName("other"); table.setId("other"); }
                    }
                    sink.accept(List.of(table));
                    if (mode(c).equals("batch-duplicate")) sink.accept(List.of(table));
                }
                public ConnectionOptions connectionTest(TapConnectionContext c,Consumer<TestItem> sink) { return ConnectionOptions.create(); }
                public int tableCount(TapConnectionContext c) { return 1; }
            }
            """);
        artifact = new ConnectorRef(List.of(jar), "synthetic.NativeCount", "2.0.8", null);
    }
    static Map<String,Object> settings(String mode) {
        return Map.of("mode", mode,"counts",new AtomicInteger(),"metadata",new AtomicInteger(),
                "inits",new AtomicInteger(),"stops",new AtomicInteger(),"entered",new CountDownLatch(1),"release",new CountDownLatch(1));
    }
    static PdkValidationCounts read(Map<String,Object> settings) {
        return new PdkValidationCounts(new ConnectionConfig("source","fixture",settings), artifact,
                new PdkValidationCounts.Request("records"), () -> {});
    }
    @Test void metadataInspectionRejectsMissingNativeMethodsWithoutTryingStatistics(){
        var jar=SyntheticJar.compileToJar(directory,"synthetic.NoNativeCount","""
            package synthetic;
            import io.tapdata.pdk.apis.TapConnector;
            import io.tapdata.pdk.apis.functions.ConnectorFunctions;
            import io.tapdata.entity.codec.TapCodecsRegistry;
            import io.tapdata.entity.schema.TapTable;
            import io.tapdata.pdk.apis.context.TapConnectionContext;
            import io.tapdata.pdk.apis.entity.ConnectionOptions;
            import io.tapdata.pdk.apis.entity.TestItem;
            import java.util.*;
            import java.util.function.Consumer;
            public class NoNativeCount implements TapConnector {
                public void registerCapabilities(ConnectorFunctions functions,TapCodecsRegistry codecs){
                    functions.supportGetTableNamesFunction((context,batch,sink)->sink.accept(List.of("records")));
                    functions.supportBatchCount((context,table)->{throw new AssertionError("estimated statistics are not native count capability");});
                }
                public void init(TapConnectionContext context){}
                public void stop(TapConnectionContext context){}
                public void discoverSchema(TapConnectionContext context,List<String> names,int size,Consumer<List<TapTable>> sink){throw new AssertionError("value discovery is not count capability");}
                public ConnectionOptions connectionTest(TapConnectionContext context,Consumer<TestItem> sink){return ConnectionOptions.create();}
                public int tableCount(TapConnectionContext context){return 1;}
            }
            """);
        var noCount=new ConnectorRef(List.of(jar),"synthetic.NoNativeCount","2.0.8",null);
        try(var reader=new PdkValidationCounts(new ConnectionConfig("source","fixture",Map.of()),noCount,
                new PdkValidationCounts.Request("records"),()->{})){
            assertThatThrownBy(reader::inspect).isInstanceOfSatisfying(TapstateException.class,
                    failed->assertThat(failed.code()).isEqualTo(ConnectorError.CAPABILITY_MISSING));
            assertThat(reader.drained()).isTrue();assertThat(reader.callExited().toCompletableFuture()).isCompletedExceptionally();
        }
    }

    @Test void metadataInspectionNeverCountsOrDiscoversValueModelsAndRetainsOneOriginalAttempt(){
        var values=settings("fail");
        try(var reader=read(values)){
            assertThat(reader.inspect()).isEqualTo(PdkValidationCounts.Operation.PARTITION_FILTER);
            assertThat((AtomicInteger)values.get("counts")).hasValue(0);assertThat((AtomicInteger)values.get("metadata")).hasValue(1);
            assertThat((AtomicInteger)values.get("inits")).hasValue(1);assertThat(reader.drained()).isTrue();
            assertThat(reader.callExited().toCompletableFuture()).isCompleted();
            assertThatThrownBy(reader::count).isInstanceOf(TapstateException.class);
            assertThatThrownBy(reader::inspect).isInstanceOf(TapstateException.class);
        }
        var missing=settings("missing");
        try(var reader=read(missing)){
            assertThatThrownBy(reader::inspect).isInstanceOfSatisfying(TapstateException.class,
                    failed->assertThat(failed.code()).isEqualTo(ValidationError.READ_PROTOCOL_VIOLATION));
            assertThat((AtomicInteger)missing.get("counts")).hasValue(0);assertThat(reader.drained()).isTrue();
        }
    }

    @Test void registeredPdkCountNeedsNoDatabaseSettingOrBusinessRowsDiscovery() {
        var settings = settings("large");
        try (var reader = read(settings)) {
            assertThat(reader.count()).isEqualTo(9007199254740993L);
            assertThat(reader.drained()).isTrue();
            assertThat(reader.callExited().toCompletableFuture()).isCompleted();
            assertThat((AtomicInteger)settings.get("counts")).hasValue(1);
            assertThat((AtomicInteger)settings.get("metadata")).hasValue(0);
            assertThatThrownBy(reader::count).isInstanceOf(TapstateException.class);
        }
        try (var reader=read(settings("zero"))) { assertThat(reader.count()).isZero(); }
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"batch-name", "batch-id", "batch-request"})
    void batchCountRecognizesOnlyTheSelectedDescriptorsIdentifiers(String mode) {
        try (var reader = read(settings(mode))) {
            assertThat(reader.countBatch()).isEqualTo(349);
            assertThat(reader.drained()).isTrue();
        }
    }

    @Test void batchCountRejectsUnrelatedOrUnboundEventIdentifiers() {
        for (var mode : List.of("batch-changed", "batch-null", "batch-blank", "batch-foreign", "batch-duplicate")) {
            try (var reader = read(settings(mode))) {
                assertThatThrownBy(reader::countBatch).as(mode).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ValidationError.READ_PROTOCOL_VIOLATION));
                assertThat(reader.drained()).isTrue();
            }
        }
    }

    @Test void batchCountRequiresNormalReturnAndCountsOnlyTheSelectedTable() {
        var input = settings("batch");
        try (var reader = read(input)) {
            assertThat(reader.countBatch()).isEqualTo(349);
            assertThat((AtomicInteger)input.get("counts")).hasValue(0);
            assertThat(reader.drained()).isTrue();
        }
        try (var reader = read(settings("empty"))) {
            assertThat(reader.countBatch()).isZero();
        }
        for (var mode : List.of("wrong", "oversized", "partial")) {
            try (var reader = read(settings(mode))) {
                assertThatThrownBy(reader::countBatch).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(mode.equals("partial")
                                ? ValidationError.READ_FAILED : ValidationError.READ_PROTOCOL_VIOLATION));
                assertThat(reader.drained()).isTrue();
            }
        }
    }

    @Test void cancellationCannotPublishAPartialBatchCountOrClaimEarlyDrain() throws Exception {
        var input = settings("wait");
        var release = (CountDownLatch) input.get("release");
        try (var io = Executors.newSingleThreadExecutor(); var reader = read(input)) {
            var pending = io.submit(reader::countBatch);
            try {
                assertThat(((CountDownLatch) input.get("entered")).await(5, TimeUnit.SECONDS)).isTrue();
                reader.close();
                assertThat(reader.drained()).isFalse();
            } finally { release.countDown(); }
            assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ValidationError.READ_CANCELLED));
            assertThat(reader.drained()).isTrue();
        }
    }

    @Test void integerCountPreservesTheInclusiveBoundAndNeverRetriesWithAnEmptyFilter() {
        var range = new PdkValidationCounts.Range("amount", io.tapstate.core.validation.ValidationPredicate.Operator.GE, 10L);
        var valid = settings("range");
        try (var reader = read(valid)) {
            assertThat(reader.countRange(range)).isEqualTo(2);
            assertThat((AtomicInteger) valid.get("metadata")).hasValue(1);
            assertThat((AtomicInteger) valid.get("counts")).hasValue(1);
        }
        var failed = settings("fail");
        try (var reader = read(failed)) {
            assertThatThrownBy(() -> reader.countRange(range)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED));
            assertThat((AtomicInteger)failed.get("counts")).hasValue(1);
            assertThat(reader.drained()).isTrue();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"range-nullable", "range-unknown", "range-type", "range-missing", "range-duplicate"})
    void invalidRangeEvidenceStopsBeforeTheScalarRead(String mode) {
        var input = settings(mode);
        var range = new PdkValidationCounts.Range("amount", io.tapstate.core.validation.ValidationPredicate.Operator.GE, 10L);
        try (var reader = read(input)) {
            assertThatThrownBy(() -> reader.countRange(range)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(mode.equals("range-duplicate")
                            ? ValidationError.READ_PROTOCOL_VIOLATION : ValidationError.INVALID_CONTRACT));
            assertThat((AtomicInteger) input.get("counts")).hasValue(0);
            assertThat(reader.drained()).isTrue();
        }
    }

    @Test void cancellationDuringRangeDiscoveryDoesNotCountOrReleaseEarly() throws Exception {
        var input = settings("range-blocked");
        var release = (CountDownLatch) input.get("release");
        var range = new PdkValidationCounts.Range("amount", io.tapstate.core.validation.ValidationPredicate.Operator.GE, 10L);
        try (var io = Executors.newSingleThreadExecutor(); var reader = read(input)) {
            var pending = io.submit(() -> reader.countRange(range));
            try {
                assertThat(((CountDownLatch) input.get("entered")).await(5, TimeUnit.SECONDS)).isTrue();
                reader.close();
                assertThat(reader.drained()).isFalse();
            } finally { release.countDown(); }
            assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS)).cause().isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ValidationError.READ_CANCELLED));
            assertThat((AtomicInteger) input.get("counts")).hasValue(0);
            assertThat(reader.drained()).isTrue();
        }
    }

    @Test void missingNamespaceAndNativeFailureCannotBecomeZero() {
        for (var mode : List.of("missing","fail")) {
            var settings = settings(mode);
            try (var reader=read(settings)) {
                assertThatThrownBy(reader::count).isInstanceOfSatisfying(TapstateException.class,
                        failed -> assertThat(failed.code()).isEqualTo(ValidationError.READ_FAILED));
                assertThat(reader.drained()).isTrue();
                assertThat(reader.callExited().toCompletableFuture()).isCompletedExceptionally();
            }
        }
        var settings=settings("missing");
        try(var reader=read(settings)) {
            assertThatThrownBy(reader::count).isInstanceOf(TapstateException.class);
            assertThat((AtomicInteger)settings.get("counts")).hasValue(1);
            assertThat((AtomicInteger)settings.get("metadata")).hasValue(0);
        }
    }
    @Test void aLogicalConnectorNameDoesNotGrantOrSelectANativeCapability(){
        var values=settings("protocol");
        try(var reader=new PdkValidationCounts(new ConnectionConfig("source","mongodb",values),artifact,
                new PdkValidationCounts.Request("records"),()->{})){
            assertThat(reader.count()).isEqualTo(9007199254740993L);
            assertThat((AtomicInteger)values.get("counts")).hasValue(1);
        }
    }
    @Test void explicitInspectionUsesNativeNamespaceAdmissionWithoutCounting(){
        var values=settings("large");var admissions=new AtomicInteger();
        try(var reader=new PdkValidationCounts(new ConnectionConfig("source","fixture",values),artifact,
                new PdkValidationCounts.Request("records"),()->{},actual->{
                    assertThat(actual).isEqualTo("records");
                    assertThat((AtomicInteger)values.get("counts")).hasValue(admissions.getAndIncrement());
                })){
            assertThat(reader.inspect()).isEqualTo(PdkValidationCounts.Operation.PARTITION_FILTER);
            assertThat(admissions).hasValue(1);
        }
        var refused=settings("large");var denied=new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","source-scope"),null);
        try(var reader=new PdkValidationCounts(new ConnectionConfig("source","fixture",refused),artifact,
                new PdkValidationCounts.Request("records"),()->{},actual->{throw denied;})){
            assertThatThrownBy(reader::inspect).isSameAs(denied);
            assertThat((AtomicInteger)refused.get("counts")).hasValue(0);assertThat(reader.drained()).isTrue();
        }
    }
    @Test void oneTraversalCoversSeveralSelectedTablesWithoutExecutingAnyCount() {
        var values = settings("catalog");
        try (var reader = read(values)) {
            var facts = reader.inspectInputs(java.util.Set.of("records","other_records","absent"),true);
            assertThat(facts.tables().get("records").present()).isTrue();
            assertThat(facts.tables().get("other_records").present()).isTrue();
            assertThat(facts.tables().get("absent").present()).isFalse();
            assertThat(facts.tables().get("records").declaredKeys()).isEmpty();
            assertThat(facts.indexQuery()).isFalse();
            assertThat(facts.partitionCount()).isTrue();
            assertThat(facts.batchCount()).isTrue();
            assertThat((AtomicInteger)values.get("inits")).hasValue(1);
            assertThat((AtomicInteger)values.get("metadata")).hasValue(1);
            assertThat((AtomicInteger)values.get("counts")).hasValue(0);
            assertThat(reader.drained()).isTrue();
        }
    }

    @Test void explicitInspectionCanSeeOtherNativeTables(){
        var values=settings("catalog");var seen=new java.util.ArrayList<String>();
        try(var reader=new PdkValidationCounts(new ConnectionConfig("source","fixture",values),artifact,
                new PdkValidationCounts.Request("records"),()->{},seen::add)){
            assertThat(reader.inspect()).isEqualTo(PdkValidationCounts.Operation.PARTITION_FILTER);
            assertThat(seen).containsExactly("records","other_records");
        }
    }
    @Test void cancellationBeforeDispatchOpensNothing() {
        var settings=settings("large");var reader=read(settings);
        reader.close();assertThat(reader.drained()).isTrue();
        assertThatThrownBy(reader::count).isInstanceOfSatisfying(TapstateException.class,
                failed->assertThat(failed.code()).isEqualTo(ValidationError.READ_CANCELLED));
        assertThat((AtomicInteger)settings.get("inits")).hasValue(0);
    }
    @Test void preDispatchCloseDeliversExitCallbacksOutsideLifecycleLocks() {
        var reader=read(settings("large"));
        try(var observer=Executors.newSingleThreadExecutor()) {
            var callback=reader.callExited().thenRun(()->{
                try { assertThat(observer.submit(reader::drained).get(250,TimeUnit.MILLISECONDS)).isTrue(); }
                catch(Exception blocked) { throw new AssertionError("exit callback cannot observe actual drain",blocked); }
            }).toCompletableFuture();
            reader.close();
            assertThat(callback.isDone()).isTrue();assertThat(callback.isCompletedExceptionally()).isFalse();
        }
    }
    @Test void cancellationDuringInitializationWaitsForActualReturnAndStopsLateResources()throws Exception {
        var settings=settings("blocked");var reader=read(settings);
        var entered=(CountDownLatch)settings.get("entered");var release=(CountDownLatch)settings.get("release");
        try(var io=Executors.newSingleThreadExecutor()) {
            var result=io.submit(reader::count);
            try {
                assertThat(entered.await(5,TimeUnit.SECONDS)).isTrue();reader.close();
                assertThat(reader.drained()).isFalse();assertThat(reader.callExited().toCompletableFuture()).isNotDone();
            } finally { release.countDown(); }
            assertThatThrownBy(()->result.get(5,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
            assertThat(reader.drained()).isTrue();assertThat((AtomicInteger)settings.get("counts")).hasValue(0);
            assertThat((AtomicInteger)settings.get("stops")).hasValue(2);
        }finally{release.countDown();reader.close();}
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"fatal-cleanup","fatal-body"})
    void fatalFailureDominatesTheOtherPhaseWithoutLosingCleanupOwnership(String mode){
        var settings=settings(mode);var reader=read(settings);
        try{
            var failure=catchThrowable(reader::count);
            assertThat(failure).isInstanceOf(AssertionError.class).hasMessage(mode.equals("fatal-cleanup")?"fatal cleanup failed":"fatal count failed");
            assertThat(failure.getSuppressed()).anySatisfy(context->{
                if(mode.equals("fatal-cleanup"))assertThat(context).isInstanceOf(TapstateException.class);
                else assertThat(context).isInstanceOf(Exception.class).hasMessage("first cleanup failed");
            });
            assertThat(reader.callExited().toCompletableFuture()).isCompletedExceptionally();assertThat(reader.drained()).isFalse();
            reader.close();assertThat(reader.drained()).isTrue();assertThat((AtomicInteger)settings.get("stops")).hasValue(2);
        }finally{reader.close();}
    }
    @Test void failedCleanupKeepsTheOriginalHandleForRetry() {
        var settings=settings("cleanup");var reader=read(settings);
        assertThatThrownBy(reader::count).isInstanceOf(TapstateException.class);
        assertThat(reader.callExited().toCompletableFuture()).isCompletedExceptionally();
        assertThat(reader.drained()).isFalse();reader.close();assertThat(reader.drained()).isTrue();
        assertThat((AtomicInteger)settings.get("stops")).hasValue(2);
    }
}
