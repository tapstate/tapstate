package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class SrsSnapshotPreparationTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster",1,"cache","pipeline",3);
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"pipeline"),new WorkloadOwner("node","boot"),1,2,1);
    private static final SrsConsumerRun RUN = SrsConsumerRun.of(SCOPE,new SrsConsumerMembership(new SrsConsumerContext(new SrsConsumerKey("chain","pipeline","source"),3),4,false,Set.of("orders","quiet"),FENCE));
    private static SourceTable table(String name) { return new SourceTable(name,List.of(new SourceField("id","int")),List.of("id"),List.of(),999L); }
    private static SrsModel model(String table,long version) { return new SrsModel(new SrsModelKey("chain",table,"cache",1,version),"ring-"+table,table(table),0); }
    private static CaptureConfig config() { return new CaptureConfig("connector",Map.of(),List.of("orders","quiet")); }

    @Test void wideSelectionPinsOnlyComparedModelsAndRefusesEvenALastTableMismatch() {
        wideSelection(false, false);
    }

    @Test void aSwappedWideSelectionCannotPinAnotherTablesKey() {
        wideSelection(true, false);
    }

    @Test void aDifferentSampleCanBePinnedButCannotReplaceThePublishedBody() {
        wideSelection(false, true);
    }

    private void wideSelection(boolean swap, boolean sampled) {
        var fixture = new ProjectedFixture();
        fixture.swap = swap;
        var rings = new TreeMap<String, String>();
        var actual = new TreeMap<String, SourceTable>();
        var positions = new TreeMap<String, Long>();
        for (int i = 0; i < 9; ++i) {
            String table = "table" + i;
            rings.put(table, "ring-" + table);
            actual.put(table, table(table));
            positions.put(table, -1L);
        }
        fixture.original = new SrsConsumerProgress(RUN.context(), 4, 4,
                new ConsumerOffset(RUN.context().key().consumerId(), positions, null, List.of(),
                        null, 0, Map.of(), ConsumerProgressKind.SRS), null);
        fixture.forbidHeads = true;
        SrsStoreViews views = (scope, guard) -> new SrsStores(fixture, fixture, fixture, fixture);
        try (var owner = new SrsSnapshotPreparation(views, RUN, rings, 7, () -> {})) {
            owner.beginRead();
            if (sampled) {
                actual.put("table8", new SourceTable("table8", List.of(new SourceField("other", "text")),
                        List.of(), List.of()));
                owner.prepare(owner.request(), new SourcePosition("sample"), actual, SourceModelComparison.SAMPLED_DOCUMENT);
                assertThat(owner.accepted().models()).containsEntry("table8", model("table8", 2).key());
                assertThat(fixture.warmed).hasSize(8).doesNotContain("table8");
                assertThat(fixture.exactReads).isZero();
                return;
            }
            if (swap) {
                assertThatThrownBy(() -> owner.prepare(owner.request(), new SourcePosition("sample"), actual))
                        .satisfies(SrsSnapshotPreparationTest::unavailable);
                assertThat(fixture.pinCalls).isZero();
                assertThat(fixture.warmed).isEmpty();
                return;
            }
            owner.prepare(owner.request(), new SourcePosition("sample"), actual);
            assertThat(fixture.warmed).containsExactlyElementsOf(actual.keySet());
            assertThat(owner.accepted().models()).hasSize(9)
                    .containsEntry("table8", model("table8", 2).key());
        }
        actual.put("table8", table("different"));
        try (var owner = new SrsSnapshotPreparation(views, RUN, rings, 7, () -> {})) {
            owner.beginRead();
            assertThatThrownBy(() -> owner.prepare(owner.request(), new SourcePosition("sample"), actual))
                    .satisfies(SrsSnapshotPreparationTest::unavailable);
        }
        assertThat(fixture.pinCalls).isOne();
        assertThat(fixture.exactReads).isZero();
        assertThat(fixture.warmed).containsExactlyElementsOf(actual.keySet());
    }

    private static final class ProjectedFixture extends Fixture implements SrsPublishedModels.Selection, SrsPublishedModels.Provider {
        boolean swap;
        final List<String> warmed = new ArrayList<>();
        @Override public SrsPublishedModels openPublishedModels() {
            return new SrsPublishedModels() {
                public void remember(SrsModel model) {
                    assertThat(model).isEqualTo(model(model.key().table(), 2));
                    warmed.add(model.key().table());
                }
                public Optional<SrsModel> find(SrsModelKey key) { return Optional.empty(); }
                public void close() {}
            };
        }
        @Override public <T> Optional<Map<String, T>> snapshotSelection(String chain, Map<String, String> rings,
                java.util.function.Function<SrsModel, T> project) {
            project.apply(model("table0", 1)); // Discard the first transaction attempt.
            var result = new HashMap<String, T>();
            for (String table : new TreeSet<>(rings.keySet())) result.put(table, project.apply(model(table, 2)));
            if (swap) result.put("table8", result.put("table7", result.get("table8")));
            return Optional.of(result);
        }
        @Override public <T> Map<SrsModelKey, T> baselineSelection(Set<SrsModelKey> keys,
                java.util.function.Function<SrsModel, T> project) {
            throw new AssertionError("Snapshot preparation cannot change the capture baseline");
        }
    }

    @Test void actualSessionModelsArePinnedBeforeEitherTableReadsAndTheLoadUsesThatReceipt() {
        var f = new Fixture(); var owner = f.owner(); var port = new Port(f,owner);
        try (var load = SnapshotPhase.openPrepared(port,config(),owner)) {
            assertThat(f.pinned).isNotNull(); assertThat(f.sourceReads).isOne(); assertThat(load.tailSeam()).isEqualTo("sampled-seam");
            var rows = new ArrayList<Envelope>(); var loaded = new ArrayList<String>();
            assertThat(load.read(rows::add,loaded::add)).isEqualTo(2);
            assertThat(rows).allSatisfy(row -> assertThat(row.position().order()).isEqualTo(SourceOrder.snapshotRow(7)));
            assertThat(loaded).containsExactly("orders","quiet");
        }
        assertThat(f.sourceReads).isEqualTo(2); assertThat(f.pinCalls).isOne(); assertThat(f.progressReads).isOne();
        assertThat(f.pinned.models()).containsEntry("orders",model("orders",2).key()).containsEntry("quiet",model("quiet",2).key());
        assertThat(f.closedSessions).isOne();
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void resumedSnapshotKeepsExactSavedReferencesAndAnchorWithoutQueryingNewHeads(boolean reuse) {
        var f = new Fixture(); var saved = new SrsSnapshotPin(5,"original-seam",Map.of("orders",model("orders",2).key(),"quiet",model("quiet",2).key()));
        f.original = f.progress(saved,List.of("quiet")); f.forbidHeads = true;
        var owner = f.owner(reuse ? f.original : null); var port = new Port(f,owner);
        try (var load = SnapshotPhase.openPrepared(port,config(),owner)) {
            assertThat(port.selected).containsExactly("orders"); assertThat(owner.request().snapshotEpoch()).isEqualTo(5);
            assertThat(owner.request().replayAnchor()).isEqualTo(new SourcePosition("original-seam"));
            assertThat(load.tailSeam()).isEqualTo("original-seam");
            var rows = new ArrayList<Envelope>(); load.read(rows::add,ignored -> {});
            assertThat(rows).singleElement().satisfies(row -> assertThat(row.position().order()).isEqualTo(SourceOrder.snapshotRow(5)));
        }
        assertThat(f.pinned).isEqualTo(saved); assertThat(f.headReads).isZero(); assertThat(f.exactReads).isOne();
        assertThat(f.progressReads).isEqualTo(reuse ? 0 : 1);
    }

    @Test void aFreshArrivalReceiptCanBeReusedBeforeItsSnapshotIsPinned() {
        var f = new Fixture();
        var observed = f.original;
        var preparation = f.owner(observed);
        assertThat(f.progressReads).isZero();
        try (var load = SnapshotPhase.openPrepared(new Port(f, preparation), config(), preparation)) {
            assertThat(f.pinCalls).isOne();
            assertThat(preparation.accepted()).isEqualTo(f.pinned);
            var rows = new ArrayList<Envelope>();
            load.read(rows::add, ignored -> {});
            assertThat(rows).hasSize(2);
        }
        assertThat(f.progressReads).isZero();
    }

    @Test void anUnpinnedArrivalChangeAfterSamplingStillFailsTheOriginalPinCas() {
        var f = new Fixture();
        var observed = f.original;
        f.currentRevision++;
        var preparation = f.owner(observed);
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(new Port(f, preparation), config(), preparation))
                .satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(f.progressReads).isZero();
        assertThat(f.pinCalls).isOne();
        assertThat(f.sourceReads).isZero();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aSuppliedArrivalMustKeepItsOriginalContextAndMembership(boolean contextChanged) {
        var f = new Fixture();
        var original = f.original;
        var context = contextChanged ? new SrsConsumerContext(RUN.context().key(), RUN.context().stateGeneration() + 1) : original.context();
        var observed = new SrsConsumerProgress(context, original.membershipRevision() + (contextChanged ? 0 : 1),
                original.revision(), original.cursor(), original.snapshot(), original.writerRun(), original.ringDoneThrough());
        assertThatThrownBy(() -> f.owner(observed)).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(f.progressReads).isZero();
        assertThat(f.pinCalls).isZero();
        assertThat(f.sourceReads).isZero();
    }

    @Test void aProgressChangeAfterTheStartupSampleRefusesTheRetainedPinBeforeRows() {
        var f = new Fixture();
        var saved = new SrsSnapshotPin(5, "original-seam", Map.of("orders", model("orders", 2).key(), "quiet", model("quiet", 2).key()));
        var observed = f.progress(saved, List.of("quiet"));
        f.currentRevision = observed.revision() + 1;
        var preparation = f.owner(observed);
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(new Port(f, preparation), config(), preparation))
                .satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(f.progressReads).isZero();
        assertThat(f.pinCalls).isOne();
        assertThat(f.sourceReads).isZero();
        assertThat(f.closedSessions).isOne();
    }

    @Test void aNewConsumerUsesTheRetiredOriginsPendingModelsAndCutWithOnlyItsOwnPinAuthority() {
        var f=new Fixture();var references=new TreeMap<String,SrsModelKey>();var prior=new TreeMap<String,SrsTableCheckpoint>();
        for(String table:List.of("orders","quiet")) {
            var key=new SrsModelKey("chain",table,"cache",2,2);references.put(table,key);
            f.exactModels.put(key,new SrsModel(key,"ring-"+table,table(table),41));
            prior.put(table,new SrsTableCheckpoint(model(table,2).key(),0));
        }
        var checkpoint=new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(new SourceOrder(1,1),"old-cut"),prior);
        var original=new SrsFreshFullOrigin("retired-origin-full",new PipelineIntentScope("cluster",1,"cache","retired-origin",2),
                UUID.randomUUID().toString(),"a".repeat(64),"original-source");
        f.pendingChain=new SrsChainState("chain","capture",null,7,references.keySet(),references.keySet(),1,checkpoint,java.time.Instant.EPOCH,1,4,
                new SourceResumeOverride("fixed-pending-cut",1,java.time.Instant.EPOCH),new SrsFreshFull(original,2,references));
        var floors=Map.of("orders",40L,"quiet",40L);
        var cursor=new ConsumerOffset(RUN.context().key().consumerId(),floors,null,List.of(),null,0,Map.of(),ConsumerProgressKind.SRS);
        f.original=new SrsConsumerProgress(RUN.context(),RUN.membershipRevision(),4,cursor,null,null,floors);f.forbidHeads=true;
        var owner=f.owner();
        assertThat(owner.request().snapshotEpoch()).isEqualTo(2);
        assertThat(owner.request().replayAnchor()).isEqualTo(new SourcePosition("fixed-pending-cut"));
        try(var load=SnapshotPhase.openPrepared(new Port(f,owner),config(),owner)) {
            assertThat(load.tailSeam()).isEqualTo("fixed-pending-cut");
            assertThat(f.pinned.models()).isEqualTo(references);assertThat(f.pinned.snapshotEpoch()).isEqualTo(2);
            var rows=new ArrayList<Envelope>();load.read(rows::add,ignored -> {});
            assertThat(rows).hasSize(2).allSatisfy(row -> assertThat(row.position().order()).isEqualTo(SourceOrder.snapshotRow(2)));
        }
        assertThat(f.pinCalls).isOne();assertThat(f.headReads).isZero();assertThat(f.exactReads).isEqualTo(2);
    }
    @Test void sourceSchemaMismatchAndMissingPublishedModelsPreventEveryRowRead() {
        var wrong = new Fixture(); wrong.actual.put("orders",new SourceTable("orders",List.of(new SourceField("changed","string")),List.of(),List.of()));
        var owner = wrong.owner();
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(new Port(wrong,owner),config(),owner)).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(wrong.pinCalls).isZero(); assertThat(wrong.sourceReads).isZero(); assertThat(wrong.closedSessions).isOne();
        var missing = new Fixture(); missing.published = false; var pending = missing.owner();
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(new Port(missing,pending),config(),pending)).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(missing.sourceReads).isZero(); assertThat(missing.pinCalls).isZero();
    }
    @Test void pinConflictNeverRereadsARevisionAndGuardLossNeverAcceptsRows() {
        var f = new Fixture(); var owner = f.owner(); f.currentRevision = 9;
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(new Port(f,owner),config(),owner)).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(f.sourceReads).isZero(); assertThat(f.progressReads).isOne(); assertThat(f.pinCalls).isOne();
        assertThatThrownBy(owner::accepted).satisfies(SrsSnapshotPreparationTest::unavailable);
        var lost = new Fixture(); var abandoned = lost.owner(); lost.active.set(false);
        assertThatThrownBy(() -> abandoned.prepare(abandoned.request(),new SourcePosition("seam"),lost.actual)).isInstanceOf(TapstateException.class);
        assertThat(lost.pinCalls).isZero(); assertThat(lost.headReads).isZero();
    }
    @Test void missingPreparedCapabilityOrReceiptNeverFallsBackAndFailedCleanupStillClosesTheSession() {
        var f = new Fixture(); var owner = f.owner();
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(new PlainPort(),config(),owner)).satisfies(SrsSnapshotPreparationTest::unavailable);
        var cleanupOwner = f.owner(); var port = new Port(f,cleanupOwner); port.skipPreparation = true; port.failBatchClose = true;
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(port,config(),cleanupOwner)).isInstanceOfSatisfying(TapstateException.class,error -> {
            assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE); assertThat(error.getSuppressed()).hasSize(1);
        });
        assertThat(f.closedSessions).isOne(); assertThat(f.pinCalls).isZero();
    }
    @Test void aCompletedSnapshotOpensNoConnectorAndPartialMetadataCannotPin() {
        var f = new Fixture(); var saved = new SrsSnapshotPin(5,"original",Map.of("orders",model("orders",2).key(),"quiet",model("quiet",2).key()));
        f.original = f.progress(saved,List.of("orders","quiet")); var owner = f.owner();
        try (var load = SnapshotPhase.openPrepared(new PlainPort(),config(),owner)) { assertThat(load.readsAnything()).isFalse(); }
        assertThat(f.pinCalls).isZero();
        var incomplete = new Fixture(); var pending = incomplete.owner(); pending.beginRead();
        assertThatThrownBy(() -> pending.prepare(pending.request(),new SourcePosition("seam"),Map.of("orders",table("orders")))).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(incomplete.pinCalls).isZero();
    }
    @Test void aPreparedOwnerCannotAuthorizeAnotherSessionsReadWithoutItsOwnCallback() {
        var f = new Fixture(); var owner = f.owner();
        try (var first = SnapshotPhase.openPrepared(new Port(f,owner),config(),owner)) { assertThat(first.readsAnything()).isTrue(); }
        var unpreparedSecond = new Port(f,owner); unpreparedSecond.skipPreparation = true;
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(unpreparedSecond,config(),owner)).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(unpreparedSecond.selected).isNull(); assertThat(f.closedSessions).isOne();
        int pinCalls = f.pinCalls;
        assertThatThrownBy(() -> owner.prepare(owner.request(),new SourcePosition("late"),f.actual)).satisfies(SrsSnapshotPreparationTest::unavailable);
        assertThat(f.pinCalls).isEqualTo(pinCalls);
    }
    @Test void cleanupRethrowingThePrimaryFailureCannotMaskItOrSkipSessionRelease() {
        var f = new Fixture(); var owner = f.owner(); var port = new Port(f,owner); port.skipPreparation = true;
        var failure = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,Map.of("chain","chain"),null); port.sameFailure = failure;
        assertThatThrownBy(() -> SnapshotPhase.openPrepared(port,config(),owner)).isSameAs(failure);
        assertThat(f.closedSessions).isOne();
    }

    @Test void closingALoadPreservesTheSessionFailureAndStillClosesItsBatch() {
        var f = new Fixture(); var owner = f.owner(); var port = new Port(f,owner);
        var load = SnapshotPhase.openPrepared(port,config(),owner);
        var failure = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,Map.of("chain","chain"),null);
        port.sessionFailure = failure; port.failBatchClose = true;
        assertThatThrownBy(load::close).isSameAs(failure).satisfies(error -> assertThat(error.getSuppressed()).hasSize(1));
        assertThat(f.closedSessions).isOne();
    }

    @Test void nativeUnitDrainsPreparedPrivateSnapshotWithoutOpeningOrOwningACaptureTail() throws Exception {
        var f = new Fixture(); f.nativeRings = true; var rows = new java.util.concurrent.CopyOnWriteArrayList<Envelope>();
        var completed = new java.util.concurrent.CopyOnWriteArrayList<String>();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            var run = unit.beginSnapshot(RUN,config(),7,owner -> new Port(f,owner),new CaptureHandoff() {
                @Override public void accept(Envelope row) { rows.add(row); }
                @Override public void loaded(String table) { completed.add(table); }
            },() -> { if (!f.active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); });
            assertThat(run.awaitLoaded(java.time.Duration.ofSeconds(3))).isTrue(); assertThat(run.failure()).isEmpty();
            assertThat(rows).hasSize(2).allSatisfy(row -> assertThat(row.position().order()).isEqualTo(SourceOrder.snapshotRow(7)));
            assertThat(completed).containsExactly("orders","quiet"); assertThat(run.cdcSubscription()).isEmpty();
            assertThat(run.health().receivedRows()).containsEntry("orders",Map.of("r",1L)).containsEntry("quiet",Map.of("r",1L));
            long bytes = rows.stream().mapToLong(io.tapstate.core.event.PayloadBytes::of).sum();
            assertThat(run.health().receivedBytes().values().stream().mapToLong(Long::longValue).sum()).isEqualTo(bytes);
            unit.stopSnapshot(run); unit.stopSnapshot(run); assertThat(f.closedSessions).isOne();
            assertThat(f.pinCalls).isOne();
        }
    }

    @Test void aCompletedNativeLoadRetainsItsPendingCloseWithoutFailingOrReadingAgain() throws Exception {
        var f = new Fixture(); f.nativeRings = true;
        var completion = new java.util.concurrent.CompletableFuture<Void>();
        var closing = new java.util.concurrent.CountDownLatch(1);
        var rows = new java.util.concurrent.CopyOnWriteArrayList<Envelope>();
        var loaded = new java.util.concurrent.CopyOnWriteArrayList<String>();
        Runnable ownerGuard = () -> { if (!f.active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); };
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            var run = unit.beginSnapshot(RUN,config(),7,owner -> {
                var port = new Port(f,owner); port.closeCompletion = completion; port.closeEntered = closing; return port;
            },new CaptureHandoff() {
                @Override public void accept(Envelope row) { rows.add(row); }
                @Override public void loaded(String table) { loaded.add(table); }
            },ownerGuard);
            try {
                assertThat(closing.await(3,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(run.awaitLoaded(java.time.Duration.ofMillis(100))).isFalse();
                assertThat(run.failure()).isEmpty();
                assertThat(rows).hasSize(2);
                assertThat(loaded).containsExactly("orders","quiet");
                assertThat(pendingCloseCount(unit)).isOne();
                completion.complete(null);
                assertThat(run.awaitLoaded(java.time.Duration.ofSeconds(3))).isTrue();
                assertThat(run.failure()).isEmpty();
                assertThat(rows).hasSize(2);
                assertThat(loaded).containsExactly("orders","quiet");
                assertThat(f.sourceReads).isEqualTo(2); assertThat(f.pinCalls).isOne();
                assertThat(f.closedSessions).isEqualTo(2);
                assertThat(pendingCloseCount(unit)).isZero();
                assertThat(run.cdcSubscription()).isEmpty();
                unit.stopOpenings(ownerGuard);
            } finally { completion.complete(null); unit.stopSnapshot(run); }
        }
    }

    @Test void abandoningANativeLoadWhileItsSessionClosesDoesNotFailItsHealth() throws Exception {
        var f = new Fixture();
        f.nativeRings = true;
        var rowEntered = new CountDownLatch(1);
        var closing = new CountDownLatch(1);
        var allowReaderToFinish = new CompletableFuture<Void>();
        var allowClose = new CompletableFuture<Void>();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember());
                var caller = Executors.newSingleThreadExecutor()) {
            var run = unit.beginSnapshot(RUN, config(), 7, owner -> {
                var port = new Port(f, owner);
                port.closeEntered = closing;
                port.beforeSessionClose = allowClose::join;
                return port;
            }, CaptureHandoff.of(row -> {
                rowEntered.countDown();
                allowReaderToFinish.join();
            }), () -> {});
            try {
                assertThat(rowEntered.await(5, TimeUnit.SECONDS)).isTrue();
                var abandoning = caller.submit(run::abandonLoad);
                assertThat(closing.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(abandoning).isNotDone();
                allowReaderToFinish.complete(null);
                boolean finishedWhileClosing = run.awaitLoaded(Duration.ofMillis(500));
                assertThat(run.failure()).as("snapshot health while its original session close is held").isEmpty();
                assertThat(finishedWhileClosing).isFalse();
                allowClose.complete(null);
                abandoning.get(5, TimeUnit.SECONDS);
                assertThat(run.awaitLoaded(Duration.ofSeconds(5))).isTrue();
                assertThat(run.failure()).isEmpty();
                assertThat(f.closedSessions).isOne();
                assertThat(pendingCloseCount(unit)).isZero();
            } finally {
                allowReaderToFinish.complete(null);
                allowClose.complete(null);
            }
        }
    }

    private static int pendingCloseCount(NativeSrsCaptureRunUnit unit) throws ReflectiveOperationException {
        var field = NativeSrsCaptureRunUnit.class.getDeclaredField("pendingCloses"); field.setAccessible(true);
        return ((Map<?,?>)field.get(unit)).size();
    }

    @Test void closeCompletionBeforeRegistrationFinishesTheSameNativeLoad() throws Exception {
        var f = new Fixture(); f.nativeRings = true;
        var completion = new java.util.concurrent.CompletableFuture<Void>();
        var rows = new java.util.concurrent.CopyOnWriteArrayList<Envelope>();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            var run = unit.beginSnapshot(RUN,config(),7,owner -> {
                var port = new Port(f,owner); port.closeCompletion = completion;
                port.beforePendingClose = () -> completion.complete(null); return port;
            },CaptureHandoff.of(rows::add),() -> {});
            assertThat(run.awaitLoaded(java.time.Duration.ofSeconds(3))).isTrue();
            assertThat(run.failure()).isEmpty(); assertThat(rows).hasSize(2);
            assertThat(f.closedSessions).isEqualTo(2); assertThat(f.sourceReads).isEqualTo(2);
            assertThat(pendingCloseCount(unit)).isZero();
        }
    }

    @Test void anExceptionalOriginalCloseRemainsAFailureAndRetainsItsOwner() throws Exception {
        var f = new Fixture(); f.nativeRings = true;
        var completion = new java.util.concurrent.CompletableFuture<Void>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var portRef = new java.util.concurrent.atomic.AtomicReference<Port>();
        var failure = new IllegalStateException("original source cleanup failed");
        Runnable ownerGuard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            var run = unit.beginSnapshot(RUN,config(),7,owner -> {
                var port = new Port(f,owner); port.closeCompletion = completion; port.closeEntered = entered;
                portRef.set(port); return port;
            },CaptureHandoff.of(row -> {}),ownerGuard);
            try {
                assertThat(entered.await(3,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(run.awaitLoaded(java.time.Duration.ofMillis(100))).isFalse();
                completion.completeExceptionally(failure);
                assertThat(run.awaitLoaded(java.time.Duration.ofSeconds(3))).isTrue();
                assertThat(run.failure()).containsSame(failure);
                assertThat(pendingCloseCount(unit)).isOne();
                assertThatThrownBy(() -> unit.stopOpenings(ownerGuard)).isSameAs(failure);
                assertThat(f.sourceReads).isEqualTo(2); assertThat(f.pinCalls).isOne();
            } finally {
                // Release only the in-memory test fixture after checking that the failed close stayed owned.
                portRef.get().closeCompletion = null; unit.stopOpenings(ownerGuard);
            }
        }
    }

    @Test void cancellingAPendingCompletedSnapshotCannotReplayRowsOrLoseItsClose() throws Exception {
        var f = new Fixture(); f.nativeRings = true;
        var completion = new java.util.concurrent.CompletableFuture<Void>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var rows = new java.util.concurrent.CopyOnWriteArrayList<Envelope>();
        var loaded = new java.util.concurrent.CopyOnWriteArrayList<String>();
        Runnable ownerGuard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            var run = unit.beginSnapshot(RUN,config(),7,owner -> {
                var port = new Port(f,owner); port.closeCompletion = completion; port.closeEntered = entered; return port;
            },new CaptureHandoff() {
                @Override public void accept(Envelope row) { rows.add(row); }
                @Override public void loaded(String table) { loaded.add(table); }
            },ownerGuard);
            try {
                assertThat(entered.await(3,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(run.awaitLoaded(java.time.Duration.ofMillis(100))).isFalse();
                assertThatThrownBy(() -> unit.stopSnapshot(run)).isInstanceOf(SnapshotSession.PendingClose.class);
                assertThat(pendingCloseCount(unit)).isOne();
                assertThat(run.awaitLoaded(java.time.Duration.ofMillis(100))).isFalse();
                completion.complete(null);
                assertThat(run.awaitLoaded(java.time.Duration.ofSeconds(3))).isTrue();
                assertThat(run.failure()).isEmpty(); assertThat(rows).hasSize(2);
                assertThat(loaded).containsExactly("orders","quiet");
                assertThat(f.sourceReads).isEqualTo(2); assertThat(f.pinCalls).isOne();
                assertThat(run.cdcSubscription()).isEmpty();
                unit.stopOpenings(ownerGuard); assertThat(pendingCloseCount(unit)).isZero();
            } finally { completion.complete(null); unit.stopSnapshot(run); }
        }
    }

    @Test void aReadFailureIsNotReplacedByItsPendingCleanup() throws Exception {
        var f = new Fixture(); f.nativeRings = true;
        var completion = new java.util.concurrent.CompletableFuture<Void>();
        var failure = new IllegalStateException("original snapshot read failed");
        var loaded = new java.util.concurrent.CopyOnWriteArrayList<String>();
        Runnable ownerGuard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            var run = unit.beginSnapshot(RUN,config(),7,owner -> {
                var port = new Port(f,owner); port.closeCompletion = completion; port.readFailure = failure; return port;
            },new CaptureHandoff() {
                @Override public void accept(Envelope row) { }
                @Override public void loaded(String table) { loaded.add(table); }
            },ownerGuard);
            try {
                assertThat(run.awaitLoaded(java.time.Duration.ofSeconds(3))).isTrue();
                assertThat(run.failure()).containsSame(failure);
                assertThat(loaded).containsExactly("orders"); assertThat(pendingCloseCount(unit)).isOne();
            } finally { completion.complete(null); unit.stopOpenings(ownerGuard); }
        }
    }

    @Test void revocationAfterOneTableCannotOpenTheNextTableOrReadAnotherRow() {
        var f = new Fixture(); var owner = f.owner();
        try (var load = SnapshotPhase.openPrepared(new Port(f,owner),config(),owner)) {
            assertThatThrownBy(() -> load.read(row -> {},table -> f.active.set(false))).isInstanceOf(TapstateException.class);
        }
        assertThat(f.sourceReads).isOne(); assertThat(f.closedSessions).isOne();
    }

    @Test void shutdownDuringFreshFullTailOpeningClosesThePreparedLoadBeforeAnyHandoff() throws Exception {
        var f = new Fixture();
        var delivered = new AtomicBoolean();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember());
                var worker = Executors.newSingleThreadExecutor()) {
            assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> new Port(f, owner),
                    CaptureHandoff.of(row -> delivered.set(true)), () -> {}, freshFull(f), java.time.Instant.EPOCH,
                    receipt -> {
                        assertThat(receipt.progress().snapshot()).isEqualTo(f.pinned);
                        CompletableFuture.runAsync(unit::close, worker).orTimeout(3, TimeUnit.SECONDS).join();
                        assertThat(f.closedSessions).isOne();
                    })).isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
            assertThat(delivered).isFalse();
            assertThat(f.closedSessions).isOne();
            assertThat(registered(unit)).isEmpty();
        }
    }

    @Test void cancellationBeforeTheReceiptIsDeliveredFencesTheCallback() throws Exception {
        var f = new Fixture();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember())) {
            var runs = registered(unit);
            var cancelled = new AtomicBoolean();
            Runnable guard = () -> {
                if (!runs.isEmpty() && cancelled.compareAndSet(false, true)) unit.stopSnapshot(runs.iterator().next());
            };
            assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> new Port(f, owner),
                    CaptureHandoff.of(row -> fail("a cancelled load cannot deliver rows")), guard, freshFull(f),
                    java.time.Instant.EPOCH, receipt -> fail("a cancelled opening cannot start a tail")))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThat(cancelled).isTrue();
            assertThat(f.closedSessions).isOne();
            assertThat(runs).isEmpty();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aTransientSessionFailureCanBeRetriedThroughTheCancelledRun(boolean deferred) throws Exception {
        var completion = new CompletableFuture<Void>();
        var f = new Fixture();
        var refused = new IllegalStateException("fixture close failed");
        var port = new java.util.concurrent.atomic.AtomicReference<Port>();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember())) {
            var runs = registered(unit);
            assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> {
                var source = new Port(f, owner);
                if (deferred) source.closeCompletion = completion;
                else source.sessionFailure = refused;
                port.set(source);
                return source;
            }, CaptureHandoff.of(row -> fail("cancelled before delivery")), () -> {}, freshFull(f),
                    java.time.Instant.EPOCH, receipt -> {
                        var run = runs.iterator().next();
                        if (deferred) {
                            try {
                                assertThatThrownBy(() -> unit.stopSnapshot(run)).isInstanceOf(SnapshotSession.PendingClose.class);
                            } finally { completion.complete(null); }
                        } else {
                            assertThatThrownBy(() -> unit.stopSnapshot(run)).isSameAs(refused);
                            port.get().sessionFailure = null;
                        }
                        unit.stopSnapshot(run);
                        assertThat(f.closedSessions).isEqualTo(2);
                        assertThat(f.batchCloseAttempts).isOne();
                    })).isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThat(runs).isEmpty();
            assertThat(pendingCloseCount(unit)).isZero();
        }
    }

    @Test void concurrentLoadDisposalDoesNotCloseTheSessionTwice() throws Exception {
        var f = new Fixture();
        var owner = f.owner();
        var port = new Port(f, owner);
        var entered = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        port.beforeSessionClose = () -> {
            if (f.closedSessions > 1) fail("concurrent session close");
            entered.countDown();
            release.join();
        };
        try (var load = SnapshotPhase.openPrepared(port, config(), owner);
                var calls = Executors.newSingleThreadExecutor()) {
            var closing = calls.submit(load::close);
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                var pending = catchThrowableOfType(SnapshotSession.PendingClose.class, load::close);
                assertThat(pending.code()).isEqualTo(CaptureError.STILL_ENDING);
                assertThat(pending.completion().toCompletableFuture()).isNotDone();
                release.complete(null);
                pending.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                closing.get(5, TimeUnit.SECONDS);
                assertThat(f.closedSessions).isOne();
                assertThat(f.batchCloseAttempts).isOne();
            } finally { release.complete(null); }
        }
    }

    @Test void shutdownWaitsForTheFailedFreshFullOpeningToCloseOnce() throws Exception {
        var f = new Fixture();
        var closingThread = new CompletableFuture<Long>();
        var release = new CompletableFuture<Void>();
        var shutdownThread = new CompletableFuture<Long>();
        var failure = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", "chain"), null);
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember());
                var calls = Executors.newFixedThreadPool(3)) {
            var opening = calls.submit(() -> unit.beginSnapshot(RUN, config(), 2, owner -> {
                var port = new Port(f, owner);
                port.beforeSessionClose = () -> {
                    closingThread.complete(Thread.currentThread().threadId());
                    release.join();
                };
                return port;
            }, CaptureHandoff.of(row -> fail("a refused load cannot deliver rows")), () -> {}, freshFull(f),
                    java.time.Instant.EPOCH, receipt -> { throw failure; }));
            try {
                long owner = closingThread.get(5, TimeUnit.SECONDS);
                var shutdown = calls.submit(() -> {
                    shutdownThread.complete(Thread.currentThread().threadId());
                    unit.close();
                });
                awaitContendedClose(shutdownThread.get(5, TimeUnit.SECONDS), owner, shutdown);
                var other = calls.submit(() -> unit.beginSnapshot(RUN, config(), 2, source -> {
                    throw new AssertionError("a shut down unit cannot open a connector");
                }, CaptureHandoff.of(row -> fail("no delivery")), () -> {}));
                assertThatThrownBy(() -> other.get(3, TimeUnit.SECONDS)).cause()
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
                release.complete(null);
                shutdown.get(5, TimeUnit.SECONDS);
                assertThatThrownBy(() -> opening.get(5, TimeUnit.SECONDS)).hasCauseReference(failure);
                assertThat(failure.getSuppressed()).isEmpty();
                assertThat(f.closedSessions).isOne();
                assertThat(registered(unit)).isEmpty();
                assertThat(pendingCloseCount(unit)).isZero();
            } finally { release.complete(null); }
        }
    }

    private static void awaitContendedClose(long closer, long owner, Future<?> shutdown) throws Exception {
        var threads = java.lang.management.ManagementFactory.getThreadMXBean();
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && !shutdown.isDone()) {
            var info = threads.getThreadInfo(closer);
            if (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == owner) return;
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        if (shutdown.isDone()) shutdown.get();
        fail("Shutdown did not wait for the failed opening to release its session");
    }

    @Test void aFailedFreshFullOpeningRetainsOnlyThePendingSessionClose() throws Exception {
        var f = new Fixture();
        var completion = new CompletableFuture<Void>();
        var failure = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", "chain"), null);
        Runnable guard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember())) {
            try {
                assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> {
                    var port = new Port(f, owner);
                    port.closeCompletion = completion;
                    return port;
                }, CaptureHandoff.of(row -> fail("a refused load cannot deliver rows")), guard, freshFull(f),
                        java.time.Instant.EPOCH, receipt -> { throw failure; })).isSameAs(failure);
                assertThat(failure.getSuppressed()).singleElement().isInstanceOf(SnapshotSession.PendingClose.class);
                assertThat(registered(unit)).isEmpty();
                assertThat(pendingCloseCount(unit)).isOne();
                assertThat(f.closedSessions).isOne();
            } finally { completion.complete(null); }
            unit.stopOpenings(guard);
            unit.stopOpenings(guard);
            assertThat(pendingCloseCount(unit)).isZero();
            assertThat(f.closedSessions).isEqualTo(2);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void failedOpeningRetriesItsBatchEvenWhenTheSessionDefersClose(boolean deferred) throws Exception {
        var f = new Fixture();
        var completion = new CompletableFuture<Void>();
        var failure = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", "chain"), null);
        f.firstBatchCloseFailure = new IllegalStateException("fixture batch cleanup failed");
        Runnable guard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember())) {
            try {
                assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> {
                    var opened = new Port(f, owner);
                    if (deferred) opened.closeCompletion = completion;
                    return opened;
                }, CaptureHandoff.of(row -> fail("a failed opening cannot deliver rows")), guard, freshFull(f),
                        java.time.Instant.EPOCH, receipt -> { throw failure; })).isSameAs(failure);
                assertThat(failure.getSuppressed()).hasSize(1);
                Throwable cleanup = failure.getSuppressed()[0];
                if (deferred) {
                    assertThat(cleanup).isInstanceOf(SnapshotSession.PendingClose.class);
                    assertThat(cleanup.getSuppressed()).hasSize(1);
                    cleanup = cleanup.getSuppressed()[0];
                }
                assertThat(cleanup).isSameAs(f.firstBatchCloseFailure);
                assertThat(f.batchCloseAttempts).isOne();
                assertThat(f.closedSessions).isOne();
            } finally { completion.complete(null); }
            unit.stopOpenings(() -> {});
            assertThat(f.batchCloseAttempts).isOne();
            unit.stopOpenings(guard);
            unit.stopOpenings(guard);
            assertThat(f.batchCloseAttempts).isEqualTo(2);
            assertThat(f.closedSessions).isEqualTo(deferred ? 2 : 1);
            assertThat(registered(unit)).isEmpty();
            assertThat(pendingCloseCount(unit)).isZero();
        }
    }

    @Test void aFailedBatchCloseCannotRestoreStartupEligibility() throws Exception {
        var f = new Fixture();
        var delivered = new AtomicBoolean();
        f.firstBatchCloseFailure = new IllegalStateException("fixture batch cleanup failed");
        Runnable guard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember())) {
            assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> new Port(f, owner),
                    CaptureHandoff.of(row -> delivered.set(true)), guard, freshFull(f), java.time.Instant.EPOCH,
                    receipt -> assertThatThrownBy(() -> unit.stopOpenings(guard)).isSameAs(f.firstBatchCloseFailure)))
                    .isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThat(delivered).isFalse();
            assertThat(f.batchCloseAttempts).isEqualTo(2);
            assertThat(f.closedSessions).isOne();
            assertThat(registered(unit)).isEmpty();
            assertThat(pendingCloseCount(unit)).isZero();
        }
    }

    @Test void stoppingTheOpeningBeforeTheTailReturnsFencesEvenAnUnchangedGuard() throws Exception {
        var f = new Fixture();
        var delivered = new AtomicBoolean();
        Runnable guard = () -> {};
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember())) {
            assertThatThrownBy(() -> unit.beginSnapshot(RUN, config(), 2, owner -> new Port(f, owner),
                    CaptureHandoff.of(row -> delivered.set(true)), guard, freshFull(f), java.time.Instant.EPOCH,
                    receipt -> unit.stopOpenings(guard))).isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThat(delivered).isFalse();
            assertThat(f.closedSessions).isOne();
            assertThat(registered(unit)).isEmpty();
            assertThat(pendingCloseCount(unit)).isZero();
        }
    }

    private static SrsFreshFullPreparation freshFull(Fixture f) {
        var references = new TreeMap<String, SrsModelKey>();
        var prior = new TreeMap<String, SrsTableCheckpoint>();
        for (String name : config().streams()) {
            var key = new SrsModelKey("chain", name, "cache", 2, 0);
            references.put(name, key);
            f.exactModels.put(key, new SrsModel(key, SrsRingbuffer.ringName("chain", name), table(name), 0));
            prior.put(name, new SrsTableCheckpoint(model(name, 2).key(), 0));
        }
        var checkpoint = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(new SourceOrder(1, 1), "old-cut"), prior);
        var tables = references.keySet();
        var original = new SrsChainState("chain", "capture", null, 2, tables, tables, 1, checkpoint, java.time.Instant.EPOCH, 1, 4);
        return new SrsFreshFullPreparation() {
            @Override public SrsChainState originalChain() { return original; }
            @Override public SrsFreshFullReceipt publish(long epoch, String cut, Map<String, SourceTable> actual,
                    java.time.Instant at) {
                var origin = new SrsFreshFullOrigin("full", SCOPE, "preparation", "a".repeat(64), RUN.sourceId());
                var chain = new SrsChainState("chain", "capture", null, epoch, tables, tables, 1, checkpoint,
                        java.time.Instant.EPOCH, 1, 4, new SourceResumeOverride(cut, 1, at),
                        new SrsFreshFull(origin, epoch, references));
                f.pinned = new SrsSnapshotPin(epoch, cut, references);
                var cursor = f.progress(f.pinned, List.of()).cursor();
                return new SrsFreshFullReceipt(chain, new SrsConsumerProgress(RUN.context(), RUN.membershipRevision(),
                        f.original.revision() + 1, cursor, f.pinned, null, cursor.perTableSeq()));
            }
        };
    }

    @Test void losingAuthorityAfterSnapshotRegistrationReleasesTheUnreturnedRun() throws Exception {
        var f = new Fixture(); f.nativeRings = true; var unitRef = new java.util.concurrent.atomic.AtomicReference<NativeSrsCaptureRunUnit>();
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(),new SrsStores(f,f,f,f),unusedMember())) {
            unitRef.set(unit);
            assertThatThrownBy(() -> unit.beginSnapshot(RUN,config(),7,owner -> new Port(f,owner),CaptureHandoff.of(row -> {
                throw new AssertionError("a refused start cannot deliver a row");
            }),() -> {
                try { if (!registered(unitRef.get()).isEmpty()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); }
                catch (ReflectiveOperationException failure) { throw new AssertionError(failure); }
            })).isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(registered(unit)).isEmpty(); assertThat(f.closedSessions).isOne();
        }
    }
    @Test void sampledSnapshotRetryKeepsItsExactPinAndReadsOnlyOriginalModels() {
        var f=new Fixture();var saved=new SrsSnapshotPin(5,"original-seam",Map.of(
                "orders",model("orders",2).key(),"quiet",model("quiet",2).key()));
        f.original=f.progress(saved,List.of("quiet"));f.forbidHeads=true;
        var owner=f.owner();owner.beginRead();
        var observed=new SourceTable("orders",List.of(new SourceField("different-sample","STRING(20480)")),List.of(),List.of());
        owner.prepare(owner.request(),new SourcePosition("new-sample-seam"),Map.of("orders",observed),
                SourceModelComparison.SAMPLED_DOCUMENT);
        assertThat(owner.accepted()).isEqualTo(saved);assertThat(f.pinned).isEqualTo(saved);
        assertThat(f.headReads).isZero();assertThat(f.exactReads).isOne();owner.close();
    }

    @Test void aBlockedOriginalCaptureCloseLeavesAnIndependentCloseFree() throws Exception {
        var f = new Fixture();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var fastClosed = new AtomicBoolean();
        var first = cdcRun(() -> {
            entered.countDown();
            try { assertThat(release.await(5, TimeUnit.SECONDS)).isTrue(); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        });
        var second = cdcRun(() -> fastClosed.set(true));
        try (var unit = new NativeSrsCaptureRunUnit(RUN.cacheScope(), new SrsStores(f, f, f, f), unusedMember());
                var calls = Executors.newFixedThreadPool(2)) {
            registered(unit).addAll(List.of(first, second));
            var blocked = calls.submit(() -> unit.stopSnapshot(first));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                calls.submit(() -> unit.stopSnapshot(second)).get(1, TimeUnit.SECONDS);
                assertThat(fastClosed).isTrue();
                assertThat(blocked).isNotDone();
                assertThat(registered(unit)).containsExactly(first);
            } finally { release.countDown(); }
            blocked.get(5, TimeUnit.SECONDS);
            assertThat(registered(unit)).isEmpty();
        }
    }

    private static CaptureRun cdcRun(Subscription source) {
        return new CaptureRun(Optional.empty(), false, 0, Optional.empty(), Optional.of(source), new CaptureHealth());
    }

    @SuppressWarnings("unchecked")
    private static java.util.Collection<CaptureRun> registered(NativeSrsCaptureRunUnit unit) throws ReflectiveOperationException {
        var field = NativeSrsCaptureRunUnit.class.getDeclaredField("snapshots"); field.setAccessible(true);
        return (java.util.Collection<CaptureRun>) field.get(unit);
    }
    private static com.hazelcast.core.HazelcastInstance unusedMember() {
        return (com.hazelcast.core.HazelcastInstance) java.lang.reflect.Proxy.newProxyInstance(
                com.hazelcast.core.HazelcastInstance.class.getClassLoader(),new Class<?>[]{com.hazelcast.core.HazelcastInstance.class},
                (proxy,method,args) -> { throw new AssertionError("a private snapshot must not use the capture member"); });
    }

    private static void unavailable(Throwable failure) { assertThat(failure).isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE)); }
    private static class PlainPort implements CapturePort {
        @Override public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError("unprepared snapshot must not open"); }
        @Override public Subscription cdc(CaptureConfig config,CaptureStart start,CaptureListener listener) { throw new AssertionError("no CDC in a Pipeline pin"); }
        @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
        @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError("no latest discovery"); }
    }
    private static final class Port extends PlainPort implements SnapshotSession.PreparedProvider {
        final Fixture f; final SrsSnapshotPreparation owner; List<String> selected; boolean prepared,skipPreparation,failBatchClose; RuntimeException sameFailure,sessionFailure;
        java.util.concurrent.CompletableFuture<Void> closeCompletion;
        java.util.concurrent.CountDownLatch closeEntered;
        Runnable beforeSessionClose;
        Runnable beforePendingClose;
        RuntimeException readFailure;
        Port(Fixture f,SrsSnapshotPreparation owner) { this.f = f; this.owner = owner; }
        @Override public SnapshotSession snapshotSession(CaptureConfig config) { throw new AssertionError("prepared session required"); }
        @Override public SnapshotSession snapshotSession(CaptureConfig config,SnapshotPreparation request) {
            selected = config.streams(); assertThat(request).isEqualTo(owner.request());
            return new SnapshotSession() {
                @Override public CaptureBatch read(String table) {
                    if (!prepared && !skipPreparation) {
                        var actual = new HashMap<String,SourceTable>(); selected.forEach(name -> actual.put(name,f.actual.get(name)));
                        owner.prepare(request,new SourcePosition("sampled-seam"),actual); prepared = true;
                    }
                    if (!skipPreparation) { assertThat(f.pinned).isNotNull(); f.sourceReads++; }
                    var rows = List.of(Envelope.read(1,table,Map.of("id",1),Map.of())).iterator();
                    return new CaptureBatch() {
                        @Override public Optional<SourcePosition> seam() { if (sameFailure != null) throw sameFailure; return Optional.of(new SourcePosition("sampled-seam")); }
                        @Override public boolean hasNext() { if (readFailure != null && table.equals("quiet")) throw readFailure; return rows.hasNext(); }
                        @Override public Envelope next() { return rows.next(); }
                        @Override public void close() {
                            f.batchCloseAttempts++;
                            if (f.batchCloseAttempts == 1 && f.firstBatchCloseFailure != null) throw f.firstBatchCloseFailure;
                            if (sameFailure != null) throw sameFailure;
                            if (failBatchClose) throw new IllegalStateException("fixture batch cleanup failed");
                        }
                    };
                }
                @Override public void close() {
                    f.closedSessions++;
                    if (closeEntered != null) closeEntered.countDown();
                    if (beforeSessionClose != null) beforeSessionClose.run();
                    if (closeCompletion != null) {
                        if (!closeCompletion.isDone()) {
                            if (beforePendingClose != null) beforePendingClose.run();
                            throw new SnapshotSession.PendingClose(CaptureError.STILL_ENDING,
                                    Map.of("captureId","fixture"),new java.util.concurrent.TimeoutException(),closeCompletion);
                        }
                        try { closeCompletion.join(); }
                        catch (java.util.concurrent.CompletionException failed) {
                            if (failed.getCause() instanceof RuntimeException runtime) throw runtime;
                            if (failed.getCause() instanceof Error error) throw error;
                            throw new IllegalStateException("unexpected fixture close failure",failed.getCause());
                        }
                    }
                    if (sessionFailure != null) throw sessionFailure;
                }
            };
        }
    }
    private static class Fixture implements SrsConsumerStore,SrsModelStore,SrsChainStore,SrsLogStore {
        final Map<String,SourceTable> actual = new HashMap<>(Map.of("orders",table("orders"),"quiet",table("quiet")));
        final AtomicBoolean active = new AtomicBoolean(true); int pinCalls,progressReads,headReads,exactReads,sourceReads,closedSessions;
        int batchCloseAttempts;
        RuntimeException firstBatchCloseFailure;
        long currentRevision = 4; boolean published = true,forbidHeads,nativeRings; SrsSnapshotPin pinned; SrsConsumerProgress original = progress(null,List.of());
        SrsChainState pendingChain;final Map<SrsModelKey,SrsModel> exactModels=new HashMap<>();
        SrsConsumerProgress progress(SrsSnapshotPin snapshot,List<String> complete) {
            var cursor = new ConsumerOffset(RUN.context().key().consumerId(),Map.of("orders",-1L,"quiet",-1L),null,complete,
                    snapshot == null ? null : snapshot.sourcePosition(),snapshot == null ? 0 : snapshot.snapshotEpoch(),Map.of(),ConsumerProgressKind.SRS);
            return new SrsConsumerProgress(RUN.context(),4,4,cursor,snapshot);
        }
        SrsSnapshotPreparation owner() { return owner(null); }
        SrsSnapshotPreparation owner(SrsConsumerProgress retained) {
            return new SrsSnapshotPreparation((scope,guard) -> { assertThat(scope).isEqualTo(RUN.cacheScope()); guard.run(); return new SrsStores(this,this,this,this); },RUN,
                    Map.of("orders","ring-orders","quiet","ring-quiet"),7,() -> { if (!active.get()) throw new TapstateException(IoError.CACHE_BUSINESS_FENCED,Map.of(),null); },
                    null, java.time.Instant.EPOCH, retained);
        }
        @Override public Fixture guardedBy(Runnable guard) { guard.run(); return this; }
        @Override public Optional<SrsConsumerProgress> progress(SrsConsumerContext context) { assertThat(context).isEqualTo(RUN.context()); progressReads++; return Optional.of(original); }
        @Override public boolean pinSnapshot(SrsConsumerContext context,long membership,long revision,SrsSnapshotPin pin,WorkloadClaimFence fence) {
            assertThat(context).isEqualTo(RUN.context()); assertThat(membership).isEqualTo(4); assertThat(revision).isEqualTo(4); assertThat(fence).isEqualTo(FENCE); pinCalls++;
            if (revision != currentRevision) return false; pinned = pin; return true;
        }
        @Override public Optional<Map<String,SrsModel>> publishedForNewSnapshot(String chain,Map<String,String> rings) {
            if (forbidHeads) throw new AssertionError("a saved reference must not consult current heads"); headReads++;
            if (!published) return Optional.empty(); var answer = new HashMap<String,SrsModel>(); rings.forEach((table,ring) -> answer.put(table,nativeRings ? new SrsModel(model(table,2).key(),SrsRingbuffer.ringName("chain",table),table(table),0) : model(table,2))); return Optional.of(answer);
        }
        @Override public Optional<SrsModel> load(SrsModelKey key) { exactReads++; if(exactModels.containsKey(key))return Optional.of(exactModels.get(key));assertThat(key.modelVersion()).isEqualTo(2); return Optional.of(model(key.table(),2)); }
        @Override public SrsModel requireEvent(SrsModelKey key,String ring,long sequence,WorkloadClaimFence fence) { throw new AssertionError("snapshot pinning must not resolve an event range"); }
        @Override public SrsModel publish(SrsModel model,WorkloadClaimFence fence) { throw new AssertionError("Pipeline pin cannot publish a model"); }
        @Override public Optional<SrsConsumerMembership> find(SrsConsumerKey key) { throw new AssertionError(); }
        @Override public SrsConsumerTopology attached(String chain) { throw new AssertionError(); }
        @Override public Optional<ConsumerOffset> cursor(SrsConsumerContext context) { throw new AssertionError(); }
        @Override public boolean beginWriterRun(SrsConsumerContext context,long revision,String id,Map<String,List<String>> expected,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public boolean advanceWriter(SrsConsumerContext context,long revision,String id,String table,String writer,WriterProgress progress,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public boolean advanceReadSequence(SrsConsumerContext context,long revision,String table,long sequence,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public boolean startReadingAfter(SrsConsumerContext context,long membership,long revision,String table,long sequence,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public boolean startReadingAfter(SrsConsumerContext c,long m,long p,Map<String,Long> arrivals,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public Optional<SrsConsumerMembership> attach(SrsConsumerContext context,long revision,Set<String> tables,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public Optional<SrsConsumerMembership> detach(SrsConsumerContext context,long revision,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public SrsChainState prepare(String chain,String retention,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public Optional<SrsChainState> load(String chain) {
            assertThat(chain).isEqualTo(RUN.miningChainId());
            if(pendingChain!=null)return Optional.of(pendingChain);
            return Optional.of(new SrsChainState(chain,"capture",null,7,Set.of("orders","quiet"),Set.of("orders","quiet"),0,null,null,1,4));
        }
        @Override public SrsChainState requestTables(String chain,Set<String> tables,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public OptionalLong openEpoch(String chain,long epoch,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public boolean publishServingTables(String chain,long epoch,Set<String> tables,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public Optional<SrsChainState> checkpoint(String chain,long revision,SrsCaptureCheckpoint checkpoint,WorkloadClaimFence fence) { throw new AssertionError(); }
        @Override public void store(String ring,long sequence,SrsLogRecord record) { throw new AssertionError(); }
        @Override public void storeAll(String ring,long sequence,List<SrsLogRecord> records) { throw new AssertionError(); }
        @Override public Optional<SrsLogRecord> load(String ring,long sequence) { throw new AssertionError(); }
        @Override public long largestSequence(String ring) { throw new AssertionError(); }
        @Override public void trim(String ring,long sequence) { throw new AssertionError(); }
    }
}
