package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.*;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class DirectCaptureWriterTest {
    private static final PipelineIntentScope SCOPE=new PipelineIntentScope("cluster",1,"cache","flow",7);
    private static final DirectChannelContext CONTEXT=new DirectChannelContext(SCOPE,"channel","input","capture");
    private static final WorkloadOwner OWNER=new WorkloadOwner("node","boot");
    private static final WorkloadClaimFence PIPELINE=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"flow"),OWNER,3,8,2);
    private static final WorkloadClaimFence CAPTURE=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,"capture"),OWNER,5,0,2);
    private static final CaptureConfig CONFIG=new CaptureConfig("demo",Map.of(),List.of("a","b"),new PipelineNode("flow","input"));

    @Test void nativePrivateTailObservesTheSamePhysicalOpeningAndPreservesDelivery() {
        var f = new Fixture(8); var observer = new RecordingCaptureObservation();
        f.source.allowDurableAcknowledgements = true;
        var sources = new SrsStores(unused(SrsChainStore.class), unused(SrsModelStore.class), unused(SrsLogStore.class), unused(SrsConsumerStore.class));
        var scope = new CacheBusinessScope(SCOPE.clusterId(), SCOPE.bindingVersion(), SCOPE.cacheIncarnation());
        try (var unit = new NativeSrsCaptureRunUnit(scope, sources, unused(com.hazelcast.core.HazelcastInstance.class), observer)) {
            var run = unit.startDirect(CONFIG, f.progress.get(), f.store, CaptureStart.present(), f.port,
                    CaptureHandoff.of(f.delivered::add), 8, () -> {});
            assertThat(observer.contexts).singleElement().satisfies(context -> {
                assertThat(context.chainId()).isEqualTo("channel"); assertThat(context.sourceId()).isEqualTo("input");
                assertThat(context.fence()).isEqualTo(CAPTURE); assertThat(context.epoch()).isEqualTo(1);
            });
            var original = row("a", 0);
            f.listener.onBatch(List.of(original), Optional.of(new SourcePosition("observed")));
            assertThat(observer.events).containsExactly(original); assertThat(f.delivered).hasSize(1);
            assertThat(f.batches).hasSize(1);
            assertThat(f.source.acknowledged).containsExactly("start");
            unit.stopSnapshot(run); unit.stopSnapshot(run);
            assertThat(observer.retirements).hasValue(1); assertThat(f.source.closed).hasValue(1);
        }
    }

    private static <T> T unused(Class<T> type) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, arguments) -> { throw new AssertionError(method.getName()); }));
    }

    @Test void durableOriginalReceiptPrecedesRowsAndContainsOnlyTablesChangedSinceThePreviousBoundary() {
        var f=new Fixture(8); f.start();
        f.listener.onBatch(List.of(row("a",0),row("b",1)),Optional.of(new SourcePosition("batch-one")));
        assertThat(f.batches).singleElement().satisfies(batch -> {
            assertThat(batch.targets()).containsExactlyInAnyOrderEntriesOf(Map.of("a",0L,"b",1L));
            assertThat(batch.boundary()).isEqualTo(new ChainPosition(new SourceOrder(1,2),"batch-one"));
        });
        assertThat(f.delivered).extracting(event -> event.position().order()).containsExactly(new SourceOrder(1,0),new SourceOrder(1,1));
        assertThat(f.delivered.getFirst().position().token()).isNull(); assertThat(f.delivered.getLast().position().token()).isEqualTo("batch-one");
        f.listener.onBatch(List.of(row("a",2)),Optional.of(new SourcePosition("batch-two")));
        assertThat(f.batches.getLast().targets()).containsExactlyEntriesOf(Map.of("a",3L));
        assertThat(f.batches.getLast().ordinal()).isEqualTo(2);
    }
    @Test void tokenlessRowsRemainCoveredByTheNextPositionedBoundary() {
        var f=new Fixture(8); f.start();
        f.listener.onBatch(List.of(row("a",0)),Optional.empty()); assertThat(f.batches).isEmpty();
        f.listener.onBatch(List.of(row("b",1)),Optional.of(new SourcePosition("later")));
        assertThat(f.batches).singleElement().satisfies(batch -> assertThat(batch.targets()).containsExactlyInAnyOrderEntriesOf(Map.of("a",0L,"b",1L)));
        assertThat(f.delivered).hasSize(2);
    }
    @Test void anEmptyPositionedBatchIsARealOrderedReceipt() {
        var f=new Fixture(8); f.start(); f.listener.onBatch(List.of(),Optional.of(new SourcePosition("heartbeat")));
        assertThat(f.batches).singleElement().satisfies(batch -> {assertThat(batch.targets()).isEmpty();assertThat(batch.boundary().token()).isEqualTo("heartbeat");});
        assertThat(f.delivered).isEmpty();
    }
    @Test void invalidSelectionFailsBeforeAReceiptOrPartialDelivery() {
        var f=new Fixture(8); f.start();
        assertUnavailable(() -> f.listener.onBatch(List.of(row("a",0),row("foreign",1)),Optional.of(new SourcePosition("unproven"))));
        assertThat(f.batches).isEmpty(); assertThat(f.delivered).isEmpty();
        assertUnavailable(() -> f.listener.onBatch(List.of(row("a",0)),Optional.of(new SourcePosition("late"))));
    }
    @Test void aRefusedReceiptNeverForwardsAnyRow() {
        var f=new Fixture(8); f.start(); f.refuseBatch.set(true);
        assertUnavailable(() -> f.listener.onBatch(List.of(row("a",0)),Optional.of(new SourcePosition("not-committed"))));
        assertThat(f.delivered).isEmpty(); assertThat(f.batches).isEmpty();
    }
    @Test void guardLossAfterTheReceiptPreventsTheFirstExternalDelivery() {
        var f=new Fixture(8); f.start(); f.afterReceipt=() -> f.active.set(false);
        assertThatThrownBy(() -> f.listener.onBatch(List.of(row("a",0)),Optional.of(new SourcePosition("committed"))))
                .isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(f.batches).hasSize(1); assertThat(f.delivered).isEmpty();
    }
    @Test void aBatchLargerThanHeadroomMakesProgressAsItsOriginalRowsAreConfirmed()throws Exception {
        var f=new Fixture(2); f.acknowledgeEveryRow=true; f.start();
        try(var executor=Executors.newSingleThreadExecutor()) {
            executor.submit(() -> f.listener.onBatch(List.of(row("a",0),row("b",1),row("a",2),row("b",3)),Optional.of(new SourcePosition("large")))).get(3,TimeUnit.SECONDS);
        }
        assertThat(f.delivered).hasSize(4); assertThat(f.batches).hasSize(1);
    }
    @Test void closingABlockedProducerStopsFurtherRowsWithoutBorrowingAnotherRun()throws Exception {
        var f=new Fixture(2); f.start();
        try(var executor=Executors.newSingleThreadExecutor()) {
            var pending=executor.submit(() -> f.listener.onBatch(List.of(row("a",0),row("b",1),row("a",2)),Optional.of(new SourcePosition("blocked"))));
            assertThat(f.blocked.await(3,TimeUnit.SECONDS)).isTrue(); assertThat(f.delivered).hasSize(2); assertThat(pending.isDone()).isFalse();
            f.subscription.close(); assertThatThrownBy(() -> pending.get(3,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
            assertThat(f.delivered).hasSize(2); assertThat(f.source.closed).hasValue(1);
        }
    }
    @Test void aSourceErrorCannotBeFollowedByALateSuccessfulBatch() {
        var f=new Fixture(8); f.start(); var defect=new IllegalStateException("source-invariant"); f.listener.onError(defect);
        assertThatThrownBy(() -> f.listener.onBatch(List.of(row("a",0)),Optional.of(new SourcePosition("late")))).isSameAs(defect);
        assertThat(f.batches).isEmpty(); assertThat(f.delivered).isEmpty();
    }
    @Test void anUnprovenResumeCannotOpenTheSource() {
        var f=new Fixture(8);
        assertUnavailable(() -> f.writer.start(f.port,CONFIG,CaptureStart.resume(new SourcePosition("invented")),new CaptureHealth()));
        assertThat(f.port.opens).hasValue(0);
    }
    @Test void returnedSourceIsClosedOnlyOnceAndNeverAcknowledgedAfterClose() {
        var f=new Fixture(8); f.start(); f.subscription.close(); f.subscription.close();
        assertThat(f.source.closed).hasValue(1);
        assertUnavailable(() -> f.subscription.acknowledge(new SourcePosition("late")));
    }
    @Test void aFastTableCannotBorrowTheCapacityHeldByAnEarlierSlowTable()throws Exception {
        var f=new Fixture(2); f.acknowledgeOnlyA=true; f.expectedBlockedAfter=3; f.start();
        try(var executor=Executors.newSingleThreadExecutor()) {
            var pending=executor.submit(() -> f.listener.onBatch(List.of(row("a",0),row("b",1),row("a",2),row("a",3)),Optional.of(new SourcePosition("slow-table"))));
            assertThat(f.blocked.await(3,TimeUnit.SECONDS)).isTrue();assertThat(f.delivered).hasSize(3);assertThat(pending.isDone()).isFalse();
            f.acknowledge(f.delivered.get(1));pending.get(3,TimeUnit.SECONDS);assertThat(f.delivered).hasSize(4);
        }
    }
    @Test void aSuccessorWindowCannotSupplyHeadroomForAnOldProducer()throws Exception {
        var f=new Fixture(2); f.start();
        try(var executor=Executors.newSingleThreadExecutor()) {
            var pending=executor.submit(() -> f.listener.onBatch(List.of(row("a",0),row("b",1),row("a",2)),Optional.of(new SourcePosition("old-run"))));
            assertThat(f.blocked.await(3,TimeUnit.SECONDS)).isTrue();
            f.progress.updateAndGet(old -> {
                var nextCapture=new WorkloadClaimFence(CAPTURE.key(),OWNER,6,0,2);
                var nextPipeline=new WorkloadClaimFence(PIPELINE.key(),OWNER,3,9,2);
                var next=new DirectCaptureWindow(2,nextCapture,nextPipeline,null,0,0,null,null);
                return new DirectChannelProgress(CONTEXT,old.tables(),old.revision()+1,next,old.current(),old.cursor(),null);
            });
            assertThatThrownBy(() -> pending.get(3,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);assertThat(f.delivered).hasSize(2);
        }
    }
    private static Envelope row(String table,int value) { return Envelope.insert(1,table,Map.of("id",value),null); }
    @Test void aFailedDirectCloseCannotMakeTheSecondStopLookComplete() {
        var f=new Fixture(8);f.start();var pending=new IllegalStateException("original direct source is still ending");f.source.closeFailure=pending;
        assertThatThrownBy(f.subscription::close).isSameAs(pending);assertThatThrownBy(f.subscription::close).isSameAs(pending);
        assertThat(f.source.closed).hasValue(2);f.source.closeFailure=null;f.subscription.close();f.subscription.close();assertThat(f.source.closed).hasValue(3);
    }

    private static void assertUnavailable(Runnable action) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.DIRECT_CHANNEL_UNAVAILABLE));
    }
    /** Explicit confirmed control values isolate producer sequencing; native adapter transactions are tested separately. */
    @Test void aRequestedResumeOverridesTheRetainedConfirmedTokenUntilTheActualNewAnchor() {
        var f = new Fixture(2,true);
        assertThat(f.progress.get().cursor().sinkAcked().token()).isEqualTo("old-confirmed");
        try (var source = f.writer.start(f.port,CONFIG,CaptureStart.resume(new SourcePosition("requested")),new CaptureHealth())) {
            assertThat(f.progress.get().current().anchor()).isEqualTo("requested");
            assertThat(f.progress.get().cursor().sinkAcked().order()).isEqualTo(SourceOrder.snapshotRow(2));
            assertThat(f.progress.get().resumeOverride()).isNull();
        }
    }
    private static DirectChannelProgress stopped(DirectChannelContext context) {
        var cursor = new ConsumerOffset(context.consumerId(), Map.of(),
                new ChainPosition(SourceOrder.snapshotRow(1), "cut"), List.of(), null, 0, Map.of(),
                ConsumerProgressKind.DIRECT_SOURCE);
        var window = new DirectCaptureWindow(1, CAPTURE, PIPELINE, "cut", 0, 0, null, null);
        return new DirectChannelProgress(context, Set.of("a", "b"), 7, window, null, cursor, null);
    }

    @Test void retainedReaderHandsItsFirstBatchToTheNativeWriterOnlyAfterRelease() throws Exception {
        var f = new Fixture(8);
        var old = stopped(CONTEXT);
        f.progress.set(old);
        var observer = new RecordingCaptureObservation();
        var sources = new SrsStores(unused(SrsChainStore.class), unused(SrsModelStore.class),
                unused(SrsLogStore.class), unused(SrsConsumerStore.class));
        var scope = new CacheBusinessScope(SCOPE.clusterId(), SCOPE.bindingVersion(), SCOPE.cacheIncarnation());
        try (var unit = new NativeSrsCaptureRunUnit(scope, sources, unused(com.hazelcast.core.HazelcastInstance.class), observer);
                var executor = Executors.newSingleThreadExecutor();
                var readers = new RetainedDirectCaptures(Map.of("input", old))) {
            readers.open(CONFIG, f.port);
            var rows = List.of(row("a", 0), row("b", 1));
            var first = executor.submit(() -> f.listener.onBatch(rows, Optional.of(new SourcePosition("first"))));
            readers.awaitReady(Duration.ofSeconds(5));
            assertThat(f.progress.get()).isSameAs(old);
            var next = new DirectChannelProgress(CONTEXT, old.tables(), old.revision() + 1,
                    new DirectCaptureWindow(2, CAPTURE, PIPELINE, null, 0, 0, null, null), null, old.cursor(), null);
            f.progress.set(next);
            var run = unit.startDirect(CONFIG, next, f.store, CaptureStart.resume(new SourcePosition("cut")),
                    f.port, CaptureHandoff.of(f.delivered::add), 8, () -> {}, readers);
            assertThat(first.isDone()).isFalse();
            assertThat(f.progress.get()).isSameAs(next);
            assertThat(f.batches).isEmpty();
            assertThat(observer.events).isEmpty();
            assertThat(f.source.acknowledged).isEmpty();
            f.source.allowDurableAcknowledgements = true;
            readers.release();
            first.get(5, TimeUnit.SECONDS);
            f.listener.onBatch(List.of(row("a", 2)), Optional.of(new SourcePosition("second")));
            assertThat(f.port.opens).hasValue(1);
            assertThat(f.progress.get().current().anchor()).isEqualTo("cut");
            assertThat(f.batches).extracting(batch -> batch.boundary().token()).containsExactly("first", "second");
            assertThat(f.delivered).extracting(Envelope::src).containsExactly("a", "b", "a");
            assertThat(observer.events).startsWith(rows.getFirst(), rows.getLast());
            var failed = new IllegalStateException("reader ended");
            f.listener.onError(failed);
            assertThat(run.failure()).containsSame(failed);
            unit.stopSnapshot(run);
            assertThat(f.source.closed).hasValue(1);
        }
    }

    @Test void switchedReaderHandsOverItsPositionedHeartbeatOnTheCommittedAnchor() throws Exception {
        var f = new Fixture(8);
        var start = stopped(CONTEXT);
        var run = new AtomicReference<SourcePosition>();
        try (var executor = Executors.newSingleThreadExecutor();
                var readers = RetainedDirectCaptures.forVerifiedStarts(Map.of("input", start), (node, failure) -> {
                    throw new AssertionError(failure.cause());
                })) {
            readers.open(CONFIG, f.port);
            var heartbeat = new SourcePosition("positioned-heartbeat");
            var delivery = executor.submit(() -> f.listener.onBatch(List.of(), Optional.of(heartbeat)));
            readers.awaitReady(Duration.ofSeconds(5));
            readers.attach(start, f.port, CONFIG, CaptureStart.resume(new SourcePosition("cut")),
                    new CaptureStartedListener() {
                        @Override public void onStart(SourcePosition anchor) {
                            assertThat(anchor.token()).isEqualTo("cut");
                        }
                        @Override public void onBatch(List<Envelope> rows, Optional<SourcePosition> position) {
                            assertThat(rows).isEmpty();
                            run.set(position.orElseThrow());
                        }
                    });
            assertThat(delivery.isDone()).isFalse();
            assertThat(run).hasNullValue();
            readers.release();
            delivery.get(5, TimeUnit.SECONDS);
            assertThat(run).hasValue(heartbeat);
            assertThat(f.port.opens).hasValue(1);
        }
    }

    @Test void switchedReaderKeepsTheConnectorFailureBeforeItsFirstPosition() {
        var f = new Fixture(8);
        var cause = new IllegalStateException("connector rejected the cut");
        try (var readers = RetainedDirectCaptures.forVerifiedStarts(Map.of("input", stopped(CONTEXT)), (node, failure) -> {
            assertThat(node).isEqualTo("input");
            assertThat(failure.cause()).isSameAs(cause);
            return new TapstateException(IoError.SRS_TO_DIRECT_SOURCE_WINDOW_EXPIRED,
                    Map.of("pipeline", "flow", "source", "input", "node", node), cause);
        })) {
            readers.open(CONFIG, f.port);
            f.listener.onError(cause);
            assertThatThrownBy(() -> readers.awaitReady(Duration.ZERO))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.SRS_TO_DIRECT_SOURCE_WINDOW_EXPIRED))
                    .hasCause(cause);
            assertThat(f.batches).isEmpty();
            assertThat(f.source.acknowledged).isEmpty();
        }
        assertThat(f.source.closed).hasValue(1);
    }

    @Test void aVerifiedColdOpeningReturnsTheOriginalRetryCauseBeforeItsFirstPosition() {
        var f = new Fixture(8);
        var previous = stopped(CONTEXT);
        var window = new DirectCaptureWindow(previous.epoch() + 1, previous.current().captureFence(),
                previous.current().pipelineFence(), null, 0, 0, null, null);
        var opening = new DirectChannelProgress(CONTEXT, previous.tables(), previous.revision() + 1,
                window, null, previous.cursor(), null);
        var cause = new IllegalStateException("retryable source interruption");
        try (var readers = RetainedDirectCaptures.forVerifiedStarts(Map.of("input", opening),
                (node, failure) -> (RuntimeException) failure.cause())) {
            readers.open(CONFIG, f.port);
            readers.interruptOpening("input", new io.tapstate.core.common.FailureFact(cause));
            assertThatThrownBy(() -> readers.awaitReady(Duration.ofSeconds(5))).isSameAs(cause);
            assertThat(f.batches).isEmpty();
            assertThat(f.source.acknowledged).isEmpty();
        }
        assertThat(f.source.closed).hasValue(1);
    }

    @Test void firstDeliveryCannotEscapeIfAnotherReaderFailsAndCleanupCanRetry() throws Exception {
        var f = new Fixture(8);
        var peer = new Fixture(8);
        var other = new DirectChannelContext(SCOPE, "other", "peer", "capture");
        var config = CONFIG.at(new PipelineNode("flow", "peer"));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
                var readers = new RetainedDirectCaptures(Map.of("input", stopped(CONTEXT), "peer", stopped(other)))) {
            readers.open(CONFIG, f.port);
            readers.open(config, peer.port);
            var first = executor.submit(() -> f.listener.onBatch(List.of(row("a", 1)), Optional.of(new SourcePosition("first"))));
            var second = executor.submit(() -> peer.listener.onBatch(List.of(), Optional.of(new SourcePosition("heartbeat"))));
            readers.awaitReady(Duration.ofSeconds(5));
            peer.listener.onError(new IllegalStateException("log expired"));
            assertThatThrownBy(readers::release).isInstanceOf(TapstateException.class);
            for (var callback : List.of(first, second)) {
                assertThatThrownBy(() -> callback.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
            }
            f.source.closeFailure = new IllegalStateException("still ending");
            assertThatThrownBy(readers::close).isSameAs(f.source.closeFailure);
            f.source.closeFailure = null;
            assertThat(peer.source.closed).hasValue(1);
            assertThat(f.batches).isEmpty();
            assertThat(f.delivered).isEmpty();
        }
        assertThat(f.source.closed).hasValue(2);
        assertThat(peer.source.closed).hasValue(1);
    }

    @Test void anEchoedAnchorOrUnpositionedRowsCannotProveAResume() {
        for (boolean quiet : List.of(true, false)) {
            var f = new Fixture(8);
            try (var readers = new RetainedDirectCaptures(Map.of("input", stopped(CONTEXT)))) {
                readers.open(CONFIG, f.port);
                if (!quiet) assertThatThrownBy(() -> f.listener.onBatch(List.of(row("a", 1)), Optional.empty()))
                        .isInstanceOf(TapstateException.class);
                var failure = catchThrowableOfType(TapstateException.class, () -> readers.awaitReady(Duration.ZERO));
                assertThat(failure.code()).isEqualTo(quiet ? CaptureError.RETAINED_READER_TIMEOUT
                        : CaptureError.RECOVERY_PROGRESS_UNPROVEN);
                if (quiet) assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                        Map.of("pipeline", "flow", "source", "input", "seconds", 0L));
                assertThatThrownBy(readers::release).isSameAs(failure);
            }
            assertThat(f.source.closed).hasValue(1);
        }
    }

    @Test void aRejectedFinalAnchorKeepsAllPrivateBatchesBehindTheSameBarrier() throws Exception {
        var other = new DirectChannelContext(SCOPE, "other", "peer", "capture");
        var states = new LinkedHashMap<String, DirectChannelProgress>();
        states.put("input", stopped(CONTEXT));
        states.put("peer", stopped(other));
        var ports = List.of(new Fixture(8), new Fixture(8));
        var callbacks = new ArrayList<Future<?>>();
        var anchors = new ArrayList<String>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
                var readers = new RetainedDirectCaptures(states)) {
            for (var f : ports) {
                var id = f == ports.getFirst() ? "input" : "peer";
                readers.open(CONFIG.at(new PipelineNode("flow", id)), f.port);
                callbacks.add(executor.submit(() -> f.listener.onBatch(List.of(row("a", 0)),
                        Optional.of(new SourcePosition("next")))));
            }
            readers.awaitReady(Duration.ofSeconds(5));
            for (var f : ports) {
                var id = f == ports.getFirst() ? "input" : "peer";
                var old = states.get(id);
                var next = new DirectChannelProgress(old.context(), old.tables(), old.revision() + 1,
                        new DirectCaptureWindow(2, CAPTURE, PIPELINE, null, 0, 0, null, null), null, old.cursor(), null);
                readers.attach(next, f.port, CONFIG.at(new PipelineNode("flow", id)),
                        CaptureStart.resume(new SourcePosition("cut")), new CaptureStartedListener() {
                            @Override public void onStart(SourcePosition anchor) {
                                anchors.add(id);
                                if (id.equals("peer")) throw new IllegalStateException("owner retired");
                            }
                            @Override public void onBatch(List<Envelope> rows, Optional<SourcePosition> token) {
                                throw new AssertionError("unverified delivery");
                            }
                        });
            }
            assertThatThrownBy(readers::release).hasMessage("owner retired");
            assertThat(anchors).containsExactly("input", "peer");
            for (var callback : callbacks) {
                assertThatThrownBy(() -> callback.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
            }
        }
        for (var f : ports) assertThat(f.source.closed).hasValue(1);
    }

    private static final class Fixture {
        final Store store=new Store(); final Port port=new Port(); final Source source=new Source();
        final AtomicBoolean active=new AtomicBoolean(true),refuseBatch=new AtomicBoolean();
        final List<Envelope> delivered=new CopyOnWriteArrayList<>(); final List<DirectBatch> batches=new CopyOnWriteArrayList<>();
        final CountDownLatch blocked=new CountDownLatch(1); final AtomicReference<DirectChannelProgress> progress;
        final DirectCaptureWriter writer; final int capacity; CaptureStartedListener listener; Subscription subscription;
        volatile Runnable afterReceipt=() -> {}; volatile boolean acknowledgeEveryRow,acknowledgeOnlyA; volatile int expectedBlockedAfter;
        Fixture(int capacity) { this(capacity,false); }
        Fixture(int capacity,boolean override) {
            this.capacity=capacity; expectedBlockedAfter=capacity;
            var cursor=new ConsumerOffset(CONTEXT.consumerId(),Map.of(),null,List.of(),null,0,Map.of(),ConsumerProgressKind.DIRECT_SOURCE);
            var window=new DirectCaptureWindow(1,CAPTURE,PIPELINE,null,0,0,null,null);
            if (override) {
                cursor = new ConsumerOffset(CONTEXT.consumerId(),Map.of(),new ChainPosition(SourceOrder.snapshotRow(1),"old-confirmed"),List.of(),null,0,Map.of(),ConsumerProgressKind.DIRECT_SOURCE);
                window = new DirectCaptureWindow(2,CAPTURE,PIPELINE,null,0,0,null,null);
            }
            progress=new AtomicReference<>(new DirectChannelProgress(CONTEXT,Set.of("a","b"),0,window,null,cursor,null,
                    override?new SourceResumeOverride("requested",1,java.time.Instant.EPOCH):null));
            writer=new DirectCaptureWriter(progress.get(),CAPTURE,PIPELINE,store,event -> {
                if(event.position().token()!=null)assertThat(batches).isNotEmpty();
                delivered.add(event);if(acknowledgeEveryRow || acknowledgeOnlyA && event.src().equals("a"))acknowledge(event);
            },capacity,() -> {if(!active.get())throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);});
        }
        void start() { subscription=writer.start(port,CONFIG,CaptureStart.present(),new CaptureHealth()); }
        void acknowledge(Envelope event) {
            progress.updateAndGet(old -> {
                var cursor=old.cursor(); var byTable=new HashMap<>(cursor.sinkAckedByTable());byTable.put(event.src(),event.position());
                var updated=new ConsumerOffset(cursor.pipelineId(),Map.of(),cursor.sinkAcked(),List.of(),null,0,byTable,ConsumerProgressKind.DIRECT_SOURCE);
                return new DirectChannelProgress(CONTEXT,old.tables(),old.revision()+1,old.current(),null,updated,null);
            });
        }
        private final class Store implements DirectChannelStore {
            public DirectChannelStore guardedBy(Runnable guard) { return this; }
            public DirectChannelProgress load(DirectChannelContext context) {
                assertThat(context).isEqualTo(CONTEXT);if(delivered.size()>=expectedBlockedAfter)blocked.countDown();return progress.get();
            }
            public boolean confirmAnchor(DirectChannelContext context,long epoch,String token,java.time.Instant initialStartAt,WorkloadClaimFence capture,WorkloadClaimFence pipeline) {
                assertThat(context).isEqualTo(CONTEXT);assertThat(epoch).isEqualTo(progress.get().epoch());assertThat(capture).isEqualTo(CAPTURE);assertThat(pipeline).isEqualTo(PIPELINE);
                var old=progress.get();var anchored=new DirectCaptureWindow(epoch,CAPTURE,PIPELINE,token,0,0,null,null);
                var next=new ConsumerOffset(CONTEXT.consumerId(),Map.of(),new ChainPosition(SourceOrder.snapshotRow(epoch),token),List.of(),null,0,Map.of(),ConsumerProgressKind.DIRECT_SOURCE);
                progress.set(new DirectChannelProgress(CONTEXT,old.tables(),old.revision()+1,anchored,null,next,null));return true;
            }
            public boolean recordBatch(DirectBatch batch,long expected,WorkloadClaimFence capture,WorkloadClaimFence pipeline) {
                assertThat(capture).isEqualTo(CAPTURE);assertThat(pipeline).isEqualTo(PIPELINE);if(refuseBatch.get())return false;
                var old=progress.get();assertThat(expected).isEqualTo(old.current().recordedThrough());assertThat(batch.ordinal()).isEqualTo(expected+1);
                batches.add(batch);var next=new DirectCaptureWindow(old.epoch(),CAPTURE,PIPELINE,old.current().anchor(),batch.ordinal(),0,batch.boundary(),"b".repeat(64));
                progress.set(new DirectChannelProgress(CONTEXT,old.tables(),old.revision()+1,next,null,old.cursor(),null));afterReceipt.run();return true;
            }
            public List<DirectBatch> pending(DirectChannelContext context,long epoch) { throw new AssertionError("producer does not adopt old batches"); }
            public OptionalLong beginCapture(DirectChannelContext context,long revision,long epoch,WorkloadClaimFence capture,WorkloadClaimFence pipeline) { throw new AssertionError("coordinator opens the epoch"); }
            public boolean pinSnapshot(DirectChannelContext context,long revision,long epoch,String token,WorkloadClaimFence pipeline) { throw new AssertionError("snapshot preparation owns its pin"); }
            public boolean beginWriterRun(DirectChannelContext context,long epoch,String run,Map<String,List<String>> expected,WorkloadClaimFence pipeline) { throw new AssertionError("the compiled writer roster owns this command"); }
            public boolean advanceWriter(DirectChannelContext context,long epoch,String run,String table,String writer,WriterProgress report,WorkloadClaimFence pipeline) { throw new AssertionError("producer cannot acknowledge its own rows"); }
        }
        private final class Port implements CapturePort {
            final AtomicInteger opens=new AtomicInteger();
            public Subscription cdc(CaptureConfig config,CaptureStart start,CaptureListener target) {
                opens.incrementAndGet();listener=(CaptureStartedListener)target;listener.onStart(start instanceof CaptureStart.Resume resume?resume.position():new SourcePosition("start"));return source;
            }
            public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError("tail cannot read a new snapshot"); }
            public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError("tail cannot probe another context"); }
            public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError("actual host preparation owns discovery"); }
        }
        private static final class Source implements Subscription {
            final AtomicInteger closed=new AtomicInteger();volatile RuntimeException closeFailure;
            boolean allowDurableAcknowledgements;
            final List<String> acknowledged = new CopyOnWriteArrayList<>();
            public void acknowledge(SourcePosition position) {
                if (!allowDurableAcknowledgements) throw new AssertionError("producer does not acknowledge its own delivery");
                acknowledged.add(position.token());
            }
            public void close() { closed.incrementAndGet();if(closeFailure!=null)throw closeFailure; }
        }
    }
}
