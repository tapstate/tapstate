package io.tapstate.runtime.srs;

import com.hazelcast.config.*;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.*;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import static org.assertj.core.api.Assertions.*;

class SrsCaptureWriterTest {
    private static HazelcastInstance member;
    private static final DispatchLog SHARED_LOG = new DispatchLog();
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 1, "cache");
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), new WorkloadOwner("node", "boot"), 4, 0, 1);
    @BeforeAll static void startMember() {
        var config = new Config().setClusterName("native-producer-" + UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled", "false"); config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.operation.thread.count", "2"); config.setProperty("hazelcast.operation.generic.thread.count", "2");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.getSerializationConfig().addSerializerConfig(new SerializerConfig().setTypeClass(SrsItem.class).setImplementation(new SrsItemSerializer()));
        config.addRingBufferConfig(new RingbufferConfig("srs.*").setCapacity(2).setBackupCount(0).setInMemoryFormat(InMemoryFormat.OBJECT)
                .setRingbufferStoreConfig(new RingbufferStoreConfig().setEnabled(true).setFactoryImplementation(new SrsLogRingbufferStoreFactory(SHARED_LOG))));
        member = Hazelcast.newHazelcastInstance(config);
    }
    @AfterAll static void stopMember() { if (member != null) member.shutdown(); }
    /** Delivers each batch the way a source does, then waits until it is written, raising its failure as the next delivery would. */
    private static CaptureListener delivering(SrsCaptureWriter writer, CaptureListener source) {
        return new CaptureListener() {
            @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                source.onBatch(events, position);
                writer.awaitHandedOff();
            }
            @Override public void onError(Throwable error) { source.onError(error); }
            @Override public void onFailure(FailureFact failure) { source.onFailure(failure); }
        };
    }
    private static SourceTable table(String name) { return new SourceTable(name, List.of(new SourceField("id", "int")), List.of("id"), List.of(), 99L); }
    private static void code(Throwable error, IoError code) { assertThat(error).isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(code)); }

    @Test void incompleteFirstMetadataCannotPublishTheEpochOrItsModels() {
        var f = new Fixture();
        var attempted = new AtomicBoolean();
        try (var writer = f.firstWriter(() -> {
            attempted.set(true);
            return f.firstEpoch(1, f.chain, "capture", f.actual.keySet(), null);
        })) {
            assertThatThrownBy(() -> writer.prepare(Map.of("orders", f.actual.get("orders"))))
                    .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThat(attempted).isFalse();
            assertThatThrownBy(writer::opened).satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThat(f.published).isEmpty();
            assertThat(f.saved).isEmpty();
        }
    }

    @Test void completeFirstMetadataUsesOneCommittedEpochForAllModels() {
        var f = new Fixture();
        var receipt = f.firstEpoch(1, f.chain, "capture", f.actual.keySet(), null);
        var attempted = new AtomicBoolean();
        try (var writer = f.firstWriter(() -> {
            assertThat(attempted.getAndSet(true)).isFalse();
            return receipt;
        })) {
            writer.prepare(f.actual);
            writer.prepare(f.actual);
            assertThat(attempted).isTrue();
            assertThat(writer.opened()).isEqualTo(receipt);
            assertThat(f.published.keySet()).hasSize(f.actual.size())
                    .allSatisfy(key -> assertThat(key.captureEpoch()).isOne());
            assertThat(f.saved).isEmpty();
        }
    }

    private enum UnprovenFirstEpoch { EPOCH, CHAIN, CAPTURE, SELECTION, RESUME_TOKEN }

    @ParameterizedTest @EnumSource(UnprovenFirstEpoch.class)
    void firstMetadataCannotUseAnUnprovenEpochReceipt(UnprovenFirstEpoch mismatch) {
        var f = new Fixture();
        var selection = f.actual.keySet();
        var receipt = switch (mismatch) {
            case EPOCH -> f.firstEpoch(2, f.chain, "capture", selection, null);
            case CHAIN -> f.firstEpoch(1, "another-chain", "capture", selection, null);
            case CAPTURE -> f.firstEpoch(1, f.chain, "another-capture", selection, null);
            case SELECTION -> f.firstEpoch(1, f.chain, "capture", Set.of("orders"), null);
            case RESUME_TOKEN -> f.firstEpoch(1, f.chain, "capture", selection,
                    new SourceResumeOverride("cut", 0, Instant.EPOCH));
        };
        try (var writer = f.firstWriter(() -> receipt)) {
            assertThatThrownBy(() -> writer.prepare(f.actual))
                    .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThatThrownBy(writer::opened).satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThat(f.published).isEmpty();
            assertThat(f.saved).isEmpty();
        }
    }

    @Test void aCapabilityDeclarationUsesTheWholeWriterSelectionAndPrecedesSourcePublication() {
        var f = new Fixture();
        var writer = f.writer();
        var probes = new java.util.concurrent.atomic.AtomicInteger();
        var full = new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.FULL);
        var expected = Map.of(Op.UPDATE, full);
        f.capabilityProbe = (config, start) -> {
            assertThat(config.streams()).containsExactlyInAnyOrder("orders", "quiet");
            assertThat(start).isEqualTo(CaptureStart.earliest());
            assertThat(f.published).isEmpty();
            probes.incrementAndGet();
            return Map.of("orders", expected, "unselected", expected);
        };
        f.beforeSourceStart = () -> {
            assertThat(f.log.declarations).containsExactlyInAnyOrder(
                    new CapabilityDeclaration(f.ring("orders"), 2, FENCE, expected),
                    new CapabilityDeclaration(f.ring("quiet"), 2, FENCE, Map.of()));
            assertThat(f.saved).isEmpty();
        };
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(),
                CaptureStart.earliest(), new CaptureHealth())) {
            writer.prepare(f.actual);
            assertThat(probes).hasValue(1);
            assertThat(f.log.declarations).hasSize(2);
        }
    }

    @Test void firstWriterDeclarationsWaitForTheCommittedEpochAndCompleteModels() {
        var f = new Fixture();
        f.actual.keySet().forEach(table -> SHARED_LOG.stores.put(f.ring(table), f.log));
        var receipt = f.firstEpoch(1, f.chain, "capture", f.actual.keySet(), null);
        var committed = new AtomicBoolean();
        var writer = f.firstWriter(() -> {
            assertThat(f.log.declarations).isEmpty();
            committed.set(true);
            return receipt;
        });
        f.capabilityProbe = (config, start) -> {
            assertThat(committed).isFalse();
            return Map.of();
        };
        f.beforeSourceStart = () -> {
            assertThat(committed).isTrue();
            assertThat(f.published).hasSize(2);
            assertThat(f.log.declarations).hasSize(2).allSatisfy(declaration -> {
                assertThat(declaration.epoch()).isOne();
                assertThat(declaration.fence()).isEqualTo(FENCE);
                assertThat(declaration.evidence()).isEmpty();
            });
        };
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(),
                CaptureStart.present(), new CaptureHealth())) {
            assertThat(writer.opened()).isEqualTo(receipt);
        }
    }

    @Test void aTimedOutProbeCannotPublishItsLaterResultIntoTheRunningWriter() throws Exception {
        var f = new Fixture();
        var writer = f.writer();
        var ended = new CountDownLatch(1);
        f.capabilityProbe = (config, start) -> {
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                ended.countDown();
            }
            var full = new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.FULL);
            return Map.of("orders", Map.of(Op.UPDATE, full));
        };
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(),
                CaptureStart.present(), new CaptureHealth())) {
            assertThat(ended.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(f.log.declarations).hasSize(2)
                    .allSatisfy(declaration -> assertThat(declaration.evidence()).isEmpty());
        }
    }

    private static SrsFreshFullPreparation failedPublication(SrsCaptureWriter writer, RuntimeException failure, boolean beforeCommit) {
        return new SrsFreshFullPreparation() {
            @Override public SrsChainState originalChain() { return writer.opened(); }
            @Override public boolean publicationExcluded() { return beforeCommit; }
            @Override public SrsFreshFullReceipt publish(long epoch, String position, Map<String, SourceTable> actual, Instant at) {
                throw failure;
            }
        };
    }

    @Test void anOldEpochReadCannotDisproveAnOutstandingCommit() {
        var f = new Fixture();
        var writer = f.writer();
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            var changed = new HashMap<>(f.actual);
            changed.put("orders", new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of()));
            var lost = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "commit outcome unknown"), null);
            assertThatThrownBy(() -> writer.replace(failedPublication(writer, lost, false), 3, "cut", changed, Instant.EPOCH)).isSameAs(lost);
            assertThat(f.chains.load(f.chain).orElseThrow().epoch()).isEqualTo(2);
            assertThat(writer.superseded()).isTrue();
            assertThatThrownBy(() -> source.acknowledge(new SourcePosition("after-cut")))
                    .satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
            f.opened = f.firstEpoch(3, f.chain, "capture", f.actual.keySet(), null);
            f.saved.clear();
            assertThatThrownBy(() -> callback.get().onBatch(List.of(), Optional.of(new SourcePosition("late"))))
                    .satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        }
    }

    @Test void anUncertainReplacementFencesTheWriterWhenItsEpochCannotBeReadBack() {
        var f = new Fixture();
        var writer = f.writer();
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            var changed = new HashMap<>(f.actual);
            changed.put("orders", new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of()));
            var lost = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "lost response"), null);
            var publication = failedPublication(writer, lost, false);
            assertThatThrownBy(() -> writer.replace(publication, 4, "cut", changed, Instant.EPOCH))
                    .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThatThrownBy(() -> writer.replace(publication, 3, "cut", Map.of("orders", changed.get("orders")), Instant.EPOCH))
                    .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThatThrownBy(() -> writer.replace(publication, 3, "cut", f.actual, Instant.EPOCH))
                    .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThat(f.loadCalls).isZero();
            f.readFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "epoch read unavailable"), null);
            assertThatThrownBy(() -> writer.replace(publication, 3, "cut", changed, Instant.EPOCH))
                    .isSameAs(lost).hasSuppressedException(f.readFailure);
            assertThat(writer.superseded()).isTrue();
            assertThatThrownBy(() -> callback.get().onBatch(List.of(Envelope.insert(2, "orders", Map.of("id", 2), null)),
                    Optional.of(new SourcePosition("late")))).satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        }
    }

    @Test void aRefusedReplacementKeepsTheSameWriterAppendingAndCheckpointing() {
        var f = new Fixture();
        var writer = f.writer();
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            var changed = new HashMap<>(f.actual);
            changed.put("orders", new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of()));
            assertThat(writer.differsFrom(f.actual)).isFalse();
            assertThat(writer.differsFrom(changed)).isTrue();
            var refusal = new TapstateException(IoError.SRS_FULL_PREPARATION_UNPROVEN, Map.of("chain", "test"), null);
            var lost = failedPublication(writer, refusal, true);
            assertThatThrownBy(() -> writer.replace(lost, 3, "new-cut", changed, Instant.EPOCH)).isSameAs(refusal);
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)),
                    Optional.of(new SourcePosition("still-live")));
            writer.flushCheckpoint();
            assertThat(f.saved.getLast().position()).isEqualTo(new ChainPosition(new SourceOrder(2, 1), "still-live"));
            assertThat(writer.superseded()).isFalse();
            // A lost reply after an epoch change must fence the old writer instead.
            f.opened = f.firstEpoch(3, f.chain, "capture", f.actual.keySet(), null);
            f.saved.clear();
            assertThatThrownBy(() -> writer.replace(lost, 3, "new-cut", changed, Instant.EPOCH)).isSameAs(refusal);
            assertThat(writer.superseded()).isTrue();
            assertThatThrownBy(() -> callback.get().onBatch(List.of(Envelope.insert(2, "orders", Map.of("id", 2), null)),
                    Optional.of(new SourcePosition("late")))).satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
            assertThat(f.saved).isEmpty();
        }
    }

    @Test void actualModelsPrecedeEventsAndCheckpointIncludesQuietTablesAndActualPerTableSequences() {
        var f = new Fixture(); var writer = f.writer(); var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            var initial = f.saved.getFirst();
            assertThat(initial.position()).isEqualTo(new ChainPosition(SourceOrder.snapshotRow(2), "seam"));
            assertThat(initial.tables()).hasSize(2).allSatisfy((name, at) -> { assertThat(at.model().captureEpoch()).isEqualTo(2); assertThat(at.sequence()).isEqualTo(-1); });
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null),
                    Envelope.insert(2, "orders", Map.of("id", 2), null)), Optional.of(new SourcePosition("batch-1")));
            callback.get().onBatch(List.of(Envelope.insert(3, "quiet", Map.of("id", 3), null)), Optional.of(new SourcePosition("batch-2")));
            var last = f.saved.getLast();
            assertThat(last.position()).isEqualTo(new ChainPosition(new SourceOrder(2, 2), "batch-2"));
            assertThat(last.tables().get("orders").sequence()).isEqualTo(1); assertThat(last.tables().get("quiet").sequence()).isZero();
            assertThat(f.log.rows.values()).hasSize(2).allSatisfy(rows -> assertThat(rows.values()).isNotEmpty().allSatisfy(row -> {
                assertThat(row.schemaVer()).isZero(); assertThat(row.epoch()).isEqualTo(2); assertThat(row.captureFence()).isEqualTo(FENCE);
            }));
            assertThat(f.published).hasSize(2).allSatisfy((key, model) -> assertThat(model.table().approximateRowCount()).isNull());
        }
        assertThat(f.loadCalls).isZero();
    }
    @Test void aSnapshotPublishesOnlyItsOwedSubsetBeforeTheCdcSessionPublishesTheCompleteSelection() {
        var f = new Fixture(); var writer = f.writer();
        writer.prepareSnapshotTables(Map.of("orders", f.actual.get("orders")));
        assertThat(f.published).hasSize(1).allSatisfy((key,model) -> assertThat(key.table()).isEqualTo("orders"));
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer,callback,true),f.config(),CaptureStart.present(),new CaptureHealth())) {
            assertThat(f.published).hasSize(2);
            callback.get().onBatch(List.of(Envelope.insert(1,"quiet",Map.of("id",1),null)),Optional.of(new SourcePosition("next")));
            assertThat(f.saved.getLast().tables().get("quiet").sequence()).isZero();
        }
    }
    @Test void aSnapshotSubsetCannotPublishAnUnservedTableOrReplaceAnAlreadyHeldShape() {
        var f = new Fixture(); var writer = f.writer();
        assertThatThrownBy(() -> writer.prepareSnapshotTables(Map.of("other",table("other"))))
                .satisfies(error -> code(error,IoError.SRS_CHECKPOINT_UNPROVEN));
        assertThat(f.published).isEmpty();
        writer.prepareSnapshotTables(Map.of("orders",f.actual.get("orders")));
        var held = Map.copyOf(f.published);
        assertThatThrownBy(() -> writer.prepareSnapshotTables(Map.of("orders",new SourceTable("orders",List.of(new SourceField("changed","string")),List.of(),List.of()))))
                .satisfies(error -> code(error,IoError.SRS_MODEL_UNAVAILABLE));
        assertThat(f.published).isEqualTo(held); writer.close();
    }
    @Test void snapshotReceiptCannotReplaceTheCdcSessionsOwnMetadataPreparation() {
        var f = new Fixture(); var writer = f.writer(); writer.prepareSnapshotTables(f.actual);
        assertThatThrownBy(() -> writer.start(f.port(writer, new AtomicReference<>(), false), f.config(), CaptureStart.present(), new CaptureHealth()))
                .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
        assertThat(f.saved).isEmpty(); assertThat(f.log.rows).isEmpty();
    }
    @Test void oneUnprovedDdlRefusesTheWholeBatchBeforeAnyEarlierRowOrCheckpoint() {
        var f = new Fixture(); var writer = f.writer(); var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            assertThatThrownBy(() -> callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null),
                    Envelope.ddl(2, "quiet", Map.of("origin", "alter table"))), Optional.of(new SourcePosition("unsafe"))))
                    .satisfies(error -> code(error, IoError.SRS_MODEL_UNAVAILABLE));
            assertThat(f.log.rows).isEmpty(); assertThat(f.saved).hasSize(1);
            assertThatThrownBy(() -> callback.get().onBatch(List.of(), Optional.of(new SourcePosition("late"))))
                    .satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        }
    }

    @Test void aMissingSourceTimeRejectsTheWholeBatchBeforeAnyTableIsAppended() {
        var f = new Fixture();
        var writer = f.writer();
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            var failure = catchThrowableOfType(TapstateException.class, () -> callback.get().onBatch(List.of(
                    Envelope.insert(1, "orders", Map.of("id", 1), null),
                    Envelope.delete(0, "quiet", Map.of("id", 2), null)), Optional.of(new SourcePosition("rejected"))));
            assertThat(failure.code()).isEqualTo(CaptureError.SRS_EVENT_TIME_UNAVAILABLE);
            assertThat(failure.args()).containsEntry("chain", f.opened.miningChainId()).containsEntry("table", "quiet");
            assertThat(f.log.rows).isEmpty();
            assertThat(f.saved).singleElement().satisfies(point -> assertThat(point.position().token()).isEqualTo("seam"));
        }
    }
    @Test void batchedCheckpointFlushKeepsTheLatestTokenAndAllConfirmedTables() {
        var f = new Fixture();
        var writer = f.writer(true);
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)),
                    Optional.of(new SourcePosition("batch-1")));
            callback.get().onBatch(List.of(Envelope.insert(2, "quiet", Map.of("id", 2), null)),
                    Optional.of(new SourcePosition("batch-2")));
            assertThat(f.log.largestSequence(f.ring("orders"))).isZero();
            assertThat(f.log.largestSequence(f.ring("quiet"))).isZero();
            assertThat(f.saved).singleElement().satisfies(point -> assertThat(point.position().token()).isEqualTo("seam"));

            writer.flushCheckpoint();
            writer.flushCheckpoint();
            assertThat(f.saved).hasSize(2);
            var checkpoint = f.saved.getLast();
            assertThat(checkpoint.position()).isEqualTo(new ChainPosition(new SourceOrder(2, 2), "batch-2"));
            assertThat(checkpoint.tables()).hasSize(2).allSatisfy((table, at) -> assertThat(at.sequence()).isZero());
        }
    }

    @Test void batchedCheckpointCannotFlushAfterItsCaptureLosesAuthority() {
        var f = new Fixture();
        var writer = f.writer(true);
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)),
                    Optional.of(new SourcePosition("pending")));
            f.active.set(false);
            assertThatThrownBy(writer::flushCheckpoint).satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
            assertThat(f.saved).singleElement().satisfies(point -> assertThat(point.position().token()).isEqualTo("seam"));
        }
    }

    @Test void aFailedIndexWriteKeepsThePreviousCheckpointAndTheFullBatchForRetry() {
        var f = new Fixture();
        var writer = f.writer(true, INDEXED);
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("first")));
            callback.get().onBatch(List.of(Envelope.insert(2, "quiet", Map.of("id", 2), null)), Optional.of(new SourcePosition("second")));
            assertThat(f.log.largestSequence(f.ring("orders"))).isZero();
            assertThat(f.log.largestSequence(f.ring("quiet"))).isZero();
            f.failIndex = true;
            assertThatThrownBy(writer::flushCheckpoint).isInstanceOf(IllegalStateException.class);
            assertThat(f.saved).extracting(point -> point.position().token()).containsExactly("seam");
            f.failIndex = false;
            writer.flushCheckpoint();
            assertThat(f.saved.getLast().position().token()).isEqualTo("second");
            assertThat(f.indexed).extracting(point -> point.position().token()).containsExactly("seam", "first", "second");
            assertThat(f.indexed.get(1).tables().get("quiet").sequence()).isEqualTo(-1);
            assertThat(f.indexed.get(2).tables().get("quiet").sequence()).isZero();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 129})
    void checkpointBurstsPreserveEveryCoveredToken(int groupSize) {
        var f = new Fixture();
        var writer = f.writer(true, INDEXED);
        var callback = new AtomicReference<CaptureListener>();
        var expected = new ArrayList<>(List.of("seam"));
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            for (int i = 1; i <= 129; i++) {
                expected.add("token-" + i);
                callback.get().onBatch(List.of(Envelope.insert(i, "orders", Map.of("id", i), null)),
                        Optional.of(new SourcePosition("token-" + i)));
                if (i % groupSize == 0) writer.flushCheckpoint();
                if (i == 128) assertThat(f.saved.getLast().position().token()).isEqualTo("token-128");
            }
            writer.flushCheckpoint();
            assertThat(f.indexed).extracting(point -> point.position().token()).containsExactlyElementsOf(expected);
        }
    }

    @Test void aLargeTokenFlushesTheEarlierGroupWithoutMovingItsFrontier() {
        var f = new Fixture();
        var writer = f.writer(true, INDEXED);
        var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            for (int i = 1; i <= 2; i++)
                callback.get().onBatch(List.of(Envelope.insert(i, "orders", Map.of("id", i), null)),
                        Optional.of(new SourcePosition("x".repeat(750_000) + i)));
            assertThat(f.saved.getLast().tables().get("orders").sequence()).isZero();
            writer.flushCheckpoint();
            assertThat(f.indexed).hasSize(3);
            assertThat(f.saved.getLast().tables().get("orders").sequence()).isOne();
        }
    }

    private static final SrsBatchCheckpointStore INDEXED = new SrsBatchCheckpointStore() {
        @Override public void index(String chain, WorkloadClaimFence fence, List<SrsCaptureCheckpoint> batches,
                SrsCaptureCheckpoint coveredBy, Instant committedAt) {
            throw new AssertionError("evidence cannot follow the checkpoint in a separate transaction");
        }
        @Override public Optional<Map<String, Long>> exact(String chain, String captureId, String token, Set<String> tables) {
            throw new AssertionError();
        }
    };

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void oneStalledChainCannotDelayAnotherChainsDurableAcknowledgement(boolean stallAckRead) throws Exception {
        var a = new Fixture();
        var b = new Fixture();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var acknowledged = new CountDownLatch(1);
        var chains = (SrsChainStore) java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SrsChainStore.class}, (proxy, method, args) -> {
                    if (method.getName().equals("guardedBy")) return proxy;
                    var fixture = a.chain.equals(args[0]) ? a : b;
                    boolean block = stallAckRead ? method.getName().equals("load") && a.saved.size() == 2
                            : method.getName().equals("checkpointWithIndex") && Long.valueOf(1).equals(args[1]);
                    if (fixture == a && block) {
                        entered.countDown();
                        if (!release.await(15, TimeUnit.SECONDS)) throw new AssertionError("release timeout");
                    }
                    return invoke(fixture.chains, method, args);
                });
        b.ack = token -> { if (token.equals("second")) acknowledged.countDown(); };
        var stores = new SrsStores(chains, a.models, SHARED_LOG, unusedConsumers, INDEXED);
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, stores, member)) {
            try {
                for (var f : List.of(a, b)) {
                    f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
                    var callback = new AtomicReference<CaptureListener>();
                    var opened = new AtomicReference<SrsCaptureWriter>();
                    unit.startTail(SCOPE, f.opened, FENCE, f.config(), CaptureStart.present(), writer -> {
                        opened.set(writer);
                        return f.port(writer, callback, true);
                    }, () -> {});
                    if (stallAckRead && f == b) assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                    callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)),
                            Optional.of(new SourcePosition(f == a ? "first" : "second")));
                    if (stallAckRead) opened.get().flushCheckpoint();
                }
                assertThat(entered.await(15, TimeUnit.SECONDS)).isTrue();
                assertThat(acknowledged.await(8, TimeUnit.SECONDS)).as("B acknowledged while A stalled").isTrue();
                assertThat(a.saved).hasSize(stallAckRead ? 2 : 1);
                assertThat(b.indexed.getLast().position().token()).isEqualTo("second");
            } finally { release.countDown(); }
        }
    }

    @Test void rejectedReplicaSubmissionRemovesOnlyItsOwnRegistration() {
        var rejected = new IllegalStateException("submission rejected");
        var jet = java.lang.reflect.Proxy.newProxyInstance(member.getClass().getClassLoader(),
                new Class<?>[]{com.hazelcast.jet.JetService.class}, (proxy, method, args) -> {
                    if ("newJob".equals(method.getName())) throw rejected;
                    return invoke(member.getJet(), method, args);
                });
        var rejecting = (HazelcastInstance) java.lang.reflect.Proxy.newProxyInstance(member.getClass().getClassLoader(),
                new Class<?>[]{HazelcastInstance.class}, (proxy, method, args) ->
                        "getJet".equals(method.getName()) ? jet : invoke(member, method, args));
        var before = replicaRegistrations();
        assertThatThrownBy(() -> SrsReplicaJob.submit(rejecting, Map.of("orders", () -> {
            throw new AssertionError("rejected factory ran");
        }))).isSameAs(rejected);
        assertThat(replicaRegistrations()).containsExactlyInAnyOrderElementsOf(before);
    }

    private static List<String> replicaRegistrations() {
        return member.getUserContext().keySet().stream().filter(key -> key.startsWith("tapstate.srs.replica.")).toList();
    }

    @Test void aPhysicalLogReadBackAfterLostSubmissionHasOneNamedJobAndItsOriginalWriter() {
        var f = new Fixture();
        f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var callback = new AtomicReference<CaptureListener>();
        var lost = new AtomicBoolean();
        var submittingMember = dropFirstSubmissionResponse(member, lost);
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member)) {
            var job = SrsLogJob.submit(submittingMember, f.chain, () -> unit.startTail(SCOPE, f.opened, FENCE, f.config(),
                    CaptureStart.present(), writer -> f.port(writer, callback, true), () -> {}));
            try {
                job.opened();
                assertThat(lost).isTrue();
                assertThat(member.getJet().getJob(job.job().getName()).getId()).isEqualTo(job.job().getId());
                assertThatThrownBy(() -> SrsLogJob.submit(member, f.chain, () -> {
                    throw new AssertionError("duplicate log opened");
                })).isInstanceOf(TapstateException.class);
                callback.get().onBatch(List.of(Envelope.insert(42, "orders", Map.of("id", 1), null)),
                        Optional.of(new SourcePosition("log-batch")));
                job.opened().finishCheckpointing();
                assertThat(f.saved.getLast().position().token()).isEqualTo("log-batch");
                assertThat(f.log.load(f.ring("orders"), 0)).isPresent();
            } finally {
                job.stop();
            }
            assertThat(job.job().getFuture().isDone()).isTrue();
        }
    }

    private static HazelcastInstance dropFirstSubmissionResponse(HazelcastInstance member, AtomicBoolean lost) {
        var jet = member.getJet();
        var dropping = java.lang.reflect.Proxy.newProxyInstance(jet.getClass().getClassLoader(),
                new Class<?>[]{com.hazelcast.jet.JetService.class}, (proxy, method, args) -> {
                    Object result = invoke(jet, method, args);
                    if ("newJobIfAbsent".equals(method.getName()) && lost.compareAndSet(false, true)) {
                        throw new IllegalStateException("the test discarded the successful submission response");
                    }
                    return result;
                });
        return (HazelcastInstance) java.lang.reflect.Proxy.newProxyInstance(member.getClass().getClassLoader(),
                new Class<?>[]{HazelcastInstance.class}, (proxy, method, args) -> "getJet".equals(method.getName())
                        ? dropping : invoke(member, method, args));
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (java.lang.reflect.InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    @Test void checkpointConflictNeverAdoptsAnotherRevisionOrLetsTheCallbackContinue() {
        var f = new Fixture(); var writer = f.writer(); var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            f.conflict = true;
            assertThatThrownBy(() -> callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("uncommitted"))))
                    .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            assertThat(f.saved).hasSize(1); assertThat(f.loadCalls).isZero(); assertThat(f.log.largestSequence(f.ring("orders"))).isZero();
            assertThatThrownBy(() -> callback.get().onBatch(List.of(), Optional.of(new SourcePosition("retry"))))
                    .satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        }
    }
    @Test void closeDuringTheFirstPiecePreventsEveryLaterPieceOfTheSameBatch() {
        var f = new Fixture(); var writer = f.writer(); var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.present(), new CaptureHealth())) {
            f.log.afterBatch = writer::close;
            var rows = java.util.stream.IntStream.range(0, 5).mapToObj(id -> Envelope.insert(id + 1L, "orders", Map.of("id", id), null)).toList();
            assertThatThrownBy(() -> callback.get().onBatch(rows, Optional.empty()))
                    .satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
            assertThat(f.log.rows.get(f.ring("orders"))).hasSize(2);
            assertThat(f.saved).hasSize(1);
        }
    }
    @Test void aFailedAppendIsRecordedAtOnceAsTheSourceCodesItAndRaisedOnce() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth();
        var closedWhenRecorded = new AtomicReference<Boolean>(); var coded = new AtomicReference<FailureFact>();
        f.facts = failure -> {
            closedWhenRecorded.set(closed(writer));
            coded.set(new FailureFact(failure));
            return coded.get();
        };
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health)) {
            f.delivered.get().onBatch(List.of(Envelope.ddl(1, "quiet", Map.of("origin", "alter table"))), Optional.of(new SourcePosition("unsafe")));
            // The next hand-off waits for the failed batch, which the append thread recorded before it completed.
            var raised = catchThrowable(() -> f.delivered.get().onBatch(List.of(), Optional.empty()));
            var recorded = health.failureFact().orElseThrow();
            code(recorded.cause(), IoError.SRS_MODEL_UNAVAILABLE);
            assertThat(recorded).isSameAs(coded.get());
            // Recorded before the writer closed, so the fence a scheduled flush then meets cannot be recorded first.
            assertThat(closedWhenRecorded).hasValue(false); assertThat(closed(writer)).isTrue();
            health.fail(new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null));
            assertThat(health.failure()).containsSame(recorded.cause());
            assertThat(raised).isSameAs(recorded.cause());
            assertThatThrownBy(() -> f.delivered.get().onBatch(List.of(), Optional.empty())).satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
            assertThat(health.receivedSourcePosition()).isFalse();
        }
    }
    @Test void aPositionCountsAsReceivedOnlyOnceItsBatchIsDurable() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth(); var release = new CountDownLatch(1);
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health)) {
            f.onAppendGuard = () -> await(release);
            f.delivered.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("held")));
            assertThat(health.receivedSourcePosition()).isFalse(); assertThat(f.log.rows).isEmpty();
            release.countDown(); writer.awaitHandedOff();
            assertThat(health.receivedSourcePosition()).isTrue(); assertThat(f.saved.getLast().position().token()).isEqualTo("held");
        }
    }
    @Test void aStopWaitsBoundedForTheAppendInFlightAndKeepsTheCaptureStillEnding() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth();
        var writing = new CountDownLatch(1); var release = new CountDownLatch(1);
        var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health);
        f.onAppendGuard = () -> { writing.countDown(); await(release); };
        f.delivered.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("held")));
        await(writing);
        assertThatThrownBy(source::close).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(CaptureError.STILL_ENDING));
        release.countDown();
        source.close(); writer.stopSources();
        // The append ran into the stop's fence, which is not the capture's failure.
        assertThat(f.log.rows).isEmpty(); assertThat(health.failure()).isEmpty(); assertThat(f.saved).hasSize(1);
    }
    @Test void aCloseRacingAHandOffRaisesTheCodedFenceAndLeavesNothingInFlight() {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth(); var racing = new AtomicBoolean();
        var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health);
        f.onGuard = () -> { if (racing.compareAndSet(true, false)) writer.close(); };
        racing.set(true);
        assertThatThrownBy(() -> f.delivered.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)),
                Optional.of(new SourcePosition("late")))).satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        assertThat(racing).isFalse();
        source.close(); writer.awaitHandedOff();
        assertThat(f.log.rows).isEmpty(); assertThat(health.failure()).isEmpty();
    }
    @Test void aFinishedWriterStillFailsTheCaptureForABatchItCanNoLongerWrite() {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth(); var delivering = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, delivering, true), f.config(), CaptureStart.present(), health)) {
            delivering.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("last")));
            writer.finishCheckpointing();
            assertThat(f.saved.getLast().position().token()).isEqualTo("last");
            var fenced = catchThrowable(() -> f.delivered.get().onBatch(List.of(), Optional.of(new SourcePosition("after"))));
            code(fenced, IoError.CACHE_BUSINESS_FENCED);
            // A tail kept after its finish must not stall silently: the fence is the capture's failure, as before.
            f.delivered.get().onFailure(new FailureFact(fenced));
            assertThat(health.failure()).containsSame(fenced);
        }
        // A finish whose flush fails leaves the writer open: what the source reports next is recorded.
        var g = new Fixture(); var failing = g.writer(true); var failed = new CaptureHealth(); var callback = new AtomicReference<CaptureListener>();
        try (var source = failing.start(g.port(failing, callback, true), g.config(), CaptureStart.present(), failed)) {
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("pending")));
            g.conflict = true;
            assertThatThrownBy(failing::finishCheckpointing).satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
            g.delivered.get().onFailure(new FailureFact(new IllegalStateException("source failed")));
            assertThat(failed.failure()).hasValueSatisfying(error -> assertThat(error).hasMessage("source failed"));
        }
    }
    @Test void aFailedAppendIsStillRecordedWhenTheSourceCannotCodeIt() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth();
        var uncodable = new IllegalStateException("diagnostic unavailable");
        f.facts = failure -> { throw uncodable; };
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health)) {
            f.delivered.get().onBatch(List.of(Envelope.ddl(1, "quiet", Map.of("origin", "alter table"))), Optional.of(new SourcePosition("unsafe")));
            var raised = catchThrowable(() -> f.delivered.get().onBatch(List.of(), Optional.empty()));
            var recorded = health.failure().orElseThrow();
            code(recorded, IoError.SRS_MODEL_UNAVAILABLE);
            assertThat(recorded.getSuppressed()).containsExactly(uncodable);
            // The source's own report of the same failure, after the hand-off raised it, is not a second one.
            f.delivered.get().onFailure(new FailureFact(new IllegalStateException("second report", raised)));
            assertThat(health.failure()).containsSame(recorded);
        }
    }
    @Test void finishingWaitsForTheBatchInFlightAndRaisesItsFailureNotTheFence() throws Exception {
        var f = new Fixture(); var writer = f.writer(true); var health = new CaptureHealth(); var delivering = new AtomicReference<CaptureListener>();
        var writing = new CountDownLatch(1); var release = new CountDownLatch(1);
        try (var source = writer.start(f.port(writer, delivering, true), f.config(), CaptureStart.present(), health);
                var finisher = Executors.newSingleThreadExecutor()) {
            delivering.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("pending")));
            f.onAppendGuard = () -> { writing.countDown(); await(release); };
            f.delivered.get().onBatch(List.of(Envelope.ddl(2, "quiet", Map.of("origin", "alter table"))), Optional.of(new SourcePosition("unsafe")));
            await(writing);
            var finishing = finisher.submit(writer::finishCheckpointing);
            release.countDown();
            var failure = catchThrowableOfType(ExecutionException.class, () -> finishing.get(10, TimeUnit.SECONDS)).getCause();
            code(failure, IoError.SRS_MODEL_UNAVAILABLE);
            assertThat(health.failure()).containsSame(failure);
        }
    }
    @Test void theObservationSeesAFailedAppendAtOnceWithItsRealCause() throws Exception {
        var f = new Fixture(); f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var observer = new RecordingCaptureObservation();
        var config = f.config().at(new PipelineNode("flow", "input"));
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member, observer)) {
            var tail = unit.startTail(SCOPE, f.opened, FENCE, config, CaptureStart.present(),
                    writer -> f.port(writer, new AtomicReference<>(), true), () -> {});
            f.delivered.get().onBatch(List.of(Envelope.ddl(1, "quiet", Map.of("origin", "alter table"))), Optional.of(new SourcePosition("unsafe")));
            catchThrowable(() -> f.delivered.get().onBatch(List.of(), Optional.empty()));
            var recorded = tail.health().failure().orElseThrow();
            code(recorded, IoError.SRS_MODEL_UNAVAILABLE);
            assertThat(observer.failures).containsExactly(recorded);
            tail.close();
        }
    }
    @Test void concurrentHandOffsWriteEveryBatchOneAtATime() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth();
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health);
                var callers = Executors.newFixedThreadPool(4)) {
            var deliveries = new ArrayList<Future<?>>();
            for (int caller = 0; caller < 4; caller++) {
                int first = caller * 25;
                deliveries.add(callers.submit(() -> {
                    for (int id = first; id < first + 25; id++)
                        f.delivered.get().onBatch(List.of(Envelope.insert(id + 1L, "orders", Map.of("id", id), null)), Optional.of(new SourcePosition("p" + id)));
                }));
            }
            for (var delivery : deliveries) delivery.get(10, TimeUnit.SECONDS);
            writer.awaitHandedOff();
            assertThat(f.log.largestSequence(f.ring("orders"))).isEqualTo(99);
            assertThat(f.saved).hasSize(101); assertThat(health.failure()).isEmpty();
            var written = f.saved.stream().skip(1).map(point -> Integer.parseInt(point.position().token().substring(1))).toList();
            for (int caller = 0; caller < 4; caller++) {
                int first = caller * 25;
                assertThat(written.stream().filter(id -> id >= first && id < first + 25).toList()).isSorted().hasSize(25);
            }
        }
    }
    @Test void anOwnerFenceOnTheAppendThreadIsLeftToTheStopThatFollowsIt() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth();
        var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health);
        f.onAppendGuard = () -> f.active.set(false);
        f.delivered.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("fenced")));
        Thread.sleep(500);
        // An owner fences its capture mostly to stop it, so the fence waits for that stop rather than failing the capture.
        assertThat(health.failure()).isEmpty();
        source.close();
        assertThat(health.failure()).isEmpty(); assertThat(f.log.rows).isEmpty();
    }
    @Test void anOwnerFenceThatNoStopFollowsFailsTheCaptureOnceTheStopBoundHasPassed() throws Exception {
        var f = new Fixture(); var writer = f.writer(); var health = new CaptureHealth();
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), health)) {
            f.onAppendGuard = () -> f.active.set(false);
            long handedOff = System.nanoTime();
            f.delivered.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("fenced")));
            long deadline = handedOff + TimeUnit.SECONDS.toNanos(15);
            while (health.failure().isEmpty() && System.nanoTime() < deadline) Thread.sleep(50);
            code(health.failure().orElseThrow(), IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.log.rows).isEmpty();
        }
    }
    private static boolean closed(SrsCaptureWriter writer) {
        try {
            var field = SrsCaptureWriter.class.getDeclaredField("closed"); field.setAccessible(true);
            return ((AtomicBoolean) field.get(writer)).get();
        } catch (ReflectiveOperationException unreadable) { throw new AssertionError(unreadable); }
    }
    private static void await(CountDownLatch latch) {
        try { if (!latch.await(15, TimeUnit.SECONDS)) throw new AssertionError("not released"); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
    }
    @Test void changedDiscoveryCannotRepublishModelsOverTheOriginalSourceResumeHistory() {
        var f = new Fixture(); var old = new SrsModelKey(f.chain, "orders", "cache", 1, 0);
        f.published.put(old, new SrsModel(old, f.ring("orders"), new SourceTable("orders", List.of(new SourceField("old", "string")), List.of(), List.of()), 0));
        f.opened = f.state(4, new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 3), "original"), Map.of("orders", new SrsTableCheckpoint(old, 3))));
        var writer = f.writer();
        assertThatThrownBy(() -> writer.prepare(f.actual)).satisfies(error -> code(error, IoError.SRS_MODEL_UNAVAILABLE));
        assertThat(f.published).hasSize(1); assertThat(f.saved).isEmpty();
        assertThatThrownBy(() -> writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.present(), new CaptureHealth()))
                .satisfies(error -> code(error, IoError.SRS_CHECKPOINT_UNPROVEN));
    }

    @Test void anIntactCompleteBaselineMismatchIsTypedBeforeAnyNewEpochModelIsPublished() {
        var f = new Fixture(); var refs = new TreeMap<String, SrsTableCheckpoint>();
        for (String name : f.actual.keySet()) {
            var key = new SrsModelKey(f.chain, name, "cache", 1, 0);
            var old = name.equals("orders") ? new SourceTable(name, List.of(new SourceField("old", "string")), List.of(), List.of()) : f.actual.get(name);
            f.published.put(key, new SrsModel(key, f.ring(name), old, 0)); refs.put(name, new SrsTableCheckpoint(key, -1));
        }
        f.opened = f.state(1, new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "old-cut"), refs));
        var before = Map.copyOf(f.published);
        assertThatThrownBy(() -> f.writer().prepare(f.actual)).isInstanceOfSatisfying(SrsBaselineModelMismatch.class,
                failure -> assertThat(failure.chainId()).isEqualTo(f.chain));
        assertThat(f.published).isEqualTo(before); assertThat(f.saved).isEmpty();
    }

    @Test void aReplacementKeepsTheSampledPositionReplayableUntilRefusal() {
        verifyRecoverableRefusal(IoError.SRS_FULL_PREPARATION_UNPROVEN);
    }

    @ParameterizedTest
    @EnumSource(value = IoError.class, names = {"SRS_FULL_PREPARATION_CAPACITY", "SRS_MODEL_CAPACITY"})
    void aCapacityRefusalKeepsTheCurrentWriterAndItsReleases(IoError capacity) {
        verifyRecoverableRefusal(capacity);
    }

    @Test void aStoppedPipelineDoesNotRetireTheIndependentSource() {
        verifyRecoverableRefusal(IoError.PIPELINE_INTENT_FENCED);
    }

    private static void verifyRecoverableRefusal(IoError code) {
        var f = new Fixture();
        f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var callback = new AtomicReference<CaptureListener>();
        var live = new AtomicReference<SrsCaptureWriter>();
        var replayable = ConcurrentHashMap.<String>newKeySet();
        f.ack = replayable::remove;
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member)) {
            var tail = unit.startTail(SCOPE, f.opened, FENCE, f.config(), CaptureStart.present(), writer -> {
                live.set(writer);
                return f.port(writer, callback, true);
            }, () -> {});
            var refusal = new TapstateException(code, switch (code) {
                case PIPELINE_INTENT_FENCED -> Map.of();
                case SRS_FULL_PREPARATION_UNPROVEN -> Map.of("chain", f.chain);
                default -> Map.of("chain", f.chain, "bytes", 1024);
            }, null);
            var attempt = tail.replaceOnPublication(failedPublication(live.get(), refusal, true));
            // The snapshot samples its seam before the old tail checkpoints the next change.
            replayable.add("after-seam");
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)),
                    Optional.of(new SourcePosition("after-seam")));
            live.get().flushCheckpoint();
            assertThat(f.saved.getLast().position().token()).isEqualTo("after-seam");
            tail.acknowledgements().handOverQuietly();
            assertThat(replayable).contains("after-seam");
            var changed = new HashMap<>(f.actual);
            changed.put("orders", new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of()));
            assertThatThrownBy(() -> attempt.publish(3, "cut", changed, Instant.EPOCH)).isSameAs(refusal);
            assertThat(tail.cancelReplacement(attempt)).isFalse();
            tail.acknowledgements().handOverQuietly();
            assertThat(replayable).isEmpty();
            assertThatThrownBy(() -> attempt.publish(3, "late", changed, Instant.EPOCH))
                    .satisfies(error -> code(error, IoError.SRS_FULL_PREPARATION_UNPROVEN)).isNotSameAs(refusal);
            replayable.add("still-live");
            callback.get().onBatch(List.of(Envelope.insert(2, "orders", Map.of("id", 2), null)),
                    Optional.of(new SourcePosition("still-live")));
            live.get().flushCheckpoint();
            assertThat(f.saved.getLast().position().token()).isEqualTo("still-live");
            tail.acknowledgements().handOverQuietly();
            assertThat(replayable).isEmpty();
            assertThat(tail.health().consecutiveAcknowledgeFailures()).isZero();
        }
    }

    @Test void cancellationWaitsForTheDurableOutcomeOfAnOutstandingPublication() throws Exception {
        var f = new Fixture();
        f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var callback = new AtomicReference<CaptureListener>();
        var entered = new CountDownLatch(1);
        var commit = new CountDownLatch(1);
        var lost = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "lost response"), null);
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member);
                var workers = Executors.newFixedThreadPool(2)) {
            var tail = unit.startTail(SCOPE, f.opened, FENCE, f.config(), CaptureStart.present(),
                    writer -> f.port(writer, callback, true), () -> {});
            var publication = new SrsFreshFullPreparation() {
                @Override public SrsChainState originalChain() { return f.opened; }
                @Override public SrsFreshFullReceipt publish(long epoch, String position, Map<String, SourceTable> actual, Instant at) {
                    entered.countDown();
                    try { assertThat(commit.await(5, TimeUnit.SECONDS)).isTrue(); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                    f.opened = f.firstEpoch(epoch, f.chain, "capture", f.actual.keySet(), null);
                    f.saved.clear();
                    throw lost;
                }
            };
            var attempt = tail.replaceOnPublication(publication);
            assertThat(tail.cancelReplacement(publication)).isFalse();
            assertThatThrownBy(() -> tail.replaceOnPublication(publication)).isInstanceOfSatisfying(
                    TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(CaptureError.STILL_ENDING));
            var changed = new HashMap<>(f.actual);
            changed.put("orders", new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of()));
            var result = workers.submit(() -> attempt.publish(3, "new-cut", changed, Instant.EPOCH));
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            var cancelling = new CountDownLatch(1);
            var cancelled = workers.submit(() -> {
                cancelling.countDown();
                return tail.cancelReplacement(attempt);
            });
            try {
                assertThat(cancelling.await(3, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> cancelled.get(100, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            } finally { commit.countDown(); }
            assertThatThrownBy(() -> result.get(3, TimeUnit.SECONDS)).hasCause(lost);
            assertThat(cancelled.get(3, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> callback.get().onBatch(List.of(), Optional.of(new SourcePosition("late"))))
                    .satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        }
    }

    @Test void aQuietReplacementDefersAcknowledgementsUntilItsFirstCheckpoint() {
        var f = pendingFull();
        f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var callback = new AtomicReference<CaptureListener>();
        var live = new AtomicReference<SrsCaptureWriter>();
        var told = new java.util.concurrent.CopyOnWriteArrayList<String>();
        f.ack = told::add;
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member)) {
            var tail = unit.startTail(SCOPE, f.opened, FENCE, f.config(), CaptureStart.resume(new SourcePosition("fixed-new-cut")),
                    writer -> {
                        live.set(writer);
                        return f.port(writer, callback, true);
                    }, () -> {});
            tail.acknowledgements().handOverQuietly();
            assertThat(told).isEmpty();
            assertThat(tail.health().consecutiveAcknowledgeFailures()).isZero();
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("actual-batch")));
            live.get().flushCheckpoint();
            tail.acknowledgements().handOverQuietly();
            assertThat(told).containsExactly("actual-batch");
        }
    }

    private static Fixture pendingFull() {
        var f = new Fixture(); var oldRefs = new TreeMap<String, SrsTableCheckpoint>(); var newRefs = new TreeMap<String, SrsModelKey>();
        for (String name : f.actual.keySet()) {
            var old = new SrsModelKey(f.chain, name, "cache", 1, 0);
            f.published.put(old, new SrsModel(old, f.ring(name), new SourceTable(name,
                    List.of(new SourceField("previous", "string")), List.of(), List.of()), 0));
            oldRefs.put(name, new SrsTableCheckpoint(old, -1));
            var current = new SrsModelKey(f.chain, name, "cache", 2, 0);
            f.published.put(current, new SrsModel(current, f.ring(name), f.actual.get(name), 0)); newRefs.put(name, current);
        }
        var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "old-cut"), oldRefs);
        var full = new SrsFreshFull(new SrsFreshFullOrigin("explicit-full", new PipelineIntentScope("cluster", 1, "cache", "flow", 2),
                UUID.randomUUID().toString(), "f".repeat(64), "input"), 2, newRefs);
        f.opened = new SrsChainState(f.chain, "capture", null, 2, f.actual.keySet(), f.actual.keySet(), 1, checkpoint, Instant.EPOCH, 1, 1,
                new SourceResumeOverride("fixed-new-cut", 1, Instant.EPOCH), full);
        return f;
    }

    @Test void aPendingFullUsesItsFixedModelsAndCannotCheckpointAtStreamOnStart() {
        var f = pendingFull();
        var checkpoint = f.opened.checkpoint();
        var writer = f.writer(); var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.resume(new SourcePosition("fixed-new-cut")), new CaptureHealth())) {
            assertThat(f.saved).isEmpty();
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("actual-batch")));
            assertThat(f.saved).hasSize(1); assertThat(f.saved.getFirst().positionEditsRestricted()).isTrue();
            assertThat(f.saved.getFirst().position().token()).isEqualTo("actual-batch");
            assertThat(f.saved.getFirst().tables()).containsKeys("orders", "quiet");
            assertThat(f.opened.checkpoint()).isEqualTo(checkpoint);
        }
    }

    @Test void aLaterWriterPreservesThePersistedPositionRestrictionInItsExpectedCheckpoint() {
        var f = new Fixture(); var refs = new TreeMap<String, SrsTableCheckpoint>();
        for (String name : f.actual.keySet()) {
            var key = new SrsModelKey(f.chain, name, "cache", 1, 0);
            f.published.put(key, new SrsModel(key, f.ring(name), f.actual.get(name), 0)); refs.put(name, new SrsTableCheckpoint(key, -1));
        }
        f.opened = f.state(1, new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "old-cut"), refs, true));
        var writer = f.writer();
        try (var source = writer.start(f.port(writer, new AtomicReference<>(), true), f.config(), CaptureStart.resume(new SourcePosition("old-cut")), new CaptureHealth())) {
            assertThat(f.saved).hasSize(1); assertThat(f.saved.getFirst().positionEditsRestricted()).isTrue();
        }
    }
    @Test void resumedIntroductionUsesDurableHighwaterAndKeepsTheExactOldSourceToken() {
        var f = new Fixture(); var refs = new LinkedHashMap<String, SrsTableCheckpoint>();
        for (String name : f.actual.keySet()) {
            var key = new SrsModelKey(f.chain, name, "cache", 1, 0);
            f.published.put(key, new SrsModel(key, f.ring(name), table(name), 0)); refs.put(name, new SrsTableCheckpoint(key, 4));
            f.log.high.put(f.ring(name), 9L);
        }
        f.opened = f.state(7, new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 5), "original"), refs));
        var writer = f.writer(); var callback = new AtomicReference<CaptureListener>();
        try (var source = writer.start(f.port(writer, callback, true), f.config(), CaptureStart.resume(new SourcePosition("original")), new CaptureHealth())) {
            for (String name : f.actual.keySet()) {
                var model = f.published.get(new SrsModelKey(f.chain, name, "cache", 2, 0));
                assertThat(model.ddlSequence()).isEqualTo(10);
                assertThat(f.saved.getFirst().tables().get(name).sequence()).isEqualTo(9);
            }
            assertThat(f.saved.getFirst().position().token()).isEqualTo("original");
            callback.get().onBatch(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)), Optional.of(new SourcePosition("next")));
            assertThat(f.saved.getLast().tables().get("orders").sequence()).isEqualTo(10);
        }
    }
    @Test void originalPublicationRetryKeepsItsFirstSequenceAndCloseFencesAllLateWork() {
        var f = new Fixture(); var writer = f.writer(); writer.prepare(f.actual);
        var held = Map.copyOf(f.published); f.log.high.put(f.ring("orders"), 20L); writer.prepare(f.actual);
        assertThat(f.published).isEqualTo(held); writer.close();
        assertThatThrownBy(() -> writer.prepare(f.actual)).satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
        assertThat(f.saved).isEmpty();
    }
    @Test void nativeRunUnitOpensPreparedModelsAndOnlyAcknowledgesItsDurableCaptureCheckpoint() {
        var f = new Fixture(); f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name),f.log));
        var callback = new AtomicReference<CaptureListener>(); var told = new ArrayList<String>(); var stopped = new AtomicBoolean();
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE,new SrsStores(f.chains,f.models,SHARED_LOG,unusedConsumers),member)) {
            var tail = unit.startTail(SCOPE,f.opened,FENCE,f.config(),CaptureStart.present(),writer -> new CapturePort() {
                @Override public Subscription cdc(CaptureConfig config,CaptureStart start,CaptureListener listener) {
                    writer.prepare(f.actual); callback.set(delivering(writer, listener)); ((CaptureStartedListener)listener).onStart(new SourcePosition("seam"));
                    return new Subscription() {
                        @Override public void acknowledge(SourcePosition position) { told.add(position.token()); }
                        @Override public void close() { stopped.set(true); }
                    };
                }
                @Override public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError(); }
                @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError(); }
                @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
            },() -> { if (!f.active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); });
            assertThat(f.published).hasSize(2); assertThat(told).containsExactly("seam");
            callback.get().onBatch(List.of(Envelope.insert(1,"orders",Map.of("id",1),null)),Optional.of(new SourcePosition("durable")));
            assertThat(f.saved.getLast().position().token()).isEqualTo("seam");
            assertThat(told).containsExactly("seam");
            tail.finishCheckpointing();
            assertThat(f.saved.getLast().position().token()).isEqualTo("durable");
            tail.close(); tail.close(); assertThat(stopped).isTrue();
            assertThatThrownBy(() -> callback.get().onBatch(List.of(),Optional.of(new SourcePosition("late"))))
                    .satisfies(error -> code(error,IoError.CACHE_BUSINESS_FENCED));
        }
    }

    @Test void nativePhysicalTailObservesOriginalEventsWithoutChangingDurablePublication() {
        var f = new Fixture(); f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var observer = new RecordingCaptureObservation(); var callback = new AtomicReference<CaptureListener>();
        var openedWriter = new AtomicReference<SrsCaptureWriter>();
        var config = f.config().at(new io.tapstate.core.model.PipelineNode("flow", "input"));
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member, observer)) {
            var tail = unit.startTail(SCOPE, f.opened, FENCE, config, CaptureStart.present(),
                    writer -> {
                        openedWriter.set(writer);
                        return f.port(writer, callback, true);
                    }, () -> {});
            assertThat(observer.contexts).singleElement().satisfies(context -> {
                assertThat(context.captureId()).isEqualTo("capture"); assertThat(context.chainId()).isEqualTo(f.chain);
                assertThat(context.sourceId()).isEqualTo("input"); assertThat(context.pipelineId()).isEqualTo("flow");
                assertThat(context.fence()).isEqualTo(FENCE); assertThat(context.epoch()).isEqualTo(2);
            });
            var original = Envelope.insert(1, "orders", Map.of("id", 11), null);
            callback.get().onBatch(List.of(original), Optional.of(new SourcePosition("observed")));
            assertThat(observer.events).containsExactly(original);
            assertThat(f.saved.getLast().position().token()).isEqualTo("seam");
            openedWriter.get().flushCheckpoint();
            assertThat(f.saved.getLast().position().token()).isEqualTo("observed");
            var failure = new IllegalStateException("source failed"); callback.get().onError(failure);
            assertThat(observer.failures).containsExactly(failure); assertThat(tail.health().failure()).contains(failure);
            tail.close(); tail.close(); assertThat(observer.retirements).hasValue(1);
        }
    }

    @Test void explicitResumeUsesTheRequestedTokenAndPublishesOnlyTheNewActualCheckpoint() {
        var f = new Fixture(); var previous = new LinkedHashMap<String,SrsTableCheckpoint>();
        for (String table : f.actual.keySet()) {
            var key = new SrsModelKey(f.chain,table,SCOPE.cacheIncarnation(),1,0);
            previous.put(table, new SrsTableCheckpoint(key,-1)); f.published.put(key,new SrsModel(key,f.ring(table),f.actual.get(table),0));
        }
        var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(SourceOrder.snapshotRow(1),"old-confirmed"),previous);
        f.opened = new SrsChainState(f.chain,"capture",null,2,f.actual.keySet(),f.actual.keySet(),1,checkpoint,Instant.EPOCH,0,0,
                new SourceResumeOverride("requested",1,Instant.EPOCH));
        var writer = f.writer(); assertThat(f.saved).isEmpty();
        try (var source = writer.start(f.port(writer,new AtomicReference<>(),true),f.config(),CaptureStart.resume(new SourcePosition("requested")),new CaptureHealth())) {
            assertThat(f.saved).hasSize(1); assertThat(f.saved.getFirst().position()).isEqualTo(new ChainPosition(SourceOrder.snapshotRow(2),"requested"));
            assertThat(f.opened.checkpoint()).isEqualTo(checkpoint);
        }
    }

    @Test void aFailedTailRetainsItsOriginalPortCloseUntilCleanupIsProvedEvenAfterGuardLoss() {
        var f=new Fixture();var released=new AtomicBoolean();var closes=new java.util.concurrent.atomic.AtomicInteger();
        Runnable owner=() -> {if(!f.active.get())throw new TapstateException(IoError.CACHE_BUSINESS_FENCED,Map.of(),null);};
        var mismatch=new SrsBaselineModelMismatch(f.chain,"orders");
        class Opening implements CapturePort,AutoCloseable {
            public Subscription cdc(CaptureConfig config,CaptureStart start,CaptureListener listener){throw mismatch;}
            public CaptureBatch snapshot(CaptureConfig config){throw new AssertionError();}
            public ConnectionReport testConnection(CaptureConfig config){throw new AssertionError();}
            public DiscoveredSchema discoverSchema(CaptureConfig config){throw new AssertionError();}
            public void close(){closes.incrementAndGet();if(!released.get())throw new TapstateException(CaptureError.STILL_ENDING,Map.of("captureId","capture"),null);}
        }
        try(var unit=new NativeSrsCaptureRunUnit(SCOPE,new SrsStores(f.chains,f.models,SHARED_LOG,unusedConsumers),member)) {
            try {
                assertThatThrownBy(() -> unit.startTail(SCOPE,f.opened,FENCE,f.config(),CaptureStart.present(),writer -> new Opening(),owner)).isSameAs(mismatch);
                assertThat(closes).hasValue(1);assertThat(mismatch.getSuppressed()).singleElement().isInstanceOf(TapstateException.class);
                f.active.set(false);
                assertThatThrownBy(() -> unit.stopOpenings(owner)).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(CaptureError.STILL_ENDING));
                assertThat(closes).hasValue(2);
            } finally {released.set(true);unit.stopOpenings(owner);}
            assertThat(closes).hasValue(3);unit.stopOpenings(owner);assertThat(closes).hasValue(3);
        }
    }

    @Test void aFailedTailCloseLeavesAnIndependentNativeOpeningFree() throws Exception {
        var f = new Fixture();
        var closeEntered = new java.util.concurrent.CountDownLatch(1);
        var allowClose = new java.util.concurrent.CountDownLatch(1);
        var firstFailure = new IllegalStateException("original startup refused");
        var secondFailure = new IllegalStateException("independent startup reached its own source");
        class Opening implements CapturePort, AutoCloseable {
            @Override public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) {
                throw firstFailure;
            }
            @Override public CaptureBatch snapshot(CaptureConfig config) { throw secondFailure; }
            @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
            @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError(); }
            @Override public void close() {
                closeEntered.countDown();
                try { assertThat(allowClose.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue(); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
        }
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member);
                var callers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var blocked = callers.submit(() -> unit.startTail(SCOPE, f.opened, FENCE, f.config(),
                    CaptureStart.present(), writer -> new Opening(), () -> {}));
            try {
                assertThat(closeEntered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var independent = callers.submit(() -> unit.beginSnapshotOnly(
                        f.config().at(new io.tapstate.core.model.PipelineNode("independent", "input")), 1,
                        new CapturePort() {
                            @Override public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) { throw new AssertionError(); }
                            @Override public CaptureBatch snapshot(CaptureConfig config) { throw secondFailure; }
                            @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
                            @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError(); }
                        }, new CaptureHandoff() {
                            @Override public void accept(Envelope row) { }
                            @Override public void loaded(String table) { }
                        }, () -> {}));
                assertThatThrownBy(() -> independent.get(1, java.util.concurrent.TimeUnit.SECONDS))
                        .isInstanceOf(java.util.concurrent.ExecutionException.class).hasCause(secondFailure);
                assertThat(blocked).isNotDone();
            } finally { allowClose.countDown(); }
            assertThatThrownBy(() -> blocked.get(5, java.util.concurrent.TimeUnit.SECONDS)).hasCause(firstFailure);
        }
    }

    @Test void aTailClosedBeforeStartupPublicationCannotLeaveAScheduledCheckpoint() throws Exception {
        var f = new Fixture();
        f.actual.keySet().forEach(name -> SHARED_LOG.stores.put(f.ring(name), f.log));
        var startupCaller = new AtomicReference<Thread>();
        var acknowledged = new AtomicBoolean();
        var sourceClosed = new AtomicBoolean();
        var finalGuardEntered = new CountDownLatch(1);
        var allowPublication = new CountDownLatch(1);
        Runnable owner = () -> {
            if (Thread.currentThread() != startupCaller.get() || !acknowledged.compareAndSet(true, false)) return;
            finalGuardEntered.countDown();
            try { assertThat(allowPublication.await(5, TimeUnit.SECONDS)).isTrue(); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        };
        try (var unit = new NativeSrsCaptureRunUnit(SCOPE, new SrsStores(f.chains, f.models, SHARED_LOG, unusedConsumers), member);
                var callers = Executors.newFixedThreadPool(2)) {
            var starting = callers.submit(() -> {
                startupCaller.set(Thread.currentThread());
                return unit.startTail(SCOPE, f.opened, FENCE, f.config(), CaptureStart.present(), writer -> new CapturePort() {
                    @Override public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) {
                        writer.prepare(f.actual);
                        ((CaptureStartedListener) listener).onStart(new SourcePosition("seam"));
                        return new Subscription() {
                            @Override public void acknowledge(SourcePosition position) { acknowledged.set(true); }
                            @Override public void close() { sourceClosed.set(true); }
                        };
                    }
                    @Override public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError(); }
                    @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
                    @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError(); }
                }, owner);
            });
            try {
                assertThat(finalGuardEntered.await(5, TimeUnit.SECONDS)).isTrue();
                var stopping = callers.submit(() -> unit.stopOpenings(owner));
                boolean closedBeforePublication;
                try {
                    stopping.get(500, TimeUnit.MILLISECONDS);
                    closedBeforePublication = sourceClosed.get();
                } catch (TimeoutException serializedWithStartup) {
                    closedBeforePublication = false;
                }
                allowPublication.countDown();
                boolean returnedTail = true;
                try { starting.get(5, TimeUnit.SECONDS); }
                catch (ExecutionException failed) {
                    assertThat(failed.getCause()).isInstanceOf(TapstateException.class);
                    returnedTail = false;
                }
                stopping.get(5, TimeUnit.SECONDS);
                assertThat(sourceClosed).isTrue();
                unit.stopOpenings(owner);
                var scheduler = NativeSrsCaptureRunUnit.class.getDeclaredField("checkpoints");
                scheduler.setAccessible(true);
                assertThat(((ScheduledThreadPoolExecutor) scheduler.get(unit)).getQueue())
                        .as("original source closed before publication: %s; startup returned a tail: %s",
                                closedBeforePublication, returnedTail).isEmpty();
                if (closedBeforePublication) assertThat(returnedTail).isFalse();
            } finally { allowPublication.countDown(); }
        }
    }

    @Test void sampledRecoveryKeepsOriginalBodiesAndPublishesActualNewEpochObservations() {
        var f = new Fixture(); var refs = new TreeMap<String, SrsTableCheckpoint>();
        for (String name : f.actual.keySet()) {
            var key = new SrsModelKey(f.chain, name, "cache", 1, 0);
            var sampled = new SourceTable(name, List.of(new SourceField("old", "STRING(20480)")), List.of(), List.of());
            f.published.put(key, new SrsModel(key, f.ring(name), sampled, 0));
            refs.put(name, new SrsTableCheckpoint(key, -1));
        }
        f.opened = f.state(1, new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "original-cut"), refs));
        var original = Map.copyOf(f.published); var writer = f.writer();
        writer.prepare(f.actual, SourceModelComparison.SAMPLED_DOCUMENT);
        original.forEach((key, model) -> assertThat(f.published).containsEntry(key,model));
        for (String name : f.actual.keySet()) {
            var current = f.published.get(new SrsModelKey(f.chain, name, "cache", 2, 0));
            assertThat(current.table().fields()).isEqualTo(f.actual.get(name).fields());
        }
        assertThat(f.saved).isEmpty();
        assertThat(f.opened.checkpoint().position().token()).isEqualTo("original-cut");
        writer.close();
    }

    @Test void aSampledRetryRevalidatesPublicationWithoutOverwritingItsExistingKey() {
        var f = new Fixture();
        for (String name : f.actual.keySet()) {
            var key = new SrsModelKey(f.chain, name, "cache", 2, 0);
            f.published.put(key, new SrsModel(key, f.ring(name),
                    new SourceTable(name, List.of(new SourceField("observed-earlier", "string")), List.of(), List.of()), 0));
        }
        var before = Map.copyOf(f.published);
        var writer = f.writer(); writer.prepare(f.actual, SourceModelComparison.SAMPLED_DOCUMENT);
        writer.prepare(Map.of("orders", new SourceTable("orders", List.of(), List.of(), List.of()),
                "quiet", f.actual.get("quiet")), SourceModelComparison.SAMPLED_DOCUMENT);
        assertThat(f.published).isEqualTo(before); assertThat(f.saved).isEmpty(); writer.close();
    }

    @Test void aSamplingPolicyCannotReplaceAMissingCheckpointModel() {
        var f = new Fixture();
        var key = new SrsModelKey(f.chain, "orders", "cache", 1, 0);
        f.opened = f.state(1, new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "original-cut"),
                Map.of("orders", new SrsTableCheckpoint(key, -1))));
        var writer = f.writer();
        assertThatThrownBy(() -> writer.prepare(f.actual, SourceModelComparison.SAMPLED_DOCUMENT))
                .satisfies(error -> code(error, IoError.SRS_MODEL_UNAVAILABLE));
        assertThat(f.published).isEmpty(); assertThat(f.saved).isEmpty(); writer.close();
    }

    @Test void aCachedModelWithAnotherRingCannotAuthorizeCapture() {
        var f = new Fixture();
        f.copies = new SrsPublishedModels() {
            @Override public void remember(SrsModel model) {}
            @Override public Optional<SrsModel> find(SrsModelKey key) {
                return Optional.of(new SrsModel(key, "other-ring", f.actual.get(key.table()), 0));
            }
            @Override public void close() {}
        };
        try (var writer = f.writer()) {
            writer.prepare(f.actual);
            assertThatThrownBy(() -> writer.prepare(f.actual))
                    .satisfies(error -> code(error, IoError.SRS_MODEL_UNAVAILABLE));
            assertThat(f.modelReads).isZero();
        }
    }

    @Test void aMissReloadsOnlyTheEvictedTableAndStopFencesALateResult() throws Exception {
        var f = new Fixture();
        var local = new ConcurrentHashMap<SrsModelKey, SrsModel>();
        f.copies = new SrsPublishedModels() {
            @Override public void remember(SrsModel model) { local.put(model.key(), model); }
            @Override public Optional<SrsModel> find(SrsModelKey key) { return Optional.ofNullable(local.get(key)); }
            @Override public void close() { local.clear(); }
        };
        var loading = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var worker = Executors.newSingleThreadExecutor(); var writer = f.writer()) {
            writer.prepare(f.actual);
            writer.prepare(f.actual);
            assertThat(f.modelReads).isZero();
            var key = local.keySet().iterator().next();
            local.remove(key);
            writer.prepare(f.actual);
            writer.prepare(f.actual);
            assertThat(f.modelReads).isOne();
            local.remove(key);
            f.beforeModelRead = () -> {
                loading.countDown();
                try {
                    assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            };
            var pending = worker.submit(() -> writer.prepare(f.actual));
            try {
                assertThat(loading.await(10, TimeUnit.SECONDS)).isTrue();
                writer.close();
            } finally {
                release.countDown();
            }
            assertThatThrownBy(() -> pending.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .cause().satisfies(error -> code(error, IoError.CACHE_BUSINESS_FENCED));
            assertThat(local).isEmpty();
        }
    }

    private interface CachedModels extends SrsModelStore, SrsPublishedModels.Provider {}

    private static final class Fixture {
        final String chain = "chain-" + UUID.randomUUID(); final AtomicBoolean active = new AtomicBoolean(true);
        final Map<String, SourceTable> actual = Map.of("orders", table("orders"), "quiet", table("quiet"));
        final Map<SrsModelKey, SrsModel> published = new LinkedHashMap<>(); final List<SrsCaptureCheckpoint> saved = new java.util.concurrent.CopyOnWriteArrayList<>();
        final Log log = new Log(); boolean conflict; int loadCalls; SrsChainState opened = state(0, null);
        java.util.function.BiFunction<CaptureConfig, CaptureStart, Map<String, Map<Op, CdcEventCapability>>> capabilityProbe =
                (config, start) -> Map.of();
        java.util.function.Consumer<String> ack = ignored -> {};
        Runnable beforeSourceStart = () -> {};
        Runnable onGuard = () -> {}; Runnable onAppendGuard = () -> {};
        final AtomicReference<CaptureListener> delivered = new AtomicReference<>();
        Function<Throwable, FailureFact> facts = FailureFact::new;
        SrsChainState state(long revision, SrsCaptureCheckpoint checkpoint) { return new SrsChainState(chain, "capture", null, 2, actual.keySet(), actual.keySet(), revision, checkpoint, checkpoint == null ? null : Instant.EPOCH, 0, 0); }
        CaptureConfig config() { return new CaptureConfig("connector", Map.of(), List.copyOf(actual.keySet())); }
        String ring(String table) { return SrsRingbuffer.ringName(chain, table); }
        SrsCaptureWriter writer() { return writer(false); }
        SrsCaptureWriter writer(boolean batchCheckpoints) {
            return writer(batchCheckpoints, SrsBatchCheckpointStore.NONE);
        }
        SrsCaptureWriter writer(boolean batchCheckpoints, SrsBatchCheckpointStore index) {
            for (String name : actual.keySet()) SHARED_LOG.stores.put(ring(name), log);
            return new SrsCaptureWriter(SCOPE, opened, FENCE, new SrsStores(chains, models, SHARED_LOG, unusedConsumers, index), member, () -> {
                onGuard.run();
                if (Thread.currentThread().getName().equals("tapstate-srs-capture-append")) onAppendGuard.run();
                if (!active.get()) throw new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
            }, false, batchCheckpoints);
        }
        SrsChainState firstEpoch(long epoch, String chainId, String captureId, Set<String> serving,
                SourceResumeOverride override) {
            return new SrsChainState(chainId, captureId, null, epoch, actual.keySet(), serving,
                    0, null, null, 0, 0, override);
        }
        SrsCaptureWriter firstWriter(java.util.function.Supplier<SrsChainState> publish) {
            var unopened = firstEpoch(0, chain, "capture", Set.of(), null);
            return new SrsCaptureWriter(SCOPE, unopened, FENCE, new SrsStores(chains, models, SHARED_LOG, unusedConsumers),
                    member, () -> {}, false, true, actual.keySet(), publish);
        }
        CapturePort port(SrsCaptureWriter writer, AtomicReference<CaptureListener> callback, boolean prepare) {
            return new CapturePort() {
                @Override public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError(); }
                @Override public Map<String, Map<Op, CdcEventCapability>> cdcCapabilities(CaptureConfig config, CaptureStart start) {
                    return capabilityProbe.apply(config, start);
                }
                @Override public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) {
                    if (prepare) writer.prepare(actual); callback.set(delivering(writer, listener)); delivered.set(listener);
                    beforeSourceStart.run();
                    ((CaptureStartedListener)listener).onStart(start instanceof CaptureStart.Resume resume ? resume.position() : new SourcePosition("seam"));
                    return new Subscription() {
                        @Override public void acknowledge(SourcePosition position) { ack.accept(position.token()); }
                        @Override public FailureFact failureFact(Throwable failure) { return facts.apply(failure); }
                        @Override public void close() {}
                    };
                }
                @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError(); }
                @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
            };
        }
        int modelReads;
        Runnable beforeModelRead = () -> {};
        SrsPublishedModels copies;
        final SrsModelStore models = new CachedModels() {
            @Override public SrsPublishedModels openPublishedModels() { return copies; }
            @Override public SrsModelStore guardedBy(Runnable guard) { return this; }
            @Override public SrsModel publishObservedInitial(SrsModelKey key, String ring, SourceTable observed,
                    WorkloadClaimFence fence, SourceModelComparison comparison) {
                var held=published.get(key);
                return publishInitial(key,ring,held!=null && comparison.acceptsObservation(held.table(),observed)
                        ? held.table():observed,fence);
            }
            @Override public SrsModel publishInitial(SrsModelKey key, String ring, SourceTable actual, WorkloadClaimFence fence) {
                SrsModel held = published.get(key);
                return publish(new SrsModel(key, ring, actual, held == null ? log.largestSequence(ring) + 1 : held.ddlSequence()), fence);
            }
            @Override public SrsModel publish(SrsModel model, WorkloadClaimFence fence) { assertThat(fence).isEqualTo(FENCE); published.putIfAbsent(model.key(), model); return published.get(model.key()); }
            @Override public Optional<SrsModel> load(SrsModelKey key) {
                modelReads++;
                beforeModelRead.run();
                return Optional.ofNullable(published.get(key));
            }
            @Override public Optional<Map<String, SrsModel>> publishedForNewSnapshot(String chain, Map<String, String> rings) { throw new AssertionError("no latest lookup"); }
            @Override public SrsModel requireEvent(SrsModelKey key, String ring, long seq, WorkloadClaimFence fence) { throw new AssertionError(); }
        };
        final List<SrsCaptureCheckpoint> indexed = new ArrayList<>();
        boolean failIndex;
        RuntimeException readFailure;
        final SrsChainStore chains = new SrsChainStore() {
            @Override public SrsChainStore guardedBy(Runnable guard) { return this; }
            @Override public Optional<SrsChainState> checkpointWithIndex(String id, long expected,
                    List<SrsCaptureCheckpoint> batches, WorkloadClaimFence fence) {
                if (failIndex) throw new IllegalStateException("index unavailable");
                var result = checkpoint(id, expected, batches.getLast(), fence);
                if (result.isPresent()) indexed.addAll(batches);
                return result;
            }
            @Override public Optional<SrsChainState> checkpoint(String id, long expected, SrsCaptureCheckpoint value, WorkloadClaimFence fence) {
                assertThat(id).isEqualTo(chain); assertThat(fence).isEqualTo(FENCE); assertThat(expected).isEqualTo(opened.checkpointRevision() + saved.size());
                if (conflict) return Optional.empty(); saved.add(value); return Optional.of(state(expected + 1, value));
            }
            @Override public Optional<SrsChainState> load(String chain) {
                loadCalls++;
                if (readFailure != null) throw readFailure;
                return Optional.of(saved.isEmpty() ? opened : state(opened.checkpointRevision()+saved.size(),saved.getLast()));
            }
            @Override public SrsChainState prepare(String c, String r, WorkloadClaimFence f) { throw new AssertionError(); }
            @Override public SrsChainState requestTables(String c, Set<String> t, WorkloadClaimFence f) { throw new AssertionError(); }
            @Override public OptionalLong openEpoch(String c, long e, WorkloadClaimFence f) { throw new AssertionError(); }
            @Override public boolean publishServingTables(String c, long e, Set<String> t, WorkloadClaimFence f) { throw new AssertionError(); }
        };
    }
    private record CapabilityDeclaration(String ring, long epoch, WorkloadClaimFence fence,
                                         Map<Op, CdcEventCapability> evidence) {}

    private static final class Log implements SrsLogStore {
        final Map<String, Long> high = new ConcurrentHashMap<>(); final Map<String, Map<Long, SrsLogRecord>> rows = new ConcurrentHashMap<>();
        Runnable afterBatch = () -> {};
        final List<CapabilityDeclaration> declarations = new ArrayList<>();
        @Override public void declareCdcCapabilities(String ring, long epoch, WorkloadClaimFence fence,
                Map<Op, CdcEventCapability> evidence) {
            declarations.add(new CapabilityDeclaration(ring, epoch, fence, evidence));
        }
        @Override public void store(String ring, long seq, SrsLogRecord record) { rows.computeIfAbsent(ring, ignored -> new ConcurrentHashMap<>()).put(seq, record); high.merge(ring, seq, Math::max); }
        @Override public void storeAll(String ring, long first, List<SrsLogRecord> values) { for (int i = 0; i < values.size(); i++) store(ring, first + i, values.get(i)); afterBatch.run(); }
        @Override public Optional<SrsLogRecord> load(String ring, long seq) { return Optional.ofNullable(rows.getOrDefault(ring, Map.of()).get(seq)); }
        @Override public long largestSequence(String ring) { return high.getOrDefault(ring, -1L); }
        @Override public void trim(String ring, long seq) { throw new AssertionError(); }
    }
    private static final class DispatchLog implements SrsLogStore {
        final Map<String, Log> stores = new ConcurrentHashMap<>();
        @Override public void declareCdcCapabilities(String ring, long epoch, WorkloadClaimFence fence,
                Map<Op, CdcEventCapability> evidence) {
            var target = stores.get(ring);
            if (target != null) target.declareCdcCapabilities(ring, epoch, fence, evidence);
        }
        @Override public void store(String r, long s, SrsLogRecord v) { stores.get(r).store(r, s, v); }
        @Override public void storeAll(String r, long s, List<SrsLogRecord> v) { stores.get(r).storeAll(r, s, v); }
        @Override public Optional<SrsLogRecord> load(String r, long s) { return stores.get(r).load(r, s); }
        @Override public long largestSequence(String r) { return stores.get(r).largestSequence(r); }
        @Override public void trim(String r, long s) { throw new AssertionError(); }
    }
    private static final SrsConsumerStore unusedConsumers = new SrsConsumerStore() {
        @Override public SrsConsumerStore guardedBy(Runnable g) { g.run(); return this; }
        @Override public Optional<SrsConsumerMembership> find(SrsConsumerKey k) { throw new AssertionError(); }
        @Override public SrsConsumerTopology attached(String c) { throw new AssertionError(); }
        @Override public Optional<ConsumerOffset> cursor(SrsConsumerContext c) { throw new AssertionError(); }
        @Override public Optional<SrsConsumerProgress> progress(SrsConsumerContext c) { throw new AssertionError(); }
        @Override public boolean pinSnapshot(SrsConsumerContext c,long m,long p,SrsSnapshotPin s,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public boolean beginWriterRun(SrsConsumerContext c,long m,String r,Map<String,List<String>> w,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public boolean advanceWriter(SrsConsumerContext c,long m,String r,String t,String w,WriterProgress p,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public boolean startReadingAfter(SrsConsumerContext c,long m,long p,String t,long s,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public boolean startReadingAfter(SrsConsumerContext c,long m,long p,Map<String,Long> arrivals,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public boolean advanceReadSequence(SrsConsumerContext c,long m,String t,long s,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public Optional<SrsConsumerMembership> attach(SrsConsumerContext c,long e,Set<String> t,WorkloadClaimFence f) { throw new AssertionError(); }
        @Override public Optional<SrsConsumerMembership> detach(SrsConsumerContext c,long e,WorkloadClaimFence f) { throw new AssertionError(); }
    };
}
