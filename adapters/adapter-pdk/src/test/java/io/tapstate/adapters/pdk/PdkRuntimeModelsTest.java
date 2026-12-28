package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.*;
import io.tapstate.spi.store.internal.PreparedTargetReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PdkRuntimeModelsTest {
    @Test void oversizedObservationSharesOneDecodedTableAcrossRows(@TempDir Path root) {
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(root), Map.of())) {
            var table = new TapTable("orders").add(new TapField("id", "x".repeat(7 * 1024 * 1024)));
            assertThat(ConnectorOffsetCodec.toToken("mongodb", table).length()).isGreaterThan(8 * 1024 * 1024);
            var frozen = PdkSourceModels.freeze(connector, Map.of("orders", table));
            assertThat(frozen.tables().get("orders") == table).isTrue();
            connector.runtimeModels.invalidate();
            var restored = frozen.tables().get("orders");
            assertThat(restored != table).isTrue();
            var schema = frozen.declared().get("orders");
            assertThat(schema.fields().get("id") == restored.getNameFieldMap().get("id")).isTrue();
            for (int i = 0; i < 100; i++) assertThat(schema == frozen.declared().get("orders")).isTrue();
        }
    }

    @Test void frozenTargetsRespectMissingMapsAndUnassessedStreams() {
        var target = new TargetTable("orders", List.of(new TargetField("id", "bigint", true)));
        var absent = PdkSinkPreparations.FrozenTargets.of(null, null);
        assertThat(absent.logical()).isEmpty();
        assertThat(absent.physical()).isNull();
        var targets = Map.of("orders", target);
        var unassessed = PdkSinkPreparations.FrozenTargets.of(targets, null);
        assertThat(unassessed.logical()).isEqualTo(targets);
        assertThat(unassessed.physical()).isNull();
        var missing = PdkSinkPreparations.FrozenTargets.of(targets, Map.of());
        assertThat(missing.logical()).isEqualTo(targets);
        assertThat(missing.physical()).isEmpty();
    }

    @Test void absentIdentitySurvivesIterationAndSerialization() throws Exception {
        var target = new TargetTable("orders", List.of(new TargetField("id", "bigint", true)));
        try (var writer = new PdkWriterModels()) {
            writer.bind("orders", target, null, null, "mongodb");
            var view = writer.identities();
            assertThat(view.entrySet().iterator().next().getValue()).isNull();
            assertThat(view.values()).containsOnlyNulls();
            var bytes = new java.io.ByteArrayOutputStream();
            try (var output = new java.io.ObjectOutputStream(bytes)) {
                output.writeObject(view);
            }
            try (var input = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
                var restored = (Map<?, ?>) input.readObject();
                assertThat(restored.containsKey("orders")).isTrue();
                assertThat(restored.get("orders")).isNull();
                assertThatThrownBy(restored::clear).isInstanceOf(UnsupportedOperationException.class);
            }
        }
    }

    @Test void contextAndDecoderRecoverTheOriginalObservationAfterEviction(@TempDir Path root) {
        Path directory;
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(root), Map.of())) {
            var table = new TapTable("orders").add(new TapField("id", "bigint"));
            var frozen = PdkSourceModels.freeze(connector, Map.of("orders", table));
            var context = PdkCapturePort.tableMap(frozen.tables());
            directory = connector.runtimeModels.directory();
            assertThat(directory).isDirectory();
            assertThat(context.get("orders")).isSameAs(table);
            assertThat(context.get("absent")).isNull();
            connector.runtimeModels.invalidate();
            var reloaded = context.get("orders");
            assertThat(reloaded).isNotSameAs(table);
            assertThat(context.iterator().next().getValue()).isSameAs(reloaded);
            assertThat(frozen.declared().get("orders").fields().get("id"))
                    .isSameAs(reloaded.getNameFieldMap().get("id"));
            assertThat(frozen.declared().get("orders").declared()).containsEntry("id", "bigint");
        }
        assertThat(directory).doesNotExist();
    }

    @Test void aDamagedObservationCannotBecomeAReplacementSchema() throws Exception {
        try (var session = new PdkRuntimeModels()) {
            var body = new byte[]{1, 2, 3};
            var original = session.freeze(body, "mongodb", ConnectorError.CAPTURE_FAILED);
            var bound = session.bind(body, 3, original, value -> value.length);
            try (var children = java.nio.file.Files.list(session.directory())) {
                var file = children.filter(path -> path.getFileName().toString().startsWith("open-"))
                        .findFirst().orElseThrow();
                java.nio.file.Files.write(file, new byte[]{9});
            }
            session.invalidate();
            assertThatThrownBy(bound::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                assertThat(failure.getCause()).isInstanceOf(java.io.IOException.class);
            });
        }
    }

    @Test void overlappingOpensPromoteFromDiskAndReleaseOnlyTheirOwnObservations() {
        Path directory;
        var reads = new AtomicInteger();
        var decodes = new AtomicInteger();
        try (var remaining = new PdkRuntimeModels()) {
            byte[] body = new byte[2_200_000];
            var first = remaining.bind(body, "first", () -> {
                reads.incrementAndGet();
                return body;
            }, bytes -> "promoted-" + decodes.incrementAndGet());
            directory = remaining.directory();
            assertThat(first.get()).isEqualTo("first");
            try (var other = new PdkRuntimeModels()) {
                var second = other.bind(body, "second", () -> body, bytes -> "second");
                assertThat(other.directory()).isEqualTo(directory);
                assertThat(second.get()).isEqualTo("second");
                assertThat(first.get()).isEqualTo("promoted-1");
                assertThat(first.get()).isEqualTo("promoted-1");
                assertThat(reads).hasValue(0);
            }
            assertThat(directory).isDirectory();
            remaining.invalidate();
            assertThat(first.get()).isEqualTo("promoted-2");
            assertThat(reads).hasValue(1);
            assertThat(first.get()).isEqualTo("promoted-2");
        }
        assertThat(directory).doesNotExist();
    }

    @Test void pendingWarmYieldsToDemandAndCannotRefillAfterStop(@TempDir Path root) throws Exception {
        // The process-wide warm permits must not depend on earlier common-pool scheduling.
        isolated(root, root, QueuedWarm.class);
    }

    public static final class QueuedWarm {
        public static void main(String[] args) {
            var queued = new java.util.ArrayDeque<Runnable>();
            var body = new byte[] {1};
            try (var next = new PdkRuntimeModels(); var run = new PdkRuntimeModels()) {
                var first = run.seed(body, "first", queued::add);
                var late = run.seed(body, "late", queued::add);
                assertThat(queued).hasSize(2);
                assertThat(first.get(() -> { throw new AssertionError("duplicate read"); }, ignored -> "decoded"))
                        .isEqualTo("first");
                run.invalidate();
                queued.remove().run();
                assertThat(first.get(() -> body, ignored -> "refilled")).isEqualTo("refilled");
                var directory = run.directory();
                var current = next.bind(body, "current", () -> body, ignored -> "lost");
                run.close();
                run.close();
                queued.remove().run();
                assertThatThrownBy(() -> late.get(() -> body, ignored -> "stale")).isInstanceOf(IllegalStateException.class);
                assertThat(current.get()).isEqualTo("current");
                assertThat(directory).isDirectory();
            } finally {
                queued.forEach(Runnable::run);
            }
        }
    }

    @Test void overlappingMissesDecodeOneCopyForTheSameEntry() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var reads = new AtomicInteger();
        try (var workers = Executors.newFixedThreadPool(2); var models = new PdkRuntimeModels()) {
            var body = new byte[] {1};
            var entry = models.bind(body, new Object(), () -> {
                reads.incrementAndGet();
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("read stalled");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                return body;
            }, ignored -> new Object());
            models.invalidate();
            var first = workers.submit(entry::get);
            try {
                assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                var second = workers.submit(entry::get);
                release.countDown();
                assertThat(second.get(10, TimeUnit.SECONDS)).isSameAs(first.get(10, TimeUnit.SECONDS));
                assertThat(reads).hasValue(1);
            } finally {
                release.countDown();
            }
        }
    }

    @Test void closeDuringRefillCannotPublishIntoAnotherOpen() throws Exception {
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        try (var workers = Executors.newFixedThreadPool(2); var models = new PdkRuntimeModels()) {
            byte[] body = {1};
            var value = models.bind(body, "first", () -> {
                entered.countDown();
                try {
                    if (!resume.await(10, TimeUnit.SECONDS)) throw new AssertionError("refill did not resume");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(failure);
                }
                return body;
            }, bytes -> "reloaded");
            models.invalidate();
            var original = models.directory();
            var hot = models.bind(body, "hot", () -> body, bytes -> "unexpected");
            var read = workers.submit(value::get);
            try {
                assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                assertThat(workers.submit(hot::get).get(2, TimeUnit.SECONDS)).isEqualTo("hot");
                var close = workers.submit(models::close);
                close.get(3, TimeUnit.SECONDS);
                resume.countDown();
                assertThat(read.get(10, TimeUnit.SECONDS)).isEqualTo("reloaded");
            } finally {
                resume.countDown();
            }
            assertThatThrownBy(value::get).isInstanceOf(IllegalStateException.class);
            assertThat(original).doesNotExist();
            try (var next = new PdkRuntimeModels()) {
                assertThat(next.bind(body, "new", () -> body, bytes -> "new").get()).isEqualTo("new");
                assertThat(next.directory()).isNotEqualTo(original);
            }
        }
    }

    @Test void unavailableTempStorageStillEvictsAndReloadsFromTheOriginal(@TempDir Path root) throws Exception {
        var blocked = Files.createFile(root.resolve("not-a-directory"));
        isolated(root, blocked, NoDisk.class);
    }

    private static void isolated(Path root, Path temp, Class<?> scenario) throws Exception {
        var log = root.resolve("scenario.log");
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx64m", "-Djava.io.tmpdir=" + temp, "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                scenario.getName());
        for (var key : List.of("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS")) builder.environment().remove(key);
        var child = builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(child.waitFor(45, TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).withFailMessage("%s", Files.readString(log)).isZero();
        } finally {
            child.destroyForcibly();
        }
    }

    public static final class NoDisk {
        public static void main(String[] args) {
            var reads = new AtomicInteger();
            try (var models = new PdkRuntimeModels()) {
                byte[] body = new byte[128 * 1024];
                var first = models.bind(body, "initial", () -> {
                    reads.incrementAndGet();
                    return body;
                }, bytes -> "original");
                assertThat(first.get()).isEqualTo("initial");
                try (var other = new PdkRuntimeModels()) {
                    var second = other.bind(body, "second", () -> body, bytes -> "reloaded");
                    assertThat(second.get()).isEqualTo("second");
                }
                assertThat(first.get()).isEqualTo("original");
                assertThat(first.get()).isEqualTo("original");
                assertThat(reads).hasValue(1);
                assertThat(models.freeze(body, "source", ConnectorError.CAPTURE_FAILED).get()).isEqualTo(body);
            }
            assertThat(PdkRuntimeModels.activeSessions()).isZero();
        }
    }

    private interface Store extends SinkPreparationStore, PreparedTargetReader {}

    @Test void concurrentTargetMissesShareOnlyTheSameReceiptAndExecution() throws Exception {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 7);
        var key = new SinkPreparationStore.Key(scope, PipelineNode.Purpose.SYNC, "sink", "orders");
        var input = new SinkPreparationStore.Input(key, "a".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true);
        var changed = new SinkPreparationStore.Input(key, "b".repeat(64), input.policy(), true);
        var owner = new WorkloadOwner("node", "boot");
        var claim = new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline");
        var first = new WorkloadClaimFence(claim, owner, 3, 4, 1);
        var next = new WorkloadClaimFence(claim, owner, 3, 4, 2);
        var group = new PdkSinkPreparations.OpeningFacts();
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        try (var workers = Executors.newSingleThreadExecutor()) {
            var original = workers.submit(() -> group.load(input, first, () -> {
                entered.countDown();
                try {
                    if (!resume.await(10, TimeUnit.SECONDS)) throw new AssertionError("read stalled");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                return new byte[]{1};
            }));
            try {
                assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                var joined = group.load(input, first, () -> { throw new AssertionError("duplicate read"); });
                assertThat(joined).isNotDone();
                assertThat(group.load(input, next, () -> new byte[]{2}).join()).containsExactly(2);
                assertThat(group.load(changed, first, () -> new byte[]{3}).join()).containsExactly(3);
                resume.countDown();
                assertThat(original.get(10, TimeUnit.SECONDS)).isSameAs(joined);
                assertThat(joined.join()).containsExactly(1);
            } finally {
                resume.countDown();
            }
        }
        var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        assertThatThrownBy(() -> group.load(input, first, () -> { throw fenced; })).isSameAs(fenced);
        assertThat(group.load(input, first, () -> new byte[]{4}).join()).containsExactly(4);
    }

    @Test void resumedWritersKeepVerifiedModelsButReopenDescriptorsAndUseCurrentReceipts() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 7);
        var node = new PipelineNode("pipeline", "sink");
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                "pipeline"), new WorkloadOwner("node", "boot"), 3, 4, 1);
        var target = new TargetTable("orders", List.of(new TargetField("id", "bigint", true)));
        var prepared = PdkSinkPreparations.prepared(scope, node, PipelineNode.Purpose.SYNC, OnFullLoad.APPEND, true, target);
        var ready = new SinkPreparationStore.Snapshot(prepared.input(), java.util.UUID.randomUUID().toString(), 2,
                SinkPreparationStore.Phase.READY, claim, new SinkPreparationStore.Result(false));
        var batch = new PreparedTargetReader.Batch(List.of(ready), java.util.Set.of(prepared.input()));
        var original = mock(Store.class);
        var resumed = mock(Store.class);
        when(original.readReceipts(List.of(prepared.input()))).thenReturn(batch);
        when(resumed.readReceipts(List.of(prepared.input()))).thenReturn(batch);
        when(resumed.readPreparedTarget(prepared.input())).thenReturn(Optional.of(prepared.canonical()));
        Path directory;
        try (var run = new PdkSinkPreparations.RunModels(); var other = new PdkSinkPreparations.RunModels()) {
            PdkWriterModels.Model retained;
            var descriptors = new PdkSinkWriter.TableDescriptors(new TapTable(), new TapTable(), false);
            try (var writer = new PdkWriterModels()) {
                var receipts = new PdkSinkPreparations(original, scope, node, PipelineNode.Purpose.SYNC,
                        OnFullLoad.APPEND, true, new PdkSinkPreparations.OpeningFacts(run));
                receipts.requireReady(List.of(target));
                writer.bind("orders", target, null, receipts, "mongodb");
                retained = writer.get("orders");
                assertThat(writer.descriptors("orders", () -> descriptors)).isSameAs(descriptors);
                directory = run.cache.directory();
            }
            assertThat(directory).isDirectory();
            try (var writer = new PdkWriterModels(); var peer = new PdkWriterModels()) {
                var receipts = new PdkSinkPreparations(resumed, scope, node, PipelineNode.Purpose.SYNC,
                        OnFullLoad.APPEND, true, new PdkSinkPreparations.OpeningFacts(run));
                receipts.requireReady(List.of(target));
                writer.bind("orders", target, null, receipts, "mongodb");
                assertThat(writer.get("orders")).isSameAs(retained);
                assertThat(writer.descriptors("orders", () -> new PdkSinkWriter.TableDescriptors(
                        new TapTable(), new TapTable(), false))).isNotSameAs(descriptors);
                verify(resumed, never()).readPreparedTarget(any());
                run.cache.invalidate();
                assertThat(writer.get("orders").logical).isEqualTo(target);
                assertThat(writer.get("orders").logical).isEqualTo(target);
                verify(resumed).readPreparedTarget(prepared.input());
                verify(original, never()).readPreparedTarget(any());
                var separate = new PdkSinkPreparations(original, scope, node, PipelineNode.Purpose.SYNC,
                        OnFullLoad.APPEND, true, new PdkSinkPreparations.OpeningFacts(other));
                separate.requireReady(List.of(target));
                peer.bind("orders", target, null, separate, "mongodb");
                var independent = peer.get("orders");
                assertThat(independent).isNotSameAs(writer.get("orders"));
                run.close();
                assertThatThrownBy(() -> writer.get("orders")).isInstanceOf(IllegalStateException.class);
                assertThat(peer.get("orders")).isSameAs(independent);
            }
        }
        assertThat(directory).doesNotExist();
    }

    @Test void aColdPhysicalTargetRequiresTheOriginalReadyReceiptAndReusesItsBody() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 7);
        var node = new PipelineNode("pipeline", "sink");
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                "pipeline"), new WorkloadOwner("node", "boot"), 3, 4, 1);
        var target = new TargetTable("orders", List.of(new TargetField("id", "bigint", true)));
        var prepared = PdkSinkPreparations.prepared(scope, node, PipelineNode.Purpose.SYNC, OnFullLoad.APPEND, true, target);
        var store = mock(Store.class);
        var ready = new SinkPreparationStore.Snapshot(prepared.input(), java.util.UUID.randomUUID().toString(), 2,
                SinkPreparationStore.Phase.READY, claim, new SinkPreparationStore.Result(false));
        when(store.readReceipts(List.of(prepared.input()))).thenReturn(
                new PreparedTargetReader.Batch(List.of(ready), java.util.Set.of(prepared.input())));
        var failure = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        when(store.readPreparedTarget(prepared.input())).thenReturn(Optional.of(prepared.canonical())).thenThrow(failure);
        var receipts = new PdkSinkPreparations(store, scope, node, PipelineNode.Purpose.SYNC, OnFullLoad.APPEND, true);
        try (var models = new PdkRuntimeModels()) {
            var bytes = prepared.canonical();
            receipts.requireReady(List.of(target));
            var entry = models.bind(bytes, target, receipts.reload(target, () -> {
                throw new AssertionError("a modeled ready receipt must not pin another copy");
            }), raw -> PdkSinkPreparations.target(raw, null));
            models.invalidate();
            assertThat(entry.get()).isEqualTo(target).isNotSameAs(target);
            assertThat(entry.get()).isEqualTo(target);
            verify(store).readPreparedTarget(prepared.input());
            models.invalidate();
            assertThatThrownBy(entry::get).isSameAs(failure);
            verify(store, times(2)).readPreparedTarget(prepared.input());
        }
    }

    @Test void logicalKeysAndProjectedIndexesSurviveCompactionAndDiskPromotion() {
        var logical = new TargetTable("orders", List.of(new TargetField("id", "bigint", true)));
        var physical = new TargetTable("orders", List.of(new TargetField("_id", "bigint", true),
                new TargetField("id", "x".repeat(40_000), false)), List.of(new TargetIndex(List.of("id"), true)),
                null, List.of("id"), "a".repeat(64), true, true);
        var plan = new TargetIdentityPlan(TargetIdentityPlan.AUTOMATIC, "usable", physical,
                "id", "_id", List.of("id"), true, true);
        var compact = PdkSinkPreparations.FrozenTargets.of(Map.of("stream", logical), Map.of("stream", plan));
        assertThat(compact.logical()).containsEntry("stream", logical);
        assertThat(compact.physical()).containsEntry("stream", plan);
        try (var writer = new PdkWriterModels()) {
            writer.bind("stream", logical, plan, null, "mongodb");
            writer.bind("second", logical, plan, null, "mongodb");
            assertThat(writer.identities().get("stream")).isEqualTo(plan).isNotSameAs(plan);
            assertThat(writer.targets().get("stream")).isEqualTo(logical);
            assertThat(writer.targets().keySet()).containsExactly("stream", "second");
        }
    }
}
