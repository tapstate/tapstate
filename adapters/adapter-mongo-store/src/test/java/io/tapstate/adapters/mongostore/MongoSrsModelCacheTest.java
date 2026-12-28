package io.tapstate.adapters.mongostore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsModel;
import io.tapstate.spi.store.SrsModelKey;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MongoSrsModelCacheTest {
    private final MongoSrsModelStore store = new MongoSrsModelStore(mock(MongoClient.class),
            mock(MongoDatabase.class), new CacheBusinessScope("cluster", 1, "cache"));

    private static SrsModel model(int table, int epoch, int version, String type) {
        String name = "orders" + table;
        var key = new SrsModelKey("chain", name, "cache", epoch, version);
        return new SrsModel(key, "ring-" + name,
                new SourceTable(name, List.of(new SourceField("id", type)), List.of("id"), List.of()), version);
    }

    @Test void aWarmBodyCannotMaskAnAbsentOrMalformedOriginalIdentity() {
        var original = model(1, 1, 0, "int");
        try (var copies = store.openPublishedModels()) {
            copies.remember(original);
            var row = MongoSrsModelStore.document(original);
            assertThat(store.decode(row)).isSameAs(copies.find(original.key()).orElseThrow());
            row.remove("_id");
            assertUnreadable(row);
            row.put("_id", "raw-secret-sentinel");
            assertUnreadable(row);
            row.put("_id", MongoSrsModelStore.key(model(2, 1, 0, "int").key()));
            assertUnreadable(row);
        }
    }

    @Test void malformedNestedKeysKeepTheRebuildDiagnosticWithOrWithoutAWarmBody() {
        var original = model(1, 1, 0, "int");
        var row = MongoSrsModelStore.document(original);
        var id = row.get("_id", org.bson.Document.class);
        var context = id.get("captureContext", org.bson.Document.class);
        context.remove("epoch");
        assertUnreadable(row);
        context.put("epoch", "raw-secret-sentinel");
        assertUnreadable(row);
        context.put("epoch", 1L);
        id.put("modelVersion", 0);
        assertUnreadable(row);
        id.put("modelVersion", 0L);
        id.put("chain", 12);
        assertUnreadable(row);
        id.put("captureContext", null);
        assertUnreadable(row);
    }

    private void assertUnreadable(org.bson.Document row) {
        assertThatThrownBy(() -> MongoSrsModelStore.decodeBody(row, model(1, 1, 0, "int")))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        assertThatThrownBy(() -> store.decode(row)).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
            assertThat(error.getMessage()).doesNotContain("raw-secret-sentinel");
        });
    }

    @Test void aFailingManagerCannotSkipRetirementOfAnEmptyDirectory(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path root) throws Exception {
        var path = java.nio.file.Files.createDirectory(root.resolve("owned"));
        var manager = mock(org.ehcache.PersistentCacheManager.class);
        org.mockito.Mockito.doThrow(new IllegalStateException("close failed")).when(manager).close();
        org.mockito.Mockito.doThrow(new IllegalStateException("destroy failed")).when(manager).destroy();
        MongoSrsModelCache.dispose(path, manager);
        assertThat(path).doesNotExist();
        org.mockito.Mockito.verify(manager).destroy();
    }

    @Test void aMalformedForeignRowIsUnreadableBeforeCheckingItsScope() {
        var row = MongoSrsModelStore.document(model(1, 1, 0, "int"));
        row.put("_id", MongoSrsModelStore.key(new SrsModelKey("chain", "orders1", "foreign", 1, 0)));
        assertThatThrownBy(() -> MongoSrsModelStore.decodeBody(row, model(1, 1, 0, "int")))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        assertThatThrownBy(() -> store.decode(row)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
        row.remove("formatVersion");
        assertUnreadable(row);
    }

    @Test void aConflictOutsideTheDiskTierAlsoInvalidatesThePriorBinding() {
        var original = model(1, 1, 0, "int");
        try (var copies = store.openPublishedModels()) {
            copies.remember(original);
            copies.remember(model(1, 1, 0, "x".repeat(8_388_608)));
            assertThat(copies.find(original.key())).isEmpty();
        }
    }

    @Test void conflictingImmutableCopiesDisableOnlyTheOffendingSession() {
        var original = model(1, 1, 0, "int");
        try (var first = new MongoSrsModelCache(); var other = new MongoSrsModelCache()) {
            first.remember(original);
            other.remember(original);
            first.remember(model(1, 1, 0, "text"));
            assertThat(first.find(original.key())).isEmpty();
            assertThat(other.find(original.key())).contains(original);
            assertThat(store.decode(MongoSrsModelStore.document(original))).isEqualTo(original);
        }
    }

    @Test void heapOverflowAndDiskOnlyModelsKeepTheirExactVersions() {
        try (var copies = store.openPublishedModels()) {
            var type = "a".repeat(32_768);
            for (int i = 0; i < 128; i++) copies.remember(model(i, 1, 0, type));
            var next = model(0, 2, 0, "current");
            var changed = model(0, 1, 1, "changed");
            copies.remember(next);
            copies.remember(changed);
            for (int i = 0; i < 128; i++) {
                var expected = model(i, 1, 0, type);
                assertThat(copies.find(expected.key())).contains(expected);
            }
            assertThat(copies.find(next.key())).contains(next);
            assertThat(copies.find(changed.key())).contains(changed);
            var oversized = model(129, 1, 0, "x".repeat(1_048_577));
            copies.remember(oversized);
            copies.remember(model(130, 1, 0, "y".repeat(1_048_577)));
            assertThat(copies.find(oversized.key())).contains(oversized);
            var wide = model(131, 1, 0, "z".repeat(2_097_152));
            copies.remember(wide);
            assertThat(copies.find(wide.key())).contains(wide);
            assertThat(copies.find(wide.key()).orElseThrow()).isNotSameAs(wide);
            var uncached = model(132, 1, 0, "z".repeat(8_388_608));
            copies.remember(uncached);
            assertThat(copies.find(uncached.key())).isEmpty();
        }
    }

    @Test void overlappingCapturesUseOnePoolAndReleaseOnlyTheirOwnEntries() throws Exception {
        var one = model(1, 1, 0, "first");
        var two = model(1, 1, 0, "second");
        var gate = new CyclicBarrier(2);
        java.nio.file.Path original;
        try (var a = new MongoSrsModelCache(); var b = new MongoSrsModelCache();
                var workers = Executors.newFixedThreadPool(2)) {
            var write = workers.submit(() -> {
                gate.await(10, TimeUnit.SECONDS);
                a.remember(one);
                return a.find(one.key());
            });
            gate.await(10, TimeUnit.SECONDS);
            b.remember(two);
            assertThat(write.get(10, TimeUnit.SECONDS)).contains(one);
            original = a.directory();
            assertThat(original).isDirectory().isEqualTo(b.directory());
            assertThat(java.nio.file.Files.getPosixFilePermissions(original))
                    .isEqualTo(java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
            var shared = model(2, 1, 0, "same");
            a.remember(shared);
            b.remember(shared);
            var stopped = workers.submit(a::close);
            assertThat(b.find(two.key())).contains(two);
            stopped.get(10, TimeUnit.SECONDS);
            a.remember(one);
            assertThat(b.find(shared.key())).contains(shared);
            assertThat(a.find(one.key())).isEmpty();
            assertThat(b.find(two.key())).contains(two);
        }
        assertThat(original).doesNotExist();
        try (var restarted = new MongoSrsModelCache()) {
            assertThat(restarted.find(one.key())).isEmpty();
            restarted.remember(one);
            assertThat(restarted.directory()).isDirectory().isNotEqualTo(original);
        }
    }
}
