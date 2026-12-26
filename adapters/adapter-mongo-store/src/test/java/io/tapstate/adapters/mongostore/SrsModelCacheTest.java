package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsModel;
import io.tapstate.spi.store.SrsModelKey;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

class SrsModelCacheTest {
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 1, "cache");

    private static SrsModel model(String chain, int epoch, int version) {
        var key = new SrsModelKey(chain, "orders", "cache", epoch, version);
        return new SrsModel(key, "ring-" + chain, new SourceTable("orders",
                List.of(new SourceField("id", "integer"), new SourceField("value_" + version, "varchar")),
                List.of("id"), List.of()), version);
    }

    @Test void oneHeapSlotAcrossTasksReloadsExactVersionsFromDiskAndColdStartIsEmpty(@TempDir Path root) {
        var originals = List.of(model("a", 1, 0), model("a", 1, 1), model("a", 2, 0), model("b", 1, 0));
        List<String> tokens;
        try (var cache = new SrsModelCache(root, 1, 16)) {
            tokens = originals.stream().map(model -> cache.committed(SCOPE, model)).toList();
            assertThat(tokens).doesNotContainNull().doesNotHaveDuplicates();
            int reloaded = 0;
            for (int i = 0; i < tokens.size(); i++) {
                var loaded = cache.get(SCOPE, tokens.get(i));
                assertThat(loaded).isEqualTo(originals.get(i));
                if (loaded != originals.get(i)) reloaded++;
            }
            assertThat(reloaded).isGreaterThanOrEqualTo(3);
            var token = tokens.getFirst();
            assertThat(SrsModelCache.restore(SCOPE, token, new byte[] {0})).isNull();
            var other = MongoSrsModelStore.document(originals.getLast());
            var json = org.bson.json.JsonWriterSettings.builder().outputMode(org.bson.json.JsonMode.EXTENDED).build();
            var bytes = other.toJson(json).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            assertThat(SrsModelCache.restore(SCOPE, tokens.getLast(), bytes)).isEqualTo(originals.getLast());
            assertThat(SrsModelCache.restore(SCOPE, token, bytes)).isNull();
            assertThat(SrsModelCache.restore(new CacheBusinessScope("cluster", 2, "cache"), tokens.getLast(), bytes)).isNull();
        }
        assertThat(root).isEmptyDirectory();
        try (var cache = new SrsModelCache(root, 1, 16)) {
            for (var token : tokens) assertThat(cache.get(SCOPE, token)).isNull();
        }
    }

    @Test void diskFailureLeavesBoundedHeapAndOversizedEntriesBypassBothTiers(@TempDir Path root) throws Exception {
        try (var cache = new SrsModelCache(Files.createFile(root.resolve("file")), 1, 16)) {
            var first = model("a", 1, 0);
            var token = cache.committed(SCOPE, first);
            assertThat(cache.get(SCOPE, token)).isSameAs(first);
            var other = cache.committed(SCOPE, model("b", 1, 0));
            assertThat(List.of(token, other).stream().filter(key -> cache.get(SCOPE, key) != null).count()).isOne();
            var wide = new SrsModel(first.key(), first.ringName(), new SourceTable("orders",
                    List.of(new SourceField("id", "x".repeat(65536))), List.of("id"), List.of()), 0);
            assertThat(cache.committed(SCOPE, wide)).isNull();
        }
    }

    @Test void stoppingTheCacheTwiceLeavesOnlyMisses(@TempDir Path root) {
        var body = model("a", 1, 0);
        var cache = new SrsModelCache(root, 1, 16);
        var token = cache.committed(SCOPE, body);
        try (cache) {
            assertThat(cache.get(SCOPE, token)).isEqualTo(body);
        }
        cache.close();
        assertThat(cache.get(SCOPE, token)).isNull();
        assertThat(cache.committed(SCOPE, body)).isNull();
        assertThat(root).isEmptyDirectory();
    }
}
