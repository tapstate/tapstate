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

    private static SrsModelCache open(Path root, String node) {
        var cache = new SrsModelCache(1);
        cache.openDisk(root.toString(), "cluster", node, 16);
        return cache;
    }

    @org.junit.jupiter.api.Timeout(60)
    @Test void lockedAndUnrecognizedSlotsRemainUntouchedAcrossProcessRestarts(@TempDir Path root) throws Exception {
        Path legacy = Files.createDirectory(root.resolve("tapstate-srs-models-legacy"));
        Path sentinel = Files.writeString(legacy.resolve("keep"), "original");
        var holder = child(root, "first");
        try {
            assertThat(holder.inputReader().readLine()).isEqualTo("ready");
            Path slot = slot(root, legacy);
            var proof = Files.readString(slot.resolve("owner"));
            try (var contender = open(root, "first"); var other = open(root, "second")) {
                assertThat(resident(contender)).isOne();
                assertThat(resident(other)).isEqualTo(3);
                assertThat(Files.readString(slot.resolve("owner"))).isEqualTo(proof);
            }
            holder.getOutputStream().close();
            assertThat(holder.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(holder.exitValue()).isEqualTo(35);
            try (var restart = open(root, "first")) {
                assertThat(resident(restart)).isEqualTo(3);
            }
            assertThat(slot.resolve("data")).doesNotExist();
            Path link = Files.createSymbolicLink(slot.resolve("data"), legacy);
            try (var unsafeLink = open(root, "first")) {
                assertThat(resident(unsafeLink)).isOne();
                assertThat(link).isSymbolicLink();
            }
            Files.delete(link);
            Path marker = Files.writeString(slot.resolve("owner"), "unrecognized");
            try (var unknown = open(root, "first"); var unsafe = open(root, "../bad")) {
                assertThat(resident(unknown)).isOne();
                assertThat(resident(unsafe)).isOne();
            }
            assertThat(marker).hasContent("unrecognized");
            assertThat(sentinel).hasContent("original");
        } finally {
            if (holder.isAlive()) holder.destroyForcibly().waitFor();
        }
    }

    @Test void firstInventoryMustNotAdoptUnexpectedFiles(@TempDir Path root) throws Exception {
        try (var slot = SrsCacheDirectory.acquire(root, "cluster", "node")) {
            Files.createDirectory(slot.data());
            var foreign = Files.writeString(slot.data().resolve("unrelated"), "keep");
            assertThat(slot.record()).isFalse();
            assertThat(foreign).hasContent("keep");
        }
        try (var restart = open(root, "node")) {
            assertThat(resident(restart)).isOne();
        }
    }

    @org.junit.jupiter.api.Timeout(60)
    @Test void replacingTheMarkerCannotTransferAnActiveSlot(@TempDir Path root) throws Exception {
        var holder = child(root, "first");
        try {
            assertThat(holder.inputReader().readLine()).isEqualTo("ready");
            Path slot = slot(root, null);
            var marker = slot.resolve("owner");
            var moved = Files.move(marker, root.resolve("original"));
            Files.copy(moved, marker);
            var dataKey = Files.readAttributes(slot.resolve("data"),
                    java.nio.file.attribute.BasicFileAttributes.class).fileKey();
            try (var contender = open(root, "first")) {
                assertThat(resident(contender)).isOne();
                assertThat(Files.readAttributes(slot.resolve("data"),
                        java.nio.file.attribute.BasicFileAttributes.class).fileKey()).isEqualTo(dataKey);
                assertThat(marker).hasSameBinaryContentAs(moved);
            }
            holder.getOutputStream().write(1);
            holder.getOutputStream().close();
            assertThat(holder.waitFor(15, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(holder.exitValue()).isEqualTo(35);
        } finally {
            if (holder.isAlive()) holder.destroyForcibly().waitFor();
        }
    }

    @Test void interruptedRecordCannotAuthorizeCleanup(@TempDir Path root) throws Exception {
        try (var slot = SrsCacheDirectory.acquire(root, "cluster", "node")) {
            Thread.currentThread().interrupt();
            try {
                org.assertj.core.api.Assertions.assertThatThrownBy(slot::record)
                        .isInstanceOf(java.nio.channels.ClosedByInterruptException.class);
            } finally {
                Thread.interrupted();
            }
            assertThat(slot.held()).isFalse();
            assertThat(slot.canCloseTier()).isFalse();
        }
        try (var restart = open(root, "node")) {
            assertThat(resident(restart)).isOne();
        }
    }

    private static Path slot(Path root, Path legacy) throws Exception {
        try (var children = Files.list(root)) {
            return children.filter(path -> !path.equals(legacy)).findFirst().orElseThrow();
        }
    }

    private static void assertOnlyMarker(Path root) throws java.io.IOException {
        try (var paths = Files.walk(root)) {
            assertThat(paths.filter(Files::isRegularFile).map(path -> path.getFileName().toString())).containsExactly("owner");
        }
    }

    private static long resident(SrsModelCache cache) {
        var tokens = java.util.stream.IntStream.range(0, 3)
                .mapToObj(i -> cache.committed(SCOPE, model("orders", 1, i))).toList();
        return tokens.stream().filter(token -> cache.get(SCOPE, token) != null).count();
    }

    private static Process child(Path root, String node) throws Exception {
        return new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-Xmx128m",
                "-cp", System.getProperty("java.class.path"), Holder.class.getName(), root.toString(), node)
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
    }

    @Test void processExitLeavesACompleteInventoryForColdRebuild(@TempDir Path root) throws Exception {
        runNode(root, "bound");
        assertThat(Files.isDirectory(slot(root, null).resolve("data"))).isTrue();
        runNode(root, "bound");
    }

    @Test void admissionAfterFirstHeapAccessEnablesDisk(@TempDir Path root) throws Exception {
        runNode(root, "early");
    }

    private static void runNode(Path root, String mode) throws Exception {
        var child = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-Xmx128m",
                "-Djava.io.tmpdir=" + root.toRealPath(), "-cp", System.getProperty("java.class.path"),
                NodeProbe.class.getName(), mode).inheritIO().start();
        try {
            assertThat(child.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).isZero();
        } finally {
            if (child.isAlive()) child.destroyForcibly().waitFor();
        }
    }

    public static class NodeProbe {
        public static void main(String[] args) {
            if (args[0].equals("early")) SrsModelCache.node().get(SCOPE, "miss");
            SrsModelCache.bind("cluster", "first");
            var cache = SrsModelCache.node();
            var tokens = java.util.stream.IntStream.range(0, 270)
                    .mapToObj(i -> cache.committed(SCOPE, model("orders", 1, i))).toList();
            assertThat(tokens.stream().filter(token -> cache.get(SCOPE, token) != null).count()).isEqualTo(270);
            System.exit(0);
        }
    }

    public static class Holder {
        public static void main(String[] args) throws Exception {
            var cache = open(Path.of(args[0]), args[1]);
            assertThat(resident(cache)).isEqualTo(3);
            System.out.println("ready");
            boolean replaced = System.in.read() == 1;
            assertThat(resident(cache)).isEqualTo(replaced ? 1 : 3);
            Runtime.getRuntime().halt(35);
        }
    }

    @Test void oneHeapSlotAcrossTasksReloadsExactVersionsFromDiskAndColdStartIsEmpty(@TempDir Path root) throws Exception {
        var originals = List.of(model("a", 1, 0), model("a", 1, 1), model("a", 2, 0), model("b", 1, 0));
        List<String> tokens;
        try (var cache = open(root, "node")) {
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
        assertOnlyMarker(root);
        try (var cache = open(root, "node")) {
            for (var token : tokens) assertThat(cache.get(SCOPE, token)).isNull();
        }
    }

    @Test void diskFailureLeavesBoundedHeapAndOversizedEntriesBypassBothTiers(@TempDir Path root) throws Exception {
        try (var cache = open(Files.createFile(root.resolve("file")), "node")) {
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

    @Test void stoppingTheCacheTwiceLeavesOnlyMisses(@TempDir Path root) throws Exception {
        var body = model("a", 1, 0);
        var cache = open(root, "node");
        var token = cache.committed(SCOPE, body);
        try (cache) {
            assertThat(cache.get(SCOPE, token)).isEqualTo(body);
        }
        cache.close();
        assertThat(cache.get(SCOPE, token)).isNull();
        assertThat(cache.committed(SCOPE, body)).isNull();
        assertOnlyMarker(root);
    }
}
