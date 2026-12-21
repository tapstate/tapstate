package io.tapstate.adapters.pdk;

import io.tapstate.core.catalog.ConnectorCatalogEntry;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ConnectorArtifactHoldings;
import io.tapstate.spi.store.ConnectorArtifactMetadata;
import io.tapstate.spi.store.ConnectorArtifactMetadata.Origin;
import io.tapstate.spi.store.ConnectorCatalogStore;
import io.tapstate.spi.store.ContentHash;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.RequiredNoteStore;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LocalConnectorArtifactsTest {
    @TempDir
    Path work;

    @Test
    void failedUploadKeepsTheReadFailureWhenStagingCleanupAlsoFails() throws IOException {
        var installer = installer(new Cache(), (hash, output) -> false);
        var original = new IOException("Upload stream interrupted");
        var brokenUpload = new InputStream() {
            @Override public int read() throws IOException {
                try (var paths = Files.walk(work)) {
                    var staged = paths.filter(path -> path.getFileName().toString().startsWith(".connector-"))
                            .findFirst().orElseThrow();
                    Files.delete(staged);
                    Files.createDirectory(staged);
                    Files.createFile(staged.resolve("keep"));
                }
                throw original;
            }
        };

        assertThatThrownBy(() -> installer.stage(brokenUpload, bytes -> {}))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.LOAD_FAILED);
                    assertThat(failure.getCause()).isSameAs(original);
                    assertThat(original.getSuppressed()).hasOnlyElementsOfType(java.nio.file.DirectoryNotEmptyException.class)
                            .hasSize(1);
                });
    }

    @Test
    void missingArtifactKeepsTheFileReadCauseForHashingAndDropInstall() {
        Path missing = work.resolve("missing.jar");
        var installer = installer(new Cache(), (hash, output) -> false);

        for (ThrowingCallable read : List.<ThrowingCallable>of(
                () -> ConnectorArtifactRegistrar.hashOf(missing), () -> installer.installDrop(missing))) {
            assertThatThrownBy(read).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ConnectorError.ARTIFACT_UNREADABLE);
                assertThat(failure.args()).containsEntry("artifact", "missing.jar");
                assertThat(failure.getCause()).isInstanceOf(java.nio.file.NoSuchFileException.class);
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.NullSource
    @org.junit.jupiter.params.provider.ValueSource(strings = "orders")
    void stagingAnArtifactRetainsTheInstallRecordWriteFailure(String expectedId) throws IOException {
        Path source = artifact("2.9.3");
        String hash = ContentHash.of(Files.readAllBytes(source));
        var installer = installer(new Cache(), (id, output) -> false);
        try (var input = Files.newInputStream(source); var staged = installer.stage(input, bytes -> {})) {
            Path record = Files.createDirectory(work.resolve("plugins").resolve(hash + ".json"));
            Files.createFile(record.resolve("keep"));
            assertThatThrownBy(() -> staged.install(Origin.UPLOAD, expectedId, hash))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.LOAD_FAILED);
                        assertThat(failure.args()).containsEntry("connector", expectedId == null ? "upload" : expectedId);
                        assertThat(failure.getCause()).isInstanceOf(IOException.class);
                    });
        }
    }

    @Test
    void legacyArtifactReadFailurePreservesCauseAndCleansTheStagingFile() throws IOException {
        var original = new IOException("Legacy artifact read interrupted");
        var installer = installer(new Cache(), (hash, output) -> { throw original; });
        var notes = org.mockito.Mockito.mock(RequiredNoteStore.class);
        var owner = new RequiredNoteOwner(1, "pdk.chain.chain", RequiredNoteOwner.Kind.CHAIN, "chain", 0);
        var scope = new RequiredNoteScope(owner, 1);
        var origin = new RequiredNoteOrigin("orders", "a".repeat(64), new byte[]{1});

        assertThatThrownBy(() -> installer.resolveRetained(notes, scope, origin))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.LOAD_FAILED);
                    assertThat(failure.getCause()).isSameAs(original);
                });
        try (var files = Files.list(work.resolve("plugins"))) {
            assertThat(files.map(file -> file.getFileName().toString())).noneMatch(name -> name.startsWith(".legacy-connector-"));
        }
    }

    @Test
    void retainingAnArtifactKeepsTheCauseIfItsBundledCopyDisappears() throws IOException {
        Path source = artifact("2.9.3");
        String hash = ContentHash.of(Files.readAllBytes(source));
        var installer = installer(new Cache(), (id, output) -> false);
        installer.registerBundle(source, "orders", hash, Files.size(source));
        var ref = installer.resolve("orders", hash);
        Files.delete(source);

        assertThatThrownBy(() -> installer.retain(ref)).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(ConnectorError.LOAD_FAILED);
            assertThat(failure.getCause()).isInstanceOf(java.nio.file.NoSuchFileException.class);
        });
    }

    @Test
    void repeatedResolutionVerifiesCurrentBytesEvenWhenThePathAndModificationTimeAreUnchanged() throws IOException {
        var inspector = org.mockito.Mockito.spy(new ConnectorIntrospector());
        var cache = new Cache();
        var installer = new LocalConnectorArtifacts(work.resolve("plugins"), inspector, cache,
                cache.specs, cache, "node", (hash, output) -> false, () -> List.of("orders"), "2.0.11-SNAPSHOT");
        var file = artifact("2.9.3");
        byte[] bytes = Files.readAllBytes(file);
        var hash = ContentHash.of(bytes);
        installer.registerBundle(file, "orders", hash, bytes.length);
        org.mockito.Mockito.clearInvocations(inspector);
        var selected = installer.resolve("orders");
        var retained = installer.resolve("orders", hash);
        assertThat(retained.spec()).isEqualTo(selected.spec());
        assertThat(retained.className()).isEqualTo(selected.className());
        org.mockito.Mockito.verify(inspector).introspect(List.of(file));
        var modified = Files.getLastModifiedTime(file);
        bytes[0] ^= 1;
        Files.write(file, bytes);
        Files.setLastModifiedTime(file, modified);
        for (ThrowingCallable resolve : List.<ThrowingCallable>of(
                () -> installer.resolve("orders"), () -> installer.resolve("orders", hash))) {
            assertThatThrownBy(resolve).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ConnectorError.LOAD_FAILED));
        }
        bytes[0] ^= 1;
        Files.write(file, bytes);
        assertThat(installer.resolve("orders", hash).contentHash()).isEqualTo(hash);

        var newer = artifact("2.9.12");
        var next = ContentHash.of(Files.readAllBytes(newer));
        installer.registerBundle(newer, "orders", next, Files.size(newer));
        org.mockito.Mockito.clearInvocations(inspector);
        assertThat(installer.resolve("orders").contentHash()).isEqualTo(next);
        org.mockito.Mockito.verify(inspector).introspect(List.of(newer));
        assertThat(installer.resolve("orders", hash).contentHash()).isEqualTo(hash);
        org.mockito.Mockito.verify(inspector).introspect(List.of(file));
    }

    @Test
    void distinctVersionsRemainAvailableByHashAfterAnOfflineCacheRebuild() throws IOException {
        var cache = new Cache();
        var installer = installer(cache, (hash, output) -> { throw new AssertionError("Unexpected GridFS"); });
        Path original = artifact("2.9.3");
        Path replacement = artifact("2.9.12");
        var old = install(installer, original);
        var next = install(installer, replacement);

        assertThat(installer.resolve("orders").contentHash()).isEqualTo(next);
        assertThat(installer.resolve("orders", old).contentHash()).isEqualTo(old);
        assertThat(cache.byHash).hasSize(2);

        var rebuilt = installer(new Cache(), (hash, output) -> { throw new AssertionError("Unexpected GridFS"); });
        rebuilt.restore();
        assertThat(rebuilt.versions()).extracting(ConnectorArtifactMetadata::sha256).containsExactly(next, old);
        assertThat(rebuilt.resolve("orders", old).contentHash()).isEqualTo(old);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void localMigrationPrefersExistingBytesAndLosingTheCopyCannotReadGridFsAgain(boolean alreadyLocal) throws IOException {
        Path original = artifact("2.9.3");
        String hash = ContentHash.of(Files.readAllBytes(original));
        var cache = new Cache();
        if (alreadyLocal) {
            Path plugins = Files.createDirectories(work.resolve("plugins"));
            Files.copy(original, plugins.resolve(hash + ".jar"));
        }
        var copies = new AtomicInteger();
        LocalConnectorArtifacts.LegacyArtifact legacy = (requested, output) -> {
            assertThat(requested).isEqualTo(hash);
            copies.incrementAndGet();
            Files.copy(original, output);
            return true;
        };
        var ready = new AtomicBoolean();
        var notes = (RequiredNoteStore) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{RequiredNoteStore.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "localArtifactReady" -> ready.get();
                    case "markLocalArtifactReady" -> {
                        assertThat(Files.exists(work.resolve("plugins").resolve(hash + ".jar"))).isTrue();
                        assertThat(cache.byHash).containsKey(hash);
                        assertThat(cache.forNode("node")).extracting(ConnectorArtifactHoldings.Held::sha256).contains(hash);
                        assertThat(new ConnectorInstallRecords(work.resolve("plugins")).read(hash))
                                .get().extracting(ConnectorInstallRecords.Installation::state).isEqualTo(ConnectorInstallRecords.State.COMPLETE);
                        ready.set(true);
                        yield null;
                    }
                    default -> throw new AssertionError(method.getName());
                });
        var owner = new RequiredNoteOwner(1, "pdk.chain.chain", RequiredNoteOwner.Kind.CHAIN, "chain", 0);
        var scope = new RequiredNoteScope(owner, 1);
        var origin = new RequiredNoteOrigin("orders", hash, new byte[]{1});
        var installer = installer(cache, legacy);

        assertThat(installer.resolveRetained(notes, scope, origin).contentHash()).isEqualTo(hash);
        assertThat(ready).isTrue();
        assertThat(copies).hasValue(alreadyLocal ? 0 : 1);

        var restarted = installer(cache, legacy);
        restarted.restore();
        assertThat(restarted.resolveRetained(notes, scope, origin).contentHash()).isEqualTo(hash);
        Files.delete(work.resolve("plugins").resolve(hash + ".jar"));
        assertThatThrownBy(() -> restarted.resolveRetained(notes, scope, origin)).isInstanceOfSatisfying(
                TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.LOCAL_ARTIFACT_UNAVAILABLE);
                    assertThat(failure.args()).containsEntry("hash", hash);
                });
        assertThat(copies).hasValue(alreadyLocal ? 0 : 1);

        var missingAtBoot = installer(cache, legacy);
        missingAtBoot.restore();
        assertThat(cache.forNode("node")).isEmpty();
        assertThatThrownBy(() -> missingAtBoot.resolveRetained(notes, scope, origin)).isInstanceOfSatisfying(
                TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.LOCAL_ARTIFACT_UNAVAILABLE);
                    assertThat(failure.args()).containsEntry("hash", hash);
                });
        assertThat(copies).hasValue(alreadyLocal ? 0 : 1);
    }

    @Test
    void reclaimsOnlyAnEligibleUnreferencedOldInstallationAndReopensIdenticalBytes() throws Exception {
        var cache = new Cache();
        var runtime = installer(cache, (hash, output) -> { throw new AssertionError("Unexpected GridFS"); });
        Path original = artifact("2.9.3");
        String old = install(runtime, original);
        String latest = install(runtime, artifact("2.9.12"));
        var oldRef = runtime.resolve("orders", old);
        Path oldJar = work.resolve("plugins").resolve(old + ".jar");
        Path oldRecord = work.resolve("plugins").resolve(old + ".json");
        var eligible = Set.of("orders");

        ConnectorClassLoader originalLoader;
        try (var first = oldRef.acquireLoader(); var second = oldRef.acquireLoader()) {
            originalLoader = first.loader();
            first.close();
            runtime.reclaim(eligible, () -> Set.of());
            assertThat(oldJar).exists();
            assertThat(oldRecord).exists();
            assertThat(second.loader()).isSameAs(originalLoader);
        }

        runtime.reclaim(Set.of(), Set::of);
        assertThat(oldJar).exists();
        try (var check = oldRef.acquireLoader()) {
            assertThat(check.loader()).isSameAs(originalLoader);
        }

        runtime.reclaim(eligible, () -> Set.of(old));
        assertThat(oldJar).exists();
        assertThat(oldRecord).exists();
        try (var check = oldRef.acquireLoader()) {
            assertThat(check.loader()).isNotSameAs(originalLoader);
        }

        runtime.reclaim(eligible, Set::of);
        assertThat(oldJar).doesNotExist();
        assertThat(oldRecord).doesNotExist();
        assertThat(cache.forNode("node")).extracting(ConnectorArtifactHoldings.Held::sha256).containsExactly(latest);
        assertThat(runtime.resolve("orders").contentHash()).isEqualTo(latest);
        assertThatThrownBy(oldRef::acquireLoader).isInstanceOf(TapstateException.class);

        assertThat(install(runtime, original)).isEqualTo(old);
        try (var reopened = runtime.resolve("orders", old).acquireLoader()) {
            assertThat(reopened.loader()).isNotSameAs(originalLoader);
        }
    }

    @Test
    void sweepWaitsForDurableReferencePublication() throws Exception {
        var runtime = installer(new Cache(), (hash, output) -> { throw new AssertionError("Unexpected GridFS"); });
        String old = install(runtime, artifact("2.9.3"));
        install(runtime, artifact("2.9.12"));
        var entered = new java.util.concurrent.CountDownLatch(1);
        var scanning = new java.util.concurrent.CountDownLatch(1);
        var retained = new AtomicBoolean();
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var writer = executor.submit(() -> runtime.withArtifactRetention(() -> {
                runtime.retain(runtime.resolve("orders", old));
                entered.countDown();
                try {
                    assertThat(scanning.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                retained.set(true);
                return null;
            }));
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var sweep = executor.submit(() -> {
                scanning.countDown();
                runtime.reclaim(Set.of("orders"), () -> retained.get() ? Set.of(old) : Set.of());
                return null;
            });
            writer.get(5, java.util.concurrent.TimeUnit.SECONDS);
            sweep.get(5, java.util.concurrent.TimeUnit.SECONDS);
        }
        assertThat(runtime.resolve("orders", old).contentHash()).isEqualTo(old);
    }

    @Test
    void anOldBundledArtifactKeepsItsImageCopyAfterItsRetainedLocalCopyIsReclaimed() throws IOException {
        var cache = new Cache();
        var runtime = installer(cache, (hash, output) -> { throw new AssertionError("Unexpected GridFS"); });
        Path bundled = artifact("2.9.3");
        String bundledHash = ContentHash.of(Files.readAllBytes(bundled));
        long size = Files.size(bundled);
        assertThatThrownBy(() -> runtime.registerBundle(bundled, "orders", bundledHash, size + 1L))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> runtime.registerBundle(bundled, "orders", "b".repeat(64), size))
                .isInstanceOf(TapstateException.class);
        assertThat(runtime.registerBundle(bundled, "orders", bundledHash, size).newlyRegistered()).isTrue();
        assertThat(runtime.registerBundle(bundled, "orders", bundledHash, size).newlyRegistered()).isFalse();
        assertThat(cache.byHash.get(bundledHash).origin()).isEqualTo(Origin.BUNDLE);
        assertThat(runtime.resolve("orders", bundledHash).classpath()).containsExactly(bundled);

        String latest = install(runtime, artifact("2.9.12"));
        runtime.retain(runtime.resolve("orders", bundledHash));
        Path retained = work.resolve("plugins").resolve(bundledHash + ".jar");
        assertThat(Files.readAllBytes(retained)).isEqualTo(Files.readAllBytes(bundled));
        assertThat(runtime.cacheIdentity("orders")).isEqualTo(latest);
        runtime.reclaim(Set.of("orders"), () -> Set.of(bundledHash));
        assertThat(retained).exists();

        runtime.reclaim(Set.of("orders"), Set::of);
        assertThat(retained).doesNotExist();
        assertThat(bundled).exists();
        assertThat(runtime.resolve("orders", bundledHash).classpath()).containsExactly(bundled);
        assertThat(runtime.resolve("orders").contentHash()).isEqualTo(latest);
        assertThat(cache.forNode("node")).extracting(ConnectorArtifactHoldings.Held::sha256)
                .containsExactlyInAnyOrder(bundledHash, latest);
    }

    @Test
    void aJarRequiringANewerHostNeverReplacesTheInstalledCompatibleVersion() throws IOException {
        var cache = new Cache();
        var runtime = new LocalConnectorArtifacts(work.resolve("plugins"), new ConnectorIntrospector(), cache,
                cache.specs, cache, "node", (hash, output) -> { throw new AssertionError("Unexpected GridFS"); },
                () -> List.of("orders"), "2.0.8-SNAPSHOT");
        var original = artifact("2.8.0", "2.8");
        String installed = install(runtime, original);
        var incompatible = artifact("2.9.12");

        assertThatThrownBy(() -> install(runtime, incompatible)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ConnectorError.API_LEVEL_UNKNOWN));
        assertThat(runtime.resolve("orders").contentHash()).isEqualTo(installed);
        assertThat(cache.byHash).containsOnlyKeys(installed);
        assertThat(cache.forNode("node")).extracting(ConnectorArtifactHoldings.Held::sha256).containsExactly(installed);
    }

    @Test
    void aDropStaysAvailableForRetryWhenTheOfficialPolicyChanges() throws IOException {
        var cache = new Cache();
        var supported = new AtomicBoolean(false);
        var runtime = new LocalConnectorArtifacts(work.resolve("plugins"), new ConnectorIntrospector(), cache,
                cache.specs, cache, "node", (hash, output) -> { throw new AssertionError("Unexpected GridFS"); },
                () -> supported.get() ? List.of("orders") : List.of(), "2.0.11-SNAPSHOT");
        Path dropped = Files.copy(artifact("2.9.3"), work.resolve("dropped.jar"));
        String hash = ContentHash.of(Files.readAllBytes(dropped));
        assertThatThrownBy(() -> runtime.installDrop(dropped)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ConnectorError.NOT_OFFICIAL));
        assertThat(dropped).exists();
        assertThat(runtime.registryView().hasArtifact(hash)).isFalse();

        supported.set(true);
        assertThat(runtime.installDrop(dropped).registration().contentHash()).isEqualTo(hash);
        assertThat(dropped).doesNotExist();
        assertThat(runtime.registryView().hasArtifact(hash)).isTrue();
        assertThat(runtime.registryView().findAll("orders"))
                .extracting(io.tapstate.spi.store.ConnectorRegistration::contentHash).containsExactly(hash);
        assertThat(runtime.resolve("orders").contentHash()).isEqualTo(hash);

        supported.set(false);
        assertThat(runtime.admits("orders")).isFalse();
        Path replacement = Files.copy(artifact("2.9.12"), work.resolve("replacement.jar"));
        assertThatThrownBy(() -> runtime.installDrop(replacement)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ConnectorError.NOT_OFFICIAL));

        var restarted = new LocalConnectorArtifacts(work.resolve("plugins"), new ConnectorIntrospector(), cache,
                cache.specs, cache, "node", (digest, output) -> { throw new AssertionError("Unexpected GridFS"); },
                List::of, "2.0.11-SNAPSHOT");
        restarted.restore();
        assertThat(restarted.resolve("orders").contentHash()).isEqualTo(hash);
    }

    @Test
    void stagingFailuresLeaveNoPublishedArtifactAndCanRetryTheSameDownload() throws IOException {
        var cache = new Cache();
        var installer = installer(cache, (hash, output) -> { throw new AssertionError("Unexpected GridFS"); });
        byte[] original = Files.readAllBytes(artifact("2.9.3"));
        var broken = new java.io.InputStream() {
            private boolean firstRead = true;

            @Override
            public int read() throws IOException {
                if (!firstRead) throw new IOException("fixture transfer stopped");
                firstRead = false;
                return original[0] & 0xff;
            }
        };
        String hash = ContentHash.of(original);

        assertThatThrownBy(() -> installer.install(broken, Origin.DOWNLOAD, "orders", hash))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.LOAD_FAILED));
        assertThatThrownBy(() -> installer.install(new java.io.ByteArrayInputStream(original), Origin.DOWNLOAD,
                "orders", "b".repeat(64))).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> installer.install(new java.io.ByteArrayInputStream(original), Origin.DOWNLOAD,
                "other", hash)).isInstanceOf(TapstateException.class);
        assertThat(cache.byHash).isEmpty();
        assertThat(cache.forNode("node")).isEmpty();
        try (var files = Files.list(work.resolve("plugins"))) {
            assertThat(files.toList()).isEmpty();
        }

        var retried = installer.install(new java.io.ByteArrayInputStream(original), Origin.DOWNLOAD, "orders", hash);
        assertThat(retried.newlyRegistered()).isTrue();
        assertThat(retried.registration().contentHash()).isEqualTo(hash);
        assertThat(Files.readAllBytes(work.resolve("plugins").resolve(hash + ".jar"))).isEqualTo(original);
    }

    @Test
    void startupCompletesInterruptedInstallsAndLeavesCompletedRecordsAlone() throws IOException {
        var cache = new Cache();
        LocalConnectorArtifacts.LegacyArtifact legacy = (hash, output) -> {
            throw new AssertionError("Unexpected GridFS");
        };
        Path source = artifact("2.9.3");
        String hash = ContentHash.of(Files.readAllBytes(source));
        Path plugins = Files.createDirectories(work.resolve("plugins"));
        var records = new ConnectorInstallRecords(plugins);
        var pending = new ConnectorInstallRecords.Installation("orders", "2.9.3", Origin.UPLOAD,
                Files.size(source), ConnectorInstallRecords.State.PENDING);

        records.save(hash, pending);
        var incomplete = installer(cache, legacy);
        incomplete.restore();
        assertThat(incomplete.versions()).isEmpty();
        assertThat(cache.byHash).isEmpty();

        Files.copy(source, plugins.resolve(hash + ".jar"));
        var moved = installer(cache, legacy);
        moved.restore();
        assertThat(moved.versions()).extracting(ConnectorArtifactMetadata::sha256).containsExactly(hash);
        assertThat(cache.forNode("node")).extracting(ConnectorArtifactHoldings.Held::sha256).containsExactly(hash);
        assertThat(records.read(hash)).contains(pending.complete());
        var originalRegistration = cache.byHash.get(hash);

        records.save(hash, pending);
        installer(cache, legacy).restore();
        assertThat(records.read(hash)).contains(pending.complete());
        assertThat(cache.byHash.get(hash)).isSameAs(originalRegistration);

        Path record = plugins.resolve(hash + ".json");
        Files.setLastModifiedTime(record, java.nio.file.attribute.FileTime.fromMillis(1000));
        var completedAt = Files.getLastModifiedTime(record);
        installer(cache, legacy).restore();
        assertThat(Files.getLastModifiedTime(record)).isEqualTo(completedAt);
        assertThat(cache.byHash.get(hash)).isSameAs(originalRegistration);

        Files.writeString(record, "interrupted");
        installer(cache, legacy).restore();
        assertThat(records.read(hash)).contains(new ConnectorInstallRecords.Installation(
                "orders", "2.9.3", Origin.DROP_DIRECTORY, Files.size(source), ConnectorInstallRecords.State.COMPLETE));
    }

    private LocalConnectorArtifacts installer(Cache cache, LocalConnectorArtifacts.LegacyArtifact legacy) {
        return new LocalConnectorArtifacts(work.resolve("plugins"), new ConnectorIntrospector(), cache,
                cache.specs, cache, "node", legacy, () -> List.of("orders"), "2.0.11-SNAPSHOT");
    }

    private static String install(LocalConnectorArtifacts installer, Path artifact) throws IOException {
        try (var input = Files.newInputStream(artifact)) {
            return installer.install(input, Origin.UPLOAD, "orders", null).registration().contentHash();
        }
    }

    private Path artifact(String version) throws IOException {
        return artifact(version, "2.9");
    }

    private Path artifact(String version, String pdkApiVersion) throws IOException {
        Path original = Synthetic.seedableOrdersConnector(work.resolve("build-" + version));
        Map<String, byte[]> entries = new HashMap<>();
        try (var jar = new JarFile(original.toFile())) {
            for (var entry : java.util.Collections.list(jar.entries())) {
                if (!entry.isDirectory() && !entry.getName().equals(JarFile.MANIFEST_NAME)) {
                    try (var bytes = jar.getInputStream(entry)) {
                        entries.put(entry.getName(), bytes.readAllBytes());
                    }
                }
            }
        }
        return SyntheticJar.jarWithEntries(work.resolve("jar-" + version), entries,
                Map.of("PDK-API-Version", pdkApiVersion, "Implementation-Version", version));
    }

    private static final class Cache implements ConnectorCatalogStore, ConnectorArtifactHoldings {
        private final Map<String, ConnectorArtifactMetadata> byHash = new HashMap<>();
        private final Map<String, Held> possession = new HashMap<>();
        private final InMemoryConnectorSpecStore specs = new InMemoryConnectorSpecStore();

        @Override public void upsert(ConnectorCatalogEntry entry) { throw new AssertionError("Unexpected legacy upsert"); }
        @Override public Optional<ConnectorCatalogEntry> get(String id) { return Optional.empty(); }
        @Override public List<ConnectorCatalogEntry> list() { return List.of(); }
        @Override public void upsertArtifact(ConnectorArtifactMetadata value) { byHash.put(value.sha256(), value); }
        @Override public Optional<ConnectorArtifactMetadata> artifact(String id, String hash) {
            return Optional.ofNullable(byHash.get(hash)).filter(value -> id.equals(value.catalog().id()));
        }
        @Override public void publish(String nodeId, Held artifact) { possession.put(artifact.sha256(), artifact); }
        @Override public List<Held> forNode(String nodeId) { return List.copyOf(possession.values()); }
        @Override public void withdraw(String nodeId, String hash) { possession.remove(hash); }
    }
}
