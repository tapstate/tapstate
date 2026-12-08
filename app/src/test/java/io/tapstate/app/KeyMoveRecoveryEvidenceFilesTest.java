package io.tapstate.app;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KeyMoveRecoveryEvidenceFilesTest {
    @TempDir Path temporary;
    private Path root;
    private UUID volume;
    private KeyMoveRecoveryEvidenceFiles files;
    private KeyMoveRecoveryEvidenceFiles.Identity identity;

    @BeforeEach
    void provisionVolume() throws IOException {
        root = Files.createDirectory(temporary.resolve("evidence"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        volume = UUID.randomUUID();
        Files.writeString(privateFile("volume-id"), volume + "\n", UTF_8);
        privateFile("publisher.lock");
        files = new KeyMoveRecoveryEvidenceFiles(root, volume);
        identity = new KeyMoveRecoveryEvidenceFiles.Identity("a".repeat(64), "b".repeat(64), UUID.randomUUID());
    }

    @Test
    void publicationCanBeRetriedAfterReopeningTheVolumeWithoutReplacingEvidence() throws IOException {
        byte[] body = "{\"version\":1}\n{\"sequence\":1}\n".getBytes(UTF_8);
        var first = files.publish(identity, body, 1, () -> {});
        var reopened = new KeyMoveRecoveryEvidenceFiles(root, volume);
        assertThat(reopened.publish(identity, body, 1, () -> {})).isEqualTo(first);
        assertThatThrownBy(() -> reopened.publish(identity,
                "{\"version\":1}\n{\"sequence\":2}\n".getBytes(UTF_8), 1, () -> {})).isInstanceOf(IOException.class);
        assertThat(reopened.read(first, () -> {})).isEqualTo(body);
    }

    @Test
    void authorityLossUnderTheVolumeLockPreventsPublicationAndCleanup() throws IOException {
        byte[] body = "{}\n{}\n".getBytes(UTF_8);
        Runnable stale = () -> { throw new IllegalStateException("stale operation"); };
        assertThatThrownBy(() -> files.publish(identity, body, 1, stale)).hasMessage("stale operation");
        assertThat(Files.exists(evidencePath())).isFalse();
        var proof = files.publish(identity, body, 1, () -> {});
        assertThatThrownBy(() -> files.remove(proof, stale)).hasMessage("stale operation");
        assertThat(files.read(proof, () -> {})).isEqualTo(body);
        files.remove(proof, () -> {});
        files.remove(proof, () -> {});
        assertThatThrownBy(() -> files.read(proof, () -> {})).isInstanceOf(IOException.class);
    }

    @Test
    void alteredEvidenceAndDifferentVolumesCannotBeUsedForRecovery() throws IOException {
        var proof = files.publish(identity, "{}\n{}\n".getBytes(UTF_8), 1, () -> {});
        Files.writeString(evidencePath(), "{}\n[]\n", UTF_8);
        assertThatThrownBy(() -> files.read(proof, () -> {})).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> files.remove(proof, () -> {})).isInstanceOf(IOException.class);
        Files.writeString(root.resolve("volume-id"), UUID.randomUUID() + "\n", UTF_8);
        assertThatThrownBy(() -> files.read(proof, () -> {})).isInstanceOf(IOException.class);
    }

    @Test
    void excessRowsAndOrphanBytesCannotDisplaceAnExistingFile() throws IOException {
        byte[] body = "{}\n{}\n".getBytes(UTF_8);
        assertThatThrownBy(() -> files.publish(identity, body, 10_001, () -> {})).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> files.publish(identity, body, 2, () -> {})).isInstanceOf(IOException.class);
        var proof = files.publish(identity, body, 1, () -> {});
        try (var orphan = java.nio.channels.FileChannel.open(privateFile("orphan.tmp"),
                java.nio.file.StandardOpenOption.WRITE)) {
            orphan.position((1L << 30) - 1);
            orphan.write(java.nio.ByteBuffer.wrap(new byte[] {1}));
        }
        var next = new KeyMoveRecoveryEvidenceFiles.Identity(identity.cluster(), identity.pipeline(), UUID.randomUUID());
        assertThatThrownBy(() -> files.publish(next, body, 1, () -> {})).isInstanceOf(IOException.class);
        assertThat(files.read(proof, () -> {})).isEqualTo(body);
    }

    @Test
    void rejectsAReplacedDirectoryOrPublicEvidenceFile() throws IOException {
        byte[] body = "{}\n{}\n".getBytes(UTF_8);
        var proof = files.publish(identity, body, 1, () -> {});
        Path evidence = evidencePath();
        Files.setPosixFilePermissions(evidence, PosixFilePermissions.fromString("rw-r--r--"));
        assertThatThrownBy(() -> files.read(proof, () -> {})).isInstanceOf(IOException.class);
        Files.setPosixFilePermissions(evidence, PosixFilePermissions.fromString("rw-------"));
        Path moved = Files.move(evidence.getParent(), evidence.getParent().resolveSibling("moved"));
        Files.createSymbolicLink(evidence.getParent(), moved);
        assertThatThrownBy(() -> files.read(proof, () -> {})).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> files.remove(proof, () -> {})).isInstanceOf(IOException.class);
        assertThat(Files.readAllBytes(moved.resolve(evidence.getFileName()))).isEqualTo(body);
    }

    @Test
    void retriesAndCleanupRemoveOnlyProvenStagingLinksLeftAfterPublication() throws IOException {
        byte[] body = "{}\n{}\n".getBytes(UTF_8);
        var proof = files.publish(identity, body, 1, () -> {});
        Path linked = Files.createLink(evidencePath().resolveSibling(identity.operation() + "-linked.tmp"), evidencePath());
        Path unknown = Files.createFile(evidencePath().resolveSibling(identity.operation() + "-unknown.tmp"));
        var reopened = new KeyMoveRecoveryEvidenceFiles(root, volume);
        assertThat(reopened.publish(identity, body, 1, () -> {})).isEqualTo(proof);
        assertThat(Files.exists(linked)).isFalse();
        assertThat(Files.exists(unknown)).isTrue();
        Files.createLink(linked, evidencePath());
        reopened.remove(proof, () -> {});
        assertThat(Files.exists(linked)).isFalse();
        assertThat(Files.exists(evidencePath())).isFalse();
        assertThat(Files.exists(unknown)).isTrue();
    }

    private Path privateFile(String name) throws IOException {
        return Files.createFile(root.resolve(name),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }

    private Path evidencePath() {
        return root.resolve(identity.cluster()).resolve(identity.pipeline()).resolve(identity.operation() + ".jsonl");
    }
}
