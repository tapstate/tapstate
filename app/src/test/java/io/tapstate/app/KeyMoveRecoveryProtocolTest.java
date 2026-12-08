package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineKeyMoveRecovery;
import io.tapstate.spi.store.PipelineKeyMoveWindows;
import io.tapstate.spi.store.SrsKeyMoveRecovery;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KeyMoveRecoveryProtocolTest {
    private static final Runnable ACTIVE = () -> {};
    private static final String HASH = "a".repeat(64);
    private static final String ANOTHER = "b".repeat(64);
    private static final Instant NOW = Instant.parse("2026-12-08T00:00:00Z");
    @TempDir Path temporary;

    private final PipelineKeyMoveRecovery cfg = mock(PipelineKeyMoveRecovery.class);
    private final SrsKeyMoveRecovery cache = mock(SrsKeyMoveRecovery.class);
    private final PipelineIntentScope scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
    private final UUID operation = UUID.randomUUID();
    private final PipelineKeyMoveWindows.Window window = new PipelineKeyMoveWindows.Window(scope, 1, "original",
            UUID.randomUUID(), Map.of(new PipelineKeyMoveWindows.Stream("chain", "source", "orders", null),
                    new PipelineKeyMoveWindows.Range(3, 10, 10)));
    private final PipelineKeyMoveRecovery.Preparation preparation = new PipelineKeyMoveRecovery.Preparation(scope, 1,
            window, operation, HASH, 5, NOW, NOW.plusSeconds(60),
            new PipelineKeyMoveRecovery.ConfigurationIdentity(new StorageSetupScope("cluster", "installation", "setup", 1),
                    Map.of("pipeline_intents", UUID.randomUUID(), "pipeline_key_move_windows", UUID.randomUUID(),
                            "schema_migrations", UUID.randomUUID(), "storage_setup", UUID.randomUUID(),
                            "cluster_identity", UUID.randomUUID())));
    private final KeyMoveRecoveryManifest.Header header = new KeyMoveRecoveryManifest.Header(operation, window.revision(),
            HASH, HASH, HASH, HASH, HASH, SrsRingbuffer.ringName("chain", "orders"), 9,
            List.of(new KeyMoveRecoveryManifest.ProducerRange(3, 10, HASH, HASH, HASH)));
    private final KeyMoveRecoveryManifest manifest = new KeyMoveRecoveryManifest(header,
            List.of(new KeyMoveRecoveryManifest.Entry(10, 3, Op.UPDATE, "order", "order", List.of("id"),
                    new KeyMoveRecoveryManifest.Effect(HASH, HASH, ANOTHER, HASH))));
    private final UUID nonce = UUID.randomUUID();
    private final WorkloadClaimFence candidateFence = claim(WorkloadClaimType.PIPELINE_ACTUATION, "pipeline");
    private final ExecutionFence executionFence = new ExecutionFence(scope, candidateFence);
    private final PipelineKeyMoveRecovery.Candidate cfgCandidate = new PipelineKeyMoveRecovery.Candidate(nonce, 77,
            executionFence.operatorExecutionKey());
    private final SrsKeyMoveRecovery.Candidate candidate = new SrsKeyMoveRecovery.Candidate(nonce,
            candidateFence, StoreBackedDagSource.runIdOf(executionFence));
    private final SrsKeyMoveRecovery.Reservation reserved = new SrsKeyMoveRecovery.Reservation("chain",
            operation, scope, "orders", 5, 3, 10, 10, 9, HASH, HASH, false);
    private SrsKeyMoveRecovery.Seal seal;
    private KeyMoveRecoveryProtocol protocol;

    @BeforeEach
    void setUp() throws Exception {
        Path root = Files.createDirectory(temporary.resolve("volume"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        var permissions = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
        var volume = UUID.randomUUID();
        Files.writeString(Files.createFile(root.resolve("volume-id"), permissions), volume + "\n");
        Files.createFile(root.resolve("publisher.lock"), permissions);
        protocol = new KeyMoveRecoveryProtocol(cfg, cache, new KeyMoveRecoveryEvidenceFiles(root, volume));
        seal = new SrsKeyMoveRecovery.Seal(UUID.randomUUID(), HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(manifest.encode())), new SourceOrder(3, 10), 10,
                claim(WorkloadClaimType.CAPTURE, "chain"));
    }

    @Test
    void publicationAndConfirmationBindTheExactFileToTheOriginalRoot() throws IOException {
        var prepared = publish();
        var committed = new PipelineKeyMoveRecovery.Receipt(preparation, 3, PipelineKeyMoveRecovery.Phase.COMMITTED,
                prepared.evidence(), ANOTHER, "principal", null, null);
        when(cfg.read("pipeline", operation)).thenReturn(Optional.of(prepared));
        when(cfg.confirm(prepared, ANOTHER, "principal", NOW)).thenReturn(committed);
        assertThat(protocol.confirm(prepared, header, ANOTHER, "principal", NOW, ACTIVE)).isEqualTo(committed);

        when(cfg.read("pipeline", operation)).thenReturn(Optional.of(committed));
        assertThat(protocol.confirm(prepared, header, ANOTHER, "principal", NOW, ACTIVE)).isEqualTo(committed);
        assertThatThrownBy(() -> protocol.confirm(prepared, header, HASH, "principal", NOW, ACTIVE))
                .isInstanceOf(TapstateException.class);
        verify(cfg).confirm(prepared, ANOTHER, "principal", NOW);
    }

    @Test
    void aDifferentReaderStartCannotConsumeTheCandidate() throws IOException {
        var prepared = publish();
        var bound = new PipelineKeyMoveRecovery.Receipt(preparation, 4, PipelineKeyMoveRecovery.Phase.BOUND,
                prepared.evidence(), ANOTHER, "principal", cfgCandidate, null);
        var attached = physical(SrsKeyMoveRecovery.Phase.ATTACHED, candidate, null);
        var consumed = physical(SrsKeyMoveRecovery.Phase.CONSUMED, candidate, NOW);
        when(cfg.read("pipeline", operation)).thenReturn(Optional.of(bound));
        when(cache.read("chain")).thenReturn(Optional.of(attached));
        when(cache.consume(attached, ACTIVE)).thenReturn(consumed);

        assertThatThrownBy(() -> protocol.consume(bound, candidate, header, 77, 10, ACTIVE))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> protocol.consume(bound, candidate, header, 78, 9, ACTIVE))
                .isInstanceOf(TapstateException.class);
        verify(cache, never()).consume(any(), any());
        assertThat(protocol.consume(bound, candidate, header, 77, 9, ACTIVE)).isEqualTo(manifest);
        verify(cache).consume(attached, ACTIVE);
    }

    @Test
    void aBoundReadOnlyCandidateCannotReleaseAndSettledEvidenceSurvivesTheConfigReply() throws IOException {
        var prepared = publish();
        var accepted = new PipelineKeyMoveRecovery.Receipt(preparation, 3, PipelineKeyMoveRecovery.Phase.COMMITTED,
                prepared.evidence(), ANOTHER, "principal", null, null);
        var bound = new PipelineKeyMoveRecovery.Receipt(preparation, 4, PipelineKeyMoveRecovery.Phase.BOUND,
                prepared.evidence(), ANOTHER, "principal", cfgCandidate, null);
        var finished = new PipelineKeyMoveRecovery.Receipt(preparation, 5, PipelineKeyMoveRecovery.Phase.SETTLED,
                prepared.evidence(), ANOTHER, "principal", cfgCandidate, NOW);
        var sealed = physical(SrsKeyMoveRecovery.Phase.SEALED, null, null);
        var attached = physical(SrsKeyMoveRecovery.Phase.ATTACHED, candidate, null);
        var settled = physical(SrsKeyMoveRecovery.Phase.SETTLED, candidate, NOW);
        when(cfg.read("pipeline", operation)).thenReturn(Optional.of(accepted));
        when(cfg.bind(accepted, cfgCandidate)).thenReturn(bound);
        when(cache.attach(sealed, candidate, ACTIVE)).thenReturn(attached);
        assertThat(protocol.attach(accepted, candidate, header, 77, 9, ACTIVE)).isEqualTo(bound);
        verify(cache, never()).consume(any(), any());

        when(cache.read("chain")).thenReturn(Optional.of(attached));
        assertThatThrownBy(() -> protocol.settle(bound, candidate, 77, NOW, ACTIVE))
                .isInstanceOf(TapstateException.class);
        verify(cfg, never()).settled(any(), any(), any());

        when(cache.read("chain")).thenReturn(Optional.of(settled));
        when(cfg.settled(bound, cfgCandidate, NOW)).thenReturn(finished);
        assertThat(protocol.settle(bound, candidate, 77, NOW, ACTIVE)).isEqualTo(finished);
        verify(cache, never()).settle(any(), any());
    }

    @Test
    void aSealCannotCertifyALowerWriterFrontierThanThePhysicalReplayTail() {
        seal = new SrsKeyMoveRecovery.Seal(seal.id(), seal.digest(), new SourceOrder(3, 9),
                seal.lastPhysicalSequence(), seal.producer());
        var preparing = new PipelineKeyMoveRecovery.Receipt(preparation, 1, PipelineKeyMoveRecovery.Phase.PREPARING,
                null, null, null, null, null);
        when(cache.read("chain")).thenReturn(Optional.of(physical(SrsKeyMoveRecovery.Phase.SEALED, null, null)));
        assertThatThrownBy(() -> protocol.publish(preparing, manifest, ACTIVE)).isInstanceOf(TapstateException.class);
        verify(cfg, never()).prepared(any(), any());
    }

    private PipelineKeyMoveRecovery.Receipt publish() throws IOException {
        var preparing = new PipelineKeyMoveRecovery.Receipt(preparation, 1, PipelineKeyMoveRecovery.Phase.PREPARING,
                null, null, null, null, null);
        when(cache.read("chain")).thenReturn(Optional.of(physical(SrsKeyMoveRecovery.Phase.SEALED, null, null)));
        when(cfg.prepared(eq(preparing), any())).thenAnswer(call -> new PipelineKeyMoveRecovery.Receipt(preparation, 2,
                PipelineKeyMoveRecovery.Phase.PREPARED, call.getArgument(1), null, null, null, null));
        return protocol.publish(preparing, manifest, ACTIVE);
    }

    private SrsKeyMoveRecovery.Receipt physical(SrsKeyMoveRecovery.Phase phase,
            SrsKeyMoveRecovery.Candidate candidate, Instant consumedAt) {
        return new SrsKeyMoveRecovery.Receipt(reserved, 2, phase, NOW, NOW.plusSeconds(60), seal, candidate, consumedAt);
    }

    private static WorkloadClaimFence claim(WorkloadClaimType type, String id) {
        return new WorkloadClaimFence(new WorkloadClaimKey("cluster", type, id), new WorkloadOwner("node", "boot"), 1, 1, 0);
    }
}
