package io.tapstate.app;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.PipelineKeyMoveRecovery;
import io.tapstate.spi.store.PipelineKeyMoveWindows;
import io.tapstate.spi.store.SrsKeyMoveRecovery;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Coordinates the already-fenced recovery stores without treating their transactions as one. */
final class KeyMoveRecoveryProtocol {
    private final PipelineKeyMoveRecovery configuration;
    private final SrsKeyMoveRecovery cache;
    private final KeyMoveRecoveryEvidenceFiles files;

    KeyMoveRecoveryProtocol(PipelineKeyMoveRecovery configuration, SrsKeyMoveRecovery cache,
            KeyMoveRecoveryEvidenceFiles files) {
        this.configuration = Objects.requireNonNull(configuration);
        this.cache = Objects.requireNonNull(cache);
        this.files = Objects.requireNonNull(files);
    }

    /**
     * Publishes a trusted preparation assembled from the physical log, completed producer callbacks,
     * and the actual connector and writer. Merely decoding the manifest does not establish these facts.
     */
    PipelineKeyMoveRecovery.Receipt publish(PipelineKeyMoveRecovery.Receipt preparing,
            KeyMoveRecoveryManifest manifest,
            Runnable requirePreparing) throws IOException {
        var physical = physical(preparing.preparation());
        verifyManifest(preparing.preparation(), physical, manifest.header());
        String pipeline = preparing.preparation().scope().pipelineId();
        if (physical.phase() != SrsKeyMoveRecovery.Phase.SEALED
                || !KeyMoveRecoveryEvidenceFiles.digest(manifest.encode()).equals(physical.seal().digest())) throw PipelineKeyMoveWindows.unresolved(pipeline);
        var proof = files.publishManifest(fileIdentity(preparing.preparation()), manifest, requirePreparing);
        return configuration.prepared(preparing, new PipelineKeyMoveRecovery.Evidence(physical.seal().id(),
                proof.volume(), proof.identity().operation(), proof.sha256(), proof.size(), proof.entries()));
    }

    /**
     * The authenticated caller supplies the exact acknowledged scope and digest shown to the user.
     * CACHE remains independently authoritative after this commits in CONFIG.
     */
    PipelineKeyMoveRecovery.Receipt confirm(PipelineKeyMoveRecovery.Receipt expected,
            KeyMoveRecoveryManifest.Header described,
            String approvalDigest, String principal, Instant verifiedAt, Runnable requireRead) throws IOException {
        var preparation = expected.preparation();
        String pipeline = preparation.scope().pipelineId();
        var current = configuration.read(pipeline, preparation.operation())
                .orElseThrow(() -> PipelineKeyMoveWindows.unresolved(pipeline));
        if (!preparation.equals(current.preparation())) throw PipelineKeyMoveWindows.unresolved(pipeline);
        if (current.approvalDigest() != null) {
            if (!Objects.equals(current.approvalDigest(), approvalDigest)
                    || !Objects.equals(current.approvedBy(), principal)) throw PipelineKeyMoveWindows.unresolved(pipeline);
            return current;
        }
        if (!current.equals(expected) || current.phase() != PipelineKeyMoveRecovery.Phase.PREPARED)
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        var physical = physical(preparation);
        if (physical.phase() != SrsKeyMoveRecovery.Phase.SEALED) throw PipelineKeyMoveWindows.unresolved(pipeline);
        verify(current, physical, described, requireRead);
        return configuration.confirm(current, approvalDigest, principal, verifiedAt);
    }

    /**
     * Binds only an already assembled, read-only candidate. The attached receipt grants no target
     * or checkpoint side effects; consumption happens separately against the actual reader.
     */
    PipelineKeyMoveRecovery.Receipt attach(PipelineKeyMoveRecovery.Receipt accepted,
            SrsKeyMoveRecovery.Candidate candidate, KeyMoveRecoveryManifest.Header currentManifest,
            long actualExecutionId, long actualStartAfter, Runnable requireExecution) throws IOException {
        var preparation = accepted.preparation();
        String pipeline = preparation.scope().pipelineId();
        var boundIdentity = candidateIdentity(preparation, candidate, actualExecutionId);
        var current = configuration.read(pipeline, preparation.operation())
                .orElseThrow(() -> PipelineKeyMoveWindows.unresolved(pipeline));
        if (!preparation.equals(current.preparation()) || !Objects.equals(accepted.approvalDigest(), current.approvalDigest())
                || actualStartAfter != currentManifest.acknowledgedThrough())
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        var physical = physical(preparation);
        verify(current, physical, currentManifest, requireExecution);
        if (current.phase() == PipelineKeyMoveRecovery.Phase.COMMITTED && accepted.equals(current)
                && physical.phase() == SrsKeyMoveRecovery.Phase.SEALED) {
            current = configuration.bind(current, boundIdentity);
        }
        if (current.phase() != PipelineKeyMoveRecovery.Phase.BOUND || !boundIdentity.equals(current.candidate()))
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        if (physical.phase() == SrsKeyMoveRecovery.Phase.SEALED) {
            physical = cache.attach(physical, candidate, requireExecution);
        }
        if (physical.phase() != SrsKeyMoveRecovery.Phase.ATTACHED || !candidate.equals(physical.candidate()))
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        return current;
    }

    /**
     * Called just before first possible side effect, after an actual reader opens at the approved
     * position. Both authorities must authorize the identical surviving execution.
     */
    KeyMoveRecoveryManifest consume(PipelineKeyMoveRecovery.Receipt bound, SrsKeyMoveRecovery.Candidate candidate,
            KeyMoveRecoveryManifest.Header expected,
            long actualExecutionId, long actualStartAfter, Runnable requireExecution) throws IOException {
        var scope = bound.preparation().scope();
        String pipeline = scope.pipelineId();
        if (bound.phase() != PipelineKeyMoveRecovery.Phase.BOUND
                || !candidateIdentity(bound.preparation(), candidate, actualExecutionId).equals(bound.candidate())
                || actualStartAfter != expected.acknowledgedThrough()) throw PipelineKeyMoveWindows.unresolved(pipeline);
        var persisted = configuration.read(pipeline, bound.preparation().operation())
                .orElseThrow(() -> PipelineKeyMoveWindows.unresolved(pipeline));
        if (!persisted.equals(bound)) throw PipelineKeyMoveWindows.unresolved(pipeline);
        var physical = physical(bound.preparation());
        var manifest = verify(persisted, physical, expected, requireExecution);
        if (!candidate.equals(physical.candidate())) throw PipelineKeyMoveWindows.unresolved(pipeline);
        if (physical.phase() == SrsKeyMoveRecovery.Phase.ATTACHED
                || physical.phase() == SrsKeyMoveRecovery.Phase.CONSUMED) {
            physical = cache.consume(physical, requireExecution);
        }
        if (physical.phase() != SrsKeyMoveRecovery.Phase.CONSUMED || !candidate.equals(physical.candidate()))
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        requireExecution.run();
        return manifest;
    }

    /** CACHE, rather than the current reader, certifies the target and physical frontiers. */
    PipelineKeyMoveRecovery.Receipt settle(PipelineKeyMoveRecovery.Receipt bound, SrsKeyMoveRecovery.Candidate candidate,
            long actualExecutionId, Instant verifiedAt, Runnable requireExecution) {
        var preparation = bound.preparation();
        String pipeline = preparation.scope().pipelineId();
        if (bound.phase() != PipelineKeyMoveRecovery.Phase.BOUND
                || !candidateIdentity(preparation, candidate, actualExecutionId).equals(bound.candidate()))
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        var physical = physical(preparation);
        if (!candidate.equals(physical.candidate()) || physical.seal() == null
                || !physical.seal().id().equals(bound.evidence().seal())
                || !physical.seal().digest().equals(bound.evidence().digest())) throw PipelineKeyMoveWindows.unresolved(pipeline);
        if (physical.phase() == SrsKeyMoveRecovery.Phase.CONSUMED) {
            physical = cache.settle(physical, requireExecution);
        }
        if (physical.phase() != SrsKeyMoveRecovery.Phase.SETTLED || !candidate.equals(physical.candidate()))
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        return configuration.settled(bound, bound.candidate(), verifiedAt);
    }

    private static PipelineKeyMoveRecovery.Candidate candidateIdentity(PipelineKeyMoveRecovery.Preparation preparation,
            SrsKeyMoveRecovery.Candidate candidate, long actualExecutionId) {
        var fence = new ExecutionFence(preparation.scope(), candidate.fence());
        if (!StoreBackedDagSource.runIdOf(fence).equals(candidate.runId()))
            throw PipelineKeyMoveWindows.unresolved(preparation.scope().pipelineId());
        return new PipelineKeyMoveRecovery.Candidate(candidate.nonce(), actualExecutionId, fence.operatorExecutionKey());
    }

    private static void verifyManifest(PipelineKeyMoveRecovery.Preparation preparation,
            SrsKeyMoveRecovery.Receipt physical, KeyMoveRecoveryManifest.Header header) {
        var seal = physical.seal();
        var reservation = physical.reservation();
        var last = header.producers().getLast();
        var stream = preparation.window().ranges().entrySet().iterator().next();
        if (seal == null || !header.operation().equals(preparation.operation())
                || !header.windowRevision().equals(preparation.window().revision())
                || !header.ring().equals(SrsRingbuffer.ringName(reservation.chain(), reservation.table()))
                || reservation.confirmedThrough() != header.acknowledgedThrough()
                || reservation.firstRequiredPhysicalSequence() > header.acknowledgedThrough() + 1
                || header.producers().getFirst().epoch() != stream.getValue().epoch()
                || header.producers().getFirst().last() != reservation.originalPhysicalTail()
                || stream.getValue().last() > reservation.originalPhysicalTail()
                || stream.getValue().last() <= reservation.confirmedThrough()
                || last.last() != seal.lastPhysicalSequence() || last.last() != seal.lastSourceOrder().seq()
                || last.epoch() != seal.lastSourceOrder().epoch())
            throw PipelineKeyMoveWindows.unresolved(preparation.scope().pipelineId());
    }

    private KeyMoveRecoveryManifest verify(PipelineKeyMoveRecovery.Receipt cfg, SrsKeyMoveRecovery.Receipt physical,
            KeyMoveRecoveryManifest.Header expected, Runnable requireRead) throws IOException {
        verifyManifest(cfg.preparation(), physical, expected);
        var evidence = cfg.evidence();
        var seal = physical.seal();
        if (evidence == null || !evidence.seal().equals(seal.id()) || !evidence.digest().equals(seal.digest())
                || !evidence.file().equals(cfg.preparation().operation()))
            throw PipelineKeyMoveWindows.unresolved(cfg.preparation().scope().pipelineId());
        var proof = new KeyMoveRecoveryEvidenceFiles.Proof(evidence.volume(), fileIdentity(cfg.preparation()),
                Math.toIntExact(evidence.bytes()), evidence.entries(), evidence.digest());
        return files.readManifest(proof, expected, requireRead);
    }

    private SrsKeyMoveRecovery.Receipt physical(PipelineKeyMoveRecovery.Preparation original) {
        String pipeline = original.scope().pipelineId();
        var streams = original.window().ranges().keySet();
        if (streams.size() != 1 || streams.iterator().next().privateCapture() != null)
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        var stream = streams.iterator().next();
        var found = cache.read(stream.chain()).orElseThrow(() -> PipelineKeyMoveWindows.unresolved(pipeline));
        var reservation = found.reservation();
        if (!reservation.operation().equals(original.operation()) || !reservation.pipeline().equals(original.scope())
                || !reservation.table().equals(stream.table()) || !reservation.chain().equals(stream.chain())
                || !reservation.originalRootHash().equals(original.rootIdentity())
                || reservation.expectedRootRevision() != original.rootRevision())
            throw PipelineKeyMoveWindows.unresolved(pipeline);
        return found;
    }

    private static KeyMoveRecoveryEvidenceFiles.Identity fileIdentity(PipelineKeyMoveRecovery.Preparation preparation) {
        var scope = preparation.scope();
        String cluster = CanonicalHash.ofText(scope.clusterId());
        String original = JsonWriter.write(List.of(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(),
                scope.pipelineId(), scope.stateGeneration()));
        return new KeyMoveRecoveryEvidenceFiles.Identity(cluster, CanonicalHash.ofText(original),
                preparation.operation());
    }
}
