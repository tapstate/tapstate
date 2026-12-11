package io.tapstate.spi.store;

import java.util.List;
import java.util.Optional;

/** Necessary PDK notes, namespace generations and carry barriers in one configuration transaction domain. */
public interface RequiredNoteStore {
    /** Binds an existing local execution/lifecycle check, rechecked inside every transaction attempt. */
    RequiredNoteStore guardedBy(Runnable requireActive);

    /** Explicit new-scope preparation; ordinary opens must never use it to repair missing facts. */
    RequiredNoteScope initialize(RequiredNoteOwner owner);

    /** Opens an existing scope for the captured persistent owner; missing or inconsistent facts refuse. */
    RequiredNoteScope open(RequiredNoteOwner owner);

    record PipelineScopes(RequiredNoteScope primary, RequiredNoteScope global) {}

    /** Opens the original Pipeline and global note scopes together when the adapter can share their snapshot. */
    default PipelineScopes openPipelineScopes(RequiredNoteOwner primary, RequiredNoteOwner global) {
        return new PipelineScopes(open(primary), open(global));
    }

    record CaptureScopes(RequiredNoteScope primary, RequiredNoteScope global) {}

    default CaptureScopes openCaptureScopes(RequiredNoteOwner primary, RequiredNoteOwner global) {
        return new CaptureScopes(open(primary), open(global));
    }

    record SharedStartup(List<RequiredNoteCarry> carries, boolean blocked, RequiredNoteOrigin origin) {
        public SharedStartup { carries = List.copyOf(carries); }
    }

    default SharedStartup sharedStartup(RequiredNoteScope scope) {
        return new SharedStartup(carries(scope), allCarryBlocked(scope), origin(scope));
    }

    default RequiredNoteOrigin prepareSharedOrigin(RequiredNoteScope scope, RequiredNoteOrigin origin) {
        return prepareOrigin(scope, origin);
    }

    RequiredNoteValue read(RequiredNoteScope scope, String key);

    /** Explicit preparation before plugin code; a retained or missing published origin is never overwritten. */
    RequiredNoteOrigin prepareOrigin(RequiredNoteScope scope, RequiredNoteOrigin origin);

    /** Load the exact prepared context without repairing missing facts or following a newer scope. */
    RequiredNoteOrigin origin(RequiredNoteScope scope);

    /** Reports an existing original binding without creating one. */
    default Optional<RequiredNoteOrigin> originIfPresent(RequiredNoteScope scope) { return Optional.empty(); }

    /** Prepares isolated connector notes for a verified local artifact without changing the prior scope. */
    default RequiredNoteScope prepareArtifactBinding(RequiredNoteOwner candidate, RequiredNoteOrigin expected,
            RequiredNoteScope previous) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }

    /** Verifies the captured original binding before allowing a legacy artifact migration. */
    default boolean localArtifactReady(RequiredNoteScope scope, RequiredNoteOrigin expected) { return false; }

    /** Records local recovery for the captured original binding after verified installation. */
    default void markLocalArtifactReady(RequiredNoteScope scope, RequiredNoteOrigin expected) {
        throw new UnsupportedOperationException("Artifact migration requires a CONFIG origin");
    }

    /** Explicit authorized preparation, before a shared drive can use earlier private notes. */
    RequiredNoteCarry prepareCarry(RequiredNoteCarry carry);

    /** Load all prepared dependencies for this exact shared generation, without repairing missing facts. */
    List<RequiredNoteCarry> carries(RequiredNoteScope shared);

    /** Read only through the saved relationship and the shared drive's guard, not the private owner's guard. */
    RequiredNoteValue readCarried(RequiredNoteCarry carry, String key);

    /** Whether this shared namespace has deliberately blocked all earlier private values. */
    boolean allCarryBlocked(RequiredNoteScope shared);

    /**
     * The caller must already have verified the original shared capture and external resources retired.
     * Atomically fences this shared token, preserves blockers and releases its retained dependencies.
     * An old token refuses; it never discovers a newer token and repeats the retirement.
     */
    RequiredNoteScope retireShared(RequiredNoteScope shared);

    /** Inspects original contexts, including carried identities, without granting release or clearing anything. */
    default List<RequiredNoteContext> privateContexts(PipelineIntentScope original, String operationId) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }

    /** Loads original private tokens only under the already-persisted retirement operation, including its results. */
    default List<RequiredNoteRetirement> retirements(PipelineIntentScope original, String operationId) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }

    /** Completes multiple verified private retirements in one transaction when supported by the adapter. */
    default void completeRetirements(List<RequiredNoteRetirement> retirements) {
        for (var retirement : retirements) {
            retirement.completeAfterVerifiedRelease();
        }
    }

    /** The fixed original private token may be used only by its persisted retirement operation. */
    default RequiredNoteRetirement retirement(RequiredNoteScope original, String operationId) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }

    /** Inspects retained private contexts through the exact confirmed replacement scope. */
    default List<RequiredNoteContext> privateContexts(CacheRecoveryStore.FullPreparation confirmation) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }

    /** Grants release of one original private token through that same recovery confirmation. */
    default RequiredNoteRetirement retirement(RequiredNoteScope original, CacheRecoveryStore.FullPreparation confirmation) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }

    /** Null bytes delete logically; a shared removal may atomically block carry from earlier private notes. */
    boolean compareAndSet(RequiredNoteScope scope, String key, long expectedRevision, byte[] bytes,
            boolean blockEarlierValue);

    /** Whether the shared all-keys or per-key carry barrier has been published. */
    boolean carryBlocked(RequiredNoteScope scope, String key);

    /** Advances exactly this token; only the successful caller may adopt the returned token. */
    RequiredNoteScope clear(RequiredNoteScope scope, boolean blockEarlierValues);

    /** Physical reclamation by this exact scope and a captured upper generation, independently retryable. */
    long reclaimBefore(RequiredNoteScope scope);
}
