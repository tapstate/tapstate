package io.tapstate.spi.store;

import java.util.Objects;

/** Current authority and durable progress for one fixed replica collection. */
public record SrsReplicaControl(SrsReplicaId id, String collection, long revision, long generation,
        long keyVersion, Phase phase, String writer, Write pendingWrite, SrsTableCheckpoint replayAnchor,
        Long catchUpThrough, long acknowledgedThrough, Placement placement, int numericVersion) {

    /** No field on a legacy control. Zero marks a new generation that applied an unproven replay. */
    public static final int LEGACY_NUMBERS = -1;
    public static final int EXACT_NUMBERS = 1;

    /** Controls written before exact number transport have no proof for the existing rows. */
    public SrsReplicaControl(SrsReplicaId id, String collection, long revision, long generation, long keyVersion,
            Phase phase, String writer, Write pendingWrite, SrsTableCheckpoint replayAnchor,
            Long catchUpThrough, long acknowledgedThrough, Placement placement) {
        this(id, collection, revision, generation, keyVersion, phase, writer, pendingWrite, replayAnchor,
                catchUpThrough, acknowledgedThrough, placement, LEGACY_NUMBERS);
    }

    public enum Phase { RESERVED, CLEARING, BUILDING, CATCHING_UP, READY }

    /** The durable intent preceding one PDK call or a batch of ordered PDK calls. */
    public record Write(String operation, long through) {
        public Write {
            if (!present(operation) || through < -1 || through == Long.MAX_VALUE) {
                throw new IllegalArgumentException("invalid replica write");
            }
        }
    }

    public record Placement(String homeJob, String activeJob) {
        public Placement {
            if (!jobId(homeJob) || !jobId(activeJob)) throw new IllegalArgumentException("invalid replica Job placement");
        }

        public boolean rebuilding() { return !homeJob.equals(activeJob); }

        private static boolean jobId(String id) { return id != null && id.matches("[0-9a-f]{64}"); }
    }

    public SrsReplicaControl(SrsReplicaId id, String collection, long revision, long generation, long keyVersion,
            Phase phase, String writer, Write pendingWrite, SrsTableCheckpoint replayAnchor,
            Long catchUpThrough, long acknowledgedThrough) {
        this(id, collection, revision, generation, keyVersion, phase, writer, pendingWrite, replayAnchor,
                catchUpThrough, acknowledgedThrough, null);
    }

    public SrsReplicaControl {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(phase, "phase");
        if (numericVersion < LEGACY_NUMBERS || numericVersion > EXACT_NUMBERS
                || generation == 0 && numericVersion != LEGACY_NUMBERS
                || !SrsReplicaId.isShortName(collection) || revision < 0 || revision == Long.MAX_VALUE
                || generation < 0 || generation == Long.MAX_VALUE || keyVersion < 1
                || acknowledgedThrough < -1 || acknowledgedThrough == Long.MAX_VALUE
                || (writer != null && !present(writer))) {
            throw new IllegalArgumentException("invalid replica control");
        }
        if (phase == Phase.RESERVED) {
            if (generation != 0 || writer != null || pendingWrite != null || replayAnchor != null
                    || catchUpThrough != null || acknowledgedThrough != -1) {
                throw new IllegalArgumentException("invalid reserved replica");
            }
        } else {
            if (generation == 0 || replayAnchor == null
                    || !id.scope().cacheIncarnation().equals(replayAnchor.model().cacheIncarnation())
                    || pendingWrite != null && writer == null) {
                throw new IllegalArgumentException("invalid replica generation");
            }
            boolean scanning = phase == Phase.CLEARING || phase == Phase.BUILDING;
            if (scanning && (catchUpThrough != null || acknowledgedThrough != -1
                    || pendingWrite != null && pendingWrite.through() != -1)
                    || !scanning && (catchUpThrough == null || catchUpThrough < replayAnchor.sequence()
                    || catchUpThrough == Long.MAX_VALUE || acknowledgedThrough < replayAnchor.sequence()
                    || phase == Phase.READY && acknowledgedThrough < catchUpThrough
                    || pendingWrite != null && pendingWrite.through() <= acknowledgedThrough)) {
                throw new IllegalArgumentException("invalid replica progress");
            }
        }
    }

    public static SrsReplicaControl reserved(SrsReplicaId id, String collection, long keyVersion) {
        return new SrsReplicaControl(id, collection, 0, 0, keyVersion, Phase.RESERVED,
                null, null, null, null, -1);
    }

    /** Bind a drained legacy record or prepare its next logical Job before opening a new writer. */
    public SrsReplicaControl place(Placement nextPlacement) {
        Objects.requireNonNull(nextPlacement, "nextPlacement");
        if (writer != null || pendingWrite != null
                || placement != null && !placement.homeJob().equals(nextPlacement.homeJob())) {
            throw new IllegalStateException("replica writer has not drained or home Job changed");
        }
        if (nextPlacement.equals(placement)) return this;
        return new SrsReplicaControl(id, collection, revision + 1, generation, keyVersion, phase, null, null,
                replayAnchor, catchUpThrough, acknowledgedThrough, nextPlacement, numericVersion);
    }

    public SrsReplicaControl startBuild(String newWriter, long version, SrsTableCheckpoint anchor) {
        if (writer != null || pendingWrite != null || !present(newWriter) || version < keyVersion) {
            throw new IllegalStateException("replica writer has not drained or key version is stale");
        }
        Phase next = phase == Phase.RESERVED ? Phase.BUILDING : Phase.CLEARING;
        return new SrsReplicaControl(id, collection, revision + 1, generation + 1, version, next,
                newWriter, null, anchor, null, -1, placement, EXACT_NUMBERS);
    }

    public SrsReplicaControl resume(String newWriter, long version) {
        if (writer != null || !present(newWriter) || version != keyVersion
                || phase != Phase.CATCHING_UP && phase != Phase.READY) {
            throw new IllegalStateException("replica cannot resume its original generation");
        }
        return next(phase, newWriter, null, catchUpThrough, acknowledgedThrough);
    }

    /**
     * Fence a departed replica execution on its original settled position. An old writer can only
     * start another PDK call by winning the same revision's write-intent CAS first.
     */
    public SrsReplicaControl recoverWriter(String newWriter) {
        if (placement == null || writer == null || pendingWrite != null || handoffPending()
                || phase != Phase.READY && phase != Phase.CATCHING_UP
                || !present(newWriter) || writer.equals(newWriter) || newWriter.startsWith("handoff:")) {
            throw new IllegalStateException("replica writer recovery must prove the original settled position");
        }
        return next(phase, newWriter, null, catchUpThrough, acknowledgedThrough);
    }

    public SrsReplicaControl beginWrite(String currentWriter, Write write) {
        requireOwner(currentWriter);
        if (handoffPending() || pendingWrite != null) throw new IllegalStateException("replica cannot open a PDK call");
        return next(phase, writer, Objects.requireNonNull(write, "write"), catchUpThrough, acknowledgedThrough);
    }

    /** Settle only a confirmed successful PDK operation. An unknown result retains its intent. */
    public SrsReplicaControl confirmWrite(String currentWriter, Write write) {
        return confirmWrite(currentWriter, write, true);
    }

    /** Old log payloads can invalidate evidence, but only a fresh generation can establish it. */
    public SrsReplicaControl confirmWrite(String currentWriter, Write write, boolean numbersProven) {
        requireOwner(currentWriter);
        if (write == null || !write.equals(pendingWrite)) throw new IllegalStateException("wrong replica write receipt");
        return new SrsReplicaControl(id, collection, revision + 1, generation, keyVersion,
                phase == Phase.CLEARING ? Phase.BUILDING : phase, writer, null, replayAnchor, catchUpThrough,
                write.through() < 0 ? acknowledgedThrough : write.through(), placement,
                numbersProven || numericVersion == LEGACY_NUMBERS ? numericVersion : 0);
    }

    /** Settle the exact pending call after the sink has proved it ended without writing rows. */
    public SrsReplicaControl rejectWrite(String currentWriter, Write write) {
        requireOwner(currentWriter);
        if (write == null || !write.equals(pendingWrite)) throw new IllegalStateException("wrong replica rejection receipt");
        return next(phase, writer, null, catchUpThrough, acknowledgedThrough);
    }

    public SrsReplicaControl finishScan(String currentWriter, SrsTableCheckpoint durableTarget) {
        requireDrained(currentWriter);
        if (phase != Phase.BUILDING || !sameRing(replayAnchor.model(), durableTarget.model())
                || durableTarget.sequence() < replayAnchor.sequence()) {
            throw new IllegalStateException("replica scan requires a durable target on its original log");
        }
        return next(Phase.CATCHING_UP, writer, null, durableTarget.sequence(), replayAnchor.sequence());
    }

    /** Publish after acknowledging the fixed durable table position selected at scan completion. */
    public SrsReplicaControl publishReady(String currentWriter) {
        requireDrained(currentWriter);
        if (phase != Phase.CATCHING_UP || acknowledgedThrough < catchUpThrough) {
            throw new IllegalStateException("replica has not acknowledged its durable catch-up target");
        }
        return next(Phase.READY, writer, null, catchUpThrough, acknowledgedThrough);
    }

    /** Transfer at the exact durable cut. A caller without a successor vertex keeps the owner instead. */
    public SrsReplicaControl transfer(String currentWriter, String successor, long acknowledgedCut) {
        requireDrained(currentWriter);
        if (phase != Phase.READY || !present(successor) || successor.equals(writer)
                || acknowledgedCut != acknowledgedThrough) {
            throw new IllegalStateException("invalid replica writer handoff");
        }
        Placement returned = placement == null ? null : new Placement(placement.homeJob(), placement.homeJob());
        return new SrsReplicaControl(id, collection, revision + 1, generation, keyVersion, Phase.READY, successor,
                null, replayAnchor, catchUpThrough, acknowledgedThrough, returned, numericVersion);
    }

    /** An unclaimed handoff grant is durable and can never authorize a PDK write. */
    public boolean handoffPending() {
        return writer != null && writer.startsWith("handoff:");
    }

    public SrsReplicaControl acceptHandoff(String newWriter) {
        if (!handoffPending() || pendingWrite != null || !present(newWriter) || newWriter.startsWith("handoff:")) {
            throw new IllegalStateException("replica has no unclaimed handoff grant");
        }
        return next(phase, newWriter, null, catchUpThrough, acknowledgedThrough);
    }

    public SrsReplicaControl release(String currentWriter) {
        requireDrained(currentWriter);
        return next(phase, null, null, catchUpThrough, acknowledgedThrough);
    }

    public boolean canRead(long requiredGeneration, long requiredKeyVersion, long requiredSequence) {
        return phase == Phase.READY && generation == requiredGeneration && keyVersion == requiredKeyVersion
                && requiredSequence >= -1 && acknowledgedThrough >= requiredSequence;
    }

    public long nextSequence() {
        return acknowledgedThrough + 1;
    }

    private SrsReplicaControl next(Phase nextPhase, String nextWriter, Write write, Long target, long ack) {
        return new SrsReplicaControl(id, collection, revision + 1, generation, keyVersion, nextPhase,
                nextWriter, write, replayAnchor, target, ack, placement, numericVersion);
    }

    private void requireDrained(String currentWriter) {
        requireOwner(currentWriter);
        if (pendingWrite != null) throw new IllegalStateException("replica writer has not drained");
    }

    private void requireOwner(String currentWriter) {
        if (!present(currentWriter) || !currentWriter.equals(writer)) {
            throw new IllegalStateException("replica writer is not current");
        }
    }

    private static boolean sameRing(SrsModelKey left, SrsModelKey right) {
        return left.miningChainId().equals(right.miningChainId()) && left.table().equals(right.table())
                && left.cacheIncarnation().equals(right.cacheIncarnation());
    }

    private static boolean present(String value) {
        return value != null && !value.isBlank();
    }
}
