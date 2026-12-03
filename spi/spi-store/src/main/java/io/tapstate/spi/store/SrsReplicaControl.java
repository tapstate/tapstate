package io.tapstate.spi.store;

import java.util.Objects;

/** Current authority and durable progress for one fixed replica collection. */
public record SrsReplicaControl(SrsReplicaId id, String collection, long revision, long generation,
        long keyVersion, Phase phase, String writer, Write pendingWrite, SrsTableCheckpoint replayAnchor,
        Long catchUpThrough, long acknowledgedThrough) {

    public enum Phase { RESERVED, CLEARING, BUILDING, CATCHING_UP, READY }

    /** The durable intent preceding one PDK call or a batch of ordered PDK calls. */
    public record Write(String operation, long through) {
        public Write {
            if (!present(operation) || through < -1 || through == Long.MAX_VALUE) {
                throw new IllegalArgumentException("invalid replica write");
            }
        }
    }

    public SrsReplicaControl {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(phase, "phase");
        if (!SrsReplicaId.isShortName(collection) || revision < 0 || revision == Long.MAX_VALUE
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

    public SrsReplicaControl startBuild(String newWriter, long version, SrsTableCheckpoint anchor) {
        if (writer != null || pendingWrite != null || !present(newWriter) || version < keyVersion) {
            throw new IllegalStateException("replica writer has not drained or key version is stale");
        }
        Phase next = phase == Phase.RESERVED ? Phase.BUILDING : Phase.CLEARING;
        return new SrsReplicaControl(id, collection, revision + 1, generation + 1, version, next,
                newWriter, null, anchor, null, -1);
    }

    public SrsReplicaControl resume(String newWriter, long version) {
        if (writer != null || !present(newWriter) || version != keyVersion
                || phase != Phase.CATCHING_UP && phase != Phase.READY) {
            throw new IllegalStateException("replica cannot resume its original generation");
        }
        return next(phase, newWriter, null, catchUpThrough, acknowledgedThrough);
    }

    public SrsReplicaControl beginWrite(String currentWriter, Write write) {
        requireOwner(currentWriter);
        if (pendingWrite != null) throw new IllegalStateException("replica has an unsettled PDK call");
        return next(phase, writer, Objects.requireNonNull(write, "write"), catchUpThrough, acknowledgedThrough);
    }

    /** Settle only a confirmed successful PDK operation. An unknown result retains its intent. */
    public SrsReplicaControl confirmWrite(String currentWriter, Write write) {
        requireOwner(currentWriter);
        if (write == null || !write.equals(pendingWrite)) throw new IllegalStateException("wrong replica write receipt");
        return next(phase == Phase.CLEARING ? Phase.BUILDING : phase, writer, null, catchUpThrough,
                write.through() < 0 ? acknowledgedThrough : write.through());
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
        return next(Phase.READY, successor, null, catchUpThrough, acknowledgedThrough);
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
                nextWriter, write, replayAnchor, target, ack);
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
