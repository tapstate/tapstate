package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsKeyMoveRecovery;
import org.bson.Document;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Strict BSON v3 active-root receipt codec. Parsing does not authorize execution or restore history. */
final class MongoSrsKeyMoveRecovery {
    static final String FIELD = "keyMoveRecovery";
    private static final Set<String> FIELDS = Set.of("formatVersion", "reservation", "revision", "phase", "preparedAt",
            "expiresAt", "seal", "candidate", "consumedAt");
    private MongoSrsKeyMoveRecovery() {}

    static Optional<SrsKeyMoveRecovery.Receipt> read(Document root) {
        if (!root.containsKey(FIELD)) return Optional.empty();
        try {
            if (!Integer.valueOf(3).equals(root.get("formatVersion")) || root.containsKey("recoveryControl")) throw unreadable();
            Document row = root.get(FIELD, Document.class);
            if (row == null || !row.keySet().equals(FIELDS) || !Integer.valueOf(1).equals(row.get("formatVersion"))) throw unreadable();
            Document request = row.get("reservation", Document.class);
            exact(request, "chain", "operation", "pipeline", "table", "expectedRootRevision", "originalEpoch", "firstRequiredPhysicalSequence",
                    "originalPhysicalTail", "confirmedThrough", "consumerSnapshotHash", "originalRootHash", "quarantined");
            Document scope = request.get("pipeline", Document.class);
            exact(scope, "cluster", "binding", "cache", "pipeline", "generation");
            var pipeline = new PipelineIntentScope(scope.getString("cluster"), scope.getLong("binding"), scope.getString("cache"),
                    scope.getString("pipeline"), scope.getLong("generation"));
            var reservation = new SrsKeyMoveRecovery.Reservation(request.getString("chain"), UUID.fromString(request.getString("operation")),
                    pipeline, request.getString("table"), request.getLong("expectedRootRevision"), request.getLong("originalEpoch"),
                    request.getLong("firstRequiredPhysicalSequence"), request.getLong("originalPhysicalTail"), request.getLong("confirmedThrough"),
                    request.getString("consumerSnapshotHash"), request.getString("originalRootHash"), request.getBoolean("quarantined"));
            if (!reservation.chain().equals(root.getString("_id")) || !pipeline.cacheIncarnation().equals(root.getString("cacheIncarnation"))) throw unreadable();
            SrsKeyMoveRecovery.Seal seal = null;
            if (row.get("seal") != null) {
                Document value = row.get("seal", Document.class);
                exact(value, "id", "digest", "epoch", "sequence", "lastPhysicalSequence", "producer");
                seal = new SrsKeyMoveRecovery.Seal(UUID.fromString(value.getString("id")), value.getString("digest"), new SourceOrder(value.getLong("epoch"), value.getLong("sequence")),
                        value.getLong("lastPhysicalSequence"), WorkloadClaimDocuments.readCapture(value.get("producer", Document.class)));
            }
            SrsKeyMoveRecovery.Candidate candidate = null;
            if (row.get("candidate") != null) {
                Document value = row.get("candidate", Document.class);
                exact(value, "nonce", "fence", "runId");
                candidate = new SrsKeyMoveRecovery.Candidate(UUID.fromString(value.getString("nonce")),
                        WorkloadClaimDocuments.readPipeline(value.get("fence", Document.class)), value.getString("runId"));
            }
            var receipt = new SrsKeyMoveRecovery.Receipt(reservation, row.getLong("revision"), SrsKeyMoveRecovery.Phase.valueOf(row.getString("phase")),
                    row.getDate("preparedAt").toInstant(), row.getDate("expiresAt").toInstant(), seal, candidate,
                    row.get("consumedAt") == null ? null : row.getDate("consumedAt").toInstant());
            if (!encode(receipt).equals(row) || row.toJson().length() > 32 * 1024) throw unreadable();
            return Optional.of(receipt);
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }

    static Document original(Document root) {
        if (read(root).isEmpty()) return root;
        var original = new Document(root);
        original.remove(FIELD);
        original.put("formatVersion", 1);
        return original;
    }

    static boolean quarantine(Document root) {
        return read(root).map(value -> value.reservation().quarantined() && value.phase() != SrsKeyMoveRecovery.Phase.SETTLED).orElse(false);
    }

    static boolean pins(Document root) {
        return read(root).map(value -> value.phase() != SrsKeyMoveRecovery.Phase.SETTLED
                && value.phase() != SrsKeyMoveRecovery.Phase.REVOKED && value.phase() != SrsKeyMoveRecovery.Phase.NON_REPLAYABLE).orElse(false);
    }

    static long trimLimit(Document root, long requested) {
        return pins(root) ? Math.min(requested, read(root).orElseThrow().reservation().firstRequiredPhysicalSequence() - 1) : requested;
    }

    static Document with(Document root, SrsKeyMoveRecovery.Receipt receipt) {
        var replacement = new Document(root);
        replacement.put("formatVersion", 3);
        replacement.put(FIELD, encode(receipt));
        read(replacement);
        return replacement;
    }

    static SrsKeyMoveRecovery.Receipt transition(SrsKeyMoveRecovery.Receipt expected, SrsKeyMoveRecovery.Phase phase,
            SrsKeyMoveRecovery.Seal seal, SrsKeyMoveRecovery.Candidate candidate, Instant now) {
        boolean allowed = switch (expected.phase()) {
            case PREPARING -> phase == SrsKeyMoveRecovery.Phase.SEALED || phase == SrsKeyMoveRecovery.Phase.REVOKED;
            case SEALED -> phase == SrsKeyMoveRecovery.Phase.ATTACHED || phase == SrsKeyMoveRecovery.Phase.REVOKED;
            case ATTACHED -> phase == SrsKeyMoveRecovery.Phase.CONSUMED || phase == SrsKeyMoveRecovery.Phase.REVOKED;
            case CONSUMED -> phase == SrsKeyMoveRecovery.Phase.SETTLED || phase == SrsKeyMoveRecovery.Phase.NON_REPLAYABLE;
            case REVOKED, SETTLED, NON_REPLAYABLE -> false;
        };
        if (!allowed || expected.revision() >= Long.MAX_VALUE - 1) throw refused(expected);
        if (phase != SrsKeyMoveRecovery.Phase.REVOKED && phase != SrsKeyMoveRecovery.Phase.NON_REPLAYABLE
                && (!now.isBefore(expected.expiresAt()) || expected.consumedAt() != null
                    && !now.isBefore(expected.consumedAt().plusSeconds(1800)))) throw refused(expected);
        if (expected.seal() != null && !expected.seal().equals(seal) || expected.candidate() != null && !expected.candidate().equals(candidate))
            throw refused(expected);
        return new SrsKeyMoveRecovery.Receipt(expected.reservation(), expected.revision() + 1, phase, expected.preparedAt(), expected.expiresAt(),
                seal, candidate, phase == SrsKeyMoveRecovery.Phase.CONSUMED ? now : expected.consumedAt());
    }

    static Document encode(SrsKeyMoveRecovery.Receipt value) {
        var request = value.reservation(); var scope = request.pipeline();
        var reservation = new Document("chain", request.chain()).append("operation", request.operation().toString())
                .append("pipeline", new Document("cluster", scope.clusterId()).append("binding", scope.bindingVersion()).append("cache", scope.cacheIncarnation())
                        .append("pipeline", scope.pipelineId()).append("generation", scope.stateGeneration()))
                .append("table", request.table()).append("expectedRootRevision", request.expectedRootRevision()).append("originalEpoch", request.originalEpoch())
                .append("firstRequiredPhysicalSequence", request.firstRequiredPhysicalSequence()).append("originalPhysicalTail", request.originalPhysicalTail()).append("confirmedThrough", request.confirmedThrough())
                .append("consumerSnapshotHash", request.consumerSnapshotHash()).append("originalRootHash", request.originalRootHash()).append("quarantined", request.quarantined());
        var seal = value.seal(); var candidate = value.candidate();
        return new Document("formatVersion", 1).append("reservation", reservation).append("revision", value.revision()).append("phase", value.phase().name())
                .append("preparedAt", Date.from(value.preparedAt())).append("expiresAt", Date.from(value.expiresAt()))
                .append("seal", seal == null ? null : new Document("id", seal.id().toString()).append("digest", seal.digest()).append("epoch", seal.lastSourceOrder().epoch())
                        .append("sequence", seal.lastSourceOrder().seq()).append("lastPhysicalSequence", seal.lastPhysicalSequence())
                        .append("producer", WorkloadClaimDocuments.stored(seal.producer())))
                .append("candidate", candidate == null ? null : new Document("nonce", candidate.nonce().toString())
                        .append("fence", WorkloadClaimDocuments.stored(candidate.fence())).append("runId", candidate.runId()))
                .append("consumedAt", value.consumedAt() == null ? null : Date.from(value.consumedAt()));
    }
    private static void exact(Document value, String... names) { if (value == null || !value.keySet().equals(Set.of(names))) throw unreadable(); }
    private static TapstateException refused(SrsKeyMoveRecovery.Receipt value) {
        return new TapstateException(IoError.KEY_MOVE_RECOVERY_UNCERTAIN, Map.of("pipeline", value.reservation().pipeline().pipelineId()), null);
    }
    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-chain", "field", "key-move-recovery"), null);
    }
}
