package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import org.bson.Document;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Recovery mutations share the original CACHE client/session and the physical root write fence. */
final class MongoSrsKeyMoveRecoveryStore implements SrsKeyMoveRecovery {
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    private final Runnable active;
    private final Runnable structure;
    private final MongoSrsChainStore chains;

    MongoSrsKeyMoveRecoveryStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope,
            Runnable active, Runnable structure, MongoSrsChainStore chains) {
        this.client = client; this.database = database; this.scope = scope;
        this.active = active; this.structure = structure; this.chains = chains;
    }

    @Override public Reservation inspect(String chain, java.util.UUID operation, PipelineIntentScope pipeline, String table, boolean quarantine) {
        return transaction(session -> {
            var root = root(session, chain);
            if (MongoSrsKeyMoveRecovery.read(root).isPresent()) throw new TapstateException(IoError.KEY_MOVE_RECOVERY_UNCERTAIN, Map.of("pipeline", pipeline.pipelineId()), null);
            var probe = new Reservation(chain, operation, pipeline, table, root.getLong("modelWriteFence"), root.getLong("epoch"),
                    0, 0, -1, "0".repeat(64), "0".repeat(64), quarantine);
            var facts = consumer(session, probe);
            long confirmed = facts.cursor().ringDoneThrough().getOrDefault(table, -1L);
            String ring = null;
            for (var head : root.getList("modelContextHeads", Document.class)) {
                if (table.equals(head.getString("table"))) ring = head.getString("ringName");
            }
            if (ring == null) throw refused(probe);
            var bounds = SystemCollections.SRS_LOG_BOUNDS.on(database).find(session, new Document("_id", MongoSrsLogStore.boundsId(ring))).first();
            if (bounds == null || !(bounds.get("largestSequence") instanceof Long tail) || tail <= confirmed) throw refused(probe);
            return new Reservation(chain, operation, pipeline, table, root.getLong("modelWriteFence"), root.getLong("epoch"),
                    confirmed + 1, tail, confirmed, facts.hash(), CanonicalHash.ofText(root.toJson()), quarantine);
        });
    }

    @Override public Optional<Receipt> read(String chain) {
        return transaction(session -> MongoSrsKeyMoveRecovery.read(root(session, chain)));
    }

    @Override public Receipt prepare(Reservation reservation, WorkloadClaimFence captureFence, Runnable requirePreparing) {
        return transaction(session -> {
            requirePreparing.run(); requireCapability(session);
            var root = root(session, reservation.chain());
            var retained = MongoSrsKeyMoveRecovery.read(root);
            if (retained.isPresent()) {
                if (retained.orElseThrow().reservation().equals(reservation)) return retained.orElseThrow();
                throw refused(reservation);
            }
            if (!scope.equals(new CacheBusinessScope(reservation.pipeline().clusterId(), reservation.pipeline().bindingVersion(), reservation.pipeline().cacheIncarnation()))
                    || !Long.valueOf(reservation.expectedRootRevision()).equals(root.get("modelWriteFence"))
                    || !Long.valueOf(reservation.originalEpoch()).equals(root.get("epoch"))
                    || !reservation.originalRootHash().equals(CanonicalHash.ofText(root.toJson()))) throw refused(reservation);
            chains.prove(session, captureFence); chains.requireCapture(root, captureFence);
            var consumer = consumer(session, reservation);
            if (!reservation.consumerSnapshotHash().equals(consumer.hash())
                    || consumer.cursor().ringDoneThrough().getOrDefault(reservation.table(), -1L) != reservation.confirmedThrough()) throw refused(reservation);
            if (reservation.quarantined() && SystemCollections.SRS_CONSUMERS.on(database).countDocuments(session,
                    new Document("_id.chain", reservation.chain()).append("detached", false)) != 1) throw refused(reservation);
            var now = now(session, reservation.chain());
            var next = new Receipt(reservation, 1, Phase.PREPARING, now, now.plusSeconds(86_400), null, null, null);
            chains.replace(session, root, MongoSrsKeyMoveRecovery.with(root, next));
            requirePreparing.run(); return next;
        });
    }

    @Override public Receipt seal(Receipt expected, Seal sealed, WorkloadClaimFence captureFence, Runnable requirePreparing) {
        Objects.requireNonNull(sealed);
        return update(expected, Phase.SEALED, sealed, null, requirePreparing, (session, root) -> {
            chains.prove(session, captureFence);
            if (!captureFence.equals(sealed.producer()) || !root.getString("captureId").equals(captureFence.key().resourceId())
                    || sealed.lastPhysicalSequence() < expected.reservation().originalPhysicalTail()
                    || sealed.lastSourceOrder().epoch() < expected.reservation().originalEpoch()) throw refused(expected.reservation());
        });
    }
    @Override public Receipt attach(Receipt expected, Candidate candidate, Runnable requireBound) {
        return update(expected, Phase.ATTACHED, expected.seal(), candidate, requireBound, (session, root) -> {
            proveCandidate(session, candidate);
            requireOriginalProgress(session, expected.reservation());
        });
    }
    @Override public Receipt consume(Receipt expected, Runnable requireBound) {
        return update(expected, Phase.CONSUMED, expected.seal(), expected.candidate(), requireBound,
                (session, root) -> {
                    proveCandidate(session, expected.candidate());
                    requireOriginalProgress(session, expected.reservation());
                });
    }
    @Override public Receipt revoke(Receipt expected, Runnable requireRebinding) {
        return update(expected, Phase.REVOKED, expected.seal(), expected.candidate(), requireRebinding, (session, root) -> {
            // A quarantined tail is retained even when this candidate is revoked.
        });
    }
    @Override public Receipt settle(Receipt expected, Runnable requireBound) {
        return update(expected, Phase.SETTLED, expected.seal(), expected.candidate(), requireBound, (session, root) -> {
            proveCandidate(session, expected.candidate());
            var state = consumer(session, expected.reservation());
            var cursor = state.cursor(); var run = cursor.writerRun();
            var candidate = expected.candidate(); var table = expected.reservation().table();
            if (run == null || !candidate.fence().equals(run.commandFence()) || !candidate.runId().equals(run.runId())
                    || !run.expected().keySet().equals(java.util.Set.of(table))
                    || cursor.ringDoneThrough().getOrDefault(table, -1L) < expected.seal().lastPhysicalSequence()) throw refused(expected.reservation());
            var end = expected.seal().lastSourceOrder();
            var durable = cursor.value().sinkAckedByTable().get(table);
            if (durable == null || !sameEpochCovers(durable.order(), end)) throw refused(expected.reservation());
            for (String writer : run.expected().get(table)) {
                var report = run.progress().getOrDefault(table, Map.of()).get(writer);
                if (report == null || !sameEpochCovers(report.durableThrough(), end)) throw refused(expected.reservation());
            }
        });
    }

    private Receipt update(Receipt expected, Phase phase, Seal seal, Candidate candidate, Runnable authority, Proof proof) {
        return transaction(session -> {
            authority.run(); requireCapability(session);
            var root = root(session, expected.reservation().chain());
            var current = MongoSrsKeyMoveRecovery.read(root).orElseThrow(() -> refused(expected.reservation()));
            boolean sameTransition = current.revision() == expected.revision() + 1 && current.phase() == phase
                    && current.reservation().equals(expected.reservation()) && Objects.equals(current.seal(), seal)
                    && Objects.equals(current.candidate(), candidate);
            boolean sameConsumed = phase == Phase.CONSUMED && current.phase() == Phase.CONSUMED && current.equals(expected);
            if (sameTransition || sameConsumed) {
                // A receipt that can still permit first delivery is not a historical acknowledgement.
                if (phase == Phase.ATTACHED || phase == Phase.CONSUMED) {
                    var observed = now(session, expected.reservation().chain());
                    if (!observed.isBefore(current.expiresAt()) || current.consumedAt() != null
                            && !observed.isBefore(current.consumedAt().plusSeconds(1800))) throw refused(expected.reservation());
                    proof.verify(session, root);
                    authority.run();
                }
                return current;
            }
            if (!current.equals(expected)) throw refused(expected.reservation());
            proof.verify(session, root);
            var next = MongoSrsKeyMoveRecovery.transition(expected, phase, seal, candidate, now(session, expected.reservation().chain()));
            chains.replace(session, root, MongoSrsKeyMoveRecovery.with(root, next));
            authority.run(); return next;
        });
    }

    private void requireOriginalProgress(ClientSession session, Reservation reservation) {
        var actual = consumer(session, reservation);
        if (!actual.hash().equals(reservation.consumerSnapshotHash())
                || actual.cursor().ringDoneThrough().getOrDefault(reservation.table(), -1L) != reservation.confirmedThrough())
            throw refused(reservation);
    }

    private record ConsumerFacts(Document membership, MongoSrsConsumerRecords.Cursor cursor, String hash) {}
    private ConsumerFacts consumer(ClientSession session, Reservation request) {
        var rows = SystemCollections.SRS_CONSUMERS.on(database).find(session,
                new Document("_id.chain", request.chain()).append("pipelineId", request.pipeline().pipelineId())
                        .append("stateGeneration", request.pipeline().stateGeneration()).append("detached", false)).limit(2).into(new java.util.ArrayList<>());
        if (rows.size() != 1) throw refused(request);
        var codec = new MongoSrsConsumerRecords(scope);
        var membership = codec.membership(rows.getFirst());
        if (!membership.tables().equals(java.util.Set.of(request.table()))) throw refused(request);
        var offset = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(database).find(session, new Document("_id", rows.getFirst().get("_id"))).first();
        if (offset == null) throw refused(request);
        var cursor = codec.cursor(membership, offset);
        String digest = CanonicalHash.ofText(new Document("membership", rows.getFirst()).append("offset", offset).toJson());
        return new ConsumerFacts(rows.getFirst(), cursor, digest);
    }
    private Document root(ClientSession session, String chain) {
        var row = chains.readRoot(session, chain);
        if (row == null) throw new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", chain), null);
        MongoSrsChainStore.controlState(row, scope, new MongoSrsModelContexts(database, scope));
        return row;
    }
    private void requireCapability(ClientSession session) {
        var marker = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "business")).first();
        if (marker == null || !Integer.valueOf(1).equals(marker.get("keyMoveRecoveryVersion")))
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-recovery-capability", "field", "keyMoveRecoveryVersion"), null);
    }
    private Instant now(ClientSession session, String chain) {
        var row = SystemCollections.SRS_CHAINS.on(database).aggregate(session, List.of(new Document("$match", new Document("_id", chain)),
                new Document("$project", new Document("_id", 0).append("now", "$$NOW")))).first();
        if (row == null || !(row.get("now") instanceof java.util.Date value))
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-recovery-capability", "field", "keyMoveRecoveryVersion"), null);
        return value.toInstant();
    }
    private void proveCandidate(ClientSession session, Candidate candidate) {
        if (candidate == null || SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).updateOne(session,
                WorkloadClaimDocuments.livePipeline(session, database, candidate.fence()),
                new Document("$inc", new Document("fencedChainWrites", 1L))).getMatchedCount() != 1)
            throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }
    private static boolean sameEpochCovers(io.tapstate.core.event.SourceOrder position, io.tapstate.core.event.SourceOrder end) {
        return position != null && position.epoch() == end.epoch() && position.seq() >= end.seq();
    }
    private <T> T transaction(Function<ClientSession, T> body) {
        return StoreIo.call(() -> {
            active.run();
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    active.run(); structure.run(); new MongoCacheBusinessIdentity(database, scope).requireReady(session);
                    T result = body.apply(session); active.run(); return result;
                }, TRANSACTION);
            }
        });
    }
    @FunctionalInterface private interface Proof { void verify(ClientSession session, Document root); }
    private static TapstateException refused(Reservation request) {
        return new TapstateException(IoError.KEY_MOVE_RECOVERY_UNCERTAIN, Map.of("pipeline", request.pipeline().pipelineId()), null);
    }
}
