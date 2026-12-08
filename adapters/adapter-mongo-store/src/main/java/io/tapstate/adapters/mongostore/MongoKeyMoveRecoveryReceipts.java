package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.PipelineKeyMoveRecovery;
import org.bson.Document;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Bounded CONFIG receipt codec. No external evidence is inferred from this record. */
final class MongoKeyMoveRecoveryReceipts {
    static final String FIELD = "keyMoveRecoveries";
    private static final Set<String> FIELDS = Set.of("operation", "intentRevision", "window", "rootIdentity", "rootRevision",
            "preparedAt", "expiresAt", "configuration", "receiptRevision", "phase", "evidence", "approvalDigest", "approvedBy", "candidate", "settledAt");

    private MongoKeyMoveRecoveryReceipts() {}

    static List<PipelineKeyMoveRecovery.Receipt> read(Document intent) {
        if (intent == null || !intent.containsKey(FIELD)) return List.of();
        try {
            var rows = intent.getList(FIELD, Document.class);
            if (rows.isEmpty() || rows.size() > 8 || !Integer.valueOf(2).equals(intent.get("formatVersion"))) throw invalid();
            var receipts = new ArrayList<PipelineKeyMoveRecovery.Receipt>();
            var ids = new HashSet<UUID>();
            int active = 0;
            for (var row : rows) {
                var value = decode(row);
                if (!ids.add(value.preparation().operation())) throw invalid();
                if (value.phase() != PipelineKeyMoveRecovery.Phase.SETTLED && ++active > 1) throw invalid();
                if (!value.preparation().scope().pipelineId().equals(intent.getString("_id"))) throw invalid();
                receipts.add(value);
            }
            return List.copyOf(receipts);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException malformed) {
            throw invalid();
        }
    }

    static Document encode(PipelineKeyMoveRecovery.Receipt receipt) {
        var preparation = receipt.preparation();
        var evidence = receipt.evidence();
        var candidate = receipt.candidate();
        var physical = new Document();
        preparation.configuration().collections().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey())
                .forEach(entry -> physical.append(entry.getKey(), entry.getValue().toString()));
        var installation = preparation.configuration().installation();
        return new Document("operation", preparation.operation().toString()).append("intentRevision", preparation.intentRevision())
                .append("window", MongoKeyMoveWindowStore.encode(preparation.window())).append("rootIdentity", preparation.rootIdentity())
                .append("rootRevision", preparation.rootRevision()).append("preparedAt", Date.from(preparation.preparedAt()))
                .append("configuration", new Document("clusterId", installation.clusterId()).append("installationId", installation.installationId())
                        .append("operationId", installation.operationId()).append("generation", installation.generation()).append("collections", physical))
                .append("expiresAt", Date.from(preparation.expiresAt())).append("receiptRevision", receipt.revision())
                .append("phase", receipt.phase().name()).append("evidence", evidence == null ? null
                        : new Document("seal", evidence.seal().toString()).append("volume", evidence.volume().toString())
                                .append("file", evidence.file().toString()).append("digest", evidence.digest())
                                .append("bytes", evidence.bytes()).append("entries", evidence.entries()))
                .append("approvalDigest", receipt.approvalDigest()).append("approvedBy", receipt.approvedBy())
                .append("candidate", candidate == null ? null : new Document("nonce", candidate.nonce().toString())
                        .append("executionId", candidate.executionId()).append("activation", candidate.activation()))
                .append("settledAt", receipt.settledAt() == null ? null : Date.from(receipt.settledAt()));
    }

    private static PipelineKeyMoveRecovery.Receipt decode(Document row) {
        if (!row.keySet().equals(FIELDS)) throw invalid();
        var window = MongoKeyMoveWindowStore.decode(row.get("window", Document.class));
        var physical = row.get("configuration", Document.class);
        var collections = new java.util.LinkedHashMap<String, UUID>();
        physical.get("collections", Document.class).forEach((key, value) -> collections.put(key, UUID.fromString((String) value)));
        var installation = new io.tapstate.spi.store.StorageSetupScope(physical.getString("clusterId"), physical.getString("installationId"),
                physical.getString("operationId"), physical.getLong("generation"));
        var preparation = new PipelineKeyMoveRecovery.Preparation(window.scope(), row.getLong("intentRevision"), window,
                UUID.fromString(row.getString("operation")), row.getString("rootIdentity"), row.getLong("rootRevision"),
                row.getDate("preparedAt").toInstant(), row.getDate("expiresAt").toInstant(),
                new PipelineKeyMoveRecovery.ConfigurationIdentity(installation, collections));
        var phase = PipelineKeyMoveRecovery.Phase.valueOf(row.getString("phase"));
        long revision = row.getLong("receiptRevision");
        if (revision < 1 || revision == Long.MAX_VALUE) throw invalid();
        var value = row.get("evidence", Document.class);
        PipelineKeyMoveRecovery.Evidence evidence = value == null ? null : new PipelineKeyMoveRecovery.Evidence(
                UUID.fromString(value.getString("seal")), UUID.fromString(value.getString("volume")),
                UUID.fromString(value.getString("file")), value.getString("digest"), value.getLong("bytes"), value.getInteger("entries"));
        var binding = row.get("candidate", Document.class);
        PipelineKeyMoveRecovery.Candidate candidate = binding == null ? null : new PipelineKeyMoveRecovery.Candidate(
                UUID.fromString(binding.getString("nonce")), binding.getLong("executionId"), binding.getString("activation"));
        String digest = row.getString("approvalDigest"), actor = row.getString("approvedBy");
        Instant settledAt = row.getDate("settledAt") == null ? null : row.getDate("settledAt").toInstant();
        if (phase == PipelineKeyMoveRecovery.Phase.PREPARING != (evidence == null)
                || phase.ordinal() >= PipelineKeyMoveRecovery.Phase.COMMITTED.ordinal()
                        && (digest == null || !digest.matches("[0-9a-f]{64}") || actor == null || actor.isBlank() || actor.length() > 256)
                || phase.ordinal() < PipelineKeyMoveRecovery.Phase.COMMITTED.ordinal() && (digest != null || actor != null)
                || phase.ordinal() >= PipelineKeyMoveRecovery.Phase.BOUND.ordinal() != (candidate != null)
                || phase == PipelineKeyMoveRecovery.Phase.SETTLED != (settledAt != null)) throw invalid();
        var result = new PipelineKeyMoveRecovery.Receipt(preparation, revision, phase, evidence, digest, actor, candidate, settledAt);
        if (!encode(result).equals(row)) throw invalid();
        return result;
    }

    static void put(Document intent, List<PipelineKeyMoveRecovery.Receipt> receipts) {
        for (var receipt : receipts) {
            if (encode(receipt).toBsonDocument().toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 16 * 1024)
                throw invalid();
        }
        intent.put("formatVersion", 2);
        intent.put(FIELD, receipts.stream().map(MongoKeyMoveRecoveryReceipts::encode).toList());
        if (intent.toBsonDocument().toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 160 * 1024) throw invalid();
        read(intent);
    }

    static void requireAbsent(Document row) {
        if (row != null && row.containsKey(FIELD)) throw io.tapstate.spi.store.PipelineKeyMoveWindows.unresolved(row.getString("_id"));
    }

    static void touchWindowFence(ClientSession session, MongoDatabase database, String pipeline, long execution, String activation) {
        var table = SystemCollections.PIPELINE_INTENTS.on(database);
        var intent = table.find(session, new Document("_id", pipeline)).first();
        var receipts = read(intent);
        if (receipts.isEmpty()) return;
        for (var receipt : receipts) {
            if (receipt.phase() == PipelineKeyMoveRecovery.Phase.SETTLED) continue;
            if (receipt.phase() != PipelineKeyMoveRecovery.Phase.BOUND || receipt.candidate().executionId() != execution
                    || !receipt.candidate().activation().equals(activation))
                throw io.tapstate.spi.store.PipelineKeyMoveWindows.unresolved(pipeline);
        }
        var fence = intent.getLong("keyMoveWriteFence");
        if (fence != null && fence >= Long.MAX_VALUE - 1) throw invalid();
        if (table.updateOne(session, intent, new Document("$inc", new Document("keyMoveWriteFence", 1L))).getMatchedCount() != 1)
            throw new IllegalStateException("Recovery window fence changed within one CONFIG snapshot");
    }

    private static io.tapstate.core.common.TapstateException invalid() { return MongoPipelineIntentStore.unreadable(); }
}
