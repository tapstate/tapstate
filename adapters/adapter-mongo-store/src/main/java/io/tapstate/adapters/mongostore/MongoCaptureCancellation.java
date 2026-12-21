package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.*;
import java.util.Objects;
import java.util.Optional;
import org.bson.Document;

import static io.tapstate.adapters.mongostore.MongoCapturePreparationFacts.fenced;

/** A single pending or completed cancellation per shared identity. No creation authority is serialized. */
public final class MongoCaptureCancellation {
    private MongoCaptureCancellation() {}

    /** Retry only a durable cancellation. Plain CONFIG reads never perform CACHE work. */
    public static Optional<CapturePreparation> readForStartup(CaptureStatePreparations configuration,
            CaptureCachePreparations cache, CacheBusinessScope scope, String capture) {
        var existing = configuration.read(scope, capture);
        if (existing.isPresent() && resume(configuration, cache, scope, capture))
            return configuration.read(scope, capture);
        return existing;
    }

    static boolean resume(CaptureStatePreparations configuration, CaptureCachePreparations cache,
            CacheBusinessScope scope, String capture) {
        if (!(configuration instanceof MongoCaptureStatePreparations config)
                || !(cache instanceof MongoCaptureCachePreparations original)) return false;
        var pending = config.pendingCancellation(scope, capture);
        if (pending == null) return false;
        finish(config, original, pending);
        return true;
    }

    public static RequiredNoteScope nextScope(CaptureStatePreparations configuration, RequiredNoteOwner owner) {
        long generation = configuration instanceof MongoCaptureStatePreparations config ? config.nextGeneration(owner) : 1;
        return new RequiredNoteScope(owner, generation);
    }

    public static void cancel(CaptureStatePreparations configuration, CaptureCachePreparations cache,
            FirstCaptureCreation grant, WorkloadClaimFence owner) {
        cancel(configuration, cache, grant, owner, null);
    }

    public static void cancel(CaptureStatePreparations configuration, CaptureCachePreparations cache,
            FirstCaptureCreation grant, WorkloadClaimFence owner, SourceBindingIdentity sourceIdentity) {
        if (!(configuration instanceof MongoCaptureStatePreparations config)
                || !(cache instanceof MongoCaptureCachePreparations original)
                || !(grant instanceof MongoCaptureStatePreparations.Creation creation)) throw fenced();
        creation.requireActive();
        var cancellation = creation.cancellation(owner, sourceIdentity);
        original.checkUnopened(cancellation);
        config.beginCancellation(cancellation);
        finish(config, original, cancellation);
    }

    static void finish(MongoCaptureStatePreparations config, MongoCaptureCachePreparations cache, Pending pending) {
        cache.removeUnopened(pending);
        config.completeCancellation(pending);
    }

    static void prepare(MongoDatabase database, SystemCollections collection) {
        StoreIo.run(() -> {
            var filter = new Document("name", collection.collectionName());
            if (database.listCollections().filter(filter).first() == null) {
                try { collection.prepareCollectionOn(database); }
                catch (com.mongodb.MongoCommandException conflict) {
                    if (conflict.getErrorCode() != 48) throw conflict;
                }
            }
            var row = database.listCollections().filter(filter).first();
            if (row == null || !"collection".equals(row.get("type")) || !new Document().equals(row.get("options"))) throw fenced();
        });
    }

    static Document id(long binding, String capture) {
        return new Document("bindingVersion", binding).append("capture", capture);
    }

    static RequiredNoteOwner owner(CapturePreparation preparation) {
        String chain = preparation.chainId();
        return new RequiredNoteOwner(preparation.scope().bindingVersion(), "pdk.chain." + chain,
                RequiredNoteOwner.Kind.CHAIN, chain, 0);
    }

    static Pending load(ClientSession session, MongoDatabase database, long binding, String capture) {
        var key = id(binding, capture);
        var row = SystemCollections.CAPTURE_CANCELLATIONS.on(database).find(session, new Document("_id", key)).first();
        if (row == null) return null;
        try {
            var birth = row.get("birth", Document.class);
            var result = new Pending(MongoCapturePreparationFacts.decode(birth), MongoCapturePreparationFacts.artifactHash(birth),
                    WorkloadClaimDocuments.readCapture(row.get("owner", Document.class)), row.getLong("generation"),
                    row.getString("target"), row.getString("rootHash"), row.getString("memberHash"),
                    row.getString("previous"), row.getBoolean("complete"));
            if (!key.equals(result.key()) || !row.equals(result.document())) throw fenced();
            return result;
        } catch (ClassCastException | NullPointerException | IllegalArgumentException invalid) {
            throw MongoCapturePreparationFacts.unreadable();
        }
    }

    static long next(ClientSession session, MongoDatabase database, RequiredNoteOwner owner) {
        var previous = load(session, database, owner.bindingVersion(), SourceCaptureIdentity.sharedCapture(owner.ownerId()));
        return previous == null ? 1 : previous.nextGeneration();
    }

    static String hash(Document value) { return CanonicalHash.ofText(value.toJson()); }

    record Pending(CapturePreparation birth, String artifact, WorkloadClaimFence fence, long generation,
            String target, String rootHash, String memberHash, String previous, boolean complete) {
        Pending {
            if (birth.replacement() || birth.mode() != CapturePreparation.Mode.SHARED_SRS
                    || !SourceCaptureIdentity.sharedCapture(birth.chainId()).equals(birth.captureId())
                    || !fence.key().resourceId().equals(birth.captureId()) || !fence.key().clusterId().equals(birth.scope().clusterId())
                    || fence.key().type() != WorkloadClaimType.CAPTURE || fence.executionGeneration() != 0
                    || generation < 1 || generation >= Long.MAX_VALUE / 2 || fence.claimGeneration() != generation * 2
                    || target == null || rootHash == null || memberHash == null) throw fenced();
        }
        long nextGeneration() {
            if (!complete) throw fenced();
            return generation + 1;
        }
        Document key() { return id(birth.scope().bindingVersion(), birth.captureId()); }
        Document birthRow() { return MongoCapturePreparationFacts.withArtifact(MongoCapturePreparationFacts.row(birth), artifact); }
        private Document facts() {
            return new Document("_id", key()).append("formatVersion", 1).append("birth", birthRow())
                    .append("owner", WorkloadClaimDocuments.stored(fence)).append("generation", generation)
                    .append("target", target).append("rootHash", rootHash).append("memberHash", memberHash).append("previous", previous);
        }
        Document document() {
            var row = facts().append("complete", complete);
            return row.append("digest", hash(row));
        }
        Document receipt() {
            return new Document("_id", key()).append("formatVersion", 1).append("digest", hash(facts()));
        }
        Pending completed() {
            return new Pending(birth, artifact, fence, generation, target, rootHash, memberHash, previous, true);
        }
        void requirePrevious(Document receipt) {
            if (!Objects.equals(previous, receipt == null ? null : hash(receipt))) throw fenced();
        }
    }
}
