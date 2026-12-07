package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.SinkPreparationStore;
import java.security.MessageDigest;
import java.util.function.Consumer;
import java.util.function.BiConsumer;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.Document;

/** One read-only image across every Nest placement in a stopped Pipeline's inventory. */
final class MongoStoppedNest {
    private final MongoCachePipelineAccess access;
    private final long epoch;
    private final PipelineState requiredState;

    MongoStoppedNest(MongoCachePipelineAccess access, long epoch) {
        this(access, epoch, PipelineState.STOPPED);
    }

    private MongoStoppedNest(MongoCachePipelineAccess access, long epoch, PipelineState requiredState) {
        this.requiredState = requiredState;
        this.access = access;
        this.epoch = epoch;
    }

    private record Boundary(long checkpointFence, long writes, Document inventory) {}

    MongoCacheDomain.StoppedNestReading inspect(MongoClient client, Runnable active, PipelineStoreViews.NestVisitor visitor) {
        return scan(client, active, visitor, current(true));
    }

    private static final long MAX_REPLACEMENT_ROOTS = 50_000L;
    private static final long MAX_REPLACEMENT_BYTES = 128L * 1024 * 1024;

    private record Replacement(MongoStoppedNest scan, Boundary before, OperatorPlacement root,
            Map<OperatorPlacement, Long> counts, String digest, Runnable active, Consumer<BiConsumer<String, byte[]>> replay)
            implements SinkPreparationStore.NestReplacement {}

    private static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (java.security.NoSuchAlgorithmException unavailable) { throw new IllegalStateException(unavailable); }
    }

    /**
     * Order-independent 256-bit multiset sum of per-record SHA-256 digests paired with record count.
     * Unsorted placement cursor scans can return the same documents in a different physical order after
     * a primary stepdown or compaction without any logical state mutation.
     */
    static final class Fingerprint {
        private final int[] sum = new int[8];
        private long count;

        void add(OperatorPlacement placement, String key, byte[] state, boolean pending) {
            if (pending) throw MongoCachePipelineAccess.claimFenced();
            var hash = digest();
            updateText(hash, placement.database());
            updateText(hash, placement.stepId());
            updateText(hash, placement.pathId());
            updateText(hash, placement.namespace());
            updateText(hash, key);
            hash.update(java.nio.ByteBuffer.allocate(4).putInt(state.length).array());
            hash.update(state);
            byte[] entry = hash.digest();
            long carry = 0;
            for (int i = 7; i >= 0; i--) {
                int offset = i * 4;
                long lane = ((entry[offset] & 0xffL) << 24)
                        | ((entry[offset + 1] & 0xffL) << 16)
                        | ((entry[offset + 2] & 0xffL) << 8)
                        | (entry[offset + 3] & 0xffL);
                long total = (sum[i] & 0xffff_ffffL) + lane + carry;
                sum[i] = (int) total;
                carry = total >>> 32;
            }
            count++;
        }

        private static void updateText(MessageDigest hash, String text) {
            hash.update(java.nio.ByteBuffer.allocate(4).putInt(text.length()).array());
            for (int i = 0; i < text.length(); i++) {
                hash.update((byte) (text.charAt(i) >>> 8));
                hash.update((byte) text.charAt(i));
            }
        }

        String hex() {
            var encoded = java.nio.ByteBuffer.allocate(40);
            for (int word : sum) encoded.putInt(word);
            encoded.putLong(count);
            return HexFormat.of().formatHex(encoded.array());
        }
    }

    static void requireReplacementBudget(String pipelineId, String target, long roots, long bytes,
            long maxRoots, long maxBytes) {
        if (roots > maxRoots) {
            throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.SINK_MODEL_CAPACITY,
                    Map.of("pipeline", pipelineId, "target", target, "bytes", roots, "limit", maxRoots), null);
        }
        if (bytes > maxBytes) {
            throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.SINK_MODEL_CAPACITY,
                    Map.of("pipeline", pipelineId, "target", target, "bytes", bytes, "limit", maxBytes), null);
        }
    }

    MongoCacheDomain.StartingNestReading starting(MongoClient client, Runnable active, PipelineStoreViews.NestVisitor visitor,
            OperatorPlacement root, Consumer<BiConsumer<String, byte[]>> replay) {
        var opening = new MongoStoppedNest(access, epoch, PipelineState.RUNNING);
        var before = opening.current(true);
        var hash = new Fingerprint();
        var rootStats = new long[2];
        var reading = opening.scan(client, active, (placement, key, state, pending) -> {
            hash.add(placement, key, state, pending);
            if (root.equals(placement)) {
                rootStats[0]++;
                rootStats[1] += state.length + 2L * key.length();
                requireReplacementBudget(access.scope.pipelineId(), root.namespace(),
                        rootStats[0], rootStats[1], MAX_REPLACEMENT_ROOTS, MAX_REPLACEMENT_BYTES);
            }
            visitor.accept(placement, key, state, pending);
        }, before);
        if (!reading.counts().containsKey(root)) throw MongoCachePipelineAccess.claimFenced();
        return new MongoCacheDomain.StartingNestReading(reading,
                new Replacement(opening, before, root, reading.counts(), hash.hex(), active, replay));
    }

    static void replace(ClientSession session, MongoCachePipelineAccess access, SinkPreparationStore.NestReplacement proof) {
        if (!(proof instanceof Replacement image) || !access.scope.equals(image.root().scope())
                || !access.originalClaim().equals(image.scan().access.originalClaim())) throw MongoCachePipelineAccess.claimFenced();
        var before = image.before();
        var current = image.scan().boundary(session);
        if (!before.inventory().equals(current.inventory())) throw MongoCachePipelineAccess.claimFenced();
        // The capture transaction advances both fences once. Other startup writes can also advance them.
        // In that case compare every placement against the scanned bytes under the transaction's write fence.
        if (current.checkpointFence() != Math.incrementExact(before.checkpointFence())
                || current.writes() != Math.incrementExact(before.writes())) {
            if (current.checkpointFence() <= before.checkpointFence() || current.writes() <= before.writes()) {
                throw MongoCachePipelineAccess.claimFenced();
            }
            var hash = new Fingerprint();
            for (var location : current.inventory().getList("placements", Document.class)) {
                var placement = MongoOperatorInventory.placement(access.scope, location);
                if (placement.resource() != OperatorPlacement.Resource.NEST_STATE) continue;
                var store = new MongoCacheOperatorStateStore(image.scan().access, placement);
                long count = store.inspectStopped(session, current.inventory(), image.active(),
                        (map, key, state, pending) -> hash.add(map, key, state, pending));
                if (count != image.counts().get(placement)) throw MongoCachePipelineAccess.claimFenced();
            }
            if (!image.digest().equals(hash.hex())) throw MongoCachePipelineAccess.claimFenced();
        }
        new MongoCacheOperatorStateStore(image.scan().access, image.root()).replaceStoppedRoots(session, before.inventory(),
                image.counts().get(image.root()), image.replay());
    }

    private MongoCacheDomain.StoppedNestReading scan(MongoClient client, Runnable active,
            PipelineStoreViews.NestVisitor visitor, Boundary original) {
        // Run the visitor outside withTransaction: a transient retry must never deliver a prefix twice.
        return MongoCaptureStartupRows.readSnapshot(client, active, session -> {
            if (!unchanged(original, boundary(session))) throw MongoCachePipelineAccess.claimFenced();
            var counts = new LinkedHashMap<OperatorPlacement, Long>();
            Runnable check = () -> {
                if (!unchanged(original, current(false))) throw MongoCachePipelineAccess.claimFenced();
            };
            for (var location : original.inventory().getList("placements", Document.class)) {
                var placement = MongoOperatorInventory.placement(access.scope, location);
                if (placement.resource() != OperatorPlacement.Resource.NEST_STATE) continue;
                var store = new MongoCacheOperatorStateStore(access, placement);
                counts.put(placement, store.inspectStopped(session, original.inventory(), check, visitor));
            }
            Runnable requireCurrent = () -> {
                active.run();
                if (!unchanged(original, current(true))) throw MongoCachePipelineAccess.claimFenced();
            };
            requireCurrent.run();
            return new MongoCacheDomain.StoppedNestReading(Map.copyOf(counts), requireCurrent);
        });
    }

    private boolean unchanged(Boundary before, Boundary current) {
        // Only the opening path can verify intervening writes against a digest in the final transaction.
        return requiredState == PipelineState.RUNNING ? before.inventory().equals(current.inventory()) : before.equals(current);
    }

    private Boundary current(boolean verifyStorage) {
        return access.metadataTransaction(SystemCollections.CACHE_OPERATOR_CLEANUP, false, session -> {
            var current = boundary(session);
            if (verifyStorage) requireStorage(session, current.inventory());
            return current;
        });
    }

    // A missing collection can look like an empty result, and a replaced external
    // database does not change the pipeline claim. Check both ends of the scan.
    private void requireStorage(ClientSession session, Document inventory) {
        var structure = new MongoCacheMetadataStructure(access.database, MongoRateHistoryStore.DEFAULT_RETENTION);
        structure.verifyFacet(SystemCollections.CACHE_NEST_WRITE_FENCES);
        structure.verifyFacet(SystemCollections.CACHE_NEST_STATE);
        for (var entry : inventory.getList("databases", Document.class)) {
            var target = access.operatorDatabase(entry.getString("database"), OperatorPlacement.Resource.NEST_STATE);
            String owner = MongoCacheOperatorDatabases.require(session, target, access.operatorDatabases);
            MongoOperatorInventory.requireDatabase(inventory, target.getName(), owner, access.scope);
        }
    }

    private Boundary boundary(ClientSession session) {
        var state = access.stateRow(session);
        if (state.getLong("epoch") != epoch || !StateJson.of(requiredState).equals(state.get("stateJson"))) {
            throw MongoCachePipelineAccess.claimFenced();
        }
        var claim = access.verifyOriginalClaim(session, true);
        var inventory = MongoOperatorInventory.require(session, access.database, access.scope);
        // Timed leases write through the claim counter. A process-local writer instead
        // owns a separate fence and must have relinquished it before inspection.
        if (inventory.containsKey(MongoLocalNestWrites.FIELD)
                || SystemCollections.CACHE_NEST_WRITE_FENCES.on(access.database)
                        .find(session, MongoLocalNestWrites.placements(access.scope)).projection(new Document("_id", 1))
                        .first() != null) throw MongoCachePipelineAccess.claimFenced();
        var writes = claim.getOrDefault("fencedPipelineWrites", 0L);
        if (!(writes instanceof Long count) || count < 0) throw access.unreadable("pipeline-write-count");
        return new Boundary(state.getLong("runtimeWriteFence"), count, inventory);
    }
}
