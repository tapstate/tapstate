package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineStoreViews;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.Document;

/** One read-only image across every Nest placement in a stopped Pipeline's inventory. */
final class MongoStoppedNest {
    private final MongoCachePipelineAccess access;
    private final long epoch;

    MongoStoppedNest(MongoCachePipelineAccess access, long epoch) {
        this.access = access;
        this.epoch = epoch;
    }

    private record Boundary(long checkpointFence, long writes, Document inventory) {}

    MongoCacheDomain.StoppedNestReading inspect(MongoClient client, Runnable active, PipelineStoreViews.NestVisitor visitor) {
        // Run the visitor outside withTransaction: a transient retry must never deliver a prefix twice.
        var original = current(true);
        return MongoCaptureStartupRows.readSnapshot(client, active, session -> {
            if (!original.equals(boundary(session))) throw MongoCachePipelineAccess.claimFenced();
            var counts = new LinkedHashMap<OperatorPlacement, Long>();
            Runnable check = () -> {
                if (!original.equals(current(false))) throw MongoCachePipelineAccess.claimFenced();
            };
            for (var location : original.inventory().getList("placements", Document.class)) {
                var placement = MongoOperatorInventory.placement(access.scope, location);
                if (placement.resource() != OperatorPlacement.Resource.NEST_STATE) continue;
                var store = new MongoCacheOperatorStateStore(access, placement);
                counts.put(placement, store.inspectStopped(session, original.inventory(), check, visitor));
            }
            Runnable requireCurrent = () -> {
                active.run();
                if (!original.equals(current(true))) throw MongoCachePipelineAccess.claimFenced();
            };
            requireCurrent.run();
            return new MongoCacheDomain.StoppedNestReading(Map.copyOf(counts), requireCurrent);
        });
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
        if (state.getLong("epoch") != epoch || !StateJson.of(PipelineState.STOPPED).equals(state.get("stateJson"))) {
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
