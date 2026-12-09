package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.*;
import org.bson.Document;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** A route and its translated start position become visible on the same CACHE commit. */
final class MongoSrsRouteHandoffs {
    private final MongoDatabase database;
    private final CacheBusinessScope business;
    private final MongoSrsConsumerStore consumers;
    private final MongoDirectChannelStore direct;
    private final MongoSrsBatchCheckpointStore checkpoints;
    private final MongoSrsChainStore chains;

    MongoSrsRouteHandoffs(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active) {
        this.database = database;
        this.business = business;
        consumers = new MongoSrsConsumerStore(client, database, business, active, () -> {});
        direct = new MongoDirectChannelStore(client, database, business, active);
        checkpoints = new MongoSrsBatchCheckpointStore(client, database, business, active);
        chains = new MongoSrsChainStore(client, database, business, active, () -> {});
    }

    static Map<String, DirectChannelPreparation> archived(Document claim, PipelineIntentScope pipeline) {
        Object history = claim.get(MongoPipelineSourcePreparations.ROUTE_HISTORY);
        return history == null ? Map.of() : MongoPipelineSourcePreparations.directBySource(
                MongoPipelineSourcePreparations.decode(history, pipeline));
    }

    Map<String, DirectChannelProgress> directStarts(ClientSession session, PipelineIntentScope pipeline,
            PipelinePreparationInputs requested, WorkloadClaimFence execution, Map<String, CaptureCacheState> captures,
            boolean snapshot, Document claim, Set<String> changed) {
        var archived = archived(claim, pipeline);
        var starts = new HashMap<String, DirectChannelProgress>();
        for (var channel : requested.directChannels()) {
            String source = channel.context().sourceId();
            if (!changed.contains(source)) continue;
            var previous = archived.get(source);
            var next = captures.get(source);
            String token = directToken(session, pipeline, source, channel, next, execution, previous, snapshot);
            starts.put(source, direct.previewSharedCheckpoint(session, channel, previous != null,
                    next.claim(), execution, token, snapshot));
        }
        return Map.copyOf(starts);
    }

    void commit(ClientSession session, PipelineIntentScope pipeline, PipelinePreparationInputs requested,
            WorkloadClaimFence execution, Map<String, CaptureCacheState> captures, boolean snapshot,
            Document claim, PipelinePreparationInputs before, Set<String> changed,
            Map<String, DirectChannelProgress> provenDirectStarts) {
        var originalDirect = MongoPipelineSourcePreparations.directBySource(before);
        var requestedDirect = MongoPipelineSourcePreparations.directBySource(requested);
        var archive = new HashMap<>(archived(claim, pipeline));
        if (!changed.containsAll(provenDirectStarts.keySet()) || !requestedDirect.keySet().containsAll(provenDirectStarts.keySet()))
            throw MongoCachePipelineAccess.claimFenced();
        for (String source : changed) {
            var capture = captures.get(source);
            boolean toShared = originalDirect.containsKey(source);
            if (capture == null || !business.equals(capture.preparation().scope()))
                throw unproven(pipeline, source, toShared, "capture binding is unavailable");
            if (toShared) {
                var original = originalDirect.get(source);
                toShared(session, pipeline, source, original, capture.preparation(), execution, snapshot);
                archive.put(source, original);
            } else {
                var requestedChannel = requestedDirect.get(source);
                var prior = archive.remove(source);
                var proven = provenDirectStarts.get(source);
                if (proven == null) throw unproven(pipeline, source, false, "the replacement reader has no verified source position");
                String token = directToken(session, pipeline, source, requestedChannel, capture, execution, prior, snapshot);
                if (!direct.adoptSharedCheckpoint(session, requestedChannel, prior != null, capture.claim(),
                        execution, token, snapshot, proven)) {
                    throw unproven(pipeline, source, false, "the acknowledged route boundary changed during reader verification");
                }
            }
        }
        var update = new Document("pipelineSources", MongoPipelineSourcePreparations.encode(requested))
                .append(MongoPipelineSourcePreparations.ROUTE_HISTORY, MongoPipelineSourcePreparations.encode(
                        new PipelinePreparationInputs(requested.pipelineHash(), requested.sourceHashes(), requested.selectedTables(),
                                java.util.List.copyOf(archive.values()))));
        writeRoutes(session, pipeline, execution, claim, update);
    }

    private void writeRoutes(ClientSession session, PipelineIntentScope pipeline, WorkloadClaimFence execution,
            Document claim, Document update) {
        var filter = new Document("_id", claim.get("_id")).append("pipelineScope", MongoPipelinePreparationFacts.scope(pipeline))
                .append("pipelineSources", claim.get("pipelineSources"))
                .append("executionGeneration", execution.executionGeneration());
        if (SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).updateOne(session, filter,
                new Document("$set", update)).getMatchedCount() != 1)
            throw MongoCachePipelineAccess.claimFenced();
    }

    boolean installClearedSharedRoutes(ClientSession session, PipelineIntentScope pipeline,
            PipelinePreparationInputs before, PipelinePreparationInputs requested, WorkloadClaimFence execution,
            Map<String, CaptureCacheState> captures, Document claim, Document state, Set<String> changed) {
        var originalDirect = MongoPipelineSourcePreparations.directBySource(before);
        if (!originalDirect.keySet().containsAll(changed) || claim.containsKey(MongoPipelineSourcePreparations.ROUTE_HISTORY))
            return false;
        var preparationId = claim.get("pipelinePreparation", Document.class).getString("preparationId");
        if (!MongoCachePipelineRebuilds.firstExecutionOfClearedGeneration(claim, pipeline, preparationId, state, execution))
            return false;
        for (String source : changed) {
            var capture = captures.get(source);
            if (capture == null || capture.preparation().mode() != CapturePreparation.Mode.SHARED_SRS
                    || !business.equals(capture.preparation().scope())
                    || !originalDirect.get(source).sourceIdentity().equals(capture.preparation().sourceIdentityHash()))
                return false;
        }

        // A clearing receipt establishes the generation. These initial records prove that opening
        // its old route never granted write authority or consumed an event.
        MongoSinkPreparationStore.requireResetInitial(claim, preparationId, pipeline);
        MongoSinkPreparationStore.requireEmpty(session, database, pipeline);
        MongoPipelineSourcePreparations.verifyInitial(session, database, pipeline, before);
        MongoSnapshotStateStore.verifyInitial(session, database, pipeline);
        // Declaring an external operator database can precede source opening.
        var inventory = MongoOperatorInventory.require(session, database, pipeline);
        if (!inventory.getList("shapes", Document.class).isEmpty() || !inventory.getList("placements", Document.class).isEmpty())
            return false;
        for (String source : changed) {
            var id = MongoDirectChannelRecords.id(originalDirect.get(source).context());
            if (SystemCollections.DIRECT_CHANNEL_OFFSETS.on(database).deleteOne(session, new Document("_id", id))
                    .getDeletedCount() != 1) throw MongoCachePipelineAccess.claimFenced();
        }
        writeRoutes(session, pipeline, execution, claim,
                new Document("pipelineSources", MongoPipelineSourcePreparations.encode(requested)));
        return true;
    }

    private void toShared(ClientSession session, PipelineIntentScope pipeline, String source,
            DirectChannelPreparation original, CapturePreparation shared, WorkloadClaimFence execution, boolean snapshot) {
        if (shared.mode() != CapturePreparation.Mode.SHARED_SRS
                || !original.sourceIdentity().equals(shared.sourceIdentityHash()))
            throw unproven(pipeline, source, true, "source binding differs from the retained direct channel");
        var old = direct.handoffProgress(session, original);
        var ack = old.cursor().sinkAcked();
        if (ack == null || old.pendingStartAt() != null || old.resumeOverride() != null
                || old.current().pipelineFence().executionGeneration() >= execution.executionGeneration()
                || snapshot && !old.cursor().snapshotCompletedTables().containsAll(original.tables()))
            throw unproven(pipeline, source, true, "no complete target-confirmed direct checkpoint");
        var root = chains.requireRoot(session, shared.chainId());
        var state = chains.state(session, root);
        if (!shared.captureId().equals(state.captureId()) || !state.servingTables().containsAll(original.tables())
                || state.pendingFreshFull() != null || state.resumeOverride() != null || state.checkpoint() == null)
            throw unproven(pipeline, source, true, "shared capture has no proven table coverage");
        var positions = exact(session, pipeline, source, state, ack.token(), original.tables(), true);
        if (positions == null) throw unproven(pipeline, source, true, "latest direct token has no unique committed shared boundary");
        var models = new HashMap<String, SrsModelKey>();
        var rings = new HashMap<String, String>();
        for (String table : original.tables()) {
            var checkpoint = state.checkpoint().tables().get(table);
            if (checkpoint == null || checkpoint.sequence() < positions.get(table))
                throw unproven(pipeline, source, true, "shared checkpoint does not cover the required table boundary");
            models.put(table, checkpoint.model());
            var head = new MongoSrsModelContexts(database, business).head(root, table);
            if (head == null || !(head.get("ringName") instanceof String ring))
                throw unproven(pipeline, source, true, "shared table ring is unavailable");
            rings.put(table, ring);
        }
        var bounds = MongoSrsLogStore.inspectRetainedBounds(session, database, Set.copyOf(rings.values())).byRing();
        for (var entry : rings.entrySet()) {
            long from = positions.get(entry.getKey()) + 1;
            var bound = bounds.get(entry.getValue());
            if (bound == null || from > bound.largestSequence() + 1)
                throw unproven(pipeline, source, true, "shared table boundary is unavailable");
            if (from <= bound.trimmedThrough()) throw new TapstateException(IoError.DIRECT_TO_SRS_WINDOW_EXPIRED,
                    Map.of("pipeline", pipeline.pipelineId(), "source", source, "table", entry.getKey(),
                            "sequence", from, "firstRetained", bound.trimmedThrough() + 1), null);
        }
        var context = new SrsConsumerContext(new SrsConsumerKey(shared.chainId(), pipeline.pipelineId(), source),
                pipeline.stateGeneration());
        var point = new ChainPosition(SourceOrder.snapshotRow(state.epoch()), ack.token());
        var completed = snapshot ? new SrsSnapshotPin(state.epoch(), ack.token(), models) : null;
        consumers.adoptDirectCheckpoint(session, context, execution, point, positions, completed);
    }

    private String directToken(ClientSession session, PipelineIntentScope pipeline, String source,
            DirectChannelPreparation requested, CaptureCacheState next, WorkloadClaimFence execution,
            DirectChannelPreparation archived, boolean snapshot) {
        if (archived != null && !archived.equals(requested))
            throw unproven(pipeline, source, false, "retained direct channel has a different binding");
        if (next == null || !business.equals(next.preparation().scope())
                || next.preparation().mode() != CapturePreparation.Mode.DIRECT
                || !requested.context().captureId().equals(next.preparation().captureId()))
            throw unproven(pipeline, source, false, "direct capture does not cover the retained source");
        var progress = consumers.handoffProgress(session, pipeline, source, execution);
        var chain = progress.context().key().miningChainId();
        var root = chains.requireRoot(session, chain);
        var state = chains.state(session, root);
        var captureKey = new WorkloadClaimKey(business.clusterId(), WorkloadClaimType.CAPTURE, state.captureId());
        var old = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,
                new Document("_id", MongoWorkloadClaimStore.id(captureKey))).first();
        if (old == null || !requested.sourceIdentity().equals(
                MongoCaptureCachePreparations.requirePreparation(old, captureKey, business).sourceIdentityHash())
                || !progress.ringDoneThrough().keySet().equals(requested.tables())
                || snapshot && !progress.cursor().snapshotCompletedTables().containsAll(requested.tables()))
            throw unproven(pipeline, source, false, "shared progress does not cover the complete direct subscription");
        var tokens = new LinkedHashSet<String>();
        if (progress.cursor().sinkAcked() != null) tokens.add(progress.cursor().sinkAcked().token());
        progress.cursor().sinkAckedByTable().values().forEach(point -> tokens.add(point.token()));
        tokens.remove(null);
        for (String token : tokens) {
            if (committedBoundary(state, token, progress.ringDoneThrough())
                    || progress.ringDoneThrough().equals(exact(session, pipeline, source, state, token, requested.tables(), false))) {
                return token;
            }
        }
        throw unproven(pipeline, source, false, "no source token covers exactly the acknowledged table positions");
    }

    private Map<String, Long> exact(ClientSession session, PipelineIntentScope pipeline, String source,
            SrsChainState chain, String token, Set<String> tables, boolean toShared) {
        try {
            return checkpoints.exact(session, chain.miningChainId(), chain.captureId(), token, tables).orElse(null);
        } catch (MongoException unavailable) {
            if (unavailable.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) throw unavailable;
            throw new TapstateException(toShared ? IoError.DIRECT_TO_SRS_UNPROVEN : IoError.SRS_TO_DIRECT_UNPROVEN,
                    Map.of("pipeline", pipeline.pipelineId(), "source", source, "reason", "shared checkpoint index unavailable"), unavailable);
        }
    }

    private static boolean committedBoundary(SrsChainState chain, String token, Map<String, Long> positions) {
        var checkpoint = chain.checkpoint();
        return checkpoint != null && token.equals(checkpoint.position().token())
                && positions.entrySet().stream().allMatch(entry -> {
                    var table = checkpoint.tables().get(entry.getKey());
                    return table != null && table.sequence() == entry.getValue();
                });
    }

    static TapstateException unproven(PipelineIntentScope pipeline, String source, boolean toShared, String reason) {
        return new TapstateException(toShared ? IoError.DIRECT_TO_SRS_UNPROVEN : IoError.SRS_TO_DIRECT_UNPROVEN,
                Map.of("pipeline", pipeline.pipelineId(), "source", source, "reason", reason), null);
    }
}
