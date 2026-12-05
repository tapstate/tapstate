package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.ClusterMembershipStore.NativeMember;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_MEMBERSHIP;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_NODE_REGISTRY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_WORKLOAD_CLAIMS;

/** Latest-only native observations, independent of identity lease liveness. */
final class MongoCacheNativeCohort {
    private static final String VIEW = "nativeView";
    private static final String JOINED = "nativeMember";
    private final MongoDatabase database;
    private final CacheBusinessScope scope;

    MongoCacheNativeCohort(MongoDatabase database, CacheBusinessScope scope) {
        this.database = database;
        this.scope = scope;
    }

    static boolean enabled(Document profile) {
        var inputs = profile.get("inputs", Document.class);
        return inputs != null && "2".equals(inputs.get("profile-protocol"));
    }

    void publish(ClientSession session, Document profile, ClusterMembership committed, WorkloadClaimFence publisher,
            List<NativeMember> members, Duration ttl) {
        if (!enabled(profile)) return;
        var content = content(profile, committed.revision(), sample(members));
        var tuples = content.getList("members", Document.class);
        var self = tuples.stream().filter(member -> publisher.owner().nodeId().equals(member.get("node"))).findFirst().orElseThrow(
                MongoCacheNativeCohort::fenced);
        if (!publisher.owner().bootId().equals(self.get("boot"))) throw fenced();
        Date now = now(session);
        var ownClaim = liveNode(session, self, now);
        if (ownClaim == null || !publisher.equals(WorkloadClaimFence.from(MongoWorkloadClaimStore.decodeStrict(ownClaim))))
            throw fenced();
        var ownRow = registry(session, profile, self);
        if (ownRow == null || !ownClaim.get("claimGeneration").equals(ownRow.get("claimGeneration"))) throw fenced();
        var peers = new ArrayList<Peer>();
        for (var member : tuples) {
            if (member.equals(self)) continue;
            var peer = peer(session, profile, member, now);
            if (peer == null) break;
            peers.add(peer);
        }
        var previous = ownRow.get(VIEW, Document.class);
        var next = new Document(ownRow).append(JOINED, self);
        if (peers.size() != tuples.size() - 1) {
            if (!self.equals(ownRow.get(JOINED))) {
                next.remove(VIEW);
                touchClaim(session, ownClaim);
                replaceRegistry(session, ownRow, next);
            }
            return;
        }
        for (var peer : peers) {
            if (!protect(session, peer, false)) throw fenced();
        }
        touchClaim(session, ownClaim);
        var until = Date.from(now.toInstant().plus(ttl));
        var lease = ownClaim.getDate("leaseUntil");
        if (until.after(lease)) until = lease;
        long revision = previous == null ? 1 : Math.incrementExact(previous.getLong("revision"));
        next.put(VIEW, new Document("schema", 1).append("revision", revision).append("at", now).append("validUntil", until)
                .append("publisher", WorkloadClaimDocuments.stored(publisher))
                .append("content", content).append("hash", hash(content)));
        replaceRegistry(session, ownRow, next);
    }

    boolean qualify(ClientSession session, Document profile, long revision, WorkloadClaimFence requester, Set<String> planned) {
        if (!enabled(profile)) return true;
        var membership = CACHE_CLUSTER_MEMBERSHIP.on(database).find(session, new Document("_id", scope.clusterId())
                .append("cacheScope", MongoValidationControlStore.scope(scope)).append("phase", "COMMITTED")
                .append("revision", revision)).first();
        if (membership == null) return false;
        var committed = Set.copyOf(membership.getList("activeNodeIds", String.class));
        int minimum = MongoCacheClusterCapacityStore.singleSurvivorProfile(profile) ? 1 : committed.size() / 2 + 1;
        if (planned.size() < minimum || !committed.containsAll(planned) || !planned.contains(requester.owner().nodeId()))
            return false;
        var now = now(session);
        var publisher = CACHE_CLUSTER_NODE_REGISTRY.on(database).find(session,
                new Document("_id", new Document("nodeId", requester.owner().nodeId()))
                        .append("bootId", requester.owner().bootId()).append("profileGeneration", profile.getLong("profileGeneration"))).first();
        if (publisher == null) return false;
        var ownerView = validView(publisher, profile, revision, now);
        if (ownerView == null) return false;
        var expected = ownerView.get("content", Document.class);
        var members = expected.getList("members", Document.class);
        var actual = members.stream().map(member -> member.getString("node")).collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (!planned.equals(actual)) return false;
        var peers = new ArrayList<Peer>();
        for (var member : members) {
            var peer = peer(session, profile, member, now);
            if (peer == null) return false;
            var view = validView(peer.registry(), profile, revision, now);
            if (view == null || !expected.equals(view.get("content"))
                    || !WorkloadClaimDocuments.stored(WorkloadClaimFence.from(MongoWorkloadClaimStore.decodeStrict(peer.claim())))
                            .equals(view.get("publisher"))) return false;
            peers.add(peer);
        }
        for (var peer : peers) {
            if (!protect(session, peer, true)) return false;
        }
        if (CACHE_CLUSTER_MEMBERSHIP.on(database).updateOne(session, membership,
                new Document("$inc", new Document("nativeQualificationFence", 1L))).getMatchedCount() != 1) throw fenced();
        return true;
    }

    private Document validView(Document node, Document profile, long revision, Date now) {
        var view = node.get(VIEW, Document.class);
        if (view == null) return null;
        var content = view.get("content", Document.class);
        if (!Integer.valueOf(1).equals(view.get("schema")) || !(view.get("revision") instanceof Long ordinal) || ordinal < 1
                || !(view.get("at") instanceof Date) || !(view.get("validUntil") instanceof Date until)
                || content == null || !hash(content).equals(view.get("hash")) || !(content.get("members") instanceof List<?>)) throw unreadable();
        WorkloadClaimDocuments.readNode(view.get("publisher", Document.class));
        if (!until.after(now) || !scope.clusterId().equals(content.get("cluster"))
                || !profile.get("profileGeneration").equals(content.get("profileGeneration"))
                || !profile.get("profileHash").equals(content.get("profileHash"))
                || !Long.valueOf(revision).equals(content.get("topologyRevision"))) return null;
        return view;
    }

    private record Peer(Document registry, Document claim) {}

    private Peer peer(ClientSession session, Document profile, Document member, Date now) {
        var row = registry(session, profile, member);
        if (row == null || !member.equals(row.get(JOINED))) return null;
        var claim = liveNode(session, member, now);
        return claim != null && row.get("claimGeneration").equals(claim.get("claimGeneration")) ? new Peer(row, claim) : null;
    }

    private Document registry(ClientSession session, Document profile, Document member) {
        return CACHE_CLUSTER_NODE_REGISTRY.on(database).find(session,
                new Document("_id", new Document("nodeId", member.get("node")))
                        .append("scope", profile.get("scope")).append("preparationId", profile.get("preparationId"))
                        .append("formatVersion", profile.get("formatVersion")).append("profileGeneration", profile.get("profileGeneration"))
                        .append("bootId", member.get("boot"))).first();
    }

    private Document liveNode(ClientSession session, Document member, Date now) {
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.NODE_SESSION, member.getString("node"));
        return CACHE_WORKLOAD_CLAIMS.on(database).find(session, new Document("_id", MongoWorkloadClaimStore.id(key))
                .append("ownerNodeId", member.get("node")).append("ownerBootId", member.get("boot"))
                .append("leaseUntil", new Document("$gt", now))).first();
    }

    private boolean protect(ClientSession session, Peer peer, boolean requiringFreshView) {
        touchClaim(session, peer.claim());
        var filter = new Document(peer.registry());
        if (requiringFreshView) filter.append("$expr", new Document("$gt", List.of("$nativeView.validUntil", "$$NOW")));
        return CACHE_CLUSTER_NODE_REGISTRY.on(database).updateOne(session, filter,
                new Document("$inc", new Document("nativeViewFence", 1L))).getMatchedCount() == 1;
    }

    private void touchClaim(ClientSession session, Document row) {
        var fence = WorkloadClaimFence.from(MongoWorkloadClaimStore.decodeStrict(row));
        if (CACHE_WORKLOAD_CLAIMS.on(database).updateOne(session, WorkloadClaimDocuments.live(fence),
                new Document("$inc", new Document("nativeViewFence", 1L))).getMatchedCount() != 1) throw fenced();
    }

    private void replaceRegistry(ClientSession session, Document previous, Document next) {
        if (CACHE_CLUSTER_NODE_REGISTRY.on(database).replaceOne(session, previous, next).getMatchedCount() != 1) throw fenced();
    }

    private Date now(ClientSession session) {
        var row = CACHE_CLUSTER_EXECUTION_PROFILES.on(database).aggregate(session, List.of(
                new Document("$match", new Document("_id", scope.clusterId())),
                new Document("$project", new Document("at", "$$NOW")))).first();
        if (row == null || !(row.get("at") instanceof Date at)) throw unreadable();
        return at;
    }

    private Document content(Document profile, long revision, List<Document> members) {
        return new Document("cluster", scope.clusterId()).append("profileGeneration", profile.get("profileGeneration"))
                .append("profileHash", profile.get("profileHash")).append("topologyRevision", revision).append("members", members);
    }

    private static List<Document> sample(List<NativeMember> input) {
        var nodes = new HashSet<String>();
        var uuids = new HashSet<String>();
        var addresses = new HashSet<String>();
        if (input.isEmpty()) throw fenced();
        return input.stream().sorted(Comparator.comparing(NativeMember::nodeId)).map(member -> {
            if (!nodes.add(member.nodeId()) || !uuids.add(member.uuid()) || !addresses.add(member.address())) throw fenced();
            return new Document("node", member.nodeId()).append("boot", member.bootId())
                    .append("uuid", member.uuid()).append("address", member.address());
        }).toList();
    }

    private static String hash(Document content) { return CanonicalHash.ofText(content.toJson()); }

    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cluster-membership", "field", VIEW), null);
    }
}
