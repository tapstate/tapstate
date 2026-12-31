package io.tapstate.app;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.srs.CaptureError;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.WorkloadClaimType;

import java.io.Serializable;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

/** Reads terminal replica health from the current capture owner when a consumer cannot read. */
final class ScopedSrsReplicaHealth {
    static final String CONTEXT = "tapstate.srs-replica-health";
    private final HazelcastInstance member;
    private final CacheBusinessScope scope;
    private final WorkloadClaimStore claims;
    private final BiConsumer<SrsReplicaId, String> localHealth;

    ScopedSrsReplicaHealth(HazelcastInstance member, CacheBusinessScope scope, WorkloadClaimStore claims,
            BiConsumer<SrsReplicaId, String> localHealth) {
        this.member = member;
        this.scope = scope;
        this.claims = claims;
        this.localHealth = localHealth;
    }

    // A member shares readers across processors. Only the synchronous Nest read phase may share routing.
    private final ThreadLocal<NestBatch> nestBatch = new ThreadLocal<>();

    <T> T readNestBatch(Supplier<T> reads) {
        var previous = nestBatch.get();
        var batch = new NestBatch();
        nestBatch.set(batch);
        try {
            T result = reads.get();
            batch.finish();
            return result;
        } finally {
            if (previous == null) nestBatch.remove();
            else nestBatch.set(previous);
        }
    }

    void requireNestHealthy(SrsReplicaId id, String chain) {
        var batch = nestBatch.get();
        if (batch == null) requireHealthy(id, chain);
        else batch.check(id, chain);
    }

    private final class NestBatch {
        // Each health interval covers at most 256 selected keys per table.
        private static final int MAX_TABLES = 3;
        private final Set<SrsReplicaId> tables = new LinkedHashSet<>();
        private SrsReplicaId first;
        private String chain;
        private Owner local;

        void check(SrsReplicaId id, String currentChain) {
            boolean same = first != null && first.scope().equals(id.scope())
                    && first.sourceId().equals(id.sourceId()) && first.captureBinding().equals(id.captureBinding())
                    && chain.equals(currentChain);
            // A repeated table includes polling, retries and later pages. Always refresh on those boundaries.
            if (same && tables.size() < MAX_TABLES && tables.add(id)) {
                checkOwner(id, currentChain, local);
                return;
            }
            if (!same) finish();
            var current = owner(id).orElse(null);
            if (same && !local.equals(current)) {
                recheck();
                current = owner(id).orElse(null);
            }
            tables.clear();
            first = null;
            if (current != null && current.matches(member.getCluster().getLocalMember())) {
                local = current;
                first = id;
                chain = currentChain;
                tables.add(id);
            }
            checkOwner(id, currentChain, current);
        }

        void finish() {
            if (!tables.isEmpty() && owner(first).filter(local::equals).isEmpty()) recheck();
        }

        private void recheck() {
            // Re-route every affected table if the lease, boot or claim generation changed mid-read.
            tables.forEach(table -> requireHealthy(table, chain));
        }
    }

    void requireHealthy(SrsReplicaId id, String chain) {
        checkOwner(id, chain, owner(id).orElse(null));
    }

    private void checkOwner(SrsReplicaId id, String chain, Owner owner) {
        if (owner == null) return;
        if (owner.matches(member.getCluster().getLocalMember())) {
            try {
                localHealth.accept(id, chain);
            } catch (TapstateException failure) {
                if (owner(id).filter(owner::equals).isPresent()) throw failure;
            }
            return;
        }
        var target = member.getCluster().getMembers().stream().filter(owner::matches).findFirst().orElse(null);
        if (target == null) return;
        Report failure = ask(target, new Query(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(),
                id.sourceId(), id.captureBinding(), id.database(), id.schema(), id.table(), chain, owner));
        if (failure != null && owner(id).filter(owner::equals).isPresent()) throw failure.toException();
    }

    private Report ask(Member target, Query query) {
        try {
            var result = member.getExecutorService(CONTEXT).submitToMember(query, target);
            try {
                return result.get(2, TimeUnit.SECONDS);
            } catch (TimeoutException transientFailure) {
                result.cancel(false);
                return null;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw unavailable(query.chain, interrupted);
        } catch (ExecutionException | HazelcastException unavailable) {
            // A missing reply carries no evidence that the replica has failed.
            return null;
        }
    }

    private Optional<Owner> owner(SrsReplicaId id) {
        if (!scope.equals(id.scope())) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        return claims.read(new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CAPTURE, id.captureBinding()))
                .filter(WorkloadClaimReading::leased)
                .map(read -> new Owner(read.claim().owner().nodeId(), read.claim().owner().bootId(),
                        read.claim().claimGeneration()));
    }

    private Report localReport(SrsReplicaId id, String chain, Owner expected) {
        if (!expected.matches(member.getCluster().getLocalMember()) || owner(id).filter(expected::equals).isEmpty()) return null;
        try {
            localHealth.accept(id, chain);
            return null;
        } catch (TapstateException failure) {
            var safe = PipelineFailures.of(id.sourceId(), failure, Map.of());
            return new Report(safe.code(), failure.code().severity(), failure.code().placeholders(), safe.params());
        }
    }

    private static TapstateException unavailable(String chain, Throwable cause) {
        return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), cause);
    }

    private record Owner(String node, String boot, long generation) implements Serializable {
        boolean matches(Member member) {
            return !member.isLiteMember()
                    && node.equals(member.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE))
                    && boot.equals(member.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE));
        }
    }

    private record Report(String code, Severity severity, Set<String> placeholders, Map<String, String> params)
            implements Serializable, TapstateErrorCode {
        TapstateException toException() {
            // The wire carries the diagnostic's canonical identity and public arguments.
            var typed = Stream.<TapstateErrorCode[]>of(IoError.values(), CaptureError.values(), ConnectorError.values())
                    .flatMap(Arrays::stream).filter(known -> code.equals(known.code())).findFirst().orElse(this);
            return new TapstateException(typed, Map.copyOf(params), null);
        }
    }

    private static final class Query implements Callable<Report>, HazelcastInstanceAware, Serializable {
        private static final long serialVersionUID = 1L;
        private final String cluster, incarnation, source, capture, database, schema, table, chain;
        private final long bindingVersion;
        private final Owner owner;
        private transient HazelcastInstance member;

        Query(String cluster, long bindingVersion, String incarnation, String source, String capture,
                String database, String schema, String table, String chain, Owner owner) {
            this.cluster = cluster;
            this.bindingVersion = bindingVersion;
            this.incarnation = incarnation;
            this.source = source;
            this.capture = capture;
            this.database = database;
            this.schema = schema;
            this.table = table;
            this.chain = chain;
            this.owner = owner;
        }

        @Override public void setHazelcastInstance(HazelcastInstance member) { this.member = member; }

        @Override public Report call() {
            if (!(member.getUserContext().get(CONTEXT) instanceof ScopedSrsReplicaHealth health)) return null;
            var id = new SrsReplicaId(new CacheBusinessScope(cluster, bindingVersion, incarnation),
                    source, capture, database, schema, table);
            return health.localReport(id, chain, owner);
        }
    }
}
