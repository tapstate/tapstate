package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

class ScopedSrsReplicaHealthTest {
    @Test
    void anotherMemberSeesATerminalWriteOnlyFromTheCurrentCaptureOwner() {
        var scope = new CacheBusinessScope("cluster", 1, "cache");
        var id = new SrsReplicaId(scope, "orders", "capture", "db", "", "items");
        var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture");
        var lease = new AtomicReference<>(claim(key, "owner", 1));
        var claims = mock(WorkloadClaimStore.class);
        when(claims.read(key)).thenAnswer(ignored -> Optional.of(new WorkloadClaimReading(lease.get(), Duration.ofSeconds(10))));
        String cluster = "replica-health-" + UUID.randomUUID();
        var owner = Hazelcast.newHazelcastInstance(config(cluster, "owner", null));
        try {
            var reader = Hazelcast.newHazelcastInstance(config(cluster, "reader",
                    "127.0.0.1:" + owner.getCluster().getLocalMember().getAddress().getPort()));
            try {
                await().atMost(Duration.ofSeconds(15)).until(() -> reader.getCluster().getMembers().size() == 2);
                var failed = new AtomicReference<TapstateException>();
                var moved = new AtomicBoolean();
                var ownerHealth = new ScopedSrsReplicaHealth(owner, scope, claims, (replica, chain) -> {
                    assertThat(replica).isEqualTo(id);
                    assertThat(chain).isEqualTo("shared-chain");
                    if (failed.get() == null) return;
                    if (moved.get()) lease.set(claim(key, "reader", 2));
                    throw failed.get();
                });
                owner.getUserContext().put(ScopedSrsReplicaHealth.CONTEXT, ownerHealth);
                var readerHealth = new ScopedSrsReplicaHealth(reader, scope, claims, (replica, chain) -> {});
                assertThatCode(() -> readerHealth.requireHealthy(id, "shared-chain")).doesNotThrowAnyException();

                failed.set(new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", "shared-chain"), null));
                assertThatThrownBy(() -> readerHealth.requireHealthy(id, "shared-chain"))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE);
                            assertThat(failure.args()).containsEntry("chain", "shared-chain");
                        });

                var writeParams = Map.<String, Object>of("connector", "mongodb", "detail", "replica write failed");
                failed.set(new TapstateException(ConnectorError.WRITE_FAILED, writeParams, null));
                assertThatThrownBy(() -> readerHealth.requireHealthy(id, "shared-chain"))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                            assertThat(failure.args()).containsOnlyKeys("connector", "detail")
                                    .containsValue("[diagnostic unavailable]");
                        });

                moved.set(true);
                assertThatCode(() -> readerHealth.requireHealthy(id, "shared-chain")).doesNotThrowAnyException();
                assertThat(lease.get().owner().nodeId()).isEqualTo("reader");

                // The local reader loses ownership after it checked two tables. Only the new
                // remote owner's failure on the second table can prevent this batch from returning.
                var orders = new SrsReplicaId(scope, "orders", "capture", "db", "", "orders");
                var inspected = new java.util.concurrent.CopyOnWriteArrayList<SrsReplicaId>();
                owner.getUserContext().put(ScopedSrsReplicaHealth.CONTEXT,
                        new ScopedSrsReplicaHealth(owner, scope, claims, (table, chain) -> {
                            inspected.add(table);
                            if (table.equals(id)) throw failed.get();
                        }));
                assertThatThrownBy(() -> readerHealth.readNestBatch(() -> {
                    readerHealth.requireNestHealthy(orders, "shared-chain");
                    readerHealth.requireNestHealthy(id, "shared-chain");
                    lease.set(claim(key, "owner", 3));
                    return true;
                })).isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED));
                assertThat(inspected).containsExactly(orders, id);
            } finally {
                reader.shutdown();
            }
        } finally {
            owner.shutdown();
        }
    }

    @Test
    void aLocalHealthCheckDiscardsTheFailureOfARetiredCaptureOwner() {
        var scope = new CacheBusinessScope("cluster", 1, "cache");
        var id = new SrsReplicaId(scope, "orders", "capture", "db", "", "items");
        var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture");
        var lease = new AtomicReference<>(claim(key, "owner", 1));
        var claims = mock(WorkloadClaimStore.class);
        when(claims.read(key)).thenAnswer(ignored -> Optional.of(new WorkloadClaimReading(lease.get(), Duration.ofSeconds(10))));
        var member = mock(HazelcastInstance.class);
        var cluster = mock(com.hazelcast.cluster.Cluster.class);
        var receiver = mock(com.hazelcast.cluster.Member.class);
        when(member.getCluster()).thenReturn(cluster);
        when(cluster.getLocalMember()).thenReturn(receiver);
        when(receiver.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE)).thenReturn("owner");
        when(receiver.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE)).thenReturn("owner-boot");
        var health = new ScopedSrsReplicaHealth(member, scope, claims, (replica, chain) -> {
            lease.set(claim(key, "next", 2));
            throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), null);
        });

        assertThatCode(() -> health.requireHealthy(id, "shared-chain")).doesNotThrowAnyException();
        assertThat(lease.get().owner().nodeId()).isEqualTo("next");
    }

    @Test
    void nestChecksEveryTableButSharesLocalOwnerReadsOnlyUntilTheSameTableReturns() {
        var f = new LocalCapture();
        for (int i = 0; i < 2; i++) {
            f.health.readNestBatch(() -> {
                f.check("customers");
                f.check("orders");
                f.check("items");
                f.check("customers");
                return true;
            });
            verify(f.claims, times(3 * (i + 1))).read(f.key);
        }
        assertThat(f.checked).containsExactly("customers", "orders", "items", "customers",
                "customers", "orders", "items", "customers");
        f.check("orders");
        verify(f.claims, times(7)).read(f.key);
    }

    @Test
    void nestChecksTheLastTableAgainAfterAClaimChangeDuringTheRead() {
        var f = new LocalCapture();
        assertThatThrownBy(() -> f.health.readNestBatch(() -> {
            f.check("orders");
            f.generation++;
            f.broken = "orders";
            return true;
        })).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
        assertThat(f.checked).containsExactly("orders", "orders");
    }

    @Test
    void nestRechecksReusedTablesBeforeReturningWhenTheSameNodeReacquiresTheClaim() {
        var f = new LocalCapture();
        var lookups = new ScopedNestReplicaLookups(Map.of());
        assertThatThrownBy(() -> lookups.readBatch(f.member, () -> {
            f.check("orders");
            f.check("items");
            f.generation++;
            f.broken = "items";
            return true;
        })).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
        assertThat(f.checked).containsExactly("orders", "items", "orders", "items");
        clearInvocations(f.claims);
        f.check("orders");
        verify(f.claims).read(f.key);
    }

    @Test
    void nestDoesNotShareAcrossBindingsOrChainsAndStillReportsALocalFailureOnTheSecondTable() {
        var f = new LocalCapture();
        var other = new SrsReplicaId(f.scope, "source", "other", "db", "", "stores");
        var differentChain = new SrsReplicaId(f.scope, "source", "capture", "db", "", "payments");
        var otherKey = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "other");
        f.broken = "items";
        assertThatThrownBy(() -> f.health.readNestBatch(() -> {
            f.check("orders");
            f.health.requireNestHealthy(other, "chain");
            f.health.requireNestHealthy(differentChain, "next");
            f.check("orders");
            f.check("items");
            return true;
        })).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.args()).containsEntry("chain", "chain"));
        verify(f.claims).read(otherKey);
        verify(f.claims, times(6)).read(f.key);
        assertThat(f.checked).containsExactly("orders", "payments", "orders", "items");
    }

    @Test
    void nestRefreshesOnPollingAndDoesNotCarryAnExpiredLeaseIntoTheNextTable() {
        var f = new LocalCapture();
        f.health.readNestBatch(() -> {
            f.check("orders");
            f.check("items");
            f.remaining = Duration.ZERO;
            f.check("items");
            f.check("payments");
            f.remaining = Duration.ofSeconds(10);
            f.check("stores");
            return true;
        });
        assertThat(f.checked).containsExactly("orders", "items", "stores");
    }

    @Test
    void nestDoesNotShareOwnerRoutingWithAnotherReaderOrNonNestWork() {
        var f = new LocalCapture();
        var other = new java.util.concurrent.FutureTask<>(() -> {
            f.check("remote");
            return true;
        });
        f.health.readNestBatch(() -> {
            f.check("orders");
            f.health.requireHealthy(new SrsReplicaId(f.scope, "source", "capture", "db", "", "join"), "chain");
            Thread.ofVirtual().start(other);
            try {
                other.get(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
            f.check("items");
            return true;
        });
        assertThat(f.checked).containsExactly("orders", "join", "remote", "items");
        verify(f.claims, times(4)).read(f.key);
    }

    private static final class LocalCapture {
        final CacheBusinessScope scope = new CacheBusinessScope("cluster", 1, "cache");
        final WorkloadClaimKey key = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture");
        final WorkloadClaimStore claims = mock(WorkloadClaimStore.class);
        final List<String> checked = new ArrayList<>();
        final HazelcastInstance member = mock(HazelcastInstance.class);
        final ScopedSrsReplicaHealth health;
        Duration remaining = Duration.ofSeconds(10);
        long generation = 1;
        String broken;

        LocalCapture() {
            var cluster = mock(com.hazelcast.cluster.Cluster.class);
            var local = mock(com.hazelcast.cluster.Member.class);
            when(member.getCluster()).thenReturn(cluster);
            when(cluster.getLocalMember()).thenReturn(local);
            when(local.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE)).thenReturn("owner");
            when(local.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE)).thenReturn("owner-boot");
            when(claims.read(key)).thenAnswer(ignored ->
                    Optional.of(new WorkloadClaimReading(claim(key, "owner", generation), remaining)));
            health = new ScopedSrsReplicaHealth(member, scope, claims, (id, chain) -> {
                checked.add(id.table());
                if (id.table().equals(broken))
                    throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), null);
            });
            var context = new java.util.concurrent.ConcurrentHashMap<String, Object>();
            context.put(ScopedSrsReplicaHealth.CONTEXT, health);
            when(member.getUserContext()).thenReturn(context);
        }

        void check(String table) {
            health.requireNestHealthy(new SrsReplicaId(scope, "source", "capture", "db", "", table), "chain");
        }
    }

    private static WorkloadClaim claim(WorkloadClaimKey key, String node, long generation) {
        return new WorkloadClaim(key, new WorkloadOwner(node, node + "-boot"), generation, 0, 1,
                Instant.parse("2026-12-17T00:00:00Z"));
    }

    private static Config config(String cluster, String node, String seed) {
        var config = new Config().setClusterName(cluster)
                .setProperty("hazelcast.partition.count", "17")
                .setProperty("hazelcast.logging.type", "none")
                .setProperty("hazelcast.phone.home.enabled", "false")
                .setProperty("hazelcast.shutdownhook.enabled", "false")
                .setProperty("hazelcast.operation.thread.count", "2")
                .setProperty("hazelcast.operation.generic.thread.count", "2")
                .setProperty("hazelcast.io.input.thread.count", "1")
                .setProperty("hazelcast.io.output.thread.count", "1");
        config.getMemberAttributeConfig().setAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE, node)
                .setAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE, node + "-boot");
        var network = config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var join = network.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true);
        if (seed != null) join.getTcpIpConfig().addMember(seed);
        return config;
    }
}
