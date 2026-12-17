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
