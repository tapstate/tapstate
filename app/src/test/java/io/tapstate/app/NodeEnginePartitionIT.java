package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.splitbrainprotection.SplitBrainProtectionException;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Real member links are severed while the execution engines and their original sessions stay alive. */
class NodeEnginePartitionIT {
    private static final String MAP = "engine-partition-control";
    private static final List<String> NODES = List.of("node-a", "node-b", "node-c");

    @Test @Timeout(180)
    void aMinorityAdmissionRefusalDoesNotBecomeAnEngineStopAndRejoinRestoresWork() throws Exception {
        String cluster = "engine-partition-" + UUID.randomUUID();
        var outbound = outboundPorts();
        var links = new ArrayList<Link>();
        var members = new ArrayList<HazelcastInstance>();
        var gates = new ArrayList<ClusterMembershipGate>();
        var observations = new ArrayList<NodeEngineObservations>();
        try {
            var memberPorts = new ArrayList<Integer>();
            for (int index = 0; index < NODES.size(); index++) {
                int port = freePort();
                memberPorts.add(port);
                links.add(new Link(port, outbound));
            }
            var seeds = links.stream().map(Link::address).toList();
            for (int index = 0; index < NODES.size(); index++) {
                String node = NODES.get(index);
                var properties = new ClusterProperties();
                properties.setProfile(ClusterProperties.Profile.PRODUCTION_HA);
                properties.setBootstrapMinMembers(3);
                var gate = new ClusterMembershipGate(properties);
                gate.install(new ClusterMembership(cluster, 1, Set.copyOf(NODES)));
                gate.observeNodeSession(() -> true);
                gates.add(gate);
                var config = config(cluster, node, memberPorts.get(index), seeds.get(index), seeds, outbound.get(node), gate);
                var member = Hazelcast.newHazelcastInstance(config);
                members.add(member);
                gate.observeDataPlane(() -> member.getSplitBrainProtectionService()
                        .getSplitBrainProtection(ClusterMembershipGate.PROTECTION_NAME).hasMinimumSize());
                var session = mock(NodeSessionLease.class);
                var original = new WorkloadClaimFence(new WorkloadClaimKey(cluster, WorkloadClaimType.NODE_SESSION, node),
                        new WorkloadOwner(node, "boot-" + node), 1, 0, 1);
                when(session.currentFence()).thenReturn(Optional.of(original));
                observations.add(new NodeEngineObservations(member, session, gate::businessEligible, Clock.systemUTC()));
            }
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                for (int index = 0; index < members.size(); index++) {
                    assertThat(members.get(index).getCluster().getMembers()).hasSize(3);
                    assertThat(gates.get(index).businessEligible()).isTrue();
                    assertThat(observations.get(index).observe()).isEmpty();
                }
                members.getFirst().getMap(MAP).put("before", "admitted");
            });
            assertThat(links.stream().mapToInt(link -> link.carried.get()).sum()).isPositive();
            record("whole", members, gates, observations);

            links.get(0).refuse("node-c");
            links.get(1).refuse("node-c");
            links.get(2).refuse("node-a");
            links.get(2).refuse("node-b");
            await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                assertThat(members.get(0).getCluster().getMembers()).hasSize(2);
                assertThat(members.get(1).getCluster().getMembers()).hasSize(2);
                assertThat(members.get(2).getCluster().getMembers()).hasSize(1);
                assertThat(gates.get(0).businessEligible()).isTrue();
                assertThat(gates.get(1).businessEligible()).isTrue();
                assertThat(gates.get(2).businessEligible()).isFalse();
            });
            assertThat(links.stream().mapToInt(link -> link.unattributed.get()).sum()).isZero();
            assertThatThrownBy(() -> members.get(2).getMap(MAP).put("minority", "refused"))
                    .isInstanceOf(SplitBrainProtectionException.class);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                members.getFirst().getMap(MAP).put("majority", "admitted");
                assertThat(members.get(1).getMap(MAP).get("majority")).isEqualTo("admitted");
            });
            assertRunningWithoutStop(members, observations);
            record("partitioned", members, gates, observations);

            links.forEach(Link::admitAll);
            await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                for (int index = 0; index < members.size(); index++) {
                    assertThat(members.get(index).getCluster().getMembers()).hasSize(3);
                    assertThat(gates.get(index).businessEligible()).isTrue();
                }
                members.get(2).getMap(MAP).put("rejoined", "admitted");
                assertThat(members.getFirst().getMap(MAP).get("rejoined")).isEqualTo("admitted");
            });
            assertThat(links.stream().mapToInt(link -> link.unattributed.get()).sum()).isZero();
            assertRunningWithoutStop(members, observations);
            record("rejoined", members, gates, observations);
        } finally {
            observations.forEach(NodeEngineObservations::orderlyShutdown);
            links.forEach(Link::admitAll);
            var stops = members.stream().map(member -> Thread.ofPlatform().start(member::shutdown)).toList();
            try {
                for (var stop : stops) assertThat(stop.join(Duration.ofSeconds(20))).isTrue();
            } finally {
                links.forEach(Link::close);
            }
        }
    }

    private static void record(String phase, List<HazelcastInstance> members, List<ClusterMembershipGate> gates,
            List<NodeEngineObservations> observations) {
        var sizes = members.stream().map(member -> member.getCluster().getMembers().size()).toList();
        var eligible = gates.stream().map(ClusterMembershipGate::businessEligible).toList();
        long stops = observations.stream().filter(observation -> observation.observe().isPresent()).count();
        System.out.println("ENGINE_PARTITION phase=" + phase + " observedAt=" + java.time.Instant.now()
                + " members=" + sizes + " eligible=" + eligible + " stopped=" + stops);
    }

    private static void assertRunningWithoutStop(List<HazelcastInstance> members, List<NodeEngineObservations> observations) {
        for (int index = 0; index < members.size(); index++) {
            assertThat(members.get(index).getLifecycleService().isRunning()).isTrue();
            assertThat(members.get(index).getJet().getJobs()).isEmpty();
            assertThat(observations.get(index).observe()).isEmpty();
        }
    }

    private static Config config(String cluster, String node, int port, String advertised, List<String> seeds,
            List<Integer> outbound, ClusterMembershipGate gate) {
        var config = new Config().setClusterName(cluster);
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(1);
        config.setProperty("hazelcast.logging.type", "none").setProperty("hazelcast.phone.home.enabled", "false")
                .setProperty("hazelcast.shutdownhook.enabled", "false").setProperty("hazelcast.operation.thread.count", "2")
                .setProperty("hazelcast.operation.generic.thread.count", "2").setProperty("hazelcast.io.input.thread.count", "1")
                .setProperty("hazelcast.io.output.thread.count", "1").setProperty("hazelcast.partition.count", "17").setProperty("hazelcast.operation.call.timeout.millis", "5000")
                .setProperty("hazelcast.heartbeat.interval.seconds", "1").setProperty("hazelcast.max.no.heartbeat.seconds", "5")
                .setProperty("hazelcast.merge.first.run.delay.seconds", "2").setProperty("hazelcast.merge.next.run.delay.seconds", "2")
                .setProperty("hazelcast.wait.seconds.before.join", "1").setProperty("hazelcast.max.wait.seconds.before.join", "3")
                .setProperty("hazelcast.connect.all.wait.seconds", "5").setProperty("hazelcast.max.join.seconds", "30");
        config.getMemberAttributeConfig().setAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE, node)
                .setAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE, "boot-" + node);
        var network = config.getNetworkConfig().setPort(port).setPortAutoIncrement(false).setPublicAddress(advertised)
                .setOutboundPorts(outbound);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var join = network.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(seeds);
        config.addMapConfig(new MapConfig(MAP).setBackupCount(0));
        HazelcastConfiguration.configureClusterProtection(config, gate);
        return config;
    }

    private static Map<String, List<Integer>> outboundPorts() throws IOException {
        var selected = new java.util.LinkedHashMap<String, List<Integer>>();
        var reserved = new ArrayList<ServerSocket>();
        try {
            for (String node : NODES) {
                var ports = new ArrayList<Integer>();
                for (int index = 0; index < 60; index++) {
                    var socket = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
                    reserved.add(socket);
                    ports.add(socket.getLocalPort());
                }
                selected.put(node, List.copyOf(ports));
            }
        } finally {
            for (var socket : reserved) socket.close();
        }
        return Map.copyOf(selected);
    }

    private static int freePort() throws IOException {
        try (var socket = new ServerSocket(0)) { return socket.getLocalPort(); }
    }

    /** Every member reports a relay address and dials from its own assigned port set. */
    private static final class Link implements AutoCloseable {
        private record Pair(Socket from, Socket to, String node) { }
        private final int targetPort;
        private final ServerSocket server;
        private final Map<String, List<Integer>> outbound;
        private final Set<String> refused = ConcurrentHashMap.newKeySet();
        private final List<Pair> pairs = new CopyOnWriteArrayList<>();
        private final AtomicInteger carried = new AtomicInteger();
        private final AtomicInteger unattributed = new AtomicInteger();
        private final Thread accepting;

        Link(int targetPort, Map<String, List<Integer>> outbound) throws IOException {
            this.targetPort = targetPort;
            this.outbound = outbound;
            server = new ServerSocket(0, 20, java.net.InetAddress.getLoopbackAddress());
            accepting = Thread.ofPlatform().daemon(true).name("engine-partition-link").start(this::accept);
        }
        String address() { return "127.0.0.1:" + server.getLocalPort(); }
        void refuse(String node) {
            refused.add(node);
            pairs.stream().filter(pair -> pair.node.equals(node)).forEach(this::closePair);
        }
        void admitAll() { refused.clear(); }
        private void accept() {
            while (!server.isClosed()) {
                try {
                    var from = server.accept();
                    String node = outbound.entrySet().stream().filter(entry -> entry.getValue().contains(from.getPort()))
                            .map(Map.Entry::getKey).findFirst().orElse(null);
                    if (node == null) { unattributed.incrementAndGet(); from.close(); continue; }
                    if (refused.contains(node)) { from.close(); continue; }
                    var to = new Socket(Proxy.NO_PROXY);
                    var pair = new Pair(from, to, node);
                    pairs.add(pair);
                    try {
                        to.connect(new InetSocketAddress("127.0.0.1", targetPort), 1000);
                        if (refused.contains(node) || server.isClosed()) { closePair(pair); continue; }
                        carried.incrementAndGet();
                        pump(pair, from, to);
                        pump(pair, to, from);
                    } catch (IOException unavailable) {
                        closePair(pair);
                    }
                } catch (IOException unavailable) {
                    // A closed listener or a member between connection attempts requires no fixture action.
                }
            }
        }
        private void pump(Pair pair, Socket from, Socket to) {
            Thread.ofVirtual().name("engine-partition-pump").start(() -> {
                try { from.getInputStream().transferTo(to.getOutputStream()); }
                catch (IOException ended) { /* A cut or a member close ends both directions. */ }
                finally { closePair(pair); }
            });
        }
        private void closePair(Pair pair) {
            close(pair.from); close(pair.to); pairs.remove(pair);
        }
        private static void close(Socket socket) {
            try { socket.close(); } catch (IOException alreadyClosed) { /* The peer can close concurrently. */ }
        }
        @Override public void close() {
            try { server.close(); } catch (IOException alreadyClosed) { /* The listener is already stopped. */ }
            pairs.forEach(this::closePair);
            try { assertThat(accepting.join(Duration.ofSeconds(5))).isTrue(); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
        }
    }
}
