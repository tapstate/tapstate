package io.tapstate.e2e;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Two server processes of one cluster, brought up together over one coordination store.
 *
 * <p>Three product rules decide the whole of this wiring, and each of them rules out the obvious
 * arrangement. A member with discovery on is refused when it binds the loopback, because two members
 * reaching each other over 127.0.0.1 would be a cluster no third machine could ever join. The address
 * it advertises is held to the same rule. And the first administrator may only be created from the
 * loopback. So each member listens everywhere, is dialled on the loopback, and advertises the address
 * another machine could reach it at - the one arrangement that satisfies all three at once.
 *
 * <p>Each bring-up gets a cluster id of its own. In cluster mode that id is also the name of the member
 * protocol's cluster, the protocol is unauthenticated, and these members bind a real interface - so a
 * shared id would let two runs on one network join each other, and anything asserted about the
 * membership would have somebody else's process in it.
 *
 * <p>Both member addresses are reserved before either process is launched, because neither can be told
 * the other's afterwards: the seed list is a command line argument.
 *
 * <p>What this deliberately does not do is wait for them to find each other. Whether they join is the
 * subject of a case rather than a precondition of one, so {@link #awaitBothMembers()} is asked for
 * explicitly by the cases that need the cluster standing before they begin.
 */
final class TwoMemberCluster implements AutoCloseable {

    /** The stable node ids the two carry, which is what every cluster read face answers with. */
    static final String NODE_A = "node-a";
    static final String NODE_B = "node-b";

    private static final String ADMIN = "e2e";
    private static final String PASSWORD = "e2e-password";

    /** Membership is committed through the coordination store, so it converges rather than being instant. */
    private static final Duration JOIN_BUDGET = Duration.ofSeconds(90);

    private final RealProcessServer first;
    private RealProcessServer second;
    private final ControlPlane a;
    private ControlPlane b;
    private final String storeUri;
    private final String clusterId;
    private final String bindAddress;
    private final String seeds;
    private final Duration nodeSessionTtl;
    private final Map<String, Path> stagingByNode;
    private final PreparedNativeStore prepared;

    private TwoMemberCluster(RealProcessServer first, RealProcessServer second, String storeUri,
            String clusterId, String bindAddress, String seeds, Duration nodeSessionTtl,
            Map<String, Path> stagingByNode, PreparedNativeStore preparedStore) {
        this.prepared = preparedStore;
        this.first = first;
        this.second = second;
        this.a = new ControlPlane(first.baseUrl());
        this.b = new ControlPlane(second.baseUrl());
        this.storeUri = storeUri;
        this.clusterId = clusterId;
        this.bindAddress = bindAddress;
        this.seeds = seeds;
        this.nodeSessionTtl = nodeSessionTtl;
        this.stagingByNode = Map.copyOf(stagingByNode);
    }

    /** The caller retains the same native installation across every member replacement. */
    static TwoMemberCluster startPrepared(PreparedNativeStore storage) {
        return startPrepared(storage, null);
    }

    static TwoMemberCluster startPrepared(PreparedNativeStore storage, Duration nodeSessionTtl) {
        return start(storage.configurationUri(), storage.clusterId(), nodeSessionTtl, true, true, Map.of(), storage);
    }

    static TwoMemberCluster startPreparedWithLoginBarrier(PreparedNativeStore storage, Runnable beforeLogin) {
        return start(storage.configurationUri(), storage.clusterId(), null, true, true, Map.of(), storage,
                List.of(), List.of(), List.of(), null, null, beforeLogin);
    }

    static TwoMemberCluster startPreparedWithSeeds(PreparedNativeStore storage, Path seeds) {
        var arguments = List.of("--tapstate.connectors.seed-dir=" + seeds);
        return start(storage.configurationUri(), storage.clusterId(), null, true, true, Map.of(), storage,
                arguments, arguments);
    }

    static TwoMemberCluster startObserved(PreparedNativeStore storage, Duration ttl) {
        return start(storage.configurationUri(), storage.clusterId(), ttl, true, true, Map.of(), storage,
                List.of(), List.of(), ProcessKeyAttempts.LIVE);
    }

    static TwoMemberCluster startReleased(PreparedNativeStore storage, Duration nodeSessionTtl, Path release) {
        return start(storage.configurationUri(), storage.clusterId(), nodeSessionTtl, true, true, Map.of(), storage,
                List.of(), List.of(), List.of(), release);
    }

    /** Retains the sequential launch contract for lifecycle ordering witnesses. */
    static TwoMemberCluster startPreparedSequentially(PreparedNativeStore storage) {
        return startPreparedSequentially(storage, List.of(), List.of());
    }

    static TwoMemberCluster startPreparedSequentially(PreparedNativeStore storage,
            List<String> firstMemberArguments, List<String> secondMemberArguments) {
        return start(storage.configurationUri(), storage.clusterId(), null, false, true, Map.of(), storage,
                firstMemberArguments, secondMemberArguments);
    }

    /**
     * Launches both members over {@code storeUri} and signs in on each.
     *
     * @param name a word naming the case, carried into the cluster id so a stray process is traceable
     */
    static TwoMemberCluster start(String storeUri, String name) {
        return start(storeUri, name, null);
    }

    /**
     * The same, with the node-session lease sized by the case instead of left at the product's default.
     *
     * <p>Only a case whose subject is the lease itself should pass anything here. The stable id a member
     * holds outlives the process by exactly one lease, so a case about what happens inside that window
     * has to choose how wide it is: the default is a compromise struck for deployments, and a case that
     * took it would be racing a number nobody picked for it. Everything else passes null and is held to
     * what a real member is held to.
     *
     * @param nodeSessionTtl the lease each member's node session is taken under, or null for the default
     */
    static TwoMemberCluster start(String storeUri, String name, Duration nodeSessionTtl) {
        return start(storeUri, name + "-" + UUID.randomUUID(), nodeSessionTtl, false, false, Map.of());
    }

    static TwoMemberCluster startPreparedWithClaimBreakpoints(PreparedNativeStore storage) {
        return startPreparedWithClaimBreakpoints(storage, List.of(), List.of());
    }

    static TwoMemberCluster startPreparedWithClaimBreakpoints(PreparedNativeStore storage,
            List<String> firstMemberArguments, List<String> secondMemberArguments) {
        return start(storage.configurationUri(), storage.clusterId(), null, false, true, Map.of(), storage,
                firstMemberArguments, secondMemberArguments,
                List.of("-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0"));
    }

    /** Starts both JVMs before waiting, so first-boot coordination executes concurrently. */
    static TwoMemberCluster startConcurrently(String storeUri, String name, Duration nodeSessionTtl) {
        return start(storeUri, name + "-" + UUID.randomUUID(), nodeSessionTtl, true, false, Map.of());
    }

    /** Restarts the entire stopped cluster with its original durable identity and existing administrator. */
    TwoMemberCluster restarted() {
        return restarted(null);
    }

    /** Runs a witness after the first replacement is responsive and before the second starts. */
    TwoMemberCluster restarted(Runnable beforeSecondMember) {
        if (first.isAlive() || second.isAlive()) {
            throw new IllegalStateException("both original processes must stop before a cluster restart");
        }
        return start(storeUri, clusterId, nodeSessionTtl, true, true, stagingByNode, prepared,
                List.of(), List.of(), List.of(), null, beforeSecondMember, null);
    }

    /**
     * The same, with the member carrying {@code nodeId} staging the connectors it resolves into
     * {@code stagingDirectory}.
     *
     * <p>For a case whose subject is one member that cannot stage what a pipeline needs while the other can. Every
     * other launch stages into a directory of its own, and this is the one place a case says where instead.
     */
    static TwoMemberCluster startStaging(String storeUri, String name, String nodeId, Path stagingDirectory) {
        return start(storeUri, name + "-" + UUID.randomUUID(), null, false, false,
                Map.of(requireKnown(nodeId), stagingDirectory));
    }

    /** Keeps the staged-failure scenario sequential while reusing one explicit native installation. */
    static TwoMemberCluster startStaging(PreparedNativeStore storage, String nodeId, Path stagingDirectory) {
        return start(storage.configurationUri(), storage.clusterId(), null, false, true,
                Map.of(requireKnown(nodeId), stagingDirectory), storage);
    }

    private static TwoMemberCluster start(String storeUri, String clusterId, Duration nodeSessionTtl,
            boolean concurrent, boolean existingAdministrator, Map<String, Path> stagingByNode) {
        return start(storeUri, clusterId, nodeSessionTtl, concurrent, existingAdministrator, stagingByNode, null);
    }

    private static TwoMemberCluster start(String storeUri, String clusterId, Duration nodeSessionTtl,
            boolean concurrent, boolean existingAdministrator, Map<String, Path> stagingByNode, PreparedNativeStore preparedStore) {
        return start(storeUri, clusterId, nodeSessionTtl, concurrent, existingAdministrator, stagingByNode, preparedStore,
                List.of(), List.of());
    }

    private static TwoMemberCluster start(String storeUri, String clusterId, Duration nodeSessionTtl,
            boolean concurrent, boolean existingAdministrator, Map<String, Path> stagingByNode,
            PreparedNativeStore preparedStore, List<String> firstMemberArguments, List<String> secondMemberArguments) {
        return start(storeUri, clusterId, nodeSessionTtl, concurrent, existingAdministrator, stagingByNode,
                preparedStore, firstMemberArguments, secondMemberArguments, List.of());
    }

    private static TwoMemberCluster start(String storeUri, String clusterId, Duration nodeSessionTtl,
            boolean concurrent, boolean existingAdministrator, Map<String, Path> stagingByNode,
            PreparedNativeStore preparedStore, List<String> firstMemberArguments, List<String> secondMemberArguments,
            List<String> jvmOptions) {
        return start(storeUri, clusterId, nodeSessionTtl, concurrent, existingAdministrator, stagingByNode,
                preparedStore, firstMemberArguments, secondMemberArguments, jvmOptions, null);
    }

    private static TwoMemberCluster start(String storeUri, String clusterId, Duration nodeSessionTtl,
            boolean concurrent, boolean existingAdministrator, Map<String, Path> stagingByNode,
            PreparedNativeStore preparedStore, List<String> firstMemberArguments, List<String> secondMemberArguments,
            List<String> jvmOptions, Path release) {
        return start(storeUri, clusterId, nodeSessionTtl, concurrent, existingAdministrator, stagingByNode,
                preparedStore, firstMemberArguments, secondMemberArguments, jvmOptions, release, null, null);
    }

    private static TwoMemberCluster start(String storeUri, String clusterId, Duration nodeSessionTtl,
            boolean concurrent, boolean existingAdministrator, Map<String, Path> stagingByNode,
            PreparedNativeStore preparedStore, List<String> firstMemberArguments, List<String> secondMemberArguments,
            List<String> jvmOptions, Path release, Runnable beforeSecondMember, Runnable beforeLogin) {
        String bindAddress = RoutableAddress.ofThisMachine();
        Map<String, Integer> memberPorts = new LinkedHashMap<>();
        Map<String, RealProcessServer.PreparedLaunch> preparedLaunches = new LinkedHashMap<>();
        String seeds;
        RealProcessServer first = null;
        RealProcessServer second = null;
        Throwable startingFailure = null;
        try {
            int memberPortA = RealProcessServer.reservePort();
            memberPorts.put(NODE_A, memberPortA);
            int memberPortB = RealProcessServer.reservePort();
            memberPorts.put(NODE_B, memberPortB);
            seeds = bindAddress + ":" + memberPortA + "," + bindAddress + ":" + memberPortB;
            java.util.function.IntFunction<List<String>> firstArguments = httpPort -> {
                var settings = new ArrayList<>(arguments(
                        clusterId, NODE_A, memberPortA, seeds, httpPort, bindAddress, nodeSessionTtl));
                settings.addAll(firstMemberArguments);
                return settings;
            };
            java.util.function.IntFunction<List<String>> secondArguments = httpPort -> {
                var settings = new ArrayList<>(arguments(
                        clusterId, NODE_B, memberPortB, seeds, httpPort, bindAddress, nodeSessionTtl));
                settings.addAll(secondMemberArguments);
                return settings;
            };
            preparedLaunches.put(NODE_A, prepareLaunch(storeUri, staging(NODE_A, stagingByNode),
                    firstArguments, preparedStore, jvmOptions, release));
            first = preparedLaunches.get(NODE_A).launch();
            if (!concurrent) first.awaitHealthy();
            if (beforeSecondMember != null) {
                first.awaitReady();
                beforeSecondMember.run();
            }
            preparedLaunches.put(NODE_B, prepareLaunch(storeUri, staging(NODE_B, stagingByNode),
                    secondArguments, preparedStore, jvmOptions, release));
            second = preparedLaunches.get(NODE_B).launch();
            if (!concurrent) second.awaitHealthy();
        } catch (RuntimeException | Error failure) {
            startingFailure = failure;
            try { closeOwned(first, second, preparedLaunches, clusterId); }
            catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        } finally {
            List<Throwable> portFailures = new ArrayList<>();
            for (int memberPort : memberPorts.values()) {
                try { RealProcessServer.releasePort(memberPort); }
                catch (RuntimeException | Error cleanup) { portFailures.add(cleanup); }
            }
            if (!portFailures.isEmpty()) {
                Throwable primary = startingFailure == null ? portFailures.getFirst() : startingFailure;
                portFailures.stream().filter(cleanup -> cleanup != primary).forEach(primary::addSuppressed);
                if (startingFailure == null) {
                    try { closeOwned(first, second, preparedLaunches, clusterId); }
                    catch (RuntimeException | Error cleanup) {
                        if (cleanup != primary) primary.addSuppressed(cleanup);
                    }
                    if (primary instanceof RuntimeException failure) throw failure;
                    throw (Error) primary;
                }
            }
        }
        TwoMemberCluster cluster = new TwoMemberCluster(
                first, second, storeUri, clusterId, bindAddress, seeds, nodeSessionTtl, stagingByNode, preparedStore);
        try {
            if (concurrent) {
                first.awaitReady();
                second.awaitReady();
            }
            if (preparedStore != null) {
                if (beforeLogin != null) beforeLogin.run();
                preparedStore.loginAndAwaitBusiness(cluster.a);
                preparedStore.loginAndAwaitBusiness(cluster.b);
            } else {
                if (existingAdministrator) cluster.a.login(ADMIN, PASSWORD);
                else cluster.a.bootstrapAndLogin(ADMIN, PASSWORD);
                // The second member reads the same existing administrator.
                cluster.b.login(ADMIN, PASSWORD);
            }
        } catch (RuntimeException | Error failure) {
            try { cluster.close(); }
            catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return cluster;
    }

    private static RealProcessServer.PreparedLaunch prepareLaunch(String uri, Path staging,
            java.util.function.IntFunction<List<String>> arguments, PreparedNativeStore prepared,
            List<String> jvmOptions, Path release) {
        if (release != null) return RealProcessServer.preparePrepared(uri, "0.0.0.0", staging, arguments, jvmOptions, release);
        if (prepared != null) return RealProcessServer.preparePrepared(uri, "0.0.0.0", staging, arguments, jvmOptions);
        return RealProcessServer.prepare(uri, "0.0.0.0", staging, arguments);
    }

    private static RealProcessServer launchMember(String uri, Path staging,
            java.util.function.IntFunction<List<String>> arguments, boolean concurrent, PreparedNativeStore prepared) {
        if (prepared != null) return concurrent
                ? RealProcessServer.launchingPrepared(uri, "0.0.0.0", staging, arguments)
                : RealProcessServer.startPrepared(uri, "0.0.0.0", staging, arguments);
        return concurrent ? RealProcessServer.launching(uri, "0.0.0.0", staging, arguments)
                : RealProcessServer.start(uri, "0.0.0.0", staging, arguments);
    }

    /** The control plane of the member carrying {@link #NODE_A}. Every read face answers the same. */
    ControlPlane first() {
        return a;
    }

    /** The control plane of the member carrying {@link #NODE_B}. */
    ControlPlane second() {
        return b;
    }

    /** Replaces the second process with default member settings while the first remains running. */
    ControlPlane restartSecond() {
        second.close();
        Await.until(NODE_B + " to leave the cluster", JOIN_BUDGET,
                () -> a.clusterMemberNodeIdsIfAnswered().filter(nodes -> !nodes.contains(NODE_B)).isPresent(),
                () -> "members = " + a.clusterMemberNodeIdsIfAnswered());
        second = launching(NODE_B);
        second.awaitReady();
        b = signedInAt(second);
        Await.until(NODE_B + " to rejoin the cluster", JOIN_BUDGET,
                () -> a.clusterMemberNodeIdsIfAnswered().filter(nodes -> nodes.contains(NODE_B)).isPresent(),
                () -> "members = " + a.clusterMemberNodeIdsIfAnswered());
        return b;
    }

    /** The control plane of whichever member is not the one named. */
    ControlPlane memberOtherThan(String nodeId) {
        return NODE_A.equals(requireKnown(nodeId)) ? b : a;
    }

    /**
     * The process carrying one member, for a case whose subject is that process going away.
     *
     * <p>Handed out rather than hidden because a member failing is not something a cluster can be asked
     * to do to itself: the case has to reach the process. Which member to reach for is read off the
     * cluster first - the one holding the work - so the case never assumes where that landed.
     */
    RealProcessServer processCarrying(String nodeId) {
        return NODE_A.equals(requireKnown(nodeId)) ? first : second;
    }

    /** The staging directory a witness named for the member, or null for one the member's launch makes and clears. */
    private static Path staging(String nodeId, Map<String, Path> stagingByNode) {
        return stagingByNode.get(nodeId);
    }

    private static String requireKnown(String nodeId) {
        if (!NODE_A.equals(nodeId) && !NODE_B.equals(nodeId)) {
            throw new AssertionError("this cluster carries " + NODE_A + " and " + NODE_B
                    + ", and was asked about '" + nodeId + "'");
        }
        return nodeId;
    }

    /**
     * Launches a further process into this cluster under {@code nodeId}, and hands it back before it
     * serves.
     *
     * <p>Unstarted on purpose. A case whose subject is a boot being turned away cannot wait for health,
     * because health is the thing that is not going to arrive; what to wait for instead - the member
     * appearing in the membership, or the process exiting and saying why - is the case's own business.
     *
     * <p>It is given this cluster's id and seed list, so a member that is allowed to join joins this
     * cluster rather than standing up one of its own. Its own member port is reserved here; the seed
     * list is not extended with it, and does not need to be - a member dials the seeds, and the members
     * already standing accept what dials them.
     */
    RealProcessServer launching(String nodeId) {
        int memberPort = RealProcessServer.reservePort();
        return launchMember(storeUri, staging(nodeId, stagingByNode),
                httpPort -> arguments(clusterId, nodeId, memberPort, seeds, httpPort, bindAddress, nodeSessionTtl),
                true, prepared);
    }

    /** Uses the same identity, discovery and quorum settings for a test-owned startup-failure process. */
    List<String> joiningArguments(String nodeId,int httpPort,int memberPort) {
        return arguments(clusterId,nodeId,memberPort,seeds,httpPort,bindAddress,nodeSessionTtl);
    }

    /**
     * A control plane on a process this case launched into the cluster, signed in like the other two.
     *
     * <p>The administrator lives in the store all of them share, so a member that joins later signs in
     * rather than bootstrapping - and a case that wants to ask the new arrival what it can see, rather
     * than only asking the members that were already standing, needs to be able to reach it.
     */
    ControlPlane signedInAt(RealProcessServer member) {
        ControlPlane control = new ControlPlane(member.baseUrl());
        if (prepared == null) control.login(ADMIN, PASSWORD);
        else prepared.loginAndAwaitBusiness(control);
        return control;
    }

    /**
     * Polls one member until it reports both, so a case fails on their not joining rather than on timing.
     *
     * @return the node ids that member answered with, in order
     */
    List<String> awaitBothMembers() {
        return awaitMembers(2);
    }

    /** The same, for a cluster a case has added a further member to. */
    List<String> awaitMembers(int atLeast) {
        AtomicReference<List<String>> seen = new AtomicReference<>(List.of());
        Await.until("the cluster to report " + atLeast + " members", JOIN_BUDGET,
                () -> {
                    seen.set(a.clusterMemberNodeIds());
                    return seen.get().size() >= atLeast;
                },
                () -> "the membership was still " + seen.get());
        return seen.get();
    }

    @Override
    public void close() {
        closeOwned(first, second, Map.of(), clusterId);
    }

    /** Captures each owned member before a failing test shuts either process down. */
    void captureFailureThreads() {
        FailureScene.writeThreads(clusterId + "/" + NODE_A, first);
        FailureScene.writeThreads(clusterId + "/" + NODE_B, second);
    }

    /** Closes owned members in their original order and retains every cleanup failure. */
    private static void closeOwned(RealProcessServer first, RealProcessServer second,
            Map<String, RealProcessServer.PreparedLaunch> preparedLaunches, String clusterId) {
        Map<String, RealProcessServer> owned = new LinkedHashMap<>();
        if (second != null) owned.put(NODE_B, second);
        if (first != null) owned.put(NODE_A, first);
        List<Throwable> failures = new ArrayList<>();
        for (RealProcessServer server : owned.values()) {
            try {
                server.requestClose();
            } catch (RuntimeException | Error failure) {
                failures.add(failure);
            }
            try {
                server.awaitClosed();
            } catch (RuntimeException | Error failure) {
                failures.add(failure);
            }
        }
        for (RealProcessServer.PreparedLaunch launch : preparedLaunches.values()) {
            try {
                launch.close();
            } catch (RuntimeException | Error failure) {
                failures.add(failure);
            }
        }
        Map<String, Path> logs = new LinkedHashMap<>();
        preparedLaunches.forEach((nodeId, launch) -> logs.put(nodeId, launch.output()));
        owned.forEach((nodeId, server) -> logs.put(nodeId, server.output()));
        try { FailureScene.writeMemberLogs(clusterId, logs); }
        catch (RuntimeException | Error failure) { failures.add(failure); }
        if (!failures.isEmpty()) {
            Throwable primary = failures.getFirst();
            failures.stream().skip(1).filter(failure -> failure != primary).forEach(primary::addSuppressed);
            if (primary instanceof RuntimeException failure) throw failure;
            throw (Error) primary;
        }
    }

    static List<String> arguments(String clusterId, String nodeId, int memberPort, String seeds,
            int httpPort, String bindAddress, Duration nodeSessionTtl) {
        List<String> arguments = new ArrayList<>(List.of(
                // Also the name of the member protocol's cluster, which is why it carries this run's own.
                "--tapstate.cluster.id=" + clusterId,
                "--tapstate.cluster.node-id=" + nodeId,
                // Exactly two is what this profile is for, and it is checked against the bootstrap
                // count rather than assumed from the name - the default count is three.
                "--tapstate.cluster.profile=process-failure-only",
                ClusterMemberJvm.COOPERATIVE_THREADS,
                "--tapstate.cluster.bootstrap-min-members=2",
                // Where it really listens, which is also the only kind of URL it is allowed
                // to advertise: a member that named the loopback here is refused at startup.
                "--tapstate.control.advertise-url=http://" + bindAddress + ":" + httpPort,
                "--tapstate.hz.bind-address=" + bindAddress,
                "--tapstate.hz.member-port=" + memberPort,
                // Keep discovery dials outside the runners' ephemeral range used for future HTTP listeners.
                "--tapstate.hz.outbound-member-ports=20000-29999",
                "--tapstate.hz.discovery.mode=tcp-ip",
                "--tapstate.hz.discovery.tcp-ip.seeds=" + seeds));
        if (nodeSessionTtl != null) {
            // Renewed three times over the life of a lease. A member that renewed once per lease would
            // lose its session to a single slow round trip, which is a different case's subject.
            arguments.add("--tapstate.cluster.node-session-ttl=" + nodeSessionTtl);
            arguments.add("--tapstate.cluster.node-session-renew-interval=" + nodeSessionTtl.dividedBy(3));
        }
        return List.copyOf(arguments);
    }

    /**
     * An address of this machine that is not the loopback.
     *
     * <p>Required rather than chosen: a member with discovery on refuses to start bound to the loopback,
     * and it refuses deliberately - two members on one machine reaching each other over 127.0.0.1 would
     * be a cluster whose members could never be reached by a third machine, which is the arrangement the
     * product exists to stop somebody shipping. So this pair binds where a real member binds.
     *
     * <p>Failing here rather than skipping. A machine with no address but the loopback cannot run this,
     * and saying so is the honest answer; skipping would report a pass for a case that never ran.
     */
}
