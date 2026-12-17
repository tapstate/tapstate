package io.tapstate.e2e;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.sun.jdi.*;
import com.sun.jdi.event.*;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.function.Supplier;
import java.util.regex.Pattern;

@RequiresDocker
class LifecycleObservationIsolationIT {
    private static final String A = "probe_a", B = "probe_b";
    private static final String ENGINE = "io.tapstate.runtime.engine.Engine";
    private static final String PROXY = "com.hazelcast.jet.impl.JobProxy";
    private static final String STORE = "io.tapstate.adapters.mongostore.MongoCachePipelineObservationStore";
    private static final String DRIVER = "io.tapstate.app.ConvergenceDriver";
    private static final Duration START = Duration.ofSeconds(120), DELIVERY = Duration.ofSeconds(12);
    private enum Mode { NATIVE_METRICS, OBSERVATION_WRITE, LIFECYCLE_STOP }
    private record Reading(long amount, long recordsOut, Instant observedAt) {
        boolean follows(Reading prior, long value) {
            return amount == value && recordsOut >= value + 1 && recordsOut > prior.recordsOut
                    && observedAt.isAfter(prior.observedAt);
        }
    }
    private record Held(EventSet set, String stack, ThreadReference thread, ObjectReference observations,
            java.util.concurrent.atomic.AtomicBoolean draining,
            Thread pendingEvents) implements AutoCloseable {
        @Override public void close() throws InterruptedException {
            set.resume();
            draining.set(false);
            pendingEvents.join(2000);
            if (pendingEvents.isAlive()) throw new AssertionError("Owned debugger event drain did not stop");
        }
    }

    private static Held holding(VirtualMachine vm, EventSet set, String stack, ThreadReference thread, ObjectReference observations) {
        // Deleting a request does not resume events already queued for another event thread.
        var draining = new java.util.concurrent.atomic.AtomicBoolean(true);
        var pending = Thread.startVirtualThread(() -> {
            while (draining.get()) {
                try {
                    var next = vm.eventQueue().remove(100);
                    if (next == null) continue;
                    try {
                        for (var event : next) {
                            if (event instanceof LocatableEvent location) {
                                var frames = location.thread().frames();
                                var collector = frames.stream().filter(frame -> frameIs(frame, ENGINE, "nestStateReadings"))
                                        .findFirst().orElse(null);
                                String pipeline = collector != null && collector.getArgumentValues().getFirst() instanceof StringReference id
                                        ? id.value() : "<other>";
                                System.out.println("JDI_PENDING_RESUMED pipeline=" + pipeline + " thread=" + location.thread().name()
                                        + " stack=" + frames.stream().limit(8).map(frame -> frame.location().toString()).toList());
                            }
                        }
                    } finally { next.resume(); }
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt(); return;
                } catch (IncompatibleThreadStateException invalid) { throw new AssertionError(invalid);
                } catch (VMDisconnectedException closed) { return; }
            }
        });
        return new Held(set, stack, thread, observations, draining, pending);
    }

    @org.junit.jupiter.api.BeforeAll static void requireConnectors() {
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test void twoPipelinesProgressDuringTwoIndependentHolds() throws Exception {
        final String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        var sa = SharedMySql.settings("a604_" + suffix);
        var sb = SharedMySql.settings("b604_" + suffix);
        seed(sa); seed(sb);
        String ta = SharedMongo.replicaSetUrl("ta604_" + suffix);
        String tb = SharedMongo.replicaSetUrl("tb604_" + suffix);
        List<Mode> failures = new ArrayList<>();
        try (var storage = PreparedNativeStore.create("probe604", "probe604-pass");
             var server = RealProcessServer.startPreparedInJvm(storage.configurationUri(),
                     List.of("-Xmx1024m", "-XX:ActiveProcessorCount=2",
                             "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0"),
                     port -> List.of("--tapstate.cluster.id=" + storage.clusterId(), "--tapstate.hz.member-port=0",
                             "--tapstate.hz.jet.cooperative-thread-count=2"));
             var ca = MongoClients.create(ta);
             var cb = MongoClients.create(tb)) {
            System.out.println("probe server PID=" + server.pid() + " log=" + server.output());
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            for (String id : List.of("mysql", "mongodb")) control.registerConnector(id, ConnectorJars.bytesFor(id));
            Map<String, String> all = new LinkedHashMap<>();
            resources(all, A, sa, ta);
            resources(all, B, sb, tb);
            control.apply(all);
            control.discoverSchema(A + "_source", "mysql", sa);
            control.discoverSchema(B + "_source", "mysql", sb);
            control.lifecycle(A, LifecycleVerb.START);
            control.lifecycle(B, LifecycleVerb.START);
            MongoDatabase dbA = ca.getDatabase(new ConnectionString(ta).getDatabase());
            MongoDatabase dbB = cb.getDatabase(new ConnectionString(tb).getDatabase());
            Await.until("both snapshot rows and published status", START,
                    () -> amount(dbA) == 0 && amount(dbB) == 0
                            && control.observedAt(A).isPresent() && control.observedAt(B).isPresent(),
                    () -> "A=" + amount(dbA) + ", B=" + amount(dbB));
            update(sa);
            Await.until("A CDC target arrives", START, () -> amount(dbA) == 1, () -> "A=" + amount(dbA));
            update(sb);
            Await.until("B delivers one real CDC row and publishes outbound facts before arming", START,
                    () -> amount(dbB) == 1 && outbound(control).orElse(0) >= 2,
                    () -> "B=" + amount(dbB) + " outbound=" + outbound(control));
            Supplier<Reading> read = () -> read(control, dbB);
            var vm = attach(server.output());
            try (AutoCloseable connection = vm::dispose; var pipelineId = pinPipelineId(vm)) {
                for (int round = 1; round <= 2; round++) {
                    var mode = Mode.LIFECYCLE_STOP;
                    if (round == 2) {
                        System.out.println("A before waiting for the first stop: " + control.state(A));
                        Await.until("A has completed the first stop", START,
                                () -> control.state(A).filter(io.tapstate.core.lifecycle.PipelineState.STOPPED::equals).isPresent(),
                                () -> "A=" + control.state(A));
                        control.lifecycle(A, LifecycleVerb.START);
                        Await.until("A is running again for the second stop", START,
                                () -> control.state(A).filter(io.tapstate.core.lifecycle.PipelineState.RUNNING::equals).isPresent(),
                                () -> "A=" + control.state(A));
                    }
                    Reading beforeControl = read.get();
                    update(sb);
                    var positive = awaitFresh(read, beforeControl, beforeControl.amount + 1, "unblocked control");
                    System.out.println("CONTROL " + mode + " before=" + beforeControl + " fresh=" + positive);
                    Reading beforeHold;
                    Reading endHold;
                    var stop = new java.util.concurrent.CompletableFuture<Void>();
                    try (var held = hold(vm, mode, () -> Thread.startVirtualThread(() -> {
                        try {
                            control.stop(A, false);
                            stop.complete(null);
                        } catch (Throwable failure) {
                            stop.completeExceptionally(failure);
                        }
                    }))) {
                        // Require a fresh request scheduled while A is held, rather than a pre-existing queued sample.
                        invalidatePriorPeriodicRequests(held, pipelineId.reference());
                        System.out.println("PRIOR_PERIODIC_REQUESTS_INVALIDATED pipeline=" + B);
                        beforeHold = read.get();
                        System.out.println("HOLD " + mode + " baseline=" + beforeHold + " stack=" + held.stack);
                        update(sb);
                        long expect = beforeHold.amount + 1;
                        Await.until("B target advances while A held", DELIVERY, () -> amount(dbB) == expect,
                                () -> "B target=" + amount(dbB) + " expected=" + expect);
                        var atArrival = read.get();
                        var until = System.nanoTime() + DELIVERY.toNanos();
                        int polls = 0;
                        do {
                            Await.pauseBeforeNextPoll(Duration.ofMillis(350));
                            endHold = read.get();
                            ++polls;
                        } while (System.nanoTime() < until && !endHold.follows(beforeHold, expect));
                        System.out.println("HELD " + mode + " arrival=" + atArrival + " end=" + endHold + " polls=" + polls
                                + " observedAtDeltaMs=" + Duration.between(beforeHold.observedAt, endHold.observedAt).toMillis());
                        if (!endHold.follows(beforeHold, expect)) failures.add(mode);
                    }
                    stop.get(15, java.util.concurrent.TimeUnit.SECONDS);
                    var recovered = awaitFresh(read, beforeHold, beforeHold.amount + 1, "after release");
                    System.out.println("RELEASE " + mode + " recovered=" + recovered);
                }
                if (!failures.isEmpty()) {
                    throw new AssertionError("B's real target advanced but its observation did not follow during: " + failures);
                }
            }
        }
    }

    private static Reading awaitFresh(Supplier<Reading> read, Reading prior, long expect, String phase) {
        Await.until("B target and observation move " + phase, DELIVERY, () -> read.get().follows(prior, expect),
                () -> "prior=" + prior + " actual=" + read.get());
        return read.get();
    }

    private static Reading read(ControlPlane control, MongoDatabase database) {
        Instant at = control.observedAt(B).orElseThrow();
        return new Reading(amount(database), outbound(control).orElseThrow(), at);
    }

    private static OptionalLong outbound(ControlPlane control) {
        var json = (Map<?, ?>) JsonReader.parse(control.metricsJson(B));
        var metrics = (Map<?, ?>) json.get("metrics");
        Object count = metrics.get("records.out");
        return count instanceof Number n ? OptionalLong.of(n.longValue()) : OptionalLong.empty();
    }

    private static VirtualMachine attach(Path log) throws Exception {
        var port = Pattern.compile("Listening for transport dt_socket at address: (\\d+)").matcher(Files.readString(log));
        if (!port.find()) throw new AssertionError("No owned JDWP startup in " + log);
        var connector = Bootstrap.virtualMachineManager().attachingConnectors().stream()
                .filter(c -> c.name().equals("com.sun.jdi.SocketAttach")).findFirst().orElseThrow();
        var args = connector.defaultArguments();
        args.get("hostname").setValue("127.0.0.1");
        args.get("port").setValue(port.group(1));
        args.get("timeout").setValue("5000");
        return connector.attach(args);
    }

    private static Held hold(VirtualMachine vm, Mode mode, Runnable trigger) throws Exception {
        String name = "io.tapstate.app.ScopedEngineLifecycleActuator";
        var type = vm.classesByName(name);
        if (type.size() != 1) throw new AssertionError("Unexpected class identity " + name + ": " + type.size());
        Location site = type.getFirst().methodsByName("closeForStop", "(Ljava/lang/String;Z)Z").getFirst().location();
        var manager = vm.eventRequestManager();
        var request = manager.createBreakpointRequest(site);
        request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
        request.enable();
        trigger.run();
        long deadline = System.nanoTime() + Duration.ofSeconds(14).toNanos();
        try {
            while (System.nanoTime() < deadline) {
                var set = vm.eventQueue().remove(1000);
                if (set == null) continue;
                boolean accepted = false;
                try {
                    for (var event : set) {
                        if (!(event instanceof BreakpointEvent bp) || !request.equals(bp.request())) continue;
                        var frames = bp.thread().frames();
                        if (frames.stream().noneMatch(f -> frameIs(f, DRIVER, "reconcile")
                                || frameIs(f, DRIVER, "reconcilePipeline")
                                || frameIs(f, DRIVER, "publishPeriodicObservation"))) continue;
                        var scope = frames.stream().filter(f ->
                                        frameIs(f, name, "closeForStop") && f.getArgumentValues().size() == 2)
                                .findFirst().orElse(null);
                        if (scope == null) continue;
                        Value arg = scope.getArgumentValues().getFirst();
                        if (mode == Mode.OBSERVATION_WRITE) {
                            var obj = (ObjectReference) arg;
                            arg = obj.getValue(obj.referenceType().fieldByName("pipelineId"));
                        }
                        if (!(arg instanceof StringReference id) || !id.value().equals(A)) continue;
                        String stack = frames.stream().limit(24).map(f -> f.location().declaringType().name()
                                + "." + f.location().method().name() + ":" + f.location().lineNumber())
                                .reduce((x,y) -> x + " <- " + y).orElseThrow();
                        request.disable();
                        accepted = true;
                        var driver = frames.stream().filter(f -> frameIs(f, DRIVER, "reconcile")
                                || frameIs(f, DRIVER, "reconcilePipeline")).findFirst().orElseThrow().thisObject();
                        var field = driver.referenceType().fieldByName("periodicObservations");
                        var observations = field == null ? null : (ObjectReference) driver.getValue(field);
                        return holding(vm, set, bp.thread().name() + " " + stack, bp.thread(), observations);
                    }
                } finally { if (!accepted) set.resume(); }
            }
            throw new AssertionError("Never reached owned " + mode + " path for A");
        } finally { manager.deleteEventRequest(request); }
    }

    private record PinnedString(StringReference reference) implements AutoCloseable {
        @Override public void close() {
            reference.enableCollection();
        }
    }

    private static PinnedString pinPipelineId(VirtualMachine vm) {
        // Suspend only during debugger setup so the new mirror survives until it is pinned.
        vm.suspend();
        try {
            var pipelineId = vm.mirrorOf(B);
            pipelineId.disableCollection();
            return new PinnedString(pipelineId);
        } finally {
            vm.resume();
        }
    }

    private static void invalidatePriorPeriodicRequests(Held held, StringReference pipelineId) {
        // The legacy inline publisher has no queued work. Invalidation does not change B's intent or data.
        if (held.observations() == null) return;
        try {
            var discard = held.observations().referenceType().methodsByName("discard").getFirst();
            held.observations().invokeMethod(held.thread(), discard, List.of(pipelineId),
                    ObjectReference.INVOKE_SINGLE_THREADED);
        } catch (InvalidTypeException | ClassNotLoadedException | IncompatibleThreadStateException | InvocationException failure) {
            throw new AssertionError("Could not invalidate requests preceding the held stop", failure);
        }
    }

    private static boolean frameIs(StackFrame frame, String type, String method) {
        return frame.location().declaringType().name().equals(type) && frame.location().method().name().equals(method);
    }

    private static long amount(MongoDatabase database) {
        var row = database.getCollection("orders").find(new Document("id", 1L)).first();
        return row == null ? Long.MIN_VALUE : ((Number) row.get("amount")).longValue();
    }

    private static void seed(Map<String, Object> source) throws Exception {
        try (var c = SharedMySql.connect(source); var s = c.createStatement()) {
            s.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, amount BIGINT NOT NULL)");
            s.execute("INSERT INTO orders VALUES (1, 0)");
        }
    }
    private static void update(Map<String, Object> source) throws Exception {
        try (var c = SharedMySql.connect(source); var s = c.createStatement()) {
            if (s.executeUpdate("UPDATE orders SET amount=amount+1 WHERE id=1") != 1) {
                throw new AssertionError("The expected one source row did not change");
            }
        }
    }
    private static void resources(Map<String, String> result, String id, Map<String,Object> mysql, String mongo) {
        result.put(id + "_source.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s_source
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ orders ]
                """.formatted(id, mysql.get("host"), mysql.get("port"), mysql.get("database"),
                mysql.get("username"), mysql.get("password")));
        result.put(id + "_target.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s_target
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(id, mongo));
        result.put(id + ".tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s_source
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: %s_target
                """.formatted(id,id,id));
    }
}
