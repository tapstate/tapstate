package io.tapstate.e2e;

import com.sun.jdi.*;
import com.sun.jdi.event.*;
import com.sun.jdi.request.EventRequest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;

/** Observe driver calls in the owned packaged JVMs, including writes which never reach a change stream. */
final class ProcessKeyAttempts implements AutoCloseable {
    private static final String DEBUG = "-agentlib:jdwp=transport=dt_socket,server=y,address=127.0.0.1:0,suspend=";
    static final List<String> LIVE = List.of(DEBUG + "n");
    static final String BEFORE_BOOT = DEBUG + "y";
    private static final String SUCCESS = "com.mongodb.event.CommandSucceededEvent";
    private static final String DRIVER = "com.mongodb.client.internal.MongoCollectionImpl";
    private static final String OPERATIONS = "com.mongodb.internal.operation.Operations";
    private static final String STORE = "io.tapstate.adapters.mongostore.";
    private static final Set<String> WRITES = Set.of("executeUpdate", "executeReplaceOne", "executeInsertOne",
            "executeInsertMany", "executeDelete", "executeBulkWrite", "executeFindOneAndUpdate",
            "executeFindOneAndDelete", "executeFindOneAndReplace");
    private final String namespace;
    private final Set<String> databases;
    private record AckAttempt(long pid, String target, String operation, String caller) {}
    private final List<AckAttempt> acknowledgements = new CopyOnWriteArrayList<>();
    private final List<Child> children = new ArrayList<>();
    private final List<Attempt> violations = new CopyOnWriteArrayList<>();

    private static final class Attempt {
        final long pid;
        final String operation;
        final String caller;
        String result = "attempted";

        Attempt(long pid, String operation, String caller) {
            this.pid = pid;
            this.operation = operation;
            this.caller = caller;
        }

        @Override public String toString() {
            return "pid=" + pid + " " + operation + " " + result + " from " + caller;
        }
    }

    private final boolean control;

    private ProcessKeyAttempts(String database, String cache, boolean control) {
        this.control = control;
        databases = Set.copyOf(List.of(database, cache));
        namespace = database + ".cluster_keys";
    }

    static ProcessKeyAttempts control(String database, Process child, Path output) {
        var attempts = new ProcessKeyAttempts(database, database + "_cache", true);
        attempts.attach(child.pid(), output, true);
        return attempts;
    }

    // Leave the first update queued until close begins, with the target thread still live.
    static void verifyPendingUpdate(String database, Process child, Path output) {
        var attempts = new ProcessKeyAttempts(database, database + "_cache", false);
        attempts.holdUntilClose = true;
        attempts.attach(child.pid(), output, true);
        var target = attempts.children.getFirst();
        try {
            Await.until("a live update waiting at its breakpoint", Duration.ofSeconds(15),
                    target::pendingUpdate, () -> "pid=" + target.pid);
        } catch (RuntimeException | Error failure) {
            target.detach();
            throw failure;
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(attempts::close)
                .isInstanceOf(AssertionError.class).hasMessageContaining("unexpected cross-process CONFIG key attempts")
                .hasMessageContaining("executeUpdate");
    }

    private boolean holdUntilClose;

    static ProcessKeyAttempts watch(String database, String cache, RealProcessServer... members) {
        var attempts = new ProcessKeyAttempts(database, cache, false);
        try {
            for (var member : members) attempts.attach(member.pid(), member.output(), false);
            return attempts;
        } catch (RuntimeException | Error failure) {
            attempts.children.forEach(Child::detach);
            throw failure;
        }
    }

    RealProcessServer replacement(String uri, IntFunction<List<String>> arguments) {
        try (var launch = RealProcessServer.preparePrepared(uri, "0.0.0.0", null, arguments, List.of(BEFORE_BOOT))) {
            var server = launch.launch();
            try {
                attach(server.pid(), server.output(), true);
                server.awaitReady();
                return server;
            } catch (RuntimeException | Error failure) {
                server.kill();
                throw failure;
            }
        }
    }

    private void attach(long pid, Path output, boolean beforeBoot) {
        Await.until("owned JVM listener", Duration.ofSeconds(10), () -> {
            try { return Files.readString(output).contains("Listening for transport dt_socket at address:"); }
            catch (IOException unavailable) { return false; }
        }, () -> "pid=" + pid);
        try {
            var child = new Child(pid, RealProcessServer.attachDebugger(output));
            try {
                child.start(beforeBoot);
                children.add(child);
            } catch (RuntimeException | Error failure) {
                child.detach();
                throw failure;
            }
        } catch (Exception failure) {
            throw new AssertionError("Cannot observe owned JVM " + pid, failure);
        }
    }

    // The same client session can commit one transaction and abort the next.
    private record Transaction(long clientSession, long number) {
        static Transaction current(ObjectReference session) {
            if (session == null) return null;
            var field = session.referenceType().fieldByName("serverSession");
            if (field == null) return null;
            var server = (ObjectReference) session.getValue(field);
            if (server == null) return null;
            var number = (LongValue) server.getValue(server.referenceType().fieldByName("transactionNumber"));
            return new Transaction(session.uniqueID(), number.value());
        }
    }

    private final class Child {
        final long pid;
        final VirtualMachine vm;
        volatile boolean armed;
        volatile boolean readsArmed;
        final CountDownLatch drain = new CountDownLatch(1);
        volatile boolean exited;
        volatile Throwable failure;
        Thread reader;
        final Map<Long, Attempt> latest = new HashMap<>();
        final Map<Transaction, List<Attempt>> byTransaction = new HashMap<>();
        final Set<Long> observedThreads = new HashSet<>();

        Child(long pid, VirtualMachine vm) { this.pid = pid; this.vm = vm; }

        void start(boolean beforeBoot) {
            for (String type : List.of(DRIVER, OPERATIONS)) {
                if (beforeBoot) {
                    var prepare = vm.eventRequestManager().createClassPrepareRequest();
                    prepare.addClassFilter(type);
                    prepare.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                    prepare.enable();
                } else {
                    var drivers = vm.classesByName(type);
                    assertThat(drivers).as("loaded %s in JVM %d", type, pid).hasSize(1);
                    arm(drivers.getFirst());
                }
            }
            reader = Thread.ofPlatform().daemon().name("key-observer-" + pid).start(this::read);
        }

        void arm(ReferenceType driver) {
            boolean reads = driver.name().equals(OPERATIONS);
            for (String name : reads ? Set.of("createFindOperation", "countDocuments") : WRITES) {
                var methods = driver.methodsByName(name);
                if (methods.isEmpty()) throw new AssertionError("Missing write path " + name);
                for (var method : methods) {
                    var request = vm.eventRequestManager().createBreakpointRequest(method.location());
                    request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                    request.enable();
                }
            }
            if (reads) readsArmed = true;
            else armed = true;
        }

        boolean pendingUpdate() {
            for (var thread : vm.allThreads()) {
                try {
                    if (thread.isAtBreakpoint() && thread.frame(0).location().method().name().equals("executeUpdate"))
                        return true;
                } catch (IncompatibleThreadStateException resumed) {
                    // A different thread resumed while the VM was being inspected.
                }
            }
            return false;
        }

        void read() {
            try {
                while (true) {
                    // Only an empty poll begun after the suspension barrier ends observation.
                    boolean draining = drain.getCount() == 0;
                    var events = vm.eventQueue().remove(draining ? 10 : 100);
                    if (events == null) {
                        if (draining) return;
                        continue;
                    }
                    try {
                        for (var event : events) {
                            if (event instanceof VMDeathEvent) exited = true;
                            if (event instanceof ClassPrepareEvent prepared) {
                                if (prepared.referenceType().name().equals(SUCCESS)) observeReplies(prepared.referenceType());
                                else arm(prepared.referenceType());
                            }
                            if (event instanceof ExceptionEvent exception) failed(exception);
                            if (event instanceof BreakpointEvent hit) {
                                if (hit.location().method().isConstructor()) completed(hit);
                                else inspect(hit);
                            }
                        }
                    } finally {
                        events.resume();
                    }
                    if (holdUntilClose && armed && readsArmed && !drain.await(25, TimeUnit.SECONDS))
                        throw new AssertionError("Pending update control did not close");
                }
            } catch (VMDisconnectedException disconnected) {
                if (!exited) failure = disconnected;
            } catch (Throwable problem) {
                failure = problem;
                detach();
            }
        }

        void inspect(BreakpointEvent hit) throws IncompatibleThreadStateException {
            var thread = hit.thread();
            var collection = thread.frame(0).thisObject();
            String target = fullName(collection);
            String operation = hit.location().method().name();
            boolean read = hit.location().declaringType().name().equals(OPERATIONS);
            int dot = target.indexOf('.');
            if (dot < 0 || !databases.contains(target.substring(0, dot))) return;
            String name = target.substring(dot + 1);
            if (name.equals("system_meta") || name.equals("workload_claims")) {
                boolean claims = name.equals("workload_claims");
                if (claims && !operation.equals("executeFindOneAndUpdate") && !operation.equals("executeUpdate")) return;
                var args = thread.frame(0).getArgumentValues();
                int index = operation.equals("countDocuments") ? 0 : 1;
                boolean fence = (operation.equals("executeUpdate") || operation.equals("executeFindOneAndUpdate"))
                        && entry(entry(args.get(2), "$inc"), claims ? "sourceConfigAckFence" : "nodeAckFence") != null;
                if (!fence && (claims || !ackFilter(args.get(index)))) return;
            } else if (!name.equals("keyring_acks") && !name.equals("source_config_keyring_sessions")) {
                if (read || !namespace.equals(target)) return;
            }
            var frames = thread.frames().stream().map(f -> f.location().method())
                    .filter(m -> m.declaringType().name().startsWith("io.tapstate.")).limit(3).toList();
            if (!namespace.equals(target)) {
                String caller = frames.isEmpty() ? "unattributed" : frames.getFirst().toString();
                acknowledgements.add(new AckAttempt(pid, target, operation, caller));
                return;
            }
            latest.remove(thread.uniqueID());
            if ((operation.equals("executeUpdate") || operation.equals("executeFindOneAndUpdate"))
                    && alertFence(frames)) return;
            String caller = frames.isEmpty() ? "unattributed" : frames.getFirst().toString();
            var attempt = new Attempt(pid, operation, caller);
            violations.add(attempt);
            latest.put(thread.uniqueID(), attempt);
            var session = (ObjectReference) thread.frame(0).getArgumentValues().getFirst();
            var transaction = Transaction.current(session);
            if (transaction != null) byTransaction.computeIfAbsent(transaction, id -> new ArrayList<>()).add(attempt);
            // Only unexpected writers incur extra diagnostic breakpoints. The attempt itself always fails.
            if (observedThreads.add(thread.uniqueID())) {
                var errors = vm.eventRequestManager().createExceptionRequest(null, true, true);
                errors.addThreadFilter(thread);
                errors.addClassFilter("com.mongodb.*");
                errors.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                errors.enable();
                if (observedThreads.size() == 1) {
                    var prepare = vm.eventRequestManager().createClassPrepareRequest();
                    prepare.addClassFilter(SUCCESS);
                    prepare.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                    prepare.enable();
                    vm.classesByName(SUCCESS).forEach(this::observeReplies);
                }
            }
        }

        final Set<ReferenceType> replies = new HashSet<>();

        void observeReplies(ReferenceType type) {
            if (!replies.add(type)) return;
            for (var constructor : type.methodsByName("<init>")) {
                if (!constructor.declaringType().equals(type)) continue;
                var reply = vm.eventRequestManager().createBreakpointRequest(constructor.location());
                reply.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                reply.enable();
            }
        }

        void failed(ExceptionEvent error) throws IncompatibleThreadStateException {
            var attempt = latest.get(error.thread().uniqueID());
            if (attempt == null || !error.exception().referenceType().name().startsWith("com.mongodb.")) return;
            for (var frame : error.thread().frames()) {
                if (frame.location().declaringType().name().equals(DRIVER)
                        && frame.location().method().name().equals(attempt.operation)
                        && namespace.equals(fullName(frame.thisObject()))) {
                    attempt.result = "failed";
                    return;
                }
            }
        }

        void completed(BreakpointEvent hit) throws IncompatibleThreadStateException {
            var command = (StringReference) hit.thread().frame(0).getArgumentValues().get(5);
            if (!"abortTransaction".equals(command.value())) return;
            for (var frame : hit.thread().frames()) {
                if (frame.location().method().name().equals("abortTransaction")
                        && frame.location().declaringType().name().equals("com.mongodb.client.internal.ClientSessionImpl")) {
                    var attempts = byTransaction.remove(Transaction.current(frame.thisObject()));
                    if (attempts != null) for (var attempt : attempts) {
                        if (attempt.result.equals("attempted")) attempt.result = "aborted";
                    }
                    return;
                }
            }
        }

        void freeze() {
            if (exited || !reader.isAlive()) return;
            try {
                // Suspend counts nest with SUSPEND_EVENT_THREAD. Resuming an event
                // releases only its own count, so no new calls can enter during drain.
                vm.suspend();
                drain.countDown();
            } catch (VMDisconnectedException disconnected) {
                // The reader must still consume the death event or report a lost connection.
            }
        }

        void detach() {
            drain.countDown();
            try { vm.dispose(); } catch (VMDisconnectedException ignored) { }
        }
    }

    // Read only the identifier fields of the driver's Document arguments. Never invoke
    // application code on a suspended thread or serialize a command containing secrets.
    private static Value field(ObjectReference object, String name) {
        return object.getValue(object.referenceType().fieldByName(name));
    }

    private static Value entry(Value document, String key) {
        if (!(document instanceof ObjectReference row) || !row.referenceType().name().equals("org.bson.Document")) return null;
        var map = (ObjectReference) field(row, "documentAsMap");
        for (var item = (ObjectReference) field(map, "head"); item != null; item = (ObjectReference) field(item, "after")) {
            if (field(item, "key") instanceof StringReference k && key.equals(k.value())) return field(item, "value");
        }
        return null;
    }

    private static boolean ackFilter(Value filter) {
        // Keyring reads and retirement use a direct id. The upsert puts that id
        // first in List.of(id, generationPredicate) under $and.
        if (entry(filter, "$and") instanceof ObjectReference clauses
                && clauses.referenceType().fieldByName("e0") != null) filter = field(clauses, "e0");
        return ackKind(entry(entry(filter, "_id"), "kind")) || ackKind(entry(filter, "_id.kind"))
                || ackKind(entry(filter, "kind"));
    }

    private static boolean ackKind(Value kind) {
        return kind instanceof StringReference value && value.value().equals("source-config-keyring-node");
    }

    private static String fullName(ObjectReference collection) {
        var ns = (ObjectReference) collection.getValue(collection.referenceType().fieldByName("namespace"));
        return ((StringReference) ns.getValue(ns.referenceType().fieldByName("fullName"))).value();
    }

    private static boolean alertFence(List<Method> frames) {
        if (frames.size() < 2) return false;
        var first = frames.getFirst();
        if (!first.declaringType().name().equals(STORE + "MongoConfigurationDomain$PersistentKey")
                || !first.name().equals("fenceWrite")) return false;
        var caller = frames.get(1);
        if (caller.declaringType().name().equals(STORE + "MongoConfigurationDomain")
                && caller.name().equals("fenceAlertKey") && frames.size() == 3) caller = frames.get(2);
        String type = caller.declaringType().name();
        return type.equals(STORE + "MongoAlertNodeLifecycleStore") && caller.name().equals("writeFence")
                || type.equals(STORE + "MongoAlertCoordinator")
                && (caller.name().equals("keyFence") || caller.name().startsWith("lambda$maintenanceTx$"));
    }

    @Override public void close() {
        try {
            children.forEach(Child::freeze);
            for (var child : children) {
                child.reader.join(5000);
                assertThat(child.reader.isAlive()).as("JVM %d drained pending events", child.pid).isFalse();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } finally {
            // Disposing also releases the VM suspension, including on a failed drain.
            children.forEach(Child::detach);
        }
        for (var child : children) {
            assertThat(child.failure).as("JVM %d observation", child.pid).isNull();
            assertThat(child.readsArmed).as("JVM %d loaded read paths", child.pid).isTrue();
            assertThat(child.armed).as("JVM %d loaded all write paths", child.pid).isTrue();
        }
        if (control) {
            String db = namespace.substring(0, namespace.indexOf('.'));
            assertThat(acknowledgements).allSatisfy(a -> {
                assertThat(a.pid()).isEqualTo(children.getFirst().pid);
                assertThat(a.caller()).contains("WriteControl");
            }).extracting(a -> a.target() + " " + a.operation()).containsExactly(
                    db + "_cache.workload_claims executeFindOneAndUpdate",
                    db + ".system_meta executeUpdate",
                    db + ".system_meta createFindOperation",
                    db + ".system_meta executeInsertOne",
                    db + ".system_meta executeUpdate",
                    db + ".system_meta executeFindOneAndUpdate",
                    db + ".system_meta executeDelete",
                    db + "_cache.system_meta createFindOperation");
            assertThat(violations).extracting(a -> a.operation + " " + a.result)
                    .containsExactly("executeUpdate failed", "executeUpdate aborted",
                            "executeFindOneAndUpdate failed", "executeFindOneAndUpdate aborted");
        } else {
            assertThat(acknowledgements).as("unexpected keyring ACK I/O").isEmpty();
            assertThat(violations).as("unexpected cross-process CONFIG key attempts").isEmpty();
        }
    }
}
