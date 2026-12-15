package io.tapstate.adapters.mongostore;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandSucceededEvent;
import com.mongodb.event.CommandStartedEvent;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;

/** Install a driver listener at client construction. Every worker still uses the real client. */
public final class SharedKeyWrites implements AutoCloseable {
    private final IdentityHashMap<MongoClient, Window> clients = new IdentityHashMap<>();
    private final MockedStatic<MongoClients> factory = Mockito.mockStatic(MongoClients.class, invocation -> {
        if (invocation.getArguments().length == 1 && invocation.getArgument(0) instanceof MongoClientSettings settings
                && settings.getCommandListeners().contains(MongoCommandObservation.LISTENER)) {
            var window = new Window();
            var client = MongoClients.create(MongoClientSettings.builder(settings).addCommandListener(window).build(), null);
            clients.put(client, window);
            return client;
        }
        return invocation.callRealMethod();
    });

    public Window observe(MongoConnection connection) {
        var window = clients.get(connection.client());
        assertThat(window).as("the active CONFIG client has the cross-thread observer").isNotNull();
        window.start(connection.database().getName());
        return window;
    }

    @Override public void close() {
        factory.close();
        clients.clear();
    }

    public static final class Window implements CommandListener, AutoCloseable {
        private static final Set<String> WRITES = Set.of("update", "findAndModify", "insert", "delete");
        private record Transaction(BsonBinary session, long number) {
            static Transaction from(BsonDocument command) {
                return new Transaction(command.getDocument("lsid").getBinary("id"), command.getInt64("txnNumber").getValue());
            }
        }
        private static final class Attempt {
            final String operation;
            String outcome = "pending";
            Attempt(String operation) { this.operation = operation; }
            @Override public String toString() { return operation + " " + outcome; }
        }
        private final List<Attempt> unexpected = new ArrayList<>();
        private final Map<Integer, Attempt> pending = new HashMap<>();
        private final Map<Transaction, List<Attempt>> transactions = new HashMap<>();
        private final Map<Integer, List<Attempt>> completions = new HashMap<>();
        private int alertAttempts;
        private String database;

        private synchronized void start(String name) {
            assertThat(database).isNull();
            unexpected.clear();
            pending.clear();
            transactions.clear();
            completions.clear();
            alertAttempts = 0;
            database = name;
        }

        @Override public synchronized void commandStarted(CommandStartedEvent event) {
            String op = event.getCommandName();
            if (database == null) return;
            var command = event.getCommand();
            // Transaction completion runs against admin, not the observed CONFIG database.
            if (op.equals("abortTransaction") || op.equals("commitTransaction")) {
                var group = transactions.get(Transaction.from(command));
                if (group != null) completions.put(event.getRequestId(), group);
                return;
            }
            if (!database.equals(event.getDatabaseName()) || !WRITES.contains(op)) return;
            var target = command.get(op);
            if (target == null || !target.isString() || !"cluster_keys".equals(target.asString().getValue())) return;
            var attempt = new Attempt(op);
            unexpected.add(attempt);
            boolean transactional = command.containsKey("autocommit");
            if (transactional && (op.equals("update") || op.equals("findAndModify")) && alertFenceCaller()) {
                unexpected.removeLast();
                alertAttempts++;
                return;
            }
            pending.put(event.getRequestId(), attempt);
            if (transactional) transactions.computeIfAbsent(Transaction.from(command), ignored -> new ArrayList<>()).add(attempt);
        }

        @Override public synchronized void commandFailed(CommandFailedEvent event) {
            var attempt = pending.remove(event.getRequestId());
            if (attempt != null) attempt.outcome = "failed";
            completions.remove(event.getRequestId());
        }

        @Override public synchronized void commandSucceeded(CommandSucceededEvent event) {
            var attempt = pending.remove(event.getRequestId());
            var group = completions.remove(event.getRequestId());
            if (group != null && !event.getResponse().containsKey("writeConcernError")) {
                for (var member : group) {
                    if ("acknowledged".equals(member.outcome)) {
                        member.outcome = event.getCommandName().equals("abortTransaction") ? "aborted" : "committed";
                    }
                }
            }
            if (attempt == null) return;
            var reply = event.getResponse();
            if (reply.containsKey("writeConcernError")) {
                attempt.outcome = "unconfirmed";
            } else if (reply.containsKey("writeErrors") && !reply.getArray("writeErrors").isEmpty()) {
                attempt.outcome = "failed";
            } else {
                attempt.outcome = "acknowledged";
            }
        }

        // Only a direct call through the production key fence is eligible. Unknown paths fail closed.
        // The separate change-stream check verifies both increments for every committed key change.
        private static boolean alertFenceCaller() {
            return StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE).walk(frames -> {
                var callers = frames.filter(f -> f.getClassName().startsWith("io.tapstate.")
                        && f.getDeclaringClass() != Window.class).limit(3).toList();
                if (callers.size() < 2) return false;
                var first = callers.getFirst();
                if (!first.getClassName().equals(MongoConfigurationDomain.class.getName() + "$PersistentKey")
                        || !first.getMethodName().equals("fenceWrite")) return false;
                var caller = callers.get(1);
                if (caller.getDeclaringClass() == MongoConfigurationDomain.class
                        && caller.getMethodName().equals("fenceAlertKey") && callers.size() == 3) caller = callers.get(2);
                String method = caller.getMethodName();
                return (caller.getDeclaringClass() == MongoAlertNodeLifecycleStore.class && method.equals("writeFence"))
                        || (caller.getDeclaringClass() == MongoAlertCoordinator.class
                        && (method.equals("keyFence") || method.startsWith("lambda$maintenanceTx$")));
            });
        }

        public synchronized void assertNoUnexpectedWrites() {
            database = null;
            assertThat(unexpected).as("unexpected shared CONFIG client key attempts").isEmpty();
        }

        public synchronized void verifyControl(String operation) {
            assertThat(alertAttempts).as("the same client executed the permitted lifecycle write").isPositive();
            assertThat(unexpected).extracting(Attempt::toString)
                    .containsExactly(operation + " failed", operation + " aborted");
        }

        @Override public synchronized void close() {
            database = null;
            pending.clear();
            transactions.clear();
            completions.clear();
        }
    }
}
