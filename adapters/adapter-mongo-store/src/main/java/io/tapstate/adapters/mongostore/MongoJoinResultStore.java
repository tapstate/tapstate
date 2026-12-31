package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.types.Binary;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static io.tapstate.adapters.mongostore.SystemCollections.*;

/**
 * A serialized current-result writer. Each fact replacement is one batch. Only its head fragment
 * may be in flight. A confirmed fragment hands recovery to its contribution before reusing space.
 */
public final class MongoJoinResultStore {
    private static final int PAGE_BYTES = 1024 * 1024;
    // A BSON document has at least a length and a trailing zero.
    private static final int MIN_DOCUMENT_BYTES = Integer.BYTES + 1;
    private static final int WINDOW_ITEMS = 16_384;
    private static final long WINDOW_BYTES = 64L * PAGE_BYTES;
    private final MongoCachePipelineAccess access;
    private final Document run;
    private final JoinTargetAllocation authority;
    private final String destination;
    private final MongoCollection<Document> owners;
    private final MongoCollection<Document> progress;
    private final MongoCollection<Document> results;
    private final MongoCollection<Document> replay;
    private final String proposal = UUID.randomUUID().toString();
    private volatile String writer;
    private java.util.List<MongoJoinResultStore> destinations = java.util.List.of(this);
    private Function<byte[], byte[]> countedIdentity;
    private BiConsumer<String, byte[]> checkPeer;
    private BiConsumer<byte[], byte[]> checkReplacement;
    private BiConsumer<byte[], byte[]> checkOtherOwner;

    public void checkOtherOwner(BiConsumer<byte[], byte[]> check) {
        checkOtherOwner = Objects.requireNonNull(check);
    }

    /** Verify changed images against the active contribution before creating any target intent. */
    public void checkKeyedReplacements(BiConsumer<byte[], byte[]> check) {
        checkReplacement = Objects.requireNonNull(check);
    }

    /** The writer owns the row codec. Only unequal delivery images need a full identity comparison. */
    public void useCountedIdentity(Function<byte[], byte[]> identity, BiConsumer<String, byte[]> checkPeer) {
        countedIdentity = Objects.requireNonNull(identity);
        this.checkPeer = Objects.requireNonNull(checkPeer);
    }

    private static boolean sameCountedRow(Binary image, Document previous) {
        return image.equals(previous.get("row"));
    }

    /** Each destination maintains its own effects. Only the original input boundaries
     * are advanced together, using this scope's single CACHE transaction. */
    public void coordinate(java.util.List<MongoJoinResultStore> peers) {
        var group = new java.util.ArrayList<MongoJoinResultStore>();
        var ids = new java.util.HashSet<String>();
        group.add(this);
        ids.add(destination);
        for (var peer : peers) {
            if (!access.scope.equals(peer.access.scope) || !run.get("step").equals(peer.run.get("step"))
                    || !ids.add(peer.destination) || !access.sameWriter(peer.access)) throw refused();
            group.add(peer);
        }
        destinations = java.util.List.copyOf(group);
    }

    @FunctionalInterface private interface Boundary<T> {
        T apply(MongoJoinResultStore target, ClientSession session, Document state);
    }

    private <T> T boundary(Boundary<T> action) {
        return boundary(true, action);
    }

    private <T> T boundary(boolean write, Boundary<T> action) {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, write, session -> {
            T result = null;
            for (var target : destinations) {
                target.requireWriter(session);
                var state = target.state(session);
                T next = action.apply(target, session, state);
                if (target == this) result = next;
                else if (!Objects.equals(result, next)) throw refused();
                if (write) target.progress.replaceOne(session, new Document("_id", target.run), state);
            }
            return result;
        });
    }

    MongoJoinResultStore(MongoCachePipelineAccess access, String step, String destination, JoinTargetAllocation authority) {
        this.authority = Objects.requireNonNull(authority);
        this.access = access;
        this.destination = Objects.requireNonNull(destination);
        run = new Document("scope", MongoPipelinePreparationFacts.scope(access.scope))
                .append("step", Objects.requireNonNull(step)).append("destination", destination);
        owners = CACHE_JOIN_TARGET_OWNERS.on(access.database);
        progress = CACHE_JOIN_PROGRESS.on(access.database);
        results = CACHE_JOIN_RESULTS.on(access.database);
        replay = CACHE_JOIN_REPLAY.on(access.database);
    }

    /** The target authority must confirm the exact previous dispatch, even after process loss. */
    public record Challenge(String destination, String writer, String previous, long revision, String pending) {}
    public record Checkpoint(long prefix, long scan, String fact, boolean complete) {}
    public record Effect(String operation, String fact, String identity, byte[] row, long desired, boolean keyed) {
        @Override public boolean equals(Object other) {
            return other instanceof Effect peer && Arrays.equals(row, peer.row)
                    && desired == peer.desired
                    && keyed == peer.keyed
                    && Objects.equals(operation, peer.operation)
                    && Objects.equals(fact, peer.fact)
                    && Objects.equals(identity, peer.identity);
        }

        @Override public int hashCode() {
            return Objects.hash(desired, keyed, operation, fact, identity, Arrays.hashCode(row));
        }

        @Override public String toString() {
            return "Effect[rowBytes=" + rowBytes(row) + ", desired=" + desired + ", keyed=" + keyed + "]";
        }
    }
    public record Change(String fact, String identity, byte[] row, long count, boolean keyed) {
        public Change {
            if (count < 0 || keyed && count > 1) throw new IllegalArgumentException("invalid Join contribution");
        }

        @Override public boolean equals(Object other) {
            return other instanceof Change peer && Arrays.equals(row, peer.row)
                    && count == peer.count
                    && keyed == peer.keyed
                    && Objects.equals(fact, peer.fact)
                    && Objects.equals(identity, peer.identity);
        }

        @Override public int hashCode() {
            return Objects.hash(count, keyed, fact, identity, Arrays.hashCode(row));
        }

        @Override public String toString() {
            return "Change[rowBytes=" + rowBytes(row) + ", count=" + count + ", keyed=" + keyed + "]";
        }
    }

    private static int rowBytes(byte[] row) {
        return row == null ? 0 : row.length;
    }

    public static String retirementContract(String node) { return "retire/" + node; }

    /** Save the exact offline request without granting the preparing process write authority. */
    public byte[] request(Challenge expected, String contract, String allocation, long expiresAt) {
        return prepare(expected, contract, allocation, expiresAt);
    }

    /** The HTTP caller never chooses a writer or a predecessor. Re-export preserves the exact expiry. */
    public byte[] prepare(String contract, String allocation, long expiresAt) {
        return prepare(null, contract, allocation, expiresAt);
    }

    private byte[] prepare(Challenge expected, String contract, String allocation, long expiresAt) {
        return access.metadataTransaction(CACHE_JOIN_TARGET_OWNERS, true, session -> {
            var owner = owner(session);
            var current = challenge(owner);
            if (contract.startsWith("retire/") && (owner == null || current.pending() != null
                    || !settled(session, access.database, owner))) throw refused();
            if ((expected != null && !expected.equals(current)) || expiresAt <= java.time.Instant.now().getEpochSecond()
                    || allocation.isBlank() || contract.isBlank() || writer != null) throw refused();
            var pending = application(owner);
            var statement = authority.statement(access.scope, run.getString("step"), current, contract, allocation,
                    pending != null && expected == null ? pending.getLong("until") : expiresAt);
            if (pending != null) {
                if (!new Binary(statement).equals(pending.get("statement"))) throw refused();
                return statement;
            }
            var application = new Document("writer", current.writer()).append("until", expiresAt)
                    .append("contract", contract).append("principal", authority.principal()).append("allocation", allocation)
                    .append("statement", new Binary(statement));
            if (owner == null) {
                owners.insertOne(session, new Document("_id", destination).append("version", 1).append("run", run)
                        .append("revision", 0L).append("application", application));
            } else {
                if (owner.containsKey("allocation") && !allocation.equals(owner.get("allocation"))) throw refused();
                var key = new Document("_id", destination).append("revision", current.revision());
                if (owners.updateOne(session, key, new Document("$set", new Document("application", application)))
                        .getMatchedCount() != 1) throw refused();
            }
            return statement;
        });
    }

    /** A saved signature grants no writer lease. Admission repeats verification in its own transaction. */
    public void submit(String contract, byte[] signature) {
        access.metadataTransaction(CACHE_JOIN_TARGET_OWNERS, true, session -> {
            var owner = owner(session);
            var pending = application(owner);
            if (pending == null || signature == null || signature.length != 64) throw refused();
            var receipt = new JoinTargetAllocation.Receipt(pending.getString("allocation"), pending.getLong("until"), signature);
            verify(challenge(owner), contract, pending, receipt);
            var key = new Document("_id", destination).append("revision", owner.getLong("revision"))
                    .append("application.writer", pending.getString("writer"));
            var values = new Document("application.signature", new Binary(signature));
            if (contract.startsWith("retire/")) {
                long accepted = java.time.Instant.now().getEpochSecond();
                if (accepted >= receipt.expiresAt() || !settled(session, access.database, owner)) throw refused();
                // The old writer is permanently withdrawn at submission. A delayed rebuild
                // must still verify that same receipt, even after its submission window closes.
                values.put("application.withdrawnAt", accepted);
            }
            if (owners.updateOne(session, key, new Document("$set", values)).getMatchedCount() != 1) throw refused();
            return null;
        });
    }

    public record Submission(JoinTargetAllocation authority, Challenge challenge, JoinTargetAllocation.Receipt receipt) {}

    static Submission submission(MongoCachePipelineAccess access, String step, String contract, java.security.PublicKey key) {
        return access.metadataTransaction(CACHE_JOIN_TARGET_OWNERS, false,
                session -> submission(access, step, contract, key, session));
    }

    static Submission submission(MongoCachePipelineAccess access, String step, String contract,
            java.security.PublicKey key, ClientSession session) {
        var filter = new Document("run.scope", MongoPipelinePreparationFacts.scope(access.scope))
                .append("run.step", step).append("application.contract", contract)
                .append("application.until", new Document("$gt", java.time.Instant.now().getEpochSecond()));
        var rows = CACHE_JOIN_TARGET_OWNERS.on(access.database).find(session, filter).limit(2).into(new java.util.ArrayList<>());
        if (rows.size() != 1) throw new TapstateException(IoError.JOIN_TARGET_UNPROVEN,
                Map.of("pipeline", access.scope.pipelineId()), null);
        var row = rows.getFirst();
        var pending = row.get("application", Document.class);
        if (!(pending.get("principal") instanceof String principal) || !(pending.get("signature") instanceof Binary signature))
            throw new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", access.scope.pipelineId()), null);
        var authority = new JoinTargetAllocation(key, principal);
        var store = new MongoJoinResultStore(access, step, row.getString("_id"), authority);
        var challenge = store.challenge(store.checked(row));
        var receipt = new JoinTargetAllocation.Receipt(pending.getString("allocation"), pending.getLong("until"), signature.getData());
        store.verify(challenge, contract, pending, receipt);
        return new Submission(authority, challenge, receipt);
    }

    private void verify(Challenge expected, String contract, Document pending, JoinTargetAllocation.Receipt receipt) {
        var step = run.getString("step");
        if (!authority.verifies(access.scope, step, expected, contract, receipt)) throw refused();
        var statement = authority.statement(access.scope, step, expected, contract, receipt.allocation(), receipt.expiresAt());
        if (!new Binary(statement).equals(pending.get("statement"))) throw refused();
    }

    public Optional<byte[]> pendingRequest() {
        return access.metadataTransaction(CACHE_JOIN_TARGET_OWNERS, false, session ->
                Optional.ofNullable(application(owner(session))).map(row -> row.get("statement", Binary.class).getData()));
    }

    private Document application(Document owner) {
        if (owner == null || !owner.containsKey("application")) return null;
        if (!(owner.get("application") instanceof Document pending) || !(pending.get("until") instanceof Long until)
                || !(pending.get("writer") instanceof String) || !(pending.get("statement") instanceof Binary))
            throw access.unreadable("join-application");
        return pending.containsKey("withdrawnAt") || until > java.time.Instant.now().getEpochSecond() ? pending : null;
    }

    public Challenge challenge() {
        return access.metadataTransaction(CACHE_JOIN_TARGET_OWNERS, false, session -> challenge(owner(session)));
    }

    private Challenge challenge(Document old) {
        var pending = application(old);
        return new Challenge(destination, pending == null ? proposal : pending.getString("writer"),
                old == null ? null : old.getString("writer"), old == null ? 0L : old.getLong("revision"),
                old == null ? null : old.getString("pending"));
    }

    public record Admission(MongoJoinResultStore store, Challenge challenge, JoinTargetAllocation.Receipt receipt,
            String contract, Map<String, String> anchors) {}

    public Checkpoint admit(Challenge expected, JoinTargetAllocation.Receipt receipt,
            String contract, Map<String, String> anchors) {
        return admitTogether(java.util.List.of(new Admission(this, expected, receipt, contract, anchors)));
    }

    /** Publish the whole target roster under the original execution in one CACHE transaction. */
    public Checkpoint admitTogether(java.util.List<Admission> roster) {
        var destinations = new java.util.HashSet<String>();
        if (roster.isEmpty() || roster.getFirst().store() != this) throw refused();
        for (var entry : roster) {
            var peer = entry.store();
            if (!access.scope.equals(peer.access.scope) || !run.get("step").equals(peer.run.get("step"))
                    || !destinations.add(peer.destination) || peer != this && !access.sameWriter(peer.access)) throw refused();
        }
        var saved = write(session -> {
            Checkpoint checkpoint = null;
            for (var entry : roster) {
                var next = entry.store().admit(session, entry.challenge(), entry.receipt(), entry.contract(), entry.anchors());
                if (checkpoint == null) checkpoint = next;
                else if (!checkpoint.equals(next)) throw refused();
            }
            return checkpoint;
        });
        // A failed roster never acquires a local writer or consumes an admission receipt.
        roster.forEach(entry -> entry.store().writer = entry.challenge().writer());
        return saved;
    }

    private Checkpoint admit(ClientSession session, Challenge expected, JoinTargetAllocation.Receipt receipt,
            String contract, Map<String, String> anchors) {
        var old = owner(session);
        var pending = application(old);
        if (contract.startsWith("retire/") || pending == null || writer != null || !challenge(old).equals(expected)
                || expected.writer().equals(expected.previous()) || contract.isBlank() || anchors.isEmpty()) throw refused();
        verify(expected, contract, pending, receipt);
        var pin = anchors.entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(e -> new Document("source", e.getKey()).append("position", e.getValue())).toList();
        var state = progress.find(session, new Document("_id", run)).first();
        if (expected.previous() == null) {
            if (state != null || old.containsKey("allocation") || old.containsKey("pending")
                    || expected.revision() != 0) throw refused();
            state = new Document("_id", run).append("version", 1).append("contract", contract)
                    .append("anchors", pin).append("prefix", 0L).append("scan", 0L).append("fragment", 0L)
                    .append("items", 0L).append("bytes", 0L).append("complete", false);
            progress.insertOne(session, state);
        } else if (!receipt.allocation().equals(old.get("allocation")) || state == null
                || !contract.equals(state.get("contract")) || !pin.equals(state.get("anchors"))
                || !Objects.equals(old.get("pending"), state.get("pending"))) {
            throw refused();
        }
        if (state.containsKey("input")) recoveryInput(state, state.get("fact"));
        old.remove("application");
        old.put("writer", expected.writer());
        old.put("allocation", receipt.allocation());
        saveOwner(session, old);
        return checkpoint(state);
    }

    public Checkpoint checkpoint() {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, false, session -> {
            requireWriter(session);
            return checkpoint(state(session));
        });
    }

    public Checkpoint startScan() {
        return boundary((target, session, state) -> {
            if (state.getBoolean("complete") || state.containsKey("pending") || state.containsKey("fact")) throw refused();
            state.put("scan", Math.incrementExact(state.getLong("scan")));
            return checkpoint(state);
        });
    }

    /** Sequence belongs to a single retained table ring. Epoch verifies the original capture. */
    public record Event(String stream, long epoch, long sequence) {
        private Document document() {
            return new Document("stream", stream).append("epoch", epoch).append("sequence", sequence);
        }

        private static Event read(Document doc) {
            return new Event(doc.getString("stream"), doc.getLong("epoch"), doc.getLong("sequence"));
        }
    }

    /** The original floor stays pinned even when a later consumer has acknowledged more. */
    public Map<String, String> completedAnchors() {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, false, session -> {
            var saved = progress.find(session, new Document("_id", run)).first();
            if (saved == null || !checked(saved).getBoolean("complete")) return Map.of();
            var values = new java.util.LinkedHashMap<String, String>();
            for (var entry : saved.getList("anchors", Document.class))
                values.put(entry.getString("source"), entry.getString("position"));
            return Map.copyOf(values);
        });
    }

    public Optional<Event> openEvent() {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, false, session -> {
            requireWriter(session);
            return Optional.ofNullable(state(session).get("event", Document.class)).map(Event::read);
        });
    }

    private enum Opening { SETTLED, EXISTING, NEW }

    // Consumed by the first fact only. Takeover and an already-open event have no such proof.
    private Event freshEvent;

    public boolean beginEvent(Event event, long floor) {
        return beginEvent(event, floor, true);
    }

    /** Check the original order without opening work when a projected input still needs evidence. */
    public boolean beginEvent(Event event, long floor, boolean install) {
        Boundary<Opening> check = (target, session, state) -> {
            if (!state.getBoolean("complete") || event.epoch() < 1 || event.sequence() < 0) throw refused();
            if (state.containsKey("event")) {
                if (!event.document().equals(state.get("event"))) throw refused();
                return Opening.EXISTING;
            }
            long through = floor;
            for (var row : state.getList("settledThrough", Document.class, java.util.List.of())) {
                var last = Event.read(row);
                if (!last.stream().equals(event.stream())) continue;
                if (last.sequence() == event.sequence() && last.epoch() != event.epoch()) throw refused();
                through = Math.max(through, last.sequence());
            }
            if (event.sequence() <= through) return Opening.SETTLED;
            if (event.sequence() != through + 1) throw refused();
            if (install) state.put("event", event.document());
            return Opening.NEW;
        };
        // A probe can only request more input. Opening or skipping work still requires the writer fence.
        if (!install && boundary(false, check) != Opening.SETTLED) return true;
        var opened = boundary(check);
        if (install) freshEvent = opened == Opening.NEW ? event : null;
        return opened != Opening.SETTLED;
    }

    public void finishEvent(Event event) {
        boundary((target, session, state) -> {
            if (!event.document().equals(state.get("event")) || state.containsKey("fact")
                    || state.containsKey("pending")) throw refused();
            var positions = new java.util.ArrayList<>(state.getList("settledThrough", Document.class, java.util.List.of()));
            positions.removeIf(row -> event.stream().equals(row.getString("stream")));
            positions.add(event.document());
            state.put("settledThrough", positions);
            state.remove("event");
            return null;
        });
    }

    /** Key-only dimension events cannot supply a lost non-key lookup tuple. */
    public Optional<String> nextCoveredFact(String after) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var filter = new Document("run", run).append("coverage", true);
            if (after != null) filter.append("fact", new Document("$gt", after));
            var row = results.find(session, filter).sort(new Document("fact", 1)).first();
            return row == null ? Optional.empty() : Optional.of(checked(row).getString("fact"));
        });
    }

    public record FactOrigins(long scan, Event origin, Event retryOrigin) {}

    public Optional<Event> origin(String fact) {
        return origins(fact).map(FactOrigins::origin);
    }

    public Optional<FactOrigins> origins(String fact) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var id = new Document("run", run).append("fact", fact).append("coverage", true);
            var marker = results.find(session, new Document("_id", id)).first();
            if (marker == null) return Optional.empty();
            var saved = checked(marker);
            return Optional.of(new FactOrigins(saved.getLong("scan"),
                    saved.containsKey("origin") ? Event.read(saved.get("origin", Document.class)) : null,
                    saved.containsKey("retryOrigin") ? Event.read(saved.get("retryOrigin", Document.class)) : null));
        });
    }

    void beginFact(String fact) {
        beginFact(fact, null);
    }

    public void beginFact(String fact, byte[] input) {
        beginFact(fact, input, null);
    }

    private static Document recoveryHead(String fact, byte[] input, Event origin, boolean update) {
        var head = new Document("fact", fact).append("image", new Binary(input));
        if (origin != null) head.put(update ? "retryOrigin" : "origin", origin.document());
        return head;
    }

    /** Reject an unrepresentable fact change before opening an event or withdrawing the old key. */
    public void requireRecoverySize(String fact, int bytes, Event origin) {
        requireRecoverySize(fact, bytes, origin, false);
    }

    public void requireRecoverySize(String fact, int bytes, Event origin, boolean update) {
        // The fixed fields, including the reservation and either position, occupy less than
        // 144 bytes. Each UTF-16 code unit needs at most three UTF-8 bytes.
        long characters = (long) fact.length() + (origin == null ? 0 : origin.stream().length());
        if (bytes + 144L + 3 * characters <= PAGE_BYTES) return;
        var header = recoveryHead(fact, new byte[0], origin, update).append("size", 0L);
        requirePageSize((long) bytes + encodedSize(header));
    }

    public void beginFact(String fact, byte[] input, Event origin) {
        beginInitialFact(fact, input, origin);
    }

    /** The caller receives a proof for this exact invocation, never for a resumed fact. */
    public InitialFact beginInitialFact(String fact, byte[] input, Event origin) {
        return beginInitialFact(fact, input, origin, false);
    }

    public InitialFact beginInitialFact(String fact, byte[] input, Event origin, boolean update) {
        var opening = freshEvent;
        freshEvent = null;
        Map<MongoJoinResultStore, String> attempts;
        if (destinations.size() == 1) {
            attempts = Map.of(this, UUID.randomUUID().toString());
        } else {
            attempts = new java.util.IdentityHashMap<>(destinations.size());
            for (var target : destinations) attempts.put(target, UUID.randomUUID().toString());
        }
        long prefix = boundary((target, session, state) -> {
            if (state.getBoolean("complete") != state.containsKey("event")
                    || state.getLong("scan") == 0 || state.containsKey("fact")) throw refused();
            if (input != null) {
                var head = recoveryHead(fact, input, origin, update);
                target.reserve(session, state, head);
                state.put("input", head);
            }
            state.put("fact", Objects.requireNonNull(fact));
            state.put("attempt", attempts.get(target));
            return state.getLong("prefix");
        });
        return new InitialFact(fact, opening, attempts, prefix);
    }

    public final class InitialFact {
        private final String fact;
        private final Event opening;
        private final Map<MongoJoinResultStore, String> attempts;
        private final long prefix;

        private InitialFact(String fact, Event opening, Map<MongoJoinResultStore, String> attempts, long prefix) {
            this.fact = fact;
            this.opening = opening;
            this.attempts = attempts;
            this.prefix = prefix;
        }

        /** All destinations roll back together. No settled contribution or source position is changed. */
        public void discardUnissued() {
            if (attempts.size() != destinations.size()) throw refused();
            boundary((target, session, state) -> {
                if (!fact.equals(state.get("fact")) || !target.attempt(state).equals(attempts.get(target))
                        || state.getLong("prefix") != prefix || target.fragment(state) != 0
                        || state.containsKey("pending") || target.requireWriter(session).containsKey("pending")
                        || !Boolean.valueOf(opening != null).equals(state.get("complete"))
                        || !Objects.equals(state.get("event"), opening == null ? null : opening.document()))
                    throw refused();
                if (opening != null) {
                    for (var row : state.getList("settledThrough", Document.class, java.util.List.of())) {
                        var last = Event.read(row);
                        if (last.stream().equals(opening.stream()) && last.sequence() >= opening.sequence()) throw refused();
                    }
                }
                if (target.replay.find(session, new Document("run", target.run).append("batch", prefix + 1)).first() != null)
                    throw refused();
                if (target.recoveryInput(state, fact).length() == 0) throw refused();
                target.discardCandidates(session, state);
                release(state, 1, state.get("input", Document.class).getLong("size"));
                state.remove("input");
                state.remove("fact");
                state.remove("attempt");
                state.remove("event");
                return null;
            });
        }
    }

    private void discardCandidates(ClientSession session, Document state) {
        var key = new Document("run", run).append("fact", state.get("fact"))
                .append("revision", state.getLong("prefix") + 1);
        var ids = new java.util.ArrayList<Document>();
        long bytes = 0;
        try (var rows = results.find(session, key).limit(257).iterator()) {
            while (rows.hasNext()) {
                var row = checkedCandidate(rows.next(), state);
                bytes += encodedSize(row);
                if (row.getBoolean("active") || ids.size() == 256 || bytes > PAGE_BYTES) throw refused();
                ids.add(row.get("_id", Document.class));
            }
        }
        if (ids.size() != state.getInteger("candidateItems", 0) || bytes != state.getInteger("candidateBytes", 0))
            throw refused();
        if (!ids.isEmpty() && results.deleteMany(session, new Document("_id", new Document("$in", ids)))
                .getDeletedCount() != ids.size()) throw refused();
        clearCandidateBudget(state);
    }

    /** A zero-length image denotes a previously proven retraction. Absence is never a deletion. */
    public byte[] recoveryInput(String fact) {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, false, session -> {
            requireWriter(session);
            return recoveryInput(state(session), fact).getData();
        });
    }

    private Binary recoveryInput(Document state, Object fact) {
        if (!(fact instanceof String) || !fact.equals(state.get("fact")) || !(state.get("input") instanceof Document head)
                || !fact.equals(head.get("fact")) || !(head.get("image") instanceof Binary image))
            throw access.unreadable("join-recovery-input");
        long inputBytes = reservation(head, "join-recovery-input");
        requireBudget(state, 1, inputBytes, "join-recovery-input");
        if (!state.containsKey("pending") && fragment(state) > 0)
            requireBudget(state, 2, inputBytes + MIN_DOCUMENT_BYTES, "join-results");
        return image;
    }

    public enum Stage { ACCEPTED, FULL }

    /** FULL leaves the input unconsumed. Settle the current page and retry that same change. */
    public Stage stage(Change change) {
        return update((session, state) -> {
            if (!change.fact().equals(state.get("fact")) || state.containsKey("pending") || change.count() < 1)
                throw refused();
            var staged = stagedId(change.fact(), change.identity());
            var key = new Document("_id", staged);
            var live = new Document("run", run).append("fact", change.fact()).append("value", change.identity());
            Document previous = null;
            Document settled = null;
            if (!change.keyed() && fragment(state) > 0) {
                // Only earlier fragments can own part of this attempt's count. Read both
                // exact ids together so an append cannot conceal a lost occurrence.
                var ids = new Document("$in", java.util.List.of(staged, live));
                for (var item : results.find(session, new Document("_id", ids))) {
                    if (staged.equals(item.get("_id"))) previous = item;
                    else if (state.get("attempt").equals(item.get("attempt"))) settled = checkedOwner(item, state);
                }
            } else {
                previous = results.find(session, key).first();
                if (previous == null) {
                    var owner = results.find(session, new Document("_id", live).append("attempt", state.get("attempt"))).first();
                    if (owner != null) settled = checkedOwner(owner, state);
                }
            }
            var row = new Binary(change.row());
            if (previous != null) {
                checkedCandidate(previous, state);
                if (settled != null) requireCountIncrease(state, settled, previous.getLong("count"));
                long count = combinedCount(change, row, previous);
                results.updateOne(session, key, new Document("$set", new Document("count", count)));
                return Stage.ACCEPTED;
            }
            // A projection can recur on a later page. Only this attempt contributes to its
            // replacement count. Older attempts are the previous image, never an increment.
            long count = settled == null ? change.count() : combinedCount(change, row, settled);
            var next = key.append("run", run).append("version", 1).append("fact", change.fact())
                    .append("value", change.identity()).append("active", false).append("keyed", change.keyed())
                    .append("row", row).append("count", count).append("revision", state.getLong("prefix") + 1);
            int size = encodedSize(next);
            if (size > PAGE_BYTES)
                throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", access.scope.pipelineId()), null);
            int items = state.getInteger("candidateItems", 0);
            int bytes = state.getInteger("candidateBytes", 0);
            if (items >= 256 || bytes + size > PAGE_BYTES) return Stage.FULL;
            results.insertOne(session, next);
            state.put("candidateItems", items + 1);
            state.put("candidateBytes", bytes + size);
            return Stage.ACCEPTED;
        });
    }

    private long addCount(long total, long count) {
        if (Long.MAX_VALUE - total < count) throw access.unreadable("join-results");
        return total + count;
    }

    private long combinedCount(Change change, Binary row, Document previous) {
        boolean keyed = previous.getBoolean("keyed");
        if (change.keyed() && keyed) throw keyConflict();
        if (change.keyed() || keyed || !sameCountedRow(row, previous)) throw refused();
        return addCount(previous.getLong("count"), change.count());
    }

    private int encodedSize(Document row) {
        return encodedSize(row, access.database);
    }

    private static int encodedSize(Document row, MongoDatabase database) {
        return new RawBsonDocument(row, database.getCodecRegistry().get(Document.class))
                .getByteBuffer().remaining();
    }

    private static void clearCandidateBudget(Document state) {
        state.remove("candidateItems");
        state.remove("candidateBytes");
    }

    private Document stagedId(String fact, String identity) {
        return new Document("run", run).append("fact", fact).append("value", identity).append("staged", true);
    }

    public Optional<Change> staged() {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var state = state(session);
            var row = candidate(session, state);
            if (row == null) return Optional.empty();
            return Optional.of(new Change(row.getString("fact"), row.getString("value"),
                    row.get("row", Binary.class).getData(), row.getLong("count"), row.getBoolean("keyed")));
        });
    }

    private Document candidate(ClientSession session, Document state) {
        if (!state.containsKey("fact")) throw refused();
        var row = results.find(session, new Document("run", run).append("fact", state.get("fact"))
                .append("active", false)).first();
        if (row == null && (state.containsKey("candidateItems") || state.containsKey("candidateBytes")))
            throw access.unreadable("join-results");
        return row == null ? null : checkedCandidate(row, state);
    }

    private Document checkedCandidate(Document row, Document state) {
        if (!(checkedContribution(row).get("revision") instanceof Long batch) || batch != state.getLong("prefix") + 1)
            throw access.unreadable("join-results");
        return row;
    }

    /** Discard only unissued candidates. Settled effects remain discoverable on the next scan. */
    public void restartFact(String fact) {
        boolean more;
        do {
            more = update((session, state) -> {
                if (!fact.equals(state.get("fact")) || state.containsKey("pending")) throw refused();
                fragment(state);
                var pending = new Document("run", run).append("fact", fact).append("active", false);
                var ids = results.find(session, pending).projection(new Document("_id", 1)).limit(256)
                        .map(doc -> {
                            if (!(doc.get("_id") instanceof Document id) || !run.equals(id.get("run"))
                                    || !fact.equals(id.get("fact")) || !Boolean.TRUE.equals(id.get("staged")))
                                throw access.unreadable("join-results");
                            return id;
                        }).into(new java.util.ArrayList<>());
                if (!ids.isEmpty()) results.deleteMany(session, pending.append("_id", new Document("$in", ids)));
                if (ids.size() < 256) {
                    clearCandidateBudget(state);
                    state.put("attempt", UUID.randomUUID().toString());
                }
                return ids.size() == 256;
            });
        } while (more);
    }

    private record Replacement(Document prior, Binary proposed, String attempt, long batch, long fragment) {}
    private record Dispatch(Effect effect, Replacement replacement) {}

    /** Persist the proposed contribution before permitting a target write. */
    public Effect dispatch(Change change) {
        var result = dispatch(change, null);
        var replacement = result.replacement();
        if (replacement == null) return result.effect();
        // Reverse codecs belong to the connector. A metadata transaction can retry its body.
        if (!change.fact().equals(replacement.prior().get("fact"))) {
            checkOtherOwner.accept(replacement.prior().get("row", Binary.class).getData(), change.row());
            throw keyConflict();
        }
        verifyReplacement(replacement.prior(), replacement.proposed().getData());
        return dispatch(change, replacement).effect();
    }

    private Dispatch dispatch(Change change, Replacement verified) {
        return write(session -> {
            requireWriter(session);
            var state = state(session);
            if (!change.fact().equals(state.get("fact")) || state.containsKey("pending")) throw refused();
            var group = new Document("run", run).append("value", change.identity()).append("active", true);
            long batch = state.getLong("prefix") + 1;
            long fragment = fragment(state) + 1;
            long desired = change.count();
            var row = new Binary(change.row());
            boolean confirmed = false;
            try (var cursor = results.find(session, group).batchSize(1).iterator()) {
                while (cursor.hasNext()) {
                    var contribution = checkedOwner(cursor.next(), state);
                    if (change.keyed() != contribution.getBoolean("keyed")) throw refused();
                    if (!change.keyed() && !sameCountedRow(row, contribution)) throw refused();
                    if (change.fact().equals(contribution.get("fact"))) {
                        if (!change.keyed()) requireCountIncrease(state, contribution, change.count());
                        if (change.keyed() && change.count() != 0 && !row.equals(contribution.get("row"))) {
                            var replacement = new Replacement(contribution, row, state.getString("attempt"), batch, fragment);
                            if (verified == null) return new Dispatch(null, replacement);
                            if (!verified.equals(replacement) || confirmed) throw refused();
                            confirmed = true;
                        }
                        continue;
                    }
                    if (change.keyed()) {
                        if (verified != null || checkOtherOwner == null || change.count() == 0) throw keyConflict();
                        return new Dispatch(null, new Replacement(contribution, row, state.getString("attempt"), batch, fragment));
                    }
                    desired = addCount(desired, contribution.getLong("count"));
                }
            }
            if (verified != null && !confirmed) throw refused();
            var operation = UUID.randomUUID().toString();
            var intent = new Document("_id", operation).append("version", 1).append("run", run)
                    .append("writer", writer).append("batch", batch)
                    .append("fragment", fragment).append("fact", change.fact())
                    .append("value", change.identity()).append("row", row).append("keyed", change.keyed())
                    .append("count", change.count()).append("desired", desired).append("target", false)
                    .append("settled", false);
            reserve(session, state, intent);
            replay.insertOne(session, intent);
            state.put("pending", operation);
            var owner = requireWriter(session);
            owner.put("pending", operation);
            saveOwner(session, owner);
            progress.replaceOne(session, new Document("_id", run), state);
            return new Dispatch(effect(intent), null);
        });
    }

    public Optional<Effect> pending() {
        return pendingIntent().map(MongoJoinResultStore::effect);
    }

    /** Check the dispatch fence and report whether the frozen total includes another fact. */
    public boolean requirePendingAndCheckShared(String operation) {
        var head = pendingIntent().filter(row -> operation.equals(row.get("_id"))).orElseThrow(this::refused);
        return head.getLong("desired") > head.getLong("count");
    }

    private Optional<Document> pendingIntent() {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, false, session -> {
            var owner = requireWriter(session);
            var state = state(session);
            if (!Objects.equals(owner.get("pending"), state.get("pending"))) throw refused();
            return Optional.ofNullable(state.getString("pending")).map(id -> intent(session, state, id));
        });
    }

    public record Peer(String identity, byte[] before, long count) {
        @Override public boolean equals(Object other) {
            return other instanceof Peer peer && Arrays.equals(before, peer.before)
                    && count == peer.count
                    && Objects.equals(identity, peer.identity);
        }

        @Override public int hashCode() {
            return Objects.hash(count, identity, Arrays.hashCode(before));
        }

        @Override public String toString() {
            return "Peer[rowBytes=" + rowBytes(before) + ", count=" + count + "]";
        }
    }

    /** Only an exclusive owner can repair a partial group without guessing which fact lost a row. */
    public record ConfirmedCount(long total, boolean shared) {}

    public ConfirmedCount confirmedCount(String operation) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var state = state(session);
            var head = intent(session, state, operation);
            long desired = head.getLong("desired");
            long others = desired - head.getLong("count");
            if (head.getBoolean("target")) return new ConfirmedCount(desired, others > 0);
            var id = new Document("run", run).append("fact", head.get("fact")).append("value", head.get("value"));
            var prior = results.find(session, new Document("_id", id)).first();
            long total = prior == null ? others : addCount(others, checkedOwner(prior, state).getLong("count"));
            return new ConfirmedCount(total, others > 0);
        });
    }

    /** A pending effect freezes the other representations of this logical group.
     * Read one at a time using the existing ordered value index, including after takeover. */
    public Optional<Peer> nextVariant(String operation, String after) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var state = state(session);
            var head = intent(session, state, operation);
            var identity = head.getString("value");
            int separator = identity.indexOf(':');
            if (separator < 0 || countedIdentity == null || head.getBoolean("keyed")) throw refused();
            var prefix = identity.substring(0, separator);
            // The suffix is lowercase hexadecimal. Bound the scan to this prefix only.
            var range = new Document("$gt", after == null ? prefix + ":" : after)
                    .append("$lt", prefix + ":g").append("$ne", identity);
            var group = new Document("run", run).append("active", true).append("value", range);
            var first = results.find(session, group).sort(new Document("value", 1)).first();
            if (first == null) return Optional.empty();
            var key = checkedOwner(first, state).getString("value");
            var image = first.get("row", Binary.class);
            if (!Arrays.equals(countedIdentity.apply(image.getData()),
                    countedIdentity.apply(head.get("row", Binary.class).getData()))) throw refused();
            long count = 0;
            try (var rows = results.find(session, group.append("value", key)).batchSize(1).iterator()) {
                while (rows.hasNext()) {
                    var row = checkedOwner(rows.next(), state);
                    if (row.getBoolean("keyed") || !sameCountedRow(image, row)) throw refused();
                    count = addCount(count, row.getLong("count"));
                }
            }
            return Optional.of(new Peer(key, image.getData(), count));
        });
    }

    /** Page distinct committed images in the value index. The serialized writer cannot
     * settle another contribution while this operation is outstanding. */
    public java.util.List<Peer> countedImages(String operation, String after) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var state = state(session);
            var head = intent(session, state, operation);
            boolean keyed = head.getBoolean("keyed");
            var filter = new Document("run", run).append("active", true).append("keyed", keyed);
            if (after != null) filter.append("value", new Document("$gt", after));
            var page = new java.util.ArrayList<Peer>();
            int bytes = 0;
            try (var rows = results.find(session, filter).sort(new Document("value", 1))
                    .limit(256).batchSize(1).iterator()) {
                while (rows.hasNext()) {
                    var row = checkedOwner(rows.next(), state);
                    var identity = row.getString("value");
                    if (keyed && identity.equals(head.get("value")) && !head.get("fact").equals(row.get("fact")))
                        throw access.unreadable("join-results");
                    var image = row.get("row", Binary.class).getData();
                    if (!page.isEmpty() && identity.equals(page.getLast().identity())) {
                        if (!Arrays.equals(image, page.getLast().before())) throw access.unreadable("join-results");
                        continue;
                    }
                    if (!page.isEmpty() && bytes + image.length > PAGE_BYTES) break;
                    page.add(new Peer(identity, image, row.getLong("count")));
                    bytes += image.length;
                }
            }
            return page;
        });
    }

    private void verifyReplacement(Document prior, byte[] replacement) {
        if (checkReplacement == null) throw keyConflict();
        checkReplacement.accept(prior.get("row", Binary.class).getData(), replacement);
    }

    public record KeyedBefore(byte[] row, boolean acknowledged) {
        @Override public boolean equals(Object other) {
            return other instanceof KeyedBefore peer && Arrays.equals(row, peer.row)
                    && acknowledged == peer.acknowledged;
        }

        @Override public int hashCode() {
            return Objects.hash(acknowledged, Arrays.hashCode(row));
        }

        @Override public String toString() {
            return "KeyedBefore[rowBytes=" + rowBytes(row) + ", acknowledged=" + acknowledged + "]";
        }
    }

    /** Until settlement the active keyed image is the previous delivery. A durable target
     * receipt already covers the replacement even if the contribution has not advanced. */
    public Optional<KeyedBefore> keyedBeforeImage(String operation) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var progress = state(session);
            var head = intent(session, progress, operation);
            if (!head.getBoolean("keyed")) throw refused();
            checkReplayBudget(progress, head, 0, 0, priorDebit(session, progress, head, false));
            var id = new Document("run", run).append("fact", head.get("fact")).append("value", head.get("value"));
            Document previous = null;
            if (requiresStage(progress, head)) {
                // Settlement removes the staged row. Even a receipt only acknowledges that exact image.
                var staged = stagedId(head.getString("fact"), head.getString("value"));
                var ids = new Document("$in", java.util.List.of(id, staged));
                Document candidate = null;
                for (var row : results.find(session, new Document("_id", ids))) {
                    if (staged.equals(row.get("_id"))) candidate = row;
                    else previous = row;
                }
                checkStagedImage(progress, head, candidate);
            } else {
                previous = results.find(session, new Document("_id", id)).first();
            }
            // A target receipt confirms the new delivery, not the previous owner's identity.
            // A second occurrence of this key in the same attempt would have failed staging.
            if (previous != null && (!checkedOwner(previous, progress).getBoolean("keyed") || sameAttempt(previous, progress)))
                throw access.unreadable("join-results");
            if (head.getLong("count") == 0L) {
                // A withdrawal cannot change the native predicate of the frozen contribution.
                if (previous == null || !head.get("row").equals(previous.get("row")))
                    throw access.unreadable("join-results");
                return Optional.empty();
            }
            if (previous == null || head.get("row").equals(previous.get("row"))) return Optional.empty();
            return Optional.of(new KeyedBefore(previous.get("row", Binary.class).getData(), head.getBoolean("target")));
        });
    }

    private static Document removePeerMarker() {
        return new Document("$unset", new Document("peerOf", "").append("peerCount", "").append("peerTotal", ""));
    }

    // On a recovered fact every positive effect remains staged until atomic settlement.
    // Once the last candidate settles only withdrawals can remain.
    private static boolean requiresStage(Document state, Document head) {
        return state.containsKey("candidateItems") || state.containsKey("input") && head.getLong("count") > 0;
    }

    private void checkStagedImage(Document state, Document head, Document candidate) {
        checkedCandidate(candidate, state);
        if (!head.get("keyed").equals(candidate.get("keyed")) || !head.get("count").equals(candidate.get("count"))
                || !head.get("row").equals(candidate.get("row"))) throw access.unreadable("join-results");
        int size = encodedSize(candidate);
        if (!(state.get("candidateItems") instanceof Integer items) || items < 1 || items > 256
                || !(state.get("candidateBytes") instanceof Integer bytes) || bytes > PAGE_BYTES
                || (items == 1 ? bytes != size : bytes < size + (items - 1) * MIN_DOCUMENT_BYTES))
            throw access.unreadable("join-results");
    }

    private long reservation(Document row, String field) {
        if (!(row.get("size") instanceof Long size) || size > PAGE_BYTES || size != encodedSize(row))
            throw access.unreadable(field);
        return size;
    }

    // Even after withdrawal the receipt must agree with that image and all remaining owners.
    private boolean matchesCountedTotal(ClientSession session, MongoDatabase database,
            Document state, Document receipt) {
        if (checkPeer == null) return true;
        var image = receipt.get("row", Binary.class);
        var value = receipt.getString("value");
        long remaining = receipt.getLong("desired");
        var group = new Document("run", state.get("_id")).append("value", value).append("active", true);
        try (var rows = CACHE_JOIN_RESULTS.on(database).find(session, group).batchSize(1).iterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                if (!validOwner(row, state, state.get("_id")) || row.getLong("count") > remaining
                        || row.getBoolean("keyed") || !sameCountedRow(image, row)) return false;
                remaining -= row.getLong("count");
            }
        }
        return remaining == 0;
    }

    // Settlement changes this one key atomically with the last receipt. Restarting
    // the open fact can change the attempt without changing that contribution.
    private static boolean matchesContribution(ClientSession session, MongoDatabase database,
            Document state, Document receipt) {
        var id = new Document("run", state.get("_id")).append("fact", receipt.get("fact"))
                .append("value", receipt.get("value"));
        var live = CACHE_JOIN_RESULTS.on(database).find(session, new Document("_id", id)).first();
        if (receipt.getLong("count") == 0) return live == null;
        return live != null && Integer.valueOf(1).equals(live.get("version")) && Boolean.TRUE.equals(live.get("active"))
                && id.get("run").equals(live.get("run")) && receipt.get("fact").equals(live.get("fact"))
                && receipt.get("value").equals(live.get("value")) && receipt.get("row").equals(live.get("row"))
                && receipt.get("count").equals(live.get("count")) && receipt.get("keyed").equals(live.get("keyed"))
                && receipt.get("batch").equals(live.get("revision"))
                && validUuid(live.get("attempt")) && state.get("scan") instanceof Long scan && scan.equals(live.get("scan"));
    }

    private long priorDebit(ClientSession session, Document state, Document head, boolean remove) {
        long previous = head.getLong("fragment") - 1;
        if (previous == 0) return 0;
        var key = new Document("run", run).append("batch", head.get("batch")).append("fragment", previous);
        var receipt = remove ? replay.findOneAndDelete(session, key) : replay.find(session, key).first();
        if (!settledReceipt(receipt, state, head.getBoolean("keyed"))
                || !matchesContribution(session, access.database, state, receipt)
                || !remove && !matchesCountedTotal(session, access.database, state, receipt))
            throw access.unreadable("join-results");
        if (!remove) checkCountedIdentity(receipt);
        return reservation(receipt, "join-results");
    }

    private void checkCountedIdentity(Document receipt) {
        if (checkPeer != null) checkPeer.accept(receipt.getString("value"), receipt.get("row", Binary.class).getData());
    }

    private static boolean settledReceipt(Document receipt, Document state, boolean keyed) {
        return receipt != null && Integer.valueOf(1).equals(receipt.get("version"))
                && Boolean.TRUE.equals(receipt.get("settled")) && Boolean.TRUE.equals(receipt.get("target"))
                && state.getString("fact").equals(receipt.get("fact")) && Boolean.valueOf(keyed).equals(receipt.get("keyed"))
                && receipt.get("batch") instanceof Long && receipt.get("fragment") instanceof Long
                && receipt.get("value") instanceof String && receipt.get("row") instanceof Binary
                && validUuid(receipt.get("writer")) && validCounts(receipt, state, keyed);
    }

    private static boolean validCounts(Document row, Document state, boolean keyed) {
        // A withdrawal can leave a positive total from other facts, never a contribution of its own.
        return row.get("count") instanceof Long count && count >= 0 && (count == 0 || !deletion(state))
                && row.get("desired") instanceof Long desired && desired >= count
                && (!keyed || desired <= 1 && desired.equals(count));
    }

    // Count only the records in hand. The input and pending effect remain reserved
    // after this page of temporary copies is removed.
    private void checkReplayBudget(Document state, Document head, int items, long bytes, long priorBytes) {
        bytes = addCount(bytes, reservation(head, "join-results"));
        items++;
        if (state.get("input") instanceof Document input) {
            bytes = addCount(bytes, reservation(input, "join-recovery-input"));
            items++;
        }
        // The previous fragment remains charged until settlement removes it.
        if (head.getLong("fragment") > 1) {
            items++;
            bytes = addCount(bytes, priorBytes);
        }
        requireBudget(state, items, bytes, "join-results");
    }

    private void requireBudget(Document state, int items, long bytes, String field) {
        if (!validBudget(state, items, bytes)) throw access.unreadable(field);
    }

    private static boolean validBudget(Document state, int items, long bytes) {
        return state.get("bytes") instanceof Long budget && bytes <= budget && budget <= WINDOW_BYTES
                && state.get("items") instanceof Long slots && items <= slots && slots <= WINDOW_ITEMS;
    }

    private void requireCountIncrease(Document state, Document owner, long count) {
        // A later page in the same attempt adds at least one occurrence.
        if (sameAttempt(owner, state) && count <= owner.getLong("count"))
            throw access.unreadable("join-results");
    }

    // The serialized writer freezes the active group until settlement. Check the
    // retained total against that group before clearing any markers on takeover.
    private void checkCountedReplay(ClientSession session, Document state, Document head) {
        long others = head.getLong("desired") - head.getLong("count");
        long remaining = others;
        boolean foundOwner = false;
        var group = new Document("run", run).append("value", head.get("value")).append("active", true);
        try (var rows = results.find(session, group).batchSize(1).iterator()) {
            while (rows.hasNext()) {
                var row = checkedOwner(rows.next(), state);
                if (row.getBoolean("keyed") || !sameCountedRow(head.get("row", Binary.class), row))
                    throw access.unreadable("join-results");
                if (head.get("fact").equals(row.get("fact"))) {
                    requireCountIncrease(state, row, head.getLong("count"));
                    // A receipt confirms the proposed total. The prior total must still fit.
                    addCount(others, row.getLong("count"));
                    foundOwner = true;
                } else {
                    remaining -= row.getLong("count");
                    if (remaining < 0) throw access.unreadable("join-results");
                }
            }
        }
        if (remaining != 0) throw access.unreadable("join-results");
        if (!foundOwner) {
            // A prior contribution hidden by a damaged active flag would be overwritten
            // on settlement. Only an absent immutable id permits a first delivery.
            var id = new Document("run", run).append("fact", head.get("fact")).append("value", head.get("value"));
            if (head.getLong("count") == 0L || results.find(session, new Document("_id", id)).first() != null)
                throw access.unreadable("join-results");
        }
    }

    private record PeerPage(Document state, java.util.List<Document> live, java.util.List<Object> temporary, long bytes) {}

    /** Rebuild the comparison group after retirement. Tagged contributions outlive the operation. */
    public void clearPeers(String operation) {
        PeerPage page;
        boolean first = true;
        do {
            boolean validate = first;
            first = false;
            page = update((session, state) -> {
                var head = intent(session, state, operation);
                if (validate) {
                    if (requiresStage(state, head)) {
                        var id = stagedId(head.getString("fact"), head.getString("value"));
                        checkStagedImage(state, head, results.find(session, new Document("_id", id)).first());
                    }
                    checkCountedReplay(session, state, head);
                }
                var group = new Document("run", run).append("peerOf", operation);
                // Stream only this operation's tagged images. Keep the page of identifiers
                // for the atomic update, but discard each binary immediately after checking it.
                var fields = new Document("size", 1).append("active", 1).append("value", 1)
                        .append("fact", 1).append("keyed", 1).append("version", 1)
                        .append("peerCount", 1).append("peerTotal", 1).append("revision", 1)
                        .append("run", 1).append("peerOf", 1).append("attempt", 1)
                        .append("count", 1).append("row", 1);
                var live = new java.util.ArrayList<Document>();
                var temporary = new java.util.ArrayList<Object>();
                long bytes = 0;
                try (var rows = results.find(session, group).projection(fields).limit(256).batchSize(4).iterator()) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        // Only a temporary copy owns a replay reservation. A missing flag cannot
                        // turn a settled contribution into a copy eligible for deletion.
                        if (!(checked(row).get("value") instanceof String value)
                                || !(row.get("count") instanceof Long count) || count < 1
                                || !(row.get("row") instanceof Binary image)) throw access.unreadable("join-results");
                        if (checkPeer != null) checkPeer.accept(value, image.getData());
                        var id = row.get("_id");
                        if (new Document("operation", operation).append("peer", value).equals(id)) {
                            // Project every field used by reserve. The counter is always an Int64.
                            if (row.containsKey("active")) throw access.unreadable("join-results");
                            temporary.add(id);
                            bytes = addCount(bytes, reservation(row, "join-results"));
                        } else {
                            if (!checkedOwner(row, state).getBoolean("active") || row.getBoolean("keyed")
                                    || !(row.get("peerTotal") instanceof Long total) || total < count
                                    || !(row.get("peerCount") instanceof Long seen) || seen < 1 || seen > total
                                    || !new Document("run", run).append("fact", row.get("fact")).append("value", value).equals(id))
                                throw access.unreadable("join-results");
                            live.add((Document) id);
                        }
                    }
                }
                checkReplayBudget(state, head, temporary.size(), bytes, priorDebit(session, state, head, false));
                var batch = new PeerPage(state, live, temporary, bytes);
                if (live.isEmpty()) clearPage(session, state, operation, batch);
                return batch;
            });
            if (!page.live().isEmpty()) verifyAndClear(operation, page);
        } while (page.live().size() + page.temporary().size() == 256);
    }

    // The outstanding intent freezes contributions. Stream each marked value outside
    // the write transaction and fence the same page again before clearing any tags.
    private void verifyAndClear(String operation, PeerPage page) {
        access.pointRead(() -> {
            for (var id : page.live()) {
                var group = new Document("run", run).append("value", id.get("value")).append("active", true);
                Binary image = null;
                long total = 0;
                long expected = 0;
                try (var rows = results.withReadPreference(com.mongodb.ReadPreference.primary())
                        .find(group).batchSize(16).iterator()) {
                    while (rows.hasNext()) {
                        var row = checkedOwner(rows.next(), page.state());
                        if (rows.available() == 0) access.requireObservationActive();
                        if (image == null) image = row.get("row", Binary.class);
                        if (row.getBoolean("keyed") || !sameCountedRow(image, row))
                            throw access.unreadable("join-results");
                        if (id.equals(row.get("_id"))) {
                            if (!operation.equals(row.get("peerOf")) || !(row.get("peerTotal") instanceof Long count))
                                throw access.unreadable("join-results");
                            expected = count;
                        } else if (row.containsKey("peerOf")) throw access.unreadable("join-results");
                        total = addCount(total, row.getLong("count"));
                    }
                }
                if (expected == 0 || total != expected) throw access.unreadable("join-results");
            }
            return null;
        });
        update((session, state) -> {
            if (!page.state().equals(state)) throw refused();
            intent(session, state, operation);
            clearPage(session, state, operation, page);
            return null;
        });
    }

    private void clearPage(ClientSession session, Document state, String operation, PeerPage page) {
        var group = new Document("run", run).append("peerOf", operation);
        if (!page.live().isEmpty()) {
            var marked = new Document(group).append("active", true).append("_id", new Document("$in", page.live()));
            if (results.updateMany(session, marked, removePeerMarker()).getMatchedCount() != page.live().size()) throw refused();
        }
        if (!page.temporary().isEmpty()) {
            var copies = group.append("active", new Document("$exists", false))
                    .append("_id", new Document("$in", page.temporary()));
            if (results.deleteMany(session, copies).getDeletedCount() != page.temporary().size()) throw refused();
            release(state, page.temporary().size(), page.bytes());
        }
    }

    public void peer(String operation, String identity, byte[] before, boolean verify) {
        if (!recordPeer(operation, identity, before, verify, false)) throw refused();
    }

    /** Distinct contributions may encode to an identical target row. A candidate that
     * has no occurrences left must yield to the next matching image in the same scan. */
    public boolean tryConfirmedPeer(String operation, Peer candidate, boolean verify) {
        return recordPeer(operation, candidate.identity(), candidate.before(), verify, true);
    }

    private boolean recordPeer(String operation, String identity, byte[] before, boolean verify, boolean confirmed) {
        return update((session, state) -> {
            intent(session, state, operation);
            var group = new Document("run", run).append("value", identity);
            var previous = results.find(session, new Document(group).append("peerOf", operation)).first();
            var bytes = new Binary(before);
            if (previous == null) {
                if (verify) return false;
                if (markContribution(session, group, bytes, state)) return true;
                if (confirmed) throw refused();
                var id = new Document("operation", operation).append("peer", identity);
                var peer = new Document("_id", id).append("run", run).append("version", 1).append("peerOf", operation)
                        .append("value", identity).append("row", bytes).append("count", 1L);
                reserve(session, state, peer);
                results.insertOne(session, peer);
            } else {
                if (!sameCountedRow(bytes, checked(previous))) throw refused();
                var key = new Document("_id", previous.get("_id"));
                boolean live = previous.getBoolean("active", false);
                if (confirmed && !live) throw refused();
                if (live && !verify && previous.getLong("peerCount") >= previous.getLong("peerTotal")) return false;
                String counter = live ? "peerCount" : "count";
                if (verify && previous.getLong(counter) == 1) {
                    if (live) results.updateOne(session, key, removePeerMarker());
                    else {
                        results.deleteOne(session, key);
                        release(state, 1, previous.getLong("size"));
                    }
                } else results.updateOne(session, key, new Document("$inc", new Document(counter, verify ? -1L : 1L)));
            }
            return true;
        });
    }

    // The exclusive writer cannot settle any other projection while this intent is outstanding.
    // One live row therefore suffices to represent every fact contributing this exact image.
    private boolean markContribution(ClientSession session, Document group, Binary image, Document state) {
        Object first = null;
        long total = 0;
        try (var rows = results.find(session, group.append("active", true)).batchSize(1).iterator()) {
            while (rows.hasNext()) {
                var row = checkedOwner(rows.next(), state);
                if (!sameCountedRow(image, row) || row.getBoolean("keyed") || row.containsKey("peerOf")) throw refused();
                if (first == null) first = row.get("_id");
                total = addCount(total, row.getLong("count"));
            }
        }
        if (first == null) return false;
        var marker = new Document("peerOf", state.get("pending")).append("peerCount", 1L).append("peerTotal", total);
        results.updateOne(session, new Document("_id", first), new Document("$set", marker));
        return true;
    }

    /** Never start deleting a physical group if the observed and contributed counts differ. */
    public void validatePeers(String operation) {
        access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            intent(session, state(session), operation);
            var mismatch = new Document("run", run).append("peerOf", operation).append("active", true)
                    .append("$expr", new Document("$ne", java.util.List.of("$peerTotal", "$peerCount")));
            if (results.find(session, mismatch).projection(new Document("_id", 1)).first() != null) throw refused();
            return null;
        });
    }

    public Optional<Peer> nextPeer(String operation, String after) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            intent(session, state(session), operation);
            var filter = new Document("run", run).append("peerOf", operation);
            if (after != null) filter.append("value", new Document("$gt", after));
            var row = results.find(session, filter).sort(new Document("value", 1)).first();
            return row == null ? Optional.empty() : Optional.of(new Peer(checked(row).getString("value"),
                    row.get("row", Binary.class).getData(),
                    row.getLong(row.getBoolean("active", false) ? "peerCount" : "count")));
        });
    }

    /** The old and proposed contributions stay fixed until the target and history both acknowledge. */
    public record History(byte[] row, long occurrences) {
        @Override public boolean equals(Object other) {
            return other instanceof History peer && Arrays.equals(row, peer.row)
                    && occurrences == peer.occurrences;
        }

        @Override public int hashCode() {
            return Objects.hash(occurrences, Arrays.hashCode(row));
        }

        @Override public String toString() {
            return "History[rowBytes=" + rowBytes(row) + ", occurrences=" + occurrences + "]";
        }
    }

    /** Append sinks insert the before-image for each removal, including a fact's last occurrence. */
    public History history(String operation, String factStream) {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var head = state(session);
            var intent = intent(session, head, operation);
            var id = new Document("run", run).append("fact", intent.get("fact")).append("value", intent.get("value"));
            var previous = results.find(session, new Document("_id", id)).first();
            var row = intent.get("row", Binary.class);
            long count = intent.getLong("count");
            var event = head.get("event", Document.class);
            boolean factUpdate = event != null && factStream.equals(event.get("stream"));
            if (previous != null && row.equals(checked(previous).get("row")) && (!factUpdate || count == 0))
                count = Math.abs(count - previous.getLong("count"));
            return new History(row.getData(), count);
        });
    }

    public void committed(String operation) {
        update((session, state) -> {
            var intent = intent(session, state, operation);
            if (results.find(session, new Document("run", run).append("peerOf", operation))
                    .projection(new Document("_id", 1)).first() != null) throw refused();
            intent.put("target", true);
            replay.replaceOne(session, new Document("_id", operation), intent);
            return null;
        });
    }

    public void settle(String operation) {
        update((session, state) -> {
            var intent = intent(session, state, operation);
            if (!intent.getBoolean("target")) throw refused();
            // The current fragment can replace the same key as its predecessor.
            long debit = priorDebit(session, state, intent, true);
            var id = new Document("run", run).append("fact", intent.get("fact")).append("value", intent.get("value"));
            var key = new Document("_id", id);
            if (intent.getLong("count") == 0L) results.deleteOne(session, key);
            else {
                var contribution = new Document("_id", id).append("version", 1).append("run", run)
                        .append("fact", intent.get("fact")).append("value", intent.get("value"))
                        .append("row", intent.get("row")).append("count", intent.get("count"))
                        .append("keyed", intent.get("keyed")).append("active", true)
                        .append("revision", intent.get("batch")).append("scan", state.get("scan"))
                        .append("attempt", state.get("attempt"));
                results.replaceOne(session, key, contribution, new com.mongodb.client.model.ReplaceOptions().upsert(true));
            }
            var candidate = results.findOneAndDelete(session,
                    new Document("_id", stagedId(intent.getString("fact"), intent.getString("value"))));
            // Legacy in-flight revisions have no page counters. Their unissued rows are discarded on restart.
            if (candidate != null && state.containsKey("candidateItems")) {
                int left = state.getInteger("candidateItems") - 1;
                if (left == 0) clearCandidateBudget(state);
                else {
                    state.put("candidateItems", left);
                    state.put("candidateBytes", state.getInteger("candidateBytes") - encodedSize(candidate));
                }
            }
            var owner = requireWriter(session);
            if (!operation.equals(owner.remove("pending"))) throw refused();
            saveOwner(session, owner);
            state.remove("pending");
            state.put("fragment", intent.getLong("fragment"));
            intent.put("settled", true);
            replay.replaceOne(session, new Document("_id", operation), intent);
            // Keep a single batch receipt until its outer prefix advances. All preceding fragments
            // have handed their complete retraction basis to the live contribution in this transaction.
            if (intent.getLong("fragment") > 1) {
                checkReplayBudget(state, intent, 0, 0, debit);
                release(state, 1, debit);
            }
            return null;
        });
    }

    /** Unvisited effects of this fact must be explicitly reconciled to zero before confirmation. */
    public Optional<Change> stale() {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            var state = state(session);
            if (!state.containsKey("fact")) throw refused();
            return Optional.ofNullable(stale(session, state)).map(row -> new Change(row.getString("fact"),
                    row.getString("value"), row.get("row", Binary.class).getData(), 0, row.getBoolean("keyed")));
        });
    }

    private Document stale(ClientSession session, Document state) {
        // Either copy of the owner can locate a contribution. Bound both index
        // scans to this fact before treating absence as a completed withdrawal.
        var owner = new Document("run", run).append("fact", state.get("fact"));
        var range = new Document("$gte", new Document(owner).append("value", new MinKey()))
                .append("$lte", new Document(owner).append("value", new MaxKey()));
        // The immutable id distinguishes a settled contribution from coverage and
        // staged rows even when the duplicated active flag is missing.
        var settled = new Document("_id", range).append("_id.value", new Document("$exists", true))
                .append("_id.staged", new Document("$exists", false));
        var filter = new Document("$or", java.util.List.of(owner.append("active", true), settled));
        // Only a settled replacement fragment can own rows in the current batch.
        // Compare whole values so an array containing the attempt cannot hide an old owner.
        if (!deletion(state) && fragment(state) > 0)
            filter.append("$expr", new Document("$or", java.util.List.of(
                    new Document("$ne", java.util.List.of("$attempt", state.get("attempt"))),
                    new Document("$ne", java.util.List.of("$revision", state.getLong("prefix") + 1)),
                    new Document("$ne", java.util.List.of(new Document("$type", "$revision"), "long")))));
        var row = results.find(session, filter).first();
        return row == null ? null : checkedOwner(row, state);
    }

    public Checkpoint confirmPrivate(String fact, boolean present) {
        return boundary((target, session, state) -> {
            if (!fact.equals(state.get("fact")) || state.containsKey("pending") || target.stale(session, state) != null
                    || target.candidate(session, state) != null)
                throw refused();
            // Even an unmatched inner row owns reverse references. A later full scan must be
            // able to retire that private row independently of the number of target effects.
            var marker = new Document("run", target.run).append("fact", fact).append("coverage", true);
            var key = new Document("_id", marker);
            if (present) {
                var value = new Document("version", 1).append("run", target.run).append("fact", fact)
                        .append("coverage", true).append("scan", state.getLong("scan"));
                var input = state.get("input", Document.class);
                var update = new Document("$set", value);
                if (input != null && input.containsKey("origin")) {
                    value.put("origin", input.get("origin"));
                    update.put("$unset", new Document("retryOrigin", ""));
                } else if (input != null && input.containsKey("retryOrigin")) {
                    // An update can be retried at its own position without creating a new incarnation.
                    value.put("retryOrigin", input.get("retryOrigin"));
                }
                target.results.updateOne(session, key, update,
                        new com.mongodb.client.model.UpdateOptions().upsert(true));
            } else target.results.deleteOne(session, key);
            if (state.remove("input") instanceof Document head) release(state, 1, head.getLong("size"));
            state.remove("fact");
            state.remove("attempt");
            state.put("prefix", state.getLong("prefix") + 1);
            state.put("fragment", 0L);
            return checkpoint(state);
        });
    }

    public Optional<String> unseen() {
        return access.metadataTransaction(CACHE_JOIN_RESULTS, false, session -> {
            requireWriter(session);
            return Optional.ofNullable(unseen(session, state(session))).map(row -> row.getString("fact"));
        });
    }

    private Document unseen(ClientSession session, Document state) {
        var row = results.find(session, new Document("run", run).append("coverage", true)
                .append("scan", new Document("$lt", state.get("scan"))))
                .first();
        return row == null ? null : checked(row);
    }

    public Checkpoint finishScan(long scan) {
        return boundary((target, session, state) -> {
            if (scan < 1 || scan != state.getLong("scan") || state.containsKey("fact")
                    || state.containsKey("pending") || target.unseen(session, state) != null) throw refused();
            state.put("complete", true);
            return checkpoint(state);
        });
    }

    private void requirePageSize(long size) {
        if (size > PAGE_BYTES) throw new TapstateException(IoError.DOCUMENT_TOO_LARGE,
                Map.of("id", access.scope.pipelineId()), null);
    }

    private void reserve(ClientSession session, Document state, Document row) {
        row.put("size", 0L);
        long size = encodedSize(row);
        requirePageSize(size);
        // Every mutation also writes the original Pipeline state fence. Concurrent targets
        // therefore retry on a fresh snapshot before spending the same generation's allowance.
        long otherItems = 0;
        long otherBytes = 0;
        var peers = new Document("_id.scope", run.get("scope")).append("_id", new Document("$ne", run));
        try (var cursor = progress.find(session, peers).projection(new Document("items", 1)
                .append("bytes", 1).append("version", 1)).batchSize(64).iterator()) {
            while (cursor.hasNext()) {
                var peer = checked(cursor.next());
                otherItems = Math.addExact(otherItems, peer.getLong("items"));
                otherBytes = Math.addExact(otherBytes, peer.getLong("bytes"));
            }
        }
        if (state.getLong("items") + otherItems >= WINDOW_ITEMS - 256
                || state.getLong("bytes") + otherBytes + size > WINDOW_BYTES - PAGE_BYTES)
            reclaim(session, state, 256);
        if (state.getLong("items") + otherItems >= WINDOW_ITEMS
                || state.getLong("bytes") + otherBytes + size > WINDOW_BYTES)
            throw new TapstateException(IoError.JOIN_STAGING_CAPACITY, Map.of("pipeline", access.scope.pipelineId()), null);
        row.put("size", size);
        state.put("items", state.getLong("items") + 1);
        state.put("bytes", state.getLong("bytes") + size);
    }

    private static void release(Document state, long items, long bytes) {
        state.put("items", state.getLong("items") - items);
        state.put("bytes", state.getLong("bytes") - bytes);
    }

    public long reclaim() {
        return update((session, state) -> {
            reclaim(session, state, 256);
            return state.getLong("items");
        });
    }

    public boolean reclaimPage() {
        return update((session, state) -> reclaim(session, state, 256) == 256);
    }

    private long reclaim(ClientSession session, Document state, int limit) {
        var eligible = new Document("run", run).append("settled", true)
                .append("batch", new Document("$lte", state.getLong("prefix")));
        var retired = replay.find(session, eligible).projection(new Document("size", 1)).limit(limit)
                .into(new java.util.ArrayList<>());
        if (retired.isEmpty()) return 0;
        var ids = retired.stream().map(row -> row.get("_id")).toList();
        long removed = replay.deleteMany(session, eligible.append("_id", new Document("$in", ids))).getDeletedCount();
        if (removed != ids.size()) throw refused();
        release(state, removed, retired.stream().mapToLong(row -> row.getLong("size")).sum());
        return removed;
    }

    private Document intent(ClientSession session, Document state, String operation) {
        if (!operation.equals(state.get("pending"))) throw refused();
        var row = checked(replay.find(session, new Document("_id", operation).append("run", run)).first());
        if (!(row.get("target") instanceof Boolean) || !(row.get("settled") instanceof Boolean)
                || !(row.get("fact") instanceof String fact) || !fact.equals(state.get("fact"))
                || !(row.get("value") instanceof String)
                || !(row.get("batch") instanceof Long) || !(row.get("fragment") instanceof Long)
                || !(row.get("row") instanceof Binary) || !(row.get("keyed") instanceof Boolean keyed)
                || countedIdentity != null && keyed || checkReplacement != null && !keyed
                || !validCounts(row, state, keyed)) throw access.unreadable("join-results");
        requireUuid(row, "writer");
        if (row.getBoolean("settled")
                || row.getLong("batch") != state.getLong("prefix") + 1
                || row.getLong("fragment") != fragment(state) + 1) throw refused();
        return row;
    }

    private static Effect effect(Document row) {
        return new Effect(row.getString("_id"), row.getString("fact"), row.getString("value"),
                row.get("row", Binary.class).getData(), row.getLong("desired"), row.getBoolean("keyed"));
    }

    private Checkpoint checkpoint(Document state) {
        checked(state);
        return new Checkpoint(state.getLong("prefix"), state.getLong("scan"), state.getString("fact"),
                state.getBoolean("complete"));
    }

    private static boolean settled(ClientSession session, com.mongodb.client.MongoDatabase database, Document owner) {
        if (owner.containsKey("pending")) return false;
        var state = CACHE_JOIN_PROGRESS.on(database).find(session, new Document("_id", owner.get("run"))).first();
        if (state == null) return !owner.containsKey("writer") && owner.getLong("revision") == 0;
        return Integer.valueOf(1).equals(state.get("version")) && !state.containsKey("pending")
                && !state.containsKey("event") && !state.containsKey("fact");
    }

    /** Called inside the same CACHE transaction that fences this generation. */
    static void retirement(ClientSession session, com.mongodb.client.MongoDatabase database,
            io.tapstate.spi.store.PipelineIntentScope scope, Function<String, java.security.PublicKey> trust,
            boolean release) {
        var owners = CACHE_JOIN_TARGET_OWNERS.on(database);
        var filter = new Document("run.scope", MongoPipelinePreparationFacts.scope(scope));
        var id = scope.pipelineId();
        try (var rows = owners.find(session, filter).iterator()) {
            while (rows.hasNext()) {
                var owner = rows.next();
                if (!(owner.get("application") instanceof Document app)
                        || !(app.get("withdrawnAt") instanceof Long accepted)
                        || !(app.get("signature") instanceof Binary signature)
                        || !(app.get("contract") instanceof String contract) || !contract.startsWith("retire/")
                        || !(app.get("principal") instanceof String principal) || trust == null
                        || !Integer.valueOf(1).equals(owner.get("version")) || !settled(session, database, owner))
                    throw new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", id), null);
                var run = owner.get("run", Document.class);
                var challenge = new Challenge(owner.getString("_id"), app.getString("writer"),
                        owner.getString("writer"), owner.getLong("revision"), null);
                var receipt = new JoinTargetAllocation.Receipt(app.getString("allocation"), app.getLong("until"),
                        signature.getData());
                var authority = new JoinTargetAllocation(trust.apply(id), principal);
                if (!challenge.destination().equals(run.get("destination"))
                        || owner.containsKey("allocation") && !receipt.allocation().equals(owner.get("allocation"))
                        || !authority.verifiesAt(scope, run.getString("step"), challenge, contract, receipt, accepted))
                    throw new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", id), null);
                if (release && owners.deleteOne(session, new Document("_id", challenge.destination())
                        .append("run", run).append("revision", challenge.revision()).append("application", app))
                        .getDeletedCount() != 1) throw MongoCachePipelineAccess.claimFenced();
            }
        }
    }

    private Document owner(ClientSession session) {
        var owner = owners.find(session, new Document("_id", destination)).first();
        if (owner != null && !run.equals(checked(owner).get("run"))) throw refused();
        return owner;
    }

    private Document requireWriter(ClientSession session) {
        var owner = owner(session);
        if (owner == null || writer == null || owner.containsKey("application")
                || !writer.equals(owner.get("writer"))) throw refused();
        return owner;
    }

    private void saveOwner(ClientSession session, Document owner) {
        var previous = owner.getLong("revision");
        owner.put("revision", previous + 1);
        if (owners.replaceOne(session, new Document("_id", destination).append("revision", previous), owner)
                .getMatchedCount() != 1) throw refused();
    }

    private Document state(ClientSession session) {
        var state = checked(progress.find(session, new Document("_id", run)).first());
        if (state.containsKey("fact")) attempt(state);
        return state;
    }

    private long fragment(Document state) {
        if (!(state.get("fragment") instanceof Long fragment) || fragment < 0 || fragment == Long.MAX_VALUE)
            throw access.unreadable("join-results");
        return fragment;
    }

    private static boolean deletion(Document state) {
        return state.get("input") instanceof Document input
                && input.get("image") instanceof Binary image && image.length() == 0;
    }

    private String attempt(Document record) {
        return requireUuid(record, "attempt");
    }

    private String requireUuid(Document record, String field) {
        if (validUuid(record.get(field))) return record.getString(field);
        throw access.unreadable("join-results");
    }

    private static boolean validUuid(Object candidate) {
        try {
            return candidate instanceof String value && UUID.fromString(value).toString().equals(value);
        } catch (IllegalArgumentException invalid) {
            // The parser message can include the stored value.
            return false;
        }
    }

    private boolean sameAttempt(Document row, Document state) {
        return attempt(state).equals(attempt(row));
    }

    private Document checkedOwner(Document row, Document state) {
        if (!validOwner(row, state, run)) throw access.unreadable("join-results");
        return row;
    }

    private static boolean validOwner(Document row, Document state, Object run) {
        if (!validContribution(row, run) || !validUuid(row.get("attempt")) || !validUuid(state.get("attempt"))
                || !(row.get("revision") instanceof Long revision)) return false;
        // Only earlier fragments of a replacement can have created a live owner in this batch.
        long batch = state.getLong("prefix") + 1;
        if (revision == batch) return state.get("fragment") instanceof Long fragment && fragment > 0
                && fragment < Long.MAX_VALUE && !deletion(state) && row.get("fact").equals(state.get("fact"));
        return revision > 0 && revision < batch && !state.get("attempt").equals(row.get("attempt"));
    }

    private Document checkedContribution(Document row) {
        if (!validContribution(row, run)) throw access.unreadable("join-results");
        return row;
    }

    private static boolean validContribution(Document row, Object run) {
        return row != null && Integer.valueOf(1).equals(row.get("version"))
                && row.get("_id") instanceof Document id && run.equals(id.get("run")) && run.equals(row.get("run"))
                && row.get("fact") instanceof String fact && fact.equals(id.get("fact"))
                && row.get("value") instanceof String value && value.equals(id.get("value"))
                && row.get("active") instanceof Boolean active
                && (active ? !id.containsKey("staged") : Boolean.TRUE.equals(id.get("staged")))
                && row.get("row") instanceof Binary && row.get("keyed") instanceof Boolean keyed
                && row.get("count") instanceof Long count && count > 0 && (!keyed || count == 1);
    }

    private Document checked(Document row) {
        if (row == null || !Integer.valueOf(1).equals(row.get("version"))) throw access.unreadable("join-results");
        return row;
    }

    private <T> T update(java.util.function.BiFunction<ClientSession, Document, T> action) {
        return write(session -> {
            requireWriter(session);
            var state = state(session);
            var value = action.apply(session, state);
            progress.replaceOne(session, new Document("_id", run), state);
            return value;
        });
    }

    private <T> T write(Function<ClientSession, T> action) {
        return access.metadataTransaction(CACHE_JOIN_PROGRESS, true, action);
    }

    private TapstateException keyConflict() {
        return new TapstateException(IoError.JOIN_RESULT_KEY_CONFLICT, Map.of("pipeline", access.scope.pipelineId()), null);
    }

    private TapstateException refused() {
        return new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", access.scope.pipelineId()), null);
    }
}
