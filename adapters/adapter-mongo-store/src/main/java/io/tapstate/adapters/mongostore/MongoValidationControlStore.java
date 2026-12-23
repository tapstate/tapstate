package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import io.tapstate.spi.store.ValidationReportAdmission;
import org.bson.Document;
import org.bson.BsonBinaryWriter;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Function;
import static io.tapstate.adapters.mongostore.MongoValidationTerminalFields.REPORTLESS_DRAINED_AT;
import static io.tapstate.adapters.mongostore.MongoValidationTerminalFields.RETIRED;

/** CACHE-only validation control. Normal operations require an original jointly prepared claim/control. */
final class MongoValidationControlStore implements ValidationControlStore,ValidationRunHistory {
    static final int MAX_ACTIVE_RUNS = 128;
    private static final String HANDOFF_REQUIRED = "successHandoffRequired";
    static final long MAX_RETAINED_RUNS = 4096;
    private static final int MAX_CONTROL_BYTES = 1024 * 1024;
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).readPreference(ReadPreference.primary()).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    private final Runnable requireActive;
    private final MongoCollection<Document> rows;
    private final MongoValidationPreparations.Authority validation;
    private final boolean manualRows;
    private final ValidationRunIdentity operatorStart;

    MongoValidationControlStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope, Runnable requireActive) {
        this(client, database, scope, requireActive, null);
    }

    MongoValidationControlStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope, Runnable requireActive,
            MongoValidationPreparations.Authority validation) {
        this(client, database, scope, requireActive, validation, false, null);
    }

    private MongoValidationControlStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope,
            Runnable requireActive, MongoValidationPreparations.Authority validation, boolean manualRows,
            ValidationRunIdentity operatorStart) {
        this.operatorStart = operatorStart;
        this.manualRows = manualRows;
        this.client = Objects.requireNonNull(client); this.database = Objects.requireNonNull(database);
        this.scope = Objects.requireNonNull(scope); this.requireActive = Objects.requireNonNull(requireActive);
        rows = SystemCollections.VALIDATION_RUNS.on(database);
        this.validation = validation;
    }

    MongoValidationControlStore forManualRows(ValidationRunIdentity original) {
        if (validation == null || validation.closing() || validation.manualCount()) throw fenced();
        return new MongoValidationControlStore(client, database, scope, requireActive, validation, true, original);
    }

    private boolean manualRowStart(Run run) {
        return manualRows && run.snapshot() != null && run.snapshot().mode() == ValidationMode.FULL
                && run.snapshot().method() == ValidationMethod.FULL_COLUMN
                && (operatorStart == null ? !run.snapshot().task().hasOperatorBindings()
                : operatorStart.equals(run.identity()) && run.snapshot().task().hasOperatorBindings());
    }

    @Override public Join join(Run run) { return join(run, ValidationRunState.STARTING); }

    @Override public java.util.Optional<Join> joinRunning(Run run) {
        Objects.requireNonNull(run);
        if (validation == null || run.snapshot() == null || run.snapshot().method() != io.tapstate.core.validation.ValidationMethod.COUNT)
            return java.util.Optional.empty();
        return java.util.Optional.of(join(run, ValidationRunState.RUNNING));
    }

    private Join join(Run run, ValidationRunState initialState) {
        Objects.requireNonNull(run);
        // The original BORN check includes the CONFIG preparation and binding checks.
        boolean manualCount = initialState == ValidationRunState.RUNNING && validation != null && validation.manualCount();
        boolean manualDirect = manualRowStart(run) && initialState == ValidationRunState.STARTING;
        var handoffRequired = new boolean[1];
        Runnable configFence = manualDirect ? () -> handoffRequired[0] = validation.requireDirectStart(run, false)
                : manualCount ? () -> handoffRequired[0] = requireJoinAdmission(run, initialState) : null;
        if (configFence == null) handoffRequired[0] = requireJoinAdmission(run, initialState);
        var joined = transaction(run.identity().owner(), true, configFence, (session, preparedControl) -> {
            var control = configFence != null ? preparedControl : control(session, run.identity().owner().pipelineId());
            var existing = row(session, run);
            if (existing != null) {
                if (existing.getBoolean("retired") || state(existing).terminal() || control.getBoolean("closed")) return Join.GENERATION_CLOSED;
                return current(control, run) && slot(control, run)
                        && (initialState == ValidationRunState.STARTING || state(existing) == initialState)
                        ? Join.ALREADY_JOINED : Join.GENERATION_CLOSED;
            }
            var slots = slots(control); String key = slotKey(run.identity());
            if (slots.containsKey(key)) {
                var occupied = rows.find(session, new Document("_id", slots.get(key, Document.class))).first();
                if (occupied == null) throw unreadable("missing-slot-run");
                return Join.MODE_BUSY;
            }
            if (slots.isEmpty() && control.getBoolean("closed")) {
                long previous = control.getLong("countingGeneration");
                if (previous == Long.MAX_VALUE || run.countingGeneration() != previous + 1) return Join.GENERATION_CLOSED;
                var prior = control.get("owner", Document.class);
                if (prior != null) {
                    var old = owner(prior, run.identity().owner().pipelineId());
                    if (run.identity().owner().claimGeneration() < old.claimGeneration()
                            || run.identity().owner().executionGeneration() <= old.executionGeneration()) return Join.GENERATION_CLOSED;
                }
                control.put("owner", WorkloadClaimDocuments.stored(run.fence()));
                control.put("countingGeneration", run.countingGeneration()); control.put("closed", false); control.put("problemLimit", false);
            }
            if (!current(control, run) || control.getBoolean("closed")) return Join.GENERATION_CLOSED;
            if (slots.size() == MAX_ACTIVE_RUNS || control.getLong("retainedRuns") == MAX_RETAINED_RUNS) throw limit();
            slots.put(key, runId(run)); control.put("retainedRuns", control.getLong("retainedRuns") + 1);
            var record = record(run, initialState, false);
            if (handoffRequired[0]) record.put(HANDOFF_REQUIRED, true);
            if (manualCount) writeCountJoin(session, control, record);
            else {
                writeControl(session, control);
                rows.insertOne(session, record);
            }
            return Join.JOINED;
        });
        if (configFence == null) requireJoinAdmission(run, initialState);
        return joined;
    }

    private boolean requireJoinAdmission(Run run, ValidationRunState initialState) {
        if (initialState == ValidationRunState.RUNNING) return validation.requireBornStart(run.admission());
        requireAdmission(run, false);
        return validation != null && validation.requireRunSnapshot(run.admission(), run.snapshot());
    }

    private Document record(Run run, ValidationRunState state, boolean retired) {
        var record = new Document("_id", runId(run)).append("formatVersion", validation == null ? 1 : run.snapshot() == null ? 2 : 3).append("scope", scope(scope))
                .append("identity", identity(run)).append("state", state.name()).append("retired", retired);
        if (validation != null) record.append("validationSubject", MongoValidationPreparationFacts.encode(validation.subject()));
        if (validation != null) record.append("admission", MongoValidationAdmissionStore.identity(run.admission()));
        if (run.snapshot() != null) {
            MongoValidationTaskCodec.requireWritable(run.snapshot().task(), database);
            record.append("specSnapshot", MongoValidationTaskCodec.run(run.snapshot()));
        }
        if(state.terminal())record.put("endedAt",java.time.Instant.now().toString());
        bounded(record, 512 * 1024); return record;
    }

    @Override public Mutation abandonClosedStart(Abandonment command) {
        Objects.requireNonNull(command); var run = command.run(); requireAdmission(run, true);
        var result = transaction(run.identity().owner(), false, session -> {
            var control = control(session, run.identity().owner().pipelineId()); var row = row(session, run, false);
            if (row == null) {
                if (control.getLong("retainedRuns") == MAX_RETAINED_RUNS) throw limit();
                if (!current(control, run)) {
                    long previous = control.getLong("countingGeneration");
                    if (!slots(control).isEmpty() || !control.getBoolean("closed") || previous == Long.MAX_VALUE || run.countingGeneration() != previous + 1) return Mutation.STALE;
                    var prior = control.get("owner", Document.class);
                    if (prior != null) {
                        var old = owner(prior, run.identity().owner().pipelineId());
                        if (run.identity().owner().claimGeneration() < old.claimGeneration() || run.identity().owner().executionGeneration() <= old.executionGeneration()) return Mutation.STALE;
                    }
                    control.put("owner", WorkloadClaimDocuments.stored(run.fence())); control.put("countingGeneration", run.countingGeneration());
                    control.put("problemLimit", false);
                }
                rows.insertOne(session, record(run, command.terminal(), true));
                control.put("retainedRuns", control.getLong("retainedRuns") + 1); writeControl(session, control); return Mutation.APPLIED;
            }
            if (row.getBoolean("retired")) return Mutation.ALREADY_APPLIED;
            if (!current(control, run) || !slot(control, run)) return Mutation.STALE;
            var terminal = state(row).terminal() ? state(row) : command.terminal();
            updateRun(session, run, row, terminalValues(row, terminal).append("retired", true));
            removeSlot(control, run); writeControl(session, control); return Mutation.APPLIED;
        });
        requireAdmission(run, true); return result;
    }

    @Override public Snapshot snapshot(ValidationOwner authority) {
        Objects.requireNonNull(authority);
        return transaction(authority, false, session -> {
            var control = control(session, authority.pipelineId()); var active = new ArrayList<Status>();
            for (var id : slots(control).values()) {
                var row = rows.find(session, new Document("_id", id)).projection(controlHeader()).first(); if (row == null) throw unreadable("missing-slot-run");
                var run = decodeRun(row); requireRow(row, run, false);
                if (!current(control, run) || row.getBoolean("retired")) throw unreadable("slot-owner");
                active.add(new Status(run, state(row), false, endedAt(row),stopReason(row)));
            }
            var ledger = control.get("owner", Document.class);
            return new Snapshot(authority, ledger == null ? null : owner(ledger, authority.pipelineId()), control.getLong("countingGeneration"),
                    control.getBoolean("closed"), control.getBoolean("problemLimit"), control.getLong("retainedRuns"), active);
        });
    }

    @Override public Optional<Status> read(ValidationOwner authority, Run original) {
        Objects.requireNonNull(authority); Objects.requireNonNull(original);
        if (!authority.clusterId().equals(original.identity().owner().clusterId()) || !authority.pipelineId().equals(original.identity().owner().pipelineId())) throw fenced();
        return transaction(authority, false, session -> {
            control(session, authority.pipelineId()); var row = row(session, original);
            return row == null ? Optional.empty() : Optional.of(status(row, decodeRun(row)));
        });
    }

    private static Status status(Document row, Run run) {
        return new Status(run, state(row), row.getBoolean(RETIRED), endedAt(row), stopReason(row));
    }

    @Override public Mutation recordReportlessDrain(Status known, java.time.Instant drainedAt) {
        Objects.requireNonNull(drainedAt);
        var original = known.run();
        if (validation == null || !eligibleForDrain(known) || !validation.closedWithoutReport(original.admission()))
            return Mutation.STALE;
        return transaction(original.identity().owner(), false, session -> {
            var stored = row(session, original);
            if (stored == null || !status(stored, original).equals(known)) return Mutation.STALE;
            if (hasReportlessDrain(stored)) return Mutation.ALREADY_APPLIED;
            var value = drainedAt.toString();
            bounded(new Document(stored).append(REPORTLESS_DRAINED_AT, value), 512 * 1024);
            updateRun(session, original, stored, new Document(REPORTLESS_DRAINED_AT, value));
            return Mutation.APPLIED;
        });
    }

    private static boolean eligibleForDrain(Status known) {
        return known.retired() && known.endedAt() != null && known.run().snapshot() != null
                && ValidationReports.supportsDrain(known.state(), known.run().identity().mode());
    }

    @Override public boolean reportlessDrained(WorkloadClaimFence node, ValidationReportAdmission.Start start) {
        return readHistory(node, start.task().pipelineId(), session -> {
            var stored = rows.find(session, new Document("_id", runId(start.run()))).first();
            if (stored == null || !hasReportlessDrain(stored)) return false;
            var run = decodeRun(stored);
            requireRow(stored, run);
            return start.equals(run.admission()) && eligibleForDrain(status(stored, run));
        });
    }

    private static boolean hasReportlessDrain(Document row) {
        if (!row.containsKey(REPORTLESS_DRAINED_AT)) return false;
        if (!(row.get(REPORTLESS_DRAINED_AT) instanceof String value)) throw unreadable(REPORTLESS_DRAINED_AT);
        try {
            java.time.Instant.parse(value);
            return true;
        } catch (java.time.DateTimeException invalid) {
            throw unreadable(REPORTLESS_DRAINED_AT);
        }
    }

    // A single bounded snapshot can prove an entirely settled history. Mixed specs,
    // unretired controls and histories requiring cleanup use the ordinary reconciler.
    Optional<List<Status>> settledFull(WorkloadClaimFence node, ValidationReportAdmission.Task task,
                                      ValidationRunSpec spec, int keep) {
        if (!scope.clusterId().equals(task.clusterId())) throw fenced();
        return readHistory(node, task.pipelineId(), session -> {
            var filter = new Document("_id.kind", "run").append("_id.clusterId", scope.clusterId())
                    .append("_id.pipelineId", task.pipelineId()).append("_id.taskId", task.taskId())
                    .append("_id.mode", ValidationMode.FULL.name()).append("admission.taskGeneration", task.generation().toString());
            var expected = MongoValidationTaskCodec.run(spec);
            var result = new ArrayList<Status>();
            try (var cursor = rows.find(session, filter).projection(controlHeader().append("specSnapshot", 1))
                    .limit(keep + 1).batchSize(4).iterator()) {
                while (cursor.hasNext()) {
                    if (result.size() == keep) return Optional.empty();
                    var row = cursor.next();
                    if (!expected.equals(row.remove("specSnapshot"))) return Optional.empty();
                    bounded(row, 32 * 1024);
                    var run = decodeRun(row);
                    requireRow(row, run, false);
                    if (!run.admission().task().equals(task) || !Boolean.TRUE.equals(row.get("retired"))
                            || state(row) != ValidationRunState.COMPLETED || endedAt(row) == null || stopReason(row) != null)
                        return Optional.empty();
                    new ValidationReportAdmission.Open(run.admission(), spec);
                    result.add(new Status(run, state(row), true, endedAt(row), null));
                }
            }
            return Optional.of(List.copyOf(result));
        });
    }

    @Override public Terminals terminals(WorkloadClaimFence node,Selection selection){
        Objects.requireNonNull(selection);if(!scope.clusterId().equals(selection.task().clusterId()))throw fenced();
        return readHistory(node,selection.task().pipelineId(),session->{
            var order=Comparator.comparing(Status::endedAt,Comparator.reverseOrder()).thenComparing(status->status.run().identity().runId());
            var recent=new PriorityQueue<Status>(order.reversed());var oldest=new PriorityQueue<Status>(order);
            long known=0,unknown=0,unsettled=0;
            var filter=new Document("_id.kind","run").append("_id.clusterId",scope.clusterId()).append("_id.pipelineId",selection.task().pipelineId())
                    .append("_id.taskId",selection.task().taskId()).append("_id.mode",selection.mode().name())
                    .append("admission.taskGeneration",selection.task().generation().toString());
            try(var cursor=rows.find(session,filter).projection(controlHeader()).limit((int)MAX_RETAINED_RUNS+1).iterator()){
                long seen=0;
                while(cursor.hasNext()){
                    if(++seen>MAX_RETAINED_RUNS)throw limit();var row=cursor.next();bounded(row,32*1024);
                    var run=decodeRun(row);requireRow(row,run,false);
                    if(run.admission()==null||!run.admission().task().equals(selection.task())||run.identity().mode()!=selection.mode())throw unreadable("history-scope");
                    var status=new Status(run,state(row),row.getBoolean("retired"),endedAt(row),stopReason(row));
                    if(!status.retired()){unsettled++;continue;}
                    if(status.endedAt()==null){unknown++;continue;}
                    known++;recent.add(status);if(recent.size()>selection.recent())recent.remove();
                    oldest.add(status);if(oldest.size()>selection.oldest())oldest.remove();
                }
            }
            var newest=new ArrayList<>(recent);newest.sort(order);var first=new ArrayList<>(oldest);first.sort(order.reversed());
            return new Terminals(newest,first,known,unknown,unsettled);
        });
    }
    @Override public Optional<Status> terminal(WorkloadClaimFence node,Run original){
        Objects.requireNonNull(original);
        return readHistory(node,original.identity().owner().pipelineId(),session->{
            var row=row(session,original,true);if(row==null||!Boolean.TRUE.equals(row.getBoolean("retired")))return Optional.empty();
            return Optional.of(new Status(decodeRun(row),state(row),true,endedAt(row),stopReason(row)));
        });
    }
    @Override public boolean expired(WorkloadClaimFence node,Run original){
        Objects.requireNonNull(original);
        if(validation==null)return false;
        boolean absent=readHistory(node,original.identity().owner().pipelineId(),session->row(session,original,false)==null);
        return absent&&validation.closedWithoutReport(original.admission());
    }
    private <T>T readHistory(WorkloadClaimFence node,String pipeline,Function<ClientSession,T> action){
        Objects.requireNonNull(node);
        if(validation==null||!pipeline.equals(validation.pipelineId())||node.key().type()!=WorkloadClaimType.NODE_SESSION
                ||!scope.clusterId().equals(node.key().clusterId()))throw fenced();
        return MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            requireActive.run();validation.require(false);MongoValidationSchema.requireReady(database,false);
            try(var session=client.startSession()){
                var answer=session.withTransaction(()->{
                    MongoStructureFailureScope.beginCallback();
                    requireActive.run();requireReadingNode(session,node);
                    new MongoCacheBusinessIdentity(database,scope).requireAdmissionState(session);
                    var control=control(session,pipeline);
                    var key=ValidationClaims.key(scope.clusterId(),pipeline);
                    var claim=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,new Document("_id",MongoWorkloadClaimStore.id(key))).first();
                    requirePreparedClaim(session,database,claim,key,scope,validation.subject(),false);
                    long actual=rows.countDocuments(session,new Document("_id.kind","run").append("_id.clusterId",scope.clusterId()).append("_id.pipelineId",pipeline));
                    if(actual!=control.getLong("retainedRuns"))throw unreadable("history-retained-controls");
                    var result=action.apply(session);requireReadingNode(session,node);requireActive.run();return result;
                },TRANSACTION);
                validation.require(false);requireActive.run();return answer;
            }
        }));
    }
    private void requireReadingNode(ClientSession session,WorkloadClaimFence expected){
        var found=new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).inStrictSession(session).read(expected.key());
        if(found.isEmpty()||!found.orElseThrow().leased()||!WorkloadClaimFence.from(found.orElseThrow().claim()).equals(expected))throw fenced();
    }

    @Override public Mutation requestDelay(Delay change) { return changeDelay(change, false); }
    @Override public Mutation acknowledgeDelay(Delay change) { return changeDelay(change, true); }

    private Mutation changeDelay(Delay change, boolean acknowledge) {
        Objects.requireNonNull(change);
        if (validation == null) throw new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "control.nativeDelay"), null);
        if (!validation.savedDelay(change)) return Mutation.STALE;
        var run = change.run();
        var result = transaction(run.identity().owner(), true, session -> {
            var control = control(session, run.identity().owner().pipelineId());
            var row = rows.find(session, new Document("_id", runId(run))).first();
            if (row == null) return Mutation.STALE;
            requireRow(row, run, false);
            if (row.getBoolean("retired") || control.getBoolean("closed") || !current(control, run) || !slot(control, run)
                    || state(row) != ValidationRunState.RUNNING && (acknowledge || state(row) != ValidationRunState.STARTING)) return Mutation.STALE;
            var current = decodeDelays(row, run);
            if (acknowledge) {
                if (!sameDelay(current.requested(), change)) return Mutation.STALE;
                if (sameDelay(current.applied(), change)) return Mutation.ALREADY_APPLIED;
            } else if (current.requested() != null) {
                if (current.requested().schedulingRevision() > change.schedulingRevision()) return Mutation.STALE;
                if (current.requested().schedulingRevision() == change.schedulingRevision())
                    return sameDelay(current.requested(), change) ? Mutation.ALREADY_APPLIED : Mutation.STALE;
            }
            String field = acknowledge ? "delayApplied" : "delayRequested";
            var values = new Document(field, encodeDelay(change)); var next = new Document(row); next.putAll(values); bounded(next, 512 * 1024);
            writeControl(session, control); updateRun(session, run, row, values); return Mutation.APPLIED;
        });
        // CONFIG may change after the CACHE commit. Such a response is unknown for this original
        // operation, never an acknowledgment that the runtime still uses the latest saved value.
        if (result != Mutation.STALE && !validation.savedDelay(change)) throw unreadable("delay-saved-changed");
        return result;
    }

    @Override public Delays delays(ValidationOwner authority, Run original) {
        Objects.requireNonNull(authority); Objects.requireNonNull(original);
        if (!authority.clusterId().equals(original.identity().owner().clusterId()) || !authority.pipelineId().equals(original.identity().owner().pipelineId())) throw fenced();
        return transaction(authority, false, session -> {
            control(session, authority.pipelineId()); var row = row(session, original, false);
            if (row == null) throw unreadable("delay-original-run");
            return decodeDelays(row, new Run(original.identity(), original.countingGeneration(), original.admission()));
        });
    }

    private static boolean sameDelay(Delay one, Delay two) {
        return one != null && one.schedulingRevision() == two.schedulingRevision() && one.commandId().equals(two.commandId())
                && one.firstCheckDelayMillis() == two.firstCheckDelayMillis();
    }
    private static Document encodeDelay(Delay change) {
        return new Document("formatVersion", 1).append("schedulingRevision", change.schedulingRevision())
                .append("commandId", change.commandId().toString()).append("firstCheckDelayMillis", change.firstCheckDelayMillis());
    }
    private static Delays decodeDelays(Document row, Run run) {
        try { return new Delays(decodeDelay(row, "delayRequested", run), decodeDelay(row, "delayApplied", run)); }
        catch (NullPointerException | ClassCastException | IllegalArgumentException | TapstateException invalid) { throw unreadable("delay-facts"); }
    }
    private static Delay decodeDelay(Document row, String field, Run run) {
        if (!row.containsKey(field)) return null;
        var value = row.get(field, Document.class);
        if (!value.keySet().equals(Set.of("formatVersion", "schedulingRevision", "commandId", "firstCheckDelayMillis"))
                || !Integer.valueOf(1).equals(value.get("formatVersion"))) throw unreadable("delay-facts");
        return new Delay(run, value.getLong("schedulingRevision"), MongoValidationTaskCodec.uuid(value, "commandId"), value.getLong("firstCheckDelayMillis"));
    }

    @Override public Mutation transition(Transition command) {
        Objects.requireNonNull(command); var run = command.run();
        boolean starting = command.next() == ValidationRunState.RUNNING;
        Runnable configFence = starting && manualRowStart(run) ? () -> validation.requireDirectStart(run, true) : null;
        if (configFence == null) requireTransitionAdmission(command);
        var changed = transaction(run.identity().owner(), starting, configFence, (session, preparedControl) -> {
            var control = configFence != null ? preparedControl : control(session, run.identity().owner().pipelineId());
            var row = row(session, run, starting);
            if (row == null || row.getBoolean("retired") || !current(control, run) || !slot(control, run)) return Mutation.STALE;
            var current = state(row);
            if (current == command.next()) return Mutation.ALREADY_APPLIED;
            if (current != command.expected()) return Mutation.STALE;
            writeControl(session, control);
            var values = terminalValues(row, command.next());
            if (command.manualStop() && MongoValidationTaskCodec.canWrite(database)) values.put("stopReason", StopReason.MANUAL.name());
            updateRun(session, run, row, values);
            return Mutation.APPLIED;
        });
        if (configFence == null) requireTransitionAdmission(command);
        return changed;
    }

    private void requireTransitionAdmission(Transition command) {
        if (command.next() == ValidationRunState.RUNNING) {
            if (validation != null) { validation.requireRunSnapshot(command.run().admission(), command.run().snapshot()); validation.requireBornStart(command.run().admission()); }
        } else if (command.next().terminal()) requireAdmission(command.run(), true);
    }

    @Override public Mutation latchProblemLimit(Run run) {
        Objects.requireNonNull(run);
        return transaction(run.identity().owner(), false, session -> {
            var control = control(session, run.identity().owner().pipelineId()); var target = row(session, run, false);
            if (target == null || target.getBoolean("retired") || !current(control, run) || !slot(control, run)) return Mutation.STALE;
            if (control.getBoolean("problemLimit")) return Mutation.ALREADY_APPLIED;
            if (state(target).terminal()) return Mutation.STALE;
            for (var id : slots(control).values()) {
                var held = rows.find(session, new Document("_id", id)).projection(controlHeader()).first();
                if (held == null) throw unreadable("missing-slot-run");
                var member = decodeRun(held); requireRow(held, member, false);
                if (!current(control, member) || held.getBoolean("retired")) throw unreadable("slot-owner");
                var state = state(held);
                if (state == ValidationRunState.STARTING || state == ValidationRunState.RUNNING) {
                    var values = new Document("state", ValidationRunState.STOPPING.name());
                    if (MongoValidationTaskCodec.canWrite(database)) values.put("stopReason", StopReason.PROBLEM_LIMIT.name());
                    updateRun(session, member, held, values);
                }
            }
            control.put("problemLimit", true); control.put("closed", true); writeControl(session, control);
            return Mutation.APPLIED;
        });
    }

    @Override public Mutation retire(Retirement command) {
        Objects.requireNonNull(command); var run = command.run();
        requireAdmission(run, true);
        var retired = transaction(run.identity().owner(), false, session -> {
            var control = control(session, run.identity().owner().pipelineId()); var row = row(session, run, false);
            if (row == null || !current(control, run) || state(row) != command.terminal()) return Mutation.STALE;
            if (row.getBoolean("retired")) return Mutation.ALREADY_APPLIED;
            if (!slot(control, run)) throw unreadable("missing-retirement-slot");
            updateRun(session, run, row, new Document("retired", true)); removeSlot(control, run); writeControl(session, control);
            return Mutation.APPLIED;
        });
        requireAdmission(run, true); return retired;
    }

    /** A CACHE observation is either a retired original, an irreversible absence, or still unknown. */
    record HandoffEvidence(ValidationRunState terminal, java.time.Instant endedAt, boolean fencedWithoutRun, boolean required) {
        private static final HandoffEvidence UNKNOWN = new HandoffEvidence(null, null, false, false);
        private static final HandoffEvidence FENCED = new HandoffEvidence(null, null, true, false);
    }

    static HandoffEvidence handoffEvidence(ClientSession session, MongoDatabase database, CacheBusinessScope scope,
            ValidationReportAdmission.Start original, boolean observeMissingFence) {
        if (!scope.clusterId().equals(original.task().clusterId()) || original.run().mode() != ValidationMode.FULL)
            throw fenced();
        var rows = SystemCollections.VALIDATION_RUNS.on(database);
        var id = runId(original.run());
        var row = rows.find(session, new Document("_id", id)).projection(controlHeader()).first();
        if (row != null) {
            if (!scope(scope).equals(row.get("scope")) || !id.equals(row.get("_id"))
                    || !original.equals(MongoValidationAdmissionStore.decodeIdentity(row.get("admission", Document.class)))
                    || !original.run().equals(decodeRun(row).identity()) || !(row.get("retired") instanceof Boolean retired))
                throw unreadable("handoff-original-run");
            if (!retired) return HandoffEvidence.UNKNOWN;
            var terminal = state(row);
            if (!terminal.terminal()) throw unreadable("handoff-retired-state");
            return new HandoffEvidence(terminal, endedAt(row), false, handoffRequired(row));
        }
        if (!observeMissingFence) return HandoffEvidence.UNKNOWN;

        // A later committed write to the claim serializes with original CACHE join attempts.
        // Mere lease expiration and unqualified absence cannot furnish this proof.
        var started = original.run().owner();
        var key = ValidationClaims.key(scope.clusterId(), started.pipelineId());
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var stored = claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
        if (stored != null) {
            var current = new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(stored);
            if (!key.equals(current.key())) throw unreadable("handoff-claim");
            if (current.claimGeneration() > started.claimGeneration()
                    || current.claimGeneration() == started.claimGeneration() && current.executionGeneration() > started.executionGeneration())
                return HandoffEvidence.FENCED;
        }
        var control = rows.find(session, new Document("_id", controlId(scope.clusterId(), started.pipelineId()))).first();
        if (control != null) {
            MongoValidationCachePreparations.validateRoot(control, scope, started.pipelineId());
            var outcome = MongoValidationCachePreparations.outcome(control);
            if (outcome == MongoValidationPreparationFacts.Outcome.RETIRED
                    || outcome == MongoValidationPreparationFacts.Outcome.CANCELLED) return HandoffEvidence.FENCED;
        }
        return HandoffEvidence.UNKNOWN;
    }

    static boolean releaseHandoffRequirement(ClientSession session,MongoDatabase database,CacheBusinessScope scope,
            ValidationReportAdmission.Start original,java.time.Instant completedAt){
        var rows=SystemCollections.VALIDATION_RUNS.on(database);
        var id=runId(original.run());
        var row=rows.find(session,new Document("_id",id)).projection(controlHeader()).first();
        // CONFIG already retains the exact immutable original retirement and both finished handoff legs.
        if(row==null)return true;
        var evidence=handoffEvidence(session,database,scope,original,false);
        if(evidence.terminal()!=ValidationRunState.COMPLETED||!completedAt.equals(evidence.endedAt()))
            throw unreadable("completed-handoff-retirement");
        if(!evidence.required())return true;
        var exact=new Document("_id",id).append("scope",row.get("scope")).append("identity",row.get("identity"))
                .append("admission",row.get("admission")).append("retired",true).append("state",row.get("state"))
                .append("endedAt",row.get("endedAt")).append(HANDOFF_REQUIRED,true);
        return rows.updateOne(session,exact,new Document("$unset",new Document(HANDOFF_REQUIRED,1))).getMatchedCount()==1;
    }

    @Override public Mutation expire(Expiration command){
        Objects.requireNonNull(command);var known=command.original();var original=known.run();
        // Recheck the current permission here even if a retention scan used an older snapshot.
        if (validation == null || !validation.closedWithoutReport(original.admission(), true)) return Mutation.STALE;
        boolean full = original.identity().mode() == ValidationMode.FULL;
        var evidence = full ? new MongoReadBudget(java.time.Duration.ofSeconds(5)).transaction(client, session -> {
            requireActive.run();
            new MongoCacheBusinessIdentity(database, scope).requireAdmissionState(session);
            return handoffEvidence(session, database, scope, original.admission(), false);
        }) : HandoffEvidence.UNKNOWN;
        if (evidence.terminal() != null) {
            if (evidence.terminal() != known.state() || !Objects.equals(evidence.endedAt(), known.endedAt())) return Mutation.STALE;
            validation.settleSuccessHandoff(original.admission(), scope, evidence);
        }
        var result = expireRetirement(command, full && evidence.terminal() == null);
        if (!validation.closedWithoutReport(original.admission())) throw fenced();
        return result;
    }

    private Mutation expireRetirement(Expiration command, boolean missingEvidence) {
        var known = command.original();
        var original = known.run();
        return transaction(command.authority(), false, session -> {
            var control=control(session,command.authority().pipelineId());var row=row(session,original,false);
            if(row==null)return Mutation.ALREADY_APPLIED;
            if (missingEvidence) return Mutation.STALE;
            if (!row.getBoolean(RETIRED) || state(row) != known.state() || !Objects.equals(endedAt(row), known.endedAt()))
                return Mutation.STALE;
            if(slots(control).containsValue(runId(original)))throw unreadable("expired-run-slot");
            long retained=control.getLong("retainedRuns");if(retained<1)throw unreadable("retained-run-count");
            var exact=new Document("_id",runId(original)).append("identity",row.get("identity")).append("admission",row.get("admission"))
                    .append("state",row.get("state")).append("retired",true).append("endedAt",row.get("endedAt"));
            if(rows.deleteOne(session,exact).getDeletedCount()!=1)throw unreadable("expired-run-fence");
            control.put("retainedRuns",retained-1);writeControl(session,control);return Mutation.APPLIED;
        });
    }

    @Override public Mutation terminateLostOwner(LostOwner command) {
        Objects.requireNonNull(command); var obsolete = command.obsolete();
        requireAdmission(obsolete, true);
        var retired = transaction(command.authority(), false, session -> {
            var control = control(session, command.authority().pipelineId()); var row = row(session, obsolete, false);
            if (row == null) return Mutation.STALE;
            if (row.getBoolean("retired")) return Mutation.ALREADY_APPLIED;
            if (!slot(control, obsolete) || !current(control, obsolete)) throw unreadable("obsolete-slot");
            var values = new Document("retired", true);
            if (!state(row).terminal()) values.putAll(terminalValues(row, ValidationRunState.FAILED));
            updateRun(session, obsolete, row, values); removeSlot(control, obsolete); writeControl(session, control);
            return Mutation.APPLIED;
        });
        requireAdmission(obsolete, true); return retired;
    }

    private void requireAdmission(Run run, boolean closed) {
        if (validation != null) validation.requireStart(run.admission(), closed);
    }

    private <T> T transaction(ValidationOwner owner, boolean admission, Function<ClientSession, T> work) {
        return transaction(owner, admission, null, (session, preparedControl) -> work.apply(session));
    }

    private <T> T transaction(ValidationOwner owner, boolean admission, Runnable configFence,
            java.util.function.BiFunction<ClientSession, Document, T> work) {
        if (!scope.clusterId().equals(owner.clusterId())) throw fenced();
        return MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            requireActive.run();
            requireValidationAuthority(owner, admission, configFence);
            try (var session = client.startSession()) {
                var committed = session.withTransaction(() -> {
                    MongoStructureFailureScope.beginCallback();
                    requireActive.run();
                    // Prove the latest live tenure before any read pins a snapshot. Every later domain
                    // and preparation check is in this transaction and rolls the witness back on failure.
                    var filter = WorkloadClaimDocuments.live(ValidationClaims.fence(owner));
                    if (validation == null) filter.append("validationPreparation.scope", scope(scope)).append("validationPreparation.pipelineId", owner.pipelineId());
                    else filter.append("validationPreparation.formatVersion", 2)
                            .append("validationPreparation.subject", MongoValidationPreparationFacts.encode(validation.subject()));
                    filter.append("contextExecutionGeneration", owner.executionGeneration()).append("executionClaimGeneration", owner.claimGeneration())
                            .append("executionNodeIds", List.of(owner.nodeId()))
                            .append("fencedValidationWrites", new Document("$gte", 0L).append("$lt", Long.MAX_VALUE));
                    var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
                    var increment = new Document("$inc", new Document("fencedValidationWrites", 1L));
                    Document claim;
                    if (configFence != null) {
                        claim = claims.findOneAndUpdate(session, filter, increment, new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
                        if (claim == null) throw fenced();
                    } else {
                        if (claims.updateOne(session, filter, increment).getMatchedCount() != 1) throw fenced();
                        claim = null;
                    }
                    var business = new MongoCacheBusinessIdentity(database, scope);
                    if (admission) business.admitMetadataWrite(session); else business.requireAdmissionState(session);
                    var key = ValidationClaims.key(scope.clusterId(), owner.pipelineId());
                    if (configFence == null) claim = claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
                    var preparedControl = preparedClaimControl(session, database, claim, key, scope,
                            validation == null ? null : validation.subject(), admission, configFence != null);
                    var decoded = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).inStrictSession(session).decodeStored(claim);
                    if (!ValidationClaims.owner(owner.pipelineId(), decoded).equals(owner)) throw fenced();
                    var result = work.apply(session, preparedControl); requireActive.run(); return result;
                }, TRANSACTION);
                requireValidationAuthority(owner, admission, configFence);
                return committed;
            }
        }));
    }

    private void requireValidationAuthority(ValidationOwner owner, boolean admission, Runnable configFence) {
        if (validation != null) {
            if (!validation.subject().pipelineId().equals(owner.pipelineId())) throw fenced();
            if (configFence == null) validation.require(admission);
            else configFence.run();
            MongoValidationSchema.requireReady(database, false);
        }
    }

    /** Only an existing controlled preparation may call this, in the same transaction as its original Pipeline facts. */
    static void prepareInTransaction(ClientSession session, MongoDatabase database, PipelineIntentScope pipeline,
            String preparationId, boolean mayCreate) {
        if (!session.hasActiveTransaction()) throw new IllegalStateException("validation preparation needs the original CACHE transaction");
        var scope = new CacheBusinessScope(pipeline.clusterId(), pipeline.bindingVersion(), pipeline.cacheIncarnation());
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database); var rows = SystemCollections.VALIDATION_RUNS.on(database);
        var originalKey = new WorkloadClaimKey(pipeline.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, pipeline.pipelineId());
        var originalId = new Document("_id", MongoWorkloadClaimStore.id(originalKey));
        var original = claims.find(session, originalId).first();
        if (original == null || !MongoPipelinePreparationFacts.scope(pipeline).equals(original.get("pipelineScope"))
                || !(original.get("pipelinePreparation") instanceof Document prepared)
                || !preparationId.equals(prepared.get("preparationId")) || !"PREPARED".equals(prepared.get("phase"))) throw fenced();
        var issuer = new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(original).owner();
        var state = SystemCollections.CACHE_PIPELINE_STATE.on(database).find(session, new Document("_id", pipeline.pipelineId())).first();
        if (state == null || !MongoPipelinePreparationFacts.scope(pipeline).equals(state.get("scope"))) throw unreadable("original-pipeline-state");
        var key = ValidationClaims.key(pipeline.clusterId(), pipeline.pipelineId());
        var existing = claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
        var control = rows.find(session, new Document("_id", controlId(pipeline.clusterId(), pipeline.pipelineId()))).first();
        if (existing != null || control != null) { requirePreparedClaim(session, database, existing, key, scope); return; }
        if (!mayCreate || original.containsKey("validationControlBirth")) throw unreadable("missing-original-control");
        if (rows.find(session, new Document("_id.clusterId", pipeline.clusterId()).append("_id.pipelineId", pipeline.pipelineId())).limit(1).first() != null)
            throw unreadable("orphan-runs");
        var birth = new Document("formatVersion", 1).append("scope", scope(scope)).append("pipelineScope", MongoPipelinePreparationFacts.scope(pipeline))
                .append("pipelineId", pipeline.pipelineId()).append("preparationId", preparationId);
        bounded(birth, 8 * 1024);
        if (claims.updateOne(session, originalId.append("pipelineScope", original.get("pipelineScope"))
                        .append("pipelinePreparation", prepared).append("validationControlBirth", new Document("$exists", false)),
                new Document("$set", new Document("validationControlBirth", birth))).getMatchedCount() != 1) throw fenced();
        claims.insertOne(session, new Document("_id", MongoWorkloadClaimStore.id(key)).append("clusterId", key.clusterId())
                .append("resourceType", key.type().name()).append("resourceId", key.resourceId())
                .append("ownerNodeId", issuer.nodeId()).append("ownerBootId", issuer.bootId())
                .append("claimGeneration", 1L).append("executionGeneration", 0L).append("topologyRevision", 0L).append("leaseUntil", new Date(0))
                .append("validationPreparation", birth).append("fencedValidationWrites", 0L));
        rows.insertOne(session, new Document("_id", controlId(pipeline.clusterId(), pipeline.pipelineId())).append("formatVersion", 1)
                .append("scope", scope(scope)).append("birth", birth).append("countingGeneration", 0L).append("owner", null)
                .append("closed", true).append("problemLimit", false).append("revision", 0L).append("retainedRuns", 0L).append("slots", new Document()));
    }

    static void requirePreparedClaim(ClientSession session, MongoDatabase database, Document claim, WorkloadClaimKey key, CacheBusinessScope scope) {
        requirePreparedClaim(session, database, claim, key, scope, null, false);
    }

    static void requirePreparedClaim(ClientSession session, MongoDatabase database, Document claim, WorkloadClaimKey key, CacheBusinessScope scope,
            MongoValidationPreparationFacts.Subject expected, boolean admission) {
        requirePreparedClaim(session, database, claim, key, scope, expected, admission, false);
    }

    static void requirePreparedClaim(ClientSession session, MongoDatabase database, Document claim, WorkloadClaimKey key,
            CacheBusinessScope scope, MongoValidationPreparationFacts.Subject expected, boolean admission, boolean reuseClaim) {
        preparedClaimControl(session, database, claim, key, scope, expected, admission, reuseClaim);
    }

    private static Document preparedClaimControl(ClientSession session, MongoDatabase database, Document claim, WorkloadClaimKey key,
            CacheBusinessScope scope, MongoValidationPreparationFacts.Subject expected, boolean admission, boolean reuseClaim) {
        if (claim != null && claim.get("validationPreparation") instanceof Document independent && Integer.valueOf(2).equals(independent.get("formatVersion"))) {
            if (expected == null || !expected.scope().equals(scope) || !key.equals(ValidationClaims.key(scope.clusterId(), expected.pipelineId()))
                    || !(claim.get("fencedValidationWrites") instanceof Long writes) || writes < 0 || writes == Long.MAX_VALUE) throw fenced();
            var control = SystemCollections.VALIDATION_RUNS.on(database).find(session, new Document("_id", controlId(scope.clusterId(), expected.pipelineId()))).first();
            if (control == null) throw unreadable("control");
            MongoValidationCachePreparations.validateRoot(control, scope, expected.pipelineId());
            if (!expected.equals(MongoValidationCachePreparations.binding(control)) || !independent.equals(control.get("birth"))) throw fenced();
            if (MongoValidationCachePreparations.receiptInTransaction(session, database, scope, control,
                    reuseClaim ? claim : null).outcome() != MongoValidationPreparationFacts.Outcome.PREPARED
                    || admission && control.getBoolean("admissionClosed")) throw fenced();
            return control;
        }
        if (expected != null) throw fenced();
        if (claim == null || key.type() != WorkloadClaimType.VALIDATION || !(claim.get("validationPreparation") instanceof Document birth)
                || !birth.keySet().equals(Set.of("formatVersion", "scope", "pipelineScope", "pipelineId", "preparationId"))
                || !Integer.valueOf(1).equals(birth.get("formatVersion")) || !scope(scope).equals(birth.get("scope"))
                || !(birth.get("pipelineId") instanceof String pipeline) || !(birth.get("preparationId") instanceof String operation)
                || operation.isBlank() || !key.equals(ValidationClaims.key(scope.clusterId(), pipeline))
                || !(claim.get("fencedValidationWrites") instanceof Long writes) || writes < 0 || writes == Long.MAX_VALUE) throw fenced();
        var control = SystemCollections.VALIDATION_RUNS.on(database).find(session, new Document("_id", controlId(scope.clusterId(), pipeline))).first();
        validateControl(control, scope, pipeline);
        if (!birth.equals(control.get("birth"))) throw unreadable("control-birth");
        var original = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session, new Document("_id", MongoWorkloadClaimStore.id(
                new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, pipeline)))).first();
        if (original == null || !birth.equals(original.get("validationControlBirth"))) throw unreadable("original-control-birth");
        var raw = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).inStrictSession(session);
        raw.decodeStored(claim); raw.decodeStored(original);
        var originalKey = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, pipeline);
        var current = MongoCacheWorkloadClaimStore.preparedScope(original, originalKey, scope);
        if (!(birth.get("pipelineScope") instanceof Document bornDocument)) throw unreadable("control-birth-scope");
        final PipelineIntentScope born;
        try { born = MongoPipelinePreparationFacts.scope(bornDocument); }
        catch (NullPointerException | ClassCastException | IllegalArgumentException invalid) { throw unreadable("control-birth-scope"); }
        bounded(birth, 8 * 1024);
        if (!MongoPipelinePreparationFacts.scope(born).equals(bornDocument) || !pipeline.equals(born.pipelineId())
                || !scope.equals(new CacheBusinessScope(born.clusterId(), born.bindingVersion(), born.cacheIncarnation()))
                || current.stateGeneration() < born.stateGeneration()
                || current.stateGeneration() == born.stateGeneration() && !operation.equals(original.get("pipelinePreparation", Document.class).get("preparationId")))
            throw unreadable("original-preparation");
        var state = SystemCollections.CACHE_PIPELINE_STATE.on(database).find(session, new Document("_id", pipeline)).first();
        if (state == null || !MongoPipelinePreparationFacts.scope(current).equals(state.get("scope"))
                || !(state.get("epoch") instanceof Long epoch) || epoch < 0 || epoch == Long.MAX_VALUE
                || !(state.get("runtimeWriteFence") instanceof Long revision) || revision < 1 || revision == Long.MAX_VALUE
                || !(state.get("stateJson") instanceof String) || !(state.get("touchMillis") instanceof Long)) throw unreadable("original-pipeline-state");
        return control;
    }

    private Document control(ClientSession session, String pipeline) {
        var row = rows.find(session, new Document("_id", controlId(scope.clusterId(), pipeline))).first();
        if (validation == null) validateControl(row, scope, pipeline);
        else {
            if (row == null) throw unreadable("control");
            MongoValidationCachePreparations.validateRoot(row, scope, pipeline);
            if (!validation.subject().equals(MongoValidationCachePreparations.binding(row))) throw fenced();
        }
        return row;
    }
    private static void validateControl(Document row, CacheBusinessScope scope, String pipeline) {
        if (row == null || !Integer.valueOf(1).equals(row.get("formatVersion")) || !scope(scope).equals(row.get("scope"))
                || !(row.get("birth") instanceof Document birth) || !scope(scope).equals(birth.get("scope")) || !pipeline.equals(birth.get("pipelineId"))) throw unreadable("control");
        validateLedger(row, scope, pipeline);
    }
    /** Both birth formats retain the same bounded owner, generation and physical mode-slot ledger. */
    static void validateLedger(Document row, CacheBusinessScope scope, String pipeline) {
        if (!(row.get("countingGeneration") instanceof Long generation) || generation < 0 || !(row.get("revision") instanceof Long revision)
                || revision < 0 || revision == Long.MAX_VALUE || !(row.get("retainedRuns") instanceof Long count) || count < 0 || count > MAX_RETAINED_RUNS
                || !row.containsKey("owner") || !(row.get("closed") instanceof Boolean closed) || !(row.get("problemLimit") instanceof Boolean)) throw unreadable("control");
        var slots = slots(row); if (slots.size() > MAX_ACTIVE_RUNS || count < slots.size() || !closed && (slots.isEmpty() || row.getBoolean("problemLimit"))) throw unreadable("control-counts");
        if (generation == 0) { if (row.get("owner") != null || !closed || !slots.isEmpty() || count != 0 || row.getBoolean("problemLimit")) throw unreadable("control-first-use"); }
        else if (!(row.get("owner") instanceof Document current) || !scope.clusterId().equals(owner(current, pipeline).clusterId())) throw unreadable("control-owner");
        for (var entry : slots.entrySet()) {
            if (!(entry.getValue() instanceof Document id) || !id.keySet().equals(Set.of("kind", "clusterId", "pipelineId", "taskId", "mode", "runId"))
                    || !"run".equals(id.get("kind")) || !scope.clusterId().equals(id.get("clusterId")) || !pipeline.equals(id.get("pipelineId"))
                    || !(id.get("taskId") instanceof String task) || !(id.get("mode") instanceof String mode) || !(id.get("runId") instanceof String run)
                    || task.isBlank() || run.isBlank() || !Set.of("FULL", "INCREMENTAL").contains(mode) || !entry.getKey().equals(slotKey(task, mode))) throw unreadable("slot");
        }
        bounded(row, MAX_CONTROL_BYTES);
    }
    static void validateIndependentSlots(ClientSession session, MongoDatabase database, Document control, CacheBusinessScope scope, Document subject) {
        for (var id : slots(control).values()) {
            var row = SystemCollections.VALIDATION_RUNS.on(database).find(session, new Document("_id", id)).projection(controlHeader()).first();
            if (row == null) throw unreadable("missing-slot-run");
            var run = decodeRun(row);
            if (!runId(run).equals(row.get("_id")) || !nativeRunVersion(row.get("formatVersion"))
                    || !scope(scope).equals(row.get("scope")) || !subject.equals(row.get("validationSubject"))
                    || !Boolean.FALSE.equals(row.get("retired")) || !current(control, run)) throw unreadable("slot-run");
            state(row);
        }
    }
    private Document row(ClientSession session, Run run) {
        return row(session, run, true);
    }
    private Document row(ClientSession session, Run run, boolean description) {
        var query = rows.find(session, new Document("_id", runId(run))); if (!description) query = query.projection(controlHeader());
        var row = query.first(); if (row != null) requireRow(row, run, description); return row;
    }
    private void requireRow(Document row, Run run) {
        requireRow(row, run, true);
    }
    private void requireRow(Document row, Run run, boolean description) {
        if (!runId(run).equals(row.get("_id")) || !(validation == null ? Integer.valueOf(1).equals(row.get("formatVersion")) : nativeRunVersion(row.get("formatVersion"))) || !scope(scope).equals(row.get("scope"))
                || validation != null && !MongoValidationPreparationFacts.encode(validation.subject()).equals(row.get("validationSubject"))
                || validation != null && (run.admission() == null || !MongoValidationAdmissionStore.identity(run.admission()).equals(row.get("admission")))
                || !identity(run).equals(row.get("identity")) || !(row.get("retired") instanceof Boolean)) throw unreadable("run");
        state(row);endedAt(row);
        if (description && row.containsKey("specSnapshot")) {
            var snapshot = MongoValidationTaskCodec.run(row.get("specSnapshot", Document.class)); new ValidationReportAdmission.Open(run.admission(), snapshot);
            if (run.snapshot() != null && !run.snapshot().equals(snapshot)) throw unreadable("spec-snapshot");
        } else if (description && (run.snapshot() != null || Integer.valueOf(3).equals(row.get("formatVersion")))) throw unreadable("spec-snapshot");
    }
    static Run decodeRun(Document row) {
        try {
            var id = row.get("identity", Document.class); var who = owner(id.get("owner", Document.class), id.getString("pipelineId"));
            var admission = nativeRunVersion(row.get("formatVersion"))
                    ? MongoValidationAdmissionStore.decodeIdentity(row.get("admission", Document.class)) : null;
            var run = new Run(new ValidationRunIdentity(who, id.getString("taskId"), id.getString("runId"), ValidationMode.valueOf(id.getString("mode")),
                    id.getString("specHash"), id.getLong("keyMappingRevision"), id.getString("comparisonRulesVersion")), id.getLong("countingGeneration"), admission,
                    row.containsKey("specSnapshot") ? MongoValidationTaskCodec.run(row.get("specSnapshot", Document.class)) : null);
            if (!identity(run).equals(id)) throw unreadable("run-identity"); return run;
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | TapstateException invalid) { throw unreadable("run-identity"); }
    }
    static ValidationOwner owner(Document value, String pipeline) {
        try {
            var who = new ValidationOwner(value.getString("clusterId"), pipeline, value.getString("ownerNodeId"), value.getString("ownerBootId"),
                    value.getLong("claimGeneration"), value.getLong("executionGeneration"), value.getLong("topologyRevision"));
            if (!WorkloadClaimDocuments.stored(ValidationClaims.fence(who)).equals(value)) throw unreadable("owner"); return who;
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | TapstateException invalid) { throw unreadable("owner"); }
    }
    private static boolean nativeRunVersion(Object value) { return Integer.valueOf(2).equals(value) || Integer.valueOf(3).equals(value); }
    /** The first terminal CACHE write owns this timestamp; retry and mirroring never replace it. */
    private static Document terminalValues(Document row,ValidationRunState next){
        var values=new Document("state",next.name());
        if(next.terminal()&&!state(row).terminal())values.put("endedAt",java.time.Instant.now().toString());
        return values;
    }
    private static boolean handoffRequired(Document row) {
        if (!row.containsKey(HANDOFF_REQUIRED)) return false;
        if (!Boolean.TRUE.equals(row.get(HANDOFF_REQUIRED))) throw unreadable("success-handoff-required");
        return true;
    }

    private static StopReason stopReason(Document row) {
        if (state(row) != ValidationRunState.STOPPED || !row.containsKey("stopReason")) return null;
        try { return StopReason.valueOf(row.getString("stopReason")); }
        catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable("run-stop-reason"); }
    }
    private static java.time.Instant endedAt(Document row){
        if(!row.containsKey("endedAt"))return null; // Older facts have no invented terminal time.
        if(!state(row).terminal()||!(row.get("endedAt") instanceof String value))throw unreadable("terminal-time");
        try{return java.time.Instant.parse(value);}catch(java.time.DateTimeException bad){throw unreadable("terminal-time");}
    }
    private static ValidationRunState state(Document row) {
        try { return ValidationRunState.valueOf(row.getString("state")); }
        catch (NullPointerException | ClassCastException | IllegalArgumentException invalid) { throw unreadable("state"); }
    }
    private void updateRun(ClientSession session, Run run, Document previous, Document values) {
        if (rows.updateOne(session, new Document("_id", runId(run)).append("identity", identity(run)).append("state", previous.get("state"))
                .append("retired", previous.get("retired")), new Document("$set", values)).getMatchedCount() != 1) throw unreadable("run-cas");
    }
    private void writeControl(ClientSession session, Document control) {
        if (rows.replaceOne(session, controlWriteFence(control), nextControl(control)).getMatchedCount() != 1)
            throw unreadable("control-cas");
    }
    private void writeCountJoin(ClientSession session, Document control, Document run) {
        var next = nextControl(control);
        next.remove("_id");
        var result = rows.bulkWrite(session, List.of(
                new UpdateOneModel<Document>(controlWriteFence(control), new Document("$set", next)),
                new UpdateOneModel<Document>(new Document("_id", run.get("_id")), new Document("$setOnInsert", run),
                        new UpdateOptions().upsert(true))));
        if (result.getMatchedCount() != 1 || result.getModifiedCount() != 1 || result.getUpserts().size() != 1
                || result.getUpserts().getFirst().getIndex() != 1) throw unreadable("count-join-cas");
    }
    private Document controlWriteFence(Document control) {
        return new Document("_id", control.get("_id")).append("scope", scope(scope)).append("revision", control.getLong("revision"));
    }
    private static Document nextControl(Document control) {
        long revision = control.getLong("revision"); if (revision == Long.MAX_VALUE - 1) throw limit();
        var next = new Document(control); next.put("revision", revision + 1); bounded(next, MAX_CONTROL_BYTES);
        return next;
    }
    private static boolean current(Document control, Run run) {
        return Long.valueOf(run.countingGeneration()).equals(control.get("countingGeneration")) && WorkloadClaimDocuments.stored(run.fence()).equals(control.get("owner"));
    }
    private static boolean slot(Document control, Run run) { return runId(run).equals(slots(control).get(slotKey(run.identity()))); }
    private static void removeSlot(Document control, Run run) { slots(control).remove(slotKey(run.identity())); if (slots(control).isEmpty()) control.put("closed", true); }
    private static Document slots(Document control) { if (!(control.get("slots") instanceof Document slots)) throw unreadable("slots"); return slots; }
    static Document controlId(String cluster, String pipeline) { return new Document("kind", "pipeline").append("clusterId", cluster).append("pipelineId", pipeline); }
    static Document controlHeader() {
        return new Document("_id", 1).append("formatVersion", 1).append("scope", 1).append("identity", 1).append("state", 1)
                .append("retired", 1).append("endedAt",1).append("stopReason",1).append("validationSubject", 1).append("admission", 1)
                .append(HANDOFF_REQUIRED, 1).append("delayRequested", 1).append("delayApplied", 1);
    }
    static void requireDrained(MongoDatabase database, CacheBusinessScope scope) {
        var filter = new Document("_id.clusterId", scope.clusterId()).append("_id.kind", "run")
                .append("retired", new Document("$ne", true));
        if (SystemCollections.VALIDATION_RUNS.on(database).find(filter)
                .projection(new Document("_id", 1)).first() != null) throw MongoValidationSchema.refused();
    }

    static Document runId(Run run) { return runId(run.identity()); }
    private static Document runId(ValidationRunIdentity id) {
        return new Document("kind", "run").append("clusterId", id.owner().clusterId()).append("pipelineId", id.owner().pipelineId())
                .append("taskId", id.taskId()).append("mode", id.mode().name()).append("runId", id.runId());
    }
    private static String slotKey(ValidationRunIdentity run) { return slotKey(run.taskId(), run.mode().name()); }
    private static String slotKey(String task, String mode) { return Base64.getUrlEncoder().withoutPadding().encodeToString(task.getBytes(StandardCharsets.UTF_8)) + ":" + mode; }
    static Document identity(Run run) { var id = run.identity(); return new Document("pipelineId", id.owner().pipelineId()).append("owner", WorkloadClaimDocuments.stored(run.fence()))
            .append("taskId", id.taskId()).append("runId", id.runId()).append("mode", id.mode().name()).append("specHash", id.specHash())
            .append("keyMappingRevision", id.keyMappingRevision()).append("comparisonRulesVersion", id.comparisonRulesVersion()).append("countingGeneration", run.countingGeneration()); }
    static Document scope(CacheBusinessScope scope) { return new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion()).append("cacheIncarnation", scope.cacheIncarnation()); }
    private static void bounded(Document value, int maximum) {
        try (var output = new BasicOutputBuffer(); var writer = new BsonBinaryWriter(output)) {
            new DocumentCodec().encode(writer, value, EncoderContext.builder().build()); if (output.getSize() > maximum) throw limit();
        }
    }
    private static TapstateException limit() { return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "validation-control"), null); }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
    private static TapstateException unreadable(String field) { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "validation", "field", field), null); }
}
