package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ValidationResultStore;
import io.tapstate.spi.store.ValidationReports;
import io.tapstate.spi.store.ValidationControlStore.StopReason;
import io.tapstate.core.validation.*;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.BsonBinaryWriter;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.bson.types.Binary;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.Objects;
import java.util.List;
import java.util.ArrayList;
import static io.tapstate.adapters.mongostore.MongoValidationTerminalFields.DRAINED_AT;

/** Complete root replacement and closure share the original prepared CONFIG transaction domain. */
final class MongoValidationResultStore implements ValidationResultStore,ValidationReports {
    private static final String OPEN_VERSION = "openVersion";
    private static final String PAYLOAD_FIELD = "payload";
    private static final String ROOT_COUNT = "rootCount";
    private static final String REPORT_FIELD = "report";
    private static final String REVISION_FIELD = "revision";
    private static final String COUNTING_GENERATION = "countingGeneration";
    private static final String WINDOW_FIELD = "window";
    private static final String TERMINAL_METADATA = "terminalMetadata";
    private static final String EARLIER_FAILURE = "earlierFailure";
    private static final String BYTES_FIELD = "bytes";
    private static final String ROOT_OBSERVATION_ERROR = "root-observation";
    private static final String ERROR_FIELD = "field";
    private static final String MAPPING_ID = "mappingId";
    private static final String OUTPUT_ID = "outputId";
    private static final String SOURCE_COUNT = "sourceCount";
    private static final String TARGET_COUNT = "targetCount";
    private static final String SOURCE_READ = "sourceRead";
    private static final String TARGET_READ = "targetRead";
    private static final String COUNT_SUMMARY_ACCOUNTING_ERROR = "count-summary-accounting";
    private static final String COUNT_SUMMARY_ERROR = "count-summary";
    private static final String COUNT_SUMMARY_SCOPE_ERROR = "count-summary-scope";
    private static final String COUNT_SUMMARY_BYTES = "countSummaryBytes";
    private static final String MESSAGE_FIELD = "message";
    private static final String TABLE_FAILURES = "tableFailures";
    private static final String TABLE_FAILURE_BYTES = "tableFailureBytes";
    private static final String TABLE_FAILURE_ACCOUNTING_ERROR = "table-failure-accounting";
    private static final String REPORT_TERMINAL_ERROR = "report-terminal";
    private static final String FORMAT_VERSION = "formatVersion";
    private static final String STATE = "state";
    private static final String FAILURE = "failure";
    private static final String ADMISSION = "admission";
    private static final String CLOSED = "closed";
    private static final String SPEC_SNAPSHOT = "specSnapshot";
    private static final String OBSERVATION_METADATA = "observationMetadata";
    private static final String RESULT_BYTES = "resultBytes";
    private static final String PUBLICATION_REVISION = "publicationRevision";
    private static final String COUNT_SUMMARIES = "countSummaries";
    private static final String ORDINAL = "ordinal";
    private static final String CONFLICTING_TABLE_OUTCOME = "report.conflictingTableOutcome";
    private static final String AGGREGATE_ACCOUNTING = "aggregate-accounting";
    private static final String STOP_REASON = "stopReason";
    private static final String REPORT_TASK = "report.task";
    private static final String REPORT_BSON_SIZE = "report-bson-size";
    static final long MAX_REPORT_BYTES = 64L * 1024 * 1024;
    static final int MAX_ROOT_BYTES = 1024 * 1024;
    static final int MAX_REPORT_HEADER_BYTES=2*1024*1024;
    static final long MAX_STORED_ROOTS = 4096;
    private final MongoValidationAdmissionStore admission;
    private final MongoDatabase database;
    private final MongoCollection<Document> reports;
    private final MongoCollection<Document> differences;
    private final String clusterId;

    MongoValidationResultStore(MongoClient client, MongoDatabase database, String clusterId, Runnable requireActive) {
        this(client, database, clusterId, requireActive, null);
    }
    MongoValidationResultStore(MongoClient client, MongoDatabase database, String clusterId, Runnable requireActive,
            MongoValidationPreparations.Authority validation) {
        this.admission = new MongoValidationAdmissionStore(client, database, clusterId, requireActive, validation);
        this.database = Objects.requireNonNull(database); this.clusterId = Objects.requireNonNull(clusterId);
        reports = SystemCollections.VALIDATION_REPORTS.on(database); differences = SystemCollections.VALIDATION_DIFFERENCES.on(database);
    }

    @Override public Page<Summary> history(String pipeline,String task,ValidationMode mode,Paging page){
        Objects.requireNonNull(mode);Objects.requireNonNull(page);admission.requirePipeline(pipeline);
        ValidationError.fieldName(pipeline,"report.pipeline");ValidationError.fieldName(task,REPORT_TASK);
        return admission.transaction(session->{
            var filter=new Document("_id.clusterId",clusterId).append("_id.pipelineId",pipeline).append("_id.taskId",task).append("admission.mode",mode.name());
            var items=new ArrayList<Summary>();
            try(var cursor=reports.withDocumentClass(RawBsonDocument.class).find(session,filter).batchSize(1).sort(new Document("terminalMetadata.endedAt.seconds",-1).append("terminalMetadata.endedAt.nanos",-1).append("_id.runId",1))
                    .skip(page.offset()).limit(page.limit()).iterator()){
                while(cursor.hasNext()){
                    items.add(readSummary(cursor.next()));
                }
            }
            return new Page<>(items,reports.countDocuments(session,filter),page);
        });
    }
    @Override
    public <T> List<T> recentFull(io.tapstate.spi.store.ValidationReportAdmission.Task task, int limit,
            java.util.function.Function<Snapshot,T> project) {
        if (!clusterId.equals(task.clusterId()) || limit < 1 || limit > 12) throw unreadable("report-scope");
        admission.requirePipeline(task.pipelineId());
        return admission.transaction(session -> {
            var filter = new Document("_id.clusterId", clusterId).append("_id.pipelineId", task.pipelineId())
                    .append("_id.taskId", task.taskId()).append("admission.mode", ValidationMode.FULL.name())
                    .append("admission.taskGeneration", task.generation().toString());
            var result = new ArrayList<T>();
            try (var cursor = reports.withDocumentClass(RawBsonDocument.class).find(session, filter)
                    .sort(new Document(OPEN_VERSION, -1)).limit(limit).batchSize(2).iterator()) {
                while (cursor.hasNext()) {
                    var row = snapshot(decodeBounded(cursor.next(), reports.getCodecRegistry().get(Document.class),
                            MAX_REPORT_HEADER_BYTES, "report-bson-size"));
                    if (!task.equals(row.admission().task())) throw unreadable("report-identity");
                    var projected = project.apply(row);
                    if (projected != null) result.add(projected);
                }
            }
            return List.copyOf(result);
        });
    }

    @Override public java.util.Optional<Snapshot> find(Reference reference){
        Objects.requireNonNull(reference);admission.requirePipeline(reference.pipelineId());
        return admission.transaction(session->java.util.Optional.ofNullable(referenced(session,reference)).map(this::snapshot));
    }
    @Override public Map<String,Summary> latestSummaries(String pipeline,java.util.Collection<String> taskIds,ValidationMode mode){
        Objects.requireNonNull(mode);Objects.requireNonNull(taskIds);
        ValidationError.fieldName(pipeline,"report.pipeline");
        if(taskIds.isEmpty())return Map.of();
        if(taskIds.size()>20)throw invalid("report.taskIds");
        var ids=new java.util.LinkedHashSet<String>();
        for(var id:taskIds){if(id==null||id.isBlank()){throw invalid(REPORT_TASK);}ValidationError.fieldName(id,REPORT_TASK);ids.add(id);}
        admission.requirePipeline(pipeline);
        return admission.transaction(session->{
            var stages=MongoValidationListQuery.latest(clusterId,pipeline,List.copyOf(ids),mode);
            var result=new java.util.LinkedHashMap<String,Summary>();
            // Bound raw cursor batches to 8 MiB alongside at most twenty 256 KiB tasks. Decode one header at a time.
            try(var cursor=reports.withDocumentClass(RawBsonDocument.class).aggregate(session,stages).batchSize(4).iterator()){
                while(cursor.hasNext()){
                    var summary=readSummary(cursor.next());
                    result.put(summary.reference().taskId(),summary);
                }
            }
            return Map.copyOf(result);
        });
    }
    private Summary readSummary(RawBsonDocument row) {
        var value = snapshot(decodeBounded(row, reports.getCodecRegistry().get(Document.class), MAX_REPORT_HEADER_BYTES, REPORT_BSON_SIZE));
        int mismatches = (int) value.counts().stream().filter(count -> count.sourceCount() != count.targetCount()).count();
        return new Summary(value.reference(),value.specification().method(),value.closed(),value.terminal(),value.terminalKnownAt(),
                value.endedAt(),value.window(),value.rootCount(),value.retainedBytes(),value.counts().size(),mismatches,value.stopReason());
    }
    @Override public Page<RootSummary> roots(Reference reference,Paging page){
        Objects.requireNonNull(reference);Objects.requireNonNull(page);admission.requirePipeline(reference.pipelineId());
        return admission.transaction(session->{
            var report=referenced(session,reference);if(report==null)return new Page<>(List.of(),0,page);
            var filter=new Document("_id.report",report.get("_id")).append(OPEN_VERSION,reference.sequence());
            var specification=snapshot(report).specification();var items=new ArrayList<RootSummary>();
            try(var cursor=differences.withDocumentClass(RawBsonDocument.class).find(session,filter).batchSize(1).sort(new Document("_id.rootHash",1)).skip(page.offset()).limit(page.limit()).iterator()){
                while(cursor.hasNext()){
                    var row=decodeBounded(cursor.next(),differences.getCodecRegistry().get(Document.class),MAX_ROOT_BYTES,"root-bson-size");var root=validateRoot(row,reference,specification);
                    var payload=row.get(PAYLOAD_FIELD,Document.class);var summary=new Document();
                    for(var field:List.of("method","counts","checks","targetPresence","samplesTruncated","confirmation"))summary.put(field,payload.get(field));
                    if (payload.containsKey("evidenceVersion")) summary.append("evidenceVersion", payload.get("evidenceVersion"));
                    items.add(new RootSummary(rootHash(row),root,portable(summary)));
                }
            }
            return new Page<>(items,number(report,ROOT_COUNT),page);
        });
    }
    @Override public java.util.Optional<RootDetail> publishedRoot(Reference reference,String rootHash){
        return root(reference,rootHash,true);
    }
    @Override public java.util.Optional<RootDetail> root(Reference reference,String rootHash){
        return root(reference,rootHash,false);
    }
    private java.util.Optional<RootDetail> root(Reference reference,String rootHash,boolean publishedOnly){
        Objects.requireNonNull(reference);admission.requirePipeline(reference.pipelineId());
        if(rootHash==null||!rootHash.matches("[a-f0-9]{64}"))throw invalid("report.rootHash");
        return admission.transaction(session->{
            var report=referenced(session,reference);if(report==null)return java.util.Optional.empty();
            var original=snapshot(report);
            if(publishedOnly && !original.observationsVisible())return java.util.Optional.empty();
            var id=new Document(REPORT_FIELD,report.get("_id")).append("rootHash",new Binary(java.util.HexFormat.of().parseHex(rootHash)));
            var row=decodeBounded(differences.withDocumentClass(RawBsonDocument.class).find(session,new Document("_id",id).append(OPEN_VERSION,reference.sequence())).batchSize(1).first(),
                    differences.getCodecRegistry().get(Document.class),MAX_ROOT_BYTES,"root-bson-size");
            if (row == null) return java.util.Optional.empty();
            var root = validateRoot(row,reference,original.specification());
            return java.util.Optional.of(new RootDetail(rootHash,number(row,REVISION_FIELD),root,portable(row.get(PAYLOAD_FIELD,Document.class))));
        });
    }
    @Override public Mirror mirror(TerminalMirror command){
        Objects.requireNonNull(command);var known=command.known();var expected=known.run().report();requireCluster(expected);
        var initial=new Document(FORMAT_VERSION,1).append(STATE,known.state().name()).append(COUNTING_GENERATION,known.run().countingGeneration())
                .append("knownAt",command.knownAt().toString());
        if(known.endedAt()!=null)initial.put("endedAt",new Document("seconds",known.endedAt().getEpochSecond()).append("nanos",known.endedAt().getNano()));
        putDrainEvidence(initial, command.drainedAt());
        if(command.window()!=null)initial.put(WINDOW_FIELD,window(command.window()));
        if(command.failure()!=null)initial.put(FAILURE,failure(command.failure()));
        if(encoded(initial).length>80*1024)throw MongoValidationObservationCodec.limit();
        return admission.transaction(session->{
            var next = new Document(initial);
            var report=report(session,expected);if(report==null)return Mirror.CLOSED_OR_EXPIRED;
            if(!known.run().admission().equals(MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION,Document.class))))
                throw invalid("report.mirrorBirth");
            if(!Boolean.TRUE.equals(report.getBoolean(CLOSED)))throw invalid("report.mirrorBeforeClosure");
            if(!MongoValidationTaskCodec.run(known.run().snapshot()).equals(report.get(SPEC_SNAPSHOT)))throw invalid("report.mirrorSnapshot");
            var previous=terminal(report);
            // Legacy history writers replace direct terminal metadata without a cause. Never backfill it.
            if (known.stopReason() != null) {
                boolean includeReason = previous == null ? MongoValidationTaskCodec.canWrite(database)
                        : previous.containsKey(STOP_REASON) || known.run().snapshot().task().hasOperatorBindings();
                if (includeReason) next.put(STOP_REASON, known.stopReason().name());
            }
            var monitored = command.monitorWindow();
            if (previous != null && previous.containsKey(MONITOR_WINDOW)) {
                if (monitored != null && !monitored.equals(monitorWindow(previous))) throw invalid("report.conflictingMonitorWindow");
                next.put(MONITOR_WINDOW, previous.get(MONITOR_WINDOW));
            } else if (monitored != null) {
                if (!monitored.applies(known.run().snapshot(), known.state(), command.window()) || command.failure() != null)
                    throw invalid("report.invalidMonitorWindow");
                next.put(MONITOR_WINDOW, new Document("from", monitored.from().toString())
                        .append("through", monitored.through().toString()).append("checked", monitored.checkedRoots())
                        .append("reads", monitored.sourceReads()).append("writes", monitored.targetWrites())
                        .append("job", monitored.jobId()).append("execution", monitored.executionId()));
            }
            var proof = command.confirmation();
            if (previous != null && previous.containsKey(CONFIRMATION)) {
                if (proof != null && !proof.equals(confirmation(previous))) throw invalid("report.conflictingConfirmation");
                next.put(CONFIRMATION, previous.get(CONFIRMATION));
            } else if (proof != null) {
                // This optional read receipt only applies to direct format-compatible snapshots.
                // Legacy terminal replays can omit it, which reverts to observation-only semantics.
                if (!proof.applies(known.run().snapshot(), known.state(), command.window()) || command.failure() != null)
                    throw invalid("report.invalidConfirmation");
                next.put(CONFIRMATION, new Document("from", proof.from().toString()).append("through", proof.through().toString())
                        .append("checked", proof.checkedRoots()).append("different", proof.differentRoots()));
            }
            // Recovery may only have the terminal status. Never reconstruct the exemption from current models.
            if (previous != null && previous.containsKey(GENERATED_ROOT_IDS)) {
                var retained = generatedRootIds(previous, known.run().snapshot());
                if (!command.generatedRootIds().isEmpty() && !retained.equals(command.generatedRootIds()))
                    throw invalid("report.conflictingGeneratedRootIds");
                next.put(GENERATED_ROOT_IDS, previous.get(GENERATED_ROOT_IDS));
            } else if (!command.generatedRootIds().isEmpty() && MongoValidationTaskCodec.canWrite(database)
                    && (previous == null || command.window() != null)) {
                // History can mirror status first. Only the original reader supplies its window and observed mappings.
                var spec = known.run().snapshot();
                var mappings = spec.task().mappings();
                var bits = new java.util.BitSet(mappings.size());
                for (int i = 0; i < mappings.size(); i++)
                    if (command.generatedRootIds().contains(mappings.get(i).mappingId())) bits.set(i);
                if (spec.mode() != ValidationMode.FULL || spec.method() != ValidationMethod.FULL_COLUMN
                        || bits.cardinality() != command.generatedRootIds().size()) throw invalid("report.generatedRootIds");
                next.put(GENERATED_ROOT_IDS, new Binary(bits.toByteArray()));
            }
            if(previous!=null){
                if(!known.state().name().equals(previous.getString(STATE))||number(previous,COUNTING_GENERATION)!=known.run().countingGeneration())
                    throw invalid("report.conflictingTerminal");
                next.put("knownAt",previous.get("knownAt"));
                if(!Objects.equals(previous.get("endedAt"),next.get("endedAt")))throw invalid("report.conflictingTerminalTime");
                // A legacy replay can lack the cause already confirmed for this exact terminal.
                var retainedReason = previous.get(STOP_REASON);
                if (known.stopReason() == null && known.state() == ValidationRunState.STOPPED
                        && (StopReason.MANUAL.name().equals(retainedReason) || StopReason.PROBLEM_LIMIT.name().equals(retainedReason)))
                    next.put(STOP_REASON, retainedReason);
                if (!Objects.equals(retainedReason, next.get(STOP_REASON))) throw invalid("report.conflictingStopReason");
                retainDrainEvidence(next, previous, known);
                mergeFacts(next,previous);
                if(previous.equals(next))return Mirror.DUPLICATE;
            }
            if(previous==null)mergeFacts(next,observation(report));
            if(encoded(next).length>80*1024)throw MongoValidationObservationCodec.limit();
            var replacement=new Document(report);replacement.remove(OBSERVATION_METADATA);replacement.put(TERMINAL_METADATA,next);requireReportCapacity(replacement);
            if (next.containsKey(CONFIRMATION) || next.containsKey(MONITOR_WINDOW)) snapshot(replacement);
            if(reports.updateOne(session,original(expected,report).append(CLOSED,true),new Document("$set",new Document(TERMINAL_METADATA,next))
                    .append("$unset",new Document(OBSERVATION_METADATA,""))).getMatchedCount()!=1)
                throw unreadable("terminal-mirror-fence");
            return Mirror.APPLIED;
        });
    }
    private static void putDrainEvidence(Document terminal, java.time.Instant instant) {
        if (instant != null) terminal.put(DRAINED_AT, instant.toString());
    }

    private static void retainDrainEvidence(Document next, Document previous,
            io.tapstate.spi.store.ValidationControlStore.Status known) {
        // Admission, terminal state and counting generation already match this retirement.
        // History can arrive first, but only the original run supplies release evidence.
        if (!previous.containsKey(DRAINED_AT)) return;
        try {
            var retained = drainedAt(previous);
            ValidationReports.checkDrain(retained, known.state(), known.run().identity().mode());
            putDrainEvidence(next, retained);
        } catch (RuntimeException invalid) {
            throw unreadable("report-drain");
        }
    }

    @Override public Mirror observe(Observation command){
        Objects.requireNonNull(command);requireCluster(command.report());var next=new Document(FORMAT_VERSION,1);
        if(command.window()!=null)next.put(WINDOW_FIELD,window(command.window()));
        if(command.failure()!=null)next.put(FAILURE,failure(command.failure()));
        return admission.transaction(session->{
            var report=report(session,command.report());
            if(report==null||Boolean.TRUE.equals(report.getBoolean(CLOSED)))return Mirror.CLOSED_OR_EXPIRED;
            var start=MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION,Document.class));
            if(!admission.bornInTransaction(session,start))return Mirror.CLOSED_OR_EXPIRED;
            var previous=observation(report);mergeFacts(next,previous);
            if(next.equals(previous))return Mirror.DUPLICATE;
            if(encoded(next).length>80*1024)throw MongoValidationObservationCodec.limit();
            var replacement=new Document(report);replacement.put(OBSERVATION_METADATA,next);requireReportCapacity(replacement);
            if(reports.updateOne(session,original(command.report(),report).append(CLOSED,false),new Document("$set",new Document(OBSERVATION_METADATA,next))).getMatchedCount()!=1)
                throw unreadable("observation-metadata-fence");
            return Mirror.APPLIED;
        });
    }
    private static void mergeFacts(Document next,Document previous){
        if(previous==null)return;
                if(previous.containsKey(WINDOW_FIELD)){
                    var old=previous.get(WINDOW_FIELD,Document.class);var incoming=next.get(WINDOW_FIELD,Document.class);
                    if(incoming==null)next.put(WINDOW_FIELD,old);
                    else if(!Objects.equals(old.get("startedAt"),incoming.get("startedAt"))
                            ||old.get("finishedAt")!=null&&!Objects.equals(old.get("finishedAt"),incoming.get("finishedAt")))throw invalid("report.conflictingWindow");
                }
                if(previous.containsKey(FAILURE)){
                    var old=previous.get(FAILURE,Document.class);var incoming=next.get(FAILURE,Document.class);
                    if(incoming!=null&&Boolean.TRUE.equals(incoming.getBoolean("fatal"))&&!Boolean.TRUE.equals(old.getBoolean("fatal")))next.put(EARLIER_FAILURE,old);
                    else next.put(FAILURE,old);
                }
                if(previous.containsKey(EARLIER_FAILURE))next.put(EARLIER_FAILURE,previous.get(EARLIER_FAILURE));
    }
    private static Document observation(Document report){
        if(!report.containsKey(OBSERVATION_METADATA))return null;
        if(!(report.get(OBSERVATION_METADATA) instanceof Document value)||!Integer.valueOf(1).equals(value.get(FORMAT_VERSION))
                ||!java.util.Set.of(FORMAT_VERSION,WINDOW_FIELD,FAILURE,EARLIER_FAILURE).containsAll(value.keySet())||encoded(value).length>80*1024)
            throw unreadable("observation-metadata");
        try{
            window(value);if(value.containsKey(FAILURE))failure(value.get(FAILURE,Document.class));
            if(value.containsKey(EARLIER_FAILURE))failure(value.get(EARLIER_FAILURE,Document.class));
        }catch(RuntimeException bad){throw unreadable("observation-metadata");}
        return value;
    }
    boolean matchesSettledFull(Retention command, ValidationRunSpec spec, boolean retainSettled, long revision) {
        admission.requirePipeline(command.task().pipelineId());
        var expected = MongoValidationTaskCodec.run(spec);
        return admission.transaction(session -> {
            var remaining = new java.util.HashMap<Reference, io.tapstate.spi.store.ValidationControlStore.Status>();
            for (var item : command.pending()) {
                if (remaining.put(reference(item.run().admission()), item) != null) return false;
            }
            var filter = new Document("_id.clusterId", clusterId).append("_id.pipelineId", command.task().pipelineId())
                    .append("_id.taskId", command.task().taskId()).append("admission.mode", ValidationMode.FULL.name())
                    .append("admission.taskGeneration", command.task().generation().toString());
            try (var cursor = reports.withDocumentClass(RawBsonDocument.class).find(session, filter)
                    .batchSize(4).limit(remaining.size() + 1).iterator()) {
                while (cursor.hasNext()) {
                    var row = decodeBounded(cursor.next(), reports.getCodecRegistry().get(Document.class),
                            MAX_REPORT_HEADER_BYTES, REPORT_BSON_SIZE);
                    if (!expected.equals(row.get(SPEC_SNAPSHOT))) return false;
                    var report = snapshot(row, spec);
                    var known = remaining.remove(report.reference());
                    if (known == null || !known.run().admission().equals(report.admission()) || !report.closed()
                            || report.terminal() != known.state() || !known.endedAt().equals(report.endedAt())
                            || report.stopReason() != known.stopReason()
                            || number(terminal(row), COUNTING_GENERATION) != known.run().countingGeneration()) return false;
                }
            }
            if (!remaining.isEmpty()) return false;
            if (retainSettled || spec.task().hasOperatorBindings()) {
                // All originals are closed, exact, and within the current retention bound.
                // Keep the authoring fence in this snapshot. Any removal needs normal reconciliation.
                var current = admission.retentionTask(session, command.task());
                if (current == null || !spec.task().equals(current.comparison())
                        || current.settings().full().method() != spec.method()
                        || current.settings().full().historyLimit() != command.keep()
                        || command.pending().size() > command.keep()) return false;
                if (spec.task().hasOperatorBindings() && current.revision() != revision) return false;
                if (retainSettled) admission.fenceRetention(session);
            }
            return true;
        });
    }

    @Override public Cleanup retain(Retention command){
        Objects.requireNonNull(command);if(!clusterId.equals(command.task().clusterId()))throw invalid("report.clusterId");
        admission.requirePipeline(command.task().pipelineId());
        return admission.transaction(session->{
            var current=admission.retentionTask(session,command.task());if(current==null)return new Cleanup(0,0,true);
            boolean countRetention = command.mode() == ValidationMode.FULL
                    && current.settings().full().method() == io.tapstate.core.validation.ValidationMethod.COUNT;
            if (!countRetention) admission.fenceRetention(session);
            int keep=command.mode()==ValidationMode.FULL?current.settings().full().historyLimit():current.settings().incremental().historyLimit();
            if(keep!=command.keep())return new Cleanup(0,0,true);
            var handoffs = new MongoValidationSuccessHandoffStore(database, clusterId);
            boolean protectHandoffs = command.mode() == ValidationMode.FULL && handoffs.enabled(session);
            var filter=new Document("_id.clusterId",clusterId).append("_id.pipelineId",command.task().pipelineId()).append("_id.taskId",command.task().taskId())
                    .append("admission.mode",command.mode().name()).append("admission.taskGeneration",command.task().generation().toString());
            var rows=reports.find(session,filter).sort(new Document(OPEN_VERSION,-1)).limit(1025)
                    .projection(new Document("_id",1).append(FORMAT_VERSION,1).append(ADMISSION,1).append(OPEN_VERSION,1).append(CLOSED,1).append(TERMINAL_METADATA,1)).into(new ArrayList<>());
            if(rows.size()>1024)throw MongoValidationObservationCodec.limit();
            var pending=new java.util.HashMap<Reference,io.tapstate.spi.store.ValidationControlStore.Status>();
            for(var status:command.pending()){
                var key=reference(status.run().admission());var previous=pending.putIfAbsent(key,status);
                if(previous!=null&&!previous.equals(status))throw invalid("report.conflictingPendingTerminal");
            }
            for(var row:rows){var copy=pending.get(reference(start(row)));var terminal=terminal(row);
                if(copy!=null&&terminal!=null&&!Objects.equals(copy.endedAt(),terminalEnd(terminal)))throw invalid("report.conflictingPendingTime");}
            rows.sort((left,right)->{
                var leftEnd=end(left,pending);var rightEnd=end(right,pending);
                int order=java.util.Comparator.nullsLast(java.util.Comparator.<java.time.Instant>reverseOrder()).compare(leftEnd,rightEnd);
                return order!=0?order:left.get("_id",Document.class).getString("runId").compareTo(right.get("_id",Document.class).getString("runId"));
            });
            prioritizeCurrentDrain(rows, current, pending);
            int retained=0,removed=0;boolean blocked=false;
            for(var row:rows){
                var terminal=terminal(row);var copy=pending.get(reference(start(row)));
                if(copy!=null&&(terminal!=null&&!copy.state().name().equals(terminal.getString(STATE))
                        ||!copy.run().admission().equals(start(row))))throw invalid("report.conflictingPendingTerminal");
                if(!Boolean.TRUE.equals(row.getBoolean(CLOSED))||end(row,pending)==null){blocked=true;continue;}
                if(retained++<keep)continue;
                if (protectHandoffs && handoffs.awaitingTerminal(session, start(row))) { blocked=true; continue; }
                if (countRetention && removed == 0) admission.fenceRetention(session);
                var exact=new Document("_id",row.get("_id")).append(OPEN_VERSION,row.get(OPEN_VERSION)).append(ADMISSION,row.get(ADMISSION))
                        .append(CLOSED,true);
                if(terminal!=null)exact.put(TERMINAL_METADATA,terminal);else exact.put(TERMINAL_METADATA,new Document("$exists",false));
                differences.deleteMany(session,new Document("_id.report",row.get("_id")).append(OPEN_VERSION,row.get(OPEN_VERSION)));
                if(reports.deleteOne(session,exact).getDeletedCount()!=1)throw unreadable("retention-fence");removed++;
            }
            return new Cleanup(removed,Math.min(retained,keep),blocked);
        });
    }

    // Reserve one existing history slot for the release proof needed by close. Clocks on
    // different owners can disagree, and a status-only mirror may race the original writer.
    private static void prioritizeCurrentDrain(List<Document> rows, io.tapstate.spi.store.ValidationTaskStore.Snapshot task,
            Map<Reference, io.tapstate.spi.store.ValidationControlStore.Status> pending) {
        var permission = task.full().permission();
        if (task.closed() || permission == null) return;
        var current = permission.start();
        var id = MongoValidationAdmissionStore.reportId(current.run());
        for (int i = 1; i < rows.size(); i++) {
            var row = rows.get(i);
            if (!id.equals(row.get("_id")) || !current.equals(start(row))) continue;
            var metadata = terminal(row);
            var known = pending.get(reference(current));
            if (metadata == null && known == null) return;
            var state = metadata == null ? known.state() : ValidationRunState.valueOf(metadata.getString(MongoValidationTerminalFields.STATE));
            if (ValidationReports.supportsDrain(state, current.run().mode())) rows.addFirst(rows.remove(i));
            return;
        }
    }

    @Override public Publication publish(RootWrite write) {
        Objects.requireNonNull(write); requireCluster(write.report()); admission.checkActive();
        if (admission.closing()) return Publication.CLOSED_OR_EXPIRED;
        var observed = write.check().observation().root();
        var operator = write.snapshot() == null ? null : write.snapshot().task().mappings().stream()
                .filter(mapping -> mapping.mappingId().equals(observed.mappingId())).findFirst()
                .orElseThrow(()->invalid("report.rootMapping")).operator();
        var payload = operator != null ? MongoValidationObservationCodec.operatorPayload(write.check(),operator)
                : MongoValidationObservationCodec.encode(write.check());
        var root = MongoValidationObservationCodec.root(write.check().observation().root());
        if (operator!=null) MongoValidationStoredObservation.validate(root, payload, write.snapshot());
        var id = new Document(REPORT_FIELD, MongoValidationAdmissionStore.reportId(write.report().run())).append("rootHash", new Binary(hash(encoded(root))));
        var next = rootDocument(write, id, root, payload);
        long bytes = encoded(next).length;
        if (bytes > MAX_ROOT_BYTES) throw MongoValidationObservationCodec.limit();
        next.put(BYTES_FIELD, bytes);
        return admission.transaction(session -> publishRoot(session, write, id, root, payload, next, bytes));
    }

    private Document rootDocument(RootWrite write, Document id, Document root, Document payload) {
        return new Document("_id", id).append(FORMAT_VERSION, 1).append(OPEN_VERSION, write.report().openVersion())
                .append("root", root).append(REVISION_FIELD, write.check().observation().revision()).append(PAYLOAD_FIELD, payload).append(BYTES_FIELD, 0L);
    }

    private Publication publishRoot(ClientSession session, RootWrite write, Document id, Document root,
            Document payload, Document next, long bytes) {
        var report = writableReport(session, write.report());
        if (report == null) return Publication.CLOSED_OR_EXPIRED;
        requireMatchingRootSnapshot(report, write.snapshot());
        var previous = differences.find(session, new Document("_id", id)).first();
        var replay = rootReplay(previous, write, root, payload);
        if (replay.outcome() != null) return replay.outcome();
        requireMappingNotFinalized(report, write);
        var accounting = rootAccounting(report, replay.retainedBytes(), bytes, previous != null);
        requireRootCapacity(report, accounting);
        persistRoot(session, write.report(), report, id, previous, next, accounting);
        return Publication.APPLIED;
    }

    private Document writableReport(ClientSession session, Report expected) {
        var report = report(session, expected);
        if (report == null || report.getBoolean(CLOSED)) return null;
        var start = MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION, Document.class));
        if (!admission.bornInTransaction(session, start)) return null;
        MongoValidationTaskCodec.requireWritableReport(report, start.task().pipelineId(), database);
        return report;
    }

    private static void requireMatchingRootSnapshot(Document report, ValidationRunSpec snapshot) {
        var comparison = report.get(SPEC_SNAPSHOT, Document.class);
        if (comparison != null && Integer.valueOf(MongoValidationTaskCodec.OPERATOR_FORMAT).equals(
                comparison.get("comparison", Document.class).get(FORMAT_VERSION))
                && (snapshot == null || !MongoValidationTaskCodec.run(snapshot).equals(comparison)))
            throw invalid("report.rootSnapshot");
    }

    private static RootReplay rootReplay(Document previous, RootWrite write, Document root, Document payload) {
        if (previous == null) return new RootReplay(null, 0);
        if (!Integer.valueOf(1).equals(previous.get(FORMAT_VERSION)) || !root.equals(previous.get("root"))
                || !Long.valueOf(write.report().openVersion()).equals(previous.get(OPEN_VERSION))
                || !(previous.get(REVISION_FIELD) instanceof Long revision) || revision < 1
                || !(previous.get(BYTES_FIELD) instanceof Long retained) || retained < 1 || retained > MAX_ROOT_BYTES
                || !(previous.get(PAYLOAD_FIELD) instanceof Document) || encoded(previous).length != retained)
            throw unreadable(ROOT_OBSERVATION_ERROR);
        long incoming = write.check().observation().revision();
        if (revision > incoming) return new RootReplay(Publication.STALE_OBSERVATION, retained);
        if (revision == incoming) {
            if (!payload.equals(previous.get(PAYLOAD_FIELD))) throw new TapstateException(ValidationError.INVALID_CONTRACT,
                    Map.of(ERROR_FIELD, "report.conflictingReplay"), null);
            return new RootReplay(Publication.DUPLICATE, retained);
        }
        return new RootReplay(null, retained);
    }

    private void requireMappingNotFinalized(Document report, RootWrite write) {
        if (!report.containsKey(AGGREGATES)) return;
        var spec = report.get(SPEC_SNAPSHOT, Document.class);
        if (aggregates(report, MongoValidationTaskCodec.run(spec), List.of()).stream()
                .anyMatch(value -> value.mappingId().equals(write.check().observation().root().mappingId())))
            throw invalid("report.mappingFinalized");
    }

    private static RootAccounting rootAccounting(Document report, long oldBytes, long bytes, boolean replacing) {
        long oldCount = number(report, ROOT_COUNT);
        long used = number(report, RESULT_BYTES);
        long version = number(report, PUBLICATION_REVISION);
        if (used < oldBytes || oldCount > MAX_STORED_ROOTS || used > MAX_REPORT_BYTES || replacing && oldCount == 0)
            throw unreadable("report-accounting");
        return new RootAccounting(oldCount + (replacing ? 0 : 1), used - oldBytes + bytes, version);
    }

    private static void requireRootCapacity(Document report, RootAccounting accounting) {
        var fixed = new Document(report);
        fixed.remove(OBSERVATION_METADATA);
        fixed.remove(TERMINAL_METADATA);
        if (accounting.count() > MAX_STORED_ROOTS
                || accounting.totalBytes() + encoded(fixed).length - tableFailureBytes(report) + terminalReserve(report) > MAX_REPORT_BYTES
                || accounting.version() == Long.MAX_VALUE) throw MongoValidationObservationCodec.limit();
    }

    private void persistRoot(ClientSession session, Report expected, Document report, Document id, Document previous,
            Document next, RootAccounting accounting) {
        var filter = original(expected, report).append(CLOSED, false).append(PUBLICATION_REVISION, accounting.version());
        var changes = new Document(ROOT_COUNT, accounting.count()).append(RESULT_BYTES, accounting.totalBytes())
                .append(PUBLICATION_REVISION, accounting.version() + 1);
        if (reports.updateOne(session, filter, new Document("$set", changes)).getMatchedCount() != 1)
            throw unreadable("report-write-fence");
        if (previous == null) differences.insertOne(session, next);
        else if (differences.replaceOne(session, new Document("_id", id).append(REVISION_FIELD, previous.get(REVISION_FIELD)), next)
                .getMatchedCount() != 1) throw unreadable("root-replacement");
    }

    private record RootReplay(Publication outcome, long retainedBytes) { }
    private record RootAccounting(long count, long totalBytes, long version) { }

    @Override public Seal seal(Report expected) {
        Objects.requireNonNull(expected); requireCluster(expected);
        return admission.transaction(session -> {
            var report = report(session, expected); if (report == null) return Seal.CLOSED_OR_EXPIRED;
            boolean closed = report.getBoolean(CLOSED);
            var start = MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION, Document.class));
            // Close the exact current permission where retained; a superseded/deleted task never redirects this report.
            admission.closeInTransaction(session, start);
            if (reports.updateOne(session, original(expected, report), new Document("$set", new Document(CLOSED, true))).getMatchedCount() != 1)
                throw unreadable("report-seal");
            return closed ? Seal.ALREADY_SEALED : Seal.SEALED;
        });
    }

    @Override public Publication publishCount(CountWrite write) {
        Objects.requireNonNull(write); requireCluster(write.report()); admission.checkActive();
        if (admission.closing()) return Publication.CLOSED_OR_EXPIRED;
        var check = write.check();
        var payload = new Document(FORMAT_VERSION, 1).append(MAPPING_ID, check.mappingId()).append(OUTPUT_ID, check.outputId())
                .append(SOURCE_COUNT, check.sourceCount()).append(TARGET_COUNT, check.targetCount())
                .append(SOURCE_READ, boundary(check.sourceRead())).append(TARGET_READ, boundary(check.targetRead()));
        if (encoded(payload).length > 8 * 1024) throw MongoValidationObservationCodec.limit();
        return admission.transaction(session -> {
            var report = report(session, write.report());
            if (report == null || report.getBoolean(CLOSED)) return Publication.CLOSED_OR_EXPIRED;
            var start = MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION, Document.class));
            if (!admission.bornInTransaction(session, start)) return Publication.CLOSED_OR_EXPIRED;
            MongoValidationTaskCodec.requireWritableReport(report, start.task().pipelineId(), database);
            admission.fenceCountWrite(session, start);
            if (!MongoValidationTaskCodec.run(write.snapshot()).equals(report.get(SPEC_SNAPSHOT)))
                throw new TapstateException(ValidationError.INVALID_CONTRACT, Map.of(ERROR_FIELD, "report.countSnapshot"), null);
            long previous = countSummaryBytes(report);
            long used = number(report, RESULT_BYTES);
            long version = number(report, PUBLICATION_REVISION);
            long failureBytes = tableFailureBytes(report);
            if (used != previous + failureBytes || number(report, ROOT_COUNT) != 0)
                throw unreadable(COUNT_SUMMARY_ACCOUNTING_ERROR);
            if (tableFailures(report, write.snapshot()).stream().anyMatch(failure -> failure.mappingId().equals(check.mappingId())))
                throw invalid(CONFLICTING_TABLE_OUTCOME);
            var summaries = new ArrayList<Document>();
            var seen = new java.util.HashSet<String>();
            boolean duplicate = false;
            if (report.containsKey(COUNT_SUMMARIES)) {
                if (!(report.get(COUNT_SUMMARIES) instanceof List<?> stored) || stored.size() > 1024) throw unreadable("count-summaries");
                for (var entry : stored) {
                    if (!(entry instanceof Document summary) || !Integer.valueOf(1).equals(summary.get(FORMAT_VERSION))
                            || !(summary.get(MAPPING_ID) instanceof String mapping) || encoded(summary).length > 8 * 1024)
                        throw unreadable(COUNT_SUMMARY_ERROR);
                    if (!seen.add(mapping) || write.snapshot().task().mappings().stream().noneMatch(declared ->
                            declared.mappingId().equals(mapping) && declared.outputId().equals(summary.get(OUTPUT_ID))))
                        throw unreadable(COUNT_SUMMARY_SCOPE_ERROR);
                    validateCount(summary, write.report());
                    if (mapping.equals(check.mappingId())) {
                        if (!payload.equals(summary)) throw new TapstateException(ValidationError.INVALID_CONTRACT,
                                Map.of(ERROR_FIELD, "report.conflictingCountReplay"), null);
                        duplicate = true;
                    }
                    summaries.add(summary);
                }
            }
            if (duplicate) return Publication.DUPLICATE;
            summaries.add(payload);
            if (summaries.size() > write.snapshot().task().mappings().size()) throw unreadable(COUNT_SUMMARY_SCOPE_ERROR);
            long bytes = encoded(new Document(COUNT_SUMMARIES, summaries)).length;
            if (previous > used || version == Long.MAX_VALUE) throw unreadable(COUNT_SUMMARY_ACCOUNTING_ERROR);
            long total = used - previous + bytes;
            if (bytes > 512 * 1024 || total > MAX_REPORT_BYTES) throw MongoValidationObservationCodec.limit();
            var changes = new Document(COUNT_SUMMARIES, summaries).append(COUNT_SUMMARY_BYTES, bytes)
                    .append(RESULT_BYTES, total).append(PUBLICATION_REVISION, version + 1);
            var replacement = new Document(report);
            replacement.putAll(changes);
            requireReportCapacity(replacement, bytes + failureBytes);
            if (reports.updateOne(session, original(write.report(), report).append(CLOSED, false).append(PUBLICATION_REVISION, version),
                    new Document("$set", changes)).getMatchedCount() != 1) throw unreadable("count-write-fence");
            return Publication.APPLIED;
        });
    }

    private static final String AGGREGATES = "aggregateSummaries";
    private static final String AGGREGATE_BYTES = "aggregateSummaryBytes";

    @Override public Publication publishAggregate(AggregateWrite write) {
        requireCluster(write.report());
        admission.checkActive();
        if (admission.closing()) return Publication.CLOSED_OR_EXPIRED;
        var spec = write.snapshot();
        var value = write.aggregate();
        return admission.transaction(session -> publishAggregate(session, write, spec, value));
    }

    private Publication publishAggregate(ClientSession session, AggregateWrite write, ValidationRunSpec spec,
            ValidationAggregate value) {
        var report = writableReport(session, write.report());
        if (report == null) return Publication.CLOSED_OR_EXPIRED;
        admission.fenceCountWrite(session, MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION, Document.class)));
        requireMatchingAggregateSnapshot(report, spec);
        var failures = tableFailures(report, spec);
        rejectAggregateFailure(failures, value);
        long previous = aggregateBytes(report);
        long failureBytes = tableFailureBytes(report);
        AggregateAccounting accounting = aggregateAccounting(report, previous, failureBytes);
        var replay = aggregateReplay(report, spec, failures, value);
        if (replay != null) return replay;
        var entries = aggregateEntries(report, spec, value);
        long bytes = encoded(new Document(AGGREGATES, entries)).length;
        var changes = new Document(AGGREGATES, entries).append(AGGREGATE_BYTES, bytes)
                .append(RESULT_BYTES, accounting.used() - previous + bytes)
                .append(PUBLICATION_REVISION, accounting.version() + 1);
        var replacement = new Document(report);
        replacement.putAll(changes);
        requireReportCapacity(replacement, bytes + failureBytes);
        requireRecoveryCapacity(replacement);
        persistAggregate(session, write.report(), report, changes, accounting.version());
        return Publication.APPLIED;
    }

    private static void requireMatchingAggregateSnapshot(Document report, ValidationRunSpec spec) {
        if (!MongoValidationTaskCodec.run(spec).equals(report.get(SPEC_SNAPSHOT))) throw invalid("report.aggregateSnapshot");
    }

    private static void rejectAggregateFailure(List<ValidationTableFailure> failures, ValidationAggregate value) {
        if (failures.stream().anyMatch(failure -> failure.mappingId().equals(value.mappingId())))
            throw invalid(CONFLICTING_TABLE_OUTCOME);
    }

    private static AggregateAccounting aggregateAccounting(Document report, long previous, long failureBytes) {
        long used = number(report, RESULT_BYTES);
        long version = number(report, PUBLICATION_REVISION);
        if (used < previous + failureBytes || used > MAX_REPORT_BYTES || version == Long.MAX_VALUE
                || report.containsKey(COUNT_SUMMARIES)) throw unreadable(AGGREGATE_ACCOUNTING);
        return new AggregateAccounting(used, version);
    }

    private static Publication aggregateReplay(Document report, ValidationRunSpec spec,
            List<ValidationTableFailure> failures, ValidationAggregate value) {
        for (var entry : aggregates(report, spec, failures)) {
            if (!entry.mappingId().equals(value.mappingId())) continue;
            if (!entry.equals(value)) throw invalid("report.conflictingAggregateReplay");
            return Publication.DUPLICATE;
        }
        return null;
    }

    private static List<Document> aggregateEntries(Document report, ValidationRunSpec spec, ValidationAggregate value) {
        var entries = new ArrayList<>(report.getList(AGGREGATES, Document.class, List.of()));
        int ordinal = mappingOrdinal(spec, value.mappingId());
        entries.add(new Document(FORMAT_VERSION, 1).append(ORDINAL, ordinal)
                .append("expected", value.expectedRoots()).append("present", value.presentExpectedRoots())
                .append("matched", value.matchedExpectedRoots()).append("extra", value.extraRoots())
                .append("duplicates", value.duplicateTargetRoots()).append("mismatched", value.contentMismatchedRoots())
                .append("sourceProblems", value.sourceProblemRoots()).append("uncompared", value.uncomparedRoots())
                .append("unsettled", value.unsettledRoots()));
        return entries;
    }

    private static int mappingOrdinal(ValidationRunSpec spec, String mappingId) {
        int ordinal = 0;
        while (!spec.task().mappings().get(ordinal).mappingId().equals(mappingId)) ordinal++;
        return ordinal;
    }

    private void persistAggregate(ClientSession session, Report report, Document stored, Document changes, long version) {
        var filter = original(report, stored).append(CLOSED, false).append(PUBLICATION_REVISION, version);
        if (reports.updateOne(session, filter, new Document("$set", changes)).getMatchedCount() != 1)
            throw unreadable("aggregate-write-fence");
    }

    private record AggregateAccounting(long used, long version) { }

    private static long aggregateBytes(Document row) {
        if (!row.containsKey(AGGREGATES)) {
            if (row.containsKey(AGGREGATE_BYTES)) throw unreadable(AGGREGATE_ACCOUNTING);
            return 0;
        }
        long bytes = number(row, AGGREGATE_BYTES);
        if (bytes != encoded(new Document(AGGREGATES, row.get(AGGREGATES))).length)
            throw unreadable(AGGREGATE_ACCOUNTING);
        return bytes;
    }

    private static List<ValidationAggregate> aggregates(Document row, ValidationRunSpec spec, List<ValidationTableFailure> failures) {
        if (!row.containsKey(AGGREGATES)) return List.of();
        var mappings = spec.task().mappings();
        if (!(row.get(AGGREGATES) instanceof List<?> entries) || entries.isEmpty() || entries.size() > mappings.size())
            throw unreadable("aggregate-scope");
        var seen = new java.util.HashSet<String>();
        failures.forEach(f -> seen.add(f.mappingId()));
        var result = new ArrayList<ValidationAggregate>(entries.size());
        for (var entry : entries) {
            if (!(entry instanceof Document d) || d.size() != 11 || !Integer.valueOf(1).equals(d.get(FORMAT_VERSION))
                    || !(d.get(ORDINAL) instanceof Integer index) || index < 0 || index >= mappings.size())
                throw unreadable("aggregate-format");
            var mapping = mappings.get(index);
            if (!ValidationAggregate.supports(spec, mapping) || !seen.add(mapping.mappingId())) throw unreadable("aggregate-scope");
            result.add(decodeAggregate(d, mapping));
        }
        return List.copyOf(result);
    }

    private static ValidationAggregate decodeAggregate(Document d, ValidationTaskSpec.Mapping mapping) {
        try {
            return new ValidationAggregate(mapping.mappingId(), mapping.outputId(), number(d, "expected"), number(d, "present"),
                    number(d, "matched"), number(d, "extra"), number(d, "duplicates"), number(d, "mismatched"),
                    number(d, "sourceProblems"), number(d, "uncompared"), number(d, "unsettled"));
        } catch (TapstateException failure) {
            if (failure.code() != ValidationError.INVALID_CONTRACT) throw failure;
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", "validation", ERROR_FIELD, "aggregate-counts"), failure);
        }
    }

    @Override public Publication publishTableFailure(TableFailureWrite write) {
        Objects.requireNonNull(write);
        requireCluster(write.report());
        admission.checkActive();
        if (admission.closing()) return Publication.CLOSED_OR_EXPIRED;
        var spec = write.snapshot();
        var failure = write.failure();
        var payload = new Document(ORDINAL, mappingOrdinal(spec, failure.mappingId())).append("side", failure.side().name())
                .append("code", failure.code()).append(MESSAGE_FIELD, failure.message());
        return admission.transaction(session -> publishTableFailure(session, write, spec, failure, payload));
    }

    private Publication publishTableFailure(ClientSession session, TableFailureWrite write, ValidationRunSpec spec,
            ValidationTableFailure failure, Document payload) {
        var report = writableReport(session, write.report());
        if (report == null) return Publication.CLOSED_OR_EXPIRED;
        admission.fenceCountWrite(session, MongoValidationAdmissionStore.decodeIdentity(report.get(ADMISSION, Document.class)));
        requireMatchingFailureSnapshot(report, spec);
        var previousFailures = tableFailures(report, spec);
        var replay = failureReplay(previousFailures, failure);
        if (replay != null) return replay;
        requireNoCountOrAggregateOutcome(report, spec, failure.mappingId());
        long previous = tableFailureBytes(report);
        long countBytes = countSummaryBytes(report) + aggregateBytes(report);
        FailureAccounting accounting = failureAccounting(report, spec, previous, countBytes);
        var failures = new ArrayList<>(report.getList(TABLE_FAILURES, Document.class, List.of()));
        failures.add(payload);
        long bytes = encoded(new Document(TABLE_FAILURES, failures)).length;
        var changes = new Document(TABLE_FAILURES, failures).append(TABLE_FAILURE_BYTES, bytes)
                .append(RESULT_BYTES, accounting.used() - previous + bytes)
                .append(PUBLICATION_REVISION, accounting.version() + 1);
        var replacement = new Document(report);
        replacement.putAll(changes);
        requireReportCapacity(replacement, bytes + countBytes);
        requireRecoveryCapacity(replacement);
        persistTableFailure(session, write.report(), report, changes, accounting.version());
        return Publication.APPLIED;
    }

    private static void requireMatchingFailureSnapshot(Document report, ValidationRunSpec spec) {
        if (!MongoValidationTaskCodec.run(spec).equals(report.get(SPEC_SNAPSHOT)))
            throw invalid("report.tableFailureSnapshot");
    }

    private static Publication failureReplay(List<ValidationTableFailure> existing, ValidationTableFailure failure) {
        for (var prior : existing) {
            if (!prior.mappingId().equals(failure.mappingId())) continue;
            if (!prior.equals(failure)) throw invalid("report.conflictingTableFailureReplay");
            return Publication.DUPLICATE;
        }
        return null;
    }

    private static void requireNoCountOrAggregateOutcome(Document report, ValidationRunSpec spec, String mappingId) {
        if (report.containsKey(COUNT_SUMMARIES)) {
            for (var summary : report.getList(COUNT_SUMMARIES, Document.class)) {
                if (mappingId.equals(summary.getString(MAPPING_ID))) throw invalid(CONFLICTING_TABLE_OUTCOME);
            }
        }
        if (aggregates(report, spec, List.of()).stream().anyMatch(value -> value.mappingId().equals(mappingId)))
            throw invalid(CONFLICTING_TABLE_OUTCOME);
    }

    private static FailureAccounting failureAccounting(Document report, ValidationRunSpec spec, long previous, long countBytes) {
        long used = number(report, RESULT_BYTES);
        long version = number(report, PUBLICATION_REVISION);
        boolean countNeedsEmptyReport = spec.method() == ValidationMethod.COUNT
                && (used != previous + countBytes || number(report, ROOT_COUNT) != 0);
        if (used < previous + countBytes || version == Long.MAX_VALUE || countNeedsEmptyReport)
            throw unreadable(TABLE_FAILURE_ACCOUNTING_ERROR);
        return new FailureAccounting(used, version);
    }

    private void persistTableFailure(ClientSession session, Report expected, Document report, Document changes, long version) {
        var filter = original(expected, report).append(CLOSED, false).append(PUBLICATION_REVISION, version);
        if (reports.updateOne(session, filter, new Document("$set", changes)).getMatchedCount() != 1)
            throw unreadable("table-failure-write-fence");
    }

    private record FailureAccounting(long used, long version) { }

    private static long tableFailureBytes(Document report) {
        if (!report.containsKey(TABLE_FAILURES)) {
            if (report.containsKey(TABLE_FAILURE_BYTES)) throw unreadable(TABLE_FAILURE_ACCOUNTING_ERROR);
            return 0;
        }
        long bytes = number(report, TABLE_FAILURE_BYTES);
        if (bytes != encoded(new Document(TABLE_FAILURES, report.get(TABLE_FAILURES))).length)
            throw unreadable(TABLE_FAILURE_ACCOUNTING_ERROR);
        return bytes;
    }

    private static List<ValidationTableFailure> tableFailures(Document report, ValidationRunSpec spec) {
        if (!report.containsKey(TABLE_FAILURES)) return List.of();
        var mappings = spec.task().mappings();
        if (!(report.get(TABLE_FAILURES) instanceof List<?> stored) || stored.isEmpty() || stored.size() > mappings.size())
            throw unreadable("table-failures");
        var ordinals = new java.util.HashSet<Integer>();
        var result = new ArrayList<ValidationTableFailure>(stored.size());
        for (var entry : stored) {
            if (!(entry instanceof Document row) || !row.keySet().equals(java.util.Set.of(ORDINAL, "side", "code", MESSAGE_FIELD))
                    || !(row.get(ORDINAL) instanceof Integer ordinal) || ordinal < 0 || ordinal >= mappings.size() || !ordinals.add(ordinal))
                throw unreadable("table-failure");
            try {
                result.add(new ValidationTableFailure(mappings.get(ordinal).mappingId(),
                        ValidationTableFailure.Side.valueOf(row.getString("side")), row.getString("code"), row.getString(MESSAGE_FIELD)));
            } catch (IllegalArgumentException | ClassCastException | NullPointerException | TapstateException bad) {
                throw unreadable("table-failure");
            }
        }
        return List.copyOf(result);
    }

    private static long countSummaryBytes(Document report) {
        if (!report.containsKey(COUNT_SUMMARIES)) {
            if (report.containsKey(COUNT_SUMMARY_BYTES)) throw unreadable(COUNT_SUMMARY_ACCOUNTING_ERROR);
            return 0;
        }
        long bytes = number(report, COUNT_SUMMARY_BYTES);
        if (bytes > 512 * 1024 || bytes != encoded(new Document(COUNT_SUMMARIES, report.get(COUNT_SUMMARIES))).length)
            throw unreadable(COUNT_SUMMARY_ACCOUNTING_ERROR);
        return bytes;
    }
    private Document referenced(ClientSession session,Reference reference){
        var id=new Document("clusterId",clusterId).append("pipelineId",reference.pipelineId()).append("taskId",reference.taskId())
                .append("runId",reference.runId());
        var row=decodeBounded(reports.withDocumentClass(RawBsonDocument.class).find(session,new Document("_id",id).append(OPEN_VERSION,reference.sequence())
                .append("admission.taskGeneration",reference.taskGeneration().toString()).append("admission.mode",reference.mode().name())).batchSize(1).first(),
                reports.getCodecRegistry().get(Document.class),MAX_REPORT_HEADER_BYTES,REPORT_BSON_SIZE);
        if(row!=null&&!reference(start(row)).equals(reference))throw unreadable("report-reference");return row;
    }
    /** One raw document is admitted before materializing nested BSON values; the existing collection codec is preserved. */
    static Document decodeBounded(RawBsonDocument raw,org.bson.codecs.Codec<Document> codec,int limit,String field){
        if(raw==null)return null;if(raw.getByteLength()>limit)throw unreadable(field);return raw.decode(codec);
    }
    private static io.tapstate.spi.store.ValidationReportAdmission.Start start(Document row){
        if(row==null||!Integer.valueOf(1).equals(row.get(FORMAT_VERSION))||!(row.get(ADMISSION) instanceof Document identity)
                ||!(row.get(CLOSED) instanceof Boolean)||!(row.get(OPEN_VERSION) instanceof Long sequence))throw unreadable(REPORT_FIELD);
        var start=MongoValidationAdmissionStore.decodeIdentity(identity);
        if(sequence!=start.sequence()||!MongoValidationAdmissionStore.reportId(start.run()).equals(row.get("_id")))throw unreadable("report-identity");
        return start;
    }
    private static Reference reference(io.tapstate.spi.store.ValidationReportAdmission.Start start){
        return new Reference(start.task().pipelineId(),start.task().taskId(),start.run().mode(),start.run().runId(),start.task().generation(),start.sequence());
    }
    private Snapshot snapshot(Document row){ return snapshot(row, null); }
    private Snapshot snapshot(Document row, ValidationRunSpec verified){
        try{
            var start = start(row);
            var spec = row.get(SPEC_SNAPSHOT, Document.class);
            if (spec == null) throw unreadable("report-specification");
            var specification = verified == null ? MongoValidationTaskCodec.run(spec) : verified;
            var terminal = terminal(row);
            var facts = terminal == null ? observation(row) : terminal;
            var counts = new ArrayList<ValidationCountCheck>();
            if(!specification.fingerprint().equals(start.run().specHash()))throw unreadable("report-specification");
            long summaryBytes = countSummaryBytes(row) + tableFailureBytes(row) + aggregateBytes(row);
            var failures = tableFailures(row, specification);
            var seen = failureMappings(failures);
            counts.addAll(countSummaries(row, start, specification, seen));
            long rootCount = number(row, ROOT_COUNT);
            long retained = number(row, RESULT_BYTES);
            validateSnapshotAccounting(row, specification, terminal, summaryBytes, rootCount, retained, seen);
            var totals = visibleAggregates(row, specification, failures, terminal);
            return new Snapshot(start,specification,row.getBoolean(CLOSED),terminal==null?null:ValidationRunState.valueOf(terminal.getString(STATE)),
                    terminal==null?null:java.time.Instant.parse(terminal.getString("knownAt")),terminalEnd(terminal),window(facts),
                    facts==null||!facts.containsKey(FAILURE)?null:failure(facts.get(FAILURE,Document.class)),rootCount,retained,counts,failures,
                    terminal!=null&&terminal.containsKey(STOP_REASON)?StopReason.valueOf(terminal.getString(STOP_REASON)):null,
                    generatedRootIds(terminal, specification), drainedAt(terminal), confirmation(terminal), monitorWindow(terminal), totals);
        }catch(RuntimeException bad){throw unreadable("report-snapshot");}
    }

    private static java.util.Set<String> failureMappings(List<ValidationTableFailure> failures) {
        var mappings = new java.util.HashSet<String>();
        failures.forEach(value -> mappings.add(value.mappingId()));
        return mappings;
    }

    private static List<ValidationCountCheck> countSummaries(Document row,
            io.tapstate.spi.store.ValidationReportAdmission.Start start, ValidationRunSpec specification, java.util.Set<String> seen) {
        if (!row.containsKey(COUNT_SUMMARIES)) return List.of();
        if (specification.method() != ValidationMethod.COUNT
                || !(row.get(COUNT_SUMMARIES) instanceof List<?> summaries)
                || summaries.size() > specification.task().mappings().size()) throw unreadable("count-summaries");
        var result = new ArrayList<ValidationCountCheck>(summaries.size());
        for (var entry : summaries) {
            result.add(countSummary(entry, start, specification, seen));
        }
        return List.copyOf(result);
    }

    private static ValidationCountCheck countSummary(Object entry,
            io.tapstate.spi.store.ValidationReportAdmission.Start start, ValidationRunSpec specification, java.util.Set<String> seen) {
        if (!(entry instanceof Document summary)) throw unreadable(COUNT_SUMMARY_ERROR);
        validateCount(summary, start.report());
        String mapping = summary.getString(MAPPING_ID);
        String output = summary.getString(OUTPUT_ID);
        boolean declared = specification.task().mappings().stream()
                .anyMatch(value -> value.mappingId().equals(mapping) && value.outputId().equals(output));
        if (!seen.add(mapping) || !declared) throw unreadable(COUNT_SUMMARY_SCOPE_ERROR);
        return new ValidationCountCheck(start.run(), mapping, output, number(summary, SOURCE_COUNT), number(summary, TARGET_COUNT),
                readBoundary(summary.get(SOURCE_READ, Document.class)), readBoundary(summary.get(TARGET_READ, Document.class)));
    }

    private static void validateSnapshotAccounting(Document row, ValidationRunSpec specification, Document terminal,
            long summaryBytes, long rootCount, long retained, java.util.Set<String> seen) {
        if (specification.method() == ValidationMethod.COUNT) {
            if (rootCount != 0 || retained != summaryBytes) throw unreadable(COUNT_SUMMARY_ACCOUNTING_ERROR);
            if (terminal != null && "COMPLETED".equals(terminal.get(STATE))
                    && seen.size() != specification.task().mappings().size()) throw unreadable("incomplete-count-report");
        }
        if (rootCount > MAX_STORED_ROOTS || retained < summaryBytes || retained > MAX_REPORT_BYTES)
            throw unreadable("report-accounting");
    }

    private static List<ValidationAggregate> visibleAggregates(Document row, ValidationRunSpec specification,
            List<ValidationTableFailure> failures, Document terminal) {
        var totals = aggregates(row, specification, failures);
        if (terminal == null || !"COMPLETED".equals(terminal.get(STATE)) || terminal.containsKey(STOP_REASON)
                || terminal.containsKey(FAILURE) || window(terminal) == null || window(terminal).finishedAt() == null)
            return List.of();
        return totals;
    }
    private static final String MONITOR_WINDOW = "monitorWindowV1";
    private static MonitorWindow monitorWindow(Document terminal) {
        if (terminal == null || !terminal.containsKey(MONITOR_WINDOW)) return null;
        var window = terminal.get(MONITOR_WINDOW, Document.class);
        if (window == null || window.size() != 7) throw unreadable("report-monitor-window");
        return new MonitorWindow(java.time.Instant.parse(window.getString("from")), java.time.Instant.parse(window.getString("through")),
                window.getLong("checked"), window.getLong("reads"), window.getLong("writes"), window.getLong("job"), window.getLong("execution"));
    }

    private static final String CONFIRMATION = "directStableWindowV1";
    private static Confirmation confirmation(Document terminal) {
        if (terminal == null || !terminal.containsKey(CONFIRMATION)) return null;
        var proof = terminal.get(CONFIRMATION, Document.class);
        if (proof == null || proof.size() != 4) throw unreadable("report-confirmation");
        return new Confirmation(java.time.Instant.parse(proof.getString("from")), java.time.Instant.parse(proof.getString("through")),
                proof.getLong("checked"), proof.getLong("different"));
    }
    private static final String GENERATED_ROOT_IDS = "generatedRootIdsV1";

    private static java.util.Set<String> generatedRootIds(Document terminal, ValidationRunSpec spec) {
        if (terminal == null || !terminal.containsKey(GENERATED_ROOT_IDS)) return java.util.Set.of();
        var mappings = spec.task().mappings();
        if (spec.mode() != ValidationMode.FULL || spec.method() != ValidationMethod.FULL_COLUMN
                || !(terminal.get(GENERATED_ROOT_IDS) instanceof Binary binary) || binary.getType() != 0
                || binary.length() > (mappings.size() + 7) / 8) throw unreadable("generated-root-ids");
        var bits = java.util.BitSet.valueOf(binary.getData());
        if (bits.isEmpty() || bits.length() > mappings.size() || (bits.length() + 7) / 8 != binary.length())
            throw unreadable("generated-root-ids");
        return bits.stream().mapToObj(i -> mappings.get(i).mappingId()).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private static java.time.Instant end(Document row,Map<Reference,io.tapstate.spi.store.ValidationControlStore.Status> pending){
        var terminal=terminal(row);if(terminal!=null)return terminalEnd(terminal);
        var known=pending.get(reference(start(row)));return known==null?null:known.endedAt();
    }
    private static java.time.Instant terminalEnd(Document terminal){
        if(terminal==null||!terminal.containsKey("endedAt"))return null;
        if(!(terminal.get("endedAt") instanceof Document value)||!value.keySet().equals(java.util.Set.of("seconds","nanos"))
                ||!(value.get("seconds") instanceof Long seconds)||!(value.get("nanos") instanceof Integer nanos)||nanos<0||nanos>999999999)throw unreadable("report-terminal-time");
        return java.time.Instant.ofEpochSecond(seconds,nanos);
    }
    private static java.time.Instant drainedAt(Document terminal) {
        if (terminal == null || !terminal.containsKey(DRAINED_AT)) return null;
        return java.time.Instant.parse(terminal.getString(DRAINED_AT));
    }

    private static Document terminal(Document row){
        if(row==null||!row.containsKey(TERMINAL_METADATA))return null;
        if(!(row.get(TERMINAL_METADATA) instanceof Document terminal)||!Integer.valueOf(1).equals(terminal.get(FORMAT_VERSION))
                ||!Boolean.TRUE.equals(row.getBoolean(CLOSED)))throw unreadable(REPORT_TERMINAL_ERROR);
        try{
            if(!ValidationRunState.valueOf(terminal.getString(STATE)).terminal()||number(terminal,COUNTING_GENERATION)<1)throw unreadable(REPORT_TERMINAL_ERROR);
            java.time.Instant.parse(terminal.getString("knownAt"));terminalEnd(terminal);window(terminal);
            if(terminal.containsKey(FAILURE))failure(terminal.get(FAILURE,Document.class));
            if(terminal.containsKey(EARLIER_FAILURE))failure(terminal.get(EARLIER_FAILURE,Document.class));
        }catch(RuntimeException bad){throw unreadable(REPORT_TERMINAL_ERROR);}
        return terminal;
    }
    private static Document window(ValidationReportMetadata.Window window){
        return new Document("startedAt",window.startedAt().toString()).append("finishedAt",window.finishedAt()==null?null:window.finishedAt().toString());
    }
    private static ValidationReportMetadata.Window window(Document terminal){
        if(terminal==null||!terminal.containsKey(WINDOW_FIELD))return null;
        var window=terminal.get(WINDOW_FIELD,Document.class);if(window==null||!window.keySet().equals(java.util.Set.of("startedAt","finishedAt")))throw unreadable("report-window");
        return new ValidationReportMetadata.Window(java.time.Instant.parse(window.getString("startedAt")),
                window.get("finishedAt")==null?null:java.time.Instant.parse(window.getString("finishedAt")));
    }
    private static Document failure(ValidationReportMetadata.Failure failure){
        var params=new Document();new java.util.TreeMap<>(failure.params()).forEach(params::put);
        return new Document("code",failure.code()).append("params",params).append("exceptionType",failure.exceptionType()).append(MESSAGE_FIELD,failure.message())
                .append("technical",failure.technical()).append("fatal",failure.fatal());
    }
    private static ValidationReportMetadata.Failure failure(Document failure){
        if(failure==null||!failure.keySet().equals(java.util.Set.of("code","params","exceptionType",MESSAGE_FIELD,"technical","fatal"))
                ||!(failure.get("params") instanceof Document params)||!(failure.get("fatal") instanceof Boolean fatal))throw unreadable("report-failure");
        var values=new java.util.TreeMap<String,String>();
        params.forEach((key,value)->{if(!(value instanceof String text))throw unreadable("report-failure-parameter");values.put(key,text);});
        return new ValidationReportMetadata.Failure(failure.getString("code"),values,failure.getString("exceptionType"),failure.getString(MESSAGE_FIELD),failure.getString("technical"),fatal);
    }
    private static int integer(Document row,String field){
        if(!(row.get(field) instanceof Integer value)||value<0||value>1024)throw unreadable(field);return value;
    }
    private static String rootHash(Document row){
        var id=row.get("_id",Document.class);if(id==null||!(id.get("rootHash") instanceof Binary hash)||hash.getData().length!=32)throw unreadable("root-id");
        return java.util.HexFormat.of().formatHex(hash.getData());
    }
    private static void validateRootHeader(Document row,Reference reference){
        if(!Integer.valueOf(1).equals(row.get(FORMAT_VERSION))||number(row,OPEN_VERSION)!=reference.sequence()||number(row,REVISION_FIELD)<1
                ||!(row.get("root") instanceof Document root)||!(row.get(PAYLOAD_FIELD) instanceof Document payload))throw unreadable(ROOT_OBSERVATION_ERROR);
        if(!rootHash(row).equals(java.util.HexFormat.of().formatHex(hash(encoded(root)))))throw unreadable("root-identity");
        if(!"LOCAL_OBSERVATION".equals(payload.getString("confirmation")))throw unreadable("root-observation-kind");
    }
    private static ValidationRoot validateRoot(Document row,Reference reference,ValidationRunSpec specification){
        try{
            validateRootHeader(row,reference);var bytes=encoded(row).length;
            if(number(row,BYTES_FIELD)!=bytes||bytes>MAX_ROOT_BYTES)throw unreadable("root-observation-accounting");
            return MongoValidationStoredObservation.validate(row.get("root",Document.class),row.get(PAYLOAD_FIELD,Document.class),specification);
        }catch(RuntimeException bad){throw unreadable(ROOT_OBSERVATION_ERROR);}
    }
    private static Map<String,Object> portable(Document document){
        if(document==null)throw unreadable("report-payload");var copied=new java.util.LinkedHashMap<String,Object>();
        document.forEach((key,value)->copied.put(key,portable(value,0)));return copied;
    }
    private static Object portable(Object value,int depth){
        if(depth>64)throw unreadable("report-payload-depth");
        if(value==null||value instanceof String||value instanceof Boolean||value instanceof Integer||value instanceof Long||value instanceof Double)return value;
        if(value instanceof Binary binary)return new ValidationValues.Binary(binary.getType()&255,binary.getData());
        if(value instanceof Document document){var copied=new java.util.LinkedHashMap<String,Object>();document.forEach((key,child)->copied.put(key,portable(child,depth+1)));return copied;}
        if(value instanceof List<?> list){var copied=new ArrayList<Object>();for(var child:list)copied.add(portable(child,depth+1));return copied;}
        throw unreadable("report-payload-type");
    }
    // Legacy recovery treats optional aggregate bytes as external results. Leave enough
    // room for that conservative total and the encoded terminal field on every open write.
    private static long terminalReserve(Document report) {
        return 80L * 1024 + (report.containsKey(AGGREGATES) ? 32 : 0);
    }

    private static void requireRecoveryCapacity(Document report) {
        if (!report.containsKey(AGGREGATES)) return;
        var fixed = new Document(report);
        fixed.remove(OBSERVATION_METADATA);
        long header = encoded(fixed).length + terminalReserve(report);
        if (header > MAX_REPORT_HEADER_BYTES || header + number(report, RESULT_BYTES) - tableFailureBytes(report) > MAX_REPORT_BYTES)
            throw MongoValidationObservationCodec.limit();
    }

    static void requireReportCapacity(Document report){
        requireReportCapacity(report,countSummaryBytes(report)+tableFailureBytes(report)+aggregateBytes(report));
    }
    private static void requireReportCapacity(Document report,long embeddedResults){
        long headerBytes=encoded(report).length;
        long retained=headerBytes+number(report,RESULT_BYTES)-embeddedResults;
        if(headerBytes>MAX_REPORT_HEADER_BYTES||retained>MAX_REPORT_BYTES)throw MongoValidationObservationCodec.limit();
    }
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of(ERROR_FIELD,field),null);}
    private static void validateCount(Document row, Report report) {
        try {
            if (!row.keySet().equals(java.util.Set.of(FORMAT_VERSION, MAPPING_ID, OUTPUT_ID, SOURCE_COUNT, TARGET_COUNT, SOURCE_READ, TARGET_READ)))
                throw unreadable(COUNT_SUMMARY_ERROR);
            if(!Integer.valueOf(1).equals(row.get(FORMAT_VERSION)))throw unreadable(COUNT_SUMMARY_ERROR);
            new io.tapstate.core.validation.ValidationCountCheck(report.run(), row.getString(MAPPING_ID), row.getString(OUTPUT_ID),
                    number(row, SOURCE_COUNT), number(row, TARGET_COUNT), readBoundary(row.get(SOURCE_READ, Document.class)),
                    readBoundary(row.get(TARGET_READ, Document.class)));
        } catch (RuntimeException invalid) { throw unreadable(COUNT_SUMMARY_ERROR); }
    }
    private static io.tapstate.core.validation.ValidationCheckEvent.ReadBoundary readBoundary(Document row) {
        if (row == null || !row.keySet().equals(java.util.Set.of("id", "contract", "startedAt", "finishedAt"))) throw unreadable("count-read");
        return new io.tapstate.core.validation.ValidationCheckEvent.ReadBoundary(row.getString("id"), row.getString("contract"),
                java.time.Instant.parse(row.getString("startedAt")), java.time.Instant.parse(row.getString("finishedAt")));
    }

    private static Document boundary(io.tapstate.core.validation.ValidationCheckEvent.ReadBoundary read) {
        return new Document("id", read.readId()).append("contract", read.contractVersion())
                .append("startedAt", read.startedAt().toString()).append("finishedAt", read.finishedAt().toString());
    }

    private Document report(ClientSession session, Report expected) {
        admission.requirePipeline(expected.run().owner().pipelineId());
        var row = reports.find(session, new Document("_id", MongoValidationAdmissionStore.reportId(expected.run()))).first();
        if (row == null) return null;
        if (!Integer.valueOf(1).equals(row.get(FORMAT_VERSION)) || !(row.get(ADMISSION) instanceof Document identity)
                || !(row.get(OPEN_VERSION) instanceof Long version) || !(row.get(CLOSED) instanceof Boolean)) throw unreadable(REPORT_FIELD);
        var start = MongoValidationAdmissionStore.decodeIdentity(identity);
        if (!start.report().equals(expected) || version != expected.openVersion()) return null;
        number(row, PUBLICATION_REVISION); number(row, ROOT_COUNT); number(row, RESULT_BYTES); return row;
    }
    private static Document original(Report report, Document row) {
        return new Document("_id", MongoValidationAdmissionStore.reportId(report.run())).append(OPEN_VERSION, report.openVersion()).append(ADMISSION, row.get(ADMISSION));
    }
    private void requireCluster(Report report) {
        if (!clusterId.equals(report.run().owner().clusterId())) throw new TapstateException(ValidationError.INVALID_CONTRACT, Map.of(ERROR_FIELD, "report.clusterId"), null);
    }
    private static long number(Document row, String field) {
        if (!(row.get(field) instanceof Long value) || value < 0) throw unreadable(field); return value;
    }
    private static byte[] encoded(Document value) {
        try (var buffer = new BasicOutputBuffer(); var writer = new BsonBinaryWriter(buffer)) {
            new DocumentCodec().encode(writer, value, EncoderContext.builder().build()); return buffer.toByteArray();
        }
    }
    private static byte[] hash(byte[] value) {
        try { return MessageDigest.getInstance("SHA-256").digest(value); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException("required SHA-256 implementation missing", impossible); }
    }
    private static TapstateException unreadable(String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "validation", ERROR_FIELD, field), null);
    }
}
