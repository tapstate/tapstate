package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationTaskStore;
import org.bson.BsonBinaryWriter;
import org.bson.Document;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import java.time.Instant;
import java.util.*;
import com.mongodb.client.MongoDatabase;

/** Explicit configuration encoding. Resource ids are values, never dynamic BSON field names. */
final class MongoValidationTaskCodec {
    static final int OPERATOR_FORMAT = 3;
    static final int MAX_TASK_BYTES = 256 * 1024;
    static final long MAX_PIPELINE_TASK_BYTES = 16L * 1024 * 1024;
    static final long MAX_CLUSTER_TASK_BYTES = 64L * 1024 * 1024;
    static final int CONTROL_BYTES = 16 * 1024;
    static final List<String> CONTROL_FIELDS = List.of("taskGeneration", "modes", "closed", "lastMutationId", "schedulingRevision", "schedulingCommandId");
    private MongoValidationTaskCodec() {}

    // Permissions are bound to exact live database handles, never to names, settings or client input.
    private static final Set<MongoDatabase> writers = Collections.newSetFromMap(new IdentityHashMap<>());

    static synchronized boolean canWrite(MongoDatabase database) {
        return writers.contains(database);
    }

    static synchronized AutoCloseable permit(MongoDatabase config, MongoDatabase cache) {
        if (config == null || cache == null || config == cache || writers.contains(config) || writers.contains(cache))
            throw new IllegalStateException("validation database pair already in use or missing");
        writers.add(config);
        writers.add(cache);
        return () -> {
            synchronized (MongoValidationTaskCodec.class) {
                writers.remove(config);
                writers.remove(cache);
            }
        };
    }

    record Definition(ValidationTaskSpec comparison, ValidationTaskStore.Settings settings) {}

    static Document initial(ValidationTaskStore.Create command) { return initial(command, true); }
    static Document initial(ValidationTaskStore.Create command, boolean covered) {
        return initial(command, covered, null);
    }
    static Document initial(ValidationTaskStore.Create command, boolean covered, MongoDatabase database) {
        requireWritable(command.comparison(), database);
        return new Document("_id", MongoValidationAdmissionStore.taskId(command.task())).append("formatVersion", covered ? 2 : 1)
                .append("taskGeneration", command.task().generation().toString()).append("revision", 1L).append("closed", false)
                .append("modes", new Document("full", initialMode(covered, 1L)).append("incremental", new Document("nextStartSequence", 1L)))
                .append("definition", definition(command.comparison(), command.settings())).append("lastMutationId", command.commandId().toString())
                .append("schedulingRevision", 1L).append("schedulingCommandId", command.commandId().toString());
    }

    static Document update(Document previous, ValidationTaskStore.Snapshot current, ValidationTaskStore.Update command) {
        return update(previous, current, command, null);
    }
    static Document update(Document previous, ValidationTaskStore.Snapshot current, ValidationTaskStore.Update command, MongoDatabase database) {
        requireWritable(command.comparison(), database);
        var next = revise(previous,current,command.commandId(),definition(command.comparison(),command.settings()));
        if (command.settings().incremental().firstCheckDelayMillis() != current.settings().incremental().firstCheckDelayMillis())
            next.append("schedulingRevision", current.schedulingRevision() + 1).append("schedulingCommandId", command.commandId().toString());
        return next;
    }

    static Document disableSchedule(Document previous,ValidationTaskStore.Snapshot current,UUID commandId) {
        var definition = new Document(previous.get("definition",Document.class));
        definition.put("full",new Document(definition.get("full",Document.class)).append("scheduleEnabled",false));
        return revise(previous,current,commandId,definition);
    }

    private static Document revise(Document previous,ValidationTaskStore.Snapshot current,UUID commandId,Document definition) {
        var next = new Document(previous).append("revision",current.revision()+1).append("lastMutationId",commandId.toString())
                .append("definition",definition);
        next.remove(MongoValidationAdmissionStore.ALERT_REFUSAL_ORDER);
        if (Integer.valueOf(2).equals(previous.get("formatVersion"))) {
            var modes = new Document(previous.get("modes", Document.class));
            modes.put("full", new Document(modes.get("full", Document.class)).append("scheduledAdmission", watermark(new ValidationTaskStore.ScheduledAdmission(current.revision() + 1, null, null, null))));
            next.put("modes", modes);
        }
        return next;
    }

    static Document initialMode(boolean covered, long revision) {
        var mode = new Document("nextStartSequence", 1L);
        if (covered) mode.put("scheduledAdmission", watermark(new ValidationTaskStore.ScheduledAdmission(revision, null, null, null)));
        return mode;
    }
    static Document watermark(ValidationTaskStore.ScheduledAdmission value) {
        return new Document("scopeRevision", value.scopeRevision()).append("lastDue", value.lastDue() == null ? null : value.lastDue().toString())
                .append("lastCommand", value.lastCommand() == null ? null : value.lastCommand().toString()).append("lastSequence", value.lastSequence());
    }
    static ValidationTaskStore.ScheduledAdmission watermark(Document value) {
        try {
        fields(value, "scopeRevision", "lastDue", "lastCommand", "lastSequence");
        if (bsonBytes(value) > 1024) throw unreadable();
        var due = value.get("lastDue"); var command = value.get("lastCommand"); var sequence = value.get("lastSequence");
        if (due != null && !(due instanceof String) || command != null && !(command instanceof String)
                || sequence != null && !(sequence instanceof Long)) throw unreadable();
        var result = new ValidationTaskStore.ScheduledAdmission(number(value, "scopeRevision"), due == null ? null : Instant.parse((String) due),
                command == null ? null : uuid(value, "lastCommand"), (Long) sequence);
        if (!watermark(result).equals(value)) throw unreadable(); return result;
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | java.time.DateTimeException | TapstateException invalid) { throw unreadable(); }
    }

    static ValidationTaskStore.Snapshot snapshot(Document row, String cluster) {
        try {
            var definitionRow = new Document(row);
            MongoValidationAdmissionStore.refusalOrders(row);
            definitionRow.remove(MongoValidationAdmissionStore.ALERT_REFUSAL_ORDER);
            fields(definitionRow, "_id", "formatVersion", "taskGeneration", "revision", "closed", "modes", "definition", "lastMutationId", "schedulingRevision", "schedulingCommandId");
            if (!Integer.valueOf(1).equals(row.get("formatVersion")) && !Integer.valueOf(2).equals(row.get("formatVersion"))) throw unreadable(); var identity = row.get("_id", Document.class); fields(identity, "clusterId", "pipelineId", "taskId");
            if (!cluster.equals(identity.get("clusterId"))) throw unreadable();
            var task = new ValidationReportAdmission.Task(cluster, identity.getString("pipelineId"), identity.getString("taskId"), uuid(row, "taskGeneration"));
            var definition = definition(row.get("definition", Document.class)); var modes = row.get("modes", Document.class); fields(modes, "full", "incremental");
            MongoValidationAdmissionStore.requireAdmissionBounds(row);
            var full = mode(modes.get("full", Document.class), Integer.valueOf(2).equals(row.get("formatVersion")));
            var watermark = full.scheduledAdmission();
            if (watermark != null && watermark.lastDue() != null && !ValidationScheduleIdentity.command(cluster, task.pipelineId(), task.taskId(), task.generation(),
                    watermark.scopeRevision(), watermark.lastDue()).equals(watermark.lastCommand())) throw unreadable();
            return new ValidationTaskStore.Snapshot(task, number(row, "revision"), uuid(row, "lastMutationId"), definition.comparison(), definition.settings(),
                    number(row, "schedulingRevision"), uuid(row, "schedulingCommandId"), bool(row, "closed"), full, mode(modes.get("incremental", Document.class), false));
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | java.time.DateTimeException | TapstateException invalid) { throw unreadable(); }
    }

    private static ValidationTaskStore.Mode mode(Document row, boolean covered) {
        var expected = new HashSet<>(Set.of("nextStartSequence")); if (covered) expected.add("scheduledAdmission");
        if (row != null && row.containsKey("permission")) expected.add("permission");
        if (row == null || !row.keySet().equals(expected)) throw unreadable();
        var permission = row.get("permission", Document.class); ValidationTaskStore.Permission current = null;
        if (permission != null) {
            fields(permission, "sequence", "phase", "identity"); var start = MongoValidationAdmissionStore.decodeIdentity(permission.get("identity", Document.class));
            if (start.sequence() != number(permission, "sequence")) throw unreadable();
            current = new ValidationTaskStore.Permission(start, ValidationTaskStore.Phase.valueOf(permission.getString("phase")));
        } else if (row.containsKey("permission")) throw unreadable();
        return new ValidationTaskStore.Mode(number(row, "nextStartSequence"), current, covered ? watermark(row.get("scheduledAdmission", Document.class)) : null);
    }

    static UUID uuid(Document row, String field) {
        var text = row.getString(field); var value = UUID.fromString(text);
        if (!value.toString().equals(text)) throw unreadable(); return value;
    }

    static Document definition(ValidationTaskSpec spec, ValidationTaskStore.Settings settings) {
        var full = settings.full();
        boolean keyInputsPresent = spec.mappings().stream().allMatch(mapping -> mapping.keys() != null && mapping.source().modelVersion() != null
                && mapping.target().modelVersion() != null && mapping.source().codecBinding() != null && mapping.target().codecBinding() != null);
        return new Document("formatVersion", 1).append("comparison", comparison(spec)).append("keyInputsPresent", keyInputsPresent)
                .append("full", new Document("method", full.method().name()).append("maxConcurrentTables", full.maxConcurrentTables())
                        .append("schedule", schedule(full.schedule())).append("scheduleEnabled", full.scheduleEnabled()).append("historyLimit", full.historyLimit()))
                .append("incremental", new Document("firstCheckDelayMillis", settings.incremental().firstCheckDelayMillis())
                        .append("historyLimit", settings.incremental().historyLimit()));
    }

    static Definition definition(Document row) {
        try {
            fields(row, "formatVersion", "comparison", "keyInputsPresent", "full", "incremental"); version(row);
            var full = row.get("full", Document.class); var incremental = row.get("incremental", Document.class);
            fields(full, "method", "maxConcurrentTables", "schedule", "scheduleEnabled", "historyLimit");
            fields(incremental, "firstCheckDelayMillis", "historyLimit");
            var result = new Definition(comparison(row.get("comparison", Document.class)), new ValidationTaskStore.Settings(
                    new ValidationTaskStore.Full(ValidationMethod.valueOf(full.getString("method")), integer(full, "maxConcurrentTables"),
                            schedule(full.get("schedule", Document.class)), bool(full, "scheduleEnabled"), integer(full, "historyLimit")),
                    new ValidationTaskStore.Incremental(number(incremental, "firstCheckDelayMillis"), integer(incremental, "historyLimit"))));
            result.comparison().requireFor(result.settings().full().method(), ValidationMode.FULL);
            if (!definition(result.comparison(), result.settings()).equals(row)) throw unreadable();
            return result;
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | java.time.DateTimeException | TapstateException invalid) { throw unreadable(); }
    }

    static void requireWritable(ValidationTaskSpec spec) {
        requireWritable(spec, null);
    }

    static void requireWritable(ValidationTaskSpec spec, MongoDatabase database) {
        if (spec.hasOperatorBindings() && !canWrite(database)) throw writesDisabled(spec.pipelineId());
    }

    static void requireWritableReport(Document report, String pipelineId) {
        requireWritableReport(report, pipelineId, null);
    }

    static void requireWritableReport(Document report, String pipelineId, MongoDatabase database) {
        if (report.get("specSnapshot") instanceof Document snapshot && snapshot.get("comparison") instanceof Document comparison
                && Integer.valueOf(OPERATOR_FORMAT).equals(comparison.get("formatVersion")) && !canWrite(database)) throw writesDisabled(pipelineId);
    }

    private static TapstateException writesDisabled(String pipelineId) {
        return new TapstateException(ValidationError.RULE_UNSUPPORTED,
                Map.of("node", pipelineId, "field", "validation", "rule", "operator comparison writes are disabled"), null);
    }

    static Document comparison(ValidationTaskSpec spec) {
        var dependencies = spec.dependencyHashes().entrySet().stream()
                .map(entry -> new Document("id", entry.getKey()).append("hash", entry.getValue())).toList();
        boolean operator = spec.hasOperatorBindings();
        int format = operator ? OPERATOR_FORMAT
                : spec.mappings().stream().anyMatch(mapping -> mapping.keys() != null && mapping.keys().deferred()) ? 2 : 1;
        return new Document("formatVersion", format).append("pipelineId", spec.pipelineId()).append("mappingRevision", spec.mappingRevision())
                .append("comparisonRulesVersion", spec.comparisonRulesVersion()).append("dependencies", dependencies)
                .append("mappings", spec.mappings().stream().map(mapping -> {
                    var row = new Document("mappingId", mapping.mappingId())
                            .append("outputKind", mapping.outputKind().name()).append("outputId", mapping.outputId())
                            .append("source", table(mapping.source())).append("target", table(mapping.target()))
                            .append("keys", encodeKeys(mapping.keys()));
                    if (operator) row.append("operator", mapping.operator() == null ? null : operator(mapping.operator()));
                    return row;
                }).toList())
                .append("fingerprint", spec.fingerprint());
    }

    static ValidationTaskSpec comparison(Document row) {
        try {
            fields(row, "formatVersion", "pipelineId", "mappingRevision", "comparisonRulesVersion", "dependencies", "mappings", "fingerprint");
            int format = integer(row, "formatVersion");
            if (format != 1 && format != 2 && format != OPERATOR_FORMAT) throw unreadable();
            var dependencies = new TreeMap<String, String>();
            for (var value : documents(row, "dependencies", 1024)) {
                fields(value, "id", "hash");
                if (dependencies.putIfAbsent(value.getString("id"), value.getString("hash")) != null) throw unreadable();
            }
            var mappings = new ArrayList<ValidationTaskSpec.Mapping>();
            for (var value : documents(row, "mappings", ValidationTaskSpec.MAX_MAPPINGS)) {
                if (format == OPERATOR_FORMAT) fields(value, "mappingId", "outputKind", "outputId", "source", "target", "keys", "operator");
                else fields(value, "mappingId", "outputKind", "outputId", "source", "target", "keys");
                var keys = value.get("keys", Document.class); ValidationTaskSpec.Keys bound = null;
                if (keys != null) {
                    if (format != 1 && keys.containsKey("sourcePaths")) {
                        fields(keys, "confirmationId", "sourcePaths", "targetPaths");
                        bound = ValidationTaskSpec.Keys.deferred(keys.getString("confirmationId"), paths(keys, "sourcePaths"), paths(keys, "targetPaths"));
                    } else {
                        fields(keys, "confirmationId", "source", "target");
                        bound = new ValidationTaskSpec.Keys(keys.getString("confirmationId"), keys(keys, "source"), keys(keys, "target"));
                    }
                }
                var operator = value.get("operator", Document.class);
                mappings.add(new ValidationTaskSpec.Mapping(value.getString("mappingId"), ValidationTaskSpec.OutputKind.valueOf(value.getString("outputKind")),
                        value.getString("outputId"), table(value.get("source", Document.class)), table(value.get("target", Document.class)),
                        bound, operator == null ? null : operator(operator)));
            }
            var result = new ValidationTaskSpec(row.getString("pipelineId"), dependencies, number(row, "mappingRevision"), row.getString("comparisonRulesVersion"), mappings);
            if (!comparison(result).equals(row)) throw unreadable();
            return result;
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | java.time.DateTimeException | TapstateException invalid) { throw unreadable(); }
    }

    private static Document operator(ValidationOperatorBinding binding) {
        var document = new Document("source", side(binding.source())).append("target", side(binding.target()))
                .append("comparisonKey", binding.comparisonKey().stream().map(component -> new Document("origin", component.origin().name())
                        .append("stepId", component.stepId()).append("binding", keys(List.of(component.binding())).getFirst())).toList())
                .append("relations", binding.relations().stream().map(MongoValidationTaskCodec::relation).toList())
                .append("rules", binding.rules().stream().map(rule -> new Document("stepId", rule.stepId())
                        .append("kind", rule.kind()).append("version", rule.version()).append("digest", rule.digest())).toList());
        if (!binding.branches().isEmpty()) document.append("branches",binding.branches().stream()
                .map(branch->new Document("table",table(branch.table())).append("read",side(branch.read()))).toList());
        return document;
    }

    private static Document relation(ValidationOperatorBinding.Relation relation) {
        var entry = new Document("id", relation.id())
                        .append("parentId", relation.parentId()).append("path", relation.path()).append("shape", relation.shape().name())
                        .append("source", table(relation.source())).append("parentKey", keys(relation.parentKey()))
                        .append("lookupKey", keys(relation.lookupKey())).append("sourceMemberKey", keys(relation.sourceMemberKey()))
                        .append("targetMemberKey", keys(relation.targetMemberKey())).append("artifactHash", relation.artifactHash())
                        .append("capabilityHash", relation.capabilityHash());
        if (relation.hasDistinctPhysicalKey()) entry.append("sourcePhysicalKey", keys(relation.sourcePhysicalKey()));
        return entry;
    }

    private static ValidationOperatorBinding operator(Document value) {
        var components = documents(value, "comparisonKey", ValidationKey.MAX_COMPONENTS).stream()
                .map(entry -> new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.valueOf(entry.getString("origin")),
                        entry.getString("stepId"), key(entry.get("binding", Document.class)))).toList();
        var relations = documents(value, "relations", ValidationOperatorBinding.MAX_RELATIONS).stream()
                .map(entry -> new ValidationOperatorBinding.Relation(entry.getString("id"), entry.getString("parentId"), strings(entry, "path", 32),
                        ValidationOperatorBinding.Shape.valueOf(entry.getString("shape")), table(entry.get("source", Document.class)),
                        keys(entry, "parentKey"), keys(entry, "lookupKey"), keys(entry, "sourceMemberKey"), keys(entry, "targetMemberKey"),
                        entry.getString("artifactHash"), entry.getString("capabilityHash"),
                        keys(entry, entry.containsKey("sourcePhysicalKey") ? "sourcePhysicalKey" : "sourceMemberKey"))).toList();
        var rules = documents(value, "rules", ValidationOperatorBinding.MAX_RULES).stream()
                .map(entry -> new ValidationOperatorBinding.Rule(entry.getString("stepId"), entry.getString("kind"),
                        entry.getString("version"), entry.getString("digest"))).toList();
        return new ValidationOperatorBinding(side(value.get("source", Document.class)), side(value.get("target", Document.class)),
                components, relations, rules, value.containsKey("branches") ?
                documents(value,"branches",ValidationOperatorBinding.MAX_RELATIONS).stream().map(entry->
                        new ValidationOperatorBinding.Branch(table(entry.get("table",Document.class)),
                                side(entry.get("read",Document.class)))).toList() : List.of());
    }

    private static Document side(ValidationOperatorBinding.Side value) {
        return new Document("strategy", value.strategy().name()).append("physicalKey", keys(value.physicalKey()))
                .append("artifactHash", value.artifactHash()).append("capabilityHash", value.capabilityHash());
    }

    private static ValidationOperatorBinding.Side side(Document value) {
        return new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.valueOf(value.getString("strategy")),
                keys(value, "physicalKey"), value.getString("artifactHash"), value.getString("capabilityHash"));
    }

    private static Document encodeKeys(ValidationTaskSpec.Keys value) {
        if (value == null) return null;
        var row = new Document("confirmationId", value.confirmationId());
        return value.deferred() ? row.append("sourcePaths", value.sourcePaths()).append("targetPaths", value.targetPaths())
                : row.append("source", keys(value.source())).append("target", keys(value.target()));
    }

    private static List<List<String>> paths(Document row, String field) {
        if (!(row.get(field) instanceof List<?> paths) || paths.size() > ValidationKey.MAX_COMPONENTS) throw unreadable();
        var result = new ArrayList<List<String>>(paths.size());
        for (Object value : paths) {
            if (!(value instanceof List<?> path) || path.isEmpty()) throw unreadable();
            var components = new ArrayList<String>(path.size());
            for (Object component : path) {
                if (!(component instanceof String text)) throw unreadable();
                components.add(text);
            }
            result.add(List.copyOf(components));
        }
        return List.copyOf(result);
    }

    static Document run(ValidationRunSpec spec) {
        return new Document("formatVersion", 1).append("mode", spec.mode().name()).append("method", spec.method().name())
                .append("comparison", comparison(spec.task())).append("fingerprint", spec.fingerprint());
    }

    static ValidationRunSpec run(Document row) {
        try {
            fields(row, "formatVersion", "mode", "method", "comparison", "fingerprint"); version(row);
            var spec = new ValidationRunSpec(comparison(row.get("comparison", Document.class)), ValidationMode.valueOf(row.getString("mode")),
                    ValidationMethod.valueOf(row.getString("method")));
            if (!run(spec).equals(row)) throw unreadable(); return spec;
        } catch (NullPointerException | ClassCastException | IllegalArgumentException | java.time.DateTimeException | TapstateException invalid) { throw unreadable(); }
    }

    private static Document table(ValidationTaskSpec.Table table) {
        return new Document("nodeId", table.nodeId()).append("sourceId", table.sourceId()).append("database", table.database()).append("schema", table.schema())
                .append("table", table.table()).append("modelVersion", table.modelVersion()).append("codecBinding", table.codecBinding());
    }
    private static ValidationTaskSpec.Table table(Document row) {
        fields(row, "nodeId", "sourceId", "database", "schema", "table", "modelVersion", "codecBinding");
        return new ValidationTaskSpec.Table(row.getString("nodeId"), row.getString("sourceId"), row.getString("database"), row.getString("schema"),
                row.getString("table"), row.getString("modelVersion"), row.getString("codecBinding"));
    }
    private static List<Document> keys(List<ValidationKeyBinding.Component> keys) {
        return keys.stream().map(key -> new Document("path", key.path()).append("domain", key.domain().name())
                .append("numericPolicy", key.numericPolicy().name()).append("logicalTypes", key.logicalTypes().stream().sorted().toList())).toList();
    }
    private static List<ValidationKeyBinding.Component> keys(Document row, String name) {
        var result = new ArrayList<ValidationKeyBinding.Component>();
        for (var value : documents(row, name, ValidationKey.MAX_COMPONENTS)) result.add(key(value));
        return result;
    }

    private static ValidationKeyBinding.Component key(Document value) {
        fields(value, "path", "domain", "numericPolicy", "logicalTypes");
        var path = strings(value, "path", 32); var types = strings(value, "logicalTypes", 32);
        if (new HashSet<>(types).size() != types.size()) throw unreadable();
        return new ValidationKeyBinding.Component(path, ValidationKey.Kind.valueOf(value.getString("domain")), Set.copyOf(types),
                ValidationKeyBinding.NumericPolicy.valueOf(value.getString("numericPolicy")));
    }
    private static Document schedule(ValidationSchedule schedule) {
        if (schedule == null) return null;
        if (schedule instanceof ValidationSchedule.Interval interval) return new Document("kind", "INTERVAL").append("every", interval.every())
                .append("unit", interval.unit().name()).append("anchor", interval.anchor().toString()).append("zoneId", interval.zoneId())
                .append("rulesVersion", ValidationSchedule.RULES_VERSION);
        var cron = (ValidationSchedule.Cron) schedule;
        return new Document("kind", "CRON").append("expression", cron.expression()).append("zoneId", cron.zoneId()).append("rulesVersion", ValidationSchedule.RULES_VERSION);
    }
    private static ValidationSchedule schedule(Document row) {
        if (row == null) return null;
        if (!ValidationSchedule.RULES_VERSION.equals(row.get("rulesVersion"))) throw unreadable();
        if ("INTERVAL".equals(row.get("kind"))) {
            fields(row, "kind", "every", "unit", "anchor", "zoneId", "rulesVersion");
            return new ValidationSchedule.Interval(number(row, "every"), ValidationSchedule.Unit.valueOf(row.getString("unit")),
                    Instant.parse(row.getString("anchor")), row.getString("zoneId"));
        }
        fields(row, "kind", "expression", "zoneId", "rulesVersion");
        if (!"CRON".equals(row.get("kind"))) throw unreadable();
        return new ValidationSchedule.Cron(row.getString("expression"), row.getString("zoneId"));
    }

    static int bsonBytes(Document value) {
        try (var buffer = new BasicOutputBuffer(); var writer = new BsonBinaryWriter(buffer)) {
            new DocumentCodec().encode(writer, value, EncoderContext.builder().build()); return buffer.getSize();
        }
    }
    /** The fixed definition reserves the complete admission envelope before any first run. */
    static long reservedBytes(Document row) {
        var body = new Document(row); CONTROL_FIELDS.forEach(body::remove);
        return Math.max(bsonBytes(row), (long) bsonBytes(body) + CONTROL_BYTES - 5);
    }
    static Document reservedBytesExpression() {
        var body = new Document("$arrayToObject", new Document("$filter", new Document("input", new Document("$objectToArray", "$$ROOT"))
                .append("as", "field").append("cond", new Document("$eq", List.of(new Document("$in", List.of("$$field.k", CONTROL_FIELDS)), false)))));
        return new Document("$toLong", new Document("$max", List.of(new Document("$bsonSize", "$$ROOT"),
                new Document("$add", List.of(new Document("$bsonSize", body), CONTROL_BYTES - 5)))));
    }
    private static List<Document> documents(Document row, String field, int maximum) {
        var values = row.getList(field, Document.class); if (values == null || values.size() > maximum) throw unreadable(); return values;
    }
    private static List<String> strings(Document row, String field, int maximum) {
        var values = row.getList(field, String.class); if (values == null || values.size() > maximum) throw unreadable(); return values;
    }
    private static int integer(Document row, String field) { if (!(row.get(field) instanceof Integer value)) throw unreadable(); return value; }
    private static long number(Document row, String field) { if (!(row.get(field) instanceof Long value)) throw unreadable(); return value; }
    private static boolean bool(Document row, String field) { if (!(row.get(field) instanceof Boolean value)) throw unreadable(); return value; }
    private static void version(Document row) { if (!Integer.valueOf(1).equals(row.get("formatVersion"))) throw unreadable(); }
    private static void fields(Document row, String... keys) { if (row == null || !row.keySet().equals(Set.of(keys))) throw unreadable(); }
    private static TapstateException unreadable() { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "validation", "field", "task-definition"), null); }
}
