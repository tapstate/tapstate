package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.DdlPolicy;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.model.RollupPick;
import io.tapstate.core.model.RollupResultType;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.core.model.ErrorPolicy;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.JoinEngine;
import io.tapstate.core.model.NestOrder;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PushElement;
import io.tapstate.core.model.PushFormat;
import io.tapstate.core.model.QueryElement;
import io.tapstate.core.model.QueryType;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.RenameCase;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.Storage;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.WriteMode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Projects a canonical Pipeline artifact and its resolved Sources into a structured view. */
public final class PipelineRepresentation {

    private static final String FIELDS_KEY = "fields";
    private static final String RENAME_KEY = "rename";
    private static final String PREFIX_KEY = "prefix";
    private static final String SUFFIX_KEY = "suffix";
    private static final String REPLACE_KEY = "replace";
    private static final String SOFT_DELETE_KEY = "soft_delete";

    private final PipelineDagProjection dagProjection = new PipelineDagProjection();

    /** Builds a Pipeline view while preserving the declared Source reference order. */
    public PipelineView toView(
            PipelineResource pipeline, String contentHash, List<PipelineSourceSummary> sourceSummaries) {
        return toView(pipeline, contentHash, sourceSummaries, null);
    }

    /** Builds a Pipeline view and attaches the latest optional runtime observation. */
    public PipelineView toView(
            PipelineResource pipeline,
            String contentHash,
            List<PipelineSourceSummary> sourceSummaries,
            PipelineStatus status) {
        return toView(pipeline, contentHash, sourceSummaries, status, null, null);
    }

    PipelineView toView(PipelineResource pipeline, String contentHash, List<PipelineSourceSummary> sourceSummaries,
            PipelineStatus status, PipelineOutputNames.Description resolved, ServeResource shared) {
        Objects.requireNonNull(pipeline, "pipeline");
        Objects.requireNonNull(contentHash, "contentHash");
        Objects.requireNonNull(sourceSummaries, "sourceSummaries");
        if (!pipeline.sources().stream().map(SourceRef::id).toList()
                .equals(sourceSummaries.stream().map(PipelineSourceSummary::id).toList())) {
            throw new IllegalArgumentException("source summaries must match declared pipeline source references");
        }
        List<PipelineSourceSummary> summaries = new ArrayList<>(sourceSummaries.size());
        for (int index = 0; index < sourceSummaries.size(); index++) {
            var source = sourceSummaries.get(index);
            var ref = pipeline.sources().get(index);
            summaries.add(new PipelineSourceSummary(source.id(), source.metadata(), source.connector(),
                    source.resolved(), ref.nodeConfig(), ref.alias(), readMode(ref), ref.startFrom()));
        }
        return new PipelineView(
                pipeline.id(),
                pipeline.metadata(),
                summaries,
                transformViews(pipeline.transforms()),
                viewValue(pipeline.view()),
                serveValue(pipeline.serve()),
                settingsValue(pipeline.settings()),
                pipeline.experimental(),
                dagProjection.project(pipeline, summaries, resolved, shared),
                contentHash,
                status);
    }

    /** Maps the structured editor payload back to the canonical Pipeline model. */
    public PipelineResource toModel(PipelineInput input, PipelineResource existing) {
        Objects.requireNonNull(input, "input");
        requireText(input.id(), "id");
        if (input.sources() == null) {
            throw malformed("sources must be provided");
        }
        try {
            return new PipelineResource(
                    input.id(),
                    input.metadata(),
                    sourceRefs(input.sources(), existing),
                    transforms(input.transforms()),
                    view(input.view()),
                    serve(input.serve()),
                    settings(input.settings()),
                    copyJson(input.experimental()));
        } catch (RuntimeException error) {
            if (error instanceof TapstateException diagnostic) {
                throw diagnostic;
            }
            throw malformed(error.getMessage());
        }
    }

    private static List<SourceRef> sourceRefs(List<Object> values, PipelineResource existing) {
        Map<String, SourceRef> previous = new LinkedHashMap<>();
        if (existing != null) {
            existing.sources().forEach(ref -> previous.putIfAbsent(ref.binding(), ref));
        }
        List<SourceRef> sources = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            Object value = values.get(index);
            String path = "sources[" + index + "]";
            if (value instanceof PipelineSourceSummary summary) {
                sources.add(SourceRef.of(summary.id(), summary.srs(), summary.nodeConfig(), summary.alias(), summary.startFrom()));
            } else if (value instanceof Map<?, ?>) {
                Map<String, Object> fields = object(value, path);
                String id = requiredText(fields, "id", path);
                String alias = fields.get("alias") == null ? null : requiredText(fields, "alias", path);
                Map<String, Object> nodeConfig = fields.containsKey("nodeConfig")
                        ? copyJson(object(fields.get("nodeConfig"), path + ".nodeConfig"))
                        : previousNodeConfig(previous, id, alias);
                Object mode = fields.get("srs");
                if (mode != null && !(mode instanceof Boolean)) {
                    throw new IllegalArgumentException(path + ".srs must be a boolean");
                }
                var held = previousRef(previous, id, alias);
                String startFrom = fields.containsKey("startFrom") || fields.containsKey("start_from")
                        ? textOrNull(value(fields, "start_from", "startFrom"), path + ".startFrom")
                        : previousStartFrom(previous, id, alias);
                sources.add(SourceRef.of(id, fields.containsKey("srs") ? (Boolean) mode : readMode(held),
                        nodeConfig, alias, startFrom));
            } else {
                String id = requiredString(value, path);
                var held = previousRef(previous, id, null);
                sources.add(SourceRef.of(id, readMode(held), previousNodeConfig(previous, id, null), null,
                        previousStartFrom(previous, id, null)));
            }
        }
        return List.copyOf(sources);
    }

    private static Map<String, Object> previousNodeConfig(Map<String, SourceRef> previous, String id, String alias) {
        SourceRef held = previousRef(previous, id, alias);
        return held == null ? Map.of() : held.nodeConfig();
    }

    private static SourceRef previousRef(Map<String, SourceRef> previous, String id, String alias) {
        SourceRef held = previous.get(alias == null ? id : alias);
        return held != null && held.id().equals(id) ? held : null;
    }

    private static Boolean readMode(SourceRef ref) {
        return ref instanceof SourceRef.Spec spec ? spec.srs() : null;
    }

    private static String previousStartFrom(Map<String, SourceRef> previous, String id, String alias) {
        SourceRef held = previous.get(alias == null ? id : alias);
        return held != null && held.id().equals(id) ? held.startFrom() : null;
    }

    private static List<Step> transforms(List<Map<String, Object>> values) {
        if (values == null) {
            return null;
        }
        List<Step> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            result.add(transform(values.get(index), "transforms[" + index + "]"));
        }
        return List.copyOf(result);
    }

    private static Step transform(Map<String, Object> value, String path) {
        Map<String, Object> step = object(value, path);
        requireNoOptions(step, path);
        String id = text(step.get("id"), path + ".id");
        Map<String, Object> body = objectOrNull(step.get("body"), path + ".body");
        Map<String, Object> payload = new LinkedHashMap<>();
        if (body != null) {
            payload.putAll(body);
        }
        for (Map.Entry<String, Object> entry : step.entrySet()) {
            if (!SetOf.STEP_META.contains(entry.getKey())) {
                payload.putIfAbsent(entry.getKey(), entry.getValue());
            }
        }
        String use = textOrNull(step.get("use"), path + ".use");
        FromClause from = fromClause(step.get("from"), path + ".from");
        ExecutionSpec execution = execution(step.get("execution"), path + ".execution");
        if (use != null) {
            return Step.use(id, use, from, execution);
        }
        String type = transformType(step.get("type"), body, path);
        TransformBody transform = body(type, payload, path);
        return Step.inline(id, from, transform, execution,
                copyJson(objectOrNull(step.get("experimental"), path + ".experimental")));
    }

    private static String transformType(Object raw, Map<String, Object> body, String path) {
        if (raw != null) {
            return text(raw, path + ".type");
        }
        if (body == null) {
            throw malformed(path + ".type is required");
        }
        if (body.containsKey("script")) {
            return "js";
        }
        // Read before map: both carry fields, and only an aggregate says how rows are grouped. One
        // with neither key has to name its type, as an unqualified fields map is a projection.
        if (body.containsKey("groupBy") || body.containsKey("where")) {
            return "aggregate";
        }
        if (body.containsKey(FIELDS_KEY) || body.containsKey(SOFT_DELETE_KEY) || body.containsKey("softDelete")) {
            return "map";
        }
        if (body.containsKey("expr")) {
            return "filter";
        }
        if (body.containsKey("root")) {
            return "nest";
        }
        if (body.containsKey("path")) {
            return "unwind";
        }
        if (body.containsKey("sql") || body.containsKey("engine")) {
            return "join";
        }
        if (body.isEmpty()) {
            return "union";
        }
        throw malformed(path + ".type is required");
    }

    static TransformBody body(String type, Map<String, Object> payload, String path) {
        return switch (type) {
            case "js" -> new TransformBody.Js(requiredText(payload, "script", path));
            case "map" -> mapBody(payload, path);
            case "filter" -> new TransformBody.Filter(requiredText(payload, "expr", path));
            case "union" -> new TransformBody.Union();
            case "aggregate" -> new TransformBody.Aggregate(
                    stringsOrNull(payload.get("key"), path + ".key"),
                    textOrNull(payload.get("where"), path + ".where"),
                    groupBy(payload.get("groupBy"), path + ".groupBy"),
                    rollupFields(requiredObject(payload, "fields", path), path + ".fields"));
            // An expansion's four optional keys are read as absent when absent, never defaulted:
            // this face round-trips what it wrote, and answering with a spelled-out false for a
            // key nobody wrote turns reading a pipeline into editing it.
            case "unwind" -> new TransformBody.Unwind(
                    requiredText(payload, "path", path),
                    textOrNull(value(payload, "include_array_index", "includeArrayIndex"),
                            path + ".include_array_index"),
                    booleanOrNull(value(payload, "preserve_null_and_empty_arrays",
                            "preserveNullAndEmptyArrays"), path + ".preserve_null_and_empty_arrays"),
                    textOrNull(value(payload, "element_key", "elementKey"), path + ".element_key"),
                    elementType(value(payload, "element_type", "elementType"),
                            path + ".element_type"),
                    textOrNull(value(payload, "source_id_field", "sourceIdField"), path + ".source_id_field"));
            case "nest" -> new TransformBody.Nest(
                    textOrNull(value(payload, "primary_key", "primaryKey"), path + ".primary_key"),
                    enumValue(value(payload, "order"), NestOrder.values(), NestOrder::yaml, path + ".order"),
                    integerOrNull(value(payload, "entries_in_memory", "entriesInMemory"), path + ".entries_in_memory"),
                    integerOrNull(value(payload, "max_elements_per_document", "maxElementsPerDocument"),
                            path + ".max_elements_per_document"),
                    nestRoot(requiredObject(payload, "root", path), path + ".root"));
            case "join" -> new TransformBody.Join(
                    enumValue(value(payload, "engine"), JoinEngine.values(), JoinEngine::yaml, path + ".engine"),
                    requiredText(payload, "sql", path));
            default -> throw malformed(path + ".type has unsupported transform type " + type);
        };
    }

    private static Map<String, FieldRule> fieldRules(Map<String, Object> values, String path) {
        Map<String, FieldRule> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            Object value = entry.getValue();
            if (Boolean.FALSE.equals(value)) {
                result.put(entry.getKey(), FieldRule.drop());
            } else if (value instanceof String string && string.startsWith("$")) {
                result.put(entry.getKey(), FieldRule.rename(string.substring(1)));
            } else if (value instanceof String string && string.startsWith("=")) {
                result.put(entry.getKey(), FieldRule.computed(string.substring(1)));
            } else if (value instanceof Map<?, ?> map) {
                Map<String, Object> typed = object(map, path + "." + entry.getKey());
                if (typed.isEmpty()) {
                    result.put(entry.getKey(), FieldRule.drop());
                } else if (typed.size() == 1 && typed.containsKey("sourceField")) {
                    result.put(entry.getKey(), FieldRule.rename(
                            requiredString(typed.get("sourceField"), path + "." + entry.getKey())));
                } else if (typed.size() == 1 && typed.containsKey("celExpr")) {
                    result.put(entry.getKey(), FieldRule.computed(
                            requiredString(typed.get("celExpr"), path + "." + entry.getKey())));
                } else if (typed.size() == 1 && typed.containsKey("value")) {
                    if (typed.get("value") == null) {
                        throw malformed(path + "." + entry.getKey() + ".value cannot be null");
                    }
                    result.put(entry.getKey(), FieldRule.literal(copyJsonValue(typed.get("value"))));
                } else {
                    result.put(entry.getKey(), FieldRule.literal(copyJsonValue(value)));
                }
            } else if (value != null) {
                result.put(entry.getKey(), FieldRule.literal(copyJsonValue(value)));
            } else {
                throw malformed(path + "." + entry.getKey() + " cannot be null");
            }
        }
        return Collections.unmodifiableMap(result);
    }

    private static List<Map<String, Object>> transformViews(List<Step> steps) {
        if (steps == null) {
            return null;
        }
        return steps.stream().map(PipelineRepresentation::transformView).toList();
    }

    private static Map<String, Object> transformView(Step step) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("id", step.id());
        value.put("from", fromValue(step.from()));
        if (step instanceof Step.Use use) {
            value.put("use", use.use());
        } else if (step instanceof Step.Inline inline) {
            value.put("type", inline.body().type());
            value.putAll(bodyValue(inline.body()));
            value.put("experimental", copyJson(inline.experimental()));
        }
        value.put("execution", executionValue(step.execution()));
        return Collections.unmodifiableMap(value);
    }

    /**
     * A node's execution block as the editor reads it, or null where the node says nothing. Absent parts
     * stay absent rather than being filled with the node type's defaults: which default applies is the
     * runtime's to report, beside whether the author wrote the value at all.
     */
    static Map<String, Object> executionValue(ExecutionSpec execution) {
        if (execution == null) {
            return null;
        }
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("parallelism", execution.parallelism());
        BatchSpec batch = execution.batch();
        if (batch == null) {
            value.put("batch", null);
        } else {
            Map<String, Object> limits = new LinkedHashMap<>();
            limits.put("maxRecords", batch.maxRecords());
            limits.put("maxWait", batch.maxWait());
            value.put("batch", Collections.unmodifiableMap(limits));
        }
        return Collections.unmodifiableMap(value);
    }

    /**
     * Reads a node's execution block from the editor payload, or null where there is none. The same rules
     * as the authored form hold: the parallelism is a cluster-wide target and nothing else - a per-member
     * count or a request to guess is refused by name rather than dropped, since a payload that lost it on
     * the way in would read as accepted and run at a width nobody asked for.
     */
    static ExecutionSpec execution(Object raw, String path) {
        Map<String, Object> value = objectOrNull(raw, path);
        if (value == null) {
            return null;
        }
        for (String key : value.keySet()) {
            if (!key.equals("parallelism") && !key.equals("batch")) {
                throw malformed(path + "." + key + " is not a field of execution; "
                        + "set parallelism (the cluster-wide target) or batch");
            }
        }
        Integer parallelism = boundedInteger(value.get("parallelism"), path + ".parallelism",
                1, ExecutionSpec.MAX_PARALLELISM);
        BatchSpec batch = null;
        Map<String, Object> limits = objectOrNull(value.get("batch"), path + ".batch");
        if (limits != null) {
            for (String key : limits.keySet()) {
                if (!java.util.Set.of("max_records", "maxRecords", "max_wait", "maxWait").contains(key)) {
                    throw malformed(path + ".batch." + key + " is not a field of batch; "
                            + "set maxRecords or maxWait");
                }
            }
            Integer maxRecords = boundedInteger(value(limits, "max_records", "maxRecords"),
                    path + ".batch.maxRecords", 1, BatchSpec.MAX_RECORDS_LIMIT);
            String maxWait = textOrNull(value(limits, "max_wait", "maxWait"), path + ".batch.maxWait");
            if (maxWait != null) {
                long millis = BatchSpec.durationMillis(maxWait);
                if (millis < 0 || millis > BatchSpec.MAX_WAIT_LIMIT_MILLIS) {
                    throw malformed(path + ".batch.maxWait must be a duration from 0ms to 60s, "
                            + "such as 0ms, 50ms or 2s; got '" + maxWait + "'");
                }
            }
            batch = maxRecords == null && maxWait == null ? null : new BatchSpec(maxRecords, maxWait);
        }
        return parallelism == null && batch == null ? null : new ExecutionSpec(parallelism, batch);
    }

    /** A whole number from {@code min} to {@code max}, or null where the value is absent. */
    private static Integer boundedInteger(Object value, String path, int min, int max) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Number number) || number.doubleValue() != number.longValue()
                || number.longValue() < min || number.longValue() > max) {
            throw malformed(path + " must be a whole number from " + min + " to " + max);
        }
        return number.intValue();
    }

    /** A map's fields may be absent only where soft_delete stands in for them, as in the document form. */
    private static TransformBody.MapProjection mapBody(Map<String, Object> payload, String path) {
        String softDelete = textOrNull(value(payload, SOFT_DELETE_KEY, "softDelete"), path + "." + SOFT_DELETE_KEY);
        if (softDelete != null && softDelete.isBlank()) {
            throw malformed(path + ".soft_delete must name a column");
        }
        Map<String, FieldRule> fields = softDelete != null && payload.get(FIELDS_KEY) == null
                ? Map.of()
                : fieldRules(requiredObject(payload, FIELDS_KEY, path), path + "." + FIELDS_KEY);
        if (softDelete != null && fields.containsKey(softDelete)) {
            throw malformed(path + ".soft_delete names a column also declared under fields");
        }
        return new TransformBody.MapProjection(fields, softDelete);
    }

    private static Map<String, Object> bodyValue(TransformBody body) {
        Map<String, Object> value = new LinkedHashMap<>();
        switch (body) {
            case TransformBody.Js js -> value.put("script", js.script());
            case TransformBody.MapProjection map -> {
                value.put(FIELDS_KEY, fieldRuleValues(map.fields()));
                if (map.softDelete() != null) {
                    value.put(SOFT_DELETE_KEY, map.softDelete());
                }
            }
            case TransformBody.Filter filter -> value.put("expr", filter.expr());
            // Every key, including the ones the author omitted: this face reports what a pipeline
            // is, and a key left out of the answer is indistinguishable from a key this face does
            // not know about - which is the reading a reader of an unfamiliar type arrives with.
            case TransformBody.Unwind unwind -> {
                value.put("path", unwind.path());
                value.put("includeArrayIndex", unwind.includeArrayIndex());
                value.put("preserveNullAndEmptyArrays", unwind.preserveNullAndEmptyArrays());
                value.put("elementKey", unwind.elementKey());
                value.put("elementType", unwind.elementType());
                value.put("sourceIdField", unwind.sourceIdField());
            }
            case TransformBody.Union ignored -> {
            }
            case TransformBody.Aggregate aggregate -> {
                value.put("key", aggregate.key());
                value.put("where", aggregate.where());
                value.put("groupBy", aggregate.groupBy());
                value.put("fields", rollupValues(aggregate.fields()));
            }
            case TransformBody.Nest nest -> {
                value.put("primaryKey", nest.primaryKey());
                value.put("order", nest.order() == null ? null : nest.order().name());
                value.put("entriesInMemory", nest.entriesInMemory());
                value.put("maxElementsPerDocument", nest.maxElementsPerDocument());
                value.put("root", nestRootValue(nest.root()));
            }
            case TransformBody.Join join -> {
                value.put("engine", join.engine().name());
                value.put("sql", join.sql());
            }
        }
        return value;
    }

    private static Map<String, Object> nestRootValue(NestRoot root) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("from", root.from());
        value.put("key", root.key());
        value.put("mode", root.mode());
        value.put("trackKeyChanges", root.trackKeyChanges());
        value.put("embed", embedValues(root.embed()));
        return Collections.unmodifiableMap(value);
    }

    private static List<Map<String, Object>> embedValues(List<Embed> embeds) {
        if (embeds == null) {
            return null;
        }
        return embeds.stream().map(embed -> {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("from", embed.from());
            value.put("on", embed.on());
            if (embed.orOn() != null) {
                value.put("orOn", embed.orOn());
            }
            value.put("as", embed.as() == null ? null : embed.as().name());
            if (embed.as() != EmbedAs.FLAT && embed.as() != EmbedAs.ROLLUP) {
                value.put("path", embed.path());
            }
            value.put("key", embed.key());
            value.put("arrayKey", embed.arrayKey());
            value.put("ignoreUpdates", embed.ignoreUpdates());
            value.put("trackKeyChanges", embed.trackKeyChanges());
            value.put("embed", embedValues(embed.embed()));
            value.put("rollup", rollupValues(embed.rollup()));
            return Collections.unmodifiableMap(value);
        }).toList();
    }

    /** Rollup fields in the shape they are written in: one function key carrying its argument, then options. */
    private static Map<String, Object> rollupValues(Map<String, RollupField> fields) {
        if (fields == null) {
            return null;
        }
        Map<String, Object> values = new LinkedHashMap<>();
        fields.forEach((name, field) -> {
            Map<String, Object> value = new LinkedHashMap<>();
            Object argument = field.argument();
            if (argument instanceof RollupPick pick) {
                Map<String, Object> picked = new LinkedHashMap<>();
                picked.put("value", pick.value());
                picked.put("by", pick.by());
                argument = Collections.unmodifiableMap(picked);
            }
            value.put(field.function().yaml(), argument);
            if (field.filter() != null) {
                value.put("filter", field.filter());
            }
            if (field.type() != null) {
                value.put("type", field.type().yaml());
            }
            if (field.defaultValue() != null) {
                value.put("default", field.defaultValue());
            }
            values.put(name, Collections.unmodifiableMap(value));
        });
        return Collections.unmodifiableMap(values);
    }

    private static Map<String, Object> fieldRuleValues(Map<String, FieldRule> rules) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (Map.Entry<String, FieldRule> entry : rules.entrySet()) {
            values.put(entry.getKey(), switch (entry.getValue()) {
                case FieldRule.Drop ignored -> false;
                case FieldRule.Rename rename -> "$" + rename.sourceField();
                case FieldRule.Computed computed -> "=" + computed.celExpr();
                case FieldRule.Literal literal -> copyJsonValue(literal.value());
            });
        }
        return Collections.unmodifiableMap(values);
    }

    private static Object fromValue(FromClause from) {
        return switch (from) {
            case FromClause.Flow flow -> flow.refs().stream().map(PipelineRepresentation::fromRefValue).toList();
            case FromClause.Aliases aliases -> {
                Map<String, Object> values = new LinkedHashMap<>();
                aliases.aliases().forEach((alias, ref) -> values.put(alias, fromRefValue(ref)));
                yield Collections.unmodifiableMap(values);
            }
        };
    }

    private static String fromRefValue(FromRef ref) {
        return switch (ref) {
            case FromRef.Literal literal -> literal.ref();
            case FromRef.Regex regex -> "/" + regex.pattern() + "/";
        };
    }

    private static Map<String, Object> viewValue(ViewBlock view) {
        if (view == null) {
            return null;
        }
        Map<String, Object> value = new LinkedHashMap<>();
        if (view instanceof ViewBlock.Use use) {
            value.put("id", use.id());
            value.put("from", fromRefValue(use.from()));
            value.put("use", use.use());
        } else if (view instanceof ViewBlock.Inline inline) {
            value.put("id", inline.id());
            value.put("from", fromRefValue(inline.from()));
            value.put("primaryKey", inline.primaryKey());
            value.put("storage", storageValue(inline.storage()));
            value.put("writeMode", inline.writeMode() == null ? null : inline.writeMode().name());
            value.put("onFullLoad", inline.onFullLoad() == null ? null : inline.onFullLoad().name());
            value.put("execution", executionValue(inline.execution()));
        }
        return Collections.unmodifiableMap(value);
    }

    private static Map<String, Object> storageValue(Storage storage) {
        if (storage == null) {
            return null;
        }
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("hot", storage.hot() == null ? null : Map.of("ttl", storage.hot().ttl()));
        if (storage.warm() == null) {
            value.put("warm", null);
        } else {
            Map<String, Object> warm = new LinkedHashMap<>();
            warm.put("collection", storage.warm().collection());
            warm.put("indexes", storage.warm().indexes());
            value.put("warm", Collections.unmodifiableMap(warm));
        }
        if (storage.cold() == null) {
            value.put("cold", null);
        } else {
            value.put("cold", Collections.singletonMap("partitionBy", storage.cold().partitionBy()));
        }
        return Collections.unmodifiableMap(value);
    }

    private static Map<String, Object> serveValue(ServeBlock serve) {
        if (serve == null) {
            return null;
        }
        Map<String, Object> value = new LinkedHashMap<>();
        if (serve instanceof ServeBlock.Use use) {
            value.put("id", use.id());
            value.put("from", fromValue(use.from()));
            value.put("use", use.use());
        } else if (serve instanceof ServeBlock.Inline inline) {
            value.put("id", inline.id());
            value.put("from", fromValue(inline.from()));
            value.put("sync", syncValues(inline.sync()));
            value.put("query", queryValues(inline.query()));
            value.put("push", pushValues(inline.push()));
        }
        return Collections.unmodifiableMap(value);
    }

    private static List<Map<String, Object>> syncValues(List<SyncElement> elements) {
        if (elements == null) {
            return null;
        }
        return elements.stream().map(element -> {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("id", element.id());
            value.put("source", element.source());
            value.put("writeMode", element.writeMode() == null ? null : element.writeMode().name());
            value.put(RENAME_KEY, renameValue(element.rename()));
            value.put("ddl", element.ddl() == null ? null : element.ddl().name());
            value.put("onFullLoad", element.onFullLoad() == null ? null : element.onFullLoad().name());
            value.put("execution", executionValue(element.execution()));
            if (element.matchFields() != null) {
                value.put("matchFields", element.matchFields());
            }
            if (element.matchFieldsByTable() != null) {
                value.put("matchFieldsByTable", element.matchFieldsByTable());
            }
            if (element.createsMatchIndex()) {
                value.put("createMatchIndex", true);
            }
            return Collections.unmodifiableMap(value);
        }).toList();
    }

    private static Map<String, Object> renameValue(RenameSpec rename) {
        if (rename == null) {
            return null;
        }
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("map", rename.map());
        value.put("case", rename.caseMode() == null ? null : rename.caseMode().name());
        value.put(PREFIX_KEY, rename.prefix());
        value.put(SUFFIX_KEY, rename.suffix());
        if (rename.literalTables() != null) value.put("literalTables", rename.literalTables());
        if (rename.replace() != null) {
            value.put(REPLACE_KEY, Map.of("from", rename.replace().from(), "to", rename.replace().to()));
        }
        return Collections.unmodifiableMap(value);
    }

    private static List<Map<String, Object>> queryValues(List<QueryElement> elements) {
        if (elements == null) {
            return null;
        }
        return elements.stream().map(element -> {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("type", element.type().name());
            value.put("backend", element.backend());
            return Collections.unmodifiableMap(value);
        }).toList();
    }

    private static List<Map<String, Object>> pushValues(List<PushElement> elements) {
        if (elements == null) {
            return null;
        }
        return elements.stream().map(element -> {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("id", element.id());
            value.put("source", element.source());
            value.put("topic", element.topic());
            value.put("format", pushFormatValue(element.format()));
            return Collections.unmodifiableMap(value);
        }).toList();
    }

    private static Object pushFormatValue(PushFormat format) {
        return switch (format) {
            case null -> null;
            case PushFormat.Cel cel -> "=" + cel.expr();
            case PushFormat.Fields fields -> fieldRuleValues(fields.fields());
        };
    }

    private static Map<String, Object> settingsValue(Settings settings) {
        if (settings == null) {
            return null;
        }
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("errorPolicy", settings.errorPolicy() == null ? null : settings.errorPolicy().name());
        value.put("batchSize", settings.batchSize());
        value.put("parallelism", settings.parallelism());
        value.put("schedule", settings.schedule());
        value.put("readMode", settings.readMode() == null ? null : settings.readMode().name());
        value.put("startFrom", settings.startFrom());
        return Collections.unmodifiableMap(value);
    }

    private static NestRoot nestRoot(Map<String, Object> value, String path) {
        return new NestRoot(
                requiredText(value, "from", path),
                stringsOrNull(value(value, "key"), path + ".key"),
                textOrNull(value(value, "mode"), path + ".mode"),
                booleanOrNull(value(value, "trackKeyChanges", "track_key_changes"), path + ".trackKeyChanges"),
                embeds(listOrNull(value(value, "embed"), path + ".embed"), path + ".embed"));
    }

    private static List<Embed> embeds(List<?> values, String path) {
        if (values == null) {
            return null;
        }
        List<Embed> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            String entryPath = path + "[" + index + "]";
            Map<String, Object> value = object(values.get(index), entryPath);
            EmbedAs as = enumValue(value.get("as"), EmbedAs.values(), EmbedAs::yaml, entryPath + ".as");
            String embedPath = textOrNull(value.get("path"), entryPath + ".path");
            List<String> key = stringsOrNull(value.get("key"), entryPath + ".key");
            List<String> arrayKey = stringsOrNull(
                    value(value, "arrayKey", "array_key"), entryPath + ".arrayKey");
            if (as == EmbedAs.FLAT && embedPath != null) {
                throw malformed(entryPath + ".path is forbidden when as is flat");
            }
            if (as == EmbedAs.FLAT && arrayKey != null) {
                throw malformed(entryPath + ".arrayKey is forbidden when as is flat");
            }
            if (as == EmbedAs.ROLLUP && embedPath != null) {
                throw malformed(entryPath + ".path is forbidden when as is rollup");
            }
            Map<String, RollupField> rollup = rollupFields(value.get("rollup"), entryPath + ".rollup");
            if ((as == EmbedAs.OBJECT || as == EmbedAs.FLAT) && rollup != null) {
                throw malformed(entryPath + ".rollup is forbidden when as is " + as.yaml());
            }
            if (as == EmbedAs.ROLLUP && (rollup == null || rollup.isEmpty())) {
                throw malformed(entryPath + ".rollup is required when as is rollup");
            }
            result.add(new Embed(
                    requiredText(value, "from", entryPath),
                    stringMap(requiredObject(value, "on", entryPath), entryPath + ".on"),
                    as,
                    as == EmbedAs.FLAT || as == EmbedAs.ROLLUP ? null : requiredText(value, "path", entryPath),
                    key,
                    arrayKey,
                    booleanOrNull(value(value, "ignoreUpdates", "ignore_updates"), entryPath + ".ignoreUpdates"),
                    booleanOrNull(value(value, "trackKeyChanges", "track_key_changes"), entryPath + ".trackKeyChanges"),
                    embeds(listOrNull(value(value, "embed"), entryPath + ".embed"), entryPath + ".embed"),
                    rollup,
                    alternatives(listOrNull(value(value, "orOn", "or_on"), entryPath + ".orOn"), entryPath + ".orOn")));
        }
        return List.copyOf(result);
    }

    /** An embed's orOn alternatives, each an object of child field to parent field; null when absent. */
    private static List<Map<String, String>> alternatives(List<?> values, String path) {
        if (values == null) {
            return null;
        }
        if (values.isEmpty()) {
            throw malformed(path + " must list at least one alternative");
        }
        List<Map<String, String>> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            String entryPath = path + "[" + index + "]";
            Map<String, String> alternative = stringMap(object(values.get(index), entryPath), entryPath);
            if (alternative.isEmpty()) {
                throw malformed(entryPath + " must map at least one field");
            }
            result.add(alternative);
        }
        return List.copyOf(result);
    }

    /** Group names to the expression each is computed from, in the order written. */
    private static Map<String, String> groupBy(Object raw, String path) {
        if (raw == null) {
            return Map.of();
        }
        Map<String, String> result = new LinkedHashMap<>();
        object(raw, path).forEach((name, expression) -> result.put(name, text(expression, path + "." + name)));
        return result;
    }

    /** Rollup fields read back from their written shape; exactly one function key per field. */
    private static Map<String, RollupField> rollupFields(Object raw, String path) {
        if (raw == null) {
            return null;
        }
        Map<String, Object> fields = object(raw, path);
        Map<String, RollupField> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String fieldPath = path + "." + entry.getKey();
            Map<String, Object> value = object(entry.getValue(), fieldPath);
            List<RollupFunction> functions = new ArrayList<>();
            for (String key : value.keySet()) {
                if (!List.of("filter", "type", "default").contains(key)) {
                    functions.add(RollupFunction.byYaml(key).orElseThrow(
                            () -> malformed(fieldPath + "." + key + " is not a rollup function; one of "
                                    + RollupFunction.spellings())));
                }
            }
            if (functions.size() != 1) {
                throw malformed(fieldPath + " must name exactly one rollup function");
            }
            RollupFunction function = functions.getFirst();
            Object argument = value.get(function.yaml());
            if (function == RollupFunction.FIRST || function == RollupFunction.LAST) {
                Map<String, Object> pick = object(argument, fieldPath + "." + function.yaml());
                Object by = pick.get("by");
                List<String> order = by instanceof String single ? List.of(single)
                        : stringsOrNull(by, fieldPath + "." + function.yaml() + ".by");
                if (order == null || order.isEmpty()) {
                    throw malformed(fieldPath + "." + function.yaml() + ".by is required");
                }
                argument = new RollupPick(requiredText(pick, "value", fieldPath + "." + function.yaml()), order);
            } else if (!(argument instanceof String) && !(function == RollupFunction.COUNT
                    && Boolean.TRUE.equals(argument))) {
                throw malformed(fieldPath + "." + function.yaml() + " must be an expression"
                        + (function == RollupFunction.COUNT ? " or true" : ""));
            }
            RollupResultType type = value.get("type") == null ? null
                    : enumValue(value.get("type"), RollupResultType.values(), RollupResultType::yaml,
                            fieldPath + ".type");
            result.put(entry.getKey(), RollupField.of(function, argument,
                    textOrNull(value.get("filter"), fieldPath + ".filter"), type, value.get("default")));
        }
        return result;
    }

    private static ViewBlock view(Map<String, Object> value) {
        if (value == null) {
            return null;
        }
        String path = "view";
        if (value.containsKey("schema")) {
            throw malformed("view.schema is not supported; remove the field");
        }
        String use = textOrNull(value.get("use"), path + ".use");
        FromRef from = fromRef(value(value, "from"), path + ".from");
        String id = textOrNull(value.get("id"), path + ".id");
        if (use != null) {
            if (value.get("execution") != null) {
                throw malformed(path + ".execution belongs to the view definition a use: reference names; "
                        + "set it there");
            }
            return new ViewBlock.Use(id, use, from);
        }
        return new ViewBlock.Inline(
                id == null ? "view" : id,
                from,
                textOrNull(value(value, "primary_key", "primaryKey"), path + ".primary_key"),
                storage(objectOrNull(value.get("storage"), path + ".storage")),
                enumValue(value(value, "write_mode", "writeMode"), WriteMode.values(), WriteMode::yaml,
                        path + ".writeMode"),
                enumValue(value(value, "on_full_load", "onFullLoad"), OnFullLoad.values(), OnFullLoad::yaml,
                        path + ".onFullLoad"),
                execution(value.get("execution"), path + ".execution"));
    }

    private static ServeBlock serve(Map<String, Object> value) {
        if (value == null) {
            return null;
        }
        String path = "serve";
        String use = textOrNull(value.get("use"), path + ".use");
        FromClause from = flowFrom(value(value, "from"), path + ".from");
        String id = textOrNull(value.get("id"), path + ".id");
        if (use != null) {
            return new ServeBlock.Use(id, use, from);
        }
        return new ServeBlock.Inline(
                id == null ? "serve" : id,
                from,
                sync(value.get("sync"), path + ".sync"),
                queries(value.get("query"), path + ".query"),
                pushes(value.get("push"), path + ".push"));
    }

    private static List<SyncElement> sync(Object raw, String path) {
        List<?> values = listOrNull(raw, path);
        if (values == null) {
            return null;
        }
        List<SyncElement> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            Map<String, Object> value = object(values.get(index), path + "[" + index + "]");
            requireNoOptions(value, path + "[" + index + "]");
            String id = textOrNull(value.get("id"), path + ".id");
            result.add(new SyncElement(
                    id == null ? "sync_" + (index + 1) : id,
                    requiredText(value, "source", path),
                    enumValue(value(value, "write_mode", "writeMode"), WriteMode.values(), WriteMode::yaml,
                            path + ".writeMode"),
                    rename(objectOrNull(value.get(RENAME_KEY), path + ".rename")),
                    enumValue(value.get("ddl"), DdlPolicy.values(), DdlPolicy::yaml, path + ".ddl"),
                    enumValue(value(value, "on_full_load", "onFullLoad"), OnFullLoad.values(), OnFullLoad::yaml,
                            path + ".onFullLoad"),
                    execution(value.get("execution"), path + "[" + index + "].execution"),
                    stringsOrNull(targetOption(value, "matchFields", "match_fields"), path + ".matchFields"),
                    stringListsOrNull(targetOption(value, "matchFieldsByTable", "match_fields_by_table"),
                            path + ".matchFieldsByTable"),
                    booleanTargetOption(value, "createMatchIndex", "create_match_index",
                            path + ".createMatchIndex") ? Boolean.TRUE : null));
        }
        return List.copyOf(result);
    }

    private static List<QueryElement> queries(Object raw, String path) {
        List<?> values = listOrNull(raw, path);
        if (values == null) {
            return null;
        }
        List<QueryElement> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            Map<String, Object> value = object(values.get(index), path + "[" + index + "]");
            result.add(new QueryElement(
                    enumValue(value.get("type"), QueryType.values(), QueryType::yaml, path + ".type"),
                    textOrNull(value.get("backend"), path + ".backend")));
        }
        return List.copyOf(result);
    }

    private static List<PushElement> pushes(Object raw, String path) {
        List<?> values = listOrNull(raw, path);
        if (values == null) {
            return null;
        }
        List<PushElement> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            Map<String, Object> value = object(values.get(index), path + "[" + index + "]");
            requireNoOptions(value, path + "[" + index + "]");
            result.add(new PushElement(
                    textOrNull(value.get("id"), path + ".id"),
                    requiredText(value, "source", path),
                    textOrNull(value.get("topic"), path + ".topic"),
                    pushFormat(value.get("format"), path + ".format")));
        }
        return List.copyOf(result);
    }

    private static PushFormat pushFormat(Object raw, String path) {
        if (raw == null) {
            return null;
        }
        if (raw instanceof String expression) {
            return PushFormat.cel(expression.startsWith("=") ? expression.substring(1) : expression);
        }
        return PushFormat.fields(fieldRules(object(raw, path), path));
    }

    private static RenameSpec rename(Map<String, Object> value) {
        if (value == null) {
            return null;
        }
        return rename(value, stringMap(objectOrNull(value.get("map"), "rename.map"), "rename.map"));
    }

    // The graph already stores explicit exceptions in tableMappings. Never fold the display
    // name of its first table back into the rule, even when the last rule has been cleared.
    static RenameSpec graphRename(Object raw, Map<String, String> mappings, boolean direct) {
        var rules = object(raw, RENAME_KEY);
        // Published copy rules include map even when no exceptions were configured.
        Object rawMap = direct ? rules.remove("map") : null;
        if (rawMap != null) {
            var published = new LinkedHashMap<String, String>();
            object(rawMap, "rename.map").forEach((key, value) -> {
                if (fromRef(key, "rename.map key") instanceof FromRef.Regex)
                    throw malformed("rename.map requires literal table names");
                published.put(key, requiredString(value, "rename.map entry"));
            });
            if (!published.isEmpty() && !mappings.isEmpty() && !mappings.equals(published))
                throw malformed("rename.map conflicts with tableMappings");
            if (mappings.isEmpty()) mappings = published;
        }
        if (direct && rules.get("literalTables") instanceof List<?> names && !mappings.isEmpty()) {
            for (Object name : names) {
                if (!(name instanceof String table) || !table.contains(".") || !mappings.containsKey(table))
                    throw malformed("rename.literalTables requires dotted rename.map keys");
            }
        }
        for (String key : rules.keySet()) {
            if (direct && "literalTables".equals(key)) continue;
            if (!java.util.Set.of(REPLACE_KEY, "case", PREFIX_KEY, SUFFIX_KEY).contains(key)) {
                throw malformed("rename contains an unsupported rule");
            }
        }
        if (rules.isEmpty() && mappings.isEmpty()) {
            return null;
        }
        return rename(rules, mappings.isEmpty() ? null : mappings);
    }

    private static RenameSpec rename(Map<String, Object> value, Map<String, String> mappings) {
        if (value.containsKey(REPLACE_KEY) && value.get(REPLACE_KEY) == null) {
            throw malformed("rename.replace must be an object");
        }
        return new RenameSpec(
                mappings,
                renameCase(value.get("case")),
                textOrNull(value.get(PREFIX_KEY), "rename.prefix"),
                textOrNull(value.get(SUFFIX_KEY), "rename.suffix"),
                replacement(objectOrNull(value.get(REPLACE_KEY), "rename.replace")),
                stringsOrNull(value.get("literalTables"), "rename.literalTables"));
    }

    // An invalid draft value must not be echoed in preview and publication errors.
    private static RenameCase renameCase(Object raw) {
        String text = textOrNull(raw, "rename.case");
        if (text == null) return null;
        for (RenameCase mode : RenameCase.values()) {
            if (mode.yaml().equals(text) || mode.name().equalsIgnoreCase(text)) return mode;
        }
        throw malformed("rename.case has an unsupported value");
    }

    private static RenameSpec.Replacement replacement(Map<String, Object> value) {
        if (value == null) {
            return null;
        }
        String from = textOrNull(value.get("from"), "rename.replace.from");
        String to = textOrNull(value.get("to"), "rename.replace.to");
        if (from == null || from.isEmpty()) {
            throw malformed("rename.replace.from must be non-empty");
        }
        if (to == null || value.size() != 2) {
            throw malformed("rename.replace requires exactly from and to");
        }
        return new RenameSpec.Replacement(from, to);
    }

    private static Storage storage(Map<String, Object> value) {
        if (value == null) {
            return null;
        }
        Map<String, Object> hot = objectOrNull(value.get("hot"), "storage.hot");
        Map<String, Object> warm = objectOrNull(value.get("warm"), "storage.warm");
        Map<String, Object> cold = objectOrNull(value.get("cold"), "storage.cold");
        return new Storage(
                hot == null ? null : new Storage.Hot(requiredText(hot, "ttl", "storage.hot")),
                warm == null ? null : new Storage.Warm(
                        requiredText(warm, "collection", "storage.warm"),
                        stringsOrNull(warm.get("indexes"), "storage.warm.indexes")),
                cold == null ? null : new Storage.Cold(
                        stringsOrNull(value(cold, "partition_by", "partitionBy"), "storage.cold.partitionBy")));
    }

    private static Settings settings(Map<String, Object> value) {
        if (value == null) {
            return null;
        }
        return new Settings(
                enumValue(value(value, "error_policy", "errorPolicy"), ErrorPolicy.values(), ErrorPolicy::yaml,
                        "settings.errorPolicy"),
                integerOrNull(value(value, "batch_size", "batchSize"), "settings.batchSize"),
                integerOrNull(value.get("parallelism"), "settings.parallelism"),
                textOrNull(value.get("schedule"), "settings.schedule"),
                enumValue(value(value, "read_mode", "readMode"), ReadMode.values(), ReadMode::yaml,
                        "settings.readMode"),
                textOrNull(value(value, "start_from", "startFrom"), "settings.startFrom"));
    }

    private static FromClause fromClause(Object raw, String path) {
        if (raw instanceof String) {
            return FromClause.list(fromRef(raw, path));
        }
        if (raw instanceof List<?> list) {
            List<FromRef> refs = new ArrayList<>(list.size());
            for (int index = 0; index < list.size(); index++) {
                refs.add(fromRef(list.get(index), path + "[" + index + "]"));
            }
            return new FromClause.Flow(refs);
        }
        if (raw instanceof Map<?, ?>) {
            Map<String, Object> aliases = object(raw, path);
            // Jackson's representation of the typed FromClause.Flow is {"refs":[...]}; accept
            // that shape as well as the editor's compact string/list/alias-map form.
            if (aliases.size() == 1 && aliases.containsKey("refs")) {
                return fromClause(aliases.get("refs"), path + ".refs");
            }
            Map<String, FromRef> refs = new LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : aliases.entrySet()) {
                refs.put(entry.getKey(), fromRef(entry.getValue(), path + "." + entry.getKey()));
            }
            return FromClause.aliases(refs);
        }
        throw malformed(path + " must be a string, list, or alias map");
    }

    private static FromClause flowFrom(Object raw, String path) {
        FromClause from = fromClause(raw, path);
        if (from instanceof FromClause.Flow) {
            return from;
        }
        throw malformed(path + " must be a string or list");
    }

    private static FromRef fromRef(Object raw, String path) {
        if (raw instanceof Map<?, ?>) {
            Map<String, Object> value = object(raw, path);
            if (value.size() == 1 && value.containsKey("ref")) {
                return fromRef(value.get("ref"), path + ".ref");
            }
            if (value.size() == 1 && value.containsKey("pattern")) {
                String pattern = requiredString(value.get("pattern"), path + ".pattern");
                return FromRef.regex(pattern);
            }
        }
        String value = requiredString(raw, path);
        return value.length() >= 2 && value.startsWith("/") && value.endsWith("/")
                ? FromRef.regex(value.substring(1, value.length() - 1))
                : FromRef.literal(value);
    }

    private static Map<String, String> stringMap(Map<String, Object> value, String path) {
        if (value == null) {
            return null;
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : value.entrySet()) {
            result.put(entry.getKey(), requiredString(entry.getValue(), path + "." + entry.getKey()));
        }
        return result;
    }

    static Object targetOption(Map<String, Object> config, String name, String alias) {
        if (config.containsKey(name) && config.containsKey(alias)
                && !Objects.equals(config.get(name), config.get(alias))) {
            throw new IllegalArgumentException("conflicting target options: " + name + " and " + alias);
        }
        Object value = config.getOrDefault(name, config.get(alias));
        if (value == null && (config.containsKey(name) || config.containsKey(alias))) {
            throw new IllegalArgumentException("target " + name + " cannot be null");
        }
        return value;
    }

    /** Reads an optional boolean target option, preferring camelCase over snake_case when both appear. */
    static boolean booleanTargetOption(Map<String, Object> config, String name, String alias, String path) {
        Object value = config.containsKey(name) ? config.get(name) : config.get(alias);
        if (value == null) {
            return false;
        }
        if (!(value instanceof Boolean flag)) {
            throw new IllegalArgumentException(path + " must be a boolean");
        }
        return flag;
    }

    private static Map<String, List<String>> stringListsOrNull(Object raw, String path) {
        if (raw == null) {
            return null;
        }
        Map<String, Object> value = object(raw, path);
        Map<String, List<String>> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : value.entrySet()) {
            String tablePath = path + "." + entry.getKey();
            if (entry.getValue() == null) {
                throw malformed(tablePath + " cannot be null");
            }
            result.put(entry.getKey(), stringsOrNull(entry.getValue(), tablePath));
        }
        return result;
    }

    private static List<String> stringsOrNull(Object raw, String path) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof List<?> values)) {
            throw malformed(path + " must be a list of strings");
        }
        List<String> result = new ArrayList<>(values.size());
        for (int index = 0; index < values.size(); index++) {
            result.add(requiredString(values.get(index), path + "[" + index + "]"));
        }
        return List.copyOf(result);
    }

    private static List<?> listOrNull(Object value, String path) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof List<?> list)) {
            throw malformed(path + " must be a list");
        }
        return list;
    }

    private static Map<String, Object> requiredObject(Map<String, Object> value, String key, String path) {
        return object(value.get(key), path + "." + key);
    }

    private static Map<String, Object> objectOrNull(Object value, String path) {
        return value == null ? null : object(value, path);
    }

    private static Map<String, Object> object(Object value, String path) {
        if (!(value instanceof Map<?, ?> map)) {
            throw malformed(path + " must be an object");
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw malformed(path + " contains a non-string key");
            }
            result.put(key, entry.getValue());
        }
        return result;
    }

    private static Object value(Map<String, Object> map, String... keys) {
        for (String key : keys) {
            if (map.containsKey(key)) {
                return map.get(key);
            }
        }
        return null;
    }

    private static String requiredText(Map<String, Object> map, String key, String path) {
        return requiredString(map.get(key), path + "." + key);
    }

    private static String requiredString(Object value, String path) {
        String result = textOrNull(value, path);
        if (result == null || result.isBlank()) {
            throw malformed(path + " is required");
        }
        return result;
    }

    private static String text(Object value, String path) {
        return requiredString(value, path);
    }

    private static String textOrNull(Object value, String path) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof String result)) {
            throw malformed(path + " must be a string");
        }
        return result;
    }

    private static Integer integerOrNull(Object value, String path) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Number number) || number.doubleValue() != number.intValue()) {
            throw malformed(path + " must be an integer");
        }
        return number.intValue();
    }

    private static Boolean booleanOrNull(Object value, String path) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Boolean result)) {
            throw malformed(path + " must be a boolean");
        }
        return result;
    }

    /**
     * An expansion's declared element type, refused here rather than carried on as text. The
     * declaration reaching this face has not been through the parser that checks it, so a word
     * outside the shared vocabulary would otherwise be written down and only be noticed - if at
     * all - as a target column nobody could build. Held as its lower-case spelling, the same as
     * every other side writes it.
     */
    private static String elementType(Object value, String path) {
        TapstateType declared = enumValue(
                value, TapstateType.values(), t -> t.name().toLowerCase(Locale.ROOT), path);
        return declared == null ? null : declared.name().toLowerCase(Locale.ROOT);
    }

    private static <E> E enumValue(Object value, E[] candidates, Function<E, String> spelling, String path) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof String text)) {
            throw malformed(path + " must be a string");
        }
        for (E candidate : candidates) {
            if (spelling.apply(candidate).equals(text)
                    || ((Enum<?>) candidate).name().equalsIgnoreCase(text)) {
                return candidate;
            }
        }
        throw malformed(path + " has unsupported value " + text);
    }

    private static Map<String, Object> copyJson(Map<String, Object> value) {
        return SourceDraft.copyJsonMap(value, true);
    }

    private static Object copyJsonValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> result = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String key)) {
                    throw malformed("JSON object contains a non-string key");
                }
                result.put(key, copyJsonValue(entry.getValue()));
            }
            return result;
        }
        if (value instanceof List<?> list) {
            return list.stream().map(PipelineRepresentation::copyJsonValue).toList();
        }
        return value;
    }

    private static void requireText(String value, String path) {
        requiredString(value, path);
    }

    /**
     * Options are the engine's own configuration and its vocabulary is empty today, so the model has
     * nowhere to put one. Refusing here rather than dropping it silently: a request that carries an
     * option and loses it on the way in reads as accepted and configures nothing. The source face
     * refuses the same key, and so does the authoring grammar; this face used to be the one that
     * took it and said nothing.
     */
    private static void requireNoOptions(Map<String, Object> value, String path) {
        Object options = value.get("options");
        if (options == null || (options instanceof Map<?, ?> map && map.isEmpty())) {
            return;
        }
        throw malformed(path + ".options carries no engine option today; remove the field");
    }

    private static TapstateException malformed(String reason) {
        String detail = reason == null || reason.isBlank() ? "invalid pipeline payload" : reason;
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", detail), null);
    }

    private static final class SetOf {
        /**
         * The keys a step carries in its own right. Everything else on a step is transform payload,
         * so a key dropped from here is not removed - it is re-read as payload. "options" stays for
         * that reason: the refusal above lets an empty one through, and without this entry that
         * empty map would arrive in the transform body.
         */
        private static final java.util.Set<String> STEP_META = java.util.Set.of(
                "id", "from", "type", "use", "options", "experimental", "body", "execution");

        private SetOf() {
        }
    }
}
