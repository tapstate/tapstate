package io.tapstate.core.dsl;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.sql.Expr;
import io.tapstate.core.sql.Expressions;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinTree;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Field provenance and row identity for an authored output. A candidate describes the source domain only. */
public record NodeModelEvidence(Map<String, Field> fields, List<Candidate> identities, Reason uncertainty,
        Map<String, Map<JsNodeModel.Case, ScriptExit>> scripts) {
    public record ScriptExit(Integer minEmissions, Integer maxEmissions, JsNodeModel.Diagnostic diagnostic,
            String detail,
            @JsonInclude(JsonInclude.Include.NON_NULL) Integer line,
            @JsonInclude(JsonInclude.Include.NON_NULL) Integer column) {
        public ScriptExit(Integer minEmissions, Integer maxEmissions, JsNodeModel.Diagnostic diagnostic, String detail) {
            this(minEmissions, maxEmissions, diagnostic, detail, null, null);
        }
    }

    public NodeModelEvidence(Map<String, Field> fields, List<Candidate> identities, Reason uncertainty) {
        this(fields, identities, uncertainty, Map.of());
    }

    public enum Nullability { NON_NULL, MAY_BE_NULL, NULL_ONLY, UNKNOWN }
    public enum Presence { REQUIRED, CONDITIONAL, UNKNOWN }
    public enum Kind { PRIMARY_KEY, UNIQUE_INDEX }
    public enum Reason { INCOMPLETE_COMPONENTS, NULLABILITY_UNPROVEN, PARTIAL_OR_UNVERIFIED_INDEX,
        MULTIPLE_INPUTS, OPERATOR_IDENTITY_UNPROVEN, PARTIAL_EMBED_MODEL, ELEMENT_UNIQUENESS_UNPROVEN, UNKNOWN_OUTPUT, JS_PARTIAL, JS_NO_ROWS }

    public record Origin(String source, String table, String field) {}
    public record Field(TapstateType type, Nullability nullability, Presence presence, Origin origin) {}

    /** Only discovered unique indexes and primary keys belong here. Index coverage is independent of nullability. */
    public record SourceIdentity(Kind kind, List<String> fields, boolean coversEveryRow, boolean requiredComponents) {
        public SourceIdentity(Kind kind, List<String> fields, boolean coversEveryRow) {
            this(kind, fields, coversEveryRow, false);
        }

        public SourceIdentity {
            Objects.requireNonNull(kind);
            fields = List.copyOf(fields);
            if (fields.isEmpty() || new LinkedHashSet<>(fields).size() != fields.size()) {
                throw new IllegalArgumentException("a source identity requires distinct ordered fields");
            }
        }
    }

    /** The locator added to the parent key at an individual expansion. */
    public record Expansion(String node, String path, String locator) {}

    /** One set of equivalent output names per ordered source component, without expanding their Cartesian product. */
    public record Candidate(String source, String table, SourceIdentity sourceIdentity,
            List<Expansion> expansions, List<List<String>> outputNames, Reason unavailable) {
        public Candidate {
            expansions = List.copyOf(expansions);
            outputNames = outputNames.stream().map(List::copyOf).toList();
        }

        public boolean matches(List<String> fields) {
            if (unavailable != null || fields.size() != outputNames.size()) return false;
            for (int i = 0; i < fields.size(); i++) {
                if (!outputNames.get(i).contains(fields.get(i))) return false;
            }
            return true;
        }

        boolean matchesSet(List<String> fields) {
            if (unavailable != null || fields.size() != outputNames.size()) return false;
            var distinct = new LinkedHashSet<>(fields);
            if (distinct.size() != fields.size()) return false;
            return outputNames.stream().allMatch(component -> component.stream().anyMatch(distinct::contains));
        }
    }

    public NodeModelEvidence {
        fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
        identities = List.copyOf(identities);
        var exits = new LinkedHashMap<String, Map<JsNodeModel.Case, ScriptExit>>();
        scripts.forEach((name, rows) -> {
            // Checkpoints can resume in another JVM. The same event cases must serialize in the same order.
            var ordered = new java.util.EnumMap<JsNodeModel.Case, ScriptExit>(JsNodeModel.Case.class);
            rows.forEach((kind, exit) -> ordered.put(kind, java.util.Objects.requireNonNull(exit)));
            exits.put(name, Collections.unmodifiableMap(ordered));
        });
        scripts = Collections.unmodifiableMap(exits);
    }

    public static NodeModelEvidence source(NodeModelDerivation.SourceNode source, List<SourceIdentity> constraints) {
        var columns = source.model();
        if (columns == null || !columns.known()) return unknown();
        var requiredFields = new LinkedHashSet<String>();
        for (var key : constraints) {
            if ((key.kind() == Kind.PRIMARY_KEY || key.requiredComponents()) && key.coversEveryRow()
                    && columns.columns().keySet().containsAll(key.fields())) {
                requiredFields.addAll(key.fields());
            }
        }
        var fields = new LinkedHashMap<String, Field>();
        columns.columns().forEach((name, type) -> {
            boolean required = requiredFields.contains(name) || !DeclaredColumnType.nullableOf(type);
            fields.put(name, new Field(DeclaredColumnType.typeOf(type), required ? Nullability.NON_NULL : Nullability.UNKNOWN,
                    required ? Presence.REQUIRED : Presence.UNKNOWN, new Origin(source.sourceId(), source.table(), name)));
        });
        return new NodeModelEvidence(fields, candidates(source, constraints, fields), null);
    }

    record Input(String name, NodeModelEvidence model) {}

    static NodeModelEvidence transform(String node, Object operator, NodeColumns output, List<Input> named, JoinPlan join) {
        var derived = transfer(node, operator, output, named, join);
        return withScriptHistory(derived, named);
    }

    static NodeModelEvidence withScriptHistory(NodeModelEvidence output, List<Input> inputs) {
        if (inputs.stream().noneMatch(input -> !input.model.scripts.isEmpty())) return output;
        var scripts = new LinkedHashMap<String, Map<JsNodeModel.Case, ScriptExit>>();
        inputs.forEach(input -> scripts.putAll(input.model.scripts));
        scripts.putAll(output.scripts);
        return new NodeModelEvidence(output.fields, output.identities, output.uncertainty, scripts);
    }

    private static NodeModelEvidence transfer(String node, Object operator, NodeColumns output, List<Input> named, JoinPlan join) {
        var inputs = named.stream().map(Input::model).toList();
        if (!output.known()) return unknown();
        if (inputs.size() == 1 && inputs.getFirst().uncertainty == Reason.JS_NO_ROWS
                && !(operator instanceof TransformBody.Aggregate)) return inputs.getFirst();
        if (operator instanceof TransformBody.Nest nest) return nested(nest, named);
        if (operator instanceof TransformBody.Join && join != null) return joined(join, named);
        if (inputs.size() == 1 && operator instanceof TransformBody.Unwind unwind) {
            return expanded(node, unwind, output, inputs.getFirst());
        }
        if (inputs.size() == 1 && (operator instanceof TransformBody.Filter
                || operator instanceof TransformBody.Union
                || operator instanceof ViewBlock.Inline)) {
            return inputs.getFirst();
        }
        if (inputs.size() == 1 && operator instanceof TransformBody.MapProjection map) {
            var input = inputs.getFirst();
            if (input.uncertainty == Reason.UNKNOWN_OUTPUT) return unknown();
            var fields = new LinkedHashMap<String, Field>();
            var rules = map.outputFields();
            var copies = new LinkedHashMap<String, List<String>>();
            // Assembly evidence can carry additional embedded fields outside the legacy column history.
            var names = new LinkedHashSet<>(output.columns().keySet());
            var consumed = new LinkedHashSet<String>();
            rules.forEach((name, rule) -> {
                if (rule instanceof FieldRule.Rename rename) {
                    consumed.add(rename.sourceField());
                    if (input.fields.containsKey(rename.sourceField())) names.add(name);
                }
            });
            for (var name : input.fields.keySet()) {
                var rule = rules.get(name);
                boolean fallsThrough = rule == null || rule instanceof FieldRule.Rename rename
                        && !input.fields.containsKey(rename.sourceField());
                if (!consumed.contains(name) && fallsThrough) names.add(name);
            }
            for (var name : names) {
                var rule = rules.get(name);
                var field = projectedField(name, output.columns().get(name), rule, input.fields, consumed);
                fields.put(name, field);
                String from = rule instanceof FieldRule.Rename rename && input.fields.containsKey(rename.sourceField())
                        ? rename.sourceField() : name;
                if (field == input.fields.get(from)) {
                    copies.computeIfAbsent(from, ignored -> new ArrayList<>()).add(name);
                }
            }
            return new NodeModelEvidence(fields, project(input.identities, copies), input.uncertainty);
        }
        if (inputs.stream().anyMatch(input -> input.uncertainty == Reason.UNKNOWN_OUTPUT)) return unknown();
        var fields = new LinkedHashMap<String, Field>();
        if (operator instanceof TransformBody.Union) {
            var names = new LinkedHashSet<>(output.columns().keySet());
            for (var input : inputs) names.addAll(input.fields.keySet());
            for (var name : names) {
                fields.put(name, unionField(name, output.columns().get(name), inputs));
            }
        } else {
            output.columns().forEach((name, type) -> fields.put(name, fromType(type, Presence.UNKNOWN)));
        }
        return new NodeModelEvidence(fields, List.of(), inputs.size() > 1 ? Reason.MULTIPLE_INPUTS : Reason.OPERATOR_IDENTITY_UNPROVEN);
    }

    private static NodeModelEvidence expanded(String node, TransformBody.Unwind unwind, NodeColumns output, NodeModelEvidence input) {
        if (input.uncertainty == Reason.UNKNOWN_OUTPUT) return unknown();
        var fields = new LinkedHashMap<>(input.fields);
        String expandedType = output.columns().get(unwind.path());
        if (expandedType != null) {
            fields.put(unwind.path(), fromType(expandedType, Presence.REQUIRED));
        }
        String indexColumn = unwind.includeArrayIndex();
        String indexType = indexColumn == null ? null : output.columns().get(indexColumn);
        if (indexType != null) {
            fields.put(indexColumn, fromType(indexType, Presence.REQUIRED));
        }
        if (unwind.elementKey() != null) {
            // The port emits null when the element has no such property, and reports duplicate values without dropping rows.
            fields.put(unwind.elementKey(), new Field(TapstateType.UNKNOWN, Nullability.MAY_BE_NULL, Presence.REQUIRED, null));
        }
        String locator = UnwindWriteKeys.elementLocator(unwind);
        if (locator == null) return new NodeModelEvidence(fields, List.of(), Reason.OPERATOR_IDENTITY_UNPROVEN);
        var carried = new LinkedHashMap<String, List<String>>();
        input.fields.forEach((name, field) -> {
            if (field == fields.get(name)) carried.put(name, List.of(name));
        });
        var candidates = new ArrayList<Candidate>();
        for (var parent : project(input.identities, carried)) {
            var parts = new ArrayList<>(parent.outputNames);
            parts.add(List.of(locator));
            var expansions = new ArrayList<>(parent.expansions);
            expansions.add(new Expansion(node, unwind.path(), locator));
            Reason reason = parent.unavailable;
            if (reason == null && unwind.elementKey() != null) reason = Reason.ELEMENT_UNIQUENESS_UNPROVEN;
            if (reason == null && Boolean.TRUE.equals(unwind.preserveNullAndEmptyArrays())) reason = Reason.NULLABILITY_UNPROVEN;
            candidates.add(new Candidate(parent.source, parent.table, parent.sourceIdentity, expansions, parts, reason));
        }
        return new NodeModelEvidence(fields, candidates, input.uncertainty);
    }

    private static NodeModelEvidence nested(TransformBody.Nest nest, List<Input> inputs) {
        var roots = inputs.stream().filter(input -> input.name.equals(nest.root().from())).toList();
        if (roots.size() != 1 || roots.getFirst().model.uncertainty == Reason.UNKNOWN_OUTPUT) return unknown();
        var root = roots.getFirst().model;
        var fields = new LinkedHashMap<>(root.fields);
        Reason uncertainty = root.uncertainty;
        var aliases = inputsByAlias(inputs);
        if (addEmbeddedFields(fields, nest.root().embed(), aliases, new NestRollupEvidence(aliases)) && uncertainty == null) {
            uncertainty = Reason.PARTIAL_EMBED_MODEL;
        }

        var rootKeys = root.identities.stream().filter(key -> key.unavailable == null).toList();
        var declared = nest.root().key();
        List<Candidate> effective;
        if (WriteMode.APPEND.yaml().equals(nest.root().mode())) {
            effective = List.of();
        } else if (declared != null && !declared.isEmpty()) {
            effective = rootKeys.stream().filter(key -> key.matchesSet(declared)).toList();
        } else {
            effective = rootKeys.stream().filter(key -> key.sourceIdentity.kind == Kind.PRIMARY_KEY).toList();
            if (effective.isEmpty() && rootKeys.size() == 1) effective = rootKeys;
        }
        var retained = new LinkedHashMap<String, List<String>>();
        root.fields.forEach((name, field) -> {
            if (field == fields.get(name)) retained.put(name, List.of(name));
        });
        if (effective.isEmpty() && uncertainty == null) uncertainty = Reason.OPERATOR_IDENTITY_UNPROVEN;
        // A proven assembly key makes this one document per root. Other complete unique keys
        // on that same root can identify the document at a destination independently.
        return new NodeModelEvidence(fields, project(effective.isEmpty() ? List.of() : root.identities, retained), uncertainty);
    }

    /** Flat children contribute their rendered fields only when a live child exists. */
    private static boolean addEmbeddedFields(Map<String, Field> fields, List<Embed> embeds,
            Map<String, NodeModelEvidence> aliases, NestRollupEvidence rollups) {
        if (embeds == null) return false;
        boolean partial = false;
        for (var embed : embeds) {
            if (embed.as() == EmbedAs.ARRAY) {
                partial |= degradeOverlapping(fields, embed.path());
                fields.put(embed.path(), new Field(TapstateType.ARRAY, Nullability.NON_NULL, Presence.REQUIRED, null));
            } else if (embed.as() == EmbedAs.OBJECT) {
                partial |= degradeOverlapping(fields, embed.path());
                var prior = fields.get(embed.path());
                fields.put(embed.path(), prior == null
                        ? new Field(TapstateType.MAP, Nullability.NON_NULL, Presence.CONDITIONAL, null)
                        : new Field(TapstateType.UNKNOWN, Nullability.UNKNOWN, prior.presence, null));
            }
            for (var entry : rollups.fields(embed).entrySet()) {
                partial |= degradeOverlapping(fields, entry.getKey());
                fields.put(entry.getKey(), entry.getValue());
                partial |= entry.getValue().type() == TapstateType.UNKNOWN;
            }
        }
        for (var embed : embeds) {
            if (embed.as() != EmbedAs.FLAT) continue;
            var child = aliases.get(embed.from());
            var contributed = new LinkedHashMap<String, Field>();
            if (child != null) contributed.putAll(child.fields);
            partial |= child == null || child.uncertainty != null;
            partial |= addEmbeddedFields(contributed, embed.embed(), aliases, rollups);
            for (var entry : contributed.entrySet()) {
                var name = entry.getKey();
                var field = entry.getValue();
                var overlapping = fields.keySet().stream().filter(existing -> pathsOverlap(existing, name)).toList();
                if (!overlapping.isEmpty()) {
                    partial = true;
                    var uncertain = new Field(TapstateType.UNKNOWN, Nullability.UNKNOWN, Presence.UNKNOWN, null);
                    for (var existing : overlapping) fields.put(existing, uncertain);
                    fields.put(name, uncertain);
                } else {
                    fields.put(name, new Field(field.type, field.nullability, Presence.CONDITIONAL, field.origin));
                }
            }
        }

        return partial;
    }

    private static boolean degradeOverlapping(Map<String, Field> fields, String path) {
        var overlapping = fields.keySet().stream()
                .filter(existing -> !existing.equals(path) && pathsOverlap(existing, path)).toList();
        if (overlapping.isEmpty()) return false;
        var uncertain = new Field(TapstateType.UNKNOWN, Nullability.UNKNOWN, Presence.UNKNOWN, null);
        for (var existing : overlapping) fields.put(existing, uncertain);
        return true;
    }

    private static boolean pathsOverlap(String left, String right) {
        boolean leftShorter = left.length() <= right.length();
        String shorter = leftShorter ? left : right;
        String longer = leftShorter ? right : left;
        return longer.startsWith(shorter)
                && (longer.length() == shorter.length() || longer.charAt(shorter.length()) == '.');
    }

    private static Map<String, NodeModelEvidence> inputsByAlias(List<Input> inputs) {
        var byAlias = new LinkedHashMap<String, NodeModelEvidence>();
        for (var input : inputs) {
            // Multiple producers under one alias have no shared row-identity domain.
            if (byAlias.containsKey(input.name)) byAlias.put(input.name, null);
            else byAlias.put(input.name, input.model);
        }
        return byAlias;
    }

    private static NodeModelEvidence joined(JoinPlan plan, List<Input> inputs) {
        return joined(plan, inputsByAlias(inputs), false);
    }

    /** A replica writer verifies logical scalar keys at the projection and destination boundaries.
     * Generic transforms still require unchanged runtime carriers for provenance. */
    public static NodeModelEvidence replicaJoin(JoinPlan plan, Map<String, NodeModelEvidence> inputs) {
        return joined(plan, inputs, true);
    }

    private static NodeModelEvidence joined(JoinPlan plan, Map<String, NodeModelEvidence> inputs, boolean logical) {
        var fact = plan.factSource().name();
        var fields = new LinkedHashMap<String, Field>();
        var copies = new LinkedHashMap<String, Map<String, List<String>>>();
        var joins = new LinkedHashMap<String, List<JoinTree.Join>>();
        collectJoins(plan.from(), joins);
        for (var column : plan.outputFields()) {
            var field = new Field(column.type(), column.nullable() ? Nullability.MAY_BE_NULL : Nullability.NON_NULL,
                    Presence.REQUIRED, null);
            if (column.from() instanceof Expr.Column read) {
                var alias = read.ref().source();
                var relation = inputs.get(alias);
                var original = relation == null ? null : relation.fields.get(read.ref().column());
                if (original != null) {
                    boolean required = alias.equals(fact) || joins.containsKey(alias)
                            && joins.get(alias).getFirst().kind() == JoinKind.INNER;
                    boolean direct = Expressions.preservesColumnCarrier(original.type, column.type());
                    boolean scalar = original.type == column.type()
                            && (column.type() == TapstateType.INT64 || column.type() == TapstateType.STRING);
                    field = new Field(column.type(), required ? original.nullability : field.nullability,
                            Presence.REQUIRED, direct ? original.origin : null);
                    if (required && original.origin != null && (logical ? scalar : direct)) {
                        copies.computeIfAbsent(alias, ignored -> new LinkedHashMap<>())
                                .computeIfAbsent(read.ref().column(), ignored -> new ArrayList<>()).add(column.name());
                    }
                }
            }
            fields.put(column.name(), field);
        }
        var source = inputs.get(fact);
        if (source == null) return new NodeModelEvidence(fields, List.of(), Reason.OPERATOR_IDENTITY_UNPROVEN);
        var keys = project(source.identities, copies.getOrDefault(fact, Map.of()));
        for (var entry : joins.entrySet()) {
            var dimension = inputs.get(entry.getKey());
            var branches = entry.getValue();
            if (dimension != null && branches.size() == 1 && singleMatch(branches.getFirst(), dimension)) continue;
            // A nullable side cannot supply a universally present component. An OR can match
            // distinct rows even when each of its alternatives covers a unique key.
            var part = dimension == null ? null : project(dimension.identities,
                    copies.getOrDefault(entry.getKey(), Map.of())).stream()
                    .filter(key -> key.unavailable == null).findFirst().orElse(null);
            var expanded = new ArrayList<Candidate>();
            for (var key : keys) {
                var names = new ArrayList<>(key.outputNames);
                var reason = key.unavailable;
                if (part != null) names.addAll(part.outputNames);
                else if (reason == null) reason = Reason.OPERATOR_IDENTITY_UNPROVEN;
                expanded.add(new Candidate(key.source, key.table, key.sourceIdentity, key.expansions, names, reason));
            }
            keys = expanded;
        }
        return new NodeModelEvidence(fields, keys, source.uncertainty);
    }

    private static void collectJoins(JoinTree tree, Map<String, List<JoinTree.Join>> joins) {
        if (!(tree instanceof JoinTree.Join join)) return;
        collectJoins(join.left(), joins);
        if (join.right() instanceof JoinTree.Source source)
            joins.computeIfAbsent(source.declared(), ignored -> new ArrayList<>()).add(join);
    }

    private static boolean singleMatch(JoinTree.Join join, NodeModelEvidence dimension) {
        var columns = new LinkedHashSet<String>();
        for (var pair : join.on()) {
            var field = dimension.fields.get(pair.right().column());
            if (field != null && (field.type == TapstateType.INT64 || field.type == TapstateType.STRING
                    || field.type == TapstateType.BOOLEAN)) columns.add(pair.right().column());
        }
        return dimension.identities.stream().anyMatch(key -> key.unavailable == null
                && key.outputNames.stream().allMatch(component -> component.stream().anyMatch(columns::contains)));
    }

    static List<Candidate> project(List<Candidate> input, Map<String, List<String>> copies) {
        var result = new ArrayList<Candidate>();
        for (var key : input) {
            var ordered = key.outputNames.stream().map(component -> component.stream()
                    .flatMap(alias -> copies.getOrDefault(alias, List.of()).stream()).distinct().toList()).toList();
            Reason reason = key.unavailable;
            if (reason == null && ordered.stream().anyMatch(List::isEmpty)) reason = Reason.INCOMPLETE_COMPONENTS;
            result.add(new Candidate(key.source, key.table, key.sourceIdentity, key.expansions, ordered, reason));
        }
        return result;
    }

    static NodeModelEvidence unknown() {
        return new NodeModelEvidence(Map.of(), List.of(), Reason.UNKNOWN_OUTPUT);
    }

    private static Field projectedField(String name, String type, FieldRule rule, Map<String, Field> input, Set<String> consumed) {
        if (rule == null) return input.getOrDefault(name, fromType(type, Presence.UNKNOWN));
        if (rule instanceof FieldRule.Rename rename) {
            var carried = input.get(rename.sourceField());
            if (carried == null) {
                if (input.containsKey(name) && !consumed.contains(name)) {
                    // An undeclared source field can still be present at runtime and overwrite the target field.
                    return new Field(TapstateType.UNKNOWN, Nullability.UNKNOWN, input.get(name).presence(), null);
                }
                return new Field(TapstateType.UNKNOWN, Nullability.UNKNOWN, Presence.UNKNOWN, null);
            }
            // An absent input property can leave an unconsumed output-named property in the projected row.
            if (rename.sourceField().equals(name) || carried.presence == Presence.REQUIRED
                    || !input.containsKey(name) || consumed.contains(name)) {
                return carried;
            }
            var fallback = input.get(name);
            var resultType = carried.type == fallback.type ? carried.type : TapstateType.UNKNOWN;
            return new Field(resultType, Nullability.UNKNOWN, fallback.presence, null);
        }
        // Map writes a slot even when a successful computed expression returns null.
        return fromType(type, Presence.REQUIRED);
    }

    private static Field unionField(String name, String type, List<NodeModelEvidence> inputs) {
        var contributing = inputs.stream().map(input -> input.fields.get(name)).filter(Objects::nonNull).toList();
        Presence presence;
        if (contributing.size() < inputs.size()) {
            presence = Presence.CONDITIONAL;
        } else if (contributing.stream().allMatch(field -> field.presence == Presence.REQUIRED)) {
            presence = Presence.REQUIRED;
        } else if (contributing.stream().allMatch(field -> field.presence == Presence.REQUIRED
                || field.presence == Presence.CONDITIONAL)) {
            presence = Presence.CONDITIONAL;
        } else {
            presence = Presence.UNKNOWN;
        }
        var origin = contributing.stream().map(Field::origin).distinct().toList();
        TapstateType resolvedType;
        if (type != null) {
            resolvedType = DeclaredColumnType.typeOf(type);
        } else {
            var types = contributing.stream().map(Field::type).distinct().toList();
            resolvedType = types.size() == 1 ? types.getFirst() : TapstateType.UNKNOWN;
        }
        Nullability nullability;
        if (!contributing.isEmpty() && contributing.stream().allMatch(field -> field.nullability == Nullability.NON_NULL)) {
            nullability = Nullability.NON_NULL;
        } else if (contributing.stream().anyMatch(field -> field.nullability == Nullability.MAY_BE_NULL)) {
            nullability = Nullability.MAY_BE_NULL;
        } else if (contributing.isEmpty() && type != null) {
            nullability = DeclaredColumnType.nullableOf(type) ? Nullability.MAY_BE_NULL : Nullability.NON_NULL;
        } else {
            nullability = Nullability.UNKNOWN;
        }
        return new Field(resolvedType, nullability, presence, origin.size() == 1 ? origin.getFirst() : null);
    }

    private static Field fromType(String type, Presence presence) {
        if (type == null) return new Field(TapstateType.UNKNOWN, Nullability.UNKNOWN, presence, null);
        return new Field(DeclaredColumnType.typeOf(type),
                DeclaredColumnType.nullableOf(type) ? Nullability.MAY_BE_NULL : Nullability.NON_NULL, presence, null);
    }

    private static List<Candidate> candidates(NodeModelDerivation.SourceNode source, List<SourceIdentity> constraints, Map<String, Field> fields) {
        var aliases = new LinkedHashMap<String, List<String>>();
        fields.forEach((name, field) -> {
            if (field.origin != null) aliases.computeIfAbsent(field.origin.field(), ignored -> new ArrayList<>()).add(name);
        });
        var result = new ArrayList<Candidate>();
        for (var constraint : constraints) {
            var ordered = constraint.fields.stream().map(name -> aliases.getOrDefault(name, List.of())).toList();
            Reason reason = null;
            if (!constraint.coversEveryRow) reason = Reason.PARTIAL_OR_UNVERIFIED_INDEX;
            else if (ordered.stream().anyMatch(List::isEmpty)) reason = Reason.INCOMPLETE_COMPONENTS;
            else if (ordered.stream().flatMap(List::stream).anyMatch(name -> fields.get(name).nullability != Nullability.NON_NULL)) {
                reason = Reason.NULLABILITY_UNPROVEN;
            }
            result.add(new Candidate(source.sourceId(), source.table(), constraint, List.of(), ordered, reason));
        }
        return result;
    }
}
