package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TransformBody;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Field provenance and row identity for an authored output. A candidate describes the source domain only. */
public record NodeModelEvidence(Map<String, Field> fields, List<Candidate> identities, Reason uncertainty) {
    public enum Nullability { NON_NULL, MAY_BE_NULL, UNKNOWN }
    public enum Presence { REQUIRED, CONDITIONAL, UNKNOWN }
    public enum Kind { PRIMARY_KEY, UNIQUE_INDEX }
    public enum Reason { INCOMPLETE_COMPONENTS, NULLABILITY_UNPROVEN, PARTIAL_OR_UNVERIFIED_INDEX,
        MULTIPLE_INPUTS, OPERATOR_IDENTITY_UNPROVEN, UNKNOWN_OUTPUT }

    public record Origin(String source, String table, String field) {}
    public record Field(TapstateType type, Nullability nullability, Presence presence, Origin origin) {}

    /** Only discovered unique indexes and primary keys belong here. Index coverage is independent of nullability. */
    public record SourceIdentity(Kind kind, List<String> fields, boolean coversEveryRow) {
        public SourceIdentity {
            Objects.requireNonNull(kind);
            fields = List.copyOf(fields);
            if (fields.isEmpty() || new LinkedHashSet<>(fields).size() != fields.size()) {
                throw new IllegalArgumentException("a source identity requires distinct ordered fields");
            }
        }
    }

    /** One set of equivalent output names per ordered source component, without expanding their Cartesian product. */
    public record Candidate(SourceIdentity sourceIdentity, List<List<String>> outputNames, Reason unavailable) {
        public Candidate {
            outputNames = outputNames.stream().map(List::copyOf).toList();
        }

        public boolean matches(List<String> fields) {
            if (unavailable != null || fields.size() != outputNames.size()) return false;
            for (int i = 0; i < fields.size(); i++) {
                if (!outputNames.get(i).contains(fields.get(i))) return false;
            }
            return true;
        }
    }

    public NodeModelEvidence {
        fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
        identities = List.copyOf(identities);
    }

    static NodeModelEvidence source(NodeModelDerivation.SourceNode source, List<SourceIdentity> constraints) {
        var columns = source.model();
        if (columns == null || !columns.known()) return unknown();
        var primary = new LinkedHashSet<String>();
        for (var key : constraints) {
            if (key.kind() == Kind.PRIMARY_KEY && key.coversEveryRow() && columns.columns().keySet().containsAll(key.fields())) {
                primary.addAll(key.fields());
            }
        }
        var fields = new LinkedHashMap<String, Field>();
        columns.columns().forEach((name, type) -> {
            boolean required = primary.contains(name) || !DeclaredColumnType.nullableOf(type);
            fields.put(name, new Field(DeclaredColumnType.typeOf(type), required ? Nullability.NON_NULL : Nullability.UNKNOWN,
                    required ? Presence.REQUIRED : Presence.UNKNOWN, new Origin(source.sourceId(), source.table(), name)));
        });
        return new NodeModelEvidence(fields, candidates(constraints, fields), null);
    }

    static NodeModelEvidence transform(Object operator, NodeColumns output, List<NodeModelEvidence> inputs) {
        if (!output.known()) return unknown();
        if (inputs.size() == 1 && operator instanceof TransformBody.Filter) return inputs.getFirst();
        if (inputs.size() == 1 && operator instanceof TransformBody.MapProjection map) {
            var input = inputs.getFirst();
            if (input.uncertainty == Reason.UNKNOWN_OUTPUT) return unknown();
            var fields = new LinkedHashMap<String, Field>();
            var rules = map.outputFields();
            output.columns().forEach((name, type) -> fields.put(name, projectedField(name, type, rules.get(name), input.fields)));
            return new NodeModelEvidence(fields, candidates(input.identities.stream().map(Candidate::sourceIdentity).toList(), fields),
                    input.uncertainty);
        }
        if (inputs.stream().anyMatch(input -> input.uncertainty == Reason.UNKNOWN_OUTPUT)) return unknown();
        var fields = new LinkedHashMap<String, Field>();
        if (operator instanceof TransformBody.Union) {
            output.columns().forEach((name, type) -> fields.put(name, unionField(name, type, inputs)));
        } else {
            output.columns().forEach((name, type) -> fields.put(name, fromType(type, Presence.UNKNOWN)));
        }
        return new NodeModelEvidence(fields, List.of(), inputs.size() > 1 ? Reason.MULTIPLE_INPUTS : Reason.OPERATOR_IDENTITY_UNPROVEN);
    }

    private static NodeModelEvidence unknown() {
        return new NodeModelEvidence(Map.of(), List.of(), Reason.UNKNOWN_OUTPUT);
    }

    private static Field projectedField(String name, String type, FieldRule rule, Map<String, Field> input) {
        if (rule == null) return input.getOrDefault(name, fromType(type, Presence.UNKNOWN));
        if (rule instanceof FieldRule.Rename rename) {
            var carried = input.get(rename.sourceField());
            if (carried == null) return input.getOrDefault(name, fromType(type, Presence.UNKNOWN));
            // An absent input property can leave the original output-named property in the projected row.
            if (rename.sourceField().equals(name) || carried.presence == Presence.REQUIRED || !input.containsKey(name)) {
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
        if (contributing.size() < inputs.size()) presence = Presence.CONDITIONAL;
        else if (contributing.stream().allMatch(field -> field.presence == Presence.REQUIRED)) presence = Presence.REQUIRED;
        else presence = Presence.UNKNOWN;
        var origin = contributing.stream().map(Field::origin).distinct().toList();
        var model = fromType(type, presence);
        return new Field(model.type, model.nullability, presence, origin.size() == 1 ? origin.getFirst() : null);
    }

    private static Field fromType(String type, Presence presence) {
        return new Field(DeclaredColumnType.typeOf(type),
                DeclaredColumnType.nullableOf(type) ? Nullability.MAY_BE_NULL : Nullability.NON_NULL, presence, null);
    }

    private static List<Candidate> candidates(List<SourceIdentity> constraints, Map<String, Field> fields) {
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
            result.add(new Candidate(constraint, ordered, reason));
        }
        return result;
    }
}
