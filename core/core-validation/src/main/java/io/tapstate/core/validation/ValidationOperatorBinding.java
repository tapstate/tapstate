package io.tapstate.core.validation;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

import static io.tapstate.core.validation.ValidationTaskSpec.keys;
import static io.tapstate.core.validation.ValidationTaskSpec.table;
import static io.tapstate.core.validation.ValidationTaskSpec.text;

/** Facts pinned for one output that requires an operator or an explicitly selected scan. */
public record ValidationOperatorBinding(Side source, Side target, List<Component> comparisonKey,
                                        List<Relation> relations, List<Rule> rules, List<Branch> branches) {
    public ValidationOperatorBinding(Side source, Side target, List<Component> comparisonKey,
                                     List<Relation> relations, List<Rule> rules) {
        this(source,target,comparisonKey,relations,rules,List.of());
    }

    public record Branch(ValidationTaskSpec.Table table, Side read) {
        public Branch {
            Objects.requireNonNull(table);
            Objects.requireNonNull(read);
            if (read.strategy() == Strategy.BATCH_SCAN) throw ValidationError.invalid("spec.operator.branchInput");
            if (read.strategy()==Strategy.ORDERED_SCAN && (read.physicalKey().isEmpty()
                    || table.modelVersion()==null || table.codecBinding()==null))
                throw ValidationError.invalid("spec.operator.branchInput");
        }
    }
    public static final int MAX_RELATIONS = 64;
    public static final int MAX_RULES = 128;

    public enum Strategy { NATIVE_COUNT, ORDERED_SCAN, BATCH_SCAN }
    public enum Origin { FIELD, ORDINAL, DECLARATION }
    public enum Shape { ARRAY, OBJECT, FLAT, JOIN, GROUP }

    public record Side(Strategy strategy, List<ValidationKeyBinding.Component> physicalKey,
                       String artifactHash, String capabilityHash) {
        public Side {
            Objects.requireNonNull(strategy);
            physicalKey = key(physicalKey, false);
            hash(artifactHash);
            hash(capabilityHash);
            if (strategy != Strategy.ORDERED_SCAN && !physicalKey.isEmpty())
                throw ValidationError.invalid("spec.operator.nativeKey");
        }
    }

    public record Component(Origin origin, String stepId, ValidationKeyBinding.Component binding) {
        public Component {
            Objects.requireNonNull(origin);
            Objects.requireNonNull(binding);
            if (origin != Origin.FIELD || stepId != null) ValidationError.identifier(stepId, "spec.operator.step");
            if (origin == Origin.ORDINAL && binding.domain() != ValidationKey.Kind.EXACT_NUMBER)
                throw ValidationError.invalid("spec.operator.ordinal");
        }
    }

    /** An ordered lookup and the separately bound source and target member identities. */
    public record Relation(String id, String parentId, List<String> path, Shape shape,
                           ValidationTaskSpec.Table source, List<ValidationKeyBinding.Component> parentKey,
                           List<ValidationKeyBinding.Component> lookupKey, List<ValidationKeyBinding.Component> sourceMemberKey,
                           List<ValidationKeyBinding.Component> targetMemberKey, String artifactHash, String capabilityHash,
                           List<ValidationKeyBinding.Component> sourcePhysicalKey) {
        public Relation(String id, String parentId, List<String> path, Shape shape, ValidationTaskSpec.Table source,
                        List<ValidationKeyBinding.Component> parentKey, List<ValidationKeyBinding.Component> lookupKey,
                        List<ValidationKeyBinding.Component> sourceMemberKey, List<ValidationKeyBinding.Component> targetMemberKey,
                        String artifactHash, String capabilityHash) {
            this(id, parentId, path, shape, source, parentKey, lookupKey, sourceMemberKey, targetMemberKey,
                    artifactHash, capabilityHash, sourceMemberKey);
        }
        public boolean hasDistinctPhysicalKey() {
            return !sourcePhysicalKey.equals(sourceMemberKey);
        }
        public Relation {
            ValidationError.identifier(id, "spec.operator.relation");
            if (parentId != null) ValidationError.identifier(parentId, "spec.operator.parent");
            if (path == null || path.isEmpty() || path.size() > 32) throw ValidationError.invalid("spec.operator.relationPath");
            path.forEach(segment -> ValidationError.fieldName(segment, "spec.operator.relationPath"));
            path = List.copyOf(path);
            Objects.requireNonNull(shape);
            Objects.requireNonNull(source);
            parentKey = key(parentKey, true);
            lookupKey = key(lookupKey, true);
            sourceMemberKey = key(sourceMemberKey, false);
            sourcePhysicalKey = key(sourcePhysicalKey, !sourceMemberKey.equals(sourcePhysicalKey));
            targetMemberKey = key(targetMemberKey, false);
            compatible(parentKey, lookupKey);
            compatible(sourceMemberKey, targetMemberKey);
            hash(artifactHash);
            hash(capabilityHash);
        }
    }

    /** An exact rule or script version interpreted against the saved definition. */
    public record Rule(String stepId, String kind, String version, String digest) {
        public Rule {
            ValidationError.identifier(stepId, "spec.operator.step");
            ValidationError.identifier(kind, "spec.operator.ruleKind");
            ValidationError.identifier(version, "spec.operator.ruleVersion");
            hash(digest);
        }
    }

    public ValidationOperatorBinding {
        Objects.requireNonNull(source);
        Objects.requireNonNull(target);
        comparisonKey = bounded(comparisonKey, ValidationKey.MAX_COMPONENTS, "spec.operator.comparisonKey");
        branches = bounded(branches, MAX_RELATIONS, "spec.operator.branches");
        relations = bounded(relations, MAX_RELATIONS, "spec.operator.relations");
        rules = bounded(rules, MAX_RULES, "spec.operator.rules");
        var steps = new HashSet<String>();
        for (var rule : rules) steps.add(rule.stepId());
        var scopes = new HashSet<String>();
        for (var relation : relations) {
            if (relation.parentId() != null && !scopes.contains(relation.parentId()) || !scopes.add(relation.id()))
                throw ValidationError.invalid("spec.operator.relationScope");
        }
        if (comparisonKey.stream().anyMatch(component -> component.stepId() != null && !steps.contains(component.stepId())))
            throw ValidationError.invalid("spec.operator.stepBinding");
        var resultKey = key(comparisonKey.stream().map(Component::binding).toList(), false);
        if (!resultKey.isEmpty()) compatible(resultKey, target.physicalKey());
    }

    void requireFor(ValidationMethod method, ValidationMode mode) {
        if (method != ValidationMethod.COUNT) for (var branch : branches) {
            if (branch.read().strategy()!=Strategy.ORDERED_SCAN) throw ValidationError.invalid("spec.operator.branchMethod");
            compatible(source.physicalKey(),branch.read().physicalKey());
        }
        if (mode != ValidationMode.FULL) throw ValidationError.invalid("spec.operator.mode");
        if (method != ValidationMethod.COUNT && (comparisonKey.isEmpty()
                || source.strategy() != Strategy.ORDERED_SCAN || target.strategy() != Strategy.ORDERED_SCAN))
            throw ValidationError.invalid("spec.operator.method");
        if (source.strategy() == Strategy.BATCH_SCAN && (!branches.isEmpty() || !relations.isEmpty()))
            throw ValidationError.invalid("spec.operator.batchScope");
        if (method == ValidationMethod.COUNT && rules.isEmpty()
                && source.strategy() == Strategy.NATIVE_COUNT && target.strategy() == Strategy.NATIVE_COUNT)
            throw ValidationError.invalid("spec.operator.nativeCount");
    }

    void write(DataOutputStream output) throws IOException {
        writeSide(output, source);
        writeSide(output, target);
        output.writeInt(comparisonKey.size());
        for (var component : comparisonKey) {
            text(output, component.origin().name());
            text(output, component.stepId());
            keys(output, List.of(component.binding()));
        }
        output.writeInt(relations.size());
        for (var relation : relations) {
            text(output, relation.id());
            text(output, relation.parentId());
            output.writeInt(relation.path().size());
            for (var segment : relation.path()) text(output, segment);
            text(output, relation.shape().name());
            table(output, relation.source());
            keys(output, relation.parentKey());
            keys(output, relation.lookupKey());
            keys(output, relation.sourceMemberKey());
            keys(output, relation.targetMemberKey());
            text(output, relation.artifactHash());
            text(output, relation.capabilityHash());
        }
        output.writeInt(rules.size());
        for (var rule : rules) {
            text(output, rule.stepId());
            text(output, rule.kind());
            text(output, rule.version());
            text(output, rule.digest());
        }
    }

    void writeExtensions(DataOutputStream output, String mappingId) throws IOException {
        if (!branches.isEmpty()) {
            text(output,"union-inputs-v1");
            text(output,mappingId);
            output.writeInt(branches.size());
            for (var branch : branches) {
                table(output,branch.table());
                writeSide(output,branch.read());
            }
        }
        for (var relation : relations) {
            if (relation.hasDistinctPhysicalKey()) {
                text(output, "relation-source-physical-key-v1");
                text(output, mappingId);
                text(output, relation.id());
                keys(output, relation.sourcePhysicalKey());
            }
        }
    }

    private static void writeSide(DataOutputStream output, Side side) throws IOException {
        text(output, side.strategy().name());
        keys(output, side.physicalKey());
        text(output, side.artifactHash());
        text(output, side.capabilityHash());
    }

    public static boolean compatibleKey(ValidationKeyBinding.Component left, ValidationKeyBinding.Component right) {
        if (left.domain() != right.domain() || left.numericPolicy() != right.numericPolicy()) return false;
        return left.logicalTypes().equals(right.logicalTypes())
                || !left.logicalTypes().contains("object-id") && !right.logicalTypes().contains("object-id");
    }

    private static void compatible(List<ValidationKeyBinding.Component> left, List<ValidationKeyBinding.Component> right) {
        if (left.size() != right.size()) throw ValidationError.invalid("spec.operator.keyArity");
        for (int i = 0; i < left.size(); i++)
            if (!compatibleKey(left.get(i), right.get(i)))
                throw ValidationError.invalid("spec.operator.keyDomain");
    }

    private static List<ValidationKeyBinding.Component> key(List<ValidationKeyBinding.Component> key, boolean required) {
        var copy = bounded(key, ValidationKey.MAX_COMPONENTS, "spec.operator.key");
        if ((required && copy.isEmpty()) || copy.stream().map(ValidationKeyBinding.Component::path).distinct().count() != copy.size())
            throw ValidationError.invalid("spec.operator.key");
        return copy;
    }

    private static <T> List<T> bounded(List<T> list, int maximum, String field) {
        if (list == null || list.size() > maximum) throw ValidationError.invalid(field);
        return List.copyOf(list);
    }

    private static void hash(String value) {
        if (value == null || !value.matches("[a-f0-9]{64}")) throw ValidationError.invalid("spec.operator.digest");
    }
}
