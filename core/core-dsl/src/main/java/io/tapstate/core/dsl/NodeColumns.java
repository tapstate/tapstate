package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.aggregate.AggregateStepSpec;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.common.NumericType;
import io.tapstate.core.common.StringType;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.PushElement;
import io.tapstate.core.model.PushFormat;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.OutputField;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What one node of a pipeline works its own output columns out to be, or the reason nobody can say.
 *
 * <p>The derivation rules cover transforms, views, and push formats. Runtime model recording walks
 * transforms and views. Push delivery is not assembled by the runtime, so its format rules and serve
 * enumeration are exercised only by rule tests; push elements have no recorded model or comparison
 * row. These exhaustive switches check coverage of the grammar, not runtime wiring. Adding push
 * execution will also require wiring its model derivation, recording, and comparison into assembly.
 *
 * <p><b>Every switch here is exhaustive and carries no catch-all, deliberately.</b> A node kind added
 * later with no answer here does not fail: its columns go unknown, unknown is allowed through, and what
 * the pipeline says it produces is quietly short of a column - which reads exactly like a source that
 * dropped one, and is chased on the source side. There is no test that catches it either, because the
 * kind that is missing is by definition the one nobody wrote a case for. The compiler refusing to build
 * is the only check that fires before somebody has to notice, so nothing here may be made to compile by
 * adding a catch-all; the arm is the work.
 *
 * <p><b>Why the answer has two cases.</b> One node - a script - decides its own columns while it runs,
 * so "this produces no columns" and "nobody can say what this produces" are different answers and must
 * not arrive in the same shape: folded together, an unknown reads as an empty schema and every column
 * below it reads as newly appeared. The unknown carries which node went dark and why, because by the
 * time anyone looks at a pipeline's model, the useful question is which step stopped being able to
 * answer rather than that some step did.
 *
 * <p><b>An unknown here and an unknown on the value side are the same judgement.</b> A row value that
 * met a source connector's own conversion travels in a carrier holding what that source's schema
 * called the column it came from, and that name is absent exactly where the schema said nothing about
 * the value. Where an arm reports a column unknown for that reason, it is reporting the same absence,
 * and the two are not allowed to disagree - a column the model calls known while the value arrives
 * with no declared name is a write the target rebuilds from a guess. <b>The absence has more than one
 * cause and they must not be folded into one</b>: a value the schema cannot name at all (an element
 * inside an array), a path the schema simply does not carry, and a lane that never consulted a schema
 * because nothing downstream of it rebuilds anything. Only the cause says whether the schema is what
 * needs fixing, and an arm that answers "unknown" without it sends every reader to the same wrong
 * place.
 *
 * <p><b>The vocabulary is the one already recorded</b> - column name to declared type, in output order,
 * rendered the way every other side that writes down a derived column renders it. A second rendering of
 * the same column would drift from that one eventually, and the shape that takes is a recorded schema
 * that no longer equals the one the next start computes, which reads as a difference nobody made.
 *
 * <p><b>A node is handed its inputs by name, and what each kind does with them differs.</b> Most read
 * whatever reaches them as one model - several streams merge into it, and a single stream is that
 * merge's degenerate case. A nest reads exactly one of them, the stream its own root names, which is
 * why the inputs arrive keyed by the name that node's wiring calls them by rather than in an order
 * somebody would have to know. A join reads none of them: its columns come from its compiled query,
 * which is the one other thing handed in here, and it is the only node whose answer does not follow
 * from what reaches it.
 *
 * <p><b>A node may also say which of its columns tell its output rows apart.</b> Until one node
 * changed how many rows there are, nothing had to: every node emitted one row per row it was given,
 * so the rows a target received were identified by whatever of that table's own key still travelled,
 * and one rule where the target is published answered it for every kind at once. A node that expands
 * a list breaks that - the parent's key is the same value on every row it produces - and the column
 * that does tell them apart is one the source table never had, so no rule reading only the source's
 * key can reach it. <b>What is recorded here is what the node adds, never the whole key</b>: this
 * vocabulary has never carried which of a table's own columns are its key, so a node saying "the key
 * is these" would be saying it without being able to name the part it did not invent, and the two
 * would have to be reconciled somewhere anyway. Adding is also what makes the answer for every kind
 * that expands nothing the empty list, and therefore the published rule exactly what it always was.
 *
 * @param columns       the node's output columns, name to declared type, in output order; empty when
 *                      nothing can be said
 * @param key           the columns this node adds to the key of the rows it emits, in order, beyond
 *                      whatever of the table's own key still travels; empty for every node that adds
 *                      none, which is every node that emits one row per row
 * @param unknownBecause why the columns cannot be given, naming the node, or null when they are given
 * @param origins       surviving source identity, output column to its original name; replacement
 *                      values have no origin even if their output name matches a source column
 * @param expanded      whether rows passed through an expansion, repeating parent values and
 *                      invalidating source uniqueness
 * @param legacyDecimalDeclarations the original type tokens carried by decimal values without numeric metadata
 */
public record NodeColumns(Map<String, String> columns, List<String> key, String unknownBecause,
        Map<String, String> origins, boolean expanded, Map<String, NumericType> numericTypes,
        Set<String> unchangedFields, Map<String, StringType> stringTypes, List<String> unwindSourceIdFields,
        List<Set<String>> keyCandidates, Map<String, String> legacyDecimalDeclarations) {

    public NodeColumns(Map<String, String> columns, List<String> key, String unknownBecause,
            Map<String, String> origins, boolean expanded, Map<String, NumericType> numericTypes,
            Set<String> unchangedFields, Map<String, StringType> stringTypes, List<String> unwindSourceIdFields) {
        this(columns, key, unknownBecause, origins, expanded, numericTypes, unchangedFields, stringTypes,
                unwindSourceIdFields, key.stream().map(Set::of).toList(), Map.of());
    }

    public NodeColumns(Map<String, String> columns, List<String> key, String unknownBecause,
            Map<String, String> origins, boolean expanded, Map<String, NumericType> numericTypes,
            Set<String> unchangedFields, Map<String, StringType> stringTypes) {
        this(columns, key, unknownBecause, origins, expanded, numericTypes, unchangedFields, stringTypes, List.of());
    }

    public NodeColumns(Map<String, String> columns, List<String> key, String unknownBecause,
            Map<String, String> origins, boolean expanded) {
        this(columns, key, unknownBecause, origins, expanded, Map.of(), columns.keySet(), Map.of());
    }

    public NodeColumns(Map<String, String> columns, String unknownBecause) {
        this(columns, unknownBecause, Map.of());
    }

    public NodeColumns(Map<String, String> columns, String unknownBecause, Map<String, NumericType> numericTypes) {
        this(columns, unknownBecause, numericTypes, columns.keySet(), Map.of());
    }

    public NodeColumns(Map<String, String> columns, String unknownBecause, Map<String, NumericType> numericTypes,
            Set<String> unchangedFields, Map<String, StringType> stringTypes) {
        this(columns, List.of(), unknownBecause, identityOrigins(columns), false,
                numericTypes, unchangedFields, stringTypes);
    }

    public NodeColumns withStringTypes(Map<String, StringType> types) {
        return new NodeColumns(columns, key, unknownBecause, origins, expanded, numericTypes, unchangedFields,
                types, unwindSourceIdFields, keyCandidates, legacyDecimalDeclarations);
    }

    public NodeColumns withUnchangedFields(Set<String> fields) {
        return new NodeColumns(columns, key, unknownBecause, origins, expanded, numericTypes, fields,
                stringTypes, unwindSourceIdFields, keyCandidates, legacyDecimalDeclarations);
    }

    /** Physical row targets carry extra storage declarations. A whole-graph assembly starts with logical types only.
     * A single-input Map, Filter, Union or Unwind can pass or remove these descriptors but never creates one. */
    public NodeColumns withoutStorageDeclarations() {
        if (numericTypes.isEmpty() && stringTypes.isEmpty() && legacyDecimalDeclarations.isEmpty()) return this;
        return new NodeColumns(columns, key, unknownBecause, origins, expanded, Map.of(), unchangedFields,
                Map.of(), unwindSourceIdFields, keyCandidates, Map.of());
    }

    public NodeColumns withNumericTypes(Map<String, NumericType> types) {
        return new NodeColumns(columns, key, unknownBecause, origins, expanded, types, unchangedFields,
                stringTypes, unwindSourceIdFields, keyCandidates, legacyDecimalDeclarations);
    }

    public NodeColumns withLegacyDecimalDeclarations(Map<String, String> declarations) {
        return new NodeColumns(columns, key, unknownBecause, origins, expanded, numericTypes, unchangedFields,
                stringTypes, unwindSourceIdFields, keyCandidates, declarations);
    }

    public NodeColumns {
        // Order-preserving rather than Map.copyOf: the declared order is the output order, and a copy
        // that loses it turns every rebuild of the same node into a differently ordered record.
        columns = Collections.unmodifiableMap(new LinkedHashMap<>(columns));
        key = List.copyOf(key);
        keyCandidates = keyCandidates.stream().map(names -> Collections.unmodifiableSet(new LinkedHashSet<>(names))).toList();
        unwindSourceIdFields = List.copyOf(unwindSourceIdFields);
        origins = Collections.unmodifiableMap(new LinkedHashMap<>(origins));
        numericTypes = Collections.unmodifiableMap(new LinkedHashMap<>(numericTypes));
        stringTypes = Collections.unmodifiableMap(new LinkedHashMap<>(stringTypes));
        legacyDecimalDeclarations = Map.copyOf(legacyDecimalDeclarations);
        unchangedFields = Collections.unmodifiableSet(new LinkedHashSet<>(unchangedFields));
    }

    /** The columns a node produces, worked out; it adds nothing to what tells its rows apart. */
    public static NodeColumns known(Map<String, String> columns) {
        return new NodeColumns(columns, List.of(), null, identityOrigins(columns), false);
    }

    /** The columns a node produces, and the ones of them it adds to the key of its output rows. */
    public static NodeColumns keyed(Map<String, String> columns, List<String> key) {
        return new NodeColumns(columns, key, null, identityOrigins(columns), !key.isEmpty());
    }

    private static Map<String, String> identityOrigins(Map<String, String> columns) {
        Map<String, String> origins = new LinkedHashMap<>();
        columns.keySet().forEach(column -> origins.put(column, column));
        return origins;
    }

    /**
     * No columns, and why - which starts with the node this is about. Empty columns rather than none, so
     * that a caller walking whatever it was handed does not have to ask which of the two it got before
     * it can walk nothing.
     */
    public static NodeColumns unknown(String because) {
        return new NodeColumns(Map.of(), List.of(), because, Map.of(), false);
    }

    /** Whether the columns are the answer, as opposed to the reason there is none. */
    public boolean known() {
        return unknownBecause == null;
    }

    /**
     * What a transform step produces, given what reaches it and, where it has one, what it compiled to.
     * Eight kinds, and the switch is exhaustive over all of them: a ninth cannot be added to the
     * grammar without this stopping the build.
     *
     * <p><b>A script is the one kind that cannot be answered for, and the answer is final rather than
     * pending.</b> Its columns are whatever the script writes on the row while it runs, and its types
     * are not merely hard but undefined - one JS number type means the same script can put a whole
     * number on one row and a fractional one on the next. Analysing the source would answer
     * confidently and sometimes wrongly, which is the one failure this model must not have; asking the
     * author to declare the shape moves the guess rather than removing it, since nothing would hold a
     * row to the declaration. <b>A script also sees events that carry no row at all</b> - it is the
     * only step handed schema changes - so for part of what it sees the question does not even apply,
     * and nothing here may work a row's shape out from one of those.
     */
    public static NodeColumns of(TransformBody body, Map<String, NodeColumns> inputs, JoinPlan compiledJoin) {
        return of(null, body, inputs, compiledJoin);
    }

    /** The same, for a caller that can say which step this is, so a refusal can name it. */
    public static NodeColumns of(String step, TransformBody body, Map<String, NodeColumns> inputs,
            JoinPlan compiledJoin) {
        return switch (body) {
            case TransformBody.Js ignored ->
                    unknown("js: a script settles its own columns while it runs, not before");
            case TransformBody.MapProjection projection ->
                    project(projection.outputFields(), merged(inputs.values()));
            // A predicate decides which rows travel on, never which columns they carry. Handing what
            // reached it back unchanged is the whole of it - including when that answer is an unknown,
            // which then keeps naming the step that actually went dark.
            case TransformBody.Filter ignored -> merged(inputs.values());
            case TransformBody.Unwind unwind -> expanded(unwind, merged(inputs.values()));
            // The merge itself, and nothing besides. It computes what the arm above does, and is
            // written out separately all the same: the two coincide only because a predicate happens
            // not to touch a column, so folding them together would make a later change to one of
            // them silently a change to the other.
            case TransformBody.Union ignored -> merged(inputs.values());
            case TransformBody.Aggregate aggregate ->
                    grouped(step == null ? "aggregate" : step, aggregate, merged(inputs.values()));
            case TransformBody.Nest nest -> rootOf(nest, inputs);
            case TransformBody.Join ignored -> published(compiledJoin);
        };
    }

    /**
     * What a grouped step produces: the group names, then the fields, each typed by its function. None
     * of the input's columns travels on, and the rows are told apart by the group names alone.
     *
     * <p>Every expression is checked against the input here, so a group expression or a field that does
     * not hold is refused with the step's code when the pipeline is applied. A group value may be null,
     * as in SQL, and so may every field but a count: a group whose rows all carry null has no sum.
     */
    /** A node's columns as the types an aggregate step's expressions are checked against. */
    public static Map<String, ValueType> valueTypes(NodeColumns upstream) {
        Map<String, ValueType> input = new LinkedHashMap<>();
        upstream.columns().forEach((name, declared) -> {
            TapstateType type = DeclaredColumnType.typeOf(declared);
            NumericType numeric = upstream.numericTypes().get(name);
            input.put(name, type == TapstateType.DECIMAL
                    ? ValueType.decimal(numeric == null ? null : numeric.scale()) : ValueType.of(type));
        });
        return input;
    }

    private static NodeColumns grouped(String step, TransformBody.Aggregate aggregate, NodeColumns upstream) {
        if (!upstream.known()) {
            return upstream;
        }
        AggregateStepSpec spec = AggregateStepRules.shape(step, aggregate, valueTypes(upstream), true);
        Map<String, String> columns = new LinkedHashMap<>();
        Map<String, NumericType> numbers = new LinkedHashMap<>();
        spec.outputColumns().forEach((name, type) -> {
            boolean count = spec.fields().stream().anyMatch(field -> field.field().equals(name)
                    && (field.function() == RollupFunction.COUNT
                            || field.function() == RollupFunction.COUNT_DISTINCT));
            columns.put(name, DeclaredColumnType.declaredType(type.type(), !count));
            if (type.type() == TapstateType.DECIMAL && type.scale() != null) {
                numbers.put(name, new NumericType(null, null, null, null, null, null, 38, type.scale()));
            }
        });
        return new NodeColumns(columns, spec.outputKey(), null, identityOrigins(columns), false,
                numbers, Set.of(), Map.of());
    }

    /**
     * The one model that reaches a node where several streams do: every column any input carries, and
     * each column only as certain as the least certain input carrying it.
     *
     * <p><b>The union of the field sets, never the intersection.</b> A merge forwards each row as it
     * arrives - nothing strips a column off a row because a sibling stream has no such column - so the
     * intersection describes a row that is never produced, and it is short in the one direction this
     * model must not err in: a column missing here is a column the target table is never built with,
     * and every value in it is then dropped at the write with nothing reporting it.
     *
     * <p><b>Certainty only ever goes down.</b> A column absent from any one input is nullable whatever
     * the inputs carrying it said, because a row from an input without it carries nothing there. A
     * column the inputs disagree about the type of is UNKNOWN rather than the first answer or the
     * wider one: they disagree, and either choice states a type that is wrong for the other's rows.
     *
     * <p>An unknown input carries the whole merge, unreworded. The columns of a merge one of whose
     * inputs nobody can describe are not knowable either, and the name worth keeping is the node that
     * actually went dark rather than the one that merely could not see past it.
     */
    public static NodeColumns merged(Collection<NodeColumns> inputs) {
        if (inputs.isEmpty()) {
            throw new IllegalStateException("a node was worked out with no input at all; every node "
                    + "reads at least one stream, so this is a caller that wired none");
        }
        for (NodeColumns input : inputs) {
            if (!input.known()) {
                return input;
            }
        }
        if (inputs.size() == 1) {
            return inputs.iterator().next();
        }
        Map<String, String> seen = new LinkedHashMap<>();
        Map<String, Integer> carriedBy = new LinkedHashMap<>();
        for (NodeColumns input : inputs) {
            input.columns().forEach((name, declared) -> {
                carriedBy.merge(name, 1, Integer::sum);
                String already = seen.get(name);
                seen.put(name, already == null ? declared : reconciled(already, declared));
            });
        }
        Map<String, String> out = new LinkedHashMap<>();
        seen.forEach((name, declared) -> out.put(name, carriedBy.get(name) == inputs.size()
                ? declared
                : DeclaredColumnType.declaredType(DeclaredColumnType.typeOf(declared), true)));
        NodeColumns first = inputs.iterator().next();
        Map<String, String> origins = new LinkedHashMap<>(first.origins());
        boolean expanded = false;
        for (NodeColumns input : inputs) {
            origins.entrySet().removeIf(entry ->
                    !entry.getValue().equals(input.origins().get(entry.getKey())));
            expanded |= input.expanded();
        }
        Map<String, NumericType> numbers = commonDescriptors(inputs, out.keySet(), NodeColumns::numericTypes);
        Map<String, StringType> strings = commonDescriptors(inputs, out.keySet(), NodeColumns::stringTypes);
        Map<String, String> decimals = commonDescriptors(inputs, out.keySet(), NodeColumns::legacyDecimalDeclarations);
        Set<String> unchanged = new LinkedHashSet<>(out.keySet());
        inputs.forEach(input -> unchanged.retainAll(input.unchangedFields()));
        List<Set<String>> mergedCandidates = mergedKeyCandidates(inputs);
        List<String> mergedKey = mergedCandidates.stream().filter(names -> !names.isEmpty())
                .map(names -> names.iterator().next()).toList();
        return new NodeColumns(out, mergedKey, null,
                origins, expanded, numbers, unchanged, strings, mergedSourceIdentityFields(inputs), mergedCandidates, decimals);
    }

    /** An added key component needs a common alias on every input. */
    private static List<Set<String>> mergedKeyCandidates(Collection<NodeColumns> inputs) {
        if (inputs.stream().flatMap(input -> input.keyCandidates().stream()).anyMatch(Set::isEmpty)) {
            return List.of(Set.of());
        }
        List<Set<String>> shared = inputs.iterator().next().keyCandidates();
        for (NodeColumns input : inputs) {
            shared = KeyProjection.sharedCandidates(shared, input.keyCandidates(), input.columns()::containsKey)
                    .orElseGet(List::of);
            if (shared.isEmpty()) return shared;
        }
        return shared;
    }

    private static <T> Map<String, T> commonDescriptors(Collection<NodeColumns> inputs, Set<String> columns,
            java.util.function.Function<NodeColumns, Map<String, T>> descriptors) {
        Map<String, T> result = new LinkedHashMap<>();
        for (String column : columns) {
            T candidate = null;
            for (NodeColumns input : inputs) {
                // An absent column only affects nullability. Every input carrying it must agree.
                if (!input.columns().containsKey(column)) {
                    continue;
                }
                T descriptor = descriptors.apply(input).get(column);
                if (descriptor == null || (candidate != null && !candidate.equals(descriptor))) {
                    candidate = null;
                    break;
                }
                candidate = descriptor;
            }
            if (candidate != null) {
                result.put(column, candidate);
            }
        }
        return result;
    }

    private static List<String> mergedSourceIdentityFields(Collection<NodeColumns> inputs) {
        return inputs.stream().flatMap(input -> input.unwindSourceIdFields().stream()).distinct().toList();
    }

    public String unwindSourceIdField() {
        return unwindSourceIdFields.size() == 1 ? unwindSourceIdFields.getFirst() : null;
    }

    /** Two inputs' answers for one column: the type they agree on, and null wherever either allows it. */
    private static String reconciled(String seen, String declared) {
        TapstateType type = DeclaredColumnType.typeOf(seen) == DeclaredColumnType.typeOf(declared)
                ? DeclaredColumnType.typeOf(seen)
                : TapstateType.UNKNOWN;
        return DeclaredColumnType.declaredType(type,
                DeclaredColumnType.nullableOf(seen) || DeclaredColumnType.nullableOf(declared));
    }

    /**
     * What an expansion produces: the row it was handed, with the expanded column re-declared as one
     * element instead of the list it was, and an ordinal column beside it where the author asked for
     * one. <b>The expanded column keeps its position</b> - the row is the parent's, one field
     * replaced, so a reader comparing this against the row that arrived sees one column change type
     * rather than a column vanish and another appear at the end.
     *
     * <p><b>A column the row does not carry is not conjured.</b> An expansion naming a field that is
     * not there produces nothing here, the same answer a rename whose source is missing produces:
     * inventing it would describe a target column no write ever fills. Whether that declaration
     * should have been refused in the first place is the validator's question, not this one's.
     *
     * <p><b>The element column is nullable whatever it is declared as.</b> A list may hold a null
     * among its elements, and a row kept for an empty list carries nothing there at all - neither is
     * visible in any declaration, so the only honest answer is the one that allows both. The ordinal
     * is the other way round: every expanded row has a position, so it is only nullable where empty
     * lists are kept and a row without an element can reach the target.
     *
     * <p><b>An element type nobody declared comes out unknown, and that is the answer rather than a
     * failure.</b> The type of what sits inside a list is not something a source's schema carries -
     * the connector framework's own array type has no field for it - so there is nothing here to
     * read and nothing to infer from. Unknown then travels to the write side as a column with no
     * declared type, which is the existing way of saying "the connector decides", not a new one.
     * <b>The declared name is not judged here, because the validator already refused it</b>: a name
     * outside the shared vocabulary is rejected where the author wrote it, with a reason, rather
     * than resolved leniently into the same unknown that declaring nothing produces. What is left
     * here is a fallback for a body that reached this far without passing through that check, and
     * unknown is the right answer for one - it is what a column nobody resolved a type for gets,
     * not a quiet substitution for a type the author asked for.
     */
    private static NodeColumns expanded(TransformBody.Unwind unwind, NodeColumns upstream) {
        UnwindRules.refuseColumnCollisions(unwind.path(), unwind.includeArrayIndex(),
                unwind.elementKey(), upstream.columns().keySet());
        if (!upstream.known()) {
            return upstream;
        }
        boolean mayBeEmpty = Boolean.TRUE.equals(unwind.preserveNullAndEmptyArrays());
        Map<String, String> out = new LinkedHashMap<>(upstream.columns());
        if (out.containsKey(unwind.path())) {
            out.put(unwind.path(),
                    DeclaredColumnType.declaredType(elementType(unwind.elementType()), true));
        }
        if (unwind.includeArrayIndex() != null) {
            out.put(unwind.includeArrayIndex(),
                    DeclaredColumnType.declaredType(TapstateType.INT64, mayBeEmpty));
        }
        // The element's own identifying field is written beside the element as a column of its own,
        // because a key is addressed at the target by column and this one would otherwise be a name
        // only reachable inside the value sitting in the expanded column - which is not a column any
        // store builds, and which the published rule passes over in silence, leaving the rows keyed
        // on the parent alone. Its type is the same nothing the expanded column itself gets: what
        // sits inside a list is not something a source's schema carries, so there is no word for a
        // field of it either.
        if (unwind.elementKey() != null) {
            out.put(unwind.elementKey(),
                    DeclaredColumnType.declaredType(TapstateType.UNKNOWN, mayBeEmpty));
        }
        // Whatever the nodes above added stays added: a second expansion identifies its rows by its
        // own locator and the first one's together, and falling back to the table's own key would be
        // claiming the first expansion's rows are one row.
        List<String> key = new ArrayList<>(upstream.key());
        List<Set<String>> candidates = new ArrayList<>(upstream.keyCandidates());
        String locator = UnwindWriteKeys.elementLocator(unwind);
        if (locator != null && !key.contains(locator)) {
            key.add(locator);
            candidates.add(Set.of(locator));
        }
        Map<String, String> origins = new LinkedHashMap<>(upstream.origins());
        origins.remove(unwind.path());
        origins.remove(unwind.includeArrayIndex());
        origins.remove(unwind.elementKey());
        Map<String, NumericType> numbers = new LinkedHashMap<>(upstream.numericTypes());
        Map<String, StringType> strings = new LinkedHashMap<>(upstream.stringTypes());
        Map<String, String> decimals = new LinkedHashMap<>(upstream.legacyDecimalDeclarations());
        Set<String> unchanged = new LinkedHashSet<>(upstream.unchangedFields());
        // The element and its generated locators are new values, not the parent's declaration.
        for (String replaced : new String[] {unwind.path(), unwind.includeArrayIndex(), unwind.elementKey()}) {
            numbers.remove(replaced);
            strings.remove(replaced);
            decimals.remove(replaced);
            unchanged.remove(replaced);
        }
        return new NodeColumns(out, key, null, origins, true, numbers, unchanged, strings,
                unwind.sourceIdField() != null || upstream.unwindSourceIdFields().isEmpty()
                        ? List.of(unwind.resolvedSourceIdField()) : upstream.unwindSourceIdFields(), candidates, decimals);
    }

    /** The declared element type as the shared vocabulary spells it, or unknown for anything else. */
    private static TapstateType elementType(String declared) {
        if (declared == null) {
            return TapstateType.UNKNOWN;
        }
        try {
            return TapstateType.valueOf(declared.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException outsideTheVocabulary) {
            return TapstateType.UNKNOWN;
        }
    }

    /**
     * What a nest publishes: the columns of the stream its root names, that root's upsert key leading.
     * <b>The embedded children contribute none of their own</b> - their rows sit inside the documents
     * rather than beside them, so a column of theirs here would be a target column no write ever
     * fills. That is what the assembled model already said; this is the same answer, moved to where
     * every other node's is worked out rather than a second one beside it.
     *
     * <p>A key naming a column the root does not carry is left out rather than invented. It travels on
     * one column short, which the sink reports against the table it is writing, where conjuring the
     * column would instead describe a table the connector cannot create.
     *
     * <p><b>Which columns those are survives only as their order.</b> This vocabulary is column name to
     * declared type and has nowhere to say "and this one is the key" - said out loud because an order
     * that happens to lead with a key reads like a model that carries one.
     *
     * <p>A root that is not among the inputs is a caller that has not resolved the nest's wiring rather
     * than anything an author wrote, so it crashes bare: an unknown would file it away as a stream
     * that merely could not be described, which is an ordinary state nobody investigates.
     */
    private static NodeColumns rootOf(TransformBody.Nest nest, Map<String, NodeColumns> inputs) {
        String alias = nest.root().from();
        NodeColumns root = inputs.get(alias);
        if (root == null) {
            throw new IllegalStateException("nest root '" + alias + "' is not among the inputs "
                    + inputs.keySet() + "; the root's own stream has to be resolved before a nest's"
                    + " columns are worked out");
        }
        if (!root.known()) {
            return root;
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (String column : nest.root().key() == null ? List.<String>of() : nest.root().key()) {
            String declared = root.columns().get(column);
            if (declared != null) {
                out.put(column, declared);
            }
        }
        root.columns().forEach(out::putIfAbsent);
        return known(out).withNumericTypes(root.numericTypes()).withStringTypes(root.stringTypes())
                .withUnchangedFields(root.unchangedFields()).withLegacyDecimalDeclarations(root.legacyDecimalDeclarations());
    }

    /**
     * What a join publishes: the flat row its compiled query produces, in the order it publishes it,
     * each column rendered the way every other derived column is.
     *
     * <p><b>This is the one node whose answer does not follow from what reaches it.</b> A join's
     * columns come from its SELECT and from what its sources say they hold, which is what compiling
     * the query works out; the streams themselves say nothing about the shape of the widened row. So
     * the inputs go unread here, and arriving with nothing compiled is a caller that has not compiled
     * the step - a defect on this side, hence bare.
     */
    private static NodeColumns published(JoinPlan compiledJoin) {
        if (compiledJoin == null) {
            throw new IllegalStateException("a join was worked out with no compiled query; its columns"
                    + " come from its SELECT, so the step has to be compiled before it is asked");
        }
        Map<String, String> columns = new LinkedHashMap<>();
        for (OutputField field : compiledJoin.outputFields()) {
            columns.put(field.name(), DeclaredColumnType.declaredType(field));
        }
        return known(columns);
    }

    /**
     * The column rule for a push format, currently exercised only by rule tests because push delivery
     * is not assembled. An omitted format selects the envelope rule.
     */
    public static NodeColumns of(PushElement element, NodeColumns upstream) {
        return switch (element.format()) {
            // The envelope wraps the row in metadata rather than reshaping it, so the row travels on
            // with the columns it arrived with. The wrapper's own names are not among them: they
            // describe the change, and this records what the change is to.
            case null -> upstream;
            // One expression produces the entire body, so what it yields is a single value and not a
            // set of named columns - a map literal included, since CEL types a map by its value type
            // and never by its keys. The type it does yield is named because that is the whole of what
            // can be said, and a reader who wants the columns has to look at the expression.
            case PushFormat.Cel cel -> upstream.known()
                    ? unknown("serve.push cel: the body is one expression producing "
                            + RowExpressions.typedValueType(cel.expr(), typesOf(upstream))
                            + ", which names no columns of its own")
                    : upstream;
            case PushFormat.Fields fields -> project(fields.fields(), upstream);
        };
    }

    /**
     * What a view stores: the rows it is given, so the columns it is given. A view carries a schema
     * policy of its own - whether the shape is held to and how it may move - but a policy says what
     * happens to a shape rather than what the shape is, so nothing there is read here.
     */
    public static NodeColumns of(ViewBlock view, NodeColumns upstream) {
        return switch (view) {
            case ViewBlock.Inline ignored -> upstream;
            case ViewBlock.Use use -> throw notExpanded("view", use.use());
        };
    }

    /**
     * Enumerates the push definitions for the rule tests. This has no runtime caller: push delivery
     * is not assembled and these definitions must not acquire placeholder model records. The switch
     * remains exhaustive so a new serve shape requires an explicit enumeration rule.
     */
    public static List<PushElement> pushNodesOf(ServeBlock serve) {
        return switch (serve) {
            case ServeBlock.Inline inline -> inline.push() == null ? List.of() : inline.push();
            case ServeBlock.Use use -> throw notExpanded("serve", use.use());
        };
    }

    /**
     * The projection both the map step and the per-field push format are: the declared rules in
     * declared order, then every upstream column no rule already spoke for, in the order it arrived.
     * <b>This mirrors what the projection actually does to a row, rule for rule</b> - a rename takes
     * the source column's type and consumes it, a drop removes it, a literal and a computed value add
     * one, an output name wins over a same-named column arriving from upstream, and a rename whose
     * source is not there produces nothing rather than an empty column. The two have to agree: this is
     * the shape a target table is later built to, and a row that does not fit it fails at the write.
     *
     * <p>An unknown upstream comes straight back out. Re-wording it here would replace the name of the
     * step that went dark with the name of a step that merely could not see past it, and the first is
     * the one worth having by the time anybody reads a pipeline's model.
     */
    private static NodeColumns project(Map<String, FieldRule> rules, NodeColumns upstream) {
        if (!upstream.known()) {
            return upstream;
        }
        Map<String, TapstateType> upstreamTypes = typesOf(upstream);
        Map<String, String> out = new LinkedHashMap<>();
        Map<String, NumericType> numbers = new LinkedHashMap<>();
        Map<String, StringType> strings = new LinkedHashMap<>();
        Map<String, String> decimals = new LinkedHashMap<>();
        Set<String> unchanged = new LinkedHashSet<>();
        Set<String> consumed = new LinkedHashSet<>();
        Set<String> dropped = new LinkedHashSet<>();

        applyRules(rules, upstream, upstreamTypes, out, numbers, strings, decimals, unchanged, consumed, dropped);
        passThrough(upstream, out, numbers, strings, decimals, unchanged, consumed, dropped);
        Map<String, String> origins = projectedOrigins(rules, upstream, out.keySet());

        List<Set<String>> candidates = new ArrayList<>();
        for (Set<String> names : KeyProjection.candidates(
                upstream.keyCandidates(), rules, upstream.columns()::containsKey)) {
            Set<String> surviving = new LinkedHashSet<>(names);
            surviving.retainAll(out.keySet());
            // An empty set records a required key component that has lost all its aliases.
            candidates.add(surviving);
        }
        List<String> key = candidates.stream().filter(names -> !names.isEmpty())
                .map(names -> names.iterator().next()).toList();
        return new NodeColumns(out, key, null,
                origins, upstream.expanded(), numbers, unchanged, strings, upstream.unwindSourceIdFields(), candidates, decimals);
    }

    private static void applyRules(
            Map<String, FieldRule> rules, NodeColumns upstream, Map<String, TapstateType> upstreamTypes,
            Map<String, String> out, Map<String, NumericType> numbers, Map<String, StringType> strings,
            Map<String, String> decimals, Set<String> unchanged, Set<String> consumed, Set<String> dropped) {
        rules.forEach((output, rule) -> {
            switch (rule) {
                case FieldRule.Rename rename ->
                        applyRename(rename, output, upstream, out, numbers, strings, decimals, unchanged, consumed);
                case FieldRule.Drop ignored -> dropped.add(output);
                // A literal is the one column here that is known not to be absent: it is the same
                // written-down value on every row.
                case FieldRule.Literal literal ->
                        out.put(output, DeclaredColumnType.declaredType(literalType(literal.value()), false));
                // Nullable, always: an expression over a column that may be absent may itself yield
                // nothing, and no part of the expression language says otherwise.
                case FieldRule.Computed computed -> {
                    out.put(output, DeclaredColumnType.declaredType(
                            RowExpressions.typedValueType(computed.celExpr(), upstreamTypes), true));
                    keepMovedDescriptors(output, computed.celExpr(), upstream, numbers, strings, decimals);
                }
            }
        });
    }

    private static void applyRename(
            FieldRule.Rename rename, String output, NodeColumns upstream,
            Map<String, String> out, Map<String, NumericType> numbers, Map<String, StringType> strings,
            Map<String, String> decimals, Set<String> unchanged, Set<String> consumed) {
        consumed.add(rename.sourceField());
        String renamed = upstream.columns().get(rename.sourceField());
        if (renamed != null) {
            out.put(output, renamed);
            if (output.equals(rename.sourceField()) && upstream.unchangedFields().contains(output)) {
                unchanged.add(output);
            }
            copyTypeDescriptors(output, rename.sourceField(), upstream, numbers, strings, decimals);
        }
    }

    private static void passThrough(
            NodeColumns upstream, Map<String, String> out,
            Map<String, NumericType> numbers, Map<String, StringType> strings,
            Map<String, String> decimals, Set<String> unchanged, Set<String> consumed, Set<String> dropped) {
        upstream.columns().forEach((name, type) -> {
            if (!out.containsKey(name) && !consumed.contains(name) && !dropped.contains(name)) {
                out.put(name, type);
                if (upstream.unchangedFields().contains(name)) {
                    unchanged.add(name);
                }
                copyTypeDescriptors(name, name, upstream, numbers, strings, decimals);
            }
        });
    }

    private static void copyTypeDescriptors(
            String target, String source, NodeColumns upstream,
            Map<String, NumericType> numbers, Map<String, StringType> strings, Map<String, String> decimals) {
        if (upstream.stringTypes().containsKey(source)) {
            strings.put(target, upstream.stringTypes().get(source));
        }
        if (upstream.numericTypes().containsKey(source)) {
            numbers.put(target, upstream.numericTypes().get(source));
        }
        if (upstream.legacyDecimalDeclarations().containsKey(source)) {
            decimals.put(target, upstream.legacyDecimalDeclarations().get(source));
        }
    }

    private static Map<String, String> projectedOrigins(
            Map<String, FieldRule> rules, NodeColumns upstream, Set<String> outputColumns) {
        Map<String, String> origins = new LinkedHashMap<>();
        for (String output : outputColumns) {
            String origin = resolveOrigin(rules.get(output), output, upstream);
            if (origin != null) {
                origins.put(output, origin);
            }
        }
        return origins;
    }

    private static String resolveOrigin(FieldRule rule, String output, NodeColumns upstream) {
        // A rename with no source emits nothing. The original output-named column can still
        // pass through, so its identity must follow that actual value rather than the rule.
        if (rule instanceof FieldRule.Rename rename) {
            String source = rename.sourceField();
            return upstream.columns().containsKey(source)
                    ? upstream.origins().get(source) : upstream.origins().get(output);
        }
        if (rule instanceof FieldRule.Computed computed) {
            String moved = RowExpressions.movedAfterColumn(computed.celExpr());
            if (moved != null && upstream.columns().containsKey(moved)) {
                return upstream.origins().get(moved);
            }
            return null;
        }
        if (rule == null) {
            return upstream.origins().get(output);
        }
        return null;
    }

    /**
     * Hands {@code output} the descriptors of the upstream column {@code expr} does nothing but read. Such
     * a value is that column's own, so it keeps what a rename keeps; without them a moved decimal has no
     * precision, scale or range, and a target cannot build the column the value is written to. Any other
     * expression produces a value nothing was declared about, and hands on nothing.
     */
    private static void keepMovedDescriptors(String output, String expr, NodeColumns upstream,
            Map<String, NumericType> numbers, Map<String, StringType> strings, Map<String, String> decimals) {
        String moved = RowExpressions.movedColumn(expr);
        if (moved == null || !upstream.columns().containsKey(moved)) {
            return;
        }
        copyTypeDescriptors(output, moved, upstream, numbers, strings, decimals);
    }

    /**
     * What a written-down value is. A literal is written in the pipeline's own text, so its type is
     * whatever the text parsed to and nothing else is consulted; a shape the parser produces that is
     * not one of these is unknown rather than the closest of them, for the same reason a computed
     * value outside the expression language's own types is.
     */
    public static TapstateType literalType(Object value) {
        return switch (value) {
            case Boolean ignored -> TapstateType.BOOLEAN;
            case String ignored -> TapstateType.STRING;
            case Integer ignored -> TapstateType.INT64;
            case Long ignored -> TapstateType.INT64;
            case Double ignored -> TapstateType.DOUBLE;
            default -> TapstateType.UNKNOWN;
        };
    }

    /** The upstream columns as the expression checker wants them: the type alone, without the null. */
    private static Map<String, TapstateType> typesOf(NodeColumns upstream) {
        Map<String, TapstateType> types = new LinkedHashMap<>();
        upstream.columns().forEach((name, declared) -> types.put(name, DeclaredColumnType.typeOf(declared)));
        return types;
    }

    /**
     * Reaching a reference here means the caller skipped expanding it. Bare rather than coded: the
     * reference was resolved against the workspace when the pipeline was applied, so its survival to
     * this point is a defect on this side and nothing an author can act on.
     */
    private static IllegalStateException notExpanded(String block, String referenced) {
        return new IllegalStateException(block + " '" + referenced
                + "' is still a use-reference; it has to be expanded before a node is worked out");
    }
}
