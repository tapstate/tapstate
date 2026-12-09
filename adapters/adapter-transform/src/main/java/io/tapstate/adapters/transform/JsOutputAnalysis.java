package io.tapstate.adapters.transform;

import com.oracle.js.parser.TokenType;
import com.oracle.js.parser.ir.AccessNode;
import com.oracle.js.parser.ir.BaseNode;
import com.oracle.js.parser.ir.BinaryNode;
import com.oracle.js.parser.ir.Block;
import com.oracle.js.parser.ir.BlockStatement;
import com.oracle.js.parser.ir.BreakNode;
import com.oracle.js.parser.ir.CallNode;
import com.oracle.js.parser.ir.CaseNode;
import com.oracle.js.parser.ir.CatchNode;
import com.oracle.js.parser.ir.ContinueNode;
import com.oracle.js.parser.ir.DebuggerNode;
import com.oracle.js.parser.ir.EmptyNode;
import com.oracle.js.parser.ir.Expression;
import com.oracle.js.parser.ir.ExpressionList;
import com.oracle.js.parser.ir.ExpressionStatement;
import com.oracle.js.parser.ir.ForNode;
import com.oracle.js.parser.ir.FunctionNode;
import com.oracle.js.parser.ir.IdentNode;
import com.oracle.js.parser.ir.IfNode;
import com.oracle.js.parser.ir.IndexNode;
import com.oracle.js.parser.ir.JoinPredecessorExpression;
import com.oracle.js.parser.ir.LexicalContext;
import com.oracle.js.parser.ir.LiteralNode;
import com.oracle.js.parser.ir.ObjectNode;
import com.oracle.js.parser.ir.PropertyNode;
import com.oracle.js.parser.ir.ReturnNode;
import com.oracle.js.parser.ir.Statement;
import com.oracle.js.parser.ir.SwitchNode;
import com.oracle.js.parser.ir.TemplateLiteralNode;
import com.oracle.js.parser.ir.TernaryNode;
import com.oracle.js.parser.ir.ThrowNode;
import com.oracle.js.parser.ir.TryNode;
import com.oracle.js.parser.ir.UnaryNode;
import com.oracle.js.parser.ir.VarNode;
import com.oracle.js.parser.ir.WhileNode;
import com.oracle.js.parser.ir.visitor.NodeVisitor;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.JsNodeModel.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static io.tapstate.adapters.transform.JsModelParser.limit;
import static io.tapstate.adapters.transform.JsModelParser.unsupported;
import static io.tapstate.core.dsl.JsNodeModel.join;

/** Abstract interpretation over captured event models. No guest values or runtime engine enter this class. */
public final class JsOutputAnalysis {
    private static final int MAX_PATHS = 64;
    private static final int MAX_WORK = 65_536;
    private static final int MAX_CALL_DEPTH = 4;
    private static final int MAX_LOOP_PASSES = 6;

    private static final Field NULL = new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NULL_ONLY, null);
    private static final Field UNKNOWN = new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null);
    private static final Field REMOVED = new Field(TapstateType.UNKNOWN, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, null);

    private enum NullKind { NONE, NULL, UNDEFINED, NULL_OR_UNDEFINED }

    private static final ValueRef UNDEFINED_VAL = new ValueRef(NULL, null, null, null, NullKind.UNDEFINED);
    private static final ValueRef NULL_VAL = new ValueRef(NULL, null, null, null, NullKind.NULL);
    private static final ValueRef UNKNOWN_VAL = new ValueRef(UNKNOWN, null, null, null, NullKind.NONE);

    private static final Set<String> PURE_STRING_METHODS = Set.of(
            "trim", "trimStart", "trimEnd", "trimLeft", "trimRight",
            "toLowerCase", "toUpperCase", "toLocaleLowerCase", "toLocaleUpperCase",
            "substring", "substr", "replace", "replaceAll",
            "padStart", "padEnd", "repeat", "charAt", "normalize",
            "toFixed", "toPrecision", "toExponential", "toString",
            "toISOString", "toUTCString", "toDateString", "toTimeString", "toLocaleString",
            "join"
    );
    private static final Set<String> PURE_BOOLEAN_METHODS = Set.of(
            "startsWith", "endsWith", "includes", "hasOwnProperty", "test", "some", "every"
    );
    private static final Set<String> PURE_INT_METHODS = Set.of(
            "indexOf", "lastIndexOf", "search", "localeCompare", "findIndex", "findLastIndex"
    );
    private static final Set<String> PURE_NUMERIC_UNKNOWN_METHODS = Set.of(
            "charCodeAt", "codePointAt",
            "getTime", "getFullYear", "getUTCFullYear",
            "getMonth", "getUTCMonth", "getDate", "getUTCDate", "getDay", "getUTCDay",
            "getHours", "getUTCHours", "getMinutes", "getUTCMinutes", "getSeconds", "getUTCSeconds",
            "getMilliseconds", "getUTCMilliseconds", "getTimezoneOffset"
    );
    private static final Set<String> PURE_ARRAY_METHODS = Set.of(
            "split", "map", "filter", "flat", "flatMap", "toReversed", "toSorted", "toSpliced"
    );
    private static final Set<String> PURE_UNKNOWN_METHODS = Set.of(
            "find", "findLast", "reduce", "reduceRight", "match", "exec", "valueOf", "forEach"
    );
    private static final Set<String> MUTATING_ARRAY_METHODS = Set.of(
            "push", "pop", "shift", "unshift", "splice", "sort", "reverse", "fill", "copyWithin"
    );
    private static final Set<String> MATH_METHODS = Set.of(
            "abs", "acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "cbrt", "ceil",
            "clz32", "cos", "cosh", "exp", "expm1", "floor", "fround", "hypot", "imul", "log",
            "log10", "log1p", "log2", "max", "min", "pow", "random", "round", "sign", "sin",
            "sinh", "sqrt", "tan", "tanh", "trunc"
    );
    private static final Set<String> MATH_CONSTANTS = Set.of(
            "PI", "E", "LN2", "LN10", "LOG2E", "LOG10E", "SQRT1_2", "SQRT2"
    );
    private static final Set<String> NUMBER_CONSTANTS = Set.of(
            "MAX_SAFE_INTEGER", "MIN_SAFE_INTEGER", "MAX_VALUE", "MIN_VALUE",
            "EPSILON", "NaN", "POSITIVE_INFINITY", "NEGATIVE_INFINITY"
    );
    private static final Set<String> CALLBACK_METHODS = Set.of(
            "map", "filter", "forEach", "find", "findLast", "findIndex", "findLastIndex",
            "some", "every", "flatMap", "reduce", "reduceRight", "sort", "toSorted"
    );
    private static final Set<String> OPTIONAL_CALLBACK_ARG_METHODS = Set.of(
            "replace", "replaceAll", "sort", "toSorted"
    );
    private static final Set<String> COERCION_HOOKS = Set.of(
            "toString", "valueOf", "toJSON", "toLocaleString"
    );

    @FunctionalInterface
    public interface Prepared {
        List<Analysis> analyze(List<Event> events);
    }

    public static List<Analysis> analyze(String script, List<Event> events) {
        return prepare(script).analyze(events);
    }

    /** A single planning operation can reuse parsed scripts across nodes and table models. */
    public static Analyzer forDerivation() {
        Map<String, Prepared> scripts = new ConcurrentHashMap<>();
        return (source, events) -> scripts.computeIfAbsent(source, JsOutputAnalysis::prepare).analyze(events);
    }

    /** Reuse syntax and lexical bindings on distinct captured inputs. */
    public static Prepared prepare(String script) {
        try {
            var functions = JsModelParser.parse(script);
            var process = Function.of(functions.process(), false, false);
            var filter = functions.filter() == null ? null : Function.of(functions.filter(), true, false);
            var helpers = new LinkedHashMap<String, FunctionRef>();
            for (var entry : functions.helpers().entrySet()) {
                helpers.put(entry.getKey(), new FunctionRef(entry.getValue(), Function.of(entry.getValue(), false, true), true));
            }
            var helperMap = Map.copyOf(helpers);
            return events -> {
                checkEventCount(events);
                var results = new ArrayList<Analysis>();
                for (var event : events) {
                    try {
                        results.add(new JsOutputAnalysis(event, helperMap).run(functions, process, filter));
                    } catch (JsModelParser.Refused problem) {
                        results.add(refused(problem));
                    }
                }
                return List.copyOf(results);
            };
        } catch (JsModelParser.Refused problem) {
            return events -> {
                checkEventCount(events);
                return java.util.Collections.nCopies(events.size(), refused(problem));
            };
        }
    }

    private static void checkEventCount(List<Event> events) {
        if (events.size() > 16) throw new IllegalArgumentException("too many input event variants");
    }

    private static Analysis refused(JsModelParser.Refused problem) {
        return new Analysis(null, problem.problem, problem.getMessage(), problem.line, problem.column);
    }

    private final Event event;
    private final Map<String, FunctionRef> helpers;
    private Map<String, Binding> topLevelBindings = Map.of();
    private Set<String> topLevelConstNames = Set.of();
    private int remaining = MAX_WORK;
    private int callDepth;
    private int finallyDepth;
    private int nextScopeId;
    private boolean exploredAlternatives;
    private final Summary before = new Summary();
    private final Summary after = new Summary();

    private JsOutputAnalysis(Event event, Map<String, FunctionRef> helpers) {
        this.event = event;
        this.helpers = helpers;
    }

    private void charge(int cost) {
        if (cost > remaining) throw limit("JavaScript model transfer budget exceeded");
        remaining -= cost;
    }

    /** Sparse copy-on-write overlay over an immutable input image so path forks scale with touched fields. */
    private static final class Shape {
        Map<String, Field> base;
        final Map<String, Field> overlay;
        final Map<String, Binding> aliases;
        boolean open;

        Shape(Map<String, Field> base, Map<String, Field> overlay, Map<String, Binding> aliases, boolean open) {
            this.base = base;
            this.overlay = overlay;
            this.aliases = aliases;
            this.open = open;
        }

        Field get(String name) {
            Field changed = overlay.get(name);
            if (changed != null) return changed == REMOVED ? null : changed;
            return base.get(name);
        }

        void put(String name, Field value) {
            overlay.put(name, value);
        }

        void remove(String name) {
            if (base.containsKey(name)) overlay.put(name, REMOVED);
            else overlay.remove(name);
            aliases.remove(name);
        }

        void invalidate() {
            base = Map.of();
            overlay.clear();
            open = true;
        }

        void dropRetainedAndOpen() {
            var all = new LinkedHashMap<String, Field>();
            base.forEach((name, field) -> {
                Field changed = overlay.get(name);
                if (changed == null) all.put(name, stripRetained(field));
                else if (changed != REMOVED) all.put(name, stripRetained(changed));
            });
            overlay.forEach((name, field) -> {
                if (field != REMOVED && !base.containsKey(name)) all.put(name, stripRetained(field));
            });
            base = Map.of();
            overlay.clear();
            overlay.putAll(all);
            open = true;
        }

        private static Field stripRetained(Field field) {
            return field.retainedInput() == null ? field
                    : new Field(TapstateType.UNKNOWN, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, null);
        }
    }

    private Shape initialImage(Map<String, Field> fields, boolean open) {
        if (fields == null) return null;
        charge(1);
        return new Shape(fields, new LinkedHashMap<>(), new HashMap<>(), open);
    }

    private Shape copy(Shape value) {
        return copy(value, new IdentityHashMap<>());
    }

    private Shape copy(Shape value, IdentityHashMap<Binding, Binding> memo) {
        if (value == null) return null;
        charge(1 + value.overlay.size() + value.aliases.size());
        var copiedAliases = new HashMap<String, Binding>(value.aliases.size());
        value.aliases.forEach((k, v) -> copiedAliases.put(k, copyBinding(v, memo)));
        return new Shape(value.base, new LinkedHashMap<>(value.overlay), copiedAliases, value.open);
    }

    private Shape joinShape(Shape left, Shape right, Map<IdentityPair, Binding> memo) {
        if (left == null && right == null) return null;
        if (left == null) return copy(right);
        if (right == null) return copy(left);
        var joinedAliases = new HashMap<String, Binding>();
        var aliasKeys = new HashSet<>(left.aliases.keySet());
        aliasKeys.addAll(right.aliases.keySet());
        for (var key : aliasKeys) {
            var lAlias = left.aliases.get(key);
            var rAlias = right.aliases.get(key);
            if (lAlias == null) joinedAliases.put(key, joinBinding(UNKNOWN_VAL, rAlias, memo));
            else if (rAlias == null) joinedAliases.put(key, joinBinding(lAlias, UNKNOWN_VAL, memo));
            else joinedAliases.put(key, joinBinding(lAlias, rAlias, memo));
        }
        if (left.base == right.base) {
            charge(1 + left.overlay.size() + right.overlay.size());
            var merged = new Shape(left.base, new LinkedHashMap<>(left.overlay), joinedAliases, left.open || right.open);
            var touched = new LinkedHashSet<>(left.overlay.keySet());
            touched.addAll(right.overlay.keySet());
            for (var name : touched) {
                var a = left.get(name);
                var b = right.get(name);
                if (a == null && b == null) {
                    if (merged.base.containsKey(name)) merged.overlay.put(name, REMOVED);
                    else merged.overlay.remove(name);
                } else if (a == null) {
                    merged.put(name, join(b, null, left.open));
                } else {
                    merged.put(name, join(a, b, right.open));
                }
            }
            return merged;
        }
        var leftFields = materialize(left);
        var rightFields = materialize(right);
        leftFields.replaceAll((name, field) -> join(field, rightFields.get(name), right.open));
        rightFields.forEach((name, field) -> leftFields.computeIfAbsent(name, ignored -> join(field, null, left.open)));
        return new Shape(Map.of(), leftFields, joinedAliases, left.open || right.open);
    }

    private boolean shapeEquals(Shape left, Shape right, Set<IdentityPair> seen) {
        if (left == right) return true;
        if (left == null || right == null) return false;
        if (left.open != right.open) return false;
        if (!bindingMapEquals(left.aliases, right.aliases, seen)) return false;
        if (left.base == right.base) {
            var touched = new HashSet<>(left.overlay.keySet());
            touched.addAll(right.overlay.keySet());
            for (var name : touched) {
                if (!Objects.equals(left.get(name), right.get(name))) return false;
            }
            return true;
        }
        return materialize(left).equals(materialize(right));
    }

    private Map<String, Field> materialize(Shape value) {
        charge(1 + value.base.size() + value.overlay.size());
        var result = new LinkedHashMap<String, Field>();
        value.base.forEach((name, field) -> {
            Field changed = value.overlay.get(name);
            if (changed == null) result.put(name, field);
            else if (changed != REMOVED) result.put(name, changed);
        });
        value.overlay.forEach((name, field) -> {
            if (field != REMOVED && !value.base.containsKey(name)) result.put(name, field);
        });
        return result;
    }

    private sealed interface Binding {}
    private record RecordRef() implements Binding {}
    private record ContextRef() implements Binding {}
    private record ImageRef(String image) implements Binding {}
    private record NestedFieldRef(String image, String rootField, boolean root, boolean nonNull) implements Binding {}
    private record FunctionRef(FunctionNode node, Function meta, boolean topLevel) implements Binding {}
    private record AmbiguousRef() implements Binding {}
    private record ValueRef(Field field, String stringValue, Boolean boolValue, Double numberValue,
            NullKind nullKind) implements Binding {
        boolean nullOrUndefined() { return nullKind != NullKind.NONE; }
    }

    /** Local JS object literal shape plus tracked non-primitive property references. */
    private static final class ObjectShapeRef implements Binding {
        Shape shape;
        final Map<String, Binding> refProps;
        boolean frozen;

        ObjectShapeRef(Shape shape, Map<String, Binding> refProps, boolean frozen) {
            this.shape = shape;
            this.refProps = refProps;
            this.frozen = frozen;
        }
    }

    /** Shallow copy of the input record (e.g. {@code { ...r, after: ... }}) with tracked metadata validity. */
    private static final class RecordCopyRef implements Binding {
        Binding before;
        Binding after;
        boolean validMetadata;
        boolean frozen;

        RecordCopyRef(Binding before, Binding after, boolean validMetadata, boolean frozen) {
            this.before = before;
            this.after = after;
            this.validMetadata = validMetadata;
            this.frozen = frozen;
        }
    }

    /** Fresh local array that tracks element references without severing object identity. */
    private static final class FreshArrayRef implements Binding {
        Binding elementAlias;
        boolean frozen;

        FreshArrayRef(Binding elementAlias, boolean frozen) {
            this.elementAlias = elementAlias;
            this.frozen = frozen;
        }
    }

    private record DeferredReturn(boolean recordRef, Binding before, Binding after) {}

    private static final RecordRef RECORD_REF = new RecordRef();
    private static final ContextRef CONTEXT_REF = new ContextRef();
    private static final AmbiguousRef AMBIGUOUS_REF = new AmbiguousRef();

    private static final class Path {
        Shape before;
        Shape after;
        final Map<String, Binding> bindings = new HashMap<>();
        boolean ended;
        boolean broken;
        boolean continued;
        boolean thrown;
        Truth filterVerdict = Truth.UNKNOWN;
        Binding returnValue;
        DeferredReturn deferredReturn;
        int minEmissions;
        int maxEmissions;

        Path(Shape before, Shape after) {
            this.before = before;
            this.after = after;
        }

        boolean halted() {
            return ended || broken || continued || thrown;
        }

        Shape image(String name) {
            return switch (name) {
                case "before" -> before;
                case "after" -> after;
                default -> throw unsupported("unsupported event member");
            };
        }

        void setImage(String name, Shape value) {
            switch (name) {
                case "before" -> before = value;
                case "after" -> after = value;
                default -> throw unsupported("unsupported event member");
            }
        }
    }

    private static final class IdentityPair {
        final Binding left;
        final Binding right;

        IdentityPair(Binding left, Binding right) {
            this.left = left;
            this.right = right;
        }

        @Override public boolean equals(Object o) {
            return o instanceof IdentityPair other && left == other.left && right == other.right;
        }

        @Override public int hashCode() {
            return 31 * System.identityHashCode(left) + System.identityHashCode(right);
        }
    }

    private static void freezeBinding(Binding binding, IdentityHashMap<Binding, Boolean> seen) {
        if (binding == null || seen.put(binding, Boolean.TRUE) != null) return;
        if (binding instanceof ObjectShapeRef obj) {
            obj.frozen = true;
            obj.refProps.values().forEach(v -> freezeBinding(v, seen));
            obj.shape.aliases.values().forEach(v -> freezeBinding(v, seen));
        } else if (binding instanceof FreshArrayRef arr) {
            arr.frozen = true;
            freezeBinding(arr.elementAlias, seen);
        } else if (binding instanceof RecordCopyRef copy) {
            copy.frozen = true;
            freezeBinding(copy.before, seen);
            freezeBinding(copy.after, seen);
        }
    }

    private Binding copyBinding(Binding binding, IdentityHashMap<Binding, Binding> memo) {
        if (binding instanceof ObjectShapeRef ref) {
            if (ref.frozen) return ref;
            Binding existing = memo.get(ref);
            if (existing != null) return existing;
            var copiedRefs = new HashMap<String, Binding>(ref.refProps.size());
            var copied = new ObjectShapeRef(null, copiedRefs, false);
            memo.put(ref, copied);
            copied.shape = copy(ref.shape, memo);
            ref.refProps.forEach((k, v) -> copiedRefs.put(k, copyBinding(v, memo)));
            return copied;
        }
        if (binding instanceof RecordCopyRef ref) {
            if (ref.frozen) return ref;
            Binding existing = memo.get(ref);
            if (existing != null) return existing;
            var copied = new RecordCopyRef(null, null, ref.validMetadata, false);
            memo.put(ref, copied);
            copied.before = copyBinding(ref.before, memo);
            copied.after = copyBinding(ref.after, memo);
            return copied;
        }
        if (binding instanceof FreshArrayRef ref) {
            if (ref.frozen) return ref;
            Binding existing = memo.get(ref);
            if (existing != null) return existing;
            var copied = new FreshArrayRef(null, false);
            memo.put(ref, copied);
            copied.elementAlias = copyBinding(ref.elementAlias, memo);
            return copied;
        }
        return binding;
    }

    private Path fork(Path path) {
        exploredAlternatives = true;
        charge(1 + path.bindings.size());
        var memo = new IdentityHashMap<Binding, Binding>();
        var next = new Path(copy(path.before, memo), copy(path.after, memo));
        path.bindings.forEach((name, binding) -> next.bindings.put(name, copyBinding(binding, memo)));
        next.ended = path.ended;
        next.broken = path.broken;
        next.continued = path.continued;
        next.thrown = path.thrown;
        next.filterVerdict = path.filterVerdict;
        next.returnValue = copyBinding(path.returnValue, memo);
        next.deferredReturn = path.deferredReturn == null ? null
                : new DeferredReturn(path.deferredReturn.recordRef(),
                        copyBinding(path.deferredReturn.before(), memo),
                        copyBinding(path.deferredReturn.after(), memo));
        next.minEmissions = path.minEmissions;
        next.maxEmissions = path.maxEmissions;
        return next;
    }

    private List<Path> mergePaths(List<Path> paths) {
        if (paths.size() <= 1) return paths;
        var merged = new ArrayList<Path>(paths.size());
        for (var candidate : paths) {
            boolean combined = false;
            for (var existing : merged) {
                if (canMerge(existing, candidate)) {
                    mergeInto(existing, candidate);
                    combined = true;
                    break;
                }
            }
            if (!combined) merged.add(candidate);
        }
        return merged;
    }

    private static boolean canMerge(Path a, Path b) {
        if (a.ended != b.ended || a.broken != b.broken || a.continued != b.continued || a.thrown != b.thrown) {
            return false;
        }
        if (a.filterVerdict != b.filterVerdict) return false;
        if ((a.before == null) != (b.before == null) || (a.after == null) != (b.after == null)) return false;
        if (!deferredReturnCompatible(a.deferredReturn, b.deferredReturn)) return false;
        var seen = new HashSet<IdentityPair>();
        if (!shapeAliasesCompatible(a.before, b.before, seen) || !shapeAliasesCompatible(a.after, b.after, seen)) {
            return false;
        }
        // Keep distinct live reference aliases separate so path-sensitive alias targets stay exact.
        for (var entry : a.bindings.entrySet()) {
            if (!bindingsMergeCompatible(entry.getValue(), b.bindings.get(entry.getKey()), seen)) return false;
        }
        for (var entry : b.bindings.entrySet()) {
            if (!a.bindings.containsKey(entry.getKey()) && hasLiveAlias(entry.getValue())) return false;
        }
        return true;
    }

    private static boolean deferredReturnCompatible(DeferredReturn a, DeferredReturn b) {
        if (a == b) return true;
        if (a == null || b == null) return false;
        if (a.recordRef() != b.recordRef()) return false;
        var seen = new HashSet<IdentityPair>();
        return bindingsMergeCompatible(a.before(), b.before(), seen)
                && bindingsMergeCompatible(a.after(), b.after(), seen);
    }

    private static boolean shapeAliasesCompatible(Shape a, Shape b, Set<IdentityPair> seen) {
        if (a == null || b == null) return true;
        for (var entry : a.aliases.entrySet()) {
            if (!bindingsMergeCompatible(entry.getValue(), b.aliases.get(entry.getKey()), seen)) return false;
        }
        for (var entry : b.aliases.entrySet()) {
            if (!a.aliases.containsKey(entry.getKey()) && hasLiveAlias(entry.getValue())) return false;
        }
        return true;
    }

    private static boolean hasLiveAlias(Binding binding) {
        return hasLiveAlias(binding, new IdentityHashMap<>());
    }

    private static boolean hasLiveAlias(Binding binding, IdentityHashMap<Binding, Boolean> seen) {
        if (binding == null || seen.put(binding, Boolean.TRUE) != null) return false;
        if (binding instanceof RecordRef || binding instanceof ContextRef || binding instanceof ImageRef
                || binding instanceof NestedFieldRef || binding instanceof FunctionRef
                || binding instanceof AmbiguousRef || binding instanceof RecordCopyRef) {
            return true;
        }
        if (binding instanceof ObjectShapeRef obj) {
            for (var v : obj.refProps.values()) {
                if (hasLiveAlias(v, seen)) return true;
            }
            for (var v : obj.shape.aliases.values()) {
                if (hasLiveAlias(v, seen)) return true;
            }
            return false;
        }
        if (binding instanceof FreshArrayRef arr) {
            return hasLiveAlias(arr.elementAlias, seen);
        }
        return false;
    }

    private static boolean containsEventAlias(Binding binding) {
        return containsEventAlias(binding, new IdentityHashMap<>());
    }

    private static boolean containsEventAlias(Binding binding, IdentityHashMap<Binding, Boolean> seen) {
        if (binding == null || seen.put(binding, Boolean.TRUE) != null) return false;
        if (binding instanceof RecordRef || binding instanceof ContextRef || binding instanceof ImageRef
                || binding instanceof AmbiguousRef || binding instanceof RecordCopyRef) {
            return true;
        }
        if (binding instanceof ObjectShapeRef obj) {
            for (var v : obj.refProps.values()) {
                if (containsEventAlias(v, seen)) return true;
            }
            for (var v : obj.shape.aliases.values()) {
                if (containsEventAlias(v, seen)) return true;
            }
            return false;
        }
        if (binding instanceof FreshArrayRef arr) {
            return containsEventAlias(arr.elementAlias, seen);
        }
        return false;
    }

    private static boolean containsNestedAlias(Binding binding) {
        return containsNestedAlias(binding, new IdentityHashMap<>());
    }

    private static boolean containsNestedAlias(Binding binding, IdentityHashMap<Binding, Boolean> seen) {
        if (binding == null || seen.put(binding, Boolean.TRUE) != null) return false;
        if (binding instanceof NestedFieldRef) return true;
        if (binding instanceof ObjectShapeRef obj) {
            for (var v : obj.refProps.values()) {
                if (containsNestedAlias(v, seen)) return true;
            }
            for (var v : obj.shape.aliases.values()) {
                if (containsNestedAlias(v, seen)) return true;
            }
            return false;
        }
        if (binding instanceof FreshArrayRef arr) {
            return containsNestedAlias(arr.elementAlias, seen);
        }
        return false;
    }

    private static boolean containsForeignNestedAlias(Binding binding, String image, String rootField) {
        return containsForeignNestedAlias(binding, image, rootField, new IdentityHashMap<>());
    }

    private static boolean containsForeignNestedAlias(Binding binding, String image, String rootField,
            IdentityHashMap<Binding, Boolean> seen) {
        if (binding == null || seen.put(binding, Boolean.TRUE) != null) return false;
        if (binding instanceof NestedFieldRef nested) {
            return !nested.image().equals(image) || !nested.rootField().equals(rootField);
        }
        if (binding instanceof ObjectShapeRef obj) {
            for (var v : obj.refProps.values()) {
                if (containsForeignNestedAlias(v, image, rootField, seen)) return true;
            }
            for (var v : obj.shape.aliases.values()) {
                if (containsForeignNestedAlias(v, image, rootField, seen)) return true;
            }
            return false;
        }
        if (binding instanceof FreshArrayRef arr) {
            return containsForeignNestedAlias(arr.elementAlias, image, rootField, seen);
        }
        return false;
    }

    private static boolean bindingsMergeCompatible(Binding left, Binding right, Set<IdentityPair> seen) {
        if (left == right) return true;
        if (left == null || right == null) {
            return !hasLiveAlias(left == null ? right : left);
        }
        var pair = new IdentityPair(left, right);
        if (!seen.add(pair)) return true;
        if (left instanceof ObjectShapeRef a && right instanceof ObjectShapeRef b) {
            for (var e : a.refProps.entrySet()) {
                if (!bindingsMergeCompatible(e.getValue(), b.refProps.get(e.getKey()), seen)) return false;
            }
            for (var e : b.refProps.entrySet()) {
                if (!a.refProps.containsKey(e.getKey()) && hasLiveAlias(e.getValue())) return false;
            }
            return true;
        }
        if (left instanceof FreshArrayRef a && right instanceof FreshArrayRef b) {
            return bindingsMergeCompatible(a.elementAlias, b.elementAlias, seen);
        }
        if (left instanceof RecordCopyRef a && right instanceof RecordCopyRef b) {
            return a.validMetadata == b.validMetadata
                    && bindingsMergeCompatible(a.before, b.before, seen)
                    && bindingsMergeCompatible(a.after, b.after, seen);
        }
        if (hasLiveAlias(left) || hasLiveAlias(right)) {
            return left.equals(right);
        }
        return true;
    }

    private void mergeInto(Path target, Path other) {
        charge(1 + target.bindings.size());
        var memo = new HashMap<IdentityPair, Binding>();
        target.before = joinShape(target.before, other.before, memo);
        target.after = joinShape(target.after, other.after, memo);
        target.minEmissions = Math.min(target.minEmissions, other.minEmissions);
        target.maxEmissions = Math.max(target.maxEmissions, other.maxEmissions);
        target.returnValue = joinBinding(target.returnValue, other.returnValue, memo);
        if (target.deferredReturn != null && other.deferredReturn != null && !target.deferredReturn.recordRef()) {
            target.deferredReturn = new DeferredReturn(false,
                    joinBinding(target.deferredReturn.before(), other.deferredReturn.before(), memo),
                    joinBinding(target.deferredReturn.after(), other.deferredReturn.after(), memo));
        }
        var keys = new LinkedHashSet<>(target.bindings.keySet());
        keys.addAll(other.bindings.keySet());
        for (var key : keys) {
            var left = target.bindings.get(key);
            var right = other.bindings.get(key);
            if (left == right) continue;
            if (left == null || right == null) {
                var present = left != null ? left : right;
                target.bindings.put(key, hasLiveAlias(present) ? joinBinding(present, UNDEFINED_VAL, memo) : UNKNOWN_VAL);
            } else {
                target.bindings.put(key, joinBinding(left, right, memo));
            }
        }
    }

    private Binding joinBinding(Binding left, Binding right) {
        return joinBinding(left, right, new HashMap<>());
    }

    private Binding joinBinding(Binding left, Binding right, Map<IdentityPair, Binding> memo) {
        if (left == null) return right;
        if (right == null) return left;
        if (left == right) return left;
        var pair = new IdentityPair(left, right);
        Binding cached = memo.get(pair);
        if (cached != null) return cached;
        if (left instanceof ObjectShapeRef a && right instanceof ObjectShapeRef b) {
            var joinedRefs = new HashMap<String, Binding>();
            var placeholder = new ObjectShapeRef(null, joinedRefs, a.frozen && b.frozen);
            memo.put(pair, placeholder);
            placeholder.shape = joinShape(a.shape, b.shape, memo);
            var refKeys = new HashSet<>(a.refProps.keySet());
            refKeys.addAll(b.refProps.keySet());
            for (var key : refKeys) {
                var lRef = a.refProps.getOrDefault(key, a.shape.get(key) == null ? UNDEFINED_VAL : UNKNOWN_VAL);
                var rRef = b.refProps.getOrDefault(key, b.shape.get(key) == null ? UNDEFINED_VAL : UNKNOWN_VAL);
                var joined = joinBinding(lRef, rRef, memo);
                if (isTrackedPropValue(joined)) joinedRefs.put(key, joined);
            }
            return placeholder;
        }
        if (left instanceof FreshArrayRef a && right instanceof FreshArrayRef b) {
            var joined = new FreshArrayRef(null, a.frozen && b.frozen);
            memo.put(pair, joined);
            joined.elementAlias = joinBinding(a.elementAlias, b.elementAlias, memo);
            return joined;
        }
        if (left instanceof RecordCopyRef a && right instanceof RecordCopyRef b) {
            var joined = new RecordCopyRef(null, null, a.validMetadata && b.validMetadata, a.frozen && b.frozen);
            memo.put(pair, joined);
            joined.before = joinBinding(a.before, b.before, memo);
            joined.after = joinBinding(a.after, b.after, memo);
            return joined;
        }
        if (left instanceof ValueRef a && right instanceof ValueRef b) {
            var field = join(a.field(), b.field(), false);
            String str = Objects.equals(a.stringValue(), b.stringValue()) ? a.stringValue() : null;
            Boolean bool = Objects.equals(a.boolValue(), b.boolValue()) ? a.boolValue() : null;
            Double num = Objects.equals(a.numberValue(), b.numberValue()) ? a.numberValue() : null;
            return new ValueRef(field, str, bool, num, joinNullKind(a.nullKind(), b.nullKind()));
        }
        if (left.equals(right)) return left;
        if (left instanceof NestedFieldRef a && right instanceof NestedFieldRef b
                && a.image().equals(b.image()) && a.rootField().equals(b.rootField())) {
            return new NestedFieldRef(a.image(), a.rootField(), a.root() && b.root(), a.nonNull() && b.nonNull());
        }
        if (left instanceof NestedFieldRef a && !hasLiveAlias(right)) {
            boolean rightNonNull = !(right instanceof ValueRef vr) || (!vr.nullOrUndefined() && vr.field().nulls() == Nulls.NON_NULL);
            return new NestedFieldRef(a.image(), a.rootField(), false, a.nonNull() && rightNonNull);
        }
        if (right instanceof NestedFieldRef b && !hasLiveAlias(left)) {
            boolean leftNonNull = !(left instanceof ValueRef vr) || (!vr.nullOrUndefined() && vr.field().nulls() == Nulls.NON_NULL);
            return new NestedFieldRef(b.image(), b.rootField(), false, b.nonNull() && leftNonNull);
        }
        if (hasLiveAlias(left) || hasLiveAlias(right)) {
            return AMBIGUOUS_REF;
        }
        var lf = pureFieldOf(left);
        var rf = pureFieldOf(right);
        return new ValueRef(join(lf, rf, false), null, null, null, NullKind.NONE);
    }

    private static boolean isTrackedPropValue(Binding binding) {
        return binding != null && !(binding instanceof ValueRef);
    }

    private static boolean isCoercionRisk(Binding binding) {
        return binding instanceof FunctionRef || binding instanceof AmbiguousRef;
    }

    private static boolean isArrayIndexName(String prop) {
        if (prop == null || prop.isEmpty()) return false;
        for (int i = 0; i < prop.length(); i++) {
            char c = prop.charAt(i);
            if (c < '0' || c > '9') return false;
        }
        return true;
    }

    private static Field pureFieldOf(Binding binding) {
        if (binding instanceof ValueRef vr) return vr.field();
        if (binding instanceof ObjectShapeRef) return definite(TapstateType.MAP);
        if (binding instanceof FreshArrayRef) return definite(TapstateType.ARRAY);
        return UNKNOWN;
    }

    private static NullKind joinNullKind(NullKind a, NullKind b) {
        if (a == b) return a;
        if (a == NullKind.NONE || b == NullKind.NONE) return NullKind.NONE;
        return NullKind.NULL_OR_UNDEFINED;
    }

    private boolean bindingEquals(Binding left, Binding right, Set<IdentityPair> seen) {
        if (left == right) return true;
        if (left == null || right == null) return false;
        var pair = new IdentityPair(left, right);
        if (!seen.add(pair)) return true;
        if (left instanceof ObjectShapeRef a && right instanceof ObjectShapeRef b) {
            return a.frozen == b.frozen && shapeEquals(a.shape, b.shape, seen)
                    && bindingMapEquals(a.refProps, b.refProps, seen);
        }
        if (left instanceof RecordCopyRef a && right instanceof RecordCopyRef b) {
            return a.frozen == b.frozen && a.validMetadata == b.validMetadata
                    && bindingEquals(a.before, b.before, seen) && bindingEquals(a.after, b.after, seen);
        }
        if (left instanceof FreshArrayRef a && right instanceof FreshArrayRef b) {
            return a.frozen == b.frozen && bindingEquals(a.elementAlias, b.elementAlias, seen);
        }
        return Objects.equals(left, right);
    }

    private boolean bindingMapEquals(Map<String, Binding> a, Map<String, Binding> b, Set<IdentityPair> seen) {
        if (a.size() != b.size()) return false;
        for (var entry : a.entrySet()) {
            if (!b.containsKey(entry.getKey())) return false;
            if (!bindingEquals(entry.getValue(), b.get(entry.getKey()), seen)) return false;
        }
        return true;
    }

    private boolean pathEquals(Path a, Path b) {
        var seen = new HashSet<IdentityPair>();
        return a.ended == b.ended && a.broken == b.broken && a.continued == b.continued && a.thrown == b.thrown
                && a.filterVerdict == b.filterVerdict
                && a.minEmissions == b.minEmissions && a.maxEmissions == b.maxEmissions
                && deferredReturnEquals(a.deferredReturn, b.deferredReturn, seen)
                && shapeEquals(a.before, b.before, seen) && shapeEquals(a.after, b.after, seen)
                && bindingMapEquals(a.bindings, b.bindings, seen);
    }

    private boolean deferredReturnEquals(DeferredReturn a, DeferredReturn b, Set<IdentityPair> seen) {
        if (a == b) return true;
        if (a == null || b == null) return false;
        return a.recordRef() == b.recordRef()
                && bindingEquals(a.before(), b.before(), seen)
                && bindingEquals(a.after(), b.after(), seen);
    }

    private boolean pathListEquals(List<Path> a, List<Path> b) {
        if (a.size() != b.size()) return false;
        for (int i = 0; i < a.size(); i++) {
            if (!pathEquals(a.get(i), b.get(i))) return false;
        }
        return true;
    }

    private record Function(String record, String context, boolean filter, boolean helper,
            List<String> params, Set<String> bindings, Map<String, FunctionRef> localFunctions) {
        static Function of(FunctionNode function, boolean filter, boolean helper) {
            var paramNodes = function.getParameters();
            if (!helper && paramNodes.size() > (filter ? 1 : 2)) throw unsupported("extra function parameters");
            var params = new ArrayList<String>(paramNodes.size());
            var names = new HashSet<String>();
            for (var param : paramNodes) {
                if (!names.add(param.getName())) throw unsupported("duplicate parameters");
                params.add(param.getName());
            }
            String record = helper || params.isEmpty() ? null : params.getFirst();
            String context = helper || filter || params.size() < 2 ? null : params.get(1);
            var localFunctions = new LinkedHashMap<String, FunctionRef>();
            // Collect hoisted and local declarations within this function without descending into nested functions.
            function.getBody().accept(new NodeVisitor<LexicalContext>(new LexicalContext()) {
                @Override public boolean enterFunctionNode(FunctionNode nested) {
                    return false;
                }

                @Override public boolean enterVarNode(VarNode var) {
                    if (var.isFunctionDeclaration() && var.getInit() instanceof FunctionNode nested
                            && nested.hasSimpleParameterList() && !nested.isAsync() && !nested.isGenerator()) {
                        String name = var.getName().getName();
                        names.add(name);
                        localFunctions.put(name, new FunctionRef(nested, Function.of(nested, false, true), false));
                        return false;
                    }
                    if (var.getName() != null) {
                        names.add(var.getName().getName());
                    }
                    if (var.isDestructuring() && var.getInit() instanceof BinaryNode assign && assign.isAssignment()) {
                        collectPatternNames(assign.getLhs(), names);
                    }
                    return true;
                }

                @Override public boolean enterCatchNode(CatchNode catchNode) {
                    if (catchNode.getException() != null) collectPatternNames(catchNode.getException(), names);
                    return true;
                }
            });
            return new Function(record, context, filter, helper, List.copyOf(params), Set.copyOf(names),
                    Map.copyOf(localFunctions));
        }

        private static void collectPatternNames(Expression pattern, Set<String> names) {
            pattern = unwrap(pattern);
            if (pattern == null) return;
            if (pattern instanceof IdentNode id) {
                names.add(id.getName());
            } else if (pattern instanceof BinaryNode assign && assign.isAssignment()) {
                collectPatternNames(assign.getLhs(), names);
            } else if (pattern instanceof ObjectNode obj) {
                for (var prop : obj.getElements()) {
                    if (isSpreadProperty(prop)) {
                        collectPatternNames(spreadTarget(prop), names);
                    } else {
                        collectPatternNames(prop.getValue(), names);
                    }
                }
            } else if (pattern instanceof LiteralNode<?> lit && lit.isArray()) {
                for (var elem : lit.getElementExpressions()) {
                    if (elem instanceof UnaryNode u && (u.isTokenType(TokenType.SPREAD_ARRAY) || u.isTokenType(TokenType.SPREAD_OBJECT))) {
                        collectPatternNames(u.getExpression(), names);
                    } else {
                        collectPatternNames(elem, names);
                    }
                }
            } else if (pattern instanceof UnaryNode u && (u.isTokenType(TokenType.SPREAD_ARRAY) || u.isTokenType(TokenType.SPREAD_OBJECT))) {
                collectPatternNames(u.getExpression(), names);
            }
        }
    }

    private Analysis run(JsModelParser.Functions functions, Function process, Function filter) {
        var initial = new Path(initialImage(event.before(), event.beforeOpen()),
                initialImage(event.after(), event.afterOpen()));
        this.topLevelBindings = evalTopLevel(functions.topLevelVars());
        this.topLevelConstNames = Set.copyOf(topLevelBindings.keySet());
        List<Path> active = List.of(initial);
        boolean canDrop = false;
        if (filter != null) {
            var passing = new ArrayList<Path>();
            for (var path : active) {
                initFunctionBindings(path, topLevelBindings, filter);
            }
            for (var path : walk(functions.filter().getBody(), active, filter)) {
                if (path.thrown) throw unsupported("uncaught throw in filter");
                if (!path.ended || path.filterVerdict != Truth.TRUE) canDrop = true;
                if (path.ended && path.filterVerdict != Truth.FALSE) {
                    path.ended = false;
                    path.broken = false;
                    path.continued = false;
                    path.bindings.clear();
                    passing.add(path);
                }
            }
            active = mergePaths(passing);
        }
        for (var path : active) {
            initFunctionBindings(path, topLevelBindings, process);
        }
        var finished = walk(functions.process().getBody(), active, process);
        int min = canDrop || finished.isEmpty() ? 0 : Integer.MAX_VALUE;
        int max = 0;
        for (var path : finished) {
            if (path.thrown) throw unsupported("uncaught throw in process");
            min = Math.min(min, path.minEmissions);
            max = Math.max(max, path.maxEmissions);
        }
        return new Analysis(new Output(min, max, before.result(), after.result()), null, null);
    }

    private Map<String, Binding> evalTopLevel(List<VarNode> topLevelVars) {
        if (topLevelVars.isEmpty()) return Map.of();
        var dummyFn = new Function(null, null, false, true, List.of(), Set.of(), Map.of());
        var dummyPath = new Path(null, null);
        dummyPath.bindings.putAll(helpers);
        for (var var : topLevelVars) {
            applyVar(var, dummyPath, dummyFn);
        }
        var result = new HashMap<String, Binding>();
        var seen = new IdentityHashMap<Binding, Boolean>();
        dummyPath.bindings.forEach((k, v) -> {
            if (!helpers.containsKey(k)) {
                if (v instanceof FunctionRef fr) {
                    result.put(k, new FunctionRef(fr.node(), fr.meta(), true));
                } else {
                    // Freeze top-level const containers so filter/helpers/events cannot share mutable state.
                    freezeBinding(v, seen);
                    result.put(k, v);
                }
            }
        });
        return Map.copyOf(result);
    }

    private void initFunctionBindings(Path path, Map<String, Binding> topLevel, Function fn) {
        path.bindings.clear();
        path.bindings.putAll(helpers);
        path.bindings.putAll(topLevel);
        path.bindings.putAll(fn.localFunctions());
        if (fn.record() != null) path.bindings.put(fn.record(), RECORD_REF);
        if (fn.context() != null) path.bindings.put(fn.context(), CONTEXT_REF);
    }

    /** Stashes outer bindings under synthetic in-path keys so fork/merge keep shared object graphs isomorphic. */
    private int pushShadowScope(Path path, Set<String> names) {
        int id = nextScopeId++;
        String prefix = ":s:" + id + ":";
        for (var name : names) {
            if (path.bindings.containsKey(name)) {
                path.bindings.put(prefix + name, path.bindings.get(name));
            }
        }
        return id;
    }

    private void popShadowScope(Path path, int id, Set<String> names) {
        String prefix = ":s:" + id + ":";
        for (var name : names) {
            Binding outer = path.bindings.remove(prefix + name);
            if (outer != null) path.bindings.put(name, outer);
            else path.bindings.remove(name);
        }
    }

    private static boolean isShadowedByScope(String name, Path path) {
        String suffix = ":" + name;
        for (var key : path.bindings.keySet()) {
            if (key.startsWith(":s:") && key.endsWith(suffix)) return true;
        }
        return false;
    }

    private List<Path> walk(Block block, List<Path> paths, Function fn) {
        if (block == null) return paths;
        return walkStatements(block.getStatements(), paths, fn, true);
    }

    private List<Path> walkStatements(List<Statement> statements, List<Path> paths, Function fn, boolean scopedBlock) {
        var blockScopedNames = scopedBlock ? collectBlockScopedNames(statements) : Set.<String>of();
        if (!blockScopedNames.isEmpty()) {
            int scopeId = nextScopeId++;
            String prefix = ":s:" + scopeId + ":";
            for (var path : paths) {
                for (var name : blockScopedNames) {
                    if (path.bindings.containsKey(name)) {
                        path.bindings.put(prefix + name, path.bindings.get(name));
                    }
                }
            }
            var out = walkStatementList(statements, paths, fn);
            for (var path : out) {
                popShadowScope(path, scopeId, blockScopedNames);
            }
            var merged = mergePaths(out);
            if (merged.size() > MAX_PATHS) throw limit("too many JavaScript model paths");
            return merged;
        }
        return walkStatementList(statements, paths, fn);
    }

    private static Set<String> collectBlockScopedNames(List<Statement> statements) {
        var names = new LinkedHashSet<String>();
        for (var statement : statements) {
            if (statement instanceof VarNode var && var.isBlockScoped()) {
                if (var.getName() != null) {
                    names.add(var.getName().getName());
                }
                if (var.isDestructuring() && var.getInit() instanceof BinaryNode assign && assign.isAssignment()) {
                    Function.collectPatternNames(assign.getLhs(), names);
                }
            }
        }
        return names;
    }

    private List<Path> walkStatementList(List<Statement> statements, List<Path> paths, Function fn) {
        for (var statement : statements) {
            var next = new ArrayList<Path>();
            for (var path : paths) {
                charge(1);
                if (path.halted()) {
                    next.add(path);
                } else if (statement instanceof IfNode branch) {
                    next.addAll(walkIf(branch, path, fn));
                } else if (statement instanceof SwitchNode sw) {
                    next.addAll(walkSwitch(sw, path, fn));
                } else if (statement instanceof ForNode loop) {
                    next.addAll(walkFor(loop, path, fn));
                } else if (statement instanceof WhileNode loop) {
                    next.addAll(walkWhile(loop, path, fn));
                } else if (statement instanceof TryNode tryNode) {
                    next.addAll(walkTry(tryNode, path, fn));
                } else if (statement instanceof BlockStatement nested) {
                    next.addAll(walk(nested.getBlock(), List.of(path), fn));
                } else {
                    apply(statement, path, fn);
                    next.add(path);
                }
                if (next.size() > MAX_PATHS) {
                    next = new ArrayList<>(mergePaths(next));
                    if (next.size() > MAX_PATHS) throw limit("too many JavaScript model paths");
                }
            }
            paths = mergePaths(next);
            if (paths.size() > MAX_PATHS) throw limit("too many JavaScript model paths");
        }
        return paths;
    }

    private List<Path> walkIf(IfNode branch, Path path, Function fn) {
        Truth test = truth(branch.getTest(), path, fn);
        var out = new ArrayList<Path>();
        if (test != Truth.FALSE) {
            var passPath = test == Truth.UNKNOWN ? fork(path) : path;
            out.addAll(walk(branch.getPass(), List.of(passPath), fn));
        }
        if (test != Truth.TRUE) {
            out.addAll(walk(branch.getFail(), List.of(path), fn));
        }
        return mergePaths(out);
    }

    private List<Path> walkSwitch(SwitchNode sw, Path path, Function fn) {
        var selector = eval(sw.getExpression(), path, fn);
        var cases = sw.getCases();
        var switchScopedNames = new LinkedHashSet<String>();
        for (var c : cases) {
            switchScopedNames.addAll(collectBlockScopedNames(c.getStatements()));
        }
        int scopeId = switchScopedNames.isEmpty() ? -1 : pushShadowScope(path, switchScopedNames);
        int defaultIndex = -1;
        var caseMatches = new Truth[cases.size()];
        int definiteMatch = -1;
        boolean sawUnknownBeforeMatch = false;
        boolean allKnownNonMatch = true;
        for (int i = 0; i < cases.size(); i++) {
            var test = cases.get(i).getTest();
            if (test == null) {
                defaultIndex = i;
                caseMatches[i] = Truth.FALSE;
            } else {
                var caseVal = eval(test, path, fn);
                Truth match = strictConstantEqual(selector, caseVal, path);
                caseMatches[i] = match;
                if (match == Truth.TRUE) {
                    if (definiteMatch == -1) definiteMatch = i;
                    allKnownNonMatch = false;
                } else if (match == Truth.UNKNOWN) {
                    if (definiteMatch == -1) sawUnknownBeforeMatch = true;
                    allKnownNonMatch = false;
                }
            }
        }
        var results = new ArrayList<Path>();
        if (definiteMatch >= 0 && !sawUnknownBeforeMatch) {
            results.addAll(runSwitchFrom(cases, definiteMatch, path, fn));
        } else if (allKnownNonMatch) {
            if (defaultIndex >= 0) {
                results.addAll(runSwitchFrom(cases, defaultIndex, path, fn));
            } else {
                results.add(path);
            }
        } else {
            boolean hasDefault = defaultIndex >= 0;
            if (!hasDefault && definiteMatch == -1) {
                results.add(fork(path));
            }
            for (int i = 0; i < cases.size(); i++) {
                if (i == defaultIndex) {
                    if (definiteMatch == -1) {
                        results.addAll(runSwitchFrom(cases, i, fork(path), fn));
                    }
                    continue;
                }
                if (caseMatches[i] == Truth.FALSE) continue;
                results.addAll(runSwitchFrom(cases, i, fork(path), fn));
                if (results.size() > MAX_PATHS) {
                    results = new ArrayList<>(mergePaths(results));
                    if (results.size() > MAX_PATHS) throw limit("too many JavaScript model paths");
                }
                if (i == definiteMatch) break;
            }
        }
        for (var out : results) {
            out.broken = false;
            if (scopeId >= 0) popShadowScope(out, scopeId, switchScopedNames);
        }
        return mergePaths(results);
    }

    private Truth strictConstantEqual(Binding lhs, Binding rhs, Path path) {
        if (lhs instanceof ValueRef lv && rhs instanceof ValueRef rv) {
            if (lv.stringValue() != null && rv.stringValue() != null) {
                return Truth.of(lv.stringValue().equals(rv.stringValue()));
            }
            if (lv.boolValue() != null && rv.boolValue() != null) {
                return Truth.of(lv.boolValue().equals(rv.boolValue()));
            }
            if (lv.numberValue() != null && rv.numberValue() != null) {
                return Truth.of(lv.numberValue().doubleValue() == rv.numberValue().doubleValue());
            }
        }
        NullKind lk = nullKindOf(lhs, path);
        NullKind rk = nullKindOf(rhs, path);
        if (lk != NullKind.NONE && rk != NullKind.NONE) {
            if ((lk == NullKind.NULL && rk == NullKind.NULL) || (lk == NullKind.UNDEFINED && rk == NullKind.UNDEFINED)) {
                return Truth.TRUE;
            }
            if ((lk == NullKind.NULL && rk == NullKind.UNDEFINED) || (lk == NullKind.UNDEFINED && rk == NullKind.NULL)) {
                return Truth.FALSE;
            }
        } else if ((lk != NullKind.NONE && isDefinitelyNonNull(rhs, path))
                || (rk != NullKind.NONE && isDefinitelyNonNull(lhs, path))) {
            return Truth.FALSE;
        }
        return Truth.UNKNOWN;
    }

    private List<Path> runSwitchFrom(List<CaseNode> cases, int startIndex, Path entry, Function fn) {
        List<Path> active = List.of(entry);
        for (int i = startIndex; i < cases.size(); i++) {
            active = walkStatements(cases.get(i).getStatements(), active, fn, false);
            if (active.stream().allMatch(Path::halted)) break;
        }
        return active;
    }

    private List<Path> walkFor(ForNode loop, Path path, Function fn) {
        if (loop.isForAwaitOf()) throw unsupported("for-await-of loop");
        if (loop.isForInOrOf()) {
            // In GraalJS ForNode, getModify() holds the iterable expression and getInit() holds the target binding.
            var iterable = loop.getModify() != null ? eval(loop.getModify(), path, fn) : UNKNOWN_VAL;
            Binding elemBinding = loop.isForIn()
                    ? new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE)
                    : elementOf(iterable);
            boolean scopedInit = loop.hasPerIterationScope();
            var scopedNames = new LinkedHashSet<String>();
            if (scopedInit && loop.getInit() != null) {
                Function.collectPatternNames(loop.getInit(), scopedNames);
            }
            int scopeId = scopedNames.isEmpty() ? -1 : pushShadowScope(path, scopedNames);
            int elemKeyId = nextScopeId++;
            String elemKey = ":iter:" + elemKeyId;
            path.bindings.put(elemKey, elemBinding);
            var out = runAbstractLoop(path, fn, false, null, null, iterPath -> {
                if (loop.getInit() != null) {
                    bindPattern(unwrap(loop.getInit()), iterPath.bindings.get(elemKey), iterPath, fn, scopedInit);
                }
            }, loop.getBody());
            for (var p : out) {
                p.bindings.remove(elemKey);
                if (scopeId >= 0) popShadowScope(p, scopeId, scopedNames);
            }
            return mergePaths(out);
        }
        if (loop.getInit() != null) {
            eval(loop.getInit(), path, fn);
        }
        return runAbstractLoop(path, fn, false, loop.getTest(), loop.getModify(), null, loop.getBody());
    }

    private List<Path> walkWhile(WhileNode loop, Path path, Function fn) {
        return runAbstractLoop(path, fn, loop.isDoWhile(), loop.getTest(), null, null, loop.getBody());
    }

    private List<Path> runAbstractLoop(Path initial, Function fn, boolean doWhile, Expression test,
            Expression modify, java.util.function.Consumer<Path> perIterationSetup, Block body) {
        Truth initialTest = doWhile || test == null ? Truth.TRUE : truth(test, initial, fn);
        if (!doWhile && initialTest == Truth.FALSE) {
            return List.of(initial);
        }
        var exits = new ArrayList<Path>();
        if (!doWhile && initialTest != Truth.TRUE) {
            exits.add(fork(initial));
        }
        int baseMin = initial.minEmissions;
        int baseMax = initial.maxEmissions;

        List<Path> frontier = List.of(fork(initial));
        List<Path> accumulatedContinuing = List.of();
        boolean stabilized = false;

        for (int pass = 0; pass < MAX_LOOP_PASSES; pass++) {
            var passIn = new ArrayList<Path>(frontier.size());
            for (var p : frontier) {
                var clone = fork(p);
                if (perIterationSetup != null) perIterationSetup.accept(clone);
                passIn.add(clone);
            }
            var afterBody = walk(body, passIn, fn);
            var nextContinuing = new ArrayList<Path>();
            for (var p : afterBody) {
                if (p.ended || p.thrown) {
                    exits.add(p);
                } else if (p.broken) {
                    p.broken = false;
                    exits.add(p);
                } else {
                    p.continued = false;
                    if (modify != null) eval(modify, p, fn);
                    if (p.maxEmissions > baseMax) {
                        // Any emission inside a loop can execute multiple times; cap at baseMax + 2 for convergence.
                        p.maxEmissions = baseMax + 2;
                    }
                    if (p.minEmissions > baseMin && !doWhile) {
                        p.minEmissions = baseMin;
                    }
                    // Evaluate loop condition on every continuing pass so side effects in test are always observed.
                    Truth nextTest = test == null ? Truth.UNKNOWN : truth(test, p, fn);
                    if (nextTest == Truth.FALSE) {
                        exits.add(p);
                    } else if (nextTest == Truth.TRUE) {
                        nextContinuing.add(p);
                    } else {
                        exits.add(fork(p));
                        nextContinuing.add(p);
                    }
                }
            }
            var combined = new ArrayList<Path>(accumulatedContinuing.size() + nextContinuing.size());
            for (var p : accumulatedContinuing) combined.add(fork(p));
            combined.addAll(nextContinuing);
            var nextAccumulated = mergePaths(combined);
            if (nextAccumulated.size() > MAX_PATHS) {
                throw limit("too many JavaScript model paths in loop");
            }
            if (nextContinuing.isEmpty() || pathListEquals(accumulatedContinuing, nextAccumulated)) {
                stabilized = true;
                break;
            }
            accumulatedContinuing = nextAccumulated;
            frontier = nextAccumulated;
        }
        if (!stabilized) {
            throw limit("JavaScript loop state did not stabilize");
        }
        return mergePaths(exits);
    }

    private List<Path> walkTry(TryNode tryNode, Path path, Function fn) {
        boolean hasFinally = tryNode.getFinallyBody() != null;
        var preTry = fork(path);
        List<Path> afterTry;
        if (hasFinally) finallyDepth++;
        try {
            afterTry = walk(tryNode.getBody(), List.of(path), fn);
        } finally {
            if (hasFinally) finallyDepth--;
        }
        var catches = tryNode.getCatches();
        var afterCatch = new ArrayList<Path>();
        if (catches != null && !catches.isEmpty()) {
            // An exception can occur before or after any write inside the try block, including prior to an early return.
            var catchEntries = new ArrayList<Path>();
            catchEntries.add(fork(preTry));
            for (var p : afterTry) {
                var recovered = fork(p);
                recovered.ended = false;
                recovered.broken = false;
                recovered.continued = false;
                recovered.thrown = false;
                recovered.deferredReturn = null;
                catchEntries.add(recovered);
                if (!p.thrown) {
                    afterCatch.add(p);
                }
            }
            var mergedCatchEntries = mergePaths(catchEntries);
            if (mergedCatchEntries.size() > MAX_PATHS) {
                throw limit("too many JavaScript model paths in try/catch");
            }
            if (hasFinally) finallyDepth++;
            try {
                for (var catchNode : catches) {
                    var excNames = new LinkedHashSet<String>();
                    if (catchNode.getException() != null) {
                        Function.collectPatternNames(catchNode.getException(), excNames);
                    }
                    for (var entry : mergedCatchEntries) {
                        var cPath = fork(entry);
                        int scopeId = excNames.isEmpty() ? -1 : pushShadowScope(cPath, excNames);
                        if (catchNode.getException() != null) {
                            bindPattern(catchNode.getException(), UNKNOWN_VAL, cPath, fn, true);
                        }
                        var walked = walk(catchNode.getBody(), List.of(cPath), fn);
                        if (scopeId >= 0) {
                            for (var wp : walked) {
                                popShadowScope(wp, scopeId, excNames);
                            }
                        }
                        afterCatch.addAll(walked);
                    }
                }
            } finally {
                if (hasFinally) finallyDepth--;
            }
        } else {
            afterCatch.addAll(afterTry);
        }
        var merged = mergePaths(afterCatch);
        if (hasFinally) {
            var withFinally = new ArrayList<Path>();
            for (var p : merged) {
                boolean wasEnded = p.ended;
                boolean wasBroken = p.broken;
                boolean wasContinued = p.continued;
                boolean wasThrown = p.thrown;
                var savedReturn = p.returnValue;
                var savedDeferred = p.deferredReturn;
                var savedVerdict = p.filterVerdict;
                int finId = nextScopeId++;
                String finBeforeKey = ":fin:" + finId + ":b";
                String finAfterKey = ":fin:" + finId + ":a";
                String finRetKey = ":fin:" + finId + ":r";
                boolean pinnedDeferred = savedDeferred != null && !savedDeferred.recordRef();
                if (pinnedDeferred) {
                    if (savedDeferred.before() != null) p.bindings.put(finBeforeKey, savedDeferred.before());
                    if (savedDeferred.after() != null) p.bindings.put(finAfterKey, savedDeferred.after());
                }
                if (savedReturn != null) {
                    p.bindings.put(finRetKey, savedReturn);
                }
                p.ended = false;
                p.broken = false;
                p.continued = false;
                p.thrown = false;
                p.deferredReturn = null;
                for (var fp : walk(tryNode.getFinallyBody(), List.of(p), fn)) {
                    Binding updatedBefore = fp.bindings.remove(finBeforeKey);
                    Binding updatedAfter = fp.bindings.remove(finAfterKey);
                    Binding updatedRet = fp.bindings.remove(finRetKey);
                    if (!fp.halted()) {
                        fp.ended = wasEnded;
                        fp.broken = wasBroken;
                        fp.continued = wasContinued;
                        fp.thrown = wasThrown;
                        fp.returnValue = updatedRet;
                        fp.deferredReturn = pinnedDeferred
                                ? new DeferredReturn(false, updatedBefore, updatedAfter) : savedDeferred;
                        fp.filterVerdict = savedVerdict;
                    }
                    if (finallyDepth == 0 && fp.ended && fp.deferredReturn != null) {
                        emitDeferred(fp.deferredReturn, fp);
                        fp.deferredReturn = null;
                    }
                    withFinally.add(fp);
                }
            }
            return mergePaths(withFinally);
        }
        return merged;
    }

    private Path joinTwo(Path a, Path b) {
        if ((a.before == null) != (b.before == null) || (a.after == null) != (b.after == null)) {
            throw unsupported("ambiguous image presence across paths");
        }
        if ((a.deferredReturn == null) != (b.deferredReturn == null)
                || (a.deferredReturn != null && a.deferredReturn.recordRef() != b.deferredReturn.recordRef())) {
            throw unsupported("ambiguous deferred return across paths");
        }
        mergeInto(a, b);
        return a;
    }

    /** Joins two paths and a pair of expression values in the same memo so shared object identity survives. */
    private Binding joinTwoWithValue(Path base, Binding baseVal, Path other, Binding otherVal) {
        String key = ":v:" + (nextScopeId++);
        if (baseVal != null) base.bindings.put(key, baseVal);
        if (otherVal != null) other.bindings.put(key, otherVal);
        joinTwo(base, other);
        return base.bindings.remove(key);
    }

    private void apply(Statement statement, Path path, Function fn) {
        if (statement instanceof ReturnNode ret) {
            var value = ret.getExpression();
            if (fn.helper()) {
                path.returnValue = value == null ? UNDEFINED_VAL : eval(value, path, fn);
            } else if (fn.filter()) {
                path.filterVerdict = value == null ? Truth.FALSE : truth(value, path, fn);
            } else if (value != null && !nullLiteral(value) && !undefinedIdent(value, path, fn)) {
                if (finallyDepth > 0) {
                    path.deferredReturn = captureEmit(value, path, fn);
                } else {
                    emit(value, path, fn);
                }
            } else if (finallyDepth > 0) {
                path.deferredReturn = null;
            }
            path.ended = true;
        } else if (statement instanceof VarNode var) {
            applyVar(var, path, fn);
        } else if (statement instanceof ExpressionStatement expr) {
            evalStatementExpression(expr.getExpression(), path, fn);
        } else if (statement instanceof BreakNode brk) {
            if (brk.getLabelName() != null) throw unsupported("labeled break");
            path.broken = true;
        } else if (statement instanceof ContinueNode cont) {
            if (cont.getLabelName() != null) throw unsupported("labeled continue");
            path.continued = true;
        } else if (statement instanceof ThrowNode thrown) {
            if (thrown.getExpression() != null) eval(thrown.getExpression(), path, fn);
            path.thrown = true;
        } else if (!(statement instanceof EmptyNode || statement instanceof DebuggerNode)) {
            throw unsupported("unsupported JavaScript statement");
        }
    }

    private void applyVar(VarNode var, Path path, Function fn) {
        if (var.isFunctionDeclaration()) {
            if (var.getInit() instanceof FunctionNode nested && nested.hasSimpleParameterList()
                    && !nested.isAsync() && !nested.isGenerator()) {
                path.bindings.put(var.getName().getName(),
                        new FunctionRef(nested, Function.of(nested, false, true), false));
                return;
            }
            throw unsupported("unsupported nested function declaration");
        }
        if (var.isDestructuring()) {
            if (var.getInit() == null && var.getName() != null) {
                // GraalJS splits destructuring declarations into per-binding VarNodes followed by ASSIGN_INIT.
                path.bindings.put(var.getName().getName(), UNDEFINED_VAL);
                return;
            }
            if (var.getInit() instanceof BinaryNode assign && assign.isAssignment()) {
                var rhs = eval(assign.getRhs(), path, fn);
                bindPattern(assign.getLhs(), rhs, path, fn, true);
                return;
            }
            throw unsupported("unsupported destructuring declaration");
        }
        String name = var.getName().getName();
        Binding init = var.getInit() == null ? UNDEFINED_VAL : eval(var.getInit(), path, fn);
        path.bindings.put(name, init);
    }

    private void bindPattern(Expression pattern, Binding source, Path path, Function fn, boolean declaration) {
        pattern = unwrap(pattern);
        if (pattern instanceof IdentNode id) {
            String name = id.getName();
            if (!declaration) {
                if (!fn.bindings().contains(name) && !path.bindings.containsKey(name)) {
                    throw unsupported("assignment to undeclared global: " + name);
                }
                if (topLevelConstNames.contains(name) && !fn.bindings().contains(name) && !isShadowedByScope(name, path)) {
                    throw unsupported("reassignment to top-level const: " + name);
                }
            }
            path.bindings.put(name, source == null ? UNDEFINED_VAL : source);
        } else if (pattern instanceof BaseNode && !declaration) {
            assignTarget(pattern, source == null ? UNDEFINED_VAL : source, path, fn);
        } else if (pattern instanceof BinaryNode assign && assign.isAssignment()) {
            var fallback = eval(assign.getRhs(), path, fn);
            var joined = source == null || isDefinitelyNullOrUndefined(source, path)
                    ? fallback : joinBinding(source, fallback);
            bindPattern(assign.getLhs(), joined, path, fn, declaration);
        } else if (pattern instanceof ObjectNode obj) {
            if (source instanceof ImageRef img) {
                requireImage(img.image(), path);
            } else if (isDefinitelyNullOrUndefined(source, path)) {
                throw unsupported("destructuring null or undefined");
            }
            var extracted = new HashSet<String>();
            boolean dynamicKey = false;
            for (var prop : obj.getElements()) {
                if (isSpreadProperty(prop)) {
                    var restTarget = spreadTarget(prop);
                    bindPattern(restTarget, buildRestObject(source, extracted, dynamicKey, path), path, fn, declaration);
                } else if (prop.isComputed()) {
                    var keyVal = eval(prop.getKey(), path, fn);
                    Binding propVal;
                    if (keyVal instanceof ValueRef kv && kv.stringValue() != null) {
                        extracted.add(kv.stringValue());
                        propVal = readProperty(source, kv.stringValue(), false, path);
                    } else {
                        dynamicKey = true;
                        propVal = readDynamicProperty(source, path);
                    }
                    bindPattern(prop.getValue(), propVal, path, fn, declaration);
                } else {
                    String key = prop.getKeyName();
                    if (key != null) extracted.add(key);
                    Binding propVal = key == null ? UNKNOWN_VAL : readProperty(source, key, false, path);
                    bindPattern(prop.getValue(), propVal, path, fn, declaration);
                }
            }
        } else if (pattern instanceof LiteralNode<?> arr && arr.isArray()) {
            if (isDefinitelyNullOrUndefined(source, path)) {
                throw unsupported("destructuring null or undefined");
            }
            for (var elem : arr.getElementExpressions()) {
                if (elem == null) continue;
                if (elem instanceof UnaryNode u && (u.isTokenType(TokenType.SPREAD_ARRAY) || u.isTokenType(TokenType.SPREAD_OBJECT))) {
                    Binding restVal = source instanceof NestedFieldRef nested
                            ? new NestedFieldRef(nested.image(), nested.rootField(), false, false)
                            : source instanceof FreshArrayRef fa ? new FreshArrayRef(fa.elementAlias, false)
                            : source instanceof AmbiguousRef ? AMBIGUOUS_REF
                            : new FreshArrayRef(UNKNOWN_VAL, false);
                    bindPattern(u.getExpression(), restVal, path, fn, declaration);
                } else {
                    bindPattern(elem, elementOf(source), path, fn, declaration);
                }
            }
        } else {
            throw unsupported("unsupported destructuring target");
        }
    }

    private Binding buildRestObject(Binding source, Set<String> extracted, boolean dynamicKey, Path path) {
        if (source instanceof ImageRef img) {
            var src = requireImage(img.image(), path);
            var rest = new Shape(src.base, new LinkedHashMap<>(src.overlay), new HashMap<>(src.aliases), src.open);
            if (dynamicKey) {
                rest.dropRetainedAndOpen();
            } else {
                for (var key : extracted) rest.remove(key);
            }
            return new ObjectShapeRef(rest, new HashMap<>(rest.aliases), false);
        }
        if (source instanceof ObjectShapeRef obj) {
            var rest = new Shape(obj.shape.base, new LinkedHashMap<>(obj.shape.overlay), new HashMap<>(obj.shape.aliases), obj.shape.open);
            var restRefs = new HashMap<String, Binding>();
            // Shallow copy preserves nested reference identity as in JS rest destructuring.
            obj.refProps.forEach((k, v) -> {
                if (!extracted.contains(k)) restRefs.put(k, v);
            });
            if (dynamicKey) {
                rest.dropRetainedAndOpen();
            } else {
                for (var key : extracted) rest.remove(key);
            }
            return new ObjectShapeRef(rest, restRefs, false);
        }
        if (source instanceof NestedFieldRef nested) {
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false);
        }
        if (source instanceof AmbiguousRef) {
            return AMBIGUOUS_REF;
        }
        return new ValueRef(definite(TapstateType.MAP), null, null, null, NullKind.NONE);
    }

    private Binding elementOf(Binding source) {
        if (source instanceof NestedFieldRef nested) {
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false);
        }
        if (source instanceof FreshArrayRef arr) {
            return arr.elementAlias == null ? UNKNOWN_VAL : arr.elementAlias;
        }
        if (source instanceof AmbiguousRef) {
            return AMBIGUOUS_REF;
        }
        return UNKNOWN_VAL;
    }

    private void evalStatementExpression(Expression expr, Path path, Function fn) {
        expr = unwrap(expr);
        if (expr instanceof BinaryNode comma && (comma.isTokenType(TokenType.COMMARIGHT) || comma.isTokenType(TokenType.COMMALEFT))) {
            evalStatementExpression(comma.getLhs(), path, fn);
            evalStatementExpression(comma.getRhs(), path, fn);
            return;
        }
        eval(expr, path, fn);
    }

    private Binding eval(Expression expr, Path path, Function fn) {
        charge(1);
        expr = unwrap(expr);
        if (expr == null) return UNDEFINED_VAL;
        if (nullLiteral(expr)) return NULL_VAL;
        if (expr instanceof LiteralNode<?> literal) {
            if (literal.isArray()) {
                Binding elemAlias = null;
                for (var elem : literal.getElementExpressions()) {
                    if (elem == null) continue;
                    Binding val;
                    if (elem instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_ARRAY)) {
                        val = elementOf(eval(u.getExpression(), path, fn));
                    } else {
                        val = eval(elem, path, fn);
                    }
                    elemAlias = elemAlias == null ? val : joinBinding(elemAlias, val);
                }
                return new FreshArrayRef(elemAlias == null ? UNKNOWN_VAL : elemAlias, false);
            }
            if (literal.isString()) {
                return new ValueRef(definite(TapstateType.STRING), literal.getString(), null, null, NullKind.NONE);
            }
            if (literal.getValue() instanceof Boolean b) {
                return new ValueRef(definite(TapstateType.BOOLEAN), null, b, null, NullKind.NONE);
            }
            if (literal.getValue() instanceof Number numeric && !(numeric instanceof java.math.BigInteger)) {
                double val = numeric.doubleValue();
                return new ValueRef(numberField(val), null, null, val, NullKind.NONE);
            }
            // RegExp or BigInt literal.
            return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
        }
        if (expr instanceof TemplateLiteralNode template) {
            if (template instanceof TemplateLiteralNode.UntaggedTemplateLiteralNode untagged) {
                var sb = new StringBuilder();
                boolean allConst = true;
                for (var part : untagged.getExpressions()) {
                    var partVal = eval(part, path, fn);
                    if (allConst && partVal instanceof ValueRef vr && vr.stringValue() != null) {
                        sb.append(vr.stringValue());
                    } else {
                        allConst = false;
                    }
                }
                return new ValueRef(definite(TapstateType.STRING), allConst ? sb.toString() : null, null, null, NullKind.NONE);
            }
            throw unsupported("tagged template literal");
        }
        if (expr instanceof IdentNode id) {
            String name = id.getName();
            if ("undefined".equals(name) && !fn.bindings().contains(name) && !path.bindings.containsKey(name)) {
                return UNDEFINED_VAL;
            }
            if (("NaN".equals(name) || "Infinity".equals(name)) && !fn.bindings().contains(name) && !path.bindings.containsKey(name)) {
                return new ValueRef(definite(TapstateType.DOUBLE), null, null,
                        "NaN".equals(name) ? Double.NaN : Double.POSITIVE_INFINITY, NullKind.NONE);
            }
            var bound = path.bindings.get(name);
            if (bound != null) return bound;
            if (fn.bindings().contains(name)) {
                // Hoisted var or uninitialized local binding is undefined at this point.
                return UNDEFINED_VAL;
            }
            throw unsupported("unresolved identifier: " + name);
        }
        if (expr instanceof FunctionNode funcExpr) {
            if (!funcExpr.hasSimpleParameterList() || funcExpr.isAsync() || funcExpr.isGenerator()) {
                throw unsupported("unsupported function expression");
            }
            return new FunctionRef(funcExpr, Function.of(funcExpr, false, true), false);
        }
        if (expr instanceof ObjectNode obj) {
            return evalObjectLiteral(obj, path, fn);
        }
        if (expr instanceof BaseNode base) {
            return evalMemberRead(base, path, fn);
        }
        if (expr instanceof UnaryNode unary) {
            return evalUnary(unary, path, fn);
        }
        if (expr instanceof BinaryNode binary) {
            return evalBinary(binary, path, fn);
        }
        if (expr instanceof TernaryNode ternary) {
            Truth cond = truth(ternary.getTest(), path, fn);
            if (cond == Truth.TRUE) return eval(ternary.getTrueExpression(), path, fn);
            if (cond == Truth.FALSE) return eval(ternary.getFalseExpression(), path, fn);
            exploredAlternatives = true;
            var truePath = fork(path);
            var left = eval(ternary.getTrueExpression(), truePath, fn);
            var right = eval(ternary.getFalseExpression(), path, fn);
            return joinTwoWithValue(path, right, truePath, left);
        }
        if (expr instanceof CallNode call) {
            return evalCall(call, path, fn);
        }
        if (expr instanceof ExpressionList list) {
            Binding last = UNDEFINED_VAL;
            for (var item : list.getExpressions()) {
                last = eval(item, path, fn);
            }
            return last;
        }
        throw unsupported("unsupported value expression");
    }

    private Binding evalUnary(UnaryNode unary, Path path, Function fn) {
        var token = unary.tokenType();
        if (token == TokenType.DELETE) {
            evalDelete(unary.getExpression(), path, fn);
            return new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
        }
        if (token == TokenType.SUB && unary.getExpression() instanceof LiteralNode<?> literal
                && !literal.isArray() && literal.getValue() instanceof Number numeric
                && !(numeric instanceof java.math.BigInteger)) {
            double val = -numeric.doubleValue();
            return new ValueRef(numberField(val), null, null, val, NullKind.NONE);
        }
        if (token == TokenType.NOT) {
            Truth t = truth(unary.getExpression(), path, fn).negate();
            Boolean b = t == Truth.TRUE ? Boolean.TRUE : t == Truth.FALSE ? Boolean.FALSE : null;
            return new ValueRef(definite(TapstateType.BOOLEAN), null, b, null, NullKind.NONE);
        }
        if (token == TokenType.TYPEOF) {
            var operand = unwrap(unary.getExpression());
            if (!(operand instanceof IdentNode id && !path.bindings.containsKey(id.getName()) && !fn.bindings().contains(id.getName()))) {
                eval(operand, path, fn);
            }
            return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
        }
        if (token == TokenType.VOID) {
            eval(unary.getExpression(), path, fn);
            return UNDEFINED_VAL;
        }
        if (token == TokenType.ADD || token == TokenType.SUB || token == TokenType.BIT_NOT) {
            eval(unary.getExpression(), path, fn);
            return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
        }
        if (token == TokenType.INCPREFIX || token == TokenType.INCPOSTFIX
                || token == TokenType.DECPREFIX || token == TokenType.DECPOSTFIX) {
            var target = unwrap(unary.getExpression());
            eval(target, path, fn);
            var numResult = new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            assignTarget(target, numResult, path, fn);
            return numResult;
        }
        if (token == TokenType.NEW) {
            if (unary.getExpression() instanceof CallNode call) {
                return evalCall(call, path, fn);
            }
            throw unsupported("unsupported new expression");
        }
        throw unsupported("unsupported unary expression");
    }

    private Binding evalBinary(BinaryNode binary, Path path, Function fn) {
        var token = binary.tokenType();
        if (token == TokenType.COMMARIGHT || token == TokenType.COMMALEFT) {
            eval(binary.getLhs(), path, fn);
            return eval(binary.getRhs(), path, fn);
        }
        if (token == TokenType.ASSIGN || token == TokenType.ASSIGN_INIT) {
            var lhs = unwrap(binary.getLhs());
            var rhs = eval(binary.getRhs(), path, fn);
            if (lhs instanceof ObjectNode || (lhs instanceof LiteralNode<?> lit && lit.isArray())) {
                bindPattern(lhs, rhs, path, fn, token == TokenType.ASSIGN_INIT);
                return rhs;
            }
            assignTarget(lhs, rhs, path, fn);
            return rhs;
        }
        if (binary.isAssignment()) {
            var lhs = unwrap(binary.getLhs());
            var leftVal = eval(lhs, path, fn);
            if (token == TokenType.ASSIGN_AND || token == TokenType.ASSIGN_OR || token == TokenType.ASSIGN_NULLCOAL) {
                exploredAlternatives = true;
                var rightPath = fork(path);
                var rhs = eval(binary.getRhs(), rightPath, fn);
                joinTwo(path, rightPath);
                var joined = joinBinding(stripRetained(leftVal, path), rhs);
                assignTarget(lhs, joined, path, fn);
                return joined;
            }
            var rhs = eval(binary.getRhs(), path, fn);
            var computed = token == TokenType.ASSIGN_ADD
                    ? evalAddResult(leftVal, rhs, path)
                    : new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            assignTarget(lhs, computed, path, fn);
            return computed;
        }
        if (token == TokenType.AND) {
            var leftVal = eval(binary.getLhs(), path, fn);
            Truth leftTruth = truthOfBinding(leftVal, path);
            if (leftTruth == Truth.FALSE) return leftVal;
            if (leftTruth == Truth.TRUE) return eval(binary.getRhs(), path, fn);
            exploredAlternatives = true;
            var rightPath = fork(path);
            var rightVal = eval(binary.getRhs(), rightPath, fn);
            return joinTwoWithValue(path, leftVal, rightPath, rightVal);
        }
        if (token == TokenType.OR) {
            var leftVal = eval(binary.getLhs(), path, fn);
            Truth leftTruth = truthOfBinding(leftVal, path);
            if (leftTruth == Truth.TRUE) return leftVal;
            if (leftTruth == Truth.FALSE) return eval(binary.getRhs(), path, fn);
            exploredAlternatives = true;
            var rightPath = fork(path);
            var rightVal = eval(binary.getRhs(), rightPath, fn);
            return joinTwoWithValue(path, leftVal, rightPath, rightVal);
        }
        if (token == TokenType.NULLISHCOALESC) {
            var leftVal = eval(binary.getLhs(), path, fn);
            if (isDefinitelyNullOrUndefined(leftVal, path)) {
                return eval(binary.getRhs(), path, fn);
            }
            if (isDefinitelyNonNull(leftVal, path)) {
                return leftVal;
            }
            exploredAlternatives = true;
            var rightPath = fork(path);
            var rightVal = eval(binary.getRhs(), rightPath, fn);
            var rightField = toAssignedField(rightVal, rightPath);
            boolean nonNull = rightField.nulls() == Nulls.NON_NULL;
            if (leftVal instanceof NestedFieldRef nested && !hasLiveAlias(rightVal)) {
                joinTwo(path, rightPath);
                return new NestedFieldRef(nested.image(), nested.rootField(), false, nonNull);
            }
            if (hasLiveAlias(leftVal) || hasLiveAlias(rightVal)
                    || isTrackedPropValue(leftVal) || isTrackedPropValue(rightVal)) {
                return joinTwoWithValue(path, leftVal, rightPath, rightVal);
            }
            joinTwo(path, rightPath);
            var leftField = toAssignedField(leftVal, path);
            var type = leftField.nulls() == Nulls.NULL_ONLY ? rightField.type()
                    : leftField.type() == rightField.type() ? leftField.type() : TapstateType.UNKNOWN;
            var nulls = nonNull ? Nulls.NON_NULL : Nulls.MAY_BE_NULL;
            return new ValueRef(new Field(type, Presence.REQUIRED, nulls, null), null, null, null, NullKind.NONE);
        }
        if (token == TokenType.EQ_STRICT || token == TokenType.NE_STRICT
                || token == TokenType.EQ || token == TokenType.NE) {
            Truth t = evalEquality(binary.getLhs(), binary.getRhs(), token, path, fn);
            Boolean b = t == Truth.TRUE ? Boolean.TRUE : t == Truth.FALSE ? Boolean.FALSE : null;
            return new ValueRef(definite(TapstateType.BOOLEAN), null, b, null, NullKind.NONE);
        }
        if (token == TokenType.LT || token == TokenType.LE || token == TokenType.GT || token == TokenType.GE
                || token == TokenType.IN || token == TokenType.INSTANCEOF) {
            eval(binary.getLhs(), path, fn);
            if (token != TokenType.INSTANCEOF || !isKnownBuiltinConstructor(binary.getRhs(), path, fn)) {
                eval(binary.getRhs(), path, fn);
            }
            return new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
        }
        if (token == TokenType.ADD) {
            var leftVal = eval(binary.getLhs(), path, fn);
            var rightVal = eval(binary.getRhs(), path, fn);
            return evalAddResult(leftVal, rightVal, path);
        }
        if (token == TokenType.SUB || token == TokenType.MUL || token == TokenType.DIV || token == TokenType.MOD
                || token == TokenType.EXP || token == TokenType.BIT_AND || token == TokenType.BIT_OR
                || token == TokenType.BIT_XOR || token == TokenType.SHL || token == TokenType.SAR
                || token == TokenType.SHR) {
            eval(binary.getLhs(), path, fn);
            eval(binary.getRhs(), path, fn);
            return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
        }
        throw unsupported("unsupported binary expression");
    }

    private Binding evalAddResult(Binding leftVal, Binding rightVal, Path path) {
        if (leftVal instanceof ValueRef l && rightVal instanceof ValueRef r
                && l.stringValue() != null && r.stringValue() != null) {
            return new ValueRef(definite(TapstateType.STRING), l.stringValue() + r.stringValue(), null, null, NullKind.NONE);
        }
        var lf = toAssignedField(leftVal, path);
        var rf = toAssignedField(rightVal, path);
        if (lf.type() == TapstateType.STRING || rf.type() == TapstateType.STRING) {
            return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
        }
        return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
    }

    private boolean isKnownBuiltinConstructor(Expression expr, Path path, Function fn) {
        return expr instanceof IdentNode id && !isShadowed(id.getName(), path, fn)
                && Set.of("Object", "Array", "Date", "RegExp", "Error", "Map", "Set", "String", "Number", "Boolean").contains(id.getName());
    }

    private void assignTarget(Expression lhs, Binding value, Path path, Function fn) {
        lhs = unwrap(lhs);
        if (lhs instanceof IdentNode id) {
            String name = id.getName();
            if (!fn.bindings().contains(name) && !path.bindings.containsKey(name)) {
                throw unsupported("assignment to undeclared global: " + name);
            }
            if (topLevelConstNames.contains(name) && !fn.bindings().contains(name) && !isShadowedByScope(name, path)) {
                throw unsupported("reassignment to top-level const: " + name);
            }
            path.bindings.put(name, value);
            return;
        }
        if (lhs instanceof BaseNode base && !base.isOptional() && !base.isOptionalChain()) {
            var owner = eval(base.getBase(), path, fn);
            if (owner instanceof RecordRef) {
                String prop = staticPropertyName(base, path, fn);
                if ("before".equals(prop) || "after".equals(prop)) {
                    path.setImage(prop, toImageShape(value, path));
                    return;
                }
                throw unsupported("assignment to unsupported record property");
            }
            if (owner instanceof RecordCopyRef copyRef) {
                if (copyRef.frozen) throw unsupported("mutation of top-level constant object");
                String prop = staticPropertyName(base, path, fn);
                if ("before".equals(prop)) {
                    copyRef.before = value;
                    return;
                }
                if ("after".equals(prop)) {
                    copyRef.after = value;
                    return;
                }
                if ("op".equals(prop) || "src".equals(prop) || "ts".equals(prop) || "schema".equals(prop)) {
                    copyRef.validMetadata = false;
                    return;
                }
                return;
            }
            if (owner instanceof ImageRef img) {
                var shape = requireImage(img.image(), path);
                if (containsEventAlias(value)) {
                    throw unsupported("storing event or image reference inside a row image");
                }
                String prop = staticPropertyName(base, path, fn);
                if (prop == null) {
                    if (containsNestedAlias(value)) {
                        throw unsupported("storing nested reference under dynamic image key");
                    }
                    shape.invalidate();
                } else {
                    shape.put(prop, toAssignedField(value, path));
                    if (containsNestedAlias(value)) shape.aliases.put(prop, value);
                    else shape.aliases.remove(prop);
                }
                return;
            }
            if (owner instanceof NestedFieldRef nested) {
                var shape = requireImage(nested.image(), path);
                if (containsEventAlias(value)) {
                    throw unsupported("storing event or image reference inside a nested field");
                }
                if (containsForeignNestedAlias(value, nested.image(), nested.rootField())) {
                    throw unsupported("storing cross-field nested reference inside a nested field");
                }
                var existing = shape.get(nested.rootField());
                if (existing == null && !shape.open) {
                    throw unsupported("property write on absent nested field: " + nested.rootField());
                }
                // Mutating a nested property updates only its enclosing top-level container field.
                staticPropertyName(base, path, fn);
                mutateNestedRoot(shape, nested.rootField(), existing);
                return;
            }
            if (owner instanceof ObjectShapeRef objRef) {
                if (objRef.frozen) throw unsupported("mutation of top-level constant object");
                String prop = staticPropertyName(base, path, fn);
                if (prop == null) {
                    if (isCoercionRisk(value)) throw unsupported("dynamic function or ambiguous property on object");
                    objRef.shape.invalidate();
                    if (isTrackedPropValue(value)) {
                        objRef.refProps.put("*", AMBIGUOUS_REF);
                    }
                } else {
                    if (COERCION_HOOKS.contains(prop) && isCoercionRisk(value)) {
                        throw unsupported("custom coercion method on object: " + prop);
                    }
                    objRef.shape.put(prop, toAssignedField(value, path));
                    if (isTrackedPropValue(value)) objRef.refProps.put(prop, value);
                    else objRef.refProps.remove(prop);
                }
                return;
            }
            if (owner instanceof FreshArrayRef arrRef) {
                if (arrRef.frozen) throw unsupported("mutation of top-level constant array");
                String prop = staticPropertyName(base, path, fn);
                if (prop != null && !isArrayIndexName(prop)) {
                    throw unsupported("named property write on array: " + prop);
                }
                arrRef.elementAlias = arrRef.elementAlias == null ? value : joinBinding(arrRef.elementAlias, value);
                return;
            }
            throw unsupported("property write on null, undefined, or untracked receiver");
        }
        throw unsupported("assignment outside a row image or local binding");
    }

    private void evalDelete(Expression target, Path path, Function fn) {
        target = unwrap(target);
        if (target instanceof BaseNode base && !base.isOptional() && !base.isOptionalChain()) {
            var owner = eval(base.getBase(), path, fn);
            if (owner instanceof ImageRef img) {
                var shape = requireImage(img.image(), path);
                String prop = staticPropertyName(base, path, fn);
                if (prop == null) shape.invalidate();
                else shape.remove(prop);
                return;
            }
            if (owner instanceof NestedFieldRef nested) {
                var shape = requireImage(nested.image(), path);
                var existing = shape.get(nested.rootField());
                if (existing == null && !shape.open) {
                    throw unsupported("delete on absent nested field: " + nested.rootField());
                }
                staticPropertyName(base, path, fn);
                mutateNestedRoot(shape, nested.rootField(), existing);
                return;
            }
            if (owner instanceof ObjectShapeRef objRef) {
                if (objRef.frozen) throw unsupported("delete on top-level constant object");
                String prop = staticPropertyName(base, path, fn);
                if (prop == null) {
                    objRef.shape.invalidate();
                } else {
                    objRef.shape.remove(prop);
                    objRef.refProps.remove(prop);
                }
                return;
            }
        }
        throw unsupported("delete outside a row image");
    }

    private static void mutateNestedRoot(Shape shape, String rootField, Field existing) {
        var type = existing != null && (existing.type() == TapstateType.MAP
                || existing.type() == TapstateType.ARRAY || existing.type() == TapstateType.JSON)
                ? existing.type() : TapstateType.UNKNOWN;
        var presence = existing != null ? existing.presence() : Presence.CONDITIONAL;
        var nulls = existing != null ? existing.nulls() : Nulls.MAY_BE_NULL;
        shape.put(rootField, new Field(type, presence, nulls, null));
    }

    private Binding evalMemberRead(BaseNode base, Path path, Function fn) {
        if (base instanceof AccessNode access && !access.isOptional() && !access.isOptionalChain()
                && unwrap(access.getBase()) instanceof IdentNode ns && !isShadowed(ns.getName(), path, fn)) {
            if ("Math".equals(ns.getName()) && MATH_CONSTANTS.contains(access.getProperty())) {
                return new ValueRef(definite(TapstateType.DOUBLE), null, null, null, NullKind.NONE);
            }
            if ("Number".equals(ns.getName()) && NUMBER_CONSTANTS.contains(access.getProperty())) {
                return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            }
        }
        boolean optional = base.isOptional() || base.isOptionalChain();
        var owner = eval(base.getBase(), path, fn);
        if (optional && isDefinitelyNullOrUndefined(owner, path)) {
            return UNDEFINED_VAL;
        }
        Binding result;
        if (base instanceof AccessNode access) {
            result = readProperty(owner, access.getProperty(), optional, path);
        } else if (base instanceof IndexNode index) {
            var keyVal = eval(index.getIndex(), path, fn);
            if (keyVal instanceof ValueRef kv && kv.stringValue() != null) {
                result = readProperty(owner, kv.stringValue(), optional, path);
            } else {
                result = readDynamicProperty(owner, optional, path);
            }
        } else {
            throw unsupported("unsupported member access");
        }
        if (optional && !isDefinitelyNonNull(owner, path)) {
            return joinBinding(result, UNDEFINED_VAL);
        }
        return result;
    }

    private Binding readDynamicProperty(Binding owner, Path path) {
        return readDynamicProperty(owner, false, path);
    }

    private Binding readDynamicProperty(Binding owner, boolean optional, Path path) {
        if (owner instanceof ImageRef img) {
            var shape = path.image(img.image());
            if (shape == null) {
                if (optional) return UNDEFINED_VAL;
                requireImage(img.image(), path);
            }
            if (!shape.aliases.isEmpty()) return AMBIGUOUS_REF;
            return UNKNOWN_VAL;
        }
        if (owner instanceof NestedFieldRef nested) {
            if (path.image(nested.image()) == null) {
                if (optional) return UNDEFINED_VAL;
                requireImage(nested.image(), path);
            }
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false);
        }
        if (owner instanceof FreshArrayRef arr) {
            return arr.elementAlias == null ? UNKNOWN_VAL : arr.elementAlias;
        }
        if (owner instanceof ObjectShapeRef obj) {
            if (!obj.refProps.isEmpty()) return AMBIGUOUS_REF;
            return UNKNOWN_VAL;
        }
        if (owner instanceof AmbiguousRef || owner instanceof RecordRef || owner instanceof RecordCopyRef) {
            if (optional) return AMBIGUOUS_REF;
            throw unsupported("dynamic property read on aliased or record receiver");
        }
        if (owner instanceof ValueRef vr && vr.nullOrUndefined()) {
            if (optional) return UNDEFINED_VAL;
            throw unsupported("index read on null or undefined value");
        }
        return UNKNOWN_VAL;
    }

    private Binding readProperty(Binding owner, String prop, boolean optional, Path path) {
        if (owner instanceof RecordRef) {
            return switch (prop) {
                case "before", "after" -> new ImageRef(prop);
                case "op" -> new ValueRef(definite(TapstateType.STRING), event.op(), null, null, NullKind.NONE);
                case "ts" -> new ValueRef(new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.MAY_BE_NULL, null), null, null, null, NullKind.NONE);
                case "src" -> new ValueRef(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null), null, null, null, NullKind.NONE);
                case "schema" -> new ValueRef(new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.MAY_BE_NULL, null), null, null, null, NullKind.NONE);
                default -> UNKNOWN_VAL;
            };
        }
        if (owner instanceof RecordCopyRef copyRef) {
            return switch (prop) {
                case "before" -> copyRef.before == null ? NULL_VAL : copyRef.before;
                case "after" -> copyRef.after == null ? NULL_VAL : copyRef.after;
                case "op" -> copyRef.validMetadata
                        ? new ValueRef(definite(TapstateType.STRING), event.op(), null, null, NullKind.NONE)
                        : UNKNOWN_VAL;
                default -> UNKNOWN_VAL;
            };
        }
        if (owner instanceof ImageRef img) {
            var shape = path.image(img.image());
            if (shape == null) {
                if (optional) return UNDEFINED_VAL;
                requireImage(img.image(), path);
            }
            var alias = shape.aliases.get(prop);
            if (alias != null) return alias;
            var input = shape.get(prop);
            if (input == null) {
                return shape.open ? UNKNOWN_VAL : UNDEFINED_VAL;
            }
            if (input.type() == TapstateType.MAP || input.type() == TapstateType.ARRAY
                    || input.type() == TapstateType.JSON || input.type() == TapstateType.UNKNOWN) {
                boolean nonNull = input.presence() == Presence.REQUIRED && input.nulls() == Nulls.NON_NULL;
                return new NestedFieldRef(img.image(), prop, true, nonNull);
            }
            return new ValueRef(readScalarField(input), null, null, null,
                    input.nulls() == Nulls.NULL_ONLY ? NullKind.NULL_OR_UNDEFINED : NullKind.NONE);
        }
        if (owner instanceof NestedFieldRef nested) {
            var shape = path.image(nested.image());
            if (shape == null) {
                if (optional) return UNDEFINED_VAL;
                requireImage(nested.image(), path);
            }
            var root = shape.get(nested.rootField());
            if (root == null && !shape.open) {
                if (optional) return UNDEFINED_VAL;
                throw unsupported("property read on absent nested field: " + nested.rootField());
            }
            if ("length".equals(prop) && root != null && root.type() == TapstateType.ARRAY && nested.root()) {
                return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            }
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false);
        }
        if (owner instanceof ObjectShapeRef objRef) {
            var refProp = objRef.refProps.get(prop);
            if (refProp != null) return refProp;
            if (objRef.refProps.containsKey("*")) return AMBIGUOUS_REF;
            var field = objRef.shape.get(prop);
            if (field == null) return objRef.shape.open ? UNKNOWN_VAL : UNDEFINED_VAL;
            return new ValueRef(readScalarField(field), null, null, null,
                    field.nulls() == Nulls.NULL_ONLY ? NullKind.NULL_OR_UNDEFINED : NullKind.NONE);
        }
        if (owner instanceof FreshArrayRef arrRef) {
            if ("length".equals(prop)) {
                return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            }
            return arrRef.elementAlias == null ? UNKNOWN_VAL : arrRef.elementAlias;
        }
        if (owner instanceof ValueRef vr) {
            if (vr.nullOrUndefined()) {
                if (optional) return UNDEFINED_VAL;
                throw unsupported("property read on null or undefined value");
            }
            if ("length".equals(prop) && (vr.field().type() == TapstateType.STRING || vr.field().type() == TapstateType.ARRAY)) {
                return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            }
            return UNKNOWN_VAL;
        }
        if (owner instanceof AmbiguousRef) {
            throw unsupported("property read on ambiguous alias");
        }
        if (optional) return UNDEFINED_VAL;
        throw unsupported("unsupported property read");
    }

    private static Field readScalarField(Field input) {
        // RowScript converts assigned guest numbers to Long or Double and unwraps tagged values.
        var type = switch (input.type()) {
            case STRING, BOOLEAN -> input.type();
            default -> TapstateType.UNKNOWN;
        };
        return new Field(type, Presence.REQUIRED,
                input.presence() == Presence.CONDITIONAL ? Nulls.MAY_BE_NULL : input.nulls(), null);
    }

    private String staticPropertyName(BaseNode base, Path path, Function fn) {
        if (base instanceof AccessNode access) return access.getProperty();
        if (base instanceof IndexNode index) {
            var key = eval(index.getIndex(), path, fn);
            return key instanceof ValueRef vr ? vr.stringValue() : null;
        }
        return null;
    }

    private Shape requireImage(String image, Path path) {
        var shape = path.image(image);
        if (shape == null) {
            // A failure on one alternative cannot describe the behavior of an unvisited alternative.
            var problem = exploredAlternatives ? Diagnostic.UNSUPPORTED : Diagnostic.ABSENT_IMAGE;
            throw new JsModelParser.Refused(problem, "property access on absent " + image + " image");
        }
        return shape;
    }

    private static boolean hasSpreadArgument(List<Expression> args) {
        for (var arg : args) {
            if (arg instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_ARGUMENT)) return true;
        }
        return false;
    }

    private Binding evalCall(CallNode call, Path path, Function fn) {
        var callee = unwrap(call.getFunction());
        var args = call.getArgs();

        // 1. Constructor calls: new Date(...), new RegExp(...), new Error(...)
        if (call.isNew()) {
            if (callee instanceof IdentNode id && !isShadowed(id.getName(), path, fn)) {
                evalArgs(args, path, fn, true);
                if (Set.of("Date", "RegExp", "Error", "TypeError", "RangeError").contains(id.getName())) {
                    return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
                }
            }
            throw unsupported("unsupported constructor call");
        }

        // 2. Direct identifier call: String(...), Number(...), Boolean(...), parseInt(...), helper(...)
        if (callee instanceof IdentNode id) {
            String name = id.getName();
            boolean optionalCall = call.isOptional() || call.isOptionalChain();
            var bound = path.bindings.get(name);
            if (bound instanceof FunctionRef ref) {
                var argVals = evalArgs(args, path, fn, false);
                return invokeFunction(ref, argVals, path);
            }
            if (optionalCall && bound != null && isDefinitelyNullOrUndefined(bound, path)) {
                return UNDEFINED_VAL;
            }
            if (!isShadowed(name, path, fn)) {
                return evalGlobalCall(name, args, path, fn);
            }
            throw unsupported("unresolved call or shadowed global: " + name);
        }

        // 3. Member call: ctx.emit, ctx.log, Object.assign, Math.*, JSON.*, Array.isArray, Date.now, value.method(...)
        if (callee instanceof AccessNode access) {
            String method = access.getProperty();
            var receiverExpr = unwrap(access.getBase());

            // Static built-in namespaces (only when unshadowed)
            if (receiverExpr instanceof IdentNode ns && !isShadowed(ns.getName(), path, fn)
                    && !access.isOptional() && !access.isOptionalChain() && !call.isOptional() && !call.isOptionalChain()) {
                var nsResult = evalBuiltinNamespaceCall(ns.getName(), method, args, path, fn);
                if (nsResult != null) return nsResult;
            }

            boolean optional = access.isOptional() || access.isOptionalChain() || call.isOptional() || call.isOptionalChain();
            var receiver = eval(receiverExpr, path, fn);
            if (optional && isDefinitelyNullOrUndefined(receiver, path)) {
                return UNDEFINED_VAL;
            }

            if (receiver instanceof ContextRef) {
                if (fn.filter()) throw unsupported("context call inside filter");
                if ("emit".equals(method) && args.size() == 1 && !hasSpreadArgument(args)) {
                    emit(args.getFirst(), path, fn);
                    return UNDEFINED_VAL;
                }
                if ("log".equals(method)) {
                    evalArgs(args, path, fn, true);
                    return UNDEFINED_VAL;
                }
                throw unsupported("unsupported context method: " + method);
            }

            if (receiver instanceof RecordRef || receiver instanceof ImageRef || receiver instanceof RecordCopyRef) {
                if ("hasOwnProperty".equals(method) && args.size() == 1 && !hasSpreadArgument(args)) {
                    eval(args.getFirst(), path, fn);
                    Binding res = new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
                    return optional && !isDefinitelyNonNull(receiver, path) ? joinBinding(res, UNDEFINED_VAL) : res;
                }
                throw unsupported("unsupported method on event image: " + method);
            }

            if (receiver instanceof AmbiguousRef) {
                throw unsupported("method call on ambiguous alias: " + method);
            }

            if (receiver instanceof ObjectShapeRef objRef && (objRef.refProps.containsKey(method)
                    || objRef.refProps.containsKey("*") || objRef.shape.get(method) != null || objRef.shape.open)) {
                throw unsupported("method call on object with own or open property: " + method);
            }

            if (receiver instanceof ValueRef vr && vr.nullOrUndefined() && !optional) {
                throw unsupported("method call on null or undefined value: " + method);
            }

            Binding result = evalValueMethodCall(receiver, method, args, path, fn);
            if (optional && !isDefinitelyNonNull(receiver, path)) {
                return joinBinding(result, UNDEFINED_VAL);
            }
            return result;
        }

        throw unsupported("unresolved call or expression effects");
    }

    private List<Binding> evalArgs(List<Expression> args, Path path, Function fn, boolean allowSpread) {
        var argVals = new ArrayList<Binding>(args.size());
        for (var arg : args) {
            if (arg instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_ARGUMENT)) {
                if (!allowSpread) throw unsupported("spread arguments in function call");
                argVals.add(elementOf(eval(u.getExpression(), path, fn)));
            } else {
                argVals.add(eval(arg, path, fn));
            }
        }
        return argVals;
    }

    private Binding evalGlobalCall(String name, List<Expression> args, Path path, Function fn) {
        var argVals = evalArgs(args, path, fn, false);
        if (argVals.size() == 1 && ("String".equals(name) || "Boolean".equals(name) || "Number".equals(name))) {
            return switch (name) {
                case "String" -> new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
                case "Boolean" -> new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
                default -> new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            };
        }
        return switch (name) {
            case "parseInt", "parseFloat" -> new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            case "isNaN", "isFinite" -> new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
            case "encodeURIComponent", "decodeURIComponent", "encodeURI", "decodeURI" ->
                    new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
            default -> throw unsupported("unresolved global call: " + name);
        };
    }

    private Binding evalBuiltinNamespaceCall(String namespace, String method, List<Expression> args, Path path, Function fn) {
        return switch (namespace) {
            case "Object" -> evalObjectStaticCall(method, args, path, fn);
            case "Math" -> {
                if (!MATH_METHODS.contains(method)) throw unsupported("unsupported Math method: " + method);
                evalArgs(args, path, fn, true);
                yield new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            }
            case "JSON" -> {
                var argVals = evalArgs(args, path, fn, false);
                invokeCallbackArgs(null, method, argVals, path, false);
                if ("stringify".equals(method)) {
                    yield new ValueRef(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null),
                            null, null, null, NullKind.NONE);
                }
                if ("parse".equals(method)) {
                    yield UNKNOWN_VAL;
                }
                throw unsupported("unsupported JSON method: " + method);
            }
            case "Array" -> {
                boolean allowSpread = "of".equals(method);
                var argVals = evalArgs(args, path, fn, allowSpread);
                Binding cbRet = invokeCallbackArgs(argVals.isEmpty() ? null : argVals.getFirst(), method, argVals, path, false);
                if ("isArray".equals(method)) {
                    yield new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
                }
                if ("from".equals(method)) {
                    Binding alias = cbRet != null ? cbRet
                            : argVals.isEmpty() ? UNKNOWN_VAL : elementOf(argVals.getFirst());
                    yield new FreshArrayRef(alias, false);
                }
                if ("of".equals(method)) {
                    Binding alias = null;
                    for (var v : argVals) alias = alias == null ? v : joinBinding(alias, v);
                    yield new FreshArrayRef(alias == null ? UNKNOWN_VAL : alias, false);
                }
                throw unsupported("unsupported Array method: " + method);
            }
            case "Number" -> {
                evalArgs(args, path, fn, false);
                if ("isNaN".equals(method) || "isFinite".equals(method) || "isInteger".equals(method) || "isSafeInteger".equals(method)) {
                    yield new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
                }
                if ("parseInt".equals(method) || "parseFloat".equals(method)) {
                    yield new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
                }
                throw unsupported("unsupported Number method: " + method);
            }
            case "Date" -> {
                evalArgs(args, path, fn, false);
                if ("now".equals(method)) yield new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
                if ("parse".equals(method) || "UTC".equals(method)) {
                    yield new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
                }
                throw unsupported("unsupported Date method: " + method);
            }
            default -> null;
        };
    }

    private Binding evalObjectStaticCall(String method, List<Expression> args, Path path, Function fn) {
        if ("assign".equals(method) && !args.isEmpty()) {
            if (hasSpreadArgument(args)) throw unsupported("spread arguments in Object.assign");
            var target = eval(args.getFirst(), path, fn);
            var sources = new ArrayList<Binding>(Math.max(0, args.size() - 1));
            for (int i = 1; i < args.size(); i++) {
                sources.add(eval(args.get(i), path, fn));
            }
            if (target instanceof ImageRef img) {
                var shape = requireImage(img.image(), path);
                applyAssignSources(shape, null, sources, path, img.image());
                return target;
            }
            if (target instanceof ObjectShapeRef objRef) {
                if (objRef.frozen) throw unsupported("Object.assign on top-level constant object");
                applyAssignSources(objRef.shape, objRef.refProps, sources, path, null);
                return target;
            }
            if (target instanceof NestedFieldRef nested) {
                var shape = requireImage(nested.image(), path);
                for (var src : sources) {
                    if (containsEventAlias(src)) throw unsupported("storing event or image reference inside a nested field");
                    if (containsForeignNestedAlias(src, nested.image(), nested.rootField())) {
                        throw unsupported("storing cross-field nested reference inside a nested field");
                    }
                }
                var existing = shape.get(nested.rootField());
                if (existing == null && !shape.open) throw unsupported("Object.assign on absent nested field");
                mutateNestedRoot(shape, nested.rootField(), existing);
                return target;
            }
            throw unsupported("Object.assign target is not an object");
        }
        evalArgs(args, path, fn, false);
        return switch (method) {
            case "keys" -> new FreshArrayRef(new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE), false);
            case "values", "entries" -> new ValueRef(definite(TapstateType.ARRAY), null, null, null, NullKind.NONE);
            case "hasOwn" -> new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
            case "fromEntries" -> new ValueRef(definite(TapstateType.MAP), null, null, null, NullKind.NONE);
            default -> throw unsupported("unsupported Object method: " + method);
        };
    }

    private void applyAssignSources(Shape target, Map<String, Binding> targetRefs, List<Binding> sources,
            Path path, String targetImage) {
        for (var src : sources) {
            if (src instanceof ObjectShapeRef srcObj) {
                if (targetImage != null) {
                    for (var entry : srcObj.refProps.entrySet()) {
                        if (containsEventAlias(entry.getValue())) {
                            throw unsupported("storing event or image reference inside a row image");
                        }
                        if (containsNestedAlias(entry.getValue())) {
                            target.aliases.put(entry.getKey(), entry.getValue());
                        }
                    }
                }
                if (srcObj.shape.open) target.dropRetainedAndOpen();
                boolean preserveRetained = targetImage == null;
                materialize(srcObj.shape).forEach((k, v) -> mergeFieldIntoShape(target, k, v, preserveRetained));
                if (targetRefs != null) {
                    srcObj.refProps.forEach(targetRefs::put);
                }
            } else if (src instanceof ImageRef srcImg) {
                var srcShape = path.image(srcImg.image());
                if (srcShape == null) continue;
                if (srcShape.open) target.dropRetainedAndOpen();
                boolean preserveRetained = targetImage == null || srcImg.image().equals(targetImage);
                materialize(srcShape).forEach((k, v) -> mergeFieldIntoShape(target, k, v, preserveRetained));
                srcShape.aliases.forEach((k, v) -> {
                    target.aliases.put(k, v);
                    if (targetRefs != null) targetRefs.put(k, v);
                });
            } else if (src instanceof ValueRef vr && vr.nullOrUndefined()) {
                // Object.assign ignores null and undefined sources.
            } else {
                if (targetImage != null && containsEventAlias(src)) {
                    throw unsupported("storing event or image reference inside a row image");
                }
                // Spreading an opaque or nested source can overwrite arbitrary properties.
                target.dropRetainedAndOpen();
                if (targetRefs != null && isTrackedPropValue(src)) {
                    targetRefs.put("*", AMBIGUOUS_REF);
                }
            }
        }
    }

    private static void mergeFieldIntoShape(Shape target, String key, Field incoming, boolean preserveRetained) {
        Field value = preserveRetained ? incoming
                : new Field(incoming.type(), incoming.presence(), incoming.nulls(), null);
        if (value.presence() == Presence.REQUIRED) {
            target.put(key, value);
            return;
        }
        Field existing = target.get(key);
        if (existing == null) {
            target.put(key, value);
        } else {
            Field overwritten = new Field(value.type(), Presence.REQUIRED, value.nulls(), value.retainedInput());
            target.put(key, join(existing, overwritten, false));
        }
    }

    /** Executes any callback arguments to a fixed point so multi-iteration side effects and return values stay sound. */
    private Binding invokeCallbackArgs(Binding receiver, String method, List<Binding> argVals, Path path,
            boolean requireFirstCallback) {
        if (requireFirstCallback && !argVals.isEmpty()) {
            var first = argVals.getFirst();
            if (!(first instanceof FunctionRef) && !isDefinitelyNullOrUndefined(first, path)) {
                throw unsupported("opaque callback function");
            }
        }
        boolean isReduce = "reduce".equals(method) || "reduceRight".equals(method);
        boolean isSort = "sort".equals(method) || "toSorted".equals(method);
        boolean isIterMethod = CALLBACK_METHODS.contains(method) && !isReduce && !isSort;
        Binding overallReturn = null;

        for (int argIdx = 0; argIdx < argVals.size(); argIdx++) {
            var argVal = argVals.get(argIdx);
            if (argVal instanceof AmbiguousRef) {
                throw unsupported("ambiguous callback argument");
            }
            if (!(argVal instanceof FunctionRef cb)) continue;

            int baseMin = path.minEmissions;
            int baseMax = path.maxEmissions;
            int paramCount = cb.meta().params().size();
            int cbId = nextScopeId++;
            String recvKey = ":cb:" + cbId + ":r";
            String elemKey = ":cb:" + cbId + ":e";
            String accKey = ":cb:" + cbId + ":a";
            String retKey = ":cb:" + cbId + ":ret";
            Binding elem = receiver != null ? elementOf(receiver) : UNKNOWN_VAL;
            Binding initAcc = isReduce && argVals.size() >= 2 ? argVals.get(1) : elem;
            path.bindings.put(recvKey, receiver != null ? receiver : UNKNOWN_VAL);
            path.bindings.put(elemKey, elem);
            path.bindings.put(accKey, initAcc);

            List<Path> accumulated = List.of(fork(path));
            List<Path> frontier = List.of(fork(path));
            boolean stabilized = false;

            for (int pass = 0; pass < MAX_LOOP_PASSES; pass++) {
                var passOut = new ArrayList<Path>(frontier.size());
                for (var p : frontier) {
                    var clone = fork(p);
                    Binding curRecv = clone.bindings.get(recvKey);
                    Binding curElem = clone.bindings.get(elemKey);
                    Binding curAcc = clone.bindings.get(accKey);
                    var cbArgs = new ArrayList<Binding>(paramCount);
                    for (int i = 0; i < paramCount; i++) {
                        if (isReduce) {
                            cbArgs.add(switch (i) {
                                case 0 -> curAcc;
                                case 1 -> curElem;
                                case 2 -> new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
                                case 3 -> curRecv;
                                default -> UNKNOWN_VAL;
                            });
                        } else if (isSort) {
                            cbArgs.add(i < 2 ? curElem : UNKNOWN_VAL);
                        } else if (isIterMethod) {
                            cbArgs.add(switch (i) {
                                case 0 -> curElem;
                                case 1 -> new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
                                case 2 -> curRecv;
                                default -> UNKNOWN_VAL;
                            });
                        } else {
                            cbArgs.add(UNKNOWN_VAL);
                        }
                    }
                    Binding ret = invokeFunction(cb, cbArgs, clone);
                    Binding prevRet = clone.bindings.get(retKey);
                    clone.bindings.put(retKey, prevRet == null ? ret : joinBinding(prevRet, ret));
                    if (isReduce) {
                        clone.bindings.put(accKey, joinBinding(clone.bindings.get(accKey), ret));
                    }
                    if (clone.maxEmissions > baseMax) {
                        clone.maxEmissions = baseMax + 2;
                    }
                    if (clone.minEmissions > baseMin) {
                        clone.minEmissions = baseMin;
                    }
                    passOut.add(clone);
                }
                var combined = new ArrayList<Path>(accumulated.size() + passOut.size());
                for (var p : accumulated) combined.add(fork(p));
                combined.addAll(passOut);
                var nextAccumulated = mergePaths(combined);
                if (nextAccumulated.size() > MAX_PATHS) {
                    throw limit("too many JavaScript model paths in callback");
                }
                if (pathListEquals(accumulated, nextAccumulated)) {
                    accumulated = nextAccumulated;
                    stabilized = true;
                    break;
                }
                accumulated = nextAccumulated;
                frontier = nextAccumulated;
            }
            if (!stabilized) {
                throw limit("JavaScript callback state did not stabilize");
            }
            for (var p : accumulated) {
                joinTwo(path, p);
            }
            path.bindings.remove(recvKey);
            path.bindings.remove(elemKey);
            Binding finalAcc = path.bindings.remove(accKey);
            Binding finalRet = path.bindings.remove(retKey);
            overallReturn = isReduce ? finalAcc : finalRet;
        }
        return overallReturn;
    }

    private TapstateType receiverType(Binding receiver, Path path) {
        if (receiver instanceof ValueRef vr) return vr.field().type();
        if (receiver instanceof FreshArrayRef) return TapstateType.ARRAY;
        if (receiver instanceof ObjectShapeRef || receiver instanceof RecordCopyRef) return TapstateType.MAP;
        if (receiver instanceof NestedFieldRef nested && nested.root()) {
            var shape = path.image(nested.image());
            var existing = shape == null ? null : shape.get(nested.rootField());
            if (existing != null) return existing.type();
        }
        return TapstateType.UNKNOWN;
    }

    private Binding evalValueMethodCall(Binding receiver, String method, List<Expression> args, Path path, Function fn) {
        boolean allowSpread = "push".equals(method) || "unshift".equals(method) || "concat".equals(method);
        var argVals = evalArgs(args, path, fn, allowSpread);

        Binding cbRet;
        if (CALLBACK_METHODS.contains(method)) {
            boolean requireCb = !OPTIONAL_CALLBACK_ARG_METHODS.contains(method);
            cbRet = invokeCallbackArgs(receiver, method, argVals, path, requireCb);
        } else {
            cbRet = invokeCallbackArgs(receiver, method, argVals, path, false);
        }

        if (MUTATING_ARRAY_METHODS.contains(method)) {
            if (receiver instanceof NestedFieldRef nested) {
                var shape = requireImage(nested.image(), path);
                for (var v : argVals) {
                    if (containsEventAlias(v)) throw unsupported("storing event or image reference inside a nested array");
                    if (containsForeignNestedAlias(v, nested.image(), nested.rootField())) {
                        throw unsupported("storing cross-field nested reference inside a nested array");
                    }
                }
                mutateNestedRoot(shape, nested.rootField(), shape.get(nested.rootField()));
            } else if (receiver instanceof FreshArrayRef arr) {
                if (arr.frozen) throw unsupported("mutation of top-level constant array");
                if ("push".equals(method) || "unshift".equals(method) || "fill".equals(method) || "splice".equals(method)) {
                    int start = "splice".equals(method) ? 2 : 0;
                    int end = "fill".equals(method) ? Math.min(1, argVals.size()) : argVals.size();
                    for (int i = start; i < end; i++) {
                        var v = argVals.get(i);
                        arr.elementAlias = arr.elementAlias == null ? v : joinBinding(arr.elementAlias, v);
                    }
                }
            } else {
                throw unsupported("mutating array method on untracked receiver: " + method);
            }
            if ("push".equals(method) || "unshift".equals(method)) {
                return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            }
            if ("pop".equals(method) || "shift".equals(method)) {
                return joinBinding(elementOf(receiver), UNDEFINED_VAL);
            }
            if ("splice".equals(method)) {
                return new FreshArrayRef(elementOf(receiver), false);
            }
            return receiver;
        }
        if ("slice".equals(method)) {
            var type = receiverType(receiver, path);
            if (type == TapstateType.STRING) {
                return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
            }
            if (type == TapstateType.ARRAY) {
                return new FreshArrayRef(elementOf(receiver), false);
            }
            return receiver instanceof NestedFieldRef nested
                    ? new NestedFieldRef(nested.image(), nested.rootField(), false, false) : UNKNOWN_VAL;
        }
        if ("at".equals(method)) {
            var type = receiverType(receiver, path);
            if (type == TapstateType.STRING) {
                return new ValueRef(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null),
                        null, null, null, NullKind.NONE);
            }
            if (type == TapstateType.ARRAY) {
                return joinBinding(elementOf(receiver), UNDEFINED_VAL);
            }
            return receiver instanceof NestedFieldRef nested
                    ? new NestedFieldRef(nested.image(), nested.rootField(), false, false) : UNKNOWN_VAL;
        }
        if ("concat".equals(method)) {
            var type = receiverType(receiver, path);
            if (type == TapstateType.STRING) {
                return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
            }
            if (type == TapstateType.ARRAY) {
                Binding alias = elementOf(receiver);
                for (var arg : argVals) {
                    alias = joinBinding(alias, arg instanceof FreshArrayRef ? elementOf(arg) : arg);
                }
                return new FreshArrayRef(alias, false);
            }
            return hasLiveAlias(receiver) || argVals.stream().anyMatch(JsOutputAnalysis::hasLiveAlias)
                    ? AMBIGUOUS_REF : UNKNOWN_VAL;
        }
        if (PURE_STRING_METHODS.contains(method)) {
            return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
        }
        if (PURE_BOOLEAN_METHODS.contains(method)) {
            return new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
        }
        if (PURE_INT_METHODS.contains(method)) {
            return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
        }
        if (PURE_NUMERIC_UNKNOWN_METHODS.contains(method)) {
            return UNKNOWN_VAL;
        }
        if (PURE_ARRAY_METHODS.contains(method)) {
            if ("split".equals(method)) {
                return new FreshArrayRef(new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE), false);
            }
            if ("map".equals(method) || "flatMap".equals(method)) {
                return new FreshArrayRef(cbRet == null ? UNKNOWN_VAL : cbRet, false);
            }
            if ("toSpliced".equals(method)) {
                Binding alias = elementOf(receiver);
                for (int i = 2; i < argVals.size(); i++) {
                    alias = joinBinding(alias, argVals.get(i));
                }
                return new FreshArrayRef(alias, false);
            }
            return new FreshArrayRef(elementOf(receiver), false);
        }
        if (PURE_UNKNOWN_METHODS.contains(method)) {
            if ("find".equals(method) || "findLast".equals(method)) {
                return joinBinding(elementOf(receiver), UNDEFINED_VAL);
            }
            if ("reduce".equals(method) || "reduceRight".equals(method)) {
                return cbRet == null ? UNKNOWN_VAL : cbRet;
            }
            if ("valueOf".equals(method)) {
                return receiver;
            }
            if ("forEach".equals(method)) {
                return UNDEFINED_VAL;
            }
            return UNKNOWN_VAL;
        }
        throw unsupported("unresolved method call: " + method);
    }

    private Binding invokeFunction(FunctionRef ref, List<Binding> argVals, Path path) {
        if (++callDepth > MAX_CALL_DEPTH) throw limit("JavaScript helper call depth exceeded");
        try {
            int callId = nextScopeId++;
            String prefix = ":c:" + callId + ":";
            boolean savedEnded = path.ended;
            boolean savedBroken = path.broken;
            boolean savedContinued = path.continued;
            var savedReturn = path.returnValue;
            var savedDeferred = path.deferredReturn;

            // Stash every caller JS binding under a synthetic in-path key so fork/merge keep all shared objects intact.
            var callerJsKeys = new ArrayList<String>();
            for (var key : path.bindings.keySet()) {
                if (!key.startsWith(":")) callerJsKeys.add(key);
            }
            for (var name : callerJsKeys) {
                path.bindings.put(prefix + name, path.bindings.get(name));
            }

            var meta = ref.meta();
            if (ref.topLevel()) {
                for (var name : callerJsKeys) path.bindings.remove(name);
                path.bindings.putAll(helpers);
                path.bindings.putAll(topLevelBindings);
            }
            path.bindings.putAll(meta.localFunctions());
            for (int i = 0; i < meta.params().size(); i++) {
                path.bindings.put(meta.params().get(i), i < argVals.size() ? argVals.get(i) : UNDEFINED_VAL);
            }
            path.ended = false;
            path.broken = false;
            path.continued = false;
            path.returnValue = null;
            path.deferredReturn = null;

            var results = walk(ref.node().getBody(), List.of(path), meta);
            Path joinedPath = null;
            for (var out : results) {
                if (out.thrown) throw unsupported("uncaught throw in helper function");
                Binding ret = out.ended && out.returnValue != null ? out.returnValue : UNDEFINED_VAL;
                out.ended = savedEnded;
                out.broken = savedBroken;
                out.continued = savedContinued;
                out.returnValue = ret;
                out.deferredReturn = savedDeferred;
                if (joinedPath == null) joinedPath = out;
                else joinedPath = joinTwo(joinedPath, out);
            }
            Binding joinedReturn = joinedPath != null ? joinedPath.returnValue : UNDEFINED_VAL;
            if (joinedPath != null && joinedPath != path) {
                path.before = joinedPath.before;
                path.after = joinedPath.after;
                path.minEmissions = joinedPath.minEmissions;
                path.maxEmissions = joinedPath.maxEmissions;
            }
            var calleeFinalBindings = joinedPath != null ? joinedPath.bindings : path.bindings;
            var restored = new HashMap<String, Binding>();
            // Preserve enclosing synthetic keys untouched (with all in-place updates from fork/merge).
            calleeFinalBindings.forEach((k, v) -> {
                if (k.startsWith(":") && !k.startsWith(prefix)) {
                    restored.put(k, v);
                }
            });
            // Restore caller JS bindings; keep reassignments to captured outer variables made by closures.
            calleeFinalBindings.forEach((k, stashed) -> {
                if (!k.startsWith(prefix)) return;
                String name = k.substring(prefix.length());
                if (!ref.topLevel() && !meta.bindings().contains(name) && calleeFinalBindings.containsKey(name)) {
                    restored.put(name, calleeFinalBindings.get(name));
                } else {
                    restored.put(name, stashed);
                }
            });
            path.bindings.clear();
            path.bindings.putAll(restored);
            path.ended = savedEnded;
            path.broken = savedBroken;
            path.continued = savedContinued;
            path.returnValue = savedReturn;
            path.deferredReturn = savedDeferred;
            return joinedReturn == null ? UNDEFINED_VAL : joinedReturn;
        } finally {
            callDepth--;
        }
    }

    private boolean isShadowed(String name, Path path, Function fn) {
        return fn.bindings().contains(name) || path.bindings.containsKey(name);
    }

    private static Field numberField(double value) {
        boolean negativeZero = Double.doubleToRawLongBits(value) == Double.doubleToRawLongBits(-0.0d);
        return definite(!negativeZero && value >= -0x1p63 && value < 0x1p63 && value == Math.rint(value)
                ? TapstateType.INT64 : TapstateType.DOUBLE);
    }

    private static Field definite(TapstateType type) {
        return new Field(type, Presence.REQUIRED, Nulls.NON_NULL, null);
    }

    private Field toAssignedField(Binding binding, Path path) {
        if (binding instanceof ValueRef vr) {
            return new Field(vr.field().type(), Presence.REQUIRED, vr.field().nulls(), null);
        }
        if (binding instanceof ObjectShapeRef || binding instanceof RecordCopyRef) {
            return definite(TapstateType.MAP);
        }
        if (binding instanceof FreshArrayRef) {
            return definite(TapstateType.ARRAY);
        }
        if (binding instanceof ImageRef img) {
            return path.image(img.image()) == null ? NULL : definite(TapstateType.MAP);
        }
        if (binding instanceof NestedFieldRef nested) {
            if (nested.root()) {
                var shape = path.image(nested.image());
                var existing = shape == null ? null : shape.get(nested.rootField());
                if (existing != null) {
                    var type = switch (existing.type()) {
                        case STRING, BOOLEAN, MAP, ARRAY, JSON -> existing.type();
                        default -> TapstateType.UNKNOWN;
                    };
                    var nulls = nested.nonNull() ? Nulls.NON_NULL
                            : existing.presence() == Presence.CONDITIONAL ? Nulls.MAY_BE_NULL : existing.nulls();
                    return new Field(type, Presence.REQUIRED, nulls, null);
                }
            }
            return nested.nonNull() ? definite(TapstateType.UNKNOWN) : UNKNOWN;
        }
        return UNKNOWN;
    }

    private Binding stripRetained(Binding binding, Path path) {
        if (binding instanceof ValueRef vr) {
            return new ValueRef(new Field(vr.field().type(), Presence.REQUIRED, vr.field().nulls(), null),
                    vr.stringValue(), vr.boolValue(), vr.numberValue(), vr.nullKind());
        }
        if (isTrackedPropValue(binding)) return binding;
        return new ValueRef(toAssignedField(binding, path), null, null, null, NullKind.NONE);
    }

    private NullKind nullKindOf(Binding binding, Path path) {
        if (binding instanceof ValueRef vr) return vr.nullKind();
        if (binding instanceof ImageRef img) return path.image(img.image()) == null ? NullKind.NULL : NullKind.NONE;
        return NullKind.NONE;
    }

    private boolean isDefinitelyNullOrUndefined(Binding binding, Path path) {
        return nullKindOf(binding, path) != NullKind.NONE;
    }

    private boolean isDefinitelyNonNull(Binding binding, Path path) {
        if (binding instanceof ValueRef vr) return !vr.nullOrUndefined() && vr.field().nulls() == Nulls.NON_NULL;
        if (binding instanceof ImageRef img) return path.image(img.image()) != null;
        if (binding instanceof NestedFieldRef nested) return nested.nonNull();
        if (binding instanceof ObjectShapeRef || binding instanceof FreshArrayRef || binding instanceof RecordCopyRef
                || binding instanceof RecordRef || binding instanceof ContextRef || binding instanceof FunctionRef) {
            return true;
        }
        return false;
    }

    private enum Truth {
        TRUE, FALSE, UNKNOWN;

        static Truth of(boolean value) { return value ? TRUE : FALSE; }

        Truth negate() {
            return switch (this) {
                case TRUE -> FALSE;
                case FALSE -> TRUE;
                case UNKNOWN -> UNKNOWN;
            };
        }
    }

    private Truth truth(Expression expr, Path path, Function fn) {
        charge(1);
        expr = unwrap(expr);
        if (expr instanceof UnaryNode unary && unary.isTokenType(TokenType.NOT)) {
            return truth(unary.getExpression(), path, fn).negate();
        }
        if (expr instanceof BinaryNode binary && binary.isTokenType(TokenType.AND)) {
            Truth left = truth(binary.getLhs(), path, fn);
            if (left == Truth.FALSE) return Truth.FALSE;
            if (left == Truth.TRUE) return truth(binary.getRhs(), path, fn);
            exploredAlternatives = true;
            var rightPath = fork(path);
            Truth right = truth(binary.getRhs(), rightPath, fn);
            joinTwo(path, rightPath);
            return right == Truth.FALSE ? Truth.FALSE : Truth.UNKNOWN;
        }
        if (expr instanceof BinaryNode binary && binary.isTokenType(TokenType.OR)) {
            Truth left = truth(binary.getLhs(), path, fn);
            if (left == Truth.TRUE) return Truth.TRUE;
            if (left == Truth.FALSE) return truth(binary.getRhs(), path, fn);
            exploredAlternatives = true;
            var rightPath = fork(path);
            Truth right = truth(binary.getRhs(), rightPath, fn);
            joinTwo(path, rightPath);
            return right == Truth.TRUE ? Truth.TRUE : Truth.UNKNOWN;
        }
        if (expr instanceof BinaryNode comparison && (comparison.isTokenType(TokenType.EQ_STRICT)
                || comparison.isTokenType(TokenType.NE_STRICT)
                || comparison.isTokenType(TokenType.EQ) || comparison.isTokenType(TokenType.NE))) {
            return evalEquality(comparison.getLhs(), comparison.getRhs(), comparison.tokenType(), path, fn);
        }
        var value = eval(expr, path, fn);
        return truthOfBinding(value, path);
    }

    private Truth evalEquality(Expression lhsExpr, Expression rhsExpr, TokenType op, Path path, Function fn) {
        var lhs = eval(lhsExpr, path, fn);
        var rhs = eval(rhsExpr, path, fn);
        boolean positive = op == TokenType.EQ_STRICT || op == TokenType.EQ;
        boolean strict = op == TokenType.EQ_STRICT || op == TokenType.NE_STRICT;

        if (lhs instanceof ValueRef lv && rhs instanceof ValueRef rv) {
            if (lv.stringValue() != null && rv.stringValue() != null) {
                return Truth.of(positive == lv.stringValue().equals(rv.stringValue()));
            }
            if (lv.boolValue() != null && rv.boolValue() != null) {
                return Truth.of(positive == lv.boolValue().equals(rv.boolValue()));
            }
            if (lv.numberValue() != null && rv.numberValue() != null) {
                return Truth.of(positive == (lv.numberValue().doubleValue() == rv.numberValue().doubleValue()));
            }
        }
        NullKind lk = nullKindOf(lhs, path);
        NullKind rk = nullKindOf(rhs, path);
        if (lk != NullKind.NONE) {
            if (rk != NullKind.NONE) {
                if (!strict) return Truth.of(positive);
                if ((lk == NullKind.NULL && rk == NullKind.NULL) || (lk == NullKind.UNDEFINED && rk == NullKind.UNDEFINED)) {
                    return Truth.of(positive);
                }
                if ((lk == NullKind.NULL && rk == NullKind.UNDEFINED) || (lk == NullKind.UNDEFINED && rk == NullKind.NULL)) {
                    return Truth.of(!positive);
                }
                return Truth.UNKNOWN;
            }
            if (isDefinitelyNonNull(rhs, path)) return Truth.of(!positive);
        }
        if (rk != NullKind.NONE && isDefinitelyNonNull(lhs, path)) {
            return Truth.of(!positive);
        }
        return Truth.UNKNOWN;
    }

    private Truth truthOfBinding(Binding value, Path path) {
        if (value instanceof ImageRef img) return Truth.of(path.image(img.image()) != null);
        if (value instanceof RecordRef || value instanceof ContextRef || value instanceof ObjectShapeRef
                || value instanceof FreshArrayRef || value instanceof RecordCopyRef || value instanceof FunctionRef) {
            return Truth.TRUE;
        }
        if (value instanceof ValueRef vr) {
            if (vr.nullOrUndefined()) return Truth.FALSE;
            if (vr.boolValue() != null) return Truth.of(vr.boolValue());
            if (vr.stringValue() != null) return Truth.of(!vr.stringValue().isEmpty());
            if (vr.numberValue() != null) {
                double n = vr.numberValue();
                return Truth.of(n != 0 && !Double.isNaN(n));
            }
            return Truth.UNKNOWN;
        }
        if (value instanceof NestedFieldRef nested) {
            var shape = path.image(nested.image());
            if (shape == null) return Truth.FALSE;
            if (nested.root() && !shape.open && shape.get(nested.rootField()) == null) return Truth.FALSE;
            return Truth.UNKNOWN;
        }
        return Truth.UNKNOWN;
    }

    private DeferredReturn captureEmit(Expression expr, Path path, Function fn) {
        expr = unwrap(expr);
        if (expr instanceof IdentNode id && path.bindings.get(id.getName()) instanceof RecordRef) {
            return new DeferredReturn(true, null, null);
        }
        if (expr instanceof ObjectNode record) {
            Binding oldImage = NULL_VAL;
            Binding newImage = NULL_VAL;
            for (var property : record.getElements()) {
                if (isSpreadProperty(property)) {
                    var spreadVal = eval(spreadTarget(property), path, fn);
                    if (spreadVal instanceof RecordRef) {
                        oldImage = new ImageRef("before");
                        newImage = new ImageRef("after");
                    } else if (spreadVal instanceof RecordCopyRef copyRef && copyRef.validMetadata) {
                        oldImage = copyRef.before == null ? NULL_VAL : copyRef.before;
                        newImage = copyRef.after == null ? NULL_VAL : copyRef.after;
                    } else {
                        throw unsupported("unsupported spread in emitted record");
                    }
                    continue;
                }
                String key = propertyName(property);
                switch (key) {
                    case "before" -> oldImage = eval(property.getValue(), path, fn);
                    case "after" -> newImage = eval(property.getValue(), path, fn);
                    case "op", "src", "ts", "schema" -> {
                        // Rebuilding the event can copy its metadata verbatim. A changed op has different image semantics.
                        var value = unwrap(property.getValue());
                        if (!nullLiteral(value) && !isVerbatimRecordMetadata(value, key, path)) {
                            throw unsupported("computed record metadata");
                        }
                    }
                    default -> eval(property.getValue(), path, fn);
                }
            }
            return new DeferredReturn(false, oldImage, newImage);
        }
        var evaluated = eval(expr, path, fn);
        if (evaluated instanceof RecordRef) {
            return new DeferredReturn(true, null, null);
        }
        if (evaluated instanceof RecordCopyRef copyRef && copyRef.validMetadata) {
            return new DeferredReturn(false,
                    copyRef.before == null ? NULL_VAL : copyRef.before,
                    copyRef.after == null ? NULL_VAL : copyRef.after);
        }
        throw unsupported("unsupported returned or emitted record");
    }

    private void emitDeferred(DeferredReturn deferred, Path path) {
        if (deferred.recordRef()) {
            before.add(path.before);
            after.add(path.after);
        } else {
            before.add(toImageShape(deferred.before(), path));
            after.add(toImageShape(deferred.after(), path));
        }
        path.minEmissions++;
        path.maxEmissions++;
    }

    private void emit(Expression expr, Path path, Function fn) {
        emitDeferred(captureEmit(expr, path, fn), path);
    }

    private boolean isVerbatimRecordMetadata(Expression expr, String key, Path path) {
        if (expr instanceof AccessNode access && !access.isOptional() && !access.isOptionalChain()
                && key.equals(access.getProperty()) && access.getBase() instanceof IdentNode id
                && path.bindings.get(id.getName()) instanceof RecordRef) {
            return true;
        }
        return "op".equals(key) && expr instanceof LiteralNode<?> lit && lit.isString()
                && event.op().equals(lit.getString());
    }

    private Shape toImageShape(Binding binding, Path path) {
        if (binding == null || isDefinitelyNullOrUndefined(binding, path)) return null;
        if (binding instanceof ImageRef img) return path.image(img.image());
        if (binding instanceof ObjectShapeRef objRef) {
            var aliases = new HashMap<String, Binding>(objRef.shape.aliases);
            for (var entry : objRef.refProps.entrySet()) {
                if (containsEventAlias(entry.getValue())) {
                    throw unsupported("storing event or image reference inside a row image");
                }
                if (containsNestedAlias(entry.getValue())) {
                    aliases.put(entry.getKey(), entry.getValue());
                }
            }
            return new Shape(objRef.shape.base, new LinkedHashMap<>(objRef.shape.overlay), aliases, objRef.shape.open);
        }
        throw unsupported("constructed image must be an object");
    }

    private Binding evalObjectLiteral(ObjectNode object, Path path, Function fn) {
        for (var property : object.getElements()) {
            if (isSpreadProperty(property)) {
                var target = unwrap(spreadTarget(property));
                if (target instanceof IdentNode id && (path.bindings.get(id.getName()) instanceof RecordRef
                        || path.bindings.get(id.getName()) instanceof RecordCopyRef)) {
                    return evalRecordCopyLiteral(object, path, fn);
                }
            }
        }
        return objectFields(object, path, fn);
    }

    private RecordCopyRef evalRecordCopyLiteral(ObjectNode record, Path path, Function fn) {
        Binding oldImage = NULL_VAL;
        Binding newImage = NULL_VAL;
        boolean validMeta = true;
        for (var property : record.getElements()) {
            if (isSpreadProperty(property)) {
                var spreadVal = eval(spreadTarget(property), path, fn);
                if (spreadVal instanceof RecordRef) {
                    oldImage = new ImageRef("before");
                    newImage = new ImageRef("after");
                } else if (spreadVal instanceof RecordCopyRef copyRef) {
                    oldImage = copyRef.before == null ? NULL_VAL : copyRef.before;
                    newImage = copyRef.after == null ? NULL_VAL : copyRef.after;
                    validMeta &= copyRef.validMetadata;
                } else {
                    validMeta = false;
                }
                continue;
            }
            if (property.isAccessor() || property.isProto()) {
                throw unsupported("accessor or __proto__ property");
            }
            if (property.isComputed()) {
                eval(property.getKey(), path, fn);
                eval(property.getValue(), path, fn);
                validMeta = false;
                continue;
            }
            String key = propertyName(property);
            switch (key) {
                case "before" -> oldImage = eval(property.getValue(), path, fn);
                case "after" -> newImage = eval(property.getValue(), path, fn);
                case "op", "src", "ts", "schema" -> {
                    var value = unwrap(property.getValue());
                    if (!nullLiteral(value) && !isVerbatimRecordMetadata(value, key, path)) {
                        validMeta = false;
                    }
                }
                default -> eval(property.getValue(), path, fn);
            }
        }
        return new RecordCopyRef(oldImage, newImage, validMeta, false);
    }

    private ObjectShapeRef objectFields(ObjectNode object, Path path, Function fn) {
        var result = new Shape(Map.of(), new LinkedHashMap<>(), new HashMap<>(), false);
        var refProps = new HashMap<String, Binding>();
        for (var property : object.getElements()) {
            if (isSpreadProperty(property)) {
                var spreadVal = eval(spreadTarget(property), path, fn);
                if (spreadVal instanceof ImageRef img) {
                    var src = path.image(img.image());
                    if (src != null) {
                        if (src.open) result.dropRetainedAndOpen();
                        materialize(src).forEach((k, v) -> mergeFieldIntoShape(result, k, v, true));
                        src.aliases.forEach((k, v) -> {
                            result.aliases.put(k, v);
                            refProps.put(k, v);
                        });
                    }
                } else if (spreadVal instanceof ObjectShapeRef objRef) {
                    if (objRef.shape.open) result.dropRetainedAndOpen();
                    materialize(objRef.shape).forEach((k, v) -> mergeFieldIntoShape(result, k, v, true));
                    // Shallow spread preserves nested reference identity as in JavaScript.
                    refProps.putAll(objRef.refProps);
                } else if (spreadVal instanceof ValueRef vr && vr.nullOrUndefined()) {
                    // Spreading null or undefined is a no-op in JS object literals.
                } else {
                    result.dropRetainedAndOpen();
                    if (isTrackedPropValue(spreadVal)) refProps.put("*", AMBIGUOUS_REF);
                }
                continue;
            }
            if (property.isAccessor() || property.isProto()) {
                throw unsupported("accessor or __proto__ property");
            }
            if (property.isComputed()) {
                var keyVal = eval(property.getKey(), path, fn);
                var valBinding = eval(property.getValue(), path, fn);
                var val = toAssignedField(valBinding, path);
                if (keyVal instanceof ValueRef kv && kv.stringValue() != null) {
                    if (COERCION_HOOKS.contains(kv.stringValue()) && isCoercionRisk(valBinding)) {
                        throw unsupported("custom coercion method on object: " + kv.stringValue());
                    }
                    result.put(kv.stringValue(), val);
                    if (isTrackedPropValue(valBinding)) refProps.put(kv.stringValue(), valBinding);
                    else refProps.remove(kv.stringValue());
                } else {
                    if (isCoercionRisk(valBinding)) throw unsupported("dynamic function or ambiguous property on object");
                    result.dropRetainedAndOpen();
                    if (isTrackedPropValue(valBinding)) refProps.put("*", AMBIGUOUS_REF);
                }
                continue;
            }
            String key = propertyName(property);
            var valBinding = eval(property.getValue(), path, fn);
            if (COERCION_HOOKS.contains(key) && isCoercionRisk(valBinding)) {
                throw unsupported("custom coercion method on object: " + key);
            }
            result.put(key, toAssignedField(valBinding, path));
            if (isTrackedPropValue(valBinding)) refProps.put(key, valBinding);
            else refProps.remove(key);
        }
        return new ObjectShapeRef(result, refProps, false);
    }

    private static boolean isSpreadProperty(PropertyNode property) {
        return property.isRest()
                || (property.getKey() instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_OBJECT))
                || (property.getKey() == null && property.getValue() instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_OBJECT));
    }

    private static Expression spreadTarget(PropertyNode property) {
        var expr = property.getKey() != null ? property.getKey() : property.getValue();
        return expr instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_OBJECT) ? u.getExpression() : expr;
    }

    private static String propertyName(PropertyNode property) {
        if (property.isComputed() || property.isAccessor() || property.isRest() || property.isProto()
                || property.getKeyName() == null) {
            throw unsupported("computed, spread or accessor property");
        }
        return property.getKeyName();
    }

    private static Expression unwrap(Expression expr) {
        while (expr instanceof JoinPredecessorExpression wrapped) expr = wrapped.getExpression();
        return expr;
    }

    private static boolean nullLiteral(Expression expr) {
        return expr instanceof LiteralNode<?> literal && !literal.isArray() && literal.getValue() == null;
    }

    private boolean undefinedIdent(Expression expr, Path path, Function fn) {
        return expr instanceof IdentNode id && "undefined".equals(id.getName()) && !isShadowed("undefined", path, fn);
    }

    private final class Summary {
        Shape merged;
        boolean absent;

        void add(Shape next) {
            if (next == null) { absent = true; return; }
            if (merged == null) { merged = copy(next); return; }
            merged = joinShape(merged, next, new HashMap<>());
        }

        Image result() { return merged == null ? null : new Image(materialize(merged), absent, merged.open); }
    }
}
