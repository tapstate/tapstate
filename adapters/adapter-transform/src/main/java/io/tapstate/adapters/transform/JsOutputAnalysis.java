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
    private static final int MAX_FOLDED_STRING_LENGTH = 256;
    private static final int MAX_EXACT_ARRAY_ELEMENTS = 64;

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
    private static final String M_FLAT_MAP = "flatMap";
    private static final String M_TO_SORTED = "toSorted";
    private static final String M_FIND_LAST = "findLast";
    private static final String M_VALUE_OF = "valueOf";
    private static final String M_REDUCE = "reduce";
    private static final String M_REDUCE_RIGHT = "reduceRight";
    private static final String M_FOR_EACH = "forEach";
    private static final String M_SPLICE = "splice";
    private static final String M_UNSHIFT = "unshift";
    private static final String M_CONCAT = "concat";
    private static final String JS_STRING = "String";
    private static final String JS_NUMBER = "Number";
    private static final String JS_BOOLEAN = "Boolean";
    private static final String JS_IS_NAN = "isNaN";
    private static final String JS_IS_FINITE = "isFinite";
    private static final String FIN_PREFIX = ":fin:";
    private static final String ITER_PREFIX = ":iter:";
    private static final String ARR_PREFIX = ":arr:";

    private static final Set<String> PURE_ARRAY_METHODS = Set.of(
            "split", "map", "filter", "flat", M_FLAT_MAP, "toReversed", M_TO_SORTED, "toSpliced"
    );
    private static final Set<String> PURE_UNKNOWN_METHODS = Set.of(
            "find", M_FIND_LAST, M_REDUCE, M_REDUCE_RIGHT, "match", "exec", M_VALUE_OF, M_FOR_EACH
    );
    private static final Set<String> MUTATING_ARRAY_METHODS = Set.of(
            "push", "pop", "shift", M_UNSHIFT, M_SPLICE, "sort", "reverse", "fill", "copyWithin"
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
            "map", "filter", M_FOR_EACH, "find", M_FIND_LAST, "findIndex", "findLastIndex",
            "some", "every", M_FLAT_MAP, M_REDUCE, M_REDUCE_RIGHT, "sort", M_TO_SORTED
    );
    private static final String IMAGE_BEFORE = "before";
    private static final String IMAGE_AFTER = "after";
    private static final String LENGTH = "length";
    private static final String UNDEFINED = "undefined";
    private static final String ERR_TOO_MANY_PATHS = "too many JavaScript model paths";
    private static final String ERR_EVENT_ALIAS_IN_IMAGE = "storing event or image reference inside a row image";
    private static final String ERR_COERCION_HOOK = "custom coercion method on object: ";
    private static final String ERR_UNRESOLVED_CALL = "unresolved call or expression effects";
    private static final String ERR_TRY_CATCH_PATHS = "too many JavaScript model paths in try/catch";
    private static final Set<String> RECORD_META_KEYS = Set.of("op", "src", "ts", "schema");
    private static final Set<TokenType> UNARY_NUMERIC_OPS = Set.of(TokenType.ADD, TokenType.SUB, TokenType.BIT_NOT);
    private static final Set<TokenType> INC_DEC_OPS = Set.of(
            TokenType.INCPREFIX, TokenType.INCPOSTFIX, TokenType.DECPREFIX, TokenType.DECPOSTFIX
    );
    private static final Set<TokenType> COMMA_OPS = Set.of(TokenType.COMMARIGHT, TokenType.COMMALEFT);
    private static final Set<TokenType> ASSIGN_PLAIN_OPS = Set.of(TokenType.ASSIGN, TokenType.ASSIGN_INIT);
    private static final Set<TokenType> LOGICAL_ASSIGN_OPS = Set.of(
            TokenType.ASSIGN_AND, TokenType.ASSIGN_OR, TokenType.ASSIGN_NULLCOAL
    );
    private static final Set<TokenType> EQUALITY_OPS = Set.of(
            TokenType.EQ_STRICT, TokenType.NE_STRICT, TokenType.EQ, TokenType.NE
    );
    private static final Set<TokenType> RELATIONAL_OPS = Set.of(
            TokenType.LT, TokenType.LE, TokenType.GT, TokenType.GE, TokenType.IN, TokenType.INSTANCEOF
    );
    private static final Set<TokenType> BINARY_NUMERIC_OPS = Set.of(
            TokenType.SUB, TokenType.MUL, TokenType.DIV, TokenType.MOD, TokenType.EXP,
            TokenType.BIT_AND, TokenType.BIT_OR, TokenType.BIT_XOR, TokenType.SHL, TokenType.SAR, TokenType.SHR
    );
    private static final Set<TokenType> SPREAD_ELEMENT_OPS = Set.of(TokenType.SPREAD_ARRAY, TokenType.SPREAD_OBJECT);
    private static final Set<String> BUILTIN_CONSTRUCTORS = Set.of(
            "Object", "Array", "Date", "RegExp", "Error", "Map", "Set", JS_STRING, JS_NUMBER, JS_BOOLEAN
    );
    private static final Set<String> ALLOWED_NEW_CONSTRUCTORS = Set.of(
            "Date", "RegExp", "Error", "TypeError", "RangeError"
    );
    private static final Set<String> NUMBER_BOOL_METHODS = Set.of(
            JS_IS_NAN, JS_IS_FINITE, "isInteger", "isSafeInteger"
    );
    private static final Set<String> NUMBER_PARSE_METHODS = Set.of("parseInt", "parseFloat");
    private static final Set<String> BUILTIN_GLOBALS = buildBuiltinGlobals();

    private static Set<String> buildBuiltinGlobals() {
        var globals = new HashSet<String>(BUILTIN_CONSTRUCTORS);
        globals.addAll(ALLOWED_NEW_CONSTRUCTORS);
        globals.addAll(NUMBER_PARSE_METHODS);
        globals.addAll(Set.of(
                UNDEFINED, "NaN", "Infinity", "Math", "JSON", JS_IS_NAN, JS_IS_FINITE,
                "encodeURIComponent", "decodeURIComponent", "encodeURI", "decodeURI"
        ));
        return Set.copyOf(globals);
    }
    private static final Set<String> DATE_PARSE_METHODS = Set.of("parse", "UTC");
    private static final Set<String> SPREAD_RECEIVER_METHODS = Set.of("push", M_UNSHIFT, M_CONCAT);
    private static final Set<String> MUTATING_INSERT_METHODS = Set.of("push", M_UNSHIFT, "fill", M_SPLICE);
    private static final Set<TapstateType> CONTAINER_TYPES = Set.of(
            TapstateType.MAP, TapstateType.ARRAY, TapstateType.JSON
    );
    private static final Set<TapstateType> NESTED_READ_TYPES = Set.of(
            TapstateType.MAP, TapstateType.ARRAY, TapstateType.JSON, TapstateType.UNKNOWN
    );
    private static final Set<TapstateType> NESTED_ASSIGN_KEEP_TYPES = Set.of(
            TapstateType.STRING, TapstateType.BOOLEAN, TapstateType.MAP, TapstateType.ARRAY, TapstateType.JSON
    );
    private static final Set<TapstateType> LENGTH_VALUE_TYPES = Set.of(TapstateType.STRING, TapstateType.ARRAY);
    private static final Set<TapstateType> NON_ITERABLE_TYPES = Set.of(
            TapstateType.INT64, TapstateType.DOUBLE, TapstateType.BOOLEAN
    );
    private static final Set<TapstateType> CONCAT_SPREADABLE_TYPES = Set.of(
            TapstateType.ARRAY, TapstateType.UNKNOWN, TapstateType.JSON
    );

    private static final Set<String> OPTIONAL_CALLBACK_ARG_METHODS = Set.of("sort", M_TO_SORTED);
    private static final Set<String> REPLACER_CALLBACK_METHODS = Set.of("replace", "replaceAll");
    private static final Set<String> COERCION_HOOKS = Set.of(
            "toString", M_VALUE_OF, "toJSON", "toLocaleString"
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
                helpers.put(entry.getKey(), new FunctionRef(entry.getValue(), Function.of(entry.getValue(), false, true), true, -1, -1, true));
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

    private record LexicalScope(int id, int activationId, Set<String> declaredNames, boolean isolated) {}

    private static final class CatchScope {
        final int startScopeId;
        final int finallyDepth;
        final List<Path> entries = new ArrayList<>();
        final List<Integer> floors = new ArrayList<>();

        CatchScope(int startScopeId, int finallyDepth, Path initial) {
            this.startScopeId = startScopeId;
            this.finallyDepth = finallyDepth;
            this.entries.add(initial);
            this.floors.add(0);
        }

        int currentFloor() {
            return floors.getLast();
        }
    }

    private final Event event;
    private final Map<String, FunctionRef> helpers;
    private Map<String, Binding> topLevelBindings = Map.of();
    private Set<String> topLevelImmutableNames = Set.of();
    private final List<LexicalScope> scopeStack = new ArrayList<>();
    private final List<CatchScope> catchScopes = new ArrayList<>();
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
        return joinShape(left, right, memo, null, null);
    }

    private Shape joinShape(Shape left, Shape right, Map<IdentityPair, Binding> memo,
            IdentityHashMap<Binding, Binding> leftPaired, IdentityHashMap<Binding, Binding> rightPaired) {
        if (left == null && right == null) return null;
        if (left == null) return copy(right);
        if (right == null) return copy(left);
        var joinedAliases = new HashMap<String, Binding>();
        var aliasKeys = new HashSet<>(left.aliases.keySet());
        aliasKeys.addAll(right.aliases.keySet());
        for (var key : aliasKeys) {
            var lAlias = left.aliases.get(key);
            var rAlias = right.aliases.get(key);
            if (lAlias == null) joinedAliases.put(key, joinBinding(UNKNOWN_VAL, rAlias, memo, leftPaired, rightPaired));
            else if (rAlias == null) joinedAliases.put(key, joinBinding(lAlias, UNKNOWN_VAL, memo, leftPaired, rightPaired));
            else joinedAliases.put(key, joinBinding(lAlias, rAlias, memo, leftPaired, rightPaired));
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

    private sealed interface Binding {
        default boolean alwaysTruthy() { return true; }
        default boolean isEventAlias() { return false; }
        default boolean isLiveAlias() { return isEventAlias(); }
    }
    private record RecordRef() implements Binding {
        @Override public boolean isEventAlias() { return true; }
    }
    private record ContextRef() implements Binding {
        @Override public boolean isEventAlias() { return true; }
    }
    private record ImageRef(String image, boolean maybeUndefined) implements Binding {
        ImageRef(String image) { this(image, false); }
        @Override public boolean alwaysTruthy() { return false; }
        @Override public boolean isEventAlias() { return true; }
    }
    private record NestedFieldRef(String image, String rootField, boolean root, boolean nonNull,
            TapstateType rootType) implements Binding {
        @Override public boolean alwaysTruthy() { return false; }
        @Override public boolean isLiveAlias() { return true; }
    }
    private record FunctionRef(FunctionNode node, Function meta, boolean topLevel,
            int declScopeId, int declActivationId, boolean pureTopLevelCapture) implements Binding {
        @Override public boolean isLiveAlias() { return true; }
    }
    private record AmbiguousRef() implements Binding {
        @Override public boolean alwaysTruthy() { return false; }
        @Override public boolean isEventAlias() { return true; }
    }
    private record ValueRef(Field field, String stringValue, Boolean boolValue, Double numberValue,
            NullKind nullKind) implements Binding {
        boolean nullOrUndefined() { return nullKind != NullKind.NONE; }
        @Override public boolean alwaysTruthy() { return false; }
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

        @Override public boolean isEventAlias() { return true; }
    }

    /** Fresh local array that tracks element references and optional exact positional elements. */
    private static final class FreshArrayRef implements Binding {
        Binding elementAlias;
        boolean frozen;
        boolean definitelyEmpty;
        List<Binding> elements;

        FreshArrayRef(Binding elementAlias, boolean frozen) {
            this(elementAlias, frozen, false, null);
        }

        FreshArrayRef(Binding elementAlias, boolean frozen, boolean definitelyEmpty) {
            this(elementAlias, frozen, definitelyEmpty, definitelyEmpty ? List.of() : null);
        }

        FreshArrayRef(Binding elementAlias, boolean frozen, boolean definitelyEmpty, List<Binding> elements) {
            this.elementAlias = elementAlias;
            this.frozen = frozen;
            this.definitelyEmpty = definitelyEmpty;
            this.elements = elements;
        }
    }

    /** Internal control-flow signal when all paths of a helper call escape via an explicit throw into an enclosing catch. */
    private static final class HelperThrowSignal extends RuntimeException {
        HelperThrowSignal() {
            super(null, null, false, false);
        }
    }

    @FunctionalInterface
    private interface BindingAction {
        Binding run();
    }

    private static final RecordRef RECORD_REF = new RecordRef();
    private static final ContextRef CONTEXT_REF = new ContextRef();
    private static final AmbiguousRef AMBIGUOUS_REF = new AmbiguousRef();

    private static final class Path {
        Shape before;
        Shape after;
        final Map<String, Binding> bindings = new HashMap<>();
        final Set<Slot> mutatedNestedSlots = new HashSet<>();
        boolean ended;
        boolean broken;
        boolean continued;
        boolean thrown;
        Truth filterVerdict = Truth.UNKNOWN;
        Binding returnValue;
        Binding deferredReturn;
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
                case IMAGE_BEFORE -> before;
                case IMAGE_AFTER -> after;
                default -> throw unsupported("unsupported event member");
            };
        }

        void setImage(String name, Shape value) {
            switch (name) {
                case IMAGE_BEFORE -> before = value;
                case IMAGE_AFTER -> after = value;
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
            if (arr.elements != null) arr.elements.forEach(v -> freezeBinding(v, seen));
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
            var copied = new FreshArrayRef(null, false, ref.definitelyEmpty, null);
            memo.put(ref, copied);
            copied.elementAlias = copyBinding(ref.elementAlias, memo);
            if (ref.elements != null) {
                charge(ref.elements.size());
                var copiedElems = new ArrayList<Binding>(ref.elements.size());
                for (var e : ref.elements) copiedElems.add(copyBinding(e, memo));
                copied.elements = copiedElems;
            }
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
        next.mutatedNestedSlots.addAll(path.mutatedNestedSlots);
        next.ended = path.ended;
        next.broken = path.broken;
        next.continued = path.continued;
        next.thrown = path.thrown;
        next.filterVerdict = path.filterVerdict;
        next.returnValue = copyBinding(path.returnValue, memo);
        next.deferredReturn = copyBinding(path.deferredReturn, memo);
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
        if ((a.deferredReturn == null) != (b.deferredReturn == null)) return false;
        var seen = new HashSet<IdentityPair>();
        var leftToRight = new IdentityHashMap<Binding, Binding>();
        var rightToLeft = new IdentityHashMap<Binding, Binding>();
        if (!bindingsMergeCompatible(a.deferredReturn, b.deferredReturn, seen, leftToRight, rightToLeft)) {
            return false;
        }
        if (!shapeAliasesCompatible(a.before, b.before, seen, leftToRight, rightToLeft)
                || !shapeAliasesCompatible(a.after, b.after, seen, leftToRight, rightToLeft)) {
            return false;
        }
        // Keep distinct live aliases and distinct mutable-container aliasing topologies separate.
        for (var entry : a.bindings.entrySet()) {
            if (!bindingsMergeCompatible(entry.getValue(), b.bindings.get(entry.getKey()), seen, leftToRight, rightToLeft)) {
                return false;
            }
        }
        for (var entry : b.bindings.entrySet()) {
            if (!a.bindings.containsKey(entry.getKey())
                    && (hasLiveAlias(entry.getValue()) || isMutableContainer(entry.getValue()))) {
                return false;
            }
        }
        return true;
    }

    private static boolean shapeAliasesCompatible(Shape a, Shape b, Set<IdentityPair> seen,
            IdentityHashMap<Binding, Binding> leftToRight, IdentityHashMap<Binding, Binding> rightToLeft) {
        if (a == null || b == null) return true;
        for (var entry : a.aliases.entrySet()) {
            if (!bindingsMergeCompatible(entry.getValue(), b.aliases.get(entry.getKey()), seen, leftToRight, rightToLeft)) {
                return false;
            }
        }
        for (var entry : b.aliases.entrySet()) {
            if (!a.aliases.containsKey(entry.getKey())
                    && (hasLiveAlias(entry.getValue()) || isMutableContainer(entry.getValue()))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isMutableContainer(Binding binding) {
        return (binding instanceof ObjectShapeRef o && !o.frozen)
                || (binding instanceof FreshArrayRef a && !a.frozen)
                || (binding instanceof RecordCopyRef c && !c.frozen);
    }

    private static boolean hasLiveAlias(Binding binding) {
        return anyReachable(binding, Binding::isLiveAlias);
    }

    private static boolean containsEventAlias(Binding binding) {
        return anyReachable(binding, Binding::isEventAlias);
    }

    private static boolean containsNestedAlias(Binding binding) {
        return anyReachable(binding, NestedFieldRef.class::isInstance);
    }

    private static boolean containsCoercionRisk(Binding binding) {
        return anyReachable(binding, JsOutputAnalysis::isCoercionRisk);
    }

    private static boolean isTrackedImageAlias(Binding binding) {
        return containsNestedAlias(binding) || containsCoercionRisk(binding);
    }

    private static void checkCoercionHookWrite(String key, Binding value) {
        if (!isCoercionRisk(value)) return;
        if (key == null) {
            throw unsupported("dynamic function or ambiguous property on object");
        }
        if (COERCION_HOOKS.contains(key)) {
            throw unsupported(ERR_COERCION_HOOK + key);
        }
    }

    private static boolean containsForeignNestedAlias(Binding binding, String image, String rootField) {
        return anyReachable(binding, b -> b instanceof NestedFieldRef n
                && (!n.image().equals(image) || !n.rootField().equals(rootField)));
    }

    private static boolean anyReachable(Binding binding, java.util.function.Predicate<Binding> match) {
        return anyReachable(binding, match, new IdentityHashMap<>());
    }

    private static boolean anyReachable(Binding binding, java.util.function.Predicate<Binding> match,
            IdentityHashMap<Binding, Boolean> seen) {
        if (binding == null || seen.put(binding, Boolean.TRUE) != null) return false;
        if (match.test(binding)) return true;
        if (binding instanceof ObjectShapeRef obj) {
            for (var v : obj.refProps.values()) {
                if (anyReachable(v, match, seen)) return true;
            }
            for (var v : obj.shape.aliases.values()) {
                if (anyReachable(v, match, seen)) return true;
            }
            return false;
        }
        if (binding instanceof RecordCopyRef copy) {
            return anyReachable(copy.before, match, seen) || anyReachable(copy.after, match, seen);
        }
        if (binding instanceof FreshArrayRef arr) {
            if (anyReachable(arr.elementAlias, match, seen)) return true;
            if (arr.elements != null) {
                for (var e : arr.elements) {
                    if (anyReachable(e, match, seen)) return true;
                }
            }
            return false;
        }
        return false;
    }

    private static boolean bindingsMergeCompatible(Binding left, Binding right, Set<IdentityPair> seen,
            IdentityHashMap<Binding, Binding> leftToRight, IdentityHashMap<Binding, Binding> rightToLeft) {
        if (left == right) {
            if (isMutableContainer(left)) {
                Binding prevR = leftToRight.putIfAbsent(left, right);
                if (prevR != null && prevR != right) return false;
                Binding prevL = rightToLeft.putIfAbsent(right, left);
                return prevL == null || prevL == left;
            }
            return true;
        }
        if (isMutableContainer(left) || isMutableContainer(right)) {
            if (left == null || right == null || left.getClass() != right.getClass()) return false;
            Binding prevR = leftToRight.putIfAbsent(left, right);
            if (prevR != null && prevR != right) return false;
            Binding prevL = rightToLeft.putIfAbsent(right, left);
            if (prevL != null && prevL != left) return false;
        }
        if (left == null || right == null) {
            return !hasLiveAlias(left == null ? right : left);
        }
        var pair = new IdentityPair(left, right);
        if (!seen.add(pair)) return true;
        if (left instanceof ObjectShapeRef a && right instanceof ObjectShapeRef b) {
            if (a.frozen != b.frozen || !shapeAliasesCompatible(a.shape, b.shape, seen, leftToRight, rightToLeft)) {
                return false;
            }
            for (var e : a.refProps.entrySet()) {
                if (!bindingsMergeCompatible(e.getValue(), b.refProps.get(e.getKey()), seen, leftToRight, rightToLeft)) {
                    return false;
                }
            }
            for (var e : b.refProps.entrySet()) {
                if (!a.refProps.containsKey(e.getKey())
                        && (hasLiveAlias(e.getValue()) || isMutableContainer(e.getValue()))) {
                    return false;
                }
            }
            return true;
        }
        if (left instanceof FreshArrayRef a && right instanceof FreshArrayRef b) {
            return a.frozen == b.frozen
                    && bindingsMergeCompatible(a.elementAlias, b.elementAlias, seen, leftToRight, rightToLeft)
                    && arrayElementsMergeCompatible(a.elements, b.elements, seen, leftToRight, rightToLeft);
        }
        if (left instanceof RecordCopyRef a && right instanceof RecordCopyRef b) {
            return a.frozen == b.frozen && a.validMetadata == b.validMetadata
                    && bindingsMergeCompatible(a.before, b.before, seen, leftToRight, rightToLeft)
                    && bindingsMergeCompatible(a.after, b.after, seen, leftToRight, rightToLeft);
        }
        if (left instanceof ImageRef a && right instanceof ImageRef b && a.image().equals(b.image())) {
            return true;
        }
        if (hasLiveAlias(left) || hasLiveAlias(right)) {
            return left.equals(right);
        }
        return true;
    }

    private static boolean arrayElementsMergeCompatible(List<Binding> a, List<Binding> b, Set<IdentityPair> seen,
            IdentityHashMap<Binding, Binding> leftToRight, IdentityHashMap<Binding, Binding> rightToLeft) {
        if (a != null && b != null && a.size() == b.size()) {
            for (int i = 0; i < a.size(); i++) {
                if (!bindingsMergeCompatible(a.get(i), b.get(i), seen, leftToRight, rightToLeft)) return false;
            }
        }
        return true;
    }

    private void mergeInto(Path target, Path other) {
        charge(1 + target.bindings.size());
        var memo = new HashMap<IdentityPair, Binding>();
        var leftPaired = new IdentityHashMap<Binding, Binding>();
        var rightPaired = new IdentityHashMap<Binding, Binding>();
        target.before = joinShape(target.before, other.before, memo, leftPaired, rightPaired);
        target.after = joinShape(target.after, other.after, memo, leftPaired, rightPaired);
        target.mutatedNestedSlots.addAll(other.mutatedNestedSlots);
        target.minEmissions = Math.min(target.minEmissions, other.minEmissions);
        target.maxEmissions = Math.max(target.maxEmissions, other.maxEmissions);
        target.returnValue = joinBinding(target.returnValue, other.returnValue, memo, leftPaired, rightPaired);
        target.deferredReturn = joinBinding(target.deferredReturn, other.deferredReturn, memo, leftPaired, rightPaired);
        var keys = new LinkedHashSet<>(target.bindings.keySet());
        keys.addAll(other.bindings.keySet());
        // Merge regular bindings before expression-result (:v:) and callback-return (:cb:...:ret) keys.
        var deferredKeys = new ArrayList<String>();
        for (var key : keys) {
            if (key.startsWith(":v:") || isCallbackReturnKey(key)) {
                deferredKeys.add(key);
            } else {
                mergeBindingEntry(target, other, key, memo, leftPaired, rightPaired);
            }
        }
        for (var key : deferredKeys) {
            mergeBindingEntry(target, other, key, memo, leftPaired, rightPaired);
        }
    }

    private static boolean isCallbackReturnKey(String key) {
        return key.startsWith(":cb:") && key.endsWith(":ret");
    }

    private void mergeBindingEntry(Path target, Path other, String key, Map<IdentityPair, Binding> memo,
            IdentityHashMap<Binding, Binding> leftPaired, IdentityHashMap<Binding, Binding> rightPaired) {
        var left = target.bindings.get(key);
        var right = other.bindings.get(key);
        if (left == right) {
            if (isMutableContainer(left)) {
                if ((leftPaired.containsKey(left) && leftPaired.get(left) != right)
                        || (rightPaired.containsKey(right) && rightPaired.get(right) != left)) {
                    target.bindings.put(key, AMBIGUOUS_REF);
                } else {
                    leftPaired.put(left, right);
                    rightPaired.put(right, left);
                }
            }
            return;
        }
        if (left == null || right == null) {
            var present = left != null ? left : right;
            if (isCallbackReturnKey(key)) {
                var paired = left != null ? leftPaired : rightPaired;
                if (isMutableContainer(present) && paired.containsKey(present)) {
                    var pair = left != null
                            ? new IdentityPair(present, paired.get(present))
                            : new IdentityPair(paired.get(present), present);
                    target.bindings.put(key, memo.getOrDefault(pair, AMBIGUOUS_REF));
                } else if (isMutableContainer(present) && anyReachable(present, paired::containsKey)) {
                    target.bindings.put(key, AMBIGUOUS_REF);
                } else {
                    target.bindings.put(key, present);
                }
                return;
            }
            boolean aliasedContainer = isMutableContainer(present)
                    && (left != null ? leftPaired.containsKey(present) : rightPaired.containsKey(present));
            if (aliasedContainer) {
                target.bindings.put(key, AMBIGUOUS_REF);
            } else {
                target.bindings.put(key, hasLiveAlias(present)
                        ? joinBinding(present, UNDEFINED_VAL, memo, leftPaired, rightPaired) : UNKNOWN_VAL);
            }
        } else {
            target.bindings.put(key, joinBinding(left, right, memo, leftPaired, rightPaired));
        }
    }

    private Binding joinArrayElement(Binding prev, Binding next) {
        if (prev == null) return next;
        if (prev == next) return prev;
        if (isMutableContainer(prev) || isMutableContainer(next)) {
            return AMBIGUOUS_REF;
        }
        return joinBinding(prev, next);
    }

    private Binding joinBinding(Binding left, Binding right) {
        return joinBinding(left, right, new HashMap<>(), null, null);
    }

    private Binding joinBinding(Binding left, Binding right, Map<IdentityPair, Binding> memo,
            IdentityHashMap<Binding, Binding> leftPaired, IdentityHashMap<Binding, Binding> rightPaired) {
        if (left == null) return right;
        if (right == null) return left;
        if (left == right) return left;
        var pair = new IdentityPair(left, right);
        Binding cached = memo.get(pair);
        if (cached != null) return cached;
        if (leftPaired != null && rightPaired != null) {
            if (isMutableContainer(left) && isMutableContainer(right) && left.getClass() == right.getClass()) {
                Binding prevR = leftPaired.get(left);
                Binding prevL = rightPaired.get(right);
                if ((prevR != null && prevR != right) || (prevL != null && prevL != left)) {
                    return AMBIGUOUS_REF;
                }
                leftPaired.put(left, right);
                rightPaired.put(right, left);
            } else if ((isMutableContainer(left) && leftPaired.containsKey(left))
                    || (isMutableContainer(right) && rightPaired.containsKey(right))) {
                return AMBIGUOUS_REF;
            }
        }
        if (left instanceof ObjectShapeRef a && right instanceof ObjectShapeRef b) {
            var joinedRefs = new HashMap<String, Binding>();
            var placeholder = new ObjectShapeRef(null, joinedRefs, a.frozen && b.frozen);
            memo.put(pair, placeholder);
            placeholder.shape = joinShape(a.shape, b.shape, memo, leftPaired, rightPaired);
            var refKeys = new HashSet<>(a.refProps.keySet());
            refKeys.addAll(b.refProps.keySet());
            for (var key : refKeys) {
                var lRef = a.refProps.getOrDefault(key, a.shape.get(key) == null ? UNDEFINED_VAL : UNKNOWN_VAL);
                var rRef = b.refProps.getOrDefault(key, b.shape.get(key) == null ? UNDEFINED_VAL : UNKNOWN_VAL);
                var joined = joinBinding(lRef, rRef, memo, leftPaired, rightPaired);
                if (isTrackedPropValue(joined)) joinedRefs.put(key, joined);
            }
            return placeholder;
        }
        if (left instanceof FreshArrayRef a && right instanceof FreshArrayRef b) {
            var joined = new FreshArrayRef(null, a.frozen && b.frozen, a.definitelyEmpty && b.definitelyEmpty, null);
            memo.put(pair, joined);
            if (a.elementAlias == null && b.elementAlias == null) {
                joined.elementAlias = null;
            } else {
                joined.elementAlias = joinBinding(
                        a.elementAlias == null ? UNDEFINED_VAL : a.elementAlias,
                        b.elementAlias == null ? UNDEFINED_VAL : b.elementAlias,
                        memo, leftPaired, rightPaired);
            }
            if (a.elements != null && b.elements != null && a.elements.size() == b.elements.size()) {
                charge(a.elements.size());
                var joinedElems = new ArrayList<Binding>(a.elements.size());
                for (int i = 0; i < a.elements.size(); i++) {
                    joinedElems.add(joinBinding(a.elements.get(i), b.elements.get(i), memo, leftPaired, rightPaired));
                }
                joined.elements = joinedElems;
            }
            return joined;
        }
        if (left instanceof RecordCopyRef a && right instanceof RecordCopyRef b) {
            var joined = new RecordCopyRef(null, null, a.validMetadata && b.validMetadata, a.frozen && b.frozen);
            memo.put(pair, joined);
            joined.before = joinBinding(a.before, b.before, memo, leftPaired, rightPaired);
            joined.after = joinBinding(a.after, b.after, memo, leftPaired, rightPaired);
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
        if (left instanceof ImageRef a && right instanceof ImageRef b && a.image().equals(b.image())) {
            return new ImageRef(a.image(), a.maybeUndefined() || b.maybeUndefined());
        }
        if (left instanceof ImageRef img && isDefinitelyUndefined(right)) {
            return new ImageRef(img.image(), true);
        }
        if (right instanceof ImageRef img && isDefinitelyUndefined(left)) {
            return new ImageRef(img.image(), true);
        }
        if (left instanceof NestedFieldRef a && right instanceof NestedFieldRef b
                && a.image().equals(b.image()) && a.rootField().equals(b.rootField())) {
            boolean root = a.root() && b.root();
            TapstateType rootType = root && a.rootType() == b.rootType() ? a.rootType() : TapstateType.UNKNOWN;
            return new NestedFieldRef(a.image(), a.rootField(), root, a.nonNull() && b.nonNull(), rootType);
        }
        if (left instanceof NestedFieldRef a && !hasLiveAlias(right)) {
            return joinNestedWithPure(a, right);
        }
        if (right instanceof NestedFieldRef b && !hasLiveAlias(left)) {
            return joinNestedWithPure(b, left);
        }
        if (hasLiveAlias(left) || hasLiveAlias(right)) {
            return AMBIGUOUS_REF;
        }
        var lf = pureFieldOf(left);
        var rf = pureFieldOf(right);
        return new ValueRef(join(lf, rf, false), null, null, null, NullKind.NONE);
    }

    private static NestedFieldRef joinNestedWithPure(NestedFieldRef nested, Binding pure) {
        boolean pureNonNull = !(pure instanceof ValueRef vr)
                || (!vr.nullOrUndefined() && vr.field().nulls() == Nulls.NON_NULL);
        return new NestedFieldRef(nested.image(), nested.rootField(), false, nested.nonNull() && pureNonNull,
                TapstateType.UNKNOWN);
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

    /** Returns the canonical JS array index for {@code prop} (0..Integer.MAX_VALUE), or -1 otherwise. */
    private static int parseArrayIndex(String prop) {
        if (!isArrayIndexName(prop) || prop.length() > 10 || (prop.length() > 1 && prop.charAt(0) == '0')) {
            return -1;
        }
        long val = Long.parseLong(prop);
        return val <= Integer.MAX_VALUE ? (int) val : -1;
    }

    private static int arrayIndexOf(Binding keyVal) {
        if (!(keyVal instanceof ValueRef kv)) return -1;
        if (kv.stringValue() != null) return parseArrayIndex(kv.stringValue());
        if (kv.numberValue() != null) {
            double d = kv.numberValue();
            if (Double.isFinite(d) && d == Math.rint(d) && d >= 0 && d <= Integer.MAX_VALUE) {
                return (int) d;
            }
        }
        return -1;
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
            if (a.frozen != b.frozen || a.definitelyEmpty != b.definitelyEmpty
                    || !bindingEquals(a.elementAlias, b.elementAlias, seen)) {
                return false;
            }
            if (a.elements == null || b.elements == null) return a.elements == b.elements;
            if (a.elements.size() != b.elements.size()) return false;
            for (int i = 0; i < a.elements.size(); i++) {
                if (!bindingEquals(a.elements.get(i), b.elements.get(i), seen)) return false;
            }
            return true;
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
                && bindingEquals(a.deferredReturn, b.deferredReturn, seen)
                && shapeEquals(a.before, b.before, seen) && shapeEquals(a.after, b.after, seen)
                && a.mutatedNestedSlots.equals(b.mutatedNestedSlots)
                && bindingMapEquals(a.bindings, b.bindings, seen);
    }

    private boolean pathListEquals(List<Path> a, List<Path> b) {
        if (a.size() != b.size()) return false;
        for (int i = 0; i < a.size(); i++) {
            if (!pathEquals(a.get(i), b.get(i))) return false;
        }
        return true;
    }

    private record Function(String recordParam, String context, boolean filter, boolean helper,
            List<String> params, Set<String> bindings, Map<String, FunctionRef> localFunctions,
            Set<VarNode> annexBDecls, Set<String> freeVars) {
        static Function of(FunctionNode function, boolean filter, boolean helper) {
            var paramNodes = function.getParameters();
            if (!helper && paramNodes.size() > (filter ? 1 : 2)) throw unsupported("extra function parameters");
            var params = new ArrayList<String>(paramNodes.size());
            var names = new HashSet<String>();
            for (var param : paramNodes) {
                if (!names.add(param.getName())) throw unsupported("duplicate parameters");
                params.add(param.getName());
            }
            String recordParam = helper || params.isEmpty() ? null : params.getFirst();
            String context = helper || filter || params.size() < 2 ? null : params.get(1);
            var localFunctions = new LinkedHashMap<String, FunctionRef>();
            var annexBDecls = new HashSet<VarNode>();
            // Collect function-scoped bindings (var, non-block-scoped function declarations, and Annex B.3.3 block
            // function var bindings); block-scoped let/const/catch bindings live in lexical block scopes.
            var paramSet = Set.copyOf(params);
            function.getBody().accept(functionBindingVisitor(function.isStrict(), paramSet, names,
                    localFunctions, annexBDecls));
            var ownBindings = Set.copyOf(names);
            var freeVars = collectFreeVars(function.getBody(), ownBindings);
            return new Function(recordParam, context, filter, helper, List.copyOf(params), ownBindings,
                    Map.copyOf(localFunctions), Set.copyOf(annexBDecls), Set.copyOf(freeVars));
        }

        private static NodeVisitor<LexicalContext> functionBindingVisitor(boolean strict, Set<String> blockedLexical,
                Set<String> names, Map<String, FunctionRef> localFunctions, Set<VarNode> annexBDecls) {
            return new NodeVisitor<>(new LexicalContext()) {
                @Override public boolean enterFunctionNode(FunctionNode nested) {
                    return false;
                }

                @Override public boolean enterBlock(Block block) {
                    var lexical = collectBlockLexicalNonFunctionNames(block.getStatements());
                    if (!lexical.isEmpty()) {
                        var inner = functionBindingVisitor(strict, union(blockedLexical, lexical),
                                names, localFunctions, annexBDecls);
                        for (var stmt : block.getStatements()) stmt.accept(inner);
                        return false;
                    }
                    return true;
                }

                @Override public boolean enterSwitchNode(SwitchNode sw) {
                    var lexical = new HashSet<String>();
                    for (var c : sw.getCases()) {
                        lexical.addAll(collectBlockLexicalNonFunctionNames(c.getStatements()));
                    }
                    var inner = lexical.isEmpty() ? this : functionBindingVisitor(strict,
                            union(blockedLexical, lexical), names, localFunctions, annexBDecls);
                    for (var c : sw.getCases()) {
                        for (var stmt : c.getStatements()) stmt.accept(inner);
                    }
                    return false;
                }

                @Override public boolean enterCatchNode(CatchNode cn) {
                    var excNames = new HashSet<String>();
                    var target = cn.getDestructuringPattern() != null ? cn.getDestructuringPattern() : cn.getException();
                    if (target != null) collectPatternNames(target, excNames);
                    var inner = excNames.isEmpty() ? this : functionBindingVisitor(strict,
                            union(blockedLexical, excNames), names, localFunctions, annexBDecls);
                    if (cn.getBody() != null) cn.getBody().accept(inner);
                    return false;
                }

                @Override public boolean enterForNode(ForNode loop) {
                    if (loop.isForInOrOf() && loop.hasPerIterationScope() && loop.getInit() != null) {
                        var iterNames = new HashSet<String>();
                        collectPatternNames(loop.getInit(), iterNames);
                        if (loop.getBody() != null) {
                            loop.getBody().accept(functionBindingVisitor(strict, union(blockedLexical, iterNames),
                                    names, localFunctions, annexBDecls));
                        }
                        return false;
                    }
                    return true;
                }

                @Override public boolean enterVarNode(VarNode varNode) {
                    if (varNode.isFunctionDeclaration() && varNode.getInit() instanceof FunctionNode nested
                            && nested.hasSimpleParameterList() && !nested.isAsync() && !nested.isGenerator()) {
                        String name = varNode.getName().getName();
                        if (!varNode.isBlockScoped()) {
                            names.add(name);
                            if (localFunctions != null) {
                                localFunctions.put(name, new FunctionRef(nested, Function.of(nested, false, true), false, -1, -1, false));
                            }
                        } else if (!strict && !blockedLexical.contains(name)) {
                            names.add(name);
                            if (annexBDecls != null) annexBDecls.add(varNode);
                        }
                        return false;
                    }
                    if (!varNode.isBlockScoped() && varNode.getName() != null) {
                        names.add(varNode.getName().getName());
                    }
                    return true;
                }
            };
        }

        private static Set<String> collectBlockLexicalNonFunctionNames(List<Statement> statements) {
            var names = new HashSet<String>();
            for (var statement : statements) {
                if (statement instanceof VarNode varNode && varNode.isBlockScoped()
                        && !varNode.isFunctionDeclaration() && varNode.getName() != null) {
                    names.add(varNode.getName().getName());
                }
            }
            return names;
        }

        private static Set<String> collectFreeVars(Block body, Set<String> ownBindings) {
            var free = new HashSet<String>();
            body.accept(freeVarVisitor(ownBindings, free));
            return free;
        }

        private static Set<String> union(Set<String> base, Set<String> extra) {
            var extended = new HashSet<String>(base.size() + extra.size());
            extended.addAll(base);
            extended.addAll(extra);
            return extended;
        }

        private static NodeVisitor<LexicalContext> freeVarVisitor(Set<String> bound, Set<String> free) {
            return new NodeVisitor<>(new LexicalContext()) {
                @Override public boolean enterFunctionNode(FunctionNode nested) {
                    var nestedOwn = new HashSet<String>();
                    for (var p : nested.getParameters()) nestedOwn.add(p.getName());
                    nested.getBody().accept(functionBindingVisitor(nested.isStrict(), Set.copyOf(nestedOwn),
                            nestedOwn, null, null));
                    for (var name : collectFreeVars(nested.getBody(), nestedOwn)) {
                        if (!bound.contains(name)) free.add(name);
                    }
                    return false;
                }

                @Override public boolean enterBlock(Block block) {
                    var scoped = collectBlockScopedNames(block.getStatements());
                    if (!scoped.isEmpty()) {
                        var innerVisitor = freeVarVisitor(union(bound, scoped), free);
                        for (var stmt : block.getStatements()) stmt.accept(innerVisitor);
                        return false;
                    }
                    return true;
                }

                @Override public boolean enterSwitchNode(SwitchNode sw) {
                    if (sw.getExpression() != null) sw.getExpression().accept(this);
                    var scoped = new HashSet<String>();
                    for (var c : sw.getCases()) {
                        scoped.addAll(collectBlockScopedNames(c.getStatements()));
                    }
                    var caseVisitor = scoped.isEmpty() ? this : freeVarVisitor(union(bound, scoped), free);
                    for (var c : sw.getCases()) {
                        if (c.getTest() != null) c.getTest().accept(caseVisitor);
                        for (var stmt : c.getStatements()) stmt.accept(caseVisitor);
                    }
                    return false;
                }

                @Override public boolean enterCatchNode(CatchNode cn) {
                    var excNames = new HashSet<String>();
                    var target = cn.getDestructuringPattern() != null ? cn.getDestructuringPattern() : cn.getException();
                    if (target != null) collectPatternNames(target, excNames);
                    var bodyVisitor = excNames.isEmpty() ? this : freeVarVisitor(union(bound, excNames), free);
                    if (cn.getDestructuringPattern() != null) cn.getDestructuringPattern().accept(bodyVisitor);
                    if (cn.getBody() != null) cn.getBody().accept(bodyVisitor);
                    return false;
                }

                @Override public boolean enterPropertyNode(PropertyNode prop) {
                    if (prop.isComputed() && prop.getKey() != null) prop.getKey().accept(this);
                    if (isSpreadProperty(prop) && spreadTarget(prop) != null) spreadTarget(prop).accept(this);
                    if (prop.getValue() != null) prop.getValue().accept(this);
                    return false;
                }

                @Override public boolean enterVarNode(VarNode varNode) {
                    if (varNode.getInit() != null) varNode.getInit().accept(this);
                    return false;
                }

                @Override public boolean enterForNode(ForNode loop) {
                    if (loop.isForInOrOf() && loop.hasPerIterationScope() && loop.getInit() != null) {
                        if (loop.getModify() != null) loop.getModify().accept(this);
                        var iterNames = new HashSet<String>();
                        collectPatternNames(loop.getInit(), iterNames);
                        var bodyVisitor = freeVarVisitor(union(bound, iterNames), free);
                        loop.getInit().accept(bodyVisitor);
                        loop.getBody().accept(bodyVisitor);
                        return false;
                    }
                    return true;
                }

                @Override public boolean enterIdentNode(IdentNode id) {
                    if (!bound.contains(id.getName())) free.add(id.getName());
                    return false;
                }
            };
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
                    collectPatternNames(elem, names);
                }
            } else if (pattern instanceof UnaryNode u && SPREAD_ELEMENT_OPS.contains(u.tokenType())) {
                collectPatternNames(u.getExpression(), names);
            }
        }
    }

    private Analysis run(JsModelParser.Functions functions, Function process, Function filter) {
        var initial = new Path(initialImage(event.before(), event.beforeOpen()),
                initialImage(event.after(), event.afterOpen()));
        this.topLevelBindings = evalTopLevel(functions.topLevelVars());
        var immutable = new HashSet<String>(topLevelBindings.keySet());
        immutable.addAll(helpers.keySet());
        this.topLevelImmutableNames = Set.copyOf(immutable);
        List<Path> active = List.of(initial);
        boolean canDrop = false;
        if (filter != null) {
            var passing = new ArrayList<Path>();
            int filterScope = pushActivationScope(filter, true);
            try {
                for (var path : active) {
                    initFunctionBindings(path, topLevelBindings, filter);
                }
                for (var path : walkFunctionBody(functions.filter().getBody(), active, filter)) {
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
            } finally {
                popLexicalScope(filterScope);
            }
            active = mergePaths(passing);
        }
        List<Path> finished;
        int processScope = pushActivationScope(process, true);
        try {
            for (var path : active) {
                initFunctionBindings(path, topLevelBindings, process);
            }
            finished = walkFunctionBody(functions.process().getBody(), active, process);
        } finally {
            popLexicalScope(processScope);
        }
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
        var dummyFn = new Function(null, null, false, true, List.of(), Set.of(), Map.of(), Set.of(), Set.of());
        var dummyPath = new Path(null, null);
        dummyPath.bindings.putAll(helpers);
        var published = new HashMap<String, Binding>();
        var immutable = new HashSet<String>(helpers.keySet());
        this.topLevelBindings = published;
        this.topLevelImmutableNames = immutable;
        var seen = new IdentityHashMap<Binding, Boolean>();
        for (var varNode : topLevelVars) {
            applyVar(varNode, dummyPath, dummyFn);
            String name = varNode.getName().getName();
            Binding value = dummyPath.bindings.get(name);
            // Freeze top-level const containers immediately so later initializers, filter, helpers, and events
            // cannot mutate shared state; publish incrementally so helper calls see earlier consts without breaking TDZ.
            freezeBinding(value, seen);
            published.put(name, value);
            immutable.add(name);
        }
        return Map.copyOf(published);
    }

    private int pushActivationScope(Function fn, boolean isolated) {
        int id = nextScopeId++;
        scopeStack.add(new LexicalScope(id, id, fn.bindings(), isolated));
        return id;
    }

    private void pushBlockLexicalScope(int scopeId, Set<String> names) {
        int actId = scopeStack.isEmpty() ? -1 : scopeStack.getLast().activationId();
        scopeStack.add(new LexicalScope(scopeId, actId, names, false));
    }

    private void popLexicalScope(int expectedId) {
        if (!scopeStack.isEmpty() && scopeStack.getLast().id() == expectedId) {
            scopeStack.removeLast();
        }
    }

    private FunctionRef bindNestedFunction(FunctionNode node, Function meta) {
        if (scopeStack.isEmpty()) {
            // Function expressions evaluated directly at top level have no enclosing activation to capture.
            return new FunctionRef(node, meta, true, -1, -1, true);
        }
        int declScopeId = scopeStack.getLast().id();
        int declActId = scopeStack.getLast().activationId();
        boolean pureTopLevel = true;
        for (var freeVar : meta.freeVars()) {
            if (isShadowedInActiveScope(freeVar)
                    || (!BUILTIN_GLOBALS.contains(freeVar) && !topLevelImmutableNames.contains(freeVar))) {
                pureTopLevel = false;
                break;
            }
        }
        return new FunctionRef(node, meta, false, declScopeId, declActId, pureTopLevel);
    }

    private boolean isShadowedInActiveScope(String name) {
        for (int i = scopeStack.size() - 1; i >= 0; i--) {
            var frame = scopeStack.get(i);
            if (frame.declaredNames().contains(name)) return true;
            if (frame.isolated()) break;
        }
        return false;
    }

    private void bindLocalFunctions(Path path, Function fn) {
        fn.localFunctions().forEach((name, ref) -> path.bindings.put(name, bindNestedFunction(ref.node(), ref.meta())));
    }

    private static void hoistFunctionBindings(Path path, Function fn) {
        for (var name : fn.bindings()) {
            path.bindings.put(name, UNDEFINED_VAL);
        }
    }

    private void initFunctionBindings(Path path, Map<String, Binding> topLevel, Function fn) {
        path.bindings.clear();
        path.bindings.putAll(helpers);
        path.bindings.putAll(topLevel);
        hoistFunctionBindings(path, fn);
        bindLocalFunctions(path, fn);
        if (fn.recordParam() != null) path.bindings.put(fn.recordParam(), RECORD_REF);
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

    private List<Path> walk(Block block, List<Path> paths, Function fn) {
        if (block == null) return paths;
        return walkStatements(block.getStatements(), paths, fn, true, false);
    }

    private List<Path> walkFunctionBody(Block body, List<Path> paths, Function fn) {
        if (body == null) return paths;
        return walkStatements(body.getStatements(), paths, fn, true, true);
    }

    private List<Path> walkStatements(List<Statement> statements, List<Path> paths, Function fn, boolean scopedBlock) {
        return walkStatements(statements, paths, fn, scopedBlock, false);
    }

    private List<Path> walkStatements(List<Statement> statements, List<Path> paths, Function fn, boolean scopedBlock,
            boolean functionBody) {
        var blockScopedNames = scopedBlock ? collectBlockScopedNames(statements) : Set.<String>of();
        if (!blockScopedNames.isEmpty()) {
            var blockFunctions = new LinkedHashMap<String, VarNode>();
            collectBlockFunctions(statements, blockFunctions);
            int scopeId = nextScopeId++;
            String prefix = ":s:" + scopeId + ":";
            for (var path : paths) {
                for (var name : blockScopedNames) {
                    if (path.bindings.containsKey(name)) {
                        path.bindings.put(prefix + name, path.bindings.get(name));
                    }
                }
            }
            pushBlockLexicalScope(scopeId, blockScopedNames);
            pushCatchFloor();
            List<Path> out;
            try {
                if (functionBody && !fn.localFunctions().isEmpty()) {
                    for (var path : paths) bindLocalFunctions(path, fn);
                }
                bindBlockFunctions(paths, blockFunctions);
                out = walkStatementList(statements, paths, fn);
            } finally {
                popLexicalScope(scopeId);
            }
            unwindCatchShadow(scopeId, blockScopedNames);
            for (var path : out) {
                popShadowScope(path, scopeId, blockScopedNames);
            }
            var merged = mergePaths(out);
            if (merged.size() > MAX_PATHS) throw limit(ERR_TOO_MANY_PATHS);
            return merged;
        }
        return walkStatementList(statements, paths, fn);
    }

    private static Set<String> collectBlockScopedNames(List<Statement> statements) {
        var names = new LinkedHashSet<String>();
        for (var statement : statements) {
            if (statement instanceof VarNode varNode && varNode.isBlockScoped() && varNode.getName() != null) {
                names.add(varNode.getName().getName());
            }
        }
        return names;
    }

    private static void collectBlockFunctions(List<Statement> statements, Map<String, VarNode> out) {
        for (var statement : statements) {
            if (statement instanceof VarNode varNode && varNode.isFunctionDeclaration()
                    && varNode.isBlockScoped() && varNode.getName() != null) {
                out.put(varNode.getName().getName(), varNode);
            }
        }
    }

    private static FunctionNode validateNestedFunction(VarNode varNode) {
        if (varNode.getInit() instanceof FunctionNode nested && nested.hasSimpleParameterList()
                && !nested.isAsync() && !nested.isGenerator()) {
            return nested;
        }
        throw unsupported("unsupported nested function declaration");
    }

    private void bindBlockFunctions(List<Path> paths, Map<String, VarNode> blockFunctions) {
        if (blockFunctions.isEmpty()) return;
        for (var entry : blockFunctions.entrySet()) {
            var nested = validateNestedFunction(entry.getValue());
            var bound = bindNestedFunction(nested, Function.of(nested, false, true));
            for (var path : paths) {
                if (!path.halted()) {
                    path.bindings.put(entry.getKey(), bound);
                }
            }
        }
    }

    private void propagateAnnexBFunction(String name, Path path) {
        int actId = scopeStack.isEmpty() ? -1 : scopeStack.getLast().activationId();
        for (var frame : scopeStack) {
            if (frame.activationId() == actId && frame.id() != actId && frame.declaredNames().contains(name)) {
                path.bindings.put(":s:" + frame.id() + ":" + name, path.bindings.get(name));
                return;
            }
        }
    }

    private List<Path> walkStatementList(List<Statement> statements, List<Path> paths, Function fn) {
        for (var statement : statements) {
            var next = new ArrayList<Path>();
            for (var path : paths) {
                charge(1);
                if (path.halted()) {
                    next.add(path);
                } else {
                    try {
                        recordThrowSite(path);
                        if (statement instanceof IfNode branch) {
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
                    } catch (HelperThrowSignal ignored) {
                        path.thrown = true;
                        next.add(path);
                    }
                }
                if (next.size() > MAX_PATHS) {
                    next = new ArrayList<>(mergePaths(next));
                    if (next.size() > MAX_PATHS) throw limit(ERR_TOO_MANY_PATHS);
                }
            }
            paths = mergePaths(next);
            if (paths.size() > MAX_PATHS) throw limit(ERR_TOO_MANY_PATHS);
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
        var switchBlockFunctions = new LinkedHashMap<String, VarNode>();
        for (var c : cases) {
            switchScopedNames.addAll(collectBlockScopedNames(c.getStatements()));
            collectBlockFunctions(c.getStatements(), switchBlockFunctions);
        }
        int scopeId = switchScopedNames.isEmpty() ? -1 : pushShadowScope(path, switchScopedNames);
        if (scopeId >= 0) {
            pushBlockLexicalScope(scopeId, switchScopedNames);
            pushCatchFloor();
        }
        int swId = nextScopeId++;
        String selKey = ":sw:" + swId;
        path.bindings.put(selKey, selector);
        try {
            bindBlockFunctions(List.of(path), switchBlockFunctions);
            int defaultIndex = -1;
            for (int i = 0; i < cases.size(); i++) {
                if (cases.get(i).getTest() == null) defaultIndex = i;
            }
            var results = new ArrayList<Path>();
            List<Path> unmatched = List.of(path);
            for (int i = 0; i < cases.size(); i++) {
                if (i == defaultIndex) continue;
                if (unmatched.isEmpty()) break;
                var test = cases.get(i).getTest();
                var nextUnmatched = new ArrayList<Path>();
                for (var u : unmatched) {
                    Binding caseVal;
                    try {
                        caseVal = eval(test, u, fn);
                    } catch (HelperThrowSignal ignored) {
                        u.thrown = true;
                        results.add(u);
                        continue;
                    }
                    Truth match = compareBindings(u.bindings.get(selKey), caseVal, true, u);
                    if (match == Truth.TRUE) {
                        results.addAll(runSwitchFrom(cases, i, u, fn));
                    } else if (match == Truth.FALSE) {
                        nextUnmatched.add(u);
                    } else {
                        results.addAll(runSwitchFrom(cases, i, fork(u), fn));
                        nextUnmatched.add(u);
                    }
                    if (results.size() > MAX_PATHS) {
                        results = new ArrayList<>(mergePaths(results));
                        if (results.size() > MAX_PATHS) throw limit(ERR_TOO_MANY_PATHS);
                    }
                }
                unmatched = mergePaths(nextUnmatched);
                if (unmatched.size() > MAX_PATHS) throw limit(ERR_TOO_MANY_PATHS);
            }
            for (var u : unmatched) {
                if (defaultIndex >= 0) {
                    results.addAll(runSwitchFrom(cases, defaultIndex, u, fn));
                } else {
                    results.add(u);
                }
            }
            if (scopeId >= 0) unwindCatchShadow(scopeId, switchScopedNames);
            for (var out : results) {
                out.bindings.remove(selKey);
                out.broken = false;
                if (scopeId >= 0) popShadowScope(out, scopeId, switchScopedNames);
            }
            return mergePaths(results);
        } finally {
            if (scopeId >= 0) popLexicalScope(scopeId);
        }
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
            boolean definitelyEmpty = !loop.isForIn() && iterable instanceof FreshArrayRef arr && arr.definitelyEmpty;
            if (definitelyEmpty) {
                return List.of(path);
            }
            Binding elemBinding = loop.isForIn()
                    ? new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE)
                    : elementOf(iterable);
            boolean scopedInit = loop.hasPerIterationScope();
            var scopedNames = new LinkedHashSet<String>();
            if (scopedInit && loop.getInit() != null) {
                Function.collectPatternNames(loop.getInit(), scopedNames);
            }
            int scopeId = scopedNames.isEmpty() ? -1 : pushShadowScope(path, scopedNames);
            if (scopeId >= 0) {
                pushBlockLexicalScope(scopeId, scopedNames);
                pushCatchFloor();
            }
            int elemKeyId = nextScopeId++;
            String elemKey = ITER_PREFIX + elemKeyId;
            path.bindings.put(elemKey, elemBinding);
            try {
                var out = runAbstractLoop(path, fn, false, Truth.UNKNOWN, null, null, iterPath -> {
                    if (loop.getInit() != null) {
                        bindPattern(unwrap(loop.getInit()), iterPath.bindings.get(elemKey), iterPath, fn, scopedInit);
                    }
                }, loop.getBody());
                if (scopeId >= 0) unwindCatchShadow(scopeId, scopedNames);
                for (var p : out) {
                    p.bindings.remove(elemKey);
                    if (scopeId >= 0) popShadowScope(p, scopeId, scopedNames);
                }
                return mergePaths(out);
            } finally {
                if (scopeId >= 0) popLexicalScope(scopeId);
            }
        }
        // C-style for (let/const ...) declarations are hoisted by GraalJS into a wrapping BlockStatement
        // whose isBlockScoped() VarNodes are pushed and popped by walkStatements; getInit() here holds only
        // a non-declaration expression.
        if (loop.getInit() != null) {
            eval(loop.getInit(), path, fn);
        }
        return runAbstractLoop(path, fn, false, null, loop.getTest(), loop.getModify(), null, loop.getBody());
    }

    private List<Path> walkWhile(WhileNode loop, Path path, Function fn) {
        return runAbstractLoop(path, fn, loop.isDoWhile(), null, loop.getTest(), null, null, loop.getBody());
    }

    private List<Path> runAbstractLoop(Path initial, Function fn, boolean doWhile, Truth forcedInitialTest,
            Expression test, Expression modify, java.util.function.Consumer<Path> perIterationSetup, Block body) {
        Truth initialTest;
        if (doWhile) {
            initialTest = Truth.TRUE;
        } else if (forcedInitialTest != null) {
            initialTest = forcedInitialTest;
        } else {
            initialTest = test == null ? Truth.TRUE : truth(test, initial, fn);
        }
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
                try {
                    if (perIterationSetup != null) perIterationSetup.accept(clone);
                    passIn.add(clone);
                } catch (HelperThrowSignal ignored) {
                    clone.thrown = true;
                    exits.add(clone);
                }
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
                    Truth nextTest;
                    try {
                        if (modify != null) eval(modify, p, fn);
                        if (p.maxEmissions > baseMax) {
                            // Any emission inside a loop can execute multiple times; cap at baseMax + 2 for convergence.
                            p.maxEmissions = baseMax + 2;
                        }
                        if (p.minEmissions > baseMin && !doWhile) {
                            p.minEmissions = baseMin;
                        }
                        // Evaluate loop condition on every continuing pass so side effects in test are always observed.
                        nextTest = test == null ? Truth.UNKNOWN : truth(test, p, fn);
                    } catch (HelperThrowSignal ignored) {
                        p.thrown = true;
                        exits.add(p);
                        continue;
                    }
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

    private void recordThrowSite(Path path) {
        if (catchScopes.isEmpty() || path.halted()) return;
        var scope = catchScopes.getLast();
        var snap = fork(path);
        snap.ended = false;
        snap.broken = false;
        snap.continued = false;
        snap.thrown = false;
        snap.deferredReturn = null;
        stripTransientKeys(snap.bindings, scope.startScopeId);
        addCatchEntry(scope, snap);
    }

    private void addCatchEntry(CatchScope scope, Path candidate) {
        int floor = scope.currentFloor();
        for (int i = floor; i < scope.entries.size(); i++) {
            var existing = scope.entries.get(i);
            if (canMerge(existing, candidate)) {
                mergeInto(existing, candidate);
                return;
            }
        }
        scope.entries.add(candidate);
        if (scope.entries.size() - floor > MAX_PATHS) {
            throw limit(ERR_TRY_CATCH_PATHS);
        }
    }

    private void pushCatchFloor() {
        if (!catchScopes.isEmpty()) {
            var scope = catchScopes.getLast();
            scope.floors.add(scope.entries.size());
        }
    }

    private void unwindCatchShadow(int scopeId, Set<String> names) {
        if (catchScopes.isEmpty()) return;
        var scope = catchScopes.getLast();
        int floor = scope.floors.removeLast();
        if (floor >= scope.entries.size()) return;
        var unwound = new ArrayList<>(scope.entries.subList(floor, scope.entries.size()));
        scope.entries.subList(floor, scope.entries.size()).clear();
        for (var entry : unwound) {
            popShadowScope(entry, scopeId, names);
            addCatchEntry(scope, entry);
        }
    }

    private void unwindCatchCall(String prefix, boolean topLevelScope, Function meta) {
        if (catchScopes.isEmpty()) return;
        var scope = catchScopes.getLast();
        int floor = scope.floors.removeLast();
        if (floor >= scope.entries.size()) return;
        var unwound = new ArrayList<>(scope.entries.subList(floor, scope.entries.size()));
        scope.entries.subList(floor, scope.entries.size()).clear();
        for (var entry : unwound) {
            restoreCallerBindings(entry.bindings, entry.bindings, prefix, topLevelScope, meta);
            addCatchEntry(scope, entry);
        }
    }

    private static void stripTransientKeys(Map<String, Binding> bindings, int minScopeId) {
        bindings.keySet().removeIf(k -> k.startsWith(":")
                && !k.startsWith(":s:") && !k.startsWith(":c:")
                && syntheticKeyId(k) >= minScopeId);
    }

    private static int syntheticKeyId(String key) {
        int secondColon = key.indexOf(':', 1);
        if (secondColon < 0) return -1;
        int end = key.indexOf(':', secondColon + 1);
        String digits = end < 0 ? key.substring(secondColon + 1) : key.substring(secondColon + 1, end);
        return isArrayIndexName(digits) ? Integer.parseInt(digits) : -1;
    }

    private List<Path> walkTry(TryNode tryNode, Path path, Function fn) {
        boolean hasFinally = tryNode.getFinallyBody() != null;
        var catches = tryNode.getCatches();
        boolean hasCatch = catches != null && !catches.isEmpty();
        List<Path> afterTry;
        if (hasFinally) finallyDepth++;
        CatchScope catchScope = hasCatch ? new CatchScope(nextScopeId, finallyDepth, fork(path)) : null;
        if (catchScope != null) catchScopes.add(catchScope);
        try {
            afterTry = walk(tryNode.getBody(), List.of(path), fn);
        } finally {
            if (catchScope != null) catchScopes.removeLast();
            if (hasFinally) finallyDepth--;
        }
        var afterCatch = new ArrayList<Path>();
        if (catchScope != null) {
            // An exception can occur before or after any intermediate operation inside the try block.
            for (var p : afterTry) {
                var recovered = fork(p);
                recovered.ended = false;
                recovered.broken = false;
                recovered.continued = false;
                recovered.thrown = false;
                recovered.deferredReturn = null;
                stripTransientKeys(recovered.bindings, catchScope.startScopeId);
                addCatchEntry(catchScope, recovered);
                if (!p.thrown) {
                    afterCatch.add(p);
                }
            }
            var mergedCatchEntries = mergePaths(catchScope.entries);
            if (mergedCatchEntries.size() > MAX_PATHS) {
                throw limit(ERR_TRY_CATCH_PATHS);
            }
            if (hasFinally) finallyDepth++;
            try {
                for (var catchNode : catches) {
                    var catchTarget = catchNode.getDestructuringPattern() != null
                            ? catchNode.getDestructuringPattern() : catchNode.getException();
                    var excNames = new LinkedHashSet<String>();
                    if (catchTarget != null) {
                        Function.collectPatternNames(catchTarget, excNames);
                    }
                    for (var entry : mergedCatchEntries) {
                        var cPath = fork(entry);
                        int scopeId = excNames.isEmpty() ? -1 : pushShadowScope(cPath, excNames);
                        if (scopeId >= 0) {
                            pushBlockLexicalScope(scopeId, excNames);
                            pushCatchFloor();
                        }
                        List<Path> walked;
                        try {
                            if (catchTarget != null) {
                                bindPattern(catchTarget, UNKNOWN_VAL, cPath, fn, true);
                            }
                            walked = walk(catchNode.getBody(), List.of(cPath), fn);
                        } catch (HelperThrowSignal ignored) {
                            cPath.thrown = true;
                            walked = List.of(cPath);
                        } finally {
                            if (scopeId >= 0) popLexicalScope(scopeId);
                        }
                        if (scopeId >= 0) {
                            unwindCatchShadow(scopeId, excNames);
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
                String finDefKey = FIN_PREFIX + finId + ":d";
                String finRetKey = FIN_PREFIX + finId + ":r";
                if (savedDeferred != null) {
                    p.bindings.put(finDefKey, savedDeferred);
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
                    Binding updatedDeferred = fp.bindings.remove(finDefKey);
                    Binding updatedRet = fp.bindings.remove(finRetKey);
                    if (!fp.halted()) {
                        fp.ended = wasEnded;
                        fp.broken = wasBroken;
                        fp.continued = wasContinued;
                        fp.thrown = wasThrown;
                        fp.returnValue = updatedRet;
                        fp.deferredReturn = updatedDeferred;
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
        if ((a.deferredReturn == null) != (b.deferredReturn == null)) {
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

    private Binding joinForkedOrSkip(Path base, Binding baseVal, Path forked, BindingAction forkedEval) {
        try {
            return joinTwoWithValue(base, baseVal, forked, forkedEval.run());
        } catch (HelperThrowSignal ignored) {
            return baseVal;
        }
    }

    private static void copyPathState(Path target, Path source) {
        if (target == source) return;
        target.before = source.before;
        target.after = source.after;
        target.bindings.clear();
        target.bindings.putAll(source.bindings);
        target.mutatedNestedSlots.clear();
        target.mutatedNestedSlots.addAll(source.mutatedNestedSlots);
        target.minEmissions = source.minEmissions;
        target.maxEmissions = source.maxEmissions;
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
        } else if (statement instanceof VarNode varNode) {
            applyVar(varNode, path, fn);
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

    private void applyVar(VarNode varNode, Path path, Function fn) {
        if (varNode.isFunctionDeclaration()) {
            validateNestedFunction(varNode);
            if (varNode.isBlockScoped() && fn.annexBDecls().contains(varNode)) {
                propagateAnnexBFunction(varNode.getName().getName(), path);
            }
            return;
        }
        if (varNode.isDestructuring()) {
            if (varNode.getInit() == null && varNode.getName() != null) {
                // GraalJS splits destructuring declarations into per-binding VarNodes followed by ASSIGN_INIT.
                String name = varNode.getName().getName();
                if (varNode.isBlockScoped() || !path.bindings.containsKey(name)) {
                    path.bindings.put(name, UNDEFINED_VAL);
                }
                return;
            }
            throw unsupported("unsupported destructuring declaration");
        }
        String name = varNode.getName().getName();
        if (varNode.getInit() == null) {
            if (varNode.isBlockScoped() || !path.bindings.containsKey(name)) {
                path.bindings.put(name, UNDEFINED_VAL);
            }
            return;
        }
        path.bindings.put(name, eval(varNode.getInit(), path, fn));
    }

    private void bindPattern(Expression pattern, Binding source, Path path, Function fn, boolean declaration) {
        pattern = unwrap(pattern);
        if (pattern instanceof IdentNode id) {
            String name = id.getName();
            if (!declaration) {
                checkAssignableIdent(name, path, fn);
            }
            path.bindings.put(name, source == null ? UNDEFINED_VAL : source);
        } else if (pattern instanceof BaseNode && !declaration) {
            assignTarget(pattern, source == null ? UNDEFINED_VAL : source, path, fn);
        } else if (pattern instanceof BinaryNode assign && assign.isAssignment()) {
            var targetExpr = unwrap(assign.getLhs());
            ResolvedTarget resolvedBase = !declaration && targetExpr instanceof BaseNode
                    ? resolveAssignTarget(targetExpr, path, fn) : null;
            Binding boundValue;
            if (isDefinitelyUndefined(source)) {
                boundValue = eval(assign.getRhs(), path, fn);
            } else if (isDefinitelyDefined(source, path)) {
                boundValue = source;
            } else {
                exploredAlternatives = true;
                var fallbackPath = fork(path);
                boundValue = joinForkedOrSkip(path, source, fallbackPath, () -> eval(assign.getRhs(), fallbackPath, fn));
            }
            if (resolvedBase != null) {
                writeResolvedTarget(resolvedBase, boundValue, path, fn);
            } else {
                bindPattern(targetExpr, boundValue, path, fn, declaration);
            }
        } else if (pattern instanceof ObjectNode obj) {
            if (source instanceof ImageRef img) {
                requireImage(img.image(), path);
            } else if (isDefinitelyNullOrUndefined(source, path)) {
                throw unsupported("destructuring null or undefined");
            }
            var extracted = new HashSet<String>();
            boolean dynamicKey = false;
            String srcKey = ITER_PREFIX + (nextScopeId++);
            path.bindings.put(srcKey, source);
            try {
                for (var prop : obj.getElements()) {
                    Binding curSource = path.bindings.get(srcKey);
                    if (isSpreadProperty(prop)) {
                        var restTarget = spreadTarget(prop);
                        bindPattern(restTarget, buildRestObject(curSource, extracted, dynamicKey, path), path, fn, declaration);
                    } else if (prop.isComputed()) {
                        var keyVal = eval(prop.getKey(), path, fn);
                        curSource = path.bindings.get(srcKey);
                        Binding propVal;
                        if (keyVal instanceof ValueRef kv && kv.stringValue() != null) {
                            extracted.add(kv.stringValue());
                            propVal = readProperty(curSource, kv.stringValue(), false, path);
                        } else {
                            dynamicKey = true;
                            propVal = readDynamicProperty(curSource, path);
                        }
                        bindPattern(prop.getValue(), propVal, path, fn, declaration);
                    } else {
                        String key = prop.getKeyName();
                        if (key != null) extracted.add(key);
                        Binding propVal = key == null ? UNKNOWN_VAL : readProperty(curSource, key, false, path);
                        bindPattern(prop.getValue(), propVal, path, fn, declaration);
                    }
                }
            } finally {
                path.bindings.remove(srcKey);
            }
        } else if (pattern instanceof LiteralNode<?> arr && arr.isArray()) {
            if (isDefinitelyNullOrUndefined(source, path)) {
                throw unsupported("destructuring null or undefined");
            }
            if (source instanceof ValueRef vr && NON_ITERABLE_TYPES.contains(vr.field().type())) {
                throw unsupported("destructuring non-iterable value");
            }
            var elems = arr.getElementExpressions();
            String srcKey = ITER_PREFIX + (nextScopeId++);
            path.bindings.put(srcKey, source);
            try {
                for (int i = 0; i < elems.size(); i++) {
                    var elem = elems.get(i);
                    if (elem == null) continue;
                    Binding curSource = path.bindings.get(srcKey);
                    if (elem instanceof UnaryNode u && SPREAD_ELEMENT_OPS.contains(u.tokenType())) {
                        bindPattern(u.getExpression(), arrayRestBinding(curSource, i), path, fn, declaration);
                    } else {
                        bindPattern(elem, destructuredElement(curSource, i), path, fn, declaration);
                    }
                }
            } finally {
                path.bindings.remove(srcKey);
            }
        } else {
            throw unsupported("unsupported destructuring target");
        }
    }

    private Binding destructuredElement(Binding source, int index) {
        if (source instanceof FreshArrayRef fa) {
            return readArrayElement(fa, index);
        }
        if (source instanceof ValueRef vr && vr.stringValue() != null) {
            String s = vr.stringValue();
            int cpCount = s.codePointCount(0, s.length());
            if (index >= cpCount) return UNDEFINED_VAL;
            int start = s.offsetByCodePoints(0, index);
            int end = s.offsetByCodePoints(start, 1);
            return new ValueRef(definite(TapstateType.STRING), s.substring(start, end), null, null, NullKind.NONE);
        }
        return maybeAbsentElement(elementOf(source));
    }

    private Binding readArrayElement(FreshArrayRef arr, int idx) {
        if (arr.definitelyEmpty) return UNDEFINED_VAL;
        if (idx >= 0 && arr.elements != null) {
            return idx < arr.elements.size() ? arr.elements.get(idx) : UNDEFINED_VAL;
        }
        return maybeAbsentElement(arr.elementAlias);
    }

    private Binding maybeAbsentElement(Binding elem) {
        if (elem == null) return UNDEFINED_VAL;
        return isMutableContainer(elem) ? AMBIGUOUS_REF : joinBinding(elem, UNDEFINED_VAL);
    }

    private Binding arrayRestBinding(Binding source, int startIndex) {
        if (source instanceof NestedFieldRef nested) {
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN);
        }
        if (source instanceof FreshArrayRef fa) {
            if (fa.definitelyEmpty) return new FreshArrayRef(null, false, true, List.of());
            if (fa.elements != null) {
                if (startIndex >= fa.elements.size()) {
                    return new FreshArrayRef(null, false, true, List.of());
                }
                var restElems = new ArrayList<>(fa.elements.subList(startIndex, fa.elements.size()));
                charge(restElems.size());
                Binding alias = null;
                for (var e : restElems) alias = joinArrayElement(alias, e);
                return new FreshArrayRef(alias, false, false, restElems);
            }
            return new FreshArrayRef(fa.elementAlias, false);
        }
        if (source instanceof AmbiguousRef) return AMBIGUOUS_REF;
        return new FreshArrayRef(UNKNOWN_VAL, false);
    }

    private Binding buildRestObject(Binding source, Set<String> extracted, boolean dynamicKey, Path path) {
        if (source instanceof ImageRef img) {
            var src = requireImage(img.image(), path);
            var rest = new Shape(src.base, new LinkedHashMap<>(src.overlay), new HashMap<>(src.aliases), src.open);
            for (var key : extracted) rest.remove(key);
            if (dynamicKey) {
                rest.invalidate();
                widenOpenRefMap(rest.aliases, false);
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
            for (var key : extracted) rest.remove(key);
            if (dynamicKey) {
                rest.invalidate();
                widenOpenRefs(rest.aliases, restRefs, false);
            }
            return new ObjectShapeRef(rest, restRefs, false);
        }
        if (source instanceof NestedFieldRef nested) {
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN);
        }
        if (source instanceof AmbiguousRef) {
            return AMBIGUOUS_REF;
        }
        return new ValueRef(definite(TapstateType.MAP), null, null, null, NullKind.NONE);
    }

    private Binding elementOf(Binding source) {
        if (source instanceof NestedFieldRef nested) {
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN);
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
        if (expr instanceof BinaryNode comma && COMMA_OPS.contains(comma.tokenType())) {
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
                return evalArrayLiteral(literal.getElementExpressions(), path, fn);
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
                    if (allConst && partVal instanceof ValueRef vr && vr.stringValue() != null
                            && sb.length() + vr.stringValue().length() <= MAX_FOLDED_STRING_LENGTH) {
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
            return evalIdent(id.getName(), path, fn);
        }
        if (expr instanceof FunctionNode funcExpr) {
            if (!funcExpr.hasSimpleParameterList() || funcExpr.isAsync() || funcExpr.isGenerator()) {
                throw unsupported("unsupported function expression");
            }
            return bindNestedFunction(funcExpr, Function.of(funcExpr, false, true));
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
            return evalTernary(ternary, path, fn);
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

    private Binding evalTernary(TernaryNode ternary, Path path, Function fn) {
        Truth cond = truth(ternary.getTest(), path, fn);
        if (cond == Truth.TRUE) return eval(ternary.getTrueExpression(), path, fn);
        if (cond == Truth.FALSE) return eval(ternary.getFalseExpression(), path, fn);
        exploredAlternatives = true;
        var truePath = fork(path);
        Binding left = null;
        boolean leftThrew = false;
        try {
            left = eval(ternary.getTrueExpression(), truePath, fn);
        } catch (HelperThrowSignal ignored) {
            leftThrew = true;
        }
        try {
            var right = eval(ternary.getFalseExpression(), path, fn);
            return leftThrew ? right : joinTwoWithValue(path, right, truePath, left);
        } catch (HelperThrowSignal ex) {
            if (leftThrew) throw ex;
            copyPathState(path, truePath);
            return left;
        }
    }

    private FreshArrayRef evalArrayLiteral(List<Expression> rawElements, Path path, Function fn) {
        if (rawElements.isEmpty()) {
            return new FreshArrayRef(null, false, true, List.of());
        }
        int arrId = nextScopeId++;
        var keys = new ArrayList<String>(rawElements.size());
        var spreads = new boolean[rawElements.size()];
        try {
            for (int i = 0; i < rawElements.size(); i++) {
                var elem = rawElements.get(i);
                if (elem == null) continue;
                String key = ARR_PREFIX + arrId + ":" + i;
                boolean spread = elem instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_ARRAY);
                spreads[i] = spread;
                Binding val = eval(spread ? ((UnaryNode) elem).getExpression() : elem, path, fn);
                if (spread) {
                    val = snapshotSpread(val);
                }
                keys.add(key);
                path.bindings.put(key, val);
            }
            return assembleArrayLiteral(rawElements, arrId, spreads, path);
        } finally {
            for (var key : keys) path.bindings.remove(key);
        }
    }

    private Binding snapshotSpread(Binding spread) {
        if (spread instanceof FreshArrayRef fa) {
            List<Binding> elems = null;
            if (fa.elements != null) {
                charge(fa.elements.size());
                elems = new ArrayList<>(fa.elements);
            }
            return new FreshArrayRef(fa.elementAlias, false, fa.definitelyEmpty, elems);
        }
        return spread;
    }

    private FreshArrayRef assembleArrayLiteral(List<Expression> rawElements, int arrId, boolean[] spreads, Path path) {
        Binding elemAlias = null;
        boolean definitelyEmpty = true;
        List<Binding> positional = rawElements.size() <= MAX_EXACT_ARRAY_ELEMENTS
                ? new ArrayList<>(rawElements.size()) : null;
        for (int i = 0; i < rawElements.size(); i++) {
            var elem = rawElements.get(i);
            if (elem == null) {
                definitelyEmpty = false;
                positional = appendPositional(positional, UNDEFINED_VAL);
                continue;
            }
            Binding raw = path.bindings.get(ARR_PREFIX + arrId + ":" + i);
            if (spreads[i]) {
                if (!(raw instanceof FreshArrayRef fa && fa.definitelyEmpty)) definitelyEmpty = false;
                positional = appendSpreadPositional(positional, raw);
                elemAlias = joinArrayElement(elemAlias, elementOf(raw));
            } else {
                definitelyEmpty = false;
                positional = appendPositional(positional, raw);
                elemAlias = joinArrayElement(elemAlias, raw);
            }
        }
        return new FreshArrayRef(elemAlias == null && !definitelyEmpty ? UNKNOWN_VAL : elemAlias,
                false, definitelyEmpty, positional);
    }

    private List<Binding> appendPositional(List<Binding> positional, Binding value) {
        if (positional == null || positional.size() >= MAX_EXACT_ARRAY_ELEMENTS) return null;
        charge(1);
        positional.add(value);
        return positional;
    }

    private List<Binding> appendSpreadPositional(List<Binding> positional, Binding spread) {
        if (positional == null || !(spread instanceof FreshArrayRef fa) || fa.elements == null
                || positional.size() + fa.elements.size() > MAX_EXACT_ARRAY_ELEMENTS) {
            return null;
        }
        charge(fa.elements.size());
        positional.addAll(fa.elements);
        return positional;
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
            Boolean b = truth(unary.getExpression(), path, fn).negate().toBoolean();
            return new ValueRef(definite(TapstateType.BOOLEAN), null, b, null, NullKind.NONE);
        }
        if (token == TokenType.TYPEOF) {
            var operand = unwrap(unary.getExpression());
            if (!(operand instanceof IdentNode id && !isShadowed(id.getName(), path, fn))) {
                eval(operand, path, fn);
            }
            return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
        }
        if (token == TokenType.VOID) {
            eval(unary.getExpression(), path, fn);
            return UNDEFINED_VAL;
        }
        if (UNARY_NUMERIC_OPS.contains(token)) {
            eval(unary.getExpression(), path, fn);
            return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
        }
        if (INC_DEC_OPS.contains(token)) {
            var target = resolveAssignTarget(unary.getExpression(), path, fn);
            readResolvedTarget(target, path, fn);
            var numResult = new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            writeResolvedTarget(target, numResult, path, fn);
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
        if (COMMA_OPS.contains(token)) {
            eval(binary.getLhs(), path, fn);
            return eval(binary.getRhs(), path, fn);
        }
        if (ASSIGN_PLAIN_OPS.contains(token)) {
            var lhs = unwrap(binary.getLhs());
            if (lhs instanceof ObjectNode || (lhs instanceof LiteralNode<?> lit && lit.isArray())) {
                var rhs = eval(binary.getRhs(), path, fn);
                bindPattern(lhs, rhs, path, fn, token == TokenType.ASSIGN_INIT);
                return rhs;
            }
            var target = resolveAssignTarget(lhs, path, fn);
            var rhs = eval(binary.getRhs(), path, fn);
            writeResolvedTarget(target, rhs, path, fn);
            return rhs;
        }
        if (binary.isAssignment()) {
            var target = resolveAssignTarget(binary.getLhs(), path, fn);
            var leftVal = readResolvedTarget(target, path, fn);
            if (LOGICAL_ASSIGN_OPS.contains(token)) {
                return evalLogicalAssignment(token, target, leftVal, binary.getRhs(), path, fn);
            }
            var rhs = eval(binary.getRhs(), path, fn);
            var computed = token == TokenType.ASSIGN_ADD
                    ? evalAddResult(leftVal, rhs, path)
                    : new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            writeResolvedTarget(target, computed, path, fn);
            return computed;
        }
        if (token == TokenType.AND || token == TokenType.OR) {
            return evalLogicalBinary(binary, token == TokenType.AND, path, fn);
        }
        if (token == TokenType.NULLISHCOALESC) {
            return evalNullishCoalesce(binary, path, fn);
        }
        if (EQUALITY_OPS.contains(token)) {
            Boolean b = evalEquality(binary.getLhs(), binary.getRhs(), token, path, fn).toBoolean();
            return new ValueRef(definite(TapstateType.BOOLEAN), null, b, null, NullKind.NONE);
        }
        if (RELATIONAL_OPS.contains(token)) {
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
        if (BINARY_NUMERIC_OPS.contains(token)) {
            eval(binary.getLhs(), path, fn);
            eval(binary.getRhs(), path, fn);
            return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
        }
        throw unsupported("unsupported binary expression");
    }

    private Binding evalLogicalAssignment(TokenType token, ResolvedTarget target, Binding leftVal, Expression rhsExpr,
            Path path, Function fn) {
        Truth shouldAssign;
        if (token == TokenType.ASSIGN_AND) {
            shouldAssign = truthOfBinding(leftVal, path);
        } else if (token == TokenType.ASSIGN_OR) {
            shouldAssign = truthOfBinding(leftVal, path).negate();
        } else if (isDefinitelyNullOrUndefined(leftVal, path)) {
            shouldAssign = Truth.TRUE;
        } else if (isDefinitelyNonNull(leftVal, path)) {
            shouldAssign = Truth.FALSE;
        } else {
            shouldAssign = Truth.UNKNOWN;
        }
        if (shouldAssign == Truth.FALSE) {
            if (target.ownerKey() != null) path.bindings.remove(target.ownerKey());
            return leftVal;
        }
        if (shouldAssign == Truth.TRUE) {
            var rhs = eval(rhsExpr, path, fn);
            writeResolvedTarget(target, rhs, path, fn);
            return rhs;
        }
        exploredAlternatives = true;
        var takenPath = fork(path);
        if (target.ownerKey() != null) path.bindings.remove(target.ownerKey());
        return joinForkedOrSkip(path, leftVal, takenPath, () -> {
            var rhs = eval(rhsExpr, takenPath, fn);
            writeResolvedTarget(target, rhs, takenPath, fn);
            return rhs;
        });
    }

    private Binding evalLogicalBinary(BinaryNode binary, boolean isAnd, Path path, Function fn) {
        var leftVal = eval(binary.getLhs(), path, fn);
        Truth leftTruth = truthOfBinding(leftVal, path);
        Truth shortCircuit = isAnd ? Truth.FALSE : Truth.TRUE;
        if (leftTruth == shortCircuit) return leftVal;
        if (leftTruth == shortCircuit.negate()) return eval(binary.getRhs(), path, fn);
        exploredAlternatives = true;
        var rightPath = fork(path);
        return joinForkedOrSkip(path, leftVal, rightPath, () -> eval(binary.getRhs(), rightPath, fn));
    }

    private Binding evalNullishCoalesce(BinaryNode binary, Path path, Function fn) {
        var leftVal = eval(binary.getLhs(), path, fn);
        if (isDefinitelyNullOrUndefined(leftVal, path)) {
            return eval(binary.getRhs(), path, fn);
        }
        if (isDefinitelyNonNull(leftVal, path)) {
            return leftVal;
        }
        exploredAlternatives = true;
        var rightPath = fork(path);
        Binding rightVal;
        try {
            rightVal = eval(binary.getRhs(), rightPath, fn);
        } catch (HelperThrowSignal ignored) {
            return leftVal;
        }
        var rightField = toAssignedField(rightVal, rightPath);
        boolean nonNull = rightField.nulls() == Nulls.NON_NULL;
        if (leftVal instanceof NestedFieldRef nested && !hasLiveAlias(rightVal)) {
            joinTwo(path, rightPath);
            return new NestedFieldRef(nested.image(), nested.rootField(), false, nonNull, TapstateType.UNKNOWN);
        }
        if (hasLiveAlias(leftVal) || hasLiveAlias(rightVal)
                || isTrackedPropValue(leftVal) || isTrackedPropValue(rightVal)) {
            return joinTwoWithValue(path, leftVal, rightPath, rightVal);
        }
        joinTwo(path, rightPath);
        var leftField = toAssignedField(leftVal, path);
        TapstateType type;
        if (leftField.nulls() == Nulls.NULL_ONLY) {
            type = rightField.type();
        } else {
            type = leftField.type() == rightField.type() ? leftField.type() : TapstateType.UNKNOWN;
        }
        var nulls = nonNull ? Nulls.NON_NULL : Nulls.MAY_BE_NULL;
        return new ValueRef(new Field(type, Presence.REQUIRED, nulls, null), null, null, null, NullKind.NONE);
    }

    private Binding evalIdent(String name, Path path, Function fn) {
        if (!isShadowed(name, path, fn)) {
            if (UNDEFINED.equals(name)) {
                return UNDEFINED_VAL;
            }
            if ("NaN".equals(name) || "Infinity".equals(name)) {
                return new ValueRef(definite(TapstateType.DOUBLE), null, null,
                        "NaN".equals(name) ? Double.NaN : Double.POSITIVE_INFINITY, NullKind.NONE);
            }
        }
        var bound = path.bindings.get(name);
        if (bound != null) return bound;
        if (fn.bindings().contains(name)) {
            // Hoisted var or uninitialized local binding is undefined at this point.
            return UNDEFINED_VAL;
        }
        throw unsupported("unresolved identifier: " + name);
    }

    private Binding evalAddResult(Binding leftVal, Binding rightVal, Path path) {
        if (leftVal instanceof ValueRef l && rightVal instanceof ValueRef r
                && l.stringValue() != null && r.stringValue() != null) {
            String folded = l.stringValue().length() + r.stringValue().length() <= MAX_FOLDED_STRING_LENGTH
                    ? l.stringValue() + r.stringValue() : null;
            return new ValueRef(definite(TapstateType.STRING), folded, null, null, NullKind.NONE);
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
                && BUILTIN_CONSTRUCTORS.contains(id.getName());
    }

    private void checkAssignableIdent(String name, Path path, Function fn) {
        if (!isShadowed(name, path, fn)) {
            throw unsupported("assignment to undeclared global: " + name);
        }
        if (topLevelImmutableNames.contains(name) && !isShadowedInActiveScope(name)) {
            throw unsupported("reassignment to top-level const or helper: " + name);
        }
    }

    private static void checkNestedWriteValue(Binding value, NestedFieldRef nested) {
        if (containsEventAlias(value)) {
            throw unsupported("storing event or image reference inside a nested field");
        }
        if (containsForeignNestedAlias(value, nested.image(), nested.rootField())) {
            throw unsupported("storing cross-field nested reference inside a nested field");
        }
        if (containsCoercionRisk(value)) {
            throw unsupported("storing function or ambiguous reference inside a nested field");
        }
    }

    private static boolean isOptional(BaseNode base) {
        return base.isOptional() || base.isOptionalChain();
    }

    private static boolean isOptional(CallNode call) {
        return call.isOptional() || call.isOptionalChain();
    }

    private record ResolvedTarget(String identName, String ownerKey, String prop) {}

    private ResolvedTarget resolveAssignTarget(Expression lhs, Path path, Function fn) {
        lhs = unwrap(lhs);
        if (lhs instanceof IdentNode id) {
            return new ResolvedTarget(id.getName(), null, null);
        }
        if (lhs instanceof BaseNode base && !isOptional(base)) {
            var owner = eval(base.getBase(), path, fn);
            String ownerKey = ":lhs:" + (nextScopeId++);
            path.bindings.put(ownerKey, owner);
            String prop = staticPropertyName(base, path, fn);
            return new ResolvedTarget(null, ownerKey, prop);
        }
        throw unsupported("assignment outside a row image or local binding");
    }

    private Binding readResolvedTarget(ResolvedTarget target, Path path, Function fn) {
        if (target.identName() != null) {
            return evalIdent(target.identName(), path, fn);
        }
        var owner = path.bindings.get(target.ownerKey());
        return target.prop() != null ? readProperty(owner, target.prop(), false, path)
                : readDynamicProperty(owner, false, path);
    }

    private static boolean isReachableInPath(Path path, java.util.function.Predicate<Binding> match) {
        for (var entry : path.bindings.entrySet()) {
            if (anyReachable(entry.getValue(), match)) return true;
        }
        if (path.before != null) {
            for (var v : path.before.aliases.values()) {
                if (anyReachable(v, match)) return true;
            }
        }
        if (path.after != null) {
            for (var v : path.after.aliases.values()) {
                if (anyReachable(v, match)) return true;
            }
        }
        if (anyReachable(path.deferredReturn, match)) return true;
        return false;
    }

    private void assignTarget(Expression lhs, Binding value, Path path, Function fn) {
        writeResolvedTarget(resolveAssignTarget(lhs, path, fn), value, path, fn);
    }

    private void writeResolvedTarget(ResolvedTarget target, Binding value, Path path, Function fn) {
        if (target.identName() != null) {
            String name = target.identName();
            checkAssignableIdent(name, path, fn);
            path.bindings.put(name, value);
            return;
        }
        recordThrowSite(path);
        var owner = path.bindings.remove(target.ownerKey());
        String prop = target.prop();
        if (owner instanceof RecordRef) {
            if (IMAGE_BEFORE.equals(prop) || IMAGE_AFTER.equals(prop)) {
                installRecordImage(prop, value, path);
                return;
            }
            throw unsupported("assignment to unsupported record property");
        }
        if (owner instanceof RecordCopyRef copyRef) {
            if (copyRef.frozen) throw unsupported("mutation of top-level constant object");
            if (prop == null) throw unsupported("dynamic property write on record copy");
            checkCoercionHookWrite(prop, value);
            if (IMAGE_BEFORE.equals(prop)) {
                copyRef.before = value;
            } else if (IMAGE_AFTER.equals(prop)) {
                copyRef.after = value;
            } else if (RECORD_META_KEYS.contains(prop)) {
                copyRef.validMetadata = false;
            }
            return;
        }
        if (owner instanceof ImageRef img) {
            var shape = requireImage(img.image(), path);
            if (containsEventAlias(value)) {
                throw unsupported(ERR_EVENT_ALIAS_IN_IMAGE);
            }
            checkCoercionHookWrite(prop, value);
            if (prop == null) {
                if (isTrackedImageAlias(value)) {
                    throw unsupported("storing nested or function reference under dynamic image key");
                }
                shape.invalidate();
            } else {
                shape.put(prop, toAssignedField(value, path));
                if (isTrackedImageAlias(value)) shape.aliases.put(prop, value);
                else shape.aliases.remove(prop);
            }
            return;
        }
        if (owner instanceof NestedFieldRef nested) {
            var shape = requireImage(nested.image(), path);
            checkCoercionHookWrite(prop, value);
            checkNestedWriteValue(value, nested);
            var existing = shape.get(nested.rootField());
            if (existing == null && !shape.open) {
                throw unsupported("property write on absent nested field: " + nested.rootField());
            }
            // Mutating a nested property updates only its enclosing top-level container field.
            mutateNestedRoot(path, shape, nested, existing);
            return;
        }
        if (owner instanceof ObjectShapeRef objRef) {
            if (objRef.frozen) throw unsupported("mutation of top-level constant object");
            putObjectProperty(objRef.shape, objRef.refProps, prop, value, path, true);
            return;
        }
        if (owner instanceof FreshArrayRef arrRef) {
            if (arrRef.frozen) throw unsupported("mutation of top-level constant array");
            if (prop != null && parseArrayIndex(prop) < 0) {
                throw unsupported("named property write on array: " + prop);
            }
            checkCoercionHookWrite(prop, value);
            arrRef.definitelyEmpty = false;
            arrRef.elements = null;
            arrRef.elementAlias = joinArrayElement(arrRef.elementAlias, value);
            return;
        }
        throw unsupported("property write on null, undefined, or untracked receiver");
    }

    private void installRecordImage(String image, Binding value, Path path) {
        if (value instanceof ImageRef img && !img.maybeUndefined() && img.image().equals(image)) {
            return;
        }
        if (isReachableInPath(path, b -> b instanceof ImageRef img && img.image().equals(image))) {
            throw unsupported("replacing event image while an alias to the previous image exists");
        }
        if (value == null || isDefinitelyNullOrUndefined(value, path)) {
            path.setImage(image, null);
            return;
        }
        if (value instanceof ObjectShapeRef objRef) {
            if (objRef.frozen || isReachableInPath(path, b -> b == objRef)) {
                throw unsupported("assigning aliased or frozen object to event image");
            }
            path.setImage(image, toImageShape(objRef, path));
            return;
        }
        throw unsupported("assigning aliased or non-object value to event image");
    }

    private void evalDelete(Expression target, Path path, Function fn) {
        target = unwrap(target);
        if (target instanceof BaseNode base && !isOptional(base)) {
            var owner = eval(base.getBase(), path, fn);
            String delKey = ":del:" + (nextScopeId++);
            path.bindings.put(delKey, owner);
            String prop;
            try {
                prop = staticPropertyName(base, path, fn);
            } finally {
                owner = path.bindings.remove(delKey);
            }
            recordThrowSite(path);
            if (owner instanceof ImageRef img) {
                var shape = requireImage(img.image(), path);
                if (prop == null) {
                    shape.invalidate();
                    widenOpenRefMap(shape.aliases, true);
                } else {
                    shape.remove(prop);
                }
                return;
            }
            if (owner instanceof NestedFieldRef nested) {
                var shape = requireImage(nested.image(), path);
                var existing = shape.get(nested.rootField());
                if (existing == null && !shape.open) {
                    throw unsupported("delete on absent nested field: " + nested.rootField());
                }
                mutateNestedRoot(path, shape, nested, existing);
                return;
            }
            if (owner instanceof ObjectShapeRef objRef) {
                if (objRef.frozen) throw unsupported("delete on top-level constant object");
                if (prop == null) {
                    objRef.shape.invalidate();
                    widenOpenRefs(objRef.shape.aliases, objRef.refProps, false);
                } else {
                    objRef.shape.remove(prop);
                    objRef.refProps.remove(prop);
                }
                return;
            }
        }
        throw unsupported("delete outside a row image");
    }

    private static void mutateNestedRoot(Path path, Shape shape, NestedFieldRef nested, Field existing) {
        path.mutatedNestedSlots.add(slotOf(nested.image(), nested.rootField()));
        var type = existing != null && CONTAINER_TYPES.contains(existing.type())
                ? existing.type() : TapstateType.UNKNOWN;
        var presence = existing != null ? existing.presence() : Presence.CONDITIONAL;
        var nulls = existing != null ? existing.nulls() : Nulls.MAY_BE_NULL;
        shape.put(nested.rootField(), new Field(type, presence, nulls, null));
    }

    private static Slot slotOf(String image, String field) {
        return new Slot(IMAGE_BEFORE.equals(image) ? Role.BEFORE : Role.AFTER, field);
    }

    private Shape stripMutatedSlots(Shape shape, Set<Slot> mutated) {
        if (shape == null || mutated.isEmpty()) return shape;
        var stripped = new LinkedHashMap<String, Field>();
        boolean changed = false;
        for (var entry : materialize(shape).entrySet()) {
            var field = entry.getValue();
            if (field.retainedInput() != null && mutated.contains(field.retainedInput())) {
                stripped.put(entry.getKey(), new Field(field.type(), field.presence(), field.nulls(), null));
                changed = true;
            } else {
                stripped.put(entry.getKey(), field);
            }
        }
        return changed ? new Shape(Map.of(), stripped, shape.aliases, shape.open) : shape;
    }

    private Binding evalMemberRead(BaseNode base, Path path, Function fn) {
        if (base instanceof AccessNode access && !isOptional(access)
                && unwrap(access.getBase()) instanceof IdentNode ns && !isShadowed(ns.getName(), path, fn)) {
            if ("Math".equals(ns.getName()) && MATH_CONSTANTS.contains(access.getProperty())) {
                return new ValueRef(definite(TapstateType.DOUBLE), null, null, null, NullKind.NONE);
            }
            if (JS_NUMBER.equals(ns.getName()) && NUMBER_CONSTANTS.contains(access.getProperty())) {
                return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            }
        }
        boolean optional = isOptional(base);
        var owner = eval(base.getBase(), path, fn);
        if (optional && isDefinitelyNullOrUndefined(owner, path)) {
            return UNDEFINED_VAL;
        }
        if (optional && !isDefinitelyNonNull(owner, path)) {
            exploredAlternatives = true;
            String optKey = ":opt:" + (nextScopeId++);
            path.bindings.put(optKey, owner);
            var nonNullPath = fork(path);
            path.bindings.remove(optKey);
            var nonNullOwner = nonNullPath.bindings.remove(optKey);
            return joinForkedOrSkip(path, UNDEFINED_VAL, nonNullPath,
                    () -> evalMemberReadResolved(base, nonNullOwner, true, nonNullPath, fn));
        }
        return evalMemberReadResolved(base, owner, optional, path, fn);
    }

    private Binding evalMemberReadResolved(BaseNode base, Binding owner, boolean optional, Path path, Function fn) {
        if (base instanceof AccessNode access) {
            recordThrowSite(path);
            return readProperty(owner, access.getProperty(), optional, path);
        }
        if (base instanceof IndexNode index) {
            String idxKey = ":idx:" + (nextScopeId++);
            path.bindings.put(idxKey, owner);
            Binding keyVal;
            try {
                keyVal = eval(index.getIndex(), path, fn);
            } finally {
                owner = path.bindings.remove(idxKey);
            }
            recordThrowSite(path);
            if (owner instanceof FreshArrayRef arr) {
                return evalArrayIndexRead(arr, keyVal);
            }
            if (keyVal instanceof ValueRef kv && kv.stringValue() != null) {
                return readProperty(owner, kv.stringValue(), optional, path);
            }
            return readDynamicProperty(owner, optional, path);
        }
        throw unsupported("unsupported member access");
    }

    private Binding evalArrayIndexRead(FreshArrayRef arr, Binding keyVal) {
        if (keyVal instanceof ValueRef kv && LENGTH.equals(kv.stringValue())) {
            return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
        }
        int idx = arrayIndexOf(keyVal);
        if (idx >= 0) return readArrayElement(arr, idx);
        if (keyVal instanceof ValueRef kv && (kv.stringValue() != null || kv.numberValue() != null)) {
            return UNKNOWN_VAL;
        }
        return arr.definitelyEmpty ? UNDEFINED_VAL : maybeAbsentElement(arr.elementAlias);
    }

    private Binding readDynamicProperty(Binding owner, Path path) {
        return readDynamicProperty(owner, false, path);
    }

    private Binding readDynamicProperty(Binding owner, boolean optional, Path path) {
        if (owner instanceof ImageRef img) {
            var shape = path.image(img.image());
            if (shape == null) {
                if (optional) return UNDEFINED_VAL;
                throw absentImage(img.image());
            }
            if (!shape.aliases.isEmpty()) return AMBIGUOUS_REF;
            return UNKNOWN_VAL;
        }
        if (owner instanceof NestedFieldRef nested) {
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN);
        }
        if (owner instanceof FreshArrayRef arr) {
            return arr.definitelyEmpty ? UNDEFINED_VAL : maybeAbsentElement(arr.elementAlias);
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
                case IMAGE_BEFORE, IMAGE_AFTER -> new ImageRef(prop);
                case "op" -> new ValueRef(definite(TapstateType.STRING), event.op(), null, null, NullKind.NONE);
                case "ts" -> new ValueRef(new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.MAY_BE_NULL, null), null, null, null, NullKind.NONE);
                case "src" -> new ValueRef(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null), null, null, null, NullKind.NONE);
                case "schema" -> new ValueRef(new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.MAY_BE_NULL, null), null, null, null, NullKind.NONE);
                default -> UNKNOWN_VAL;
            };
        }
        if (owner instanceof RecordCopyRef copyRef) {
            return switch (prop) {
                case IMAGE_BEFORE -> copyRef.before == null ? NULL_VAL : copyRef.before;
                case IMAGE_AFTER -> copyRef.after == null ? NULL_VAL : copyRef.after;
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
                throw absentImage(img.image());
            }
            var alias = shape.aliases.get(prop);
            if (alias != null) return alias;
            var input = shape.get(prop);
            if (input == null) {
                return shape.open ? UNKNOWN_VAL : UNDEFINED_VAL;
            }
            if (input.nulls() != Nulls.NULL_ONLY && NESTED_READ_TYPES.contains(input.type())) {
                boolean nonNull = input.presence() == Presence.REQUIRED && input.nulls() == Nulls.NON_NULL;
                return new NestedFieldRef(img.image(), prop, true, nonNull, input.type());
            }
            return new ValueRef(readScalarField(input), null, null, null,
                    input.nulls() == Nulls.NULL_ONLY ? NullKind.NULL_OR_UNDEFINED : NullKind.NONE);
        }
        if (owner instanceof NestedFieldRef nested) {
            if (LENGTH.equals(prop) && nested.root() && nested.rootType() == TapstateType.ARRAY) {
                return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            }
            return new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN);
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
            if (LENGTH.equals(prop)) {
                return new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            }
            int idx = parseArrayIndex(prop);
            return idx >= 0 ? readArrayElement(arrRef, idx) : UNKNOWN_VAL;
        }
        if (owner instanceof ValueRef vr) {
            if (vr.nullOrUndefined()) {
                if (optional) return UNDEFINED_VAL;
                throw unsupported("property read on null or undefined value");
            }
            if (LENGTH.equals(prop) && LENGTH_VALUE_TYPES.contains(vr.field().type())) {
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
            if (key instanceof ValueRef vr && vr.stringValue() != null) return vr.stringValue();
            int idx = arrayIndexOf(key);
            return idx >= 0 ? Integer.toString(idx) : null;
        }
        return null;
    }

    private JsModelParser.Refused absentImage(String image) {
        // A failure on one alternative cannot describe the behavior of an unvisited alternative.
        var problem = exploredAlternatives ? Diagnostic.UNSUPPORTED : Diagnostic.ABSENT_IMAGE;
        return new JsModelParser.Refused(problem, "property access on absent " + image + " image");
    }

    private Shape requireImage(String image, Path path) {
        var shape = path.image(image);
        if (shape == null) throw absentImage(image);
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
                recordThrowSite(path);
                if (ALLOWED_NEW_CONSTRUCTORS.contains(id.getName())) {
                    return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
                }
            }
            throw unsupported("unsupported constructor call");
        }

        // 2. Direct identifier call: String(...), Number(...), Boolean(...), parseInt(...), helper(...)
        if (callee instanceof IdentNode id) {
            String name = id.getName();
            boolean optionalCall = isOptional(call);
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
            boolean optional = isOptional(access) || isOptional(call);

            // Static built-in namespaces (only when unshadowed)
            if (receiverExpr instanceof IdentNode ns && !isShadowed(ns.getName(), path, fn) && !optional) {
                var nsResult = evalBuiltinNamespaceCall(ns.getName(), method, args, path, fn);
                if (nsResult != null) return nsResult;
            }

            var receiver = eval(receiverExpr, path, fn);
            if (optional && isDefinitelyNullOrUndefined(receiver, path)) {
                return UNDEFINED_VAL;
            }
            if (optional && !isDefinitelyNonNull(receiver, path)) {
                exploredAlternatives = true;
                String optKey = ":opt:" + (nextScopeId++);
                path.bindings.put(optKey, receiver);
                var nonNullPath = fork(path);
                path.bindings.remove(optKey);
                var nonNullReceiver = nonNullPath.bindings.remove(optKey);
                return joinForkedOrSkip(path, UNDEFINED_VAL, nonNullPath,
                        () -> evalMemberCallResolved(nonNullReceiver, method, args, true, nonNullPath, fn));
            }
            return evalMemberCallResolved(receiver, method, args, optional, path, fn);
        }

        // 4. Indexed call: fns[0](...), fns[0]?.(...)
        if (callee instanceof IndexNode index) {
            return evalIndexedCall(index, isOptional(index) || isOptional(call), args, path, fn);
        }

        throw unsupported(ERR_UNRESOLVED_CALL);
    }

    private Binding evalIndexedCall(IndexNode index, boolean optional, List<Expression> args, Path path, Function fn) {
        var target = evalMemberRead(index, path, fn);
        if (target instanceof FunctionRef ref) {
            var argVals = evalArgs(args, path, fn, false);
            return invokeFunction(ref, argVals, path);
        }
        if (optional && isDefinitelyNullOrUndefined(target, path)) {
            return UNDEFINED_VAL;
        }
        throw unsupported(ERR_UNRESOLVED_CALL);
    }

    private Binding evalMemberCallResolved(Binding receiver, String method, List<Expression> args, boolean optional,
            Path path, Function fn) {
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
                return new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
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

        return evalValueMethodCall(receiver, method, args, path, fn);
    }

    private List<Binding> evalArgs(List<Expression> args, Path path, Function fn, boolean allowSpread) {
        if (args.isEmpty()) return List.of();
        if (args.size() == 1) {
            return List.of(evalArg(args.getFirst(), path, fn, allowSpread));
        }
        int callArgId = nextScopeId++;
        var keys = new ArrayList<String>(args.size());
        try {
            for (int i = 0; i < args.size(); i++) {
                String key = ":arg:" + callArgId + ":" + i;
                var val = evalArg(args.get(i), path, fn, allowSpread);
                keys.add(key);
                path.bindings.put(key, val);
            }
            var argVals = new ArrayList<Binding>(keys.size());
            for (var key : keys) {
                argVals.add(path.bindings.get(key));
            }
            return argVals;
        } finally {
            for (var key : keys) path.bindings.remove(key);
        }
    }

    private Binding evalArg(Expression arg, Path path, Function fn, boolean allowSpread) {
        if (arg instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_ARGUMENT)) {
            if (!allowSpread) throw unsupported("spread arguments in function call");
            return elementOf(eval(u.getExpression(), path, fn));
        }
        return eval(arg, path, fn);
    }

    private Binding evalGlobalCall(String name, List<Expression> args, Path path, Function fn) {
        var argVals = evalArgs(args, path, fn, false);
        recordThrowSite(path);
        if (argVals.size() == 1) {
            if (JS_STRING.equals(name)) return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
            if (JS_BOOLEAN.equals(name)) return new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
            if (JS_NUMBER.equals(name)) return new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
        }
        return switch (name) {
            case "parseInt", "parseFloat" -> new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            case JS_IS_NAN, JS_IS_FINITE -> new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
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
                recordThrowSite(path);
                yield new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
            }
            case "JSON" -> {
                var argVals = evalArgs(args, path, fn, false);
                recordThrowSite(path);
                yield switch (method) {
                    case "stringify" -> {
                        invokeCallbackArg(null, method, argVals, 1, path, false);
                        yield new ValueRef(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null),
                                null, null, null, NullKind.NONE);
                    }
                    case "parse" -> {
                        invokeCallbackArg(null, method, argVals, 1, path, false);
                        yield UNKNOWN_VAL;
                    }
                    default -> throw unsupported("unsupported JSON method: " + method);
                };
            }
            case "Array" -> {
                var argVals = evalArgs(args, path, fn, "of".equals(method));
                recordThrowSite(path);
                yield switch (method) {
                    case "isArray" -> new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
                    case "from" -> {
                        if (argVals.isEmpty() || isDefinitelyNullOrUndefined(argVals.getFirst(), path)) {
                            throw unsupported("Array.from requires an array-like or iterable source");
                        }
                        Binding firstArg = argVals.getFirst();
                        boolean empty = firstArg instanceof FreshArrayRef fa && fa.definitelyEmpty;
                        Binding cbRet = empty ? null : invokeCallbackArg(firstArg, method, argVals, 1, path, false);
                        Binding alias = empty ? null : (cbRet != null ? cbRet : elementOf(firstArg));
                        yield new FreshArrayRef(alias, false, empty);
                    }
                    case "of" -> {
                        Binding alias = null;
                        for (var v : argVals) alias = joinArrayElement(alias, v);
                        List<Binding> elems = !hasSpreadArgument(args) && argVals.size() <= MAX_EXACT_ARRAY_ELEMENTS
                                ? new ArrayList<>(argVals) : null;
                        if (elems != null) charge(elems.size());
                        yield new FreshArrayRef(alias, false, argVals.isEmpty(), elems);
                    }
                    default -> throw unsupported("unsupported Array method: " + method);
                };
            }
            case JS_NUMBER -> {
                evalArgs(args, path, fn, false);
                if (NUMBER_BOOL_METHODS.contains(method)) {
                    yield new ValueRef(definite(TapstateType.BOOLEAN), null, null, null, NullKind.NONE);
                }
                if (NUMBER_PARSE_METHODS.contains(method)) {
                    yield new ValueRef(definite(TapstateType.UNKNOWN), null, null, null, NullKind.NONE);
                }
                throw unsupported("unsupported Number method: " + method);
            }
            case "Date" -> {
                evalArgs(args, path, fn, false);
                if ("now".equals(method)) yield new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
                if (DATE_PARSE_METHODS.contains(method)) {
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
            var allArgs = evalArgs(args, path, fn, false);
            var target = allArgs.getFirst();
            var sources = allArgs.subList(1, allArgs.size());
            recordThrowSite(path);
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
                for (var src : sources) checkNestedWriteValue(src, nested);
                var existing = shape.get(nested.rootField());
                if (existing == null && !shape.open) throw unsupported("Object.assign on absent nested field");
                mutateNestedRoot(path, shape, nested, existing);
                return target;
            }
            throw unsupported("Object.assign target is not an object");
        }
        evalArgs(args, path, fn, false);
        recordThrowSite(path);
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
                            throw unsupported(ERR_EVENT_ALIAS_IN_IMAGE);
                        }
                    }
                }
                if (srcObj.shape.open) {
                    target.dropRetainedAndOpen();
                    widenOpenRefs(target.aliases, targetRefs, targetImage != null);
                }
                boolean preserveRetained = targetImage == null;
                materialize(srcObj.shape).forEach((k, v) -> {
                    Field existing = target.get(k);
                    mergeFieldIntoShape(target, k, v, preserveRetained);
                    mergeAssignedRef(target.aliases, targetRefs, k, existing, v, srcObj.refProps.get(k), targetImage != null);
                });
                if (targetRefs != null && srcObj.refProps.containsKey("*")) {
                    targetRefs.put("*", AMBIGUOUS_REF);
                }
            } else if (src instanceof ImageRef srcImg) {
                var srcShape = path.image(srcImg.image());
                if (srcShape == null) continue;
                if (srcShape.open) {
                    target.dropRetainedAndOpen();
                    widenOpenRefs(target.aliases, targetRefs, targetImage != null);
                }
                boolean preserveRetained = !srcImg.maybeUndefined()
                        && (targetImage == null || srcImg.image().equals(targetImage));
                materialize(srcShape).forEach((k, v) -> {
                    Field existing = target.get(k);
                    Field eff = srcImg.maybeUndefined()
                            ? new Field(v.type(), Presence.CONDITIONAL, v.nulls(), null) : v;
                    mergeFieldIntoShape(target, k, eff, preserveRetained);
                    Binding incomingRef = srcShape.aliases.get(k);
                    if (incomingRef == null && targetRefs != null && v.nulls() != Nulls.NULL_ONLY
                            && NESTED_READ_TYPES.contains(v.type())) {
                        boolean nonNull = eff.presence() == Presence.REQUIRED && eff.nulls() == Nulls.NON_NULL;
                        incomingRef = new NestedFieldRef(srcImg.image(), k, true, nonNull, v.type());
                    }
                    mergeAssignedRef(target.aliases, targetRefs, k, existing, eff, incomingRef, targetImage != null);
                });
            } else if (src instanceof ValueRef vr && vr.nullOrUndefined()) {
                // Object.assign ignores null and undefined sources.
            } else {
                if (targetImage != null && containsEventAlias(src)) {
                    throw unsupported(ERR_EVENT_ALIAS_IN_IMAGE);
                }
                // Spreading an opaque or nested source can overwrite arbitrary properties.
                target.dropRetainedAndOpen();
                widenOpenRefs(target.aliases, targetRefs, targetImage != null);
                if (targetRefs != null && isTrackedPropValue(src)) {
                    targetRefs.put("*", AMBIGUOUS_REF);
                }
            }
        }
    }

    private void widenOpenRefs(Map<String, Binding> targetAliases, Map<String, Binding> targetRefs, boolean isImage) {
        widenOpenRefMap(targetAliases, isImage);
        if (targetRefs != null) {
            widenOpenRefMap(targetRefs, false);
        }
    }

    private void widenOpenRefMap(Map<String, Binding> refs, boolean isImage) {
        var keys = new ArrayList<>(refs.keySet());
        for (var k : keys) {
            if ("*".equals(k)) continue;
            Binding joined = joinBinding(refs.get(k), UNKNOWN_VAL);
            if (isImage) {
                if (containsEventAlias(joined)) throw unsupported(ERR_EVENT_ALIAS_IN_IMAGE);
                if (isTrackedImageAlias(joined)) refs.put(k, joined);
                else refs.remove(k);
            } else if (isTrackedPropValue(joined)) {
                refs.put(k, joined);
            } else {
                refs.remove(k);
            }
        }
    }

    private void mergeAssignedRef(Map<String, Binding> targetAliases, Map<String, Binding> targetRefs, String key,
            Field existingField, Field incomingField, Binding incomingRef, boolean isImage) {
        Binding incomingBinding = incomingRef != null ? incomingRef
                : new ValueRef(readScalarField(incomingField), null, null, null,
                        incomingField.nulls() == Nulls.NULL_ONLY ? NullKind.NULL_OR_UNDEFINED : NullKind.NONE);
        if (incomingField.presence() == Presence.REQUIRED) {
            if (isImage) {
                if (incomingRef != null && isTrackedImageAlias(incomingRef)) targetAliases.put(key, incomingRef);
                else targetAliases.remove(key);
            }
            if (targetRefs != null) {
                if (incomingRef != null && isTrackedPropValue(incomingRef)) targetRefs.put(key, incomingRef);
                else targetRefs.remove(key);
            }
            return;
        }
        if (isImage && (targetAliases.containsKey(key) || (incomingRef != null && isTrackedImageAlias(incomingRef)))) {
            Binding prev = targetAliases.getOrDefault(key, existingField == null ? UNDEFINED_VAL : UNKNOWN_VAL);
            Binding joined = joinBinding(prev, incomingBinding);
            if (containsEventAlias(joined)) throw unsupported(ERR_EVENT_ALIAS_IN_IMAGE);
            if (isTrackedImageAlias(joined)) targetAliases.put(key, joined);
            else targetAliases.remove(key);
        }
        if (targetRefs != null && (targetRefs.containsKey(key) || incomingRef != null)) {
            Binding prev = targetRefs.getOrDefault(key, existingField == null ? UNDEFINED_VAL : UNKNOWN_VAL);
            Binding joined = joinBinding(prev, incomingBinding);
            if (isTrackedPropValue(joined)) targetRefs.put(key, joined);
            else targetRefs.remove(key);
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

    /** Executes the callback argument at {@code callbackArgIndex} to a fixed point so multi-iteration effects stay sound. */
    private Binding invokeCallbackArg(Binding receiver, String method, List<Binding> argVals, int callbackArgIndex,
            Path path, boolean requireCallback) {
        if (callbackArgIndex >= argVals.size()) return null;
        var argVal = argVals.get(callbackArgIndex);
        if (argVal instanceof AmbiguousRef) {
            throw unsupported("ambiguous callback argument");
        }
        if (!(argVal instanceof FunctionRef cb)) {
            if (requireCallback && !isDefinitelyNullOrUndefined(argVal, path)) {
                throw unsupported("opaque callback function");
            }
            return null;
        }
        boolean isReduce = M_REDUCE.equals(method) || M_REDUCE_RIGHT.equals(method);
        boolean isSort = "sort".equals(method) || M_TO_SORTED.equals(method);
        boolean isIterMethod = (CALLBACK_METHODS.contains(method) || "from".equals(method)) && !isReduce && !isSort;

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
                try {
                    Binding ret = invokeFunction(cb, cbArgs, clone);
                    if (!(M_FLAT_MAP.equals(method) && ret instanceof FreshArrayRef fa && fa.definitelyEmpty)) {
                        Binding item = M_FLAT_MAP.equals(method) ? flattenOneLevel(ret) : ret;
                        Binding prevRet = clone.bindings.get(retKey);
                        clone.bindings.put(retKey, prevRet == null ? item : joinBinding(prevRet, item));
                    }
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
                } catch (HelperThrowSignal ignored) {
                    // Thrown path was already recorded in the enclosing catch scope.
                }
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
        return isReduce ? finalAcc : finalRet;
    }

    private TapstateType receiverType(Binding receiver) {
        if (receiver instanceof ValueRef vr) return vr.field().type();
        if (receiver instanceof FreshArrayRef) return TapstateType.ARRAY;
        if (receiver instanceof ObjectShapeRef || receiver instanceof RecordCopyRef) return TapstateType.MAP;
        if (receiver instanceof NestedFieldRef nested && nested.root()) return nested.rootType();
        return TapstateType.UNKNOWN;
    }

    private Binding evalValueMethodCall(Binding receiver, String method, List<Expression> args, Path path, Function fn) {
        String recvKey = ":recv:" + (nextScopeId++);
        path.bindings.put(recvKey, receiver);
        List<Binding> argVals;
        Binding cbRet = null;
        try {
            argVals = evalArgs(args, path, fn, SPREAD_RECEIVER_METHODS.contains(method));
            recordThrowSite(path);
            if (CALLBACK_METHODS.contains(method)) {
                cbRet = invokeCallbackArg(path.bindings.get(recvKey), method, argVals, 0, path,
                        !OPTIONAL_CALLBACK_ARG_METHODS.contains(method));
            } else if (REPLACER_CALLBACK_METHODS.contains(method)) {
                cbRet = invokeCallbackArg(path.bindings.get(recvKey), method, argVals, 1, path, false);
            }
            receiver = path.bindings.get(recvKey);
        } finally {
            path.bindings.remove(recvKey);
        }

        if (MUTATING_ARRAY_METHODS.contains(method)) {
            return evalMutatingArrayMethod(receiver, method, argVals, hasSpreadArgument(args), path);
        }
        if ("slice".equals(method) || "at".equals(method) || M_CONCAT.equals(method)) {
            return evalReceiverSpecializedMethod(receiver, method, argVals, hasSpreadArgument(args));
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
            return switch (method) {
                case "split" -> new FreshArrayRef(new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE), false);
                case "map" -> new FreshArrayRef(cbRet == null ? UNKNOWN_VAL : cbRet, false);
                case M_FLAT_MAP -> cbRet == null
                        ? new FreshArrayRef(null, false, true)
                        : new FreshArrayRef(cbRet, false);
                case "toSpliced" -> {
                    Binding alias = receiver instanceof FreshArrayRef fa && fa.definitelyEmpty ? null : elementOf(receiver);
                    for (int i = 2; i < argVals.size(); i++) alias = joinArrayElement(alias, argVals.get(i));
                    yield new FreshArrayRef(alias, false, alias == null);
                }
                default -> new FreshArrayRef(elementOf(receiver), false);
            };
        }
        if (PURE_UNKNOWN_METHODS.contains(method)) {
            return switch (method) {
                case "find", M_FIND_LAST -> maybeAbsentElement(elementOf(receiver));
                case M_REDUCE, M_REDUCE_RIGHT -> cbRet == null ? UNKNOWN_VAL : cbRet;
                case M_VALUE_OF -> receiver;
                case M_FOR_EACH -> UNDEFINED_VAL;
                default -> UNKNOWN_VAL;
            };
        }
        throw unsupported("unresolved method call: " + method);
    }

    private Binding flattenOneLevel(Binding cbRet) {
        if (cbRet == null) return UNKNOWN_VAL;
        if (cbRet instanceof FreshArrayRef fa) {
            return fa.elementAlias == null ? UNKNOWN_VAL : fa.elementAlias;
        }
        if (cbRet instanceof NestedFieldRef nested) {
            return elementOf(nested);
        }
        if (cbRet instanceof AmbiguousRef) {
            return AMBIGUOUS_REF;
        }
        if (cbRet instanceof ValueRef vr) {
            return CONCAT_SPREADABLE_TYPES.contains(vr.field().type()) ? UNKNOWN_VAL : vr;
        }
        return cbRet;
    }

    private Binding evalMutatingArrayMethod(Binding receiver, String method, List<Binding> argVals, boolean hasSpread,
            Path path) {
        if (receiver instanceof NestedFieldRef nested) {
            var shape = requireImage(nested.image(), path);
            for (var v : argVals) checkNestedWriteValue(v, nested);
            mutateNestedRoot(path, shape, nested, shape.get(nested.rootField()));
        } else if (receiver instanceof FreshArrayRef arr) {
            if (arr.frozen) throw unsupported("mutation of top-level constant array");
            if ("push".equals(method) && !hasSpread && arr.elements != null
                    && arr.elements.size() + argVals.size() <= MAX_EXACT_ARRAY_ELEMENTS) {
                charge(argVals.size());
                var updated = new ArrayList<Binding>(arr.elements.size() + argVals.size());
                updated.addAll(arr.elements);
                updated.addAll(argVals);
                arr.elements = updated;
                if (!argVals.isEmpty()) arr.definitelyEmpty = false;
                for (var v : argVals) arr.elementAlias = joinArrayElement(arr.elementAlias, v);
            } else {
                arr.elements = null;
                if (MUTATING_INSERT_METHODS.contains(method)) {
                    int start = M_SPLICE.equals(method) ? 2 : 0;
                    int end = "fill".equals(method) ? Math.min(1, argVals.size()) : argVals.size();
                    if (start < end) arr.definitelyEmpty = false;
                    for (int i = start; i < end; i++) {
                        var v = argVals.get(i);
                        arr.elementAlias = joinArrayElement(arr.elementAlias, v);
                    }
                }
            }
        } else {
            throw unsupported("mutating array method on untracked receiver: " + method);
        }
        return switch (method) {
            case "push", M_UNSHIFT -> new ValueRef(definite(TapstateType.INT64), null, null, null, NullKind.NONE);
            case "pop", "shift" -> maybeAbsentElement(elementOf(receiver));
            case M_SPLICE -> new FreshArrayRef(elementOf(receiver), false);
            default -> receiver;
        };
    }

    private Binding evalReceiverSpecializedMethod(Binding receiver, String method, List<Binding> argVals,
            boolean hasSpread) {
        var type = receiverType(receiver);
        if (M_CONCAT.equals(method)) {
            if (type == TapstateType.STRING) {
                return new ValueRef(definite(TapstateType.STRING), null, null, null, NullKind.NONE);
            }
            if (type == TapstateType.ARRAY) {
                return evalArrayConcat(receiver, argVals, hasSpread);
            }
            if (receiver instanceof NestedFieldRef nested && argVals.stream().noneMatch(JsOutputAnalysis::hasLiveAlias)) {
                return new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN);
            }
            return hasLiveAlias(receiver) || argVals.stream().anyMatch(JsOutputAnalysis::hasLiveAlias)
                    ? AMBIGUOUS_REF : UNKNOWN_VAL;
        }
        boolean isAt = "at".equals(method);
        if (type == TapstateType.STRING) {
            return new ValueRef(isAt
                    ? new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null)
                    : definite(TapstateType.STRING), null, null, null, NullKind.NONE);
        }
        if (type == TapstateType.ARRAY) {
            return isAt ? maybeAbsentElement(elementOf(receiver))
                    : new FreshArrayRef(elementOf(receiver), false);
        }
        return receiver instanceof NestedFieldRef nested
                ? new NestedFieldRef(nested.image(), nested.rootField(), false, false, TapstateType.UNKNOWN) : UNKNOWN_VAL;
    }

    private FreshArrayRef evalArrayConcat(Binding receiver, List<Binding> argVals, boolean hasSpread) {
        Binding alias = receiver instanceof FreshArrayRef fa && fa.definitelyEmpty ? null : elementOf(receiver);
        boolean definitelyEmpty = receiver instanceof FreshArrayRef fa && fa.definitelyEmpty;
        List<Binding> positional = !hasSpread && receiver instanceof FreshArrayRef fa && fa.elements != null
                ? new ArrayList<>(fa.elements) : null;
        if (positional != null) charge(positional.size());
        for (var arg : argVals) {
            if (arg instanceof FreshArrayRef argArr) {
                if (!argArr.definitelyEmpty) definitelyEmpty = false;
                positional = appendSpreadPositional(positional, argArr);
                alias = joinArrayElement(alias, elementOf(argArr));
            } else if (mayBeConcatSpreadableArray(arg)) {
                definitelyEmpty = false;
                positional = null;
                alias = joinArrayElement(alias, arg instanceof NestedFieldRef ? elementOf(arg) : arg);
            } else {
                definitelyEmpty = false;
                positional = appendPositional(positional, arg);
                alias = joinArrayElement(alias, arg);
            }
        }
        return new FreshArrayRef(alias, false, definitelyEmpty, positional);
    }

    private static boolean mayBeConcatSpreadableArray(Binding binding) {
        if (binding instanceof NestedFieldRef || binding instanceof AmbiguousRef) return true;
        return binding instanceof ValueRef vr && CONCAT_SPREADABLE_TYPES.contains(vr.field().type());
    }

    private boolean useTopLevelScopeForCall(FunctionRef ref) {
        if (ref.topLevel()) return true;
        int declIdx = -1;
        for (int i = scopeStack.size() - 1; i >= 0; i--) {
            if (scopeStack.get(i).id() == ref.declScopeId()) {
                declIdx = i;
                break;
            }
        }
        int curActId = scopeStack.isEmpty() ? -1 : scopeStack.getLast().activationId();
        if (declIdx >= 0 && ref.declActivationId() == curActId) {
            boolean shadowed = false;
            for (int j = declIdx + 1; j < scopeStack.size(); j++) {
                for (var name : ref.meta().freeVars()) {
                    if (scopeStack.get(j).declaredNames().contains(name)) {
                        shadowed = true;
                        break;
                    }
                }
                if (shadowed) break;
            }
            if (!shadowed) return false;
        }
        if (ref.pureTopLevelCapture()) return true;
        throw unsupported("closure captures binding from an inactive or shadowed lexical scope");
    }

    private Binding invokeFunction(FunctionRef ref, List<Binding> argVals, Path path) {
        if (++callDepth > MAX_CALL_DEPTH) throw limit("JavaScript helper call depth exceeded");
        boolean topLevelScope = useTopLevelScopeForCall(ref);
        var meta = ref.meta();
        int calleeScope = pushActivationScope(meta, topLevelScope);
        try {
            int callId = nextScopeId++;
            String prefix = ":c:" + callId + ":";
            boolean savedEnded = path.ended;
            boolean savedBroken = path.broken;
            boolean savedContinued = path.continued;
            boolean savedThrown = path.thrown;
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

            if (topLevelScope) {
                for (var name : callerJsKeys) path.bindings.remove(name);
                path.bindings.putAll(helpers);
                path.bindings.putAll(topLevelBindings);
            }
            hoistFunctionBindings(path, meta);
            bindLocalFunctions(path, meta);
            for (int i = 0; i < meta.params().size(); i++) {
                path.bindings.put(meta.params().get(i), i < argVals.size() ? argVals.get(i) : UNDEFINED_VAL);
            }
            path.ended = false;
            path.broken = false;
            path.continued = false;
            path.thrown = false;
            path.returnValue = null;
            path.deferredReturn = null;

            pushCatchFloor();
            var results = walkFunctionBody(ref.node().getBody(), List.of(path), meta);
            unwindCatchCall(prefix, topLevelScope, meta);
            Path joinedPath = null;
            Path joinedThrown = null;
            boolean acrossFinally = !catchScopes.isEmpty() && this.finallyDepth > catchScopes.getLast().finallyDepth;
            for (var out : results) {
                if (out.thrown) {
                    if (catchScopes.isEmpty()) {
                        throw unsupported("uncaught throw in helper function");
                    }
                    restoreCallerBindings(out.bindings, out.bindings, prefix, topLevelScope, meta);
                    out.ended = false;
                    out.broken = false;
                    out.continued = false;
                    out.thrown = false;
                    out.deferredReturn = null;
                    var scope = catchScopes.getLast();
                    stripTransientKeys(out.bindings, scope.startScopeId);
                    if (!acrossFinally) {
                        addCatchEntry(scope, fork(out));
                    }
                    if (joinedThrown == null) joinedThrown = out;
                    else joinedThrown = joinTwo(joinedThrown, out);
                    continue;
                }
                Binding ret = out.ended && out.returnValue != null ? out.returnValue : UNDEFINED_VAL;
                out.ended = savedEnded;
                out.broken = savedBroken;
                out.continued = savedContinued;
                out.thrown = savedThrown;
                out.returnValue = ret;
                out.deferredReturn = savedDeferred;
                if (joinedPath == null) joinedPath = out;
                else joinedPath = joinTwo(joinedPath, out);
            }
            if (joinedPath == null && joinedThrown != null) {
                copyPathState(path, joinedThrown);
                path.ended = savedEnded;
                path.broken = savedBroken;
                path.continued = savedContinued;
                path.returnValue = savedReturn;
                path.deferredReturn = savedDeferred;
                throw new HelperThrowSignal();
            }
            if (acrossFinally && joinedThrown != null) {
                throw unsupported("conditional helper throw across finally block");
            }
            Binding joinedReturn = joinedPath != null ? joinedPath.returnValue : UNDEFINED_VAL;
            if (joinedPath != null && joinedPath != path) {
                path.before = joinedPath.before;
                path.after = joinedPath.after;
                path.minEmissions = joinedPath.minEmissions;
                path.maxEmissions = joinedPath.maxEmissions;
            }
            var calleeFinalBindings = joinedPath != null ? joinedPath.bindings : path.bindings;
            restoreCallerBindings(calleeFinalBindings, path.bindings, prefix, topLevelScope, meta);
            path.ended = savedEnded;
            path.broken = savedBroken;
            path.continued = savedContinued;
            path.thrown = savedThrown;
            path.returnValue = savedReturn;
            path.deferredReturn = savedDeferred;
            return joinedReturn == null ? UNDEFINED_VAL : joinedReturn;
        } finally {
            popLexicalScope(calleeScope);
            callDepth--;
        }
    }

    private static void restoreCallerBindings(Map<String, Binding> source, Map<String, Binding> target,
            String prefix, boolean topLevelScope, Function meta) {
        var restored = new HashMap<String, Binding>();
        // Preserve enclosing synthetic keys untouched (with all in-place updates from fork/merge).
        source.forEach((k, v) -> {
            if (k.startsWith(":") && !k.startsWith(prefix)) {
                restored.put(k, v);
            }
        });
        // Restore caller JS bindings; keep reassignments to captured outer variables made by closures.
        source.forEach((k, stashed) -> {
            if (!k.startsWith(prefix)) return;
            String name = k.substring(prefix.length());
            if (!topLevelScope && !meta.bindings().contains(name) && source.containsKey(name)) {
                restored.put(name, source.get(name));
            } else {
                restored.put(name, stashed);
            }
        });
        target.clear();
        target.putAll(restored);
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
            if (img.maybeUndefined()) return UNKNOWN;
            return path.image(img.image()) == null ? NULL : definite(TapstateType.MAP);
        }
        if (binding instanceof NestedFieldRef nested) {
            var type = nested.root() && NESTED_ASSIGN_KEEP_TYPES.contains(nested.rootType())
                    ? nested.rootType() : TapstateType.UNKNOWN;
            return new Field(type, Presence.REQUIRED, nested.nonNull() ? Nulls.NON_NULL : Nulls.MAY_BE_NULL, null);
        }
        return UNKNOWN;
    }

    private static Binding stripRetained(Binding binding) {
        if (binding instanceof ValueRef vr) {
            return new ValueRef(new Field(vr.field().type(), Presence.REQUIRED, vr.field().nulls(), null),
                    vr.stringValue(), vr.boolValue(), vr.numberValue(), vr.nullKind());
        }
        return binding;
    }

    private NullKind nullKindOf(Binding binding, Path path) {
        if (binding instanceof ValueRef vr) return vr.nullKind();
        if (binding instanceof ImageRef img) {
            if (path.image(img.image()) == null) {
                return img.maybeUndefined() ? NullKind.NULL_OR_UNDEFINED : NullKind.NULL;
            }
            return NullKind.NONE;
        }
        return NullKind.NONE;
    }

    private boolean isDefinitelyNullOrUndefined(Binding binding, Path path) {
        return nullKindOf(binding, path) != NullKind.NONE;
    }

    private static boolean isDefinitelyUndefined(Binding binding) {
        return binding == null || (binding instanceof ValueRef vr && vr.nullKind() == NullKind.UNDEFINED);
    }

    private boolean isDefinitelyDefined(Binding binding, Path path) {
        if (binding == null) return false;
        if (binding instanceof ValueRef vr) {
            return vr.nullKind() == NullKind.NULL
                    || (vr.nullKind() == NullKind.NONE && vr.field().nulls() == Nulls.NON_NULL);
        }
        if (binding instanceof ImageRef img) return !img.maybeUndefined();
        if (binding instanceof NestedFieldRef nested) return nested.nonNull();
        return binding.alwaysTruthy();
    }

    private boolean isDefinitelyNonNull(Binding binding, Path path) {
        if (binding instanceof ValueRef vr) return !vr.nullOrUndefined() && vr.field().nulls() == Nulls.NON_NULL;
        if (binding instanceof ImageRef img) return !img.maybeUndefined() && path.image(img.image()) != null;
        if (binding instanceof NestedFieldRef nested) return nested.nonNull();
        return binding != null && binding.alwaysTruthy();
    }

    private enum Truth {
        TRUE, FALSE, UNKNOWN;

        static Truth of(boolean value) { return value ? TRUE : FALSE; }

        Boolean toBoolean() {
            return switch (this) {
                case TRUE -> Boolean.TRUE;
                case FALSE -> Boolean.FALSE;
                case UNKNOWN -> null;
            };
        }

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
        if (expr instanceof BinaryNode binary && (binary.isTokenType(TokenType.AND) || binary.isTokenType(TokenType.OR))) {
            Truth shortCircuit = binary.isTokenType(TokenType.AND) ? Truth.FALSE : Truth.TRUE;
            Truth left = truth(binary.getLhs(), path, fn);
            if (left == shortCircuit) return shortCircuit;
            if (left == shortCircuit.negate()) return truth(binary.getRhs(), path, fn);
            exploredAlternatives = true;
            var rightPath = fork(path);
            try {
                Truth right = truth(binary.getRhs(), rightPath, fn);
                joinTwo(path, rightPath);
                return right == shortCircuit ? shortCircuit : Truth.UNKNOWN;
            } catch (HelperThrowSignal ignored) {
                return shortCircuit;
            }
        }
        if (expr instanceof BinaryNode comparison && EQUALITY_OPS.contains(comparison.tokenType())) {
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
        Truth eq = compareBindings(lhs, rhs, strict, path);
        return positive ? eq : eq.negate();
    }

    private Truth compareBindings(Binding lhs, Binding rhs, boolean strict, Path path) {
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
            if (!strict) return Truth.TRUE;
            if ((lk == NullKind.NULL && rk == NullKind.NULL) || (lk == NullKind.UNDEFINED && rk == NullKind.UNDEFINED)) {
                return Truth.TRUE;
            }
            if ((lk == NullKind.NULL && rk == NullKind.UNDEFINED) || (lk == NullKind.UNDEFINED && rk == NullKind.NULL)) {
                return Truth.FALSE;
            }
            return Truth.UNKNOWN;
        }
        if ((lk != NullKind.NONE && isDefinitelyNonNull(rhs, path))
                || (rk != NullKind.NONE && isDefinitelyNonNull(lhs, path))) {
            return Truth.FALSE;
        }
        return Truth.UNKNOWN;
    }

    private Truth truthOfBinding(Binding value, Path path) {
        if (value instanceof ImageRef img) {
            if (path.image(img.image()) == null) return Truth.FALSE;
            return img.maybeUndefined() ? Truth.UNKNOWN : Truth.TRUE;
        }
        if (value.alwaysTruthy()) return Truth.TRUE;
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
        return Truth.UNKNOWN;
    }

    private Binding captureEmit(Expression expr, Path path, Function fn) {
        expr = unwrap(expr);
        if (expr instanceof IdentNode id && path.bindings.get(id.getName()) instanceof RecordRef) {
            return RECORD_REF;
        }
        if (expr instanceof ObjectNode recordNode) {
            return parseRecordLiteral(recordNode, path, fn, true);
        }
        var evaluated = eval(expr, path, fn);
        if (evaluated instanceof RecordRef) {
            return RECORD_REF;
        }
        if (evaluated instanceof RecordCopyRef copyRef && copyRef.validMetadata) {
            return copyRef;
        }
        throw unsupported("unsupported returned or emitted record");
    }

    private void emitDeferred(Binding deferred, Path path) {
        if (deferred instanceof RecordRef) {
            before.add(stripMutatedSlots(path.before, path.mutatedNestedSlots));
            after.add(stripMutatedSlots(path.after, path.mutatedNestedSlots));
        } else if (deferred instanceof RecordCopyRef copyRef && copyRef.validMetadata) {
            before.add(toImageShape(copyRef.before == null ? NULL_VAL : copyRef.before, path));
            after.add(toImageShape(copyRef.after == null ? NULL_VAL : copyRef.after, path));
        } else {
            throw unsupported("unsupported returned or emitted record");
        }
        path.minEmissions++;
        path.maxEmissions++;
    }

    private void emit(Expression expr, Path path, Function fn) {
        emitDeferred(captureEmit(expr, path, fn), path);
    }

    private boolean isVerbatimRecordMetadata(Expression expr, String key, Path path) {
        if (expr instanceof AccessNode access && !isOptional(access)
                && key.equals(access.getProperty()) && access.getBase() instanceof IdentNode id
                && path.bindings.get(id.getName()) instanceof RecordRef) {
            return true;
        }
        return "op".equals(key) && expr instanceof LiteralNode<?> lit && lit.isString()
                && event.op().equals(lit.getString());
    }

    private Shape toImageShape(Binding binding, Path path) {
        if (binding == null || isDefinitelyNullOrUndefined(binding, path)) return null;
        if (binding instanceof ImageRef img && !img.maybeUndefined()) {
            return stripMutatedSlots(path.image(img.image()), path.mutatedNestedSlots);
        }
        if (binding instanceof ObjectShapeRef objRef) {
            var aliases = new HashMap<String, Binding>(objRef.shape.aliases);
            for (var entry : objRef.refProps.entrySet()) {
                if (containsEventAlias(entry.getValue())) {
                    throw unsupported(ERR_EVENT_ALIAS_IN_IMAGE);
                }
                if (isTrackedImageAlias(entry.getValue())) {
                    aliases.put(entry.getKey(), entry.getValue());
                }
            }
            var shape = new Shape(objRef.shape.base, new LinkedHashMap<>(objRef.shape.overlay), aliases, objRef.shape.open);
            return stripMutatedSlots(shape, path.mutatedNestedSlots);
        }
        throw unsupported("constructed image must be an object");
    }

    private Binding evalObjectLiteral(ObjectNode object, Path path, Function fn) {
        for (var property : object.getElements()) {
            if (isSpreadProperty(property)) {
                var target = unwrap(spreadTarget(property));
                if (target instanceof IdentNode id && (path.bindings.get(id.getName()) instanceof RecordRef
                        || path.bindings.get(id.getName()) instanceof RecordCopyRef)) {
                    return parseRecordLiteral(object, path, fn, false);
                }
            }
        }
        return objectFields(object, path, fn);
    }

    private static <T extends Binding> T pinnedBinding(Path path, String key, Class<T> type) {
        return type.cast(Objects.requireNonNull(path.bindings.get(key), key));
    }

    private RecordCopyRef parseRecordLiteral(ObjectNode recordNode, Path path, Function fn, boolean strict) {
        String recKey = ":rec:" + (nextScopeId++);
        path.bindings.put(recKey, new RecordCopyRef(NULL_VAL, NULL_VAL, true, false));
        try {
            for (var property : recordNode.getElements()) {
                if (isSpreadProperty(property)) {
                    var spreadVal = eval(spreadTarget(property), path, fn);
                    var copy = pinnedBinding(path, recKey, RecordCopyRef.class);
                    if (spreadVal instanceof RecordRef) {
                        copy.before = new ImageRef(IMAGE_BEFORE);
                        copy.after = new ImageRef(IMAGE_AFTER);
                    } else if (spreadVal instanceof RecordCopyRef copyRef && (!strict || copyRef.validMetadata)) {
                        copy.before = copyRef.before == null ? NULL_VAL : copyRef.before;
                        copy.after = copyRef.after == null ? NULL_VAL : copyRef.after;
                        copy.validMetadata &= copyRef.validMetadata;
                    } else if (strict) {
                        throw unsupported("unsupported spread in emitted record");
                    } else {
                        copy.validMetadata = false;
                    }
                } else if (property.isAccessor() || property.isProto()) {
                    throw unsupported("accessor or __proto__ property");
                } else if (property.isComputed()) {
                    if (strict) throw unsupported("computed, spread or accessor property");
                    var keyVal = eval(property.getKey(), path, fn);
                    var val = eval(property.getValue(), path, fn);
                    String key = keyVal instanceof ValueRef kv ? kv.stringValue() : null;
                    checkCoercionHookWrite(key, val);
                    pinnedBinding(path, recKey, RecordCopyRef.class).validMetadata = false;
                } else {
                    String key = propertyName(property);
                    if (IMAGE_BEFORE.equals(key)) {
                        var val = eval(property.getValue(), path, fn);
                        pinnedBinding(path, recKey, RecordCopyRef.class).before = val;
                    } else if (IMAGE_AFTER.equals(key)) {
                        var val = eval(property.getValue(), path, fn);
                        pinnedBinding(path, recKey, RecordCopyRef.class).after = val;
                    } else if (RECORD_META_KEYS.contains(key)) {
                        var value = unwrap(property.getValue());
                        if (!nullLiteral(value) && !isVerbatimRecordMetadata(value, key, path)) {
                            if (strict) throw unsupported("computed record metadata");
                            eval(property.getValue(), path, fn);
                            pinnedBinding(path, recKey, RecordCopyRef.class).validMetadata = false;
                        }
                    } else {
                        var val = eval(property.getValue(), path, fn);
                        checkCoercionHookWrite(key, val);
                    }
                }
            }
            return pinnedBinding(path, recKey, RecordCopyRef.class);
        } finally {
            path.bindings.remove(recKey);
        }
    }

    private void putObjectProperty(Shape shape, Map<String, Binding> refProps, String key, Binding valBinding,
            Path path, boolean invalidateOnDynamic) {
        checkCoercionHookWrite(key, valBinding);
        if (key == null) {
            if (invalidateOnDynamic) shape.invalidate();
            else shape.dropRetainedAndOpen();
            widenOpenRefs(shape.aliases, refProps, false);
            if (isTrackedPropValue(valBinding)) refProps.put("*", AMBIGUOUS_REF);
            return;
        }
        shape.put(key, toAssignedField(valBinding, path));
        if (isTrackedPropValue(valBinding)) refProps.put(key, valBinding);
        else refProps.remove(key);
    }

    private ObjectShapeRef objectFields(ObjectNode object, Path path, Function fn) {
        String objKey = ":obj:" + (nextScopeId++);
        path.bindings.put(objKey, new ObjectShapeRef(
                new Shape(Map.of(), new LinkedHashMap<>(), new HashMap<>(), false), new HashMap<>(), false));
        try {
            for (var property : object.getElements()) {
                if (isSpreadProperty(property)) {
                    var spreadVal = eval(spreadTarget(property), path, fn);
                    var cur = pinnedBinding(path, objKey, ObjectShapeRef.class);
                    applyAssignSources(cur.shape, cur.refProps, List.of(spreadVal), path, null);
                } else if (property.isAccessor() || property.isProto()) {
                    throw unsupported("accessor or __proto__ property");
                } else if (property.isComputed()) {
                    var keyVal = eval(property.getKey(), path, fn);
                    var valBinding = eval(property.getValue(), path, fn);
                    String key = keyVal instanceof ValueRef kv ? kv.stringValue() : null;
                    var cur = pinnedBinding(path, objKey, ObjectShapeRef.class);
                    putObjectProperty(cur.shape, cur.refProps, key, valBinding, path, false);
                } else {
                    String key = propertyName(property);
                    var valBinding = eval(property.getValue(), path, fn);
                    var cur = pinnedBinding(path, objKey, ObjectShapeRef.class);
                    putObjectProperty(cur.shape, cur.refProps, key, valBinding, path, false);
                }
            }
            return pinnedBinding(path, objKey, ObjectShapeRef.class);
        } finally {
            path.bindings.remove(objKey);
        }
    }

    private static boolean isSpreadProperty(PropertyNode property) {
        return property.isRest()
                || (property.getKey() instanceof UnaryNode u && u.isTokenType(TokenType.SPREAD_OBJECT));
    }

    private static Expression spreadTarget(PropertyNode property) {
        var expr = property.getKey();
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
        return expr instanceof IdentNode id && UNDEFINED.equals(id.getName()) && !isShadowed(UNDEFINED, path, fn);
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
