package io.tapstate.core.dsl;

import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.CelValidationException;
import dev.cel.common.CelValidationResult;
import dev.cel.common.ast.CelExpr;
import dev.cel.common.navigation.CelNavigableAst;
import dev.cel.common.navigation.CelNavigableExpr;
import dev.cel.common.types.CelType;
import dev.cel.common.types.CelTypeProvider;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.OpaqueType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import dev.cel.common.types.StructTypeReference;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerBuilder;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import dev.cel.parser.Operator;
import io.tapstate.core.common.TapstateType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Compiles + type-checks the row expressions (CEL): the single place the cel-java dependency is
 * touched for compilation. It does not evaluate — evaluation is the runtime layer's concern — but
 * it serves both sides from one compiler environment: the validate layer takes the diagnostic
 * string ({@link #predicateError} / {@link #valueError}), the runtime layer takes the checked AST
 * it then evaluates ({@link #predicateAst} / {@link #valueAst}). Sharing the one environment is
 * what guarantees an expression that type-checks at validate time is the same one that evaluates at
 * runtime — the two can never drift.
 *
 * <p>Expressions bind the event envelope as their root: {@code op} / {@code ts} / {@code src} are
 * scalars, {@code before} / {@code after} / {@code schema} are maps. The function environment is the
 * CEL standard library (with the standard macros {@code has} / {@code exists} / {@code all} /
 * {@code map} / {@code filter}) plus the clock functions ({@code now()}, {@code today(zone)}, and the
 * calendar arithmetic {@link RowClock} describes). Two shapes:
 * a predicate must compile to {@code bool}; a computed value may compile to any type.
 *
 * <p>The row's columns are typed in one of two ways, and the difference is the whole point of the
 * split:
 * <ul>
 *   <li><b>Untyped</b> ({@link #predicateError} / {@link #valueError}) — no source is known, so
 *       {@code after.region} resolves to {@code dyn}. A typo in a top-level envelope name is still
 *       caught; a column-level type error cannot be.</li>
 *   <li><b>Typed</b> ({@link #typedPredicateError} / {@link #typedValueError}) — a discovered source
 *       has resolved each column's type, so {@code after.amount} carries it. An operation the column
 *       cannot survive then fails to compile rather than reaching the runtime.</li>
 * </ul>
 *
 * <p>A tapstate type becomes a CEL type only where CEL represents it exactly. Everything else — an
 * exact fixed-point number, the temporal shapes, a value that is only known to be JSON — becomes a
 * named opaque type instead, which carries the value through unchanged without guessing an
 * approximation. For exact fixed-point numbers ({@link TapstateType#DECIMAL}), safe exact
 * comparisons (ordering and equality across decimals, integers, unsigned integers, and floating-point
 * values) are declared, while arithmetic and computed decimal results without declared bounds remain
 * refused. Other opaque types (temporal shapes, JSON, and unknown) match no operator overloads, so
 * computing on them is refused and the diagnostic names the type. The one exception among those is
 * ordering two values of the same temporal type, which is exact without a zone.
 *
 * <p>A column the source model does not carry stays {@code dyn} and compiles. For a source whose
 * model comes from sampling, a column missing from the model is a normal state rather than an error,
 * so refusing it would turn a correct pipeline into an authoring failure.
 */
public final class RowExpressions {

    private RowExpressions() {
    }

    /** {@code now()}: the moment the row is processed, as a timestamp. */
    private static final CelFunctionDecl NOW = CelFunctionDecl.newFunctionDeclaration(
            "now", CelOverloadDecl.newGlobalOverload(RowClock.NOW_OVERLOAD, SimpleType.TIMESTAMP));

    /**
     * The calendar functions beside {@code now()}: {@code today(zone)}, date arithmetic and the day a date and
     * time falls on. Each returns a tapstate date, so its result orders against a DATE column like another
     * DATE does. {@link RowClock} says what each computes.
     */
    private static List<CelFunctionDecl> calendarFunctions() {
        CelType date = opaqueTypeOf(TapstateType.DATE);
        CelType datetime = opaqueTypeOf(TapstateType.DATETIME);
        return List.of(
                CelFunctionDecl.newFunctionDeclaration(RowClock.TODAY,
                        CelOverloadDecl.newGlobalOverload(RowClock.TODAY_OVERLOAD, date, SimpleType.STRING)),
                CelFunctionDecl.newFunctionDeclaration(RowClock.ADD_DAYS,
                        CelOverloadDecl.newMemberOverload(RowClock.ADD_DAYS_OVERLOAD, date, date, SimpleType.INT)),
                CelFunctionDecl.newFunctionDeclaration(RowClock.ADD_MONTHS,
                        CelOverloadDecl.newMemberOverload(RowClock.ADD_MONTHS_OVERLOAD, date, date,
                                SimpleType.INT)),
                CelFunctionDecl.newFunctionDeclaration(RowClock.ADD_YEARS,
                        CelOverloadDecl.newMemberOverload(RowClock.ADD_YEARS_OVERLOAD, date, date,
                                SimpleType.INT)),
                CelFunctionDecl.newFunctionDeclaration(RowClock.TO_DATE,
                        CelOverloadDecl.newMemberOverload(RowClock.TO_DATE_OVERLOAD, date, datetime,
                                SimpleType.STRING)));
    }

    /**
     * The temporal types two values of which may be ordered against each other. Comparing two values
     * of one of these types needs no zone - both sides are read on the same clock - so it is exact,
     * unlike converting either to an instant. Mixing two of them, or one with a string or a number,
     * still matches no overload and stays refused.
     */
    private static final List<TapstateType> ORDERED_OPAQUE = List.of(
            TapstateType.DATE, TapstateType.TIME, TapstateType.DATETIME);

    /** The ordering operators declared for {@link #ORDERED_OPAQUE}, by CEL function name. */
    private static final List<Operator> ORDERING = List.of(
            Operator.LESS, Operator.LESS_EQUALS, Operator.GREATER, Operator.GREATER_EQUALS);

    /** The name the typed row carries in the compiler's type namespace. */
    private static final String ROW_TYPE = "tapstate.Row";

    /** The envelope's two row images, the only roots through which an expression reaches a column. */
    private static final String BEFORE = "before";
    private static final String AFTER = "after";

    /** The envelope's row maps before any source model is known: every column is dyn. */
    private static final CelType UNTYPED_ROW = MapType.create(SimpleType.STRING, SimpleType.DYN);

    private static final CelCompiler PREDICATE = envelope().setResultType(SimpleType.BOOL).build();
    private static final CelCompiler VALUE = envelope().build();

    /** The shared half of the environment: everything outside the row itself. */
    private static CelCompilerBuilder base() {
        return CelCompilerFactory.standardCelCompilerBuilder()
                // the CEL standard macros (has / exists / all / map / filter) are off by default in
                // cel-java; has() in particular is the canonical presence test for the dyn-typed
                // envelope map fields, so enable the standard set explicitly.
                .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
                .addVar("op", SimpleType.STRING)
                .addVar("ts", SimpleType.INT)
                .addVar("src", SimpleType.STRING)
                .addVar("schema", MapType.create(SimpleType.STRING, SimpleType.DYN))
                .addFunctionDeclarations(NOW)
                .addFunctionDeclarations(calendarFunctions())
                .addFunctionDeclarations(sameTypeComparisons())
                .addFunctionDeclarations(DecimalComparisonFunctions.orderingDeclarations());
    }

    /**
     * One declared same-type comparison: the CEL operator function, the overload id it is bound under
     * at runtime, and the column type both operands carry.
     */
    public record SameTypeComparison(String function, String overloadId, TapstateType type) {
    }

    /** Every same-type comparison the typed environment declares, for the runtime to bind. */
    public static List<SameTypeComparison> sameTypeComparisonOverloads() {
        List<SameTypeComparison> all = new ArrayList<>();
        for (Operator operator : ORDERING) {
            for (TapstateType type : ORDERED_OPAQUE) {
                all.add(new SameTypeComparison(operator.getFunction(),
                        "tapstate_" + operator.name().toLowerCase(Locale.ROOT) + "_"
                                + type.name().toLowerCase(Locale.ROOT),
                        type));
            }
        }
        return List.copyOf(all);
    }

    private static List<CelFunctionDecl> sameTypeComparisons() {
        Map<String, List<CelOverloadDecl>> byFunction = new LinkedHashMap<>();
        for (SameTypeComparison comparison : sameTypeComparisonOverloads()) {
            CelType operand = opaqueTypeOf(comparison.type());
            byFunction.computeIfAbsent(comparison.function(), f -> new ArrayList<>())
                    .add(CelOverloadDecl.newGlobalOverload(
                            comparison.overloadId(), SimpleType.BOOL, operand, operand));
        }
        List<CelFunctionDecl> declarations = new ArrayList<>();
        byFunction.forEach((function, overloads) ->
                declarations.add(CelFunctionDecl.newFunctionDeclaration(function, overloads)));
        return declarations;
    }

    /** A compiler over the envelope root with an untyped row, and no result-type constraint. */
    private static CelCompilerBuilder envelope() {
        return base()
                .addVar(BEFORE, UNTYPED_ROW)
                .addVar(AFTER, UNTYPED_ROW);
    }

    /** The same envelope with the row carrying per-column types. */
    private static CelCompilerBuilder envelope(StructType row) {
        return base()
                .setTypeProvider(providerOf(row))
                .addVar(BEFORE, StructTypeReference.create(ROW_TYPE))
                .addVar(AFTER, StructTypeReference.create(ROW_TYPE));
    }

    /** Checks a predicate; returns the diagnostic, or {@code null} when it compiles to {@code bool}. */
    static String predicateError(String expr) {
        return error(PREDICATE, expr);
    }

    /** Checks a computed value; returns the diagnostic, or {@code null} when it compiles. */
    static String valueError(String expr) {
        return error(VALUE, expr);
    }

    /**
     * The row columns {@code expr} reads through {@code after} / {@code before}, in the order it
     * reads them. Empty means the expression reads no row data at all — it works off the envelope
     * scalars, the schema metadata or builtins alone — and therefore needs no source model to be
     * judged. A presence test counts: {@code has(after.region)} reads the column as much as a value
     * access does.
     *
     * <p>{@code expr} is expected to have already passed the untyped check, so a compile failure
     * here is a programmer error (an unchecked expression reaching this point), not a diagnosable
     * user condition — it bare-throws. That check is also what makes this set complete: it refuses an
     * indexed read of the row, leaving a named access the only way an expression reaches a column.
     */
    public static Set<String> rowColumns(String expr) {
        return rowInputs(expr).columns();
    }

    /** Named row fields and whether a previous output can only be evaluated with its original event. */
    public record RowInputs(Set<String> columns, boolean requiresOriginalEvent) {}

    public static RowInputs rowInputs(String expr) {
        Set<String> columns = new LinkedHashSet<>();
        boolean requiresOriginalEvent = false;
        for (var node : CelNavigableAst.fromAst(ast(VALUE, expr)).getRoot().allNodes().toList()) {
            if (node.getKind() == CelExpr.ExprKind.Kind.IDENT) {
                String name = node.expr().ident().name();
                boolean eventInput = switch (name) {
                    case BEFORE, "op", "ts", "schema" -> true;
                    default -> false;
                };
                requiresOriginalEvent |= eventInput && !isComprehensionVariable(node, name);
            } else if (node.getKind() == CelExpr.ExprKind.Kind.SELECT) {
                CelExpr.CelSelect select = node.expr().select();
                CelExpr operand = select.operand();
                if (operand.getKind() == CelExpr.ExprKind.Kind.IDENT) {
                    String root = operand.ident().name();
                    if ((root.equals(AFTER) || root.equals(BEFORE)) && !isComprehensionVariable(node, root)) {
                        columns.add(select.field());
                    }
                }
            }
        }
        return new RowInputs(columns, requiresOriginalEvent);
    }

    private static boolean isComprehensionVariable(CelNavigableExpr node, String name) {
        for (var parent = node.parent().orElse(null); parent != null; parent = node.parent().orElse(null)) {
            if (parent.getKind() == CelExpr.ExprKind.Kind.COMPREHENSION) {
                var comprehension = parent.expr().comprehension();
                long child = node.expr().id();
                boolean inLoop = child == comprehension.loopCondition().id() || child == comprehension.loopStep().id();
                if (inLoop && comprehension.iterVar().equals(name)) return true;
                if ((inLoop || child == comprehension.result().id()) && comprehension.accuVar().equals(name)) return true;
            }
            node = parent;
        }
        return false;
    }

    /** Whether replay can evaluate the expression with the same named row fields and event metadata. */
    public static boolean supportsImageReplay(String expr) {
        var nodes = CelNavigableAst.fromAst(ast(VALUE, expr)).getRoot().allNodes().toList();
        Set<Long> fieldRoots = new java.util.HashSet<>();
        for (var node : nodes) {
            if (node.getKind() == CelExpr.ExprKind.Kind.SELECT) {
                fieldRoots.add(node.expr().select().operand().id());
            }
        }
        for (var node : nodes) {
            var expression = node.expr();
            if (node.getKind() == CelExpr.ExprKind.Kind.CALL) {
                var function = expression.call().function();
                if (function.equals("now") || function.equals(RowClock.TODAY)) return false;
            }
            if (node.getKind() == CelExpr.ExprKind.Kind.IDENT) {
                var name = expression.ident().name();
                if ((name.equals(BEFORE) || name.equals(AFTER)) && !fieldRoots.contains(expression.id())
                        && !isComprehensionVariable(node, name)) return false;
            }
        }
        return true;
    }

    /**
     * The row column {@code expr} does nothing but read - {@code amount} for {@code after.amount} or
     * {@code before.amount} - or {@code null} when it does anything more.
     *
     * <p>Such a value is that column's own value under another name, so whatever was declared about the
     * column still describes it: for a decimal, the precision, scale and range a target needs before it
     * can build the column at all. Anything beyond the read - arithmetic, a function, a presence test -
     * produces a value nothing was declared about. An expression that does not compile answers
     * {@code null} as well, since it cannot be shown to read anything.
     */
    public static String movedColumn(String expr) {
        CelValidationResult result = VALUE.compile(expr);
        if (result.hasError()) {
            return null;
        }
        return movedColumn(checked(result).getExpr());
    }

    /** A pure read of the current image, suitable for tracking row identity. */
    public static String movedAfterColumn(String expr) {
        CelValidationResult result = VALUE.compile(expr);
        if (result.hasError()) {
            return null;
        }
        CelExpr root = checked(result).getExpr();
        String column = movedColumn(root);
        return column != null && root.select().operand().ident().name().equals(AFTER) ? column : null;
    }

    private static String movedColumn(CelExpr root) {
        if (root.getKind() != CelExpr.ExprKind.Kind.SELECT || root.select().testOnly()) {
            return null;
        }
        CelExpr operand = root.select().operand();
        if (operand.getKind() != CelExpr.ExprKind.Kind.IDENT) {
            return null;
        }
        String image = operand.ident().name();
        return image.equals(AFTER) || image.equals(BEFORE) ? root.select().field() : null;
    }

    /**
     * Checks a predicate against the row columns' resolved types; returns the diagnostic, or
     * {@code null} when it compiles to {@code bool}. {@code columns} maps a column name to what the
     * source resolved it to; a column the map omits stays {@code dyn}.
     */
    public static String typedPredicateError(String expr, Map<String, TapstateType> columns) {
        return error(typed(expr, columns).setResultType(SimpleType.BOOL).build(), expr);
    }

    /**
     * Checks a computed value against the discovered types. A decimal result must be a bare column
     * read so its source's precision, scale and bounds can describe the column a target builds.
     */
    public static String typedValueError(String expr, Map<String, TapstateType> columns) {
        CelValidationResult result = typed(expr, columns).build().compile(expr);
        if (result.hasError()) {
            return result.getErrorString();
        }
        CelAbstractSyntaxTree ast = checked(result);
        String diagnostic = checkedExpressionError(ast);
        if (diagnostic == null && ast.getResultType().equals(celTypeOf(TapstateType.DECIMAL))
                && movedColumn(ast.getExpr()) == null) {
            return "a computed tapstate.decimal result has no declared precision, scale or bounds; "
                    + "use a bare column read";
        }
        return diagnostic;
    }

    /**
     * What a computed value produces, in tapstate's own types, judged in the environment
     * {@link #typedValueError} judges it in. {@code UNKNOWN} on two counts: an expression that does
     * not check out has no result type to give, and one whose result is a CEL type no column maps to
     * has no tapstate type to name.
     *
     * <p>Unknown rather than the nearest type on purpose. The answer is written into a schema a
     * target table is later built from, so a near miss is a column of the wrong shape - silently
     * rounded, silently truncated - while an unknown is a column somebody has to rule on.
     */
    public static TapstateType typedValueType(String expr, Map<String, TapstateType> columns) {
        CelValidationResult result = typed(expr, columns).build().compile(expr);
        if (result.hasError()) {
            return TapstateType.UNKNOWN;
        }
        return FROM_CEL_TYPE.getOrDefault(checked(result).getResultType(), TapstateType.UNKNOWN);
    }

    /**
     * Compiles a predicate to a checked AST for evaluation. The expression is expected to have
     * already passed validation, so a compile failure here is a programmer error (an unchecked
     * expression reaching the runtime), not a diagnosable user condition — it bare-throws.
     */
    public static CelAbstractSyntaxTree predicateAst(String expr) {
        return ast(PREDICATE, expr);
    }

    /** Compiles a computed value to a checked AST for evaluation; bare-throws like {@link #predicateAst}. */
    public static CelAbstractSyntaxTree valueAst(String expr) {
        return ast(VALUE, expr);
    }

    /**
     * The typed environment for one expression. The row's field set is the model's columns plus the
     * ones this expression reads, because a struct answers only for the fields it declares: a column
     * the model does not carry has to be declared as {@code dyn} to stay allowed rather than being
     * reported as an undefined field.
     */
    private static CelCompilerBuilder typed(String expr, Map<String, TapstateType> columns) {
        Map<String, CelType> fields = new LinkedHashMap<>();
        columns.forEach((name, type) -> fields.put(name, celTypeOf(type)));
        for (String referenced : rowColumns(expr)) {
            fields.putIfAbsent(referenced, SimpleType.DYN);
        }
        StructType row = StructType.create(ROW_TYPE, ImmutableSet.copyOf(fields.keySet()),
                name -> Optional.ofNullable(fields.get(name)));
        // Cross-type equality declarations (==, != between decimal and int/uint/double) are added only
        // to this validate-time typed environment, never to base(). In base(), ordering declarations
        // are included so the runtime AST resolves ordering overloads, but cross-type equality is
        // dispatched at runtime via the catch-all equals(Object, Object) binding (objectEquals).
        // Adding cross-type equality declarations to base() would cause the untyped compiler to emit
        // both equals and concrete equals_decimal_* overload candidates, throwing "Ambiguous overloads
        // for function '_=='" at runtime.
        return envelope(row).addFunctionDeclarations(DecimalComparisonFunctions.crossTypeEqualityDeclarations());
    }

    /**
     * The tapstate type a CEL type came from, for every CEL type {@link #celTypeOf} produces.
     * Inverted from that mapping rather than written out beside it, so the two cannot disagree about
     * a single pair - the same reason {@link #withoutExactCelType} is derived from it and not
     * restated.
     *
     * <p><b>Nothing outside the mapping's image is in here, and the exclusion is real rather than
     * incidental.</b> The standard library produces types no column can hold - a timestamp, a
     * duration, an unsigned integer - and so does a container CEL types more narrowly than a column
     * maps to ({@code map(string, string)} is not the {@code map(string, dyn)} a MAP column becomes).
     * Every one of them has to answer unknown: the nearest type would be a guess, and this answer is
     * written into a schema a target table is built from later.
     */
    private static final Map<CelType, TapstateType> FROM_CEL_TYPE = fromCelType();

    /** The tapstate type a CEL result type came from, or {@code UNKNOWN} when no column type maps to it. */
    static TapstateType tapstateTypeOf(CelType type) {
        return FROM_CEL_TYPE.getOrDefault(type, TapstateType.UNKNOWN);
    }

    private static Map<CelType, TapstateType> fromCelType() {
        Map<CelType, TapstateType> byCelType = new LinkedHashMap<>();
        for (TapstateType type : TapstateType.values()) {
            byCelType.put(celTypeOf(type), type);
        }
        return Map.copyOf(byCelType);
    }

    /** A tapstate type as CEL sees it, or a named opaque type where CEL has no exact counterpart. */
    static CelType celTypeOf(TapstateType type) {
        return switch (type) {
            case STRING -> SimpleType.STRING;
            case INT64 -> SimpleType.INT;
            case DOUBLE -> SimpleType.DOUBLE;
            case BOOLEAN -> SimpleType.BOOL;
            case BINARY -> SimpleType.BYTES;
            case MAP -> MapType.create(SimpleType.STRING, SimpleType.DYN);
            case ARRAY -> ListType.create(SimpleType.DYN);
            // No exact counterpart: an exact fixed-point number loses its scale in any binary
            // floating point type, a temporal value without a zone cannot become an instant without
            // assuming one, and a JSON value is not known to be any single shape. Each stays a named
            // opaque type that carries through and matches only the overloads declared for it: exact
            // comparisons for a decimal, and the same-type ordering for the temporal ones.
            case DECIMAL, DATE, TIME, DATETIME, YEAR, JSON, UNKNOWN -> opaqueTypeOf(type);
        };
    }

    /** These types have no exact CEL counterpart. DECIMAL adds exact comparison overloads. */
    private static CelType opaqueTypeOf(TapstateType type) {
        return OpaqueType.create("tapstate." + type.name().toLowerCase(Locale.ROOT));
    }

    /**
     * Whether a column of {@code type} is represented by a named opaque CEL type.
     */
    static boolean withoutExactCelType(TapstateType type) {
        return celTypeOf(type) instanceof OpaqueType;
    }

    private static CelTypeProvider providerOf(StructType row) {
        return new CelTypeProvider() {
            @Override
            public ImmutableCollection<CelType> types() {
                return ImmutableList.of(row);
            }

            @Override
            public Optional<CelType> findType(String typeName) {
                return ROW_TYPE.equals(typeName) ? Optional.of(row) : Optional.empty();
            }
        };
    }

    private static String error(CelCompiler compiler, String expr) {
        CelValidationResult result = compiler.compile(expr);
        if (result.hasError()) {
            return result.getErrorString();
        }
        return checkedExpressionError(checked(result));
    }

    private static String checkedExpressionError(CelAbstractSyntaxTree ast) {
        String diagnostic = indexedRow(ast);
        if (diagnostic == null) {
            diagnostic = zoneError(ast);
        }
        return diagnostic == null ? DecimalComparisonFunctions.validationError(ast) : diagnostic;
    }

    /**
     * The diagnostic for a time zone written as a literal that is not one, or null when every literal zone
     * given to a calendar function is a real one. A zone computed from the row is judged when it is read.
     */
    static String zoneError(CelAbstractSyntaxTree ast) {
        return CelNavigableAst.fromAst(ast).getRoot().allNodes()
                .filter(node -> node.getKind() == CelExpr.ExprKind.Kind.CALL)
                .map(node -> node.expr().call())
                .filter(call -> call.function().equals(RowClock.TODAY) || call.function().equals(RowClock.TO_DATE))
                .flatMap(call -> call.args().stream())
                .filter(arg -> arg.getKind() == CelExpr.ExprKind.Kind.CONSTANT
                        && arg.constant().getKind() == dev.cel.common.ast.CelConstant.Kind.STRING_VALUE)
                .map(arg -> RowClock.zoneError(arg.constant().stringValue()))
                .filter(java.util.Objects::nonNull)
                .findFirst()
                .orElse(null);
    }

    /**
     * The diagnostic for reading a row field by index, or null when the expression reads none that way.
     * The untyped row is a map, so an indexed read type-checks and would pass — but it names no column,
     * and the column names are what the typed check is driven from. Left alone, the same field spelled
     * two ways would get two different answers: {@code after.amount} judged against the type its source
     * resolved, {@code after["amount"]} judged against nothing and carried through to the runtime.
     *
     * <p>Only the row root is refused. Indexing envelope metadata reaches no source column, and
     * indexing a value read out of the row leaves the column itself named.
     */
    static String indexedRow(CelAbstractSyntaxTree ast) {
        return CelNavigableAst.fromAst(ast).getRoot().allNodes()
                .filter(node -> node.getKind() == CelExpr.ExprKind.Kind.CALL)
                .map(node -> node.expr().call())
                .filter(call -> call.function().equals(Operator.INDEX.getFunction()) && !call.args().isEmpty())
                .map(call -> call.args().get(0))
                .filter(operand -> operand.getKind() == CelExpr.ExprKind.Kind.IDENT)
                .map(operand -> operand.ident().name())
                .filter(root -> root.equals(AFTER) || root.equals(BEFORE))
                .findFirst()
                .map(root -> "a row field is read by name: write " + root + ".<column> rather than "
                        + root + "[...], which names no column and so cannot be checked against the "
                        + "types the source resolved its columns to")
                .orElse(null);
    }

    private static CelAbstractSyntaxTree ast(CelCompiler compiler, String expr) {
        CelValidationResult result = compiler.compile(expr);
        if (result.hasError()) {
            throw new IllegalArgumentException(result.getErrorString());
        }
        return checked(result);
    }

    /** The checked AST of an already-successful compile; a failure to hand it over is a programmer error. */
    private static CelAbstractSyntaxTree checked(CelValidationResult result) {
        try {
            return result.getAst();
        } catch (CelValidationException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }
}
