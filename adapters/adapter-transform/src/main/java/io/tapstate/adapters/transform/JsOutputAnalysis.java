package io.tapstate.adapters.transform;

import com.oracle.js.parser.TokenType;
import com.oracle.js.parser.ir.AccessNode;
import com.oracle.js.parser.ir.BaseNode;
import com.oracle.js.parser.ir.BinaryNode;
import com.oracle.js.parser.ir.Block;
import com.oracle.js.parser.ir.BlockStatement;
import com.oracle.js.parser.ir.CallNode;
import com.oracle.js.parser.ir.EmptyNode;
import com.oracle.js.parser.ir.Expression;
import com.oracle.js.parser.ir.ExpressionStatement;
import com.oracle.js.parser.ir.FunctionNode;
import com.oracle.js.parser.ir.IdentNode;
import com.oracle.js.parser.ir.IfNode;
import com.oracle.js.parser.ir.IndexNode;
import com.oracle.js.parser.ir.LexicalContext;
import com.oracle.js.parser.ir.LiteralNode;
import com.oracle.js.parser.ir.ObjectNode;
import com.oracle.js.parser.ir.PropertyNode;
import com.oracle.js.parser.ir.ReturnNode;
import com.oracle.js.parser.ir.Statement;
import com.oracle.js.parser.ir.UnaryNode;
import com.oracle.js.parser.ir.VarNode;
import com.oracle.js.parser.ir.visitor.NodeVisitor;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.JsNodeModel.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import static io.tapstate.core.dsl.JsNodeModel.join;
import java.util.HashSet;
import java.util.Set;

import static io.tapstate.adapters.transform.JsModelParser.limit;
import static io.tapstate.adapters.transform.JsModelParser.unsupported;

/** Abstract interpretation over captured event models. No guest values or runtime engine enter this class. */
public final class JsOutputAnalysis {
    private static final int MAX_PATHS = 64;
    private static final int MAX_WORK = 65_536;
    private static final Field NULL = new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NULL_ONLY, null);
    private static final Field UNKNOWN = new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null);

    @FunctionalInterface
    public interface Prepared {
        List<Analysis> analyze(List<Event> events);
    }

    public static List<Analysis> analyze(String script, List<Event> events) {
        return prepare(script).analyze(events);
    }

    /** A single planning operation can reuse parsed scripts across nodes and table models. */
    public static Analyzer forDerivation() {
        Map<String, Prepared> scripts = new HashMap<>();
        return (source, events) -> scripts.computeIfAbsent(source, JsOutputAnalysis::prepare).analyze(events);
    }

    /** Reuse syntax and lexical bindings on distinct captured inputs. */
    public static Prepared prepare(String script) {
        try {
            var functions = JsModelParser.parse(script);
            var process = Function.of(functions.process(), false);
            var filter = functions.filter() == null ? null : Function.of(functions.filter(), true);
            return events -> {
                checkEventCount(events);
                var results = new ArrayList<Analysis>();
                for (var event : events) {
                    try {
                        results.add(new JsOutputAnalysis(event).run(functions, process, filter));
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
        return new Analysis(null, problem.problem, problem.getMessage());
    }

    private final Event event;
    private int remaining = MAX_WORK;
    private boolean exploredAlternatives;
    private final Summary before = new Summary();
    private final Summary after = new Summary();

    private JsOutputAnalysis(Event event) { this.event = event; }

    private void charge(int cost) {
        if (cost > remaining) throw limit("JavaScript model transfer budget exceeded");
        remaining -= cost;
    }

    private static final class Shape {
        final Map<String, Field> fields;
        boolean open;

        Shape(Map<String, Field> source) { fields = new LinkedHashMap<>(source); }
    }

    private Shape initialImage(Map<String, Field> fields) {
        return fields == null ? null : shape(fields);
    }

    private Shape shape(Map<String, Field> fields) {
        charge(1 + fields.size());
        return new Shape(fields);
    }

    private Shape copy(Shape value) {
        if (value == null) return null;
        var result = shape(value.fields);
        result.open = value.open;
        return result;
    }

    private static final class Path {
        Shape before;
        Shape after;
        final Map<String, String> aliases = new HashMap<>();
        boolean ended;
        Truth filterVerdict = Truth.UNKNOWN;
        int emissions;

        Path(Shape before, Shape after) { this.before = before; this.after = after; }

        Shape image(String name) {
            return switch (name) {
                case "before" -> before;
                case "after" -> after;
                default -> throw unsupported("unsupported event member");
            };
        }
    }

    private Path fork(Path path) {
        exploredAlternatives = true;
        charge(1 + path.aliases.size());
        var next = new Path(copy(path.before), copy(path.after));
        next.aliases.putAll(path.aliases);
        next.emissions = path.emissions;
        return next;
    }

    private record Function(String record, String context, boolean filter, Set<String> bindings) {
        static Function of(FunctionNode function, boolean filter) {
            var params = function.getParameters();
            if (params.size() > (filter ? 1 : 2)) throw unsupported("extra function parameters");
            String record = params.isEmpty() ? null : params.getFirst().getName();
            String context = params.size() == 2 ? params.get(1).getName() : null;
            if (context != null && context.equals(record)) throw unsupported("duplicate parameters");
            // Collect declarations before walking exits. Function-local var and function names are hoisted.
            var names = new HashSet<String>();
            params.forEach(param -> names.add(param.getName()));
            function.getBody().accept(new NodeVisitor<LexicalContext>(new LexicalContext()) {
                @Override public boolean enterVarNode(VarNode var) {
                    if (!names.add(var.getName().getName()) || var.isDestructuring() || var.isFunctionDeclaration()) {
                        throw unsupported("shadowed or unsupported local binding");
                    }
                    return true;
                }
                @Override public boolean enterFunctionNode(FunctionNode nested) {
                    throw unsupported("nested function");
                }
            });
            return new Function(record, context, filter, Set.copyOf(names));
        }
    }

    private Analysis run(JsModelParser.Functions functions, Function process, Function filter) {
        var initial = new Path(initialImage(event.before()), initialImage(event.after()));
        List<Path> active = List.of(initial);
        boolean canDrop = false;
        if (filter != null) {
            var passing = new ArrayList<Path>();
            for (var path : walk(functions.filter().getBody(), active, filter)) {
                if (!path.ended || path.filterVerdict != Truth.TRUE) canDrop = true;
                if (path.ended && path.filterVerdict != Truth.FALSE) {
                    path.ended = false;
                    path.aliases.clear();
                    passing.add(path);
                }
            }
            active = passing;
        }
        var finished = walk(functions.process().getBody(), active, process);
        int min = canDrop || finished.isEmpty() ? 0 : Integer.MAX_VALUE;
        int max = 0;
        for (var path : finished) {
            min = Math.min(min, path.emissions);
            max = Math.max(max, path.emissions);
        }
        return new Analysis(new Output(min, max, before.result(), after.result()), null, null);
    }

    private List<Path> walk(Block block, List<Path> paths, Function fn) {
        if (block == null) return paths;
        var scoped = new ArrayList<String>();
        for (var statement : block.getStatements()) {
            if (statement instanceof VarNode var && var.isBlockScoped()) scoped.add(var.getName().getName());
            var next = new ArrayList<Path>();
            for (var path : paths) {
                charge(1);
                if (path.ended) next.add(path);
                else if (statement instanceof IfNode branch) {
                    Truth test = truth(branch.getTest(), path, fn);
                    if (test != Truth.FALSE) next.addAll(walk(branch.getPass(),
                            List.of(test == Truth.UNKNOWN ? fork(path) : path), fn));
                    if (test != Truth.TRUE) next.addAll(walk(branch.getFail(), List.of(path), fn));
                } else if (statement instanceof BlockStatement nested) {
                    next.addAll(walk(nested.getBlock(), List.of(path), fn));
                } else {
                    apply(statement, path, fn);
                    next.add(path);
                }
                if (next.size() > MAX_PATHS) throw limit("too many JavaScript model paths");
            }
            paths = next;
        }
        for (var path : paths) scoped.forEach(path.aliases::remove);
        return paths;
    }

    private void apply(Statement statement, Path path, Function fn) {
        if (statement instanceof ReturnNode ret) {
            var value = ret.getExpression();
            if (fn.filter()) path.filterVerdict = value == null ? Truth.FALSE : truth(value, path, fn);
            else if (value != null && !nullLiteral(value)) emit(value, path, fn);
            path.ended = true;
        } else if (statement instanceof VarNode var && !var.isDestructuring() && !var.isFunctionDeclaration()) {
            String name = var.getName().getName();
            String image = imageName(var.getInit(), path, fn);
            if (image == null || name.equals(fn.record) || name.equals(fn.context) || path.aliases.containsKey(name)) {
                throw unsupported("unsupported or shadowed alias");
            }
            path.aliases.put(name, image);
        } else if (statement instanceof ExpressionStatement expr) {
            expression(expr.getExpression(), path, fn);
        } else if (!(statement instanceof EmptyNode)) throw unsupported("unsupported JavaScript statement");
    }

    private void expression(Expression expr, Path path, Function fn) {
        if (expr instanceof BinaryNode assignment && assignment.isTokenType(TokenType.ASSIGN)) {
            var lhs = assignment.getLhs();
            var field = member(lhs, path, fn);
            if (field == null) throw unsupported("assignment outside a row image");
            var value = read(assignment.getRhs(), path, fn);
            if (field.name == null) invalidate(field.shape);
            else field.shape.fields.put(field.name, value);
        } else if (expr instanceof UnaryNode unary && unary.isTokenType(TokenType.DELETE)) {
            var field = member(unary.getExpression(), path, fn);
            if (field == null) throw unsupported("delete outside a row image");
            if (field.name == null) invalidate(field.shape);
            else field.shape.fields.remove(field.name);
        } else if (!fn.filter() && expr instanceof CallNode call && call.getFunction() instanceof AccessNode access
                && direct(access) && "emit".equals(access.getProperty()) && named(access.getBase(), fn.context)
                && call.getArgs().size() == 1) {
            emit(call.getArgs().getFirst(), path, fn);
        } else throw unsupported("unresolved call or expression effects");
    }

    private void invalidate(Shape shape) {
        shape.fields.clear();
        shape.open = true;
    }

    private record Member(Shape shape, String name) {}

    private Member member(Expression expr, Path path, Function fn) {
        if (!(expr instanceof BaseNode base) || base.isOptionalChain() || base.isOptional()) return null;
        String image = imageName(base.getBase(), path, fn);
        if (image == null) return null;
        var shape = path.image(image);
        if (shape == null) {
            // A failure on one alternative cannot describe the behavior of an unvisited alternative.
            var problem = exploredAlternatives ? Diagnostic.UNSUPPORTED : Diagnostic.ABSENT_IMAGE;
            throw new JsModelParser.Refused(problem, "property access on absent " + image + " image");
        }
        if (expr instanceof AccessNode access) return new Member(shape, access.getProperty());
        if (expr instanceof IndexNode index) {
            var key = index.getIndex();
            if (key instanceof LiteralNode<?> literal && literal.isString()) return new Member(shape, literal.getString());
            read(key, path, fn);
            return new Member(shape, null);
        }
        return null;
    }

    private static String imageName(Expression expr, Path path, Function fn) {
        if (expr instanceof IdentNode id) return path.aliases.get(id.getName());
        if (expr instanceof AccessNode access && direct(access) && named(access.getBase(), fn.record)
                && ("before".equals(access.getProperty()) || "after".equals(access.getProperty()))) return access.getProperty();
        return null;
    }

    private static boolean direct(BaseNode access) { return !access.isOptionalChain() && !access.isOptional(); }
    private static boolean named(Expression expr, String name) { return expr instanceof IdentNode id && id.getName().equals(name); }
    private static boolean nullLiteral(Expression expr) {
        return expr instanceof LiteralNode<?> literal && !literal.isArray() && literal.getValue() == null;
    }

    private Field read(Expression expr, Path path, Function fn) {
        charge(1);
        if (nullLiteral(expr)) return NULL;
        if (expr instanceof LiteralNode<?> literal) {
            if (literal.isString()) return definite(TapstateType.STRING);
            if (literal.getValue() instanceof Boolean) return definite(TapstateType.BOOLEAN);
            if (literal.getValue() instanceof Number numeric && !(numeric instanceof java.math.BigInteger)) {
                double value = numeric.doubleValue();
                return definite(value >= -0x1p63 && value < 0x1p63 && value == Math.rint(value)
                        ? TapstateType.INT64 : TapstateType.DOUBLE);
            }
        }
        var field = member(expr, path, fn);
        if (field != null) {
            var input = field.name == null ? null : field.shape.fields.get(field.name);
            if (input == null) return UNKNOWN;
            // RowScript converts assigned guest numbers to Long or Double and unwraps tagged values.
            var type = switch (input.type()) {
                case STRING, BOOLEAN -> input.type();
                default -> TapstateType.UNKNOWN;
            };
            return new Field(type, Presence.REQUIRED, input.presence() == Presence.CONDITIONAL ? Nulls.MAY_BE_NULL : input.nulls(), null);
        }
        if (expr instanceof CallNode call && call.getFunction() instanceof IdentNode id
                && !fn.bindings.contains(id.getName()) && call.getArgs().size() == 1) {
            var argument = call.getArgs().getFirst();
            var input = member(argument, path, fn);
            if (input != null && input.name != null && input.shape.fields.containsKey(input.name)) {
                var type = input.shape.fields.get(input.name).type();
                if (type == TapstateType.BOOLEAN || type == TapstateType.STRING || type == TapstateType.INT64
                        || type == TapstateType.DOUBLE || type == TapstateType.DECIMAL) {
                    return switch (id.getName()) {
                        case "String" -> definite(TapstateType.STRING);
                        case "Boolean" -> definite(TapstateType.BOOLEAN);
                        case "Number" -> definite(TapstateType.UNKNOWN);
                        default -> throw unsupported("unresolved conversion");
                    };
                }
            }
        }
        if (expr instanceof ObjectNode object) {
            objectFields(object, path, fn);
            return definite(TapstateType.MAP);
        }
        if (expr instanceof BinaryNode binary && binary.isTokenType(TokenType.EQ_STRICT)) {
            pureOperand(binary.getLhs(), path, fn);
            pureOperand(binary.getRhs(), path, fn);
            return definite(TapstateType.BOOLEAN);
        }
        throw unsupported("unsupported value expression");
    }

    private static Field definite(TapstateType type) { return new Field(type, Presence.REQUIRED, Nulls.NON_NULL, null); }

    private void pureOperand(Expression expr, Path path, Function fn) {
        if (opMember(expr, fn) || imageName(expr, path, fn) != null) return;
        read(expr, path, fn);
    }

    private static boolean opMember(Expression expr, Function fn) {
        return expr instanceof AccessNode access && direct(access) && "op".equals(access.getProperty()) && named(access.getBase(), fn.record);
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
        if (expr instanceof UnaryNode unary && unary.isTokenType(TokenType.NOT)) {
            return truth(unary.getExpression(), path, fn).negate();
        }
        String image = imageName(expr, path, fn);
        if (image != null) return Truth.of(path.image(image) != null);
        if (expr instanceof LiteralNode<?> literal && !literal.isArray()) {
            if (literal.getValue() instanceof Boolean value) return Truth.of(value);
            if (literal.getValue() instanceof Number number) return Truth.of(number.doubleValue() != 0 && !Double.isNaN(number.doubleValue()));
            if (literal.isString()) return Truth.of(!literal.getString().isEmpty());
            if (nullLiteral(expr)) return Truth.FALSE;
        }
        if (expr instanceof BinaryNode comparison && comparison.isTokenType(TokenType.EQ_STRICT)
                && opMember(comparison.getLhs(), fn) && comparison.getRhs() instanceof LiteralNode<?> literal && literal.isString()) {
            return Truth.of(event.op().equals(literal.getString()));
        }
        read(expr, path, fn);
        return Truth.UNKNOWN;
    }

    private void emit(Expression expr, Path path, Function fn) {
        if (named(expr, fn.record)) {
            before.add(path.before);
            after.add(path.after);
        } else if (expr instanceof ObjectNode record) {
            Shape oldImage = null;
            Shape newImage = null;
            for (var property : record.getElements()) {
                String key = propertyName(property);
                switch (key) {
                    case "before" -> oldImage = imageValue(property.getValue(), path, fn);
                    case "after" -> newImage = imageValue(property.getValue(), path, fn);
                    case "op", "src", "ts", "schema" -> {
                        // Rebuilding the event can copy its metadata verbatim. A changed op has different image semantics.
                        var value = property.getValue();
                        if (!(value instanceof AccessNode access && direct(access) && named(access.getBase(), fn.record)
                                && key.equals(access.getProperty())) && !nullLiteral(value)) {
                            throw unsupported("computed record metadata");
                        }
                    }
                    default -> read(property.getValue(), path, fn);
                }
            }
            before.add(oldImage);
            after.add(newImage);
        } else throw unsupported("unsupported returned or emitted record");
        path.emissions++;
    }

    private Shape imageValue(Expression expr, Path path, Function fn) {
        if (nullLiteral(expr)) return null;
        var image = imageName(expr, path, fn);
        if (image != null) return path.image(image);
        if (expr instanceof ObjectNode object) return objectFields(object, path, fn);
        throw unsupported("constructed image must be an object");
    }

    private Shape objectFields(ObjectNode object, Path path, Function fn) {
        var result = new Shape(Map.of());
        for (var property : object.getElements()) {
            String key = propertyName(property);
            result.fields.put(key, read(property.getValue(), path, fn));
        }
        return result;
    }

    private static String propertyName(PropertyNode property) {
        if (property.isComputed() || property.isAccessor() || property.isRest() || property.isProto()
                || property.getKeyName() == null) throw unsupported("computed, spread or accessor property");
        return property.getKeyName();
    }

    private final class Summary {
        Shape merged;
        boolean absent;

        void add(Shape next) {
            if (next == null) { absent = true; return; }
            if (merged == null) { merged = copy(next); return; }
            charge(1 + merged.fields.size() + next.fields.size());
            merged.fields.replaceAll((name, field) -> join(field, next.fields.get(name), next.open));
            next.fields.forEach((name, field) -> merged.fields.computeIfAbsent(name, ignored -> join(field, null, merged.open)));
            merged.open |= next.open;
        }

        Image result() { return merged == null ? null : new Image(merged.fields, absent, merged.open); }
    }


}
