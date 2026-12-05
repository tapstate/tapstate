package io.tapstate.adapters.transform;

import com.oracle.js.parser.TokenType;
import com.oracle.js.parser.ir.*;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.JsNodeModel;
import io.tapstate.core.dsl.JsNodeModel.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static io.tapstate.adapters.transform.JsModelParser.limit;
import static io.tapstate.adapters.transform.JsModelParser.unsupported;

/** Abstract interpretation over captured event models. No guest values or runtime engine enter this class. */
public final class JsOutputAnalysis {
    private static final int MAX_PATHS = 64;
    private static final int MAX_WORK = 65_536;
    private static final Field NULL = new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NULL_ONLY, null);
    private static final Field UNKNOWN = new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null);

    /** Parse once for a set of possible event/image combinations. */
    public static List<Analysis> analyze(String script, List<Event> events) {
        if (events.size() > 16) throw new IllegalArgumentException("too many input event variants");
        JsModelParser.Functions functions;
        try {
            functions = JsModelParser.parse(script);
        } catch (JsModelParser.Refused problem) {
            return java.util.Collections.nCopies(events.size(), refused(problem));
        }
        var results = new ArrayList<Analysis>();
        for (var event : events) {
            try {
                results.add(new JsOutputAnalysis(event).run(functions));
            } catch (JsModelParser.Refused problem) {
                results.add(refused(problem));
            }
        }
        return List.copyOf(results);
    }

    private static Analysis refused(JsModelParser.Refused problem) {
        return new Analysis(null, problem.problem, problem.getMessage());
    }

    private final Event event;
    private int remaining = MAX_WORK;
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

    private Shape shape(Map<String, Field> fields) {
        if (fields == null) return null;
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
        Boolean filterVerdict;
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
        charge(1 + path.aliases.size());
        var next = new Path(copy(path.before), copy(path.after));
        next.aliases.putAll(path.aliases);
        next.emissions = path.emissions;
        return next;
    }

    private record Function(String record, String context, boolean filter) {
        static Function of(FunctionNode function, boolean filter) {
            var params = function.getParameters();
            if (params.size() > (filter ? 1 : 2)) throw unsupported("extra function parameters");
            String record = params.isEmpty() ? null : params.getFirst().getName();
            String context = params.size() == 2 ? params.get(1).getName() : null;
            if (context != null && context.equals(record)) throw unsupported("duplicate parameters");
            return new Function(record, context, filter);
        }
    }

    private Analysis run(JsModelParser.Functions functions) {
        var initial = new Path(shape(event.before()), shape(event.after()));
        List<Path> active = List.of(initial);
        boolean canDrop = false;
        if (functions.filter() != null) {
            var filter = functions.filter();
            var passing = new ArrayList<Path>();
            for (var path : walk(filter.getBody(), active, Function.of(filter, true))) {
                if (!path.ended || !Boolean.TRUE.equals(path.filterVerdict)) canDrop = true;
                if (path.ended && !Boolean.FALSE.equals(path.filterVerdict)) {
                    path.ended = false;
                    path.aliases.clear();
                    passing.add(path);
                }
            }
            active = passing;
        }
        var process = functions.process();
        var finished = walk(process.getBody(), active, Function.of(process, false));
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
        for (var statement : block.getStatements()) {
            var next = new ArrayList<Path>();
            for (var path : paths) {
                charge(1);
                if (path.ended) next.add(path);
                else if (statement instanceof IfNode branch) {
                    Boolean test = truth(branch.getTest(), path, fn);
                    if (!Boolean.FALSE.equals(test)) next.addAll(walk(branch.getPass(),
                            List.of(test == null ? fork(path) : path), fn));
                    if (!Boolean.TRUE.equals(test)) next.addAll(walk(branch.getFail(), List.of(path), fn));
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
        return paths;
    }

    private void apply(Statement statement, Path path, Function fn) {
        if (statement instanceof ReturnNode ret) {
            var value = ret.getExpression();
            if (fn.filter()) path.filterVerdict = value == null ? Boolean.FALSE : truth(value, path, fn);
            else if (value != null && !nullLiteral(value)) emit(value, path, fn);
            path.ended = true;
        } else if (statement instanceof VarNode var && !var.isDestructuring() && !var.isFunctionDeclaration()) {
            String name = var.getName().getName();
            String image = imageName(var.getInit(), path, fn);
            if (image == null || name.equals(fn.record) || name.equals(fn.context) || path.aliases.containsKey(name)) {
                throw unsupported("unsupported or shadowed alias");
            }
            // Only function-scoped aliases survive nested blocks without a lexical scope environment.
            if (var.isBlockScoped()) throw unsupported("block-scoped alias");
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
        if (shape == null) throw unsupported("property access on absent " + image + " image");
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

    private Boolean truth(Expression expr, Path path, Function fn) {
        if (expr instanceof UnaryNode unary && unary.isTokenType(TokenType.NOT)) {
            Boolean operand = truth(unary.getExpression(), path, fn);
            return operand == null ? null : !operand;
        }
        String image = imageName(expr, path, fn);
        if (image != null) return path.image(image) != null;
        if (expr instanceof LiteralNode<?> literal && !literal.isArray()) {
            if (literal.getValue() instanceof Boolean value) return value;
            if (literal.getValue() instanceof Number number) return number.doubleValue() != 0 && !Double.isNaN(number.doubleValue());
            if (literal.isString()) return !literal.getString().isEmpty();
            if (nullLiteral(expr)) return false;
        }
        if (expr instanceof BinaryNode comparison && comparison.isTokenType(TokenType.EQ_STRICT)
                && opMember(comparison.getLhs(), fn) && comparison.getRhs() instanceof LiteralNode<?> literal && literal.isString()) {
            return event.op().equals(literal.getString());
        }
        read(expr, path, fn);
        return null;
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
                    default -> throw unsupported("constructed record metadata");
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

    private static Field join(Field left, Field right, boolean otherOpen) {
        if (right == null) return new Field(otherOpen ? TapstateType.UNKNOWN : left.type(), Presence.CONDITIONAL,
                otherOpen ? Nulls.MAY_BE_NULL : left.nulls(), null);
        var type = left.nulls() == Nulls.NULL_ONLY ? right.type() : right.nulls() == Nulls.NULL_ONLY ? left.type()
                : left.type() == right.type() ? left.type() : TapstateType.UNKNOWN;
        return new Field(type, left.presence() == right.presence() ? left.presence() : Presence.CONDITIONAL,
                left.nulls() == right.nulls() ? left.nulls() : Nulls.MAY_BE_NULL,
                Objects.equals(left.retainedInput(), right.retainedInput()) ? left.retainedInput() : null);
    }
}
