package io.tapstate.adapters.transform;

import com.oracle.js.parser.TokenType;
import com.oracle.js.parser.ir.*;
import com.oracle.js.parser.ir.visitor.NodeVisitor;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import org.graalvm.polyglot.Context;

/** A private replay context per source row. The owner reserves the conversion budget before entry. */
public final class ValidationScript implements AutoCloseable {
    private final String script;
    private final AtomicReference<Context> active = new AtomicReference<>();
    private final Runnable guard;
    private final long bytes;
    private final int outputs;
    private volatile boolean closed;

    public ValidationScript(String script, Runnable guard, long bytes, int outputs) {
        this.script = Objects.requireNonNull(script);
        this.guard = Objects.requireNonNull(guard);
        if (bytes <= 0 || bytes > 32L * 1024 * 1024 || outputs < 1 || outputs > 4096)
            throw new IllegalArgumentException("invalid replay limits");
        this.bytes = bytes;
        this.outputs = outputs;
        if (!canReplay(script)) throw TransformErrors.scriptOutputInvalid("script cannot be reproduced from a current row");
    }

    /** Classify the saved declarations without executing user code or constructing a guest context. */
    public static boolean canReplay(String script) {
        try {
            var functions = JsModelParser.parse(script);
            // RowScript evaluates these initializers before looking up either callback.
            for (var declaration : functions.topLevelVars()) {
                if (!(declaration.getInit() instanceof LiteralNode<?> literal) || literal.isArray()) return false;
                var value = literal.getValue();
                if (!literal.isString() && value != null && !(value instanceof Boolean) && !(value instanceof Number))
                    return false;
            }
            verify(functions.process());
            if (functions.filter() != null) verify(functions.filter());
            return true;
        } catch (JsModelParser.Refused refused) {
            return false;
        }
    }

    private static void verify(FunctionNode function) {
        var parameters = function.getParameters();
        if (parameters.isEmpty() || parameters.size() > 2) throw JsModelParser.unsupported("parameters");
        String row = parameters.getFirst().getName();
        String sink = parameters.size() == 2 ? parameters.getLast().getName() : null;
        function.getBody().accept(new NodeVisitor<LexicalContext>(new LexicalContext()) {
            @Override protected boolean enterDefault(Node node) {
                if (node instanceof CallNode call) {
                    if (!(call.getFunction() instanceof AccessNode method && method.getBase() instanceof IdentNode receiver
                            && receiver.getName().equals(sink) && "emit".equals(method.getProperty())
                            && call.getArgs().size() == 1 && call.getArgs().getFirst() instanceof IdentNode arg && arg.getName().equals(row)))
                        throw JsModelParser.unsupported("call");
                    return false;
                }
                if (node instanceof AccessNode access && access.getBase() instanceof IdentNode receiver) {
                    if (!receiver.getName().equals(row) || !"after".equals(access.getProperty()))
                        throw JsModelParser.unsupported("unavailable event fact");
                    return false;
                }
                if (node instanceof ReturnNode ret && ret.getExpression() instanceof IdentNode result && result.getName().equals(row))
                    return false;
                if (node instanceof BinaryNode binary) {
                    if (binary.isTokenType(TokenType.ASSIGN)) {
                        if (!(binary.getLhs() instanceof AccessNode field && field.getBase() instanceof AccessNode image
                                && image.getBase() instanceof IdentNode name && name.getName().equals(row)
                                && image.getProperty().equals("after") && binary.getRhs() instanceof LiteralNode<?> literal
                                && !literal.isArray())) throw JsModelParser.unsupported("unbounded assignment");
                    } else if (!binary.isTokenType(TokenType.EQ_STRICT) && !binary.isTokenType(TokenType.NE_STRICT)
                            && !binary.isTokenType(TokenType.GT) && !binary.isTokenType(TokenType.GE)
                            && !binary.isTokenType(TokenType.LT) && !binary.isTokenType(TokenType.LE))
                        throw JsModelParser.unsupported("unbounded operation");
                    return true;
                }
                if (node instanceof Block || node instanceof BlockStatement || node instanceof EmptyNode
                        || node instanceof ExpressionStatement || node instanceof IfNode || node instanceof ReturnNode
                        || node instanceof AccessNode || node instanceof LiteralNode<?> literal && !literal.isArray()) return true;
                throw JsModelParser.unsupported("unbound input or control flow");
            }
        });
    }

    public List<Envelope> replay(String source, Map<String,Object> after) {
        check();
        var budget = new Budget();
        budget.input(after, 0);
        budget.charge(2L * script.length());
        var event = Envelope.read(0, source, after, null);
        var runner = new RowScript(script, null, budget);
        try {
            var result = runner.run(event);
            check();
            for (var row : result) {
                if (row.op() != Op.READ || !source.equals(row.src()) || row.after() == null || row.before() != null)
                    throw TransformErrors.scriptOutputInvalid("unreproducible event");
            }
            return result;
        } finally {
            try { runner.close(); } finally { active.compareAndSet(budget.context,null); }
        }
    }

    private void check() {
        guard.run();
        if (closed) throw TransformErrors.scriptOutputInvalid("validation replay cancelled");
    }

    @Override public void close() {
        closed = true;
        var context = active.get();
        if (context != null) context.close(true);
    }

    final class Budget {
        private long remaining = bytes;
        private int emitted;
        private Context context;
        void attach(Context value) {
            context = value;
            if (!active.compareAndSet(null,value)) throw new IllegalStateException("concurrent script replay");
            check();
        }
        void detach() { active.compareAndSet(context,null); }
        void charge(long count) {
            check();
            if (count < 0 || count > remaining) throw TransformErrors.scriptOutputInvalid("validation replay byte limit");
            remaining -= count;
        }
        void output() {
            if (++emitted > outputs) throw TransformErrors.scriptOutputInvalid("validation replay output limit");
            charge(256);
        }
        void input(Object value, int depth) {
            if (depth > 32) throw TransformErrors.scriptOutputInvalid("validation replay depth limit");
            charge(128);
            if (value instanceof io.tapstate.core.event.ConvertedValue carrier) {
                input(carrier.value(),depth+1);
            } else if (value instanceof Map<?,?> map) {
                for (var entry : map.entrySet()) {
                    charge(96L + 2L * ((String)entry.getKey()).length());
                    input(entry.getValue(),depth+1);
                }
            } else if (value instanceof List<?> list) {
                for (var item : list) input(item,depth+1);
            } else if (value instanceof String text) charge(2L * text.length());
        }
    }
}
