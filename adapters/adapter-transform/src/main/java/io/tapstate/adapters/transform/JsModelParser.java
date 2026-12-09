package io.tapstate.adapters.transform;

import com.oracle.js.parser.ErrorManager;
import com.oracle.js.parser.Parser;
import com.oracle.js.parser.ParserException;
import com.oracle.js.parser.ScriptEnvironment;
import com.oracle.js.parser.Source;
import com.oracle.js.parser.ir.EmptyNode;
import com.oracle.js.parser.ir.FunctionNode;
import com.oracle.js.parser.ir.LexicalContext;
import com.oracle.js.parser.ir.Node;
import com.oracle.js.parser.ir.VarNode;
import com.oracle.js.parser.ir.visitor.NodeVisitor;
import com.oracle.truffle.js.runtime.JSConfig;
import io.tapstate.core.dsl.JsNodeModel.Diagnostic;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Syntax only. This entry point constructs no guest engine, context, bindings or host objects. */
final class JsModelParser {
    static final int MAX_SOURCE_CHARS = 32_768;
    private static final int MAX_NODES = 4_096;
    private static final int MAX_DEPTH = 96;

    static final class Refused extends RuntimeException {
        final Diagnostic problem;
        final Integer line;
        final Integer column;

        Refused(Diagnostic problem, String message) {
            this(problem, message, null, null);
        }

        Refused(Diagnostic problem, String message, Integer line, Integer column) {
            super(message, null, false, false);
            this.problem = problem;
            this.line = line;
            this.column = column;
        }
    }

    record Functions(FunctionNode process, FunctionNode filter, Map<String, FunctionNode> helpers,
            List<VarNode> topLevelVars) {
        Functions(FunctionNode process, FunctionNode filter) {
            this(process, filter, Map.of(), List.of());
        }
    }

    static Functions parse(String script) {
        if (script.length() > MAX_SOURCE_CHARS) throw limit("script exceeds the model analysis size limit");
        try {
            var environment = ScriptEnvironment.builder().ecmaScriptVersion(JSConfig.LatestECMAScriptVersion).build();
            var program = new Parser(environment, Source.sourceFor("pipeline-transform", script),
                    new ErrorManager.ThrowErrorManager()).parse();
            program.accept(new Budget());
            return entryPoints(program);
        } catch (ParserException invalid) {
            throw new Refused(Diagnostic.SYNTAX, "invalid JavaScript at line " + invalid.getLineNumber()
                    + ", column " + invalid.getColumnNumber(), invalid.getLineNumber(), invalid.getColumnNumber());
        } catch (StackOverflowError tooDeep) {
            // The parser descends before providing an AST to our visitor.
            throw limit("JavaScript nesting exceeds the model analysis limit");
        }
    }

    private static Functions entryPoints(FunctionNode program) {
        FunctionNode process = null;
        FunctionNode filter = null;
        var helpers = new LinkedHashMap<String, FunctionNode>();
        var topLevelVars = new ArrayList<VarNode>();
        var topLevelNames = new java.util.HashSet<String>();
        for (var statement : program.getBody().getStatements()) {
            if (statement instanceof EmptyNode) continue;
            if (statement instanceof VarNode declaration) {
                if (declaration.isFunctionDeclaration()) {
                    if (!(declaration.getInit() instanceof FunctionNode function) || !function.hasSimpleParameterList()
                            || function.isAsync() || function.isGenerator()) {
                        throw unsupported("top-level code or function signature");
                    }
                    String name = function.getName();
                    switch (name) {
                        case "process" -> {
                            if (process != null) throw unsupported("duplicate process declaration");
                            process = function;
                        }
                        case "filter" -> {
                            if (filter != null) throw unsupported("duplicate filter declaration");
                            filter = function;
                        }
                        default -> {
                            if (!topLevelNames.add(name) || helpers.containsKey(name)) {
                                throw unsupported("duplicate top-level declaration");
                            }
                            helpers.put(name, function);
                        }
                    }
                    continue;
                }
                if (declaration.isClassDeclaration() || declaration.isExport() || declaration.isDestructuring()) {
                    throw unsupported("top-level class, export or destructuring declaration");
                }
                if (!declaration.isConst()) {
                    throw unsupported("mutable top-level variable declaration");
                }
                if (declaration.getName() != null) {
                    String name = declaration.getName().getName();
                    if ("process".equals(name) || "filter".equals(name) || helpers.containsKey(name)
                            || !topLevelNames.add(name)) {
                        throw unsupported("duplicate or shadowing top-level binding");
                    }
                }
                topLevelVars.add(declaration);
                continue;
            }
            throw unsupported("top-level code or function signature");
        }
        if (process == null) throw unsupported("process declaration unavailable");
        return new Functions(process, filter, Map.copyOf(helpers), List.copyOf(topLevelVars));
    }

    static Refused limit(String detail) { return new Refused(Diagnostic.LIMIT, detail); }
    static Refused unsupported(String detail) { return new Refused(Diagnostic.UNSUPPORTED, detail); }

    private static final class Budget extends NodeVisitor<LexicalContext> {
        int nodes;
        int depth;

        Budget() { super(new LexicalContext()); }

        @Override protected boolean enterDefault(Node node) {
            if (++nodes > MAX_NODES || ++depth > MAX_DEPTH) throw limit("JavaScript model AST budget exceeded");
            return true;
        }

        @Override protected Node leaveDefault(Node node) {
            depth--;
            return node;
        }
    }

    private JsModelParser() {}
}
