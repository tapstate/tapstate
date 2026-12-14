package io.tapstate.adapters.transform;

import org.junit.jupiter.api.Test;
import io.tapstate.core.dsl.JsNodeModel.Diagnostic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsModelParserTest {
    @Test void modernRuntimeSyntaxIsParsedWithoutCallingTheScript() {
        var functions = JsModelParser.parse("""
                function filter(record) { return record.after?.enabled ?? false; }
                function process(record, ctx) { throw new Error("must never execute"); }
                """);
        assertThat(functions.process().getName()).isEqualTo("process");
        assertThat(functions.filter().getName()).isEqualTo("filter");
    }

    @Test void distinguishesInvalidSyntaxFromCodeWhoseEffectsAreUnknown() {
        assertThatThrownBy(() -> JsModelParser.parse("function process( {"))
                .isInstanceOfSatisfying(JsModelParser.Refused.class, refused -> {
                    assertThat(refused.problem).isEqualTo(Diagnostic.SYNTAX);
                    assertThat(refused.line).isEqualTo(1);
                    assertThat(refused.column).isEqualTo(19);
                });
        refused("throw new Error('top-level sentinel'); function process(r) {return r;}", Diagnostic.UNSUPPORTED);
        refused("let mutableTop = 1; function process(r) {return r;}", Diagnostic.UNSUPPORTED);
        refused("var hoistedTop = 1; function process(r) {return r;}", Diagnostic.UNSUPPORTED);
        refused("async function process(r) {return r;}", Diagnostic.UNSUPPORTED);
        refused("function process(r){} function process(r){return r;}", Diagnostic.UNSUPPORTED);
    }

    @Test void acceptsTopLevelEmptySemicolonsHelpersAndConstantsBesideEntryPoints() {
        var functions = JsModelParser.parse("""
                ;
                const PREFIX = 'ord_';
                function normalize(v) { return String(v).trim(); }
                function filter(r){return true;};
                function process(r){return r;};
                """);
        assertThat(functions.filter().getName()).isEqualTo("filter");
        assertThat(functions.process().getName()).isEqualTo("process");
        assertThat(functions.helpers()).containsOnlyKeys("normalize");
        assertThat(functions.topLevelVars()).hasSize(1);
    }

    @Test void boundsSourceSizeAndAstTraversal() {
        refused(" ".repeat(JsModelParser.MAX_SOURCE_CHARS + 1), Diagnostic.LIMIT);
        refused("function process(r){" + "r.a=1;".repeat(1_200) + "return r;}", Diagnostic.LIMIT);
        refused("function process(r){return r" + ".a".repeat(200) + ";}", Diagnostic.LIMIT);
        // Deep parenthesized nesting triggers StackOverflowError inside the parser before visitor traversal.
        refused("function process(r){return " + "(".repeat(12_000) + "1" + ")".repeat(12_000) + ";}", Diagnostic.LIMIT);
    }

    @Test void rejectsMissingEntryPointDuplicatesUnsupportedSignaturesAndTopLevelBindings() {
        refused("function helper(x) { return x; }", Diagnostic.UNSUPPORTED);
        refused("function process(r = {}) { return r; }", Diagnostic.UNSUPPORTED);
        refused("function* process(r) { yield r; }", Diagnostic.UNSUPPORTED);
        refused("function filter(r){return true;} function filter(r){return false;} function process(r){return r;}",
                Diagnostic.UNSUPPORTED);
        refused("function helper(){} function helper(){} function process(r){return r;}", Diagnostic.UNSUPPORTED);
        refused("class Helper {} function process(r){return r;}", Diagnostic.UNSUPPORTED);
        refused("const { a } = { a: 1 }; function process(r){return r;}", Diagnostic.UNSUPPORTED);
        refused("const process = 1;", Diagnostic.UNSUPPORTED);
        refused("const filter = 1; function process(r){return r;}", Diagnostic.UNSUPPORTED);
    }

    private static void refused(String source, Diagnostic problem) {
        assertThatThrownBy(() -> JsModelParser.parse(source)).isInstanceOfSatisfying(JsModelParser.Refused.class,
                refused -> assertThat(refused.problem).isEqualTo(problem));
    }
}
