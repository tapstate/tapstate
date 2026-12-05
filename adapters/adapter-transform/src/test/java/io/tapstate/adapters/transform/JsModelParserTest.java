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
        refused("function process( {", Diagnostic.SYNTAX);
        refused("throw new Error('top-level sentinel'); function process(r) {return r;}", Diagnostic.UNSUPPORTED);
        refused("async function process(r) {return r;}", Diagnostic.UNSUPPORTED);
        refused("function process(r){} function process(r){return r;}", Diagnostic.UNSUPPORTED);
    }

    @Test void boundsSourceSizeAndAstTraversal() {
        refused(" ".repeat(JsModelParser.MAX_SOURCE_CHARS + 1), Diagnostic.LIMIT);
        refused("function process(r){" + "r.a=1;".repeat(1_200) + "return r;}", Diagnostic.LIMIT);
        refused("function process(r){return r" + ".a".repeat(200) + ";}", Diagnostic.LIMIT);
    }

    private static void refused(String source, Diagnostic problem) {
        assertThatThrownBy(() -> JsModelParser.parse(source)).isInstanceOfSatisfying(JsModelParser.Refused.class,
                refused -> assertThat(refused.problem).isEqualTo(problem));
    }
}
