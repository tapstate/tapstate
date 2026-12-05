package io.tapstate.adapters.transform;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.JsNodeModel.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JsOutputAnalysisTest {
    private static final Field ID = new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, "id");
    private static final Field VIP = new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, "vip");
    private static final Map<String, Field> ROW = Map.of("id", ID, "vip", VIP);
    private static final Event UPDATE = new Event("u", ROW, ROW);
    private static final Event DELETE = new Event("d", ROW, null);

    @Test void multipleEmitsAndTrailingReturnJoinTheirOwnSnapshots() {
        var output = output("c.emit(r); r.after.code = null; c.emit(r); r.after.code = 'vip'; return r;");
        assertThat(output.minEmissions()).isEqualTo(3);
        assertThat(output.maxEmissions()).isEqualTo(3);
        assertThat(output.before().fields()).isEqualTo(ROW);
        assertThat(output.after().fields().get("id")).isEqualTo(ID);
        assertThat(output.after().fields().get("code")).isEqualTo(
                new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, null));
    }

    @Test void earlyReturnsAliasesAndDeletesArePathSensitive() {
        var output = output("var doc=r.after; if(doc.vip){return null;} doc.order_no=doc.id; delete doc.id; return r;");
        assertThat(output.minEmissions()).isZero();
        assertThat(output.maxEmissions()).isOne();
        assertThat(output.after().fields()).doesNotContainKey("id");
        assertThat(output.after().fields().get("order_no")).isEqualTo(
                new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(output.after().fields().get("vip")).isEqualTo(VIP);
    }

    @Test void filterEffectsAndDeleteBeforeImageUseTheRuntimeOrder() {
        var script = """
                function filter(r){if(r.before){r.before.seen=true;} return r.before.vip;}
                function process(r,c){if(r.op === 'd'){c.emit(r);return null;} r.after.tag=null;return r;}
                """;
        var results = JsOutputAnalysis.analyze(script, List.of(DELETE, UPDATE));
        var deletion = results.getFirst().output();
        assertThat(deletion.after()).isNull();
        assertThat(deletion.before().fields().get("seen").type()).isEqualTo(TapstateType.BOOLEAN);
        assertThat(deletion.minEmissions()).isZero();
        assertThat(deletion.maxEmissions()).isOne();
        var update = results.getLast().output();
        assertThat(update.after().fields().get("tag")).isEqualTo(
                new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NULL_ONLY, null));
    }

    @Test void literalRecordOutputsAreIndependentOfTheInputSkeleton() {
        var output = output("c.emit({after:{price:2.25}}); return {before:r.before,after:{price:1}};");
        assertThat(output.before().sometimesAbsent()).isTrue();
        assertThat(output.after().fields()).containsOnlyKeys("price");
        assertThat(output.after().fields().get("price").type()).isEqualTo(TapstateType.UNKNOWN);
    }

    @Test void dynamicImageOnlyAffectsThatImageAndLaterKnownWritesCanRecoverFields() {
        var output = output("r.after[r.after.id]=null; r.after.tag='confirmed'; return r;");
        assertThat(output.before().fields()).isEqualTo(ROW);
        assertThat(output.after().additionalFieldsUnknown()).isTrue();
        assertThat(output.after().fields()).containsOnlyKeys("tag");
        assertThat(output.after().fields().get("tag").type()).isEqualTo(TapstateType.STRING);
    }

    @Test void boundedAliasesAndConversionAgreeWithActualEmissions() {
        String script = """
                function process(r,c){
                    const doc = r.after;
                    if(doc.vip){ let image = r.after; image.price = Number(doc.id); }
                    c.emit({op:r.op,ts:r.ts,src:r.src,before:r.before,after:doc,schema:null});
                    doc.label = String(doc.id);
                    return r;
                }
                """;
        var model = JsOutputAnalysis.analyze(script, List.of(UPDATE)).getFirst();
        assertThat(model.diagnostic()).as("%s", model.detail()).isNull();
        var fields = model.output().after().fields();
        assertThat(fields.get("price")).isEqualTo(new Field(TapstateType.UNKNOWN, Presence.CONDITIONAL, Nulls.NON_NULL, null));
        assertThat(fields.get("label")).isEqualTo(new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null));
        var row = io.tapstate.core.event.Envelope.insert(1L, "orders", Map.of("id", 42L, "vip", true), null);
        var actual = StatelessTransforms.js(script).transform(row);
        assertThat(actual).hasSize(2);
        assertThat(actual.getFirst().after()).containsEntry("price", 42L).doesNotContainKey("label");
        assertThat(actual.getLast().after()).containsEntry("label", "42");
    }

    @Test void hoistedLocalCanNeverBeMistakenForTheGlobalNumberConversion() {
        var script = "function process(r,c){r.after.id=Number(r.after.id);return r;var Number=r.after;}";
        var result = JsOutputAnalysis.analyze(script, List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).isEqualTo(Diagnostic.UNSUPPORTED);
        assertThat(result.output()).isNull();
    }

    @Test void opaqueCallsAndExcessPathsDoNotBecomeInputIdentity() {
        var problems = List.of("function process(r,c){helper(r);return r;}",
                "function process(r,c){" + "if(r.after.vip){r.after.v=true;}".repeat(8) + "return r;}");
        var first = JsOutputAnalysis.analyze(problems.getFirst(), List.of(UPDATE)).getFirst();
        assertThat(first.output()).isNull();
        assertThat(first.diagnostic()).isEqualTo(Diagnostic.UNSUPPORTED);
        assertThat(JsOutputAnalysis.analyze(problems.getLast(), List.of(UPDATE)).getFirst().diagnostic()).isEqualTo(Diagnostic.LIMIT);
    }

    private static Output output(String body) {
        var result = JsOutputAnalysis.analyze("function process(r,c){" + body + "}", List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).as("%s", result.detail()).isNull();
        return result.output();
    }
}
