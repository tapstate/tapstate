package io.tapstate.adapters.transform;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.JsNodeModel.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JsOutputAnalysisTest {
    private static final Field ID = new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "id"));
    private static final Field VIP = new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "vip"));
    private static final Map<String, Field> ROW = Map.of("id", ID, "vip", VIP);
    private static final Map<String, Field> OLD = Map.of(
            "id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "id")),
            "vip", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "vip")));
    private static final Event UPDATE = new Event("u", OLD, ROW);
    private static final Event DELETE = new Event("d", OLD, null);

    @Test void multipleEmitsAndTrailingReturnJoinTheirOwnSnapshots() {
        var output = output("c.emit(r); r.after.code = null; c.emit(r); r.after.code = 'vip'; return r;");
        assertThat(output.minEmissions()).isEqualTo(3);
        assertThat(output.maxEmissions()).isEqualTo(3);
        assertThat(output.before().fields()).isEqualTo(OLD);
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

    @Test void negatingAnUnknownConditionPreservesBothImagesAndBothFilterOutcomes() {
        var script = """
                function filter(r) { return !r.before.vip; }
                function process(r) {
                    if (!r.after.vip) { r.after.discount = 1; }
                    if (!r.before) { r.after.inserted = true; }
                    return r;
                }
                """;
        var result = JsOutputAnalysis.analyze(script, List.of(UPDATE)).getFirst().output();
        assertThat(result.minEmissions()).isZero();
        assertThat(result.maxEmissions()).isOne();
        assertThat(result.after().fields()).doesNotContainKey("inserted");
        assertThat(result.after().fields().get("discount").presence()).isEqualTo(Presence.CONDITIONAL);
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
        assertThat(output.before().fields()).isEqualTo(OLD);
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

    @Test void missingAfterImageOnDeleteHasAScopedDiagnosticWhileInsertFieldsRemainVisible() {
        var result = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){r.after.code='new';return r;}", ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(result.complete()).isFalse();
        assertThat(result.rows().fields().get("code")).isEqualTo(
                new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(result.operations().get(Case.DELETE).diagnostic()).isEqualTo(Diagnostic.ABSENT_IMAGE);
        assertThat(result.retainedRowFields()).isEmpty();
    }

    @Test void aFailingBranchOnDeleteCannotHideAnUnanalyzedAlternative() {
        var script = """
                function process(r) {
                    if (r.op === 'd') {
                        if (r.before.vip) { r.after.x=1; } else { r.op='i'; }
                    }
                    return r;
                }
                """;
        var result = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(result.operations().get(Case.DELETE).diagnostic()).isEqualTo(Diagnostic.UNSUPPORTED);
        assertThat(result.rows().additionalFieldsUnknown()).isTrue();
        assertThat(result.rows().fields().get("id").presence()).isEqualTo(Presence.CONDITIONAL);
        assertThat(result.retainedRowFields()).isEmpty();
    }

    @Test void hoistedLocalCanNeverBeMistakenForTheGlobalNumberConversion() {
        var script = "function process(r,c){r.after.id=Number(r.after.id);return r;var Number=r.after;}";
        var result = JsOutputAnalysis.analyze(script, List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).isEqualTo(Diagnostic.UNSUPPORTED);
        assertThat(result.output()).isNull();
    }

    @Test void sharedServiceParsesOnceForAllCdcVariantsAndSeparatesInsertFromDelete() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var result = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r,c) {
                    if (r.after) { r.after.tag = null; }
                    if (r.op === 'd') { r.before.deleted=true; }
                    return r;
                }
                """, ROW, OLD, (script, events) -> {
            calls.incrementAndGet();
            return JsOutputAnalysis.analyze(script, events);
        });
        assertThat(calls.get()).isOne();
        assertThat(result.complete()).isTrue();
        assertThat(result.retainedRowFields()).containsExactlyInAnyOrder("vip", "id");
        assertThat(result.rows().fields()).containsOnlyKeys("id", "vip", "tag");
        assertThat(result.operations().get(Case.DELETE).output().before().fields()).containsKey("deleted");
        assertThat(result.operations().get(Case.UPDATE_WITHOUT_BEFORE).output().before()).isNull();
    }

    @Test void fanoutAndReplayingTheOldImageCannotProveASingleOutputIdentity() {
        var fanout = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r,c){if(r.after){c.emit(r);}return r;}", ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(fanout.retainedRowFields()).isEmpty();
        assertThat(fanout.operations().get(Case.INSERT).output().maxEmissions()).isEqualTo(2);
        var replay = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){return {after:r.before};}", ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(replay.rows().fields().get("id").retainedInput()).isEqualTo(new Slot(Role.BEFORE,"id"));
        assertThat(replay.retainedRowFields()).isEmpty();
    }

    @Test void emittedRowsWithoutAnAfterImageCannotProveAKey() {
        var input = io.tapstate.core.event.Envelope.insert(1L, "orders", Map.of("id", 7L, "vip", true), null);
        for (String condition : List.of("r.op === 'i'", "r.after.vip")) {
            String script = "function process(r){if(r.after){if (" + condition + ") return {before:r.before};} return r;}";
            var actual = StatelessTransforms.js(script).transform(input);
            assertThat(actual).hasSize(1);
            assertThat(actual.getFirst().after()).isNull();
            var result = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(result.operations().get(Case.INSERT).output().maxEmissions()).isOne();
            assertThat(result.retainedRowFields()).isEmpty();
            assertThat(result.rows().sometimesAbsent()).isTrue();
            assertThat(result.rows().fields()).containsKey("id");
        }
        var onlyMissing = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r,c){c.emit({before:r.before}); return null;}", ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(onlyMissing.rows().sometimesAbsent()).isTrue();
        assertThat(onlyMissing.rows().fields()).isEmpty();
        var dropped = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){if(r.op === 'i') return null; return r;}", ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(dropped.operations().get(Case.INSERT).output().maxEmissions()).isZero();
        assertThat(dropped.rows().sometimesAbsent()).isFalse();
        assertThat(dropped.retainedRowFields()).contains("id");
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
