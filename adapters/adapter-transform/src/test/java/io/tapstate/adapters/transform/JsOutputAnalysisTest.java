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

    @Test void idiomaticNullGuardsLogicalOpsLogAndNegativeLiteralsAgreeWithRuntime() {
        var nullGuard = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                    if (r.after === null) return r;
                    r.after.status = 'ok';
                    return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(nullGuard.complete()).isTrue();
        assertThat(nullGuard.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(nullGuard.rows().fields().get("status"))
                .isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        String script = """
                function process(r, c) {
                    if (r.after !== null && r.op !== 'd') {
                        c.log(r.op);
                        r.after.delta = -1;
                        r.after.neg = -2.5;
                        r.after.negZero = -0;
                    }
                    if (!r.after || 'd' === r.op) {
                        return r;
                    }
                    if (null !== r.after && r.after.vip) {
                        r.after.tier = 'gold';
                    }
                    return r;
                };
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(derived.rows().fields().get("delta")).isEqualTo(new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(derived.rows().fields().get("neg")).isEqualTo(new Field(TapstateType.DOUBLE, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(derived.rows().fields().get("negZero")).isEqualTo(new Field(TapstateType.DOUBLE, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(derived.rows().fields().get("tier")).isEqualTo(new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null));

        var row = io.tapstate.core.event.Envelope.insert(1L, "orders", Map.of("id", 7L, "vip", true), null);
        try (var js = StatelessTransforms.js(script)) {
            var after = js.transform(row).getFirst().after();
            assertThat(after.get("delta")).isEqualTo(-1L);
            assertThat(after.get("neg")).isEqualTo(-2.5d);
            assertThat(after.get("negZero")).isInstanceOf(Double.class);
        }

        // Unknown left operand of && must still mark exploredAlternatives so an unanalyzed else branch is never hidden.
        var shortCircuitFailure = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                    if (r.op === 'd') {
                        if (r.before.vip && r.after.x) { return r; } else { r.op = 'i'; }
                    }
                    return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(shortCircuitFailure.operations().get(Case.DELETE).diagnostic()).isEqualTo(Diagnostic.UNSUPPORTED);
        assertThat(shortCircuitFailure.retainedRowFields()).isEmpty();
    }

    @Test void wideTablesStayWithinWorkBudgetAcrossSixtyFourBranches() {
        var wideAfter = new java.util.LinkedHashMap<String, Field>();
        var wideBefore = new java.util.LinkedHashMap<String, Field>();
        wideAfter.put("id", ID);
        wideBefore.put("id", OLD.get("id"));
        for (int i = 0; i < 1_000; i++) {
            String name = "c" + i;
            wideAfter.put(name, new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, name)));
            wideBefore.put(name, new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, name)));
        }
        String script = """
                function process(r) {
                    if (r.after) {
                        if (r.after.c0) { r.after.f0 = 'a'; }
                        if (r.after.c1) { r.after.f1 = 'b'; }
                        if (r.after.c2) { r.after.f2 = 'c'; }
                        if (r.after.c3) { r.after.f3 = 'd'; }
                        if (r.after.c4) { r.after.f4 = 'e'; }
                        if (r.after.c5) { r.after.f5 = 'f'; }
                    }
                    return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, wideAfter, wideBefore, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.retainedRowFields()).contains("id");
        assertThat(derived.rows().fields()).hasSize(1_007).containsKeys("id", "c999", "f0", "f5");
        assertThat(derived.rows().fields().get("f5").presence()).isEqualTo(Presence.CONDITIONAL);
    }

    @Test void deleteAndDdlFanoutWithholdRetainedRowFields() {
        for (String op : List.of("d", "ddl")) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(
                    "function process(r, c) { if (r.op === '" + op + "') { c.emit(r); } return r; }",
                    ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.complete()).isTrue();
            assertThat(derived.retainedRowFields()).isEmpty();
        }
    }

    @Test void adversarialKeyMutationsAndUnsupportedConstructsNeverRetainSourceIdentity() {
        var cases = List.of(
                "function process(r){ if(r.after){ Object.assign(r.after, {id: 1}); } return r; }",
                "function process(r){ if(r.after){ return { ...r, after: { ...r.after, id: 1 } }; } return r; }",
                "function process(r){ if(r.after){ r.after['id'] = 1; } return r; }",
                "function process(r){ if(r.after){ delete r.after['id']; } return r; }",
                "function process(r){ if(r.after){ r.after.meta.id = 1; } return r; }",
                "function process(r){ if(r.after){ r.after.id += 1; } return r; }",
                "function process(r){ if(r.after){ r.after.id++; } return r; }",
                "function process(r){ const r2 = r; if(r2.after){ r2.after.id = 1; } return r; }",
                "function filter(r){ if(r.after){ r.after.id = 1; } return true; } function process(r){ return r; }",
                "function process(r){ for(let i = 0; i < 1; i++){ if(r.after){ r.after.id = 1; } } return r; }",
                "function process(r){ try { if(r.after){ r.after.id = 1; } } catch (e) {} return r; }"
        );
        for (String script : cases) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields().contains("id")).as("script must not retain id: %s", script).isFalse();
        }
    }

    @Test void upstreamAbsentAfterAndOpenImagesPropagateThroughDerive() {
        var guarded = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ r.after.tag = 'ok'; } return r; }",
                ROW, OLD, true, false, JsOutputAnalysis::analyze);
        assertThat(guarded.complete()).isTrue();
        assertThat(guarded.rows().sometimesAbsent()).isTrue();
        assertThat(guarded.retainedRowFields()).isEmpty();

        var unguarded = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ r.after.tag = 'ok'; return r; }",
                ROW, OLD, true, false, JsOutputAnalysis::analyze);
        assertThat(unguarded.complete()).isFalse();
        assertThat(unguarded.operations().get(Case.INSERT).diagnostic()).isEqualTo(Diagnostic.ABSENT_IMAGE);
        assertThat(unguarded.rows().sometimesAbsent()).isTrue();
        assertThat(unguarded.rows().fields()).containsKey("tag");

        var openPassThrough = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ r.after.tag = 'ok'; } return r; }",
                ROW, OLD, false, true, JsOutputAnalysis::analyze);
        assertThat(openPassThrough.rows().additionalFieldsUnknown()).isTrue();

        var rebuiltClosed = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ return { op: r.op, before: r.before, after: { tag: 'ok' } }; }",
                ROW, OLD, true, true, JsOutputAnalysis::analyze);
        assertThat(rebuiltClosed.rows().sometimesAbsent()).isFalse();
        assertThat(rebuiltClosed.rows().additionalFieldsUnknown()).isFalse();
        assertThat(rebuiltClosed.rows().fields()).containsOnlyKeys("tag");
    }

    @Test void syntaxFailureCarriesStructuredLineAndColumn() {
        var result = JsOutputAnalysis.analyze("function process( {", List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).isEqualTo(Diagnostic.SYNTAX);
        assertThat(result.line()).isEqualTo(1);
        assertThat(result.column()).isEqualTo(19);
    }

    @Test void deleteDroppingScriptRetainsPrimaryKeyEndToEndThroughStreamDerivation() {
        var orders = new io.tapstate.core.dsl.NodeModelDerivation.SourceNode("db", "db", "db", "orders", "orders",
                io.tapstate.core.dsl.NodeColumns.known(Map.of("id", "INT64 NOT NULL", "vip", "BOOLEAN NOT NULL")));
        var pk = new io.tapstate.core.dsl.NodeModelEvidence.SourceIdentity(
                io.tapstate.core.dsl.NodeModelEvidence.Kind.PRIMARY_KEY, List.of("id"), true);
        var dropDeletes = new io.tapstate.core.model.PipelineResource("flow", null,
                List.of(io.tapstate.core.model.SourceRef.bare("db")),
                List.of(io.tapstate.core.model.Step.inline("js",
                        io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("db")),
                        new io.tapstate.core.model.TransformBody.Js("function process(r){ if (r.op === \"d\") return null; return r; }"), null)),
                null, null, null, null);
        var kept = io.tapstate.core.dsl.NodeModelDerivation.deriveWithEvidence(dropDeletes, List.of(orders),
                java.util.Set.of("db"), Map.of(), false, Map.of("db", List.of(pk)), JsOutputAnalysis::analyze);
        assertThat(kept.derivation().models().get("js").known()).isTrue();
        assertThat(kept.derivation().models().get("js").origins()).containsEntry("id", "id");
        assertThat(kept.derivation().models().get("js").unchangedFields()).contains("id");
        assertThat(kept.outputs().get("js").identities()).singleElement()
                .satisfies(key -> assertThat(key.matches(List.of("id"))).isTrue());

        var mutateDeletes = new io.tapstate.core.model.PipelineResource("flow", null,
                List.of(io.tapstate.core.model.SourceRef.bare("db")),
                List.of(io.tapstate.core.model.Step.inline("js",
                        io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("db")),
                        new io.tapstate.core.model.TransformBody.Js("function process(r){ if (r.op === \"d\") { r.before.id = 0; } return r; }"), null)),
                null, null, null, null);
        var dropped = io.tapstate.core.dsl.NodeModelDerivation.deriveWithEvidence(mutateDeletes, List.of(orders),
                java.util.Set.of("db"), Map.of(), false, Map.of("db", List.of(pk)), JsOutputAnalysis::analyze);
        assertThat(dropped.derivation().models().get("js").origins()).doesNotContainKey("id");
        assertThat(dropped.outputs().get("js").identities()).singleElement()
                .satisfies(key -> assertThat(key.matches(List.of("id"))).isFalse());
    }

    private static Output output(String body) {
        var result = JsOutputAnalysis.analyze("function process(r,c){" + body + "}", List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).as("%s", result.detail()).isNull();
        return result.output();
    }
}
