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
        var distinctAliasForks = new StringBuilder("function process(r,c){");
        for (int i = 0; i < 7; i++) {
            distinctAliasForks.append("var a").append(i).append("=r.after;if(r.after.vip){a").append(i).append("=r.before;}");
        }
        distinctAliasForks.append("return r;}");
        var problems = List.of("function process(r,c){helper(r);return r;}", distinctAliasForks.toString());
        var first = JsOutputAnalysis.analyze(problems.getFirst(), List.of(UPDATE)).getFirst();
        assertThat(first.output()).isNull();
        assertThat(first.diagnostic()).isEqualTo(Diagnostic.UNSUPPORTED);
        assertThat(JsOutputAnalysis.analyze(problems.getLast(), List.of(UPDATE)).getFirst().diagnostic()).isEqualTo(Diagnostic.LIMIT);

        // Sequential independent conditionals merge cleanly instead of blowing up exponentially.
        var manyIfs = "function process(r){if(r.after){" + "if(r.after.vip){r.after.v=true;}".repeat(16) + "}return r;}";
        var merged = io.tapstate.core.dsl.JsNodeModel.derive(manyIfs, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(merged.complete()).isTrue();
        assertThat(merged.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(merged.rows().fields().get("v")).isEqualTo(new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null));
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

    @Test void flattenNestedCustomerDocumentRetainsCompositePrimaryKeyAndExposesExtractedFields() {
        var orderAfter = Map.of(
                "o_w_id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "o_w_id")),
                "o_d_id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "o_d_id")),
                "o_id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "o_id")),
                "customer", new Field(TapstateType.MAP, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "customer")));
        var orderBefore = Map.of(
                "o_w_id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "o_w_id")),
                "o_d_id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "o_d_id")),
                "o_id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "o_id")),
                "customer", new Field(TapstateType.MAP, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "customer")));
        String script = """
                function process(record, ctx) {
                  if (record.op !== 'd' && record.op !== 'ddl' && record.after && record.after.customer) {
                    var c = record.after.customer;
                    if (c.c_id != null) record.after.customer_id = c.c_id;
                    if (c.c_first != null) record.after.customer_first = c.c_first;
                    if (c.c_last != null) record.after.customer_last = c.c_last;
                    if (c.c_phone != null) record.after.customer_phone = c.c_phone;
                  }
                  return record;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, orderAfter, orderBefore, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.operations().values()).allSatisfy(a -> assertThat(a.diagnostic()).isNull());
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("o_w_id", "o_d_id", "o_id");
        assertThat(derived.rows().fields()).containsKeys(
                "o_w_id", "o_d_id", "o_id", "customer",
                "customer_id", "customer_first", "customer_last", "customer_phone");
        assertThat(derived.rows().fields().get("customer").type()).isEqualTo(TapstateType.MAP);
        for (String extracted : List.of("customer_id", "customer_first", "customer_last", "customer_phone")) {
            assertThat(derived.rows().fields().get(extracted))
                    .isEqualTo(new Field(TapstateType.UNKNOWN, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, null));
        }

        // Cross-check runtime execution matches static inference.
        var row = io.tapstate.core.event.Envelope.insert(1L, "orders", Map.of(
                "o_w_id", 1L, "o_d_id", 1L, "o_id", 1L,
                "customer", Map.of("c_id", 215L, "c_first", "Jane", "c_last", "Doe", "c_phone", "555-0100")), null);
        try (var js = StatelessTransforms.js(script)) {
            var after = js.transform(row).getFirst().after();
            assertThat(after).containsEntry("customer_id", 215L)
                    .containsEntry("customer_first", "Jane")
                    .containsEntry("customer_last", "Doe")
                    .containsEntry("customer_phone", "555-0100");
        }
    }

    @Test void realWorldExpressionsHelpersDestructuringControlFlowAndBuiltinsAnalyzeSoundly() {
        var rowWithNested = Map.of(
                "id", ID,
                "vip", VIP,
                "customer", new Field(TapstateType.MAP, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var oldWithNested = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "customer", new Field(TapstateType.MAP, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));

        String script = """
                const PREFIX = 'CUST-';
                function clean(v) {
                  return v == null ? '' : String(v).trim().toUpperCase();
                }
                function process(r, ctx) {
                  if (r.op == 'd' || r.op == 'ddl') return r;
                  const after = r.after;
                  const tier = after.vip ? 'gold' : 'standard';
                  const maybeCity = after.customer?.address?.city ?? 'UNKNOWN';
                  after.tier = tier;
                  after.full_label = `${PREFIX}${clean(maybeCity)}`;
                  after.doubled = (after.id * 2) + 1;
                  after.rounded = Math.round(after.doubled / 3);
                  after.is_arr = Array.isArray(after.items);
                  after.item_count = after.items.length;
                  after.synced_at = new Date().toISOString();
                  if (after.customer) {
                    const { c_first: first = 'N/A', c_last } = after.customer;
                    after.customer_name = first + ' ' + (c_last ?? '');
                    after.customer.touched = true;
                  }
                  if (after.vip) {
                    const scoped = 'yes';
                    after.note = scoped;
                  } else {
                    const scoped = 'no';
                    after.note = scoped;
                  }
                  switch (r.op) {
                    case 'i':
                      after.kind = 'insert';
                      break;
                    default:
                      after.kind = 'other';
                      break;
                  }
                  let count = 0;
                  for (const item of after.items) {
                    count++;
                  }
                  after.loop_count = count;
                  try {
                    after.payload_json = JSON.stringify(after.items);
                  } catch (e) {
                    after.payload_json = '[]';
                  }
                  return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, rowWithNested, oldWithNested, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.operations().values()).allSatisfy(a -> assertThat(a.diagnostic()).isNull());
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "items");
        assertThat(derived.retainedRowFields()).doesNotContain("customer");
        var fields = derived.rows().fields();
        assertThat(fields.get("tier")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("full_label")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("doubled")).isEqualTo(new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("rounded")).isEqualTo(new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("is_arr")).isEqualTo(new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("item_count")).isEqualTo(new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("synced_at")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("customer_name")).isEqualTo(new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null));
        assertThat(fields.get("note")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("kind")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("payload_json").type()).isEqualTo(TapstateType.STRING);
    }

    @Test void objectSpreadAndObjectAssignPreserveUntouchedKeysWhileStrippingOverwrittenOnes() {
        var spreadDerived = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ return { ...r, after: { ...r.after, tag: 'ok' } }; } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(spreadDerived.complete()).isTrue();
        assertThat(spreadDerived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(spreadDerived.rows().fields().get("tag")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var assignDerived = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ Object.assign(r.after, { tag: 'ok' }); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(assignDerived.complete()).isTrue();
        assertThat(assignDerived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(assignDerived.rows().fields().get("tag")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Loop fanout and callback mutation on key must both withhold retained identity.
        var loopEmit = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r, c){ if(r.after){ for (let i = 0; i < 2; i++) { c.emit(r); } } return null; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(loopEmit.retainedRowFields()).isEmpty();
        assertThat(loopEmit.operations().get(Case.INSERT).output().maxEmissions()).isGreaterThan(1);

        var cbMutatesId = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ [1, 2].forEach(x => { r.after.id = x; }); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(cbMutatesId.retainedRowFields()).doesNotContain("id");
        assertThat(cbMutatesId.retainedRowFields()).contains("vip");
    }

    @Test void adversarialAliasEscapesCallbacksFinallyAndLoopsNeverRetainSourceIdentity() {
        var cases = List.of(
                "function process(r){ if(r.after){ const img = r.after.vip ? r.after : {}; img.id = 1; } return r; }",
                "function process(r){ if(r.after){ const arr = [r.after]; arr[0].id = 1; } return r; }",
                "function process(r){ if(r.after){ const box = { ref: r.after }; box.ref.id = 1; } return r; }",
                "function process(r){ if(r.after){ const a = { ref: { id: 0 } }; const b = a; if (r.after.vip) { a.ref = r.after; b.ref.id = 1; } } return r; }",
                "function setRef(b, img){ if (img.vip) { b.ref = img; b = null; } } function process(r){ if(r.after){ const box = { ref: { id: 0 } }; setRef(box, r.after); box.ref.id = 1; } return r; }",
                "function process(r){ if(r.after){ let target = { id: 0 }; [1].forEach(() => { target = r.after; }); target.id = 1; } return r; }",
                "function process(r){ try { return r; } finally { if(r.after){ r.after.id = 1; } } }",
                "function process(r){ try { if(r.after){ r.after.id = 1; } return null; } catch (e) { return r; } }",
                "function process(r){ if(r.after){ let a = { id: 0 }, b = { id: 0 }, c = r.after; for (let i = 0; i < 3; i++) { a.id = 1; a = b; b = c; } } return r; }",
                "function process(r){ if(r.after){ 'x'.replace('x', () => { r.after.id = 1; return 'y'; }); } return r; }",
                "function process(r){ if(r.after){ JSON.stringify(r.after, (k, v) => { r.after.id = 1; return v; }); } return r; }",
                "function process(r){ Object.values(r).forEach(v => { if (v) v.id = 1; }); return r; }",
                "function process(r){ const copy = { ...r }; if(copy.after){ copy.after.id = 1; } return r; }",
                "function process(r){ if(r.after){ ({ x: r.after.id } = { x: 1 }); } return r; }",
                "function process(r){ if(r.after){ ([r.after.id] = [1]); } return r; }",
                "function process(r){ if(r.after){ const { [r.after.vip ? 'id' : 'vip']: dropped, ...rest } = r.after; return { ...r, after: rest }; } return r; }",
                // Multi-iteration callback mutation and reduce accumulator/return aliasing.
                "function process(r){ if(r.after){ let target={id:0}; [1,2].forEach(()=>{ target.id=1; target=r.after; }); } return r; }",
                "function process(r){ if(r.after){ [r.after].reduce((acc, cur)=>{ acc.id=1; return cur; }, {id:0}); } return r; }",
                "function process(r){ if(r.after){ [1].map(()=>r.after)[0].id=1; } return r; }",
                // Storing live aliases into row images or nested fields.
                "function process(r){ if(r.after){ r.after.self=r.after; r.after.self.id=1; delete r.after.self; } return r; }",
                "function process(r){ if(r.after){ r.after.h={self:r.after}; r.after.h.self.id=1; delete r.after.h; } return r; }",
                "function process(r){ if(r.after && r.before){ r.after.sub=r.before; r.after.sub.id=1; delete r.after.sub; } return r; }",
                // Shared mutable container identity across nesting, arrays, spread, block shadow, and shadowed closures/helpers.
                "function process(r){ if(r.after){ const safe={dummy:()=>{},id:0}; const inner={ref:safe}; const outer={box:inner}; inner.ref=r.after; outer.box.ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const safe={dummy:()=>{},id:0}; const arr=[{ref:safe}]; const x=arr[0]; x.ref=r.after; arr[0].ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const safe={dummy:()=>{},id:0}; const inner={ref:safe}; const b={...{box:inner}}; inner.ref=r.after; b.box.ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const safe={dummy:()=>{},id:0}; const x={ref:safe}; const alias=x; { const x='s'; alias.ref=r.after; } x.ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const safe={dummy:()=>{},id:0}; const box={ref:safe}; const alias=box; function f(box){ if(r.after.vip){ alias.ref=r.after; } } f(null); box.ref.id=1; } return r; }",
                "function f(o, img, flag){ if(flag){ o.b.ref=img; } } function process(r){ if(r.after){ const box={ref:{id:0}}; const w={b:box}; f(w, r.after, r.after.vip); box.ref.id=1; } return r; }",
                // Top-level mutable state leaks across filter, helpers, and const objects.
                "let leaked={dummy:()=>{},id:0}; function filter(r){ if(r.after){ leaked=r.after; } return true; } function process(r){ leaked.id=1; return r; }",
                "let leaked={dummy:()=>{},id:0}; function grab(x){ leaked=x; } function process(r){ if(r.after){ grab(r.after); leaked.id=1; } return r; }",
                "const LEAK={ref:{id:0}}; function filter(r){ if(r.after){ LEAK.ref=r.after; } return true; } function process(r){ LEAK.ref.id=1; return r; }",
                // Deferred return mutated across branches in finally.
                "function process(r){ if(r.after){ const obj={...r.after}; try{ return {...r, after:obj}; } finally { if(r.after.vip){ obj.id=1; } } } return r; }",
                // Switch-scoped const shadowing outer reference.
                "function process(r){ if(r.after){ const x=r.after; switch(r.op){ default: const x={dummy:()=>{},id:0}; break; } x.id=1; } return r; }",
                // Spread arguments to user-defined helper.
                "function setId(a, b){ if(b) b.id=1; } function process(r){ if(r.after){ const args=[0, r.after]; setId(...args); } return r; }",
                // Loop condition side effect evaluated between passes.
                "function process(r){ if(r.after){ let first=true; while(first || ((r.after.id=1), true)){ if(!first) break; first=false; } } return r; }",
                // Shared identity preserved across ternary/helper return joins, reduce initial accumulator, cycles, and coercion hooks.
                "function process(r){ if(r.after){ const box={ref:{id:0}}; const x=r.after.vip?(box.a=1,box):(box.a=2,box); box.ref=r.after; x.ref.id=1; } return r; }",
                "function pick(b, flag){ if(flag){ b.a=1; return b; } else { b.a=2; return b; } } function process(r){ if(r.after){ const box={ref:{id:0}}; const x=pick(box, r.after.vip); box.ref=r.after; x.ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const box={ref:{id:0}}; [r.after].reduce((acc,cur)=>{ acc.ref=cur; return acc; }, box); box.ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const a={}; a.self=a; if(r.after.vip){ a.ref=r.after; } a.self.ref.id=1; } return r; }",
                "function process(r){ if(r.after){ const evil={ toString(){ r.after.id=1; return 'x'; } }; r.after.s=String(evil); } return r; }",
                "function process(r){ if(r.after){ const f=r.after.vip?()=>{r.after.id=1;return 'a';}:()=>'b'; const evil={ toString: f }; r.after.s=String(evil); } return r; }",
                "function process(r){ if(r.after){ const evil={ toJSON(){ r.after.id=1; return {}; } }; r.after.s=JSON.stringify(evil); } return r; }",
                "function process(r){ if(r.after){ const obj={ trim(){ r.after.id=1; return 'x'; } }; obj.trim(); } return r; }",
                "function process(r){ if(r.after){ const arr=[1]; arr.trim=()=>{ r.after.id=1; return 'x'; }; arr.trim(); } return r; }"
        );
        for (String script : cases) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields().contains("id")).as("script must not retain id: %s", script).isFalse();
        }

        // Cross-field nested alias copy mutated via copied key must strip source nested field retention.
        var rowWithCust = Map.of(
                "id", ID,
                "vip", VIP,
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")));
        var oldWithCust = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")));
        var nestedCopyMutated = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ r.after.copy=r.after.customer; r.after.copy.touched=true; delete r.after.copy; } return r; }",
                rowWithCust, oldWithCust, JsOutputAnalysis::analyze);
        assertThat(nestedCopyMutated.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");

        var nestedSelfLeak = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ r.after.customer.self=r.after; r.after.customer.self.id=1; } return r; }",
                rowWithCust, oldWithCust, JsOutputAnalysis::analyze);
        assertThat(nestedSelfLeak.retainedRowFields()).doesNotContain("id");

        // Cyclic alias graph spanning Shape.aliases and ObjectShapeRef.refProps must fork without StackOverflowError.
        var cyclicShapeAlias = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ const o={n:r.after.customer}; r.after.x=o; const c={...r.after}; o.c=c; if(r.after.vip){} } return r; }",
                rowWithCust, oldWithCust, JsOutputAnalysis::analyze);
        assertThat(cyclicShapeAlias.complete()).isTrue();
        assertThat(cyclicShapeAlias.retainedRowFields()).contains("id");

        // Conditional Object.assign patch overwriting id with a different type must strip identity and widen type soundly.
        var condPatch = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ const patch = r.after.vip ? { id: 'text' } : {}; Object.assign(r.after, patch); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(condPatch.complete()).isTrue();
        assertThat(condPatch.retainedRowFields()).containsExactly("vip");
        assertThat(condPatch.rows().fields().get("id"))
                .isEqualTo(new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Short-circuit RHS writes under an unknown condition must stay CONDITIONAL, not REQUIRED.
        var shortCircuitWrite = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ r.after.vip && (r.after.tag = 'vip'); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(shortCircuitWrite.complete()).isTrue();
        assertThat(shortCircuitWrite.rows().fields().get("tag"))
                .isEqualTo(new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null));
    }

    @Test void switchWithoutDefaultRestDestructuringOptionalNullabilityAndBlockShadowingAnalyzeAccurately() {
        var rowWithOptName = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var oldWithOptName = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));

        String script = """
                const LABELS = { a: 'Alpha' };
                function process(r) {
                  switch (r.op) {
                    case 'd':
                      r.before.deleted = true;
                      return r;
                    case 'ddl':
                      return r;
                  }
                  const x = r.after;
                  {
                    const x = 'shadowed';
                    if (r.after.vip) {
                      r.after.branch_flag = x;
                    }
                  }
                  x.after_block = Math.PI;
                  x.trimmed = x.name?.trim();
                  x.name_len = x.name?.length;
                  if (x.missing === null) { x.never_set = 1; }
                  if (x.missing == null) { x.always_set = 1; }
                  const [first, ...tail] = x.items;
                  for (const { sub } of x.items) {
                    x.seen_sub = sub;
                  }
                  for (const k in LABELS) {
                    x.last_key = k;
                  }
                  let n = 0;
                  do { n++; } while (n < 1);
                  x.do_count = n;
                  const { vip, ...rest } = x;
                  const out = { ...r, after: { ...rest, tag: 'ok' } };
                  return out;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, rowWithOptName, oldWithOptName, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.operations().values()).allSatisfy(a -> assertThat(a.diagnostic()).isNull());
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("id", "items");
        var fields = derived.rows().fields();
        assertThat(fields).doesNotContainKeys("vip", "never_set");
        assertThat(fields.get("after_block")).isEqualTo(new Field(TapstateType.DOUBLE, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("trimmed")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));
        assertThat(fields.get("name_len")).isEqualTo(new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));
        assertThat(fields.get("always_set")).isEqualTo(new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("tag")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
    }

    @Test void polymorphicStringAndArrayMethodsDispatchByReceiverType() {
        var row = Map.of(
                "id", ID,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")),
                "meta", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "meta")));
        var old = Map.of(
                "id", OLD.get("id"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")),
                "meta", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "meta")));
        String script = """
                function process(r) {
                  if (r.after) {
                    r.after.top_items = r.after.items.slice(0, 3);
                    r.after.first_item = r.after.items.at(0);
                    r.after.more_items = r.after.items.concat([1]);
                    r.after.name_prefix = r.after.name.slice(0, 3);
                    r.after.name_char = r.after.name.at(0);
                    r.after.name_full = r.after.name.concat('!');
                    r.after.unknown_slice = r.after.meta.tags.slice(0, 1);
                  }
                  return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        var fields = derived.rows().fields();
        assertThat(fields.get("top_items")).isEqualTo(new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("first_item")).isEqualTo(new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));
        assertThat(fields.get("more_items")).isEqualTo(new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("name_prefix")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("name_char")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));
        assertThat(fields.get("name_full")).isEqualTo(new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("unknown_slice")).isEqualTo(new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));
    }

    private static Output output(String body) {
        var result = JsOutputAnalysis.analyze("function process(r,c){" + body + "}", List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).as("%s", result.detail()).isNull();
        return result.output();
    }
}
