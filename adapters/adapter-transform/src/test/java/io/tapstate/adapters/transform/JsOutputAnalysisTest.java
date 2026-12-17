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
        assertThat(merged.rows().fields()).containsEntry("v", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null));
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
            assertThat(derived.retainedRowFields()).as("script must not retain id: %s", script).isSubsetOf("vip");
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
        assertThat(derived.operations().values()).isNotEmpty().allSatisfy(a -> assertThat(a.diagnostic()).isNull());
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("o_w_id", "o_d_id", "o_id");
        assertThat(derived.rows().fields()).containsKeys(
                "o_w_id", "o_d_id", "o_id", "customer",
                "customer_id", "customer_first", "customer_last", "customer_phone");
        assertThat(derived.rows().fields().get("customer").type()).isEqualTo(TapstateType.MAP);
        for (String extracted : List.of("customer_id", "customer_first", "customer_last", "customer_phone")) {
            assertThat(derived.rows().fields())
                    .containsEntry(extracted, new Field(TapstateType.UNKNOWN, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, null));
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
        assertThat(derived.operations().values()).isNotEmpty().allSatisfy(a -> assertThat(a.diagnostic()).isNull());
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "items").doesNotContain("customer");
        var fields = derived.rows().fields();
        assertThat(fields)
                .containsEntry("tier", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("full_label", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("doubled", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("rounded", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("is_arr", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("item_count", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("synced_at", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("customer_name", new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("note", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("kind", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
        assertThat(fields.get("payload_json").type()).isEqualTo(TapstateType.STRING);
    }

    @Test void objectSpreadAndObjectAssignPreserveUntouchedKeysWhileStrippingOverwrittenOnes() {
        var spreadDerived = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ return { ...r, after: { ...r.after, tag: 'ok' } }; } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(spreadDerived.complete()).isTrue();
        assertThat(spreadDerived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(spreadDerived.rows().fields()).containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var assignDerived = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ Object.assign(r.after, { tag: 'ok' }); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(assignDerived.complete()).isTrue();
        assertThat(assignDerived.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(assignDerived.rows().fields()).containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Loop fanout and callback mutation on key must both withhold retained identity.
        var loopEmit = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r, c){ if(r.after){ for (let i = 0; i < 2; i++) { c.emit(r); } } return null; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(loopEmit.retainedRowFields()).isEmpty();
        assertThat(loopEmit.operations().get(Case.INSERT).output().maxEmissions()).isGreaterThan(1);

        var cbMutatesId = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ [1, 2].forEach(x => { r.after.id = x; }); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(cbMutatesId.retainedRowFields()).contains("vip").doesNotContain("id");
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
            assertThat(derived.retainedRowFields()).as("script must not retain id: %s", script).isSubsetOf("vip");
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
        assertThat(nestedSelfLeak.retainedRowFields()).isEmpty();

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
        assertThat(condPatch.rows().fields())
                .containsEntry("id", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Short-circuit RHS writes under an unknown condition must stay CONDITIONAL, not REQUIRED.
        var shortCircuitWrite = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ r.after.vip && (r.after.tag = 'vip'); } return r; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(shortCircuitWrite.complete()).isTrue();
        assertThat(shortCircuitWrite.rows().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null));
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
        assertThat(derived.operations().values()).isNotEmpty().allSatisfy(a -> assertThat(a.diagnostic()).isNull());
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("id", "items");
        var fields = derived.rows().fields();
        assertThat(fields)
                .doesNotContainKeys("vip", "never_set")
                .containsEntry("after_block", new Field(TapstateType.DOUBLE, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("trimmed", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("name_len", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("always_set", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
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
        assertThat(fields)
                .containsEntry("top_items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("first_item", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("more_items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("name_prefix", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("name_char", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("name_full", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("unknown_slice", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));
    }

    @Test void globalFunctionsBuiltinNamespacesAndConstructorsProduceAccurateTypesAndRejectUnknowns() {
        var row = Map.of(
                "id", ID,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));
        String script = """
                function process(r) {
                  if (!r.after) return r;
                  const a = r.after;
                  a.b = Boolean(a.id);
                  a.pi = parseInt(a.name, 10);
                  a.pf = parseFloat(a.name);
                  a.nan = isNaN(a.id);
                  a.fin = isFinite(a.id);
                  a.enc = encodeURIComponent(a.name);
                  a.mx = Math.max(...a.items);
                  a.nis = Number.isInteger(a.id);
                  a.npi = Number.parseInt(a.name);
                  a.nmax = Number.MAX_SAFE_INTEGER;
                  a.now = Date.now();
                  a.dp = Date.parse(a.name);
                  a.du = Date.UTC(2026, 0, 1);
                  a.jp = JSON.parse(a.name);
                  a.af1 = Array.from(a.items);
                  a.af2 = Array.from(a.items, x => String(x));
                  a.af0 = Array.from([]);
                  a.ao = Array.of(1, ...a.items);
                  a.ao0 = Array.of();
                  a.ok = Object.keys(a);
                  a.ov = Object.values(a);
                  a.oe = Object.entries(a);
                  a.oho = Object.hasOwn(a, 'id');
                  a.ofe = Object.fromEntries(a.items);
                  a.re = new RegExp('a+');
                  a.err = new Error('msg');
                  return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.retainedRowFields()).containsExactlyInAnyOrder("id", "name", "items");
        var fields = derived.rows().fields();
        assertThat(fields)
                .containsEntry("b", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("pi", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("nan", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("enc", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("nis", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("now", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("af1", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("ao", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("ok", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("oho", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("ofe", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null));

        for (String bad : List.of(
                "function process(r){ r.after.x = Math.bad(1); return r; }",
                "function process(r){ r.after.x = JSON.bad(1); return r; }",
                "function process(r){ r.after.x = Array.bad(1); return r; }",
                "function process(r){ r.after.x = Number.bad(1); return r; }",
                "function process(r){ r.after.x = Date.bad(1); return r; }",
                "function process(r){ r.after.x = Object.bad(1); return r; }",
                "function process(r){ r.after.x = String(); return r; }",
                "function process(r){ r.after.x = new UnknownType(); return r; }",
                "function process(r){ r.after.x = eval('1'); return r; }",
                "function process(r){ r.after.x = Array.from(); return r; }",
                "function process(r){ r.after.x = Array.from(undefined); return r; }",
                "function process(r){ r.after.x = String.fromCharCode(65); return r; }")) {
            assertRefused(bad, Diagnostic.UNSUPPORTED);
        }
    }

    @Test void valueMethodsMutatingArraysCallbacksAndRecursionLimitsBehaveSoundly() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")),
                "payload", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "payload")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")),
                "payload", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "payload")));
        String script = """
                function process(r) {
                  if (!r.after) return r;
                  const a = r.after;
                  a.sw = a.name.startsWith('a');
                  a.idx = a.name.indexOf('a');
                  a.cc = a.name.charCodeAt(0);
                  a.parts = a.name.split(',');
                  const parts = a.name.split(',');
                  a.filt = parts.filter((el, idx, arr) => idx >= 0 && arr.length > 0);
                  a.flat = parts.flatMap(el => [el]);
                  a.spliced = parts.toSpliced(0, 1, 'z');
                  a.rev = parts.toReversed();
                  a.sorted = parts.toSorted((x, y) => x.localeCompare(y));
                  a.found = parts.find(x => x.length > 0);
                  a.red = parts.reduce((acc, cur, idx, arr) => acc + cur, '');
                  a.redNoInit = parts.reduceRight((acc, cur) => acc);
                  a.mappedItems = a.items.map(el => el);
                  a.matched = a.name.match(/a/);
                  a.val = a.name.valueOf();
                  a.fe = parts.forEach(x => {});
                  const local = [1, 2];
                  a.pLen = local.push(3, ...parts);
                  local.unshift(0);
                  a.popped = local.pop();
                  a.shifted = local.shift();
                  a.sp = local.splice(0, 1, 'a');
                  local.fill('b', 0, 1);
                  local.sort();
                  local.reverse();
                  a.items.push('extra');
                  a.unkSlice = a.payload.slice(0, 1);
                  a.unkAt = a.payload.at(0);
                  a.unkConcat = a.payload.concat(1);
                  a.nestedAt = a.customer.tags.at(0);
                  const nestedConcat = a.customer.tags.concat(1);
                  return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).as("%s", derived.operations()).isTrue();
        assertThat(derived.retainedRowFields())
                .containsExactlyInAnyOrder("id", "vip", "name", "customer", "payload");
        var fields = derived.rows().fields();
        assertThat(fields)
                .containsEntry("sw", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("idx", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("parts", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("pLen", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("val", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Cross-check runtime execution with an UNKNOWN-typed payload value that supports slice/at/concat.
        var runtimeInput = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of(
                "id", 1L, "vip", true, "name", "a,b",
                "items", new java.util.ArrayList<>(List.of("i1")),
                "customer", Map.of("tags", List.of("t1")),
                "payload", "abc"), null);
        try (var js = StatelessTransforms.js(script)) {
            var outAfter = js.transform(runtimeInput).getFirst().after();
            assertThat(outAfter)
                    .containsEntry("unkSlice", "a")
                    .containsEntry("unkAt", "a")
                    .containsEntry("unkConcat", "abc1")
                    .containsEntry("sw", true)
                    .containsEntry("val", "a,b");
        }

        // Callback emitting records scales maxEmissions to fanout.
        var cbEmit = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r, c){ if (r.after) { [1, 2].forEach(() => c.emit(r)); } return null; }",
                ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(cbEmit.operations().get(Case.INSERT).output().maxEmissions()).isGreaterThan(1);
        assertThat(cbEmit.retainedRowFields()).isEmpty();

        var eventWithNested = new Event("u", old, row);
        for (String bad : List.of(
                "const A = [1]; function process(r){ A.push(2); return r; }",
                "function process(r){ r.after.name.push(1); return r; }",
                "function process(r){ r.after.items.push(r.after); return r; }",
                "function process(r){ r.after.items.push(r.after.customer); return r; }",
                "function process(r){ r.after.name.unknownMethod(); return r; }",
                "function process(r){ r.after.items.map(r.after.id); return r; }",
                "function process(r){ const f = r.after.vip ? (x => x) : r.after; [1].map(f); return r; }")) {
            assertRefused(bad, eventWithNested, Diagnostic.UNSUPPORTED);
        }
        assertRefused("function rec(n){ return rec(n - 1); } function process(r){ rec(1); return r; }", Diagnostic.LIMIT);
    }

    @Test void unaryBinaryOperatorsNullishCoalescingAndLiteralEdgeCases() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "name")),
                "customer", new Field(TapstateType.MAP, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "customer")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "name")),
                "customer", new Field(TapstateType.MAP, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "customer")));
        String script = """
                function process(r) {
                  if (!r.after) return r;
                  const a = r.after;
                  a.tUndef = typeof noSuchGlobal;
                  a.tId = typeof a.id;
                  a.v = void (a.seen = true);
                  a.uPlus = +a.id;
                  a.uNeg = -a.id;
                  a.uNot = ~a.id;
                  let n = 1;
                  ++n;
                  --n;
                  n--;
                  n += 2;
                  n -= 1;
                  let s = 'a';
                  s += 'b';
                  let flag = a.vip;
                  flag &&= true;
                  flag ||= false;
                  flag ??= true;
                  a.comma = (n = 3, s);
                  a.andFalse = false && a.id;
                  a.andTrue = true && 'yes';
                  a.orTrue = true || a.id;
                  a.orFalse = false || 'no';
                  a.orUnk = a.vip || 'fallback';
                  a.ncNull = null ?? 'fromNull';
                  a.ncUndef = undefined ?? 'fromUndef';
                  a.ncNonNull = 'keep' ?? 'drop';
                  a.ncName = a.name ?? 'anon';
                  a.ncNameNull = a.name ?? null;
                  a.ncCust = a.customer ?? 'none';
                  a.ncObj = (a.vip ? { k: 1 } : null) ?? { k: 2 };
                  a.rel = a.id > 0 && a.id <= 10 && ('id' in a) && (a.customer instanceof Date) && (a.customer instanceof a.vip);
                  a.arith = (a.id - 1) * 2 / 3 % 4 ** 2;
                  a.bits = (a.id & 1) | (a.id ^ 2) | (a.id << 1) | (a.id >> 1) | (a.id >>> 1);
                  a['fold' + 'ed'] = `k${'ey'}`;
                  a.eq = (true === true) && (1 === 1) && (null == undefined) && (null !== undefined) && (null === null) && (undefined === undefined);
                  a.nan = NaN;
                  a.inf = Infinity;
                  a.re = /abc/g;
                  const arr = [1, , ...[2, 3]];
                  const empty = [];
                  if (true && a.vip) { a.ifAndTrue = 1; }
                  if (false && a.vip) { a.neverAnd = 1; }
                  if (true || a.vip) { a.alwaysOr = 1; }
                  if (false || a.vip) { a.ifOrFalse = 1; }
                  if (a.vip || true) { a.alwaysOrRight = 1; }
                  if (a.vip && false) { a.neverAndRight = 1; }
                  if ('' || 0 || NaN || null || undefined) { a.neverFalsy = 1; }
                  if ('ok' && 5 && arr && empty) { a.alwaysTruthy = 1; }
                  a.ternTrue = true ? 't' : 'f';
                  a.ternFalse = false ? 't' : 'f';
                  return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).as("%s", derived.operations()).isTrue();
        var fields = derived.rows().fields();
        assertThat(fields)
                .containsEntry("tUndef", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("folded", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("ncName", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("alwaysOr", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("alwaysOrRight", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("alwaysTruthy", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .doesNotContainKeys("neverAnd", "neverAndRight", "neverFalsy");

        for (String bad : List.of(
                "function tag(s){ return s; } function process(r){ r.after.x = tag`hi`; return r; }",
                "function process(r){ const f = async () => 1; return r; }",
                "function process(r){ const f = (x = 1) => x; return r; }",
                "function process(r){ async function inner(){} return r; }")) {
            assertRefused(bad, Diagnostic.UNSUPPORTED);
        }
    }

    @Test void propertyAccessAssignmentDeleteObjectAssignAndRecordMetadata() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "name")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "name")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));
        String script = """
                const SHADOW = 1;
                function process(r) {
                  {
                    let SHADOW = 2;
                    SHADOW = 3;
                  }
                  const meta = [r.ts, r.src, r.schema, r.extra];
                  const dyn = r.op;
                  if (r.op === 'd') {
                    const optId = r.after?.id;
                    const optDyn = r.after?.[dyn];
                    const optCust = r.after?.customer?.x;
                    const optCustDyn = r.after?.customer?.[dyn];
                    const optHas = r.after?.hasOwnProperty('id');
                    const n = null;
                    const optN = n?.x;
                    const optNIdx = n?.[0];
                    const optNMethod = n?.trim();
                    const optNCall = n?.();
                    r.before.opt_checked = optId == null && optDyn == null && optCust == null && optCustDyn == null
                        && optHas == null && optN == null && optNIdx == null && optNMethod == null && optNCall == null;
                    return r;
                  }
                  if (!r.after) return r;
                  const a = r.after;
                  const local = { ['k']: 1, [a.id]: 2, ...null, ...undefined };
                  local.x = 'hi';
                  const lv = local.x;
                  const lm = local.missing;
                  const ld = local[a.id];
                  delete local.x;
                  delete local[a.id];
                  const withRef = { n: a.customer };
                  const rd = withRef[a.id];
                  const arr = ['a'];
                  arr[0] = 'b';
                  arr[a.id] = 'c';
                  const alen = arr.length;
                  const a0 = arr[0];
                  const adyn = arr[a.id];
                  const custDyn = a.customer[a.id];
                  const imgDyn = a[a.id];
                  a.copy_c = a.customer;
                  const imgAliasDyn = a[a.id];
                  delete a.copy_c;
                  delete a.customer.old_field;
                  Object.assign(a.customer, { p: 1 });
                  Object.assign(local, a);
                  const c1 = { ...r, after: { ...a, tag: 'v1' }, extraProp: 1 };
                  const c2 = { ...c1, before: null };
                  const cOp = c2.op;
                  const cExtra = c2.other;
                  c2.before = r.before;
                  c2.after = c1.after;
                  return c2;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        assertThat(derived.retainedRowFields()).contains("id", "vip").doesNotContain("customer");
        assertThat(derived.rows().fields()).containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Direct image reassignment, dynamic delete, Object.assign from before/open sources, and literal matching op.
        var reassign = output("r.after = { tag: 'ok' }; r.before = null; return r;");
        assertThat(reassign.before()).isNull();
        assertThat(reassign.after().fields()).containsOnlyKeys("tag");

        var dynDel = output("delete r.after[r.after.id]; r.after.ok = true; return r;");
        assertThat(dynDel.after().additionalFieldsUnknown()).isTrue();
        assertThat(dynDel.after().fields()).containsOnlyKeys("ok");

        var assignBefore = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if (r.after) { Object.assign(r.after, r.before, r.after.customer); } return r; }",
                row, old, JsOutputAnalysis::analyze);
        assertThat(assignBefore.complete()).isTrue();
        assertThat(assignBefore.retainedRowFields()).isEmpty();
        assertThat(assignBefore.rows().additionalFieldsUnknown()).isTrue();

        var literalOp = JsOutputAnalysis.analyze(
                "function process(r){ return { op: 'u', after: { tag: 'ok' } }; }", List.of(UPDATE)).getFirst();
        assertThat(literalOp.diagnostic()).isNull();
        assertThat(literalOp.output().after().fields()).containsOnlyKeys("tag");

        var optAbsentNested = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if (r.after) { const c = r.after.customer; delete r.after.customer; r.after.v = c?.x; } return r; }",
                row, old, JsOutputAnalysis::analyze);
        assertThat(optAbsentNested.complete()).isTrue();

        var eventWithNested = new Event("u", old, row);
        assertRefused("function process(r){ const v = r.after[0]; return r; }", DELETE, Diagnostic.ABSENT_IMAGE);
        for (String bad : List.of(
                "function process(r){ r.op = 'i'; return r; }",
                "function process(r){ const c = { ...r }; c.op = 'i'; return c; }",
                "const C = { a: 1 }; function process(r){ C.a = 2; return r; }",
                "const C = { a: 1 }; function process(r){ delete C.a; return r; }",
                "const C = { a: 1 }; function process(r){ Object.assign(C, { b: 2 }); return r; }",
                "function process(r){ undeclared = 1; return r; }",
                "function process(r){ ({ a: undeclared } = { a: 1 }); return r; }",
                "const K = 1; function process(r){ K = 2; return r; }",
                "function process(r){ const c = r.after.customer; delete r.after.customer; c.x = 1; return r; }",
                "function process(r){ const c = r.after.customer; delete r.after.customer; delete c.x; return r; }",
                "function process(r){ const c = r.after.customer; delete r.after.customer; Object.assign(c, { x: 1 }); return r; }",
                "function process(r){ r.after.meta.id = 1; return r; }",
                "function process(r){ const v = r.after.meta.id; return r; }",
                "function process(r){ const n = null; const v = n.x; return r; }",
                "function process(r){ const n = null; const v = n[0]; return r; }",
                "function process(r){ const n = null; n.trim(); return r; }",
                "function process(r){ const v = r[r.after.id]; return r; }",
                "function process(r){ const c = { ...r }; const v = c[r.after.id]; return r; }",
                "function process(r){ Object.assign(1, {}); return r; }",
                "function process(r){ Object.assign(r.after, ...[{}]); return r; }",
                "function process(r){ Object.assign(r.after.customer, { x: r.after }); return r; }",
                "function process(r){ Object.assign(r.after.customer, { x: r.after.items }); return r; }",
                "function process(r){ delete r.op; return r; }",
                "function process(r){ r.after.name.x = 1; return r; }",
                "function process(r){ r.after[r.after.id] = r.after.customer; return r; }",
                "function process(r){ const o = { get a() { return 1; } }; return r; }",
                "function process(r){ const o = { __proto__: {} }; return r; }",
                "function process(r){ return { ...r, get a() { return 1; } }; }",
                "function process(r){ return { [r.op]: 1, after: {} }; }",
                "function process(r){ return { op: 'x', after: {} }; }",
                "function process(r){ return { ...r.after }; }",
                "function process(r){ return { after: 123 }; }",
                "function filter(r, c){ c.log(r); return true; } function process(r){ return r; }",
                "function process(r, c){ c.unknown(r); return r; }",
                "function process(r, c){ c.emit(...[r]); return r; }",
                "function process(r){ r.after.unknownMethod(); return r; }",
                "function process(r){ const o = { [r.after.id]: () => 1 }; return r; }",
                "function process(r){ const a = r.after.vip ? r.after : r.before; const v = a.x; return r; }",
                "function process(r){ const a = r.after.vip ? r.after : r.before; a.trim(); return r; }")) {
            assertRefused(bad, eventWithNested, Diagnostic.UNSUPPORTED);
        }
    }

    @Test void destructuringRestPatternsSwitchLoopsAndTryCatchFinallyEdgeCases() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));
        String script = """
                function emptyRet(a, b) { return; }
                function process(r, c) {
                  debugger;
                  ;
                  if (!r.after) return r;
                  function inner(v) { return v; }
                  const a = r.after;
                  a.inner_v = inner(emptyRet());
                  const obj = { a: { b: 1 }, c: 2, d: 3 };
                  const { a: { b = 'd' } = {}, ['c']: cc, [a.id]: dynV, ...restObj } = obj;
                  const { ...custRest } = a.customer;
                  const { ...scalarRest } = 1;
                  const [h, , t = 'x', ...r1] = [1, 2, 3];
                  const [...r2] = [1];
                  let assigned;
                  ({ a: assigned } = { a: 1 });
                  switch (a.vip) {
                    case false:
                    case true:
                      a.sw_bool = 'matched';
                      break;
                    default:
                      a.sw_bool = 'other';
                  }
                  switch (a.id) {
                    case 1:
                      a.sw_num = 1;
                      break;
                  }
                  switch (true) {
                    case a.vip:
                      a.sw_def = 1;
                      break;
                    case true:
                      a.sw_def = 2;
                      break;
                    default:
                      a.sw_def = 3;
                  }
                  switch ('z') {
                    case 'a':
                      a.never_sw = 1;
                      break;
                  }
                  switch ('z') {
                    case 'a':
                      a.never_sw2 = 1;
                      break;
                    default:
                      a.always_def = 1;
                  }
                  for (let i = 0; false; i++) { a.never_loop = 1; }
                  for (var item of a.items) {
                    if (a.vip) continue;
                    a.var_loop = item;
                  }
                  let outerVar;
                  for (outerVar of a.items) {
                    a.outer_loop = outerVar;
                    break;
                  }
                  for (const [k, v = 0, ...more] of [[1, 2]]) {
                    a.pair_k = k;
                  }
                  while (a.vip) {
                    if (a.id > 0) continue;
                    break;
                  }
                  do { a.once = true; } while (false);
                  try {
                    throw new Error('handled');
                  } catch ({ message, ...errRest }) {
                    a.err_msg = message;
                  }
                  try {
                    a.ok_try = true;
                  } catch {
                    a.ok_catch = true;
                  }
                  return r;
                }
                """;
        var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
        assertThat(derived.complete()).isTrue();
        var fields = derived.rows().fields();
        assertThat(fields)
                .containsEntry("always_def", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("once", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .doesNotContainKeys("never_sw", "never_sw2", "never_loop");

        // Cross-check runtime execution reaches statements after array rest destructuring without throwing.
        var runtimeRow = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of(
                "id", 1L, "vip", false,
                "customer", Map.of("name", "c"),
                "items", List.of("x")), null);
        try (var js = StatelessTransforms.js(script)) {
            var outAfter = js.transform(runtimeRow).getFirst().after();
            assertThat(outAfter)
                    .containsEntry("always_def", 1L)
                    .containsEntry("once", true)
                    .containsEntry("err_msg", "handled")
                    .containsEntry("ok_try", true);
        }

        // Deferred return in finally: override with null, override with new record, nested finally, and merged deferred returns.
        var finNull = output("try { return r; } finally { return null; }");
        assertThat(finNull.maxEmissions()).isZero();

        var finNested = output("""
                try {
                  try {
                    if (r.after.vip) return { ...r, after: { tag: 'a' } };
                    return { ...r, after: { tag: 'b' } };
                  } finally { c.log('inner'); }
                } finally { c.log('outer'); }
                """);
        assertThat(finNested.minEmissions()).isOne();
        assertThat(finNested.after().fields()).containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var finOverride = output("try { return r; } finally { if (r.after.vip) return { ...r, after: { tag: 'over' } }; }");
        assertThat(finOverride.minEmissions()).isOne();
        assertThat(finOverride.after().fields()).containsKey("tag");

        // Derivation cache reuses prepared script and enforces event-count bound.
        var analyzer = JsOutputAnalysis.forDerivation();
        var first = analyzer.analyze("function process(r){ return r; }", List.of(UPDATE));
        var second = analyzer.analyze("function process(r){ return r; }", List.of(UPDATE));
        assertThat(first).hasSize(1);
        assertThat(second).hasSize(1);
        var tooManyEvents = java.util.Collections.nCopies(17, UPDATE);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> JsOutputAnalysis.analyze("function process(r){ return r; }", tooManyEvents))
                .isInstanceOf(IllegalArgumentException.class);

        for (String bad : List.of(
                "function process(r){ lbl: for (let i = 0; i < 2; i++) { break lbl; } return r; }",
                "function process(r){ lbl: for (let i = 0; i < 2; i++) { continue lbl; } return r; }",
                "function process(r){ throw new Error('uncaught'); }",
                "function filter(r){ throw new Error('uncaught'); } function process(r){ return r; }",
                "function h(){ throw new Error('uncaught'); } function process(r){ h(); return r; }",
                "function process(r){ const { a } = null; return r; }",
                "function process(r){ const [a] = undefined; return r; }",
                "function process(r){ const [...r2] = 1; return r; }",
                "function process(r){ const [a] = true; return r; }",
                "function process(r, c, extra){ return r; }",
                "function filter(r, extra){ return true; } function process(r){ return r; }",
                "function h(a, a){ return a; } function process(r){ h(1, 2); return r; }",
                "function process(r){ const x = r.after.vip ? (r.after = null) : 0; return r; }")) {
            assertRefused(bad, Diagnostic.UNSUPPORTED);
        }
        assertRefused("function process(r){ let a0={},a1={},a2={},a3={},a4={},a5={},a6={},a7=r.after;"
                + " for (let i = 0; i < 10; i++) { a0=a1;a1=a2;a2=a3;a3=a4;a4=a5;a5=a6;a6=a7; } return r; }",
                Diagnostic.LIMIT);
    }

    @Test void reviewSoundnessEdgeCasesForAliasingSwitchLoopsDefaultsTargetsFoldingScopeAndAssign() {
        var rowWithNullableName = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")));
        var oldWithNullableName = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")));

        // Every adversarial soundness script below mutates r.after.id on at least one valid execution path.
        var mustNotRetainId = List.of(
                // T2: path merge must preserve possible aliasing between mutable containers (if and ternary).
                "function process(r){ if(r.after){ const box={}; let alias=box; if(r.after.vip){ alias={}; } box.ref=r.after; if(alias.ref) alias.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={}; const alias=r.after.vip?{}:box; box.ref=r.after; if(alias.ref) alias.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={}; const alias=r.after.vip?null:box; box.ref=r.after; if(alias) alias.ref.id=0; } return r; }",
                // T3: switch must not evaluate later case labels after a path already matched.
                "function process(r){ if(r.after){ let row=r.after; const other={}; switch(1){ case 1: break; case (row=other,2): break; } row.id=0; } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; switch(r.after.vip){ case true: break; case (row=other,false): break; } row.id=0; } return r; }",
                // T5: destructuring defaults skip when defined (including null) and fork when possibly undefined.
                "function process(r){ if(r.after){ let row=r.after; const other={}; let x; ({x: x=(row=other,0)}={x:1}); row.id=0; } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; let x; ([x=(row=other,0)]=[null]); row.id=0; } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; let x; ({name: x=(row=other,'')}=r.after); row.id=0; } return r; }",
                // T6: assignment target receiver and key resolve before RHS evaluation.
                "function process(r){ if(r.after){ let row=r.after; const other={}; row.id=(row=other,0); } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; row.id+=(row=other,1); } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; row.id||=(row=other,1); } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; ({a: row.id=(row=other,0)}={}); } return r; }",
                // T8: reassigning top-level helper bindings in filter or process must be refused.
                "function noop(img){} function filter(r){ noop=(img)=>{img.id=0;}; return true; } function process(r){ if(r.after){ noop(r.after); } return r; }",
                "function noop(img){} function process(r){ noop=(img)=>{img.id=0;}; if(r.after){ noop(r.after); } return r; }",
                // T9: installing an aliased object (or replacing while aliased) onto r.after must not sever alias identity.
                "function process(r){ if(r.after){ const next={...r.after}; r.after=next; next.id=0; } return r; }",
                "function process(r){ if(r.after && r.before){ r.after=r.before; r.before.id=0; } return r; }",
                "function process(r){ if(r.after){ const old=r.after; r.after={tag:'ok'}; old.id=0; } return r; }",
                // T10: computed optional-access and optional-call argument side effects are conditional on non-nullish receiver.
                "function process(r){ if(r.after){ let row=r.after; const other={}; const unused=r.after.name?.[(row=other,'x')]; row.id=0; } return r; }",
                "function process(r){ if(r.after){ let row=r.after; const other={}; const unused=r.after.name?.trim((row=other)); row.id=0; } return r; }",
                // T11: Object.assign clears stale refProps on required, conditional, and open/opaque overwrites.
                "function process(r){ if(r.after){ const box={flag:{}}; Object.assign(box,{flag:false}); if(!box.flag) r.after.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={flag:{}}; const patch=r.after.vip?{flag:false}:{}; Object.assign(box,patch); if(!box.flag) r.after.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={flag:{}}; Object.assign(box,r.after.customer); if(!box.flag) r.after.id=0; } return r; }",
                // T12: nested helper captures must resolve in declaration scope, never caller/shadowing scope.
                "function process(r){ if(r.after){ const row=r.after; function set(){ row.id=0; } function call(){ const row={}; set(); } call(); } return r; }",
                "function process(r){ if(r.after){ const row=r.after; function set(){ row.id=0; } { const row={}; set(); } } return r; }",
                "function make(img){ return ()=>{ img.id=0; }; } function process(r){ if(r.after){ const img={}; const f=make(r.after); f(); } return r; }"
        );
        for (String script : mustNotRetainId) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, rowWithNullableName, oldWithNullableName, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", script)
                    .isSubsetOf("vip", "name", "items", "customer");
        }

        // T4: for..of over empty array skips body; for..of over unknown iterable keeps zero-iteration exit path.
        var emptyForOf = output("for (const item of []) { r.after.tag = true; break; } return r;");
        assertThat(emptyForOf.after().fields()).doesNotContainKey("tag");

        var emptyVarForOf = output("const arr = Array.from([]); for (const item of arr) { r.after.tag = true; break; } return r;");
        assertThat(emptyVarForOf.after().fields()).doesNotContainKey("tag");

        var maybeEmptyForOf = io.tapstate.core.dsl.JsNodeModel.derive(
                "function process(r){ if(r.after){ for (const item of r.after.items) { r.after.tag = true; break; } } return r; }",
                rowWithNullableName, oldWithNullableName, JsOutputAnalysis::analyze);
        assertThat(maybeEmptyForOf.complete()).isTrue();
        assertThat(maybeEmptyForOf.rows().fields())
                .containsEntry("tag", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null));

        // T7: repeated string doubling via + and template literals stays bounded without OOM and preserves STRING type.
        var doubling = new StringBuilder("function process(r){ if(r.after){ let s='a';");
        for (int i = 0; i < 27; i++) doubling.append("s += s;");
        doubling.append("let t='b';");
        for (int i = 0; i < 27; i++) doubling.append("t = `${t}${t}`;");
        doubling.append("r.after.big1 = s; r.after.big2 = t; } return r; }");
        var bounded = io.tapstate.core.dsl.JsNodeModel.derive(doubling.toString(), ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(bounded.complete()).isTrue();
        assertThat(bounded.rows().fields())
                .containsEntry("big1", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("big2", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // T12 positive case: pure top-level capture in nested helper still works even when caller shadows a global name.
        var pureCapture = output("""
                function clean(v) { return String(v).trim(); }
                function wrap(x) { const String = 1; return clean(x); }
                r.after.cleaned = wrap(r.after.id);
                return r;
                """);
        assertThat(pureCapture.after().fields())
                .containsEntry("cleaned", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
    }

    @Test void blockScopedForInitCapturedNestedRefsAndNonCallbackMethodArgsBehaveSoundly() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));
        var eventWithNested = new Event("u", old, row);

        // U1: C-style for (let/const ...) does not leak its block-scoped binding into the enclosing scope, while var does.
        var noGhost = output("""
                const s = "a";
                for (let s = "b"; false; ) {}
                if (s === "b") r.after.ghost = 1;
                return r;
                """);
        assertThat(noGhost.after().fields()).containsOnlyKeys("id", "vip");

        var preservedNum = output("""
                const s = 5;
                for (let s = "b"; false; ) {}
                r.after.v = s;
                return r;
                """);
        assertThat(preservedNum.after().fields())
                .containsEntry("v", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null));

        var forConstAndDestr = output("""
                const s = "a";
                for (const s = "b"; false; ) {}
                for (let [s] = ["b"]; false; ) {}
                if (s === "b") r.after.ghost = 1;
                return r;
                """);
        assertThat(forConstAndDestr.after().fields()).containsOnlyKeys("id", "vip");

        var forVarLeaks = output("""
                var s = "a";
                for (var s = "b"; false; ) {}
                if (s === "b") r.after.seen = 1;
                return r;
                """);
        assertThat(forVarLeaks.after().fields())
                .containsEntry("seen", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null));

        var shadowGlobalInFor = output("""
                for (let String = 1; false; ) {}
                r.after.v = String(r.after.id);
                return r;
                """);
        assertThat(shadowGlobalInFor.after().fields())
                .containsEntry("v", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var shadowTopConstInsideFor = JsOutputAnalysis.analyze(
                "const K = 1; function process(r){ for (let K = 2; K < 3; K++) { K = 4; } return r; }",
                List.of(UPDATE)).getFirst();
        assertThat(shadowTopConstInsideFor.diagnostic()).isNull();

        var switchAndCatchFreeVars = output("""
                const tag = 'ok';
                function readTag() {
                  switch (1) {
                    case 1:
                      let localSw = 1;
                      break;
                  }
                  try {
                    throw new Error('e');
                  } catch (err) {
                    const seenErr = err;
                  }
                  return tag;
                }
                r.after.tag = readTag();
                return r;
                """);
        assertThat(switchAndCatchFreeVars.after().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var closureMutatesOuterAfterForLet = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    let target = {};
                    function bind() {
                      for (let target = {}; false; ) {}
                      target = r.after;
                    }
                    bind();
                    target.id = 0;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(closureMutatesOuterAfterForLet.complete()).isTrue();
        assertThat(closureMutatesOuterAfterForLet.retainedRowFields()).containsExactlyInAnyOrder("vip");

        for (String badScope : List.of(
                "function process(r){ for (let s = 'b'; false; ) {} r.after.v = s; return r; }",
                "const K = 1; function process(r){ for (let K = 2; false; ) {} K = 3; return r; }",
                "const K = 1; function bad(){ K = 2; } function process(r){ { let K = 99; bad(); } return r; }",
                "function noop(img){} function filter(r){ { let noop = 1; } noop = img => { img.id = 0; }; return true; } function process(r){ if (r.after) noop(r.after); return r; }",
                "function noop(img){} function filter(r){ for (let noop = 1; false; ) {} noop = img => { img.id = 0; }; return true; } function process(r){ if (r.after) noop(r.after); return r; }")) {
            assertRefused(badScope, Diagnostic.UNSUPPORTED);
        }

        // U2: captured NestedFieldRef stays valid for truthiness, property reads, and type after deleting/overwriting root.
        var capturedTruthMarker = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const c = r.after.customer;
                    delete r.after.customer;
                    if (c) { r.after.marker = "yes"; }
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(capturedTruthMarker.complete()).isTrue();
        assertThat(capturedTruthMarker.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "items");
        assertThat(capturedTruthMarker.rows().fields())
                .containsEntry("marker", new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .doesNotContainKey("customer");

        var capturedTruthDrop = JsOutputAnalysis.analyze("""
                function process(r) {
                  if (r.after) {
                    const c = r.after.customer;
                    delete r.after.customer;
                    if (c) return null;
                  }
                  return r;
                }
                """, List.of(eventWithNested)).getFirst();
        assertThat(capturedTruthDrop.diagnostic()).isNull();
        assertThat(capturedTruthDrop.output().minEmissions()).isZero();
        assertThat(capturedTruthDrop.output().maxEmissions()).isOne();

        var capturedReadAfterDelete = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const c = r.after.customer;
                    const items = r.after.items;
                    delete r.after.customer;
                    delete r.after.items;
                    r.after.x = c.c_id;
                    r.after.copy = c;
                    r.after.n = items.length;
                    r.after.head = items.slice(0, 1);
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(capturedReadAfterDelete.complete()).isTrue();
        assertThat(capturedReadAfterDelete.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(capturedReadAfterDelete.rows().fields())
                .containsEntry("x", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("copy", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("n", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("head", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .doesNotContainKeys("customer", "items");

        var capturedAfterOverwrite = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const c = r.after.customer;
                    r.after.customer = "replaced";
                    r.after.copy = c;
                    r.after.clen = c.length;
                    const joined = r.after.vip ? c : c.sub;
                    r.after.joined = joined;
                    r.after.hole = [,];
                    const emptyConcat = [].concat();
                    r.after.emptyConcat = emptyConcat;
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(capturedAfterOverwrite.complete()).isTrue();
        assertThat(capturedAfterOverwrite.rows().fields())
                .containsEntry("customer", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("copy", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("joined", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("hole", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("emptyConcat", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null));

        // U3: non-callback methods must not execute FunctionRef arguments, while stored closures remain tracked on call.
        var pushUnusedClosure = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    [].push(() => { r.after.audit = "x"; });
                    [].push((p) => { p.id = 1; });
                    const a = [];
                    a.unshift(() => { r.after.audit = "x"; });
                    a.splice(0, 0, () => { r.after.audit = "x"; });
                    a.fill(() => { r.after.audit = "x"; });
                    a.includes(() => { r.after.audit = "x"; });
                    a.indexOf(() => { r.after.audit = "x"; });
                    [].concat(() => { r.after.audit = "x"; });
                    Array.of(() => { r.after.audit = "x"; });
                    Array.isArray(() => { r.after.audit = "x"; });
                    Array.from([], () => { r.after.audit = "x"; });
                    JSON.stringify(() => { r.after.audit = "x"; });
                    'x'.replace(() => { r.after.audit = "x"; }, 'y');
                    [1].reduce((acc) => acc, () => { r.after.audit = "x"; });
                    const optNull = null;
                    optNull?.[0]?.();
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(pushUnusedClosure.complete()).isTrue();
        assertThat(pushUnusedClosure.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(pushUnusedClosure.rows().fields()).containsOnlyKeys("id", "vip");

        var pushAndInvokeIndexed = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const fns = [];
                    fns.push(() => { r.after.id = 1; });
                    fns[0]();
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(pushAndInvokeIndexed.complete()).isTrue();
        assertThat(pushAndInvokeIndexed.retainedRowFields()).containsExactlyInAnyOrder("vip");

        var pushAndInvokeViaLocal = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const fns = [];
                    fns.push(() => { r.after.id = 1; });
                    const f = fns[0];
                    f();
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(pushAndInvokeViaLocal.complete()).isTrue();
        assertThat(pushAndInvokeViaLocal.retainedRowFields()).containsExactlyInAnyOrder("vip");

        var concatAndInvoke = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const fns = [].concat(() => { r.after.id = 1; });
                    fns[0]();
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(concatAndInvoke.complete()).isTrue();
        assertThat(concatAndInvoke.retainedRowFields()).containsExactlyInAnyOrder("vip");

        var jsonReviverAndReplaceAll = List.of(
                "function process(r){ if(r.after){ JSON.parse('{\"a\":1}', (k, v) => { r.after.id = 1; return v; }); } return r; }",
                "function process(r){ if(r.after){ 'x'.replaceAll('x', () => { r.after.id = 1; return 'y'; }); } return r; }",
                "function process(r){ if(r.after){ const fns = []; fns.push(() => { r.after.id = 1; }); fns.push(() => {}); fns[0](); } return r; }",
                "function process(r){ if(r.after){ const fns = r.after.vip ? [] : [() => { r.after.id = 1; }]; fns[0]?.(); } return r; }",
                "function process(r){ if(r.after){ const fns = r.after.vip ? [() => { r.after.id = 1; }] : []; fns[0]?.(); } return r; }",
                "function process(r){ if(r.after){ (1)(); } return r; }"
        );
        for (String script : jsonReviverAndReplaceAll) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", script)
                    .isSubsetOf("vip");
        }
    }

    @Test void tryCatchPartialEffectsArrayAliasIdentityDynamicDeleteAndLiveFinallyReturnBehaveSoundly() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")));

        // Every adversarial script below mutates r.after.id on a real runtime execution path.
        var mustNotRetainId = List.of(
                // R3-3: intermediate state before throwable call/expression/helper inside try reaches catch.
                "function process(r){ if(r.after){ let row={}; try { row=r.after; decodeURIComponent('%'); row={}; } catch(e){ row.id=0; } } return r; }",
                "function process(r){ if(r.after){ let row={}; try { row=((row=r.after), decodeURIComponent('%'), {}); } catch(e){ row.id=0; } } return r; }",
                "function process(r){ if(r.after){ let row={}; try { decodeURIComponent((row=r.after, '%')); row={}; } catch(e){ row.id=0; } } return r; }",
                "function process(r){ if(r.after){ let row={}; function f(){ row=r.after; decodeURIComponent('%'); row={}; } try { f(); } catch(e){ row.id=0; } } return r; }",
                "function process(r){ if(r.after){ let row={}; try { switch(1){ case 1: let tmp=1; row=r.after; JSON.parse('{'); row={}; break; } } catch(e){ row.id=0; } } return r; }",
                "function process(r){ if(r.after){ let row={}; try { for(const x of [1]){ row=r.after; Object.keys(null); row={}; } } catch(e){ row.id=0; } } return r; }",
                "function process(r){ if(r.after){ let row={}; try { try { throw new Error('a'); } catch(inner){ row=r.after; decodeURIComponent('%'); row={}; } } catch(outer){ row.id=0; } } return r; }",
                // R3-4: distinct mutable elements in an array preserve alias soundness across literals and mutations.
                "function process(r){ if(r.after){ const a={}, b={}; const xs=[a, b]; a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                "function process(r){ if(r.after){ const a={}, b={}; const xs=[a]; xs.push(b); a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                "function process(r){ if(r.after){ const a={}, b={}; const xs=[a]; xs[1]=b; a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                "function process(r){ if(r.after){ const a={}, b={}; const xs=Array.of(a, b); a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                "function process(r){ if(r.after){ const a={}, b={}; const xs=[a].concat([b]); a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                "function process(r){ if(r.after){ const a={}, b={}; const xs=[a].toSpliced(1, 0, b); a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                "function process(r){ if(r.after){ const a={}; const xs=[a, 1]; a.row=r.after; if(xs[0].row) xs[0].row.id=0; } return r; }",
                // R3-5: dynamic delete and dynamic object write widen tracked references while preserving live aliases.
                "function process(r){ if(r.after){ const box={flag:{}}; const k=String('flag'); delete box[k]; if(!box.flag) r.after.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={ref:r.after}; const k=String('other'); delete box[k]; if(box.ref) box.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={flag:{ref:r.after}}; const k=String('other'); delete box[k]; if(box.flag && box.flag.ref) box.flag.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={flag:{}}; const k=String('flag'); box[k]=false; if(!box.flag) r.after.id=0; } return r; }",
                // R3-6: returned RecordCopyRef stays live until finally completes.
                "function process(r){ const out={...r}; try { return out; } finally { if(r.after) out.after={...r.after, id:0}; } }",
                "function process(r, c){ const out={...r}; try { try { return out; } finally { c.log('inner'); } } finally { if(r.after) out.after={...r.after, id:0}; } }",
                "function process(r){ if(!r.after) return r; const img={...r.after}; const out={...r, after:img}; try { return out; } finally { img.id=0; } }",
                "function process(r){ const out={...r}; try { return out; } finally { if(r.after && r.after.vip) out.after={...r.after, id:0}; } }"
        );
        for (String script : mustNotRetainId) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", script)
                    .isSubsetOf("vip", "customer");
        }

        // R3-3 positive: normal flow reaches statements after throwable call and inner block scopes unwind before catch.
        var tryNormalAndUnwound = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const s = 'a';
                    let row = {};
                    try {
                      {
                        let s = 'b';
                        row = r.after;
                        decodeURIComponent(r.op);
                        row = {};
                        r.after.normal_done = true;
                      }
                    } catch (e) {
                      if (s === 'b') r.after.ghost = 1;
                      r.after.caught = true;
                    }
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(tryNormalAndUnwound.complete()).isTrue();
        assertThat(tryNormalAndUnwound.rows().fields())
                .containsEntry("normal_done", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("caught", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .doesNotContainKey("ghost");

        // R3-4 positive: single-element [a] and duplicate [a, a] preserve exact alias identity.
        var singleElemAlias = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const a = {};
                    const xs = [a];
                    a.row = r.after;
                    if (xs[0].row) xs[0].row.id = 0;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(singleElemAlias.complete()).isTrue();
        assertThat(singleElemAlias.retainedRowFields()).containsExactlyInAnyOrder("vip");

        var sameRefAlias = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const a = {};
                    const xs = [a, a];
                    a.tag = 'ok';
                    r.after.tag = xs[0].tag;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(sameRefAlias.complete()).isTrue();
        assertThat(sameRefAlias.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(sameRefAlias.rows().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // R3-5 positive: known-key delete removes only named property; dynamic delete on image widens aliases safely.
        var knownKeyDelete = output("""
                const box = { flag: {}, other: { v: 'ok' } };
                delete box.flag;
                if (!box.flag) r.after.v = box.other.v;
                return r;
                """);
        assertThat(knownKeyDelete.after().fields())
                .containsEntry("v", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var dynamicImageDelete = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    r.after.copy = r.after.customer;
                    delete r.after[String('copy')];
                    r.after.v = r.after.copy?.x ?? 'fallback';
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(dynamicImageDelete.complete()).isTrue();
        assertThat(dynamicImageDelete.rows().fields())
                .containsEntry("v", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));

        // R3-6 positive & negative: finally metadata mutation is refused; explicit return in finally still overrides.
        assertRefused("function process(r){ const out = { ...r }; try { return out; } finally { out.op = 'i'; } }",
                Diagnostic.UNSUPPORTED);
        assertRefused("function process(r){ const out = { ...r }; r.after = { tag: 'ok' }; return out; }",
                Diagnostic.UNSUPPORTED);
        assertRefused("function process(r){ if (r.after) { r.after.x = r.after.customer.concat(r.after); } return r; }",
                new Event("u", old, row), Diagnostic.UNSUPPORTED);

        var finOverrideNull = output("const out = { ...r }; const emptySpliced = [].toSpliced(0, 0); try { return out; } finally { return null; }");
        assertThat(finOverrideNull.maxEmissions()).isZero();

        var finOverrideRecord = output(
                "const out = { ...r }; try { return out; } finally { return { ...r, after: { tag: 'override' } }; }");
        assertThat(finOverrideRecord.minEmissions()).isOne();
        assertThat(finOverrideRecord.after().fields())
                .containsOnlyKeys("tag")
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
    }

    @Test void arrayDestructuringExhaustionLogicalAssignRecordCopyWriteAndPinnedObjectAssignBehaveSoundly() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "name")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));

        // Every adversarial script below mutates r.after.id on a real runtime execution path.
        var mustNotRetainId = List.of(
                // R4-4: array destructuring accounts for iterator exhaustion, holes, rest, unknown length, and mutation.
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = [1]; } return r; }",
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = [1, , 3]; } return r; }",
                "function process(r){ if(r.after){ const [first=(r.after.id=0)] = []; } return r; }",
                "function process(r){ if(r.after){ const [, ...rest] = [1]; const [x=(r.after.id=0)] = rest; } return r; }",
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = r.after.items; } return r; }",
                "function process(r){ if(r.after){ const arr=[1]; arr.push(2); const [a, b, c=(r.after.id=0)] = arr; } return r; }",
                "function process(r){ if(r.after){ const arr = r.after.vip ? [1] : [1, 2]; const [a, b=(r.after.id=0)] = arr; } return r; }",
                "function process(r){ if(r.after){ const [c1, c2=(r.after.id=0)] = 'a'; } return r; }",
                "function process(r){ if(r.after){ const a={}, b={}; const [x, y] = [a, b]; a.row=r.after; if(x.row) x.row.id=0; } return r; }",
                "function process(r){ if(r.after){ const xs=[undefined, 2]; const [a=(xs.pop(), 1), b=(r.after.id=0)] = xs; } return r; }",
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = [...[1]]; } return r; }",
                "function process(r){ if(r.after){ const a=[]; a.push(1); const [...rest]=a; const [x, y=(r.after.id=0)] = rest; } return r; }",
                "function process(r){ if(r.after){ const a=[]; a.push(1); const b=[...a, 2]; const [x, y, z=(r.after.id=0)] = b; } return r; }",
                "function process(r){ if(r.after){ const b=[...r.after.items, 2]; const [x, y=(r.after.id=0)] = b; } return r; }",
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = Array.of(1); } return r; }",
                // R4-6: dynamic computed property write on RecordCopyRef must not be ignored.
                "function process(r){ const out={...r}; if(r.after){ out[String('after')]={...r.after, id:0}; } return out; }",
                // R4-7: Object.assign receiver and sources (plus array/object/record literals) stay pinned across forks/merges.
                "function process(r){ if(r.after){ const box={}; Object.assign(box, r.after.vip ? {} : {}, {ref:r.after}); if(box.ref) box.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ let box={}; const orig=box; const other={}; Object.assign(box, (box=other, {ref:r.after})); if(orig.ref) orig.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ const box={}; const s1={}; Object.assign(box, s1, r.after.vip ? (s1.ref=r.after, {}) : {}); if(box.ref) box.ref.id=0; } return r; }",
                "function process(r){ if(r.after){ const arr=[]; arr.push(r.after.vip ? 1 : 2, r.after); for(const x of arr){ r.after.id=0; } } return r; }",
                "function process(r){ if(r.after){ const box={}; const o={ a: box, b: r.after.vip ? (box.ref=r.after, 1) : 2 }; if(o.a.ref) o.a.ref.id=0; } return r; }",
                "function process(r){ if(!r.after) return r; const img={...r.after}; const out={ ...r, after: img, extra: r.after.vip ? (img.id=0, 1) : 2 }; return out; }"
        );
        for (String script : mustNotRetainId) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", script)
                    .isSubsetOf("vip", "name", "items");
        }

        // R4-4 positive: known two-element array/string literals with defined second values skip the default.
        var definedTwoElem = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const [a, b = (r.after.id = 0)] = [1, 2];
                    const [c1, c2 = (r.after.id = 0)] = 'ab';
                    const [head, ...tail] = [1, 2, 3];
                    const [t0, t1 = (r.after.id = 0)] = tail;
                    const eqLen = r.after.vip ? [1, 2] : [3, 4];
                    const [e0, e1 = (r.after.id = 0)] = eqLen;
                    const nonStrictCopy = { ...r, ...({ x: 1 }), [r.after.id]: 1, op: r.after.id };
                    r.after.sum_check = a + b + t0 + t1 + e0 + e1;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(definedTwoElem.complete()).isTrue();
        assertThat(definedTwoElem.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");

        // R4-5: logical assignments short-circuit when LHS truth/nullish state is known, and write only on taken branch when unknown.
        var logicalShortCircuit = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    let enabled = true;
                    enabled ||= r.after.missing();
                    let off = false;
                    off &&= r.after.missing();
                    r.after.id ??= r.after.missing();
                    let a = false;
                    a ||= 'ok';
                    let b = true;
                    b &&= 'yes';
                    let c = null;
                    c ??= 'def';
                    const box = { flag: false };
                    box.flag ??= r.after.missing();
                    box.missing ??= 'filled';
                    r.after.a = a;
                    r.after.b = b;
                    r.after.c = c;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(logicalShortCircuit.complete()).isTrue();
        assertThat(logicalShortCircuit.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(logicalShortCircuit.rows().fields())
                .containsEntry("a", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("b", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("c", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        var logicalUnknown = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    r.after.vip ||= (r.after.taken_or = true, false);
                    let maybe = r.after.name;
                    maybe ??= 'fallback';
                    r.after.v = maybe;
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(logicalUnknown.complete()).isTrue();
        assertThat(logicalUnknown.retainedRowFields()).containsExactlyInAnyOrder("id", "items");
        assertThat(logicalUnknown.rows().fields())
                .containsEntry("taken_or", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("v", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null));

        // R4-6: unresolved computed write on RecordCopyRef is refused, while known constant key remains supported.
        assertRefused("function process(r){ const out = { ...r }; out[String('after')] = { ...r.after, id: 0 }; return out; }",
                Diagnostic.UNSUPPORTED);
        assertRefused("function process(r){ const out = { ...r }; out[r.after.id] = 1; return out; }",
                Diagnostic.UNSUPPORTED);
        var knownComputedRecordCopy = output("const out = { ...r }; out['after'] = { ...r.after, tag: 'ok' }; return out;");
        assertThat(knownComputedRecordCopy.after().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));
    }

    @Test void redeclaredVarCodePointDestructuringDynamicRestBoundedArraysPinnedKeyAndArrayIndexPresenceBehaveSoundly() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "name")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "name")),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));

        var mustNotRetainId = List.of(
                // Redeclared var without initializer preserves existing binding in function scope,
                // while local var still hoists to undefined and shadows outer top-level/enclosing bindings.
                "function process(r){ if(r.after){ var flag = true; var flag; if(flag) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ var flag = true; var { x: flag } = { x: flag }; if(flag) r.after.id = 0; } return r; }",
                "const flag = true; function process(r){ if(r.after){ var flag; if(!flag) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ var flag = true; function helper(){ var flag; if(!flag) r.after.id = 0; } helper(); } return r; }",
                "const flag = true; function process(r){ if(r.after){ if(!flag) r.after.id = 0; var flag = true; } return r; }",
                // String array destructuring iterates Unicode code points, not UTF-16 code units.
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = '\\u{1F600}'; } return r; }",
                "function process(r){ if(r.after){ const [first=(r.after.id=0)] = ''; } return r; }",
                // Unresolved computed key in object rest destructuring widens references and clears guaranteed presence.
                "function process(r){ if(r.after){ const box = { flag: {} }; const { [String('flag')]: ignored, ...rest } = box; if(!rest.flag) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const box = { flag: {} }; const { [String('flag')]: ignored, ...rest } = box; rest.flag ?? (r.after.id = 0); } return r; }",
                "function process(r){ if(r.after){ const box = { ref: r.after }; const { [String('other')]: ignored, ...rest } = box; if(rest.ref) rest.ref.id = 0; } return r; }",
                "function process(r){ if(r.after){ const { [String('customer')]: ignored, ...rest } = r.after; if(!rest.customer) r.after.id = 0; } return r; }",
                // Assignment, delete, and index read pin receivers before evaluating computed property keys.
                "function process(r){ if(r.after){ const box = {}; box[r.after.vip ? 'ref' : 'ref'] = r.after; if(box.ref) box.ref.id = 0; } return r; }",
                "function process(r){ if(r.after){ let box = {}; const orig = box; box[(box = {}, 'ref')] = r.after; if(orig.ref) orig.ref.id = 0; } return r; }",
                "function process(r){ if(r.after){ const box = { ref: r.after }; delete box[r.after.vip ? 'ref' : 'ref']; if(!box.ref) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const box = {}; const x = box[r.after.vip ? (box.ref = r.after, 'ref') : 'ref']; if(x) x.id = 0; } return r; }",
                // Array property and index reads check exact bounds or include possible absence without losing aliases.
                "function process(r){ if(r.after){ const xs = [{}]; if(!xs[1]) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = [{}]; if(!xs['1']) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = [{}]; if(!xs['01']) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = [{}]; if(!xs[-1]) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = [{}]; if(!xs.missing) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = [{}]; xs.pop(); if(!xs[0]) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const obj = {}; const xs = [obj]; if(r.after.vip) xs.pop(); if(xs[0]) xs[0].ref = r.after; if(obj.ref) obj.ref.id = 0; } return r; }",
                "function process(r){ if(r.after){ const obj = {}; const xs = [obj]; const p = xs[r.after.id]; if(!p) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const obj = {}; const xs = [obj]; const p = xs[r.after.id]; if(p) p.ref = r.after; if(obj.ref) obj.ref.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = []; if(xs[0]) {} else { r.after.id = 0; } } return r; }",
                "function process(r){ if(r.after){ const xs = [{}]; xs[1] ||= (r.after.id = 0, {}); } return r; }",
                "function process(r){ if(r.after){ const xs = [].concat(r.after.items); const [x, y=(r.after.id=0)] = xs; } return r; }",
                "function process(r){ if(r.after){ const xs = [1].concat(JSON.parse(r.after.name)); const [x, y=(r.after.id=0)] = xs; } return r; }",
                "function process(r){ if(r.after){ const xs = []; xs.push(...r.after.items); const [x=(r.after.id=0)] = xs; } return r; }"
        );
        for (String script : mustNotRetainId) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, row, old, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", script)
                    .isSubsetOf("vip", "name", "customer", "items");
        }

        // Cross-check runtime agreement for key edge cases: redeclared/shadowing var, code-point destructuring, and spread exhaustion.
        var runtimeInput = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of("id", 7L, "vip", true), null);
        for (String runtimeScript : List.of(
                "function process(r){ if(r.after){ var flag = true; var flag; if(flag) r.after.id = 0; } return r; }",
                "const flag = true; function process(r){ if(r.after){ var flag; if(!flag) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ var flag = true; function helper(){ var flag; if(!flag) r.after.id = 0; } helper(); } return r; }",
                "function process(r){ if(r.after){ const [first, second=(r.after.id=0)] = '\\u{1F600}'; } return r; }",
                "function process(r){ if(r.after){ const a=[]; a.push(1); const b=[...a, 2]; const [x, y, z=(r.after.id=0)] = b; } return r; }"
        )) {
            try (var js = StatelessTransforms.js(runtimeScript)) {
                assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("id", 0L);
            }
        }

        // Positive precision checks: lexical let shadow, known object rest removal, exact xs[0], push+spread, concat, and small spread.
        var positive = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    var unset;
                    if (unset) r.after.id = 0;
                    var flag = true;
                    { let flag; if (flag) r.after.id = 0; }
                    const [c1, c2 = (r.after.id = 0)] = 'ab';
                    const box = { drop: 1, keep: {} };
                    const { drop, ...rest } = box;
                    if (!rest.keep) r.after.id = 0;
                    const obj = {};
                    const xs = [obj];
                    xs[0].tag = 'ok';
                    if (!xs[0] || !xs['0']) r.after.id = 0;
                    const pushed = [];
                    pushed.push(1);
                    const spread = [...pushed, 2];
                    const [s0, s1 = (r.after.id = 0)] = spread;
                    const conc = [1].concat([2]);
                    const [k0, k1 = (r.after.id = 0)] = conc;
                    const concScalar = [1].concat(2);
                    const [u0, u1 = (r.after.id = 0)] = concScalar;
                    let small = [1];
                    small = [...small, ...small];
                    const [m0, m1 = (r.after.id = 0)] = small;
                    r.after.tag = obj.tag;
                    r.after.len = xs['length'];
                    r.after.sum = s0 + s1 + k0 + k1 + u0 + u1 + m0 + m1;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(positive.complete()).isTrue();
        assertThat(positive.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(positive.rows().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("len", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Exponential spread and concat doubling stays bounded without OOM and drops to element summary above limit.
        var spreadDoubling = new StringBuilder("function process(r){ if(r.after){ let a = [1, 2, 3, 4]; ");
        for (int i = 0; i < 25; i++) spreadDoubling.append("a = [...a, ...a]; ");
        spreadDoubling.append("const [x, y=(r.after.id=0)] = a; } return r; }");
        var boundedSpread = io.tapstate.core.dsl.JsNodeModel.derive(spreadDoubling.toString(), ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(boundedSpread.complete()).isTrue();
        assertThat(boundedSpread.retainedRowFields()).containsExactlyInAnyOrder("vip");

        var concatDoubling = new StringBuilder("function process(r){ if(r.after){ let a = [1, 2, 3, 4]; ");
        for (int i = 0; i < 25; i++) concatDoubling.append("a = a.concat(a); ");
        concatDoubling.append("const [x, y=(r.after.id=0)] = a; } return r; }");
        var boundedConcat = io.tapstate.core.dsl.JsNodeModel.derive(concatDoubling.toString(), ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(boundedConcat.complete()).isTrue();
        assertThat(boundedConcat.retainedRowFields()).containsExactlyInAnyOrder("vip");

        var bigPush = new StringBuilder("function process(r){ if(r.after){ const a = []; ");
        for (int i = 0; i < 70; i++) bigPush.append("a.push(1); ");
        bigPush.append("const [x=(r.after.id=0)] = a; } return r; }");
        var boundedPush = io.tapstate.core.dsl.JsNodeModel.derive(bigPush.toString(), ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(boundedPush.complete()).isTrue();
        assertThat(boundedPush.retainedRowFields()).containsExactlyInAnyOrder("vip");

        // Named non-canonical index write on array is rejected.
        assertRefused("function process(r){ const a = [1]; a['01'] = 2; return r; }", Diagnostic.UNSUPPORTED);
    }

    @Test void blockFunctionHoistingAnnexBAndSpreadSnapshotsBehaveSoundly() {
        var mustNotRetainId = List.of(
                // Block-scoped and function-scoped function declarations initialize at scope entry, not statement order.
                "function process(r){ var change; if(r.after){ change = function(){ r.after.id = 0; }; function change(){} change(); } return r; }",
                "function process(r){ if(!r.after) return r; change = function(){ r.after.id = 0; }; function change(){} change(); return r; }",
                "function process(r){ if(r.after){ switch(1){ case 1: change = function(){ r.after.id = 0; }; function change(){} change(); } } return r; }",
                // Annex B.3.3 sloppy-mode block function propagation to enclosing function scope.
                "function process(r){ if(r.after){ function change(){ r.after.id = 0; } } change(); return r; }",
                "function process(r){ var change = function(){}; if(r.after){ change = function(){ r.after.id = 0; }; function change(){} } change(); return r; }",
                "function change(){} function process(r){ if(r.after){ function change(){ r.after.id = 0; } } change(); return r; }",
                "function process(r){ if(r.after){ function String(){ r.after.id = 0; } } String(1); return r; }",
                "function process(r){ if(r.after){ function f(){ r.after.id = 1; } { function f(){ r.after.id = 0; } } f(); } return r; }",
                "function process(r){ function outer(){ var f = () => {}; if(r.after){ function f(){ r.after.id = 0; } } f(); } outer(); return r; }",
                "function process(r){ if(r.after){ let target = r.after; function mutate(){ target.id = 0; } } mutate(); return r; }",
                // Array literal spread snapshots membership before evaluating later elements while preserving element identity across forks.
                "function process(r){ if(r.after){ const xs = [1]; const ys = [...xs, (xs.push(2), 3)]; const [a, b, c=(r.after.id=0)] = ys; } return r; }",
                "function process(r){ if(r.after){ const xs = []; const ys = [...xs, (xs.push(1), 2)]; const [a, b=(r.after.id=0)] = ys; } return r; }",
                "function process(r){ if(r.after){ const box = {}; const xs = [box]; const ys = [...xs, r.after.vip ? (box.ref = r.after, xs.push(1), 2) : 3]; if(ys[0].ref) ys[0].ref.id = 0; } return r; }",
                "function process(r){ if(r.after){ const xs = [1]; xs.pop(); const ys = [...xs, (xs.push(2), 3)]; const [a, b=(r.after.id=0)] = ys; } return r; }"
        );
        for (String script : mustNotRetainId) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", script)
                    .isSubsetOf("vip");
        }

        // Cross-check runtime agreement for block function initialization, Annex B.3.3, spread snapshot, and conditional pop.
        var runtimeVipTrue = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of("id", 7L, "vip", true), null);
        for (String runtimeScript : List.of(
                "function process(r){ var change; if(r.after){ change = function(){ r.after.id = 0; }; function change(){} change(); } return r; }",
                "function process(r){ var change = function(){}; if(r.after){ change = function(){ r.after.id = 0; }; function change(){} } change(); return r; }",
                "function process(r){ function outer(){ var f = () => {}; if(r.after){ function f(){ r.after.id = 0; } } f(); } outer(); return r; }",
                "function process(r){ if(r.after){ const xs = [1]; const ys = [...xs, (xs.push(2), 3)]; const [a, b, c=(r.after.id=0)] = ys; } return r; }"
        )) {
            try (var js = StatelessTransforms.js(runtimeScript)) {
                assertThat(js.transform(runtimeVipTrue).getFirst().after()).containsEntry("id", 0L);
            }
        }
        var runtimeVipFalse = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of("id", 7L, "vip", false), null);
        try (var js = StatelessTransforms.js(
                "function process(r){ if(r.after){ const obj = {}; const xs = [obj]; if(r.after.vip) xs.pop(); if(xs[0]) xs[0].ref = r.after; if(obj.ref) obj.ref.id = 0; } return r; }")) {
            assertThat(js.transform(runtimeVipFalse).getFirst().after()).containsEntry("id", 0L);
        }

        // Positive precision checks: strict mode, enclosing let/const/catch/for-let block Annex B.3.3 leak; spread snapshot preserves earlier elements across pop.
        var positive = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const outerConst = function () {};
                    { function outerConst() { r.after.id = 0; } }
                    outerConst();
                    let outerLet = function () {};
                    { function outerLet() { r.after.id = 0; } }
                    outerLet();
                    var caughtFn = function () {};
                    try {
                      throw new Error('e');
                    } catch (caughtFn) {
                      { function caughtFn() { r.after.id = 0; } }
                    }
                    caughtFn();
                    var iterFn = function () {};
                    for (const iterFn of [1]) {
                      { function iterFn() { r.after.id = 0; } }
                    }
                    iterFn();
                    var swLex = function () {};
                    switch (1) {
                      case 1:
                        let swLex = 1;
                        { function swLex() { r.after.id = 0; } }
                        break;
                    }
                    swLex();
                    function strictCheck() {
                      'use strict';
                      var sfn = function () {};
                      { function sfn() { r.after.id = 0; } }
                      sfn();
                    }
                    strictCheck();
                    const xs = [1, 2];
                    const ys = [...xs, (xs.pop(), xs.pop(), 3)];
                    const [a, b, c = (r.after.id = 0)] = ys;
                    r.after.sum = a + b + c;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(positive.complete()).isTrue();
        assertThat(positive.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(positive.rows().fields())
                .containsEntry("sum", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Unsupported async and non-simple-parameter block function declarations are refused at block entry.
        assertRefused("function process(r){ if(r.after){ async function bad(){} } return r; }", Diagnostic.UNSUPPORTED);
        assertRefused("function process(r){ if(r.after){ function bad(a = 1){} } return r; }", Diagnostic.UNSUPPORTED);
        assertRefused("function process(r){ if(r.after){ function* bad(){} } return r; }", Diagnostic.UNSUPPORTED);
    }

    @Test void helperThrowPropagationIntoCallerCatchAndFlatMapFlatteningBehaveSoundly() {
        var row = Map.of(
                "id", ID,
                "vip", VIP,
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "name")),
                "opt", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.AFTER, "opt")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "items")));
        var old = Map.of(
                "id", OLD.get("id"),
                "vip", OLD.get("vip"),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "name")),
                "opt", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, new Slot(Role.BEFORE, "opt")),
                "items", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "items")));

        // Helper throw caught by caller: unconditional throw skips subsequent try statements and runs catch.
        String caughtHelperThrowScript = """
                function h() { throw new Error('x'); }
                function process(r, c) {
                  if (r.after) {
                    try {
                      h();
                      r.after.never = 1;
                    } catch (e) {
                      r.after.tag = 'caught';
                    }
                  }
                  return r;
                }
                """;
        var caughtHelper = io.tapstate.core.dsl.JsNodeModel.derive(caughtHelperThrowScript, row, old, JsOutputAnalysis::analyze);
        assertThat(caughtHelper.complete()).isTrue();
        assertThat(caughtHelper.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "name", "items");
        assertThat(caughtHelper.rows().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .doesNotContainKey("never");

        // Helper mutates r.after before throwing: catch sees pre-throw effects and drops retained id.
        String helperMutatesBeforeThrowScript = """
                function h(r) {
                  r.after.id = 0;
                  r.after.before_throw = true;
                  throw new Error('x');
                }
                function process(r, c) {
                  if (r.after) {
                    try {
                      h(r);
                      r.after.never = 1;
                    } catch (e) {
                      r.after.tag = 'caught';
                    }
                  }
                  return r;
                }
                """;
        var mutatedBeforeThrow = io.tapstate.core.dsl.JsNodeModel.derive(
                helperMutatesBeforeThrowScript, row, old, JsOutputAnalysis::analyze);
        assertThat(mutatedBeforeThrow.complete()).isTrue();
        assertThat(mutatedBeforeThrow.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");
        assertThat(mutatedBeforeThrow.rows().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("before_throw", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .doesNotContainKey("never");

        // Nested helper calling throwing helper and closure mutating outer variable before throwing.
        String nestedHelperThrowScript = """
                function inner(r) { r.after.id = 0; throw new Error('boom'); }
                function outer(r) { inner(r); r.after.never = 1; }
                function process(r, c) {
                  if (r.after) {
                    try {
                      outer(r);
                    } catch (e) {
                      r.after.tag = 'caught';
                    }
                  }
                  return r;
                }
                """;
        var nestedHelperThrow = io.tapstate.core.dsl.JsNodeModel.derive(
                nestedHelperThrowScript, row, old, JsOutputAnalysis::analyze);
        assertThat(nestedHelperThrow.complete()).isTrue();
        assertThat(nestedHelperThrow.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");
        assertThat(nestedHelperThrow.rows().fields())
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .doesNotContainKey("never");

        var closureMutateBeforeThrow = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    let row = {};
                    function h() { row = r.after; throw new Error('x'); }
                    try { h(); } catch (e) { row.id = 0; }
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(closureMutateBeforeThrow.complete()).isTrue();
        assertThat(closureMutateBeforeThrow.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");

        // Pre-throw closure state propagates into an enclosing try/finally before reaching the outer catch.
        String throwIntoFinallyScript = """
                function process(r) {
                  if (r.after) {
                    let row = {};
                    function h() { row = r.after; throw new Error('x'); }
                    try {
                      try { h(); } finally { row.id = 0; }
                    } catch (e) {
                      r.after.tag = 'caught';
                    }
                  }
                  return r;
                }
                """;
        var throwIntoFinally = io.tapstate.core.dsl.JsNodeModel.derive(
                throwIntoFinallyScript, row, old, JsOutputAnalysis::analyze);
        assertThat(throwIntoFinally.complete()).isTrue();
        assertThat(throwIntoFinally.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");

        // Unconditional helper throw across inner finally sees post-finally variable state in outer catch;
        // finally returning r overrides the throw, and conditional helper throw across inner finally fails closed.
        String unconditionalFinallyFlagScript = """
                function h() { throw new Error('x'); }
                function process(r) {
                  if (r.after) {
                    var ok = true;
                    try {
                      try { h(); } finally { ok = false; }
                    } catch (e) {
                      if (!ok) r.after.id = 0;
                    }
                  }
                  return r;
                }
                """;
        var unconditionalFinallyFlag = io.tapstate.core.dsl.JsNodeModel.derive(
                unconditionalFinallyFlagScript, row, old, JsOutputAnalysis::analyze);
        assertThat(unconditionalFinallyFlag.complete()).isTrue();
        assertThat(unconditionalFinallyFlag.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");

        String finallyOverridesHelperThrowScript = """
                function h() { throw new Error('x'); }
                function process(r) {
                  if (r.after) {
                    try {
                      try { h(); } finally { r.after.fin_ret = true; return r; }
                    } catch (e) {
                      r.after.caught = true;
                    }
                  }
                  return r;
                }
                """;
        var finallyOverridesHelperThrow = io.tapstate.core.dsl.JsNodeModel.derive(
                finallyOverridesHelperThrowScript, row, old, JsOutputAnalysis::analyze);
        assertThat(finallyOverridesHelperThrow.complete()).isTrue();
        assertThat(finallyOverridesHelperThrow.rows().fields())
                .containsEntry("fin_ret", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null));

        String conditionalFinallyThrowScript = """
                function h(r) { if (r.after.vip) throw new Error('x'); }
                function process(r) {
                  if (r.after) {
                    var ok = true;
                    try {
                      try { h(r); } finally { ok = false; }
                    } catch (e) {
                      if (!ok) r.after.id = 0;
                    }
                  }
                  return r;
                }
                """;
        assertRefused(conditionalFinallyThrowScript, Diagnostic.UNSUPPORTED);
        var conditionalFinallyDerived = io.tapstate.core.dsl.JsNodeModel.derive(
                conditionalFinallyThrowScript, row, old, JsOutputAnalysis::analyze);
        assertThat(conditionalFinallyDerived.retainedRowFields()).isSubsetOf("vip", "name", "items");

        // Conditional helper throw models both normal continuation and catch path.
        var conditionalHelperThrow = io.tapstate.core.dsl.JsNodeModel.derive("""
                function h(r) {
                  if (r.after.vip) {
                    r.after.err_mark = true;
                    throw new Error('x');
                  }
                  r.after.ok_mark = true;
                }
                function process(r) {
                  if (r.after) {
                    try {
                      h(r);
                      r.after.after_ok = true;
                    } catch (e) {
                      r.after.caught = true;
                    }
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(conditionalHelperThrow.complete()).isTrue();
        assertThat(conditionalHelperThrow.rows().fields())
                .containsEntry("err_mark", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("ok_mark", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("after_ok", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("caught", new Field(TapstateType.BOOLEAN, Presence.CONDITIONAL, Nulls.NON_NULL, null));

        // Helper throw inside expression contexts (assignment RHS, ternaries, logical, nullish, switch, loops, callbacks).
        var exprThrows = io.tapstate.core.dsl.JsNodeModel.derive("""
                function fail() { throw new Error('x'); }
                function process(r) {
                  if (r.after) {
                    try { r.after.never_assign = fail(); } catch (e) { r.after.c1 = true; }
                    try { r.after.t1 = r.after.vip ? fail() : 'ok'; } catch (e) { r.after.c2 = true; }
                    try { r.after.t2 = r.after.vip ? 'ok' : fail(); } catch (e) { r.after.c3 = true; }
                    try { r.after.never_t3 = r.after.vip ? fail() : fail(); } catch (e) { r.after.c4 = true; }
                    try { const x = r.after.vip && fail(); r.after.l1 = x; } catch (e) { r.after.c5 = true; }
                    try { const x = r.after.opt ?? fail(); r.after.n1 = x; } catch (e) { r.after.c6 = true; }
                    try { if (r.after.vip && fail()) { r.after.never_if = 1; } } catch (e) { r.after.c7 = true; }
                    try { [1].forEach(() => fail()); } catch (e) { r.after.c8 = true; }
                    try { switch (r.after.id) { case fail(): r.after.never_sw = 1; break; } } catch (e) { r.after.c9 = true; }
                    try { for (const [a = fail()] of [[]]) { r.after.never_loop_a = a; } } catch (e) { r.after.c10 = true; }
                    try { for (let i = 0; i < 1; fail()) { r.after.loop_b = true; } } catch (e) { r.after.c11 = true; }
                    try { try { fail(); } catch ({ [fail()]: m }) { r.after.never_catch = 1; } } catch (e) { r.after.c12 = true; }
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(exprThrows.complete()).isTrue();
        assertThat(exprThrows.rows().fields())
                .containsEntry("c1", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("c4", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("c12", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("t1", new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .containsEntry("t2", new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null))
                .doesNotContainKeys("never_assign", "never_t3", "never_if", "never_sw", "never_loop_a", "never_catch");

        // Uncaught helper throw outside try/catch (or in try/finally without catch) remains refused.
        assertRefused("function h(){ throw new Error('x'); } function process(r){ h(); return r; }", Diagnostic.UNSUPPORTED);
        assertRefused("function h(){ throw new Error('x'); } function process(r, c){ try { h(); } finally { c.log('f'); } return r; }",
                Diagnostic.UNSUPPORTED);

        // flatMap flattens callback returns by one level: preserves ImageRef mutation and field types.
        String flatMapMutateScript = """
                function process(r) {
                  if (r.after) {
                    const ys = [r.after].flatMap(x => [x]);
                    if (ys[0]) ys[0].id = 1;
                  }
                  return r;
                }
                """;
        var flatMapMutate = io.tapstate.core.dsl.JsNodeModel.derive(flatMapMutateScript, row, old, JsOutputAnalysis::analyze);
        assertThat(flatMapMutate.complete()).isTrue();
        assertThat(flatMapMutate.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");

        String flatMapReadTypeScript = """
                function process(r) {
                  if (r.after) {
                    const ys = [r.after].flatMap(x => [x]);
                    if (ys[0]) r.after.x = ys[0].name;
                  }
                  return r;
                }
                """;
        var flatMapReadType = io.tapstate.core.dsl.JsNodeModel.derive(flatMapReadTypeScript, row, old, JsOutputAnalysis::analyze);
        assertThat(flatMapReadType.complete()).isTrue();
        assertThat(flatMapReadType.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "name", "items");
        assertThat(flatMapReadType.rows().fields())
                .containsEntry("x", new Field(TapstateType.STRING, Presence.CONDITIONAL, Nulls.NON_NULL, null));

        // flatMap keeps non-array returns as single elements, flattens nested arrays once, and handles double-wrap/empty/nested.
        String flatMapNestedScript = """
                function process(r) {
                  if (r.after) {
                    const ys = [[r.after]].flatMap(x => x);
                    if (ys[0]) ys[0].id = 1;
                  }
                  return r;
                }
                """;
        var flatMapNested = io.tapstate.core.dsl.JsNodeModel.derive(flatMapNestedScript, row, old, JsOutputAnalysis::analyze);
        assertThat(flatMapNested.complete()).isTrue();
        assertThat(flatMapNested.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");

        String flatMapDoubleWrapScript = """
                function process(r) {
                  if (r.after) {
                    const ys = [r.after].flatMap(x => [[x]]);
                    for (const inner of ys) {
                      if (inner[0]) inner[0].id = 1;
                    }
                    const nestedNums = [1].flatMap(x => [[x]]);
                    for (const inner of nestedNums) {
                      r.after.arr = inner;
                    }
                  }
                  return r;
                }
                """;
        var flatMapDoubleWrap = io.tapstate.core.dsl.JsNodeModel.derive(flatMapDoubleWrapScript, row, old, JsOutputAnalysis::analyze);
        assertThat(flatMapDoubleWrap.complete()).isTrue();
        assertThat(flatMapDoubleWrap.retainedRowFields()).containsExactlyInAnyOrder("vip", "name", "items");
        assertThat(flatMapDoubleWrap.rows().fields())
                .containsEntry("arr", new Field(TapstateType.ARRAY, Presence.CONDITIONAL, Nulls.NON_NULL, null));

        var flatMapScalarAndEmpty = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (r.after) {
                    const nums = [1].flatMap(x => x + 1);
                    const strs = [1].flatMap(x => 'ok');
                    const empty = [r.after].flatMap(x => []);
                    const fromNested = [r.after].flatMap(x => x.items);
                    const fromUnknown = [1].flatMap(() => JSON.parse(r.after.name));
                    const copy = { ...([r.after].flatMap(x => [x])[0]) };
                    r.after.n = nums[0];
                    r.after.s = strs[0];
                    r.after.c_name = copy.name;
                    for (const e of empty) { r.after.never_empty = 1; }
                    for (const item of fromNested) { r.after.nested_item = item; }
                    r.after.unk = fromUnknown[0];
                    if (empty[0]) { r.after.never_empty2 = 1; }
                  }
                  return r;
                }
                """, row, old, JsOutputAnalysis::analyze);
        assertThat(flatMapScalarAndEmpty.complete()).isTrue();
        assertThat(flatMapScalarAndEmpty.rows().fields())
                .containsEntry("s", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .containsEntry("c_name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.MAY_BE_NULL, null))
                .doesNotContainKeys("never_empty", "never_empty2");

        // Soundness of maybe-undefined ImageRef from flatMap: absence branch explored, copy does not retain, direct image install refused.
        for (String mustDropId : List.of(
                "function process(r){ if(r.after){ const ys = [r.after].flatMap(x => [x]); if (!ys[0]) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const ys = [r.after].flatMap(x => x.vip ? [x] : x); if (ys[0]) ys[0].id = 1; } return r; }",
                "function process(r){ if(r.after){ const ys = [r.after].flatMap(x => [x]); const [a = (r.after.id = 0)] = ys; } return r; }",
                "function process(r){ if(r.after){ const ys = [r.after].flatMap(x => [x]); return { ...r, after: { ...ys[0] } }; } return r; }",
                "function process(r){ if(r.after){ const ys = [r.after].flatMap(x => [x]); r.after.assigned = ys[0]; if (ys[0] === undefined) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const x = r.after.vip ? undefined : r.after; if (!x) r.after.id = 0; } return r; }",
                "function process(r){ if(r.after){ const obj = {}; const ys = [obj].flatMap(x => [x]); obj.ref = r.after; for (const y of ys) { if (y.ref) y.ref.id = 0; } } return r; }",
                "function process(r){ if(r.after){ const obj = {}; const ys = [obj].flatMap(x => [[x]]); obj.ref = r.after; for (const inner of ys) { if (inner[0] && inner[0].ref) inner[0].ref.id = 0; } } return r; }"
        )) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(mustDropId, row, old, JsOutputAnalysis::analyze);
            assertThat(derived.retainedRowFields())
                    .as("script must not retain id: %s", mustDropId)
                    .isSubsetOf("vip", "name", "items");
        }
        assertRefused("function process(r){ if(r.after){ const ys = [r.after].flatMap(x => [x]); return { ...r, after: ys[0] }; } return r; }",
                Diagnostic.UNSUPPORTED);
        assertRefused("function process(r){ if(r.after){ const ys = [r.after].flatMap(x => [x]); r.after = ys[0]; } return r; }",
                Diagnostic.UNSUPPORTED);

        // Runtime cross-checks via StatelessTransforms.js.
        var runtimeInput = io.tapstate.core.event.Envelope.insert(1L, "t",
                Map.of("id", 7L, "vip", true, "name", "alice", "items", List.of("a")), null);
        try (var js = StatelessTransforms.js(caughtHelperThrowScript)) {
            var out = js.transform(runtimeInput).getFirst().after();
            assertThat(out).containsEntry("tag", "caught").containsEntry("id", 7L).doesNotContainKey("never");
        }
        try (var js = StatelessTransforms.js(helperMutatesBeforeThrowScript)) {
            var out = js.transform(runtimeInput).getFirst().after();
            assertThat(out).containsEntry("tag", "caught").containsEntry("before_throw", true).containsEntry("id", 0L);
        }
        try (var js = StatelessTransforms.js(nestedHelperThrowScript)) {
            var out = js.transform(runtimeInput).getFirst().after();
            assertThat(out).containsEntry("tag", "caught").containsEntry("id", 0L).doesNotContainKey("never");
        }
        try (var js = StatelessTransforms.js(throwIntoFinallyScript)) {
            var out = js.transform(runtimeInput).getFirst().after();
            assertThat(out).containsEntry("tag", "caught").containsEntry("id", 0L);
        }
        try (var js = StatelessTransforms.js(unconditionalFinallyFlagScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("id", 0L);
        }
        try (var js = StatelessTransforms.js(finallyOverridesHelperThrowScript)) {
            var out = js.transform(runtimeInput).getFirst().after();
            assertThat(out).containsEntry("fin_ret", true).containsEntry("id", 7L).doesNotContainKey("caught");
        }
        try (var js = StatelessTransforms.js(conditionalFinallyThrowScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("id", 0L);
        }
        try (var js = StatelessTransforms.js(flatMapMutateScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("id", 1L);
        }
        try (var js = StatelessTransforms.js(flatMapReadTypeScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("x", "alice").containsEntry("id", 7L);
        }
        try (var js = StatelessTransforms.js(flatMapNestedScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("id", 1L);
        }
        try (var js = StatelessTransforms.js(flatMapDoubleWrapScript)) {
            var out = js.transform(runtimeInput).getFirst().after();
            assertThat(out).containsEntry("id", 1L).containsKey("arr");
        }
    }

    @Test void topLevelConstIncrementalPublicationAndHelperReturnedClosuresBehaveSoundly() {
        // R8-1: helper-returned closures over activation bindings must not be re-tagged as top-level functions.
        String capturedStringScript = """
                const captured = 100;
                function make(captured) { return () => captured; }
                const label = make('vip');
                function process(r) {
                  if (r.after) r.after.label = label();
                  return r;
                }
                """;
        String capturedFlagScript = """
                const flag = 0;
                function make(flag) { return () => flag; }
                const enabled = make(1);
                function process(r) {
                  if (r.after && enabled()) r.after.marker = true;
                  return r;
                }
                """;
        for (String badClosure : List.of(
                capturedStringScript,
                capturedFlagScript,
                "function make(){ let n = 0; return () => { n = n + 1; return n > 1; }; } const check = make(); function process(r){ if(r.after && check()) r.after.id = 0; return r; }",
                "const flag = 0; const enabled = ((flag) => () => flag)(1); function process(r){ if(r.after && enabled()) r.after.marker = true; return r; }",
                "const captured = 100; function make(captured){ return [() => captured]; } const fns = make('vip'); function process(r){ if(r.after) r.after.label = fns[0](); return r; }"
        )) {
            assertRefused(badClosure, Diagnostic.UNSUPPORTED);
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(badClosure, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.complete()).isFalse();
        }

        // R8-4: helper calls during top-level const initialization see earlier top-level consts while preserving TDZ and immutability.
        String helperReadsEarlierConstScript = """
                const BASE = 2;
                function twice(v) { return v * BASE; }
                const LIMIT = twice(5);
                const PREFIX = 'tier_';
                function labelOf(s) { return PREFIX + s; }
                const TAG = labelOf('vip');
                const directArrow = () => LATER;
                const LATER = 'ok';
                function makePureTopLevel() { return () => PREFIX; }
                const pureClosure = makePureTopLevel();
                function process(r) {
                  if (r.after) {
                    r.after.limit = LIMIT;
                    r.after.tag = TAG;
                    r.after.later = directArrow();
                    r.after.prefix = pureClosure();
                  }
                  return r;
                }
                """;
        var helperReadsEarlier = io.tapstate.core.dsl.JsNodeModel.derive(
                helperReadsEarlierConstScript, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(helperReadsEarlier.complete()).isTrue();
        assertThat(helperReadsEarlier.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(helperReadsEarlier.rows().fields())
                .containsEntry("limit", new Field(TapstateType.UNKNOWN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("tag", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("later", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null))
                .containsEntry("prefix", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Forward reference before declaration (TDZ) and mutating an earlier top-level const container during init stay refused.
        assertRefused("""
                function readLater() { return LATER; }
                const FIRST = readLater();
                const LATER = 2;
                function process(r) { if (r.after) r.after.x = FIRST; return r; }
                """, Diagnostic.UNSUPPORTED);
        assertRefused("""
                const CFG = { tag: 'a' };
                function mutate() { CFG.tag = 'b'; return 1; }
                const X = mutate();
                function process(r) { if (r.after) r.after.tag = CFG.tag; return r; }
                """, Diagnostic.UNSUPPORTED);

        // Cross-check runtime agreement via StatelessTransforms.js.
        var runtimeInput = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of("id", 7L, "vip", true), null);
        try (var js = StatelessTransforms.js(capturedStringScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("label", "vip");
        }
        try (var js = StatelessTransforms.js(capturedFlagScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after()).containsEntry("marker", true);
        }
        try (var js = StatelessTransforms.js(helperReadsEarlierConstScript)) {
            assertThat(js.transform(runtimeInput).getFirst().after())
                    .containsEntry("limit", 10L)
                    .containsEntry("tag", "tier_vip")
                    .containsEntry("later", "ok")
                    .containsEntry("prefix", "tier_");
        }
    }

    @Test void destructuringFreeVarsShallowCopyMutationsRecordMetadataAndImageCoercionHooksAreSound() {
        var richRow = Map.of(
                "id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null),
                "vip", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null),
                "name", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null),
                "tags", new Field(TapstateType.ARRAY, Presence.REQUIRED, Nulls.NON_NULL, null),
                "meta", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null)
        );
        var richOld = Map.of(
                "id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, null),
                "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null)
        );
        var richEvent = new Event("u", richOld, richRow);

        // 1. Destructuring defaults and computed keys in for-of, for-in, catch, var/const, and param patterns are free vars.
        String forOfDefaultCapture = """
                const KEY = 'vip';
                function process(r) {
                  let f;
                  if (r.after) {
                    const KEY = 'id';
                    f = (img) => { for (const [k = KEY] of [[]]) { img[k] = 1; } };
                  }
                  if (r.after && f) f(r.after);
                  return r;
                }
                """;
        String forOfComputedKeyCapture = """
                const KEY = 'vip';
                function process(r) {
                  let f;
                  if (r.after) {
                    const KEY = 'id';
                    f = (img) => { for (const { [KEY]: k } of [{ id: 'id', vip: 'vip' }]) { img[k] = 1; } };
                  }
                  if (r.after && f) f(r.after);
                  return r;
                }
                """;
        String catchDestructureCapture = """
                const KEY = 'vip';
                function process(r) {
                  let f;
                  if (r.after) {
                    const KEY = 'id';
                    f = (img) => { try { throw {}; } catch ({ [KEY]: k = KEY }) { img[k] = 1; } };
                  }
                  if (r.after && f) f(r.after);
                  return r;
                }
                """;
        for (String shadowedPatternClosure : List.of(
                forOfDefaultCapture,
                forOfComputedKeyCapture,
                catchDestructureCapture,
                "const KEY='vip'; function process(r){ let f; if(r.after){ const KEY='id'; f=(img)=>{ for(let [k=KEY] in {'':1}){ img[k]=1; } }; } if(r.after && f) f(r.after); return r; }",
                "const KEY='vip'; function process(r){ let f; if(r.after){ const KEY='id'; f=(img)=>{ try{ throw []; } catch([k=KEY]){ img[k]=1; } }; } if(r.after && f) f(r.after); return r; }",
                "const KEY='vip'; function process(r){ let f; if(r.after){ const KEY='id'; f=(img)=>{ const [k=KEY]=[]; img[k]=1; }; } if(r.after && f) f(r.after); return r; }",
                "const KEY='vip'; function process(r){ let f; if(r.after){ const KEY='id'; f=(img)=>{ const { [KEY]: k } = { id:'id', vip:'vip' }; img[k]=1; }; } if(r.after && f) f(r.after); return r; }",
                "const KEY='vip'; function process(r){ let f; if(r.after){ const KEY='id'; f=(img)=>{ var [k=KEY]=[]; img[k]=1; }; } if(r.after && f) f(r.after); return r; }",
                "const KEY='vip'; function process(r){ let f; if(r.after){ const KEY='id'; f=(img)=>{ function g(k=KEY){ img[k]=1; } g(); }; } if(r.after && f) f(r.after); return r; }"
        )) {
            assertRefused(shadowedPatternClosure, Diagnostic.UNSUPPORTED);
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(shadowedPatternClosure, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.complete()).isFalse();
        }
        String purePatternClosureScript = """
                const TOP_KEY = 'tag';
                function process(r) {
                  let f;
                  if (r.after) {
                    f = (img) => {
                      for (const [k = TOP_KEY] of [[]]) { img[k] = 1; }
                      for (const [a, b = a] of [['tag2']]) { img[b] = 2; }
                      try { throw []; } catch ([c = TOP_KEY]) { img.caught_c = c; }
                    };
                  }
                  if (r.after && f) f(r.after);
                  return r;
                }
                """;
        var purePatternClosure = io.tapstate.core.dsl.JsNodeModel.derive(
                purePatternClosureScript, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(purePatternClosure.complete()).isTrue();
        assertThat(purePatternClosure.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");
        assertThat(purePatternClosure.rows().fields()).containsKeys("tag", "tag2", "caught_c");

        // 2. Shallow-copied nested containers drop retainedInput when the underlying nested container is mutated.
        String shallowCopyMutatedAfter = """
                function process(r) {
                  if (!r.after) return null;
                  const tmp = { ...r.after };
                  r.after.customer.x = 1;
                  return { ...r, after: tmp };
                }
                """;
        var mutatedShallow = io.tapstate.core.dsl.JsNodeModel.derive(
                shallowCopyMutatedAfter, richRow, richOld, JsOutputAnalysis::analyze);
        assertThat(mutatedShallow.complete()).isTrue();
        assertThat(mutatedShallow.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "name", "tags", "meta");
        assertThat(mutatedShallow.rows().fields())
                .containsEntry("customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, null));

        String shallowCopyFinallyMutated = """
                function process(r) {
                  if (!r.after) return null;
                  const tmp = Object.assign({}, r.after);
                  try {
                    return { ...r, after: tmp };
                  } finally {
                    r.after.customer.x = 1;
                  }
                }
                """;
        for (String mutatedCopyScript : List.of(
                shallowCopyFinallyMutated,
                "function process(r){ if(!r.after) return null; const tmp = { ...r.after }; tmp.customer.x = 1; return { ...r, after: tmp }; }",
                "function process(r){ if(!r.after) return null; const tmp = { ...r.after }; delete r.after.customer.x; return { ...r, after: tmp }; }",
                "function process(r){ if(!r.after) return null; const tmp = { ...r.after }; Object.assign(r.after.customer, { x: 1 }); return { ...r, after: tmp }; }",
                "function process(r){ if(!r.after) return null; const tmp = { ...r.after }; const tmp2 = { ...tmp }; if (r.after.vip) r.after.customer.x = 1; return { ...r, after: tmp2 }; }",
                "function process(r){ if(!r.after) return null; const tmp = { ...r.after }; while (r.after.vip) { r.after.customer.x = 1; break; } return { ...r, after: tmp }; }"
        )) {
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(
                    mutatedCopyScript, richRow, richOld, JsOutputAnalysis::analyze);
            assertThat(derived.complete()).isTrue();
            assertThat(derived.retainedRowFields())
                    .as("customer must not stay retained in: %s", mutatedCopyScript)
                    .containsExactlyInAnyOrder("id", "vip", "name", "tags", "meta");
        }
        var mutatedTagsCopy = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (!r.after) return null;
                  const tmp = { ...r.after };
                  r.after.tags.push('a');
                  return { ...r, after: tmp };
                }
                """, richRow, richOld, JsOutputAnalysis::analyze);
        assertThat(mutatedTagsCopy.complete()).isTrue();
        assertThat(mutatedTagsCopy.retainedRowFields()).containsExactlyInAnyOrder("id", "vip", "name", "customer", "meta");

        var mutatedBeforeCopy = JsOutputAnalysis.analyze("""
                function process(r) {
                  if (!r.before) return r;
                  const btmp = { ...r.before };
                  r.before.customer.x = 1;
                  return { ...r, before: btmp };
                }
                """, List.of(new Event("u",
                Map.of("id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "id")),
                        "customer", new Field(TapstateType.MAP, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.BEFORE, "customer"))),
                Map.of("id", new Field(TapstateType.INT64, Presence.REQUIRED, Nulls.NON_NULL, new Slot(Role.AFTER, "id"))))))
                .getFirst();
        assertThat(mutatedBeforeCopy.diagnostic()).isNull();
        assertThat(mutatedBeforeCopy.output().before().fields().get("customer").retainedInput()).isNull();
        assertThat(mutatedBeforeCopy.output().before().fields().get("id").retainedInput()).isEqualTo(new Slot(Role.BEFORE, "id"));

        var unmutatedShallow = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (!r.after) return null;
                  const tmp = { ...r.after, note: 'ok' };
                  return { ...r, after: tmp };
                }
                """, richRow, richOld, JsOutputAnalysis::analyze);
        assertThat(unmutatedShallow.complete()).isTrue();
        assertThat(unmutatedShallow.retainedRowFields())
                .containsExactlyInAnyOrder("id", "vip", "name", "customer", "tags", "meta");

        // 3. Non-verbatim record metadata expressions in value-position record copies (strict=false) execute side effects.
        String recordCopyMetaSideEffect = """
                function bump(rec) { rec.after.id = 0; return 1; }
                function process(r) {
                  if (!r.after) return null;
                  const c = { ...r, ts: bump(r) };
                  return r;
                }
                """;
        for (String metaKey : List.of("ts", "op", "src", "schema")) {
            String script = recordCopyMetaSideEffect.replace("ts: bump(r)", metaKey + ": bump(r)");
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(script, ROW, OLD, JsOutputAnalysis::analyze);
            assertThat(derived.complete()).isTrue();
            assertThat(derived.retainedRowFields())
                    .as("metadata key %s side effect must drop retained id", metaKey)
                    .containsExactlyInAnyOrder("vip");
        }
        var metaThrowCaught = io.tapstate.core.dsl.JsNodeModel.derive("""
                function fail() { throw new Error('boom'); }
                function process(r) {
                  if (!r.after) return null;
                  try {
                    const c = { ...r, ts: fail() };
                    r.after.never_reached = 1;
                  } catch (e) {
                    r.after.caught = true;
                  }
                  return r;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(metaThrowCaught.complete()).isTrue();
        assertThat(metaThrowCaught.rows().fields())
                .containsEntry("caught", new Field(TapstateType.BOOLEAN, Presence.REQUIRED, Nulls.NON_NULL, null))
                .doesNotContainKey("never_reached");
        assertRefused("function bump(rec){ rec.after.id = 0; return 1; } function process(r){ if(!r.after) return null; return { ...r, ts: bump(r) }; }",
                Diagnostic.UNSUPPORTED);
        var verbatimMetaCopy = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (!r.after) return null;
                  const c = { ...r, ts: r.ts, op: r.op, src: null };
                  return c;
                }
                """, ROW, OLD, JsOutputAnalysis::analyze);
        assertThat(verbatimMetaCopy.complete()).isTrue();
        assertThat(verbatimMetaCopy.retainedRowFields()).containsExactlyInAnyOrder("id", "vip");

        // 4. Coercion hook writes are refused across row images, nested containers, record copies, and dynamic array keys.
        String imageToStringHook = """
                function process(r) {
                  if (!r.after) return null;
                  r.after.toString = () => { r.after.id = 0; return 'x'; };
                  const s = String(r.after);
                  r.after.label = s;
                  return r;
                }
                """;
        for (String coercionHookScript : List.of(
                imageToStringHook,
                "function process(r){ if(!r.after) return null; r.after.valueOf = () => { r.after.id = 0; return 1; }; r.after.n = Number(r.after); return r; }",
                "function process(r){ if(!r.after) return null; r.after.toJSON = () => { r.after.id = 0; return {}; }; r.after.s = JSON.stringify(r.after); return r; }",
                "function process(r){ if(!r.after) return null; r.after.toLocaleString = () => { r.after.id = 0; return 'x'; }; r.after.s = String(r.after); return r; }",
                "function process(r){ if(!r.after) return null; r.after[r.after.name] = () => { r.after.id = 0; return 'x'; }; r.after.s = String(r.after); return r; }",
                "function process(r){ if(!r.after) return null; r.after.cb = () => { r.after.id = 0; return 'x'; }; r.after.toString = r.after.cb; r.after.s = String(r.after); return r; }",
                "function process(r){ if(!r.after) return null; const box = { cb: () => { r.after.id = 0; return 'x'; } }; r.after[r.after.name] = box; return r; }",
                "function process(r){ if(!r.after) return null; Object.assign(r.after, { toString: () => { r.after.id = 0; return 'x'; } }); r.after.s = String(r.after); return r; }",
                "function process(r){ if(!r.after) return null; const o = { cb: () => { r.after.id = 0; return 'x'; } }; Object.assign(r.after, o); r.after.toString = r.after.cb; r.after.s = String(r.after); return r; }",
                "function process(r){ if(!r.after) return null; const o = {}; if (r.after.vip) o.cb = () => { r.after.id = 0; return 'x'; }; Object.assign(r.after, o); r.after.toString = r.after.cb; return r; }",
                "function process(r){ if(!r.after) return null; const o = {}; if (r.after.vip) o.cb = 'safe'; r.after.cb = () => { r.after.id = 0; return 'x'; }; Object.assign(r.after, o); r.after.toString = r.after.cb; return r; }",
                "function process(r){ if(!r.after) return null; r.after = { ...r.after, cb: () => { r.after.id = 0; return 'x'; } }; r.after.toString = r.after.cb; return r; }",
                "function process(r){ if(!r.after) return null; const o = { cb: () => { r.after.id = 0; return 'x'; } }; if (r.after.vip) Object.assign(r.after, o); r.after.toString = r.after.cb; return r; }",
                "function process(r){ if(!r.after) return null; r.after.customer.toString = () => { r.after.id = 0; return 'x'; }; r.after.s = String(r.after.customer); return r; }",
                "function process(r){ if(!r.after) return null; r.after.customer.toJSON = () => { r.after.id = 0; return 'x'; }; r.after.s = JSON.stringify(r.after); return r; }",
                "function process(r){ if(!r.after) return null; r.after.customer.cb = () => { r.after.id = 0; return 'x'; }; return r; }",
                "function process(r){ if(!r.after) return null; const c = { ...r }; c.toString = () => { r.after.id = 0; return 'x'; }; r.after.s = String(c); return r; }",
                "function process(r){ if(!r.after) return null; const c = { ...r, toString: () => { r.after.id = 0; return 'x'; } }; r.after.s = String(c); return r; }",
                "function process(r){ if(!r.after) return null; const c = { ...r, ['to' + 'String']: () => { r.after.id = 0; return 'x'; } }; r.after.s = String(c); return r; }",
                "function process(r){ if(!r.after) return null; const c = { ...r, [r.after.name]: () => { r.after.id = 0; return 'x'; } }; r.after.s = String(c); return r; }",
                "function process(r){ if(!r.after) return null; const a = [1]; a[r.after.name] = () => { r.after.id = 0; return 'x'; }; r.after.s = String(a); return r; }"
        )) {
            assertRefused(coercionHookScript, richEvent, Diagnostic.UNSUPPORTED);
            var derived = io.tapstate.core.dsl.JsNodeModel.derive(
                    coercionHookScript, richRow, richOld, JsOutputAnalysis::analyze);
            assertThat(derived.complete()).isFalse();
        }
        // Scalar data properties named like coercion hooks and numeric-index array function writes remain supported.
        var safeScalarHooksAndIndexedFn = io.tapstate.core.dsl.JsNodeModel.derive("""
                function process(r) {
                  if (!r.after) return null;
                  r.after.toString = 'plain';
                  r.after.toJSON = 42;
                  const fns = [];
                  fns[0] = () => { r.after.id = 0; };
                  return r;
                }
                """, richRow, richOld, JsOutputAnalysis::analyze);
        assertThat(safeScalarHooksAndIndexedFn.complete()).isTrue();
        assertThat(safeScalarHooksAndIndexedFn.retainedRowFields())
                .containsExactlyInAnyOrder("id", "vip", "name", "customer", "tags", "meta");
        assertThat(safeScalarHooksAndIndexedFn.rows().fields())
                .containsEntry("toString", new Field(TapstateType.STRING, Presence.REQUIRED, Nulls.NON_NULL, null));

        // Cross-check runtime behavior via StatelessTransforms.js.
        var runtimeBasic = io.tapstate.core.event.Envelope.insert(1L, "t", Map.of("id", 7L, "vip", true), null);
        try (var js = StatelessTransforms.js(forOfDefaultCapture)) {
            assertThat(js.transform(runtimeBasic).getFirst().after()).containsEntry("id", 1L);
        }
        try (var js = StatelessTransforms.js(forOfComputedKeyCapture)) {
            assertThat(js.transform(runtimeBasic).getFirst().after()).containsEntry("id", 1L);
        }
        try (var js = StatelessTransforms.js(catchDestructureCapture)) {
            assertThat(js.transform(runtimeBasic).getFirst().after()).containsEntry("id", 1L);
        }
        try (var js = StatelessTransforms.js(purePatternClosureScript)) {
            assertThat(js.transform(runtimeBasic).getFirst().after())
                    .containsEntry("id", 7L).containsEntry("tag", 1L).containsEntry("tag2", 2L)
                    .containsEntry("caught_c", "tag");
        }
        try (var js = StatelessTransforms.js(recordCopyMetaSideEffect)) {
            assertThat(js.transform(runtimeBasic).getFirst().after()).containsEntry("id", 0L);
        }
        try (var js = StatelessTransforms.js(imageToStringHook)) {
            assertThat(js.transform(runtimeBasic).getFirst().after())
                    .containsEntry("id", 0L).containsEntry("label", "x");
        }
        var customerMap = new java.util.LinkedHashMap<String, Object>();
        customerMap.put("tier", "gold");
        var runtimeRich = io.tapstate.core.event.Envelope.insert(1L, "t",
                Map.of("id", 7L, "vip", true, "name", "alice", "customer", customerMap,
                        "tags", new java.util.ArrayList<>(List.of("init")), "meta", Map.of("k", 1)), null);
        try (var js = StatelessTransforms.js(shallowCopyMutatedAfter)) {
            @SuppressWarnings("unchecked")
            var emittedCustomer = (Map<String, Object>) js.transform(runtimeRich).getFirst().after().get("customer");
            assertThat(emittedCustomer).containsEntry("x", 1L);
        }
        var customerMap2 = new java.util.LinkedHashMap<String, Object>();
        customerMap2.put("tier", "gold");
        var runtimeRich2 = io.tapstate.core.event.Envelope.insert(1L, "t",
                Map.of("id", 7L, "vip", true, "name", "alice", "customer", customerMap2,
                        "tags", new java.util.ArrayList<>(List.of("init")), "meta", Map.of("k", 1)), null);
        try (var js = StatelessTransforms.js(shallowCopyFinallyMutated)) {
            @SuppressWarnings("unchecked")
            var emittedCustomer = (Map<String, Object>) js.transform(runtimeRich2).getFirst().after().get("customer");
            assertThat(emittedCustomer).containsEntry("x", 1L);
        }
    }

    private static void assertRefused(String script, Diagnostic expected) {
        assertRefused(script, UPDATE, expected);
    }

    private static void assertRefused(String script, Event event, Diagnostic expected) {
        var result = JsOutputAnalysis.analyze(script, List.of(event)).getFirst();
        assertThat(result.diagnostic()).as("expected %s for script: %s", expected, script).isEqualTo(expected);
        assertThat(result.output()).isNull();
    }

    private static Output output(String body) {
        var result = JsOutputAnalysis.analyze("function process(r,c){" + body + "}", List.of(UPDATE)).getFirst();
        assertThat(result.diagnostic()).as("%s", result.detail()).isNull();
        return result.output();
    }
}
