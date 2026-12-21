package io.tapstate.adapters.transform;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.transform.TransformPort;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The {@code js} port: the full-power escape hatch. A script declares {@code process(record, ctx)}
 * (required) and optionally {@code filter(record)}; the record is the event as a mutable JS object
 * (op as its wire symbol, ts / src scalars, before / after / schema objects). Unlike filter / map,
 * js sees every event including ddl (the escape hatch is intentionally unfiltered). Output is what the script emits through
 * {@code ctx.emit(record)} followed by the return value if it is non-null; returning null drops.
 */
class JsTransformTest {

    @Test
    void boundedScriptsCountBothEmittedAndReturnedRows() {
        var row = Envelope.insert(1L, "orders", Map.of("id", 1), null);
        try (var allowed = new JsPort("function process(r, ctx) { ctx.emit(r); return r; }", 2);
                var refused = new JsPort("function process(r, ctx) { ctx.emit(r); ctx.emit(r); return r; }", 2)) {
            assertThat(allowed.transform(row)).hasSize(2);
            assertThatThrownBy(() -> refused.transform(row)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(TransformError.ROW_EXPANSION_LIMIT));
        }
    }

    @Test
    void validationReplaySnapshotsEachEmitAndRejectsUnknownFactsAndOverBudgetOutputs() {
        var source = "function process(r,ctx){r.after.n=1;ctx.emit(r);r.after.n=2;ctx.emit(r);return null;}";
        var input = Map.<String,Object>of("id",7L,"items",List.of(Map.of("value",42L)));
        try (var replay = new ValidationScript(source,()->{},65536,2)) {
            assertThat(replay.replay("orders",input)).extracting(row -> row.after().get("n")).containsExactly(1L,2L);
            assertThat(input).doesNotContainKey("n");
        }
        for (long bytes : List.of(1024L,65536L)) {
            try (var limited = new ValidationScript(source,()->{},bytes,1)) {
                assertThatThrownBy(() -> limited.replay("orders",input)).isInstanceOf(TapstateException.class);
            }
        }
        for (String fact : List.of("r.ts","r.before","r.op","Math.random()","Date.now()","r['ts']"))
            assertThatThrownBy(() -> new ValidationScript("function process(r){r.after.x="+fact+";return r;}",()->{},65536,2))
                    .isInstanceOf(TapstateException.class);
    }

    @Test
    void validationScriptConditionsUseTheCurrentRowAndNeverBorrowPriorEventFacts() {
        for (var op : List.of("===", "!==", ">", ">=", "<", "<=")) {
            var source = "function process(r){if(r.after.amount " + op + " 10)return r;return null;}";
            try (var replay = new ValidationScript(source, () -> {}, 65536, 1)) {
                assertThat(replay.replay("orders", Map.of("amount", 10L))).as(op + " at boundary")
                        .hasSize(List.of("===", ">=", "<=").contains(op) ? 1 : 0);
                assertThat(replay.replay("orders", Map.of("amount", 11L))).as(op + " above boundary")
                        .hasSize(List.of("!==", ">", ">=").contains(op) ? 1 : 0);
            }
        }
        for (var condition : List.of("r.before.amount > 0", "r.ts > 0", "Math.random() > 0", "r.after.amount + 1 > 10")) {
            String script = "function process(r){if(" + condition + ")return r;return null;}";
            assertThatThrownBy(() -> new ValidationScript(script, () -> {}, 65536, 1))
                    .as(condition).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(TransformError.SCRIPT_OUTPUT_INVALID));
        }
    }

    @Test
    void replayChecksInitializersBeforeEvaluatingTheScript() {
        var callback = "function process(r){return r;}";
        try (var replay = new ValidationScript("const version = 1, ready = true, name = 'v1', empty = null;" + callback, () -> {}, 65536, 1)) {
            assertThat(replay.replay("orders", Map.of("id", 1L))).hasSize(1);
        }
        for (var value : List.of("Date.now()", "Math.random()", "(process = () => null)", "['x'.repeat(1000000)]", "/x/")) {
            var script = "const init = " + value + ";" + callback;
            assertThat(ValidationScript.canReplay(script)).as(value).isFalse();
            assertThatThrownBy(() -> new ValidationScript(script, () -> {}, 65536, 1))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(TransformError.SCRIPT_OUTPUT_INVALID));
        }
    }

    @Test
    void replayRejectsUnboundedStringGrowthBeforeExecutingGuestAssignments() {
        var growth = "function process(r){" + "r.after.x = r.after.x + r.after.x;".repeat(12) + "return r;}";
        assertThatThrownBy(() -> new ValidationScript(growth,()->{},2048,1)).isInstanceOf(TapstateException.class);
    }

    @Test @org.junit.jupiter.api.Timeout(20)
    void cancellingOneReplayInsideEmitDoesNotPublishAPrefixOrCancelTheNormalPort() throws Exception {
        var entered=new java.util.concurrent.CountDownLatch(1);
        var resume=new java.util.concurrent.CountDownLatch(1);
        var cancelled=new java.util.concurrent.atomic.AtomicBoolean();
        var guest=new java.util.concurrent.atomic.AtomicBoolean();
        var script="function process(r,ctx){r.after.n=1;ctx.emit(r);r.after.n=2;ctx.emit(r);return null;}";
        Runnable guard=()->{
            if(!guest.get()){
                try{org.graalvm.polyglot.Context.getCurrent();}
                catch(IllegalStateException outside){return;}
                guest.set(true);
                entered.countDown();
                try{resume.await();}
                catch(InterruptedException stopped){Thread.currentThread().interrupt();throw new AssertionError(stopped);}
            }
            if(cancelled.get()) throw TransformErrors.scriptOutputInvalid("owner cancelled");
        };
        try(var normal=js(script);var replay=new ValidationScript(script,guard,65536,2);
            var worker=java.util.concurrent.Executors.newSingleThreadExecutor()){
            var answer=worker.submit(()->replay.replay("orders",Map.of("id",7L)));
            try {
                assertThat(entered.await(10,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                cancelled.set(true);
                assertThat(answer.isDone()).isFalse();
                assertThat(normal.transform(Envelope.read(1L,"orders",Map.of("id",7L),null))).hasSize(2);
            }finally{resume.countDown();}
            assertThatThrownBy(()->answer.get(5,java.util.concurrent.TimeUnit.SECONDS))
                    .isInstanceOf(java.util.concurrent.ExecutionException.class).hasCauseInstanceOf(TapstateException.class);
            assertThat(normal.transform(Envelope.read(2L,"orders",Map.of("id",8L),null))).hasSize(2);
        }
    }

    private static TransformPort js(String script) {
        return StatelessTransforms.js(script);
    }

    private static Map<String, Object> after(Envelope out) {
        return out.after();
    }

    @Test
    @DisplayName("exact decimals reach javascript as numbers without changing untouched values")
    void exactDecimalsReachJavascriptAsNumbersWithoutChangingUntouchedValues() {
        BigDecimal decimal = new BigDecimal("1.5");
        ConvertedValue carried = new ConvertedValue(decimal, "DECIMAL128");
        TransformPort js = js(
                "function process(r, ctx) {"
                        + " r.after.observed = {"
                        + "  bareType: typeof r.after.bare,"
                        + "  bareTimesTwo: r.after.bare * 2,"
                        + "  bareGreaterThanOne: r.after.bare > 1,"
                        + "  bareString: String(r.after.bare),"
                        + "  carriedType: typeof r.after.carried,"
                        + "  carriedTimesTwo: r.after.carried * 2,"
                        + "  doubleType: typeof r.after.dbl,"
                        + "  doubleTimesTwo: r.after.dbl * 2"
                        + " };"
                        + " return r;"
                        + " }");
        Envelope row = Envelope.insert(1L, "orders", new LinkedHashMap<>(Map.of(
                "bare", decimal,
                "carried", carried,
                "dbl", 1.5d)), null);

        Map<String, Object> output = after(js.transform(row).get(0));

        assertThat(output)
                .containsEntry("bare", decimal)
                .containsEntry("carried", carried)
                .containsEntry("dbl", 1.5d);
        assertThat(output.get("observed")).isEqualTo(Map.of(
                "bareType", "number",
                "bareTimesTwo", 3L,
                "bareGreaterThanOne", true,
                "bareString", "1.5",
                "carriedType", "number",
                "carriedTimesTwo", 3L,
                "doubleType", "number",
                "doubleTimesTwo", 3L));
    }

    @Test
    @DisplayName("exact decimals outside the javascript number range are refused bare or carried")
    void refusesOutOfRangeExactDecimalsBareOrCarried() {
        BigDecimal underflow = new BigDecimal("1E-6143");
        BigDecimal overflow = new BigDecimal("1E+6144");

        assertDecimalRefused(
                underflow,
                underflow,
                "function process(r, ctx) { return r; }"
                        + " function filter(r) { return r.after.amount > 0; }",
                "bare underflow");
        assertDecimalRefused(
                underflow,
                new ConvertedValue(underflow, "DECIMAL128"),
                "function process(r, ctx) { return r; }"
                        + " function filter(r) { return r.after.amount > 0; }",
                "carried underflow");
        assertDecimalRefused(
                overflow,
                overflow,
                "function process(r, ctx) { r.after.copy = r.after.amount; return r; }",
                "bare overflow");
        assertDecimalRefused(
                overflow,
                new ConvertedValue(overflow, "DECIMAL128"),
                "function process(r, ctx) { r.after.copy = r.after.amount; return r; }",
                "carried overflow");
    }

    private static void assertDecimalRefused(
            BigDecimal decimal, Object value, String script, String description) {
        TransformPort js = js(script);
        Envelope row = Envelope.insert(1L, "orders", Map.of("amount", value), null);

        assertThatThrownBy(() -> js.transform(row))
                .as(description)
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> {
                    TapstateException error = (TapstateException) thrown;
                    assertThat(error.code()).isEqualTo(TransformError.SCRIPT_DECIMAL_OUT_OF_RANGE);
                    assertThat(error.args()).containsEntry("value", decimal.toString());
                });
    }

    @Test
    @DisplayName("a value a connector converted reaches the script as the value, not as a host object")
    void aCarriedValueReachesTheScriptAsTheValue() {
        TransformPort js = js(
                "function process(r, ctx) { r.after.hit = (r.after._id === '64f0c0de'); return r; }");
        Envelope row = Envelope.insert(1L, "orders", new LinkedHashMap<>(
                Map.of("_id", new ConvertedValue("64f0c0de", "OBJECT_ID"))), null);

        // A guest cannot see into a host object it was not taught about, so the comparison would be false
        // for every row and a script that neither throws nor logs would be indistinguishable from data
        // that genuinely did not match. The guest sees the portable value, while an untouched slot keeps
        // the metadata the target needs to restore the source type.
        assertThat(after(js.transform(row).get(0)))
                .containsEntry("hit", true)
                .containsEntry("_id", new ConvertedValue("64f0c0de", "OBJECT_ID"));
    }

    @Test
    @DisplayName("a converted value written by javascript no longer carries source restoration metadata")
    void aWrittenConvertedValueDoesNotKeepItsCarrier() {
        TransformPort js = js(
                "function process(r, ctx) { r.after._id = '64f0c0de'; return r; }");
        Envelope row = Envelope.insert(1L, "orders", new LinkedHashMap<>(
                Map.of("_id", new ConvertedValue("64f0c0de", "OBJECT_ID"))), null);

        assertThat(after(js.transform(row).get(0)))
                .containsEntry("_id", "64f0c0de");
    }

    @Test
    @DisplayName("a nested write drops only the converted container provenance it invalidates")
    void aNestedWriteDoesNotRestoreAStaleConvertedContainer() {
        ConvertedValue untouched = new ConvertedValue("64f0c0de", "OBJECT_ID");
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("status", "new");
        document.put("key", untouched);
        Envelope row = Envelope.insert(1L, "orders", Map.of(
                "document", new ConvertedValue(document, "DOCUMENT")), null);
        TransformPort js = js(
                "function process(r, ctx) { r.after.document.status = 'paid'; return r; }");

        Object output = after(js.transform(row).get(0)).get("document");

        assertThat(output).isInstanceOf(Map.class).isNotInstanceOf(ConvertedValue.class);
        assertThat(((Map<?, ?>) output).get("status")).isEqualTo("paid");
        assertThat(((Map<?, ?>) output).get("key")).isEqualTo(untouched);
    }

    @Test
    @DisplayName("an array write drops only the converted container provenance it invalidates")
    void anArrayWriteDoesNotRestoreAStaleConvertedContainer() {
        ConvertedValue untouched = new ConvertedValue("64f0c0de", "OBJECT_ID");
        Envelope row = Envelope.insert(1L, "orders", Map.of(
                "values", new ConvertedValue(List.of(untouched, "old"), "ARRAY")), null);
        TransformPort js = js(
                "function process(r, ctx) {"
                        + " r.after.first = r.after.values[0];"
                        + " r.after.values[1] = 'new';"
                        + " r.after.values.push('tail');"
                        + " return r;"
                        + " }");

        Map<String, Object> output = after(js.transform(row).get(0));

        assertThat(output.get("values"))
                .isInstanceOf(List.class)
                .isNotInstanceOf(ConvertedValue.class)
                .isEqualTo(List.of(untouched, "new", "tail"));
        assertThat(output.get("first")).isEqualTo("64f0c0de").isNotInstanceOf(ConvertedValue.class);
    }

    @Test
    @DisplayName("process mutates the record and returns it (the enrich case)")
    void processReturnsMutatedRecord() {
        TransformPort js = js(
                "function process(r, ctx) { r.after.full = r.after.first + ' ' + r.after.last; return r; }");
        Envelope row = Envelope.insert(1L, "people",
                new LinkedHashMap<>(Map.of("first", "ada", "last", "lovelace")), null);

        List<Envelope> out = js.transform(row);

        assertThat(out).hasSize(1);
        assertThat(after(out.get(0)))
                .containsEntry("full", "ada lovelace")
                .containsEntry("first", "ada")
                .containsEntry("last", "lovelace");
    }

    @Test
    @DisplayName("preserves op, ts, src, before and schema across a process that only touches after")
    void preservesEnvelopeSpine() {
        TransformPort js = js("function process(r, ctx) { r.after.stage = 'prod'; return r; }");
        Envelope update = Envelope.update(7L, "orders",
                new LinkedHashMap<>(Map.of("id", 1)),
                new LinkedHashMap<>(Map.of("id", 1)),
                Map.of("v", 2));

        Envelope out = js.transform(update).get(0);

        assertThat(out.op()).isEqualTo(Op.UPDATE);
        assertThat(out.ts()).isEqualTo(7L);
        assertThat(out.src()).isEqualTo("orders");
        assertThat(out.before()).containsEntry("id", 1);
        assertThat(out.schema()).containsEntry("v", 2);
        assertThat(out.after()).containsEntry("stage", "prod").containsEntry("id", 1);
    }

    @Test
    @DisplayName("an optional filter drops the event when it returns false, before process runs")
    void filterDropsBeforeProcess() {
        TransformPort js = js(
                "function process(r, ctx) { return r; } function filter(r) { return r.after.keep === true; }");
        Envelope kept = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("keep", true)), null);
        Envelope dropped = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("keep", false)), null);

        assertThat(js.transform(kept)).hasSize(1);
        assertThat(js.transform(dropped)).isEmpty();
    }

    @Test
    @DisplayName("with no filter declared every event reaches process")
    void noFilterProcessesEvery() {
        TransformPort js = js("function process(r, ctx) { return r; }");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);

        assertThat(js.transform(row)).hasSize(1);
    }

    @Test
    @DisplayName("returning null drops the event")
    void returningNullDrops() {
        TransformPort js = js("function process(r, ctx) { return null; }");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);

        assertThat(js.transform(row)).isEmpty();
    }

    @Test
    @DisplayName("ctx.emit fans one event out to several")
    void emitFansOut() {
        TransformPort js = js(
                "function process(r, ctx) {"
                        + "  ctx.emit(r);"
                        + "  ctx.emit({ op: r.op, ts: r.ts, src: r.src, before: null, after: { id: 2 }, schema: null });"
                        + "}");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1L)), null);

        List<Envelope> out = js.transform(row);

        assertThat(out).hasSize(2);
        assertThat(after(out.get(0))).containsEntry("id", 1L);
        assertThat(after(out.get(1))).containsEntry("id", 2L);
    }

    @Test
    @DisplayName("the return value is a trailing emit: emitted records come first, then the return")
    void returnIsTrailingEmit() {
        TransformPort js = js(
                "function process(r, ctx) {"
                        + "  ctx.emit({ op: 'i', ts: 1, src: 't', before: null, after: { n: 1 }, schema: null });"
                        + "  return { op: 'i', ts: 1, src: 't', before: null, after: { n: 2 }, schema: null };"
                        + "}");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("n", 0L)), null);

        List<Envelope> out = js.transform(row);

        assertThat(out).hasSize(2);
        assertThat(after(out.get(0))).containsEntry("n", 1L);
        assertThat(after(out.get(1))).containsEntry("n", 2L);
    }

    @Test
    @DisplayName("emitting the same record after each mutation captures each state, not just the last")
    void emitSnapshotsAtEmitTime() {
        TransformPort js = js(
                "function process(r, ctx) { for (var i = 0; i < 3; i++) { r.after.seq = i; ctx.emit(r); } }");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1L)), null);

        List<Envelope> out = js.transform(row);

        assertThat(out).hasSize(3);
        assertThat(after(out.get(0))).containsEntry("seq", 0L);
        assertThat(after(out.get(1))).containsEntry("seq", 1L);
        assertThat(after(out.get(2))).containsEntry("seq", 2L);
    }

    @Test
    @DisplayName("a script with no process function surfaces a coded transform.script-no-process")
    void codesScriptWithoutProcess() {
        assertThatThrownBy(() -> js("function filter(r) { return true; }"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0450004"));
    }

    @Test
    @DisplayName("a script that does not compile surfaces a coded transform.script-compile-failed")
    void codesUncompilableScript() {
        assertThatThrownBy(() -> js("function process(r, ctx) { return "))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0450002"));
    }

    @Test
    @DisplayName("a script that throws at runtime surfaces a coded transform.script-failed")
    void codesScriptRuntimeFailure() {
        TransformPort js = js("function process(r, ctx) { throw new Error('boom'); }");
        Envelope row = Envelope.insert(1L, "t", Map.of("id", 1), null);

        assertThatThrownBy(() -> js.transform(row))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> {
                    TapstateException e = (TapstateException) thrown;
                    assertThat(e.code().code()).isEqualTo("TS0450005");
                    assertThat(String.valueOf(e.args().get("detail"))).contains("boom");
                });
    }

    @Test
    @DisplayName("a script that returns a non-record surfaces a coded transform.script-output-invalid")
    void codesInvalidScriptOutput() {
        TransformPort js = js("function process(r, ctx) { return 42; }");
        Envelope row = Envelope.insert(1L, "t", Map.of("id", 1), null);

        assertThatThrownBy(() -> js.transform(row))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0450006"));
    }

    @Test
    @DisplayName("a script that emits an unknown op symbol surfaces a coded transform.script-output-invalid")
    void codesUnknownOutputOp() {
        // 'insert' is not a wire op symbol (the symbols are i / u / d / r / ddl); an author-set op the
        // envelope cannot parse is invalid output, coded like any other bad output shape.
        TransformPort js = js("function process(r, ctx) { r.op = 'insert'; return r; }");
        Envelope row = Envelope.insert(1L, "t", Map.of("id", 1), null);

        assertThatThrownBy(() -> js.transform(row))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0450006"));
    }

    @Test
    @DisplayName("a script whose output before is not an object surfaces a coded transform.script-output-invalid")
    void codesNonObjectOutputBefore() {
        TransformPort js = js("function process(r, ctx) { r.before = 'oops'; return r; }");
        Envelope row = Envelope.update(1L, "t", Map.of("id", 1), Map.of("id", 2), null);

        assertThatThrownBy(() -> js.transform(row))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0450006"));
    }

    @Test
    @DisplayName("js sees a ddl event and can act on it (no non-row bypass, unlike filter / map)")
    void seesDdlEvent() {
        TransformPort js = js(
                "function process(r, ctx) { if (r.op === 'ddl') { r.schema.touched = true; } return r; }");
        Envelope ddl = Envelope.ddl(3L, "orders", new LinkedHashMap<>(Map.of("kind", "add-column")));

        Envelope out = js.transform(ddl).get(0);

        assertThat(out.op()).isEqualTo(Op.DDL);
        assertThat(out.schema()).containsEntry("kind", "add-column").containsEntry("touched", true);
    }

    @Test
    @DisplayName("op is bound as its wire symbol so a script can branch on change kind")
    void opBoundAsWireSymbol() {
        TransformPort dropDeletes = js(
                "function process(r, ctx) { return r; } function filter(r) { return r.op !== 'd'; }");
        Envelope delete = Envelope.delete(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);
        Envelope insert = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);

        assertThat(dropDeletes.transform(delete)).isEmpty();
        assertThat(dropDeletes.transform(insert)).hasSize(1);
    }

    @Test
    @DisplayName("a delete (before only, no after) round-trips through process untouched")
    void deletePassesThrough() {
        TransformPort js = js("function process(r, ctx) { return r; }");
        Envelope delete = Envelope.delete(5L, "t", new LinkedHashMap<>(Map.of("id", 9)), null);

        Envelope out = js.transform(delete).get(0);

        assertThat(out.op()).isEqualTo(Op.DELETE);
        assertThat(out.before()).containsEntry("id", 9);
        assertThat(out.after()).isNull();
    }

    @Test
    @DisplayName("a computed integer round-trips as an integer, not a double")
    void computedIntegerRoundTrips() {
        TransformPort js = js("function process(r, ctx) { r.after.doubled = r.after.n * 2; return r; }");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("n", 21L)), null);

        assertThat(after(js.transform(row).get(0))).containsEntry("doubled", 42L);
    }

    @Test
    @DisplayName("a field the script never touches keeps its exact Java type (no Long/Double narrowing)")
    void passThroughPreservesJavaType() {
        // Only 'tag' is written; id (BIGINT -> Long), price (DOUBLE) and a nested Long must survive with
        // their exact Java types, not be narrowed to Integer by the round-trip through the JS engine.
        TransformPort js = js("function process(r, ctx) { r.after.tag = 'x'; return r; }");
        LinkedHashMap<String, Object> after = new LinkedHashMap<>();
        after.put("id", 100L);
        after.put("price", 19.0d);
        after.put("qty", 5);
        after.put("nested", new LinkedHashMap<>(Map.of("big", 9000000000L)));
        Envelope row = Envelope.insert(1L, "t", after, null);

        Map<String, Object> out = after(js.transform(row).get(0));

        assertThat(out.get("id")).isEqualTo(100L);
        assertThat(out.get("price")).isEqualTo(19.0d);
        assertThat(out.get("qty")).isEqualTo(5);
        assertThat(out.get("nested")).isEqualTo(Map.of("big", 9000000000L));
        assertThat(out).containsEntry("tag", "x");
    }

    @Test
    @DisplayName("a whole number the script computes leaves in the row's own integer width")
    void aComputedWholeNumberLeavesAsTheSixtyFourBitInteger() {
        // The escape hatch writes into the same rows every other step reads, so it owes them the same
        // currency: one integer width, the one the type namespace names. Handing back a narrower box
        // for the small values and a wider one for the large would make a column's type depend on the
        // magnitude that happened to flow through it.
        TransformPort js = js("function process(r, ctx) { r.after.small = 5; r.after.big = 9000000000; return r; }");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1L)), null);

        Map<String, Object> out = after(js.transform(row).get(0));

        assertThat(out.get("small")).isEqualTo(5L).isInstanceOf(Long.class);
        assertThat(out.get("big")).isEqualTo(9000000000L);
    }

    @Test
    @DisplayName("nested objects and arrays the script builds round-trip to Map and List")
    void nestedValuesRoundTrip() {
        TransformPort js = js(
                "function process(r, ctx) { r.after.tags = ['a', 'b']; r.after.meta = { k: 1 }; return r; }");
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);

        Map<String, Object> after = after(js.transform(row).get(0));

        assertThat(after.get("tags")).isEqualTo(List.of("a", "b"));
        assertThat(after.get("meta")).isEqualTo(Map.of("k", 1L));
    }
}
