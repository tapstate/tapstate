package io.tapstate.core.dsl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RenameCase;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.canonical.CanonicalWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The sink-side rename gate (§8, X4): a rename must name every target table it produces, and no two
 * source tables written to one connection may resolve onto the same target name. Both are judged here, at
 * validate time, over the tables the pipeline's sources declare — a rename that only fails once rows are
 * flowing has already created the wrong table, or merged two of them.
 */
class RenameRulesTest {

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"direct", "inline", "use", "js"})
    void reusableServeRejectsKnownReplacementConflictsBeforeDiscovery(String kind) {
        boolean filtered = !kind.equals("direct");
        var strip = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
        var sink = new SyncElement("a", "tgt", null, strip, null);
        for (var tables : List.of(List.of("old_orders", "orders"), List.of("old_"), List.of("old_items"))) {
            if (kind.equals("js") && tables.size() > 1) continue;
            var resources = batch(tables, List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new io.tapstate.core.model.ServeResource("shared", null, List.of(sink), null, null, null));
            var inputs = new FromClause.Flow(tables.stream().<FromRef>map(table -> FromRef.literal("src." + table)).toList());
            List<Step> steps = filtered ? List.of(Step.inline("f", inputs, new TransformBody.Filter("true"), null)) : null;
            if (kind.equals("js")) steps = List.of(Step.inline("f", inputs, new TransformBody.Js("return event;"), null));
            if (kind.equals("use")) {
                resources.add(new io.tapstate.core.model.TransformResource("keep", null, new TransformBody.Filter("true"), null));
                steps = List.of(Step.use("f", "keep", inputs));
            }
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), steps, null,
                    new ServeBlock.Use(null, "shared", filtered ? FromClause.list(FromRef.literal("f")) : inputs), null, null));
            if (tables.contains("old_items")) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(tables.size() == 1 ? DslError.ILLEGAL_VALUE : DslError.COMPOSITION);
                assertThat(error.path()).isEqualTo("serve.sync[0].rename");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"orders", "customers"})
    void aJoinCannotEraseItsQualifiedFactName(String dimension) {
        var resources = batch(List.of("orders", "customers"), List.of(), List.of("tgt"));
        resources.removeLast();
        String yaml = """
                version: tapstate/v1
                kind: pipeline
                id: joined
                source: [{id: src, as: left}, {id: src, as: right}]
                transforms:
                  - {id: j, from: {o: right.orders, c: left.%s}, type: join, engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                serve: {from: j, sync: [{source: tgt, rename: {replace: {from: right.orders, to: ''}}}]}
                """.formatted(dimension);
        resources.add(new DslParser().parse(yaml));
        if (dimension.equals("customers")) {
            assertThatCode(() -> RenameRules.validate(resources)).doesNotThrowAnyException();
            resources.removeLast();
            resources.add(new DslParser().parse(yaml.replace("from: j,", "from: [j, left.orders],")
                    .replace("from: right.orders, to: ''", "from: orders, to: invoices")));
            assertThatCode(() -> RenameRules.validate(resources)).doesNotThrowAnyException();
            resources.removeLast();
            resources.add(new DslParser().parse(yaml + "view: {id: visible, from: left.orders, primary_key: id}\n"));
        }
        assertThatThrownBy(() -> RenameRules.validate(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
    }

    @Test
    void mixedSelectionsRetainKnownInputs() {
        for (boolean reusable : List.of(true, false)) {
            for (boolean conflict : List.of(false, true)) {
                var rule = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
                var sink = new SyncElement("a", "tgt", null, rule, null);
                var resources = batch(List.of("old_orders", "orders"), List.of(sink), List.of("tgt"));
                resources.removeLast();
                var refs = new ArrayList<FromRef>();
                refs.add(FromRef.literal("src.old_orders"));
                if (conflict) refs.add(FromRef.literal("src.orders"));
                resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                        List.of(TableRef.regex(".*")), null, null));
                refs.add(FromRef.regex("other.*"));
                var from = new FromClause.Flow(refs);
                if (reusable) resources.add(new io.tapstate.core.model.ServeResource("shared", null, List.of(sink), null, null, null));
                ServeBlock serve = reusable ? new ServeBlock.Use(null, "shared", from)
                        : new ServeBlock.Inline(null, from, List.of(sink), null, null);
                resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                        null, null, serve, null, null));
                if (conflict) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                        error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
                else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            }
        }
    }

    @Test
    void qualifiedEntriesCannotHideTwoIndependentWriters() {
        var rule = new RenameSpec(Map.of("src.a", "combined", "b", "combined", "c", "combined"), null, null, null);
        for (var order : List.of(List.of("a", "b", "c"), List.of("b", "c", "a"))) {
            var resources = batch(order, List.of(new SyncElement("s", "tgt", null, rule, null)), List.of("tgt"));
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @Test
    void aQualifiedIdentityCannotBridgePlainAndExplicitWriters() {
        var rule = new RenameSpec(Map.of("src.orders", "orders", "items", "orders"), null, null, null);
        var sink = new SyncElement("sink", "tgt", null, rule, null);
        var refs = List.<FromRef>of(FromRef.literal("src.orders"), FromRef.literal("other.orders"), FromRef.literal("src.items"));
        for (var order : List.of(refs, refs.reversed(), List.of(refs.get(1), refs.get(0), refs.get(2)))) {
            var task = new PipelineResource("p", null, List.of(SourceRef.bare("src"), SourceRef.bare("other")),
                    null, null, new ServeBlock.Inline(null, new FromClause.Flow(order), List.of(sink), null, null), null, null);
            var resources = batch(List.of("orders", "items"), List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new SourceResource("other", null, "mysql", Map.of("host", "other"), SourceMode.CDC,
                    List.of(TableRef.literal("orders")), null, null));
            resources.add(task);
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @Test
    void aQualifiedKeyCannotHideAReplacementCollision() {
        var rule = new RenameSpec(Map.of("src.orders", "src.orders"), null, null, null, new RenameSpec.Replacement("old_", ""));
        var sinks = List.of(new SyncElement("s", "tgt", null, rule, null));
        var tables = List.of("orders", "src.orders");
        for (var order : List.of(tables, tables.reversed())) {
            var resources = batch(tables, sinks, List.of("tgt"));
            resources.removeLast();
            var from = new FromClause.Flow(order.stream().map(name -> (FromRef) FromRef.literal("src." + name)).toList());
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                    new ServeBlock.Inline(null, from, sinks, null, null), null, null));
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @Test
    void aRetainedExceptionDoesNotSplitUnchangedSharedTables() {
        var sink = new SyncElement("a", "tgt", null, new RenameSpec(Map.of("customers", "clients"), null, null, null), null);
        var resources = batch(List.of("orders"), List.of(sink), List.of("tgt"));
        resources.removeLast();
        resources.add(new SourceResource("other", null, "mysql", Map.of("host", "other"), SourceMode.CDC,
                List.of(TableRef.literal("orders")), null, null));
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src"), SourceRef.bare("other")), null, null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("src.orders"), FromRef.literal("other.orders")),
                        List.of(sink), null, null), null, null));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @Test
    void reusablePlainWritersReserveTheirSharedDestination() {
        var a = new SyncElement("a", "tgt", null, null, null);
        var b = new SyncElement("b", "tgt", null, null, null);
        var c = new SyncElement("c", "tgt", null, new RenameSpec(Map.of("orders", "orders"), null, null, null), null);
        for (var sinks : List.of(List.of(a, b), List.of(a, b, c), List.of(c, a, b))) {
            var resources = batch(List.of("orders"), sinks, List.of("tgt"));
            resources.removeLast();
            resources.add(new io.tapstate.core.model.ServeResource("shared", null, sinks, null, null, null));
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                    new ServeBlock.Use(null, "shared", FromClause.list(FromRef.literal("src.orders"))), null, null));
            if (sinks.contains(c)) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOf(DslException.class);
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void dynamicPlainSyncsKeepTheirClaimsAgainstRenamedWriters() {
        var a = new SyncElement("a", "tgt", null, null, null);
        var b = new SyncElement("b", "tgt", null, null, null);
        for (boolean mixed : List.of(true, false)) for (String output : List.of("orders", "archive")) {
            var c = new SyncElement("c", "tgt", null, new RenameSpec(Map.of("orders", output), null, null, null), null);
            for (var sinks : List.of(List.of(a, b), List.of(a, b, c), List.of(c, a, b))) {
                var resources = batch(List.of(), sinks, List.of("tgt"));
                resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                        mixed ? List.of(TableRef.literal("orders"), TableRef.regex("items.*")) : List.of(TableRef.regex(".*")), null, null));
                resources.set(2, new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                        new ServeBlock.Inline(null, FromRef.literal(mixed ? "src" : "src.orders"), sinks, null, null), null, null));
                if (sinks.contains(c) && output.equals("orders"))
                    assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOf(DslException.class);
                else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            }
        }
    }

    @Test
    void qualifiedSelectionDoesNotServeItsPhysicalSibling() {
        var rule = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("src.", ""));
        var sink = new SyncElement("a", "tgt", null, rule, null);
        var resources = batch(List.of("orders", "src.orders"), List.of(sink), List.of("tgt"));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOf(DslException.class);
        resources.removeLast();
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                new ServeBlock.Inline(null, FromRef.literal("src.orders"), List.of(sink), null, null), null, null));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"absent", "empty", "mapped"})
    void identicalExplicitKeysKeepTheirOriginalGrouping(String mode) {
        RenameSpec rule = switch (mode) {
            case "absent" -> null;
            case "empty" -> new RenameSpec(null, null, null, null);
            default -> new RenameSpec(Map.of("orders", "combined"), null, null, null);
        };
        var sink = new SyncElement("a", "tgt", null, rule, null);
        var resources = batch(List.of("orders"), List.of(sink), List.of("tgt"));
        resources.removeLast();
        resources.add(new SourceResource("other", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("orders")), null, null));
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src"), SourceRef.bare("other")), null, null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("src.orders"), FromRef.literal("other.orders")),
                        List.of(sink), null, null), null, null);
        resources.add(pipeline);
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        resources.removeLast();
        resources.add(new DslParser().parse(new CanonicalWriter().write(pipeline)));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @Test
    void unselectedPhysicalSiblingDoesNotReserveAQualifiedMapping() {
        for (boolean literal : List.of(false, true)) {
            var rule = new RenameSpec(Map.of("src.orders", "customers"), null, null, null, null,
                    literal ? List.of("src.orders") : null);
            var sink = new SyncElement("a", "tgt", null, rule, null);
            var resources = batch(List.of("orders", "src.orders", "customers"), List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                    new ServeBlock.Inline(null, FromClause.list(FromRef.literal("orders"), FromRef.literal("customers")),
                            List.of(sink), null, null), null, null));
            if (literal) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOf(DslException.class);
        }
    }

    @Test
    void onlyExplicitLiteralMarkersDisableTheQualifiedFallback() {
        for (boolean marked : List.of(false, true)) {
            var rule = new RenameSpec(Map.of("src.old_", "archive"), null, null, null,
                    new RenameSpec.Replacement("old_", ""), marked ? List.of("src.old_") : null);
            var sink = new SyncElement("a", "tgt", null, rule, null);
            var tables = List.of("old_", "src.old_");
            var resources = batch(tables, List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                    new ServeBlock.Inline(null, FromRef.literal("src.old_"), List.of(sink), null, null), null, null));
            if (marked) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void closedPhysicalMappingsCannotMergeIndependentTables(boolean keyed, boolean prefix) {
        for (String qualifier : List.of("src.", "")) {
            var rename = new RenameSpec(Map.of(qualifier + "orders_eu", "orders", qualifier + "orders_us", "orders"),
                    null, prefix ? "live_" : null, null);
            var sink = new SyncElement("a", "tgt", null, rename, null, null, null,
                    keyed ? List.of("id") : null, null);
            var resources = batch(List.of("orders_eu", "orders_us"), List.of(sink), List.of("tgt"));
            if (qualifier.isEmpty()) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(
                    DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void explicitLegacySharingSurvivesWorkspaceAndCanonicalPublication() {
        for (boolean keyed : List.of(false, true)) {
            var map = Map.of("orders_eu", "orders", "orders_us", "orders");
            for (boolean replacement : List.of(false, true)) {
                var rules = new RenameSpec(map, null, null, null,
                        replacement ? new RenameSpec.Replacement("old_", "") : null);
                var sink = new SyncElement("a", "tgt", null, rules, null, null, null,
                        keyed ? List.of("id") : null, null);
                var resources = batch(List.of(), List.of(sink), List.of("tgt"));
                resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                        List.of(TableRef.regex(".*")), null, null));
                resources.removeLast();
                var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                        new ServeBlock.Inline(null, FromClause.list(FromRef.literal("src.orders_eu"),
                                FromRef.literal("src.orders_us")), List.of(sink), null, null), null, null);
                resources.add(new DslParser().parse(new CanonicalWriter().write(pipeline)));
                if (replacement) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(
                        DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
                else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            }
        }
    }

    @Test
    void literalReplacementRoundTripsAndRequiresExactlyTwoOperands() {
        var parser = new DslParser();
        var writer = new CanonicalWriter();
        var pipeline = (PipelineResource) parser.parse(replacementDocument("{from: tmp_, to: ''}"));
        var rule = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst().rename();
        assertThat(rule.replace().from()).isEqualTo("tmp_");
        assertThat(rule.replace().to()).isEmpty();
        String canonical = writer.write(pipeline);
        assertThat(writer.write(parser.parse(canonical))).isEqualTo(canonical);
        assertThat(canonical).contains("replace:", "from: tmp_", "to: \"\"");
        for (String invalid : List.of("{from: '', to: y}", "{to: y}", "{from: x}",
                "{from: x, to: y, regex: true}", "[x, y]")) {
            assertThatThrownBy(() -> parser.parse(replacementDocument(invalid)))
                    .isInstanceOfSatisfying(DslException.class,
                            error -> assertThat(error.path()).contains("rename.replace"));
        }
    }

    @Test
    void duplicateReplacementObjectsCannotHideTheFirstRuleInEitherServeForm() {
        for (boolean inline : List.of(true, false)) {
            String header = inline
                    ? "version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\nserve:\n  from: src\n  "
                    : "version: tapstate/v1\nkind: serve\nid: reusable\n";
            for (String first : List.of("private-first", "''")) {
                String document = header + "sync: [{source: dst, rename: {replace: {from: " + first
                        + ", to: ''}, replace: {from: private-second, to: ''}}}]\n";
                assertDuplicate(document, inline ? 7 : 4, (inline ? "serve." : "") + "sync[0].rename.replace");
            }
        }
    }

    @Test
    void replacementRejectsTheSecondOccurrenceOfEachOperandAtItsLocation() {
        for (String field : List.of("from", "to")) {
            String document = replacementPipeline("from: old_, to: next_, " + field + ": private-value");
            assertDuplicate(document, 7, "serve.sync[0].rename.replace." + field);
        }
    }

    private static void assertDuplicate(String document, int line, String path) {
        String key = path.substring(path.lastIndexOf('.') + 1);
        int column = document.lines().toList().get(line - 1).lastIndexOf(key + ":") + 1;
        assertThatThrownBy(() -> new DslParser().parse(document))
                .isInstanceOfSatisfying(DslException.class, error -> {
                    assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                    assertThat(error.path()).isEqualTo(path);
                    assertThat(error.line()).isEqualTo(line);
                    assertThat(error.column()).isEqualTo(column);
                    assertThat(error.getMessage()).doesNotContain("private-");
                });
    }

    @Test
    void replacementChecksTheYamlTypeOfEachOperandAndPreservesQuotedText() {
        var parser = new DslParser();
        for (var token : List.of("null", "13", "true", "false", "1.25")) {
            for (var field : List.of("from", "to")) {
                String operands = field.equals("from") ? "from: " + token + ", to: ''" : "from: old_, to: " + token;
                assertThatThrownBy(() -> parser.parse(replacementPipeline(operands)))
                        .isInstanceOfSatisfying(DslException.class, error -> {
                            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                            assertThat(error.path()).isEqualTo("serve.sync[0].rename.replace." + field);
                            assertThat(error.line()).isEqualTo(7);
                            assertThat(error.column()).isPositive();
                        });
            }
            var pipeline = parser.parse(replacementPipeline("from: '" + token + "', to: '" + token + "'"));
            var reopened = (PipelineResource) parser.parse(new CanonicalWriter().write(pipeline));
            assertThat(((ServeBlock.Inline) reopened.serve()).sync().getFirst().rename().replace())
                    .isEqualTo(new RenameSpec.Replacement(token, token));
        }
    }

    private static String replacementPipeline(String operands) {
        return replacementDocument("{" + operands + "}");
    }

    private static String replacementDocument(String value) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: mirror
                source: src
                serve:
                  from: src
                  sync: [{source: dst, rename: {replace: %s}}]
                """.formatted(value);
    }

    @Test
    void rejects_a_rename_map_that_names_a_blank_target_table() {
        Throwable thrown = catchThrowable(() -> workspace(
                rename(Map.of("orders", "  "), null, null, null), "orders"));

        assertThat(thrown).isInstanceOf(DslException.class);
        DslException ex = (DslException) thrown;
        assertThat(ex.code()).isEqualTo(DslError.ILLEGAL_VALUE);
        assertThat(ex.path()).isEqualTo("serve.sync[0].rename.map");
    }

    @Test
    void deletingAKeywordCannotEmptyANameOrMergeTwoTables() {
        var strip = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
        assertThat(catchThrowable(() -> workspace(strip, "old_"))).isInstanceOfSatisfying(
                DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
        assertThat(catchThrowable(() -> workspace(strip, "old_orders", "orders"))).isInstanceOfSatisfying(
                DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
    }

    @Test
    void rejects_a_case_transform_that_leaves_no_target_table_name() {
        Throwable thrown = catchThrowable(() -> workspace(
                rename(null, RenameCase.CAMEL, null, null), "___"));

        assertThat(thrown).isInstanceOf(DslException.class);
        DslException ex = (DslException) thrown;
        assertThat(ex.code()).isEqualTo(DslError.ILLEGAL_VALUE);
        assertThat(ex.path()).isEqualTo("serve.sync[0].rename");
    }

    @Test
    void rejects_two_source_tables_that_resolve_onto_one_target_table() {
        Throwable thrown = catchThrowable(() -> workspace(
                rename(null, RenameCase.LOWER, null, null), "Orders", "ORDERS"));

        assertThat(thrown).isInstanceOf(DslException.class);
        DslException ex = (DslException) thrown;
        assertThat(ex.code()).isEqualTo(DslError.COMPOSITION);
        assertThat(ex.path()).isEqualTo("serve.sync[0].rename");
    }

    @Test
    void rejects_two_sync_elements_writing_one_target_table_to_one_connection() {
        List<Resource> batch = batch(List.of("orders"),
                List.of(new SyncElement("a", "tgt", null, rename(Map.of("orders", "ods_orders"), null, null, null),
                                null),
                        new SyncElement("b", "tgt", null, rename(null, null, "ods_", null), null)),
                List.of("tgt"));

        Throwable thrown = catchThrowable(() -> Workspace.of(batch));

        assertThat(thrown).isInstanceOf(DslException.class);
        DslException ex = (DslException) thrown;
        assertThat(ex.code()).isEqualTo(DslError.COMPOSITION);
        assertThat(ex.path()).isEqualTo("serve.sync[1].rename");
    }

    @Test
    void allows_two_sync_elements_writing_one_target_table_to_different_connections() {
        List<Resource> batch = batch(List.of("orders"),
                List.of(new SyncElement("a", "tgt_one", null, rename(null, null, "ods_", null), null),
                        new SyncElement("b", "tgt_two", null, rename(null, null, "ods_", null), null)),
                List.of("tgt_one", "tgt_two"));

        assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
    }

    @Test
    void allows_an_explicit_map_that_agrees_with_the_bulk_rules() {
        assertThatCode(() -> workspace(
                rename(Map.of("ORDERS", "ods_orders"), RenameCase.LOWER, "ods_", null),
                "ORDERS", "ORDER_ITEMS"))
                .doesNotThrowAnyException();
    }

    @Test
    void leaves_a_dynamic_table_selector_to_the_runtime() {
        List<Resource> batch = new ArrayList<>();
        batch.add(new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.regex(".*")), null, null));
        batch.add(new SourceResource("tgt", null, "mysql", Map.of("host", "h"), null, null, null, null));
        batch.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                new ServeBlock.Inline(null, FromRef.regex(".*"),
                        List.of(new SyncElement("a", "tgt", null, rename(null, RenameCase.CAMEL, null, null),
                                null)),
                        null, null),
                null, null));

        assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
    }

    @Test
    void onlyTheSelectedUnionInputsMayShareOneSyncDestination() {
        var spec = rename(Map.of("orders", "combined", "items", "combined"), null, null, null);
        var sink = new SyncElement("a", "tgt", null, spec, null);
        assertThatCode(() -> unionWorkspace(List.of(sink), List.of("orders", "items"))).doesNotThrowAnyException();
        var other = new SyncElement("b", "tgt", null, spec, null);
        assertThat(catchThrowable(() -> unionWorkspace(List.of(sink, other), List.of("orders", "items"))))
                .isInstanceOfSatisfying(DslException.class, error -> assertThat(error.path()).isEqualTo("serve.sync[1].rename"));
        assertThat(catchThrowable(() -> unionWorkspace(List.of(sink), List.of("orders", "items", "combined"))))
                .isInstanceOfSatisfying(DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src,false,false", "src,true,false", "local,true,false",
            "src,true,true", "local,true,true"})
    void retainedReplacementChecksOnlyTheFilteredTables(String binding, boolean both, boolean exception) {
        var source = SourceRef.of("src", null, null, binding.equals("src") ? null : binding);
        String key = binding + ".old_orders";
        var input = FromRef.literal(key);
        var from = both ? FromClause.list(input, FromRef.literal(binding + ".orders")) : FromClause.list(input);
        var filter = Step.inline("filtered", from, new TransformBody.Filter("after.id > 0"), null);
        for (boolean literal : exception ? List.of(false, true) : List.of(false)) {
            var rule = new RenameSpec(exception ? Map.of(key, "archive") : null, null, null, null,
                    new RenameSpec.Replacement("old_", ""), literal ? List.of(key) : null);
            var sinks = List.of(new SyncElement("sink", "tgt", null, rule, null));
            var resources = batch(List.of("old_orders", "orders"), sinks, List.of("tgt"));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, List.of(source), List.of(filter), null,
                    new ServeBlock.Inline(null, FromRef.literal("filtered"), sinks, null, null), null, null));
            if (both && (!exception || literal)) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"managed,false", "orders,true"})
    void replacementUsesTheViewInput(String remove, boolean blank) {
        var rule = new RenameSpec(null, null, null, null, new RenameSpec.Replacement(remove, ""));
        var sinks = List.of(new SyncElement("sink", "tgt", null, rule, null));
        var resources = batch(List.of("orders"), sinks, List.of("tgt"));
        resources.removeLast();
        var view = new io.tapstate.core.model.ViewBlock.Inline("managed", FromRef.literal("src.orders"), "id", null);
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, view,
                new ServeBlock.Inline(null, FromRef.literal("managed"), sinks, null, null), null, null));
        if (blank) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
        else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src,true,true", "local,true,true", "src,false,false", "src,false,true"})
    void replacementUsesTheSameSelectedTablesForEveryWriter(String binding, boolean union, boolean both) {
        var rule = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
        var sink = new SyncElement("sink", "tgt", null, rule, null);
        var plain = new SyncElement("plain", "tgt", null, null, null);
        var source = SourceRef.of("src", null, null, binding.equals("src") ? null : binding);
        var input = FromRef.literal(binding + ".old_orders");
        var from = both ? FromClause.list(input, FromRef.literal(binding + ".orders")) : FromClause.list(input);
        var step = Step.inline("out", from, union ? new TransformBody.Union() : new TransformBody.Filter("true"), null);
        for (var sinks : union ? List.of(List.of(sink)) : List.of(List.of(sink, plain), List.of(plain, sink))) {
            var resources = batch(List.of("old_orders", "orders"), sinks, List.of("tgt"));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, List.of(source), List.of(step), null,
                    new ServeBlock.Inline(null, FromRef.literal("out"), sinks, null, null), null, null));
            if (!union && both) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void aFilteredUnionKeepsThePhysicalTableNamesOfBothBranches() {
        var spec = rename(Map.of("orders", "combined", "items", "combined"), null, null, null);
        var sync = List.of(new SyncElement("a", "tgt", null, spec, null));
        var resources = batch(List.of("orders", "items"), sync, List.of("tgt"));
        resources.removeLast();
        var eligible = io.tapstate.core.model.Step.inline("eligible", io.tapstate.core.model.FromClause.list(
                FromRef.literal("src.orders")), new io.tapstate.core.model.TransformBody.Filter("after.id > 0"), null);
        var union = io.tapstate.core.model.Step.inline("merged", io.tapstate.core.model.FromClause.list(
                FromRef.literal("eligible"), FromRef.literal("src.items")), new io.tapstate.core.model.TransformBody.Union(), null);
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), List.of(eligible, union), null,
                new ServeBlock.Inline(null, FromRef.literal("merged"), sync, null, null), null, null));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @Test
    void aSingleConsumerKeepsOnlyTheExplicitUnionLanding() {
        var sink = new SyncElement("a", "tgt", null,
                rename(Map.of("orders", "combined", "items", "combined"), null, null, null), null);
        var expanded = Step.inline("expanded", FromClause.list(FromRef.literal("src.orders")),
                new TransformBody.Unwind("lines", "seq", null, null, null), null);
        var merged = Step.inline("merged", FromClause.list(FromRef.literal("expanded"), FromRef.literal("src.items")),
                new TransformBody.Union(), null);
        var projected = Step.inline("projected", FromClause.list(FromRef.literal("merged")),
                new TransformBody.MapProjection(Map.of("mark", FieldRule.literal("new"))), null);
        var kept = Step.inline("kept", FromClause.list(FromRef.literal("projected")),
                new TransformBody.Filter("after.id > 0"), null);
        for (String last : List.of("merged", "projected", "kept")) {
            var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                    List.of(expanded, merged, projected, kept), null,
                    new ServeBlock.Inline(null, FromRef.literal(last), List.of(sink), null, null), null, null);
            assertThat(RenameRules.servesUnion(pipeline)).isTrue();
            var resources = batch(List.of("orders", "items"), List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(pipeline);
            assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            var collision = batch(List.of("orders", "items", "combined"), List.of(sink), List.of("tgt"));
            collision.removeLast();
            collision.add(pipeline);
            assertThat(catchThrowable(() -> Workspace.of(collision))).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "type: nest, root: {from: o, key: [id], embed: [{from: i, on: {owner: id}, as: array, path: items, arrayKey: [id]}]}",
            "type: join, engine: builtin, sql: 'SELECT o.id FROM o INNER JOIN i ON o.id = i.owner'"
    })
    void unionLandingUsesThePublishedTableWithoutExemptingDependencies(String assembly) {
        var pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                transforms:
                  - {id: assembled, from: {o: src.orders, i: src.items}, %s}
                  - {id: merged, type: union, from: [assembled, src.more]}
                serve: {from: merged, sync: [{id: a, source: tgt, rename: {map: {orders: combined, more: combined%s}}}]}
                """;
        var resources = batch(List.of("orders", "items", "more"), List.of(), List.of("tgt"));
        resources.removeLast();
        resources.add(new DslParser().parse(pipeline.formatted(assembly, "")));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        resources.removeLast();
        resources.add(new DslParser().parse(pipeline.formatted(assembly, ", items: combined")));
        assertThat(catchThrowable(() -> Workspace.of(resources))).isInstanceOfSatisfying(DslException.class,
                error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
    }

    @Test
    void anExistingMultiTableMapInsideTheUnionKeepsItsLanding() {
        var resources = batch(List.of("orders", "items", "more"), List.of(), List.of("tgt"));
        resources.removeLast();
        resources.add(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                transforms:
                  - {id: priced, type: map, from: [src.orders, src.items], fields: {tag: checked}}
                  - {id: merged, type: union, from: [priced, src.more]}
                serve: {from: merged, sync: [{id: a, source: tgt, rename: {map: {orders: combined, items: combined, more: combined}}}]}
                """));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    private static Workspace unionWorkspace(List<SyncElement> sync, List<String> tables) {
        var resources = batch(tables, sync, List.of("tgt"));
        resources.removeLast();
        var union = io.tapstate.core.model.Step.inline("merged", io.tapstate.core.model.FromClause.list(
                FromRef.literal("src.orders"), FromRef.literal("src.items")), new io.tapstate.core.model.TransformBody.Union(), null);
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), List.of(union), null,
                new ServeBlock.Inline(null, FromRef.literal("merged"), sync, null, null), null, null));
        return Workspace.of(resources);
    }

    // ---- fixtures ----------------------------------------------------------------------

    private static RenameSpec rename(Map<String, String> map, RenameCase caseMode, String prefix, String suffix) {
        return new RenameSpec(map, caseMode, prefix, suffix);
    }

    /** One source of the given tables, feeding one sync element that renames by {@code spec}. */
    private static Workspace workspace(RenameSpec spec, String... tables) {
        return Workspace.of(batch(List.of(tables),
                List.of(new SyncElement("a", "tgt", null, spec, null)), List.of("tgt")));
    }

    private static List<Resource> batch(List<String> tables, List<SyncElement> sync, List<String> targets) {
        List<Resource> batch = new ArrayList<>();
        batch.add(new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                tables.stream().map(TableRef::literal).map(t -> (TableRef) t).toList(), null, null));
        for (String target : targets) {
            batch.add(new SourceResource(target, null, "mysql", Map.of("host", "h"), null, null, null, null));
        }
        batch.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                new ServeBlock.Inline(null, FromRef.regex(".*"), sync, null, null), null, null));
        return batch;
    }
}
