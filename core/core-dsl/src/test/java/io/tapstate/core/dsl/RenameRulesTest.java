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
import io.tapstate.core.model.TableRename;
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
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "type: nest\nroot: {from: o, key: [id], embed: []}\n",
            "type: join\nengine: builtin\nsql: SELECT o.id FROM o INNER JOIN i ON o.id = i.owner\n"})
    void reusableAssemblyRequiresAliasInputs(String body) {
        String definition = "version: tapstate/v1\nkind: transform\nid: combine\n" + body;
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [src_ora]
                transforms: [{id: assembled, use: combine, from: [src_ora.ORDERS, src_ora.ORDER_ITEMS]}]
                serve: {from: assembled, sync: [{source: tgt_mg}]}
                """;
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src_ora\nconnector: oracle\nmode: cdc\ntables: [ORDERS, ORDER_ITEMS]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: tgt_mg\nconnector: mongodb\n"),
                parser.parse(definition), parser.parse(pipeline));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, failure -> {
            assertThat(failure.code()).isEqualTo(DslError.COMPOSITION);
            assertThat(failure.path()).isEqualTo("transforms[0].from");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"other", "src"})
    void qualifiedExceptionCollisionWaitsOnlyForASelectedDottedReservation(String viewed) {
        var resources = new ArrayList<Resource>();
        var parser = new DslParser();
        resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items]\n"));
        resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.]orders/']\n"));
        resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nmode: cdc\ntables: [out]\n"));
        resources.add(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, other]\nview: {id: separate, from: "
                + viewed + ", primary_key: id}\nserve: {from: src, sync: [{source: dst, rename: {prefix: live_, map: {src.orders: live_items}}}]}\n"));
        if (viewed.equals("other")) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"forward", "reverse", "distinct"})
    void aReservationCannotReleaseAnExplicitSharedDestination(String mode) {
        var parser = new DslParser();
        String names = mode.equals("reverse") ? "items, orders" : "orders, items";
        var batch = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [" + names + "]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.]orders/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: backup\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [src, other]
                        view: {id: separate, from: other, primary_key: id}
                        serve:
                          from: src
                          sync:
                            - {id: first, source: dst, rename: {map: {src.orders: orders, items: orders}}}
                            - {id: second, source: backup, rename: {prefix: live_, map: {src.orders: %s}}}
                        """.formatted(mode.equals("distinct") ? "custom" : "live_items")));
        if (mode.equals("distinct")) assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"forward", "reverse", "distinct", "unmapped", "correlated"})
    void aBareDynamicInputMustHaveOneViableOwnerAcrossSyncs(String mode) {
        var parser = new DslParser();
        String second = switch (mode) {
            case "distinct", "correlated" -> ", b.orders: custom";
            case "unmapped" -> "";
            default -> ", b.orders: archive";
        };
        var batch = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: a\nconnector: mysql\nmode: cdc\ntables: ['/orders|archive/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: b\nconnector: mysql\nmode: cdc\ntables: ['/orders|other/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: backup\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [%s]
                        serve:
                          from: [orders, a.archive]
                          sync:
                            - {id: first, source: dst, rename: {map: {a.orders: archive%s}}}
                            %s
                        """.formatted(mode.equals("reverse") ? "b, a" : "a, b", second,
                        mode.equals("correlated") ? "- {id: second, source: backup, rename: {map: {b.orders: archive}}}" : "")));
        if (mode.equals("distinct") || mode.equals("unmapped"))
            assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {2, 3, 4})
    void independentReservationsMustFitTheirPossibleDestinations(int count) {
        var parser = new DslParser();
        var batch = new ArrayList<Resource>();
        var names = List.of("orders", "old_orders", "old_old_orders", "old_old_old_orders").subList(0, count);
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: " + names + "\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.].*/']\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
        var entries = names.stream().map(name -> "src." + name + ": archive").toList();
        batch.add(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, other]
                view: {id: separate, from: other, primary_key: id}
                serve:
                  from: src
                  sync:
                    - source: dst
                      rename:
                        map: {%s}
                        replace: {from: old_, to: ''}
                """.formatted(String.join(", ", entries))));
        if (count == 2) assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void oneInputCanReleaseTheOnlyViableDestinationOfAnother(boolean reverse) {
        var parser = new DslParser();
        String names = reverse ? "items, orders" : "orders, items";
        var batch = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [" + names + ", old_items]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.].*/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [src, other]
                        view: {id: separate, from: other, primary_key: id}
                        serve:
                          from: src
                          sync:
                            - source: dst
                              rename:
                                map: {src.orders: archive, src.items: archive}
                                replace: {from: old_, to: ''}
                        """));
        assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"collision", "reverse", "distinct", "legacy"})
    void independentlyReservedNamesStillClaimAnUnavoidableDestination(String mode) {
        var parser = new DslParser();
        var batch = new ArrayList<Resource>();
        String tables = mode.equals("reverse") ? "orders, old_orders" : "old_orders, orders";
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [" + tables + "]\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.].*/']\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
        batch.add(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, other]
                view: {id: separate, from: other, primary_key: id}
                serve:
                  from: src
                  sync:
                    - source: dst
                      rename:
                        map: {src.old_orders: orders, src.orders: %s}
                        %s
                """.formatted(mode.equals("distinct") ? "archive" : "orders",
                        mode.equals("legacy") ? "" : "replace: {from: old_, to: ''}")));
        if (mode.equals("distinct") || mode.equals("legacy"))
            assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"same", "distinctMap", "distinctPrefix", "alternatingPairs"})
    void aDottedReservationIsOneDecisionAcrossAllSyncs(String mode) {
        var parser = new DslParser();
        var batch = new ArrayList<Resource>();
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders]\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.]orders|unrelated/']\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
        batch.add(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, other]
                view: {id: separate, from: other, primary_key: id}
                serve:
                  from: src.orders
                  sync:
                    - {id: a, source: dst, rename: {map: {src.orders: archive}, prefix: live_}}
                    - {id: b, source: dst, rename: {map: {src.orders: %s}, prefix: %s}}
                    %s
                """.formatted(mode.equals("distinctMap") ? "backup" : "archive",
                        mode.equals("same") || mode.equals("distinctMap") ? "live_" : "other_",
                        mode.equals("alternatingPairs")
                                ? "- {id: c, source: dst, rename: {map: {src.orders: backup}, prefix: other_}}" : "")));
        if (mode.equals("same") || mode.equals("alternatingPairs")) assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
        else assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void rejectsAQualifiedCollisionWhenEveryReservationOutcomeConflicts(boolean certain) {
        var parser = new DslParser();
        var batch = new ArrayList<Resource>();
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items, backup]\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.]orders|unrelated/']\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
        batch.add(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, other]\nview: {id: separate, from: other, primary_key: id}\nserve: {from: src, sync: [{source: dst, rename: {prefix: live_, map: {src.orders: live_items, backup: "
                + (certain ? "live_orders" : "safe_backup") + "}}}]}\n"));
        if (certain) assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
        else assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
    }

    @Test
    void repeatedRenameIsLocatedBeforeAnEarlierRuleCanBeDiscarded() {
        for (boolean inline : List.of(true, false)) {
            String header = inline
                    ? "version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\nserve:\n  from: src\n  "
                    : "version: tapstate/v1\nkind: serve\nid: reusable\n";
            for (String from : List.of("private-first", "''")) {
                String document = header + "sync: [{source: dst, rename: {replace: {from: " + from
                        + ", to: ''}}, rename: {prefix: live_}}]\n";
                assertThatThrownBy(() -> new DslParser().parse(document))
                        .isInstanceOfSatisfying(DslException.class, error -> {
                            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                            assertThat(error.path()).isEqualTo((inline ? "serve." : "") + "sync[0].rename");
                            assertThat(error.line()).isEqualTo(inline ? 7 : 4);
                            assertThat(error.column()).isEqualTo(document.lines().toList().getLast().lastIndexOf("rename:") + 1);
                            assertThat(error.getMessage()).doesNotContain("private-");
                        });
            }
        }
    }

    @Test
    void unknownReplacementFieldsDoNotExposeSubmittedKeys() {
        String document = replacementPipeline("from: old_, to: '', private-key: private-value");
        assertThatThrownBy(() -> new DslParser().parse(document))
                .isInstanceOfSatisfying(DslException.class, error -> {
                    assertThat(error.code()).isEqualTo(DslError.UNKNOWN_FIELD);
                    assertThat(error.path()).isEqualTo("serve.sync[0].rename.replace");
                    assertThat(error.line()).isEqualTo(7);
                    assertThat(error.column()).isEqualTo(document.lines().toList().getLast().indexOf("private-key") + 1);
                    assertThat(error.args().toString()).doesNotContain("private-");
                    assertThat(error.getMessage()).doesNotContain("private-");
                });
    }

    @Test
    void reusableServeRejectsKnownReplacementConflictsBeforeDiscovery() {
        var strip = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
        var sink = new SyncElement("a", "tgt", null, strip, null);
        for (var tables : List.of(List.of("old_orders", "orders"), List.of("old_"), List.of("old_items"))) {
            var resources = batch(tables, List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new io.tapstate.core.model.ServeResource("shared", null, List.of(sink), null, null, null));
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                    new ServeBlock.Use(null, "shared", new FromClause.Flow(tables.stream()
                            .<FromRef>map(table -> FromRef.literal("src." + table)).toList())), null, null));
            if (tables.contains("old_items")) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(tables.size() == 1 ? DslError.ILLEGAL_VALUE : DslError.COMPOSITION);
                assertThat(error.path()).isEqualTo("serve.sync[0].rename");
            });
        }
    }

    @Test
    void aReusableServeOnlyChecksTheSelectedTables() {
        var strip = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
        var sink = new SyncElement("a", "tgt", null, strip, null);
        var resources = batch(List.of("old_orders", "orders"), List.of(sink), List.of("tgt"));
        resources.removeLast();
        resources.add(new io.tapstate.core.model.ServeResource("shared", null, List.of(sink), null, null, null));
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                new ServeBlock.Use(null, "shared", FromClause.list(FromRef.literal("src.orders"))), null, null));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @Test
    void mixedSelectionsRetainKnownInputs() {
        checkSelectedInputs(false);
    }

    @Test
    void filtersSelectOnlyTheirOwnTables() {
        checkSelectedInputs(true);
    }

    private static void checkSelectedInputs(boolean filter) {
        for (boolean reusable : List.of(true, false)) {
            for (boolean conflict : List.of(false, true)) {
                var rule = new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", ""));
                var sink = new SyncElement("a", "tgt", null, rule, null);
                var resources = batch(List.of("old_orders", "orders"), List.of(sink), List.of("tgt"));
                resources.removeLast();
                var refs = new ArrayList<FromRef>();
                refs.add(FromRef.literal("src.old_orders"));
                if (conflict) refs.add(FromRef.literal("src.orders"));
                if (!filter) {
                    resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                            List.of(TableRef.regex(".*")), null, null));
                    refs.add(FromRef.regex("other.*"));
                }
                var inputs = new FromClause.Flow(refs);
                var step = io.tapstate.core.model.Step.inline("keep", inputs,
                        new io.tapstate.core.model.TransformBody.Filter("after.id > 0"), null);
                var from = filter ? FromClause.list(FromRef.literal("keep")) : inputs;
                if (reusable) resources.add(new io.tapstate.core.model.ServeResource("shared", null, List.of(sink), null, null, null));
                ServeBlock serve = reusable ? new ServeBlock.Use(null, "shared", from)
                        : new ServeBlock.Inline(null, from, List.of(sink), null, null);
                resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                        filter ? List.of(step) : null, null, serve, null, null));
                if (conflict) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                        error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
                else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            }
        }
    }

    @Test
    void qualifiedMappingOnlyAppliesWhenNoPhysicalSiblingOwnsTheName() {
        var rule = new RenameSpec(Map.of("src.old_", "archive"), null, null, null, new RenameSpec.Replacement("old_", ""));
        var sink = new SyncElement("a", "tgt", null, rule, null);
        for (boolean sibling : List.of(false, true)) {
            var tables = sibling ? List.of("old_", "src.old_") : List.of("old_");
            var resources = batch(tables, List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), null, null,
                    new ServeBlock.Inline(null, FromRef.literal("src.old_"), List.of(sink), null, null), null, null));
            if (sibling) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void qualifiedExceptionsFollowBindingsWithoutDroppingAnotherSource() {
        for (var names : List.of(List.of("left", "right"), List.of("right", "left"))) {
            var inputs = names.stream().<FromRef>map(name -> FromRef.literal(name + ".old_")).toList();
            var refs = names.stream().map(name -> SourceRef.of("src", null, null, name)).toList();
            var sink = new SyncElement("a", "tgt", null, new RenameSpec(Map.of("right.old_", "archive"),
                    null, null, null, new RenameSpec.Replacement("old_", "")), null);
            var resources = batch(List.of("old_"), List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, refs, null, null,
                    new ServeBlock.Inline(null, new FromClause.Flow(inputs), List.of(sink), null, null), null, null));
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
            resources.removeLast();
            resources.add(new PipelineResource("p", null, List.of(SourceRef.of("src", null, null, "right")), null, null,
                    new ServeBlock.Inline(null, FromRef.literal("right.old_"), List.of(sink), null, null), null, null));
            assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,true", "true,true", "false,false", "true,false"})
    void validatesPublishedTransformNames(boolean reusable, boolean aggregate) {
        var sink = new SyncElement("a", "tgt", null,
                new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", "")), null,
                io.tapstate.core.model.OnFullLoad.CLEAR);
        var resources = batch(List.of("old_orders", "orders"), List.of(sink), List.of("tgt"));
        resources.removeLast();
        var parser = new DslParser();
        var definition = (io.tapstate.core.model.TransformResource) parser.parse("""
                version: tapstate/v1
                kind: transform
                id: transform_body
                """ + (aggregate ? "type: aggregate\nkey: [id]\nfields: {total: {count: true}}\n"
                        : "type: filter\nexpr: after.id > 0\n"));
        if (reusable) resources.add(definition);
        var from = aggregate ? FromClause.list(FromRef.literal("src.orders"))
                : FromClause.list(FromRef.literal("src.orders"), FromRef.literal("src.old_orders"));
        Step step = reusable ? Step.use("old_", definition.id(), from)
                : Step.inline("old_", from, definition.body(), null);
        var view = new io.tapstate.core.model.ViewBlock.Inline("visible", FromRef.literal("old_"), "id", null,
                null, io.tapstate.core.model.OnFullLoad.CLEAR);
        resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), List.of(step), view,
                new ServeBlock.Inline(null, FromRef.literal("visible"), List.of(sink), null, null), null, null));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                error -> assertThat(error.code()).isEqualTo(aggregate ? DslError.ILLEGAL_VALUE : DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"direct", "inline", "reusable"})
    void unqualifiedSelectionsAndScriptsRetainTheirInputNames(String mode) {
        for (String find : List.of("old_", "other_")) {
            var rule = new RenameSpec(null, null, null, null, new RenameSpec.Replacement(find, ""));
            var sinks = List.of(new SyncElement("sink", "tgt", null, rule, null));
            var resources = batch(List.of(), sinks, List.of("tgt"));
            resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex(".*")), null, null));
            resources.removeLast();
            var prefix = "direct".equals(mode) ? "" : "src.";
            var from = FromClause.list(FromRef.literal(prefix + "old_orders"), FromRef.literal(prefix + "orders"));
            var script = new io.tapstate.core.model.TransformBody.Js("return event;");
            boolean direct = "direct".equals(mode);
            if ("reusable".equals(mode))
                resources.add(new io.tapstate.core.model.TransformResource("js_body", null, script, null));
            Step step = "reusable".equals(mode) ? Step.use("js_step", "js_body", from)
                    : Step.inline("js_step", from, script, null);
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                    direct ? null : List.of(step), null,
                    new ServeBlock.Inline(null, direct ? from : FromClause.list(FromRef.literal("js_step")),
                            sinks, null, null), null, null));
            if ("old_".equals(find)) assertThatThrownBy(() -> Workspace.of(resources)).as(mode)
                    .isInstanceOfSatisfying(DslException.class, e -> assertThat(e.code()).isEqualTo(DslError.COMPOSITION));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void separatePhysicalRoutesPreventAQualifiedMapFromHidingABlankDestination() {
        for (String route : List.of(
                "view: {id: visible, from: src.src.orders, primary_key: id}\n",
                "transforms: [{id: separate, from: src.src.orders, type: filter, expr: 'after.id > 0'}]\n")) {
            var resources = batch(List.of(), List.of(), List.of("tgt"));
            resources.removeLast();
            resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex(".*")), null, null));
            resources.add(new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\n"
                    + route + """
                    serve:
                      from: src.orders
                      sync:
                        - id: sink
                          source: tgt
                          rename:
                            map: {src.orders: archive}
                            replace: {from: orders, to: ''}
                    """));
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
        }
    }

    @Test
    void nestThroughAScriptValidatesThePublishedStepName() {
        for (String find : List.of("old_", "orders")) {
            var resources = batch(List.of("orders"), List.of(), List.of("tgt"));
            resources.removeLast();
            var root = new io.tapstate.core.model.NestRoot("r", List.of("id"), null, null, List.of());
            List<Step> steps = List.of(
                    Step.inline("old_", FromClause.list(FromRef.literal("src.orders")),
                            new TransformBody.Js("return event;"), null),
                    Step.inline("nested", FromClause.aliases(Map.of("r", FromRef.literal("old_"))),
                            new TransformBody.Nest(null, null, null, null, root), null));
            var sink = new SyncElement("sink", "tgt", null,
                    new RenameSpec(null, null, null, null, new RenameSpec.Replacement(find, "")), null);
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src")), steps, null,
                    new ServeBlock.Inline(null, FromRef.literal("nested"), List.of(sink), null, null), null, null));
            if ("old_".equals(find)) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class,
                            error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src, src, true", "src, old_orders, false", "src.old_orders, src, false", "src.old_orders, old_orders, true"})
    void directNestValidatesTheAuthoredAddress(String root, String find, boolean invalid) {
        var resources = batch(List.of("old_orders"), List.of(), List.of("tgt"));
        resources.removeLast();
        // Whole binding references need an open declaration for reference closure.
        resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("old_orders"), TableRef.regex("old_.*")), null, null));
        resources.add(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                transforms:
                  - {id: nested, type: nest, from: {r: %s}, root: {from: r, key: [id], embed: []}}
                serve: {from: nested, sync: [{id: sink, source: tgt, rename: {replace: {from: %s, to: ''}}}]}
                """.formatted(root, find)));
        if (invalid) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
        else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"src", "old_"})
    void aDynamicDirectNestChecksItsKnownBindingNameWithoutInventingPhysicalRows(String find) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/old_.*/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        transforms: [{id: nested, type: nest, from: {r: src}, root: {from: r, key: [id], embed: []}}]
                        serve: {from: nested, sync: [{id: sink, source: dst, rename: {replace: {from: %s, to: ''}}}]}
                        """.formatted(find)));
        if (find.equals("src")) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
            assertThat(error.path()).isEqualTo("serve.sync[0].rename");
            assertThat(error.args()).containsEntry("value", "src").containsEntry("expected", "a non-blank target table name");
        });
        else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void dynamicDirectNestKeepsPlainWritersAndReservesRenamedLandings(boolean reversed) {
        var parser = new DslParser();
        for (String mode : List.of("plain", "safe", "overlap")) {
            String ordinary = reversed ? "{id: second, source: dst}, {id: first, source: dst}"
                    : "{id: first, source: dst}, {id: second, source: dst}";
            String extra = mode.equals("safe") ? "{id: renamed, source: dst, rename: {prefix: live_}}"
                    : "{id: renamed, source: dst, rename: {map: {src: src}, replace: {from: old_, to: ''}}}";
            String syncs = mode.equals("plain") ? ordinary : reversed ? extra + ", " + ordinary : ordinary + ", " + extra;
            var resources = List.of(
                    parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/old_.*/']\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                    parser.parse("""
                            version: tapstate/v1
                            kind: pipeline
                            id: p
                            source: src
                            transforms: [{id: nested, type: nest, from: {r: src}, root: {from: r, key: [id], embed: []}}]
                            serve: {from: nested, sync: [%s]}
                            """.formatted(syncs)));
            if (mode.equals("overlap")) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, error -> {
                        assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                        assertThat(error.path()).startsWith("serve.sync[");
                    });
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void bareDynamicOwnersKeepPlainWritersAndReserveRenamedLandings(boolean reversed) {
        var parser = new DslParser();
        for (boolean overlap : List.of(false, true)) {
            String plain = reversed ? "{id: second, source: dst}, {id: first, source: dst}"
                    : "{id: first, source: dst}, {id: second, source: dst}";
            String renamed = "{id: renamed, source: dst, rename: {map: {orders: orders}, replace: {from: old_, to: ''}}}";
            var resources = List.of(
                    parser.parse("version: tapstate/v1\nkind: source\nid: a\nconnector: mysql\nmode: cdc\ntables: ['/orders|archive/']\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: b\nconnector: mysql\nmode: cdc\ntables: ['/orders|other/']\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                    parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [" + (reversed ? "b, a" : "a, b")
                            + "]\nserve: {from: [orders, b.other], sync: ["
                            + (overlap ? reversed ? renamed + ", " + plain : plain + ", " + renamed : plain) + "]}\n"));
            if (overlap) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                assertThat(error.path()).startsWith("serve.sync[");
            });
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void plainDynamicSyncsRemainCompatibleWithoutDroppingTheirClaims(boolean reversed) {
        var parser = new DslParser();
        for (String third : List.of("none", "safe", "overlap", "mixed", "mixedOverlap", "static")) {
            var resources = new ArrayList<Resource>();
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: "
                    + (third.equals("static") ? "[orders]" : third.startsWith("mixed") ? "[orders, '/extra_.*/']" : "['/.*/']") + "\n"));
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
            String ordinary = reversed ? "{id: second, source: dst}, {id: first, source: dst}"
                    : "{id: first, source: dst}, {id: second, source: dst}";
            boolean overlap = third.equals("overlap") || third.equals("mixedOverlap");
            boolean renamed = third.equals("safe") || overlap;
            String prefix = third.equals("mixedOverlap") ? "extra_" : overlap ? "live_" : "out_";
            String extra = "{id: renamed, source: dst, rename: {prefix: " + prefix + "}}";
            String sync = !renamed ? ordinary : reversed ? extra + ", " + ordinary : ordinary + ", " + extra;
            resources.add(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\nserve: {from: "
                    + (renamed ? "[src.orders, src." + (third.equals("mixedOverlap") ? "extra_" : "live_") + "orders]" : "src.orders") + ", sync: [" + sync + "]}\n"));
            if (overlap || third.equals("static")) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, error -> {
                        assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                        assertThat(error.path()).isEqualTo(third.equals("static") || reversed ? "serve.sync[1]" : "serve.sync[2].rename");
                    });
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void twoOpenSourcesKeepPlainWritersAndReserveThemAgainstRenamedSinks(boolean reverseSources, boolean reverseSinks) {
        var parser = new DslParser();
        for (String mode : List.of("plain", "renamed", "closed")) {
            var resources = new ArrayList<Resource>();
            for (String id : List.of("left", "right")) resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: "
                    + id + "\nconnector: mysql\nmode: cdc\ntables: " + (mode.equals("closed") ? "[orders]" : "['/orders/']") + "\n"));
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
            String plain = reverseSinks ? "{id: second, source: dst}, {id: first, source: dst}"
                    : "{id: first, source: dst}, {id: second, source: dst}";
            String renamed = "{id: renamed, source: dst, rename: {map: {left.orders: orders, right.orders: right_orders}, replace: {from: old_, to: ''}}}";
            String syncs = !mode.equals("renamed") ? plain : reverseSinks ? renamed + ", " + plain : plain + ", " + renamed;
            String sources = reverseSources ? "right, left" : "left, right";
            String inputs = reverseSources ? "right.orders, left.orders" : "left.orders, right.orders";
            resources.add(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [" + sources
                    + "]\nserve: {from: [" + inputs + "], sync: [" + syncs + "]}\n"));
            if (mode.equals("plain")) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                assertThat(error.path()).startsWith("serve.sync[");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"''", "'   '"})
    void literalTablesRejectsBlankMembersAtTheirScalarLocation(String token) {
        var parser = new DslParser();
        for (boolean inline : List.of(true, false)) {
            String header = inline ? "version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\nserve:\n  from: src\n  "
                    : "version: tapstate/v1\nkind: serve\nid: reusable\n";
            String document = header + "sync: [{source: dst, rename: {literalTables: [src.orders, " + token + "]}}]\n";
            assertThatThrownBy(() -> parser.parse(document)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                assertThat(error.path()).isEqualTo((inline ? "serve." : "") + "sync[0].rename.literalTables[1]");
                assertThat(error.line()).isEqualTo(inline ? 7 : 4);
                assertThat(error.column()).isEqualTo(document.lines().toList().getLast().indexOf(token) + 1);
                assertThat(error.args()).containsEntry("value", "blank table name").containsEntry("expected", "a non-blank table name");
                assertThat(error.getMessage()).doesNotContain("src.orders");
            });
        }
        var valid = parser.parse("version: tapstate/v1\nkind: serve\nid: reusable\nsync: [{source: dst, rename: {map: {src.orders: archive}, literalTables: [src.orders]}}]\n");
        var writer = new CanonicalWriter();
        assertThat(writer.write(parser.parse(writer.write(valid)))).isEqualTo(writer.write(valid));
    }

    @Test
    void forwardingNestsShareTheDirectStreamWhileAssemblingNestsKeepTheirOwnIdentity() {
        for (boolean assembling : List.of(false, true)) {
            for (boolean directFirst : List.of(false, true)) {
                var resources = batch(List.of("customers", "items"), List.of(), List.of("tgt"));
                resources.removeLast();
                resources.add(new DslParser().parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        transforms:
                          - id: pass
                            type: nest
                            from: {c: src.customers, i: src.items}
                            root: {from: c, key: [id], embed: %s}
                        serve: {from: %s, sync: [{id: sink, source: tgt, rename: {prefix: live_}}]}
                        """.formatted(assembling ? "[{from: i, on: {id: customer_id}, as: array, path: items, arrayKey: [id]}]" : "[]",
                                directFirst ? "[src.customers, pass]" : "[pass, src.customers]")));
                if (assembling) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                        failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
                else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            }
        }
    }

    @Test
    void aForwardingNestRetainsItsAggregateArrivingStreamIdentity() {
        var resources = batch(List.of("customers"), List.of(), List.of("tgt"));
        resources.removeLast();
        resources.add(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                transforms:
                  - {id: totals, type: aggregate, from: src.customers, key: [id], fields: {count: {count: true}}}
                  - {id: pass, type: nest, from: {r: totals}, root: {from: r, key: [id], embed: []}}
                serve: {from: [totals, pass], sync: [{id: sink, source: tgt, on_full_load: clear, rename: {prefix: live_}}]}
                """));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @Test
    void partialSelectionsMergeExplicitAliasReferencesWithoutInferringUnknownRegexMatches() {
        var sources = List.of(SourceRef.of("right", null, Map.of(), "r"), SourceRef.of("left", null, Map.of(), "l"));
        var join = Step.inline("joined", FromClause.aliases(Map.of("o", FromRef.literal("r.orders"),
                "c", FromRef.literal("l.customers"))), new TransformBody.Join(io.tapstate.core.model.JoinEngine.BUILTIN,
                        "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), null);
        for (String viewed : List.of("orders", "items")) {
            var pipeline = new PipelineResource("p", null, sources, List.of(join),
                    new io.tapstate.core.model.ViewBlock.Inline("separate", FromRef.literal("l." + viewed), "id", null),
                    new ServeBlock.Inline(null, FromRef.literal("joined"), List.of(), null, null), null, null);
            var selected = PipelinePhysicalTables.selectedTables(pipeline,
                    Map.of("r", List.of("orders"), "l", List.of("customers")));
            assertThat(selected.get("l")).containsExactlyInAnyOrder("customers", viewed);
            assertThat(TableRename.qualifiedFact(FromRef.literal("r.orders"), selected.keySet(), selected))
                    .isEqualTo(viewed.equals("orders"));
        }
        var selected = PipelinePhysicalTables.selectedTables(List.of("r", "l"), List.of(
                join.from(), FromClause.list(FromRef.regex("l[.]orders"))),
                Map.of("r", List.of("orders"), "l", List.of("customers")));
        assertThat(selected.get("l")).containsExactly("customers");
        var discovered = PipelinePhysicalTables.selectedTables(List.of("r", "l"), List.of(
                join.from(), FromClause.list(FromRef.regex("l[.]orders"))),
                Map.of("r", List.of("orders"), "l", List.of("customers", "orders", "ignored")));
        assertThat(discovered.get("l")).containsExactlyInAnyOrder("customers", "orders");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aJoinAndItsDirectFactShareOneReservationAssignment(boolean reversed) {
        var parser = new DslParser();
        for (String selector : List.of("/orders|right[.]orders/", "/right[.]orders/", "/orders/", "/history/")) {
            var resources = List.of(
                    parser.parse("version: tapstate/v1\nkind: source\nid: right\nconnector: mysql\nmode: cdc\ntables: [orders, customers]\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: left\nconnector: mysql\nmode: cdc\ntables: ['" + selector + "']\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                    parser.parse("""
                            version: tapstate/v1
                            kind: pipeline
                            id: p
                            source: [right, left]
                            transforms:
                              - {id: joined, type: join, from: {o: right.orders, c: right.customers}, engine: builtin,
                                 sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                            view: {id: separate, from: left, primary_key: id}
                            serve: {from: [%s], sync: [{id: sink, source: dst,
                              rename: {map: {right.orders: archive}, replace: {from: old_, to: ''}}}]}
                            """.formatted(reversed ? "joined, right.orders" : "right.orders, joined")));
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                assertThat(error.path()).isEqualTo("serve.sync[0].rename");
            });
            var pipeline = (PipelineResource) resources.getLast();
            var serve = (ServeBlock.Inline) pipeline.serve();
            var legacy = new ArrayList<Resource>(resources);
            legacy.set(legacy.size() - 1, new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(),
                    pipeline.transforms(), pipeline.view(), new ServeBlock.Inline(serve.id(), serve.from(),
                            List.of(new SyncElement("sink", "dst", null,
                                    rename(Map.of("right.orders", "archive"), null, null, null), null)),
                            serve.query(), serve.push()), pipeline.settings(), pipeline.experimental()));
            assertThatCode(() -> Workspace.of(legacy)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"literal", "shared", "blocked", "viable"})
    void onlyAppliedOverridesAllowLegacySharingAndAllJoinCandidatesMustBeChecked(String mode) {
        var parser = new DslParser();
        for (boolean reversed : List.of(false, true)) {
            boolean dynamic = mode.equals("blocked") || mode.equals("viable");
            var resources = new ArrayList<Resource>();
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: right\nconnector: mysql\nmode: cdc\ntables: [orders, customers, items, backup]\n"));
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: left\nconnector: mysql\nmode: cdc\ntables: ["
                    + (dynamic ? "'/ord.*/'" : "orders") + "]\n"));
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
            String inputs = dynamic ? "right.items, right.backup" : "right.items";
            String rule = dynamic ? "replace: {from: right.orders, to: summary}, map: {items: orders, backup: "
                    + (mode.equals("blocked") ? "summary" : "other") + "}"
                    : "prefix: live_, map: {right.orders: live_right.orders, items: live_right.orders}"
                            + (mode.equals("literal") ? ", literalTables: [right.orders]" : "");
            resources.add(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [right, left]
                    transforms:
                      - {id: shaped, type: join, from: {o: right.orders, c: %s}, engine: builtin,
                         sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                    %s
                    serve: {from: [%s], sync: [{id: sink, source: dst, rename: {%s}}]}
                    """.formatted(dynamic ? "right.customers" : "left.orders",
                            dynamic ? "view: {id: separate, from: left, primary_key: id}" : "",
                            reversed ? inputs + ", shaped" : "shaped, " + inputs, rule)));
            if (mode.equals("shared") || mode.equals("viable"))
                assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).as(mode).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @Test
    void possibleRegexSiblingsDoNotBecomeConfirmedJoinQualifications() {
        for (String from : List.of("right.orders", "orders")) {
            for (String leftSelector : List.of("/ord.*/", "/hist.*/")) {
                var resources = batch(List.of("unused"), List.of(), List.of("tgt"));
                resources.removeLast();
                resources.removeFirst();
                resources.add(new SourceResource("right", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                        List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null));
                resources.add(new DslParser().parse("version: tapstate/v1\nkind: source\nid: left\nconnector: mysql\nmode: cdc\ntables: ['"
                        + leftSelector + "']\n"));
                var pipeline = (PipelineResource) new DslParser().parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [right, left]
                        transforms:
                          - {id: shaped, type: join, from: {o: right.orders, c: right.customers}, engine: builtin,
                             sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                        view: {id: separate, from: '/left[.](ord|hist).*/', primary_key: id}
                        serve: {from: shaped, sync: [{id: sink, source: tgt, rename: {replace: {from: '%s', to: ''}}}]}
                        """.formatted(from));
                resources.add(pipeline);
                boolean definitelyBlank = leftSelector.equals("/hist.*/") && from.equals("orders");
                if (definitelyBlank) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                        failure -> assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
                else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
                if (!leftSelector.equals("/ord.*/")) continue;
                for (String discovered : List.of("orders", "order_history")) {
                    var selected = PipelinePhysicalTables.selectedTables(pipeline, Map.of(
                            "right", List.of("orders", "customers"), "left", List.of(discovered)));
                    boolean qualified = TableRename.qualifiedFact(FromRef.literal("right.orders"), selected.keySet(), selected);
                    assertThat(qualified).isEqualTo(discovered.equals("orders"));
                    var rule = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst().rename();
                    assertThat(TableRename.apply(qualified ? "right.orders" : "orders", rule))
                            .isEqualTo(discovered.equals("orders") ? from.equals("right.orders") ? "" : "right."
                                    : from.equals("right.orders") ? "orders" : "");
                }
            }
        }
    }

    @Test
    void aSeparateViewQualifiesTheJoinFactOnlyWhenItSelectsTheRepeatedTable() {
        for (String viewed : List.of("orders", "items")) {
            var resources = batch(List.of("orders", "customers"), List.of(), List.of("tgt"));
            resources.removeLast();
            resources.add(new SourceResource("other", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.literal("orders"), TableRef.literal("items")), null, null));
            resources.add(new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [src, other]
                    transforms:
                      - {id: shaped, type: join, from: {o: src.orders, c: src.customers}, engine: builtin,
                         sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                    view: {id: separate, from: other.%s, primary_key: id}
                    serve: {from: shaped, sync: [{id: sink, source: tgt, rename: {replace: {from: src.orders, to: ''}}}]}
                    """.formatted(viewed)));
            if (viewed.equals("orders")) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, error -> assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void aDirectTableAndItsJoinOutputCannotMergeByAReplacementRule() {
        for (boolean union : List.of(false, true)) {
            var resources = batch(List.of("old_orders", "items"), List.of(), List.of("tgt"));
            resources.removeLast();
            resources.add(new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [src]
                    transforms:
                      - {id: assembled, type: join, from: {o: src.old_orders, i: src.items}, engine: builtin,
                         sql: 'SELECT o.id FROM o LEFT JOIN i ON o.id = i.order_id'}
                    %sserve: {from: %s, sync: [{id: sink, source: tgt, rename: {replace: {from: old_, to: ''}}}]}
                    """.formatted(union ? "  - {id: combined, type: union, from: [src.old_orders, assembled]}\n" : "",
                            union ? "combined" : "[src.old_orders, assembled]")));
            if (union) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @Test
    void qualifiedJoinReplacementUsesThePublishedFactName() {
        for (String replacement : List.of("summary", "")) {
            var resources = batch(List.of("orders"), List.of(), List.of("tgt"));
            resources.removeLast();
            resources.add(new SourceResource("other", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.literal("orders")), null, null));
            resources.add(new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [src, other]
                    transforms:
                      - id: shaped
                        type: join
                        from: {o: other.orders, c: src.orders}
                        engine: builtin
                        sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                    serve:
                      from: shaped
                      sync: [{id: sink, source: tgt, rename: {replace: {from: other.orders, to: '%s'}}}]
                    """.formatted(replacement)));
            if (replacement.isEmpty()) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, e -> assertThat(e.code()).isEqualTo(DslError.ILLEGAL_VALUE));
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @Test
    void knownNamesFromDifferentDynamicSourcesStillHaveDeterministicDestinations() {
        for (var name : List.of("old_orders", "old_")) {
            var sink = new SyncElement("sink", "tgt", null, new RenameSpec(null, null, null, null,
                    new RenameSpec.Replacement("old_", "")), null);
            var resources = batch(List.of(), List.of(sink), List.of("tgt"));
            resources.removeLast();
            resources.set(0, new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex("old_.*")), null, null));
            resources.add(new SourceResource("second", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex("orders")), null, null));
            resources.add(new PipelineResource("p", null, List.of(SourceRef.bare("src"), SourceRef.bare("second")),
                    null, null, new ServeBlock.Inline(null, FromClause.list(FromRef.literal(name),
                            FromRef.literal("orders")), List.of(sink), null, null), null, null));
            assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, failure ->
                    assertThat(failure.code()).isEqualTo(name.equals("old_") ? DslError.ILLEGAL_VALUE : DslError.COMPOSITION));
        }
    }

    @Test
    void inactiveRulesKeepTheUnrenamedSharedPhysicalName() {
        for (String yaml : List.of("", ", rename: {}", ", rename: {prefix: ''}", ", rename: {prefix: x}")) {
            var parser = new DslParser();
            var pipeline = parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [src, second]
                    serve:
                      from: [src.orders, second.orders]
                      sync: [{id: sink, source: tgt%s}]
                    """.formatted(yaml));
            var resources = batch(List.of("orders"), List.of(), List.of("tgt"));
            resources.removeLast();
            resources.add(new SourceResource("second", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.literal("orders")), null, null));
            resources.add(parser.parse(new CanonicalWriter().write(pipeline)));
            if (yaml.contains("prefix: x")) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, e -> assertThat(e.code()).isEqualTo(DslError.COMPOSITION));
            else assertThatCode(() -> Workspace.of(resources)).as(yaml).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src,false", "other,false", "src,true", "other,true"})
    void onlyReachableBindingsCanOwnAggregates(String owner, boolean regex) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/ord.*/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/items/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [src, other]
                        transforms: [{id: old_, type: aggregate, from: %s, key: [id], fields: {total: {count: true}}}]
                        view: {id: managed, from: other.items, primary_key: id}
                        serve:
                          from: old_
                          sync: [{id: sink, source: dst, on_full_load: clear, rename: {map: {%s.old_: archive}, replace: {from: old_, to: ''}}}]
                        """.formatted(regex ? "/^src$/" : "src", owner)));
        if (owner.equals("src")) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
    }

    @Test
    void exactAggregateCannotGainAnotherMatchingStream() {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, archive, '/ord.*/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        transforms: [{id: totals, type: aggregate, from: /^orders$/, key: [id], fields: {total: {count: true}}}]
                        serve:
                          from: [totals, src.archive]
                          sync: [{id: sink, source: dst, on_full_load: clear, rename: {map: {src.totals: archive}, replace: {from: old_, to: ''}}}]
                        """));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"second, src.backup", "src.backup, second"})
    void chainedNestRetainsRootOwnership(String terminals) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items, backup]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        transforms:
                          - id: first
                            type: nest
                            from: {r: src.orders, c: src.items}
                            root: {from: r, key: [id], embed: [{from: c, on: {id: id}, as: array, path: children}]}
                          - {id: second, type: nest, from: {prev: first}, root: {from: prev, key: [id]}}
                        serve:
                          from: [%s]
                          sync: [{id: sink, source: dst, rename: {map: {src.first: archive, backup: archive}, replace: {from: old_, to: ''}}}]
                        """.formatted(terminals)));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void plainAggregateSharingDefersOpenSelection(boolean reverse) {
        var parser = new DslParser();
        var source = parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/.*/']\n");
        var sink = parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n");
        for (boolean overlap : List.of(false, true)) {
            var pipeline = parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: src
                    transforms:
                      - {id: merged, type: union, from: [src.orders, src.items]}
                      - {id: totals, type: aggregate, from: merged, key: [id], fields: {total: {count: true}}}
                    serve:
                      from: totals
                      sync:
                        - {id: %s, source: dst, on_full_load: clear}
                        - {id: %s, source: dst, on_full_load: clear}
                    """.formatted(reverse ? "two" : "one", reverse ? "one" : "two")
                    + (overlap ? "    - {id: third, source: dst, on_full_load: clear, rename: {map: {totals: totals}}}\n" : ""));
            var resources = List.of(source, sink, pipeline);
            if (!overlap) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                    failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"direct", "mapped", "dynamic"})
    void multiStreamAggregateCannotUseAQualifiedException(String route) {
        boolean mapped = route.equals("mapped");
        boolean dynamic = route.equals("dynamic");
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, %s]\n".formatted(dynamic ? "/items/" : "items")),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        transforms:
                          %s- {id: merged, type: union, from: [%s, src.items]}
                          - {id: old_, type: aggregate, from: %s, key: [id], fields: {total: {count: true}}}
                        serve:
                          from: %s
                          sync:
                            - source: dst
                              on_full_load: clear
                              rename: {map: {src.old_: archive}, replace: {from: old_, to: ''}}
                        """.formatted(mapped ? "- {id: priced, type: map, from: src.orders, fields: {tag: checked}}\n  " : "",
                                mapped ? "priced" : "src.orders", dynamic ? "src" : "merged",
                                dynamic ? "[old_, src.items]" : "old_")));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aggregateOutputUsesTheBindingOfItsOnlyInput(boolean regex) {
        var rule = new RenameSpec(Map.of("src.old_", "archive"), null, null, null, new RenameSpec.Replacement("old_", ""));
        var sinks = List.of(new SyncElement("sink", "tgt", null, rule, null, io.tapstate.core.model.OnFullLoad.CLEAR));
        var resources = batch(List.of("orders"), sinks, List.of("tgt"));
        resources.removeLast();
        var aggregate = (io.tapstate.core.model.TransformResource) new DslParser().parse("""
                version: tapstate/v1
                kind: transform
                id: aggregate_body
                type: aggregate
                key: [id]
                fields: {total: {count: true}}
                """);
        Step step = Step.inline("old_", FromClause.list(regex ? FromRef.regex("orders") : FromRef.literal("src.orders")), aggregate.body(), null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src")), List.of(step), null,
                new ServeBlock.Inline(null, FromRef.literal("old_"), sinks, null, null), null, null);
        resources.add(new DslParser().parse(new CanonicalWriter().write(pipeline)));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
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
        String yaml = """
                version: tapstate/v1
                kind: pipeline
                id: mirror
                source: src
                serve:
                  from: [src.tmp_orders]
                  sync:
                    - source: dst
                      rename:
                        replace: %s
                """;
        var pipeline = (PipelineResource) parser.parse(yaml.formatted("{from: tmp_, to: ''}"));
        var rule = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst().rename();
        assertThat(rule.replace().from()).isEqualTo("tmp_");
        assertThat(rule.replace().to()).isEmpty();
        String canonical = writer.write(pipeline);
        assertThat(writer.write(parser.parse(canonical))).isEqualTo(canonical);
        assertThat(canonical).contains("replace:", "from: tmp_", "to: \"\"");
        for (String invalid : List.of("{from: '', to: y}", "{to: y}", "{from: x}",
                "{from: x, to: y, regex: true}", "[x, y]")) {
            assertThatThrownBy(() -> parser.parse(yaml.formatted(invalid)))
                    .isInstanceOfSatisfying(DslException.class,
                            error -> assertThat(error.path()).contains("rename.replace"));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,parse", "true,parse", "false,declared", "true,declared", "false,migration", "true,migration"})
    void duplicatePipelineServeCannotHideAnEarlierRule(boolean invalidFirst, String entry) {
        var parser = new DslParser();
        String first = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                serve:
                  from: src
                  sync: [{source: dst, rename: {replace: {from: %s, to: private-target}}}]
                """.formatted(invalidFirst ? "''" : "private-first");
        String document = first + "serve: {from: src, sync: [{source: dst}]}\n";
        Runnable read = switch (entry) {
            case "declared" -> () -> parser.parseWithDeclaredFields(document);
            case "migration" -> () -> parser.parseDropping(document, java.util.Set.of());
            default -> () -> parser.parse(document);
        };
        assertThatThrownBy(read::run).isInstanceOfSatisfying(DslException.class, error -> {
            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
            assertThat(error.path()).isEqualTo("serve");
            assertThat(error.line()).isEqualTo(8);
            assertThat(error.column()).isEqualTo(1);
            assertThat(error.args()).containsEntry("value", "duplicate key")
                    .containsEntry("expected", "one occurrence per key");
            assertThat(error.getMessage()).doesNotContain("private-");
        });
        if (!invalidFirst) assertThatCode(() -> parser.parse(first)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"source", "transforms", "view"})
    void pipelineParentKeysAreUniqueBeforeTheirChildrenAreRead(String field) {
        String header = "version: tapstate/v1\nkind: pipeline\nid: p\n" + (field.equals("source") ? "" : "source: src\n");
        String values = switch (field) {
            case "source" -> "source: private-first\nsource: src\n";
            case "view" -> "view: {id: private-first, from: src.orders}\nview: {id: visible, from: src.orders, primary_key: id}\n";
            default -> "transforms: [{id: private-first, type: filter, expr: ''}]\ntransforms: []\n";
        };
        String document = header + values;
        assertThatThrownBy(() -> new DslParser().parse(document)).isInstanceOfSatisfying(DslException.class, error -> {
            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
            assertThat(error.path()).isEqualTo(field);
            assertThat(error.line()).isEqualTo(field.equals("source") ? 5 : 6);
            assertThat(error.column()).isEqualTo(1);
            assertThat(error.getMessage()).doesNotContain("private-");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void duplicateSyncListsCannotHideAnEarlierRule(boolean inline) {
        var parser = new DslParser();
        String header = inline
                ? "version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\nserve:\n  from: src\n"
                : "version: tapstate/v1\nkind: serve\nid: reusable\n";
        String indent = inline ? "  " : "";
        for (String from : List.of("''", "private-first")) {
            String document = header + indent + "sync: [{source: dst, rename: {replace: {from: " + from + ", to: private-target}}}]\n"
                    + indent + "sync: [{source: dst}]\n";
            assertThatThrownBy(() -> parser.parse(document)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                assertThat(error.path()).isEqualTo(inline ? "serve.sync" : "sync");
                assertThat(error.line()).isEqualTo(inline ? 8 : 5);
                assertThat(error.column()).isEqualTo(inline ? 3 : 1);
                assertThat(error.args()).containsEntry("value", "duplicate key")
                        .containsEntry("expected", "one occurrence per key");
                assertThat(error.getMessage()).doesNotContain("private-");
            });
        }
        String valid = header + indent + "sync: [{source: dst, rename: {replace: {from: old_, to: next_}}}]\n";
        assertThatCode(() -> parser.parse(valid)).doesNotThrowAnyException();
    }

    @Test
    void duplicateReplacementObjectsCannotHideTheFirstRuleInEitherServeForm() {
        var parser = new DslParser();
        for (boolean inline : List.of(true, false)) {
            String header = inline
                    ? "version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\nserve:\n  from: src\n  "
                    : "version: tapstate/v1\nkind: serve\nid: reusable\n";
            for (String first : List.of("private-first", "''")) {
                String document = header + "sync: [{source: dst, rename: {replace: {from: " + first
                        + ", to: ''}, replace: {from: private-second, to: ''}}}]\n";
                assertThatThrownBy(() -> parser.parse(document))
                        .isInstanceOfSatisfying(DslException.class, error -> {
                            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                            assertThat(error.path()).isEqualTo((inline ? "serve." : "") + "sync[0].rename.replace");
                            assertThat(error.line()).isEqualTo(inline ? 7 : 4);
                            assertThat(error.column()).isEqualTo(document.lines().toList().getLast().lastIndexOf("replace:") + 1);
                            assertThat(error.getMessage()).doesNotContain("private-");
                        });
            }
        }
    }

    @Test
    void replacementRejectsTheSecondOccurrenceOfEachOperandAtItsLocation() {
        var parser = new DslParser();
        for (String field : List.of("from", "to")) {
            String document = replacementPipeline("from: old_, to: next_, " + field + ": private-value");
            int duplicateColumn = document.lines().toList().get(6).lastIndexOf(field + ":") + 1;
            assertThatThrownBy(() -> parser.parse(document))
                    .isInstanceOfSatisfying(DslException.class, error -> {
                        assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                        assertThat(error.path()).isEqualTo("serve.sync[0].rename.replace." + field);
                        assertThat(error.line()).isEqualTo(7);
                        assertThat(error.column()).isEqualTo(duplicateColumn);
                        assertThat(error.getMessage()).doesNotContain("private-value");
                    });
        }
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

    @Test
    void replacementReportsThePositionOfAComplexKey() {
        assertThatThrownBy(() -> new DslParser().parse(replacementPipeline("[from]: old_, to: ''")))
                .isInstanceOfSatisfying(DslException.class, error -> {
                    assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                    assertThat(error.path()).isEqualTo("serve.sync[0].rename.replace");
                    assertThat(error.line()).isEqualTo(7);
                    assertThat(error.column()).isPositive();
                });
    }

    private static String replacementPipeline(String operands) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: mirror
                source: src
                serve:
                  from: src
                  sync: [{source: dst, rename: {replace: {%s}}}]
                """.formatted(operands);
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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aPossibleAliasCannotShareWithAnUnselectedUnionInput(boolean conflict) {
        var parser = new DslParser();
        var batch = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: ['/src[.]orders/', "
                        + (conflict ? "orders" : "other_orders") + "]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [src, other]
                        transforms:
                          - {id: merged, type: union, from: [src.orders, src.items]}
                        view: {id: separate, from: other, primary_key: id}
                        serve: {from: merged, sync: [{source: dst, rename: {map: {src.orders: orders}}}]}
                        """));
        if (!conflict) assertThatCode(() -> Workspace.of(batch)).doesNotThrowAnyException();
        else assertThatThrownBy(() -> Workspace.of(batch)).isInstanceOfSatisfying(DslException.class,
                failure -> assertThat(failure.code()).isEqualTo(DslError.COMPOSITION));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "src,false,true", "src,true,true", "/old_.*/,false,true", "/old_.*/,true,true",
            "src,false,false", "src,true,false", "/old_.*/,false,false", "/old_.*/,true,false"})
    void requiredDynamicInputsParticipateInWholeBindingAndRegexRenameChecks(String served, boolean collision, boolean qualified) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/.*/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        transforms: [{id: separate, from: src.old_orders, type: filter, expr: 'after.id > 0'}]
                        view: {id: visible, from: %s, primary_key: id}
                        serve: {from: %s, sync: [{source: dst, rename: {%s}}]}
                        """.formatted((qualified ? "src." : "") + (collision ? "old_items" : "old_"), served,
                                collision ? "replace: {from: old_, to: ''}, map: {old_items: orders}"
                                        : "replace: {from: old_, to: ''}")));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
            assertThat(error.code()).isEqualTo(collision ? DslError.COMPOSITION : DslError.ILLEGAL_VALUE);
            assertThat(error.path()).isEqualTo("serve.sync[0].rename");
            if (!collision) assertThat(error.args()).containsEntry("value", "old_")
                    .containsEntry("expected", "a non-blank target table name");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"step", "view", "binding", "peer", "ambiguous"})
    void bareRequiredNamesRespectProducerIdentityAndSourceScope(String mode) {
        var parser = new DslParser();
        var resources = new ArrayList<Resource>();
        resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['"
                + (mode.equals("peer") ? "/customers/" : "/old_.*/") + "']\n"));
        resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: peer\nconnector: mysql\nmode: cdc\ntables: ['/old_.*/']\n"));
        resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"));
        String graph = switch (mode) {
            case "step" -> "transforms: [{id: old_, type: filter, from: src.old_orders, expr: 'after.id > 0'}]\nview: {id: visible, from: old_, primary_key: id}\n";
            case "view" -> "view: {id: old_, from: src.old_orders, primary_key: id}\ntransforms: [{id: forwarded, type: filter, from: old_, expr: 'after.id > 0'}]\n";
            case "binding" -> "view: {id: visible, from: old_, primary_key: id}\n";
            default -> "view: {id: visible, from: old_, primary_key: id}\n";
        };
        resources.add(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: "
                + (mode.equals("binding") ? "[{id: src, as: old_}]" : mode.equals("peer") || mode.equals("ambiguous") ? "[src, peer]" : "src")
                + "\n" + graph + "serve: {from: " + (mode.equals("binding") ? "old_" : "src")
                + ", sync: [{source: dst, rename: {replace: {from: old_, to: ''}}}]}\n"));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void requiredBareDynamicInputsKeepAllFeasibleOwnerAssignments(boolean reversed, boolean serveBoth) {
        var parser = new DslParser();
        for (boolean qualifiedOverride : List.of(false, true)) {
            var resources = List.of(
                    parser.parse("version: tapstate/v1\nkind: source\nid: a\nconnector: mysql\nmode: cdc\ntables: ['/old_.*/']\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: b\nconnector: mysql\nmode: cdc\ntables: ['/old_.*/']\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                    parser.parse("""
                            version: tapstate/v1
                            kind: pipeline
                            id: p
                            source: [%s]
                            view: {id: separate, from: old_, primary_key: id}
                            serve: {from: %s, sync: [{source: dst, rename: {%sreplace: {from: old_, to: ''}}}]}
                            """.formatted(reversed ? "b, a" : "a, b", serveBoth ? reversed ? "[b, a]" : "[a, b]" : "a",
                                    qualifiedOverride ? "map: {a.old_: archive}, " : "")));
            if (serveBoth && !qualifiedOverride) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, error -> {
                        assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                        assertThat(error.path()).isEqualTo("serve.sync[0].rename");
                        assertThat(error.args()).containsEntry("value", "old_")
                                .containsEntry("expected", "a non-blank target table name");
                    });
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void ambiguousRequirementsUseOneOwnerAcrossSyncsAndRespectExistingDestinations(boolean reversed) {
        var parser = new DslParser();
        for (String mode : List.of("safe", "inconsistent", "collision")) {
            boolean collision = mode.equals("collision");
            var resources = new ArrayList<Resource>();
            for (String id : List.of("a", "b")) resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mysql\nmode: cdc\ntables: ['/old_.*|orders/']\n"));
            for (String id : List.of("dst", "second")) resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: mongodb\n"));
            String first = "{source: dst, rename: {map: {a.old_: archive}, replace: {from: old_, to: ''}}}";
            String second = "{source: second, rename: {map: {b.old_: archive}, replace: {from: old_, to: ''}}}";
            String syncs = mode.equals("inconsistent") ? reversed ? second + ", " + first : first + ", " + second : first;
            if (collision) syncs = "{source: dst, rename: {map: {old_items: orders}, replace: {from: old_, to: ''}}}";
            resources.add(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [%s]
                    %s
                    view: {id: separate, from: %s, primary_key: id}
                    serve: {from: [a, b], sync: [%s]}
                    """.formatted(reversed ? "b, a" : "a, b",
                            collision ? "transforms: [{id: known, type: filter, from: a.orders, expr: 'after.id > 0'}]" : "",
                            collision ? "old_items" : "old_", syncs)));
            if (mode.equals("safe")) assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
            else assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).isEqualTo(collision ? DslError.COMPOSITION : DslError.ILLEGAL_VALUE);
                assertThat(error.path()).startsWith("serve.sync[").endsWith(".rename");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"src", "/old_.*/"})
    void unknownDynamicReplacementRemainsADiscoveryCheck(String served) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/.*/']\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        serve: {from: %s, sync: [{source: dst, rename: {replace: {from: old_, to: ''}}}]}
                        """.formatted(served)));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aPlainUnionIgnoresAnUnselectedDuplicateDeclaration(boolean mapped) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: [orders, customers]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [src, other]
                        transforms: [{id: merged, type: union, from: [src.orders, src.items]}]
                        view: {id: separate, from: other.customers, primary_key: id}
                        serve: {from: merged, sync: [{source: dst%s}]}
                        """.formatted(mapped ? ", rename: {map: {orders: combined, items: combined}}" : "")));
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"other.orders", "other", "'/other[.]orders/'", "distinct"})
    void mappedUnionReservesDuplicateNamesReadByOtherRoutesAndDistinctDeclarations(String route) {
        var parser = new DslParser();
        var resources = List.of(
                parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: [orders, customers"
                        + (route.equals("distinct") ? ", combined" : route.equals("other") ? ", '/orders/'" : "") + "]\n"),
                parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: [src, other]
                        transforms: [{id: merged, type: union, from: [src.orders, src.items]}]
                        view: {id: separate, from: %s, primary_key: id}
                        serve: {from: merged, sync: [{source: dst, rename: {map: {orders: combined, items: combined}}}]}
                        """.formatted(route.equals("distinct") ? "other.customers" : route)));
        assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
            assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
            assertThat(error.path()).isEqualTo("serve.sync[0].rename");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"literal", "regex", "open", "empty"})
    void unionReservationsIncludePhysicalInputsEstablishedByIndependentRoutes(String selection) {
        var parser = new DslParser();
        String tables = switch (selection) {
            case "literal" -> "[orders, customers]";
            case "regex" -> "['/orders/', '/customers/']";
            case "open" -> "['/.*/']";
            default -> "[]";
        };
        for (boolean overlap : List.of(true, false)) {
            var resources = List.of(
                    parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: [orders, items]\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\ntables: " + tables + "\n"),
                    parser.parse("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\n"),
                    parser.parse("""
                            version: tapstate/v1
                            kind: pipeline
                            id: p
                            source: [src, other]
                            transforms: [{id: merged, type: union, from: [src.orders, src.items]}]
                            view: {id: separate, from: other.%s, primary_key: id}
                            serve: {from: merged, sync: [{source: dst, rename: {map: {orders: combined, items: combined}}}]}
                            """.formatted(overlap ? "orders" : "customers")));
            if (selection.equals("empty")) assertThatThrownBy(() -> Workspace.of(resources))
                    .isInstanceOfSatisfying(DslException.class, error -> {
                        assertThat(error.code()).isEqualTo(DslError.MISSING_REFERENCE);
                        assertThat(error.path()).isEqualTo("view.from");
                    });
            else if (overlap) assertThatThrownBy(() -> Workspace.of(resources)).isInstanceOfSatisfying(DslException.class, error -> {
                assertThat(error.code()).as(error.getMessage()).isEqualTo(DslError.COMPOSITION);
                assertThat(error.path()).isEqualTo("serve.sync[0].rename");
            });
            else assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();
        }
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
