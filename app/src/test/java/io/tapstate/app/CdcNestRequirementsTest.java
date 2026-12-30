package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence.Decision;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import java.util.List;
import java.util.Map;
import java.util.function.BiPredicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class CdcNestRequirementsTest {
    @Test
    void trackedColumnsComeFromTheCompiledInboundIncludingElementIdentity() {
        var fixture = nested(true, false);
        var required = compile(fixture, false, (stream, columns) -> true);
        var tracked = required.stream().filter(row -> row.reason() == CdcNestRequirements.Reason.TRACKED_KEYS).toList();
        assertThat(tracked).hasSize(1);
        var row = tracked.getFirst();
        var vertex = fixture.topology().assembler();
        var edge = vertex.inbound().stream().filter(input -> input.alias().equals("child") && !input.carriesDepartures())
                .findFirst().orElseThrow();
        assertThat(row.columns()).containsExactlyElementsOf(vertex.trackedColumns(edge));
        assertThat(row.columns()).contains("parent_id", "child_id");
        assertThat(row.alias()).isEqualTo("child");
        assertThat(row.subject().stream()).isEqualTo("actual.children");
        assertThat(row.subject().event()).isEqualTo(Op.UPDATE);
        assertThat(decision(row, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
        assertThat(decision(row, BeforeImage.PARTIAL)).isEqualTo(Decision.WARN);
        assertThat(decision(row, BeforeImage.FULL)).isEqualTo(Decision.PASS);
    }

    @Test
    void fullImagesWithUnprovenRequiredColumnsRetainTheSparseRowWarning() {
        var required = compile(nested(true, false), false, (stream, columns) -> false);
        assertThat(required).singleElement().satisfies(row -> {
            assertThat(row.subject().pathEvidence()).isEqualTo(PathEvidence.SPARSE_UNPROVEN);
            assertThat(decision(row, BeforeImage.FULL)).isEqualTo(Decision.WARN);
            assertThat(decision(row, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
        });
    }

    @Test
    void rootOutputHistoryIsIndependentOfStructuralTrackingAndRequiresAnExplicitCallerFact() {
        var fixture = nested(false, false);
        assertThat(compile(fixture, false, (stream, columns) -> true)).isEmpty();
        assertThat(compile(fixture, true, (stream, columns) -> true)).singleElement().satisfies(row -> {
            assertThat(row.reason()).isEqualTo(CdcNestRequirements.Reason.ROOT_OUTPUT_HISTORY);
            assertThat(row.alias()).isEqualTo("root");
            assertThat(row.columns()).containsExactlyElementsOf(fixture.topology().assembler().partitionKey());
            assertThat(row.subject().stream()).isEqualTo("actual.parents");
            assertThat(row.subject().event()).isEqualTo(Op.UPDATE);
        });
    }

    @Test
    void referenceRegistrationStillNeedsOldRootColumnsWhenRootTrackingIsDisabled() {
        var fixture = referenced();
        assertThat(compile(fixture, false, (stream, columns) -> false)).singleElement().satisfies(row -> {
            var lookup = fixture.topology().lookups().getFirst();
            assertThat(row.reason()).isEqualTo(CdcNestRequirements.Reason.REFERENCE_REGISTRATION);
            assertThat(row.alias()).isEqualTo(lookup.referrerAlias());
            assertThat(row.columns()).containsAll(lookup.referrerIdentity()).containsAll(lookup.referenceFields());
            assertThat(row.subject().stream()).isEqualTo("actual.parents");
            assertThat(row.subject().event()).isEqualTo(Op.UPDATE);
            assertThat(decision(row, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
            assertThat(decision(row, BeforeImage.PARTIAL)).isEqualTo(Decision.WARN);
            assertThat(decision(row, BeforeImage.FULL)).isEqualTo(Decision.WARN);
        });
    }

    @Test
    void aStaticRenameBindsTrackedNestKeysToTheActualSourceColumns() {
        var base = nested(true, false);
        var rename = Step.inline("renamed", FromClause.list(FromRef.literal("children")),
                new TransformBody.MapProjection(Map.of("child_id", new FieldRule.Rename("original_id"),
                        "parent_id", new FieldRule.Rename("original_parent"))), null);
        var aliases = FromClause.aliases(Map.of("root", FromRef.literal("parents"), "child", FromRef.literal("renamed")));
        var step = Step.inline("assemble", aliases, base.step().body(), null);
        var required = CdcNestRequirements.compile(step, base.topology(), List.of(rename, step), reference -> {
            String name = ((FromRef.Literal) reference).ref();
            return List.of(name.equals("parents") ? "actual.parents" : name.equals("children") ? "actual.children" : name);
        }, false, (stream, columns) -> stream.equals("actual.children")
                && columns.containsAll(List.of("original_id", "original_parent")));
        assertThat(required).singleElement().satisfies(row -> {
            assertThat(row.subject().stream()).isEqualTo("actual.children");
            assertThat(row.columns()).containsExactlyInAnyOrder("original_id", "original_parent");
            assertThat(decision(row, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
            assertThat(decision(row, BeforeImage.FULL)).isEqualTo(Decision.PASS);
        });
    }

    @Test
    void anOpaqueAliasAncestryCannotTurnSourceEvidenceIntoAProvenNestConflict() {
        var base = nested(true, false);
        var opaque = Step.inline("rewrite", FromClause.list(FromRef.literal("children")),
                new TransformBody.Js("return event;"), null);
        var aliases = FromClause.aliases(Map.of("root", FromRef.literal("parents"), "child", FromRef.literal("rewrite")));
        var step = Step.inline("assemble", aliases, base.step().body(), null);
        var required = CdcNestRequirements.compile(step, base.topology(), List.of(opaque, step), reference -> {
            String name = ((FromRef.Literal) reference).ref();
            return List.of(name.equals("parents") ? "actual.parents" : name.equals("children") ? "actual.children" : name);
        }, false, (stream, columns) -> true);
        assertThat(required).singleElement().satisfies(row -> {
            assertThat(row.subject().stream()).isEqualTo("actual.children");
            assertThat(row.subject().pathEvidence()).isEqualTo(PathEvidence.UNKNOWN);
            assertThat(decision(row, BeforeImage.NONE)).isEqualTo(Decision.WARN);
        });
    }

    @Test
    void passthroughNestHasNoOldImageGuardToInfer() {
        var body = new TransformBody.Nest(null, null, null, null,
                new NestRoot("root", List.of("id"), null, false, List.of()));
        var step = Step.inline("assemble", FromClause.aliases(Map.of("root", FromRef.literal("parents"))), body, null);
        var topology = NestTopology.compile("pipeline", step.id(), body, alias -> new NestTable(alias, List.of("id")));
        assertThat(CdcNestRequirements.compile(step, topology, List.of(step), reference -> {
            throw new AssertionError("a passthrough topology has no requirement to resolve");
        }, true, (stream, columns) -> true)).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"current, AVAILABLE, original", "old, UNKNOWN, child_id", "literal, UNKNOWN, child_id",
            "drop, MISSING, child_id", "renamed-away, MISSING, child_id", "unrelated, AVAILABLE, child_id"})
    void aProjectionCanPreserveRemoveOrObscureTheTrackedKey(String projection,
            PathEvidence expected, String sourceKey) {
        Map<String, FieldRule> fields = switch (projection) {
            case "current" -> Map.of("child_id", new FieldRule.Computed("after.original"));
            case "old" -> Map.of("child_id", new FieldRule.Computed("before.original"));
            case "literal" -> Map.of("child_id", new FieldRule.Literal(42));
            case "drop" -> Map.of("child_id", new FieldRule.Drop());
            case "renamed-away" -> Map.of("other", new FieldRule.Rename("child_id"));
            case "unrelated" -> Map.of("unrelated", new FieldRule.Literal("ok"));
            default -> throw new AssertionError(projection);
        };
        var fixture = nested(true, false);
        var mapped = Step.inline("projected", FromClause.list(FromRef.literal("children")),
                new TransformBody.MapProjection(fields), null);
        var joined = Step.inline("all", FromClause.list(FromRef.literal("projected")), new TransformBody.Union(), null);
        var step = Step.inline("assembled", FromClause.aliases(Map.of(
                "root", FromRef.literal("parents"), "child", FromRef.literal("all"))), fixture.step().body(), null);
        var required = CdcNestRequirements.compile(step, fixture.topology(), List.of(mapped, joined, step),
                ref -> List.of(((FromRef.Literal) ref).ref()), false, (stream, columns) -> true);
        assertThat(required).singleElement().satisfies(row -> {
            assertThat(row.subject().stream()).isEqualTo("children");
            assertThat(row.subject().pathEvidence()).isEqualTo(expected);
            assertThat(row.columns()).contains(sourceKey);
        });
    }

    private static List<CdcNestRequirements.Required> compile(Fixture fixture, boolean rootOutputHistory,
            BiPredicate<String, List<String>> proof) {
        return CdcNestRequirements.compile(fixture.step(), fixture.topology(), List.of(fixture.step()), reference -> {
            String id = ((FromRef.Literal) reference).ref();
            return List.of(id.equals("parents") ? "actual.parents" : "actual.children");
        }, rootOutputHistory, proof);
    }

    @Test
    void trackingAChildKeyLookupAlsoChecksItsOwnOldColumns() {
        var rows = new Embed("child", Map.of("id", "favorite", "region", "zone"), EmbedAs.ARRAY,
                "rows", List.of("id"), null, null, true, List.of());
        var base = fixture(new NestRoot("root", List.of("parent_id"), null, false, List.of(rows)),
                new NestTable("parents", List.of("parent_id")), new NestTable("children", List.of("id")));
        var guards = compile(base, false, (source, columns) -> true);
        assertThat(guards).filteredOn(g -> g.alias().equals("child")).singleElement().satisfies(g ->
                assertThat(g.columns()).containsExactlyInAnyOrder("id", "region"));
        assertThat(guards).filteredOn(g -> g.alias().equals("root")).singleElement().satisfies(g ->
                assertThat(g.columns()).containsExactlyInAnyOrder("parent_id", "favorite", "zone"));
    }

    @Test
    void bothSidesOfSharedMembershipTraceToTheirOriginalColumns() {
        var rows = new Embed("child", Map.of("owner", "group", "area", "zone"), EmbedAs.ARRAY,
                "rows", List.of("row_id"), List.of("local"), null, true, List.of());
        var base = fixture(new NestRoot("root", List.of("id"), null, false, List.of(rows)),
                new NestTable("parents", List.of("id")), new NestTable("children", List.of("pk")));
        var rename = Step.inline("renamed", FromClause.list(FromRef.literal("parents")),
                new TransformBody.MapProjection(Map.of("group", new FieldRule.Rename("parent_group"))), null);
        var step = Step.inline("assemble", FromClause.aliases(Map.of("root", FromRef.literal("renamed"),
                "child", FromRef.literal("children"))), base.step().body(), null);
        java.util.function.Function<FromRef, List<String>> upstream = ref -> List.of(((FromRef.Literal) ref).ref());
        var guards = CdcNestRequirements.compile(step, base.topology(), List.of(rename, step), upstream,
                false, (stream, columns) -> true);
        assertThat(guards).hasSize(2);
        assertThat(guards).filteredOn(g -> g.alias().equals("root")).singleElement().satisfies(g -> {
            assertThat(g.reason()).isEqualTo(CdcNestRequirements.Reason.REFERENCE_REGISTRATION);
            assertThat(g.columns()).containsExactlyInAnyOrder("id", "parent_group", "zone");
            assertThat(decision(g, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
        });
        assertThat(guards).filteredOn(g -> g.alias().equals("child")).singleElement().satisfies(g ->
                assertThat(g.columns()).containsExactlyInAnyOrder("owner", "area", "row_id", "local"));

        var binding = new OperatorCoordinatePlan.NestStep("cache", base.topology(),
                io.tapstate.runtime.engine.nest.NestSettings.defaults());
        var moves = SourceMoveColumns.forDirectInputs(Map.of("assemble", step, "renamed", rename), Map.of(),
                Map.of("assemble", binding), upstream, java.util.Set.of("parents", "children"));
        for (var guard : guards) {
            assertThat(moves.get(guard.subject().stream())).containsExactlyInAnyOrderElementsOf(guard.columns());
        }
    }

    private static Fixture nested(boolean trackedChild, boolean trackedRoot) {
        var child = new Embed("child", Map.of("parent_id", "id"), EmbedAs.ARRAY, "children",
                List.of("child_id"), null, null, trackedChild, List.of());
        return fixture(new NestRoot("root", List.of("id"), null, trackedRoot, List.of(child)),
                new NestTable("parents", List.of("id")), new NestTable("children", List.of("child_id")));
    }

    private static Fixture referenced() {
        var child = new Embed("child", Map.of("child_id", "favorite_id"), EmbedAs.OBJECT, "favorite",
                List.of("child_id"), null, null, false, List.of());
        return fixture(new NestRoot("root", List.of("id"), null, false, List.of(child)),
                new NestTable("parents", List.of("id")), new NestTable("children", List.of("child_id")));
    }

    private static Fixture fixture(NestRoot root, NestTable parent, NestTable child) {
        var body = new TransformBody.Nest(null, null, null, null, root);
        var step = Step.inline("assemble", FromClause.aliases(Map.of("root", FromRef.literal("parents"),
                "child", FromRef.literal("children"))), body, null);
        var topology = NestTopology.compile("pipeline", step.id(), body,
                alias -> alias.equals("root") ? parent : child);
        return new Fixture(step, topology);
    }

    private static Decision decision(CdcNestRequirements.Required row, BeforeImage before) {
        var subject = row.subject();
        return CdcStartEvidence.evaluate(subject.requirement(), subject.pathEvidence(), false, Emission.UNKNOWN,
                new CdcEventCapability(Emission.SUPPORTED, before));
    }

    private record Fixture(Step.Inline step, NestTopology topology) {}
}
