package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence;
import io.tapstate.control.core.CdcStartEvidence.Decision;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

class CdcUnwindRequirementsTest {
    @Test
    void directUnwindRequiresBothEventImagesAndKeepsSparseFullRowsUnproven() {
        var unwind = unwind("expand", "authoring-table");
        var requirements = CdcUnwindRequirements.compile(List.of(unwind), Set.of("expand"),
                resolver(Map.of("authoring-table", List.of("actual.source.orders"))), (stream, step) -> false);
        assertThat(requirements).hasSize(2).allSatisfy(subject -> {
            assertThat(subject.stream()).isEqualTo("actual.source.orders");
            assertThat(subject.step()).isEqualTo("expand");
            assertThat(subject.path()).isEqualTo("items");
            assertThat(subject.requirement()).isEqualTo(Requirement.FULL_OLD_ROW);
            assertThat(subject.pathEvidence()).isEqualTo(PathEvidence.SPARSE_UNPROVEN);
            assertThat(decision(subject, BeforeImage.PARTIAL)).isEqualTo(Decision.BLOCK);
            assertThat(decision(subject, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
            assertThat(decision(subject, BeforeImage.FULL)).isEqualTo(Decision.WARN);
        });
        assertThat(requirements).extracting(CdcUnwindRequirements.Subject::event)
                .containsExactly(Op.UPDATE, Op.DELETE);
    }

    @Test
    void aCompileProvenFullShapeCanPassForOnlyItsOwnStream() {
        var union = inline("merged", new TransformBody.Union(), "selected");
        var unwind = unwind("expand", "merged");
        var requirements = CdcUnwindRequirements.compile(List.of(union, unwind), Set.of("expand"),
                resolver(Map.of("selected", List.of("source.a", "source.b"), "merged", List.of("merged"))),
                (stream, step) -> stream.equals("source.a"));
        assertThat(requirements).hasSize(4).allSatisfy(subject -> {
            assertThat(subject.step()).isEqualTo("expand");
            assertThat(subject.pathEvidence()).isEqualTo(subject.stream().equals("source.a")
                    ? PathEvidence.AVAILABLE : PathEvidence.SPARSE_UNPROVEN);
            assertThat(decision(subject, BeforeImage.FULL)).isEqualTo(subject.stream().equals("source.a")
                    ? Decision.PASS : Decision.WARN);
            assertThat(decision(subject, BeforeImage.PARTIAL)).isEqualTo(Decision.BLOCK);
        });
    }

    @Test
    void operationSelectionExcludesUnreachableEventsAndKeepsRowPredicatesUnproven() {
        for (String expr : List.of("'d' != op && op in ['u', 'd']", "op == 'i'", "after.region == 'west'")) {
            var filter = inline("selected", new TransformBody.Filter(expr), "orders");
            var requirements = CdcUnwindRequirements.compile(List.of(filter, unwind("expand", "selected")), Set.of("expand"),
                    resolver(Map.of("orders", List.of("orders"), "selected", List.of("selected"))), (stream, step) -> false);
            switch (expr) {
                case "'d' != op && op in ['u', 'd']" -> assertThat(requirements).singleElement().satisfies(subject -> {
                    assertThat(subject.event()).isEqualTo(Op.UPDATE);
                    assertThat(decision(subject, BeforeImage.NONE)).isEqualTo(Decision.BLOCK);
                });
                case "op == 'i'" -> assertThat(requirements).isEmpty();
                default -> assertThat(requirements).hasSize(2).allSatisfy(subject ->
                        assertThat(decision(subject, BeforeImage.NONE)).isEqualTo(Decision.WARN));
            }
        }
    }

    @Test
    void anOpaqueTransformCannotProveAConflictingSourceCapabilityAppliesToItsOutput() {
        var opaque = inline("rewrite", new TransformBody.Js("return event;"), "selected");
        var unwind = unwind("expand", "rewrite");
        var requirements = CdcUnwindRequirements.compile(List.of(opaque, unwind), Set.of("expand"),
                resolver(Map.of("selected", List.of("source.a"), "rewrite", List.of("rewrite"))),
                (stream, step) -> true);
        assertThat(requirements).hasSize(2).allSatisfy(subject -> {
            assertThat(subject.pathEvidence()).isEqualTo(PathEvidence.UNKNOWN);
            assertThat(decision(subject, BeforeImage.NONE)).isEqualTo(Decision.WARN);
            assertThat(decision(subject, BeforeImage.FULL)).isEqualTo(Decision.WARN);
        });
    }

    @Test
    void mixedRoutesKeepOnlyTheAffectedStreamsPathUnknownAndDoNotDuplicateSubjects() {
        var opaque = inline("rewrite", new TransformBody.Js("return event;"), "a");
        var union = inline("merged", new TransformBody.Union(), "a", "rewrite", "b");
        var unwind = unwind("expand", "merged");
        var requirements = CdcUnwindRequirements.compile(List.of(opaque, union, unwind), Set.of("expand"),
                resolver(Map.of("a", List.of("source.a"), "b", List.of("source.b"),
                        "rewrite", List.of("rewrite"), "merged", List.of("merged"))), (stream, step) -> false);
        assertThat(requirements).hasSize(4).doesNotHaveDuplicates().allSatisfy(subject -> {
            assertThat(subject.pathEvidence()).isEqualTo(subject.stream().equals("source.a")
                    ? PathEvidence.UNKNOWN : PathEvidence.SPARSE_UNPROVEN);
        });
    }

    @Test
    void anUnreachableUnwindHasNoStartupRequirement() {
        var chosen = unwind("chosen", "a");
        var unused = unwind("unused", "b");
        var sink = inline("sink-input", new TransformBody.MapProjection(Map.of()), "chosen");
        var requirements = CdcUnwindRequirements.compile(List.of(chosen, unused, sink), Set.of("sink-input"),
                resolver(Map.of("a", List.of("source.a"), "chosen", List.of("chosen"))),
                (stream, step) -> false);
        assertThat(requirements).hasSize(2).allSatisfy(subject -> {
            assertThat(subject.step()).isEqualTo("chosen");
            assertThat(subject.stream()).isEqualTo("source.a");
        });
    }

    @Test
    void anUnresolvedReferencedTransformRemainsAnOpaquePath() {
        var used = Step.use("used", "shared-transform", FromClause.list(FromRef.literal("a")));
        var unwind = unwind("expand", "used");
        var requirements = CdcUnwindRequirements.compile(List.of(used, unwind), Set.of("expand"),
                resolver(Map.of("a", List.of("source.a"), "used", List.of("used"))), (stream, step) -> true);
        assertThat(requirements).hasSize(2).allSatisfy(subject -> {
            assertThat(subject.stream()).isEqualTo("source.a");
            assertThat(subject.pathEvidence()).isEqualTo(PathEvidence.UNKNOWN);
        });
    }

    private static Decision decision(CdcUnwindRequirements.Subject subject, BeforeImage before) {
        return CdcStartEvidence.evaluate(subject.requirement(), subject.pathEvidence(), false, Emission.UNKNOWN,
                new CdcEventCapability(Emission.SUPPORTED, before));
    }

    private static Step.Inline unwind(String id, String from) {
        return inline(id, new TransformBody.Unwind("items", null, false, null, null), from);
    }

    private static Step.Inline inline(String id, TransformBody body, String... from) {
        return Step.inline(id, new FromClause.Flow(java.util.Arrays.stream(from).map(FromRef::literal)
                .map(FromRef.class::cast).toList()), body, null);
    }

    private static Function<FromRef, List<String>> resolver(Map<String, List<String>> vertices) {
        return reference -> {
            var resolved = vertices.get(((FromRef.Literal) reference).ref());
            if (resolved == null) throw new AssertionError("caller did not provide the compiled producer");
            return resolved;
        };
    }
}
