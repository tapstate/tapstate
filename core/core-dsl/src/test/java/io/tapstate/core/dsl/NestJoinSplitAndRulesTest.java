package io.tapstate.core.dsl;

import io.tapstate.core.common.NestErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.aggregate.RollupError;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NestJoinSplitAndRulesTest {

    @Test
    void splitsGatheringSupersetInDeclarationOrderWithExtraPredicatesInDeclarationOrder() {
        Map<String, String> on = orderedMap(
                "case_no", "case_no",
                "hospital_code", "hospital_code",
                "specialty", "last_specialty",
                "ward_code", "active_ward");

        var split = NestJoinSplit.split(on, List.of("hospital_code", "case_no"), List.of("discharge_id"))
                .orElseThrow();

        assertThat(split.direction()).isEqualTo(NestJoinSplit.Direction.GATHERED);
        assertThat(split.isReference()).isFalse();
        assertThat(split.keyPairs().entrySet())
                .containsExactly(
                        Map.entry("case_no", "case_no"),
                        Map.entry("hospital_code", "hospital_code"));
        assertThat(split.extraPredicates()).containsExactly(
                new NestJoinSplit.MatchPredicate("specialty", "last_specialty"),
                new NestJoinSplit.MatchPredicate("ward_code", "active_ward"));
    }

    @Test
    void preservesExactChildReferenceDirectionBeforeGatheringSupersetOnKeepStateRestart() {
        // Parent PK is [id], child PK is [id, tenant]; on: exactly matches childKey while also
        // covering parentKey + extra column -> must stay REFERENCE (exact match wins over superset).
        Map<String, String> exactChild = orderedMap("id", "id", "tenant", "tenant");
        var keptReference = NestJoinSplit.split(exactChild, List.of("id"), List.of("tenant", "id")).orElseThrow();
        assertThat(keptReference.direction()).isEqualTo(NestJoinSplit.Direction.REFERENCE);
        assertThat(keptReference.keyPairs().entrySet())
                .containsExactly(Map.entry("id", "id"), Map.entry("tenant", "tenant"));
        assertThat(keptReference.extraPredicates()).isEmpty();

        // When BOTH sides are proper supersets (neither is exact), gathering priority applies.
        Map<String, String> bothSuperset = orderedMap("id", "id", "tenant", "tenant", "flag", "flag");
        var gathered = NestJoinSplit.split(bothSuperset, List.of("id"), List.of("tenant", "id")).orElseThrow();
        assertThat(gathered.direction()).isEqualTo(NestJoinSplit.Direction.GATHERED);
        assertThat(gathered.keyPairs().entrySet()).containsExactly(Map.entry("id", "id"));
        assertThat(gathered.extraPredicates()).containsExactly(
                new NestJoinSplit.MatchPredicate("tenant", "tenant"),
                new NestJoinSplit.MatchPredicate("flag", "flag"));
    }

    @Test
    void keepsGatheringPriorityOnOneToOneSupersetAndHandlesDuplicateParentColumnMapping() {
        Map<String, String> oneToOne = orderedMap("id", "id", "tenant", "tenant");
        var oneToOneSplit = NestJoinSplit.split(oneToOne, List.of("id"), List.of("id")).orElseThrow();
        assertThat(oneToOneSplit.direction()).isEqualTo(NestJoinSplit.Direction.GATHERED);
        assertThat(oneToOneSplit.keyPairs()).containsExactly(Map.entry("id", "id"));
        assertThat(oneToOneSplit.extraPredicates())
                .containsExactly(new NestJoinSplit.MatchPredicate("tenant", "tenant"));

        Map<String, String> duplicateParent = orderedMap("primary_fk", "id", "secondary_fk", "id", "flag", "flag");
        var duplicateSplit = NestJoinSplit.split(duplicateParent, List.of("id"), List.of("row_id")).orElseThrow();
        assertThat(duplicateSplit.direction()).isEqualTo(NestJoinSplit.Direction.GATHERED);
        assertThat(duplicateSplit.keyPairs()).containsExactly(Map.entry("primary_fk", "id"));
        assertThat(duplicateSplit.extraPredicates()).containsExactly(
                new NestJoinSplit.MatchPredicate("secondary_fk", "id"),
                new NestJoinSplit.MatchPredicate("flag", "flag"));
    }

    @Test
    void splitsReferencedSupersetInDeclarationOrderAndPreservesNoParentKeyGathering() {
        Map<String, String> on = orderedMap(
                "hospital_code", "hospital_code",
                "patient_key", "patient_key",
                "tenant", "tenant");

        var refSplit = NestJoinSplit.split(
                on, List.of("hospital_code", "case_no"), List.of("patient_key")).orElseThrow();
        assertThat(refSplit.direction()).isEqualTo(NestJoinSplit.Direction.REFERENCE);
        assertThat(refSplit.isReference()).isTrue();
        assertThat(refSplit.keyPairs()).containsExactly(Map.entry("patient_key", "patient_key"));
        assertThat(refSplit.extraPredicates()).containsExactly(
                new NestJoinSplit.MatchPredicate("hospital_code", "hospital_code"),
                new NestJoinSplit.MatchPredicate("tenant", "tenant"));

        // Composite reference preserves on: declaration order even when it differs from childKey order.
        Map<String, String> compositeRef = orderedMap(
                "id", "fk_id",
                "extra", "extra",
                "tenant", "fk_tenant");
        var compositeRefSplit = NestJoinSplit.split(
                compositeRef, List.of("root_pk"), List.of("tenant", "id")).orElseThrow();
        assertThat(compositeRefSplit.direction()).isEqualTo(NestJoinSplit.Direction.REFERENCE);
        assertThat(compositeRefSplit.keyPairs().entrySet())
                .containsExactly(Map.entry("id", "fk_id"), Map.entry("tenant", "fk_tenant"));
        assertThat(compositeRefSplit.extraPredicates())
                .containsExactly(new NestJoinSplit.MatchPredicate("extra", "extra"));

        var keylessParentSplit = NestJoinSplit.split(on, null, List.of("patient_key")).orElseThrow();
        assertThat(keylessParentSplit.direction()).isEqualTo(NestJoinSplit.Direction.GATHERED);
        assertThat(keylessParentSplit.keyPairs()).containsExactlyEntriesOf(on);
        assertThat(keylessParentSplit.extraPredicates()).isEmpty();
    }

    @Test
    void returnsEmptyWhenNeitherSideCoversItsKey() {
        Map<String, String> on = orderedMap("case_no", "case_no", "specialty", "last_specialty");
        assertThat(NestJoinSplit.split(on, List.of("hospital_code", "case_no"), List.of("discharge_id")))
                .isEmpty();
    }

    @Test
    void acceptsIndependentSiblingsEvenUnderALegacyLocalElementKey() {
        Map<String, NestTableMeta> meta = Map.of(
                "c", new NestTableMeta("cpi_case", List.of("hospital_code", "case_no"), List.of(),
                        Set.of("hospital_code", "case_no", "last_specialty")),
                "d", new NestTableMeta("discharge_information", List.of("discharge_id"), List.of(),
                        Set.of("discharge_id", "hospital_code", "case_no", "specialty")),
                "n", new NestTableMeta("case_notes", List.of("note_id"), List.of(),
                        Set.of("note_id", "hospital_code", "case_no")));

        Embed discharge = new Embed("d",
                orderedMap("case_no", "case_no", "hospital_code", "hospital_code", "specialty", "last_specialty"),
                EmbedAs.ARRAY, "Discharge", null, null, null, null, null);
        Embed notes = new Embed("n",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                EmbedAs.ARRAY, "Notes", null, null, null, null, null);
        TransformBody.Nest valid = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(discharge, notes)));

        assertThatCode(() -> NestTopologyRules.validateNest(valid, meta::get, true))
                .doesNotThrowAnyException();

        Map<String, NestTableMeta> keylessParent = Map.of(
                "root", new NestTableMeta("roots", List.of("id"), List.of(), Set.of("id")),
                "mid", new NestTableMeta("keyless_mid", List.of(), List.of(), Set.of("root_id", "a", "b")),
                "left", new NestTableMeta("lefts", List.of("lid"), List.of(), Set.of("lid", "a")),
                "right", new NestTableMeta("rights", List.of("rid"), List.of(), Set.of("rid", "b")));
        Embed left = new Embed("left", Map.of("a", "a"), EmbedAs.ARRAY, "left", null, null, null, null, null);
        Embed right = new Embed("right", Map.of("b", "b"), EmbedAs.ARRAY, "right", null, null, null, null, null);
        Embed mid = new Embed("mid", Map.of("root_id", "id"), EmbedAs.ARRAY, "mid", null, List.of("a"),
                null, null, List.of(left, right));
        TransformBody.Nest siblings = new TransformBody.Nest(null, null,
                new NestRoot("root", List.of("id"), null, null, List.of(mid)));

        assertThatCode(() -> NestTopologyRules.validateNest(siblings, keylessParent::get, true))
                .doesNotThrowAnyException();
    }

    @Test
    void enforcesAllTopologyRulesConsistentlyInStrictAndDiscoveredModes() {
        Map<String, NestTableMeta> meta = Map.of(
                "c", new NestTableMeta("cpi_case", List.of("hospital_code", "case_no"), List.of(),
                        Set.of("hospital_code", "case_no", "patient_key", "shared")),
                "d", new NestTableMeta("discharge_information", List.of(), List.of(),
                        Set.of("hospital_code", "case_no", "specialty")),
                "p", new NestTableMeta("cpi_patient", List.of("patient_key"), List.of(),
                        Set.of("patient_key", "hospital_code", "name")),
                "h", new NestTableMeta("hospital_data", List.of("hospital_code"), List.of(),
                        Set.of("hospital_code", "hospital_name")),
                "f", new NestTableMeta("flat_ext", List.of("ext_id"), List.of(),
                        Set.of("ext_id", "hospital_code", "case_no", "shared")),
                "amb", new NestTableMeta("ambiguous_tbl", List.of(),
                        List.of(List.of("u1"), List.of("u2")), Set.of("u1", "u2", "hospital_code", "case_no")));

        // Partial composite keys are valid equality conditions.
        TransformBody.Nest missingParentKey = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("d", Map.of("case_no", "case_no"), EmbedAs.ARRAY, "Discharge",
                                List.of("hospital_code", "case_no"), null, null, null, null))));
        NestTopologyRules.validateNest(missingParentKey, meta::get, false);
        NestTopologyRules.validateNest(missingParentKey, meta::get, true);

        // TS0490003: overlapping embed paths
        TransformBody.Nest overlappingPath = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("p", Map.of("patient_key", "patient_key"), EmbedAs.OBJECT, "patient",
                                null, null, null, null, null),
                        new Embed("h", Map.of("hospital_code", "hospital_code"), EmbedAs.OBJECT, "patient.hospital",
                                null, null, null, null, null))));
        assertNestError(overlappingPath, alias -> null, false, NestErrorDefinitions.EMBED_PATH_CONFLICT.code());

        // TS0490004: duplicate pathless flat alias
        Embed flat = new Embed("f", orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                EmbedAs.FLAT, null, null, null, null, null, null);
        TransformBody.Nest dupFlat = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(flat, flat)));
        assertNestError(dupFlat, alias -> null, false, NestErrorDefinitions.FLAT_EMBED_ALIAS_CONFLICT.code());

        // TS0490005: static flat field collision
        TransformBody.Nest flatCollision = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(flat)));
        assertNestError(flatCollision, meta, false, NestErrorDefinitions.FLAT_FIELD_CONFLICT.code());

        // TS0490006: discovered keyless root without explicit root.key
        TransformBody.Nest keylessRoot = new TransformBody.Nest(null, null,
                new NestRoot("d", null, null, null, List.of(
                        new Embed("p", Map.of("patient_key", "patient_key"), EmbedAs.OBJECT, "Patient",
                                null, null, null, null, null))));
        assertNestError(keylessRoot, meta, false, NestErrorDefinitions.ROOT_KEY_REQUIRED.code());

        // TS0490007: discovered keyless array without key or arrayKey
        TransformBody.Nest keylessArray = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("d", orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                                EmbedAs.ARRAY, "Discharge", null, null, null, null, null))));
        assertNestError(keylessArray, meta, false, NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code());

        // TS0490008: ambiguous multiple unique indexes
        TransformBody.Nest ambiguous = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("amb", orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                                EmbedAs.ARRAY, "Amb", null, null, null, null, null))));
        assertNestError(ambiguous, meta, false, NestErrorDefinitions.KEY_AMBIGUOUS.code());

        // A shared patient can have its own children.
        Embed nestedHospital = new Embed("h", Map.of("hospital_code", "hospital_code"),
                EmbedAs.OBJECT, "Hospital", null, null, null, null, null);
        TransformBody.Nest refWithChildren = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("p", orderedMap("patient_key", "patient_key", "hospital_code", "hospital_code"),
                                EmbedAs.OBJECT, "Patient", null, null, null, null, List.of(nestedHospital)))));
        NestTopologyRules.validateNest(refWithChildren, meta::get, false);
        NestTopologyRules.validateNest(refWithChildren, meta::get, true);

        // TS0490012: append mode conflicts with key tracking
        TransformBody.Nest appendTracked = new TransformBody.Nest(null, null,
                new NestRoot("c", List.of("hospital_code", "case_no"), "append", Boolean.TRUE, List.of(
                        new Embed("p", Map.of("patient_key", "patient_key"), EmbedAs.OBJECT, "Patient",
                                null, null, null, null, null))));
        assertNestError(appendTracked, alias -> null, false,
                NestErrorDefinitions.APPEND_MODE_CONFLICTS_WITH_KEY_TRACKING.code());

        // TS0490028: orOn alternative covering parentKey (superset)
        TransformBody.Nest orOnParent = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("p", Map.of("patient_key", "patient_key"), EmbedAs.OBJECT, "Patient",
                                null, null, null, null, null,
                                List.of(orderedMap("hospital_code", "hospital_code",
                                        "case_no", "case_no", "extra", "extra"))))));
        assertNestError(orOnParent, meta, false, NestErrorDefinitions.OR_ON_NOT_A_REFERENCE.code());

        // Matching the child key does not preclude aggregation.
        TransformBody.Nest rollupOnRef = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(
                        new Embed("p", orderedMap("patient_key", "patient_key", "hospital_code", "hospital_code"),
                                EmbedAs.ARRAY, "Patient", null, null, null, null, null,
                                Map.of("cnt", RollupField.of(RollupFunction.COUNT, true, null, null, null))))));
        NestTopologyRules.validateNest(rollupOnRef, meta::get, true);
    }

    @Test
    void legacyLocalIdentityDoesNotRequireSelectingAGlobalUniqueIndex() {
        var table = new NestTableMeta("lines", List.of(), List.of(List.of("u1"), List.of("u2")),
                Set.of("owner", "line_no", "u1", "u2"));
        var lines = new Embed("rows", Map.of("owner", "id"), EmbedAs.ARRAY, "lines",
                List.of("line_no"), null, null, null);
        var tree = new TransformBody.Nest(null, null, new NestRoot("orders", List.of("id"), null, null,
                List.of(lines)));
        for (boolean strict : List.of(false, true)) {
            var result = NestTopologyRules.analyze(tree, alias -> table, strict, error -> {
                throw new AssertionError(error.code());
            });
            var node = result.nodes().get(List.of("lines"));
            assertThat(node.identity()).isEmpty();
            assertThat(node.arrayKey()).containsExactly("line_no");
        }
    }

    @Test
    void typedSingleValueShapesCannotBypassRollupValidation() {
        for (var shape : List.of(EmbedAs.OBJECT, EmbedAs.FLAT)) {
            var row = new Embed("p", Map.of("id", "patient_id"), shape, shape == EmbedAs.FLAT ? null : "patient",
                    List.of("id"), null, null, null, null,
                    Map.of("n", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
            var tree = new TransformBody.Nest(null, null, new NestRoot("cases", List.of("id"), null, null, List.of(row)));
            assertThatThrownBy(() -> NestTopologyRules.validateNest(tree, alias -> null, false))
                    .isInstanceOfSatisfying(DslException.class, e -> {
                        assertThat(e.code()).isEqualTo(DslError.ROLLUP_ON_SINGLE_ROW_EMBED);
                        assertThat(e.path()).isEqualTo(row.treeSegment());
                    });
        }
    }

    @Test
    void aMissingEqualityIsNeverACrossJoin() {
        var rows = new Embed("rows", Map.of(), EmbedAs.ARRAY, "lines", List.of("line_no"), null, null, null);
        var tree = new TransformBody.Nest(null, null, new NestRoot("orders", List.of("id"), null, null,
                List.of(rows)));
        assertThatThrownBy(() -> NestTopologyRules.validateNest(tree, alias -> null, false))
                .isInstanceOfSatisfying(DslException.class, e -> {
                    assertThat(e.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                    assertThat(e.path()).isEqualTo("lines.on");
                });
    }

    @Test
    void batchValidationResolvesSourceAliasesAndFilterPassthroughsWhileSkippingShapeChangingAndUndiscovered() {
        DiscoveredTable cases = new DiscoveredTable("cpi_case",
                Map.of("hospital_code", TapstateType.STRING, "case_no", TapstateType.STRING,
                        "last_specialty", TapstateType.STRING),
                List.of("hospital_code", "case_no"), List.of(), null);
        DiscoveredTable discharges = new DiscoveredTable("discharge_information",
                Map.of("hospital_code", TapstateType.STRING, "case_no", TapstateType.STRING,
                        "specialty", TapstateType.STRING),
                List.of(), List.of(), null);
        Map<String, List<DiscoveredTable>> discovered = Map.of("pg_hpi", List.of(cases, discharges));

        // 1. SourceRef alias + filter passthrough resolves real tables and catches TS0490007
        Step filterCases = Step.inline("filtered_cases", FromClause.list(FromRef.literal("hpi.cpi_case")),
                new TransformBody.Filter("true"), null);
        Step badNest = Step.inline("doc",
                FromClause.aliases(Map.of("c", FromRef.literal("filtered_cases"),
                        "d", FromRef.literal("pg_hpi.discharge_information"))),
                new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(
                        new Embed("d", orderedMap("hospital_code", "hospital_code", "case_no", "case_no",
                                "specialty", "last_specialty"),
                                EmbedAs.ARRAY, "Discharge", null, null, null, null, null)))),
                null);
        PipelineResource aliasedPipeline = new PipelineResource("p1", null,
                List.of(SourceRef.of("pg_hpi", true, Map.of(), "hpi")),
                List.of(filterCases, badNest), null, null, null, null);
        assertThatThrownBy(() -> NestTopologyRules.validate(List.<Resource>of(aliasedPipeline), discovered))
                .isInstanceOfSatisfying(TapstateException.class, e ->
                        assertThat(e.code().code()).isEqualTo(NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code()));

        // 2. Shape-changing upstream map step is treated as unknown metadata (no false rejection)
        Step mapped = Step.inline("mapped_discharge", FromClause.list(FromRef.literal("hpi.discharge_information")),
                new TransformBody.MapProjection(Map.of("case_no", FieldRule.rename("case_no"))), null);
        Step mappedNest = Step.inline("doc",
                FromClause.aliases(Map.of("c", FromRef.literal("hpi.cpi_case"),
                        "d", FromRef.literal("mapped_discharge"))),
                new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(
                        new Embed("d", orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                                EmbedAs.ARRAY, "Discharge", null, null, null, null, null)))),
                null);
        PipelineResource mappedPipeline = new PipelineResource("p2", null,
                List.of(SourceRef.of("pg_hpi", true, Map.of(), "hpi")),
                List.of(mapped, mappedNest), null, null, null, null);
        assertThatCode(() -> NestTopologyRules.validate(List.<Resource>of(mappedPipeline), discovered))
                .doesNotThrowAnyException();

        // 3. Undiscovered offline batch skips schema-dependent checks cleanly
        assertThatCode(() -> NestTopologyRules.validate(List.<Resource>of(aliasedPipeline), Map.of()))
                .doesNotThrowAnyException();
    }

    @Test
    void nestRollupEvidenceTreatsSupersetParentJoinAsGatheredAndSupersetChildJoinAsReference() {
        var orders = new NodeModelDerivation.SourceNode("o", "o", "sales", "orders", "orders",
                NodeColumns.known(Map.of("hospital_code", "STRING NOT NULL", "case_no", "STRING NOT NULL",
                        "active_spec", "STRING NULL")));
        var discharges = new NodeModelDerivation.SourceNode("d", "d", "sales", "discharges", "discharges",
                NodeColumns.known(Map.of("discharge_id", "INT64 NOT NULL", "hospital_code", "STRING NOT NULL",
                        "case_no", "STRING NOT NULL", "specialty", "STRING NULL", "fee_id", "INT64 NULL")));
        var notes = new NodeModelDerivation.SourceNode("n", "n", "sales", "notes", "notes",
                NodeColumns.known(Map.of("note_id", "INT64 NOT NULL", "discharge_id", "INT64 NOT NULL",
                        "hospital_code", "STRING NULL", "amount", "INT64 NOT NULL")));
        var fees = new NodeModelDerivation.SourceNode("f", "f", "sales", "fees", "fees",
                NodeColumns.known(Map.of("fee_id", "INT64 NOT NULL", "hospital_code", "STRING NULL",
                        "unit_price", "INT64 NOT NULL")));

        Embed refFee = new Embed("f",
                orderedMap("fee_id", "fee_id", "hospital_code", "hospital_code"),
                EmbedAs.OBJECT, "fee", null, null, null, null, null);
        Embed gatheredNote = new Embed("n",
                orderedMap("discharge_id", "discharge_id", "hospital_code", "hospital_code"),
                EmbedAs.ARRAY, "notes", null, List.of("note_id"), null, null, null,
                Map.of("note_sum", RollupField.of(RollupFunction.SUM, "$amount", null, null, 0)));
        Embed dischargeEmbed = new Embed("d",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no", "specialty", "active_spec"),
                EmbedAs.ARRAY, "Discharge", null, List.of("discharge_id"), null, null,
                List.of(refFee, gatheredNote),
                Map.of("fee_total", RollupField.of(RollupFunction.SUM, "$fee.unit_price", null, null, 0),
                        "all_notes", RollupField.of(RollupFunction.SUM, "$note_sum", null, null, 0)));
        Step nestStep = Step.inline("nested",
                FromClause.aliases(Map.of("o", FromRef.literal("o"), "d", FromRef.literal("d"),
                        "n", FromRef.literal("n"), "f", FromRef.literal("f"))),
                new TransformBody.Nest(null, null,
                        new NestRoot("o", List.of("hospital_code", "case_no"), null, null, List.of(dischargeEmbed))),
                null);
        PipelineResource graph = new PipelineResource("p", null,
                List.of(SourceRef.bare("o"), SourceRef.bare("d"), SourceRef.bare("n"), SourceRef.bare("f")),
                List.of(nestStep), null, null, null, null);

        var pkOrder = new NodeModelEvidence.SourceIdentity(
                NodeModelEvidence.Kind.PRIMARY_KEY, List.of("hospital_code", "case_no"), true);
        var pkDischarge = new NodeModelEvidence.SourceIdentity(
                NodeModelEvidence.Kind.PRIMARY_KEY, List.of("discharge_id"), true);
        var pkNote = new NodeModelEvidence.SourceIdentity(
                NodeModelEvidence.Kind.PRIMARY_KEY, List.of("note_id"), true);
        var pkFee = new NodeModelEvidence.SourceIdentity(
                NodeModelEvidence.Kind.PRIMARY_KEY, List.of("fee_id"), true);

        var model = NodeModelDerivation.deriveWithEvidence(graph, List.of(orders, discharges, notes, fees),
                Set.of("o", "d", "n", "f"), Map.of(), false,
                Map.of("o", List.of(pkOrder), "d", List.of(pkDischarge),
                        "n", List.of(pkNote), "f", List.of(pkFee)))
                .outputs().get("nested");

        assertThat(model.fields().get("fee_total").type()).isEqualTo(TapstateType.INT64);
        assertThat(model.fields().get("all_notes").type()).isEqualTo(TapstateType.INT64);

        // Reading a column directly through gathered child `notes` must be refused by RollupCompiler,
        // proving NestRollupEvidence classified `notes` as GATHERED rather than REFERENCE.
        Embed badDischarge = new Embed("d",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no", "specialty", "active_spec"),
                EmbedAs.ARRAY, "Discharge", null, List.of("discharge_id"), null, null,
                List.of(refFee, gatheredNote),
                Map.of("bad_direct", RollupField.of(RollupFunction.SUM, "$notes.amount", null, null, 0)));
        Step badStep = Step.inline("nested",
                FromClause.aliases(Map.of("o", FromRef.literal("o"), "d", FromRef.literal("d"),
                        "n", FromRef.literal("n"), "f", FromRef.literal("f"))),
                new TransformBody.Nest(null, null,
                        new NestRoot("o", List.of("hospital_code", "case_no"), null, null, List.of(badDischarge))),
                null);
        PipelineResource badGraph = new PipelineResource("p", null,
                List.of(SourceRef.bare("o"), SourceRef.bare("d"), SourceRef.bare("n"), SourceRef.bare("f")),
                List.of(badStep), null, null, null, null);
        assertThatThrownBy(() -> NodeModelDerivation.deriveWithEvidence(badGraph,
                List.of(orders, discharges, notes, fees), Set.of("o", "d", "n", "f"), Map.of(), false,
                Map.of("o", List.of(pkOrder), "d", List.of(pkDischarge),
                        "n", List.of(pkNote), "f", List.of(pkFee))))
                .isInstanceOfSatisfying(TapstateException.class, e ->
                        assertThat(e.code()).isEqualTo(RollupError.EXPRESSION_INVALID));
    }

    @Test
    void rejectsDiscoveredKeylessGatheredObjectAndFlatEmbedsBeforeStart() {
        Map<String, NestTableMeta> meta = Map.of(
                "c", new NestTableMeta("cpi_case", List.of("hospital_code", "case_no"), List.of(),
                        Set.of("hospital_code", "case_no")),
                "k", new NestTableMeta("keyless_detail", List.of(), List.of(),
                        Set.of("ref_hosp", "ref_case", "note")));

        Embed keylessObj = new Embed("k", orderedMap("ref_hosp", "hospital_code", "ref_case", "case_no"),
                EmbedAs.OBJECT, "Detail", null, null, null, null, null);
        assertNestError(new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(keylessObj))),
                meta, false, NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code());

        Embed keylessFlat = new Embed("k", orderedMap("ref_hosp", "hospital_code", "ref_case", "case_no"),
                EmbedAs.FLAT, null, null, null, null, null, null);
        assertNestError(new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(keylessFlat))),
                meta, false, NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code());
    }

    private static void assertNestError(TransformBody.Nest nest, Map<String, NestTableMeta> meta,
            boolean strict, String expectedCode) {
        assertNestError(nest, meta::get, strict, expectedCode);
    }

    private static void assertNestError(TransformBody.Nest nest,
            java.util.function.Function<String, NestTableMeta> meta, boolean strict, String expectedCode) {
        assertThatThrownBy(() -> NestTopologyRules.validateNest(nest, meta, strict))
                .isInstanceOfSatisfying(TapstateException.class, e ->
                        assertThat(e.code().code()).isEqualTo(expectedCode));
    }

    private static Map<String, String> orderedMap(String... pairs) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return map;
    }
}
