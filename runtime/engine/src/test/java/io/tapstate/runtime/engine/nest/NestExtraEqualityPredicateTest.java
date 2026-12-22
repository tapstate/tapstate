package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.NestJoinSplit;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.model.TransformBody;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
import static io.tapstate.runtime.engine.nest.NestFixtures.noPositions;
import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NestExtraEqualityPredicateTest {

    private static final Map<String, NestTable> HOSPITAL_TABLES = Map.of(
            "c", new NestTable("cpi_case", List.of("hospital_code", "case_no"), List.of(),
                    List.of("hospital_code", "case_no", "patient_key", "last_specialty"),
                    Map.of("hospital_code", ValueType.of(TapstateType.STRING),
                            "case_no", ValueType.of(TapstateType.STRING),
                            "patient_key", ValueType.of(TapstateType.STRING),
                            "last_specialty", ValueType.of(TapstateType.STRING))),
            "d", new NestTable("discharge_information", List.of(), List.of(),
                    List.of("hospital_code", "case_no", "specialty", "create_dtm", "score", "doctor_id"),
                    Map.of("hospital_code", ValueType.of(TapstateType.STRING),
                            "case_no", ValueType.of(TapstateType.STRING),
                            "specialty", ValueType.of(TapstateType.STRING),
                            "create_dtm", ValueType.of(TapstateType.STRING),
                            "score", ValueType.INT64,
                            "doctor_id", ValueType.of(TapstateType.STRING))),
            "p", new NestTable("cpi_patient", List.of("patient_key"), List.of(),
                    List.of("patient_key", "hospital_code", "patient_name"),
                    Map.of("patient_key", ValueType.of(TapstateType.STRING),
                            "hospital_code", ValueType.of(TapstateType.STRING),
                            "patient_name", ValueType.of(TapstateType.STRING))),
            "doc", new NestTable("doctors", List.of("doctor_id"), List.of(),
                    List.of("doctor_id", "hospital_code", "doctor_name"),
                    Map.of("doctor_id", ValueType.of(TapstateType.STRING),
                            "hospital_code", ValueType.of(TapstateType.STRING),
                            "doctor_name", ValueType.of(TapstateType.STRING))),
            "n", new NestTable("case_notes", List.of("note_id"), List.of(),
                    List.of("note_id", "hospital_code", "case_no", "body")));

    @Test
    void topologyCompilesSupersetGatheringAndReferenceWithoutLeakingPredicatesIntoRoutingOrLookup() {
        Embed discharge = new Embed("d",
                orderedMap("case_no", "case_no", "hospital_code", "hospital_code", "specialty", "last_specialty"),
                EmbedAs.ARRAY, "Discharge", null,
                List.of("hospital_code", "case_no", "specialty", "create_dtm"), null, null, null);
        Embed notes = new Embed("n",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                EmbedAs.ARRAY, "Notes", null, null, null, null, null);
        Embed patient = new Embed("p",
                orderedMap("patient_key", "patient_key", "hospital_code", "hospital_code"),
                EmbedAs.OBJECT, "Patient", null, null, null, null, null);
        TransformBody.Nest nest = new TransformBody.Nest(null, null,
                new NestRoot("c", null, null, null, List.of(discharge, notes, patient)));

        NestTopology topology = NestTopology.compile("hpi_pipe", "case_doc", nest, HOSPITAL_TABLES::get);

        NestInbound dischargeEdge = topology.assembler().inbound().stream()
                .filter(edge -> edge.pathId().equals(List.of("Discharge")))
                .findFirst().orElseThrow();
        assertThat(dischargeEdge.keyFields()).containsExactly("hospital_code", "case_no");

        NestLookup patientLookup = topology.lookups().getFirst();
        assertThat(patientLookup.partitionKey()).containsExactly("patient_key");
        assertThat(patientLookup.referenceFields()).containsExactly("patient_key");

        EmbedSlot dischargeSlot = slotByPath(topology.slots(), "Discharge");
        assertThat(dischargeSlot.matchPredicates())
                .containsExactly(new NestJoinSplit.MatchPredicate("specialty", "last_specialty"));
        EmbedSlot notesSlot = slotByPath(topology.slots(), "Notes");
        assertThat(notesSlot.matchPredicates()).isEmpty();
        EmbedSlot patientSlot = slotByPath(topology.slots(), "Patient");
        assertThat(patientSlot.referenceFields()).containsExactly("patient_key");
        assertThat(patientSlot.matchPredicates())
                .containsExactly(new NestJoinSplit.MatchPredicate("hospital_code", "hospital_code"));
    }

    @Test
    void duplicateParentColumnMappingRoutesOnceAndEvaluatesExtraColumnAsPredicate() {
        Map<String, NestTable> tables = Map.of(
                "parent", new NestTable("parents", List.of("id")),
                "child", new NestTable("children", List.of("child_id")));
        Embed child = new Embed("child",
                orderedMap("primary_fk", "id", "secondary_fk", "id"),
                EmbedAs.ARRAY, "items", null, null, null, null, null);
        NestTopology topology = NestTopology.compile("p", "doc",
                new TransformBody.Nest(null, null, new NestRoot("parent", null, null, null, List.of(child))),
                tables::get);

        NestInbound edge = topology.assembler().inbound().stream()
                .filter(in -> in.pathId().equals(List.of("items")))
                .findFirst().orElseThrow();
        assertThat(edge.keyFields()).containsExactly("primary_fk");
        assertThat(topology.slots().getFirst().matchPredicates())
                .containsExactly(new NestJoinSplit.MatchPredicate("secondary_fk", "id"));

        RootAssembly assembly = new RootAssembly();
        assembly.applyRoot(row("id", 10L), at(1), noPositions());
        assembly.applyElement(new ElementRef(List.of("items"), null, List.of(1L), null),
                row("child_id", 1L, "primary_fk", 10L, "secondary_fk", 10L), at(2), noPositions());
        assembly.applyElement(new ElementRef(List.of("items"), null, List.of(2L), null),
                row("child_id", 2L, "primary_fk", 10L, "secondary_fk", 99L), at(3), noPositions());

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rendered = (List<Map<String, Object>>)
                assembly.render(topology.slots()).orElseThrow().get("items");
        assertThat(rendered).extracting(r -> r.get("child_id")).containsExactly(1L);
    }

    @Test
    void arrayAndRollupSwitchDynamicallyOnParentAndChildUpdatesWithStrictSqlNullSemantics() {
        Embed discharge = new Embed("d",
                orderedMap("case_no", "case_no", "hospital_code", "hospital_code", "specialty", "last_specialty"),
                EmbedAs.ARRAY, "Discharge", null,
                List.of("hospital_code", "case_no", "specialty", "create_dtm"), null, null, null,
                Map.of("total_score", RollupField.of(RollupFunction.SUM, "$score", null, null, 0),
                        "match_count", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
        NestTopology topology = NestTopology.compile("hpi", "doc",
                new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(discharge))),
                HOSPITAL_TABLES::get);

        RootAssembly assembly = new RootAssembly();
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(1), noPositions());
        ElementRef d1 = new ElementRef(List.of("Discharge"), null, List.of("KWH", "C001", "SPEC53", "t1"), null);
        ElementRef d2 = new ElementRef(List.of("Discharge"), null, List.of("KWH", "C001", "SPEC99", "t2"), null);
        ElementRef d3 = new ElementRef(List.of("Discharge"), null, List.of("KWH", "C001", "NULL", "t3"), null);

        assembly.applyElement(d1, row("hospital_code", "KWH", "case_no", "C001", "specialty", "SPEC53", "score", 10L),
                at(2), noPositions());
        assembly.applyElement(d2, row("hospital_code", "KWH", "case_no", "C001", "specialty", "SPEC99", "score", 25L),
                at(3), noPositions());
        assembly.applyElement(d3, nullableRow("hospital_code", "KWH", "case_no", "C001", "specialty", null, "score", 50L),
                at(4), noPositions());

        Map<String, Object> snap = assembly.render(topology.slots()).orElseThrow();
        assertThat(specialtiesOf(snap, "Discharge")).containsExactly("SPEC53");
        assertThat(snap).containsEntry("total_score", 10L).containsEntry("match_count", 1L);

        // Parent CDC flips last_specialty SPEC53 -> SPEC99: D1 leaves, D2 surfaces, rollup recomputes
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC99"),
                at(5), noPositions());
        Map<String, Object> switched = assembly.render(topology.slots()).orElseThrow();
        assertThat(specialtiesOf(switched, "Discharge")).containsExactly("SPEC99");
        assertThat(switched).containsEntry("total_score", 25L).containsEntry("match_count", 1L);

        // Parent CDC flips last_specialty -> null: SQL null != null even with D3.specialty == null
        assembly.applyRoot(nullableRow("hospital_code", "KWH", "case_no", "C001", "last_specialty", null),
                at(6), noPositions());
        Map<String, Object> nullCase = assembly.render(topology.slots()).orElseThrow();
        assertThat(specialtiesOf(nullCase, "Discharge")).isEmpty();
        assertThat(nullCase).containsEntry("total_score", 0L).containsEntry("match_count", 0L);

        // Child CDC updates D1.specialty back to match parent after parent switches back to SPEC53
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(7), noPositions());
        assembly.applyElement(d2, row("hospital_code", "KWH", "case_no", "C001", "specialty", "SPEC53", "score", 30L),
                at(8), noPositions());
        Map<String, Object> bothMatched = assembly.render(topology.slots()).orElseThrow();
        assertThat(specialtiesOf(bothMatched, "Discharge")).containsExactly("SPEC53", "SPEC53");
        assertThat(bothMatched).containsEntry("total_score", 40L).containsEntry("match_count", 2L);
    }

    @Test
    void objectAndFlatShapesFilterBeforeCardinalityAndUnsetTracking() {
        Embed objEmbed = new Embed("d",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no", "specialty", "last_specialty"),
                EmbedAs.OBJECT, "LatestDischarge", null, List.of("create_dtm"), null, null, null);
        NestTopology objTopology = NestTopology.compile("hpi", "doc_obj",
                new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(objEmbed))),
                HOSPITAL_TABLES::get);

        RootAssembly objAsm = new RootAssembly();
        objAsm.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(1), noPositions());
        objAsm.applyElement(new ElementRef(List.of("LatestDischarge"), null, List.of("t1"), null),
                row("specialty", "SPEC53", "label", "old-match"), at(2), noPositions());
        objAsm.applyElement(new ElementRef(List.of("LatestDischarge"), null, List.of("t2"), null),
                row("specialty", "SPEC53", "label", "new-match"), at(3), noPositions());
        // Higher source order but non-matching specialty must be ignored
        objAsm.applyElement(new ElementRef(List.of("LatestDischarge"), null, List.of("t3"), null),
                row("specialty", "SPEC99", "label", "newer-unmatched"), at(10), noPositions());

        assertThatThrownBy(() -> objAsm.render(objTopology.slots()))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(NestError.OBJECT_CARDINALITY_VIOLATION);
                    assertThat(failure.args()).containsEntry("rows", 2);
                    assertThat(failure.args().toString()).contains("LatestDischarge", "d.specialty", "c.last_specialty",
                            "d.case_no", "c.hospital_code").doesNotContain("SPEC53", "C001", "old-match");
                });
        objAsm.deleteElement(new ElementRef(List.of("LatestDischarge"), null, List.of("t1"), null),
                at(4), noPositions());
        Map<String, Object> objRendered = objAsm.render(objTopology.slots()).orElseThrow();
        assertThat(objRendered.get("LatestDischarge"))
                .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
                .containsEntry("label", "new-match");

        objAsm.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "NONE"),
                at(11), noPositions());
        Map<String, Object> objMissing = objAsm.render(objTopology.slots()).orElseThrow();
        assertThat(objMissing).doesNotContainKey("LatestDischarge");
        assertThat(objAsm.embedsNotRendered(objTopology.slots(), objMissing)).contains("LatestDischarge");

        // FLAT: 1 matched + 1 unmatched -> succeeds; flip to 0 -> embedsNotRendered unsets; 2 matched -> fails
        EmbedSlot flatSlot = new EmbedSlot("$flat[d]", null, "$flat[d]", EmbedAs.FLAT,
                null, null, List.of(), List.of(), List.of(),
                List.of(new NestJoinSplit.MatchPredicate("specialty", "last_specialty")));
        List<EmbedSlot> flatSlots = List.of(flatSlot);
        RootAssembly flatAsm = new RootAssembly();
        flatAsm.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(1), noPositions());
        flatAsm.applyElement(new ElementRef(List.of("$flat[d]"), null, List.of("t1"), null),
                row("specialty", "SPEC53", "discharge_note", "active"), at(2), noPositions());
        flatAsm.applyElement(new ElementRef(List.of("$flat[d]"), null, List.of("t2"), null),
                row("specialty", "SPEC99", "discharge_note", "other"), at(3), noPositions());

        Map<String, Object> oneFlat = flatAsm.render(flatSlots).orElseThrow();
        assertThat(oneFlat).containsEntry("discharge_note", "active");

        // Flip to 0 matches -> field removed and reported in embedsNotRendered for $unset
        flatAsm.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "NONE"),
                at(4), noPositions());
        Map<String, Object> zeroFlat = flatAsm.render(flatSlots).orElseThrow();
        assertThat(zeroFlat).doesNotContainKey("discharge_note");
        assertThat(flatAsm.embedsNotRendered(flatSlots, zeroFlat))
                .contains("specialty", "discharge_note");

        // Flip second row to match SPEC53 alongside first -> FLAT_CARDINALITY_VIOLATION (rows=2)
        flatAsm.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(5), noPositions());
        flatAsm.applyElement(new ElementRef(List.of("$flat[d]"), null, List.of("t2"), null),
                row("specialty", "SPEC53", "discharge_note", "conflict"), at(6), noPositions());
        assertThatThrownBy(() -> flatAsm.render(flatSlots))
                .isInstanceOfSatisfying(TapstateException.class, e -> {
                    assertThat(e.code()).isEqualTo(NestError.FLAT_CARDINALITY_VIOLATION);
                    assertThat(e.args()).containsEntry("rows", 2);
                });
    }

    @Test
    void nestedSubtreePreservationAndReferencePrefetchSkippingForUnmatchedElements() {
        Embed doctorRef = new Embed("doc",
                orderedMap("doctor_id", "doctor_id", "hospital_code", "hospital_code"),
                EmbedAs.OBJECT, "Doctor", null, null, null, null, null);
        Embed discharge = new Embed("d",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no", "specialty", "last_specialty"),
                EmbedAs.ARRAY, "Discharge", List.of("create_dtm"), null, null, null, List.of(doctorRef));
        NestTopology topology = NestTopology.compile("hpi", "doc_deep",
                new TransformBody.Nest(null, null, new NestRoot("c", null, null, null, List.of(discharge))),
                HOSPITAL_TABLES::get);
        String doctorMap = topology.lookups().getFirst().mapName();

        RootAssembly assembly = new RootAssembly();
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(1), noPositions());
        assembly.applyElement(new ElementRef(List.of("Discharge"), null, List.of("t1"), List.of("t1")),
                row("hospital_code", "KWH", "specialty", "SPEC53", "doctor_id", "DOC1"), at(2), noPositions());
        assembly.applyElement(new ElementRef(List.of("Discharge"), null, List.of("t2"), List.of("t2")),
                row("hospital_code", "KWH", "specialty", "SPEC99", "doctor_id", "DOC2"), at(3), noPositions());

        // Only matched element's grandchild reference DOC1 is requested; DOC2 is skipped
        Map<String, Set<List<Object>>> needed = assembly.referencesNeeded(topology.slots());
        assertThat(needed.get(doctorMap)).containsExactly(List.of("DOC1"));

        Map<String, Map<Object, Map<String, Object>>> resolved = Map.of(doctorMap, Map.of(
                List.of("DOC1"), row("doctor_id", "DOC1", "hospital_code", "KWH", "doctor_name", "Dr One")));
        assertThat(assembly.waitsForARowItPointsAt(topology.slots(), resolved)).isFalse();

        // Flip parent to SPEC99 -> now DOC2 is requested and waits until DOC2 arrives
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC99"),
                at(4), noPositions());
        assertThat(assembly.referencesNeeded(topology.slots()).get(doctorMap)).containsExactly(List.of("DOC2"));
        assertThat(assembly.waitsForARowItPointsAt(topology.slots(), resolved)).isTrue();

        Map<String, Map<Object, Map<String, Object>>> resolvedBoth = Map.of(doctorMap, Map.of(
                List.of("DOC1"), row("doctor_id", "DOC1", "hospital_code", "KWH", "doctor_name", "Dr One"),
                List.of("DOC2"), row("doctor_id", "DOC2", "hospital_code", "KWH", "doctor_name", "Dr Two")));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rendered = (List<Map<String, Object>>)
                assembly.render(topology.slots(), resolvedBoth).orElseThrow().get("Discharge");
        assertThat(rendered).singleElement().satisfies(item ->
                assertThat(item.get("Doctor"))
                        .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
                        .containsEntry("doctor_name", "Dr Two"));
    }

    @Test
    void referencedPredicateChecksMismatchAcrossObjectArrayFlatAndRollupMissingTracking() {
        Embed patientObj = new Embed("p",
                orderedMap("patient_key", "patient_key", "hospital_code", "hospital_code"),
                EmbedAs.OBJECT, "Patient", null, null, null, null, null);
        Embed patientArr = new Embed("p",
                orderedMap("patient_key", "patient_key", "hospital_code", "hospital_code"),
                EmbedAs.ARRAY, "Patients", null, null, null, null, null);
        Embed doctorRef = new Embed("doc",
                orderedMap("doctor_id", "doctor_id", "hospital_code", "hospital_code"),
                EmbedAs.OBJECT, "Doctor", null, null, null, null, null);
        Embed dischargeWithRollup = new Embed("d",
                orderedMap("hospital_code", "hospital_code", "case_no", "case_no"),
                EmbedAs.ARRAY, "Discharge", List.of("create_dtm"), null, null, null, List.of(doctorRef),
                Map.of("doc_count", RollupField.of(RollupFunction.COUNT, "$Doctor.doctor_name", null, null, null)));

        NestTopology topology = NestTopology.compile("hpi", "doc_ref",
                new TransformBody.Nest(null, null,
                        new NestRoot("c", null, null, null, List.of(patientObj, patientArr, dischargeWithRollup))),
                HOSPITAL_TABLES::get);
        String patientObjMap = slotByPath(topology.slots(), "Patient").lookupMap();
        String patientArrMap = slotByPath(topology.slots(), "Patients").lookupMap();
        String doctorMap = slotByPath(topology.slots(), "Discharge").children().getFirst().lookupMap();

        RootAssembly assembly = new RootAssembly();
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "patient_key", "P1"),
                at(1), noPositions());
        assembly.applyElement(new ElementRef(List.of("Discharge"), null, List.of("t1"), List.of("t1")),
                row("hospital_code", "KWH", "doctor_id", "DOC1"), at(2), noPositions());

        Map<String, Map<Object, Map<String, Object>>> mismatched = Map.of(
                patientObjMap, Map.of(List.of("P1"), row("patient_key", "P1", "hospital_code", "OTHER", "patient_name", "Bob")),
                patientArrMap, Map.of(List.of("P1"), row("patient_key", "P1", "hospital_code", "OTHER", "patient_name", "Bob")),
                doctorMap, Map.of(List.of("DOC1"), row("doctor_id", "DOC1", "hospital_code", "OTHER", "doctor_name", "Dr Other")));

        Map<String, Object> renderedMismatch = assembly.render(topology.slots(), mismatched).orElseThrow();
        assertThat(renderedMismatch).doesNotContainKey("Patient");
        assertThat((List<?>) renderedMismatch.get("Patients")).isEmpty();
        // Doctor lookup key was non-null but predicate failed -> counted as missing reference for rollup (null)
        assertThat(renderedMismatch).containsEntry("doc_count", null);

        // Update referenced rows to hospital_code = KWH -> immediately render
        Map<String, Map<Object, Map<String, Object>>> matched = Map.of(
                patientObjMap, Map.of(List.of("P1"), row("patient_key", "P1", "hospital_code", "KWH", "patient_name", "Alice")),
                patientArrMap, Map.of(List.of("P1"), row("patient_key", "P1", "hospital_code", "KWH", "patient_name", "Alice")),
                doctorMap, Map.of(List.of("DOC1"), row("doctor_id", "DOC1", "hospital_code", "KWH", "doctor_name", "Dr KWH")));

        Map<String, Object> renderedMatch = assembly.render(topology.slots(), matched).orElseThrow();
        assertThat(renderedMatch.get("Patient"))
                .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
                .containsEntry("patient_name", "Alice");
        assertThat((List<?>) renderedMatch.get("Patients")).hasSize(1);
        assertThat(renderedMatch).containsEntry("doc_count", 1L);
    }

    @Test
    void renderUsesImmutableParentFieldsEvenWhenEarlierSiblingPathShadowsPredicateColumn() {
        EmbedSlot shadowing = new EmbedSlot("last_specialty", EmbedAs.ARRAY, List.of());
        EmbedSlot predicated = new EmbedSlot("Discharge", "Discharge", "Discharge", EmbedAs.ARRAY,
                null, null, List.of(), List.of(), List.of(),
                List.of(new NestJoinSplit.MatchPredicate("specialty", "last_specialty")));

        RootAssembly assembly = new RootAssembly();
        assembly.applyRoot(row("id", 1L, "last_specialty", "SPEC53"), at(1), noPositions());
        assembly.applyElement(new ElementRef(List.of("Discharge"), null, List.of("d1"), null),
                row("specialty", "SPEC53"), at(2), noPositions());

        Map<String, Object> rendered = assembly.render(List.of(shadowing, predicated)).orElseThrow();
        assertThat(rendered).containsEntry("last_specialty", List.of());
        assertThat(specialtiesOf(rendered, "Discharge")).containsExactly("SPEC53");
    }

    @Test
    void matchesPredicatesHandlesConvertedValuesCrossTypeExactNumbersNaNAndStrictTypes() {
        List<NestJoinSplit.MatchPredicate> pred = List.of(new NestJoinSplit.MatchPredicate("c", "p"));

        assertThat(NestKeys.matchesPredicates(row("c", 1), row("p", 1L), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", (byte) 7), row("p", (short) 7), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", BigInteger.valueOf(42)), row("p", new BigDecimal("42.00")), pred))
                .isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", 1.5f), row("p", 1.5d), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", 1.5d), row("p", new BigDecimal("1.50")), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", 0.1d), row("p", new BigDecimal("0.1")), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", -0.0d), row("p", 0.0d), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(
                row("c", new ConvertedValue(new BigDecimal("10.00"), "10.00")),
                row("p", 10L), pred)).isTrue();
        assertThat(NestKeys.matchesPredicates(
                row("c", new byte[] {1, 2}), row("p", new byte[] {1, 2}), pred)).isTrue();

        // Strict rejections: NaN, Infinity mismatch, string-to-number, null == null
        assertThat(NestKeys.matchesPredicates(row("c", Double.NaN), row("p", Double.NaN), pred)).isFalse();
        assertThat(NestKeys.matchesPredicates(row("c", Float.NaN), row("p", Float.NaN), pred)).isFalse();
        assertThat(NestKeys.matchesPredicates(row("c", Double.POSITIVE_INFINITY), row("p", Double.POSITIVE_INFINITY), pred))
                .isTrue();
        assertThat(NestKeys.matchesPredicates(row("c", Double.POSITIVE_INFINITY), row("p", Double.NEGATIVE_INFINITY), pred))
                .isFalse();
        assertThat(NestKeys.matchesPredicates(row("c", Double.POSITIVE_INFINITY), row("p", BigDecimal.ONE), pred))
                .isFalse();
        assertThat(NestKeys.matchesPredicates(row("c", "1"), row("p", 1), pred)).isFalse();
        assertThat(NestKeys.matchesPredicates(nullableRow("c", null), nullableRow("p", null), pred)).isFalse();
        assertThat(NestKeys.matchesPredicates(Map.of(), nullableRow("p", null), pred)).isFalse();
    }

    @Test
    void rootAssemblyPersistedFormatRemainsSerializableWithoutStateChanges() throws Exception {
        RootAssembly assembly = new RootAssembly();
        assembly.applyRoot(row("hospital_code", "KWH", "case_no", "C001", "last_specialty", "SPEC53"),
                at(1), noPositions());
        assembly.applyElement(new ElementRef(List.of("Discharge"), null, List.of("d1"), null),
                row("specialty", "SPEC53"), at(2), noPositions());

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(out)) {
            oos.writeObject(assembly);
        }
        RootAssembly restored;
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(out.toByteArray()))) {
            restored = (RootAssembly) ois.readObject();
        }
        EmbedSlot slot = new EmbedSlot("Discharge", "Discharge", "Discharge", EmbedAs.ARRAY,
                null, null, List.of(), List.of(), List.of(),
                List.of(new NestJoinSplit.MatchPredicate("specialty", "last_specialty")));
        assertThat(specialtiesOf(restored.render(List.of(slot)).orElseThrow(), "Discharge"))
                .containsExactly("SPEC53");
    }

    @Test
    void topologyPairsCompositeLookupsByChildFieldAndKeepsTheDeclaredResolverIdentity() {
        Map<String, NestTable> tables = Map.of(
                "root", new NestTable("roots", List.of("id"), List.of(), List.of("id", "fk_id", "fk_tenant", "flag")),
                "mid", new NestTable("mids", List.of("tenant", "mid_id"), List.of(),
                        List.of("root_id", "tenant", "mid_id", "tag")),
                "leaf", new NestTable("leaves", List.of("leaf_id"), List.of(),
                        List.of("leaf_id", "mid_id", "tenant", "tag")),
                "ref", new NestTable("refs", List.of("tenant", "id"), List.of(),
                        List.of("tenant", "id", "flag")));

        // on: declaration order (id, tenant) differs from PK order (tenant, id)
        Embed refEmbed = new Embed("ref",
                orderedMap("id", "fk_id", "flag", "flag", "tenant", "fk_tenant"),
                EmbedAs.OBJECT, "Ref", null, null, null, null, null);
        Embed leafEmbed = new Embed("leaf",
                orderedMap("mid_id", "mid_id", "tag", "tag", "tenant", "tenant"),
                EmbedAs.ARRAY, "Leaves", null, null, null, null, null);
        Embed midEmbed = new Embed("mid",
                orderedMap("root_id", "id"),
                EmbedAs.ARRAY, "Mids", null, null, null, null, List.of(leafEmbed));

        NestTopology topology = NestTopology.compile("p", "order_keep",
                new TransformBody.Nest(null, null,
                        new NestRoot("root", null, null, null, List.of(midEmbed, refEmbed))),
                tables::get);

        NestLookup lookup = topology.lookups().getFirst();
        assertThat(lookup.partitionKey()).containsExactly("id", "tenant");
        assertThat(lookup.referenceFields()).containsExactly("fk_id", "fk_tenant");

        NestVertex midVertex = topology.vertexAt(List.of("Mids"));
        assertThat(midVertex.partitionKey()).containsExactly("tenant", "mid_id");
    }

    private static EmbedSlot slotByPath(List<EmbedSlot> slots, String path) {
        return slots.stream().filter(s -> path.equals(s.path())).findFirst().orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static List<String> specialtiesOf(Map<String, Object> doc, String path) {
        List<Map<String, Object>> list = (List<Map<String, Object>>) doc.get(path);
        return list.stream().map(entry -> String.valueOf(entry.get("specialty"))).toList();
    }

    private static Map<String, String> orderedMap(String... pairs) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return map;
    }

    private static Map<String, Object> nullableRow(Object... pairs) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put((String) pairs[i], pairs[i + 1]);
        }
        return map;
    }
}
