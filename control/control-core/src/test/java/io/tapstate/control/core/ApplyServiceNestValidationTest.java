package io.tapstate.control.core;

import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.NestErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApplyServiceNestValidationTest {

    private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-12-16T08:00:00Z"), ZoneOffset.UTC);

    private static final String SOURCE_YAML = """
            version: tapstate/v1
            kind: source
            id: HPI
            connector: postgres
            config: { host: pg.example, port: 5432, database: hpi, schema: public, user: u, password: p }
            mode: cdc
            tables: [ cpi_case, discharge_information, cpi_patient, hospital_data, unique_only, two_uniques ]
            """;

    private static final String TARGET_YAML = """
            version: tapstate/v1
            kind: source
            id: tgt_mg
            connector: mongodb
            config: { uri: "mongodb://mongo.example:27017/ods" }
            """;

    private final InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
    private final InMemorySchemaStore schemas = new InMemorySchemaStore();
    private final ApplyService applyService = new ApplyService(
            TapstateCatalog::load, artifacts, new AuditGate(record -> { }, FIXED_CLOCK), schemas,
            PlanAdvisories.none(), SchemaDerivation.none());

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void typedNestPlanningEnforcesTheSameSharedReplicaAdmissionAsPublishing(boolean logsEnabled) {
        seedHospitalSchemas();
        var parser = new io.tapstate.core.dsl.DslParser();
        artifacts.saveAll(List.of(parser.parse(SOURCE_YAML + "srs: { enabled: " + logsEnabled + " }\n"),
                parser.parse(TARGET_YAML)));
        var pipeline = parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: hpi_shared
                source: [{id: HPI, srs: %s}]
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, d: discharge_information }
                    root:
                      from: c
                      embed:
                        - from: d
                          on: { case_no: case_no, hospital_code: hospital_code }
                          as: array
                          path: Discharge
                          arrayKey: [ hospital_code, case_no, specialty, create_dtm ]
                serve:
                  from: case_doc
                  sync: [{id: out, source: tgt_mg, write_mode: upsert}]
                """.formatted(!logsEnabled));
        var expected = logsEnabled
                ? io.tapstate.core.common.CaptureErrorDefinitions.PIPELINE_SHARED_SRS_REQUIRED
                : io.tapstate.core.common.CaptureErrorDefinitions.PIPELINE_SOURCE_SRS_DISABLED;
        assertThatThrownBy(() -> applyService.planDraftPublication("author", pipeline))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code().code()).isEqualTo(expected.code()));
        assertThat(applyService.validateTyped(pipeline).diagnostics()).singleElement()
                .satisfies(diagnostic -> assertThat(diagnostic.code()).isEqualTo(expected.code()));
        assertThatThrownBy(() -> applyService.prepareTyped(pipeline))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code().code()).isEqualTo(expected.code()));
        assertThatThrownBy(() -> applyService.planDraftPublication(pipeline))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code().code()).isEqualTo(expected.code()));
        assertThat(artifacts.get(pipeline.id())).isEmpty();
    }

    @Test
    void acceptsSupersetGatheringAndReferencePredicatesAndSingleUniqueIndexWithoutPrimaryKey() {
        seedHospitalSchemas();
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: hpi_valid
                source: HPI
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, d: discharge_information, p: cpi_patient, u: unique_only }
                    root:
                      from: c
                      embed:
                        - from: d
                          on:
                            case_no: case_no
                            hospital_code: hospital_code
                            specialty: last_specialty
                          as: array
                          path: Discharge
                          arrayKey: [ hospital_code, case_no, specialty, create_dtm ]
                        - from: p
                          on:
                            patient_key: patient_key
                            hospital_code: hospital_code
                          as: object
                          path: Patient
                        - from: u
                          on:
                            hospital_code: hospital_code
                            case_no: case_no
                          as: array
                          path: UniqueRows
                serve:
                  from: case_doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;

        assertThatCode(() -> applyService.apply("author", batch(pipeline))).doesNotThrowAnyException();
        assertThat(artifacts.get("hpi_valid")).isPresent();
    }

    @Test
    void acceptsPartialAndSharedJoinsButRejectsMissingAndAmbiguousRowKeys() {
        seedHospitalSchemas();

        // One column of a composite key can match many cases.
        String missingParentKey = """
                version: tapstate/v1
                kind: pipeline
                id: partial_join
                source: HPI
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, d: discharge_information }
                    root:
                      from: c
                      embed:
                        - from: d
                          on: { case_no: case_no }
                          as: array
                          path: Discharge
                          arrayKey: [ hospital_code, case_no, specialty, create_dtm ]
                serve:
                  from: case_doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;
        applyService.apply("author", batch(missingParentKey));
        assertThat(artifacts.get("partial_join")).isPresent();

        // TS0490007: discovered keyless discharge_information without key/arrayKey
        String keylessArray = """
                version: tapstate/v1
                kind: pipeline
                id: keyless_array
                source: HPI
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, d: discharge_information }
                    root:
                      from: c
                      embed:
                        - from: d
                          on: { hospital_code: hospital_code, case_no: case_no, specialty: last_specialty }
                          as: array
                          path: Discharge
                serve:
                  from: case_doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;
        assertThatThrownBy(() -> applyService.apply("author", batch(keylessArray)))
                .isInstanceOfSatisfying(TapstateException.class, e -> {
                    assertThat(e.code().code()).isEqualTo(NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code());
                    assertThat(e.args()).containsEntry("table", "discharge_information");
                });

        // TS0490008: multiple unique indexes without PK or explicit key
        String ambiguous = """
                version: tapstate/v1
                kind: pipeline
                id: ambiguous_key
                source: HPI
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, t: two_uniques }
                    root:
                      from: c
                      embed:
                        - from: t
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: array
                          path: Ambiguous
                serve:
                  from: case_doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;
        assertThatThrownBy(() -> applyService.apply("author", batch(ambiguous)))
                .isInstanceOfSatisfying(TapstateException.class, e ->
                        assertThat(e.code().code()).isEqualTo(NestErrorDefinitions.KEY_AMBIGUOUS.code()));

        // A referenced patient can have a hospital.
        String refWithChild = """
                version: tapstate/v1
                kind: pipeline
                id: ref_child
                source: HPI
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, p: cpi_patient, h: hospital_data }
                    root:
                      from: c
                      embed:
                        - from: p
                          on: { patient_key: patient_key, hospital_code: hospital_code }
                          as: object
                          path: Patient
                          embed:
                            - from: h
                              on: { hospital_code: hospital_code }
                              as: object
                              path: Hospital
                serve:
                  from: case_doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;
        applyService.apply("author", batch(refWithChild));
        assertThat(artifacts.get("ref_child")).isPresent();
    }

    @Test
    void acceptsUndiscoveredOfflineNestBatchWithoutFalseRejection() {
        String offline = """
                version: tapstate/v1
                kind: pipeline
                id: offline_nest
                source: HPI
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: cpi_case, d: discharge_information }
                    root:
                      from: c
                      embed:
                        - from: d
                          on: { case_no: case_no }
                          as: array
                          path: Discharge
                serve:
                  from: case_doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;

        assertThatCode(() -> applyService.apply("author", batch(offline))).doesNotThrowAnyException();
        assertThat(artifacts.get("offline_nest")).isPresent();
    }

    @Test
    void draftPreviewAndPublishAcceptIndependentAndNestedRelations() {
        seedHospitalSchemas();
        applyService.apply("author", List.of(
                new ArtifactDraft("source.yaml", SOURCE_YAML),
                new ArtifactDraft("target.yaml", TARGET_YAML)));

        InMemoryDraftStore draftStore = new InMemoryDraftStore();
        PipelineDraftService draftService = new PipelineDraftService(
                draftStore, new PipelineDraftCompiler(), new CanonicalWriter(), FIXED_CLOCK, null, applyService);

        PipelineDraft partialDraft = wizardDraft("partial_preview_draft",
                List.of(new PipelineDraft.FieldPair("case_no", "case_no")),
                List.of("hospital_code", "case_no", "specialty", "create_dtm"));
        draftService.create("alice", partialDraft);

        draftService.previewCandidate("partial_preview_draft", partialDraft);
        assertThat(draftService.publish("partial_preview_draft", 1L, null, "alice").published()).isTrue();

        PipelineDraft.Related patient = new PipelineDraft.Related(
                "rel_patient", "root", "HPI", "cpi_patient",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("patient_key", "patient_key"),
                                new PipelineDraft.FieldPair("hospital_code", "hospital_code")),
                        PipelineDraft.Shape.OBJECT, "Patient", List.of(), List.of()),
                List.of());
        PipelineDraft.Related hospital = new PipelineDraft.Related(
                "rel_hospital", "rel_patient", "HPI", "hospital_data",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("hospital_code", "hospital_code")),
                        PipelineDraft.Shape.OBJECT, "Hospital", List.of(), List.of()),
                List.of());
        PipelineDraft refChildDraft = new PipelineDraft("ref_child_draft", 1, 1L, PipelineDraft.Mode.WIZARD,
                "ref_child_draft", "", null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "HPI", "cpi_case",
                                List.of("hospital_code", "case_no"), List.of()),
                        List.of(patient, hospital), List.of(),
                        new PipelineDraft.Output("atlas", Map.of("sourceId", "tgt_mg", "table", "cpi_case"))),
                null, null, null, FIXED_CLOCK.instant(), FIXED_CLOCK.instant(), "alice");
        draftService.create("alice", refChildDraft);
        draftService.previewCandidate("ref_child_draft", refChildDraft);
        assertThat(draftService.publish("ref_child_draft", 1L, null, "alice").published()).isTrue();

        var unresolved = wizardDraft("unresolved", List.of(new PipelineDraft.FieldPair("case_no", "case_no")), List.of());
        draftService.create("alice", unresolved);
        assertThatThrownBy(() -> draftService.previewCandidate("unresolved", unresolved))
                .isInstanceOfSatisfying(TapstateException.class, e -> {
                    assertThat(e.code()).isEqualTo(PipelineDraftError.INVALID);
                    assertThat(e.args().get("reason").toString())
                            .contains("TS0490007", "Discharge", "discharge_information");
                });
        assertThatThrownBy(() -> draftService.publish("unresolved", 1L, null, "alice"))
                .isInstanceOfSatisfying(TapstateException.class, e -> {
                    assertThat(e.code().code()).isEqualTo(NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code());
                    assertThat(e.args()).containsEntry("embedPath", "Discharge");
                });
        assertThat(artifacts.get("unresolved")).isEmpty();

        // Valid superset draft previews and publishes cleanly
        PipelineDraft goodDraft = wizardDraft("good_preview_draft",
                List.of(new PipelineDraft.FieldPair("case_no", "case_no"),
                        new PipelineDraft.FieldPair("hospital_code", "hospital_code"),
                        new PipelineDraft.FieldPair("specialty", "last_specialty")),
                List.of("hospital_code", "case_no", "specialty", "create_dtm"));
        draftService.create("alice", goodDraft);
        assertThatCode(() -> draftService.previewCandidate("good_preview_draft", goodDraft))
                .doesNotThrowAnyException();
        assertThat(draftService.publish("good_preview_draft", 1L, null, "alice").published()).isTrue();
    }

    @Test
    void publishingPreservesOmittedAndLegacyIdentitiesWithoutInventingKeys() {
        seedHospitalSchemas();
        var yaml = """
                version: tapstate/v1
                kind: pipeline
                id: identity_roundtrip
                source: HPI
                transforms:
                  - id: doc
                    type: nest
                    from: { c: cpi_case, d: discharge_information, u: unique_only }
                    root:
                      from: c
                      embed:
                        - { from: d, on: { case_no: case_no }, as: array, path: local, arrayKey: [specialty] }
                        - { from: d, on: { case_no: case_no }, as: array, path: same, key: [specialty], arrayKey: [specialty] }
                        - { from: d, on: { case_no: case_no }, as: array, path: different, key: [create_dtm], arrayKey: [specialty] }
                        - { from: u, on: { case_no: case_no }, as: array, path: inferred }
                        - { from: u, on: { hospital_code: hospital_code }, as: rollup, rollup: { n: { count: true } } }
                        - { from: d, on: { hospital_code: hospital_code }, as: rollup, key: [create_dtm], rollup: { m: { count: true } } }
                serve:
                  from: doc
                  sync: [ { id: out, source: tgt_mg, write_mode: upsert } ]
                """;
        var parser = new io.tapstate.core.dsl.DslParser();
        var writer = new CanonicalWriter();
        applyService.apply("author", batch(yaml));
        var canonical = writer.write(artifacts.get("identity_roundtrip").orElseThrow());
        assertThat(canonical).containsOnlyOnce("path: local");
        assertThat(applyService.validateTyped(parser.parse(canonical)).diagnostics()).isEmpty();
        var edited = canonical.replace("path: local", "path: edited");
        applyService.apply("author", batch(edited));
        var published = (io.tapstate.core.model.PipelineResource) parser.parse(
                writer.write(artifacts.get("identity_roundtrip").orElseThrow()));
        var tree = (io.tapstate.core.model.TransformBody.Nest)
                ((io.tapstate.core.model.Step.Inline) published.transforms().getFirst()).body();
        var rows = tree.root().embed();
        assertThat(rows.getFirst().path()).isEqualTo("edited");
        assertThat(rows).extracting(e -> e.key()).containsExactly(null, List.of("specialty"),
                List.of("create_dtm"), null, null, List.of("create_dtm"));
        assertThat(rows).extracting(e -> e.arrayKey()).containsExactly(List.of("specialty"), List.of("specialty"),
                List.of("specialty"), null, null, null);
    }

    @Test
    void validationReasonFormatsNestDiagnosticContextClearly() {
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0490002", Map.of("embedPath", "Discharge", "fields", "case_no",
                        "parentKey", "hospital_code, case_no"))))
                .isEqualTo("TS0490002 at Discharge (fields: case_no, parentKey: hospital_code, case_no)");
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0490007", Map.of("embedPath", "Discharge", "table", "discharge_information"))))
                .isEqualTo("TS0490007 at Discharge (table: discharge_information)");
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0490006", Map.of("rootAlias", "cpi_case"))))
                .isEqualTo("TS0490006 (rootAlias: cpi_case)");
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0490030", Map.of("field", "total", "level", "$root", "other", "the parent row"))))
                .isEqualTo("TS0490030 (field: total, level: $root, other: the parent row)");
    }

    private static PipelineDraft wizardDraft(
            String id, List<PipelineDraft.FieldPair> conditions, List<String> arrayKey) {
        PipelineDraft.Related discharge = new PipelineDraft.Related(
                "rel_discharge", "root", "HPI", "discharge_information",
                new PipelineDraft.Relation(conditions, PipelineDraft.Shape.ARRAY, "Discharge",
                        List.of(), arrayKey),
                List.of());
        PipelineDraft.Wizard wizard = new PipelineDraft.Wizard(
                new PipelineDraft.Root("root", "HPI", "cpi_case", List.of("hospital_code", "case_no"), List.of()),
                List.of(discharge), List.of(),
                new PipelineDraft.Output("atlas", Map.of("sourceId", "tgt_mg", "table", "cpi_case")));
        return new PipelineDraft(id, 1, 1L, PipelineDraft.Mode.WIZARD, id, "", null, wizard,
                null, null, null, FIXED_CLOCK.instant(), FIXED_CLOCK.instant(), "alice");
    }

    private static List<ArtifactDraft> batch(String pipelineYaml) {
        return List.of(
                new ArtifactDraft("source.yaml", SOURCE_YAML),
                new ArtifactDraft("target.yaml", TARGET_YAML),
                new ArtifactDraft("pipeline.yaml", pipelineYaml));
    }

    private void seedHospitalSchemas() {
        List<SourceTable> tables = List.of(
                new SourceTable("cpi_case", fields("hospital_code", "case_no", "patient_key", "last_specialty"),
                        List.of("hospital_code", "case_no"), List.of()),
                new SourceTable("discharge_information",
                        fields("hospital_code", "case_no", "specialty", "create_dtm"),
                        List.of(), List.of()),
                new SourceTable("cpi_patient", fields("patient_key", "hospital_code", "patient_name"),
                        List.of("patient_key"), List.of()),
                new SourceTable("hospital_data", fields("hospital_code", "hospital_name"),
                        List.of("hospital_code"), List.of()),
                new SourceTable("unique_only", fields("hospital_code", "case_no", "serial_no"),
                        List.of(), List.of(new SourceIndex("ux_serial", List.of("serial_no"), true))),
                new SourceTable("two_uniques", fields("hospital_code", "case_no", "u1", "u2"),
                        List.of(), List.of(
                                new SourceIndex("ux_1", List.of("u1"), true),
                                new SourceIndex("ux_2", List.of("u2"), true))));
        schemas.save(new DiscoveredSourceModel("HPI", "postgres", 1L, new SourceModel(tables)));
    }

    private static List<SourceField> fields(String... names) {
        return java.util.Arrays.stream(names)
                .map(name -> new SourceField(name, "varchar", TapstateType.STRING))
                .toList();
    }

    private static final class InMemoryArtifactStore implements ArtifactStore {
        private final Map<String, Resource> byId = new LinkedHashMap<>();

        @Override
        public void saveAll(List<Resource> resources) {
            resources.forEach(r -> byId.put(r.id(), r));
        }

        @Override
        public Optional<Resource> get(String id) {
            return Optional.ofNullable(byId.get(id));
        }

        @Override
        public List<Resource> list() {
            return List.copyOf(byId.values());
        }
    }

    private static final class InMemorySchemaStore implements SchemaStore {
        private final Map<String, DiscoveredSourceModel> models = new HashMap<>();

        @Override
        public void save(DiscoveredSourceModel model) {
            models.put(model.connectionId(), model);
        }

        @Override
        public Optional<DiscoveredSourceModel> get(String connectionId) {
            return Optional.ofNullable(models.get(connectionId));
        }
    }

    private static final class InMemoryDraftStore implements PipelineDraftStore {
        private final Map<String, PipelineDraft> drafts = new LinkedHashMap<>();

        @Override
        public Optional<PipelineDraft> get(String pipelineId) {
            return Optional.ofNullable(drafts.get(pipelineId));
        }

        @Override
        public List<PipelineDraft> list() {
            return new ArrayList<>(drafts.values());
        }

        @Override
        public PipelineDraftMutation create(PipelineDraft draft) {
            return drafts.putIfAbsent(draft.pipelineId(), draft) == null
                    ? PipelineDraftMutation.CREATED : PipelineDraftMutation.ALREADY_EXISTS;
        }

        @Override
        public PipelineDraftMutation replace(String pipelineId, long expectedRevision, PipelineDraft replacement) {
            PipelineDraft current = drafts.get(pipelineId);
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            drafts.put(pipelineId, replacement);
            return PipelineDraftMutation.REPLACED;
        }

        @Override
        public PipelineDraftMutation rebase(String pipelineId, long expectedRevision,
                String expectedBaseArtifactHash, PipelineDraft replacement) {
            return replace(pipelineId, expectedRevision, replacement);
        }

        @Override
        public PipelineDraftMutation delete(String pipelineId, long expectedRevision) {
            PipelineDraft current = drafts.get(pipelineId);
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            drafts.remove(pipelineId);
            return PipelineDraftMutation.DELETED;
        }

        @Override
        public PipelineDraftMutation publish(PipelineDraft.Publication publication) {
            PipelineDraft current = drafts.get(publication.pipelineId());
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != publication.expectedDraftRevision()) return PipelineDraftMutation.REVISION_CONFLICT;
            if (!Objects.equals(current.baseArtifactHash(), publication.expectedArtifactHash())) {
                return PipelineDraftMutation.ARTIFACT_CONFLICT;
            }
            return PipelineDraftMutation.PUBLISHED;
        }
    }
}
