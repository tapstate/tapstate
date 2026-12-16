package io.tapstate.e2e;

import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.testsupport.DockerGate;

import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end witness for Nest {@code on:} extra equality predicates across both gathering (1:N) and
 * reference (N:1) directions against real PostgreSQL CDC and MongoDB target writes.
 *
 * <p>Covers what unit tests alone cannot prove:
 * <ul>
 *   <li>Candidate preview over {@code /api/artifacts:preview} accepts a composite parent key plus an
 *       extra equality predicate ({@code specialty = last_specialty}) and a referenced key plus an
 *       extra equality predicate ({@code hospital_code = hospital_code}) without rejecting with
 *       {@code TS0490002}.</li>
 *   <li>Snapshot assembly writes only the matching child rows and matching referenced row into
 *       MongoDB while retaining unmatched children in state.</li>
 *   <li>A live PostgreSQL CDC {@code UPDATE} on the parent's predicate column
 *       ({@code last_specialty: SPEC53 -> SPEC99}) dynamically switches the target document's
 *       {@code Discharge} array from the old specialty row to the new specialty row without losing
 *       rows or requiring a restart.</li>
 * </ul>
 */
class NestExtraJoinPredicateIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(120);
    private static final String SOURCE_ID = "src_hpi";
    private static final String TARGET_ID = "tgt_mongo";
    private static final String PIPELINE_BASE = "nest_extra_predicate";
    private static final String CASE_TABLE = "cpi_case";
    private static final String DISCHARGE_TABLE = "discharge_information";
    private static final String PATIENT_TABLE = "cpi_patient";

    private String pipelineId;

    @BeforeAll
    static void requireDockerAndRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("postgres", "mongodb");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void extraEqualityPredicatesPreviewAssembleAndSwitchDynamicallyOnLiveParentCdcUpdate(Tiers tier)
            throws Exception {
        String suffix = tier.name().toLowerCase(Locale.ROOT);
        pipelineId = PIPELINE_BASE + "_" + suffix;
        Map<String, Object> pg = SharedPostgres.settings("nest_pred_" + suffix);
        seedPostgres(pg);
        String targetUri = SharedMongo.replicaSetUrl("nest_pred_target_" + suffix);

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = tier.launch(storage);
                MongoEndpoints mongo = new MongoEndpoints()) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);

            control.registerConnector("postgres", ConnectorJars.bytesFor("postgres"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

            String sourceDoc = sourceYaml(pg);
            String targetDoc = targetYaml(targetUri);
            String pipelineDoc = pipelineYaml(pipelineId);

            Map<String, String> resources = new LinkedHashMap<>();
            resources.put(SOURCE_ID + ".tap.yml", sourceDoc);
            resources.put(TARGET_ID + ".tap.yml", targetDoc);
            resources.put(pipelineId + ".tap.yml", pipelineDoc);
            control.apply(resources);
            control.discoverSchema(SOURCE_ID, "postgres", discoveryConfig(pg));

            List<Map<String, Object>> previewEvents = control.preview(
                    pipelineId, "out", 5, "pred-sample-" + suffix,
                    List.of(new ControlPlane.PreviewDraft(SOURCE_ID + ".tap.yml", sourceDoc),
                            new ControlPlane.PreviewDraft(TARGET_ID + ".tap.yml", targetDoc),
                            new ControlPlane.PreviewDraft(pipelineId + ".tap.yml", pipelineDoc)));
            assertThat(previewEvents)
                    .extracting(event -> event.get("kind"))
                    .as("preview must complete without failing on superset predicates: %s", previewEvents)
                    .contains("run.completed")
                    .doesNotContain("run.failed");

            // The child has no database primary key. Select the fixture's stable replica key explicitly.
            String capture = (String) control.srsDetails(SOURCE_ID, "").get("capture");
            String replicaPath = "/api/sources/" + SOURCE_ID + "/srs/replicas/" + DISCHARGE_TABLE + "?capture=" + capture;
            Await.until("the saved PostgreSQL capture exposes its replica settings", TIMEOUT,
                    () -> control.sourceResponse("GET", replicaPath, null, null).statusCode() == 200,
                    () -> control.srsDetails(SOURCE_ID, "").toString());
            control.sourceRequest("PUT", replicaPath,
                    Map.of("enabled", true, "rowKey", Map.of("kind", "SELECTED",
                            "fields", List.of("hospital_code", "case_no", "create_dtm"))), null, 200);
            control.lifecycle(pipelineId, LifecycleVerb.START);

            Document initial = awaitCase(control, mongo, targetUri, "C001",
                    doc -> dischargeSpecialties(doc).equals(List.of("SPEC53"))
                            && patientNameOf(doc) != null,
                    "initial snapshot did not filter Discharge to SPEC53 and attach matching Patient");
            assertThat(patientNameOf(initial)).isEqualTo("Alice KWH");

            Document mismatchedRef = awaitCase(control, mongo, targetUri, "C002",
                    doc -> doc.get("Discharge") instanceof List<?> list && list.isEmpty()
                            && !doc.containsKey("Patient"),
                    "referenced Patient with mismatched hospital_code should be omitted and NULL specialty must not match");
            assertThat(mismatchedRef)
                    .containsEntry("Discharge", List.of())
                    .doesNotContainKey("Patient");

            updateParentSpecialty(pg, "KWH", "C001", "SPEC99");
            Document switched = awaitCase(control, mongo, targetUri, "C001",
                    doc -> dischargeSpecialties(doc).equals(List.of("SPEC99")),
                    "parent CDC update to SPEC99 did not switch Discharge array dynamically");
            assertThat(dischargeSpecialties(switched)).containsExactly("SPEC99");
        }
    }

    private Document awaitCase(ControlPlane control, MongoEndpoints mongo, String targetUri,
            String caseNo, Predicate<Document> reached, String failureMessage) {
        AtomicReference<Document> last = new AtomicReference<>();
        Await.until(failureMessage, TIMEOUT, () -> {
            for (Document doc : mongo.documents(EndpointAddress.uri(targetUri), CASE_TABLE)) {
                if (caseNo.equals(String.valueOf(doc.get("case_no")))) {
                    last.set(doc);
                }
            }
            Document current = last.get();
            return current != null && reached.test(current);
        }, () -> "case " + caseNo + " is " + last.get()
                + System.lineSeparator() + "  pipeline state: " + control.state(pipelineId)
                + ", error count: " + control.errorCount(pipelineId)
                + System.lineSeparator() + "  logs: " + control.logs(pipelineId));
        return last.get();
    }

    private static List<String> dischargeSpecialties(Document doc) {
        if (!(doc.get("Discharge") instanceof List<?> list)) {
            return List.of();
        }
        List<String> specs = new ArrayList<>();
        for (Object item : list) {
            if (item instanceof Document d && d.get("specialty") != null) {
                specs.add(String.valueOf(d.get("specialty")));
            }
        }
        return specs;
    }

    private static String patientNameOf(Document doc) {
        if (doc.get("Patient") instanceof Document patient && patient.get("patient_name") != null) {
            return String.valueOf(patient.get("patient_name"));
        }
        return null;
    }

    private static void seedPostgres(Map<String, Object> pg) throws Exception {
        try (Connection conn = SharedPostgres.connect(pg); Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + DISCHARGE_TABLE);
            st.execute("DROP TABLE IF EXISTS " + PATIENT_TABLE);
            st.execute("DROP TABLE IF EXISTS " + CASE_TABLE);

            st.execute("CREATE TABLE " + CASE_TABLE + " ("
                    + "hospital_code VARCHAR(16) NOT NULL, "
                    + "case_no VARCHAR(32) NOT NULL, "
                    + "patient_key VARCHAR(32), "
                    + "last_specialty VARCHAR(32), "
                    + "PRIMARY KEY (hospital_code, case_no))");
            st.execute("ALTER TABLE " + CASE_TABLE + " REPLICA IDENTITY FULL");

            st.execute("CREATE TABLE " + DISCHARGE_TABLE + " ("
                    + "hospital_code VARCHAR(16) NOT NULL, "
                    + "case_no VARCHAR(32) NOT NULL, "
                    + "specialty VARCHAR(32), "
                    + "create_dtm VARCHAR(32) NOT NULL)");
            st.execute("ALTER TABLE " + DISCHARGE_TABLE + " REPLICA IDENTITY FULL");

            st.execute("CREATE TABLE " + PATIENT_TABLE + " ("
                    + "patient_key VARCHAR(32) PRIMARY KEY, "
                    + "hospital_code VARCHAR(16) NOT NULL, "
                    + "patient_name VARCHAR(64) NOT NULL)");
            st.execute("ALTER TABLE " + PATIENT_TABLE + " REPLICA IDENTITY FULL");

            st.execute("INSERT INTO " + PATIENT_TABLE
                    + " VALUES ('P1', 'KWH', 'Alice KWH'), ('P2', 'OTHER', 'Bob Other')");
            st.execute("INSERT INTO " + CASE_TABLE
                    + " VALUES ('KWH', 'C001', 'P1', 'SPEC53'), ('KWH', 'C002', 'P2', NULL)");
            st.execute("INSERT INTO " + DISCHARGE_TABLE
                    + " VALUES ('KWH', 'C001', 'SPEC53', '2026-01-01T00:00:00Z'),"
                    + " ('KWH', 'C001', 'SPEC99', '2026-01-02T00:00:00Z'),"
                    + " ('KWH', 'C002', NULL, '2026-01-03T00:00:00Z')");
        }
    }

    private static void updateParentSpecialty(Map<String, Object> pg, String hospitalCode,
            String caseNo, String newSpecialty) throws Exception {
        try (Connection conn = SharedPostgres.connect(pg);
                PreparedStatement ps = conn.prepareStatement(
                        "UPDATE " + CASE_TABLE + " SET last_specialty = ? WHERE hospital_code = ? AND case_no = ?")) {
            ps.setString(1, newSpecialty);
            ps.setString(2, hospitalCode);
            ps.setString(3, caseNo);
            ps.executeUpdate();
        }
    }

    private static Map<String, Object> discoveryConfig(Map<String, Object> settings) {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("host", settings.get("host"));
        config.put("port", settings.get("port"));
        config.put("database", settings.get("database"));
        config.put("schema", "public");
        config.put("user", settings.get("username"));
        config.put("password", settings.get("password"));
        return config;
    }

    private static String sourceYaml(Map<String, Object> settings) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: postgres
                config: { host: %s, port: %s, database: %s, schema: public, user: %s, password: %s }
                mode: cdc
                tables: [ %s, %s, %s ]
                """
                .formatted(SOURCE_ID, settings.get("host"), settings.get("port"), settings.get("database"),
                        settings.get("username"), settings.get("password"),
                        CASE_TABLE, DISCHARGE_TABLE, PATIENT_TABLE);
    }

    private static String targetYaml(String targetUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """
                .formatted(TARGET_ID, targetUri);
    }

    private static String pipelineYaml(String id) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                transforms:
                  - id: case_doc
                    type: nest
                    from: { c: %s, d: %s, p: %s }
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
                serve:
                  from: case_doc
                  sync:
                    - id: out
                      source: %s
                      write_mode: upsert
                """
                .formatted(id, SOURCE_ID, CASE_TABLE, DISCHARGE_TABLE, PATIENT_TABLE, TARGET_ID);
    }
}
