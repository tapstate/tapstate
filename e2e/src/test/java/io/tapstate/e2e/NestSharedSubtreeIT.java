package io.tapstate.e2e;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static io.tapstate.e2e.NestSiblingRelationsIT.checkIds;
import static io.tapstate.e2e.NestSiblingRelationsIT.unique;
import static org.assertj.core.api.Assertions.assertThat;

class NestSharedSubtreeIT {
    @ParameterizedTest
    @EnumSource(Tiers.class)
    void snapshotOnlyUsesBothSidesOfEachRelation(Tiers tier, @TempDir Path directory) throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.seed();
            test.sql("ALTER TABLE cases ADD source_note VARCHAR(50) DEFAULT 'private-root'");
            test.sql("ALTER TABLE patients ADD source_memo VARCHAR(50) DEFAULT 'private-child'");
            test.sql("ALTER TABLE hospital_data ADD source_description VARCHAR(50) DEFAULT 'private-detail'");
            test.prepare("cases, patients, hospital_data, visits, payments, patient_ext");
            var definition = NestRelationFixture.example("case_documents")
                    .replace("snapshot_and_cdc", "snapshot_only");
            test.publish("case_documents", "cases", definition, false);
            Await.until("snapshot-only Nest completion", java.time.Duration.ofSeconds(90),
                    () -> test.control.state("case_documents")
                            .filter(io.tapstate.core.lifecycle.PipelineState.COMPLETED::equals).isPresent(),
                    () -> test.control.state("case_documents") + " " + test.control.failure("case_documents"));
            check(test, test.rows());
            var first = test.rows();
            assertThat(first.toString()).contains("private-root", "private-child", "private-detail");
            test.verifyRelationState();
            var replicas = test.replicaIdentities();
            test.sql("UPDATE payments SET amount=65 WHERE payment_id='M1'");
            String next = "other_cases";
            test.publish(next, "peer_cases", definition.replace("id: case_documents", "id: " + next)
                    .replace("- source: documents", "- source: documents\n      rename: { prefix: peer_ }"), false);
            Await.until("second snapshot-only Nest completion", java.time.Duration.ofSeconds(90),
                    () -> test.control.state(next)
                            .filter(io.tapstate.core.lifecycle.PipelineState.COMPLETED::equals).isPresent(),
                    () -> test.control.state(next) + " " + test.control.failure(next));
            assertThat(test.replicaIdentities()).isEqualTo(replicas);
            check(test, test.rows());
            test.verifyRelationState();
            test.control.stop(next, true);
            Await.until("reset only the second pipeline", java.time.Duration.ofSeconds(60),
                    () -> test.control.state(next).orElse(null) == io.tapstate.core.lifecycle.PipelineState.STOPPED,
                    () -> test.control.state(next) + " " + test.control.failure(next));
            assertThat(test.replicaIdentities()).isEqualTo(replicas);
            test.control.startAnswering(next, "target-not-empty", "clear");
            Await.until("repeat the finite load", java.time.Duration.ofSeconds(90),
                    () -> test.control.state(next).orElse(null) == io.tapstate.core.lifecycle.PipelineState.COMPLETED,
                    () -> test.control.state(next) + " " + test.control.failure(next));
            check(test, test.rows());
            test.verifyRelationState();
            assertThat(test.replicaIdentities()).isEqualTo(replicas);
            assertThat(test.rows("cases")).containsExactlyInAnyOrderElementsOf(first);
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aRegionBelowASharedPatientRefreshesOnlyTheCasesThatReferenceIt(Tiers tier, @TempDir Path directory)
            throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.seed();
            test.sql("CREATE TABLE regions (region_id VARCHAR(16) PRIMARY KEY, district VARCHAR(16))");
            test.sql("INSERT INTO regions VALUES ('N1','north'),('N2','south')");
            test.prepare("cases, patients, hospital_data, visits, payments, patient_ext, regions");
            var definition = NestRelationFixture.example("case_documents")
                    .replace("extension: patient_ext", "extension: patient_ext\n      region: regions")
                    .replace("            - from: record", "            - from: region\n"
                            + "              key: [region_id]\n              on: {region_id: patient_no}\n"
                            + "              as: object\n              path: region\n            - from: record");
            test.publish("case_documents", "cases", definition, false);
            test.landed(7);
            checkRegions(test, "north");
            test.change("regions", "UPDATE regions SET district='east' WHERE region_id='N1'", "H1/7", "H2/7");
            checkRegions(test, "east");
        }
    }

    private static void checkRegions(NestRelationFixture test, String expected) throws SQLException {
        var rows = test.rows();
        check(test, rows);
        for (var row : rows) {
            var patient = row.get("patient", org.bson.Document.class);
            assertThat(patient.get("region", org.bson.Document.class).getString("district"))
                    .isEqualTo("P1".equals(row.get("patient_id")) ? expected : "south");
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void sharedPatientsMoveWithoutMultiplyingVisitsOrPayments(Tiers tier, @TempDir Path directory) throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.seed();
            test.sql("INSERT INTO patients VALUES ('P9','N9')");
            test.sql("INSERT INTO payments VALUES ('M3','N9',100),('M4','N9',200)");
            test.prepare("cases, patients, hospital_data, visits, payments, patient_ext");
            var preview = test.publish("case_documents", "cases",
                    NestRelationFixture.example("case_documents"), true);
            test.landed(6);
            check(test, preview);
            check(test, test.rows());
            test.change("visits", "INSERT INTO visits VALUES ('V3','N1')", "H1/7", "H2/7");
            check(test, test.rows());
            test.change("payments", "UPDATE payments SET patient_no='N2' WHERE payment_id='M1'",
                    "H1/7", "H2/7", "H1/8");
            check(test, test.rows());
            test.change("patient_ext", "DELETE FROM patient_ext WHERE ext_id='E1'", "H1/7", "H2/7");
            check(test, test.rows());
            test.change("patients", "DELETE FROM patients WHERE patient_id='P1'", "H1/7", "H2/7");
            check(test, test.rows());
            test.change("patients", "INSERT INTO patients VALUES ('P1','N1')", "H1/7", "H2/7");
            check(test, test.rows());
            test.restart();
            test.change("cases", "UPDATE cases SET patient_id='P9' WHERE hospital_code='H1' AND case_no='7'", "H1/7");
            check(test, test.rows());
            test.change("payments", "UPDATE payments SET amount=25 WHERE payment_id='M3'", "H1/7");
            check(test, test.rows());
            test.change("patients", "UPDATE patients SET patient_no='N2' WHERE patient_id='P9'", "H1/7");
            check(test, test.rows());
            test.change("payments", "UPDATE payments SET amount=45 WHERE payment_id='M1'", "H1/7", "H1/8");
            check(test, test.rows());
        }
    }

    private static void check(NestRelationFixture test, List<?> rows) throws SQLException {
        // Two scalar subqueries keep independent many-valued inputs out of each other's aggregate.
        var expected = test.query("""
                SELECT c.hospital_code, c.case_no, c.patient_id, p.patient_no, x.tier,
                       (SELECT COUNT(*) FROM visits v WHERE v.patient_no=p.patient_no) AS visit_count,
                       (SELECT SUM(m.amount) FROM payments m WHERE m.patient_no=p.patient_no) AS paid
                FROM cases c LEFT JOIN patients p ON c.patient_id=p.patient_id
                LEFT JOIN patient_ext x ON x.owner_id=p.patient_id
                """);
        assertThat(rows).hasSize(expected.size());
        for (var row : expected) {
            var hospital = rows.stream().filter(item ->
                    row.get("hospital_code").equals(((Map<?, ?>) item).get("hospital_code"))).toList();
            var actual = unique(hospital, "case_no", row.getString("case_no"));
            assertThat(actual.get("patient_id")).isEqualTo(row.get("patient_id"));
            if (row.get("patient_no") == null) {
                assertThat(actual.containsKey("patient")).isFalse();
                continue;
            }
            var patient = (Map<?, ?>) actual.get("patient");
            assertThat(patient).as("%s", actual).isNotNull();
            assertThat(patient.get("patient_id")).isEqualTo(row.get("patient_id"));
            assertThat(patient.get("patient_no")).isEqualTo(row.get("patient_no"));
            assertThat(patient.containsKey("tier")).isEqualTo(row.get("tier") != null);
            assertThat(patient.get("tier")).isEqualTo(row.get("tier"));
            assertThat(patient.containsKey("paid")).as("%s", patient).isTrue();
            assertThat(patient.containsKey("payments")).isFalse();
            for (var name : List.of("paid", "visit_count")) {
                if (row.get(name) == null) assertThat(patient.get(name)).isNull();
                else assertThat(((Number) patient.get(name)).longValue()).as("%s in %s", name, patient)
                        .isEqualTo(row.get(name, Number.class).longValue());
            }
            checkIds(patient, "visits", "visit_id",
                    test.query("SELECT visit_id FROM visits WHERE patient_no=?", row.get("patient_no")));
            checkIds(patient, "hospital_data", "record_id",
                    test.query("SELECT record_id FROM hospital_data WHERE patient_id=?", row.get("patient_id")));
        }
    }
}
