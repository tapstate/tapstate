package io.tapstate.e2e;

import io.tapstate.core.lifecycle.PipelineState;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** All failures use distinct MySQL primary keys. Only the configured business identity may collide. */
class NestRelationConflictsIT {
    @ParameterizedTest
    @EnumSource(Tiers.class)
    void oneObjectCanDisappearAndReturnButTwoLiveMatchesStopDelivery(Tiers tier, @TempDir Path dir)
            throws Exception {
        single(tier, dir, "object", "TS0490044");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aFlatProjectionClearsBeforeAMultipleMatchStopsDelivery(Tiers tier, @TempDir Path dir)
            throws Exception {
        single(tier, dir, "flat", "TS0490014");
    }

    private void single(Tiers tier, Path dir, String shape, String code) throws Exception {
        try (var test = setup(tier, dir)) {
            String path = shape.equals("flat") ? "" : "path: detail";
            start(test, "physical", "as: " + shape + "\n          " + path);
            String field = shape.equals("flat") ? "note" : "detail";
            assertThat(test.rows()).allSatisfy(row -> assertThat(row).doesNotContainKey(field));
            test.change("details", "INSERT INTO details VALUES (11,1,1,1,'A','fixture-private')", "1");
            assertThat(test.rows()).filteredOn(row -> row.containsKey(field)).hasSize(1);
            test.change("details", "DELETE FROM details WHERE physical=11", "1");
            assertThat(test.rows()).allSatisfy(row -> assertThat(row).doesNotContainKey(field));
            test.change("details", "INSERT INTO details VALUES (11,1,1,1,'A','fixture-private')", "1");
            var failure = reject(test, "INSERT INTO details VALUES (12,2,1,2,'A','fixture-private')", code);
            assertThat(failure.params()).containsEntry("rows", "2");
            assertThat(failure.params().get("embedPath").toString())
                    .contains("d.owner", "r.id", "d.site", "r.region");
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void twoPhysicalRowsCannotClaimOneBusinessKeyEvenAcrossParents(Tiers tier, @TempDir Path dir)
            throws Exception {
        try (var test = setup(tier, dir)) {
            test.sql("INSERT INTO details VALUES (11,1,1,1,'A','fixture-private')");
            start(test, "business", "as: array\n          path: details");
            test.change("details", "UPDATE details SET note='edited' WHERE physical=11", "1");
            test.change("details", "DELETE FROM details WHERE physical=11", "1");
            test.change("details", "INSERT INTO details VALUES (12,1,2,2,'A','reused')", "2");
            test.restart();
            var failure = reject(test, "INSERT INTO details VALUES (13,1,1,3,'A','fixture-private')", "TS0490042");
            assertThat(failure.params()).containsEntry("alias", "d").containsEntry("fields", "business");
            assertThat(failure.params().get("table").toString()).contains("details");
            assertThat(failure.params().get("path").toString()).contains("details");
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void changingABusinessKeyCannotOverwriteTheOtherOwner(Tiers tier, @TempDir Path dir) throws Exception {
        try (var test = setup(tier, dir)) {
            test.sql("INSERT INTO details VALUES (11,1,1,1,'A','first'),(12,2,2,1,'A','second')");
            start(test, "business", "as: array\n          path: details");
            var failure = reject(test, "UPDATE details SET business=1 WHERE physical=12", "TS0490042");
            assertThat(failure.params()).containsEntry("fields", "business");
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void theInitialScanChecksIndependentOwnersBeforeFolding(Tiers tier, @TempDir Path dir) throws Exception {
        try (var test = setup(tier, dir)) {
            test.sql("INSERT INTO details VALUES (11,1,1,1,'A','first'),(12,1,2,1,'A','second')");
            publish(test, "business", "as: array\n          path: details");
            var failure = awaitFailure(test, "TS0490042");
            assertThat(failure.params()).containsEntry("fields", "business");
            // Either root may be rendered before the second owner is known, never both contributions.
            var visible = test.rows().stream().flatMap(row ->
                    row.getList("details", org.bson.Document.class, List.of()).stream()).toList();
            assertThat(visible).hasSizeLessThanOrEqualTo(1);
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void legacyArrayKeysAreLocalUntilTheSecondLineMovesIn(Tiers tier, @TempDir Path dir) throws Exception {
        local(tier, dir, "as: array\n          path: details");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aRollupChecksLegacyElementKeysBeforeFolding(Tiers tier, @TempDir Path dir) throws Exception {
        local(tier, dir, "as: rollup\n          rollup: { total: { count: true } }");
    }

    private void local(Tiers tier, Path dir, String shape) throws Exception {
        try (var test = setup(tier, dir)) {
            test.sql("INSERT INTO details VALUES (11,1,1,1,'A','first'),(12,2,2,1,'A','second')");
            start(test, "physical", shape + "\n          arrayKey: [line_no]");
            assertThat(test.rows()).hasSize(2).allSatisfy(row -> {
                if (row.containsKey("total")) assertThat(row.get("total", Number.class).longValue()).isOne();
                else assertThat((List<?>) row.get("details")).hasSize(1);
            });
            var failure = reject(test, "UPDATE details SET owner=1 WHERE physical=12", "TS0490043");
            assertThat(failure.params()).containsEntry("fields", "line_no");
        }
    }

    private NestRelationFixture setup(Tiers tier, Path dir) throws Exception {
        var test = new NestRelationFixture(tier, dir);
        try {
            test.sql("CREATE TABLE roots (id INT PRIMARY KEY, region VARCHAR(8))");
            test.sql("CREATE TABLE details (physical INT PRIMARY KEY, business INT, owner INT, line_no INT,"
                    + " site VARCHAR(8), note VARCHAR(32))");
            test.sql("INSERT INTO roots VALUES (1,'A'),(2,'A')");
            test.sql("INSERT INTO details VALUES (10,10,1,10,'B','excluded')");
            test.prepare("roots,details");
            return test;
        } catch (Exception | Error failure) {
            test.close();
            throw failure;
        }
    }

    private void start(NestRelationFixture test, String key, String shape) throws Exception {
        publish(test, key, shape);
        test.landed(2);
        assertThat(test.rows()).hasSize(2);
    }

    private void publish(NestRelationFixture test, String key, String shape) throws Exception {
        test.publish("conflicts", "roots", """
                version: tapstate/v1
                kind: pipeline
                id: conflicts
                source: relations
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: tree
                    type: nest
                    from: { r: roots, d: details }
                    root:
                      from: r
                      key: [id]
                      embed:
                        - from: d
                          key: [%s]
                          on: { owner: id, site: region }
                          trackKeyChanges: true
                          %s
                serve:
                  from: tree
                  sync:
                    - source: documents
                      write_mode: upsert
                      match_fields: [id]
                """.formatted(key, shape), false);
    }

    private ControlPlane.Failure reject(NestRelationFixture test, String mutation, String code) throws Exception {
        var original = test.rows();
        var writes = test.writes();
        var before = test.cut("details");
        test.sql(mutation);
        var failure = awaitFailure(test, code);
        var after = test.cut("details");
        System.out.printf("Conflict %s %s -> %s%n", failure, before, after);
        assertThat(after.head()).isGreaterThan(before.head());
        assertThat(after.ack()).isLessThan(after.head());
        assertThat(after.durable()).isLessThan(after.head());
        assertThat(test.writes()).isEqualTo(writes);
        assertThat(test.rows()).containsExactlyInAnyOrderElementsOf(original);
        return failure;
    }

    private ControlPlane.Failure awaitFailure(NestRelationFixture test, String code) {
        Await.until("the conflicting row to stop the pipeline",
                () -> test.control.state("conflicts").filter(PipelineState.FAILED::equals).isPresent(),
                () -> test.control.state("conflicts") + " " + test.control.failure("conflicts") + " " + test.rows());
        var failure = test.control.failure("conflicts").orElseThrow();
        assertThat(failure.code()).isEqualTo(code);
        var status = test.control.sourceResponse("GET", "/api/pipelines/conflicts/status", null, null, "en");
        assertThat(status.statusCode()).isEqualTo(200);
        var rendered = org.bson.Document.parse(status.body()).get("failure", org.bson.Document.class);
        assertThat(rendered.getString("code")).isEqualTo(code);
        String remedy = switch (code) {
            case "TS0490042" -> "Correct key";
            case "TS0490043" -> "Correct arrayKey";
            default -> "Narrow the on conditions";
        };
        assertThat(rendered.getString("solution")).contains(remedy);
        assertThat(rendered.getString("message")).doesNotContain("fixture-private", "Exception", "password");
        System.out.printf("Rendered %s %s%n", rendered.getString("message"), rendered.getString("solution"));
        assertThat(failure.toString()).doesNotContain("fixture-private", "Exception", "password");
        return failure;
    }
}
