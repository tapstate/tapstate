package io.tapstate.core.dsl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.Resource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * An upsert matches a write to an existing row by that row's key. A table that declares no key
 * cannot answer "which row is this", so a connector asked to upsert into it writes something - and
 * what it writes is not what the pipeline meant. Nothing downstream reports that, which is why the
 * refusal belongs here, before anything runs, rather than in whatever the target ends up holding.
 *
 * <p>These cases all judge the write mode against a discovered key, so every source they read has
 * been discovered. A source nobody discovered is a different situation and is judged as such: this
 * rule says nothing about a table it never saw.
 */
class WriteKeyRulesTest {

    private static final String SOURCE = """
            version: tapstate/v1
            kind: source
            id: src_orders
            connector: mysql
            config: { host: 10.10.0.5, username: u, password: p }
            mode: cdc
            tables: [ orders ]
            """;

    private static List<Resource> batch(String... documents) {
        DslParser parser = new DslParser();
        List<Resource> resources = new ArrayList<>();
        resources.add(parser.parse(SOURCE));
        for (String document : documents) {
            resources.add(parser.parse(document));
        }
        return resources;
    }

    /** A pipeline syncing to a target, written with the given {@code write_mode:} line. */
    private static String pipeline(String writeModeLine) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: orders_out
                source: src_orders
                serve:
                  from: orders
                  sync: [ { id: out, source: src_orders%s } ]
                """.formatted(writeModeLine);
    }

    /** The source's one discovered table, holding the given key. */
    private static Map<String, List<DiscoveredTable>> model(List<String> primaryKey) {
        Map<String, TapstateType> columns = new LinkedHashMap<>();
        columns.put("id", TapstateType.INT64);
        columns.put("amount", TapstateType.DECIMAL);
        return Map.of("src_orders", List.of(new DiscoveredTable("orders", columns, primaryKey, null)));
    }

    /**
     * A keyless table the pipeline does not read cannot refuse the pipeline.
     *
     * <p>The discovered model holds every table the source resolves to, and a source selecting several
     * - or selecting none, which is how the whole database is read - puts them all in the map. Judging
     * all of them refuses an apply over a table this pipeline never reads and never writes, naming a
     * table no edit to the pipeline can do anything about. On the database this rule was written for,
     * that is 225 tables that have nothing to do with the one being synced.
     *
     * <p>The tables that reach the serve block are what the write is made of, so those are what is
     * judged - resolved the same way the row-expression rules resolve theirs.
     */
    @Test
    @DisplayName("a keyless table elsewhere in the source does not refuse a pipeline that reads another")
    void aKeylessTableThePipelineDoesNotReadIsNotJudged() {
        Map<String, TapstateType> columns = new LinkedHashMap<>();
        columns.put("id", TapstateType.INT64);
        Map<String, List<DiscoveredTable>> discovered = Map.of("src_orders", List.of(
                new DiscoveredTable("orders", columns, List.of("id"), null),
                new DiscoveredTable("events", columns, List.of(), null)));

        assertThatCode(() -> WriteKeyRules.validate(
                batch(pipeline(", write_mode: upsert")), discovered))
                .doesNotThrowAnyException();
    }

    /** The same model, read the other way round: the keyless table is the one being served. */
    @Test
    @DisplayName("the keyless table is still refused when it is the one the pipeline reads")
    void theKeylessTableIsStillRefusedWhenItIsTheOneRead() {
        Map<String, TapstateType> columns = new LinkedHashMap<>();
        columns.put("id", TapstateType.INT64);
        Map<String, List<DiscoveredTable>> discovered = Map.of("src_orders", List.of(
                new DiscoveredTable("orders", columns, List.of("id"), null),
                new DiscoveredTable("events", columns, List.of(), null)));
        String servesEvents = """
                version: tapstate/v1
                kind: pipeline
                id: events_out
                source: src_orders
                serve:
                  from: events
                  sync: [ { id: out, source: src_orders, write_mode: upsert } ]
                """;

        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(batch(servesEvents), discovered));

        assertThat(thrown).isNotNull();
        assertThat(thrown.args()).containsEntry("table", "events");
    }

    @Test
    @DisplayName("upsert into a table whose source declares no key is refused, naming the table")
    void upsertWithoutAKeyIsRefused() {
        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(batch(pipeline(", write_mode: upsert")), model(List.of())));

        assertThat(thrown).isNotNull();
        assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
        assertThat(thrown.args()).containsEntry("table", "orders");
    }

    /**
     * The default is upsert, and it is written by leaving the field out - so a pipeline that never
     * mentions a write mode is exactly the one a stranger writes. A rule that only fired on the
     * spelled-out form would miss the common case entirely.
     */
    @Test
    @DisplayName("a sync with no write mode at all is judged as the upsert it defaults to")
    void anAbsentWriteModeIsJudgedAsUpsert() {
        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(batch(pipeline("")), model(List.of())));

        assertThat(thrown).isNotNull();
        assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
    }

    /**
     * Append never matches a write to an existing row, so it has no use for a key. Refusing it would
     * turn a legitimate way of writing a keyless table into an error.
     */
    @Test
    @DisplayName("append into the same keyless table is allowed")
    void appendWithoutAKeyIsAllowed() {
        assertThatCode(() -> WriteKeyRules.validate(
                batch(pipeline(", write_mode: append")), model(List.of())))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("upsert into a table that declares a key is allowed")
    void upsertWithAKeyIsAllowed() {
        assertThatCode(() -> WriteKeyRules.validate(
                batch(pipeline(", write_mode: upsert")), model(List.of("id"))))
                .doesNotThrowAnyException();
    }

    /**
     * Absent is not empty. A source nobody discovered contributes no tables, and this rule has
     * nothing to say about tables it never saw - reporting "this table has no key" about one of them
     * would be inventing a fact. The discovery obligation is a separate rule's concern.
     */
    @Test
    @DisplayName("a source that was never discovered is not reported as a table without a key")
    void anUndiscoveredSourceIsNotReported() {
        assertThatCode(() -> WriteKeyRules.validate(
                batch(pipeline(", write_mode: upsert")), Map.of()))
                .doesNotThrowAnyException();
    }

    private static final String HOSPITAL_SOURCE = """
            version: tapstate/v1
            kind: source
            id: HPI
            connector: postgres
            config: { host: 10.10.0.5, username: u, password: p }
            mode: cdc
            """;

    private static List<Resource> hospitalBatch(String... documents) {
        DslParser parser = new DslParser();
        List<Resource> resources = new ArrayList<>();
        resources.add(parser.parse(HOSPITAL_SOURCE));
        for (String document : documents) {
            resources.add(parser.parse(document));
        }
        return resources;
    }

    private static Map<String, List<DiscoveredTable>> hospitalModel(
            List<String> caseKey, List<String> dischargeKey) {
        Map<String, TapstateType> caseCols = new LinkedHashMap<>();
        caseCols.put("hospital_code", TapstateType.STRING);
        caseCols.put("case_no", TapstateType.STRING);
        Map<String, TapstateType> dischargeCols = new LinkedHashMap<>();
        dischargeCols.put("hospital_code", TapstateType.STRING);
        dischargeCols.put("case_no", TapstateType.STRING);
        dischargeCols.put("specialty", TapstateType.STRING);
        return Map.of("HPI", List.of(
                new DiscoveredTable("cpi_case", caseCols, caseKey, null),
                new DiscoveredTable("discharge_information", dischargeCols, dischargeKey, null)));
    }

    @Test
    @DisplayName("nest write-key validation uses the root key for the sink, not the embedded child key")
    void nestWriteKeyValidationUsesTheRootKey() {
        // Nest validation separately checks that the embedded child has a usable identity or an explicit arrayKey.
        String p = """
                version: tapstate/v1
                kind: pipeline
                id: case_doc
                source: HPI
                transforms:
                  - id: case_nest
                    type: nest
                    from:
                      root: HPI.cpi_case
                      child: HPI.discharge_information
                    root:
                      from: root
                      embed:
                        - from: child
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: object
                          path: discharge_information
                serve:
                  from: case_nest
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        assertThatCode(() -> WriteKeyRules.validate(
                hospitalBatch(p), hospitalModel(List.of("hospital_code", "case_no"), List.of())))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("nest declaring an explicit root key is allowed even when the root table has no source key")
    void nestWithExplicitRootKeyOverKeylessRootIsAllowed() {
        String p = """
                version: tapstate/v1
                kind: pipeline
                id: case_doc
                source: HPI
                transforms:
                  - id: case_nest
                    type: nest
                    from:
                      root: HPI.cpi_case
                      child: HPI.discharge_information
                    root:
                      from: root
                      key: [hospital_code, case_no]
                      embed:
                        - from: child
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: array
                          path: discharge_information
                          key: [hospital_code, case_no, specialty]
                serve:
                  from: case_nest
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        assertThatCode(() -> WriteKeyRules.validate(
                hospitalBatch(p), hospitalModel(List.of(), List.of())))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("nest without an explicit root key still refuses a keyless root table")
    void nestWithoutRootKeyOverKeylessRootIsRefused() {
        String p = """
                version: tapstate/v1
                kind: pipeline
                id: case_doc
                source: HPI
                transforms:
                  - id: case_nest
                    type: nest
                    from:
                      root: HPI.cpi_case
                      child: HPI.discharge_information
                    root:
                      from: root
                      embed:
                        - from: child
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: object
                          path: discharge_information
                serve:
                  from: case_nest
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(
                        hospitalBatch(p), hospitalModel(List.of(), List.of("hospital_code", "case_no"))));

        assertThat(thrown).isNotNull();
        assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
        assertThat(thrown.args()).containsEntry("table", "cpi_case").containsEntry("source", "HPI");
    }

    @Test
    @DisplayName("nest preceded and followed by row transforms checks only its root branch")
    void nestThroughRowTransformsFollowsOnlyTheRootBranch() {
        String p = """
                version: tapstate/v1
                kind: pipeline
                id: case_doc
                source: HPI
                transforms:
                  - id: active_cases
                    type: filter
                    from: HPI.cpi_case
                    expr: "after.hospital_code != ''"
                  - id: case_nest
                    type: nest
                    from:
                      root: active_cases
                      child: HPI.discharge_information
                    root:
                      from: root
                      embed:
                        - from: child
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: object
                          path: discharge_information
                  - id: shaped
                    type: map
                    from: case_nest
                    fields:
                      hospital_code: $hospital_code
                serve:
                  from: shaped
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        assertThatCode(() -> WriteKeyRules.validate(
                hospitalBatch(p), hospitalModel(List.of("hospital_code", "case_no"), List.of())))
                .doesNotThrowAnyException();

        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(
                        hospitalBatch(p), hospitalModel(List.of(), List.of("hospital_code", "case_no"))));

        assertThat(thrown).isNotNull();
        assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
        assertThat(thrown.args()).containsEntry("table", "cpi_case");
    }

    @Test
    @DisplayName("reusable aggregate transform definition over a keyless source is allowed on upsert")
    void reusableAggregateTransformOverKeylessSourceIsAllowed() {
        String transformDef = """
                version: tapstate/v1
                kind: transform
                id: shared_discharge_count
                type: aggregate
                key: [hospital_code, case_no, specialty]
                groupBy:
                  hospital_code: $hospital_code
                fields:
                  total: { count: true }
                """;
        String p = """
                version: tapstate/v1
                kind: pipeline
                id: case_counts_use
                source: HPI
                transforms:
                  - id: by_hospital
                    use: shared_discharge_count
                    from: HPI.discharge_information
                serve:
                  from: by_hospital
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        assertThatCode(() -> WriteKeyRules.validate(
                hospitalBatch(transformDef, p),
                hospitalModel(List.of(), List.of())))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("join with a keyed driving table and a keyless dimension table is allowed on upsert")
    void joinWithKeyedFactAndKeylessDimensionIsAllowed() {
        String bareAliasJoin = """
                version: tapstate/v1
                kind: pipeline
                id: case_join
                source: HPI
                transforms:
                  - id: joined
                    type: join
                    from:
                      c: HPI.cpi_case
                      d: HPI.discharge_information
                    engine: builtin
                    sql: |
                      SELECT c.hospital_code, c.case_no, d.specialty
                      FROM c LEFT JOIN d
                        ON c.hospital_code = d.hospital_code AND c.case_no = d.case_no
                serve:
                  from: joined
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;
        String aliasedTableJoin = """
                version: tapstate/v1
                kind: pipeline
                id: case_aliased_table_join
                source: HPI
                transforms:
                  - id: joined
                    type: join
                    from:
                      c: HPI.cpi_case
                      d: HPI.discharge_information
                    engine: builtin
                    sql: |
                      SELECT c.hospital_code, c.case_no, d.specialty
                      FROM cpi_case AS c LEFT JOIN discharge_information AS d
                        ON c.hospital_code = d.hospital_code AND c.case_no = d.case_no
                serve:
                  from: joined
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;
        String rightJoin = """
                version: tapstate/v1
                kind: pipeline
                id: case_right_join
                source: HPI
                transforms:
                  - id: joined
                    type: join
                    from:
                      c: HPI.cpi_case
                      d: HPI.discharge_information
                    engine: builtin
                    sql: |
                      SELECT c.hospital_code, c.case_no, d.specialty
                      FROM d RIGHT JOIN c
                        ON d.hospital_code = c.hospital_code AND d.case_no = c.case_no
                serve:
                  from: joined
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        Map<String, List<DiscoveredTable>> keyedFact =
                hospitalModel(List.of("hospital_code", "case_no"), List.of());
        assertThatCode(() -> WriteKeyRules.validate(hospitalBatch(bareAliasJoin), keyedFact))
                .doesNotThrowAnyException();
        assertThatCode(() -> WriteKeyRules.validate(hospitalBatch(aliasedTableJoin), keyedFact))
                .doesNotThrowAnyException();
        assertThatCode(() -> WriteKeyRules.validate(hospitalBatch(rightJoin), keyedFact))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("join naming an undeclared SQL alias does not narrow write-key checks past the keyless table")
    void joinWithUndeclaredSqlAliasIsNotNarrowedToFactOnly() {
        List<String> undeclaredSqls = List.of(
                """
                SELECT cs.hospital_code, cs.case_no, ds.specialty
                FROM c AS cs LEFT JOIN d AS ds
                  ON cs.hospital_code = ds.hospital_code AND cs.case_no = ds.case_no
                """,
                """
                SELECT c.hospital_code, c.case_no, ds.specialty
                FROM c LEFT JOIN d AS ds
                  ON c.hospital_code = ds.hospital_code AND c.case_no = ds.case_no
                """,
                """
                SELECT C.hospital_code, C.case_no, D.specialty
                FROM C LEFT JOIN D
                  ON C.hospital_code = D.hospital_code AND C.case_no = D.case_no
                """);
        Map<String, List<DiscoveredTable>> keyedFact =
                hospitalModel(List.of("hospital_code", "case_no"), List.of());

        for (String sql : undeclaredSqls) {
            String pipelineYaml = """
                    version: tapstate/v1
                    kind: pipeline
                    id: case_undeclared_join
                    source: HPI
                    transforms:
                      - id: joined
                        type: join
                        from:
                          c: HPI.cpi_case
                          d: HPI.discharge_information
                        engine: builtin
                        sql: |
                    %s
                    serve:
                      from: joined
                      sync: [ { id: out, source: HPI, write_mode: upsert } ]
                    """.formatted(sql.indent(10));

            DslException thrown = catchThrowableOfType(DslException.class,
                    () -> WriteKeyRules.validate(hospitalBatch(pipelineYaml), keyedFact));

            assertThat(thrown).isNotNull();
            assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
            assertThat(thrown.args()).containsEntry("table", "discharge_information");
        }

        io.tapstate.core.model.FromRef cRef = io.tapstate.core.model.FromRef.literal("HPI.cpi_case");
        io.tapstate.core.model.FromRef dRef = io.tapstate.core.model.FromRef.literal("HPI.discharge_information");
        io.tapstate.core.model.TransformBody.Join unparsable = new io.tapstate.core.model.TransformBody.Join(
                io.tapstate.core.model.JoinEngine.BUILTIN, "NOT VALID SQL");
        assertThat(Wiring.writeKeyInputs(
                new io.tapstate.core.model.FromClause.Flow(List.of(cRef, dRef)), unparsable))
                .containsExactly(cRef, dRef);
        assertThat(Wiring.writeKeyInputs(
                new io.tapstate.core.model.FromClause.Aliases(Map.of("c", cRef, "d", dRef)), unparsable))
                .containsExactlyInAnyOrder(cRef, dRef);
    }

    @Test
    @DisplayName("join with a keyless driving table and a keyed dimension table is refused naming the driving table")
    void joinWithKeylessFactAndKeyedDimensionIsRefused() {
        String rightJoin = """
                version: tapstate/v1
                kind: pipeline
                id: case_right_join
                source: HPI
                transforms:
                  - id: joined
                    type: join
                    from:
                      c: HPI.cpi_case
                      d: HPI.discharge_information
                    engine: builtin
                    sql: |
                      SELECT c.hospital_code, c.case_no, d.specialty
                      FROM d RIGHT JOIN c
                        ON d.hospital_code = c.hospital_code AND d.case_no = c.case_no
                serve:
                  from: joined
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(
                        hospitalBatch(rightJoin),
                        hospitalModel(List.of(), List.of("hospital_code", "case_no"))));

        assertThat(thrown).isNotNull();
        assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
        assertThat(thrown.args()).containsEntry("table", "cpi_case");
    }

    @Test
    @DisplayName("aggregate over a keyless source is allowed on upsert because its output is self-keyed")
    void aggregateOverKeylessSourceIsAllowed() {
        String grouped = """
                version: tapstate/v1
                kind: pipeline
                id: case_counts
                source: HPI
                transforms:
                  - id: by_hospital
                    type: aggregate
                    from: HPI.discharge_information
                    key: [hospital_code, case_no, specialty]
                    groupBy:
                      hospital_code: $hospital_code
                    fields:
                      total: { count: true }
                serve:
                  from: by_hospital
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;
        String global = """
                version: tapstate/v1
                kind: pipeline
                id: case_total
                source: HPI
                transforms:
                  - id: all_discharges
                    type: aggregate
                    from: HPI.discharge_information
                    key: [hospital_code, case_no, specialty]
                    fields:
                      total: { count: true }
                serve:
                  from: all_discharges
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        Map<String, List<DiscoveredTable>> keyless = hospitalModel(List.of(), List.of());
        assertThatCode(() -> WriteKeyRules.validate(hospitalBatch(grouped), keyless))
                .doesNotThrowAnyException();
        assertThatCode(() -> WriteKeyRules.validate(hospitalBatch(global), keyless))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("union of a valid nest and a direct keyless table still refuses the direct keyless table")
    void unionWithDirectKeylessTableStillRefusesDirectTable() {
        Map<String, TapstateType> cols = new LinkedHashMap<>();
        cols.put("hospital_code", TapstateType.STRING);
        cols.put("case_no", TapstateType.STRING);
        Map<String, List<DiscoveredTable>> discovered = Map.of("HPI", List.of(
                new DiscoveredTable("cpi_case", cols, List.of("hospital_code", "case_no"), null),
                new DiscoveredTable("discharge_information", cols, List.of(), null),
                new DiscoveredTable("audit_events", cols, List.of(), null)));
        String p = """
                version: tapstate/v1
                kind: pipeline
                id: mixed_union
                source: HPI
                transforms:
                  - id: case_nest
                    type: nest
                    from:
                      root: HPI.cpi_case
                      child: HPI.discharge_information
                    root:
                      from: root
                      embed:
                        - from: child
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: object
                          path: discharge_information
                  - id: combined
                    type: union
                    from: [case_nest, HPI.audit_events]
                serve:
                  from: combined
                  sync: [ { id: out, source: HPI, write_mode: upsert } ]
                """;

        DslException thrown = catchThrowableOfType(DslException.class,
                () -> WriteKeyRules.validate(hospitalBatch(p), discovered));

        assertThat(thrown).isNotNull();
        assertThat(thrown.code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
        assertThat(thrown.args()).containsEntry("table", "audit_events");
    }
}
