package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.bson.Document;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Each test owns the source, installation, target database and connector attempt ledger. */
class NestHpiReplicaIT {
    private static final String PIPELINE = "mdm_case";
    private static final String HOSPITALS = "cpi_patient_hospital_data";
    private static final String PATIENTS = "cpi_patient";
    private static final Path INPUT = Path.of("src/test/resources/nest-hpi");
    private static final Duration WAIT = Duration.ofSeconds(120);

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void changingACompositeHospitalKeyRefreshesBothPatientGroups(Tiers tier, @TempDir Path directory)
            throws Exception {
        exercise(tier, directory, false);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void editingOneNoteAdvancesTheReplicaAndEveryRelatedCase(Tiers tier, @TempDir Path directory)
            throws Exception {
        exercise(tier, directory, true);
    }

    private void exercise(Tiers tier, Path directory, boolean note) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("postgres", "mongodb");
        String database = "hpi_" + UUID.randomUUID().toString().replace("-", "");
        var pg = SharedPostgres.settings(database);
        try (var connection = SharedPostgres.connect(pg);
                var sql = connection.createStatement();
                var databaseServer = databaseServer();
                var store = PreparedNativeStore.createOn(databaseServer).retainingConnectorDirectory();
                var mongo = MongoClients.create(store.cacheUri());
                var offsets = new NativeSrsDocuments(store)) {
            sql.execute(Files.readString(INPUT.resolve("seed.sql")));
            if (note) sql.execute("ALTER TABLE cpi_patient_hospital_data ADD COLUMN note varchar DEFAULT 'initial'");
            var cases = new Cases(sql, mongo.getDatabase(store.cacheDatabase()), mongo.getDatabase(database),
                    directory.resolve("writes"), offsets);
            long generation;
            String hash;
            try (var server = tier.launch(store)) {
                var control = new ControlPlane(server.baseUrl());
                store.loginAndAwaitBusiness(control);
                cases.publish(control, pg, databaseServer.getReplicaSetUrl(database));
                hash = control.contentHash(PIPELINE);
                generation = NativePipelineScopes.current(store, PIPELINE).stateGeneration();
                cases.check("full", "P1", "P2", "P3");
                cases.change(HOSPITALS, "INSERT INTO cpi_patient_hospital_data (patient_key,hospital_code)"
                        + " VALUES ('P1','H7')", "i", "P1");
                String key = " WHERE patient_key='P1' AND hospital_code='H7'";
                if (note) {
                    cases.change(HOSPITALS, "UPDATE cpi_patient_hospital_data SET note='corrected'" + key, "u", "P1");
                } else {
                    cases.change(HOSPITALS, "UPDATE cpi_patient_hospital_data SET hospital_code='H8'" + key, "di", "P1");
                }
                control.stop(PIPELINE, false);
                cases.await("stop retaining the three source bindings",
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.STOPPED);
            }
            try (var server = tier.launch(store)) {
                var control = new ControlPlane(server.baseUrl());
                store.loginAndAwaitBusiness(control);
                assertThat(control.contentHash(PIPELINE)).isEqualTo(hash);
                cases.resume(control);
                assertThat(NativePipelineScopes.current(store, PIPELINE).stateGeneration()).isEqualTo(generation);
                // No hospital event may repair the result after a cold restart.
                cases.change(PATIENTS, "UPDATE cpi_patient SET name='Alice' WHERE patient_key='P1'", "u", "P1");
                cases.change(HOSPITALS, "DELETE FROM cpi_patient_hospital_data WHERE patient_key='P1'"
                        + " AND hospital_code='" + (note ? "H7" : "H8") + "'", "d", "P1");
                cases.change(HOSPITALS, "UPDATE cpi_patient_hospital_data SET patient_key='P2'"
                        + " WHERE patient_key='P1' AND hospital_code='H2'", "di", "P1", "P2");
                cases.change(HOSPITALS, "DELETE FROM cpi_patient_hospital_data"
                        + " WHERE patient_key='P1' AND hospital_code='H1'", "d", "P1");
                cases.change(HOSPITALS, "INSERT INTO cpi_patient_hospital_data (patient_key,hospital_code)"
                        + " VALUES ('P1','H1')", "i", "P1");
                if (note) cases.rejectReplicaWrite(mongo.getDatabase("admin"));
            }
        }
    }

    private static org.testcontainers.containers.MongoDBContainer databaseServer() {
        var database = new org.testcontainers.containers.MongoDBContainer(SharedMongo.IMAGE)
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1");
        io.tapstate.testsupport.ContainerLabels.configure(database);
        database.start();
        return database;
    }

    private record Binding(String chain, String consumer, String capture, String collection,
                           long generation, long keyVersion) {}

    private record Progress(long head, long applied, long ack, long durable) {
        boolean caughtUp() {
            return head == applied && head == durable && (head == ack || (head == -1 && ack == Long.MIN_VALUE));
        }
    }

    private static final class Cases {
        private final java.sql.Statement sql;
        private final MongoDatabase cache;
        private final MongoDatabase target;
        private final Path writes;
        private final NativeSrsDocuments offsets;
        private final Map<String, Binding> bindings = new LinkedHashMap<>();
        private ControlPlane control;
        private int sent;

        Cases(java.sql.Statement sql, MongoDatabase cache, MongoDatabase target, Path writes, NativeSrsDocuments offsets) {
            this.sql = sql;
            this.cache = cache;
            this.target = target;
            this.writes = writes;
            this.offsets = offsets;
        }

        void publish(ControlPlane plane, Map<String, Object> pg, String uri) throws Exception {
            control = plane;
            control.registerConnector("postgres", ConnectorJars.bytesFor("postgres"));
            control.registerConnector("mongodb", ObservedMongoConnectorJar.observeRoots(ConnectorJars.bytesFor("mongodb"), writes));
            var config = new LinkedHashMap<>(pg);
            config.put("user", config.remove("username"));
            config.put("schema", "public");
            var workspace = new LinkedHashMap<String, String>();
            workspace.put("HPI.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: HPI
                    connector: postgres
                    config: {host: %s, port: %s, database: %s, schema: public, user: %s, password: %s}
                    mode: cdc
                    """.formatted(pg.get("host"), pg.get("port"), pg.get("database"), pg.get("username"), pg.get("password")));
            workspace.put("atlas_store.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: atlas_store
                    connector: mongodb
                    config: {uri: "%s"}
                    """.formatted(uri));
            control.apply(workspace);
            control.discoverSchema("HPI", "postgres", config);
            workspace.put("mdm_case.tap.yml", Files.readString(INPUT.resolve("mdm_case.tap.yml")));
            control.apply(workspace);
            control.startChecks(PIPELINE);
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            await("all four snapshots", () -> {
                var tables = control.snapshotTables(PIPELINE);
                return tables.size() == 4 && tables.values().stream().allMatch(TableSnapshot::landed);
            });
            bindings.putAll(currentBindings());
        }

        void resume(ControlPlane plane) {
            control = plane;
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            await("resume", () -> control.state(PIPELINE).orElse(null) == PipelineState.RUNNING);
            assertThat(currentBindings()).isEqualTo(bindings);
        }

        private Map<String, Binding> currentBindings() {
            var result = new LinkedHashMap<String, Binding>();
            for (var alias : List.of("input_root", "input_hosp", "HPI")) {
                var member = offsets.pipelineMembership(PIPELINE, alias);
                var id = member.get("_id", Document.class);
                var chain = id.getString("chain");
                var capture = offsets.chain(chain).getString("captureId");
                for (var table : member.getList("tables", String.class)) {
                    var row = replica(table, capture);
                    assertThat(result.put(table, new Binding(chain, id.getString("consumer"), capture,
                            row.getString("collection"), row.getLong("generation"), row.getLong("keyVersion")))).isNull();
                }
            }
            assertThat(result).containsOnlyKeys("cpi_case", PATIENTS, HOSPITALS, "discharge_information");
            return result;
        }

        private Document replica(String table, String capture) {
            return SystemCollections.SRS_REPLICA_CONTROL.on(cache).find(new Document("_id.table", table)
                    .append("_id.captureBinding", capture)).first();
        }

        private Map<String, Object> status(String table) {
            return control.srsDetails("HPI", "/replicas/" + table + "?capture=" + bindings.get(table).capture());
        }

        private static long position(Document row, String field, String table) {
            for (var entry : row.getList(field, Document.class, List.of())) {
                if (table.equals(entry.get("table"))) {
                    var nested = entry.get("position", Document.class);
                    return (nested == null ? entry : nested).getLong("sequence");
                }
            }
            return -1;
        }

        private Progress progress(String table) {
            var b = bindings.get(table);
            var offset = offsets.consumerOffset(b.chain(), b.consumer());
            var row = replica(table, b.capture());
            return new Progress(offsets.largestSequence(b.chain(), table), row.getLong("acknowledgedThrough"),
                    position(offset.get("progress", Document.class), "sinkAckedByTable", table),
                    position(offset, "ringDoneThrough", table));
        }

        void await(String description, BooleanSupplier done) {
            Await.until(description, WAIT, () -> {
                assertThat(control.failure(PIPELINE)).as(description).isEmpty();
                return done.getAsBoolean();
            }, () -> control.state(PIPELINE) + " " + bindings.keySet().stream().map(this::progress).toList());
        }

        void change(String table, String statement, String operations, String... patients) throws Exception {
            var b = bindings.get(table);
            long start = progress(table).head();
            assertThat(sql.executeUpdate(statement)).isOne();
            var ring = SrsRingbuffer.ringName(b.chain(), table);
            var events = new java.util.TreeMap<Long, Document>();
            await(statement, () -> {
                var rows = SystemCollections.SRS_EVENTS.on(cache).find(new Document("_id.ring", ring)
                        .append("_id.seq", new Document("$gt", start)));
                for (var event : rows) events.put(event.get("_id", Document.class).getLong("seq"), event);
                var p = progress(table);
                return p.head() >= start + operations.length() && p.caughtUp();
            });
            assertThat(events.values()).extracting(row -> row.getString("op"))
                    .containsExactlyElementsOf(operations.chars().mapToObj(c -> Character.toString(c)).toList());
            check(statement, patients);
        }

        private List<Document> query(String statement) throws SQLException {
            var result = new ArrayList<Document>();
            try (var rows = sql.executeQuery(statement)) {
                var metadata = rows.getMetaData();
                while (rows.next()) {
                    var row = new Document();
                    for (int i = 1; i <= metadata.getColumnCount(); i++) {
                        row.put(metadata.getColumnLabel(i), rows.getString(i));
                    }
                    result.add(row);
                }
            }
            return result;
        }

        private List<Document> documents() {
            return target.getCollection("cpi_case").find().projection(new Document("_id", 0))
                    .sort(new Document("hospital_code", 1).append("case_no", 1)).into(new ArrayList<>());
        }

        private List<String> attempts() throws IOException {
            return Files.readAllLines(writes).stream().filter(line -> line.startsWith("cpi_case:"))
                    .map(line -> line.substring("cpi_case:".length(), line.indexOf('\t'))).toList();
        }

        void check(String stage, String... patients) throws Exception {
            assertThat(currentBindings()).isEqualTo(bindings);
            var source = new LinkedHashMap<String, List<Document>>();
            for (var table : bindings.keySet()) {
                var binding = bindings.get(table);
                var rows = query("SELECT * FROM " + table);
                source.put(table, rows);
                var cut = progress(table);
                assertThat(cut.caughtUp()).as("%s %s %s", stage, table, cut).isTrue();
                assertThat(status(table)).containsEntry("state", "READY");
                assertThat(replica(table, binding.capture()).get("write")).isNull();
                assertThat(cache.getCollection(binding.collection()).find().projection(new Document("_id", 0))
                        .into(new ArrayList<>())).as(table).containsExactlyInAnyOrderElementsOf(rows);
                System.out.println("HPI " + stage + " " + table + " " + binding + " " + cut);
            }
            var actual = documents();
            assertThat(actual).hasSize(6);
            var required = new TreeSet<String>();
            for (var row : source.get("cpi_case")) {
                var patient = row.getString("patient_key");
                var key = row.getString("hospital_code") + "/" + row.getString("case_no");
                if (List.of(patients).contains(patient)) required.add(key);
                var matches = actual.stream().filter(doc -> doc.entrySet().containsAll(row.entrySet())).toList();
                assertThat(matches).as(key).hasSize(1);
                var root = matches.getFirst();
                assertThat(root).containsOnlyKeys("hospital_code", "case_no", "patient_key", PATIENTS, "discharge_information");
                var person = root.get(PATIENTS, Document.class);
                var expected = source.get(PATIENTS).stream().filter(p -> patient.equals(p.get("patient_key"))).toList();
                assertThat(expected).hasSize(1);
                assertThat(person).containsAllEntriesOf(expected.getFirst()).containsOnlyKeys("patient_key", "name", "hospital_data");
                assertThat(person.getList("hospital_data", Document.class)).as(key).containsExactlyInAnyOrderElementsOf(
                        source.get(HOSPITALS).stream().filter(h -> patient.equals(h.get("patient_key"))).toList());
                assertThat(root.getList("discharge_information", Document.class)).as(key).containsExactlyInAnyOrderElementsOf(
                        source.get("discharge_information").stream().filter(d -> row.entrySet().containsAll(d.entrySet())).toList());
            }
            var offered = attempts();
            var recent = offered.subList(sent, offered.size());
            assertThat(new TreeSet<>(recent)).as(stage).isEqualTo(required);
            sent = offered.size();
            var states = SystemCollections.CACHE_NEST_STATE.on(cache).find().into(new ArrayList<>());
            assertThat(states).isNotEmpty();
            for (var entry : states) {
                assertThat(entry).containsEntry("formatVersion", 5);
                assertThat(entry.get("state", Document.class).toJson())
                        .doesNotContain("Ada", "Alice", "Bea", "Cal", "corrected", "initial", "note");
            }
            System.out.println("HPI " + stage + " writes=" + recent + " records=" + states.size() + " target=" + actual);
        }

        void rejectReplicaWrite(MongoDatabase admin) throws Exception {
            // Keep the capture live after Nest stops. With no consumer the writer is
            // retired and the administration endpoint shows only the retained control.
            var peer = """
                    version: tapstate/v1
                    kind: pipeline
                    id: hospital_copy
                    source: [{id: HPI, as: input_hosp, srs: true, nodeConfig: {batchReadThreadSize: 8}}]
                    settings: {read_mode: snapshot_and_cdc}
                    serve:
                      from: input_hosp.cpi_patient_hospital_data
                      sync: [{source: atlas_store, write_mode: upsert, rename: {prefix: peer_}}]
                    """;
            control.sourceRequest("POST", "/api/artifacts:apply", Map.of("resolveStored", true,
                    "drafts", List.of(Map.of("source", "peer.tap.yml", "content", peer))), null, 200);
            control.lifecycle("hospital_copy", LifecycleVerb.START);
            var peerRows = target.getCollection("peer_" + HOSPITALS);
            await("the copy to share the hospital log", () -> peerRows.countDocuments() == 4);
            var peerId = offsets.pipelineMembership("hospital_copy", "input_hosp").get("_id", Document.class);
            assertThat(peerId.getString("chain")).isEqualTo(bindings.get(HOSPITALS).chain());
            var before = progress(HOSPITALS);
            var original = documents();
            var collection = bindings.get(HOSPITALS).collection();
            cache.runCommand(new Document("collMod", collection)
                    .append("validator", new Document("note", new Document("$ne", "blocked"))));
            var gate = admin.runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("update"))
                            .append("namespace", cache.getName() + "." + collection)
                            .append("blockConnection", true).append("blockTimeMS", 12000)));
            try {
                assertThat(sql.executeUpdate("UPDATE cpi_patient_hospital_data SET note='blocked'"
                        + " WHERE patient_key='P1' AND hospital_code='H1'")).isOne();
                admin.runCommand(new Document("waitForFailPoint", "failCommand")
                        .append("timesEntered", gate.get("count", Number.class).longValue() + 1).append("maxTimeMS", 60000));
                assertThat(replica(HOSPITALS, bindings.get(HOSPITALS).capture()).get("write")).isNotNull();
                assertThat(progress(HOSPITALS)).isEqualTo(new Progress(before.head() + 1, before.applied(),
                        before.ack(), before.durable()));
                assertThat(attempts()).hasSize(sent);
                assertThat(documents()).isEqualTo(original);
                Await.until("the isolated replica write to fail", WAIT,
                        () -> "FAILED".equals(status(HOSPITALS).get("state")), () -> status(HOSPITALS).toString());
                Await.until("Nest to report the failed replica", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.FAILED,
                        () -> control.state(PIPELINE) + " " + progress(HOSPITALS));
                assertThat(progress(HOSPITALS)).isEqualTo(new Progress(before.head() + 1, before.applied(),
                        before.ack(), before.durable()));
                assertThat(attempts()).hasSize(sent);
                assertThat(documents()).isEqualTo(original);
                assertThat(control.failure(PIPELINE).orElseThrow().code()).isEqualTo("TS0060027");
                var blocked = new Document("patient_key", "P1").append("hospital_code", "H1").append("note", "blocked");
                assertThat(cache.getCollection(collection).countDocuments(blocked)).isZero();
                Await.until("the independent copy to commit the same change", WAIT,
                        () -> peerRows.countDocuments(blocked) == 1, () -> control.failure("hospital_copy").toString());
                System.out.println("HPI failed replica " + progress(HOSPITALS) + " " + control.failure(PIPELINE));
            } finally {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                cache.runCommand(new Document("collMod", collection).append("validator", new Document()));
            }
        }
    }
}
