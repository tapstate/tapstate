package io.tapstate.e2e;

import com.mongodb.ReadConcern;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.core.lifecycle.LifecycleVerb;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.Decimal128;

import static io.tapstate.e2e.BenchmarkRunIT.digest;
import static io.tapstate.e2e.BenchmarkRunIT.number;
import static io.tapstate.e2e.BenchmarkRunIT.text;
import static io.tapstate.e2e.BenchmarkRunIT.waitFor;

final class RelationalNestBenchmark {
    static final String PIPELINE = "perf_relational_nest";
    private static final String TARGET = "customers_view";

    private RelationalNestBenchmark() {}

    static boolean applies(BsonDocument definition) {
        return Set.of("specs/nest-relational-snapshot.json", "specs/nest-relational-cdc.json")
                .contains(text(definition, "spec"));
    }

    static void run(BsonDocument entry, Map<String, Path> artifacts, Path folder, BenchmarkRunIT.Evidence evidence)
            throws Exception {
        var definition = entry.getDocument("case");
        boolean live = text(definition, "phase").equals("cdc");
        var inputs = definition.getDocument("workload_spec").getDocument("scenario").getDocument("inputs");
        var tables = inputs.getArray("tables").stream().map(v -> table(v.asDocument())).toList();
        if (!live && !text(entry, "scale").equals("formal")) {
            int requested = number(entry, "rows");
            int original = tables.stream().mapToInt(Table::rows).sum();
            if (requested < original) tables = tables.stream().map(t -> t.scaled(requested, original)).toList();
        }
        var byName = new LinkedHashMap<String, Table>();
        tables.forEach(t -> byName.put(t.name(), t));
        int rows = tables.stream().mapToInt(Table::rows).sum();
        if (text(entry, "scale").equals("formal") && number(entry, "rows") != rows) {
            throw new IllegalArgumentException("Relational recipe row count differs from its table definitions");
        }
        var counts = new LinkedHashMap<String, Integer>();
        tables.forEach(t -> counts.put(t.name(), t.rows()));
        evidence.result.put("effective_input_rows", counts);
        long prepare = System.nanoTime();
        String isolated = "bn_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        var pg = new LinkedHashMap<>(SharedPostgres.settings(isolated));
        pg.put("user", pg.get("username"));
        pg.put("logPluginName", "pgoutput");
        pg.put("autoClearSlot", true);
        var mysql = live ? SharedMySql.settings(isolated) : Map.<String, Object>of();
        var sources = sources(inputs.getDocument("connectors"), pg, mysql, tables);
        try (Connection postgres = SharedPostgres.connect(pg);
                Connection cards = live ? SharedMySql.connect(mysql) : null;
                var storage = PreparedNativeStore.create()) {
            var conditions = new LinkedHashMap<String, Object>();
            conditions.put("postgres_version", postgres.getMetaData().getDatabaseProductVersion());
            if (live) conditions.put("mysql_version", cards.getMetaData().getDatabaseProductVersion());
            conditions.put("op_heap_limit_mib", 1200);
            conditions.put("op_active_processor_count", 2);
            evidence.result.put("database_conditions", conditions);
            seed(postgres, cards, tables, byName, live);
            evidence.phase("prepare", prepare);
            execute(entry, artifacts, folder, evidence, tables, sources, postgres, cards, storage, live, rows);
        }
    }

    private static void execute(BsonDocument entry, Map<String, Path> artifacts, Path folder,
            BenchmarkRunIT.Evidence evidence, List<Table> tables, List<Source> sources, Connection pg, Connection mysql,
            PreparedNativeStore storage, boolean live, int rows) throws Exception {
        Path seeds = Files.createDirectory(folder.resolve("runtime-input"));
        Path writeWitness = folder.resolve("banking-snapshot-writes");
        var connectorHashes = new LinkedHashMap<String, String>();
        for (String id : live ? List.of("postgres", "mysql", "mongodb") : List.of("postgres", "mongodb")) {
            var artifact = artifacts.get(id);
            Path seed = seeds.resolve(id + "-connector.jar");
            if (!live && id.equals("mongodb")) {
                Path delegate = Files.createDirectories(folder.resolve("verified-banking-delegate")).resolve("mongodb.jar");
                Files.write(seed, ObservedMongoConnectorJar.buildRelationalSnapshotProbe(
                        Files.readAllBytes(artifact), writeWitness, delegate));
            } else {
                Files.copy(artifact, seed);
            }
            connectorHashes.put(id, digest(artifact));
        }
        evidence.result.put("connector_sha256_by_id", connectorHashes);
        long startup = System.nanoTime();
        evidence.stage = "startup";
        try (var mongo = MongoClients.create(storage.masterUri())) {
            var database = mongo.getDatabase(new com.mongodb.ConnectionString(storage.masterUri()).getDatabase());
            var target = database.getCollection(TARGET).withReadConcern(ReadConcern.MAJORITY);
            var server = RealProcessServer.startPreparedInJvm(storage.configurationUri(),
                    List.of("-Xmx1200m", "-XX:ActiveProcessorCount=2"),
                    ignored -> List.of("--tapstate.connectors.seed-dir=" + seeds));
            try (server;
                    var resources = new BenchmarkResources(server.pid())) {
                server.awaitReady();
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Map<String, String> workspace = workspace(tables, sources, live);
                control.apply(workspace);
                for (var source : sources) control.discoverSchema(source.id(), source.connector(), source.config());
                control.apply(workspace);
                evidence.phase("startup", startup);
                evidence.stage = "snapshot";
                try (var watch = new RelationalNestWindow.TargetWatch(database, TARGET)) {
                    Path marker = writeWitness.resolveSibling(writeWitness.getFileName() + ".active");
                    if (!live) Files.createFile(marker);
                    var clock = BenchmarkClock.sample();
                    long started = System.nanoTime();
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    var singleTableSources = sources.stream().filter(source -> source.tables().size() == 1)
                            .map(Source::id).collect(java.util.stream.Collectors.toSet());
                    until(entry, "all snapshot tables to land", () -> {
                        var landed = new HashSet<String>();
                        control.snapshotTables(PIPELINE).forEach((name, status) -> {
                            if (status.landed()) landed.add(name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT));
                        });
                        evidence.result.put("landed_snapshot_axes", landed.stream().sorted().toList());
                        // A one-table source can be represented by its source ID in the runtime DAG.
                        return tables.stream().allMatch(table -> landed.contains(table.alias())
                                || singleTableSources.contains(table.source()) && landed.contains(table.source()));
                    });
                    long snapshotFinish = System.nanoTime();
                    evidence.phases.put("initial_snapshot_landed", snapshotFinish - started);
                    watch.assertHealthy();
                    if (live) {
                        evidence.stage = "cdc";
                        RelationalNestWindow.run(entry, evidence, storage, watch, pg, mysql, snapshotFinish);
                    } else {
                        watch.barrier(entry);
                        evidence.measure(started, rows, watch.writesThrough(System.nanoTime()));
                        evidence.phases.put("completion_observed", snapshotFinish - started);
                        evidence.result.put("first_target_write_nanos", watch.firstWrite() - started);
                    }
                    evidence.stage = "readback";
                    long readback = System.nanoTime();
                    var finalRoots = new HashMap<Long, String>();
                    evidence.result.put("target_verified_by_table", verify(target, tables, pg, mysql, live ? null : finalRoots));
                    if (!live) {
                        Files.delete(marker);
                        recordSnapshotCompletion(evidence, writeWitness, finalRoots, tables, clock);
                    }
                    evidence.result.put("target_readback_rows", tables.getFirst().rows());
                    evidence.result.put("target_readback", "verified");
                    evidence.phase("readback", readback);
                    evidence.result.put("op_rss_peak_kib", resources.peakKiB());
                    evidence.diagnostic("runtime_metrics", () -> control.metrics(PIPELINE));
                    if (live && text(entry, "scale").equals("formal")
                            && !Boolean.TRUE.equals(evidence.result.get("pressure_within_tolerance"))) {
                        throw new BenchmarkRunIT.Unverified("Source pressure did not reach 98% of the formal load");
                    }
                }
            } finally {
                Files.copy(server.output(), folder.resolve("op.log"));
            }
        }
    }

    private static List<Source> sources(BsonDocument connectors, Map<String, Object> pg, Map<String, Object> mysql,
            List<Table> tables) {
        return connectors.entrySet().stream().map(entry -> {
            String id = entry.getKey();
            String type = entry.getValue().asString().getValue();
            var config = new LinkedHashMap<>(type.equals("postgres") ? pg : mysql);
            if (type.equals("postgres")) config.put("schema", id);
            return new Source(id, type, config, tables.stream().filter(t -> t.source().equals(id))
                    .map(Table::name).toList());
        }).toList();
    }

    private static Map<String, String> workspace(List<Table> tables, List<Source> sources, boolean live) throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var files = new LinkedHashMap<String, String>();
        for (var source : sources) {
            files.put(source.id() + ".tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: %s
                    connector: %s
                    mode: cdc
                    tables: [%s]
                    config: %s
                    """.formatted(source.id(), source.connector(), String.join(", ", source.tables()),
                    json.writeValueAsString(source.config())));
        }
        var from = new LinkedHashMap<String, String>();
        tables.forEach(t -> from.put(t.alias(), t.source() + "." + t.name()));
        var sourceRefs = sources.stream().map(s -> "{id: " + s.id() + ", srs: " + live + "}").toList();
        Table root = tables.getFirst();
        String rootSpec = json.writeValueAsString(Map.of("from", root.alias(), "key", List.of("row_id"),
                "embed", embeds(tables, root.name())));
        files.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [%s]
                settings: {read_mode: %s}
                transforms:
                  - id: assemble
                    type: nest
                    %s
                    from: %s
                    root: %s
                view:
                  id: %s
                  from: assemble
                  primary_key: row_id
                  execution:
                    parallelism: 1
                    %s
                """.formatted(PIPELINE, String.join(", ", sourceRefs), "snapshot_and_cdc",
                live ? "entries_in_memory: 6000" : "", json.writeValueAsString(from), rootSpec, TARGET,
                live ? "batch: {max_records: 1024, max_wait: 20ms}" : ""));
        return files;
    }

    private static List<Map<String, Object>> embeds(List<Table> tables, String parent) {
        return tables.stream().filter(t -> parent.equals(t.parent())).map(t -> {
            var result = new LinkedHashMap<String, Object>();
            boolean array = "array".equals(t.shape());
            result.put("from", t.alias());
            result.put("on", t.reference() ? Map.of("row_id", "link_id") : Map.of("link_id", "row_id"));
            result.put("as", array ? "array" : "object");
            result.put("key", List.of("row_id"));
            result.put("path", t.path());
            if (array) result.put("arrayKey", List.of("row_id"));
            var children = embeds(tables, t.name());
            if (!children.isEmpty()) result.put("embed", children);
            return (Map<String, Object>) result;
        }).toList();
    }

    private static void seed(Connection pg, Connection mysql, List<Table> tables, Map<String, Table> byName,
            boolean live) throws SQLException {
        try (var sql = pg.createStatement()) {
            for (String schema : tables.stream().filter(t -> !t.mysql()).map(Table::source).distinct().toList()) {
                sql.execute("CREATE SCHEMA " + schema);
            }
            for (var table : tables) {
                var parent = byName.get(table.parent());
                if (table.mysql()) {
                    seedCards(mysql, table, parent.rows());
                    continue;
                }
                sql.execute("CREATE TABLE " + table.sqlName() + " (row_id bigint PRIMARY KEY, link_id bigint NOT NULL,"
                        + " payload varchar(256) NOT NULL, amount numeric(16,2) NOT NULL)");
                int parentRows = parent == null ? (live ? 3 : 1) : parent.rows();
                String link = table.reference() ? "0" : "1 + (i - 1) % " + parentRows;
                sql.execute("INSERT INTO " + table.sqlName() + " SELECT i, " + link
                        + ", lpad(i::text, " + table.payloadBytes() + ", 'x'), 100.00 FROM generate_series(1, "
                        + table.rows() + ") AS i");
                if (live) sql.execute("ALTER TABLE " + table.sqlName() + " REPLICA IDENTITY FULL");
            }
        }
    }

    private static void seedCards(Connection mysql, Table table, int parents) throws SQLException {
        try (var sql = mysql.createStatement()) {
            sql.execute("CREATE TABLE " + table.name() + " (row_id bigint PRIMARY KEY, link_id bigint NOT NULL,"
                    + " payload varchar(256) NOT NULL, amount decimal(16,2) NOT NULL)");
        }
        try (var insert = mysql.prepareStatement("INSERT INTO " + table.name() + " VALUES (?, ?, ?, 100.00)")) {
            for (int i = 1; i <= table.rows(); i++) {
                insert.setInt(1, i);
                insert.setInt(2, 1 + (i - 1) % parents);
                insert.setString(3, "x".repeat(table.payloadBytes() - Integer.toString(i).length()) + i);
                insert.addBatch();
                if (i % 512 == 0) insert.executeBatch();
            }
            insert.executeBatch();
        }
    }

    private static Map<String, Integer> verify(MongoCollection<Document> target, List<Table> tables,
            Connection pg, Connection mysql, Map<Long, String> finalRoots) throws SQLException {
        var expected = new LinkedHashMap<String, Map<Long, Row>>();
        var seen = new LinkedHashMap<String, Set<Long>>();
        for (var table : tables) {
            var rows = new HashMap<Long, Row>();
            try (var sql = (table.mysql() ? mysql : pg).createStatement();
                    var rs = sql.executeQuery("SELECT row_id,link_id,payload,amount FROM " + table.sqlName())) {
                while (rs.next()) rows.put(rs.getLong(1), new Row(rs.getLong(2), rs.getString(3), rs.getBigDecimal(4)));
            }
            expected.put(table.name(), rows);
            seen.put(table.name(), new HashSet<>());
        }
        try (var cursor = target.find().batchSize(128).iterator()) {
            while (cursor.hasNext()) {
                Document root = cursor.next();
                verifyRow(root, tables.getFirst(), tables, expected, seen);
                if (finalRoots != null) finalRoots.put(rowId(root), canonicalContent(root, tables.getFirst(), tables).toJson());
            }
        }
        var counts = new LinkedHashMap<String, Integer>();
        for (var table : tables) {
            int size = seen.get(table.name()).size();
            int want = expected.get(table.name()).size();
            if (size != want) throw new AssertionError(table.name() + " readback expected " + want + ", observed " + size);
            counts.put(table.name(), size);
        }
        return counts;
    }

    private static void recordSnapshotCompletion(BenchmarkRunIT.Evidence evidence, Path witness,
            Map<Long, String> finalRoots, List<Table> tables, BenchmarkClock.Sample start) throws IOException {
        Path acknowledgements = witness.resolveSibling(witness.getFileName() + ".ack");
        var confirmed = new HashMap<Long, Long>();
        var observed = BenchmarkClock.sample();
        try (var reader = Files.newBufferedReader(acknowledgements)) {
            for (String line; (line = reader.readLine()) != null;) {
                int separator = line.lastIndexOf('\t');
                if (separator < 0 || line.startsWith("invalid")) {
                    throw new BenchmarkRunIT.Unverified("Banking target acknowledgement did not identify its writes");
                }
                var root = Document.parse(line.substring(0, separator));
                long key = rowId(root);
                long stamp = Long.parseLong(line.substring(separator + 1));
                if (stamp < start.epochMillis() || stamp > observed.epochMillis()) {
                    throw new BenchmarkRunIT.Unverified("Banking target acknowledgement was outside the execution");
                }
                if (canonicalContent(root, tables.getFirst(), tables).toJson().equals(finalRoots.get(key))) {
                    confirmed.merge(key, stamp, Math::max);
                }
            }
        }
        long finalAck = confirmed.values().stream().mapToLong(Long::longValue).max().orElse(0);
        if (!confirmed.keySet().equals(finalRoots.keySet()) || !observed.consistentWith(start)
                || finalAck <= start.epochMillis()) {
            throw new BenchmarkRunIT.Unverified("Banking target acknowledgements cover " + confirmed.size()
                    + " of " + finalRoots.size() + " independently verified roots or the clock could not be verified");
        }
        evidence.result.put("snapshot_probe", Map.of("protocol", "banking-snapshot-pdk-root-ack-v1",
                "ack_file", acknowledgements.getFileName().toString()));
        evidence.result.put("snapshot_completion", Map.of("status", "eligible", "clock_resolution_ms", 1,
                "completion_ms", finalAck - start.epochMillis(), "final_target_ack_epoch_ms", finalAck,
                "started_epoch_ms", start.epochMillis(), "confirmed_target_roots", confirmed.size()));
        evidence.result.put("measurement_status", "eligible");
    }

    private static long rowId(Document doc) {
        return doc.get("row_id", Number.class).longValue();
    }

    private static Document canonicalContent(Document doc, Table table, List<Table> tables) {
        var canonical = new Document("row_id", rowId(doc))
                .append("link_id", doc.get("link_id", Number.class).longValue())
                .append("payload", doc.getString("payload"))
                .append("amount", amount(doc.get("amount")).stripTrailingZeros().toPlainString());
        for (var child : tables) {
            if (!table.name().equals(child.parent())) continue;
            if (child.reference() || "object".equals(child.shape())) {
                Document value = doc.get(child.path(), Document.class);
                if (value != null) canonical.put(child.path(), canonicalContent(value, child, tables));
            } else {
                canonical.put(child.path(), doc.getList(child.path(), Document.class, List.of()).stream()
                        .sorted(java.util.Comparator.comparingLong(RelationalNestBenchmark::rowId))
                        .map(value -> canonicalContent(value, child, tables)).toList());
            }
        }
        return canonical;
    }

    private static Row verifyRow(Document doc, Table table, List<Table> tables,
            Map<String, Map<Long, Row>> expected, Map<String, Set<Long>> seen) {
        long id = doc.get("row_id", Number.class).longValue();
        Row row = expected.get(table.name()).get(id);
        if (row == null || row.link() != doc.get("link_id", Number.class).longValue()
                || !row.payload().equals(doc.getString("payload"))
                || row.amount().compareTo(amount(doc.get("amount"))) != 0
                || !seen.get(table.name()).add(id) && !table.reference()) {
            throw new AssertionError(table.name() + " mismatched, unknown or duplicate target key " + id);
        }
        for (var child : tables) {
            if (!table.name().equals(child.parent())) continue;
            if (child.reference()) {
                Document ref = doc.get(child.path(), Document.class);
                if (ref == null || ref.get("row_id", Number.class).longValue() != row.link()) {
                    throw new AssertionError("Missing or wrong " + child.path() + " on root " + id);
                }
                verifyRow(ref, child, tables, expected, seen);
            } else if ("object".equals(child.shape())) {
                Object value = doc.get(child.path());
                if (value != null) verifyChild((Document) value, child, id, tables, expected, seen);
            } else {
                for (Document value : doc.getList(child.path(), Document.class, List.of())) {
                    verifyChild(value, child, id, tables, expected, seen);
                }
            }
        }
        return row;
    }

    private static void verifyChild(Document doc, Table table, long parent, List<Table> tables,
            Map<String, Map<Long, Row>> expected, Map<String, Set<Long>> seen) {
        if (verifyRow(doc, table, tables, expected, seen).link() != parent) {
            throw new AssertionError("Wrong parent for " + table.name() + " under " + parent);
        }
    }

    static BigDecimal amount(Object value) {
        return value instanceof Decimal128 decimal ? decimal.bigDecimalValue() : new BigDecimal(value.toString());
    }

    static void until(BsonDocument entry, String stage, java.util.function.BooleanSupplier observed) {
        waitFor(Duration.ofSeconds(number(entry, "timeout_seconds")), stage, observed, System::nanoTime);
    }

    private static Table table(BsonDocument doc) {
        return new Table(text(doc, "name"), text(doc, "source"), number(doc, "rows"), number(doc, "payload_bytes"),
                doc.getString("parent", new org.bson.BsonString("")).getValue(),
                doc.getString("as", new org.bson.BsonString("")).getValue(),
                doc.getString("path", new org.bson.BsonString("")).getValue());
    }

    private record Source(String id, String connector, Map<String, Object> config, List<String> tables) {}
    private record Row(long link, String payload, BigDecimal amount) {}
    private record Table(String name, String source, int rows, int payloadBytes, String parent, String shape, String path) {
        boolean mysql() { return source.equals("card"); }
        boolean reference() { return shape.equals("reference"); }
        String sqlName() { return mysql() ? name : source + "." + name; }
        String alias() { return name.toLowerCase(Locale.ROOT); }
        Table scaled(int requested, int original) {
            int count = Math.max(1, Math.round((float) rows * requested / original));
            return new Table(name, source, count, payloadBytes, parent, shape, path);
        }
    }
}
