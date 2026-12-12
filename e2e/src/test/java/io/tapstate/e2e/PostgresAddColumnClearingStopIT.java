package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.gt;
import static com.mongodb.client.model.Filters.mod;
import static org.assertj.core.api.Assertions.assertThat;

class PostgresAddColumnClearingStopIT {
    private static final String PIPELINE = "player_360";
    private static final String[] POSTGRES_TABLES = {"players", "contacts", "verifications"};
    private static final int PLAYERS = 2000;
    private static final Duration DELIVERY = Duration.ofMinutes(4);

    @TempDir Path cliHome;

    @BeforeAll
    static void requireRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("postgres", "mysql", "mongodb");
    }

    @Test
    void acceptedRefreshUnderLoadDoesNotStrandThePipeline() throws Exception {
        var postgresLogin = SharedPostgres.settings("add_column_refresh");
        var postgres = new LinkedHashMap<>(postgresLogin);
        postgres.put("user", postgres.remove("username"));
        postgres.put("schema", "public");
        var mysql = SharedMySql.settings("add_column_refresh");
        try (Connection pg = SharedPostgres.connect(postgresLogin);
                Connection my = SharedMySql.connect(mysql);
                Statement pgSql = pg.createStatement();
                Statement mySql = my.createStatement();
                var storage = PreparedNativeStore.create();
                var server = Tiers.REAL_PROCESS.launch(storage);
                var mongo = MongoClients.create(storage.masterUri())) {
            seedSources(pgSql, mySql);
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            for (String connector : new String[]{"postgres", "mysql", "mongodb"}) {
                control.registerConnector(connector, ConnectorJars.bytesFor(connector));
            }
            String crm = source("crm", "postgres", postgres, "[players, contacts, verifications]");
            String gaming = source("gaming", "mysql", mysql, "[bets]");
            control.apply(Map.of("crm.tap.yml", crm));
            control.apply(Map.of("gaming.tap.yml", gaming));
            control.discoverSchema("crm", "postgres", postgres);
            control.discoverSchema("gaming", "mysql", mysql);
            assertThat(control.sourceSchemaFields("crm", "players")).hasSize(4).doesNotContain("vip");
            var workspace = Map.of("crm.tap.yml", crm, "gaming.tap.yml", gaming, "player_360.tap.yml", pipeline());
            assertThat(control.apply(workspace)).isEmpty();
            control.lifecycle(PIPELINE, LifecycleVerb.START);

            var target = mongo.getDatabase(storage.masterDatabase()).getCollection("player_docs");
            Await.until("all four original snapshot tables to land", DELIVERY, () -> {
                var snapshots = control.snapshotTables(PIPELINE);
                return snapshots.size() == 4 && snapshots.values().stream().allMatch(TableSnapshot::landed)
                        && target.countDocuments() == PLAYERS;
            }, () -> control.pipelineStatus(PIPELINE).toString());

            pgSql.executeUpdate("UPDATE players SET seq=1 WHERE id=1");
            pgSql.executeUpdate("UPDATE contacts SET seq=1 WHERE id=1");
            pgSql.executeUpdate("UPDATE verifications SET seq=1 WHERE id=1");
            mySql.executeUpdate("UPDATE bets SET amount=2 WHERE id=1");
            Await.until("the original run to deliver both sources", DELIVERY,
                    () -> advanced(target, 0, 1), () -> String.valueOf(target.find(eq("id", 1)).first()));

            try (Connection pgWriter = SharedPostgres.connect(postgresLogin);
                    Connection myWriter = SharedMySql.connect(mysql);
                    Statement pgLoad = pgWriter.createStatement();
                    Statement myLoad = myWriter.createStatement();
                    var load = Executors.newScheduledThreadPool(2)) {
                int[] write = {0};
                var lastPgCommit = new AtomicLong(System.nanoTime());
                var lastMyCommit = new AtomicLong(System.nanoTime());
                var pgTask = load.scheduleWithFixedDelay(() -> update(pgLoad, "UPDATE "
                        + POSTGRES_TABLES[write[0]++ % POSTGRES_TABLES.length] + " SET seq=seq+1 WHERE id=1", lastPgCommit),
                        0, 67, TimeUnit.MILLISECONDS);
                var myTask = load.scheduleWithFixedDelay(() -> update(myLoad,
                        "UPDATE bets SET amount=amount+1 WHERE id=1", lastMyCommit), 0, 67, TimeUnit.MILLISECONDS);
                try {
                    Await.until("both writers to reach the original target", Duration.ofSeconds(30),
                            () -> advanced(target, 2, 3), () -> String.valueOf(target.find(eq("id", 1)).first()));
                    pgSql.execute("ALTER TABLE players ADD COLUMN vip BOOLEAN NOT NULL DEFAULT false");
                    assertThat(pgSql.executeUpdate("UPDATE players SET vip=true WHERE id%10=0")).isEqualTo(200);
                    long loadThrough = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    Await.until("both sources to commit after 30 seconds of post-DDL load",
                            () -> lastPgCommit.get() - loadThrough >= 0 && lastMyCommit.get() - loadThrough >= 0,
                            () -> "last commits relative to the load window end (ms): postgres="
                                    + TimeUnit.NANOSECONDS.toMillis(lastPgCommit.get() - loadThrough) + ", mysql="
                                    + TimeUnit.NANOSECONDS.toMillis(lastMyCommit.get() - loadThrough));
                    control.discoverSchema("crm", "postgres", postgres);
                    assertThat(control.sourceSchemaFields("crm", "players")).hasSize(5).contains("vip");
                    control.stop(PIPELINE, true);
                    Await.until("the clearing stop to finish before applying the new model", Duration.ofSeconds(90), () -> {
                        var status = control.pipelineStatus(PIPELINE);
                        return "STOPPED".equals(status.get("observedState")) && "CLEARED".equals(status.get("stopState"));
                    }, () -> control.pipelineStatus(PIPELINE).toString());
                    assertThat(control.apply(workspace)).as("the model refresh at rest").isEmpty();
                    var start = CliOnce.runWithPassword("e2e-password", List.of("-Duser.home=" + cliHome),
                            "-c", server.baseUrl().toString(), "-u", "e2e", "start", PIPELINE, "-y");
                    assertThat(start.exitCode()).as("%s%n%s", start.stdout(), start.stderr()).isZero();
                    var beforeFreshLoad = target.find(eq("id", 1)).first();
                    awaitRefreshedDelivery(control, target, beforeFreshLoad, pgTask, myTask);
                    pgSql.executeUpdate("UPDATE players SET seq=9999 WHERE id=2");
                    mySql.executeUpdate("UPDATE bets SET amount=9999 WHERE id=2");
                    Await.until("new CDC writes after the replacement snapshot", Duration.ofSeconds(45),
                            () -> target.countDocuments(new Document("id", 2).append("seq", 9999)
                                    .append("last_bet", 9999).append("bet_sum", 9999)) == 1,
                            () -> String.valueOf(target.find(eq("id", 2)).first()));
                } finally {
                    pgTask.cancel(false);
                    myTask.cancel(false);
                    load.shutdown();
                }
            }
        }
    }

    private static void awaitRefreshedDelivery(ControlPlane control, MongoCollection<Document> target, Document before,
            ScheduledFuture<?> pgTask, ScheduledFuture<?> myTask) throws Exception {
        long deadline = System.nanoTime() + DELIVERY.toNanos();
        Document frozen = null;
        long firstFence = 0;
        while (System.nanoTime() < deadline) {
            if (pgTask.isDone()) pgTask.get();
            if (myTask.isDone()) myTask.get();
            if (target.countDocuments(eq("vip", false)) == 1800
                    && target.countDocuments(and(eq("vip", true), mod("id", 10, 0))) == 200
                    && advanced(target, number(before, "seq"), number(before, "last_bet"))) {
                return;
            }
            if (frozen == null && control.failureCode(PIPELINE).filter("TS0480015"::equals).isPresent()) {
                frozen = target.find(eq("id", 1)).first();
                firstFence = System.nanoTime();
            }
            Await.pauseBeforeNextPoll(Duration.ofSeconds(2));
        }
        var status = control.pipelineStatus(PIPELINE);
        var after = target.find(eq("id", 1)).first();
        if (frozen != null && System.nanoTime() - firstFence >= Duration.ofSeconds(30).toNanos()
                && control.state(PIPELINE).filter(PipelineState.FAILED::equals).isPresent()
                && control.failureCode(PIPELINE).filter("TS0480015"::equals).isPresent()
                && number(after, "seq") == number(frozen, "seq")
                && number(after, "last_bet") == number(frozen, "last_bet")) {
            throw new AssertionError("EXPECTED_DEFECT_TS0480015: accepted clearing start fenced the pipeline "
                    + "and froze both source markers. Status=" + status + ", target=" + after);
        }
        throw new IllegalStateException("Refresh did not prove delivery or the reported failure: " + status);
    }

    private static boolean advanced(MongoCollection<Document> target, long pg, long mysql) {
        return target.countDocuments(and(eq("id", 1), gt("seq", pg), gt("contacts.seq", pg),
                gt("contacts.verifications.seq", pg), gt("last_bet", mysql))) == 1;
    }

    private static long number(Document row, String field) {
        return row.get(field, Number.class).longValue();
    }

    private static void update(Statement sql, String statement, AtomicLong lastCommit) {
        try {
            if (sql.executeUpdate(statement) != 1) throw new IllegalStateException("Background row is missing");
            lastCommit.set(System.nanoTime());
        } catch (SQLException failure) {
            throw new IllegalStateException("Background writer failed: " + statement, failure);
        }
    }

    private static void seedSources(Statement pg, Statement mysql) throws SQLException {
        pg.execute("CREATE TABLE players (id int PRIMARY KEY, player_name text NOT NULL, region text NOT NULL, seq int NOT NULL)");
        pg.execute("CREATE TABLE contacts (id int PRIMARY KEY, player_id int NOT NULL, seq int NOT NULL)");
        pg.execute("CREATE TABLE verifications (id int PRIMARY KEY, contact_id int NOT NULL, seq int NOT NULL)");
        for (String table : POSTGRES_TABLES) {
            pg.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
        }
        pg.execute("INSERT INTO players SELECT i, 'player-'||i, 'eu', 0 FROM generate_series(1,2000) i");
        pg.execute("INSERT INTO contacts VALUES (1,1,0), (2,2,0)");
        pg.execute("INSERT INTO verifications VALUES (1,1,0), (2,2,0)");
        mysql.execute("CREATE TABLE bets (id int PRIMARY KEY, player_id int NOT NULL, amount int NOT NULL)");
        mysql.execute("INSERT INTO bets VALUES (1,1,1), (2,2,1)");
    }

    private static String source(String id, String connector, Map<String, Object> config, String tables) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: %s
                mode: cdc
                tables: %s
                """.formatted(id, connector, JsonWriter.write(config), tables);
    }

    private static String pipeline() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: player_360
                source: [crm, gaming]
                settings: {read_mode: snapshot_and_cdc}
                transforms:
                  - id: assemble
                    type: nest
                    from: {player: players, contact: contacts, verified: verifications, bet: bets}
                    root:
                      from: player
                      key: [id]
                      embed:
                        - from: contact
                          on: {player_id: id}
                          as: array
                          path: contacts
                          arrayKey: [id]
                          embed:
                            - {from: verified, on: {contact_id: id}, as: array, path: verifications, arrayKey: [id]}
                        - from: bet
                          on: {player_id: id}
                          as: array
                          path: bets
                          arrayKey: [id]
                          rollup:
                            bet_count: {count: true}
                            bet_sum: {sum: $amount, default: 0}
                            last_bet: {last: {value: $amount, by: $id}}
                view:
                  id: player_docs
                  from: assemble
                  primary_key: id
                """;
    }
}
