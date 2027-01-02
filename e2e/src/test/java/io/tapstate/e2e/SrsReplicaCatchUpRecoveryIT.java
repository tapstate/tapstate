package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.model.UpdateOneModel;
import com.sun.jdi.ThreadReference;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.BreakpointRequest;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class SrsReplicaCatchUpRecoveryIT {
    private static final String D = "products";
    private static final Duration WAIT = Duration.ofSeconds(90);

    @Test
    void completeUpdatesCatchUpEvenWhenTheScanNeverSawTheDeletedRow() throws Exception {
        verifyScanOverlap(0);
    }

    @Test
    void scanOverlapCanEndWithADeletionInTheNextReplayBatch() throws Exception {
        verifyScanOverlap(127);
    }

    private void verifyScanOverlap(int intervening) throws Exception {
        long endSequence = intervening + 1L;
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture(); var process = f.debuggableProcess()) {
            var control = new ControlPlane(process.baseUrl());
            var source = prepareOrders(f, control);
            var chain = Await.answered("the source checkpoint covering both tables", WAIT, () ->
                    f.documents.miningChainIds().stream().filter(id -> {
                        var current = f.documents.chain(id);
                        return current.get("checkpoint") != null && current.getList("servingTables", String.class)
                                .containsAll(List.of("orders", "customers"));
                    }).findFirst());
            String capture = f.documents.chain(chain).getString("captureId");
            enable(control, "orders", capture);
            Await.until("the first replica to finish its scan", WAIT,
                    () -> "READY".equals(control.srsDetails(SOURCE, suffix("orders", capture)).get("state")),
                    () -> control.srsDetails(SOURCE, suffix("orders", capture)).toString());
            var vm = process.attachDebugger();
            var point = arm(vm, "scan", null);
            enable(control, "customers", capture);
            var held = await(vm, point, System.nanoTime() + WAIT.toNanos()).events();
            try {
                point.disable();
                var starting = replicaControl(f, "customers");
                assertThat(starting.get("replayAnchor", Document.class).getLong("sequence")).isEqualTo(-1L);
                AStoppedPipelineLetsGoOfItsJoinStateIT.execute(source, "UPDATE customers SET name='changed' WHERE id=8");
                if (intervening > 0) {
                    var values = java.util.stream.IntStream.range(0, intervening)
                            .mapToObj(i -> "(" + (i + 10) + ",'independent')")
                            .collect(java.util.stream.Collectors.joining(","));
                    AStoppedPipelineLetsGoOfItsJoinStateIT.execute(source, "INSERT INTO customers VALUES " + values);
                }
                AStoppedPipelineLetsGoOfItsJoinStateIT.execute(source, "DELETE FROM customers WHERE id=8");
                Await.until("the whole overlap committed before opening the scan", WAIT,
                        () -> SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), "customers") == endSequence,
                        () -> f.checkpoint(chain).toJson());
                assertThat(f.events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, "customers")))
                        .sort(new Document("_id.seq", 1)).map(row -> row.getString("op")).into(new ArrayList<>()))
                        .containsExactly(("u" + "i".repeat(intervening) + "d").split(""));
            } finally {
                held.resume();
            }
            Await.until("standalone replica through the deletion", WAIT, () -> {
                var current = replicaControl(f, "customers");
                var status = control.srsDetails(SOURCE, suffix("customers", capture));
                assertThat(status.get("state")).as("replica status %s", status).isNotEqualTo("FAILED");
                return "READY".equals(current.getString("phase")) && current.getLong("acknowledgedThrough") == endSequence;
            }, () -> replicaControl(f, "customers").toJson());
            var end = replicaControl(f, "customers");
            assertThat(end.getLong("catchUpThrough")).isEqualTo(endSequence);
            var rows = f.cache.getCollection(end.getString("collection"));
            assertThat(rows.countDocuments()).isEqualTo(intervening + 1);
            assertThat(rows.find(new Document("id", 7)).first()).containsEntry("name", "original");
            assertThat(rows.find(new Document("id", 8)).first()).isNull();
            assertThat(rows.countDocuments(new Document("name", "independent"))).isEqualTo(intervening);
        }
    }

    @Test
    void nestConsumesCompleteLogImagesWithoutRequestingSparsePreImages() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture(); var process = f.debuggableProcess()) {
            var control = new ControlPlane(process.baseUrl());
            var source = prepareOrders(f, control);
            f.workspace.put("pipeline.tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: nest_orders
                    source: [{ id: %s, srs: true }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: order_doc
                        type: nest
                        from: { o: orders, c: customers }
                        root:
                          from: o
                          key: [id]
                          embed:
                            - { from: c, on: { id: customer_id }, as: object, path: customer }
                    serve:
                      from: order_doc
                      sync: [{ id: out, source: join_output }]
                    """.formatted(SOURCE));
            control.apply(f.workspace);
            control.lifecycle("nest_orders", LifecycleVerb.START);
            var orders = f.target.getCollection("orders");
            Await.until("initial customer embedded", WAIT,
                    () -> orders.countDocuments(new Document("customer.name", "original")) == 1
                            && control.snapshotTables("nest_orders").values().stream().allMatch(t -> t.landed()),
                    () -> control.failure("nest_orders") + " " + orders.find().first());
            String chain = f.documents.miningChainIds().iterator().next();
            String consumer = io.tapstate.spi.store.SrsConsumerId.of("nest_orders", SOURCE).value();
            AStoppedPipelineLetsGoOfItsJoinStateIT.execute(source, "UPDATE customers SET name='changed' WHERE id=7");
            Await.until("the NEST output and durable consumer position", WAIT, () -> {
                assertThat(control.failure("nest_orders")).isEmpty();
                return f.documents.consumerReadSeq(chain, consumer, "customers") == 0
                        && orders.countDocuments(new Document("customer.name", "changed")) == 1;
            }, () -> control.failure("nest_orders") + " " + orders.find().first());
            AStoppedPipelineLetsGoOfItsJoinStateIT.execute(source, "UPDATE orders SET customer_id=8 WHERE id=101");
            // A read cursor can reach zero while the writers are still at the snapshot boundary.
            Await.until("the reassigned order and its durable ACK without another event", WAIT, () -> {
                assertThat(control.failure("nest_orders")).isEmpty();
                return orders.countDocuments(new Document("id", 101).append("customer.name", "removed")) == 1
                        && f.documents.consumerOffset(chain, consumer).getList("ringDoneThrough", Document.class).stream()
                                .anyMatch(at -> "orders".equals(at.getString("table")) && at.getLong("sequence") == 0L);
            }, () -> orders.find().first() + " ACK " + f.documents.consumerOffset(chain, consumer).get("ringDoneThrough"));
            assertThat(orders.countDocuments()).isOne();
        }
    }

    private static Map<String, Object> prepareOrders(SrsLogJobRecoveryIT.Fixture f, ControlPlane control) throws Exception {
        var source = SharedMySql.settings(f.name);
        try (var connection = SharedMySql.connect(source); var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT)");
            sql.execute("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64))");
            sql.execute("INSERT INTO orders VALUES (101,7)");
            sql.execute("INSERT INTO customers VALUES (7,'original'),(8,'removed')");
        }
        f.storage.loginAndAwaitBusiness(control);
        control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
        control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
        f.workspace.put("source.tap.yml", AStoppedPipelineLetsGoOfItsJoinStateIT.sourceYaml(source).replace("shop_db", SOURCE));
        f.workspace.put("target.tap.yml", AStoppedPipelineLetsGoOfItsJoinStateIT.targetYaml(f.outputUri, f.target.getName()));
        control.apply(f.workspace);
        control.discoverSchema(SOURCE, "mysql", source);
        return source;
    }

    @Test
    void replicaResumesAfterConfirmedCatchUpWithoutReopeningTheScan() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            String capture;
            Document cut;
            long deletion;
            Map<String, Long> copiesAtCrash;
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process);
                chain = f.warm(control);
                capture = f.documents.chain(chain).getString("captureId");
                var seed = new ArrayList<Document>();
                for (int id = 1; id <= 400; id++) seed.add(row(id, "seed-" + id));
                var input = f.source.getCollection(D);
                input.insertMany(seed);
                f.selection(List.of(A, B, D));
                control.apply(f.workspace);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", f.inputUri, "database", f.source.getName(), "isUri", true));
                enable(control, A, capture);
                Await.until("the peer replica to preload the table runtime", WAIT,
                        () -> "READY".equals(control.srsDetails(SOURCE, suffix(A, capture)).get("state")),
                        () -> control.srsDetails(SOURCE, suffix(A, capture)).toString());

                var vm = process.attachDebugger();
                var scan = arm(vm, "scan", null);
                enable(control, D, capture);
                EventSet held = null;
                try {
                    long until = System.nanoTime() + WAIT.toNanos();
                    ThreadReference replicaThread;
                    for (;;) {
                        var hit = await(vm, scan, until);
                        held = hit.events();
                        var current = control(f);
                        var target = f.cache.getCollection(current.getString("collection"));
                        if (target.countDocuments(new Document("_id", 1)) == 1) {
                            assertThat(target.countDocuments()).isBetween(1L, 399L);
                            replicaThread = hit.thread();
                            break;
                        }
                        held.resume();
                        held = null;
                    }
                    scan.disable();
                    var cdc = new ArrayList<Document>();
                    for (int id = 1000; id < 1260; id++) cdc.add(row(id, "during-scan"));
                    input.insertMany(cdc);
                    assertThat(input.deleteOne(new Document("_id", 1)).getDeletedCount()).isOne();
                    assertThat(input.deleteOne(new Document("_id", 2)).getDeletedCount()).isOne();
                    input.insertOne(row(2, "during-catch-up"));
                    var discard = new Document("_id.ring", SrsRingbuffer.ringName(chain, D))
                            .append("before._id", SrsLogJobRecoveryIT.storedInt32(1)).append("op", io.tapstate.core.event.Op.DELETE.symbol());
                    var logged = Await.answered("the delete to reach the durable log", WAIT,
                            () -> java.util.Optional.ofNullable(f.events.find(discard).first()));
                    deletion = SrsLogJobRecoveryIT.logSequence(logged);
                    Await.until("the source checkpoint to cover the held scan's changes", WAIT,
                            () -> SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), D) > deletion,
                            () -> f.checkpoint(chain).toJson());

                    var replay = arm(vm, "replay", replicaThread);
                    held.resume();
                    held = null;
                    long recoveryBound = System.nanoTime() + WAIT.toNanos();
                    for (;;) {
                        held = await(vm, replay, recoveryBound).events();
                        var current = control(f);
                        long ack = current.getLong("acknowledgedThrough");
                        long anchor = current.get("replayAnchor", Document.class).getLong("sequence");
                        if ("CATCHING_UP".equals(current.getString("phase")) && ack > anchor && ack < deletion) {
                            cut = current;
                            assertThat(cut.getLong("catchUpThrough")).isGreaterThan(deletion);
                            assertThat(cut.get("write")).isNull();
                            assertThat(f.cache.getCollection(cut.getString("collection")).countDocuments(new Document("_id", 1))).isOne();
                            var beforeMarker = f.confirmed(chain);
                            f.writeMixedBatch(3);
                            f.awaitTargets(control, chain, 3, beforeMarker);
                            var atCrash = f.confirmed(chain);
                            copiesAtCrash = atCrash;
                            Await.until("the A/B durable log frontiers to cover the Copy ACKs during D's held replay", WAIT,
                                    () -> atCrash.entrySet().stream().allMatch(entry ->
                                            SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), entry.getKey()) >= entry.getValue()),
                                    () -> f.checkpoint(chain).toJson());
                            for (String table : List.of(A, B))
                                assertThat(control.state(SrsLogJobRecoveryIT.pipeline(table))).contains(PipelineState.RUNNING);
                            assertThat(control(f)).isEqualTo(cut);
                            System.out.printf("SRS Copies advanced during D's held replay: %s -> %s%n", beforeMarker, copiesAtCrash);
                            System.out.printf("SRS catch-up crash generation=%d ack=%d delete=%d through=%d%n",
                                    cut.getLong("generation"), ack, deletion, cut.getLong("catchUpThrough"));
                            process.kill();
                            break;
                        }
                        if ("READY".equals(current.getString("phase"))) throw new AssertionError("replay passed the unconfirmed delete");
                        held.resume();
                        held = null;
                    }
                } finally {
                    if (held != null && process.isAlive()) held.resume();
                }
            }
            assertThat(control(f)).isEqualTo(cut);
            assertThat(f.confirmed(chain)).isEqualTo(copiesAtCrash);
            f.source.getCollection(D).insertOne(row(2000, "after-crash"));
            f.writeMixedBatch(4);
            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                f.awaitTargets(control, chain, 4, copiesAtCrash);
                var recoveredCopies = f.confirmed(chain);
                Await.until("both recovered A/B checkpoints to cover their new Copy ACKs", WAIT,
                        () -> recoveredCopies.entrySet().stream().allMatch(entry ->
                                SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), entry.getKey()) >= entry.getValue()),
                        () -> f.checkpoint(chain).toJson());
                for (String table : List.of(A, B))
                    assertThat(control.state(SrsLogJobRecoveryIT.pipeline(table))).contains(PipelineState.RUNNING);
                System.out.printf("SRS Copies advanced after D's replay crash: %s -> %s%n", copiesAtCrash, recoveredCopies);
                var target = f.cache.getCollection(cut.getString("collection"));
                Await.until("D to resume from its confirmed batch and catch up past the delete", WAIT, () -> {
                    var current = control(f);
                    return "READY".equals(current.getString("phase")) && current.getLong("acknowledgedThrough") > deletion
                            && target.countDocuments(new Document("_id", 2000)) == 1;
                }, () -> control(f).toJson() + " " + control.srsDetails(SOURCE, suffix(D, capture)));
                assertThat(control(f)).containsEntry("collection", cut.getString("collection"))
                        .containsEntry("generation", cut.getLong("generation"));
                assertThat(Files.readString(process.output())).doesNotContain(
                        "Snapshot read started for table " + A,
                        "Snapshot read started for table " + B,
                        "Snapshot read started for table " + D);
                assertThat(target.find().sort(new Document("_id", 1)).map(SrsReplicaCatchUpRecoveryIT::rowValue).into(new ArrayList<>()))
                        .containsExactlyElementsOf(f.source.getCollection(D).find().sort(new Document("_id", 1))
                                .map(SrsReplicaCatchUpRecoveryIT::rowValue).into(new ArrayList<>()));
                assertThat(f.documents.miningChainIds()).containsExactly(chain);
                assertThat(f.documents.chain(chain)).containsEntry("captureId", capture);
            }
        }
    }


    @Test
    void discoveredMongoKeyReplaysAssignmentsAndPreservesUntouchedFieldsAfterRestart() throws Exception {
        verifyAssignmentsAfterRestart(false);
    }

    @Test
    void mongoPreImagesKeepRapidAssignmentsDistinctThroughColdReplay() throws Exception {
        verifyAssignmentsAfterRestart(true);
    }

    private void verifyAssignmentsAfterRestart(boolean preImage) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture()) {
            int id = 23;
            String chain;
            long firstUpdate;
            long lastUpdate;
            Document cut;
            if (preImage) {
                for (String table : List.of(A, B)) {
                    f.source.runCommand(new Document("create", table)
                            .append("changeStreamPreAndPostImages", new Document("enabled", true)));
                }
            }
            var input = f.source.getCollection(A);
            input.insertOne(row(id, "initial").append("oid", id).append("nullable", "supplied")
                    .append("untouched", "keep").append("rank", 1).append("retired", "remove-me")
                    .append("nested", new Document("retired", "also-remove").append("keep", "keep")));
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process, Map.of(), preImage);
                chain = f.warm(control);
                Await.until("the original Copy to deliver the row before opening the replica", WAIT,
                        () -> f.target.getCollection(A).countDocuments(new Document("oid", id)) == 1,
                        () -> control.failure(SrsLogJobRecoveryIT.pipeline(A)).toString());
                String capture = f.documents.chain(chain).getString("captureId");
                enable(control, A, capture);
                var ready = Await.answered("the discovered-key replica to finish its original snapshot", WAIT, () -> {
                    var candidate = replicaControl(f, A);
                    return candidate == null || !"READY".equals(candidate.getString("phase"))
                            ? java.util.Optional.empty() : java.util.Optional.of(candidate);
                });
                String collection = ready.getString("collection");
                var rows = f.cache.getCollection(collection);
                assertThat(rows.find(new Document("_id", id)).first()).containsEntry("untouched", "keep");

                assertThat(input.updateOne(new Document("_id", id),
                        new Document("$set", new Document("name", "confirmed"))).getModifiedCount()).isOne();
                firstUpdate = loggedUpdate(f, chain, id, "name", "confirmed");
                var firstResult = Await.answered("the replica to process the ordinary assignment before restart", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix(A, capture));
                    boolean applied = replicaControl(f, A).getLong("acknowledgedThrough") == firstUpdate;
                    return applied || "FAILED".equals(status.get("state"))
                            ? java.util.Optional.of(status) : java.util.Optional.empty();
                });
                var stored = f.events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, A))
                        .append("_id.seq", firstUpdate)).first();
                assertThat(firstResult).as("replica result for durable event %s", stored)
                        .containsEntry("state", "READY");
                assertThat(replicaControl(f, A).getLong("acknowledgedThrough")).isEqualTo(firstUpdate);
                assertThat(rows.find(new Document("_id", id)).first()).containsEntry("name", "confirmed");

                var vm = process.attachDebugger();
                var point = arm(vm, "replay", null);
                var held = await(vm, point, System.nanoTime() + WAIT.toNanos()).events();
                try {
                    point.disable();
                    var sameRow = new Document("_id", id);
                    var rapid = input.bulkWrite(List.of(
                            new UpdateOneModel<>(sameRow, new Document("$set", new Document("name", "rapid"))),
                            new UpdateOneModel<>(sameRow, new Document("$set", new Document("rank", 2)))));
                    assertThat(rapid.getModifiedCount()).isEqualTo(2);
                    long rapidName = loggedUpdate(f, chain, id, "name", "rapid");
                    long rapidRank = loggedUpdate(f, chain, id, "rank", SrsLogJobRecoveryIT.storedInt32(2));
                    assertThat(input.updateOne(new Document("_id", id),
                            new Document("$set", new Document("nullable", null))).getModifiedCount()).isOne();
                    long nullUpdate = loggedUpdate(f, chain, id, "nullable", new Document("$type", 10));
                    assertThat(input.updateOne(new Document("_id", id), new Document("$unset",
                            new Document("retired", "").append("nested.retired", ""))).getModifiedCount()).isOne();
                    var removal = Await.answered("both removed paths to enter the durable log", WAIT,
                            () -> java.util.Optional.ofNullable(f.events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, A))
                                    .append("op", "u").append("after._id", SrsLogJobRecoveryIT.storedInt32(id))
                                    .append("rowDelta.unset", new Document("$all", List.of("retired", "nested.retired")))).first()));
                    lastUpdate = SrsLogJobRecoveryIT.logSequence(removal);
                    assertThat(rapidName).isEqualTo(firstUpdate + 1);
                    assertThat(rapidRank).isEqualTo(rapidName + 1);
                    if (preImage) {
                        var updates = f.events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, A))
                                .append("_id.seq", new Document("$in", List.of(rapidName, rapidRank))))
                                .sort(new Document("_id.seq", 1)).into(new ArrayList<>());
                        assertThat(updates).hasSize(2);
                        assertThat(updates.get(0).get("before", Document.class)).containsEntry("name", "confirmed")
                                .containsEntry("rank", SrsLogJobRecoveryIT.storedInt32(1));
                        assertThat(updates.get(1).get("before", Document.class)).containsEntry("name", "rapid")
                                .containsEntry("rank", SrsLogJobRecoveryIT.storedInt32(1));
                    }
                    assertThat(nullUpdate).isEqualTo(rapidRank + 1);
                    assertThat(lastUpdate).isEqualTo(nullUpdate + 1);
                    Await.until("the source checkpoint to cover the queued assignments and removal", WAIT,
                            () -> SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), A) >= lastUpdate,
                            () -> f.checkpoint(chain).toJson());
                    cut = replicaControl(f, A);
                    assertThat(cut.getLong("acknowledgedThrough")).isEqualTo(firstUpdate);
                    assertThat(cut.get("write")).isNull();
                    process.kill();
                } finally {
                    if (process.isAlive()) held.resume();
                }
            }

            assertThat(replicaControl(f, A)).isEqualTo(cut);
            assertThat(cut.getLong("acknowledgedThrough")).isEqualTo(firstUpdate);
            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                String collection = cut.getString("collection");
                var replica = f.cache.getCollection(collection);
                Await.until("the original replica to confirm the queued updates after restart", WAIT, () -> {
                    var now = replicaControl(f, A);
                    return "READY".equals(now.getString("phase")) && now.getLong("acknowledgedThrough") == lastUpdate;
                }, () -> replicaControl(f, A) + " " + control.srsDetails(SOURCE,
                        suffix(A, f.documents.chain(chain).getString("captureId"))));
                assertThat(replicaControl(f, A)).containsEntry("collection", collection)
                        .containsEntry("generation", cut.getLong("generation"));
                assertThat(Files.readString(process.output())).doesNotContain("Snapshot read started for table " + A);
                assertThat(replica.find().sort(new Document("_id", 1))
                        .map(SrsReplicaCatchUpRecoveryIT::assignmentRow).into(new ArrayList<>()))
                        .containsExactlyElementsOf(f.source.getCollection(A).find().sort(new Document("_id", 1))
                                .map(SrsReplicaCatchUpRecoveryIT::assignmentRow).into(new ArrayList<>()));
                assertThat(replica.find(new Document("_id", id)).first())
                        .containsEntry("nullable", null).containsEntry("untouched", "keep").doesNotContainKey("retired")
                        .containsEntry("nested", new Document("keep", "keep"));
                Await.until("the independent Copy to confirm through the same source changes", WAIT,
                        () -> f.sequence(chain, A) >= lastUpdate,
                        () -> f.confirmed(chain) + " " + control.failure(SrsLogJobRecoveryIT.pipeline(A)));
                var sourceRow = input.find(new Document("_id", id)).first();
                var targetRow = f.target.getCollection(A).find(new Document("oid", id)).first();
                assertThat(targetRow).containsEntry("name", sourceRow.get("name"))
                        .containsEntry("nullable", sourceRow.get("nullable"))
                        .containsEntry("untouched", sourceRow.get("untouched"));
                assertThat(targetRow.get("rank", Number.class).longValue())
                        .isEqualTo(sourceRow.get("rank", Number.class).longValue());
                assertThat(targetRow).doesNotContainKey("retired")
                        .containsEntry("nested", sourceRow.get("nested"));
            }
        }
    }

    @Test
    void coldReplayStopsAtAnUnprovedReplacementWithoutAdvancingReplicaAck() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture()) {
            int id = 23;
            var input = f.source.getCollection(A);
            input.insertOne(row(id, "before").append("oid", id));
            String capture;
            String chain;
            long unprovedSequence;
            Document cut;
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process);
                chain = f.warm(control);
                capture = f.documents.chain(chain).getString("captureId");
                enable(control, A, capture);
                Await.until("the replica to confirm the snapshot row", WAIT, () -> {
                    var current = replicaControl(f, A);
                    return current != null && "READY".equals(current.getString("phase"));
                }, () -> String.valueOf(replicaControl(f, A)));

                var vm = process.attachDebugger();
                var replay = arm(vm, "replay", null);
                var held = await(vm, replay, System.nanoTime() + WAIT.toNanos()).events();
                try {
                    replay.disable();
                    cut = replicaControl(f, A);
                    assertThat(cut).containsEntry("write", null);
                    assertThat(input.replaceOne(new Document("_id", id), row(id, "replacement").append("oid", id))
                            .getModifiedCount()).isOne();
                    var filter = new Document("_id.ring", SrsRingbuffer.ringName(chain, A))
                            .append("op", "u").append("after._id", SrsLogJobRecoveryIT.storedInt32(id)).append("after.name", "replacement");
                    var event = Await.answered("the original PDK replacement to enter the durable log", WAIT,
                            () -> java.util.Optional.ofNullable(f.events.find(filter).first()));
                    assertThat(event.get("rowDelta")).isNull();
                    unprovedSequence = SrsLogJobRecoveryIT.logSequence(event);
                    assertThat(unprovedSequence).isEqualTo(cut.getLong("acknowledgedThrough") + 1);
                    Await.until("the capture to durably confirm the unproved replacement", WAIT,
                            () -> SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), A) >= unprovedSequence,
                            () -> f.checkpoint(chain).toJson());
                    process.kill();
                } finally {
                    if (process.isAlive()) held.resume();
                }
            }

            assertThat(replicaControl(f, A)).isEqualTo(cut);
            try (var process = Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                var failed = Await.answered("the cold reader to reject the unproved replacement", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix(A, capture));
                    return "FAILED".equals(status.get("state"))
                            ? java.util.Optional.of(status) : java.util.Optional.empty();
                });
                var diagnostic = (Map<?, ?>) failed.get("failure");
                assertThat(diagnostic.get("code")).isEqualTo("TS0480065");
                var parameters = (Map<?, ?>) diagnostic.get("params");
                assertThat(parameters.get("sequence")).isEqualTo(Long.toString(unprovedSequence));
                assertThat(replicaControl(f, A)).containsEntry("generation", cut.getLong("generation"))
                        .containsEntry("collection", cut.getString("collection"))
                        .containsEntry("acknowledgedThrough", cut.getLong("acknowledgedThrough"));
                assertThat(f.cache.getCollection(cut.getString("collection")).find(new Document("_id", id)).first())
                        .containsEntry("name", "before");
                Await.until("the independent Copy to apply and acknowledge the same replacement", WAIT,
                        () -> f.sequence(chain, A) >= unprovedSequence
                                && f.target.getCollection(A).countDocuments(
                                        new Document("oid", id).append("name", "replacement")) == 1,
                        () -> f.confirmed(chain) + " " + control.failure(SrsLogJobRecoveryIT.pipeline(A)));
            }
        }
    }

    @Test
    void selectedCompositeKeyReplaysAnInsertedRowAfterRestartWithoutRescanning() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        record LogicalRow(long sourceId, long oid, String name) {}
        try (var f = new SrsLogJobRecoveryIT.Fixture()) {
            var input = f.source.getCollection(A);
            input.insertMany(List.of(row(11, "from-scan").append("oid", 11L),
                    row(12, "second-scanned").append("oid", 12L)));
            String chain;
            String capture;
            Document cut;
            long inserted;
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process);
                chain = f.warm(control);
                capture = f.documents.chain(chain).getString("captureId");
                var selection = Map.of("kind", "SELECTED", "fields", List.of("oid", "name"));
                var configured = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix(A, capture),
                        Map.of("enabled", true, "rowKey", selection), null);
                assertThat(configured.statusCode()).as(configured.body()).isEqualTo(200);
                var ready = Await.answered("the selected composite-key replica to finish its scan", WAIT, () -> {
                    var candidate = control.srsDetails(SOURCE, suffix(A, capture));
                    return "READY".equals(candidate.get("state")) ? java.util.Optional.of(candidate) : java.util.Optional.empty();
                });
                assertThat(ready).containsEntry("rowKey", selection);
                var replica = f.cache.getCollection((String) ready.get("collection"));
                var scanned = replica.find(new Document("oid", 11L).append("name", "from-scan")).first();
                assertThat(scanned).isNotNull();
                assertThat(scanned.get("_id", Document.class).keySet()).containsExactly("oid", "name");

                String copy = SrsLogJobRecoveryIT.pipeline(A);
                control.lifecycle(copy, LifecycleVerb.PAUSE);
                Await.until("the business reader to quiesce before queuing the replay insert", WAIT,
                        () -> control.state(copy).filter(PipelineState.PAUSED::equals).isPresent(),
                        () -> control.state(copy).toString());

                var vm = process.attachDebugger();
                var replay = arm(vm, "replay", null);
                var held = await(vm, replay, System.nanoTime() + WAIT.toNanos()).events();
                try {
                    replay.disable();
                    cut = replicaControl(f, A);
                    assertThat(cut).containsEntry("phase", "READY").containsEntry("write", null);
                    input.insertOne(row(13, "from-cold-replay").append("oid", 11L));
                    var key = new Document("_id.ring", SrsRingbuffer.ringName(chain, A)).append("op", "i")
                            .append("after._id", SrsLogJobRecoveryIT.storedInt32(13)).append("after.oid", 11L).append("after.name", "from-cold-replay");
                    var stored = Await.answered("the composite-key row to reach the durable log", WAIT,
                            () -> java.util.Optional.ofNullable(f.events.find(key).first()));
                    inserted = SrsLogJobRecoveryIT.logSequence(stored);
                    assertThat(inserted).isEqualTo(cut.getLong("acknowledgedThrough") + 1);
                    Await.until("the source checkpoint to cover the insert while replica replay is held", WAIT,
                            () -> SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), A) >= inserted,
                            () -> f.checkpoint(chain).toJson());
                    assertThat(replica.countDocuments(new Document("oid", 11L))).isOne();
                    assertThat(replicaControl(f, A)).isEqualTo(cut);
                    process.kill();
                } finally {
                    if (process.isAlive()) held.resume();
                }
            }

            assertThat(replicaControl(f, A)).isEqualTo(cut);
            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                var replica = f.cache.getCollection(cut.getString("collection"));
                Await.until("the same replica to durably acknowledge the queued insert after restart", WAIT, () -> {
                    var current = replicaControl(f, A);
                    return "READY".equals(current.getString("phase")) && current.getLong("acknowledgedThrough") == inserted;
                }, () -> replicaControl(f, A) + " " + control.srsDetails(SOURCE, suffix(A, capture)));
                assertThat(replicaControl(f, A)).containsEntry("collection", cut.getString("collection"))
                        .containsEntry("generation", cut.getLong("generation"));
                assertThat(Files.readString(process.output())).doesNotContain("Snapshot read started for table " + A);
                var replayed = replica.find(new Document("oid", 11L).append("name", "from-cold-replay")).first();
                assertThat(replayed).isNotNull();
                assertThat(replayed.get("_id", Document.class).keySet()).containsExactly("oid", "name");
                var expected = input.find().map(row -> new LogicalRow(row.get("_id", Number.class).longValue(),
                        row.get("oid", Number.class).longValue(), row.getString("name"))).into(new ArrayList<>());
                // With a selected composite identity, the source _id is stored separately from the virtual replica _id.
                var actual = replica.find().map(row -> new LogicalRow(row.get("_srs_source_id", Number.class).longValue(),
                        row.get("oid", Number.class).longValue(), row.getString("name"))).into(new ArrayList<>());
                assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(replica.countDocuments(new Document("oid", 11L))).isEqualTo(2);
                System.out.printf("SRS composite replica generation=%d ACK %d -> %d rows=%d%n",
                        cut.getLong("generation"), cut.getLong("acknowledgedThrough"), inserted, actual.size());
            }
        }
    }

    @Test
    void onlyReplicaWithAnExpiredRequiredEventRebuildsWhileCopiesContinue() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture(); var process = f.debuggableProcess()) {
            var control = f.configure(process);
            String chain = f.warm(control);
            String capture = f.documents.chain(chain).getString("captureId");
            assertThat(control.srsDetails(SOURCE, "")).containsEntry("retention", "7d");
            enable(control, A, capture);
            Await.until("A's replica to finish its original snapshot and catch up to the warm Copy", WAIT, () -> {
                var current = replicaControl(f, A);
                return current != null && "READY".equals(current.getString("phase"))
                        && current.getLong("acknowledgedThrough") >= f.sequence(chain, A);
            }, () -> control.srsDetails(SOURCE, suffix(A, capture)).toString());
            assertThat(replicaControl(f, B)).isNull();
            long captureEpoch = f.documents.chain(chain).getLong("epoch");
            String logBefore = Files.readString(process.output());
            String ring = SrsRingbuffer.ringName(chain, A);
            var bounds = f.cache.getCollection("srs_log_bounds");
            var boundsKey = new Document("_id", "srs-log-bounds:" + ring);

            var vm = process.attachDebugger();
            var replay = arm(vm, "replay", null);
            var held = await(vm, replay, System.nanoTime() + WAIT.toNanos()).events();
            Document cut;
            long expired;
            try {
                replay.disable();
                cut = replicaControl(f, A);
                assertThat(cut).containsEntry("phase", "READY").containsEntry("write", null);
                var before = f.confirmed(chain);
                f.writeMixedBatch(3);
                var marker = Await.answered("the A marker to reach the original durable log", WAIT, () ->
                        f.marks(chain, A, 3).stream().findFirst());
                expired = SrsLogJobRecoveryIT.logSequence(marker);
                assertThat(expired).isEqualTo(cut.getLong("acknowledgedThrough") + 1);
                f.awaitTargets(control, chain, 3, before);
                var copied = f.confirmed(chain);
                Await.until("the original source checkpoint to cover both confirmed Copies", WAIT,
                        () -> copied.entrySet().stream().allMatch(entry ->
                                SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), entry.getKey()) >= entry.getValue()),
                        () -> f.checkpoint(chain).toJson());

                // Age the acknowledged warmup and the unread marker in the same disposable ring.
                var markerKey = new Document("_id", marker.get("_id"));
                long expiredTime = java.time.Instant.now().minus(Duration.ofDays(8)).toEpochMilli();
                var warmupKey = new Document("_id", f.marks(chain, A, 2).getFirst().get("_id"));
                assertThat(f.events.updateOne(warmupKey, new Document("$set", new Document("ts", expiredTime)))
                        .getModifiedCount()).isOne();
                assertThat(f.events.updateOne(markerKey, new Document("$set", new Document("ts", expiredTime)))
                        .getModifiedCount()).isOne();
                Await.until("the unread A event to be physically trimmed while the replica is held", WAIT,
                        () -> f.events.find(markerKey).first() == null
                                && bounds.find(boundsKey).first().getLong("trimmedThrough") >= expired,
                        () -> bounds.find(boundsKey).first().toJson());
                assertThat(replicaControl(f, A)).isEqualTo(cut);
                assertThat(f.confirmed(chain)).isEqualTo(copied);
            } finally {
                if (process.isAlive()) held.resume();
            }

            long rebuiltGeneration = cut.getLong("generation") + 1;
            String collection = cut.getString("collection");
            Await.until("only A's replica to rebuild on its original mapping past the expired event", WAIT, () -> {
                var current = replicaControl(f, A);
                return "READY".equals(current.getString("phase")) && current.getLong("generation") == rebuiltGeneration
                        && current.getLong("acknowledgedThrough") >= expired;
            }, () -> replicaControl(f, A).toJson() + " " + control.srsDetails(SOURCE, suffix(A, capture)));
            assertThat(replicaControl(f, A)).containsEntry("collection", collection);
            assertThat(replicaControl(f, B)).isNull();

            var beforeNext = f.confirmed(chain);
            f.writeMixedBatch(4);
            f.awaitTargets(control, chain, 4, beforeNext);
            long nextAck = f.sequence(chain, A);
            Await.until("the rebuilt A replica to confirm through the post-rebuild marker", WAIT, () -> {
                var current = replicaControl(f, A);
                return "READY".equals(current.getString("phase")) && current.getLong("generation") == rebuiltGeneration
                        && current.getLong("acknowledgedThrough") >= nextAck;
            }, () -> replicaControl(f, A).toJson());
            var replica = f.cache.getCollection(collection);
            assertThat(replica.find().map(SrsReplicaCatchUpRecoveryIT::assignmentRow).into(new ArrayList<>()))
                    .containsExactlyInAnyOrderElementsOf(f.source.getCollection(A).find()
                            .map(SrsReplicaCatchUpRecoveryIT::assignmentRow).into(new ArrayList<>()));
            assertThat(f.documents.miningChainIds()).containsExactly(chain);
            assertThat(f.documents.chain(chain)).containsEntry("captureId", capture).containsEntry("epoch", captureEpoch);
            assertThat(control.state(SrsLogJobRecoveryIT.pipeline(B))).contains(PipelineState.RUNNING);
            String logAfter = Files.readString(process.output());
            for (String table : List.of(A, B)) {
                String witness = "Snapshot read started for table " + table;
                long beforeScans = logBefore.lines().filter(line -> line.contains(witness)).count();
                long afterScans = logAfter.lines().filter(line -> line.contains(witness)).count();
                assertThat(afterScans - beforeScans).isEqualTo(table.equals(A) ? 1L : 0L);
            }
            System.out.printf("SRS expired replica event=%d priorAck=%d rebuild=%d while Copies advanced %s -> %s%n",
                    expired, cut.getLong("acknowledgedThrough"), rebuiltGeneration, beforeNext, f.confirmed(chain));
        }
    }

    @Test
    void savedRowKeySurvivesAProcessExitBeforeTheMappedReplicaCanStartRebuilding() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture();
                var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.openExisting(
                        new io.tapstate.adapters.mongostore.MongoConnectionSettings(f.storage.configurationUri(), null,
                                Duration.ofSeconds(5)));
                var cache = io.tapstate.adapters.mongostore.MongoCacheDomain.connect(
                        configuration.bindings().load().orElseThrow().cache(), Duration.ofSeconds(5), "replica-key-cut")) {
            var scope = configuration.bindings().cachePreparation().orElseThrow().businessScope();
            var selected = Map.of("kind", "SELECTED", "fields", List.of("oid", "name"));
            var expectedKey = new io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey(
                    io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("oid", "name"));
            var primary = List.of("_id");
            var previousKey = List.<Map<String, Object>>of(Map.of("_id", 1));
            String capture;
            Document cut;
            io.tapstate.spi.store.SrsReplicaSettingsStore.Identity identity;
            io.tapstate.spi.store.SrsReplicaId replicaId;
            io.tapstate.spi.store.SrsReplicaLookup lookup;
            io.tapstate.spi.store.SrsReplicaSettingsStore.Settings savedKey;
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process);
                String chain = f.warm(control);
                capture = f.documents.chain(chain).getString("captureId");
                enable(control, A, capture);
                Await.until("A's discovered-key replica to finish the original scan", WAIT,
                        () -> "READY".equals(control.srsDetails(SOURCE, suffix(A, capture)).get("state")),
                        () -> control.srsDetails(SOURCE, suffix(A, capture)).toString());
                identity = new io.tapstate.spi.store.SrsReplicaSettingsStore.Identity(SOURCE, capture, f.source.getName(), "", A);
                replicaId = new io.tapstate.spi.store.SrsReplicaId(scope, SOURCE, capture, f.source.getName(), "", A);
                lookup = cache.srsReplicaLookup(scope, () -> { });

                var vm = process.attachDebugger();
                var replay = arm(vm, "replay", null);
                var held = await(vm, replay, System.nanoTime() + WAIT.toNanos()).events();
                try {
                    replay.disable();
                    cut = replicaControl(f, A);
                    assertThat(cut).containsEntry("phase", "READY").containsEntry("write", null);
                    long generation = cut.getLong("generation");
                    long oldVersion = cut.getLong("keyVersion");
                    long through = cut.getLong("acknowledgedThrough");
                    assertThat(lookup.matching(replicaId, generation, oldVersion, through, primary, previousKey).orElseThrow())
                            .hasSize(1);
                    var changed = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix(A, capture),
                            Map.of("enabled", true, "expectedKeyVersion", oldVersion, "rowKey", selected), null);
                    assertThat(changed.statusCode()).as(changed.body()).isEqualTo(200);
                    savedKey = configuration.srsReplicaSettings().get(identity).orElseThrow();
                    assertThat(savedKey.keyVersion()).isEqualTo(oldVersion + 1);
                    assertThat(savedKey.rowKey()).isEqualTo(expectedKey);
                    var waiting = control.srsDetails(SOURCE, suffix(A, capture));
                    assertThat(waiting).containsEntry("state", "BUILDING").containsEntry("rowKey", selected)
                            .containsEntry("collection", cut.getString("collection"));
                    assertThat(replicaControl(f, A)).isEqualTo(cut);
                    assertThat(lookup.matching(replicaId, generation, savedKey.keyVersion(), through, primary, previousKey)).isEmpty();
                    process.kill();
                } finally {
                    if (process.isAlive()) held.resume();
                }
            }

            assertThat(configuration.srsReplicaSettings().get(identity)).contains(savedKey);
            assertThat(replicaControl(f, A)).isEqualTo(cut);
            try (var process = Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                long nextGeneration = cut.getLong("generation") + 1;
                var ready = Await.answered("the original mapped replica to rebuild using the saved key", WAIT, () -> {
                    var current = replicaControl(f, A);
                    return "READY".equals(current.getString("phase")) && current.getLong("generation") == nextGeneration
                            && current.getLong("keyVersion") == savedKey.keyVersion()
                            ? java.util.Optional.of(current) : java.util.Optional.empty();
                });
                String collection = cut.getString("collection");
                assertThat(ready).containsEntry("collection", collection);
                assertThat(lookup.matching(replicaId, cut.getLong("generation"), cut.getLong("keyVersion"),
                        cut.getLong("acknowledgedThrough"), primary, previousKey)).isEmpty();
                var rows = f.cache.getCollection(collection);
                var sample = rows.find(new Document("oid", 1).append("name", "snapshot")).first();
                assertThat(sample).isNotNull();
                var physicalKey = sample.get("_id", Document.class);
                assertThat(physicalKey.keySet()).containsExactly("oid", "name");
                assertThat(lookup.matching(replicaId, nextGeneration, savedKey.keyVersion(), ready.getLong("acknowledgedThrough"),
                        primary, List.of(Map.of("_id", physicalKey))).orElseThrow()).hasSize(1);
                var projector = new io.tapstate.runtime.srs.SrsReplicaRows(collection, expectedKey.fields(), "_id", "_srs_source_id");
                assertThat(rows.find().map(row -> assignmentRow(new Document(projector.restore(row)))).into(new ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(f.source.getCollection(A).find()
                                .map(SrsReplicaCatchUpRecoveryIT::assignmentRow).into(new ArrayList<>()));
                System.out.printf("SRS saved key version=%d recovered generation=%d collection=%s%n",
                        savedKey.keyVersion(), nextGeneration, collection);
            }
        }
    }

    private static long loggedUpdate(SrsLogJobRecoveryIT.Fixture f, String chain, int id, String field, Object value) {
        var filter = new Document("_id.ring", SrsRingbuffer.ringName(chain, A))
                .append("op", "u").append("after._id", SrsLogJobRecoveryIT.storedInt32(id)).append("after." + field, value).append("rowDelta.set", field);
        var event = Await.answered("the assignment of " + field + " to enter the durable log", WAIT,
                () -> java.util.Optional.ofNullable(f.events.find(filter).first()));
        var delta = event.get("rowDelta", Document.class);
        assertThat(delta).containsEntry("key", "_id");
        assertThat(delta.getList("set", String.class)).containsExactly(field);
        assertThat(delta.getList("unset", String.class)).isEmpty();
        return SrsLogJobRecoveryIT.logSequence(event);
    }

    private static org.assertj.core.groups.Tuple assignmentRow(Document row) {
        var rank = row.get("rank", Number.class);
        return org.assertj.core.groups.Tuple.tuple(row.get("_id", Number.class).longValue(),
                row.get("oid", Number.class).longValue(), row.get("name"), row.containsKey("nullable"),
                row.get("nullable"), row.get("untouched"), rank == null ? null : rank.longValue(),
                row.containsKey("retired"), row.get("retired"), row.get("nested"));
    }

    private record Hit(EventSet events, ThreadReference thread) {}

    private static Hit await(VirtualMachine vm, BreakpointRequest point, long deadline) throws InterruptedException {
        while (System.nanoTime() < deadline) {
            var events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            for (var event : events) if (event instanceof BreakpointEvent hit && point.equals(hit.request())) {
                return new Hit(events, hit.thread());
            }
            events.resume();
        }
        throw new AssertionError("D did not reach " + point.location());
    }

    private static BreakpointRequest arm(VirtualMachine vm, String name, ThreadReference thread) {
        var method = vm.classesByName("io.tapstate.runtime.srs.SrsReplicaTableRun").getFirst().methodsByName(name).getFirst();
        var point = vm.eventRequestManager().createBreakpointRequest(method.location());
        point.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
        if (thread != null) point.addThreadFilter(thread);
        point.enable();
        return point;
    }

    private static void enable(ControlPlane control, String table, String capture) {
        var result = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix(table, capture),
                Map.of("enabled", true), null);
        assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
    }

    private static Document control(SrsLogJobRecoveryIT.Fixture f) {
        return replicaControl(f, D);
    }

    private static Document replicaControl(SrsLogJobRecoveryIT.Fixture f, String table) {
        return f.cache.getCollection("srs_replica_control").find(new Document("_id.sourceId", SOURCE).append("_id.table", table)).first();
    }

    private static String suffix(String table, String capture) { return "/replicas/" + table + "?capture=" + capture; }
    private static Document row(int id, String name) { return new Document("_id", id).append("name", name); }
    private static org.assertj.core.groups.Tuple rowValue(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("_id")).longValue(), row.getString("name"));
    }
}
