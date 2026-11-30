package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoCollection;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.OrderedStateStore;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

@RequiresDocker
class MongoRetiredPayloadBatchCostIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final int BATCH_SIZE = 256;
    private static final int GENERATION_ROWS = 65_536;

    @Test void cleanupScansOnlyABatchOfRetiredOperatorState() {
        MongoCachePipelineRebuildsIT.withFixture(MONGO::getReplicaSetUrl, MONGO::getReplicaSetUrl, false, f -> {
            var placement = new OperatorPlacement(f.scope(), f.cache().getName(), OperatorPlacement.Resource.AGGREGATE_STATE,
                    "totals", "root", "members");
            var store = (OrderedStateStore) f.domain().operatorState(placement, f.advance("flow"), () -> {});
            store.commit(List.of(new OrderedStateStore.Entry(new byte[8], new byte[]{1})), List.of());
            var rows = SystemCollections.CACHE_AGGREGATE_STATE.on(f.cache());
            fillGeneration(rows);

            var pending = f.pending(0);
            var receipt = f.rebuilds().prepare(pending, f.node(), Duration.ofMinutes(2), Instant.now());
            f.configuration().rebuilds().complete(receipt);
            var cleanup = f.domain().retiredPipelinePayloads(f.business(), () -> {});
            var original = cleanup.find(f.scope()).orElseThrow();

            var profile = f.cache().getCollection("system.profile");
            f.cache().runCommand(new Document("profile", 2));
            try {
                assertThat(cleanup.reclaim(original, f.node())).isEqualTo(BATCH_SIZE);
            } finally {
                f.cache().runCommand(new Document("profile", 0));
            }
            assertThat(rows.countDocuments()).isEqualTo(GENERATION_ROWS - BATCH_SIZE);

            var work = profile.find(new Document("ns", rows.getNamespace().getFullName())
                            .append("op", new Document("$in", List.of("query", "getmore", "remove"))))
                    .projection(new Document("_id", 0).append("op", 1).append("planSummary", 1).append("millis", 1)
                            .append("nreturned", 1).append("ndeleted", 1).append("keysExamined", 1).append("docsExamined", 1))
                    .into(new ArrayList<>());
            assertThat(work).isNotEmpty();
            assertThat(work.stream().mapToLong(row -> examined(row, "keysExamined")).sum())
                    .as("index keys examined while reclaiming %s of %s rows, profiler: %s", BATCH_SIZE, GENERATION_ROWS, work)
                    .isLessThanOrEqualTo(4 * BATCH_SIZE);
            assertThat(work.stream().mapToLong(row -> examined(row, "docsExamined")).sum())
                    .as("documents examined while reclaiming %s of %s rows, profiler: %s", BATCH_SIZE, GENERATION_ROWS, work)
                    .isLessThanOrEqualTo(4 * BATCH_SIZE);
        });
    }

    private static void fillGeneration(MongoCollection<Document> rows) {
        var sample = rows.find().first();
        assertThat(sample).isNotNull();
        var id = sample.get("_id", Document.class);
        var batch = new ArrayList<Document>();
        // Reuse a real persisted row and placement so only the ordered key changes.
        for (int key = 1; key < GENERATION_ROWS; key++) {
            batch.add(new Document(sample).append("_id", new Document(id).append("key", HexFormat.of().toHexDigits((long) key))));
            if (batch.size() == 4096 || key == GENERATION_ROWS - 1) {
                rows.insertMany(batch);
                batch.clear();
            }
        }
    }

    private static long examined(Document row, String counter) {
        var value = row.get(counter, Number.class);
        return value == null ? 0 : value.longValue();
    }
}
