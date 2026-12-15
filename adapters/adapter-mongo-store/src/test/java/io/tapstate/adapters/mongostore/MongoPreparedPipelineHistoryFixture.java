package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import static org.assertj.core.api.Assertions.assertThat;

/** Completes a deliberately hand-seeded Pipeline preparation before a test exercises authorization end. */
final class MongoPreparedPipelineHistoryFixture {
    private MongoPreparedPipelineHistoryFixture() {}

    static void seed(MongoClient client, MongoDatabase database, PipelineIntentScope scope) {
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, scope.pipelineId());
        try (var session = client.startSession()) {
            SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY.prepareCollectionOn(database, session);
            SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.prepareCollectionOn(database, session);
            session.withTransaction(() -> {
                var row = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,
                        new Document("_id", MongoWorkloadClaimStore.id(key))
                                .append("pipelineScope", MongoPipelinePreparationFacts.scope(scope))).first();
                assertThat(row).isNotNull();
                var preparation = row.get("pipelinePreparation", Document.class);
                assertThat(preparation).isNotNull().containsEntry("phase", "PREPARED");
                String preparationId = preparation.getString("preparationId");
                assertThat(preparationId).isNotBlank();
                new MongoCacheClusterHistory(database).seedPipeline(session, scope, preparationId);
                return null;
            }, TransactionOptions.builder().readConcern(ReadConcern.LOCAL)
                    .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
        }
    }
}
