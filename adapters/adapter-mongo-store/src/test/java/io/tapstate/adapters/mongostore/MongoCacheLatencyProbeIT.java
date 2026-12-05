package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.util.ArrayList;
import java.util.Collections;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.assertThat;

@RequiresDocker
class MongoCacheLatencyProbeIT {
    @Container static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @Test void warmedAndPartialRoundsOnlySendPingToTheBoundDatabase() {
        String database = "cache_rtt_commands";
        String uri = MONGO.getReplicaSetUrl(database);
        var commands = new ArrayList<String>();
        var binding = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, uri, database, null);
        try (var observer = MongoClients.create(uri);
                var cache = MongoCacheDomain.connect(binding, java.time.Duration.ofSeconds(5), "cache-latency-fixture");
                var probe = cache.latencyProbe()) {
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                var warmed = probe.measure();
                assertThat(warmed.samples()).isEqualTo(5);
                assertThat(warmed.medianNanos()).isPositive();
                assertThat(commands).containsExactlyElementsOf(Collections.nCopies(5, "ping"));
                commands.clear();
                observer.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 2))
                        .append("data", new Document("failCommands", java.util.List.of("ping")).append("errorCode", 13)
                                .append("appName", "tapstate-cache-latency")));
                commands.clear();
                var partial = probe.measure();
                assertThat(partial.samples()).isEqualTo(3);
                assertThat(partial.medianNanos()).isPositive();
                assertThat(commands).containsExactlyElementsOf(Collections.nCopies(5, "ping"));
                observer.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 5))
                        .append("data", new Document("failCommands", java.util.List.of("ping"))
                                .append("appName", "tapstate-cache-latency").append("blockConnection", true).append("blockTimeMS", 300)));
                commands.clear();
                var slow = probe.measure();
                assertThat(slow.samples()).isEqualTo(5);
                assertThat(slow.medianNanos()).isGreaterThanOrEqualTo(250_000_000L).isLessThan(2_000_000_000L);
                assertThat(commands).containsExactlyElementsOf(Collections.nCopies(5, "ping"));
                assertThat(observer.getDatabase(database).listCollectionNames()).isEmpty();
            } finally {
                MongoCommandObservation.CURRENT.remove();
                observer.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
        }
    }
}
