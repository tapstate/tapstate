package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.Filter;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.MAP;

@RequiresDocker
class ViewsCatalogIdentityBudgetIT {
    private static final LinkedBlockingQueue<Map<String, Object>> READS = new LinkedBlockingQueue<>();

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(
            DockerImageName.parse(System.getProperty("tapstate.e2e.mongo-image", "mongo:7.0"))
                    .asCompatibleSubstituteFor("mongo"))
            .withTmpFs(Map.of("/data/db", "rw,size=512m", "/data/configdb", "rw,size=16m"));

    @Test
    void refreshingTheCatalogDoesNotLookUpEveryUnrelatedSource() throws Exception {
        try (var storage = PreparedNativeStore.createOn(MONGO);
             var configuration = MongoConfigurationDomain.openExisting(
                     new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
             var server = startWithValidation(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            configuration.artifacts().saveAll(List.of(
                    source(storage, "orders", List.of(TableRef.literal("orders"))),
                    new DslParser().parse("""
                            version: tapstate/v1
                            kind: pipeline
                            id: order-catalog
                            source: orders
                            view: {id: order-view, from: orders, primary_key: _id}
                            """)));

            var baseline = read(control, storage.configurationDatabase());
            var originalHealth = health(control, storage.configurationDatabase());
            configuration.artifacts().saveAll(IntStream.range(0, 12)
                    .mapToObj(index -> (Resource) source(storage, "unused-" + index, null)).toList());
            var expanded = read(control, storage.configurationDatabase());
            var updatedHealth = health(control, storage.configurationDatabase());
            assertThat(updatedHealth.body()).isEqualTo(originalHealth.body());
            assertThat(updatedHealth.configCommands()).as("health lookups stay scoped to the selected view")
                    .isEqualTo(originalHealth.configCommands());
            assertThat(expanded.body()).isEqualTo(baseline.body());
            assertThat(expanded.configCommands() - baseline.configCommands())
                    .as("additional CONFIG inventory commands for 12 unrelated Sources").isLessThanOrEqualTo(2);
        } finally {
            READS.clear();
        }
    }

    private static ServerHandle startWithValidation(PreparedNativeStore storage) throws Exception {
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                storage.cacheUri(), storage.cacheDatabase(), null);
        try (var schema = MongoConfigurationDomain.prepareValidationSchema(settings, storage.clusterId(), UUID.randomUUID());
             var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(5), "view-health-fixture")) {
            schema.prepareCache(cache);
            while (!schema.advance(20).ready()) { }
        }
        return InProcessServer.startPrepared(storage, List.of("--spring.main.sources=" + Measurements.class.getName()));
    }

    private static SourceResource source(PreparedNativeStore storage, String id, List<TableRef> tables) {
        return new SourceResource(id, null, "mongodb", Map.of("isUri", true, "uri", storage.masterUri()),
                null, tables, null, null);
    }

    private static Reading read(ControlPlane control, String database) throws InterruptedException {
        var body = (Map<?, ?>) JsonReader.parse(control.viewsJson());
        assertThat((List<?>) body.get("unresolved")).isEmpty();
        assertThat((List<?>) body.get("items")).singleElement().satisfies(item -> {
            var row = (Map<?, ?>) item;
            assertThat(item).asInstanceOf(MAP).containsEntry("id", "order-catalog:order-view");
            ((Map<?, ?>) row.get("status")).remove("refreshedAt");
        });
        return measured(body, database);
    }

    private static Reading health(ControlPlane control, String database) throws InterruptedException {
        var response = control.sourceRequest("GET",
                "/api/views/health?pipeline=order-catalog&view=order-catalog:order-view", null, null, 200);
        var body = (Map<?, ?>) JsonReader.parse(response.body());
        assertThat(new java.util.LinkedHashMap<Object, Object>(body)).containsEntry("state", "NOT_CONFIGURED").containsEntry("history", List.of());
        return measured(body, database);
    }

    private static Reading measured(Map<?, ?> body, String database) throws InterruptedException {
        var receipt = READS.poll(5, TimeUnit.SECONDS);
        assertThat(receipt).containsEntry("complete", true);
        var inventoryCollections = List.of(SystemCollections.SOURCES.collectionName(), SystemCollections.PIPELINES.collectionName());
        long commands = ((List<?>) receipt.get("mongo_groups")).stream().map(Map.class::cast)
                .filter(group -> database.equals(group.get("database")) && inventoryCollections.contains(group.get("collection")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
        assertThat(commands).isPositive();
        return new Reading(body, commands);
    }

    private record Reading(Map<?, ?> body, long configCommands) { }

    @Configuration(proxyBeanMethods = false)
    public static class Measurements {
        @Bean
        FilterRegistrationBean<Filter> catalogMeasurements() {
            Filter filter = (request, response, chain) -> {
                try (var scope = MongoHttpDiagnosticsScope.open()) {
                    try {
                        chain.doFilter(request, response);
                    } finally {
                        READS.add(scope.snapshot());
                    }
                }
            };
            var registration = new FilterRegistrationBean<>(filter);
            registration.addUrlPatterns("/api/views", "/api/views/health");
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
            return registration;
        }
    }
}
