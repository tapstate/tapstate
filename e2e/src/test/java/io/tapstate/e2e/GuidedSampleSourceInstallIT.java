package io.tapstate.e2e;

import io.tapstate.control.core.SampleSourceCredentialsProvider;
import io.tapstate.core.common.JsonReader;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import static org.assertj.core.api.Assertions.assertThat;

/** The sample installation job and saved Source mode have no declarative E2E matcher. */
@RequiresDocker
class GuidedSampleSourceInstallIT {
    private static final String SAMPLE = "sample_orders_fixture";

    @Test
    void aFreshGuidedSampleIsReadyToReadChangesWithoutEditingItsSource(@TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Files.writeString(source.resolve("orders.csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage, List.of(
                     "--spring.main.sources=" + SampleCatalog.class.getName(),
                     "--fixture.guided-sample-uri=" + source))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));

            var catalog = control.sourceRequest("GET", "/api/sample-sources/catalog", null, null, 200);
            assertThat(catalog.body()).contains(SAMPLE, "\"guidedDemo\":true");
            var started = object(control.sourceRequest("POST", "/api/sample-sources/installations",
                    Map.of("ids", List.of(SAMPLE)), null, 200).body());
            String path = "/api/sample-sources/installations/" + started.get("id");
            Await.until("sample installation to finish", Duration.ofSeconds(30),
                    () -> Boolean.TRUE.equals(object(control.sourceRequest("GET", path, null, null, 200).body())
                            .get("finished")),
                    () -> control.sourceRequest("GET", path, null, null, 200).body());
            var finished = object(control.sourceRequest("GET", path, null, null, 200).body());
            assertThat((List<?>) finished.get("items")).singleElement().satisfies(item ->
                    assertThat(((Map<?, ?>) item).get("stage")).isEqualTo("READY"));

            var saved = object(control.sourceRequest("GET", "/api/sources/" + SAMPLE, null, null, 200).body());
            assertThat(saved.get("mode")).as("fresh guided sample's persisted Source mode").isEqualTo("cdc");
        }
    }

    private static Map<?, ?> object(String json) {
        return (Map<?, ?>) JsonReader.parse(json);
    }

    /** Only the sample catalog/config is a fixture; the installation HTTP, connector, discovery and store are real. */
    @Configuration(proxyBeanMethods = false)
    static class SampleCatalog {
        @Bean
        @Primary
        SampleSourceCredentialsProvider guidedSampleProvider(@Value("${fixture.guided-sample-uri}") String uri) {
            return new SampleSourceCredentialsProvider() {
                @Override public boolean available() { return true; }

                @Override public Credentials fetch() {
                    throw new AssertionError("selected sample installation must not use legacy credentials");
                }

                @Override public List<Definition> catalog() {
                    return List.of(new Definition(SAMPLE, "Orders fixture", "Guided sample",
                            E2eConnectorJar.CONNECTOR_ID, true, true, "orders", null, null));
                }

                @Override public Map<String, Object> settingsFor(String id) {
                    assertThat(id).isEqualTo(SAMPLE);
                    return Map.of("uri", uri);
                }
            };
        }
    }
}
