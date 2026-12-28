package io.tapstate.app;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.web.server.WebServer;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.boot.web.server.servlet.context.ServletWebServerInitializedEvent;

import static org.assertj.core.api.Assertions.assertThat;

class ImageHealthPortTest {
    private record BoundServer(int port) implements WebServer {
        @Override public int getPort() { return port; }
        @Override public void start() {}
        @Override public void stop() {}
    }

    @Test
    void onlyTheOpImageRegistersTheHealthPortPublisher() {
        assertThat(Bootstrap.serviceApplication(null).getListeners()).noneMatch(ImageHealthPort.class::isInstance);
        assertThat(Bootstrap.serviceApplication("false").getListeners()).noneMatch(ImageHealthPort.class::isInstance);
        assertThat(Bootstrap.serviceApplication("true").getListeners())
                .filteredOn(ImageHealthPort.class::isInstance)
                .containsExactly(new ImageHealthPort(Path.of("/run/tapstate"), Path.of("/proc/self/stat")));
    }

    @Test
    void missingProcessStatSkipsPublicationWithoutThrowing(@TempDir Path directory) {
        var publisher = new ImageHealthPort(directory, directory.resolve("missing-stat"));
        try (var main = new ServletWebServerApplicationContext()) {
            publisher.onApplicationEvent(new ServletWebServerInitializedEvent(new BoundServer(9090), main));
            assertThat(directory.resolve("health")).doesNotExist();
            assertThat(directory.resolve("health.new")).doesNotExist();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "1 (java S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 456",
            "1 (java)",
            "1 (java) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18"
    })
    void malformedProcessStatLeavesThePreviousRecordUntouched(String input, @TempDir Path directory) throws IOException {
        Path stat = Files.writeString(directory.resolve("stat"), input);
        Path record = Files.writeString(directory.resolve("health"), "1 123 8080\n");
        try (var main = new ServletWebServerApplicationContext()) {
            var publisher = new ImageHealthPort(directory, stat);
            publisher.onApplicationEvent(new ServletWebServerInitializedEvent(new BoundServer(9090), main));
            assertThat(Files.readString(record)).isEqualTo("1 123 8080\n");
            assertThat(directory.resolve("health.new")).doesNotExist();
        }
    }

    @Test
    void onlyTheMainListenerCanReplaceThePreviousPort(@TempDir Path directory) throws IOException {
        Path stat = directory.resolve("stat");
        Files.writeString(stat, "1 (java ) worker) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 456 20");
        var publisher = new ImageHealthPort(directory, stat);
        Path record = directory.resolve("health");
        Files.writeString(record, "1 123 8080\n");
        try (var main = new ServletWebServerApplicationContext();
             var auxiliary = new ServletWebServerApplicationContext()) {
            publisher.onApplicationEvent(new ServletWebServerInitializedEvent(new BoundServer(9090), main));
            String expected = ProcessHandle.current().pid() + " 456 9090\n";
            assertThat(Files.readString(record)).isEqualTo(expected);
            assertThat(directory.resolve("health.new")).doesNotExist();

            auxiliary.setServerNamespace("management");
            var event = new ServletWebServerInitializedEvent(new BoundServer(9999), auxiliary);
            publisher.onApplicationEvent(event);
            assertThat(Files.readString(record)).isEqualTo(expected);
            auxiliary.setServerNamespace(null);
            auxiliary.setParent(main);
            publisher.onApplicationEvent(event);
            assertThat(Files.readString(record)).isEqualTo(expected);
        }
    }
}
