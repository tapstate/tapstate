package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;

import static org.assertj.core.api.Assertions.assertThat;

/** Counts only synchronous driver events on this server's request thread, including authentication. */
@Configuration(proxyBeanMethods = false)
class BuilderCommandMeasurements {
    static final String SOURCE = "--spring.main.sources=" + BuilderCommandMeasurements.class.getName();
    private static final String RECEIPT = "X-Test-Command-Receipt";
    private final Map<String, CompletableFuture<Map<String, Object>>> measurements = new ConcurrentHashMap<>();

    @Bean FilterRegistrationBean<Filter> builderMeasurements() {
        Filter filter = (request, response, chain) -> {
            var http = (HttpServletRequest) request;
            var result = (HttpServletResponse) response;
            var receipt = new CompletableFuture<Map<String, Object>>();
            String id = UUID.randomUUID().toString();
            measurements.put(id, receipt);
            result.setHeader(RECEIPT, id);
            try (var scope = MongoHttpDiagnosticsScope.open()) {
                try {
                    chain.doFilter(request, response);
                } finally {
                    var snapshot = scope.snapshot();
                    receipt.complete(snapshot);
                    String route = http.getRequestURI().replaceAll("/[0-9a-f-]{32,36}", "/id");
                    System.out.println("BUILDER_MONGO " + http.getMethod() + " " + route + " "
                            + result.getStatus() + " " + counts(snapshot));
                }
            }
        };
        var registration = new FilterRegistrationBean<>(filter);
        registration.addUrlPatterns("/api/pipelines/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return registration;
    }

    private static Map<String, Long> counts(Map<String, Object> snapshot) {
        var counts = new TreeMap<String, Long>();
        for (var row : (List<?>) snapshot.get("mongo_groups")) {
            var group = (Map<?, ?>) row;
            String key = group.get("collection") + "." + group.get("command");
            counts.merge(key, ((Number) group.get("started")).longValue(), Long::sum);
            long failed = ((Number) group.get("failures")).longValue();
            if (failed > 0) counts.merge(key + ".failed", failed, Long::sum);
        }
        return counts;
    }

    Map<String, Long> commands(HttpResponse<?> response) throws Exception {
        String id = response.headers().firstValue(RECEIPT).orElseThrow();
        var snapshot = measurements.remove(id).get(10, TimeUnit.SECONDS);
        assertThat(snapshot).containsEntry("complete", true).containsEntry("grouped_as_other", 0);
        return counts(snapshot);
    }

    void verifyRead(HttpResponse<?> response, String... expectedCollections) throws Exception {
        var counts = commands(response);
        var reads = new TreeMap<String, Long>();
        counts.forEach((key, count) -> {
            if (key.startsWith("ai_") && !key.endsWith(".getMore")) reads.put(key, count);
        });
        var expected = new TreeMap<String, Long>();
        for (String collection : expectedCollections) expected.put("ai_" + collection + ".find", 1L);
        assertThat(reads).as("bounded conversation reads, all commands %s", counts).isEqualTo(expected);
    }
}
