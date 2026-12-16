package io.tapstate.e2e;

import io.tapstate.testsupport.RequiresDocker;
import org.junit.jupiter.api.Test;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** An image from the packaged web resources is served anonymously while API reads stay protected. */
@RequiresDocker
class APackagedRootImagesArePublicWithoutAuthenticationIT {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @Test
    void aNewRootImageReachesTheStaticHandlerWithoutOpeningTheApi() throws Exception {
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            storage.loginAndAwaitBusiness(new ControlPlane(server.baseUrl()));
            var image = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/future-brand-image.svg"))
                            .timeout(Duration.ofSeconds(10)).header("Accept", "image/svg+xml").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(image.statusCode()).isEqualTo(200);
            assertThat(image.headers().firstValue("Content-Type")).contains("image/svg+xml");
            assertThat(image.body()).contains("e2e-public-image");
            assertPublicImageCache(image);
            String lastModified = image.headers().firstValue("Last-Modified").orElseThrow();

            var revalidated = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/future-brand-image.svg"))
                            .timeout(Duration.ofSeconds(10)).header("If-Modified-Since", lastModified).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(revalidated.statusCode()).isEqualTo(304);
            assertPublicImageCache(revalidated);

            var head = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/future-brand-image.svg"))
                            .timeout(Duration.ofSeconds(10)).method("HEAD", HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(head.statusCode()).isEqualTo(200);
            assertThat(head.headers().firstValue("Content-Type")).contains("image/svg+xml");
            assertPublicImageCache(head);
            assertThat(head.body()).isEmpty();

            var nestedAssetImage = http.send(HttpRequest.newBuilder(
                                    server.baseUrl().resolve("/assets/connectors/overview/pg.svg"))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(nestedAssetImage.statusCode()).isEqualTo(200);
            assertThat(nestedAssetImage.body()).contains("e2e-overview-pg");
            assertPublicImageCache(nestedAssetImage);

            var flatAssetImage = http.send(HttpRequest.newBuilder(
                                    server.baseUrl().resolve("/assets/logo-a1b2c3d4.svg"))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(flatAssetImage.statusCode()).isEqualTo(200);
            assertThat(flatAssetImage.body()).contains("e2e-fingerprinted-logo");
            assertPublicImageCache(flatAssetImage);

            var missingImage = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/assets/missing.svg"))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(missingImage.statusCode()).isEqualTo(404);
            assertNoStoreCache(missingImage);

            var indexHtml = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/index.html"))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(indexHtml.statusCode()).isEqualTo(200);
            assertNoStoreCache(indexHtml);

            var assetJs = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/assets/web-packaging.js"))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(assetJs.statusCode()).isEqualTo(200);
            assertNoStoreCache(assetJs);

            var api = http.send(HttpRequest.newBuilder(server.baseUrl().resolve("/api/sources"))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(api.statusCode()).isEqualTo(401);
            assertThat(api.body()).contains("TS0210003");
        }
    }

    private static void assertPublicImageCache(HttpResponse<String> response) {
        assertThat(cacheControlDirectives(response))
                .containsExactlyInAnyOrder("public", "max-age=3600", "stale-while-revalidate=86400");
        assertThat(response.headers().firstValue("Pragma")).isEmpty();
        assertThat(response.headers().firstValue("Expires")).isEmpty();
    }

    private static void assertNoStoreCache(HttpResponse<String> response) {
        assertThat(cacheControlDirectives(response)).contains("no-store");
    }

    private static java.util.List<String> cacheControlDirectives(HttpResponse<String> response) {
        String header = response.headers().firstValue("Cache-Control").orElse("");
        assertThat(header).isNotBlank();
        return java.util.Arrays.stream(header.split(","))
                .map(String::trim)
                .toList();
    }
}
