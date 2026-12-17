package io.tapstate.control.restapi;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StaticImageCacheControlFilterTest {

    private final StaticImageCacheControlFilter filter = new StaticImageCacheControlFilter();

    @Test
    void classifiesPackagedRootAndAssetStaticImagesWithUniformPublicPolicy() {
        String cached = StaticImageCacheControlFilter.PUBLIC_IMAGE_CACHE.getHeaderValue();

        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/tapstate-mark.svg"))).isEqualTo(cached);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/favicon.ico"))).isEqualTo(cached);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/connectors/overview/pg.svg")))
                .isEqualTo(cached);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/sqlserver-enterprise.svg")))
                .isEqualTo(cached);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/logo-a1b2c3d4.svg")))
                .isEqualTo(cached);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/angular-html-C0-Hp2B2.png")))
                .isEqualTo(cached);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/logo-1234.svg")))
                .isEqualTo(cached);

        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/index.html"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/index-DGgRnAHe.js"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/.svg"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/connectors/.svg"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/../tapstate-mark.svg"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets//logo-a1b2c3d4.svg"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/bad$name.svg"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/assets/noext"))).isNull();
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(get("/api/sources/logo.svg"))).isNull();

        MockHttpServletRequest post = new MockHttpServletRequest("POST", "/tapstate-mark.svg");
        post.setServletPath("/tapstate-mark.svg");
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(post)).isNull();

        MockHttpServletRequest forward = get("/tapstate-mark.svg");
        forward.setDispatcherType(DispatcherType.FORWARD);
        assertThat(StaticImageCacheControlFilter.resolveCacheControl(forward)).isNull();
    }

    @Test
    void skipsPublicCachingOnCookiesNonImageContentErrorsRedirectsExplicitHeadersAndExceptions() throws Exception {
        MockHttpServletResponse withCookie = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), withCookie, (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setContentType("image/svg+xml");
            http.addHeader(HttpHeaders.SET_COOKIE, "session=secret");
            http.getOutputStream().write("<svg/>".getBytes(StandardCharsets.UTF_8));
        });
        assertThat(withCookie.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();

        MockHttpServletResponse nonImage = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), nonImage, (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setContentType("text/html;charset=UTF-8");
            http.getOutputStream().write("<html/>".getBytes(StandardCharsets.UTF_8));
        });
        assertThat(nonImage.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();

        MockHttpServletResponse error = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), error, (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setContentType("image/svg+xml");
            http.sendError(HttpServletResponse.SC_NOT_FOUND);
        });
        assertThat(error.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();

        MockHttpServletResponse redirect = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), redirect, (req, res) ->
                ((HttpServletResponse) res).sendRedirect("/login"));
        assertThat(redirect.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();

        MockHttpServletResponse redirectWithStatus = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), redirectWithStatus, (req, res) ->
                ((HttpServletResponse) res).sendRedirect("/login", HttpServletResponse.SC_TEMPORARY_REDIRECT));
        assertThat(redirectWithStatus.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();

        MockHttpServletResponse redirectWithBuffer = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), redirectWithBuffer, (req, res) ->
                ((HttpServletResponse) res).sendRedirect("/login", false));
        assertThat(redirectWithBuffer.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();

        MockHttpServletResponse explicit = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), explicit, (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setContentType("image/svg+xml");
            http.setHeader(HttpHeaders.CACHE_CONTROL, "no-store");
            http.getOutputStream().write("<svg/>".getBytes(StandardCharsets.UTF_8));
        });
        assertThat(explicit.getHeader(HttpHeaders.CACHE_CONTROL)).isEqualTo("no-store");

        MockHttpServletRequest failingRequest = get("/tapstate-mark.svg");
        MockHttpServletResponse failed = new MockHttpServletResponse();
        jakarta.servlet.FilterChain failingChain = (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setContentType("image/svg+xml");
            throw new IllegalStateException("upstream failure");
        };
        assertThatThrownBy(() -> filter.doFilter(failingRequest, failed, failingChain))
                .isInstanceOf(IllegalStateException.class);
        assertThat(failed.getHeader(HttpHeaders.CACHE_CONTROL)).isNull();
    }

    @Test
    void setsPublicCacheHeaderOnSuccessfulImageAndNotModifiedResponses() throws Exception {
        MockHttpServletResponse ok = new MockHttpServletResponse();
        filter.doFilter(get("/assets/sqlserver-enterprise.svg"), ok, (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setContentType("image/svg+xml");
            http.getOutputStream().write("<svg/>".getBytes(StandardCharsets.UTF_8));
        });
        assertThat(ok.getHeader(HttpHeaders.CACHE_CONTROL))
                .isEqualTo(StaticImageCacheControlFilter.PUBLIC_IMAGE_CACHE.getHeaderValue());

        MockHttpServletResponse notModified = new MockHttpServletResponse();
        filter.doFilter(get("/tapstate-mark.svg"), notModified, (req, res) -> {
            HttpServletResponse http = (HttpServletResponse) res;
            http.setStatus(HttpServletResponse.SC_NOT_MODIFIED);
        });
        assertThat(notModified.getHeader(HttpHeaders.CACHE_CONTROL))
                .isEqualTo(StaticImageCacheControlFilter.PUBLIC_IMAGE_CACHE.getHeaderValue());
    }

    private static MockHttpServletRequest get(String path) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", path);
        request.setServletPath(path);
        return request;
    }
}
