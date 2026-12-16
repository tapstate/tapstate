package io.tapstate.control.restapi;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.security.web.util.OnCommittedResponseWrapper;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.time.Duration;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Applies public HTTP cache policies to successful, cookieless static image reads so browsers can
 * reuse packaged UI icons and branding assets across client-side route transitions.
 *
 * <p>Error responses, non-image resources, SPA document forwards, and responses that emit cookies
 * are left without a public cache header so Spring Security's default {@code no-store} policy
 * continues to protect them.
 */
final class StaticImageCacheControlFilter extends OncePerRequestFilter {

    static final CacheControl UNVERSIONED_IMAGE_CACHE = CacheControl.maxAge(Duration.ofHours(1))
            .cachePublic()
            .staleWhileRevalidate(Duration.ofHours(24));

    static final CacheControl FINGERPRINTED_IMAGE_CACHE = CacheControl.maxAge(Duration.ofDays(365))
            .cachePublic()
            .immutable();

    private static final Pattern FINGERPRINTED_ASSET_IMAGE = Pattern.compile(
            "^(?!.*(?:\\.\\.|//))/assets/[A-Za-z0-9_.-]+-[A-Za-z0-9_-]{8,}\\.(?i:svg|png|ico|jpg|jpeg|webp|gif|avif|bmp)$");

    private static final Pattern UNVERSIONED_ASSET_IMAGE = Pattern.compile(
            "^(?!.*(?:\\.\\.|//))/assets/[A-Za-z0-9_.-][A-Za-z0-9_./-]*\\.(?i:svg|png|ico|jpg|jpeg|webp|gif|avif|bmp)$");

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String cacheControl = resolveCacheControl(request);
        if (cacheControl == null) {
            chain.doFilter(request, response);
            return;
        }
        var committed = new CommitAwareResponseWrapper(response, cacheControl);
        var guarded = new ErrorGuardingResponseWrapper(committed);
        chain.doFilter(request, guarded);
        if (!committed.isCommitted()) {
            committed.applyHeaderIfEligible();
        }
    }

    static String resolveCacheControl(HttpServletRequest request) {
        if (request.getDispatcherType() != DispatcherType.REQUEST) {
            return null;
        }
        String method = request.getMethod();
        if (!("GET".equals(method) || "HEAD".equals(method))) {
            return null;
        }
        String path = request.getServletPath();
        if (path == null || path.isEmpty()) {
            return null;
        }
        if (FINGERPRINTED_ASSET_IMAGE.matcher(path).matches()) {
            return FINGERPRINTED_IMAGE_CACHE.getHeaderValue();
        }
        if (UNVERSIONED_ASSET_IMAGE.matcher(path).matches()
                || PublicStaticResource.hasPublicRootImageName(path)) {
            return UNVERSIONED_IMAGE_CACHE.getHeaderValue();
        }
        return null;
    }

    static boolean isImageContentType(String contentType) {
        return contentType != null && contentType.trim().toLowerCase(Locale.ROOT).startsWith("image/");
    }

    private static final class CommitAwareResponseWrapper extends OnCommittedResponseWrapper {

        private final String cacheControl;
        private boolean disabled;
        private boolean applied;

        private CommitAwareResponseWrapper(HttpServletResponse response, String cacheControl) {
            super(response);
            this.cacheControl = cacheControl;
        }

        @Override
        protected void onResponseCommitted() {
            applyHeaderIfEligible();
        }

        void disableCaching() {
            disabled = true;
            disableOnResponseCommitted();
        }

        void resetCachingState() {
            if (!isCommitted()) {
                disabled = false;
                applied = false;
            }
        }

        void applyHeaderIfEligible() {
            if (disabled || applied) {
                return;
            }
            applied = true;
            int status = getStatus();
            if (status != HttpServletResponse.SC_OK && status != HttpServletResponse.SC_NOT_MODIFIED) {
                return;
            }
            if (!getHeaders(HttpHeaders.SET_COOKIE).isEmpty()) {
                return;
            }
            if (containsHeader(HttpHeaders.CACHE_CONTROL)) {
                return;
            }
            if (status == HttpServletResponse.SC_OK && !isImageContentType(getContentType())) {
                return;
            }
            setHeader(HttpHeaders.CACHE_CONTROL, cacheControl);
        }
    }

    private static final class ErrorGuardingResponseWrapper extends HttpServletResponseWrapper {

        private final CommitAwareResponseWrapper delegate;

        private ErrorGuardingResponseWrapper(CommitAwareResponseWrapper delegate) {
            super(delegate);
            this.delegate = delegate;
        }

        @Override
        public void sendError(int sc) throws IOException {
            delegate.disableCaching();
            super.sendError(sc);
        }

        @Override
        public void sendError(int sc, String msg) throws IOException {
            delegate.disableCaching();
            super.sendError(sc, msg);
        }

        @Override
        public void sendRedirect(String location) throws IOException {
            delegate.disableCaching();
            super.sendRedirect(location);
        }

        @Override
        public void sendRedirect(String location, int sc, boolean clearBuffer) throws IOException {
            delegate.disableCaching();
            super.sendRedirect(location, sc, clearBuffer);
        }

        @Override
        public void reset() {
            delegate.resetCachingState();
            super.reset();
        }
    }
}
