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
import java.util.Set;

/**
 * Applies a public HTTP cache policy to successful, cookieless static image reads so browsers can
 * reuse packaged UI icons and branding assets across client-side route transitions.
 *
 * <p>All packaged static images share the one-hour public policy with stale-while-revalidate and
 * conditional revalidation rather than inferring one-year {@code immutable} caching from filenames,
 * because web asset staging preserves arbitrary filenames without a separate immutable-asset
 * manifest.
 *
 * <p>Error responses, non-image resources, SPA document forwards, and responses that emit cookies
 * are left without a public cache header so Spring Security's default {@code no-store} policy
 * continues to protect them.
 */
final class StaticImageCacheControlFilter extends OncePerRequestFilter {

    static final CacheControl PUBLIC_IMAGE_CACHE = CacheControl.maxAge(Duration.ofHours(1))
            .cachePublic()
            .staleWhileRevalidate(Duration.ofHours(24));

    private static final String ASSETS_PREFIX = "/assets/";
    private static final Set<String> IMAGE_EXTENSIONS = Set.of(
            "svg", "png", "ico", "jpg", "jpeg", "webp", "gif", "avif", "bmp");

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
        if (path == null || path.isEmpty() || path.contains("..") || path.contains("//")) {
            return null;
        }
        if (path.startsWith(ASSETS_PREFIX)) {
            return isStaticAssetImagePath(path.substring(ASSETS_PREFIX.length()))
                    ? PUBLIC_IMAGE_CACHE.getHeaderValue()
                    : null;
        }
        if (PublicStaticResource.hasPublicRootImageName(path)) {
            return PUBLIC_IMAGE_CACHE.getHeaderValue();
        }
        return null;
    }

    private static boolean isStaticAssetImagePath(String relativePath) {
        if (relativePath.isEmpty() || relativePath.charAt(0) == '/'
                || relativePath.charAt(relativePath.length() - 1) == '/') {
            return false;
        }
        int lastSlash = relativePath.lastIndexOf('/');
        int dot = relativePath.lastIndexOf('.');
        if (dot <= lastSlash + 1 || dot == relativePath.length() - 1) {
            return false;
        }
        if (!hasSafeAssetCharacters(relativePath)) {
            return false;
        }
        String extension = relativePath.substring(dot + 1).toLowerCase(Locale.ROOT);
        return IMAGE_EXTENSIONS.contains(extension);
    }

    private static boolean hasSafeAssetCharacters(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!isSafeAssetChar(c)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSafeAssetChar(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_' || c == '.' || c == '/' || c == '-';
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
        public void sendRedirect(String location, boolean clearBuffer) throws IOException {
            delegate.disableCaching();
            super.sendRedirect(location, clearBuffer);
        }

        @Override
        public void sendRedirect(String location, int sc) throws IOException {
            delegate.disableCaching();
            super.sendRedirect(location, sc);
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
