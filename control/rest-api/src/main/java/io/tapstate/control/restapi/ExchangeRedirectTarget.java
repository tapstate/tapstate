package io.tapstate.control.restapi;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;

/**
 * Validates optional relative return targets passed to {@code GET /auth/exchange?next=...}.
 * Rejects open redirects, multi-encoded traversal or scheme-relative bypasses, and non-workbench paths,
 * falling back safely to {@code /} without throwing.
 */
final class ExchangeRedirectTarget {

    static final int MAX_LENGTH = 2048;
    private static final URI ROOT = URI.create("/");
    private static final char[] HEX = "0123456789ABCDEF".toCharArray();
    private static final List<String> ALLOWED_PREFIXES = List.of(
            "/overview",
            "/sources",
            "/pipelines",
            "/views",
            "/destinations",
            "/settings",
            "/alerts",
            "/health"
    );
    private static final List<String> REJECTED_PREFIXES = List.of(
            "/auth",
            "/login",
            "/signed-out",
            "/api",
            "/actuator"
    );

    private ExchangeRedirectTarget() { }

    static URI resolve(String rawNext) {
        if (rawNext == null || rawNext.isEmpty() || rawNext.length() > MAX_LENGTH) {
            return ROOT;
        }
        if (rawNext.charAt(0) != '/' || containsForbiddenRawChars(rawNext)) {
            return ROOT;
        }
        String withoutFragment = rawNext;
        String rawFragment = null;
        int hashIndex = rawNext.indexOf('#');
        if (hashIndex >= 0) {
            withoutFragment = rawNext.substring(0, hashIndex);
            rawFragment = rawNext.substring(hashIndex + 1);
        }
        String rawPath = withoutFragment;
        String rawQuery = null;
        int queryIndex = withoutFragment.indexOf('?');
        if (queryIndex >= 0) {
            rawPath = withoutFragment.substring(0, queryIndex);
            rawQuery = withoutFragment.substring(queryIndex + 1);
        }

        if (!isValidPathAcrossDecodeLayers(rawPath)) {
            return ROOT;
        }
        if ((rawQuery != null && containsControlOrBackslash(rawQuery))
                || (rawFragment != null && containsControlOrBackslash(rawFragment))) {
            return ROOT;
        }

        URI candidate = buildNormalizedUri(rawNext, rawPath, rawQuery, rawFragment);
        if (candidate == null
                || candidate.getScheme() != null
                || candidate.getRawAuthority() != null
                || candidate.getRawUserInfo() != null
                || candidate.getHost() != null
                || candidate.getPort() != -1
                || candidate.getRawPath() == null
                || !isValidPathAcrossDecodeLayers(candidate.getRawPath())) {
            return ROOT;
        }
        return candidate;
    }

    private static URI buildNormalizedUri(String rawNext, String rawPath, String rawQuery, String rawFragment) {
        try {
            URI direct = URI.create(rawNext);
            if (isSafeRelativeUri(direct, rawPath)) {
                return URI.create(direct.toASCIIString());
            }
        } catch (IllegalArgumentException ignored) {
            // Fall through to safe encoding of unencoded query/fragment characters (for example spaces).
        }
        try {
            StringBuilder rebuilt = new StringBuilder(rawNext.length() + 16);
            rebuilt.append(percentEncodeUnsafe(rawPath, false));
            if (rawQuery != null) {
                rebuilt.append('?').append(percentEncodeUnsafe(rawQuery, true));
            }
            if (rawFragment != null) {
                rebuilt.append('#').append(percentEncodeUnsafe(rawFragment, true));
            }
            URI encoded = URI.create(rebuilt.toString());
            return isSafeRelativeUri(encoded, encoded.getRawPath()) ? encoded : null;
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    private static boolean isSafeRelativeUri(URI uri, String expectedRawPath) {
        return uri.getScheme() == null
                && uri.getRawAuthority() == null
                && uri.getRawUserInfo() == null
                && uri.getHost() == null
                && uri.getPort() == -1
                && expectedRawPath != null
                && expectedRawPath.equals(uri.getRawPath());
    }

    private static String percentEncodeUnsafe(String value, boolean queryOrFragment) {
        StringBuilder out = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); ) {
            char ch = value.charAt(i);
            if (ch == '%' && i + 2 < value.length()
                    && Character.digit(value.charAt(i + 1), 16) >= 0
                    && Character.digit(value.charAt(i + 2), 16) >= 0) {
                out.append(ch).append(value.charAt(i + 1)).append(value.charAt(i + 2));
                i += 3;
                continue;
            }
            int codePoint = value.codePointAt(i);
            int charCount = Character.charCount(codePoint);
            if (codePoint < 0x80 && isUnescapedUriChar((char) codePoint, queryOrFragment)) {
                out.append((char) codePoint);
            } else {
                byte[] utf8 = new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8);
                for (byte b : utf8) {
                    int unsigned = b & 0xFF;
                    out.append('%').append(HEX[unsigned >>> 4]).append(HEX[unsigned & 0x0F]);
                }
            }
            i += charCount;
        }
        return out.toString();
    }

    private static boolean isUnescapedUriChar(char ch, boolean queryOrFragment) {
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')) {
            return true;
        }
        return switch (ch) {
            case '-', '.', '_', '~', '!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=', ':', '@', '/' -> true;
            case '?' -> queryOrFragment;
            default -> false;
        };
    }

    private static boolean isValidPathAcrossDecodeLayers(String rawPath) {
        if (!isValidSinglePathLayer(rawPath, true)) {
            return false;
        }
        String layer1 = strictPercentDecode(rawPath);
        if (layer1 == null || !isValidSinglePathLayer(layer1, false)) {
            return false;
        }
        String layer2 = strictPercentDecode(layer1);
        return layer2 != null && isValidSinglePathLayer(layer2, false);
    }

    private static boolean isValidSinglePathLayer(String path, boolean rejectSpaces) {
        if (path == null || path.isEmpty() || path.charAt(0) != '/') {
            return false;
        }
        if (path.startsWith("//") || path.contains("//") || path.contains("://")) {
            return false;
        }
        for (int i = 0; i < path.length(); i++) {
            char ch = path.charAt(i);
            if (ch < 0x20 || ch == 0x7F || ch == '\\' || Character.isISOControl(ch)) {
                return false;
            }
            if (rejectSpaces && (ch == ' ' || Character.isWhitespace(ch))) {
                return false;
            }
        }
        if (path.equals("/")) {
            return true;
        }
        String trimmed = path.endsWith("/") ? path.substring(1, path.length() - 1) : path.substring(1);
        if (trimmed.isEmpty()) {
            return false;
        }
        for (String segment : trimmed.split("/", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                return false;
            }
        }
        String lower = path.toLowerCase(Locale.ROOT);
        for (String rejected : REJECTED_PREFIXES) {
            if (matchesPrefix(lower, rejected)) {
                return false;
            }
        }
        for (String allowed : ALLOWED_PREFIXES) {
            if (matchesPrefix(lower, allowed)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesPrefix(String lowerPath, String prefix) {
        if (!lowerPath.startsWith(prefix)) {
            return false;
        }
        return lowerPath.length() == prefix.length() || lowerPath.charAt(prefix.length()) == '/';
    }

    private static String strictPercentDecode(String input) {
        int percent = input.indexOf('%');
        if (percent < 0) {
            return input;
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(input.length());
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            if (ch == '%') {
                if (i + 2 >= input.length()) {
                    return null;
                }
                int hi = Character.digit(input.charAt(i + 1), 16);
                int lo = Character.digit(input.charAt(i + 2), 16);
                if (hi < 0 || lo < 0) {
                    return null;
                }
                bytes.write((hi << 4) + lo);
                i += 2;
            } else {
                byte[] utf8 = String.valueOf(ch).getBytes(StandardCharsets.UTF_8);
                bytes.write(utf8, 0, utf8.length);
            }
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    private static boolean containsForbiddenRawChars(String value) {
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch < 0x20 || ch == 0x7F || ch == '\\' || Character.isISOControl(ch)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsControlOrBackslash(String value) {
        return containsForbiddenRawChars(value);
    }
}
