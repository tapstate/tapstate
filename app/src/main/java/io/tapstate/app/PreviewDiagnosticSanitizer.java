package io.tapstate.app;

import io.tapstate.core.logging.MongoUriUserInfo;
import io.tapstate.core.logging.SecretRedactor;

import java.util.List;
import java.util.Locale;

/**
 * Redacts connection URIs, authorization headers, and plain or quoted credential assignments
 * in linear time before bounding preview diagnostic text to a single line.
 */
final class PreviewDiagnosticSanitizer {

    static final int MAX_PARAMETER_LENGTH = 512;
    private static final String TRUNCATION_SUFFIX = " ...";
    private static final int MAX_TRUNCATED_PREFIX_LENGTH = MAX_PARAMETER_LENGTH - TRUNCATION_SUFFIX.length();
    private static final String URI_DELIMITER = "://";
    private static final List<String> CREDENTIAL_KEY_TOKENS = List.of(
            "password", "passwd", "passphrase", "secret", "token", "credential",
            "authorization", "apikey", "api_key", "api-key",
            "privatekey", "private_key", "private-key",
            "accesskey", "access_key", "access-key",
            "signingkey", "signing_key", "signing-key");
    private static final List<String> AUTH_SCHEMES = List.of("basic", "bearer", "token", "apikey");

    private enum CredentialKeyKind {
        NONE,
        CREDENTIAL,
        AUTHORIZATION
    }

    private record AuthorityBounds(int end, int lastAt) { }

    private record TextSpan(int start, int end, int next) { }

    private PreviewDiagnosticSanitizer() {
    }

    static String sanitize(String text) {
        String redacted = SecretRedactor.redactConnectionDiagnostic(text, List.of());
        redacted = redactUriUserInfo(redacted);
        redacted = redactCredentialAssignments(redacted);
        return truncateLine(redacted);
    }

    private static String redactUriUserInfo(String text) {
        int delim = text.indexOf(URI_DELIMITER);
        if (delim < 0) {
            return text;
        }
        StringBuilder out = new StringBuilder(text.length());
        int copied = 0;
        while (delim >= 0) {
            int authorityStart = delim + URI_DELIMITER.length();
            AuthorityBounds bounds = scanUriAuthority(text, authorityStart);
            if (bounds.lastAt() >= authorityStart && hasValidUriScheme(text, delim)) {
                out.append(text, copied, authorityStart).append(MongoUriUserInfo.REDACTED).append('@');
                copied = bounds.lastAt() + 1;
            }
            delim = text.indexOf(URI_DELIMITER, bounds.end());
        }
        return copied == 0 ? text : out.append(text, copied, text.length()).toString();
    }

    private static AuthorityBounds scanUriAuthority(String text, int authorityStart) {
        int cursor = authorityStart;
        int lastAt = -1;
        while (cursor < text.length() && !isUriAuthorityTerminator(text.charAt(cursor))) {
            if (text.charAt(cursor) == '@') {
                lastAt = cursor;
            }
            cursor++;
        }
        return new AuthorityBounds(cursor, lastAt);
    }

    private static boolean hasValidUriScheme(String text, int delim) {
        int start = delim;
        while (start > 0 && isUriSchemeChar(text.charAt(start - 1))) {
            start--;
        }
        return start < delim && isAsciiLetter(text.charAt(start));
    }

    private static String redactCredentialAssignments(String text) {
        int index = nextAssignmentDelimiter(text, 0);
        if (index < 0) {
            return text;
        }
        StringBuilder out = new StringBuilder(text.length());
        int copied = 0;
        while (index >= 0) {
            CredentialKeyKind keyKind = credentialKeyBefore(text, index);
            if (keyKind != CredentialKeyKind.NONE) {
                TextSpan span = findCredentialValueSpan(
                        text, index + 1, keyKind == CredentialKeyKind.AUTHORIZATION);
                if (span.end() > span.start()) {
                    out.append(text, copied, span.start()).append(MongoUriUserInfo.REDACTED);
                    copied = span.end();
                }
                index = nextAssignmentDelimiter(text, Math.max(index + 1, span.next()));
            } else {
                index = nextAssignmentDelimiter(text, index + 1);
            }
        }
        return copied == 0 ? text : out.append(text, copied, text.length()).toString();
    }

    private static int nextAssignmentDelimiter(String text, int from) {
        int index = from;
        while (index < text.length()) {
            char ch = text.charAt(index);
            if (ch == ':' && text.startsWith(URI_DELIMITER, index)) {
                index += URI_DELIMITER.length();
            } else if (ch == '=' || ch == ':') {
                return index;
            } else {
                index++;
            }
        }
        return -1;
    }

    private static CredentialKeyKind credentialKeyBefore(String text, int delimiterIndex) {
        int end = skipHorizontalSpacesBackward(text, delimiterIndex - 1);
        if (end >= 0 && isQuote(text.charAt(end))) {
            end--;
            if (end >= 0 && text.charAt(end) == '\\') {
                end--;
            }
        }
        int start = end;
        while (start >= 0 && isCredentialKeyChar(text.charAt(start))) {
            start--;
        }
        int keyStart = start + 1;
        if (keyStart > end) {
            return CredentialKeyKind.NONE;
        }
        return classifyCredentialKey(text.substring(keyStart, end + 1));
    }

    private static CredentialKeyKind classifyCredentialKey(String rawKey) {
        String key = rawKey.toLowerCase(Locale.ROOT);
        if ("authorization".equals(key)) {
            return CredentialKeyKind.AUTHORIZATION;
        }
        if (isPwdKey(key)) {
            return CredentialKeyKind.CREDENTIAL;
        }
        for (String token : CREDENTIAL_KEY_TOKENS) {
            if (key.contains(token)) {
                return CredentialKeyKind.CREDENTIAL;
            }
        }
        return CredentialKeyKind.NONE;
    }

    private static boolean isPwdKey(String key) {
        return "pwd".equals(key) || key.endsWith("_pwd") || key.endsWith("-pwd") || key.endsWith(".pwd");
    }

    private static TextSpan findCredentialValueSpan(String text, int afterDelimiter, boolean allowAuthScheme) {
        int valueStart = skipHorizontalSpacesForward(text, afterDelimiter);
        if (valueStart >= text.length() || isLineBreak(text.charAt(valueStart))) {
            return new TextSpan(valueStart, valueStart, valueStart);
        }
        if (isQuote(text.charAt(valueStart))) {
            return scanQuotedValue(text, valueStart);
        }
        if (text.charAt(valueStart) == '\\' && valueStart + 1 < text.length()
                && isQuote(text.charAt(valueStart + 1))) {
            return scanEscapedQuotedValue(text, valueStart + 1);
        }
        int tokenStart = allowAuthScheme ? skipAuthSchemePrefix(text, valueStart) : valueStart;
        int tokenEnd = tokenStart;
        while (tokenEnd < text.length() && !isUnquotedValueTerminator(text.charAt(tokenEnd))) {
            tokenEnd++;
        }
        return new TextSpan(tokenStart, tokenEnd, tokenEnd);
    }

    private static TextSpan scanQuotedValue(String text, int quoteIndex) {
        char quote = text.charAt(quoteIndex);
        int contentStart = quoteIndex + 1;
        int cursor = contentStart;
        while (cursor < text.length() && !isLineBreak(text.charAt(cursor))) {
            char ch = text.charAt(cursor);
            if (ch == '\\' && cursor + 1 < text.length()) {
                cursor += 2;
            } else if (ch == quote) {
                return new TextSpan(contentStart, cursor, cursor + 1);
            } else {
                cursor++;
            }
        }
        return new TextSpan(contentStart, cursor, cursor);
    }

    private static TextSpan scanEscapedQuotedValue(String text, int quoteIndex) {
        char quote = text.charAt(quoteIndex);
        int contentStart = quoteIndex + 1;
        int cursor = contentStart;
        while (cursor < text.length() && !isLineBreak(text.charAt(cursor))) {
            if (text.charAt(cursor) == '\\' && cursor + 1 < text.length()
                    && text.charAt(cursor + 1) == quote) {
                return new TextSpan(contentStart, cursor, cursor + 2);
            }
            cursor++;
        }
        return new TextSpan(contentStart, cursor, cursor);
    }

    private static int skipAuthSchemePrefix(String text, int valueStart) {
        int wordEnd = valueStart;
        while (wordEnd < text.length() && isAsciiLetter(text.charAt(wordEnd))) {
            wordEnd++;
        }
        if (wordEnd == valueStart || wordEnd >= text.length() || !isHorizontalSpace(text.charAt(wordEnd))) {
            return valueStart;
        }
        String scheme = text.substring(valueStart, wordEnd).toLowerCase(Locale.ROOT);
        if (!AUTH_SCHEMES.contains(scheme)) {
            return valueStart;
        }
        int next = skipHorizontalSpacesForward(text, wordEnd);
        return next < text.length() && !isLineBreak(text.charAt(next)) ? next : valueStart;
    }

    private static String truncateLine(String redacted) {
        int newline = firstLineBreak(redacted);
        boolean multiline = newline >= 0;
        String firstLine = multiline ? redacted.substring(0, newline) : redacted;
        if (!multiline && firstLine.length() <= MAX_PARAMETER_LENGTH) {
            return firstLine;
        }
        String prefix = firstLine.length() > MAX_TRUNCATED_PREFIX_LENGTH
                ? firstLine.substring(0, MAX_TRUNCATED_PREFIX_LENGTH) : firstLine;
        return prefix + TRUNCATION_SUFFIX;
    }

    private static int firstLineBreak(String text) {
        int lf = text.indexOf('\n');
        int cr = text.indexOf('\r');
        if (lf < 0) {
            return cr;
        }
        return cr < 0 ? lf : Math.min(lf, cr);
    }

    private static int skipHorizontalSpacesForward(String text, int from) {
        int index = from;
        while (index < text.length() && isHorizontalSpace(text.charAt(index))) {
            index++;
        }
        return index;
    }

    private static int skipHorizontalSpacesBackward(String text, int from) {
        int index = from;
        while (index >= 0 && isHorizontalSpace(text.charAt(index))) {
            index--;
        }
        return index;
    }

    private static boolean isAsciiLetter(char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
    }

    private static boolean isUriSchemeChar(char ch) {
        return isAsciiLetter(ch) || (ch >= '0' && ch <= '9') || "+-.".indexOf(ch) >= 0;
    }

    private static boolean isUriAuthorityTerminator(char ch) {
        return Character.isWhitespace(ch) || "/?#\"'<>".indexOf(ch) >= 0;
    }

    private static boolean isCredentialKeyChar(char ch) {
        return isAsciiLetter(ch) || (ch >= '0' && ch <= '9') || "_-.".indexOf(ch) >= 0;
    }

    private static boolean isUnquotedValueTerminator(char ch) {
        return Character.isWhitespace(ch) || ",;}])&\"'".indexOf(ch) >= 0;
    }

    private static boolean isHorizontalSpace(char ch) {
        return ch == ' ' || ch == '\t';
    }

    private static boolean isLineBreak(char ch) {
        return ch == '\n' || ch == '\r';
    }

    private static boolean isQuote(char ch) {
        return ch == '"' || ch == '\'';
    }
}
