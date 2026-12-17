package io.tapstate.app;

import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewDiagnosticSanitizerTest {

    @Test
    void redactsUriUserInfoLinearlyAcrossSchemesAndBoundaries() {
        assertThat(PreviewDiagnosticSanitizer.sanitize(
                "jdbc:mysql://root:dbsecret@10.0.0.1:3306/his?next=https://u2:p@ss@api.internal/v1"))
                .isEqualTo("jdbc:mysql://<redacted>@10.0.0.1:3306/his?next=https://<redacted>@api.internal/v1");
        assertThat(PreviewDiagnosticSanitizer.sanitize("{\"url\":\"https://host\",\"email\":\"a@b.com\"}"))
                .isEqualTo("{\"url\":\"https://host\",\"email\":\"a@b.com\"}");
        assertThat(PreviewDiagnosticSanitizer.sanitize("://user:pass@host and 9scheme://u:p@host"))
                .isEqualTo("://user:pass@host and 9scheme://u:p@host");
        assertThat(PreviewDiagnosticSanitizer.sanitize("mongodb://admin:topsecret@db.internal:27017/app"))
                .isEqualTo("mongodb://<redacted>@db.internal:27017/app");
    }

    @Test
    void redactsPlainQuotedEscapedAndAuthorizationCredentialAssignments() {
        assertThat(PreviewDiagnosticSanitizer.sanitize(
                "output op 'password=sentinel' and db_pwd=p1 and db-pwd=p2 and db.pwd=p3 and pwd=p4"))
                .isEqualTo("output op 'password=<redacted>' and db_pwd=<redacted> and db-pwd=<redacted>"
                        + " and db.pwd=<redacted> and pwd=<redacted>");
        assertThat(PreviewDiagnosticSanitizer.sanitize(
                "{\"password\": \"my \\\"secret\\\"\", 'api_key': 'k-1', \"client_secret\": \"\","
                        + " \"parentKey\": \"hospital_code\", \"case_no\": \"c1\"}"))
                .isEqualTo("{\"password\": \"<redacted>\", 'api_key': '<redacted>', \"client_secret\": \"\","
                        + " \"parentKey\": \"hospital_code\", \"case_no\": \"c1\"}");
        assertThat(PreviewDiagnosticSanitizer.sanitize(
                "{\\\"password\\\":\\\"escaped-secret\\\",\\\"host\\\":\\\"db\\\"}"))
                .isEqualTo("{\\\"password\\\":\\\"<redacted>\\\",\\\"host\\\":\\\"db\\\"}");
        assertThat(PreviewDiagnosticSanitizer.sanitize(
                "{\\\"password\\\":\\\"unterminated-escaped"))
                .isEqualTo("{\\\"password\\\":\\\"<redacted>");
        assertThat(PreviewDiagnosticSanitizer.sanitize("password=\"unterminated-secret"))
                .isEqualTo("password=\"<redacted>");
        assertThat(PreviewDiagnosticSanitizer.sanitize("Authorization: Bearer jwt-secret"))
                .isEqualTo("Authorization: Bearer <redacted>");
        assertThat(PreviewDiagnosticSanitizer.sanitize("Authorization: Token tok-secret"))
                .isEqualTo("Authorization: Token <redacted>");
        assertThat(PreviewDiagnosticSanitizer.sanitize("Authorization: raw-secret"))
                .isEqualTo("Authorization: <redacted>");
        assertThat(PreviewDiagnosticSanitizer.sanitize("Authorization: Bearer   "))
                .isEqualTo("Authorization: <redacted>   ");
        assertThat(PreviewDiagnosticSanitizer.sanitize("Authorization: UnknownScheme val"))
                .isEqualTo("Authorization: <redacted> val");
        assertThat(PreviewDiagnosticSanitizer.sanitize("password=\nnext-line"))
                .isEqualTo("password= ...");
        assertThat(PreviewDiagnosticSanitizer.sanitize("=orphan and \"\"=empty-key and host=db.internal"))
                .isEqualTo("=orphan and \"\"=empty-key and host=db.internal");
        assertThat(PreviewDiagnosticSanitizer.sanitize(
                "jdbc:mysql://host:3306/his?user=root&password=qsecret&useSSL=false"))
                .isEqualTo("jdbc:mysql://host:3306/his?user=root&password=<redacted>&useSSL=false");
        assertThat(PreviewDiagnosticSanitizer.sanitize("password \t= spaced-secret"))
                .isEqualTo("password \t= <redacted>");
    }

    @Test
    void redactsSecretsStraddlingTruncationBoundaryBeforeCappingAt512Chars() {
        String paddedAssignment = "a".repeat(498) + " password=supersecretvalue";
        String sanitizedAssignment = PreviewDiagnosticSanitizer.sanitize(paddedAssignment);
        assertThat(sanitizedAssignment)
                .hasSize(512)
                .endsWith(" ...")
                .doesNotContain("super", "secret");

        String paddedUri = "a".repeat(490) + " https://user:supersecret@host/db";
        String sanitizedUri = PreviewDiagnosticSanitizer.sanitize(paddedUri);
        assertThat(sanitizedUri)
                .hasSize(512)
                .endsWith(" ...")
                .doesNotContain("user", "super", "secret");
    }

    @Test
    void scansLongNonUriAndAdversarialInputsInLinearTimeAndBoundsOutputTo512Chars() {
        long startNanos = System.nanoTime();
        String longLetters = PreviewDiagnosticSanitizer.sanitize("A".repeat(50_000));
        String repeatedPasswords = PreviewDiagnosticSanitizer.sanitize("password=".repeat(5_000));
        String repeatedColons = PreviewDiagnosticSanitizer.sanitize(":".repeat(50_000));
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assertThat(elapsedMillis).isLessThan(500L);
        assertThat(longLetters).hasSize(PreviewDiagnosticSanitizer.MAX_PARAMETER_LENGTH).endsWith(" ...");
        assertThat(repeatedPasswords).isEqualTo("password=<redacted>");
        assertThat(repeatedColons).hasSize(PreviewDiagnosticSanitizer.MAX_PARAMETER_LENGTH).endsWith(" ...");
    }

    @Test
    void preservesExact512CharSingleLineAndCapsTruncatedAndMultilineOutputsAt512Chars() {
        String exact512 = "a".repeat(512);
        assertThat(PreviewDiagnosticSanitizer.sanitize(exact512)).isEqualTo(exact512);
        assertThat(PreviewDiagnosticSanitizer.sanitize("b".repeat(513)))
                .hasSize(512)
                .isEqualTo("b".repeat(508) + " ...");
        assertThat(PreviewDiagnosticSanitizer.sanitize("c".repeat(510) + "\nsecond"))
                .hasSize(512)
                .isEqualTo("c".repeat(508) + " ...");
        assertThat(PreviewDiagnosticSanitizer.sanitize("c".repeat(508) + "\r\nsecond"))
                .hasSize(512)
                .isEqualTo("c".repeat(508) + " ...");
        assertThat(PreviewDiagnosticSanitizer.sanitize("first\rsecond"))
                .isEqualTo("first ...");
        assertThat(PreviewDiagnosticSanitizer.sanitize("first\nsecond"))
                .isEqualTo("first ...");
    }
}
