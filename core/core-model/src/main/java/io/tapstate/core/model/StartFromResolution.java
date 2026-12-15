package io.tapstate.core.model;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Shared resolution and syntax rules for incremental {@code start_from} settings.
 *
 * <p>Precedence is {@code source[].start_from > settings.start_from > latest}, resolved per
 * {@link SourceRef#binding()}. Valid values are the keywords {@code earliest} and {@code latest},
 * or an ISO-8601 instant carrying an explicit timezone offset whose epoch-millisecond form fits
 * in a signed 64-bit integer.
 */
public final class StartFromResolution {

    public static final String DEFAULT = "latest";
    public static final String EXPECTED_FORMAT =
            "earliest, latest, or an ISO-8601 instant with an explicit timezone offset";

    private StartFromResolution() {
    }

    /**
     * Resolves the effective raw {@code start_from} value for one source reference, falling back to
     * pipeline settings and finally {@code "latest"}.
     */
    public static String resolveRaw(PipelineResource pipeline, SourceRef reference) {
        String explicit = resolveExplicit(pipeline, reference);
        return explicit != null ? explicit : DEFAULT;
    }

    /**
     * Resolves the explicitly authored {@code start_from} value for one source reference, or
     * {@code null} when neither the reference nor pipeline settings declare one.
     */
    public static String resolveExplicit(PipelineResource pipeline, SourceRef reference) {
        Objects.requireNonNull(pipeline, "pipeline");
        if (reference != null && reference.startFrom() != null) {
            return reference.startFrom();
        }
        Settings settings = pipeline.settings();
        return settings == null ? null : settings.startFrom();
    }

    /**
     * Resolves the explicitly authored {@code start_from} value for a pipeline settings block and
     * an optional per-reference override, or {@code null} when both are absent.
     */
    public static String resolveExplicit(Settings settings, SourceRef reference) {
        if (reference != null && reference.startFrom() != null) {
            return reference.startFrom();
        }
        return settings == null ? null : settings.startFrom();
    }

    /**
     * Resolves the effective raw {@code start_from} value for a pipeline settings block and an
     * optional per-reference override, defaulting to {@code "latest"}.
     */
    public static String resolveRaw(Settings settings, SourceRef reference) {
        String explicit = resolveExplicit(settings, reference);
        return explicit != null ? explicit : DEFAULT;
    }

    /**
     * Checks time-invariant syntax of a {@code start_from} value: {@code earliest}, {@code latest},
     * or an addressable ISO-8601 instant with an explicit offset.
     */
    public static boolean isValidSyntax(String raw) {
        if (raw == null || raw.isBlank()) {
            return false;
        }
        if ("earliest".equals(raw) || DEFAULT.equals(raw)) {
            return true;
        }
        return parseEpochMillis(raw).isPresent();
    }

    private static OptionalLong parseEpochMillis(String raw) {
        try {
            return OptionalLong.of(Instant.parse(raw).toEpochMilli());
        } catch (DateTimeParseException | ArithmeticException invalid) {
            return OptionalLong.empty();
        }
    }
}
