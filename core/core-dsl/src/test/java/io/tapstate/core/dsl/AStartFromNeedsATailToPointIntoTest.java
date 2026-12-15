package io.tapstate.core.dsl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * {@code start_from} says where an incremental tail begins, so a read that has no tail has nowhere for
 * it to point. A cdc source read {@code snapshot_only} is exactly that read: the source can stream, but
 * this pipeline asked it for the current rows once and nothing after them.
 *
 * <p>Accepting the pairing is the failure this refuses, and it is quiet in both directions the setting
 * could be resolved. Dropped, the pipeline runs having silently discarded a line its author wrote.
 * Honoured, it would have to grow the tail the author said not to read -- which is the opposite of what
 * the other setting asked for. Neither reading is available, so the pairing itself has to be refused
 * where the author can still see it, and validate is the only place that is true.
 *
 * <p>Both controls matter more than the refusal here, because a rule that refused {@code start_from}
 * outright, or refused {@code snapshot_only} outright, would satisfy the first case just as well while
 * being useless: the discriminating claim is about the two together.
 */
class AStartFromNeedsATailToPointIntoTest {

    private static final String SOURCE = """
            version: tapstate/v1
            kind: source
            id: src_a
            connector: mysql
            mode: cdc
            tables: [ orders ]
            """;

    /** A pipeline over the cdc source above, carrying whatever {@code settings} the case gives it. */
    private static String pipeline(String settings) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src_a
                serve:
                  from: orders
                  sync: [ { id: s, source: src_a } ]
                """
                + settings;
    }

    private static void batch(String settings) {
        DslParser parser = new DslParser();
        Workspace.of(Stream.of(SOURCE, pipeline(settings)).map(parser::parse).toList());
    }

    @Test
    void aSnapshotOnlyReadRefusesAStartFrom() {
        Throwable t = catchThrowable(
                () -> batch("settings: { read_mode: snapshot_only, start_from: earliest }\n"));

        assertThat(t).isInstanceOf(DslException.class);
        DslException refused = (DslException) t;
        assertThat(refused.code()).isEqualTo(DslError.MODE_MISMATCH);
        assertThat(refused.path())
                .as("the setting that cannot be honoured is the one the author is pointed at")
                .isEqualTo("settings.start_from");
        assertThat(refused.args())
                .as("and the read_mode that removed the tail is what explains why")
                .containsEntry("mode", "snapshot_only");
    }

    @Test
    void theSameStartFromIsFineOnceTheReadHasATail() {
        assertThatCode(() -> batch("settings: { read_mode: cdc_only, start_from: earliest }\n"))
                .as("cdc_only over a cdc source is all tail, so the setting has somewhere to point")
                .doesNotThrowAnyException();
    }

    @Test
    void theSameSnapshotOnlyReadIsFineWithoutAStartFrom() {
        assertThatCode(() -> batch("settings: { read_mode: snapshot_only }\n"))
                .as("reading the current rows once is a legal read; it is the pairing that is not")
                .doesNotThrowAnyException();
    }

    @Test
    void perSourceStartFromAcceptsMultiSourceAndAliasedOverridesAndPreservesExplicitLatest() {
        String secondCdc = """
                version: tapstate/v1
                kind: source
                id: src_b
                connector: mysql
                mode: cdc
                tables: [ customers ]
                """;
        String multi = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source:
                  - { id: src_a, start_from: latest }
                  - { id: src_a, as: src_a_hist, start_from: "2026-12-14T10:00:00+08:00" }
                  - src_b
                settings: { read_mode: cdc_only, start_from: "2026-12-14T08:00:00Z" }
                serve:
                  from: [ src_a.orders, src_a_hist.orders, src_b.customers ]
                  sync: [ { id: s, source: src_a } ]
                """;
        DslParser parser = new DslParser();
        var resources = Stream.of(SOURCE, secondCdc, multi).map(parser::parse).toList();
        assertThatCode(() -> Workspace.of(resources)).doesNotThrowAnyException();

        var parsed = (io.tapstate.core.model.PipelineResource) resources.get(2);
        assertThat(parsed.sources()).hasSize(3);
        assertThat(parsed.sources().get(0).startFrom()).isEqualTo("latest");
        assertThat(parsed.sources().get(1).alias()).isEqualTo("src_a_hist");
        assertThat(parsed.sources().get(1).startFrom()).isEqualTo("2026-12-14T10:00:00+08:00");
        assertThat(parsed.sources().get(2).startFrom()).isNull();

        var writer = new io.tapstate.core.model.canonical.CanonicalWriter();
        String canonical = writer.write(parsed);
        assertThat(canonical).contains("start_from: latest");
        assertThat(writer.write(parser.parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void rejectsPerSourceStartFromOnSnapshotSource() {
        String snapSource = """
                version: tapstate/v1
                kind: source
                id: src_snap
                connector: mysql
                mode: snapshot
                tables: [ dim ]
                """;
        String multi = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source:
                  - src_a
                  - { id: src_snap, start_from: earliest }
                settings: { read_mode: cdc_only }
                serve:
                  from: [ src_a.orders, src_snap.dim ]
                  sync: [ { id: s, source: src_a } ]
                """;
        DslParser parser = new DslParser();
        Throwable t = catchThrowable(() -> Workspace.of(Stream.of(SOURCE, snapSource, multi).map(parser::parse).toList()));

        assertThat(t).isInstanceOfSatisfying(DslException.class, refused -> {
            assertThat(refused.code()).isEqualTo(DslError.MODE_MISMATCH);
            assertThat(refused.path()).isEqualTo("source[src_snap].start_from");
            assertThat(refused.args()).containsEntry("mode", "snapshot");
        });
    }

    @Test
    void rejectsSnapshotOnlyWhenReferencingAStreamSource() {
        String streamSource = """
                version: tapstate/v1
                kind: source
                id: src_stream
                connector: kafka
                mode: stream
                tables: [ events ]
                """;
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [ src_a, src_stream ]
                settings: { read_mode: snapshot_only }
                serve:
                  from: [ src_a.orders, src_stream.events ]
                  sync: [ { id: s, source: src_a } ]
                """;
        DslParser parser = new DslParser();
        Throwable t = catchThrowable(() -> Workspace.of(Stream.of(SOURCE, streamSource, pipeline).map(parser::parse).toList()));

        assertThat(t).isInstanceOfSatisfying(DslException.class, refused -> {
            assertThat(refused.code()).isEqualTo(DslError.MODE_MISMATCH);
            assertThat(refused.path()).isEqualTo("settings.read_mode");
            assertThat(refused.args()).containsEntry("mode", "stream");
        });
    }

    @Test
    void rejectsPerSourceStartFromUnderSnapshotOnlyReadMode() {
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source:
                  - { id: src_a, as: orders_alias, start_from: earliest }
                settings: { read_mode: snapshot_only }
                serve:
                  from: orders_alias.orders
                  sync: [ { id: s, source: src_a } ]
                """;
        DslParser parser = new DslParser();
        Throwable t = catchThrowable(() -> Workspace.of(Stream.of(SOURCE, pipeline).map(parser::parse).toList()));

        assertThat(t).isInstanceOfSatisfying(DslException.class, refused -> {
            assertThat(refused.code()).isEqualTo(DslError.MODE_MISMATCH);
            assertThat(refused.path()).isEqualTo("source[orders_alias].start_from");
            assertThat(refused.args()).containsEntry("mode", "snapshot_only");
        });
    }

    @Test
    void rejectsMalformedStartFromSyntaxOfflineForPipelineAndPerSourceSettings() {
        for (String invalid : new String[] {"yesterday", "2026-12-14T10:00:00", "+999999999-01-01T00:00:00Z"}) {
            Throwable pipelineError = catchThrowable(
                    () -> batch("settings: { read_mode: cdc_only, start_from: \"" + invalid + "\" }\n"));
            assertThat(pipelineError).as("pipeline start_from=%s", invalid)
                    .isInstanceOfSatisfying(DslException.class, refused -> {
                        assertThat(refused.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                        assertThat(refused.path()).isEqualTo("settings.start_from");
                        assertThat(refused.args()).containsEntry("value", invalid);
                    });

            String sourceOverride = """
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source:
                      - { id: src_a, as: a_alias, start_from: "%s" }
                    settings: { read_mode: cdc_only }
                    serve:
                      from: a_alias.orders
                      sync: [ { id: s, source: src_a } ]
                    """.formatted(invalid);
            DslParser parser = new DslParser();
            Throwable sourceError = catchThrowable(
                    () -> Workspace.of(Stream.of(SOURCE, sourceOverride).map(parser::parse).toList()));
            assertThat(sourceError).as("source start_from=%s", invalid)
                    .isInstanceOfSatisfying(DslException.class, refused -> {
                        assertThat(refused.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                        assertThat(refused.path()).isEqualTo("source[0].start_from");
                        assertThat(refused.args()).containsEntry("value", invalid);
                    });
        }
    }

    @Test
    void modeRulesAndStartFromResolutionValidateProgrammaticResourcesAndEdgeSyntax() {
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax(null)).isFalse();
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax("   ")).isFalse();
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax("latest")).isTrue();
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax("earliest")).isTrue();
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax("2026-12-14T08:00:00Z")).isTrue();
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax("bad")).isFalse();
        assertThat(io.tapstate.core.model.StartFromResolution.isValidSyntax("+999999999-01-01T00:00:00Z")).isFalse();

        DslParser parser = new DslParser();
        var cdcSource = (io.tapstate.core.model.SourceResource) parser.parse(SOURCE);
        var streamSource = (io.tapstate.core.model.SourceResource) parser.parse("""
                version: tapstate/v1
                kind: source
                id: src_stream
                connector: kafka
                mode: stream
                tables: [ events ]
                """);
        var baseCdc = (io.tapstate.core.model.PipelineResource) parser.parse(pipeline(""));
        var baseStream = (io.tapstate.core.model.PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p_stream
                source:
                  - { id: src_stream, start_from: earliest }
                serve:
                  from: events
                  sync: [ { id: s, source: src_a } ]
                """);
        assertThatCode(() -> Workspace.of(java.util.List.of(cdcSource, streamSource, baseStream)))
                .doesNotThrowAnyException();

        assertThat(io.tapstate.core.model.StartFromResolution.resolveRaw(baseStream, null))
                .isEqualTo("latest");
        assertThat(io.tapstate.core.model.StartFromResolution.resolveExplicit(
                (io.tapstate.core.model.Settings) null, null)).isNull();
        assertThat(io.tapstate.core.model.StartFromResolution.resolveRaw(
                (io.tapstate.core.model.Settings) null, baseStream.sources().getFirst()))
                .isEqualTo("earliest");

        var badPipelineStart = new io.tapstate.core.model.PipelineResource(
                "p_bad_settings", null, baseCdc.sources(), baseCdc.transforms(), baseCdc.view(), baseCdc.serve(),
                new io.tapstate.core.model.Settings(null, null, null, null,
                        io.tapstate.core.model.ReadMode.CDC_ONLY, "not-a-date"),
                java.util.Map.of());
        assertThat(catchThrowable(() -> Workspace.of(java.util.List.of(cdcSource, badPipelineStart))))
                .isInstanceOfSatisfying(DslException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                    assertThat(refused.path()).isEqualTo("settings.start_from");
                });

        var aliasedBase = (io.tapstate.core.model.PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p_bad_source
                source:
                  - { id: src_a, as: src_alias }
                settings: { read_mode: cdc_only }
                serve:
                  from: src_alias.orders
                  sync: [ { id: s, source: src_a } ]
                """);
        var badSourceStart = new io.tapstate.core.model.PipelineResource(
                aliasedBase.id(), null,
                java.util.List.of(io.tapstate.core.model.SourceRef.of("src_a", null, null, "src_alias", "not-a-date")),
                aliasedBase.transforms(), aliasedBase.view(), aliasedBase.serve(), aliasedBase.settings(),
                java.util.Map.of());
        assertThat(catchThrowable(() -> Workspace.of(java.util.List.of(cdcSource, badSourceStart))))
                .isInstanceOfSatisfying(DslException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                    assertThat(refused.path()).isEqualTo("source[src_alias].start_from");
                });
    }
}
