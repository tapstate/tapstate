package io.tapstate.core.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReadModeTest {
    @Test void effectiveModeDefaultsForPartialDefinitionsButPreservesExplicitModes() {
        assertThat(ReadMode.effective(null)).isEqualTo(ReadMode.SNAPSHOT_AND_CDC);
        assertThat(ReadMode.effective(pipeline(null))).isEqualTo(ReadMode.SNAPSHOT_AND_CDC);
        assertThat(ReadMode.effective(pipeline(settings(null)))).isEqualTo(ReadMode.SNAPSHOT_AND_CDC);
        for (var mode : ReadMode.values()) {
            assertThat(ReadMode.effective(pipeline(settings(mode)))).isEqualTo(mode);
        }
    }

    private static PipelineResource pipeline(Settings settings) {
        return new PipelineResource("pipeline", null, List.of(), null, null, null, settings, null);
    }

    private static Settings settings(ReadMode mode) {
        return new Settings(null, null, null, null, mode, null);
    }
}
