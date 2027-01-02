package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class AssistantStructureInputTest {
    @Test void stripsValuesBeforeTheyCanBecomeHistoryAndPreservesOnlyTheShape() {
        String input = "{\"id\":10086,\"customer\":{\"name\":\"SECRET_SAMPLE_VALUE\",\"phone\":\"555\"},"
                + "\"items\":[{\"quantity\":2},{\"quantity\":1}]}";
        String output = AssistantStructureInput.normalize(input);
        assertThat(output).isEqualTo("{\"id\":\"<integer>\",\"customer\":{\"name\":\"<string>\",\"phone\":\"<string>\"},"
                + "\"items\":[{\"quantity\":\"<integer>\"}]}");
        assertThat(AssistantStructureInput.normalize(output)).isEqualTo(output);
    }
    @Test void refusesSensitiveKeysDuplicateMembersMixedTextAndExcessiveDepth() {
        for (String input : new String[]{"{\"customer\":{\"https://user:sentinel\\u0040host\":123}}",
                "{\"Bearer private-key\":true}", "{\"api_key\":\"secret\"}", "{\"accessToken\":\"secret\"}", "{\"id\":1,\"id\":2}",
                "Please use {\"id\":1}", "{\"x\":[1,\"a\"]}", "{\"x\":".repeat(10) + "1" + "}".repeat(10)}) {
            assertThatThrownBy(() -> AssistantStructureInput.normalize(input)).isInstanceOfSatisfying(
                    TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        }
    }
}
