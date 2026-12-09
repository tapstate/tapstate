package io.tapstate.mcp;

import io.tapstate.core.common.Severity;
import io.tapstate.mcpcore.McpError;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class McpErrorTest {

    @Test
    void errorsExposeStableSeverityCodesAndPlaceholders() {
        assertThat(McpError.SERVER_REJECTED.code()).isEqualTo("TS0260004");
        assertThat(McpError.SERVER_REJECTED.severity()).isEqualTo(Severity.ERROR);
        assertThat(McpError.CONNECTOR_SPEC_UNAVAILABLE.placeholders())
                .containsExactly("connector");
        assertThat(McpError.INVALID_SERVER_RESPONSE.placeholders())
                .containsExactly("operation");
    }
}
