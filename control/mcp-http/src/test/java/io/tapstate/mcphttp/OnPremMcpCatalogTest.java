package io.tapstate.mcphttp;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.core.CredentialAuthentication;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.mcpcore.ControlTransport;
import io.tapstate.mcpcore.McpOperationCatalog;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OnPremMcpCatalogTest {

    @Test
    void exposesRemoteSafeReadAndWriteCatalogsAndExcludesStorageAndAdminTools() {
        ControlTransport noop = new ControlTransport() {
            @Override public ControlResponse get(String path) { return new ControlResponse.Success(200, Map.of()); }
            @Override public ControlResponse post(String path, Object body, RequestBudget budget) { return new ControlResponse.Success(200, Map.of()); }
            @Override public ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash) { return new ControlResponse.Success(200, Map.of()); }
            @Override public ControlResponse delete(String path, String expectedContentHash) { return new ControlResponse.Success(204, null); }
            @Override public ControlResponse executeStorage(String operationId, Map<String, Object> arguments) { throw new UnsupportedOperationException(); }
        };
        OnPremMcpTools tools = new OnPremMcpTools(noop, new OnPremMcpContextBinder() {
            @Override
            public <T> T runAs(OnPremMcpAuthenticator.AuthenticatedSession session, java.util.function.Supplier<T> action) {
                return action.get();
            }
        });

        assertThat(tools.operations(false)).hasSize(23);
        assertThat(tools.operations(true)).hasSize(37);
        assertThat(tools.supports("source_get")).isTrue();
        assertThat(tools.requiresWrite("source_get")).isFalse();
        assertThat(tools.supports("source_create")).isTrue();
        assertThat(tools.requiresWrite("source_create")).isTrue();
        assertThat(tools.supports("source_update")).isTrue();
        assertThat(tools.requiresWrite("source_update")).isTrue();
        assertThat(tools.supports("source_delete")).isTrue();
        assertThat(tools.requiresWrite("source_delete")).isTrue();
        assertThat(tools.supports("pipeline_delete")).isTrue();
        assertThat(tools.requiresWrite("pipeline_delete")).isTrue();
        assertThat(tools.supports("pipeline_draft_delete")).isTrue();
        assertThat(tools.requiresWrite("pipeline_draft_delete")).isTrue();
        assertThat(tools.supports("source_schema")).isTrue();
        assertThat(tools.requiresWrite("source_schema")).isFalse();
        assertThat(tools.supports("pipeline_preview")).isTrue();
        assertThat(tools.requiresWrite("pipeline_preview")).isFalse();
        assertThat(tools.supports("source_discover_schema")).isTrue();
        assertThat(tools.requiresWrite("source_discover_schema")).isTrue();
        assertThat(tools.supports("storage_status")).isFalse();
        assertThat(tools.supports("configuration_export")).isFalse();
        assertThat(tools.supports("token_create")).isFalse();
        assertThat(tools.operations(true)).extracting(McpOperationCatalog::toolName)
                .doesNotContain("storage_status", "storage_setup_commit", "configuration_export", "token_create");
    }

    @Test
    void authenticatedSessionClampsAdminScopeToWrite() {
        CredentialAuthentication adminAuth = new CredentialAuthentication(
                new VerifiedToken("token:admin-1", Scope.ADMIN),
                Optional.empty(),
                Optional.empty(),
                () -> { });
        OnPremMcpAuthenticator.AuthenticatedSession session = OnPremMcpAuthenticator.AuthenticatedSession.of(adminAuth);
        assertThat(session.effectiveScope()).isEqualTo(Scope.WRITE);
        assertThat(session.allowsWrite()).isTrue();

        CredentialAuthentication readAuth = new CredentialAuthentication(
                new VerifiedToken("token:read-1", Scope.READ),
                Optional.empty(),
                Optional.empty(),
                () -> { });
        OnPremMcpAuthenticator.AuthenticatedSession readSession = OnPremMcpAuthenticator.AuthenticatedSession.of(readAuth);
        assertThat(readSession.effectiveScope()).isEqualTo(Scope.READ);
        assertThat(readSession.allowsWrite()).isFalse();
    }
}
