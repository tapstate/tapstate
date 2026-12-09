package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.mcphttp.OnPremMcpConcurrency;
import jakarta.servlet.ServletContext;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.DispatcherServlet;

class OnPremMcpModeSwitchTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(ConditionProbeConfiguration.class);

    @Test
    void onPremConditionMatchesOnlyWhenNoCloudSettingsArePresent() {
        runner.run(context -> assertThat(context).hasBean("onPremMarker"));

        runner.withPropertyValues("tapstate.cloud.base-url=https://cloud.example.test")
                .run(context -> assertThat(context).doesNotHaveBean("onPremMarker"));

        runner.withPropertyValues("tapstate.cloud.cluster-id=cluster-1")
                .run(context -> assertThat(context).doesNotHaveBean("onPremMarker"));

        runner.withPropertyValues("CLUSTER_ID=cluster-env")
                .run(context -> assertThat(context).doesNotHaveBean("onPremMarker"));
    }

    @Test
    void propertiesDefaultToEnabledAndBoundedConcurrency() {
        OnPremMcpProperties properties = new OnPremMcpProperties();
        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getMaxConcurrentCalls()).isEqualTo(OnPremMcpConcurrency.DEFAULT_MAX_CONCURRENT_CALLS);
    }

    @Test
    void inProcessTransportDecodesResponsesAndRejectsUnsupportedPathsAndStorageCalls() {
        ControlResponse success = InProcessMvcControlTransport.decode(200, "{\"ok\":true}");
        assertThat(success).isInstanceOf(ControlResponse.Success.class);
        assertThat(((ControlResponse.Success) success).body()).isEqualTo(Map.of("ok", true));

        ControlResponse emptyNotFound = InProcessMvcControlTransport.decode(404, "");
        assertThat(emptyNotFound).isInstanceOf(ControlResponse.Rejected.class);
        assertThat(((ControlResponse.Rejected) emptyNotFound).status()).isEqualTo(404);

        ControlResponse codedError = InProcessMvcControlTransport.decode(409,
                "{\"code\":\"source.conflict\",\"message\":\"Hash mismatch\",\"params\":{\"id\":\"orders\"},\"extra\":1}");
        assertThat(codedError).isInstanceOf(ControlResponse.Rejected.class);
        ControlResponse.Rejected rejected = (ControlResponse.Rejected) codedError;
        assertThat(rejected.code()).isEqualTo("source.conflict");
        assertThat(rejected.message()).isEqualTo("Hash mismatch");
        assertThat(rejected.params()).containsEntry("id", "orders");
        assertThat(rejected.detail()).containsEntry("extra", 1L);

        InProcessMvcControlTransport transport = new InProcessMvcControlTransport(
                Mockito.mock(DispatcherServlet.class),
                Mockito.mock(ServletContext.class));
        assertThatThrownBy(() -> transport.get("/auth/login"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> transport.post("/mcp", Map.of(), RequestBudget.LIGHT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> transport.executeStorage("storage.status", Map.of()))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(OnPremDeploymentCondition.class)
    static class ConditionProbeConfiguration {
        @Bean
        String onPremMarker() {
            return "on-prem";
        }
    }
}
