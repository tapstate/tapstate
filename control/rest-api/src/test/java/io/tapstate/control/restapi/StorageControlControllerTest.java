package io.tapstate.control.restapi;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.StorageControlAccess;
import io.tapstate.control.core.StorageRecoveryService;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import java.util.Map;
import static org.mockito.Mockito.*;
import io.tapstate.control.core.StorageControlCaller;
import io.tapstate.control.core.StorageControlDispatcher;
import io.tapstate.core.common.TapstateException;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class StorageControlControllerTest {
    @Test void anUnassembledStorageBackendRemainsAnUnavailableDependency() throws Exception {
        var beans = new DefaultListableBeanFactory();
        var controller = new StorageControlController(beans.getBeanProvider(StorageControlDispatcher.class),beans.getBeanProvider(StorageControlCaller.class));
        var mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ApiExceptionHandler(MessageCatalog.bundled())).build();
        var response = mvc.perform(post("/storage/status").contentType("application/json").content("{}"))
                .andExpect(status().isServiceUnavailable())
                .andReturn().getResponse();
        assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
        assertThat(response.getContentAsString()).contains(ControlError.STORAGE_UNAVAILABLE.code()).doesNotContain("401","mongodb://");
    }
    @Test void recoveryPlanReportsTheSharedConflictWithoutThePrivateCause() throws Exception {
        var beans = new DefaultListableBeanFactory();
        var cache = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "incarnation", 1);
        var caller = StorageControlAccess.ordinary(StorageBinding.Mode.OP,
                new StorageSetupScope("cluster", "installation", "operation", 1), cache,
                TapstatePrincipal.humanJwt(new VerifiedToken("admin", Scope.ADMIN)), null, () -> {});
        var recovery = mock(StorageRecoveryService.class);
        var capture = "capture-" + "a".repeat(64);
        var args = Map.<String, Object>of("source", "input", "capture", capture, "pipelines", "orders");
        when(recovery.plan(any(), eq(cache), any(), any(), isNull(), isNull())).thenThrow(
                new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT, args, new IllegalArgumentException("private-cause")));
        beans.registerSingleton("caller", (StorageControlCaller) () -> caller);
        beans.registerSingleton("dispatcher", StorageControlDispatcher.staged(ControlOperations.registry(), () -> null,
                () -> recovery, () -> null, (user, active) -> null));
        var controller = new StorageControlController(beans.getBeanProvider(StorageControlDispatcher.class),
                beans.getBeanProvider(StorageControlCaller.class));
        var mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ApiExceptionHandler(MessageCatalog.bundled())).build();
        var response = mvc.perform(post("/storage/recovery/plan").contentType("application/json").content("""
                {"scope":"PIPELINE","pipelineIds":["orders"]}
                """)).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(ApiExceptionHandler.statusFor(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT).value());
        var body = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(response.getContentAsString());
        assertThat(body.get("code")).isEqualTo("TS0480046");
        assertThat(body.get("params")).isEqualTo(args);
        assertThat(body.get("message").toString()).contains("input", capture, "orders");
        assertThat(body.get("solution").toString()).contains("Source", "srs: false");
        assertThat(response.getContentAsString()).doesNotContain("private-cause", "mongodb://");
    }

    @Test void malformedJsonDoesNotExposeTheInputOrAParserCause() {
        for (String body : new String[]{"null","[]","{\"uri\":\"sentinel-password\"", ""}) {
            assertThatThrownBy(() -> StorageControlController.decode(body.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                    .isInstanceOfSatisfying(TapstateException.class,error -> {
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST); assertThat(error.getCause()).isNull();
                        assertThat(error.args().toString()).doesNotContain("sentinel-password");
                    });
        }
    }
    @Test void storageConflictsInputFailuresAndUnavailableDependenciesHaveDifferentHttpClasses() {
        assertThat(ApiExceptionHandler.statusFor(ControlError.STORAGE_TEST_REQUIRED).value()).isEqualTo(409);
        assertThat(ApiExceptionHandler.statusFor(ControlError.STORAGE_SCOPE_CONFLICT).value()).isEqualTo(409);
        assertThat(ApiExceptionHandler.statusFor(ControlError.STORAGE_TEST_FAILED).value()).isEqualTo(400);
        assertThat(ApiExceptionHandler.statusFor(ControlError.STORAGE_UNAVAILABLE).value()).isEqualTo(503);
        assertThat(ApiExceptionHandler.statusFor(ControlError.UNAUTHENTICATED).value()).isEqualTo(401);
    }
}
