package io.tapstate.control.restapi;

import io.tapstate.control.core.AiProviderService;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ConversationAccess;
import io.tapstate.control.core.ConversationAssistant;
import io.tapstate.control.core.CredentialType;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.spi.store.PipelineDraft;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

/** Retain verified request authority and recheck Cloud sessions at protected read and write boundaries. */
final class ConversationRequests {
    private final ObjectProvider<PipelineDraftService> drafts;
    private final AiProviderController providers;
    private final PipelineAssistantController assistant;
    private final ObjectMapper json;

    ConversationRequests(ObjectProvider<PipelineDraftService> drafts, AiProviderController providers,
                         PipelineAssistantController assistant, ObjectMapper json) {
        this.drafts = drafts;
        this.providers = providers;
        this.assistant = assistant;
        this.json = json;
    }

    Optional<ConversationAccess> resolve(String id, HttpServletRequest request) {
        var credentialType = AuthenticatedCaller.credentialType();
        var service = drafts.getIfAvailable();
        if (credentialType == CredentialType.MACHINE_TOKEN || service == null) return Optional.empty();
        var workspace = providers.workspace(request);
        var original = AuthenticatedCaller.requestGuard();
        Runnable active = credentialType == CredentialType.CLOUD_SESSION ? () -> {
            original.run();
            workspace.requireActive().run();
            workspace.requireSession().run();
        } : original;
        return ConversationAccess.open(id, workspace.owner(), AuthenticatedCaller.subject(), credentialType,
                service, assistant, new ConversationJson(json), ApiExceptionHandler.localeFor(request), active);
    }

    ConversationAccess access(String id, HttpServletRequest request) {
        return resolve(id, request).orElseThrow(() -> AiProviderService.error(ControlError.AI_CONVERSATION_UNAVAILABLE));
    }

    ConversationAssistant.Generator generator(HttpServletRequest request) {
        var route = assistant.captureRoute(request);
        return new ConversationAssistant.Generator() {
            @Override public Optional<Map<String, Object>> reducedContext(String text, Map<String, Object> context) {
                return route.client().reducedContext(route.settings(), text, context);
            }

            @Override public void generate(PipelineDraft draft, List<List<Map<String, String>>> history, String text,
                    Map<String, Object> context, Locale locale, Runnable guard, Consumer<Map<String, Object>> events) {
                assistant.generateTurn(draft, route, history, text, context, locale, guard, events);
            }
        };
    }
}
