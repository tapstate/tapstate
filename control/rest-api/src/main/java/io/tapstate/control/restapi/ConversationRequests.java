package io.tapstate.control.restapi;

import io.tapstate.control.core.AiProviderService;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ConversationAccess;
import io.tapstate.control.core.ConversationAssistant;
import io.tapstate.control.core.CredentialType;
import io.tapstate.control.core.PipelineDraftService;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

/** Capture the request authority once, before async generation or a protected draft transaction. */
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
        return resolve(id, request, false);
    }

    private Optional<ConversationAccess> resolve(String id, HttpServletRequest request, boolean retained) {
        var credentialType = AuthenticatedCaller.credentialType();
        var service = drafts.getIfAvailable();
        if (credentialType == CredentialType.MACHINE_TOKEN || service == null) return Optional.empty();
        var workspace = providers.workspace(request);
        var original = AuthenticatedCaller.requestGuard();
        Runnable session = retained && credentialType == CredentialType.CLOUD_SESSION
                ? workspace.requireSession() : () -> {};
        Runnable active = credentialType == CredentialType.CLOUD_SESSION
                ? () -> { original.run(); workspace.requireActive().run(); session.run(); } : original;
        return ConversationAccess.open(id, workspace.owner(), AuthenticatedCaller.subject(), credentialType,
                service, assistant, new ConversationJson(json), ApiExceptionHandler.localeFor(request), active);
    }

    ConversationAccess access(String id, HttpServletRequest request) {
        return resolve(id, request).orElseThrow(() -> AiProviderService.error(ControlError.AI_CONVERSATION_UNAVAILABLE));
    }

    /** Retained operations recheck session revocation through their final protected commit. */
    ConversationAccess retainedAccess(String id, HttpServletRequest request) {
        return resolve(id, request, true)
                .orElseThrow(() -> AiProviderService.error(ControlError.AI_CONVERSATION_UNAVAILABLE));
    }

    ConversationAssistant.Generator generator(HttpServletRequest request) {
        var route = assistant.captureRoute(request);
        return (draft, history, text, context, locale, guard, events) ->
                assistant.generateTurn(draft, route, history, text, context, locale, guard, events);
    }
}
