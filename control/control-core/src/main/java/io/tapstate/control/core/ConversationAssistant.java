package io.tapstate.control.core;

import io.tapstate.control.core.ConversationState.Reference;
import io.tapstate.spi.store.PipelineDraft;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Scoped Builder capabilities used by the conversation service. */
public interface ConversationAssistant {
    void checkReferences(PipelineDraft base, List<Reference> refs,
            Map<String, SourceSchemaQueryService.DiscoveryBinding> discovery);
    List<Reference> selectedInputs(Map<String,Object> candidate, List<Reference> selections);
    ConversationDependencies.Snapshot sourceSnapshot();
    Set<String> dependencies(PipelineDraft base, Map<String,Object> context);
    Map<String,Object> authorizedContext(PipelineDraft draft, List<Map<String,Object>> requirements,
            Map<String,Object> clarification, Map<String,Object> candidate, List<Reference> refs,
            SourceSchemaQueryService.DiscoveryRead discovery);
    Map<String,Object> localizedFailure(String code, Map<String,Object> params, Locale locale);
    Map<String,Object> workingProjection(PipelineDraft base, Map<String,Object> wizard, Map<String,Object> context);
    Map<String,Object> inputEvidence(Map<String,Object> validated, Map<String,Object> context);
    Map<String,Object> reviewContext(PipelineDraft draft, Map<String,Object> candidate, ConversationState.Proposal original);
    Map<String,Object> validateAuthorized(PipelineDraft base, Map<String,Object> candidate,
            Map<String,Object> context, Locale locale);

    /** Only validated Wizard projections may be emitted as proposals. Never forward provider tool payloads. */
    @FunctionalInterface
    interface Generator {
        default Optional<Map<String, Object>> reducedContext(String text, Map<String, Object> context) {
            return Optional.empty();
        }

        void generate(PipelineDraft draft, List<List<Map<String,String>>> history, String text,
                Map<String,Object> context, Locale locale, Runnable guard,
                java.util.function.Consumer<Map<String,Object>> events);
    }
    static Map<String,Object> progress(String stage, String state) {
        return Map.of("type", "data-progress", "data", Map.of("stage", stage, "state", state));
    }
}
