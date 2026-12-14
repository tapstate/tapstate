package io.tapstate.control.core;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;

/** Operator-owned model and transport. Workspace credentials never enter this route. */
public record ManagedAiProvider(AiProviderSettings settings, AiProviderClient client) {

    public static final String DEFAULT_REASONING_EFFORT = "medium";
    public static final int DEFAULT_MAX_COMPLETION_TOKENS = 12288;
    public static final int MIN_MAX_COMPLETION_TOKENS = 1024;
    public static final int MAX_MAX_COMPLETION_TOKENS = 32768;
    private static final Set<String> VALID_REASONING_EFFORTS = Set.of(
            "none", "low", DEFAULT_REASONING_EFFORT, "high", "xhigh", "max");

    @FunctionalInterface
    public interface Signer {
        void sign(HttpRequest.Builder request, URI endpoint, byte[] json);
    }

    public static ManagedAiProvider bedrock(String region, String model, int requestsPerMinute, Signer signer) {
        return bedrock(region, model, requestsPerMinute, DEFAULT_REASONING_EFFORT,
                DEFAULT_MAX_COMPLETION_TOKENS, signer);
    }

    public static ManagedAiProvider bedrock(String region, String model, int requestsPerMinute,
            String reasoningEffort, int maxCompletionTokens, Signer signer) {
        if (region == null || !region.matches("[a-z]{2}-[a-z0-9-]{1,60}-\\d") || region.contains("--")
                || model == null || model.isBlank() || model.length() > 200
                || requestsPerMinute < 1
                || reasoningEffort == null || !VALID_REASONING_EFFORTS.contains(reasoningEffort)
                || maxCompletionTokens < MIN_MAX_COMPLETION_TOKENS
                || maxCompletionTokens > MAX_MAX_COMPLETION_TOKENS) {
            throw new IllegalArgumentException("Invalid managed AI configuration");
        }
        URI base = URI.create("https://bedrock-runtime." + region + ".amazonaws.com/openai/v1");
        return new ManagedAiProvider(new AiProviderSettings("bedrock-managed", base.toString(), model, null),
                new OpenAiCompatibleClient(ignored -> base, Duration.ofSeconds(90),
                        Objects.requireNonNull(signer), requestsPerMinute, reasoningEffort, maxCompletionTokens));
    }
}
