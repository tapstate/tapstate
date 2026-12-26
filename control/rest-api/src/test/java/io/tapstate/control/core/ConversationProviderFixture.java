package io.tapstate.control.core;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Exercises the provider's real serialization and request budget through an isolated endpoint. */
public final class ConversationProviderFixture implements AutoCloseable {
    private final HttpServer server;
    public final List<String> requests = new CopyOnWriteArrayList<>();
    public final AiProviderClient client;

    public ConversationProviderFixture() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            requests.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] reply = ("data: {\"choices\":[{\"delta\":{\"content\":\"OrderAnswer" + requests.size()
                    + ".\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, reply.length);
            try (var output = exchange.getResponseBody()) { output.write(reply); }
        });
        var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        client = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(5), null, 0,
                ManagedAiProvider.DEFAULT_REASONING_EFFORT, ManagedAiProvider.DEFAULT_MAX_COMPLETION_TOKENS,
                ignored -> new AssistantRequestBudget.Capacity(60000, 8192, 2048, 524288));
        server.start();
    }

    @Override public void close() { server.stop(0); }
}
