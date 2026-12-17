package io.tapstate.control.restapi;

import io.tapstate.core.common.ActuationErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.control.core.PipelinePreviewCommand;
import io.tapstate.control.core.ArtifactDraft;
import io.tapstate.control.core.PipelinePreviewEvent;
import io.tapstate.control.core.PipelinePreviewSession;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.Locale;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelinePreviewControllerTest {

    private static PipelinePreviewCommand parse(Map<?, ?> body) {
        return PipelinePreviewController.parse(body, new ObjectMapper());
    }

    @Test
    void readsARequestWithinTheByteLimit() throws IOException {
        byte[] body = {1, 2, 3, 4};

        assertThat(PipelinePreviewController.readBounded(new ByteArrayInputStream(body), body.length))
                .containsExactly(body);
    }

    @Test
    void refusesAnOversizedRequestWithACodedInputError() {
        byte[] body = {1, 2, 3, 4, 5};

        assertThatThrownBy(() -> PipelinePreviewController.readBounded(new ByteArrayInputStream(body), 4))
                .isInstanceOf(TapstateException.class)
                .extracting(failure -> ((TapstateException) failure).code().code())
                .isEqualTo("TS0210001");
    }

    @Test
    void decodesOnlyJsonObjectsAndWrapsMalformedOrNonObjectBodies() {
        ObjectMapper json = new ObjectMapper();
        Map<?, ?> decoded = PipelinePreviewController.decodeRequest(
                "{\"pipelineId\":\"orders\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8), json);
        assertThat(decoded.get("pipelineId")).isEqualTo("orders");
        assertThat(PipelinePreviewController.decodeRequest(
                "null".getBytes(java.nio.charset.StandardCharsets.UTF_8), json)).isNull();
        assertThatThrownBy(() -> PipelinePreviewController.decodeRequest(
                "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8), json))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> PipelinePreviewController.decodeRequest(
                "{".getBytes(java.nio.charset.StandardCharsets.UTF_8), json))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void previewAcceptsAnUnsavedViewRenameAndChecksTheSelectedNode() {
        var view = Map.of("type", "view", "id", "newNode", "metadata", Map.of("viewId", "newView"));
        var graph = Map.of("nodes", List.of(view), "edges", List.of(), "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
        var candidate = Map.of("pipelineId", "orders", "mode", "dag", "name", "orders", "graph", graph);
        var selection = Map.of("nodeId", "newNode", "revision", 3, "candidate", candidate);
        var request = Map.of("pipelineId", "orders", "outputId", "newView", "drafts", List.of(), "draftModel", selection);
        var command = parse(request);
        assertThat(command.draftModel().nodeId()).isEqualTo("newNode");
        assertThat(command.draftModel().revision()).isEqualTo(3);
        assertThat(command.draftModel().candidateViewId()).isEqualTo("newView");
        var wrong = Map.of("nodeId", "oldNode", "revision", 3, "candidate", candidate);
        assertThatThrownBy(() -> parse(
                Map.of("pipelineId", "orders", "outputId", "newView", "drafts", List.of(), "draftModel", wrong)))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void parsesOptionalPreviewFieldsAndDraftPreconditions() {
        PipelinePreviewCommand command = parse(Map.of(
                "pipelineId", "orders", "outputId", "mongo", "rootLimit", 20, "sampleId", "sample-a",
                "drafts", List.of(Map.of("source", "editor", "content", "candidate",
                        "expectedContentHash", "abc123"))));

        assertThat(command.pipelineId()).isEqualTo("orders");
        assertThat(command.outputId()).isEqualTo("mongo");
        assertThat(command.rootLimit()).isEqualTo(20);
        assertThat(command.sampleId()).isEqualTo("sample-a");
        assertThat(command.drafts()).containsExactly(new ArtifactDraft("editor", "candidate", "abc123"));
        assertThat(parse(Map.of("pipelineId", "orders", "drafts", List.of()))
                .outputId()).isNull();
    }

    @Test
    void refusesMalformedPreviewShapesUnknownFieldsAndInvalidIntegerValues() {
        assertThatThrownBy(() -> parse(null)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "extra", true)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", " ")))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "rootLimit", 1.5)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "rootLimit", "2")))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "outputId", 3)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "drafts", "bad")))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "drafts",
                List.of("bad")))).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> parse(Map.of("pipelineId", "orders", "drafts",
                List.of(Map.of("content", "ok", "unexpected", true))))).isInstanceOf(TapstateException.class);
    }

    @Test
    void streamsUntilTerminalEventAndCancelsOnDisconnectOrInterrupt() throws IOException {
        ObjectMapper json = new ObjectMapper();
        PipelinePreviewEvent progress = event("sample.completed");
        PipelinePreviewEvent terminal = event("run.completed");
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        TestSession complete = new TestSession(progress, terminal, event("ignored"));
        PipelinePreviewController.writeEvents(json, output, complete);
        assertThat(output.toString(java.nio.charset.StandardCharsets.UTF_8).split("\\n"))
                .hasSize(2).anyMatch(line -> line.contains("sample.completed"))
                .anyMatch(line -> line.contains("run.completed"));
        assertThat(complete.cancelled).isFalse();

        TestSession disconnected = new TestSession(progress);
        assertThatThrownBy(() -> PipelinePreviewController.writeEvents(json, new OutputStream() {
            @Override
            public void write(int value) {
                // Accept serialized bytes so the disconnect occurs at the streaming flush boundary.
            }

            @Override
            public void flush() throws IOException {
                throw new IOException("client disconnected");
            }
        }, disconnected)).isInstanceOf(IOException.class);
        assertThat(disconnected.cancelled.get()).isTrue();

        TestSession interrupted = new TestSession();
        interrupted.interruptNext = true;
        assertThatThrownBy(() -> PipelinePreviewController.writeEvents(json, new ByteArrayOutputStream(), interrupted))
                .isInstanceOf(IOException.class).hasMessageContaining("interrupted");
        assertThat(interrupted.cancelled.get()).isTrue();
        Thread.interrupted();
    }

    @Test
    void localizesTheStreamRefusalWithoutChangingItsIdentityOrParameters() throws IOException {
        var definition = ActuationErrorDefinitions.PREVIEW_ASSOCIATION_KEY_DROPPED;
        var parameters = Map.<String, Object>of("relation", "orders", "field", "customer_id",
                "transform", "orders_pre", "droppedField", "customer_id");
        var failure = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", definition.code(), "reason", "Original reason", "params", parameters));
        var json = new ObjectMapper();
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var output = new ByteArrayOutputStream();
            PipelinePreviewController.writeEvents(json, output, new TestSession(failure), locale);
            var payload = json.readTree(output.toByteArray()).get("payload");
            assertThat(payload.get("code").asText()).isEqualTo(definition.code());
            assertThat(payload.get("params")).isEqualTo(json.valueToTree(parameters));
            assertThat(payload.get("reason").asText()).isEqualTo(
                    io.tapstate.messages.MessageCatalog.bundled().render(definition.code(), parameters, locale).message());
        }
        var conflictDef = io.tapstate.core.common.PipelineDraftErrorDefinitions.REVISION_CONFLICT;
        var conflictParams = Map.<String, Object>of("id", "orders");
        var conflictFailure = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", conflictDef.code(), "reason", "Original conflict", "params", conflictParams));
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var output = new ByteArrayOutputStream();
            PipelinePreviewController.writeEvents(json, output, new TestSession(conflictFailure), locale);
            var payload = json.readTree(output.toByteArray()).get("payload");
            assertThat(payload.get("code").asText()).isEqualTo(conflictDef.code());
            assertThat(payload.get("params")).isEqualTo(json.valueToTree(conflictParams));
            assertThat(payload.get("reason").asText()).isEqualTo(
                    io.tapstate.messages.MessageCatalog.bundled().render(conflictDef.code(), conflictParams, locale).message());
        }
    }

    @Test
    void localizesAnyRegisteredCatalogFailureIncludingReasonAndSolution() throws IOException {
        var nestDef = io.tapstate.core.common.NestErrorDefinitions.EMBED_TARGET_NOT_PARENT_KEY;
        var nestParams = Map.<String, Object>of("embedPath", "items", "fields", "case_no",
                "parentKey", "hospital_code, case_no");
        var nestFailure = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", nestDef.code(), "reason", "Original reason", "params", nestParams));
        var json = new ObjectMapper();
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var output = new ByteArrayOutputStream();
            PipelinePreviewController.writeEvents(json, output, new TestSession(nestFailure), locale);
            var payload = json.readTree(output.toByteArray()).get("payload");
            var expected = io.tapstate.messages.MessageCatalog.bundled().render(nestDef.code(), nestParams, locale);
            assertThat(payload.get("code").asText()).isEqualTo(nestDef.code());
            assertThat(payload.get("params")).isEqualTo(json.valueToTree(nestParams));
            assertThat(payload.get("reason").asText()).isEqualTo(expected.message());
            assertThat(payload.get("solution").asText()).isEqualTo(expected.solution());
        }

        var numericDef = io.tapstate.core.common.NestErrorDefinitions.RESOLVER_VERTEX_LIMIT_EXCEEDED;
        var numericParams = Map.<String, Object>of("vertices", 33, "limit", 32);
        var numericFailure = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", numericDef.code(), "reason", "Original limit", "params", numericParams));
        var numericOutput = new ByteArrayOutputStream();
        PipelinePreviewController.writeEvents(json, numericOutput, new TestSession(numericFailure), Locale.SIMPLIFIED_CHINESE);
        var numericPayload = json.readTree(numericOutput.toByteArray()).get("payload");
        var expectedNumeric = io.tapstate.messages.MessageCatalog.bundled()
                .render(numericDef.code(), numericParams, Locale.SIMPLIFIED_CHINESE);
        assertThat(numericPayload.get("reason").asText()).isEqualTo(expectedNumeric.message());
        assertThat(numericPayload.get("solution").asText()).isEqualTo(expectedNumeric.solution());

        var unknownFailure = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", "TS9999999", "reason", "Unregistered reason", "params", Map.of("k", "v")));
        var unknownOutput = new ByteArrayOutputStream();
        PipelinePreviewController.writeEvents(json, unknownOutput, new TestSession(unknownFailure), Locale.SIMPLIFIED_CHINESE);
        var unknownPayload = json.readTree(unknownOutput.toByteArray()).get("payload");
        assertThat(unknownPayload.get("reason").asText()).isEqualTo("Unregistered reason");
        assertThat(unknownPayload.has("solution")).isFalse();

        var nonScalarParams = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", nestDef.code(), "reason", "Original non-scalar",
                        "params", Map.of("embedPath", List.of("items"), "fields", "case_no", "parentKey", "k")));
        var nonScalarOutput = new ByteArrayOutputStream();
        PipelinePreviewController.writeEvents(json, nonScalarOutput, new TestSession(nonScalarParams), Locale.SIMPLIFIED_CHINESE);
        assertThat(json.readTree(nonScalarOutput.toByteArray()).get("payload").get("reason").asText())
                .isEqualTo("Original non-scalar");

        var noParams = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", ActuationErrorDefinitions.PREVIEW_REFUSED.code(), "reason", "Explicit refusal"));
        var noParamsOutput = new ByteArrayOutputStream();
        PipelinePreviewController.writeEvents(json, noParamsOutput, new TestSession(noParams), Locale.SIMPLIFIED_CHINESE);
        var noParamsPayload = json.readTree(noParamsOutput.toByteArray()).get("payload");
        assertThat(noParamsPayload.get("reason").asText()).isEqualTo("Explicit refusal");
        assertThat(noParamsPayload.has("solution")).isFalse();

        var booleanParam = new PipelinePreviewEvent("run", "candidate", 1, "run.failed", Instant.EPOCH,
                Map.of("code", io.tapstate.core.common.PipelineDraftErrorDefinitions.NOT_FOUND.code(),
                        "reason", "Original", "params", Map.of("id", true)));
        var booleanOutput = new ByteArrayOutputStream();
        PipelinePreviewController.writeEvents(json, booleanOutput, new TestSession(booleanParam), Locale.ENGLISH);
        assertThat(json.readTree(booleanOutput.toByteArray()).get("payload").get("reason").asText())
                .contains("true");
    }

    @Test
    void keepsTheServletOutputOpenForEveryEventUntilItsOwnerClosesIt() throws IOException {
        ObjectMapper json = new ObjectMapper();
        TestSession session = new TestSession(event("sample.completed"), event("run.completed"));
        CloseAwareServletOutputStream output = new CloseAwareServletOutputStream();

        PipelinePreviewController.writeEvents(json, output, session);

        String[] lines = output.content.toString(java.nio.charset.StandardCharsets.UTF_8).split("\\n");
        assertThat(lines).hasSize(2);
        assertThat(json.readValue(lines[0], Map.class)).containsEntry("kind", "sample.completed");
        assertThat(json.readValue(lines[1], Map.class)).containsEntry("kind", "run.completed");
        assertThat(output.closed).isFalse();
        assertThat(session.cancelled).isFalse();

        output.close();
        assertThat(output.closed).isTrue();
        assertThat(output.closeCount).isEqualTo(1);
    }

    @Test
    void aSerializerWriteDisconnectCancelsThePreviewAndPropagatesTheTransportFailure() {
        TestSession session = new TestSession(event("sample.completed"));
        IOException disconnected = new IOException("client disconnected during serialization");
        OutputStream output = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw disconnected;
            }

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                throw disconnected;
            }
        };

        assertThatThrownBy(() -> PipelinePreviewController.writeEvents(new ObjectMapper(), output, session))
                .isSameAs(disconnected);
        assertThat(session.cancelled).isTrue();
    }

    private static final class CloseAwareServletOutputStream extends ServletOutputStream {
        private final ByteArrayOutputStream content = new ByteArrayOutputStream();
        private boolean closed;
        private int closeCount;

        @Override
        public boolean isReady() {
            return !closed;
        }

        @Override
        public void setWriteListener(WriteListener listener) {
            throw new UnsupportedOperationException("this synchronous test stream has no write listener");
        }

        @Override
        public void write(int value) throws IOException {
            if (closed) {
                throw new IOException("the servlet response is already closed");
            }
            content.write(value);
        }

        @Override
        public void close() {
            closed = true;
            closeCount++;
        }
    }

    private static PipelinePreviewEvent event(String kind) {
        return new PipelinePreviewEvent("run", "candidate", 0, kind, Instant.parse("2026-10-04T00:00:00Z"),
                Map.of("ok", true));
    }

    private static final class TestSession implements PipelinePreviewSession {
        private final ArrayDeque<PipelinePreviewEvent> events = new ArrayDeque<>();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private boolean interruptNext;

        private TestSession(PipelinePreviewEvent... events) {
            this.events.addAll(List.of(events));
        }

        @Override
        public PipelinePreviewEvent next() throws InterruptedException {
            if (interruptNext) {
                interruptNext = false;
                throw new InterruptedException("test interruption");
            }
            return events.poll();
        }

        @Override
        public boolean sampleCacheHit() {
            return false;
        }

        @Override
        public void cancel() {
            cancelled.set(true);
        }
    }
}
