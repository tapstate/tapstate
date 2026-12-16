package io.tapstate.control.restapi;

import io.tapstate.control.core.ArtifactDraft;
import io.tapstate.control.core.PipelinePreviewEvent;
import io.tapstate.control.core.PipelinePreviewCommand;
import io.tapstate.control.core.PipelinePreviewSession;
import io.tapstate.control.core.PipelinePreviewService;
import io.tapstate.messages.MessageCatalog;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.context.request.async.CallableProcessingInterceptor;
import org.springframework.web.context.request.async.WebAsyncUtils;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

/** NDJSON presentation for bounded, no-write Pipeline preview runs. */
@RestController
class PipelinePreviewController {

    private static final Set<String> REQUEST_FIELDS =
            Set.of("pipelineId", "outputId", "rootLimit", "sampleId", "drafts", "draftModel");
    private static final Set<String> DRAFT_FIELDS = Set.of("source", "content", "expectedContentHash");
    static final int MAX_REQUEST_BYTES = 4 * 1024 * 1024;

    private final PipelinePreviewService previews;
    private final ObjectMapper json;

    PipelinePreviewController(PipelinePreviewService previews, ObjectMapper json) {
        this.previews = Objects.requireNonNull(previews, "previews");
        this.json = Objects.requireNonNull(json, "json");
    }

    @Verb("pipeline.preview")
    @PostMapping(value = "/artifacts:preview", consumes = "application/json", produces = "application/x-ndjson")
    ResponseEntity<StreamingResponseBody> preview(HttpServletRequest request, HttpServletResponse servletResponse)
            throws IOException {
        if (request.getContentLengthLong() > MAX_REQUEST_BYTES) {
            throw MalformedRequest.rejecting("preview request exceeds the 4 MiB limit", null);
        }
        byte[] bytes = readBounded(request.getInputStream(), MAX_REQUEST_BYTES);
        PipelinePreviewCommand command = parse(decodeRequest(bytes, json), json);
        PreviewResponse response = new PreviewResponse(json, previews.open(AuthenticatedCaller.subject(), command),
                servletResponse, ApiExceptionHandler.localeFor(request));
        try {
            WebAsyncUtils.getAsyncManager(request).registerCallableInterceptor(response, response);
            return ResponseEntity.ok()
                    .header(HttpHeaders.CACHE_CONTROL, "no-store")
                    .contentType(MediaType.parseMediaType("application/x-ndjson"))
                    .body(response);
        } catch (RuntimeException | Error setupFailure) {
            try {
                response.close();
            } catch (RuntimeException | Error cleanupFailure) {
                if (cleanupFailure != setupFailure) {
                    setupFailure.addSuppressed(cleanupFailure);
                }
            }
            throw setupFailure;
        }
    }

    private static final class PreviewResponse
            implements StreamingResponseBody, CallableProcessingInterceptor, AutoCloseable {
        private final ObjectMapper json;
        private final PipelinePreviewSession stream;
        private final HttpServletResponse servletResponse;
        private final Locale locale;
        private final AtomicBoolean closed = new AtomicBoolean();

        private PreviewResponse(ObjectMapper json, PipelinePreviewSession stream, HttpServletResponse servletResponse,
                                Locale locale) {
            this.json = json;
            this.stream = stream;
            this.servletResponse = servletResponse;
            this.locale = locale;
        }

        @Override
        public void writeTo(OutputStream output) throws IOException {
            PreviewResponse owner = this;
            try (owner) {
                // The framework can suppress output-stream flushes; commit each event through the servlet.
                writeEvents(json, output, stream, servletResponse::flushBuffer, locale);
            }
        }

        @Override
        public <T> void afterCompletion(NativeWebRequest request, Callable<T> task) {
            // Async scheduling can fail before writeTo gets an opportunity to release the session.
            close();
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                stream.close();
            }
        }
    }

    static Map<?, ?> decodeRequest(byte[] bytes, ObjectMapper json) {
        Object decoded;
        try {
            decoded = json.readValue(bytes, Object.class);
        } catch (JacksonException malformedJson) {
            throw MalformedRequest.rejecting("request body is not valid JSON", malformedJson);
        }
        Map<?, ?> body;
        if (decoded instanceof Map<?, ?> object) {
            body = object;
        } else if (decoded == null) {
            body = null;
        } else {
            throw MalformedRequest.rejecting("preview request body must be a JSON object", null);
        }
        return body;
    }

    static byte[] readBounded(InputStream input, int maxBytes) throws IOException {
        byte[] bytes = input.readNBytes(maxBytes + 1);
        if (bytes.length > maxBytes) {
            throw MalformedRequest.rejecting("preview request exceeds the 4 MiB limit", null);
        }
        return bytes;
    }

    static PipelinePreviewCommand parse(Map<?, ?> body, ObjectMapper json) {
        if (body == null) {
            throw MalformedRequest.rejecting("request body is required", null);
        }
        rejectUnknown(body, REQUEST_FIELDS, "preview request");
        String pipelineId = text(body.get("pipelineId"), "pipelineId is required");
        String outputId = optionalText(body.get("outputId"), "outputId must be a string");
        Integer rootLimit = integer(body.get("rootLimit"), "rootLimit must be an integer");
        String sampleId = optionalText(body.get("sampleId"), "sampleId must be a string");
        Object rawDrafts = MalformedRequest.require(body.get("drafts"), "drafts must be an array");
        if (!(rawDrafts instanceof java.util.List<?> list)) {
            throw MalformedRequest.rejecting("drafts must be an array", null);
        }
        if (list.size() > PipelinePreviewService.MAX_DRAFTS) {
            throw MalformedRequest.rejecting(
                    "drafts exceed the " + PipelinePreviewService.MAX_DRAFTS + " resource limit", null);
        }
        ArrayList<ArtifactDraft> drafts = new ArrayList<>(list.size());
        for (Object raw : list) {
            if (!(raw instanceof Map<?, ?> draft)) {
                throw MalformedRequest.rejecting("each draft must be an object", null);
            }
            rejectUnknown(draft, DRAFT_FIELDS, "draft");
            String content = text(draft.get("content"), "each draft must carry non-blank content");
            drafts.add(new ArtifactDraft(optionalText(draft.get("source"), "draft source must be a string"),
                    content,
                    optionalText(draft.get("expectedContentHash"), "expectedContentHash must be a string")));
        }
        if (!body.containsKey("draftModel")) {
            return new PipelinePreviewCommand(pipelineId, outputId, rootLimit, sampleId, drafts);
        }
        if (!(body.get("draftModel") instanceof Map<?, ?> selected)) {
            throw MalformedRequest.rejecting("draftModel must be an object", null);
        }
        rejectUnknown(selected, Set.of("nodeId", "revision", "candidate"), "draftModel");
        String node = text(selected.get("nodeId"), "draftModel.nodeId is required");
        if (!(selected.get("revision") instanceof Number revision)) {
            throw MalformedRequest.rejecting("draftModel.revision is required", null);
        }
        long version;
        try {
            version = new BigDecimal(revision.toString()).longValueExact();
            if (version < 1) throw new IllegalArgumentException();
        } catch (IllegalArgumentException | ArithmeticException invalid) {
            throw MalformedRequest.rejecting("draftModel.revision must be a positive integer", null);
        }
        if (!selected.containsKey("candidate")) {
            return new PipelinePreviewCommand(pipelineId, outputId, rootLimit, sampleId, drafts, node, version);
        }
        if (!(selected.get("candidate") instanceof Map<?, ?> candidate)) {
            throw MalformedRequest.rejecting("draftModel.candidate must be a draft object", null);
        }
        String viewId;
        try {
            var draft = PipelineDraftJson.read(json, candidate, pipelineId, version, "preview");
            viewId = io.tapstate.control.core.PipelineDraftCompiler.viewOutputId(draft, node);
        } catch (IllegalArgumentException invalid) {
            throw MalformedRequest.rejecting("invalid draftModel.candidate", null);
        }
        if (viewId == null || outputId != null && !viewId.equals(outputId)) {
            throw MalformedRequest.rejecting("draft node and candidate view differ", null);
        }
        return new PipelinePreviewCommand(pipelineId, outputId, rootLimit, sampleId, drafts, node, version, viewId);
    }

    private static void rejectUnknown(Map<?, ?> body, Set<String> allowed, String label) {
        for (Object key : body.keySet()) {
            if (!(key instanceof String name) || !allowed.contains(name)) {
                throw MalformedRequest.rejecting(label + " contains an unknown field", null);
            }
        }
    }

    private static String text(Object value, String reason) {
        if (!(value instanceof String text) || text.isBlank()) {
            throw MalformedRequest.rejecting(reason, null);
        }
        return text;
    }

    private static String optionalText(Object value, String reason) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof String text) || text.isBlank()) {
            throw MalformedRequest.rejecting(reason, null);
        }
        return text;
    }

    private static Integer integer(Object value, String reason) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Number number)) {
            throw MalformedRequest.rejecting(reason, null);
        }
        try {
            return new BigDecimal(number.toString()).intValueExact();
        } catch (ArithmeticException | NumberFormatException failure) {
            throw MalformedRequest.rejecting(reason, failure);
        }
    }

    static void writeEvents(ObjectMapper json, OutputStream output, PipelinePreviewSession stream) throws IOException {
        writeEvents(json, output, stream, Locale.ENGLISH);
    }

    static void writeEvents(ObjectMapper json, OutputStream output, PipelinePreviewSession stream, Locale locale)
            throws IOException {
        writeEvents(json, output, stream, output::flush, locale);
    }

    @FunctionalInterface
    private interface EventFlush {
        void flush() throws IOException;
    }

    private static void writeEvents(ObjectMapper json, OutputStream output, PipelinePreviewSession stream,
                                    EventFlush eventFlush, Locale locale) throws IOException {
        SerializationOutputStream serializationOutput = new SerializationOutputStream(output);
        try {
            PipelinePreviewEvent event;
            while ((event = stream.next()) != null) {
                json.writeValue(serializationOutput, localizeFailure(event, locale));
                output.write('\n');
                eventFlush.flush();
                if ("run.completed".equals(event.kind()) || "run.failed".equals(event.kind())) {
                    break;
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            stream.cancel();
            throw new IOException("Pipeline preview stream was interrupted", interrupted);
        } catch (RuntimeException serializationFailure) {
            if (serializationOutput.ioFailure != null) {
                stream.cancel();
                throw serializationOutput.ioFailure;
            }
            throw serializationFailure;
        } catch (IOException disconnected) {
            stream.cancel();
            throw disconnected;
        }
    }

    private static final MessageCatalog MESSAGES = MessageCatalog.bundled();

    private static PipelinePreviewEvent localizeFailure(PipelinePreviewEvent event, Locale locale) {
        var payload = event.payload();
        if (!"run.failed".equals(event.kind())
                || !(payload.get("code") instanceof String code)
                || !(payload.get("params") instanceof Map<?, ?> rawParameters)) {
            return event;
        }
        Optional<Map<String, Object>> extracted = extractParameters(rawParameters);
        if (extracted.isEmpty()) {
            return event;
        }
        Map<String, Object> parameters = extracted.orElseThrow();
        if (MESSAGES.renderComplete(code, parameters).isEmpty()) {
            return event;
        }
        MessageCatalog.Rendered rendered = MESSAGES.render(code, parameters, locale);
        var localized = new LinkedHashMap<>(payload);
        localized.put("reason", rendered.message());
        if (rendered.solution() != null && !rendered.solution().isBlank()) {
            localized.put("solution", rendered.solution());
        }
        return new PipelinePreviewEvent(event.runId(), event.candidateHash(), event.seq(), event.kind(),
                event.at(), localized);
    }

    private static Optional<Map<String, Object>> extractParameters(Map<?, ?> rawParameters) {
        Map<String, Object> parameters = new LinkedHashMap<>();
        for (var entry : rawParameters.entrySet()) {
            if (!(entry.getKey() instanceof String name) || !isSafeScalar(entry.getValue())) {
                return Optional.empty();
            }
            parameters.put(name, entry.getValue());
        }
        return Optional.of(parameters);
    }

    private static boolean isSafeScalar(Object value) {
        return value instanceof String || value instanceof Number || value instanceof Boolean;
    }

    private static final class SerializationOutputStream extends OutputStream {
        private final OutputStream target;
        private IOException ioFailure;

        private SerializationOutputStream(OutputStream target) {
            this.target = target;
        }

        @Override
        public void write(int value) throws IOException {
            try {
                target.write(value);
            } catch (IOException failure) {
                ioFailure = failure;
                throw failure;
            }
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            try {
                target.write(bytes, offset, length);
            } catch (IOException failure) {
                ioFailure = failure;
                throw failure;
            }
        }

        @Override
        public void flush() throws IOException {
            try {
                target.flush();
            } catch (IOException failure) {
                ioFailure = failure;
                throw failure;
            }
        }

        @Override
        public void close() {
            // Serialization owns its generator; the servlet owns the response stream.
        }
    }
}
