package io.tapstate.control.restapi;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.Scope;
import io.tapstate.core.common.TapstateException;
import io.tapstate.control.core.ConversationAccess;
import io.tapstate.control.core.ConversationHistory;
import io.tapstate.control.core.ConversationReview;
import io.tapstate.control.core.ConversationTurns;
import io.tapstate.control.core.ConversationWorker;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static io.tapstate.control.core.ControlOperations.*;
import static io.tapstate.control.core.ConversationState.*;

@RestController
final class PipelineConversationController {
    private static final String ROOT = "/pipelines/{id}/ai";
    private static final String LIST = ROOT + "/conversations";
    private static final String HEAD = LIST + "/{conversation}";
    private static final String TURN = HEAD + "/turns/{turn}";
    private static final String ATTEMPT = TURN + "/attempts/{attempt}";
    private static final String PROPOSAL = HEAD + "/proposals/{proposal}";

    private final ConversationRequests requests;

    PipelineConversationController(ConversationRequests requests) {
        this.requests = requests;
    }

    private static ResponseEntity<Object> result(int code, Object body) {
        return ResponseEntity.status(code).cacheControl(CacheControl.noStore()).body(body);
    }

    @Verb("ai-conversation.read")
    @GetMapping(ROOT + "/capabilities")
    ResponseEntity<Object> capabilities(@PathVariable("id") String id, HttpServletRequest request) {
        var a = requests.resolve(id, request);
        boolean enabled = a.map(ConversationAccess::available).orElse(false);
        return result(200, Map.of("persistentConversations", enabled, "protectedApply",
                enabled && AuthenticatedCaller.permits(Scope.WRITE), "scope", Map.of("pipelineId", id)));
    }

    @Verb("ai-conversation.read")
    @GetMapping(LIST)
    ResponseEntity<Object> list(@PathVariable("id") String id, HttpServletRequest request,
            @RequestParam(name="cursor", required=false) String cursor,
            @RequestParam(name="limit", defaultValue="20") int limit) {
        return result(200, new ConversationHistory(requests.access(id, request)).list(limit, cursor));
    }

    @Verb("ai-conversation.create")
    @PostMapping(LIST)
    ResponseEntity<Object> create(@PathVariable("id") String id, HttpServletRequest request,
            @RequestBody ConversationHistory.Create body) {
        var a = requests.access(id, request);
        return result(201, a.audit(AI_CONVERSATION_CREATE, () -> new ConversationHistory(a).create(body)));
    }

    @Verb("ai-conversation.read")
    @GetMapping(HEAD)
    ResponseEntity<Object> get(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation) {
        return result(200, new ConversationHistory(requests.access(id, request)).detail(conversation));
    }

    private static long version(String tag) {
        if (tag == null || !tag.matches("\"[1-9][0-9]{0,17}\"")) throw invalid();
        return Long.parseLong(tag.substring(1, tag.length() - 1));
    }

    record Rename(String title) {}

    @Verb("ai-conversation.rename")
    @PatchMapping(HEAD)
    ResponseEntity<Object> rename(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @RequestHeader(value = "If-Match", required = false) String tag,
            @RequestBody Rename body) {
        var a = requests.access(id, request);
        return result(200, a.audit(AI_CONVERSATION_RENAME, () ->
                new ConversationHistory(a).rename(conversation, version(tag), body.title())));
    }

    @Verb("ai-conversation.delete")
    @DeleteMapping(HEAD)
    ResponseEntity<Object> delete(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @RequestHeader(value = "If-Match", required = false) String tag) {
        var a = requests.access(id, request);
        return a.audit(AI_CONVERSATION_DELETE, () -> {
            new ConversationHistory(a).delete(conversation, version(tag));
            return result(204, null);
        });
    }

    @Verb("ai-conversation.read")
    @GetMapping(HEAD + "/messages")
    ResponseEntity<Object> messages(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation,
            @RequestParam(name="branch", required=false) String branch,
            @RequestParam(name="before", required=false) String before,
            @RequestParam(name="limit", defaultValue="20") int limit) {
        return result(200, new ConversationHistory(requests.access(id, request)).messages(conversation, branch, before, limit));
    }

    @Verb("ai-conversation.submit")
    @PostMapping(HEAD + "/turns")
    ResponseEntity<Object> submit(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @RequestBody ConversationTurns.Submit input) {
        var a = requests.access(id, request);
        var admission = a.audit(AI_CONVERSATION_SUBMIT, () -> new ConversationTurns(a).accept(conversation, input));
        return dispatch(a, admission, request);
    }

    private ResponseEntity<Object> dispatch(ConversationAccess a, ConversationTurns.Admission admission,
                                            HttpServletRequest request) {
        if (admission.dispatch()) {
            var worker = new ConversationWorker(a, admission.result());
            try {
                worker.launch(requests.generator(request));
            }
            catch (TapstateException ex) { worker.fail(ex.code()); }
        }
        return result("accepted".equals(admission.result().state()) ? 202 : 200, admission.result());
    }

    @Verb("ai-conversation.retry")
    @PostMapping(TURN + ":retry")
    ResponseEntity<Object> retry(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @PathVariable("turn") String turn,
            @RequestBody ConversationTurns.Action body) {
        var a = requests.access(id, request);
        return dispatch(a, a.audit(AI_CONVERSATION_RETRY,
                () -> new ConversationTurns(a).action(conversation, turn, body, true)), request);
    }

    @Verb("ai-conversation.stop")
    @PostMapping(TURN + ":stop")
    ResponseEntity<Object> stop(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @PathVariable("turn") String turn,
            @RequestBody ConversationTurns.Action body) {
        var a = requests.access(id, request);
        return result(200, a.audit(AI_CONVERSATION_STOP,
                () -> new ConversationTurns(a).action(conversation, turn, body, false)).result());
    }

    @Verb("ai-conversation.read")
    @GetMapping({TURN, ATTEMPT})
    ResponseEntity<Object> snapshot(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @PathVariable("turn") String turn,
            @PathVariable(name="attempt", required=false) String attempt,
            @RequestParam(name="cursor", required=false) String cursor) {
        var a = requests.access(id, request);
        return result(200, new ConversationHistory(a).snapshot(conversation, turn, attempt, cursor, null));
    }

    @Verb("ai-conversation.read")
    @GetMapping(value=ATTEMPT + "/events", produces=MediaType.TEXT_EVENT_STREAM_VALUE)
    ResponseEntity<StreamingResponseBody> events(@PathVariable("id") String id, HttpServletRequest request,
            HttpServletResponse response,
            @PathVariable("conversation") String conversation, @PathVariable("turn") String turn,
            @PathVariable("attempt") String attempt,
            @RequestHeader(name="Last-Event-ID", required=false) String after) {
        var access = requests.access(id, request);
        var stream = new EventStream(access, new ConversationHistory(access), conversation, turn, attempt);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore().noTransform())
                .contentType(MediaType.TEXT_EVENT_STREAM).body(stream.open(response, after));
    }

    private record EventStream(ConversationAccess access, ConversationHistory history,
                               String conversation, String turn, String attempt) {
        StreamingResponseBody open(HttpServletResponse response, String after) {
            // Resolve the first page before returning a streaming response so request errors retain their status.
            var first = history.delivery(conversation, turn, attempt, after);
            return output -> {
                try {
                    stream(output, response, first, after);
                } catch (TapstateException failure) {
                    // A revoked stream cannot append an HTTP error body after the first flush.
                    if (!response.isCommitted() || (failure.code() != ControlError.UNAUTHENTICATED
                            && failure.code() != ControlError.AI_CONVERSATION_NOT_FOUND)) throw failure;
                }
            };
        }

        private void stream(OutputStream output, HttpServletResponse response, ConversationHistory.Batch batch,
                            String position) throws IOException {
            long end = System.nanoTime() + 20_000_000_000L;
            int delay = 100;
            while (true) {
                batch.requireActive().run();
                var frames = batch.frames();
                for (var part : frames.parts()) {
                    position = history.eventId(turn, attempt, ((Number)part.get("partSeq")).longValue());
                    output.write(("id: " + position + "\ndata: " + access.encode(part) + "\n\n")
                            .getBytes(StandardCharsets.UTF_8));
                }
                output.flush();
                response.flushBuffer();
                if (System.nanoTime() >= end) return;
                if (frames.nextCursor() == null) {
                    if (!waitForMore(frames.state(), delay)) return;
                    delay = frames.parts().isEmpty() ? Math.min(delay * 2, 1500) : 100;
                }
                batch = history.delivery(conversation, turn, attempt, position);
            }
        }

        private static boolean waitForMore(String state, int delay) {
            if (!"running".equals(state) && !"accepted".equals(state)) return false;
            try {
                Thread.sleep(delay);
                return true;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    @Verb("ai-conversation.review")
    @PostMapping(PROPOSAL + ":review")
    ResponseEntity<Object> review(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @PathVariable("proposal") String proposal,
            @RequestBody ConversationReview.Review body) {
        return result(200, new ConversationReview(requests.access(id, request)).review(conversation, proposal, body));
    }

    @Verb("ai-conversation.reject")
    @PostMapping(PROPOSAL + ":reject")
    ResponseEntity<Object> reject(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @PathVariable("proposal") String proposal,
            @RequestBody ConversationReview.Reject body) {
        var a = requests.access(id, request);
        return a.audit(AI_CONVERSATION_REJECT, () -> {
            new ConversationReview(a).reject(conversation, proposal, body);
            return result(204, null);
        });
    }

    @Verb("ai-conversation.read")
    @GetMapping(HEAD + "/actions/{action}")
    ResponseEntity<Object> receipt(@PathVariable("id") String id, HttpServletRequest request,
            @PathVariable("conversation") String conversation, @PathVariable("action") String action) {
        return result(200, new ConversationReview(requests.access(id, request)).receipt(conversation, action));
    }
}
