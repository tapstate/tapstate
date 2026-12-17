package io.tapstate.control.restapi;

import io.tapstate.control.core.AnalyticsContext;
import io.tapstate.control.core.PipelineError;
import io.tapstate.control.core.PipelineInput;
import io.tapstate.control.core.PipelineLifecycleService;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.PipelineProjectionService;
import io.tapstate.control.core.PipelineStartService;
import io.tapstate.control.core.PipelineView;
import io.tapstate.control.core.StartCheckReport;
import io.tapstate.control.core.StartIntent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.DesiredState;
import java.util.Locale;
import java.util.Map;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * The Pipeline write verbs projected onto HTTP: a conditional structured replacement at
 * {@code PUT /api/pipelines/{id}} and lifecycle start / stop / pause / resume custom methods on a pipeline
 * instance ({@code POST /api/pipelines/{id}:start}). Each handler delegates to a control-core projection or
 * lifecycle service — it names the target pipeline and the authenticated caller, then calls the verb — and
 * carries no business logic of its own: request mapping, workspace validation, optimistic concurrency, the
 * state-machine check, and the audited writes live in those services.
 *
 * <p>The caller principal is read from Spring Security's current context, so the audited write records the
 * real caller rather than a placeholder.
 * There is deliberately no {@code rewind} verb: a re-dig is the explicit two-step stop then start, composed
 * by the caller.
 *
 * <p>Stop is the one verb here that refuses without a body. It is also the only one that can destroy
 * something a caller may have wanted: reading the absent answer as either yes or no would make the same
 * request mean two different outcomes to two callers, and only one of them finds out.
 *
 * <p>Start takes an optional body: the answers to the questions its start checks ask. A start that
 * answers anything carries {@code If-Match} with the content hash the answers were given against, and the
 * start checks a start would be asked can be read beforehand, without starting anything.
 */
@RestController
class PipelineController {

    private static final String QUOTED_HASH = "\"[0-9a-f]{64}\"";

    private final PipelineLifecycleService lifecycle;
    private final PipelineProjectionService pipelines;
    private final PipelineStartService starts;

    PipelineController(PipelineLifecycleService lifecycle, PipelineProjectionService pipelines,
            PipelineStartService starts) {
        this.lifecycle = lifecycle;
        this.pipelines = pipelines;
        this.starts = starts;
    }

    @Verb("pipeline.create")
    @PostMapping("/pipelines")
    ResponseEntity<PipelineView> create(@RequestBody PipelineInput input, jakarta.servlet.http.HttpServletRequest request) {
        PipelineView created = pipelines.create(AuthenticatedCaller.subject(), input,
                AnalyticsContext.of(AnalyticsRetryHeaders.read(request), CloudAnalyticsActor.resolve(request)));
        return ConditionalHttpHeaders.created(
                UriComponentsBuilder.fromPath("/api/pipelines/{id}")
                        .buildAndExpand(created.id()).encode().toUri(),
                created.contentHash(),
                created);
    }

    @Verb("pipeline.update")
    @PutMapping("/pipelines/{id}")
    ResponseEntity<PipelineView> replace(
            @PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_MATCH, required = false) String ifMatch,
            @RequestBody PipelineInput input) {
        PipelineView replaced = pipelines.replace(
                AuthenticatedCaller.subject(), id, expectedHash(id, ifMatch), input);
        return ConditionalHttpHeaders.ok(replaced.contentHash(), replaced);
    }

    @Verb("pipeline.start")
    @PostMapping("/pipelines/{id}:start")
    PipelineStartResponse start(@PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_MATCH, required = false) String ifMatch,
            @RequestBody(required = false) PipelineStartRequest request,
            jakarta.servlet.http.HttpServletRequest http) {
        return PipelineStartResponse.of(starts.start(AuthenticatedCaller.subject(), id,
                PipelineStartRequest.decisionsOf(request), ifMatch == null ? null : expectedHash(id, ifMatch),
                CloudAnalyticsActor.resolve(http)));
    }

    @Verb("pipeline.start-checks")
    @GetMapping("/pipelines/{id}/start-checks")
    StartCheckReport startChecks(@PathVariable("id") String id,
            @RequestParam(name = "intent", required = false) String intent) {
        return starts.checks(id, intentOf(intent));
    }

    /** The start a preview is asked about: a plain start unless the caller names the rerun. */
    private static StartIntent intentOf(String intent) {
        if (intent == null || intent.isBlank()) {
            return StartIntent.START;
        }
        try {
            return StartIntent.valueOf(intent.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException unknown) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "intent must be start or rerun"), null);
        }
    }

    @Verb("pipeline.stop")
    @PostMapping("/pipelines/{id}:stop")
    DesiredState stop(@PathVariable("id") String id,
            @RequestBody(required = false) PipelineStopRequest request) {
        return lifecycle.stop(
                AuthenticatedCaller.subject(), id, PipelineStopRequest.purgeStateOf(request, id));
    }

    @Verb("pipeline.pause")
    @PostMapping("/pipelines/{id}:pause")
    DesiredState pause(@PathVariable("id") String id) {
        return lifecycle.pause(AuthenticatedCaller.subject(), id);
    }

    @Verb("pipeline.resume")
    @PostMapping("/pipelines/{id}:resume")
    DesiredState resume(@PathVariable("id") String id) {
        return lifecycle.resume(AuthenticatedCaller.subject(), id);
    }

    private static String expectedHash(String id, String ifMatch) {
        if (ifMatch == null || !ifMatch.matches(QUOTED_HASH)) {
            throw new TapstateException(PipelineError.PRECONDITION_REQUIRED, Map.of("id", id), null);
        }
        return ifMatch.substring(1, ifMatch.length() - 1);
    }
}
