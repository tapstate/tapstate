package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.LifecycleMachine;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.dsl.NestTopologyRules;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.IoError;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * The pipeline lifecycle write side: the four user verbs start / stop / pause / resume, each turning an
 * intent into a desired-state write. A verb reads the pipeline's current state, validates the transition
 * against the four-verb state machine, applies a minimal revision-compatibility check, and persists the
 * resulting desired intent — the whole write gated by the audit gate so an audited verb that cannot be
 * recorded does not run. The converge side (a separate concern) later reconciles actual state toward this.
 *
 * <p>Current state comes from the pipeline's last desired intent: a pipeline with no desired doc is
 * {@link PipelineState#NEW}, and each verb advances the intent. This lets the four verbs be issued before
 * the converge side writes any actual state. Natural completion is read from its actual checkpoint,
 * while a new start accepted at that checkpoint remains a pending RUNNING intent.
 *
 * <p>A pipeline's revision is the content hash of its applied artifact's canonical form. The minimal
 * check is that a run verb (start / resume) runs at the latest applied revision: start always adopts the
 * latest, so it is compatible by construction; resume continues at the revision it was paused against, so
 * a re-apply in the meantime makes it {@code incompatible-revision}. Per-field revision rules are not
 * decided here. There is no rewind verb — a re-dig is stop then start composed by the caller, and the
 * stop half of that composition is the one that clears what the pipeline has, which is why {@link #stop}
 * takes the answer rather than assuming one.
 */
public final class PipelineLifecycleService {

    /** The audited control operation each verb is recorded under. */
    private static final Map<LifecycleVerb, Operation> OPERATIONS = Map.of(
            LifecycleVerb.START, ControlOperations.PIPELINE_START,
            LifecycleVerb.STOP, ControlOperations.PIPELINE_STOP,
            LifecycleVerb.PAUSE, ControlOperations.PIPELINE_PAUSE,
            LifecycleVerb.RESUME, ControlOperations.PIPELINE_RESUME);

    private final ArtifactQueryService artifacts;
    private final DesiredStore desired;
    private final AuditGate auditGate;
    /** Read-only actual state: its epoch stamps one-shot starts, and completion permits a new start. */
    private final Function<String, Optional<CheckpointDoc>> actualCheckpoint;

    public PipelineLifecycleService(
            ArtifactQueryService artifacts, DesiredStore desired, AuditGate auditGate,
            Function<String, Optional<CheckpointDoc>> actualCheckpoint) {
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.desired = Objects.requireNonNull(desired, "desired");
        this.auditGate = Objects.requireNonNull(auditGate, "auditGate");
        this.actualCheckpoint = Objects.requireNonNull(actualCheckpoint, "actualCheckpoint");
    }

    /** Starts the pipeline (from NEW / STOPPED / COMPLETED), running it at the latest applied revision. */
    public DesiredState start(String principal, String pipelineId) {
        return apply(principal, pipelineId, LifecycleVerb.START, false, null, null);
    }

    /**
     * Starts the pipeline at the definition its start checks were evaluated against. Refused with
     * {@code pipeline.version-conflict} when the stored definition is no longer {@code expectedContentHash},
     * however recently it moved: a start runs a definition somebody checked, or does not run. {@code detail}
     * goes on the start's audit record -- what the start checks found and what the person answered.
     */
    public DesiredState start(
            String principal, String pipelineId, String expectedContentHash, Map<String, Object> detail) {
        Objects.requireNonNull(expectedContentHash, "expectedContentHash");
        return apply(principal, pipelineId, LifecycleVerb.START, false, expectedContentHash, detail);
    }

    DesiredState start(String principal, String pipelineId, String expectedContentHash,
            Map<String, Object> detail, Startable checked, StartPlan plan) {
        return start(principal, pipelineId, expectedContentHash, detail, checked, plan, null);
    }

    DesiredState start(String principal, String pipelineId, String expectedContentHash,
            Map<String, Object> detail, Startable checked, StartPlan plan, String analyticsActorId) {
        Objects.requireNonNull(expectedContentHash, "expectedContentHash");
        return apply(principal, pipelineId, LifecycleVerb.START, false, expectedContentHash, detail,
                checked.intent().scope().isPresent() ? checked : null, plan, analyticsActorId);
    }

    /**
     * What every start is checked for before anything else is asked of it: the pipeline is applied, it
     * is runnable, and its state lets it start. Answers with what the start would run and what the
     * pipeline last intended, for the start checks to be evaluated against.
     */
    public Startable startable(String pipelineId) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        var captured = desired.startEntry(pipelineId);
        if (captured.isPresent()) {
            var entry = captured.orElseThrow();
            var artifact = new StoredResource(entry.pipeline(), CanonicalHash.of(entry.pipeline()));
            requireRunnable(pipelineId, entry.pipeline());
            LifecycleMachine.transition(currentState(entry.intent().desired(), entry.checkpoint()), LifecycleVerb.START);
            return new Startable(artifact, entry.pipeline(), entry.intent(), entry.checkpoint());
        }
        StoredResource latestArtifact = requireRunnable(pipelineId);
        var intent = desired.readForStart(pipelineId);
        var checkpoint = actualCheckpoint.apply(pipelineId);
        LifecycleMachine.transition(currentState(intent.desired(), checkpoint), LifecycleVerb.START);
        return new Startable(latestArtifact, (PipelineResource) latestArtifact.resource(), intent, checkpoint);
    }

    /**
     * What a pipeline is, for the purpose of predicting its next start, whatever state it is in now: the
     * applied definition and the last intent. A rerun is asked about while the pipeline still runs, so
     * no transition is checked here.
     */
    public Startable rerunnable(String pipelineId) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        StoredResource latestArtifact = requireRunnable(pipelineId);
        return new Startable(latestArtifact, (PipelineResource) latestArtifact.resource(), desired.read(pipelineId));
    }

    /**
     * A pipeline as a start would find it.
     *
     * @param artifact the applied definition with its content hash
     * @param pipeline the same definition as a model
     * @param prior    the pipeline's last desired intent, empty for one never started
     */
    public record Startable(StoredResource artifact, PipelineResource pipeline, DesiredStore.StartIntent intent,
            Optional<CheckpointDoc> checkpoint) {
        public Startable(StoredResource artifact, PipelineResource pipeline, Optional<DesiredState> prior) {
            this(artifact, pipeline, new DesiredStore.StartIntent(prior, Optional.empty(), 0), Optional.empty());
        }
        public Optional<DesiredState> prior() { return intent.desired(); }
    }

    /**
     * Stops the pipeline, or explicitly clears an already stopped pipeline. {@code purgeState} says whether stopping also clears
     * what this pipeline has accumulated — its resume position and its operators' state — and it is a
     * parameter rather than a policy because the two answers are not variations of one act: keeping
     * leaves a pipeline that carries on where it left off, clearing leaves one whose next run reads its
     * whole source again. The surface that takes the verb refuses a stop that did not state it.
     */
    public DesiredState stop(String principal, String pipelineId, boolean purgeState) {
        return apply(principal, pipelineId, LifecycleVerb.STOP, purgeState, null, null);
    }

    /** Pauses the running pipeline, retaining the revision it was running at. */
    public DesiredState pause(String principal, String pipelineId) {
        return apply(principal, pipelineId, LifecycleVerb.PAUSE, false, null, null);
    }

    /**
     * Resumes the paused pipeline. When its paused revision is still the latest applied one it carries on
     * as it was. When the definition was edited while it was paused, and everything that changed is safe
     * to build the run again against, it carries on from its recorded position with the run assembled
     * afresh; anything else is still {@code incompatible-revision}.
     */
    public DesiredState resume(String principal, String pipelineId) {
        return apply(principal, pipelineId, LifecycleVerb.RESUME, false, null, null);
    }

    /** The applied pipeline, refused when it is unknown or is a draft that cannot run yet. */
    private StoredResource requireRunnable(String pipelineId) {
        StoredResource latestArtifact = requireApplied(pipelineId);
        requireRunnable(pipelineId, (PipelineResource) latestArtifact.resource());
        return latestArtifact;
    }

    private void requireRunnable(String pipelineId, PipelineResource pipeline) {
        if (pipeline.sources().isEmpty() || pipeline.view() == null && pipeline.serve() == null) {
            throw new TapstateException(
                    LifecycleError.PIPELINE_NOT_RUNNABLE, Map.of("pipeline", pipelineId), null);
        }
        if (pipeline.transforms() == null) return;
        var uses = new java.util.LinkedHashSet<String>();
        for (var step : pipeline.transforms()) {
            if (step instanceof Step.Inline inline) NestTopologyRules.requireSupportedMode(inline.body());
            else if (step instanceof Step.Use use) uses.add(use.use());
        }
        if (!uses.isEmpty()) {
            for (var stored : artifacts.resourceInventory("transform", uses).resources()) {
                if (stored.resource() instanceof TransformResource transform)
                    NestTopologyRules.requireSupportedMode(transform.body());
            }
        }
    }

    private StoredResource requireApplied(String pipelineId) {
        return artifacts.getResource(pipelineId)
                .filter(stored -> stored.resource() instanceof PipelineResource)
                .orElseThrow(() -> new TapstateException(
                        LifecycleError.UNKNOWN_PIPELINE, Map.of("pipeline", pipelineId), null));
    }

    private static PipelineState currentState(Optional<DesiredState> prior, Optional<CheckpointDoc> actual) {
        return prior.map(intent -> intent.targetStateAt(actual.orElse(null))).orElse(PipelineState.NEW);
    }

    private DesiredState apply(String principal, String pipelineId, LifecycleVerb verb, boolean purgeState,
            String expectedContentHash, Map<String, Object> detail) {
        return apply(principal, pipelineId, verb, purgeState, expectedContentHash, detail, null, null, null);
    }

    private DesiredState apply(String principal, String pipelineId, LifecycleVerb verb, boolean purgeState,
            String expectedContentHash, Map<String, Object> detail, Startable checked, StartPlan plan,
            String analyticsActorId) {
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(pipelineId, "pipelineId");

        StoredResource latestArtifact;
        if (checked != null && (expectedContentHash == null || expectedContentHash.equals(checked.artifact().contentHash()))) {
            latestArtifact = checked.artifact();
        } else {
            latestArtifact = isRunVerb(verb) ? requireRunnable(pipelineId) : requireApplied(pipelineId);
        }
        String latest = latestArtifact.contentHash();
        if (expectedContentHash != null && !expectedContentHash.equals(latest)) {
            throw new TapstateException(PipelineError.VERSION_CONFLICT, Map.of("id", pipelineId), null);
        }

        // Start answers can write a new definition after slow target probes. Do not combine the
        // new artifact with the prior intent or checkpoint captured before those probes.
        var currentStart = checked != null && !latest.equals(checked.artifact().contentHash())
                ? new Startable(latestArtifact, (PipelineResource) latestArtifact.resource(),
                        desired.readForStart(pipelineId), actualCheckpoint.apply(pipelineId))
                : checked;
        var observed = readIntent(pipelineId, verb, purgeState, currentStart);
        DesiredState next = nextIntent(pipelineId, verb, purgeState, latestArtifact, observed);
        return auditGate.dispatch(OPERATIONS.get(verb),
                new AuditContext(principal, pipelineId, expectedContentHash, detail),
                () -> saveIntent(next, verb, expectedContentHash, currentStart, plan, observed, analyticsActorId));
    }

    private record ObservedIntent(Optional<DesiredState> prior, Optional<CheckpointDoc> checkpoint,
            DesiredStore.StartIntent retained, DesiredStore.ClearingStopIntent clearing, boolean retryingClear,
            boolean cleared) { }

    private ObservedIntent readIntent(String pipelineId, LifecycleVerb verb, boolean purgeState, Startable checked) {
        if (checked != null) {
            return new ObservedIntent(checked.prior(), checked.checkpoint(), null, null, false,
                    checked.intent().cleared());
        }
        if (verb == LifecycleVerb.STOP && purgeState) {
            var clearing = desired.readForClearingStop(pipelineId);
            var prior = clearing.original().desired();
            boolean retryingClear = clearing.prepared()
                    && prior.filter(value -> value.targetState() == PipelineState.STOPPED && value.purgeState()).isPresent();
            var checkpoint = retryingClear ? Optional.<CheckpointDoc>empty() : actualCheckpoint.apply(pipelineId);
            return new ObservedIntent(prior, checkpoint, null, clearing, retryingClear, false);
        }
        if (verb == LifecycleVerb.PAUSE || verb == LifecycleVerb.RESUME || verb == LifecycleVerb.STOP) {
            var retained = desired.readForRetainedTransition(pipelineId);
            return new ObservedIntent(retained.desired(), actualCheckpoint.apply(pipelineId), retained, null, false, false);
        }
        if (verb == LifecycleVerb.START) {
            var start = desired.readForStart(pipelineId);
            return new ObservedIntent(start.desired(), actualCheckpoint.apply(pipelineId), null, null, false,
                    start.cleared());
        }
        return new ObservedIntent(desired.read(pipelineId), actualCheckpoint.apply(pipelineId), null, null, false, false);
    }

    private DesiredState nextIntent(String pipelineId, LifecycleVerb verb, boolean purgeState,
            StoredResource latestArtifact, ObservedIntent observed) {
        var prior = observed.prior();
        PipelineState current = currentState(prior, observed.checkpoint());
        // Clearing retained state is meaningful after a keeping stop. A repeated keeping stop remains
        // illegal, including while a clearing operation is pending, so it cannot withdraw that decision.
        boolean clearingStop = verb == LifecycleVerb.STOP && purgeState;
        boolean clearStopped = clearingStop && current == PipelineState.STOPPED;
        PipelineState target = clearStopped ? PipelineState.STOPPED : LifecycleMachine.transition(current, verb);

        RunRevision run = resolveRunRevision(pipelineId, verb, latestArtifact, observed, clearStopped);

        // A start written while a stop is still the pipeline's intent is not two things happening in
        // turn. There is one slot for the intent and the converge side samples it rather than
        // consuming a queue, so a stop overwritten this quickly is never read by anything: without
        // this, neither half happens, the pipeline carries on untouched, and every face reports
        // success. Said as one instruction instead -- run, having first torn down what runs now --
        // stamped with where the actual state stands, which is what makes it an instruction carried
        // out once instead of a wish held true.
        //
        // The stop's own answer about clearing rides along. That answer is the one thing only the
        // user can give, and losing it is the difference between reading the whole source again --
        // which is what was asked for -- and quietly carrying on as if nothing had been said. It is
        // not the clearing leaking forward: it is spent by the very instruction that supersedes the
        // stop, and whatever is written after that one carries none.
        boolean rebuildAfterStop = verb == LifecycleVerb.START
                && prior.map(DesiredState::targetState).orElse(null) == PipelineState.STOPPED;
        boolean rebuildAfterClearedEdit = rebuildAfterStop && observed.cleared()
                && !prior.map(DesiredState::revision).orElse(run.revision()).equals(run.revision());
        boolean clears = purgeState
                || (rebuildAfterStop && prior.map(DesiredState::purgeState).orElse(false))
                || rebuildAfterClearedEdit;
        boolean startAfterCompletion = verb == LifecycleVerb.START && current == PipelineState.COMPLETED;
        Long stampedAt = rebuildAfterStop || startAfterCompletion
                ? observed.checkpoint().map(CheckpointDoc::epoch).orElse(null) : null;
        String assemblyRevision = rebuildAfterStop && clears && !rebuildAfterClearedEdit
                ? prior.map(DesiredState::assemblyRevision).orElse(null) : run.assemblyRevision();

        return new DesiredState(pipelineId, target, run.revision(), clears, assemblyRevision,
                run.reassemble() || rebuildAfterStop || startAfterCompletion, stampedAt);
    }

    private RunRevision resolveRunRevision(String pipelineId, LifecycleVerb verb, StoredResource latestArtifact,
            ObservedIntent observed, boolean clearStopped) {
        var prior = observed.prior();
        String latest = latestArtifact.contentHash();
        String priorRevision = prior.map(DesiredState::revision).orElse(latest);
        // A new clearing stop uses the published definition to replace a prepared generation or to
        // handle an edit since the run began. A retry keeps the already accepted definition.
        var clearing = observed.clearing();
        boolean adoptsLatest = verb == LifecycleVerb.START || (clearing != null && !observed.retryingClear()
                && (clearStopped || clearing.prepared() || !priorRevision.equals(latest)));

        // What the latest artifact would be assembled from, alongside what it hashes to. Both are taken off
        // the same canonical structure, so a field that moves one moves the other and the two cannot drift
        // into disagreeing about what changed.
        String latestAssembly = adoptsLatest
                ? io.tapstate.core.model.canonical.AssemblyIdentity.of(latestArtifact.resource())
                : artifacts.assemblyIdentityOf(pipelineId).orElse(null);

        String runRevision = adoptsLatest ? latest : priorRevision;

        // A resume over an edit made while the pipeline was paused. The refusal is right whenever carrying
        // on would run the pipeline as it was against a definition that has moved; it is wrong only when
        // everything that moved is re-read by building the run again, and then the answer is to build it
        // again rather than to refuse -- the author asked to carry on from the position, and re-reading the
        // whole source is not that.
        boolean reassemble = verb == LifecycleVerb.RESUME
                && !runRevision.equals(latest)
                && latestAssembly != null
                && latestAssembly.equals(prior.map(DesiredState::assemblyRevision).orElse(null));

        if (isRunVerb(verb) && !runRevision.equals(latest) && !reassemble) {
            throw new TapstateException(
                    LifecycleError.INCOMPATIBLE_REVISION, Map.of("requested", runRevision, "latest", latest), null);
        }
        if (verb == LifecycleVerb.RESUME && observed.retained() != null
                && observed.checkpoint().filter(value -> StateJson.parse(value.stateJson()) == PipelineState.PAUSED).isPresent()) {
            reassemble |= desired.reassemblePausedSourceRoutes((PipelineResource) latestArtifact.resource(), observed.retained());
        }
        // Having decided to re-assemble, the intent runs at the definition it will be built from.
        String revision = reassemble ? latest : runRevision;

        // The assembly this intent describes follows the revision it runs at: a run verb adopts what it is
        // about to be built from, and the others carry forward what the pipeline is already running, so a
        // pause does not quietly re-point a paused pipeline at an edit made after it.
        //
        // An intent that recorded no assembly carries forward nothing rather than adopting the latest.
        // Adopting it would be a claim about a run this process never saw start: the pipeline is running
        // whatever it was built from, the stored definition may have moved since -- not every edit to a
        // running pipeline is refused, only one that moves a buffering switch -- and writing the current
        // artifact's assembly here would state that the run matches a definition nobody checked it
        // against. The next resume would then find the two equal and rebuild over a change that is not
        // safe to rebuild over. Unknown stays unknown, which costs a refusal that a start clears.
        String runAssembly = adoptsLatest || reassemble
                ? latestAssembly
                : prior.map(DesiredState::assemblyRevision).orElse(null);
        return new RunRevision(revision, runAssembly, reassemble);
    }

    private static boolean isRunVerb(LifecycleVerb verb) {
        return verb == LifecycleVerb.START || verb == LifecycleVerb.RESUME;
    }

    private record RunRevision(String revision, String assemblyRevision, boolean reassemble) { }

    private DesiredState saveIntent(DesiredState next, LifecycleVerb verb, String expectedContentHash, Startable checked, StartPlan plan,
            ObservedIntent observed, String analyticsActorId) {
        var rawPreparation = checked == null || plan == null
                ? Optional.<DesiredStore.StartPreparation>empty() : plan.preparation().get();
        var preparation = analyticsActorId == null ? rawPreparation
                : rawPreparation.map(value -> value.withAnalyticsActorId(analyticsActorId));
        if (!next.purgeState() && checked != null && preparation.isPresent()) {
            try {
                if (desired.commitRetainedStart(next, checked.intent(), preparation.orElseThrow())) {
                    return next;
                }
            } catch (TapstateException refused) {
                if (!observed.cleared() || !isRetainedSourceChangeRefusal(refused)) {
                    throw refused;
                }
                next = new DesiredState(next.pipelineId(), next.targetState(), next.revision(), true,
                        next.assemblyRevision(), true, next.rebuiltAtStateEpoch());
                preparation = Optional.empty();
            }
        }
        // Asked again at the last moment for a start held to a definition: the definition could
        // have been replaced while the intent was being worked out, and a start that went ahead
        // over that would run a definition nobody checked.
        if (expectedContentHash != null && (checked == null || !desired.defersStart(next, checked.intent(), preparation))
                && artifacts.getResource(next.pipelineId())
                .map(StoredResource::contentHash).filter(expectedContentHash::equals).isEmpty()) {
            throw new TapstateException(PipelineError.VERSION_CONFLICT, Map.of("id", next.pipelineId()), null);
        }
        boolean stoppedAfterFailure = verb == LifecycleVerb.STOP
                && observed.checkpoint().filter(checkpoint -> StateJson.parse(checkpoint.stateJson()) == PipelineState.FAILED
                        && observed.prior().filter(intent -> !intent.rebuildOwedAt(checkpoint)).isPresent()).isPresent();
        if (observed.clearing() != null && desired.commitClearingStop(next, observed.clearing(), stoppedAfterFailure)) {
            return next;
        }
        if (observed.retained() != null && desired.commitRetainedTransition(next, observed.retained(), stoppedAfterFailure)) {
            return next;
        }
        if (checked == null) {
            if (verb == LifecycleVerb.START) desired.saveExplicitStart(next, analyticsActorId);
            else desired.save(next);
        } else {
            desired.saveStart(next, checked.intent(), preparation, analyticsActorId);
        }
        return next;
    }

    private static boolean isRetainedSourceChangeRefusal(TapstateException refused) {
        return refused.code() == IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED
                || refused.code() == IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN;
    }
}
