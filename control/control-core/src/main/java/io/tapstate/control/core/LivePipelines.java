package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StateStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Whether a pipeline is at rest, and what that permits to be changed underneath it.
 *
 * <p>One reading, shared by every guard that asks the question. A guard that judged "still stopped"
 * differently from another would pass exactly the pipelines the other exists to catch, and the two
 * would only ever disagree in the states nobody checks by hand.
 *
 * <p>Both halves of the lifecycle are read, because either alone lets a live pipeline through: the
 * desired state alone passes one whose stop has been requested but not yet reached, which is still
 * executing; the actual state alone passes one whose start has been requested but not yet reached,
 * which the next convergence would raise onto whatever was changed underneath it.
 */
public final class LivePipelines {

    /** Actual states a pipeline is at rest in; any other means it is still executing. */
    private static final Set<PipelineState> RESTING = Set.of(
            PipelineState.NEW, PipelineState.STOPPED, PipelineState.COMPLETED, PipelineState.FAILED);

    /** Desired states that will drive a pipeline back up, whatever it is doing right now. */
    private static final Set<PipelineState> HEADED_UP = Set.of(
            PipelineState.RUNNING, PipelineState.PAUSED);

    private final DesiredStore desired;
    private final StateStore state;

    public LivePipelines(DesiredStore desired, StateStore state) {
        this.desired = Objects.requireNonNull(desired, "desired");
        this.state = Objects.requireNonNull(state, "state");
    }

    /** Whether the pipeline is at rest right now: not executing, and not headed back up. */
    public boolean isAtRest(String pipelineId) {
        return isAtRest(state.read(pipelineId).orElse(null), desired.read(pipelineId).orElse(null));
    }

    /** A completion consumes an old run intent, while an accepted new start remains live. */
    public static boolean isAtRest(CheckpointDoc actual, DesiredState intent) {
        PipelineState current = actual == null ? PipelineState.NEW : StateJson.parse(actual.stateJson());
        PipelineState target = intent == null ? PipelineState.NEW : intent.targetStateAt(actual);
        return isAtRest(current, target);
    }

    /** Conservative state-only reading: without epochs, a RUNNING intent cannot be known to be consumed. */
    public static boolean isAtRest(PipelineState actual, PipelineState intent) {
        return RESTING.contains(actual) && !HEADED_UP.contains(intent);
    }

    /**
     * Whether changing how this pipeline is assembled would take effect with nothing reporting the gap.
     *
     * <p>Not the same question as {@link #isAtRest}, and the two disagree on exactly one state. At rest
     * means "not executing"; this asks "could an edit land silently", and the answer turns on whether
     * the pipeline has a way back up that re-reads the definition.
     *
     * <ul>
     *   <li><strong>Running</strong> -- yes. It can go on indefinitely producing data from the assembly
     *       it already holds, and no verb along the way compares that against what is stored.</li>
     *   <li><strong>Paused</strong> -- no. Its only two exits both re-check: a resume is refused while
     *       the revision it paused against is no longer the latest, and a stop followed by a start
     *       assembles the run afresh. Neither can carry on against a definition it never read.</li>
     *   <li><strong>At rest</strong> -- no. There is no run to disagree with.</li>
     * </ul>
     *
     * <p>Paused is read off the <em>intent</em>, not the checkpoint. A pipeline sitting at paused whose
     * resume has already been asked for is on its way back up, and reading the checkpoint alone would
     * wave through the one pipeline that is about to raise a held job onto the change.
     */
    public boolean changeWouldGoUnreported(String pipelineId) {
        return changeWouldGoUnreported(pipelineId, pipelineId);
    }

    private boolean changeWouldGoUnreported(String pipelineId, String artifactId) {
        CheckpointDoc actual = state.readForArtifactChange(pipelineId, artifactId).orElse(null);
        DesiredState intent = desired.read(pipelineId).orElse(null);
        return !isAtRest(actual, intent) && (intent == null || intent.targetState() != PipelineState.PAUSED);
    }

    /** What the pipeline is doing. A pipeline with no checkpoint has never run. */
    public PipelineState actualStateOf(String pipelineId) {
        return state.read(pipelineId)
                .map(checkpoint -> StateJson.parse(checkpoint.stateJson()))
                .orElse(PipelineState.NEW);
    }

    /** Where the pipeline has been asked to be. A pipeline with no intent has been asked for nothing. */
    public PipelineState intentOf(String pipelineId) {
        return desired.read(pipelineId).map(DesiredState::targetState).orElse(PipelineState.NEW);
    }

    /**
     * Refuses a change to a pipeline's own srs switches while that pipeline is still up.
     *
     * <p>The peer of {@link #refuseBufferingChangeWhileLive}, for the half of the same decision that
     * moved onto the pipeline. The reasoning is the reasoning there -- the switch decides how a run is
     * assembled, a run is assembled once at start, so an edit under a live pipeline changes nothing now
     * and everything at the next start, with nothing to report the disagreement in between. What is new
     * is that guarding only the source side would now leave the whole thing open: the switch the capture
     * path actually reads is this one.
     *
     * <p>Only a switch that was already recorded and now differs counts. A reference gaining its first
     * recorded value is materialization, not an edit -- it is how the value got there at all -- and a
     * reference the pipeline did not have before is a new source, which start-time assembly picks up
     * anyway.
     */
    public void refuseBufferingChangeWhileLive(PipelineResource stored, PipelineResource replacement) {
        Objects.requireNonNull(replacement, "replacement");
        if (stored == null) return;
        boolean nodeConfigsChanged = !nodeConfigs(stored).equals(nodeConfigs(replacement));
        Map<String, Boolean> before = recordedSwitches(stored);
        List<String> moved = new ArrayList<>();
        for (Map.Entry<String, Boolean> after : recordedSwitches(replacement).entrySet()) {
            Boolean was = before.get(after.getKey());
            if (was != null && !was.equals(after.getValue())) {
                moved.add(after.getKey());
            }
        }
        if (nodeConfigsChanged && changeWouldGoUnreported(replacement.id())) {
            String id = replacement.id();
            throw new TapstateException(ArtifactError.PIPELINE_NOT_STOPPED,
                    Map.of("id", id, "actual", actualStateOf(id).name(), "desired", intentOf(id).name()), null);
        }
        if (!moved.isEmpty() && !routeIsQuiescent(replacement.id(), replacement.id())) {
            Collections.sort(moved);
            throw new TapstateException(
                    SourceError.SRS_CHANGE_WHILE_RUNNING,
                    Map.of("id", replacement.sourceReference(moved.get(0)).id(), "pipelines", List.of(replacement.id())),
                    null);
        }
    }

    private boolean routeIsQuiescent(String pipeline, String artifactId) {
        var actual = state.readForArtifactChange(pipeline, artifactId).orElse(null);
        var intent = desired.read(pipeline).orElse(null);
        var current = actual == null ? PipelineState.NEW : StateJson.parse(actual.stateJson());
        var target = intent == null ? PipelineState.NEW : intent.targetStateAt(actual);
        return current == PipelineState.PAUSED ? target == PipelineState.PAUSED
                : isAtRest(current, target);
    }

    private static Map<String, Map<String, Object>> nodeConfigs(PipelineResource pipeline) {
        Map<String, Map<String, Object>> configs = new LinkedHashMap<>();
        for (SourceRef ref : pipeline.sources()) {
            if (!ref.nodeConfig().isEmpty()) {
                configs.put(ref.binding(), ref.nodeConfig());
            }
        }
        return configs;
    }

    /** The switches this pipeline has recorded for each input binding. */
    private static Map<String, Boolean> recordedSwitches(PipelineResource pipeline) {
        Map<String, Boolean> switches = new LinkedHashMap<>();
        for (SourceRef ref : pipeline.sources()) {
            if (ref instanceof SourceRef.Spec spec) {
                switches.put(spec.binding(), spec.srs());
            }
        }
        return switches;
    }

    /**
     * Refuses a change to whether a source buffers through the shared replay store while a pipeline
     * reading it is still up.
     *
     * <p>The flag decides how a run is assembled, and a run is assembled once, when it starts. Changing
     * it under a live pipeline therefore changes nothing now and everything at the next start -- the
     * artifact and the run that is executing disagree from that moment on, and nothing reports it. The
     * refusal is what turns that into something the author is told about while they can still act on it.
     *
     * <p><strong>Paused is let through, and it is the one state where that is not a hole.</strong>
     * Pausing suspends the engine and nothing else -- the capture keeps reading, the source connection
     * stays held -- so a paused pipeline is emphatically not at rest. What decides this guard is not
     * that, though: it is whether the change could take effect unreported, and a paused pipeline has no
     * way back up that fails to re-read the definition. A resume is refused while the revision it paused
     * against is no longer the latest; a stop and a start assemble the run afresh.
     *
     * <p>This paragraph used to say the opposite, and gave "nothing reports it" as the reason. That
     * reason is false here: something does report it, by name, at the moment it would matter. Refusing
     * on top of that left an author wanting to edit a paused pipeline and carry on from its position
     * with no route at all -- the edit refused, the resume refused, and re-reading the whole source the
     * only way out.
     *
     * <p>Only pipelines are considered, and only ones that reference this source. A source nothing reads
     * has nothing to disturb, and a change from a source that did not previously exist is not a change.
     */
    public void refuseBufferingChangeWhileLive(
            SourceResource stored, SourceResource replacement, List<Resource> allStored) {
        refuseBufferingChangeWhileLive(stored, replacement, allStored, List.of());
    }

    /**
     * The source-side refusal with the pipeline rows whose bodies could not be reconstructed. Their
     * references are unknowable, so a live one fails closed rather than being treated as a non-reader.
     */
    void refuseBufferingChangeWhileLive(
            SourceResource stored,
            SourceResource replacement,
            List<Resource> allStored,
            List<String> unreadablePipelineIds) {
        Objects.requireNonNull(replacement, "replacement");
        Objects.requireNonNull(allStored, "allStored");
        Objects.requireNonNull(unreadablePipelineIds, "unreadablePipelineIds");
        if (stored == null || !stored.srsEnabled() || replacement.srsEnabled()) {
            return;
        }
        Set<String> pipelines = allStored.stream()
                .filter(PipelineResource.class::isInstance)
                .map(PipelineResource.class::cast)
                .filter(pipeline -> (pipeline.settings() == null
                        || pipeline.settings().readMode() != io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY
                        || pipeline.replicaSnapshotOnly(name -> allStored.stream().filter(r -> r.id().equals(name)).findFirst().orElse(null)))
                        && pipeline.sources().stream().anyMatch(ref -> ref.id().equals(stored.id())
                        && (!(ref instanceof SourceRef.Spec spec) || !Boolean.FALSE.equals(spec.srs()))))
                .map(Resource::id)
                .collect(Collectors.toSet());
        List<String> live = ReferenceGraph.of(allStored).referencedBy(stored.id()).stream()
                .map(ReferenceGraph.Edge::id)
                .filter(pipelines::contains)
                .filter(pipeline -> !routeIsQuiescent(pipeline, replacement.id()))
                .filter(pipeline -> state.mayReadSharedSource(pipeline, replacement.id()))
                .sorted()
                .toList();
        if (!live.isEmpty()) {
            throw new TapstateException(
                    SourceError.SRS_CHANGE_WHILE_RUNNING,
                    Map.of("id", stored.id(), "pipelines", live),
                    null);
        }
        List<String> unreadableLive = unreadablePipelineIds.stream()
                .distinct()
                .filter(pipeline -> !routeIsQuiescent(pipeline, replacement.id()))
                .sorted()
                .toList();
        if (!unreadableLive.isEmpty()) {
            throw new TapstateException(
                    IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", unreadableLive.getFirst(), "field", "body"),
                    null);
        }
    }
}
