package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.control.core.CdcStartCheck;
import io.tapstate.control.core.CdcStartEvidence;
import io.tapstate.control.core.StartCheckCode;
import io.tapstate.control.core.StartFinding;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.store.DirectChannelPreparation;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsConsumerProgress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** Reads CDC evidence through the original Pipeline scope without opening or attaching a reader. */
final class NativeCdcStartAssessment {
    private static final Duration REPORT_TIME = Duration.ofMillis(150);

    private final ThreeLayerStorePort store;
    private final PipelineResource pipeline;
    private final PipelineIntentScope scope;
    private final Runnable verify;
    private final ConnectorProvisioner connectors;
    private final Supplier<List<StoreBackedDagSource.CdcStartInput>> inputs;

    NativeCdcStartAssessment(ThreeLayerStorePort store, PipelineResource pipeline, PipelineIntentScope scope,
            Runnable verify, ConnectorProvisioner connectors, Supplier<List<StoreBackedDagSource.CdcStartInput>> inputs) {
        this.store = store;
        this.pipeline = pipeline;
        this.scope = scope;
        this.verify = verify;
        this.connectors = connectors;
        this.inputs = inputs;
    }

    List<StartFinding> evaluate(Clock clock, Instant deadline, boolean clearsFirst) {
        if (!store.cdcStartAdmissionEnabled()) return List.of();
        var sources = new LinkedHashMap<String, List<StoreBackedDagSource.CdcStartInput>>();
        for (var input : inputs.get()) {
            sources.computeIfAbsent(input.selection().sourceId(), ignored -> new ArrayList<>()).add(input);
        }
        if (sources.isEmpty()) return List.of();
        var provenBlocks = new ConcurrentHashMap<String, StartFinding>();
        // The finally block interrupts outstanding probes. A waiting close would extend the caller's deadline.
        @SuppressWarnings("java:S2095")
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            var pending = new LinkedHashMap<List<StoreBackedDagSource.CdcStartInput>, Future<List<StartFinding>>>();
            var stopWaiting = deadline.minus(REPORT_TIME);
            var tableDeadline = stopWaiting.minusMillis(50);
            sources.values().forEach(source -> pending.put(source,
                    executor.submit(() -> assessSource(source, clearsFirst, executor, clock, tableDeadline, provenBlocks))));
            var findings = new ArrayList<StartFinding>();
            pending.forEach((source, task) -> findings.addAll(await(source, task, clock, stopWaiting)));
            var bySubject = new LinkedHashMap<String, StartFinding>();
            for (var finding : findings) {
                bySubject.merge(finding.key(), finding,
                        (first, next) -> next.behavior() == StartFinding.Behavior.BLOCK ? next : first);
            }
            bySubject.putAll(provenBlocks);
            return List.copyOf(bySubject.values());
        } finally {
            executor.shutdownNow();
        }
    }

    private Optional<ThreeLayerStorePort.StartArtifact> startArtifact(StoreBackedDagSource.CdcStartInput first, SourceCaptureResolution selected,
            io.tapstate.spi.store.ConnectorRunBindings.Binding pinned, LocalConnectorArtifacts local) {
        var canonical = first.selection();
        var connector = selected.config().connectorId();
        if (pinned == null) {
            var retained = store.startRetainedArtifact(scope, selected, canonical,
                    pipeline.sourceReference(canonical.sourceId()), local);
            // A direct handoff resumes from its confirmed position, including on the first shared join.
            if ((retained.isPresent() || !store.startHasNoPreparedReader(scope))
                    && store.retainedDirectRoute(scope, canonical.sourceId()).isPresent()) return Optional.empty();
            if (retained.isPresent()) return retained;
        }
        String hash = pinned != null && pinned.chainId() != null ? pinned.sha256() : local.resolve(connector).contentHash();
        return store.startReadsSameCapture(scope, selected, canonical, hash)
                ? Optional.of(new ThreeLayerStorePort.StartArtifact(hash, null)) : Optional.empty();
    }

    private List<StartFinding> assessSource(List<StoreBackedDagSource.CdcStartInput> inputs, boolean clearsFirst,
            ExecutorService executor, Clock clock, Instant deadline, Map<String, StartFinding> provenBlocks) {
        var first = inputs.getFirst();
        var binding = first.selection().sourceId();
        var reference = pipeline.sourceReference(binding);
        if (clearsFirst) return unknown(inputs);
        if (!store.sharedStartSource(pipeline, reference)) return assessDirect(inputs);
        verify.run();
        var selected = store.startPlanningDescriptor(scope, pipeline, first.source(), first.selection());
        if (selected.isEmpty()) return unknown(inputs);
        var resolved = selected.orElseThrow();
        if (!(connectors instanceof LocalConnectorArtifacts local)) return unknown(inputs);
        // The active catalog may already have advanced past this reader's retained capture.
        var pinned = store.captureBinding(scope, resolved);
        var artifact = startArtifact(first, resolved, pinned, local);
        if (artifact.isEmpty()) return unknown(inputs);
        String chain = resolved.chainId().value();
        var srs = store.startPlanningSrs();
        var planning = srs.consumers().planningProgress(scope, chain, Set.of(binding));
        Optional<SrsConsumerProgress> progress = planning.flatMap(snapshot -> snapshot.consumers().stream()
                .filter(consumer -> consumer.context().key().sourceId().equals(binding)).findFirst());
        if (planning.isEmpty()) return unknown(inputs);
        var chainState = planning.orElseThrow().chain();
        if (!chainState.miningChainId().equals(chain) || chainState.epoch() < 1) return unknown(inputs);
        long epoch = chainState.epoch();
        var confirmed = progress.map(SrsConsumerProgress::ringDoneThrough).orElseGet(Map::of);
        boolean changesOnly = pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.CDC_ONLY;
        var initial = progress.isEmpty() && changesOnly
                ? ScopedPipelineCaptureCoordinator.sourceStart(pipeline, pipeline.sourceReference(binding)) : null;
        var tables = new LinkedHashMap<String, List<StoreBackedDagSource.CdcStartInput>>();
        inputs.forEach(input -> tables.computeIfAbsent(input.table(), ignored -> new ArrayList<>()).add(input));
        var pending = new LinkedHashMap<List<StoreBackedDagSource.CdcStartInput>, Future<List<StartFinding>>>();
        var findings = new ArrayList<StartFinding>();
        tables.forEach((table, selectedInputs) -> {
            Long floor = confirmed.get(table);
            boolean resolvedInitial = (initial instanceof CaptureStart.Earliest || initial instanceof CaptureStart.Present)
                    && chainState.servingTables().contains(table);
            if ((floor == null && !resolvedInitial) || !resolved.tables().contains(table)) {
                findings.addAll(unknown(selectedInputs));
            } else {
                pending.put(selectedInputs, executor.submit(() -> {
                    String ring = resolved.ringName(table);
                    CdcStartReplay.Window window;
                    if (floor == null) {
                        if (srs.models().publishedForNewSnapshot(chain, Map.of(table, ring)).isEmpty()) {
                            return unknown(selectedInputs);
                        }
                        var bounds = srs.log().bounds(ring);
                        window = initial instanceof CaptureStart.Present
                                ? new CdcStartReplay.Window(bounds.largestSequence(), bounds.largestSequence(), List.of())
                                : CdcStartReplay.read(srs.log(), ring, bounds.trimmedThrough(), verify);
                    } else {
                        window = CdcStartReplay.read(srs.log(), ring, floor, verify);
                    }
                    var history = selectedInputs.stream().map(input -> historyDecision(input, window)).toList();
                    if (!java.util.Objects.equals(pinned, store.captureBinding(scope, resolved))
                            || !artifact.equals(startArtifact(first, resolved, pinned, local)))
                        return unknown(selectedInputs);
                    for (int index = 0; index < selectedInputs.size(); index++) {
                        var replay = history.get(index);
                        if (replay.decision() == CdcStartEvidence.Decision.BLOCK) {
                            var block = finding(selectedInputs.get(index), true, replay);
                            provenBlocks.put(block.key(), block);
                        }
                    }
                    Map<io.tapstate.core.event.Op, CdcEventCapability> tail = history.stream()
                            .allMatch(result -> result.decision() == CdcStartEvidence.Decision.BLOCK)
                            ? Map.of() : srs.log().activeCdcCapabilities(ring, epoch);
                    var assessed = new ArrayList<StartFinding>();
                    for (int index = 0; index < selectedInputs.size(); index++) {
                        assessReplay(selectedInputs.get(index), history.get(index), tail, window).ifPresent(assessed::add);
                    }
                    return List.copyOf(assessed);
                }));
            }
        });
        pending.forEach((table, task) -> findings.addAll(await(table, task, clock, deadline)));
        return List.copyOf(findings);
    }

    private List<StartFinding> assessDirect(List<StoreBackedDagSource.CdcStartInput> inputs) {
        if (!(connectors instanceof LocalConnectorArtifacts local)) return unknown(inputs);
        verify.run();
        var input = inputs.getFirst();
        var selection = input.selection();
        var config = selection.config().at(new PipelineNode(pipeline.id(), selection.sourceId()));
        var ref = local.resolve(config.connectorId());
        var settings = pipeline.settings();
        var mode = settings == null || settings.readMode() == null ? ReadMode.SNAPSHOT_AND_CDC : settings.readMode();
        var sourceRef = pipeline.sourceReference(selection.sourceId());
        var direct = DirectChannelPreparation.of(scope, input.source(), sourceRef,
                mode, io.tapstate.core.model.StartFromResolution.resolveExplicit(pipeline, sourceRef), selection.tables());
        var progress = store.startPlanningDirect(direct);
        Map<String, Map<io.tapstate.core.event.Op, CdcEventCapability>> evidence;
        if (progress.isEmpty() && mode == ReadMode.CDC_ONLY) {
            var notes = store.startPlanningNotes();
            var global = notes.open(ThreeLayerStorePort.startGlobalNotes(scope));
            try (var probe = new PdkCapturePort(ignored -> ref)) {
                evidence = probe.cdcCapabilitiesWithGlobalNotes(config,
                        ScopedPipelineCaptureCoordinator.sourceStart(pipeline, sourceRef), notes, global, verify);
            }
        } else if (progress.isPresent() && progress.orElseThrow().resumeToken() != null) {
            var retained = progress.orElseThrow();
            // A snapshot seam requires the actual prepared reader's snapshot proof.
            if (mode != ReadMode.CDC_ONLY && (retained.cursor().sinkAcked() == null
                    || retained.cursor().sinkAcked().order().seq() < 0)) return unknown(inputs);
            var scopes = store.startPlanningDirectNotes(scope, selection, ref.contentHash());
            if (scopes.isEmpty()) return unknown(inputs);
            var start = new CaptureStart.Resume(new SourcePosition(retained.resumeToken()), retained.pendingStartAt());
            try (var probe = PdkCapturePort.withRequiredNotes(ignored -> ref, null, scopes.orElseThrow())) {
                evidence = probe.cdcCapabilities(config, start);
            }
        } else {
            return unknown(inputs);
        }
        verify.run();
        if (!progress.equals(store.startPlanningDirect(direct))
                || !ref.contentHash().equals(local.resolve(config.connectorId()).contentHash())) return unknown(inputs);
        var findings = new ArrayList<StartFinding>();
        for (var selected : inputs) {
            var requirement = selected.requirement();
            var capability = evidence.getOrDefault(selected.table(), Map.of())
                    .getOrDefault(requirement.event(), CdcEventCapability.UNKNOWN);
            var decision = CdcStartEvidence.evaluate(requirement.requirement(), requirement.pathEvidence(),
                    false, CdcEventCapability.Emission.UNKNOWN, capability);
            if (decision == CdcStartEvidence.Decision.WARN || decision == CdcStartEvidence.Decision.BLOCK) {
                findings.add(finding(selected, decision == CdcStartEvidence.Decision.BLOCK, null));
            }
        }
        return List.copyOf(findings);
    }

    private static CdcStartEvidence.Replay historyDecision(
            StoreBackedDagSource.CdcStartInput input, CdcStartReplay.Window window) {
        var requirement = input.requirement();
        return window.assess(requirement.requirement(), requirement.pathEvidence(), false,
                CdcEventCapability.Emission.UNKNOWN, requirement.event());
    }

    private static Optional<StartFinding> assessReplay(StoreBackedDagSource.CdcStartInput input,
            CdcStartEvidence.Replay history, Map<io.tapstate.core.event.Op, CdcEventCapability> tail,
            CdcStartReplay.Window window) {
        if (history.decision() == CdcStartEvidence.Decision.BLOCK) return Optional.of(finding(input, true, history));
        var requirement = input.requirement();
        var active = CdcStartEvidence.evaluate(requirement.requirement(), requirement.pathEvidence(),
                false, CdcEventCapability.Emission.UNKNOWN,
                tail.getOrDefault(requirement.event(), CdcEventCapability.UNKNOWN));
        if (active == CdcStartEvidence.Decision.BLOCK) return Optional.of(finding(input, true, null));
        if (active == CdcStartEvidence.Decision.WARN || history.decision() == CdcStartEvidence.Decision.WARN) {
            var original = finding(input, false, history.decision() == CdcStartEvidence.Decision.WARN ? history : null);
            var params = new LinkedHashMap<>(original.params());
            params.put("doneThrough", window.doneThrough());
            params.put("latestSequence", window.largestSequence());
            return Optional.of(new StartFinding(original.check(), original.subject(), original.behavior(), original.evaluation(),
                    original.code(), params, original.actions()));
        }
        return Optional.empty();
    }

    private static List<StartFinding> await(List<StoreBackedDagSource.CdcStartInput> inputs,
            Future<List<StartFinding>> task, Clock clock, Instant deadline) {
        try {
            long remaining = Math.max(0, Duration.between(clock.instant(), deadline).toMillis());
            return task.get(remaining, TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            task.cancel(true);
            return unknown(inputs, "deadline-exceeded", null);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return unknown(inputs, "interrupted", null);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof TapstateException unavailable) {
                return unknown(inputs, "read-unavailable", unavailable.code().code());
            }
            if (failure.getCause() instanceof Error error) throw error;
            if (failure.getCause() instanceof RuntimeException defect) throw defect;
            throw new IllegalStateException("unexpected CDC assessment error", failure.getCause());
        }
    }

    private static List<StartFinding> unknown(List<StoreBackedDagSource.CdcStartInput> inputs) {
        return inputs.stream().map(input -> finding(input, false, null)).toList();
    }

    private static List<StartFinding> unknown(List<StoreBackedDagSource.CdcStartInput> inputs, String reason, String reasonCode) {
        return inputs.stream().map(input -> finding(input, false, null, reason, reasonCode)).toList();
    }

    private static StartFinding finding(StoreBackedDagSource.CdcStartInput input, boolean blocks, CdcStartEvidence.Replay window) {
        return finding(input, blocks, window, blocks ? null : "evidence-unverified", null);
    }

    private static StartFinding finding(StoreBackedDagSource.CdcStartInput input, boolean blocks,
            CdcStartEvidence.Replay window, String reason, String reasonCode) {
        var requirement = input.requirement();
        String source = input.selection().sourceId();
        String table = input.table();
        var params = new LinkedHashMap<String, Object>();
        params.put("source", source);
        params.put("table", table);
        params.put("operation", requirement.event().name());
        params.put("step", requirement.step());
        if (reason != null) params.put("reason", reason);
        if (reasonCode != null) params.put("reasonCode", reasonCode);
        if (window != null) {
            params.put("first", window.first());
            params.put("last", window.last());
            if (window.epoch() > 0) params.put("epoch", window.epoch());
        }
        var subject = new StartFinding.Subject("SOURCE",
                source + "/" + table + "/" + requirement.step() + "/" + requirement.event(),
                requirement.step(), source + "/" + table);
        return new StartFinding(CdcStartCheck.ID, subject,
                blocks ? StartFinding.Behavior.BLOCK : StartFinding.Behavior.WARN,
                blocks ? StartFinding.Evaluation.COMPLETE : StartFinding.Evaluation.UNAVAILABLE,
                blocks ? StartCheckCode.CDC_BEFORE_IMAGE_REFUSED : StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED,
                params, List.of());
    }
}
