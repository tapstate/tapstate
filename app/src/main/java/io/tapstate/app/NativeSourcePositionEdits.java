package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.control.core.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.srs.CaptureId;
import io.tapstate.spi.store.*;
import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.function.Supplier;

/** Fixed original position commands use normal audit and the existing runtime owners. */
final class NativeSourcePositionEdits implements PipelinePositionService.WriteBack {
    private final MongoConfigurationDomain configuration;
    private final MongoCacheDomain cache;
    private final CacheBusinessScope business;
    private final ThreeLayerStorePort port;
    private final PipelinePositionService reader;
    private final PipelineActuationOwnership ownership;
    private final CaptureOwnership captureOwnership;
    private final Supplier<WorkloadClaimFence> node;
    private final Runnable active;
    private final Engine engine;
    private final EngineLifecycleActuator actuator;
    private final HazelcastOperatorReadiness operators;
    private final HazelcastExecutionPlans plans;
    private final Clock clock;
    private final ScopedPipelineCaptureCoordinator coordinator;

    NativeSourcePositionEdits(MongoConfigurationDomain configuration, MongoCacheDomain cache, CacheBusinessScope business,
            ThreeLayerStorePort port, PipelinePositionService reader, PipelineActuationOwnership ownership, CaptureOwnership captureOwnership,
            Supplier<WorkloadClaimFence> node, Runnable active, Engine engine, EngineLifecycleActuator actuator,
            HazelcastOperatorReadiness operators, HazelcastExecutionPlans plans, Clock clock, ScopedPipelineCaptureCoordinator coordinator) {
        this.configuration=configuration; this.cache=cache; this.business=business; this.port=port; this.reader=reader;
        this.ownership=ownership; this.captureOwnership=captureOwnership; this.node=node; this.active=active;
        this.engine=engine; this.actuator=actuator; this.operators=operators; this.plans=plans; this.clock=clock; this.coordinator=coordinator;
    }
    private record Logged(SrsChainState state, Map<SrsConsumerContext,SrsConsumerProgress> consumers, String token) {}
    private record Direct(DirectChannelProgress state, String token) {}
    private record Reader(PipelineIntentScope scope, PipelinePreparation preparation, Optional<Engine.Run> run) {}

    @Override public Runnable prepare(String pipelineId, PipelinePosition current, Map<String,String> moves) {
        active.run(); long revision=configuration.configurationRevision();
        if (!reader.read(pipelineId).equals(current)) throw fenced();
        var inventory=configuration.artifacts().list();
        var pipeline=StoredArtifacts.requirePipeline(configuration.artifacts(),pipelineId);
        var shared=cache.srs(business,active); var logged=new ArrayList<Logged>(); var direct=new ArrayList<Direct>();
        var readers=new TreeSet<String>(); readers.add(pipelineId);
        for (var move:moves.entrySet()) {
            var sourceReading=current.chains().stream().filter(item -> item.chainId().equals(move.getKey())).findFirst().orElseThrow(NativeSourcePositionEdits::fenced);
            var reference = pipeline.sourceReference(sourceReading.sourceId());
            var source=StoredArtifacts.requireSource(configuration.artifacts(),reference.id());
            boolean privateChannel=reference instanceof SourceRef.Spec spec && Boolean.FALSE.equals(spec.srs());
            if (privateChannel) {
                var mode=pipeline.settings()==null || pipeline.settings().readMode()==null?ReadMode.SNAPSHOT_AND_CDC:pipeline.settings().readMode();
                if (mode==ReadMode.SNAPSHOT_ONLY) throw fenced();
                var preparation=DirectChannelPreparation.of(port.scope(pipelineId),source,reference,mode,
                        io.tapstate.core.model.StartFromResolution.resolveExplicit(pipeline, reference),sourceReading.tables());
                var before=cache.directChannels(business,active).load(preparation.context());
                if (!before.context().channelId().equals(move.getKey()) || before.cursor().sinkAcked()==null) throw fenced();
                direct.add(new Direct(before,move.getValue()));
            } else {
                var before=shared.chains().load(move.getKey()).orElseThrow(NativeSourcePositionEdits::fenced);
                if (before.checkpoint()==null) throw fenced();
                var consumers=new LinkedHashMap<SrsConsumerContext,SrsConsumerProgress>();
                for (var member:shared.consumers().attached(move.getKey()).consumers()) {
                    readers.add(member.context().key().pipelineId());
                    consumers.put(member.context(),shared.consumers().progress(member.context()).orElseThrow(NativeSourcePositionEdits::fenced));
                }
                logged.add(new Logged(before,Map.copyOf(consumers),move.getValue()));
                for (var resource:inventory) if (resource instanceof PipelineResource candidate) {
                    for (var candidateRef:candidate.sources()) {
                        if (!(candidateRef instanceof SourceRef.Spec spec) || !Boolean.TRUE.equals(spec.srs())) continue;
                        var declared=StoredArtifacts.requireSource(configuration.artifacts(),candidateRef.id());
                        if (!readers.contains(candidate.id()) && move.getKey().equals(PipelineSourceConfig.chain(candidateRef, declared))
                                && !separateReader(candidate, candidateRef, declared, before, sourceReading.tables(), shared.consumers()))
                            readers.add(candidate.id());
                    }
                }
            }
        }
        var names=new TreeSet<String>();
        logged.forEach(item -> names.add(item.state().captureId()));
        direct.forEach(item -> names.add(item.state().context().captureId()));
        var originals=new ArrayList<Reader>();
        for (String id:readers) {
            var scope=port.scope(id); var preparation=configuration.preparations().read(id).orElseThrow(NativeSourcePositionEdits::fenced);
            if (preparation.phase()==PipelinePreparation.Phase.ISSUED) throw fenced();
            requireRest(id);
            requireRecoverablePositions(id, names);
            originals.add(new Reader(scope,preparation,engine.captureRun(id)));
        }
        if (revision!=configuration.configurationRevision()) throw fenced();
        return () -> apply(revision,List.copyOf(originals),List.copyOf(logged),List.copyOf(direct),names);
    }

    // Rewriting a capture replaces the cursor and writer records needed to verify its outstanding moves.
    private boolean separateReader(PipelineResource pipeline, SourceRef reference, SourceResource source,
            SrsChainState target, List<String> tables, SrsConsumerStore consumers) {
        if (target.miningChainId().equals(PipelineSourceConfig.authoredChain(reference, source))) return false;
        var member = LegacySharedCapture.published(port.scope(pipeline.id()), reference.binding(), consumers);
        if (member.isEmpty() || target.miningChainId().equals(member.get().context().key().miningChainId())) return false;
        var selected = SourceCaptureResolution.forSelectedTables(pipeline, reference, source, tables)
                .orElseThrow(NativeSourcePositionEdits::fenced).forNativeScope(pipeline, source);
        return port.sharedCaptureForTopology(pipeline, source, selected)
                .filter(capture -> !target.captureId().equals(capture)).isPresent();
    }

    private void requireRecoverablePositions(String pipeline, Set<String> captures) {
        var window = configuration.keyMoveWindows().read(pipeline);
        if (window.isEmpty()) return;
        for (var stream : window.get().ranges().keySet()) {
            String capture = stream.privateCapture() == null
                    ? SourceCaptureIdentity.sharedCapture(stream.chain()) : stream.privateCapture();
            if (captures.contains(capture)) throw PipelineKeyMoveWindows.unresolved(pipeline);
        }
    }

    private void apply(long revision,List<Reader> readers,List<Logged> logged,List<Direct> direct,SortedSet<String> names) {
        var controls=new LinkedHashMap<Reader,PipelineActuationOwnership.Control>();
        var captures=new LinkedHashMap<String,CaptureOwnership.Permit>();
        Runnable fixed=() -> {
            active.run(); if (revision!=configuration.configurationRevision()) throw fenced();
            for (var original:readers) {
                if (!port.scope(original.scope().pipelineId()).equals(original.scope())
                        || !configuration.preparations().read(original.scope().pipelineId()).filter(original.preparation()::equals).isPresent()) throw fenced();
                requireRest(original.scope().pipelineId());
                var control=controls.get(original); if (control!=null) control.requireHeld();
                requireRun(original);
            }
        };
        ScopedPipelineCaptureCoordinator.PositionEdit isolation = null;
        Throwable primary = null;
        try {
            fixed.run();
            for (var original:readers) controls.put(original,ownership.controlAfterPass(original.scope(),
                    original.preparation().phase()==PipelinePreparation.Phase.UNASSIGNED,Duration.ofSeconds(30)));
            fixed.run(); controls.values().forEach(PipelineActuationOwnership.Control::requireActive);
            for (var original:readers) requireRecoverablePositions(original.scope().pipelineId(), names);
            for (var original:readers) {
                var claim=controls.get(original).claim(); var run=original.run();
                Optional<Engine.Run> current=run.filter(item -> item.operatorManifest().executionIdentity() instanceof ExecutionFence identity
                        && original.scope().equals(identity.scope()));
                if (current.isPresent()) {
                    var exact=current.orElseThrow();
                    ScopedPipelineCaptureCoordinator.requireNotLater((ExecutionFence)exact.operatorManifest().executionIdentity(),claim);
                    if (exact.isCarryingAJob()) exact.cancel();
                    if (!exact.awaitTerminal(Duration.ofSeconds(30))) throw new TapstateException(EngineError.JOB_STILL_ENDING,
                            Map.of("pipeline",original.scope().pipelineId(),"seconds",30),null);
                }
                fixed.run();
                var manifests=new LinkedHashSet<OperatorRunManifest>(operators.isolate(original.scope(),claim,fixed));
                current.map(Engine.Run::operatorManifest).ifPresent(manifests::add);
                for (var manifest:manifests) {
                    fixed.run(); operators.releaseHot(manifest);
                    plans.forRun((ExecutionFence)manifest.executionIdentity(),fixed).forget(original.scope().pipelineId());
                }
                operators.requireRetired(original.scope(),claim,fixed);
            }
            if (!logged.isEmpty()) {
                fixed.run();
                isolation = coordinator.isolatePositions(logged.stream().collect(java.util.stream.Collectors.toMap(
                        item -> item.state().captureId(), Logged::state)), fixed);
                fixed.run();
            }
            for (String name:names) {
                var permit=captureOwnership.acquire(new CaptureId(name));
                if (!permit.acquired() || permit.claim()==null) throw fenced();
                captures.put(name,permit);
            }
            fixed.run(); controls.values().forEach(PipelineActuationOwnership.Control::requireActive);
            // Only after isolation and capture acquisition can no prior operator arm another interval.
            for (var original:readers) requireRecoverablePositions(original.scope().pipelineId(), names);
            var changes=new ArrayList<SourcePositionEdits.Move>();
            for (var item : logged) changes.add(new SourcePositionEdits.Logged(isolation.flushed(item.state()),item.consumers(),item.token(),captures.get(item.state().captureId()).fence()));
            direct.forEach(item -> changes.add(new SourcePositionEdits.Direct(item.state(),item.token(),captures.get(item.state().context().captureId()).fence())));
            var claims=new LinkedHashMap<PipelineIntentScope,WorkloadClaimFence>();
            controls.forEach((original,control) -> { if (control.claim()!=null) claims.put(original.scope(),control.claim()); });
            cache.sourcePositions(business,node.get(),fixed).rewrite(changes,claims,clock.instant());
            controls.values().stream().filter(control -> control.claim()!=null).forEach(PipelineActuationOwnership.Control::released);
            fixed.run();
        } catch (RuntimeException | Error failed) { primary = failed; throw failed; }
        finally { finishEdit(captures, controls, isolation, primary); }
    }
    private void finishEdit(Map<String,CaptureOwnership.Permit> captures,
            Map<Reader,PipelineActuationOwnership.Control> controls,
            ScopedPipelineCaptureCoordinator.PositionEdit isolation, Throwable primary) {
        try {
            var cleanup = releaseOwned(captures, controls);
            if (cleanup == null) return;
            if (primary != null) combine(primary, cleanup);
            else {
                primary = cleanup;
                if (cleanup instanceof RuntimeException failed) throw failed;
                throw (Error)cleanup;
            }
        } finally {
            if (isolation != null) {
                isolation.close();
                if (primary != null) isolation.restoreAfterFailure(primary);
            }
        }
    }
    private Throwable releaseOwned(Map<String,CaptureOwnership.Permit> captures,
            Map<Reader,PipelineActuationOwnership.Control> controls) {
        Throwable cleanup = null;
        for (var permit : captures.values()) try { captureOwnership.release(permit.claim()); }
        catch (RuntimeException | Error failed) { cleanup = combine(cleanup, failed); }
        var reverse = new ArrayList<>(controls.values()); Collections.reverse(reverse);
        for (var control : reverse) try { control.close(); }
        catch (RuntimeException | Error failed) { cleanup = combine(cleanup, failed); }
        return cleanup;
    }
    private static Throwable combine(Throwable primary, Throwable next) {
        if (primary == null) return next;
        if (primary != next) primary.addSuppressed(next);
        return primary;
    }
    private void requireRun(Reader original) {
        var current=engine.captureRun(original.scope().pipelineId());
        if (current.isPresent()!=original.run().isPresent()) throw fenced();
        if (current.isEmpty()) { actuator.requireResolvedSubmission(original.scope().pipelineId(),Optional.empty()); return; }
        var observed=current.orElseThrow(); var saved=original.run().orElseThrow();
        if (observed.jobId()!=saved.jobId() || !observed.operatorManifest().equals(saved.operatorManifest())) throw fenced();
        actuator.requireResolvedSubmission(original.scope().pipelineId(),Optional.of(saved.operatorManifest()));
        if (!(saved.operatorManifest().executionIdentity() instanceof ExecutionFence identity) || identity.scope()==null) throw fenced();
        if (!original.scope().equals(identity.scope())) {
            if (saved.isCarryingAJob()) throw fenced(); configuration.requireRetiredPipelinePredecessor(original.scope(),identity.scope());
        }
    }
    private void requireRest(String pipeline) {
        CheckpointDoc actual = port.state().read(pipeline).orElse(null);
        DesiredState desired = port.desired().read(pipeline).orElse(null);
        if (!LivePipelines.isAtRest(actual, desired)) {
            throw new TapstateException(PositionError.WRITE_BACK_WHILE_LIVE,
                    Map.of("chain", pipeline, "pipelines", List.of(pipeline)), null);
        }
    }
    private static TapstateException fenced() { return ThreeLayerStorePort.refused(); }
}
