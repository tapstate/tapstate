package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCaptureCancellation;
import io.tapstate.adapters.mongostore.MongoSrsConsumerStore;
import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.control.core.ConnectorUsageQuery.Version;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.srs.CaptureId;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CapturePreparation;
import io.tapstate.spi.store.CaptureCachePreparations;
import io.tapstate.spi.store.CaptureStatePreparations;
import io.tapstate.spi.store.ConnectorBindingStore;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.ConnectorRunBindings.Binding;
import io.tapstate.spi.store.ConnectorRunBindings.Handoff;
import io.tapstate.spi.store.ConnectorRunBindings.Phase;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.store.SourceBindingIdentity;
import io.tapstate.spi.store.SrsConsumerContext;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerMembership;
import io.tapstate.spi.store.SrsConsumerStore;
import io.tapstate.spi.store.SrsStoreViews;
import io.tapstate.spi.store.WorkloadClaimFence;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Reserves one exact artifact selection for an explicit start, and publishes it before submitting the run. */
final class PipelineConnectorExecutions {
    record Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain, Map<String, Object> nodeConfig, String legacySharedChain,
                String sourceSharedChain, String sourceResourceId, Set<String> tables, String subscriptionChain,
                SourceResource directSource) {
        Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain, Map<String, Object> nodeConfig, String legacySharedChain,
                String sourceSharedChain, String sourceResourceId, Set<String> tables, String subscriptionChain) {
            this(id, purpose, connectorId, settings, canonicalSharedChain, nodeConfig, legacySharedChain,
                    sourceSharedChain, sourceResourceId, tables, subscriptionChain, null);
        }

        // Only for verifying a retained member. Keep the live direct route and its private notes unchanged.
        Node sharedCoordinates() {
            if (directSource == null) return this;
            var ref = SourceRef.of(sourceResourceId, true, nodeConfig);
            return new Node(id, purpose, connectorId, settings, PipelineSourceConfig.authoredChain(ref, directSource),
                    nodeConfig, PipelineSourceConfig.directCoordinate(ref, directSource),
                    PipelineSourceConfig.chain(SourceRef.bare(sourceResourceId), directSource),
                    sourceResourceId, tables, PipelineSourceConfig.chain(ref, directSource));
        }

        Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain, Map<String, Object> nodeConfig, String legacySharedChain,
                String sourceSharedChain, String sourceResourceId, Set<String> tables) {
            this(id, purpose, connectorId, settings, canonicalSharedChain, nodeConfig, legacySharedChain,
                    sourceSharedChain, sourceResourceId, tables, canonicalSharedChain);
        }

        Node subscription() {
            if (java.util.Objects.equals(canonicalSharedChain, subscriptionChain)) return this;
            return new Node(id, purpose, connectorId, settings, subscriptionChain, Map.of(), legacySharedChain,
                    sourceSharedChain, sourceResourceId, tables);
        }

        Node forHandoff(String chain, RequiredNoteOrigin origin, ConnectorRef artifact) {
            return LegacySharedCapture.inheritedHandoff(chain, canonicalSharedChain, subscriptionChain, origin,
                    artifact, settings, nodeConfig) ? subscription() : this;
        }

        Node forBinding(Binding binding) {
            return usesAuthoredChain(binding, canonicalSharedChain) ? this : subscription();
        }

        Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain, Map<String, Object> nodeConfig, String legacySharedChain,
                String sourceSharedChain, String sourceResourceId) {
            this(id, purpose, connectorId, settings, canonicalSharedChain, nodeConfig, legacySharedChain,
                    sourceSharedChain, sourceResourceId, Set.of());
        }
        Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain, Map<String, Object> nodeConfig, String legacySharedChain,
                String sourceSharedChain) {
            this(id, purpose, connectorId, settings, canonicalSharedChain, nodeConfig, legacySharedChain, sourceSharedChain, id,
                    Set.of());
        }
        Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain, Map<String, Object> nodeConfig, String legacySharedChain) {
            this(id, purpose, connectorId, settings, canonicalSharedChain, nodeConfig, legacySharedChain, canonicalSharedChain);
        }
        Node(String id, PipelineNode.Purpose purpose, String connectorId, Map<String, Object> settings,
                String canonicalSharedChain) {
            this(id, purpose, connectorId, settings, canonicalSharedChain, null, null);
        }

        RequiredNoteOwner privateOwner(PipelineIntentScope scope) {
            return RequiredNoteOwner.forNode(scope.bindingVersion(), new PipelineNode(scope.pipelineId(), id),
                    purpose, scope.stateGeneration());
        }
    }

    record Selection(long intentRevision, List<Binding> current, List<Binding> previous, boolean prepared) {
        Selection(long intentRevision, List<Binding> current, List<Binding> previous) {
            this(intentRevision, current, previous, false);
        }

        static final Selection EMPTY = new Selection(0, List.of(), List.of());

        Binding binding(String node, PipelineNode.Purpose purpose) {
            return find(current, node, purpose);
        }

        Binding previous(String node, PipelineNode.Purpose purpose) {
            return find(previous, node, purpose);
        }
    }

    private final PipelineIntentStore intents;
    private final CaptureStatePreparations captures;
    private final CaptureCachePreparations cache;
    private final RequiredNoteStore notes;
    private final SrsStoreViews srs;
    private final ConnectorProvisioner connectors;
    private final java.util.function.Predicate<PipelineIntentScope> recoveryPinned;
    private final java.util.function.Function<String, Optional<SourceBindingIdentity>> sourceIdentity;
    private final java.util.function.BiFunction<PipelineIntentScope, Runnable, Set<String>> directSources;
    private final long captureWaitNanos;
    private final java.util.function.LongSupplier monotonicClock;
    private final Map<String, OriginWait> originWaits = new ConcurrentHashMap<>();

    // A wait can span multiple execution fences. Only a witnessed first join and its exact renewals
    // belong to this unpublished command. An existing member after process restart is never assumed new.
    private record Join(String capture, SrsConsumerMembership member) {}
    private record PendingJoins(PipelineIntentScope scope, long intent, Map<SrsConsumerKey, Join> members) {}
    private final Map<String, PendingJoins> pendingJoins = new ConcurrentHashMap<>();

    void joinedShared(PipelineIntentScope scope, long intent, String capture,
            SrsConsumerMembership before, SrsConsumerMembership after) {
        var context = after.context();
        if (!context.key().pipelineId().equals(scope.pipelineId()) || context.stateGeneration() != scope.stateGeneration())
            throw fenced();
        pendingJoins.compute(scope.pipelineId(), (id, previous) -> {
            var joins = new LinkedHashMap<SrsConsumerKey, Join>();
            if (previous != null && previous.scope().equals(scope) && previous.intent() == intent)
                joins.putAll(previous.members());
            if (before == null || before.detached() || new Join(capture, before).equals(joins.get(context.key())))
                joins.put(context.key(), new Join(capture, after));
            return joins.isEmpty() ? null : new PendingJoins(scope, intent, Map.copyOf(joins));
        });
    }

    private void forgetJoins(PipelineIntentScope scope, long revision) {
        pendingJoins.computeIfPresent(scope.pipelineId(), (id, joins) ->
                joins.scope().equals(scope) && joins.intent() == revision ? null : joins);
    }

    private void rollbackJoins(PipelineIntentScope scope, long revision, WorkloadClaimFence claim,
            Runnable guard) {
        var pending = pendingJoins.get(scope.pipelineId());
        if (pending == null || !pending.scope().equals(scope) || pending.intent() != revision) return;
        var consumers = srs.srs(business(scope), guard).consumers();
        for (var join : pending.members().values()) {
            var member = join.member();
            ScopedPipelineCaptureCoordinator.requireNotLater(new ExecutionFence(scope, member.commandFence()), claim);
            if (consumers.find(member.context().key()).filter(member::equals).isEmpty()) continue;
            if (consumers.retainsUnpublishedSnapshot(member, join.capture(), claim)) continue;
            if (consumers.detach(member.context(), member.revision(), claim).isEmpty()) throw fenced();
        }
        pendingJoins.remove(scope.pipelineId(), pending);
    }

    private static boolean unpublishedStart(ConnectorRunBindings state, long intent) {
        return state == null || state.handoff() == null && state.effectiveIntentRevision() < intent;
    }

    private record OriginWait(PipelineIntentSnapshot intent, CapturePreparation preparation, long started) {}

    static final class OriginPending extends RuntimeException {
        private final transient CapturePreparation preparation;
        private final transient RequiredNoteScope token;

        OriginPending(CapturePreparation preparation, RequiredNoteScope token) {
            super(null, null, false, false);
            this.preparation = preparation;
            this.token = token;
        }
    }

    PipelineConnectorExecutions(PipelineIntentStore intents, CaptureStatePreparations captures,
            RequiredNoteStore notes, SrsStoreViews srs, ConnectorProvisioner connectors,
            java.util.function.Predicate<PipelineIntentScope> recoveryPinned, Duration captureWait) {
        this(intents, captures, notes, srs, connectors, recoveryPinned, captureWait, System::nanoTime);
    }

    PipelineConnectorExecutions(PipelineIntentStore intents, CaptureStatePreparations captures,
            RequiredNoteStore notes, SrsStoreViews srs, ConnectorProvisioner connectors,
            java.util.function.Predicate<PipelineIntentScope> recoveryPinned, Duration captureWait,
            java.util.function.LongSupplier monotonicClock) {
        this(intents, captures, notes, srs, connectors, recoveryPinned, captureWait, monotonicClock, null,
                ignored -> Optional.empty(), (scope, guard) -> Set.of());
    }

    PipelineConnectorExecutions(PipelineIntentStore intents, CaptureStatePreparations captures,
            RequiredNoteStore notes, SrsStoreViews srs, ConnectorProvisioner connectors,
            java.util.function.Predicate<PipelineIntentScope> recoveryPinned, Duration captureWait,
            java.util.function.LongSupplier monotonicClock, CaptureCachePreparations cache,
            java.util.function.Function<String, Optional<SourceBindingIdentity>> sourceIdentity,
            java.util.function.BiFunction<PipelineIntentScope, Runnable, Set<String>> directSources) {
        this.directSources = directSources;
        this.sourceIdentity = sourceIdentity;
        this.cache = cache;
        this.intents = intents;
        this.captures = captures;
        this.notes = notes;
        this.srs = srs;
        this.connectors = connectors;
        this.recoveryPinned = recoveryPinned;
        this.captureWaitNanos = captureWait.toNanos();
        this.monotonicClock = monotonicClock;
    }

    Selection effective(PipelineIntentScope scope, Runnable guard) {
        if (!(connectors instanceof LocalConnectorArtifacts)) return Selection.EMPTY;
        return store(guard).load(scope).map(value -> new Selection(value.effectiveIntentRevision(),
                value.effective(), List.of())).orElse(Selection.EMPTY);
    }

    record StoppedArtifacts(Map<String, ConnectorRef> sources, Map<String, ConnectorRef> targets,
            Map<String, CapturePreparation> replacements, Runnable requireCurrent) {
        boolean matches(Selection selected, Node node, String physical) {
            var binding = selected.binding(node.id(), node.purpose());
            boolean capture = node.purpose() == PipelineNode.Purpose.CAPTURE;
            if (binding == null) {
                var replacement = replacements.get(node.id());
                return selected.current().isEmpty() || capture && replacement != null && replacement.chainId().equals(physical);
            }
            var ref = capture ? source(node.id()) : target(node.id());
            return binding.sha256().equals(ref.contentHash()) && (!capture || java.util.Objects.equals(physical, binding.chainId()));
        }

        ConnectorRef source(String binding) {
            var ref = sources.get(binding);
            if (ref == null) throw noteScopeUnavailable();
            return ref;
        }

        ConnectorRef target(String node) {
            var ref = targets.get(node);
            if (ref == null) throw noteScopeUnavailable();
            return ref;
        }
    }

    /** Pin each inspection to the effective run, including different versions of one connector on different nodes. */
    StoppedArtifacts stopped(ExecutionFence fence, List<Node> nodes, Map<String, String> sharedChains, Runnable guard) {
        var scope = fence.scope();
        var selection = effective(scope, guard);
        var fixed = notes.guardedBy(guard);
        var sources = new LinkedHashMap<String, ConnectorRef>();
        var targets = new LinkedHashMap<String, ConnectorRef>();
        var origins = new LinkedHashMap<RequiredNoteScope, RequiredNoteOrigin>();
        var replacements = new LinkedHashMap<String, CapturePreparation>();
        for (var node : nodes) {
            var binding = selection.binding(node.id(), node.purpose());
            boolean capture = node.purpose() == PipelineNode.Purpose.CAPTURE;
            String chain = capture ? sharedChains.get(node.id()) : null;
            // Stopped writer coverage supplies the physical chain of this generation's member.
            var replacement = binding == null && chain != null && node.canonicalSharedChain() != null
                    && (!selection.current().isEmpty() || !chain.equals(node.canonicalSharedChain()) && !chain.equals(node.subscriptionChain()))
                    ? stoppedPreparation(scope, node, chain, guard) : null;
            if (replacement != null) {
                replacements.put(node.id(), replacement);
                chain = replacement.canonicalChainId();
            }
            if ((chain != null) != (node.canonicalSharedChain() != null)
                    || binding == null && replacement == null && !selection.current().isEmpty()
                    || binding != null && (!binding.connectorId().equals(node.connectorId())
                            || !java.util.Objects.equals(chain, binding.chainId()))) throw fenced();
            var owner = chain == null ? node.privateOwner(scope) : chainOwner(scope, chain);
            var token = fixed.open(binding == null ? owner : binding.notes().owner());
            if (binding != null && !token.equals(binding.notes())) throw noteScopeUnavailable();
            if (chain == null && !ConfiguredSinkRun.privateOwnerMatches(token.owner(), fence,
                    new PipelineNode(scope.pipelineId(), node.id()), node.purpose())) throw noteScopeUnavailable();
            if (chain != null && !token.owner().equals(owner)) throw noteScopeUnavailable();
            var origin = fixed.origin(token);
            String hash = binding == null ? origin.artifactHash() : binding.sha256();
            // Exact local resolution only. A stopped inspection must not install an artifact or mark it ready.
            var ref = connectors.resolve(node.connectorId(), hash);
            if (binding != null) node = node.forBinding(binding);
            else if (chain != null && !chain.equals(node.legacySharedChain())
                    && !LegacySharedCapture.matchesBase(chain, node.canonicalSharedChain(), hash)) {
                if (versionedChain(chain) && !LegacySharedCapture.matchesBase(chain, node.subscriptionChain(), hash)) {
                    if (replacement == null) throw rebuildRequired(scope);
                    var member = LegacySharedCapture.member(scope, node.id(), replacement, srs.srs(business(scope), guard).consumers())
                            .orElseThrow(() -> rebuildRequired(scope));
                    node = node.forHandoff(chain, origin, ref);
                    String resource = node.sourceResourceId();
                    LegacySharedCapture.requireBase(scope, member, node.canonicalSharedChain(), hash, () -> sourceIdentity.apply(resource));
                } else node = node.subscription();
            }
            if (!ConnectorNoteOrigin.matches(origin, node.connectorId(), hash, node.settings(), node.nodeConfig())
                    && (node.directSource() == null || retainedDirectOptions(scope, binding, node.settings(),
                            node.nodeConfig(), origin, guard) == null)) {
                throw new TapstateException(IoError.NOTE_ORIGIN_MISMATCH, Map.of(), null);
            }
            if (!hash.equals(ref.contentHash()) || (capture ? sources : targets).put(node.id(), ref) != null) throw fenced();
            origins.put(token, origin);
        }
        return new StoppedArtifacts(Map.copyOf(sources), Map.copyOf(targets), Map.copyOf(replacements), () -> {
            guard.run();
            if (!selection.equals(effective(scope, guard))) throw fenced();
            replacements.forEach((id, previous) -> {
                if (captures.guardedBy(guard).read(previous.scope(), previous.captureId()).filter(previous::equals).isEmpty()
                        || LegacySharedCapture.member(scope, id, previous, srs.srs(business(scope), guard).consumers()).isEmpty())
                    throw fenced();
            });
            origins.forEach((token, origin) -> {
                if (!origin.equals(fixed.origin(token))) throw noteScopeUnavailable();
            });
        });
    }

    private CapturePreparation stoppedPreparation(PipelineIntentScope scope, Node node, String physical, Runnable guard) {
        var coordinates = new ArrayList<>(LegacySharedCapture.previousChains(
                node.canonicalSharedChain(), node.legacySharedChain(), node.subscriptionChain()));
        coordinates.add(node.subscriptionChain());
        if (versionedChain(physical)) coordinates.add(physical);
        for (var canonical : coordinates) {
            var capture = SourceCaptureIdentity.sharedCapture(canonical);
            var preparation = captures.guardedBy(guard).read(business(scope), capture)
                    .filter(value -> value.mode() == CapturePreparation.Mode.SHARED_SRS && physical.equals(value.chainId())
                            && canonical.equals(value.canonicalChainId()) && capture.equals(value.captureId())
                            && business(scope).equals(value.scope()) && value.sourceIdentityHash().equals(
                                    SourceCaptureIdentity.physical(node.connectorId(), node.settings())));
            if (preparation.isPresent() && LegacySharedCapture.member(scope, node.id(), preparation.orElseThrow(),
                    srs.srs(business(scope), guard).consumers()).isPresent()) return preparation.orElseThrow();
        }
        return null;
    }

    List<Version> recoveredVersions(String pipelineId, Runnable guard) {
        return intents.guardedBy(guard).load(pipelineId).filter(intent -> !intent.deleted())
                .map(PipelineIntentSnapshot::scope).filter(recoveryPinned)
                .<List<Version>>map(scope -> {
                    var state = store(guard).load(scope).orElse(null);
                    return state == null || state.effectiveIntentRevision() == 0
                            ? memberVersions(scope, state, guard) : List.of();
                }).orElseGet(List::of);
    }

    /** Read the exact published artifact without opening a connector or changing its retained notes. */
    List<Version> replacementVersions(ConnectorRunBindings state, Runnable guard) {
        return memberVersions(state.scope(), state, guard);
    }

    private List<Version> memberVersions(PipelineIntentScope scope, ConnectorRunBindings state, Runnable guard) {
        var consumers = srs.srs(business(scope), guard).consumers();
        // This read-only usage projection needs only this Pipeline's own evidence. Lifecycle
        // operations still validate the complete administrative membership closure.
        var active = consumers instanceof MongoSrsConsumerStore mongo
                ? mongo.activeMemberships(scope) : LegacySharedCapture.active(scope, consumers);
        var members = active.stream()
                .filter(member -> state == null || state.find(member.context().key().sourceId(), PipelineNode.Purpose.CAPTURE).isEmpty())
                .collect(java.util.stream.Collectors.groupingBy(member -> member.context().key().sourceId()));
        if (members.isEmpty()) return List.of();
        // A retained stop may abort a prepared replacement without publishing its reader.
        var handoff = state == null ? null : state.handoff();
        boolean pending = handoff != null && handoff.phase() != Phase.PUBLISHED;
        boolean needsWriter = state == null || state.effectiveIntentRevision() == 0 || pending || handoff == null
                && intents.guardedBy(guard).load(scope.pipelineId())
                        .filter(intent -> scope.equals(intent.scope()) && unpublishedStart(state, intent.intentRevision())).isPresent();
        var versions = new ArrayList<Version>();
        members.forEach((node, readers) -> {
            if (readers.size() != 1) return;
            var reader = readers.getFirst();
            if (pending) {
                var candidate = find(handoff.candidates(), node, PipelineNode.Purpose.CAPTURE);
                if (candidate != null && candidate.chainId() != null) return;
            }
            // Attachment precedes publication. A writer on the retained reader is visible across members
            // even if recovery skipped the binding roster or a new handoff is still preparing.
            if (needsWriter && consumers.progress(reader.context()).filter(progress ->
                    reader.context().equals(progress.context()) && reader.revision() == progress.membershipRevision()
                            && progress.writerRun() != null).isEmpty()) return;
            replacementVersion(scope, reader, guard).ifPresent(versions::add);
        });
        // A committed direct route can retain the previous shared reader and its writer.
        if (!versions.isEmpty()) {
            var direct = directSources.apply(scope, guard);
            versions.removeIf(version -> direct.contains(version.nodeId()));
        }
        return versions;
    }

    private Optional<Version> replacementVersion(PipelineIntentScope scope, SrsConsumerMembership member, Runnable guard) {
        String node = member.context().key().sourceId();
        var physical = member.context().key().miningChainId();
        var stores = srs.srs(business(scope), guard);
        // The edited Source key may no longer describe the published log. Follow the reader's physical chain.
        var prepared = stores.chains().load(physical).filter(chain -> physical.equals(chain.miningChainId()))
                .flatMap(chain -> captures.guardedBy(guard).read(business(scope), chain.captureId())
                        .filter(value -> chain.captureId().equals(value.captureId())))
                .filter(value -> value.mode() == CapturePreparation.Mode.SHARED_SRS
                        && physical.equals(value.chainId()) && business(scope).equals(value.scope())
                        && value.captureId().equals(SourceCaptureIdentity.sharedCapture(value.canonicalChainId())))
                .filter(value -> LegacySharedCapture.member(scope, node, value, stores.consumers())
                        .filter(current -> member.context().equals(current.context())).isPresent()).orElse(null);
        if (prepared == null) return Optional.empty();
        var fixed = notes.guardedBy(guard);
        return fixed.originIfPresent(fixed.open(chainOwner(scope, prepared.canonicalChainId())))
                .flatMap(origin -> {
                    ConnectorNoteOrigin.requireReadable(origin);
                    return connectors.artifactVersion(origin.connectorId(), origin.artifactHash())
                            .map(version -> new Version(
                                    node, PipelineNode.Purpose.CAPTURE, origin.connectorId(), version,
                                    origin.artifactHash(), prepared.captureId(), prepared.chainId()));
                });
    }

    Binding recoveryBinding(PipelineIntentScope scope, Node source, String sourceHash, String pipelineHash, Runnable guard) {
        if (!(connectors instanceof LocalConnectorArtifacts)) return null;
        var fixed = notes.guardedBy(guard);
        var privateScope = fixed.open(source.privateOwner(scope));
        var required = fixed.origin(privateScope);
        var retained = retainedCapture(scope, source, required, fixed, guard);
        if (retained != null) {
            // Recovery notes identify the artifact, but only a unique membership identifies the checkpoint.
            var member = LegacySharedCapture.published(scope, source.id(), srs.srs(business(scope), guard).consumers());
            if (member.filter(reader -> reader.context().equals(retained.context())).isEmpty()) throw rebuildRequired(scope);
            return retained.binding();
        }
        source = source.subscription();
        var original = captures.guardedBy(guard).inspectSharedOrigin(business(scope), source.id(), sourceHash, scope.pipelineId(), pipelineHash);
        if (original.isEmpty() && source.sourceSharedChain() != null
                && !source.sourceSharedChain().equals(source.canonicalSharedChain())) throw settingsConflict(scope, source);
        if (original.isEmpty() || original.orElseThrow().equals(required)) return null;
        var ref = connectors.resolveRetained(fixed, privateScope, required);
        if (continuedOrigin(source, required, original.orElseThrow(), ref)) return null;
        if (ConnectorNoteOrigin.matchesLegacy(original.orElseThrow(), source.connectorId(), ref.contentHash(),
                source.settings(), source.nodeConfig()) && ConnectorNoteOrigin.matches(required, source.connectorId(),
                ref.contentHash(), source.settings(), source.nodeConfig())
                && ConnectorNoteOrigin.sourcePreImageMatches(original.orElseThrow(), ref, source.settings(), source.nodeConfig()))
            return null;
        throw settingsConflict(scope, source);
    }

    private static boolean continuedOrigin(Node normalized, RequiredNoteOrigin required, RequiredNoteOrigin shared,
            ConnectorRef artifact) {
        if (!Map.of().equals(normalized.nodeConfig()) || !LegacySharedCapture.inheritedOrigin(
                required, normalized.connectorId(), artifact, normalized.settings())) return false;
        return shared.equals(ConnectorNoteOrigin.capturePipeline(normalized.connectorId(), artifact, normalized.settings(), Map.of()))
                || ConnectorNoteOrigin.matchesLegacy(shared, normalized.connectorId(), artifact.contentHash(),
                        normalized.settings(), Map.of())
                && ConnectorNoteOrigin.sourcePreImageMatches(shared, artifact, normalized.settings(), Map.of());
    }

    Selection selection(PipelineIntentScope scope, Runnable guard) {
        if (!(connectors instanceof LocalConnectorArtifacts)) return Selection.EMPTY;
        var port = intents.guardedBy(guard);
        var reading = port.executionBindings(scope).orElse(null);
        if (reading == null) {
            // A legacy intent can be running before its first connector roster has been seeded.
            return port.load(scope.pipelineId())
                    .filter(intent -> !intent.deleted() && scope.equals(intent.scope())
                            && intent.desired().targetState() == PipelineState.RUNNING && !recoveryPinned.test(scope))
                    .map(intent -> new Selection(intent.intentRevision(), List.of(), List.of(), true))
                    .orElse(Selection.EMPTY);
        }
        var state = reading.bindings();
        var pending = state.handoff();
        if (pending != null && pending.phase() == Phase.PREPARED && pending.intentRevision() == reading.intentRevision())
            return new Selection(pending.intentRevision(), pending.candidates(), state.effective(), true);
        // A retried first start still owns its new joins even after the handoff was aborted.
        if (unpublishedStart(state, reading.intentRevision()) && !recoveryPinned.test(scope))
            return new Selection(reading.intentRevision(), state.effective(), state.effective(), true);
        return new Selection(state.effectiveIntentRevision(), state.effective(), List.of());
    }

    Map<String, String> retainedSinkHashes(PipelineIntentSnapshot intent, List<Node> nodes, Runnable guard) {
        if (!(connectors instanceof LocalConnectorArtifacts)
                || nodes.stream().allMatch(node -> node.purpose() == PipelineNode.Purpose.CAPTURE)) return Map.of();
        var scope = intent.scope();
        var state = store(guard).load(scope).orElse(null);
        if (state != null && state.handoff() != null && state.handoff().phase() != Phase.PUBLISHED
                && state.handoff().intentRevision() == intent.intentRevision()) return Map.of();

        // An unseeded member must stage the retained sink artifact before it can prove readiness.
        var fixed = notes.guardedBy(guard);
        var hashes = new LinkedHashMap<String, String>();
        for (var node : nodes) {
            if (node.purpose() == PipelineNode.Purpose.CAPTURE) continue;
            var binding = state == null ? null : state.find(node.id(), node.purpose()).orElse(null);
            var token = fixed.open(binding == null ? node.privateOwner(scope) : binding.notes().owner());
            var origin = fixed.originIfPresent(token).orElse(null);
            if (origin == null && binding == null) continue;
            if (origin == null || binding != null && !binding.sha256().equals(origin.artifactHash())
                    || !origin.equals(ConnectorNoteOrigin.capture(node.connectorId(), origin.artifactHash(), node.settings())))
                throw new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            var ref = connectors.resolveRetained(fixed, token, origin);
            String previous = hashes.putIfAbsent(node.connectorId(), ref.contentHash());
            if (previous != null && !previous.equals(ref.contentHash())) throw fenced();
        }
        return Map.copyOf(hashes);
    }

    Map<String, Binding> prepare(PipelineIntentSnapshot intent, List<Node> nodes, WorkloadClaimFence claim, Runnable guard) {
        var admitted = new LinkedHashMap<String, Binding>();
        String pipeline = intent.scope().pipelineId();
        try {
            connectors.withArtifactRetention(() -> {
                prepareRetainingArtifacts(intent, nodes, claim, guard, admitted);
                return null;
            });
        } catch (OriginPending pending) {
            // Release artifact retention before returning the start to convergence.
            throw waitForOrigin(intent, pending, guard);
        }
        originWaits.remove(pipeline);
        return Map.copyOf(admitted);
    }

    RuntimeException waitForPlanningOrigin(PipelineIntentSnapshot intent, OriginPending pending, Runnable guard) {
        if (intents.guardedBy(guard).loadForActuation(intent.scope().pipelineId()).filter(intent::equals).isEmpty())
            return fenced();
        return waitForOrigin(intent, pending, guard);
    }

    void clearOriginWait(PipelineIntentSnapshot intent) {
        originWaits.computeIfPresent(intent.scope().pipelineId(), (id, wait) -> wait.intent().equals(intent) ? null : wait);
    }

    private RuntimeException waitForOrigin(PipelineIntentSnapshot intent, OriginPending pending, Runnable guard) {
        String pipeline = intent.scope().pipelineId();
        var preparation = pending.preparation;
        long now = monotonicClock.getAsLong();
        var wait = originWaits.compute(pipeline, (id, previous) -> previous != null
                && previous.intent().equals(intent) && previous.preparation().equals(preparation)
                ? previous : new OriginWait(intent, preparation, now));
        // The publisher can commit while the caller is still checking the pending start.
        if (now - wait.started() < captureWaitNanos || notes.guardedBy(guard).originIfPresent(pending.token).isPresent())
            return new RingNotOpenYet(new CaptureId(preparation.captureId()));
        originWaits.remove(pipeline, wait);
        return noteScopeUnavailable();
    }

    private void prepareRetainingArtifacts(PipelineIntentSnapshot intent, List<Node> nodes, WorkloadClaimFence claim,
            Runnable guard, Map<String, Binding> admitted) {
        var bindings = store(guard);
        var scope = intent.scope();
        var state = bindings.load(scope).orElse(null);
        var current = state == null ? null : state.handoff();
        long joining = current != null ? current.intentRevision() : unpublishedStart(state, intent.intentRevision()) ? intent.intentRevision() : 0;
        pendingJoins.computeIfPresent(scope.pipelineId(), (id, joins) ->
                joins.scope().equals(scope) && joins.intent() == joining ? joins : null);
        if (current == null) {
            // Both legacy reassembly and an interrupted abort can lack a handoff.
            // Keep admission local to this start, without recreating the handoff.
            if (!(connectors instanceof LocalConnectorArtifacts) || recoveryPinned.test(scope)) return;
            var fixed = notes.guardedBy(guard);
            for (var node : nodes) {
                if (node.sourceSharedChain() == null) continue;
                var old = state == null ? null : state.find(node.id(), node.purpose()).orElse(null);
                if (old != null) {
                    select(scope, intent.intentRevision(), node, old, fixed, guard);
                    // A route switch must publish the shared candidate with the committed boundary.
                    // A direct binding cannot authorize that switch after its handoff was aborted.
                    if (old.chainId() == null) throw fenced();
                } else if (publishedCapture(scope, node, fixed, guard, false) == null) {
                    var ref = newSubscription(scope, node, fixed, guard);
                    var binding = selectArtifactBinding(scope, intent.intentRevision(), node.subscription(), null,
                            ref.contentHash(), fixed, guard);
                    if (binding != null) admitted.put(node.id(), binding);
                }
            }
            return;
        }
        var pending = state.handoff();
        boolean retryStopped = retriesRetainedStop(intent, pending);
        if (!(connectors instanceof LocalConnectorArtifacts) || pending.phase() == Phase.PUBLISHED
                || !retryStopped && pending.intentRevision() != intent.intentRevision()) {
            settle(scope, state, claim, guard);
            return;
        }
        var fixedNotes = notes.guardedBy(guard);
        if (pending.phase() == Phase.REQUESTED || retryStopped) {
            // Select unbound captures once, including replacements without a serializable run binding.
            var attached = new LinkedHashMap<String, AttachedCapture>();
            var retained = retryStopped ? pending.candidates() : List.<Binding>of();
            for (var node : nodes) {
                if (node.purpose() != PipelineNode.Purpose.CAPTURE || state.find(node.id(), node.purpose()).isPresent()
                        || find(retained, node.id(), node.purpose()) != null) continue;
                var member = intent.intentRevision() == 1
                        ? attachedCapture(scope, node, node.legacySharedChain(), fixedNotes, guard)
                        : publishedCapture(scope, node, fixedNotes, guard, false);
                if (member != null) attached.put(node.id(), member);
            }
            if (!retryStopped && state.effective().isEmpty() && intent.intentRevision() > 1)
                state = seedLegacyBindings(intent, nodes, state, bindings, fixedNotes, guard, attached);
            var selected = selectCandidates(intent, nodes, state.effective(), retained, fixedNotes, claim, guard, attached);
            state = bindings.prepare(intent, selected);
        }
        stagePrivateCandidates(nodes, state, fixedNotes, guard);
    }

    private void stagePrivateCandidates(List<Node> nodes, ConnectorRunBindings state, RequiredNoteStore fixed, Runnable guard) {
        for (var node : nodes) {
            var candidate = find(state.handoff().candidates(), node.id(), node.purpose());
            if (candidate != null && candidate.chainId() == null) {
                var old = find(state.effective(), node.id(), node.purpose());
                stagePrivate(candidate, old != null && old.chainId() != null ? null : old, node, fixed, state.scope(), guard);
            }
        }
    }

    private ConnectorRunBindings seedLegacyBindings(PipelineIntentSnapshot intent, List<Node> nodes,
            ConnectorRunBindings state, ConnectorBindingStore bindings, RequiredNoteStore fixed, Runnable guard,
            Map<String, AttachedCapture> attached) {
        var previous = new ArrayList<Binding>();
        for (var node : nodes) {
            // Full recovery may pin private notes while the committed route is still shared.
            var member = node.purpose() == PipelineNode.Purpose.CAPTURE ? attached.get(node.id()) : null;
            var retained = member != null ? member.binding()
                    : node.canonicalSharedChain() == null ? privateBinding(intent.scope(), node, fixed) : null;
            if (retained != null) previous.add(retained);
        }
        return previous.isEmpty() ? state : bindings.seed(intent, previous);
    }

    private List<Binding> selectCandidates(PipelineIntentSnapshot intent, List<Node> nodes,
            List<Binding> effective, List<Binding> retained, RequiredNoteStore fixed, WorkloadClaimFence claim,
            Runnable guard, Map<String, AttachedCapture> attached) {
        var scope = intent.scope();
        var selected = new ArrayList<Binding>();
        for (var node : nodes) {
            var old = find(effective, node.id(), node.purpose());
            var pinned = find(retained, node.id(), node.purpose());
            var existing = node.purpose() == PipelineNode.Purpose.CAPTURE ? attached.get(node.id()) : null;
            // With a partial effective roster, the old reader cannot be seeded. Staging it as a
            // candidate would make rollback delete its original offset. Resume it by membership.
            if (old == null && pinned == null && existing != null && node.canonicalSharedChain() != null
                    && !effective.isEmpty()) continue;
            var candidate = pinned != null ? retryBinding(scope, node, old, pinned, fixed, claim, guard)
                    : old == null && existing != null && node.canonicalSharedChain() == null
                    ? selectArtifactBinding(scope, intent.intentRevision(), node, null, existing.origin().artifactHash(), fixed, guard)
                    : old == null && existing != null ? existing.binding()
                    : select(scope, intent.intentRevision(), node, old, fixed, guard);
            if (candidate != null) selected.add(candidate);
        }
        if (!selected.containsAll(retained)) throw rebuildRequired(scope);
        return selected;
    }

    void publish(PipelineIntentSnapshot intent, List<Node> nodes, WorkloadClaimFence claim, Runnable guard) {
        if (!(connectors instanceof LocalConnectorArtifacts)) return;
        var bindings = store(guard);
        var state = bindings.load(intent.scope()).orElse(null);
        if (state == null || state.effective().isEmpty() && state.handoff() == null) {
            if (recoveryPinned.test(intent.scope())) return;
            var fixed = notes.guardedBy(guard);
            var observed = new ArrayList<Binding>();
            for (var node : nodes) {
                if (node.canonicalSharedChain() != null) {
                    var attached = publishedCapture(intent.scope(), node, fixed, guard, false);
                    if (attached == null || attached.binding() == null && !unpublishedStart(state, intent.intentRevision())) return;
                    // A replacement uses its canonical notes but has no representable CAPTURE binding.
                    if (attached.binding() != null) observed.add(attached.binding());
                } else {
                    var retained = privateBinding(intent.scope(), node, fixed);
                    if (retained == null) return;
                    observed.add(retained);
                }
            }
            if (!observed.isEmpty()) bindings.seed(intent, observed);
            forgetJoins(intent.scope(), intent.intentRevision());
            return;
        }
        if (state.handoff() == null) {
            forgetJoins(intent.scope(), intent.intentRevision());
            return;
        }
        if (state.handoff().intentRevision() != intent.intentRevision()) return;
        if (state.handoff().phase() == Phase.PREPARED) state = bindings.publish(intent);
        if (state.handoff().phase() != Phase.PUBLISHED) throw fenced();
        forgetJoins(intent.scope(), intent.intentRevision());
        detach(intent.scope(), state.handoff().previous(), state.effective(), claim, guard);
        bindings.complete(intent.scope(), intent.intentRevision());
    }

    void refusedBeforeRun(PipelineIntentSnapshot intent, WorkloadClaimFence claim, Runnable guard) {
        clearOriginWait(intent);
        var scope = intent.scope();
        var joins = pendingJoins.get(scope.pipelineId());
        if (joins == null || !joins.scope().equals(scope) || joins.intent() != intent.intentRevision()) return;
        var state = store(guard).load(scope).orElse(null);
        var pending = state == null ? null : state.handoff();
        if (unpublishedStart(state, joins.intent()) || pending != null && pending.phase() == Phase.PREPARED
                && pending.intentRevision() == joins.intent())
            rollbackJoins(scope, joins.intent(), claim, guard);
    }

    void stopped(PipelineIntentSnapshot intent, WorkloadClaimFence claim, Runnable guard) {
        originWaits.remove(intent.scope().pipelineId());
        var state = store(guard).load(intent.scope()).orElse(null);
        if (state == null || state.handoff() == null) {
            var joins = pendingJoins.get(intent.scope().pipelineId());
            if (joins != null && joins.intent() < intent.intentRevision() && unpublishedStart(state, joins.intent())) {
                if (PipelineRebuildCoordinator.clearsPrivateCapture(intent.desired())) forgetJoins(intent.scope(), joins.intent());
                else rollbackJoins(intent.scope(), joins.intent(), claim, guard);
            }
            return;
        }
        var pending = state.handoff();
        // Reassembly can close the preceding run after the retry has already taken over its retained roster.
        if (retriesRetainedStop(intent, pending)) return;
        long handoffRevision = pending.intentRevision();
        // A newer explicit start may commit while this stop is still finishing.
        if (handoffRevision > intent.intentRevision()
                || handoffRevision == intent.intentRevision() && intent.desired().targetState() == PipelineState.RUNNING) return;
        if (pending.phase() == Phase.PREPARED && PipelineRebuildCoordinator.clearsPrivateCapture(intent.desired())) {
            forgetJoins(intent.scope(), handoffRevision);
            // The clearing rebuild owns retirement of the entire original generation, including its pins.
            return;
        }
        if (pending.phase() == Phase.PREPARED && intent.desired().targetState() == PipelineState.STOPPED)
            settleKeepingStop(intent, state, claim, guard);
        else settle(intent.scope(), state, claim, guard);
    }

    private void settleKeepingStop(PipelineIntentSnapshot intent, ConnectorRunBindings state,
            WorkloadClaimFence claim, Runnable guard) {
        var pending = state.handoff();
        rollbackJoins(intent.scope(), pending.intentRevision(), claim, guard);
        var pinned = detach(intent.scope(), pending.candidates(), state.effective(), claim, guard, true);
        if (pinned.isEmpty()) store(guard).abort(intent.scope(), pending.intentRevision());
        else store(guard).retainForRetry(intent, pending, pinned);
    }

    private static boolean retriesRetainedStop(PipelineIntentSnapshot intent, Handoff pending) {
        return pending.phase() == Phase.PREPARED && pending.intentRevision() == intent.intentRevision() - 1
                && intent.desired().targetState() == PipelineState.RUNNING && !intent.desired().purgeState();
    }

    private void settle(PipelineIntentScope scope, ConnectorRunBindings state, WorkloadClaimFence claim, Runnable guard) {
        var pending = state.handoff();
        var bindings = store(guard);
        if (pending.phase() == Phase.PUBLISHED) {
            forgetJoins(scope, pending.intentRevision());
            detach(scope, pending.previous(), state.effective(), claim, guard);
            bindings.complete(scope, pending.intentRevision());
        } else {
            rollbackJoins(scope, pending.intentRevision(), claim, guard);
            // Ordinary captures have a candidate binding. Their protected full also survives a failed start.
            detach(scope, pending.candidates(), state.effective(), claim, guard, true);
            bindings.abort(scope, pending.intentRevision());
        }
    }

    void abandon(PipelineIntentSnapshot intent, WorkloadClaimFence claim, Runnable guard) {
        originWaits.remove(intent.scope().pipelineId());
        if (!(connectors instanceof LocalConnectorArtifacts)) return;
        var bindings = store(guard);
        var state = bindings.load(intent.scope()).orElse(null);
        if (unpublishedStart(state, intent.intentRevision())) rollbackJoins(intent.scope(), intent.intentRevision(), claim, guard);
        if (state == null || state.handoff() == null || state.handoff().intentRevision() != intent.intentRevision()
                || state.handoff().phase() == Phase.PUBLISHED) return;
        settle(intent.scope(), state, claim, guard);
    }

    private void detach(PipelineIntentScope scope, List<Binding> from, List<Binding> retained,
            WorkloadClaimFence claim, Runnable guard) {
        detach(scope, from, retained, claim, guard, false);
    }

    private List<Binding> detach(PipelineIntentScope scope, List<Binding> from, List<Binding> retained,
            WorkloadClaimFence claim, Runnable guard, boolean keepUnpublishedPins) {
        if (from.stream().noneMatch(binding -> binding.chainId() != null)) return List.of();
        var consumers = srs.srs(business(scope), guard).consumers();
        var pinned = new ArrayList<Binding>();
        for (var old : from) {
            if (old.chainId() == null) continue;
            var replacement = find(retained, old.nodeId(), old.purpose());
            if (replacement != null && (replacement.chainId() == null || old.chainId().equals(replacement.chainId()))) continue;
            var context = consumerContext(scope, old);
            // A prepared candidate may fail before its shared chain or consumer exists in CACHE.
            // Any existing membership (active or detached) still goes through find() to validate chain relations.
            var member = consumers.findMembership(context.key())
                    .flatMap(candidate -> consumers.find(context.key()))
                    .orElse(null);
            if (member == null || member.detached()) continue;
            if (retainOrDetach(consumers, context, member, old, claim, keepUnpublishedPins)) {
                pinned.add(old);
            }
        }
        return pinned;
    }

    private static boolean retainOrDetach(SrsConsumerStore consumers, SrsConsumerContext context,
            SrsConsumerMembership member, Binding binding, WorkloadClaimFence claim, boolean keepUnpublishedPins) {
        if (!context.equals(member.context())) throw fenced();
        if (keepUnpublishedPins && consumers.retainsUnpublishedSnapshot(member, binding.captureId(), claim)) return true;
        if (consumers.detach(context, member.revision(), claim).isEmpty()) throw fenced();
        return false;
    }

    private Binding retryBinding(PipelineIntentScope scope, Node node, Binding effective, Binding retained,
            RequiredNoteStore fixed, WorkloadClaimFence claim, Runnable guard) {
        if (retained.chainId() == null || effective != null && !effective.equals(retained)) throw rebuildRequired(scope);
        requireRetainedCapture(scope, node, retained, fixed);
        var context = consumerContext(scope, retained);
        var consumers = srs.srs(business(scope), guard).consumers();
        var member = consumers.find(context.key())
                .filter(value -> !value.detached() && context.equals(value.context()))
                .orElseThrow(PipelineConnectorExecutions::fenced);
        if (!member.tables().equals(node.tables())) throw rebuildRequired(scope);
        if (!consumers.retainsUnpublishedSnapshot(member, retained.captureId(), claim)) throw fenced();
        return retained;
    }

    private static SrsConsumerContext consumerContext(PipelineIntentScope scope, Binding binding) {
        return new SrsConsumerContext(new SrsConsumerKey(binding.chainId(), scope.pipelineId(), binding.nodeId()),
                scope.stateGeneration());
    }

    private Binding privateBinding(PipelineIntentScope scope, Node node, RequiredNoteStore fixed) {
        var token = fixed.open(node.privateOwner(scope));
        return fixed.originIfPresent(token).map(origin -> {
            connectors.resolveRetained(fixed, token, origin);
            return binding(node, origin.artifactHash(), token, null, null);
        }).orElse(null);
    }

    private AttachedCapture publishedCapture(PipelineIntentScope scope, Node requested, RequiredNoteStore fixed,
            Runnable guard, boolean fromDirect) {
        var member = LegacySharedCapture.published(scope, requested.id(),
                srs.srs(business(scope), guard).consumers()).orElse(null);
        // A committed direct route needs its effective artifact even on the first shared join.
        // An earlier private note may predate a direct upgrade.
        if (!fromDirect && (member != null || requested.canonicalSharedChain() != null)
                && directSources.apply(scope, guard).contains(requested.id())) {
            if (requested.canonicalSharedChain() == null) return null;
            throw rebuildRequired(scope);
        }
        if (member == null) return null;
        var node = requested.sharedCoordinates();
        if (node.canonicalSharedChain() == null) throw rebuildRequired(scope);
        var chain = member.context().key().miningChainId();
        var retained = retainedCapture(scope, node, fixed, guard);
        // An ordinary handoff writes its own versioned chain. Read the exact member, never guess an intent.
        if (retained == null && versionedChain(chain)) {
            retained = attachedCapture(scope, node, chain, fixed, guard);
            if (retained == null || retained.binding() == null) throw rebuildRequired(scope);
            LegacySharedCapture.requireBase(scope, member, retained.binding().baseSharedChain(),
                    retained.origin().artifactHash(), () -> sourceIdentity.apply(node.sourceResourceId()));
        }
        if (retained == null || !member.context().equals(retained.context())) throw rebuildRequired(scope);
        if (!node.tables().isEmpty() && !node.tables().equals(member.tables())
                && (fromDirect || requested.canonicalSharedChain() == null || !member.tables().containsAll(node.tables())))
            throw rebuildRequired(scope);
        return retained;
    }

    private AttachedCapture retainedCapture(PipelineIntentScope scope, Node node, RequiredNoteStore fixed, Runnable guard) {
        var required = recoveryPinned.test(scope) ? LegacySharedCapture.recoveryOrigin(scope, node.id(), fixed).orElse(null) : null;
        return retainedCapture(scope, node, required, fixed, guard);
    }

    /** Only an attached member can select an older coordinate. Recovery notes identify its exact version. */
    private AttachedCapture retainedCapture(PipelineIntentScope scope, Node node, RequiredNoteOrigin required,
            RequiredNoteStore fixed, Runnable guard) {
        var retained = attachedCapture(scope, node, node.legacySharedChain(), fixed, guard);
        var normalized = node.subscription();
        for (var candidate : normalized == node ? List.of(node) : List.of(node, normalized)) {
            var base = candidate.canonicalSharedChain();
            if (retained == null) retained = attachedCapture(scope, candidate, base, fixed, guard);
            if (retained == null && required != null) {
                String chain = SourceCaptureIdentity.versionedSharedChain(base, required.artifactHash(), null);
                retained = attachedCapture(scope, candidate, chain, fixed, guard);
            }
            if (retained == null) continue;
            requireInheritedSettings(scope, node, candidate, retained.artifact(), retained.origin());
            if (required != null && !required.equals(retained.origin())
                    && !continuedOrigin(candidate, required, retained.origin(), retained.artifact())) {
                if (!ConnectorNoteOrigin.matches(required, node.connectorId(), retained.origin().artifactHash(),
                        node.settings(), normalized.nodeConfig())) throw settingsConflict(scope, node);
                requireInheritedSettings(scope, node, normalized, retained.artifact(), required);
            }
            return retained;
        }
        return null;
    }

    private record AttachedCapture(Binding binding, RequiredNoteOrigin origin, ConnectorRef artifact,
            SrsConsumerContext context, String captureId) {}

    private AttachedCapture attachedCapture(PipelineIntentScope scope, Node node, String canonical,
            RequiredNoteStore fixed, Runnable guard) {
        if (canonical == null) return null;
        var prep = MongoCaptureCancellation.readForStartup(captures.guardedBy(guard), cache, business(scope), SourceCaptureIdentity.sharedCapture(canonical)).orElse(null);
        if (prep == null) return null;
        var context = new SrsConsumerContext(new SrsConsumerKey(prep.chainId(), scope.pipelineId(), node.id()),
                scope.stateGeneration());
        var consumers = srs.srs(business(scope), guard).consumers();
        // A CONFIG preparation alone does not establish that this reader ever had a CACHE chain.
        var member = LegacySharedCapture.member(scope, node.id(), prep, consumers)
                .flatMap(candidate -> consumers.find(context.key())).orElse(null);
        if (member == null || member.detached() || !context.equals(member.context())) return null;
        if (!prep.canonicalChainId().equals(canonical)
                || !prep.sourceIdentityHash().equals(SourceCaptureIdentity.physical(node.connectorId(), node.settings())))
            throw fenced();
        var token = fixed.open(chainOwner(scope, canonical));
        var origin = fixed.origin(token);
        var artifact = connectors.resolveRetained(fixed, token, origin);
        if (node.connectorId().equals(origin.connectorId()) && LegacySharedCapture.defaultHandoff(canonical,
                node.canonicalSharedChain(), node.subscriptionChain(), origin, artifact, node.settings(), node.nodeConfig())) {
            var normalized = node.subscription();
            LegacySharedCapture.requireBase(scope, member, normalized.canonicalSharedChain(), origin.artifactHash(),
                    () -> sourceIdentity.apply(normalized.sourceResourceId()));
            requireInheritedSettings(scope, node, normalized, artifact, origin);
            node = normalized;
        }
        if (!ConnectorNoteOrigin.matches(origin, node.connectorId(), origin.artifactHash(), node.settings(), node.nodeConfig()))
            throw fenced();
        // A replacement may use the same canonical notes with a different physical chain.
        // That case is resolved directly by the capture coordinator from the existing member.
        var known = prep.chainId().equals(canonical)
                ? binding(node, origin.artifactHash(), token, prep.captureId(), prep.chainId(),
                        versionedChain(canonical) ? node.canonicalSharedChain() : canonical) : null;
        return new AttachedCapture(known, origin, artifact, context, prep.captureId());
    }

    private static boolean versionedChain(String chain) {
        return chain.startsWith("mcv-");
    }

    /** Versioned bindings without a base predate normalization. Their retained origin must still match. */
    static boolean usesAuthoredChain(Binding binding, String authored) {
        if (binding == null || binding.chainId() == null || authored == null) return false;
        if (binding.baseSharedChain() != null) return authored.equals(binding.baseSharedChain());
        String owner = binding.notes().owner().ownerId();
        return authored.equals(owner) || versionedChain(owner);
    }

    private static TapstateException settingsConflict(PipelineIntentScope scope, Node node) {
        return settingsConflict(scope, node, SourceCaptureIdentity.sharedCapture(node.sourceSharedChain()));
    }

    private static TapstateException settingsConflict(PipelineIntentScope scope, Node node, String capture) {
        return new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT,
                Map.of("source", node.sourceResourceId(), "capture", capture, "pipelines", scope.pipelineId()), null);
    }

    private Binding select(PipelineIntentScope scope, long revision, Node authored, Binding old,
            RequiredNoteStore fixed, Runnable guard) {
        var node = authored.forBinding(old);
        // A direct interval retains the shared member and its checkpoint in this generation.
        var returning = old != null && old.chainId() == null && node.canonicalSharedChain() != null
                ? publishedCapture(scope, authored, fixed, guard, true) : null;
        if (returning == null && old != null && old.chainId() == null && node.sourceSharedChain() != null
                && !node.sourceSharedChain().equals(node.canonicalSharedChain())) {
            throw settingsConflict(scope, node);
        }
        if (old != null && (node.canonicalSharedChain() == null) != (old.chainId() == null)) {
            var origin = fixed.origin(old.notes());
            var ref = connectors.resolveRetained(fixed, old.notes(), origin);
            boolean inherited = authored.nodeConfig() != null && !authored.nodeConfig().isEmpty()
                    && ConnectorNoteOrigin.inheritsNodeSettings(node.connectorId(), ref, node.settings(), authored.nodeConfig());
            if (returning == null && node != authored && !inherited) throw settingsConflict(scope, authored);
            if (!ConnectorNoteOrigin.matches(origin, node.connectorId(), old.sha256(), node.settings(), authored.nodeConfig())) {
                boolean equivalent = old.chainId() == null
                        ? inheritedOptions(authored.connectorId(), authored.settings(), authored.nodeConfig(), ref, origin) != null
                        : inherited && ConnectorNoteOrigin.matches(origin, node.connectorId(), old.sha256(), node.settings(), Map.of());
                if (!equivalent) throw rebuildRequired(scope);
            }
            if (returning != null) {
                if (!old.sha256().equals(returning.origin().artifactHash()))
                    throw settingsConflict(scope, authored, returning.captureId());
                return returning.binding();
            }
            if (node.canonicalSharedChain() != null && node.sourceSharedChain() != null && node.nodeConfig() != null)
                requireCompatibleSourceCapture(scope, node, ref, fixed, guard);
            return selectArtifactBinding(scope, revision, node, null, old.sha256(), fixed, guard);
        }
        if (old != null && old.chainId() != null) {
            requireRetainedCapture(scope, authored, old, fixed);
            return old;
        }

        var ref = old == null && node.sourceSharedChain() != null
                ? newSubscription(scope, authored, fixed, guard) : connectors.resolve(node.connectorId());
        connectors.retain(ref);
        var hash = ref.contentHash();
        if (old != null && old.connectorId().equals(node.connectorId()) && old.sha256().equals(hash)) return old;
        return selectArtifactBinding(scope, revision, node, old, hash, fixed, guard);
    }

    static Map<String, Object> inheritedOptions(String connectorId, Map<String, Object> settings,
            Map<String, Object> requested, ConnectorRef artifact, RequiredNoteOrigin origin) {
        if (requested == null || !(settings.get("preImage") instanceof Boolean value)) return null;
        var explicit = Map.<String, Object>of("preImage", value);
        if (!requested.isEmpty() && !requested.equals(explicit)) return null;
        // Prove the original spelling and the full effective configuration before reusing the private scope.
        var alternate = requested.isEmpty() ? explicit : Map.<String, Object>of();
        return ConnectorNoteOrigin.inheritsNodeSettings(connectorId, artifact, settings, explicit)
                && origin.equals(ConnectorNoteOrigin.capturePipeline(connectorId, artifact, settings, alternate))
                ? alternate : null;
    }

    private Map<String, Object> retainedDirectOptions(PipelineIntentScope scope, Binding binding, Map<String, Object> settings,
            Map<String, Object> requested, RequiredNoteOrigin origin, Runnable guard) {
        if (binding == null || binding.chainId() != null || !binding.sha256().equals(origin.artifactHash())
                || !binding.connectorId().equals(origin.connectorId())) return null;
        var artifact = connectors.resolve(binding.connectorId(), binding.sha256());
        var options = inheritedOptions(binding.connectorId(), settings, requested, artifact, origin);
        return options != null && LegacySharedCapture.published(scope, binding.nodeId(),
                srs.srs(business(scope), guard).consumers()).isPresent() ? options : null;
    }

    SourceCaptureResolution directOpening(PipelineIntentScope scope, Binding binding, SourceCaptureResolution selected,
            Runnable guard) {
        var config = selected.config();
        if (!(config.settings().get("preImage") instanceof Boolean)
                || !binding.connectorId().equals(config.connectorId())) return selected;
        var origin = notes.guardedBy(guard).originIfPresent(binding.notes()).orElse(null);
        if (origin == null || ConnectorNoteOrigin.matches(origin, config.connectorId(), binding.sha256(),
                config.settings(), config.nodeConfig())) return selected;
        var options = retainedDirectOptions(scope, binding, config.settings(), config.nodeConfig(), origin, guard);
        if (options == null) return selected;
        var retained = new io.tapstate.spi.capture.CaptureConfig(config.connectorId(), config.settings(), config.streams(),
                config.node(), config.sharedNotes(), options, config.directCoordinate());
        return new SourceCaptureResolution(selected.sourceId(), retained, selected.tables(), selected.srsKey(),
                selected.chainId(), selected.priorAuthoredChain());
    }

    private ConnectorRef newSubscription(PipelineIntentScope scope, Node authored, RequiredNoteStore fixed, Runnable guard) {
        var ref = subscriptionArtifact(scope, authored, connectors::resolve);
        var node = authored.subscription();
        if (node.nodeConfig() != null) requireCompatibleSourceCapture(scope, node, ref, fixed, guard);
        return ref;
    }

    static ConnectorRef subscriptionArtifact(PipelineIntentScope scope, Node authored,
            java.util.function.Function<String, ConnectorRef> resolve) {
        var node = authored.subscription();
        if (!node.sourceSharedChain().equals(node.canonicalSharedChain())) throw settingsConflict(scope, node);
        var ref = resolve.apply(node.connectorId());
        if (node != authored && !ConnectorNoteOrigin.inheritsNodeSettings(
                node.connectorId(), ref, node.settings(), authored.nodeConfig())) throw settingsConflict(scope, authored);
        return ref;
    }

    private Binding selectArtifactBinding(PipelineIntentScope scope, long revision, Node node, Binding old,
            String hash, RequiredNoteStore fixed, Runnable guard) {
        if (node.canonicalSharedChain() == null) {
            var owner = old == null ? node.privateOwner(scope)
                    : RequiredNoteOwner.forArtifact(scope.bindingVersion(), new PipelineNode(scope.pipelineId(), node.id()),
                            node.purpose(), scope.stateGeneration(), hash, revision);
            var token = old == null ? fixed.open(owner) : new RequiredNoteScope(owner, 1);
            return binding(node, hash, token, null, null);
        }
        var canonical = node.canonicalSharedChain();
        var capture = SourceCaptureIdentity.sharedCapture(canonical);
        var oldShared = MongoCaptureCancellation.readForStartup(captures.guardedBy(guard), cache, business(scope), capture).orElse(null);
        if (oldShared == null)
            return binding(node, hash, MongoCaptureCancellation.nextScope(captures, chainOwner(scope, canonical)), capture, canonical);
        var token = fixed.open(chainOwner(scope, oldShared.canonicalChainId()));
        var origin = startupOrigin(fixed, token, oldShared).orElseThrow(PipelineConnectorExecutions::noteScopeUnavailable);
        if (!origin.artifactHash().equals(hash)) throw settingsConflict(scope, node);
        // Replacement rings use the original note scope. The coordinator resolves their physical chain.
        if (oldShared.replacement()) return null;
        return binding(node, hash, token, capture, oldShared.chainId());
    }

    private void requireCompatibleSourceCapture(PipelineIntentScope scope, Node node,
            io.tapstate.adapters.pdk.ConnectorRef ref, RequiredNoteStore fixed, Runnable guard) {
        var existing = MongoCaptureCancellation.readForStartup(captures.guardedBy(guard), cache, business(scope),
                SourceCaptureIdentity.sharedCapture(node.sourceSharedChain()));
        if (existing.isEmpty()) return;
        var preparation = existing.orElseThrow();
        if (preparation.mode() != CapturePreparation.Mode.SHARED_SRS
                || !preparation.sourceIdentityHash().equals(SourceCaptureIdentity.physical(node.connectorId(), node.settings())))
            throw settingsConflict(scope, node, preparation.captureId());
        var token = fixed.open(chainOwner(scope, preparation.canonicalChainId()));
        var origin = startupOrigin(fixed, token, preparation).orElseThrow(PipelineConnectorExecutions::noteScopeUnavailable);
        if (ConnectorNoteOrigin.sourcePreImageMatches(origin, ref, node.settings(), node.nodeConfig())) {
            if (!origin.artifactHash().equals(ref.contentHash())) throw settingsConflict(scope, node);
            return;
        }
        var topology = srs.srs(business(scope), guard).consumers().attached(preparation.chainId());
        var pipelines = topology.consumers().stream().map(member -> member.context().key().pipelineId())
                .distinct().sorted().collect(java.util.stream.Collectors.joining(", "));
        throw new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT,
                Map.of("source", node.sourceResourceId(), "capture", preparation.captureId(),
                        "pipelines", pipelines.isEmpty() ? scope.pipelineId() : pipelines), null);
    }

    private Optional<RequiredNoteOrigin> startupOrigin(RequiredNoteStore fixed, RequiredNoteScope token,
            CapturePreparation preparation) {
        var origin = fixed.originIfPresent(token);
        // Only a new shared generation may have a reservation without an origin.
        if (origin.isEmpty() && initialOriginCanBePending(captures, token, preparation)) throw new OriginPending(preparation, token);
        return origin;
    }

    static boolean initialOriginCanBePending(CaptureStatePreparations captures, RequiredNoteScope token, CapturePreparation preparation) {
        return !preparation.replacement() && preparation.mode() == CapturePreparation.Mode.SHARED_SRS
                && token.equals(MongoCaptureCancellation.nextScope(captures, token.owner()));
    }

    static TapstateException noteScopeUnavailable() {
        return new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
    }

    /** A restart keeps the reader's exact capture and artifact until the reader is cleared. */
    private void requireRetainedCapture(PipelineIntentScope scope, Node authored, Binding old, RequiredNoteStore fixed) {
        var node = authored.forBinding(old);
        if (node.canonicalSharedChain() == null || old.chainId() == null) throw rebuildRequired(scope);
        var origin = fixed.origin(old.notes());
        String base = old.baseSharedChain() == null ? old.notes().owner().ownerId() : old.baseSharedChain();
        // Older versioned bindings stored only the derived chain. Their retained origin proves the settings.
        boolean unknownBase = old.baseSharedChain() == null && versionedChain(base);
        boolean legacy = node.legacySharedChain() != null && (unknownBase || node.legacySharedChain().equals(base))
                && ConnectorNoteOrigin.matchesLegacy(origin, node.connectorId(), old.sha256(), node.settings(), authored.nodeConfig());
        if (!legacy && (!(unknownBase || node.canonicalSharedChain().equals(base))
                || !ConnectorNoteOrigin.matches(origin, node.connectorId(), old.sha256(), node.settings(), node.nodeConfig())))
            throw rebuildRequired(scope);
        var ref = connectors.resolveRetained(fixed, old.notes(), origin);
        // A proven single-map binding predates separate node options.
        if (!legacy) requireInheritedSettings(scope, authored, node, ref, origin);
    }

    static void requireInheritedSettings(PipelineIntentScope scope, Node authored, Node node,
            ConnectorRef ref, RequiredNoteOrigin origin) {
        if (node != authored && (!ConnectorNoteOrigin.inheritsNodeSettings(
                node.connectorId(), ref, node.settings(), authored.nodeConfig())
                || !ConnectorNoteOrigin.sourcePreImageMatches(origin, ref, node.settings(), authored.nodeConfig())))
            throw settingsConflict(scope, authored);
    }

    static TapstateException rebuildRequired(PipelineIntentScope scope) {
        return new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED, Map.of("pipeline", scope.pipelineId()), null);
    }

    private void stagePrivate(Binding candidate, Binding old, Node node, RequiredNoteStore fixed,
            PipelineIntentScope scope, Runnable guard) {
        var origin = node.nodeConfig() == null
                ? ConnectorNoteOrigin.capture(candidate.connectorId(), candidate.sha256(), node.settings())
                : privateCaptureOrigin(candidate, old, node, fixed, scope, guard);
        if (old == null || old.notes().equals(candidate.notes())) {
            if (!fixed.prepareOrigin(candidate.notes(), origin).equals(origin)) throw fenced();
            connectors.markBound(fixed, candidate.notes(), origin);
        } else {
            var token = fixed.prepareArtifactBinding(candidate.notes().owner(), origin, old.notes());
            if (!token.equals(candidate.notes())) throw fenced();
        }
    }

    private RequiredNoteOrigin privateCaptureOrigin(Binding candidate, Binding old, Node node, RequiredNoteStore fixed,
            PipelineIntentScope scope, Runnable guard) {
        var retained = old == null || old.notes().equals(candidate.notes())
                ? fixed.originIfPresent(candidate.notes()).orElse(null) : fixed.origin(old.notes());
        if (retained == null) {
            return ConnectorNoteOrigin.capturePipeline(candidate.connectorId(),
                    connectors.resolve(candidate.connectorId(), candidate.sha256()), node.settings(), node.nodeConfig());
        }
        var next = new RequiredNoteOrigin(retained.connectorId(), candidate.sha256(), retained.settings());
        var previous = old == null ? candidate : old;
        if (!ConnectorNoteOrigin.matches(retained, candidate.connectorId(), previous.sha256(), node.settings(), node.nodeConfig())) {
            if (node.directSource() == null || !candidate.connectorId().equals(previous.connectorId())
                    || retainedDirectOptions(scope, previous, node.settings(), node.nodeConfig(), retained, guard) == null)
                throw fenced();
            // An ordinary direct upgrade must reproduce the private settings with both artifacts.
            if (!previous.equals(candidate) && (!directSources.apply(scope, guard).contains(node.id())
                    || inheritedOptions(candidate.connectorId(), node.settings(), node.nodeConfig(),
                            connectors.resolve(candidate.connectorId(), candidate.sha256()), next) == null)) throw fenced();
        }
        return next;
    }

    private Binding binding(Node node, String sha256, RequiredNoteScope token, String capture, String chain) {
        return binding(node, sha256, token, capture, chain, node.canonicalSharedChain());
    }

    private Binding binding(Node node, String sha256, RequiredNoteScope token, String capture, String chain, String base) {
        return new Binding(node.id(), node.purpose(), node.connectorId(),
                connectors.artifactVersion(node.connectorId(), sha256).orElseThrow(PipelineConnectorExecutions::fenced),
                sha256, token, capture, chain, base);
    }

    static RequiredNoteOwner chainOwner(PipelineIntentScope scope, String chain) {
        return new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain, RequiredNoteOwner.Kind.CHAIN, chain, 0);
    }

    static String discriminator(PipelineIntentScope scope, long revision) {
        return scope.pipelineId() + ":" + scope.stateGeneration() + ":" + revision;
    }

    static CacheBusinessScope business(PipelineIntentScope scope) {
        return new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
    }

    private ConnectorBindingStore store(Runnable guard) {
        return intents.guardedBy(guard).connectorBindings();
    }

    private static Binding find(List<Binding> bindings, String node, PipelineNode.Purpose purpose) {
        return bindings.stream().filter(binding -> binding.nodeId().equals(node) && binding.purpose() == purpose)
                .findFirst().orElse(null);
    }

    private static TapstateException fenced() {
        return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }
}
