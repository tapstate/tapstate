package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.SharedReplicaInputs;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.*;

import java.util.*;
import java.util.function.Supplier;

/** Uses the admitted CACHE and original CONFIG for published Source management. */
final class NativeSrsManagement implements SrsManagementViews {
    private final MongoConfigurationDomain configuration;
    private final StorageRuntime.Bound bound;
    private final ThreeLayerStorePort port;
    private final Runnable active;
    private final Supplier<SrsStores> srs;
    private final NativeSrsReplicaCoordinator replicas;

    private record Binding(CapturePreparation preparation, boolean override, Set<String> dependents) { }

    NativeSrsManagement(MongoConfigurationDomain configuration, StorageRuntime.Bound bound, ThreeLayerStorePort port,
            Runnable active, Supplier<SrsStores> srs, NativeSrsReplicaCoordinator replicas) {
        this.configuration = configuration;
        this.bound = bound;
        this.port = port;
        this.active = active;
        this.srs = srs;
        this.replicas = replicas;
    }

    @Override public List<Source> sources(int offset, int limit) {
        var sources = savedSources();
        var page = sources.stream().sorted(Comparator.comparing(SourceResource::id)).skip(offset).limit(limit).toList();
        if (page.isEmpty()) return List.of();

        var captures = page.stream().collect(java.util.stream.Collectors.toMap(SourceResource::id, NativeSrsManagement::canonicalCapture));
        var scope = scope();
        var preparations = configuration.capturePreparations().readForSources(scope, captures);
        var claimKeys = new HashMap<String, WorkloadClaimKey>();
        preparations.values().forEach(capture -> claimKeys.put(capture.captureId(),
                new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CAPTURE, capture.captureId())));
        var claims = claimKeys.isEmpty() ? Map.<WorkloadClaimKey, WorkloadClaimReading>of()
                : port.workloadClaims().readAll(claimKeys.values());
        var chainIds = preparations.values().stream().map(CapturePreparation::chainId)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        var chains = chainIds.isEmpty() ? Map.<String, SrsChainStore.Status>of() : srs.get().chains().statuses(chainIds);
        var replicaCounts = configuration.srsReplicaSettings().countEnabled(captures);
        var enabled = enabledCaptures(sources);
        return page.stream().map(source -> {
            var captureId = captures.get(source.id());
            var preparation = preparations.get(source.id());
            var chain = preparation == null ? null : chains.get(preparation.chainId());
            var claim = preparation == null ? null : claims.get(claimKeys.get(preparation.captureId()));
            boolean capturing = chain != null && captureId.equals(chain.captureId()) && !chain.trimOnly() && liveClaim(claim);
            return summary(source, captureId, () -> enabled, capturing, chain != null && chain.checkpointed(),
                    replicaCounts.getOrDefault(source.id(), 0L));
        }).toList();
    }

    @Override public Optional<Source> source(String id) {
        return saved(id).map(source -> summary(source, () -> enabledCaptures(savedSources())));
    }

    private List<SourceResource> savedSources() {
        return port.artifacts().list().stream().filter(SourceResource.class::isInstance)
                .map(SourceResource.class::cast).toList();
    }

    private static Set<String> enabledCaptures(List<SourceResource> sources) {
        return sources.stream().filter(NativeSrsManagement::logsEnabled).map(NativeSrsManagement::canonicalCapture)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private static boolean logsEnabled(SourceResource source) {
        return source.srsEnabled() && (source.mode() == SourceMode.CDC
                || source.mode() == null && source.srs() != null && Boolean.TRUE.equals(source.srs().enabled()));
    }

    private Source summary(SourceResource saved, Supplier<Set<String>> enabledCaptures) {
        String captureId = canonicalCapture(saved);
        var capture = preparation(saved, captureId);
        var running = capture.flatMap(value -> port.workloadClaims().read(
                        new WorkloadClaimKey(scope().clusterId(), WorkloadClaimType.CAPTURE, value.captureId())))
                .filter(NativeSrsManagement::liveClaim);
        var chain = capture.flatMap(value -> srs.get().chains().load(value.chainId()));
        boolean capturing = running.isPresent() && chain.isPresent()
                && srs.get().chains().retentionPolicy(chain.orElseThrow().miningChainId()).filter(SrsRetentionPolicy::trimOnly).isEmpty();
        return summary(saved, captureId, enabledCaptures, capturing, chain.filter(value -> value.checkpoint() != null).isPresent(),
                configuration.srsReplicaSettings().countEnabled(saved.id(), captureId));
    }

    private static boolean liveClaim(WorkloadClaimReading claim) {
        return claim != null && claim.leased();
    }

    private Source summary(SourceResource saved, String captureId, Supplier<Set<String>> enabledCaptures,
            boolean capturing, boolean checkpointed, long replicas) {
        boolean enabled = logsEnabled(saved);
        // A peer can keep the physical capture alive after this Source has detached.
        boolean stopping = !enabled && capturing && (port.isSourceLogAttached(saved.id(), captureId)
                || !enabledCaptures.get().contains(captureId));
        LogState state = stopping ? LogState.STOPPING : LogState.STOPPED;
        if (enabled) state = capturing && checkpointed ? LogState.RUNNING : LogState.STARTING;
        var failure = port.srsLogFailure(saved.id(), captureId);
        if (enabled && failure != null && failure.stopped()) state = LogState.FAILED;
        String retention = saved.srs() == null ? null : saved.srs().retention();
        return new Source(saved.id(), captureId, enabled, state, retention == null ? "7d" : retention,
                replicas, failure == null ? null : failure.failure());
    }

    @Override public List<Table> tables(String source, String capture, int offset, int limit) {
        var saved = saved(source).orElse(null);
        if (saved == null) return List.of();
        var boundCapture = preparation(saved, capture).orElse(null);
        if (boundCapture == null && !canonicalCapture(saved).equals(capture)) return List.of();
        var schema = discovered(saved);
        if (schema == null) return List.of();
        var page = schema.tables().stream().sorted(Comparator.comparing(SourceTable::name)).skip(offset).limit(limit).toList();
        if (page.isEmpty()) return List.of();
        var identities = page.stream().map(table -> identity(saved, capture, table.name())).toList();
        var settings = configuration.srsReplicaSettings().getAll(identities);
        var controls = bound.cache().srsReplicaControls(scope(), active).loadAll(identities.stream().map(this::physical).toList());
        var names = page.stream().map(SourceTable::name).collect(java.util.stream.Collectors.toUnmodifiableSet());
        var rings = new HashMap<String, String>();
        if (boundCapture != null) {
            var chain = boundCapture.chainId();
            for (String table : srs.get().chains().servingTables(chain, capture, names)) {
                rings.put(table, SrsRingbuffer.ringName(chain, table));
            }
        }
        var times = srs.get().log().lastDurableTimes(Set.copyOf(rings.values()));
        var result = new ArrayList<Table>(page.size());
        for (var id : identities) {
            var wanted = settings.get(id);
            var held = controls.get(physical(id));
            var failure = wanted != null && wanted.enabled() && replicas != null ? replicas.failure(physical(id)) : null;
            var state = failure == null ? replicaState(wanted, held) : ReplicaState.FAILED;
            boolean rebuild = wanted != null && held != null && wanted.keyVersion() != held.keyVersion();
            result.add(new Table(id.table(), rings.containsKey(id.table()), state, acknowledged(held),
                    times.get(rings.getOrDefault(id.table(), "")), held == null ? null : held.catchUpThrough(), rebuild, failure));
        }
        return List.copyOf(result);
    }

    @Override public Set<String> dependents(String source, String capture, String table) {
        var saved = saved(source).orElse(null);
        if (saved == null) return Set.of();
        var store = configuration.srsReplicaSettings();
        long revision = store.configurationRevision();
        var binding = binding(saved, capture, table, true);
        if (binding == null || binding.override() && (loadControl(saved, capture, table) == null
                || store.configurationRevision() != revision)) return Set.of();
        return binding.dependents();
    }

    private Binding binding(SourceResource source, String requested, String table, boolean withDependents) {
        var preparation = preparation(source, requested).orElse(null);
        boolean override = preparation == null;
        if (!override && !withDependents) return new Binding(preparation, false, Set.of());
        if (override) {
            preparation = configuration.capturePreparations().read(scope(), requested).orElse(null);
            if (preparation == null || preparation.mode() != CapturePreparation.Mode.SHARED_SRS) return null;
        }

        var resources = new LinkedHashMap<String, Resource>();
        port.artifacts().list().forEach(value -> resources.put(value.id(), value));
        if (!source.equals(resources.get(source.id()))) return null;
        var dependents = new TreeSet<String>();
        boolean proved = !override;
        for (var value : resources.values()) {
            if (!(value instanceof PipelineResource pipeline)
                    || pipeline.sources().stream().noneMatch(node -> node.id().equals(source.id()))) continue;
            ConnectorRunBindings retained = null;
            boolean readBinding = false;
            var dependencyNodes = withDependents
                    ? SharedReplicaInputs.resolve(pipeline, resources).stream()
                            .filter(input -> input.table() == null || input.table().equals(table))
                            .map(SharedReplicaInputs.Dependency::node).collect(java.util.stream.Collectors.toSet())
                    : Set.<String>of();
            for (var node : pipeline.sources()) {
                if (!node.id().equals(source.id()) || node instanceof SourceRef.Spec spec && Boolean.FALSE.equals(spec.srs())
                        || !override && !dependencyNodes.contains(node.binding())) continue;
                String chain = PipelineSourceConfig.chain(node, source);
                if (!override && !chain.equals(PipelineSourceConfig.chain(SourceRef.bare(source.id()), source))) continue;
                if (override && !preparation.sourceIdentityHash().equals(
                        SourceCaptureIdentity.physical(source.connector(), PipelineSourceConfig.settings(node, source)))) continue;
                if (!readBinding) {
                    retained = configuration.intents().connectorBindings().loadCurrent(pipeline.id()).orElse(null);
                    readBinding = true;
                }
                var capture = retained == null ? null : retained.find(node.binding(), PipelineNode.Purpose.CAPTURE).orElse(null);
                var selected = SourceCaptureResolution.forSelectedTables(pipeline, node, source, List.of(table))
                        .orElseThrow().forNativeScope(pipeline, source);
                Supplier<SrsConsumerStore> consumers = () -> srs.get().consumers();
                if (capture == null) {
                    var original = port.scope(pipeline.id());
                    var member = LegacySharedCapture.published(original, selected.sourceId(), consumers.get());
                    if (onAnotherLog(member, preparation)) continue;
                    var held = retainedReader(pipeline, source, original, selected, member);
                    if (held.isPresent()) chain = held.orElseThrow().preparation().canonicalChainId();
                } else if (preparation.canonicalChainId().equals(selected.config().directCoordinate())) {
                    if (!retained.scope().equals(port.scope(pipeline.id()))
                            || LegacySharedCapture.find(retained.scope(), selected, preparation, consumers).isEmpty()) continue;
                    chain = preparation.canonicalChainId();
                }
                if (!matchesPublishedBinding(preparation, chain, source.connector(), capture)
                        && !(capture != null && matchesPublishedBinding(preparation,
                                PipelineSourceConfig.authoredChain(node, source), source.connector(), capture))) continue;
                proved = true;
                if (dependencyNodes.contains(node.binding())) dependents.add(pipeline.id());
                if (!withDependents) return new Binding(preparation, override, Set.of());
            }
        }
        return proved ? new Binding(preparation, override, Set.copyOf(dependents)) : null;
    }

    private Optional<LegacySharedCapture.Retained> retainedReader(PipelineResource pipeline, SourceResource source,
            PipelineIntentScope original, SourceCaptureResolution selected, Optional<SrsConsumerMembership> member) {
        return LegacySharedCapture.retained(original, selected, id -> configuration.capturePreparations().read(scope(), id),
                () -> srs.get().consumers(), configuration::requiredNotes,
                () -> configuration.cacheRecoveries().readForCaptureStartup(pipeline.id())
                        .filter(summary -> summary.targetScope().equals(original)).isPresent(),
                () -> configuration.retainedCaptureSourceBinding(source.id()).map(SourceBindingSnapshot::identity), member);
    }

    private static boolean onAnotherLog(Optional<SrsConsumerMembership> member, CapturePreparation preparation) {
        return member.isPresent() && !member.get().context().key().miningChainId().equals(preparation.chainId());
    }

    private static boolean matchesPublishedBinding(CapturePreparation preparation, String baseChain, String connector,
            ConnectorRunBindings.Binding capture) {
        if (capture == null) return preparation.canonicalChainId().equals(baseChain)
                && preparation.captureId().equals(SourceCaptureIdentity.sharedCapture(baseChain));
        return preparation.captureId().equals(capture.captureId()) && preparation.chainId().equals(capture.chainId())
                && connector.equals(capture.connectorId())
                && (preparation.canonicalChainId().equals(baseChain) || baseChain.equals(capture.baseSharedChain())
                        || preparation.canonicalChainId().equals(
                                SourceCaptureIdentity.versionedSharedChain(baseChain, capture.sha256(), null)));
    }

    Optional<CapturePreparation> tableLogPreparation(String source, String capture, String table) {
        var saved = saved(source).orElse(null);
        if (saved == null) return Optional.empty();
        var store = configuration.srsReplicaSettings();
        long revision = store.configurationRevision();
        var binding = binding(saved, capture, table, false);
        if (binding == null || loadControl(saved, capture, table) == null
                || store.configurationRevision() != revision) return Optional.empty();
        return Optional.of(binding.preparation());
    }

    private SrsReplicaControl loadControl(SourceResource source, String capture, String table) {
        return bound.cache().srsReplicaControls(scope(), active).load(physical(identity(source, capture, table))).orElse(null);
    }

    @Override public Optional<Replica> replica(String source, String capture, String table, DataBrowser browser) {
        var saved = saved(source).orElse(null);
        if (saved == null) return Optional.empty();
        var settingsStore = configuration.srsReplicaSettings();
        long revision = settingsStore.configurationRevision();
        var binding = binding(saved, capture, table, true);
        if (binding == null) return Optional.empty();
        var id = identity(saved, capture, table);
        var settings = settingsStore.get(id).orElse(null);
        var control = loadControl(saved, capture, table);
        if (binding.override() && (control == null || settingsStore.configurationRevision() != revision)) return Optional.empty();
        var state = replicaState(settings, control);
        var failure = settings != null && settings.enabled() && replicas != null ? replicas.failure(physical(id)) : null;
        if (failure != null) state = ReplicaState.FAILED;
        var cache = cacheConnection();
        DataBrowserTableInfo statistics = null;
        if (browser != null && control != null && control.phase() != SrsReplicaControl.Phase.RESERVED) {
            try {
                statistics = browser.stats(cache, control.collection());
            } catch (TapstateException unavailable) {
                // PDK table information may be unavailable for a retained physical name.
            }
        }
        var linked = binding.dependents();
        boolean rebuild = settings != null && control != null && settings.keyVersion() != control.keyVersion();
        var actions = new ArrayList<String>();
        if (!binding.override()) {
            if (settings == null) actions.add("selectKey");
            else actions.add(settings.enabled() ? "disable" : "enable");
        }
        if (settings != null && canRebuild(settings, control, failure != null)) actions.add("rebuild");
        return Optional.of(new Replica(table, capture, state, settings == null ? null : settings.rowKey(),
                settings == null ? null : settings.keyVersion(), acknowledged(control), control == null ? null : control.catchUpThrough(),
                rebuild, control == null ? null : control.collection(), statistics, linked.size(), List.copyOf(actions),
                failure, control == null ? null : control.generation(), revision));
    }

    @Override public Optional<Replica> update(String source, String capture, String table, boolean enabled,
            SrsReplicaSettingsStore.RowKey key, Long expectedKeyVersion, DataBrowser browser) {
        var store = configuration.srsReplicaSettings();
        long revision = store.configurationRevision();
        var saved = saved(source).orElse(null);
        if (saved == null) return Optional.empty();
        boolean override = preparation(saved, capture).isEmpty();
        var schema = override ? null : discovered(saved);
        var model = schema == null ? null : schema.tables().stream().filter(value -> value.name().equals(table)).findFirst().orElse(null);
        if (model == null) {
            // A versioned first join can still resolve through the Source while its table has disappeared.
            if (enabled || key != null || expectedKeyVersion == null || canonicalCapture(saved).equals(capture))
                return Optional.empty();
            var historical = identity(saved, capture, table);
            return disableHistoricalReplica(saved, historical, store.get(historical).orElse(null), expectedKeyVersion, revision);
        }
        var id = identity(saved, capture, table);
        var previous = store.get(id).orElse(null);
        Long keyVersion = previous == null ? null : previous.keyVersion();
        if (!Objects.equals(expectedKeyVersion, keyVersion)) throw ThreeLayerStorePort.refused();
        var desiredKey = key == null && previous != null ? previous.rowKey() : key;
        if (desiredKey == null && !model.primaryKey().isEmpty())
            desiredKey = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, model.primaryKey());
        if (desiredKey == null || !model.fields().stream().map(SourceField::name).toList().containsAll(desiredKey.fields())
                || desiredKey.kind() == SrsReplicaSettingsStore.KeyKind.DISCOVERED && !model.primaryKey().equals(desiredKey.fields()))
            throw new TapstateException(IoError.DOCUMENT_INVALID, Map.of("id", source, "field", "replicaRowKey"), null);
        if (enabled) NativeSrsReplicaCoordinator.requireImageAdmission(id, desiredKey);
        var linked = dependents(source, capture, table);
        boolean changesExistingKey = previous != null && !previous.rowKey().equals(desiredKey);
        if (changesExistingKey && !linked.isEmpty() || !enabled && linked.stream().anyMatch(this::activeConsumer))
            throw new TapstateException(IoError.SRS_REPLICA_IN_USE, Map.of("source", source, "table", table, "pipelines", linked), null);
        if (store.compareAndSave(id, revision, enabled, desiredKey).isEmpty()) throw ThreeLayerStorePort.refused();
        return replica(source, capture, table, browser);
    }

    private boolean neverStarted(PipelineIntentScope scope) {
        String id = scope.pipelineId();
        return scope.stateGeneration() == 1 && configuration.preparations().read(id)
                .filter(preparation -> preparation.pipelineId().equals(id)
                        && preparation.stateGeneration() == scope.stateGeneration()
                        && preparation.phase() == PipelinePreparation.Phase.UNASSIGNED).isPresent()
                && port.desired().read(id).isEmpty() && port.state().read(id).isEmpty()
                && port.workloadClaims().read(new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, id))
                        .filter(NativeSrsManagement::liveClaim).isEmpty();
    }

    private static boolean ownsVersion(CapturePreparation preparation, String base, String connector,
            ConnectorRunBindings.Binding binding) {
        return LegacySharedCapture.provesBase(binding, base) && matchesPublishedBinding(preparation, base, connector, binding);
    }

    /** A cleared reader loses its published binding. Require the original shared input
     * and the same CONFIG and CACHE identities before retiring its existing replica. */
    private Optional<Replica> disableHistoricalReplica(SourceResource source, SrsReplicaSettingsStore.Identity id,
            SrsReplicaSettingsStore.Settings previous, long expectedVersion, long revision) {
        if (previous == null || !previous.enabled() || !id.equals(previous.identity())) return Optional.empty();
        var preparation = configuration.capturePreparations().read(scope(), id.binding()).orElse(null);
        if (preparation == null || !scope().equals(preparation.scope()) || preparation.mode() != CapturePreparation.Mode.SHARED_SRS
                || !id.binding().equals(preparation.captureId())
                || !id.binding().equals(SourceCaptureIdentity.sharedCapture(preparation.canonicalChainId()))) return Optional.empty();
        var control = loadControl(source, id.binding(), id.table());
        if (control == null || !control.id().equals(physical(id))) return Optional.empty();
        var resources = new LinkedHashMap<String, Resource>();
        port.artifacts().list().forEach(value -> resources.put(value.id(), value));
        if (!source.equals(resources.get(source.id()))) return Optional.empty();
        var readers = new TreeSet<String>();
        boolean explicitTable = false;
        for (var resource : resources.values()) {
            if (!(resource instanceof PipelineResource pipeline)
                    || pipeline.sources().stream().noneMatch(node -> node.id().equals(source.id()))) continue;
            for (var input : SharedReplicaInputs.resolve(pipeline, resources)) {
                if (input.table() != null && !id.table().equals(input.table())) continue;
                var node = pipeline.sourceReference(input.node());
                if (!source.id().equals(node.id())
                        || !preparation.sourceIdentityHash().equals(SourceCaptureIdentity.physical(
                                source.connector(), PipelineSourceConfig.settings(node, source)))) continue;
                var original = port.scope(pipeline.id());
                var roster = configuration.intents().connectorBindings().loadCurrent(pipeline.id());
                var binding = roster.filter(current -> current.scope().equals(original))
                        .flatMap(current -> current.find(node.binding(), PipelineNode.Purpose.CAPTURE)).orElse(null);
                Supplier<SrsConsumerStore> consumers = () -> srs.get().consumers();
                var history = consumers.get().forPipeline(original);
                var member = LegacySharedCapture.published(original, node.binding(), history);
                String base = PipelineSourceConfig.authoredChain(node, source);
                if (base.equals(preparation.canonicalChainId())) {
                    if (node.nodeConfig().isEmpty()
                            || member.isEmpty() && roster.isEmpty() && neverStarted(original)) continue;
                    if (onAnotherLog(member, preparation)) {
                        // A published handoff proves ownership of its predecessor. An independent peer does not.
                        var successor = member.orElseThrow();
                        if (!LegacySharedCapture.provesBase(binding, base) || !source.connector().equals(binding.connectorId())
                                || !successor.context().key().miningChainId().equals(binding.chainId())
                                || !successor.tables().contains(id.table())) continue;
                        // An upgrade from an independent first join has the same base. Require the exact predecessor.
                        var key = new SrsConsumerKey(preparation.chainId(), pipeline.id(), node.binding());
                        var prior = new SrsConsumerContext(key, original.stateGeneration());
                        // A first-revision detach can fence an input that never attached.
                        if (binding.chainId().equals(SourceCaptureIdentity.versionedSharedChain(base, binding.sha256(), null))
                                || history.stream().noneMatch(row -> row.context().equals(prior)
                                        && row.detached() && row.revision() > 1)) continue;
                    }
                } else if (onAnotherLog(member, preparation)) continue;
                else if (preparation.canonicalChainId().equals(PipelineSourceConfig.directCoordinate(node, source))) {
                    var selected = SourceCaptureResolution.forSelectedTables(pipeline, node, source, List.of(id.table()))
                            .orElseThrow().forNativeScope(pipeline, source);
                    if (LegacySharedCapture.find(original, selected, preparation, consumers)
                            .filter(value -> value.member().tables().contains(id.table())).isEmpty()
                            || !matchesPublishedBinding(preparation, preparation.canonicalChainId(), source.connector(), binding))
                        continue;
                } else if (binding == null && preparation.canonicalChainId().startsWith("mcv-")) {
                    if (roster.isPresent() && (!roster.get().scope().equals(original) || roster.get().handoff() != null))
                        continue;
                    if (LegacySharedCapture.member(original, node.binding(), preparation, consumers.get())
                            .filter(reader -> reader.tables().contains(id.table())).isEmpty()) continue;
                    var selected = SourceCaptureResolution.forSelectedTables(pipeline, node, source, List.of(id.table()))
                            .orElseThrow().forNativeScope(pipeline, source);
                    if (retainedReader(pipeline, source, original, selected, member)
                            .filter(held -> held.preparation().equals(preparation)
                                    && held.member().tables().contains(id.table())).isEmpty()) continue;
                } else if (!ownsVersion(preparation, base, source.connector(), binding)
                        && !ownsVersion(preparation, PipelineSourceConfig.chain(node, source), source.connector(), binding)) continue;
                readers.add(pipeline.id());
                if (id.table().equals(input.table()) && SourceTableSelection.selectsTableName(source, id.table()))
                    explicitTable = true;
            }
        }
        if (readers.isEmpty()) return Optional.empty();
        // A renamed table can disappear from discovery. A wildcard alone cannot name the old input.
        if (!explicitTable) {
            var schema = discovered(source);
            if (schema == null || schema.tables().stream().noneMatch(table -> id.table().equals(table.name())))
                return Optional.empty();
        }
        var stores = srs.get();
        var attached = stores.consumers().attachedWithChain(preparation.chainId(), stores.chains());
        if (!id.binding().equals(attached.chain().captureId()) || !scope().equals(attached.topology().scope())
                || !preparation.chainId().equals(attached.chain().miningChainId())) return Optional.empty();
        var peers = attached.topology().consumers().stream()
                .filter(member -> member.tables().contains(id.table()))
                .collect(java.util.stream.Collectors.groupingBy(member -> member.context().key().pipelineId()));
        peers.forEach((reader, members) -> {
            if (!readers.contains(reader) && (!(resources.get(reader) instanceof PipelineResource pipeline)
                    || !independentOfReplica(pipeline, members, id, resources))) readers.add(reader);
        });
        // A stopped capture cannot reconcile a requested rebuild or key change.
        // Disable only the current settings, leaving the old rows and progress intact.
        boolean pendingChange = control.keyVersion() == expectedVersion - 1
                && control.phase() == SrsReplicaControl.Phase.READY && control.pendingWrite() == null;
        if (previous.keyVersion() != expectedVersion || control.keyVersion() != expectedVersion && !pendingChange)
            throw ThreeLayerStorePort.refused();
        for (String reader : readers) {
            if (port.state().read(reader).filter(state -> StateJson.parse(state.stateJson()) == PipelineState.STOPPED).isEmpty()
                    || port.desired().read(reader).filter(intent -> intent.targetState() != PipelineState.STOPPED).isPresent())
                throw new TapstateException(IoError.SRS_REPLICA_IN_USE,
                        Map.of("source", source.id(), "table", id.table(), "pipelines", readers), null);
        }
        var store = configuration.srsReplicaSettings();
        if (store.compareAndSave(id, revision, false, previous.rowKey()).isEmpty()) throw ThreeLayerStorePort.refused();
        return Optional.of(new Replica(id.table(), id.binding(), ReplicaState.DISABLED, previous.rowKey(), expectedVersion,
                acknowledged(control), control.catchUpThrough(), pendingChange, control.collection(), null, readers.size(),
                List.of(), null, control.generation(), store.configurationRevision()));
    }

    // Membership proves log access only. Exclude a peer only when its retained inputs still
    // identify the published definition, source node and table.
    private boolean independentOfReplica(PipelineResource pipeline, List<SrsConsumerMembership> members,
            SrsReplicaSettingsStore.Identity id, Map<String, Resource> resources) {
        var original = port.scope(pipeline.id());
        if (members.stream().anyMatch(member -> original.stateGeneration() != member.context().stateGeneration())) return false;
        var inputs = bound.cache().retainedSourceRoutes(original, active);
        if (!inputs.pipelineHash().equals(CanonicalHash.of(pipeline))) return false;
        var dependencies = SharedReplicaInputs.resolve(pipeline, resources);
        for (var member : members) {
            String alias = member.context().key().sourceId();
            var node = pipeline.sources().stream().filter(ref -> ref.binding().equals(alias)).findFirst().orElse(null);
            if (node == null || !(resources.get(node.id()) instanceof SourceResource source)
                    || !CanonicalHash.of(source).equals(inputs.sourceHashes().get(alias))
                    || !inputs.selectedTables().getOrDefault(alias, Set.of()).contains(id.table())) return false;
            if (!source.id().equals(id.sourceId())) continue;
            // A referenced transform can change independently of the Pipeline hash.
            if (pipeline.transforms() != null && pipeline.transforms().stream().anyMatch(Step.Use.class::isInstance)) return false;
            if (dependencies.stream().anyMatch(input -> input.node().equals(alias)
                    && (input.table() == null || id.table().equals(input.table())))) return false;
        }
        return true;
    }

    @Override public Optional<Replica> rebuild(String source, String capture, String table, long expectedKeyVersion,
            long expectedGeneration, long revision, DataBrowser browser) {
        var saved = saved(source).orElse(null);
        if (saved == null) return Optional.empty();
        var settingsStore = configuration.srsReplicaSettings();
        long proofRevision = settingsStore.configurationRevision();
        var binding = binding(saved, capture, table, true);
        if (binding == null) return Optional.empty();
        var identity = identity(saved, capture, table);
        var control = loadControl(saved, capture, table);
        if (binding.override() && control == null) return Optional.empty();
        var settings = settingsStore.get(identity).orElseThrow(ThreeLayerStorePort::refused);
        var physical = physical(identity);
        if (control == null || proofRevision != revision
                || settings.keyVersion() != expectedKeyVersion || control.generation() != expectedGeneration
                || !canRebuild(settings, control, replicas != null && replicas.failure(physical) != null))
            throw ThreeLayerStorePort.refused();
        var linked = binding.dependents();
        if (linked.stream().anyMatch(this::activeConsumer))
            throw new TapstateException(IoError.SRS_REPLICA_IN_USE, Map.of("source", source, "table", table, "pipelines", linked), null);
        if (settingsStore.requestRebuild(settings, revision).isEmpty()) throw ThreeLayerStorePort.refused();
        return replica(source, capture, table, browser);
    }

    private static boolean canRebuild(SrsReplicaSettingsStore.Settings settings, SrsReplicaControl control, boolean failed) {
        return control != null && settings.enabled() && settings.keyVersion() == control.keyVersion()
                && control.pendingWrite() == null && (control.phase() == SrsReplicaControl.Phase.READY || failed);
    }

    private boolean activeConsumer(String pipeline) {
        return port.state().read(pipeline).filter(value -> {
            var state = StateJson.parse(value.stateJson());
            return state == PipelineState.RUNNING || state == PipelineState.PAUSED;
        }).isPresent() || port.desired().read(pipeline).filter(value -> value.targetState() == PipelineState.RUNNING).isPresent();
    }

    private Optional<SourceResource> saved(String id) {
        return port.artifacts().get(id).filter(SourceResource.class::isInstance).map(SourceResource.class::cast);
    }

    private Optional<CapturePreparation> preparation(SourceResource source, String capture) {
        return configuration.capturePreparations().readForSource(scope(), source.id(), capture);
    }

    private SourceModel discovered(SourceResource source) { return SourceDiscovery.matched(port.schemas().get(source.id()), source); }

    private static String canonicalCapture(SourceResource source) {
        return SourceCaptureIdentity.sharedCapture(PipelineSourceConfig.chain(SourceRef.bare(source.id()), source));
    }

    static SrsReplicaSettingsStore.Identity identity(SourceResource source, String capture, String table) {
        return new SrsReplicaSettingsStore.Identity(source.id(), capture,
                source.config().get("database") instanceof String database ? database : "",
                source.config().get("schema") instanceof String schema ? schema : "", table);
    }

    private SrsReplicaId physical(SrsReplicaSettingsStore.Identity identity) {
        return new SrsReplicaId(scope(), identity.sourceId(), identity.binding(), identity.database(), identity.schema(), identity.table());
    }

    private CacheBusinessScope scope() { return bound.preparation().businessScope(); }

    ConnectionConfig cacheConnection() {
        var cache = bound.binding().cache();
        var settings = new LinkedHashMap<String, Object>();
        settings.put("isUri", true);
        settings.put("uri", cache.uri());
        settings.put("database", cache.database());
        if (cache.caPem() != null) settings.put(io.tapstate.control.core.StorageSetupService.CA_BUNDLE_FIELD, cache.caPem());
        return new ConnectionConfig("srs-cache", cache.kind() == StorageBinding.Connection.Kind.ATLAS ? "mongodb-atlas" : "mongodb", settings);
    }

    private static ReplicaState replicaState(SrsReplicaSettingsStore.Settings settings, SrsReplicaControl control) {
        if (settings == null) return ReplicaState.EXCLUDED;
        if (!settings.enabled()) return ReplicaState.DISABLED;
        if (control == null || control.phase() == SrsReplicaControl.Phase.RESERVED
                || settings.keyVersion() != control.keyVersion()) return ReplicaState.BUILDING;
        if (control.writer() == null && control.phase() != SrsReplicaControl.Phase.READY) return ReplicaState.WAITING_FOR_WRITER;
        return switch (control.phase()) {
            case RESERVED, CLEARING, BUILDING -> ReplicaState.BUILDING;
            case CATCHING_UP -> ReplicaState.CATCHING_UP;
            case READY -> ReplicaState.READY;
        };
    }

    private static Long acknowledged(SrsReplicaControl control) {
        return control == null || control.acknowledgedThrough() < 0 ? null : control.acknowledgedThrough();
    }
}
