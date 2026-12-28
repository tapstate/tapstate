package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoTargetCatalogProbe;
import io.tapstate.adapters.pdk.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.store.*;
import java.util.Map;
import java.util.Objects;

/** Member-local CONFIG notes and CACHE receipts, resolved only for the coordinates shipped by the original run. */
final class ScopedSinkStateProvider {
    private static final String KEY="tapstate.sink.configured-state";
    private final PipelineStoreViews cache;
    private final RequiredNoteStore notes;
    ScopedSinkStateProvider(PipelineStoreViews cache,RequiredNoteStore notes){this.cache=Objects.requireNonNull(cache,"cache");this.notes=Objects.requireNonNull(notes,"notes");}
    static void bind(Config config,PipelineStoreViews cache,RequiredNoteStore notes){if(config.getUserContext().putIfAbsent(KEY,new ScopedSinkStateProvider(cache,notes))!=null)throw fenced();}
    static ScopedSinkStateProvider of(HazelcastInstance member){if(member.getUserContext().get(KEY)instanceof ScopedSinkStateProvider provider)return provider;throw fenced();}
    @FunctionalInterface interface Operations {io.tapstate.spi.capture.SourceOperationObserver open(ConfiguredSinkRun run,SinkConfig config,String slot,Runnable guard,Runnable local,WriterStartup startup);}
    private final java.util.concurrent.atomic.AtomicReference<Operations> operations=new java.util.concurrent.atomic.AtomicReference<>(
            (run,config,slot,guard,local,startup)->io.tapstate.spi.capture.SourceOperationObserver.NONE);
    void observeOperations(Operations observer){operations.set(Objects.requireNonNull(observer));}
    PdkSinkPort open(HazelcastInstance member,ConfiguredSinkRun run,SinkConfig config,ConnectorProvisioner provisioner,SharedSinkConnectors sharing) {
        return open(member,run,config,provisioner,sharing,"writer:0:0");
    }
    PdkSinkPort open(HazelcastInstance member,ConfiguredSinkRun run,SinkConfig config,ConnectorProvisioner provisioner,SharedSinkConnectors sharing,String slot) {
        return open(member, run, config, provisioner, sharing, slot, new WriterStartup());
    }
    private record ActiveRun(java.util.concurrent.CompletableFuture<Void> terminal, PdkSinkPreparations.RunModels cache) {
        PdkSinkPreparations.RunModels current() { return terminal.isDone() ? null : cache; }
    }

    private final Map<ConfiguredSinkRun, ActiveRun> models = new java.util.concurrent.ConcurrentHashMap<>();

    PdkSinkPreparations.RunModels runModels(HazelcastInstance member, ConfiguredSinkRun run, String slot) {
        if (!slot.startsWith("writer:") || run.purpose() != io.tapstate.core.model.PipelineNode.Purpose.SYNC) return null;
        var existing = models.get(run);
        if (existing != null) return existing.current();
        if (!member.getConfig().getJetConfig().isEnabled()) return null;
        var job = member.getJet().getJob(run.original().pipelineId());
        if (job == null || !run.original().equals(job.getConfig().getArgument(
                io.tapstate.runtime.engine.Engine.RUN_IDENTITY_ARGUMENT))) return null;
        var terminal = job.getFuture();
        if (terminal.isDone()) return null;
        var created = new ActiveRun(terminal, new PdkSinkPreparations.RunModels());
        existing = models.putIfAbsent(run, created);
        if (existing != null) return existing.current();
        // Jet disposes the writers on suspend. Only completion terminates this original run.
        terminal.whenComplete((ignored, failure) -> {
            if (models.remove(run, created)) created.cache().close();
        });
        return created.current();
    }

    static final class WriterStartup {
        private ConnectorRef artifact;
        private java.util.Optional<SourceBindingSnapshot> monitoredSource = java.util.Optional.empty();
        private boolean sourceMonitored;
        synchronized java.util.Optional<SourceBindingSnapshot> monitoredSource(
                java.util.function.Supplier<java.util.Optional<SourceBindingSnapshot>> read) {
            if (!sourceMonitored) {
                monitoredSource = java.util.Objects.requireNonNull(read.get());
                sourceMonitored = true;
            }
            return monitoredSource;
        }
        boolean independentArtifact() { return artifact != null && !artifact.shareSafe(); }
        private PdkSinkPreparations.OpeningFacts ready;
        private synchronized PdkSinkPreparations.OpeningFacts facts(java.util.function.Supplier<PdkSinkPreparations.RunModels> models) {
            if (ready == null) ready = new PdkSinkPreparations.OpeningFacts(models.get());
            return ready;
        }
    }
    PdkSinkPort open(HazelcastInstance member,ConfiguredSinkRun run,SinkConfig config,ConnectorProvisioner provisioner,
            SharedSinkConnectors sharing,String slot,WriterStartup startup) {
        var authorization=ExecutionAuthorization.of(member);var original=authorization.require(run.original());
        Runnable active=() -> {if(!original.equals(authorization.require(run.original())))throw fenced();};
        active.run();if(!run.node().equals(config.node()))throw fenced();
        var scopes = ConnectorNoteScopes.forBoundRun(notes, RequiredNoteOwner.namespace(run.node(),run.purpose()),
                run.primary().token(), run.global().token(), active);
        ConnectorProvisioner exact=id -> {
            active.run();
            if(!config.connectorId().equals(id))throw fenced();
            if (startup.artifact == null) startup.artifact = provisioner.resolveStartup(id,run.artifactHash());
            active.run();
            return startup.artifact;
        };
        var receipts=new PdkSinkPreparations(cache.sinkPreparations(run.original().scope(),original,active),run.original().scope(),run.node(),run.purpose(),config.onFullLoad(),config.fullLoad(),startup.facts(() -> runModels(member, run, slot)));
        Runnable local=()->{if(!original.equals(authorization.requireLocal(run.original())))throw fenced();};
        return PdkSinkPort.withScopedState(exact,sharing,run.purpose(),scopes,original,receipts)
                .withCatalogFallback(MongoTargetCatalogProbe::read)
                .withOperationObserver(operations.get().open(run,config,slot,active,local,startup))
                .withSharedInitialization(()->operations.get().open(run,config,"shared-init:"+(slot.startsWith("writer:")?slot.substring(7,slot.lastIndexOf(':')):slot),active,local,startup));
    }
    io.tapstate.spi.capture.SourceOperationObserver observeOriginal(ConfiguredSinkRun run,SinkConfig config,String slot,Runnable guard,Runnable local) {
        return operations.get().open(run,config,slot,guard,local,new WriterStartup());
    }
    static ScopedSinkStateProvider local() {
        var members=com.hazelcast.core.Hazelcast.getAllHazelcastInstances();
        if(members.size()!=1)throw fenced();return of(members.iterator().next());
    }
    private static TapstateException fenced(){return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);}
}
