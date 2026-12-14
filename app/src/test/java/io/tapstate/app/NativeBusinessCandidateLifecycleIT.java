package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.ConfigurationKeyWriteAudit;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.Document;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.test.util.ReflectionTestUtils;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/** Actual native candidate owners and resources; the failure is injected after their real startup. */
@RequiresDocker
class NativeBusinessCandidateLifecycleIT {
    @Container private static final MongoDBContainer MONGO=new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet","docker-rs","--setParameter","enableTestCommands=1");
    @TempDir Path work;

    @org.junit.jupiter.api.Test
    void nativeConvergenceCannotReadPipelineIntentsUntilItsCandidateFinishesStartup() {
        var storage=NativeAppStorage.createOnPremWithAdmin(MONGO,"startup_gate","admin","candidate-password");
        var candidate=new java.util.concurrent.atomic.AtomicReference<NativeBusinessContext>();
        var manualRead = new ThreadLocal<Boolean>();
        var prematureReads=new AtomicInteger();var exercised=new AtomicInteger();
        try(var observer=MongoClients.create(storage.configurationUri())) {
            try(var application=new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated())
                    .initializers(parent -> {
                        var factory=new RootBeanDefinition(StorageBusinessFactory.class,() -> (StorageBusinessFactory)bound -> {
                            var actual=new NativeBusinessContext(parent.getBean(StorageRoot.class),bound,parent);candidate.set(actual);return actual;
                        });factory.setPrimary(true);
                        ((BeanDefinitionRegistry)parent.getBeanFactory()).registerBeanDefinition("observedStartupCandidate",factory);
                        parent.addApplicationListener((org.springframework.context.ApplicationListener<org.springframework.context.event.ContextRefreshedEvent>)event -> {
                            if(event.getApplicationContext().getParent()!=parent)return;
                            var child=(ConfigurableApplicationContext)event.getApplicationContext();
                            var original=child.getBean(SeedSweepRunner.class);var held=org.mockito.Mockito.spy(original);
                            org.mockito.Mockito.doAnswer(invocation -> {
                                Object result=invocation.callRealMethod();
                                var owner=candidate.get();
                                var starting=(java.util.concurrent.atomic.AtomicBoolean)ReflectionTestUtils.getField(owner,"active");
                                assertThat(starting.get()).isFalse();
                                assertThat(child.getBean(NodeSessionLease.class).active()).isTrue();
                                var memberStorage = (NativeMemberStorage)ReflectionTestUtils.getField(owner,"memberStorage");
                                var member = child.getBean(com.hazelcast.core.HazelcastInstance.class);
                                long askedAt = (Long)member.getUserContext().get(HazelcastConfiguration.NODE_SESSION_ASKED_AT_CONTEXT_KEY);
                                long originalDeadline = askedAt + child.getBean(ClusterProperties.class).getNodeSessionTtl().toNanos();
                                await().atMost(Duration.ofSeconds(15)).until(() -> System.nanoTime() - originalDeadline >= 0);
                                assertThat(starting.get()).as("candidate admission is still held beyond its original lease proof").isFalse();
                                assertThat(child.getBean(NodeSessionLease.class).active()).isTrue();
                                assertThat(memberStorage.nodeActive()).as("native storage uses the renewed startup lease, not its expired initial deadline").isTrue();
                                await().atMost(Duration.ofSeconds(10)).until(child.getBean(ClusterMembershipGate.class)::businessEligible);
                                var driver=child.getBean(ConvergenceDriver.class);
                                var ports=(ConvergenceDriver.ScopedPorts)ReflectionTestUtils.getField(driver,"scoped");
                                var intents=org.mockito.Mockito.spy(ports.intents());
                                org.mockito.Mockito.doAnswer(read -> {
                                    if (!starting.get()) prematureReads.incrementAndGet();
                                    Object resultOfRead = read.callRealMethod();
                                    if (manualRead.get() != null) manualRead.set(true);
                                    return resultOfRead;
                                }).when(intents).scanCandidates();
                                ReflectionTestUtils.setField(driver,"scoped",new ConvergenceDriver.ScopedPorts(intents,ports.stores(),ports.requireActive(),
                                        ports.actuators(),ports.rebuilds(),ports.retainRebuilds()));
                                var cache=observer.getDatabase(storage.cacheDatabase());
                                var workloads=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
                                var businessClaims=new Document("resourceType",new Document("$in",List.of("PIPELINE_ACTUATION","CAPTURE")));
                                var claims=workloads.find(businessClaims).sort(new Document("_id",1)).into(new ArrayList<>());
                                var checkpoints=SystemCollections.CACHE_PIPELINE_STATE.on(cache).find().sort(new Document("_id",1)).into(new ArrayList<>());
                                driver.reconcile();driver.reconcile();
                                assertThat(prematureReads.get()).as("actual convergence must not enumerate business work before native startup completes").isZero();
                                assertThat(workloads.find(businessClaims).sort(new Document("_id",1)).into(new ArrayList<>())).isEqualTo(claims);
                                assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(cache).find().sort(new Document("_id",1)).into(new ArrayList<>())).isEqualTo(checkpoints);
                                exercised.incrementAndGet();return result;
                            }).when(held).run(org.mockito.ArgumentMatchers.any());
                            var beans=(org.springframework.beans.factory.support.DefaultListableBeanFactory)child.getBeanFactory();
                            beans.destroySingleton("seedSweepRunner");beans.registerSingleton("seedSweepRunner",held);
                        });
                    }).run("--server.address=127.0.0.1","--server.port=0","--logging.level.root=ERROR",
                            "--tapstate.cluster.node-session-ttl=10s","--tapstate.cluster.node-session-renew-interval=200ms",
                            "--tapstate.browser-auth.allow-insecure-loopback=true",
                            "--tapstate.store.mongo.uri="+storage.configurationUri(),"--tapstate.hz.member-port=0",
                            "--tapstate.hz.jet.cooperative-thread-count=2","--tapstate.connectors.seed-dir="+work.resolve("no-seeds"),
                            "--tapstate.connectors.plugins-dir="+work.resolve("plugins"),"--tapstate.control.auth.jwt-secret=candidate-test-signing-key")) {
                NativeAppStorage.awaitBusiness(application);assertThat(exercised.get()).isEqualTo(1);
                int httpPort = ((org.springframework.boot.web.server.context.WebServerApplicationContext) application).getWebServer().getPort();
                String origin = "http://127.0.0.1:" + httpPort;
                try (var http = java.net.http.HttpClient.newHttpClient()) {
                    var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(origin + "/auth/browser/login"))
                            .header("Origin", origin).header("X-Tapstate-Browser-Request", "1")
                            .header("Content-Type", "application/json").POST(java.net.http.HttpRequest.BodyPublishers.ofString(
                                    "{\"username\":\"admin\",\"password\":\"candidate-password\"}")).build();
                    var response = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
                    assertThat(response.statusCode()).isEqualTo(200);
                    assertThat(response.headers().firstValue("Set-Cookie")).hasValueSatisfying(cookie ->
                            assertThat(cookie).contains("HttpOnly", "SameSite=Lax"));
                    assertThat(response.body()).contains("\"principal\":\"admin\"");
                    String cookie = response.headers().firstValue("Set-Cookie").orElseThrow().split(";", 2)[0];
                    for (String action : List.of("session", "logout")) {
                        var followup = java.net.http.HttpRequest.newBuilder(java.net.URI.create(origin + "/auth/browser/" + action))
                                .header("Origin", origin).header("X-Tapstate-Browser-Request", "1")
                                .header("Cookie", cookie).POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
                        var result = http.send(followup, java.net.http.HttpResponse.BodyHandlers.ofString());
                        assertThat(result.statusCode()).as("native browser %s", action).isEqualTo(action.equals("logout") ? 204 : 200);
                    }

                } catch (java.io.IOException failure) { throw new java.io.UncheckedIOException(failure); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }

                assertThat(candidate.get().available()).isTrue();
                var driver = NativeAppStorage.business(application).getBean(ConvergenceDriver.class);
                // An in-flight scheduled scan can skip this pass. Only credit a synchronous read in this call.
                await().alias("manual reconciliation completes a real intent scan after startup")
                        .atMost(Duration.ofSeconds(10)).until(() -> {
                            manualRead.set(false);
                            try {
                                driver.reconcile();
                                return manualRead.get();
                            } finally {
                                manualRead.remove();
                            }
                        });
                assertThat(prematureReads.get()).isZero();
            } finally {
                observer.getDatabase(storage.configurationDatabase()).drop();observer.getDatabase(storage.cacheDatabase()).drop();observer.getDatabase(storage.masterDatabase()).drop();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"update", "findAndModify"})
    void sharedClientDetectsRejectedAndAbortedWrites(String operation) throws Exception {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "shared", "fixture-user", "fixture-password");
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        try (var observer = MongoClients.create(storage.configurationUri());
             var shared = new SharedKeyWrites();
             var domain = MongoConfigurationDomain.open(settings, storage.clusterId())) {
            var database = observer.getDatabase(storage.configurationDatabase());
            var connection = (MongoConnection) ReflectionTestUtils.getField(domain, "connection");
            var setup = domain.bindings().load().orElseThrow().setup();
            var scope = new io.tapstate.core.alerting.AlarmKey.Scope(setup.installationId(), storage.clusterId());
            var owner = new WorkloadOwner(storage.clusterId(), UUID.randomUUID().toString());
            var key = new AlertNodeLifecycleStore.Key(scope, owner.nodeId(), owner.bootId());
            var fence = new WorkloadClaimFence(new WorkloadClaimKey(storage.clusterId(), WorkloadClaimType.NODE_SESSION,
                    owner.nodeId()), owner, 1, 0, 1);
            var registration = new AlertNodeLifecycleStore.Registration(key, setup, storage.preparation().authScope(),
                    fence, UUID.randomUUID().toString(), 1);
            var lifecycle = domain.alertNodeLifecycles(scope, setup, () -> {});
            try (var workers = Executors.newFixedThreadPool(2);
                 var audit = new ConfigurationKeyWriteAudit(database);
                 var attempts = shared.observe(connection)) {
                var start = new CyclicBarrier(2);
                var allowed = workers.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return lifecycle.register(registration, java.time.Instant.now(), () -> {});
                });
                var rejected = workers.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    KeyWriteAttempts.reject(connection, operation);
                    return null;
                });
                rejected.get(10, TimeUnit.SECONDS);
                assertThat(allowed.get(10, TimeUnit.SECONDS).registration()).isEqualTo(registration);
                // Keep the rollback out of the competing writer's lock interval.
                workers.submit(() -> KeyWriteAttempts.abort(connection, operation)).get(10, TimeUnit.SECONDS);
                audit.verify("shared-client-" + operation);
                attempts.verifyControl(operation);
                assertThatThrownBy(attempts::assertNoUnexpectedWrites).isInstanceOf(AssertionError.class).hasMessageContaining(operation);
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans={false,true})
    void failedCandidatesStopTheirOwnResourcesAndUnknownCleanupQuarantinesFurtherAssembly(boolean unknownCleanup) {
        String suffix=UUID.randomUUID().toString().replace("-","");
        String configName="candidate_config_"+suffix,cacheName="candidate_cache_"+suffix,masterName="candidate_master_"+suffix;
        var scope=new StorageSetupScope("candidate-"+suffix,"installation","setup",1);
        var cacheConnection=new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,MONGO.getReplicaSetUrl(cacheName),cacheName,null);
        var settings=new MongoConnectionSettings(MONGO.getReplicaSetUrl(configName),null,Duration.ofSeconds(5));
        var factory=new Candidates(unknownCleanup);
        try (var observer=MongoClients.create(MONGO.getReplicaSetUrl())) {
            try {
                try (var configuration=MongoConfigurationBootstrap.prepare(settings,scope.clusterId(),scope.installationId(),scope.operationId(),1)) {
                    var source=new SourceResource("views",null,"mongodb",Map.of("isUri",true,"uri",MONGO.getReplicaSetUrl(masterName)),null,null,null,null);
                    var committed=configuration.bindings().commitWithFirstCache(scope,StorageBinding.Mode.OP,cacheConnection,source);
                    try (var cache=MongoCacheDomain.connect(cacheConnection,Duration.ofSeconds(5),"candidate-fixture")) {
                        cache.prepareFirstAuth(committed.firstCreation().orElseThrow()); cache.prepareInitialBusiness(committed.preparation(),() -> {});
                    }
                    configuration.bindings().complete(scope);
                    configuration.firstAdmin().create(configuration.firstAdmin().load().orElseThrow().scope(),new User("admin",new BCryptPasswordHasher().hash("candidate-password"),"admin"));
                }
                var original=fingerprints(observer.getDatabase(configName));
                var configDatabase=observer.getDatabase(configName);
                int auditedBefore=beginKeyWriteAudit(configDatabase);
                var admin=observer.getDatabase("admin");
                // Preserve a primary scenario failure if the final profiler check fails too.
                try (AuditEnd profile = () -> finishKeyWriteAudit(configDatabase, auditedBefore);
                     AuditEnd owners = () -> factory.failed.forEach(candidate -> candidate.nativeOwner.close());
                     var shared = new SharedKeyWrites();
                     var application=new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated())
                        .initializers(context -> {
                            var definition=new RootBeanDefinition(StorageBusinessFactory.class,() -> (StorageBusinessFactory)bound ->
                                    factory.create(context.getBean(StorageRoot.class),bound,context)); definition.setPrimary(true);
                            ((BeanDefinitionRegistry)context.getBeanFactory()).registerBeanDefinition("faultingNativeCandidates",definition);
                        }).run("--server.address=127.0.0.1","--server.port=0","--logging.level.root=ERROR",
                                "--tapstate.store.mongo.uri="+settings.uri(),"--tapstate.hz.member-port=0","--tapstate.hz.jet.cooperative-thread-count=2",
                                "--tapstate.connectors.seed-dir="+work.resolve("no-seeds"),"--tapstate.connectors.plugins-dir="+work.resolve("plugins"),
                                "--tapstate.control.auth.jwt-secret=candidate-test-signing-key")) {
                    var root=application.getBean(StorageRoot.class); var retained=root.runtime().current().orElseThrow();
                    assertThat(factory.calls.get()).isEqualTo(1); factory.failed.getFirst().assertStopped();
                    for (int round=1;round<3;round++) {
                        root.loadExisting(bound -> factory.create(root,bound,application));
                        assertThat(factory.calls.get()).isEqualTo(unknownCleanup ? 1 : round+1);
                        factory.failed.forEach(Candidate::assertStopped);
                        assertThat(root.runtime().current()).contains(retained);
                        retained.cache().verifyBusinessReady(retained.preparation().businessScope());
                        assertThat(fingerprints(observer.getDatabase(configName))).isEqualTo(original);
                    }
                    assertThat(root.runtime().business()).isEmpty();
                    assertThat(root.runtime().cleanupRequired()).isEqualTo(unknownCleanup);
                    if (!unknownCleanup) {
                        verifySuccessorSurvivesEarlierCandidates(root, retained, application, factory, configDatabase, shared);
                    }
                    int port=((WebServerApplicationContext)application).getWebServer().getPort();
                    var http=org.springframework.web.client.RestClient.create("http://127.0.0.1:"+port);
                    var login=http.post().uri("/auth/login").body(Map.of("username","admin","password","candidate-password"))
                            .retrieve().body(io.tapstate.control.restapi.LoginResponse.class);
                    assertThat(login).isNotNull();
                    @SuppressWarnings("unchecked") var status=http.post().uri("/api/storage/status").header("Authorization","Bearer "+login.token())
                            .body(Map.of()).retrieve().body(Map.class);
                    assertThat(status).containsEntry("businessPhase",unknownCleanup ? "CLEANUP_REQUIRED" : "READY");
                    assertThat(factory.calls.get()).isEqualTo(unknownCleanup ? 1 : 4);
                    assertThat(fingerprints(observer.getDatabase(configName))).isEqualTo(original);
                }
                KeyWriteFailpoint.verifyRejectedKeyWrites(settings, admin, configName);
                assertThat(fingerprints(observer.getDatabase(configName))).isEqualTo(original);
            } finally { observer.getDatabase(configName).drop(); observer.getDatabase(cacheName).drop(); observer.getDatabase(masterName).drop(); }
        }
    }

    private interface AuditEnd extends AutoCloseable {
        @Override void close();
    }

    private static List<Document> keyWriteAudit(MongoDatabase database) {
        return database.getCollection("system.profile").find(new Document("ns",database.getName()+".cluster_keys")
                .append("op",new Document("$in",List.of("update","insert","remove","command"))))
                .sort(new Document("$natural",1)).into(new ArrayList<>());
    }
    private static int beginKeyWriteAudit(MongoDatabase database) {
        database.createCollection("system.profile",new com.mongodb.client.model.CreateCollectionOptions().capped(true).sizeInBytes(8L*1024*1024));
        database.runCommand(new Document("profile",2).append("filter",new Document("ns",database.getName()+".cluster_keys")));
        var key=SystemCollections.CLUSTER_KEYS.on(database).find().first();
        assertThat(SystemCollections.CLUSTER_KEYS.on(database).updateOne(new Document("_id",key.get("_id")),
                new Document("$set",new Document("keyId",key.get("keyId")))).getModifiedCount()).isZero();
        var observed=keyWriteAudit(database);
        assertThat(observed).singleElement().satisfies(row -> assertThat(row.get("command",Document.class).get("u",Document.class))
                .isEqualTo(new Document("$set",new Document("keyId",key.get("keyId")))));
        return observed.size();
    }
    private static void finishKeyWriteAudit(MongoDatabase database,int before) {
        database.runCommand(new Document("profile",0));
        var rows=keyWriteAudit(database);
        assertThat(rows.size()).as("the bounded profiler retained its original positive control").isGreaterThanOrEqualTo(before);
        var current=SystemCollections.CLUSTER_KEYS.on(database).find().first();
        assertThat(rows.getFirst().get("command",Document.class).get("u",Document.class))
                .as("the no-op positive control was not evicted from the profiler")
                .isEqualTo(new Document("$set",new Document("keyId",current.get("keyId"))));
        var fenceField = "$sourceWriteFence";
        var fenceType = new Document("$type", fenceField);
        var boundedFence = new Document("$or", List.of(
                new Document("$eq", List.of(fenceType, "missing")),
                new Document("$and", List.of(
                        new Document("$in", List.of(fenceType, List.of("int", "long"))),
                        new Document("$gte", List.of(fenceField, 0L)),
                        new Document("$lt", List.of(fenceField, Long.MAX_VALUE))))));
        var expectedQuery = new Document("_id", current.get("_id"))
                .append("keyId", current.get("keyId")).append("$expr", boundedFence);
        for(var row:rows.subList(before,rows.size())) {
            var command = row.get("command", Document.class);
            boolean findAndModify = "command".equals(row.getString("op"));
            if (findAndModify) {
                assertThat(command.getString("findAndModify")).isEqualTo("cluster_keys");
                assertThat(command.getBoolean("remove", false)).isFalse();
            } else {
                assertThat(row.getString("op")).isEqualTo("update");
            }
            assertThat(command.get(findAndModify ? "query" : "q", Document.class))
                    .as("the current cluster key and its bounded source write fence")
                    .isEqualTo(expectedQuery);
            assertThat(command.get(findAndModify ? "update" : "u", Document.class))
                    .isEqualTo(new Document("$inc", new Document("sourceWriteFence", 1L)));
            assertThat(command.getBoolean("multi",false)).isFalse();assertThat(command.getBoolean("upsert",false)).isFalse();
        }
    }

    private static void verifySuccessorSurvivesEarlierCandidates(StorageRoot root, StorageRuntime.Bound retained,
            ConfigurableApplicationContext application, Candidates factory, MongoDatabase configDatabase, SharedKeyWrites shared) {
        root.loadExisting(bound -> factory.create(root,bound,application));
        assertThat(factory.calls.get()).isEqualTo(4);
        await().atMost(Duration.ofSeconds(15)).until(root.runtime()::businessStarted);
        var successor=(NativeBusinessContext)root.runtime().business().orElseThrow();
        var child=(ConfigurableApplicationContext)ReflectionTestUtils.getField(successor,"context");
        var member=child.getBean(HazelcastInstance.class); var node=child.getBean(NodeSessionLease.class);
        var exact=node.currentFence().orElseThrow();
        var claims=retained.cache().workloadClaims(retained.preparation().businessScope());
        await().atMost(Duration.ofSeconds(15)).until(() -> successor.alertHealth()
                .map(health -> health.maintenance().get("lastSuccess")!=null).orElse(false));
        // The successor continues evaluating alerts while already stopped owners close again.
        try (var audit = new ConfigurationKeyWriteAudit(configDatabase);
             var attempts = new KeyWriteAttempts();
             var window = shared.observe((MongoConnection) ReflectionTestUtils.getField(root.runtime().requireConfiguration(), "connection"))) {
            var before=claims.read(exact.key()).orElseThrow(); assertThat(before.leased()).isTrue();
            assertThat(WorkloadClaimFence.from(before.claim())).isEqualTo(exact);
            factory.failed.forEach(candidate -> candidate.nativeOwner.close());
            factory.failed.forEach(Candidate::assertStopped);
            var live = claims.read(exact.key()).orElseThrow();
            assertThat(live.leased()).isTrue();
            assertThat(WorkloadClaimFence.from(live.claim())).isEqualTo(exact);
            assertThat(live.claim().leaseUntil()).isEqualTo(before.claim().leaseUntil());
            assertThat(child.isActive()).isTrue(); assertThat(member.getLifecycleService().isRunning()).isTrue();
            assertThat(node.currentFence()).contains(exact); assertThat(root.runtime().current()).contains(retained);
            retained.cache().verifyBusinessReady(retained.preparation().businessScope());
            root.loadExisting(bound -> { throw new AssertionError("a published successor cannot assemble again"); });
            assertThat(factory.calls.get()).isEqualTo(4);
            attempts.assertNoWrites();
            audit.verify("stale owner cleanup and retained successor reload");
            window.assertNoUnexpectedWrites();
        }
    }

    private static Map<String,String> fingerprints(MongoDatabase database) {
        var result=new TreeMap<String,String>();
        for (var collection:List.of(SystemCollections.CLUSTER_KEYS,SystemCollections.SOURCES,SystemCollections.STORAGE_BINDING,
                SystemCollections.STORAGE_SETUP,SystemCollections.OP_BOOTSTRAP)) {
            var rows=collection.on(database).find().sort(new Document("_id",1)).into(new ArrayList<>());
            // Monitoring enrollment and retirement may increment only this already-authorized fence.
            // Every key identity/material field and every other original row remain byte-for-byte stable.
            if(collection==SystemCollections.CLUSTER_KEYS) rows.forEach(row -> row.remove("sourceWriteFence"));
            result.put(collection.collectionName(),CanonicalHash.ofText(rows.stream().map(Document::toJson).toList().toString()));
        }
        return result;
    }
    private static final class Candidates {
        final boolean unknown; final AtomicInteger calls=new AtomicInteger(); final List<Candidate> failed=new ArrayList<>();
        Candidates(boolean unknown) { this.unknown=unknown; }
        StorageRuntime.Business create(StorageRoot root,StorageRuntime.Bound bound,ConfigurableApplicationContext parent) {
            var owner=new NativeBusinessContext(root,bound,parent);
            if (calls.incrementAndGet()>3) return owner;
            var candidate=new Candidate(owner,unknown); failed.add(candidate); return candidate;
        }
    }
    private static final class Candidate implements StorageRuntime.Business {
        final NativeBusinessContext nativeOwner; final boolean unknown;
        ConfigurableApplicationContext child; HazelcastInstance member;
        final List<ExecutorService> executors=new ArrayList<>(); final List<ScheduledFuture<?>> tasks=new ArrayList<>();
        Candidate(NativeBusinessContext owner,boolean unknown) { nativeOwner=owner; this.unknown=unknown; }
        @Override public void start() {
            nativeOwner.start(); child=(ConfigurableApplicationContext)ReflectionTestUtils.getField(nativeOwner,"context");
            member=child.getBean(HazelcastInstance.class);
            var lease = child.getBean(NodeSessionLease.class);
            assertThat(lease.active()).isTrue();
            assertThat(ReflectionTestUtils.getField(lease, "renewer"))
                    .as("a process-owned node has no Mongo renewal executor").isNull();
            executors.add((ExecutorService)ReflectionTestUtils.getField(child.getBean(ExecutionAuthorization.class),"refresher"));
            var cleanup=ReflectionTestUtils.getField(nativeOwner,"payloadCleanup");
            if (cleanup!=null && ReflectionTestUtils.getField(cleanup,"worker") instanceof ExecutorService executor) executors.add(executor);
            for (var holder:child.getBeansOfType(ScheduledTaskHolder.class).values()) for (var task:holder.getScheduledTasks())
                if (ReflectionTestUtils.getField(task,"future") instanceof ScheduledFuture<?> future) tasks.add(future);
            assertThat(member.getLifecycleService().isRunning()).isTrue(); assertThat(tasks).isNotEmpty();
            assertThat(executors).allSatisfy(executor -> assertThat(executor.isShutdown()).isFalse());
            throw StorageRuntime.unavailable();
        }
        @Override public void close() { nativeOwner.close(); if (unknown) throw StorageRuntime.unavailable(); }
        void assertStopped() {
            assertThat(child).isNotNull(); assertThat(child.isActive()).isFalse();
            assertThat(member.getLifecycleService().isRunning()).isFalse();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(executors).allSatisfy(executor -> assertThat(executor.isTerminated()).isTrue());
                assertThat(tasks).allSatisfy(task -> assertThat(task.isCancelled() || task.isDone()).isTrue());
            });
        }
    }
}
