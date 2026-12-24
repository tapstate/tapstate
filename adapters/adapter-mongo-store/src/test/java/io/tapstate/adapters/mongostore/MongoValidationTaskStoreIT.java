package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import io.tapstate.spi.store.ValidationTaskStore.Settings;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.*;
import static io.tapstate.spi.store.ValidationTaskStore.*;

/** Real CFG authoring and native control facts; these fixtures do not execute business checks. */
@RequiresDocker
class MongoValidationTaskStoreIT {
    @Container static final MongoDBContainer CONFIG = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    @Container static final MongoDBContainer CACHE = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    static final Duration TTL = Duration.ofSeconds(30);

    @Test void aRetriedDiscoveryKeepsItsProofWithoutCheckingPhysicalStructure() {
        try (var f = new Fixture()) {
            var injected = new java.util.concurrent.atomic.AtomicBoolean();
            var admin = f.configClient.getDatabase("admin");
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (command.equals("aggregate") && collection.equals(SystemCollections.VALIDATION_TASKS.collectionName())
                        && injected.compareAndSet(false, true)) {
                    SystemCollections.VALIDATION_TASKS.on(f.configDb).dropIndex("validation_tasks_pipeline_task");
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                            .append("data", new Document("failCommands", List.of("aggregate")).append("errorCode", 112)
                                    .append("errorLabels", List.of("TransientTransactionError"))));
                }
            });
            try {
                assertThat(f.tasks.pipelines(null, 1)).isEmpty();
                assertThat(injected).isTrue();
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
        }
    }

    @Test void discoveryRevisionUsesTheDefinitionSnapshotConcern() {
        try (var f = new Fixture()) {
            f.configDb.runCommand(new Document("profile", 2));
            long revision = f.configuration.validationDiscoveryRevision();
            f.configDb.runCommand(new Document("profile", 0));
            assertThat(revision).isEqualTo(f.configuration.configurationRevision());
            var read = f.configDb.getCollection("system.profile").find(new Document("command.find",
                    SystemCollections.CONFIGURATION_VERSION.collectionName())).first();
            assertThat(read).isNotNull();
            var command = read.get("command", Document.class);
            assertThat(command.get("readConcern", Document.class)).containsEntry("level", "snapshot");
            assertThat(command).containsEntry("startTransaction", true).containsEntry("autocommit", false);
        }
    }

    @Test void definitionDiscoveryDefersCatalogDriftToInspection() {
        try (var f = new Fixture()) {
            var reads = new HashMap<String, Integer>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (command.equals("listIndexes") || command.equals("listCollections")) reads.merge(collection, 1, Integer::sum);
            });
            try {
                assertThat(f.tasks.pipelines(null, 1)).isEmpty();
                assertThat(reads).isEmpty();
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
            SystemCollections.VALIDATION_TASKS.on(f.configDb).dropIndex("validation_tasks_pipeline_task");
            assertThat(f.tasks.pipelines(null, 1)).isEmpty();
            assertThat(f.configuration.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.index()).isEqualTo("validation_tasks_pipeline_task");
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                    });
        }
    }

    @Test void configurationCreateAndEditRemainConfigOnlyWhenTheCacheIsAbsent() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); long revision = f.configuration.configurationRevision(); f.cacheDb.drop();
            assertThat(f.tasks.create(create)).isEqualTo(Write.APPLIED);
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
            var original = f.read(create.task()); assertThat(original.revision()).isOne(); assertThat(original.schedulingRevision()).isOne();
            assertThat(original.full().nextStartSequence()).isOne(); assertThat(original.incremental().nextStartSequence()).isOne();
            assertThat(f.tasks.create(create)).isEqualTo(Write.DUPLICATE);
            var settings = new Settings(new Full(ValidationMethod.COUNT, 2, null, false, 20), new Incremental(2_000, 30));
            var update = new Update(create.task(), 1, create.comparison(), settings, UUID.randomUUID());
            assertThat(f.tasks.update(update)).isEqualTo(Write.APPLIED); long applied = f.configuration.configurationRevision();
            var current = f.read(create.task()); assertThat(current.revision()).isEqualTo(2); assertThat(current.schedulingRevision()).isEqualTo(2);
            assertThat(current.schedulingCommandId()).isEqualTo(update.commandId()); assertThat(current.settings()).isEqualTo(settings);
            assertThat(f.tasks.update(update)).isEqualTo(Write.DUPLICATE); assertThat(f.configuration.configurationRevision()).isEqualTo(applied);
            assertThat(f.tasks.create(create)).isEqualTo(Write.CONFLICT);
            assertThat(f.tasks.update(new Update(create.task(), 1, create.comparison(), create.settings(), UUID.randomUUID()))).isEqualTo(Write.CONFLICT);
            var replacement = new Create(new ValidationReportAdmission.Task("cluster", "flow", create.task().taskId(), UUID.randomUUID()), create.comparison(), settings, UUID.randomUUID());
            assertThat(f.tasks.create(replacement)).isEqualTo(Write.CONFLICT); assertThat(f.read(create.task())).isEqualTo(current);
            assertThat(f.configuration.preparations().read("flow").orElseThrow().phase()).isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
            assertThat(f.cacheDb.listCollectionNames()).isEmpty();
        }
    }

    @Test void selectedViewAndSyncUseTheOriginalManagedBinding(){
        try(var f=new Fixture()){
            var artifacts=f.configuration.artifacts();
            artifacts.create(new SourceResource("replica",null,"mongodb",Map.of("uri","mongodb://business.invalid/replica"),null,null,null,null));
            var flow=(PipelineResource)artifacts.get("flow").orElseThrow();
            artifacts.replace("flow",CanonicalHash.of(flow),new PipelineResource(flow.id(),flow.metadata(),flow.sources(),null,
                    new ViewBlock.Inline("wide",FromRef.literal("orders"),"id",null),
                    new ServeBlock.Inline("serve",FromRef.literal("orders"),List.of(new SyncElement("out","replica",null,null,null)),null,null),flow.settings(),flow.experimental()));
            assertThat(f.tasks.declarations(new Selection("flow",List.of("out"))).dependencyHashes()).containsOnlyKeys("input","flow","replica");
            var both=f.tasks.declarations(new Selection("flow",List.of("wide","out")));
            assertThat(both.dependencyHashes()).containsOnlyKeys("input","flow","replica","views");
            assertThat(f.tasks.declarations(new Selection("flow",List.of("wide"))).dependencyHashes()).containsOnlyKeys("input","flow","views");
        }
    }
    @Test void selectedDeclarationsExistBeforeAnyTaskAndDoNotLoadUnselectedDestinations() {
        try(var f=new Fixture()){
            f.configuration.artifacts().create(new SourceResource("unselected",null,"mongodb",
                    Map.of("uri","mongodb://business.invalid/unselected","metadata","x".repeat(Inputs.MAX_STORED_BYTES*2)),null,null,null,null));
            var flow=(PipelineResource)f.configuration.artifacts().get("flow").orElseThrow();
            f.configuration.artifacts().replace("flow",CanonicalHash.of(flow),new PipelineResource(flow.id(),flow.metadata(),flow.sources(),flow.transforms(),flow.view(),
                    new ServeBlock.Inline("serve",FromRef.literal("orders"),List.of(new SyncElement("out","views",null,null,null),
                            new SyncElement("other","unselected",null,null,null)),null,null),flow.settings(),flow.experimental()));
            long revision=f.configuration.configurationRevision();f.cacheDb.drop();
            var selection=new Selection("flow",List.of("out"));var inputs=f.tasks.declarations(selection);
            assertThat(inputs.selection()).isEqualTo(selection);assertThat(inputs.configurationRevision()).isEqualTo(revision);
            assertThat(inputs.dependencyHashes()).containsOnlyKeys("flow","input","views");
            assertThat(inputs.canonicalResources()).containsOnlyKeys("flow","input","views");
            for(var entry:inputs.canonicalResources().entrySet())
                assertThat(CanonicalHash.of(new DslParser().parse(entry.getValue()))).isEqualTo(inputs.dependencyHashes().get(entry.getKey()));
            assertThat(inputs.toString()).doesNotContain("business.invalid","uri","orders");
            assertThatThrownBy(()->inputs.canonicalResources().put("other","body")).isInstanceOf(UnsupportedOperationException.class);
            assertThat(f.tasks.list("flow",0,20).total()).isZero();assertThat(f.configuration.configurationRevision()).isEqualTo(revision);
            assertThat(f.configuration.preparations().read("flow").orElseThrow().phase()).isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
            assertThat(f.cacheDb.listCollectionNames()).isEmpty();
            assertThatThrownBy(()->f.tasks.declarations(new Selection("flow",List.of("other"))))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("configurationInputs");
        }
    }
    @Test void selectedPipelineSizeIsCheckedBeforeMaterializingAnySourceSecret() {
        try(var f=new Fixture()){
            var flow=(PipelineResource)f.configuration.artifacts().get("flow").orElseThrow();
            f.configuration.artifacts().replace("flow",CanonicalHash.of(flow),new PipelineResource(flow.id(),new Metadata(Map.of(),"x".repeat(Inputs.MAX_STORED_BYTES)),
                    flow.sources(),flow.transforms(),flow.view(),flow.serve(),flow.settings(),flow.experimental()));
            var forbidden=new SourceConfigCipherProvider(){
                @Override public SourceConfigCipher current(){throw new AssertionError("unadmitted selection decrypted a secret");}
                @Override public SourceConfigCipher refresh(){throw new AssertionError("unadmitted selection decrypted a secret");}
            };
            var artifacts=new MongoConfigurationArtifactStore(f.configClient,f.configDb,forbidden);
            var bounded=MongoValidationAdmissionStore.taskDefinitions(f.configClient,f.configDb,"cluster",()->{},artifacts);
            assertThatThrownBy(()->bounded.declarations(new Selection("flow",List.of("out"))))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("configurationInputs");
        }
    }
    @Test void cumulativeSelectedBytesRejectTheNextSourceBeforeDecryptingIt() {
        try(var f=new Fixture()){
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().replace(source.id(),CanonicalHash.of(source),new SourceResource(source.id(),source.metadata(),source.connector(),
                    Map.of("uri","mongodb://business.invalid/source","metadata","x".repeat(120_000)),source.mode(),source.tables(),source.srs(),source.execution(),source.experimental()));
            var flow=(PipelineResource)f.configuration.artifacts().get("flow").orElseThrow();
            f.configuration.artifacts().replace("flow",CanonicalHash.of(flow),new PipelineResource(flow.id(),new Metadata(Map.of(),"x".repeat(120_000)),
                    flow.sources(),flow.transforms(),flow.view(),flow.serve(),flow.settings(),flow.experimental()));
            for(var entry:Map.of(SystemCollections.SOURCES,"input",SystemCollections.PIPELINES,"flow").entrySet())
                assertThat(MongoValidationTaskCodec.bsonBytes(entry.getKey().on(f.configDb).find(new Document("_id",entry.getValue())).first())).isLessThan(Inputs.MAX_STORED_BYTES);
            byte[] material=Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(f.configDb).find().first().getString("material"));
            SourceConfigCipher cipher;try{cipher=new SourceConfigCipher(material);}finally{Arrays.fill(material,(byte)0);}
            var decryptions=new java.util.concurrent.atomic.AtomicInteger();
            var guarded=new SourceConfigCipherProvider(){
                @Override public SourceConfigCipher current(){if(decryptions.incrementAndGet()!=1)throw new AssertionError("over-budget next Source decrypted");return cipher;}
                @Override public SourceConfigCipher refresh(){throw new AssertionError("over-budget next Source retried decryption");}
            };
            var artifacts=new MongoConfigurationArtifactStore(f.configClient,f.configDb,guarded);
            var bounded=MongoValidationAdmissionStore.taskDefinitions(f.configClient,f.configDb,"cluster",()->{},artifacts);
            assertThatThrownBy(()->bounded.declarations(new Selection("flow",List.of("out"))))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("configurationInputs");
            assertThat(decryptions).hasValue(1);
        }
    }
    @Test void lazySelectedDeclarationsKeepOneSnapshotAcrossAnOverlappingResourceEdit()throws Exception{
        try(var f=new Fixture();var workers=Executors.newSingleThreadExecutor()){
            var expected=f.comparison("flow").dependencyHashes();long revision=f.configuration.configurationRevision();
            var sampled=new CountDownLatch(1);var resume=new CountDownLatch(1);var once=new java.util.concurrent.atomic.AtomicBoolean(true);
            var pending=java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
            var listener=new com.mongodb.event.CommandListener(){
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event){
                    if(!event.getCommandName().equals("find")||!event.getDatabaseName().equals(f.configDb.getName()))return;
                    var command=event.getCommand();var projection=command.getDocument("projection",new org.bson.BsonDocument());
                    if(command.getString("find").getValue().equals(SystemCollections.SOURCES.collectionName())&&projection.containsKey("contentHash")
                            &&once.compareAndSet(true,false))pending.add(event.getRequestId());
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event){
                    if(!pending.remove(event.getRequestId()))return;sampled.countDown();
                    try{if(!resume.await(15,TimeUnit.SECONDS))throw new AssertionError("selected snapshot barrier timeout");}
                    catch(InterruptedException e){Thread.currentThread().interrupt();throw new AssertionError(e);}
                }
            };
            var options=com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl(f.configDb.getName())))
                    .addCommandListener(listener).build();
            try(var client=MongoClients.create(options)){
                byte[] material=Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(f.configDb).find().first().getString("material"));
                SourceConfigCipher cipher;try{cipher=new SourceConfigCipher(material);}finally{Arrays.fill(material,(byte)0);}
                var artifacts=new MongoConfigurationArtifactStore(client,client.getDatabase(f.configDb.getName()),cipher);
                var actual=MongoValidationAdmissionStore.taskDefinitions(client,client.getDatabase(f.configDb.getName()),"cluster",()->{},artifacts);
                var query=workers.submit(()->actual.declarations(new Selection("flow",List.of("out"))));
                try{
                    assertThat(sampled.await(10,TimeUnit.SECONDS)).isTrue();
                    var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
                    f.configuration.artifacts().replace(source.id(),CanonicalHash.of(source),new SourceResource(source.id(),new Metadata(Map.of(),"overlapping edit"),
                            source.connector(),source.config(),source.mode(),source.tables(),source.srs(),source.execution(),source.experimental()));
                }finally{resume.countDown();}
                var original=query.get(10,TimeUnit.SECONDS);assertThat(original.configurationRevision()).isEqualTo(revision);
                assertThat(original.dependencyHashes()).isEqualTo(expected);
                for(var entry:original.canonicalResources().entrySet())
                    assertThat(CanonicalHash.of(new DslParser().parse(entry.getValue()))).isEqualTo(expected.get(entry.getKey()));
                assertThat(f.tasks.declarations(original.selection()).dependencyHashes().get("input")).isNotEqualTo(expected.get("input"));
                assertThat(f.tasks.list("flow",0,20).total()).isZero();
            }finally{resume.countDown();}
        }
    }

    @Test void taskSaveClaimsConfigurationBeforeAnOverlappingAlertCanAgeTheSnapshot() {
        try (var f = new Fixture()) {
            prepareAlertFence(f);
            var versions = SystemCollections.CONFIGURATION_VERSION.on(f.configDb);
            var id = new Document("_id", ConfigurationVersion.ID);
            var inputs = f.tasks.declarations(new Selection("flow", List.of("out")));
            var command = new FreshCreate("flow", "contended", inputs.parentGeneration(), f.comparison("flow"),
                    Settings.defaults(ValidationMethod.COUNT, 10), UUID.randomUUID());
            var before = versions.find(id).first();
            assertThat(overlapAlertBeforeVersionWrite(f, () -> assertThat(f.tasks.createFresh(command).outcome()).isEqualTo(Write.APPLIED)))
                    .as("fresh task save version-write attempts").isOne();
            var afterSave = versions.find(id).first();
            assertThat(afterSave.getLong("revision")).isEqualTo(before.getLong("revision") + 1);
            assertThat(afterSave.getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(before.getLong(ConfigurationVersion.ALERT_FENCE) + 1);
            assertThat(f.tasks.createFresh(command).outcome()).isEqualTo(Write.DUPLICATE);
            assertThat(versions.find(id).first()).isEqualTo(afterSave);
        }
    }

    @Test void fullAdmissionClaimsConfigurationBeforeAnOverlappingAlertCanAgeTheSnapshot() {
        try (var f = new Fixture()) {
            var owner = handoffOwner(f);
            prepareAlertFence(f);
            var versions = SystemCollections.CONFIGURATION_VERSION.on(f.configDb);
            var id = new Document("_id", ConfigurationVersion.ID);
            var saved = handoffTask(f, null);
            var run = owner.run(saved, "contended-run");
            var open = new ValidationReportAdmission.Open(run.admission(), run.snapshot());
            var admissions = owner.access().admissions();
            var before = versions.find(id).first();
            assertThat(overlapAlertBeforeVersionWrite(f, () ->
                    assertThat(admissions.reserveAndOpen(open)).contains(ValidationReportAdmission.Reservation.RESERVED)))
                    .as("fresh FULL admission version-write attempts").isOne();
            var afterAdmission = versions.find(id).first();
            assertThat(afterAdmission.getLong("revision")).isEqualTo(before.getLong("revision") + 1);
            assertThat(afterAdmission.getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(before.getLong(ConfigurationVersion.ALERT_FENCE) + 1);
            assertThat(admissions.reserveAndOpen(open)).contains(ValidationReportAdmission.Reservation.DUPLICATE);
            assertThat(versions.find(id).first()).isEqualTo(afterAdmission);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isOne();

            var stagedTask = handoffTask(f, null);
            var staged = owner.run(stagedTask, "staged-run");
            assertThat(admissions.reserve(staged.admission())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            var afterReservation = versions.find(id).first();
            var stagedOpen = new ValidationReportAdmission.Open(staged.admission(), staged.snapshot());
            assertThat(admissions.reserveAndOpen(stagedOpen)).contains(ValidationReportAdmission.Reservation.DUPLICATE);
            assertThat(f.read(stagedTask.task()).full().permission().phase()).isEqualTo(Phase.BORN);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isEqualTo(2);
            assertThat(versions.find(id).first()).isEqualTo(afterReservation);
        }
    }

    @Test void atomicFullStartStillOpensTheReportWhenAnotherAttemptWinsTheReservation() throws Exception {
        try (var f = new Fixture(); var worker = Executors.newSingleThreadExecutor()) {
            var owner = handoffOwner(f);
            var task = handoffTask(f, null);
            var run = owner.run(task, "racing-open");
            var admissions = owner.access().admissions();
            var open = new ValidationReportAdmission.Open(run.admission(), run.snapshot());
            var once = new java.util.concurrent.atomic.AtomicBoolean(true);
            long before = f.configuration.configurationRevision();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (!command.equals("findAndModify") || !collection.equals(SystemCollections.CONFIGURATION_VERSION.collectionName())
                        || !once.compareAndSet(true, false)) return;
                try {
                    assertThat(worker.submit(() -> admissions.reserve(run.admission())).get(10, TimeUnit.SECONDS))
                            .isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failed) {
                    throw new AssertionError(failed);
                }
            });
            try {
                assertThat(admissions.reserveAndOpen(open)).contains(ValidationReportAdmission.Reservation.DUPLICATE);
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(f.configuration.configurationRevision()).isEqualTo(before + 1);
            assertThat(f.read(task.task()).full().permission().phase()).isEqualTo(Phase.BORN);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isOne();
        }
    }

    private static void prepareAlertFence(Fixture f) {
        var versions = SystemCollections.CONFIGURATION_VERSION.on(f.configDb);
        if (!versions.find(new Document("_id", ConfigurationVersion.ID)).first().containsKey(ConfigurationVersion.ALERT_FENCE)) {
            try (var session = f.configClient.startSession()) {
                session.withTransaction(() -> { ConfigurationVersion.prepareAlertFence(session, versions); return null; });
            }
        }
    }

    private static int overlapAlertBeforeVersionWrite(Fixture f, Runnable operation) {
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
            if (collection.equals(SystemCollections.CONFIGURATION_VERSION.collectionName())
                    && (command.equals("update") || command.equals("findAndModify")) && attempts.incrementAndGet() == 1) {
                try (var session = f.configClient.startSession()) {
                    session.withTransaction(() -> ConfigurationVersion.advanceAlert(session, SystemCollections.CONFIGURATION_VERSION.on(f.configDb)));
                }
            }
        });
        try {
            operation.run();
            return attempts.get();
        } finally {
            MongoCommandObservation.COLLECTIONS.remove();
        }
    }

    @Test void selectedDependencyChangeRejectsSavingTheEarlierEvaluationWithoutCreatingATask() {
        try(var f=new Fixture()){
            var original=f.tasks.declarations(new Selection("flow",List.of("out")));var base=f.comparison("flow");
            var candidate=f.create(new ValidationTaskSpec("flow",original.dependencyHashes(),base.mappingRevision(),base.comparisonRulesVersion(),base.mappings()));
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().replace("input",CanonicalHash.of(source),new SourceResource(source.id(),new Metadata(Map.of(),"edited after evaluation"),
                    source.connector(),source.config(),source.mode(),source.tables(),source.srs(),source.execution(),source.experimental()));
            long revision=f.configuration.configurationRevision();assertThat(f.tasks.create(candidate)).isEqualTo(Write.CONFLICT);
            assertThat(f.tasks.list("flow",0,20).total()).isZero();assertThat(f.configuration.configurationRevision()).isEqualTo(revision);
            var fresh=f.tasks.declarations(original.selection());assertThat(fresh.dependencyHashes().get("input")).isNotEqualTo(original.dependencyHashes().get("input"));
        }
    }

    @Test void preflightInputsFreezeOnlyTheExactSavedResourcePinsWithoutTouchingCache() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); f.cacheDb.drop();
            var inputs = f.tasks.inputs(create.task(), 1).orElseThrow();
            assertThat(inputs.task()).isEqualTo(f.read(create.task()));
            assertThat(inputs.configurationRevision()).isEqualTo(f.configuration.configurationRevision());
            assertThat(inputs.canonicalResources()).containsOnlyKeys("flow", "input", "views");
            for (var entry : inputs.canonicalResources().entrySet())
                assertThat(CanonicalHash.of(new DslParser().parse(entry.getValue()))).isEqualTo(create.comparison().dependencyHashes().get(entry.getKey()));
            assertThat(inputs.toString()).doesNotContain("business.invalid", "uri", "orders");
            assertThatThrownBy(() -> inputs.canonicalResources().put("extra", "text")).isInstanceOf(UnsupportedOperationException.class);
            var original = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var changed = new SourceResource(original.id(), original.metadata(), original.connector(), Map.of("uri", "mongodb://business.invalid/changed"),
                    original.mode(), original.tables(), original.srs(), original.execution(), original.experimental());
            assertThat(f.configuration.artifacts().replace("input", CanonicalHash.of(original), changed)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(f.tasks.inputs(create.task(), 1)).isEmpty();
            assertThat(inputs.canonicalResources().get("input")).contains("business.invalid/source").doesNotContain("business.invalid/changed");
            var next = new Update(create.task(), 1, f.comparison("flow"), create.settings(), UUID.randomUUID()); f.tasks.update(next);
            assertThat(f.tasks.inputs(create.task(), 1)).isEmpty();
            assertThat(f.tasks.inputs(create.task(), 2).orElseThrow().canonicalResources().get("input")).contains("business.invalid/changed");
            assertThat(f.tasks.inputs(new ValidationReportAdmission.Task("cluster", "flow", create.task().taskId(), UUID.randomUUID()), 2)).isEmpty();
            f.tasks.close(create.task()); assertThat(f.tasks.inputs(create.task(), 2)).isEmpty();
        }
    }

    @Test void preflightStoredByteProbeRejectsOversizedInputsBeforeAnyBodyDecryption() {
        try (var f = new Fixture()) {
            var original = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var large = new SourceResource(original.id(), original.metadata(), original.connector(),
                    Map.of("uri", "mongodb://business.invalid/source", "metadata", "x".repeat(Inputs.MAX_STORED_BYTES)), original.mode(), original.tables(),
                    original.srs(), original.execution(), original.experimental());
            f.configuration.artifacts().replace("input", CanonicalHash.of(original), large);
            var create = f.create("flow"); f.tasks.create(create);
            var forbidden = new SourceConfigCipherProvider() {
                @Override public SourceConfigCipher current() { throw new AssertionError("oversized input body was decrypted"); }
                @Override public SourceConfigCipher refresh() { throw new AssertionError("oversized input body was decrypted"); }
            };
            var artifacts = new MongoConfigurationArtifactStore(f.configClient, f.configDb, forbidden);
            var bounded = MongoValidationAdmissionStore.taskDefinitions(f.configClient, f.configDb, "cluster", () -> {}, artifacts);
            assertThatThrownBy(() -> bounded.inputs(create.task(), 1)).isInstanceOf(TapstateException.class).hasMessageContaining("configurationInputs");
        }
    }

    @Test void theWholeSelectedInputBudgetIsProbedAcrossCollectionsBeforeDecryption() {
        try (var f = new Fixture()) {
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().replace(source.id(), CanonicalHash.of(source), new SourceResource(source.id(), source.metadata(), source.connector(),
                    Map.of("uri", "mongodb://business.invalid/source", "metadata", "x".repeat(120_000)), source.mode(), source.tables(), source.srs(), source.execution(), source.experimental()));
            var pipeline = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            f.configuration.artifacts().replace(pipeline.id(), CanonicalHash.of(pipeline), new PipelineResource(pipeline.id(), new Metadata(Map.of(), "x".repeat(120_000)),
                    pipeline.sources(), pipeline.transforms(), pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental()));
            var create = f.create("flow"); f.tasks.create(create);
            for (var collection : List.of(SystemCollections.SOURCES, SystemCollections.PIPELINES)) {
                String id = collection == SystemCollections.SOURCES ? "input" : "flow";
                assertThat(MongoValidationTaskCodec.bsonBytes(collection.on(f.configDb).find(new Document("_id", id)).first())).isLessThan(Inputs.MAX_STORED_BYTES);
            }
            var forbidden = new SourceConfigCipherProvider() {
                @Override public SourceConfigCipher current() { throw new AssertionError("input budget was checked after decryption"); }
                @Override public SourceConfigCipher refresh() { throw new AssertionError("input budget was checked after decryption"); }
            };
            var artifacts = new MongoConfigurationArtifactStore(f.configClient, f.configDb, forbidden);
            var bounded = MongoValidationAdmissionStore.taskDefinitions(f.configClient, f.configDb, "cluster", () -> {}, artifacts);
            assertThatThrownBy(() -> bounded.inputs(create.task(), 1)).isInstanceOf(TapstateException.class).hasMessageContaining("configurationInputs");
        }
    }

    @Test void concurrentTaskAndResourceEditsCannotMixTheInputSnapshot() throws Exception {
        try (var f = new Fixture(); var workers = Executors.newSingleThreadExecutor()) {
            var create = f.create("flow"); f.tasks.create(create); long revision = f.configuration.configurationRevision();
            var sampled = new CountDownLatch(1); var resume = new CountDownLatch(1); var once = new java.util.concurrent.atomic.AtomicBoolean(true);
            var pending = java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (!event.getCommandName().equals("aggregate") || !event.getDatabaseName().equals(f.configDb.getName())) return;
                    var command = event.getCommand();
                    if (!command.getString("aggregate").getValue().equals(SystemCollections.CONFIGURATION_VERSION.collectionName())) return;
                    boolean dependencyHeaders = command.getArray("pipeline").stream().map(org.bson.BsonValue::asDocument)
                            .filter(stage -> stage.containsKey("$lookup")).map(stage -> stage.getDocument("$lookup"))
                            .anyMatch(lookup -> lookup.getString("from").getValue().equals(SystemCollections.SOURCES.collectionName())
                                    && lookup.getArray("pipeline").stream().map(org.bson.BsonValue::asDocument)
                                            .anyMatch(step -> step.containsKey("$project") && step.getDocument("$project").containsKey("bytes")));
                    if (dependencyHeaders && once.compareAndSet(true, false)) pending.add(event.getRequestId());
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    if (!pending.remove(event.getRequestId())) return;
                    sampled.countDown();
                    try { if (!resume.await(15, TimeUnit.SECONDS)) throw new AssertionError("input snapshot gate timed out"); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                }
            };
            var settings = com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl(f.configDb.getName())))
                    .addCommandListener(listener).build();
            try (var client = MongoClients.create(settings)) {
                var database = client.getDatabase(f.configDb.getName());
                byte[] bytes = java.util.Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(f.configDb).find().first().getString("material"));
                SourceConfigCipher cipher; try { cipher = new SourceConfigCipher(bytes); } finally { Arrays.fill(bytes, (byte) 0); }
                var artifacts = new MongoConfigurationArtifactStore(client, database, cipher);
                var actual = MongoValidationAdmissionStore.taskDefinitions(client, database, "cluster", () -> {}, artifacts);
                var query = workers.submit(() -> actual.inputs(create.task(), 1).orElseThrow());
                try {
                    assertThat(sampled.await(10, TimeUnit.SECONDS)).isTrue();
                    var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
                    f.configuration.artifacts().replace(source.id(), CanonicalHash.of(source), new SourceResource(source.id(), new Metadata(Map.of(), "changed"), source.connector(),
                            source.config(), source.mode(), source.tables(), source.srs(), source.execution(), source.experimental()));
                    assertThat(f.tasks.update(new Update(create.task(), 1, f.comparison("flow"), create.settings(), UUID.randomUUID()))).isEqualTo(Write.APPLIED);
                } finally { resume.countDown(); }
                var original = query.get(10, TimeUnit.SECONDS); assertThat(original.task().revision()).isOne(); assertThat(original.configurationRevision()).isEqualTo(revision);
                assertThat(CanonicalHash.of(new DslParser().parse(original.canonicalResources().get("input")))).isEqualTo(create.comparison().dependencyHashes().get("input"));
                assertThat(f.tasks.inputs(create.task(), 1)).isEmpty(); assertThat(f.tasks.inputs(create.task(), 2).orElseThrow().task().revision()).isEqualTo(2);
            } finally { resume.countDown(); }
        }
    }

    @Test void aSourceEditWinningTheVersionReservationRejectsFreshAdmissionWithoutConsumingItsSequence() throws Exception {
        try (var f = new Fixture(); var workers = Executors.newSingleThreadExecutor()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "closed-first");
            reserved.access().admissions().close(reserved.start()); long revision = f.configuration.configurationRevision();
            var sampled = new CountDownLatch(1); var resume = new CountDownLatch(1); var once = new java.util.concurrent.atomic.AtomicBoolean(true);
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (!event.getCommandName().equals("findAndModify") || !event.getDatabaseName().equals(f.configDb.getName())) return;
                    var command = event.getCommand();
                    if (!command.getString("findAndModify").getValue().equals(SystemCollections.CONFIGURATION_VERSION.collectionName())
                            || !command.getBoolean("startTransaction", org.bson.BsonBoolean.FALSE).getValue()
                            || !once.compareAndSet(true, false)) return;
                    // The caller already selected the fresh path. The competing edit wins
                    // just before the transaction takes its first write on CONFIG.
                    sampled.countDown();
                    try { if (!resume.await(15, TimeUnit.SECONDS)) throw new AssertionError("start admission gate timed out"); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                }
            };
            var settings = com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl(f.configDb.getName())))
                    .addCommandListener(listener).build();
            try (var client = MongoClients.create(settings)) {
                var database = client.getDatabase(f.configDb.getName());
                byte[] bytes = java.util.Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(f.configDb).find().first().getString("material"));
                SourceConfigCipher cipher; try { cipher = new SourceConfigCipher(bytes); } finally { Arrays.fill(bytes, (byte) 0); }
                var ciphers = SourceConfigCipherProvider.fixed(cipher); var bindings = new MongoStorageBindingStore(client, database, ciphers);
                var artifacts = new MongoConfigurationArtifactStore(client, database, ciphers);
                var preparation = new MongoValidationPreparations(client, database, "cluster", bindings, artifacts, () -> {});
                var permission = preparation.issue("flow", f.scope);
                var admissions = new MongoValidationAdmissionStore(client, database, "cluster", () -> {}, new MongoValidationPreparations.Authority(permission));
                var first = reserved.start().run(); var identity = new ValidationRunIdentity(first.owner(), first.taskId(), "racing-next", first.mode(), first.specHash(), first.keyMappingRevision(), first.comparisonRulesVersion());
                var start = new ValidationReportAdmission.Start(create.task(), 1, 2, UUID.randomUUID().toString(), identity);
                var action = workers.submit(() -> admissions.reserve(start));
                try {
                    assertThat(sampled.await(10, TimeUnit.SECONDS)).isTrue();
                    var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
                    assertThat(f.configuration.artifacts().replace(source.id(), CanonicalHash.of(source), new SourceResource(source.id(), new Metadata(Map.of(), "changed"), source.connector(),
                            source.config(), source.mode(), source.tables(), source.srs(), source.execution(), source.experimental()))).isEqualTo(ArtifactMutation.REPLACED);
                } finally { resume.countDown(); }
                assertThat(action.get(10, TimeUnit.SECONDS)).isEqualTo(ValidationReportAdmission.Reservation.STALE);
                assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
                assertThat(f.read(create.task()).full().nextStartSequence()).isEqualTo(2);
                assertThat(f.read(create.task()).full().permission().start()).isEqualTo(reserved.start());
            } finally { resume.countDown(); }
        }
    }

    @Test void aNewNativeStartCannotConsumeSavedPinsAfterTheirResourceChanged() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "first");
            reserved.access().admissions().close(reserved.start());
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().replace("input", CanonicalHash.of(source), new SourceResource(source.id(), new Metadata(Map.of(), "changed"), source.connector(),
                    source.config(), source.mode(), source.tables(), source.srs(), source.execution(), source.experimental()));
            var before = reserved.start().run();
            var identity = new ValidationRunIdentity(before.owner(), before.taskId(), "next", before.mode(), before.specHash(), before.keyMappingRevision(), before.comparisonRulesVersion());
            var next = new ValidationReportAdmission.Start(create.task(), 1, 2, UUID.randomUUID().toString(), identity);
            assertThat(reserved.access().admissions().reserve(next)).isEqualTo(ValidationReportAdmission.Reservation.STALE);
            assertThat(f.read(create.task()).full().nextStartSequence()).isEqualTo(2);
            assertThat(f.read(create.task()).full().permission().start()).isEqualTo(reserved.start());
            assertThat(reserved.access().admissions().reserve(reserved.start())).isEqualTo(ValidationReportAdmission.Reservation.CLOSED);
        }
    }

    @Test void unrelatedLargeDefinitionsDoNotEnterTheValidationInputSnapshot() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create);
            f.configuration.artifacts().create(new SourceResource("unrelated", null, "mongodb",
                    Map.of("uri", "mongodb://business.invalid/unrelated", "metadata", "x".repeat(Inputs.MAX_STORED_BYTES * 2)), null, null, null, null));
            assertThat(f.tasks.inputs(create.task(), 1).orElseThrow().canonicalResources()).containsOnlyKeys("flow", "input", "views");
        }
    }

    @Test void twoActualClientsAdvanceOneConfigurationAndSchedulingVersion() throws Exception {
        try (var f = new Fixture(); var other = MongoConfigurationDomain.open(f.settings, "cluster"); var workers = Executors.newFixedThreadPool(2)) {
            var create = f.create("flow"); f.tasks.create(create); long before = f.configuration.configurationRevision();
            var gate = new CountDownLatch(1); var a = new Update(create.task(), 1, create.comparison(), Settings.defaults(ValidationMethod.COUNT, 2_000), UUID.randomUUID());
            var b = new Update(create.task(), 1, create.comparison(), Settings.defaults(ValidationMethod.COUNT, 3_000), UUID.randomUUID());
            var one = workers.submit(() -> { gate.await(); return f.tasks.update(a); });
            var two = workers.submit(() -> { gate.await(); return other.validationTasks(() -> {}).update(b); }); gate.countDown();
            var first = one.get(15, TimeUnit.SECONDS); var second = two.get(15, TimeUnit.SECONDS);
            assertThat(List.of(first, second)).containsExactlyInAnyOrder(Write.APPLIED, Write.CONFLICT);
            var expected = first == Write.APPLIED ? a : b; var actual = f.read(create.task());
            assertThat(actual.revision()).isEqualTo(2); assertThat(actual.schedulingRevision()).isEqualTo(2);
            assertThat(actual.schedulingCommandId()).isEqualTo(expected.commandId()); assertThat(actual.settings()).isEqualTo(expected.settings());
            assertThat(f.configuration.configurationRevision()).isEqualTo(before + 1);
        }
    }

    @Test void definitionEditsPreserveTheExactOriginalStartAndDoNotApplyUnchangedDelayAgain() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var original = f.read(create.task()); var running = f.reserve(original, "original");
            assertThat(running.access().admissions().reserve(running.start())).isEqualTo(ValidationReportAdmission.Reservation.DUPLICATE);
            var pipeline = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            var changed = new PipelineResource(pipeline.id(), new Metadata(Map.of(), "updated metadata"), pipeline.sources(), pipeline.transforms(), pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental());
            assertThat(f.configuration.artifacts().replace("flow", CanonicalHash.of(pipeline), changed)).isEqualTo(ArtifactMutation.REPLACED);
            var comparison = f.comparison("flow"); var settings = new Settings(new Full(ValidationMethod.COUNT, 2, null, false, 10), original.settings().incremental());
            assertThat(f.tasks.update(new Update(create.task(), 1, comparison, settings, UUID.randomUUID()))).isEqualTo(Write.APPLIED);
            var updated = f.read(create.task()); assertThat(updated.full().permission().start()).isEqualTo(running.start());
            assertThat(updated.full().nextStartSequence()).isEqualTo(2); assertThat(updated.schedulingRevision()).isOne();
            assertThat(updated.schedulingCommandId()).isEqualTo(create.commandId()); assertThat(updated.comparison().fingerprint()).isNotEqualTo(original.comparison().fingerprint());
            var badIdentity = new ValidationRunIdentity(running.start().run().owner(), create.task().taskId(), "stale-spec", ValidationMode.FULL,
                    running.start().run().specHash(), 1, "rules-v1");
            var bad = new ValidationReportAdmission.Start(create.task(), 2, 2, UUID.randomUUID().toString(), badIdentity);
            running.access().admissions().close(running.start());
            assertThat(running.access().admissions().reserve(bad)).isEqualTo(ValidationReportAdmission.Reservation.STALE);
            assertThat(f.read(create.task()).full().nextStartSequence()).isEqualTo(2);
            assertThat(f.tasks.close(create.task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(f.tasks.close(create.task())).isEqualTo(ValidationReportAdmission.Closure.ALREADY_CLOSED);
            assertThat(f.tasks.update(new Update(create.task(), 2, comparison, settings, UUID.randomUUID()))).isEqualTo(Write.CLOSED);
        }
    }

    @Test void staleDependenciesWrongResourceKindsAndOtherTaskLifetimesNeverWrite() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().replace("input", CanonicalHash.of(source), new SourceResource(source.id(), new Metadata(Map.of(), "changed"), source.connector(),
                    source.config(), source.mode(), source.tables(), source.srs(), source.execution(), source.experimental()));
            long revision = f.configuration.configurationRevision(); assertThat(f.tasks.create(create)).isEqualTo(Write.CONFLICT);
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision); assertThat(f.tasks.read("flow", create.task().taskId())).isEmpty();
            var fresh = f.create("flow"); assertThat(f.tasks.create(fresh)).isEqualTo(Write.APPLIED);
            var otherLifetime = new ValidationReportAdmission.Task("cluster", "flow", fresh.task().taskId(), UUID.randomUUID());
            assertThat(f.tasks.close(otherLifetime)).isEqualTo(ValidationReportAdmission.Closure.STALE);
            assertThat(f.tasks.update(new Update(otherLifetime, 1, fresh.comparison(), fresh.settings(), UUID.randomUUID()))).isEqualTo(Write.CONFLICT);
            assertThat(f.read(fresh.task()).closed()).isFalse();
        }
    }

    @Test void localClosureAndMissingDefinitionFactsAreNeverSilentlyInitialized() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var live = new java.util.concurrent.atomic.AtomicBoolean(true);
            var guarded = f.configuration.validationTasks(() -> { if (!live.get()) throw new IllegalStateException("configuration context closed"); });
            live.set(false); var before = f.document(create.task());
            assertThatThrownBy(() -> guarded.update(new Update(create.task(), 1, create.comparison(), create.settings(), UUID.randomUUID()))).isInstanceOf(IllegalStateException.class);
            assertThat(f.document(create.task())).isEqualTo(before);
            f.collection().updateOne(new Document("_id", before.get("_id")), new Document("$unset", new Document("definition", "")));
            assertThatThrownBy(() -> f.tasks.read("flow", create.task().taskId())).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> f.tasks.create(create)).isInstanceOf(TapstateException.class);
            assertThat(f.document(create.task())).doesNotContainKey("definition");
        }
    }

    @Test void aPipelineIdStartingWithDollarIsAnAggregationValueAndStillSupportsVersionedEdits() {
        try (var f = new Fixture()) {
            f.addPipeline("$flow"); var create = f.create("$flow"); assertThat(f.tasks.create(create)).isEqualTo(Write.APPLIED);
            var update = new Update(create.task(), 1, create.comparison(), Settings.defaults(ValidationMethod.COUNT, 2_000), UUID.randomUUID());
            assertThatCode(() -> assertThat(f.tasks.update(update)).isEqualTo(Write.APPLIED)).doesNotThrowAnyException();
            assertThat(f.read(create.task()).settings().incremental().firstCheckDelayMillis()).isEqualTo(2_000);
        }
    }

    @Test void mongoAndJavaChargeTheSameReservedBytesIncludingOversizedControlFacts() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var original = f.document(create.task());
            var malformed = new Document(original).append("_id", new Document("clusterId", "cluster").append("pipelineId", "flow").append("taskId", "oversized-control"))
                    .append("modes", new Document("unexpected", "x".repeat(32 * 1024)));
            f.collection().insertOne(malformed);
            for (var input : List.of(original, malformed)) {
                var output = f.collection().aggregate(List.of(new Document("$match", new Document("_id", input.get("_id"))),
                        new Document("$project", new Document("_id", 0).append("reserved", MongoValidationTaskCodec.reservedBytesExpression())))).first();
                assertThat(output.getLong("reserved")).isEqualTo(MongoValidationTaskCodec.reservedBytes(input));
                assertThat(output.getLong("reserved")).isGreaterThanOrEqualTo(MongoValidationTaskCodec.bsonBytes(input));
            }
        }
    }

    @Test void bornReportLossRollsBackTaskClosureAndTheConfigurationFence() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "born");
            assertThat(reserved.access().admissions().open(new ValidationReportAdmission.Open(reserved.start(),
                    new ValidationRunSpec(create.comparison(), ValidationMode.FULL, ValidationMethod.COUNT)))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteOne(new Document("_id", MongoValidationAdmissionStore.reportId(reserved.start().run())));
            var before = f.document(create.task()); long revision = f.configuration.configurationRevision();
            assertThatThrownBy(() -> f.tasks.close(create.task())).isInstanceOf(TapstateException.class).hasMessageContaining("original-report");
            assertThat(f.document(create.task())).isEqualTo(before); assertThat(f.configuration.configurationRevision()).isEqualTo(revision);
            assertThat(f.read(create.task()).closed()).isFalse(); assertThat(f.read(create.task()).full().permission().phase()).isEqualTo(Phase.BORN);
        }
    }

    @Test void aPipelineDefinitionCannotBeUsedAsAPhysicalConnectionResource() {
        try (var f = new Fixture()) {
            var original = f.comparison("flow"); var mapping = original.mappings().getFirst();
            var wrong = new ValidationTaskSpec("flow", original.dependencyHashes(), 1, "rules-v1", List.of(new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                    mapping.source(), new ValidationTaskSpec.Table("out", "flow", "master", null, "orders", null, null), null)));
            var create = new Create(new ValidationReportAdmission.Task("cluster", "flow", UUID.randomUUID().toString(), UUID.randomUUID()), wrong,
                    Settings.defaults(ValidationMethod.COUNT, 1_000), UUID.randomUUID());
            long before = f.configuration.configurationRevision(); assertThat(f.tasks.create(create)).isEqualTo(Write.CONFLICT);
            assertThat(f.configuration.configurationRevision()).isEqualTo(before); assertThat(f.tasks.read("flow", create.task().taskId())).isEmpty();
        }
    }

    @Test void authoringNeverExceedsTheRecoveryHeaderCountAndClosingStillWorksAtThatCapacity() {
        try (var f = new Fixture()) {
            // Retained compact row-one headers belong to the explicit legacy coverage contract.
            var schemas=SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb);
            var marker=new Document(schemas.find(new Document("_id","config")).first().get("validation",Document.class));
            marker.put("formatVersion",1);marker.remove("scheduledAdmission");
            schemas.updateOne(new Document("_id","config"),new Document("$set",new Document("validation",marker)));
            var rows = new ArrayList<Document>();
            for (int i = 0; i < MongoValidationAdmissionStore.MAX_TASKS_PER_PIPELINE; i++) rows.add(new Document("_id",
                    new Document("clusterId", "cluster").append("pipelineId", "flow").append("taskId", "retained-" + i)).append("formatVersion", 1)
                    .append("taskGeneration", UUID.randomUUID().toString()).append("revision", 1L).append("closed", false)
                    .append("modes", new Document("full", new Document("nextStartSequence", 1L)).append("incremental", new Document("nextStartSequence", 1L))));
            f.collection().insertMany(rows); var create = f.create("flow"); long revision = f.configuration.configurationRevision();
            assertThatThrownBy(() -> f.tasks.create(create)).isInstanceOf(TapstateException.class).hasMessageContaining("validation.taskCount");
            assertThat(f.collection().countDocuments()).isEqualTo(MongoValidationAdmissionStore.MAX_TASKS_PER_PIPELINE);
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision);
            var retained = rows.getFirst(); var id = retained.get("_id", Document.class);
            var task = new ValidationReportAdmission.Task("cluster", "flow", id.getString("taskId"), UUID.fromString(retained.getString("taskGeneration")));
            assertThat(f.tasks.close(task)).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(f.collection().find(new Document("_id", id)).first()).containsEntry("closed", true);
            assertThatThrownBy(() -> f.tasks.create(create)).isInstanceOf(TapstateException.class).hasMessageContaining("validation.taskCount");
        }
    }

    @Test void bornReportsFreezeTheActualOriginalSpecAndMissingSnapshotsNeverAcknowledgeReadiness() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "frozen");
            var expected = new ValidationRunSpec(create.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var admissions = reserved.access().admissions();
            assertThatThrownBy(() -> admissions.open(reserved.start())).isInstanceOf(TapstateException.class).hasMessageContaining("report.specSnapshot");
            assertThat(admissions.open(new ValidationReportAdmission.Open(reserved.start(), expected))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            var pipeline = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            f.configuration.artifacts().replace("flow", CanonicalHash.of(pipeline), new PipelineResource("flow", new Metadata(Map.of(), "changed after birth"),
                    pipeline.sources(), pipeline.transforms(), pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental()));
            var current = f.comparison("flow");
            assertThat(f.tasks.update(new Update(create.task(), 1, current, Settings.defaults(ValidationMethod.COUNT, 2_000), UUID.randomUUID()))).isEqualTo(Write.APPLIED);
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb); var id = new Document("_id", MongoValidationAdmissionStore.reportId(reserved.start().run()));
            assertThat(MongoValidationTaskCodec.run(reports.find(id).first().get("specSnapshot", Document.class))).isEqualTo(expected);
            assertThat(admissions.open(reserved.start())).isEqualTo(ValidationReportAdmission.Birth.DUPLICATE);
            assertThatThrownBy(() -> new ValidationReportAdmission.Open(reserved.start(), new ValidationRunSpec(current, ValidationMode.FULL, ValidationMethod.COUNT)))
                    .isInstanceOf(TapstateException.class);
            var controls = reserved.access().control(); var run = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), expected);
            assertThat(controls.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
            reports.updateOne(id, new Document("$unset", new Document("specSnapshot", "")));
            assertThatThrownBy(() -> controls.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING)))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("original-spec-snapshot");
            assertThat(f.tasks.close(create.task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(reports.find(id).first()).containsEntry("closed", true);
        }
    }

    @Test void taskCreationReservesFutureAdmissionBytesBeforeAcceptingANearLimitDefinition() {
        try (var f = new Fixture()) {
            Create selected = null;
            for (int low = 1, high = 500; low <= high;) {
                int length = (low + high) >>> 1; var candidate = f.create(f.denseComparison("flow", length));
                int bytes = MongoValidationTaskCodec.bsonBytes(MongoValidationTaskCodec.initial(candidate));
                if (bytes <= MongoValidationTaskCodec.MAX_TASK_BYTES) { selected = candidate; low = length + 1; } else high = length - 1;
            }
            assertThat(selected).isNotNull(); var candidate = selected; var row = MongoValidationTaskCodec.initial(candidate);
            assertThat(MongoValidationTaskCodec.bsonBytes(row)).isLessThanOrEqualTo(MongoValidationTaskCodec.MAX_TASK_BYTES);
            assertThat(MongoValidationTaskCodec.reservedBytes(row)).isGreaterThan(MongoValidationTaskCodec.MAX_TASK_BYTES);
            long before = f.configuration.configurationRevision();
            assertThatThrownBy(() -> f.tasks.create(candidate)).isInstanceOf(TapstateException.class).hasMessageContaining("validation.taskBytes");
            assertThat(f.configuration.configurationRevision()).isEqualTo(before); assertThat(f.tasks.read("flow", candidate.task().taskId())).isEmpty();
        }
    }

    @Test void twoClientsCannotOverbookTheLiteralDollarPipelineBudgetAndClosureDoesNotPretendToFreeBytes() throws Exception {
        try (var f = new Fixture(); var other = MongoConfigurationDomain.open(f.settings, "cluster"); var workers = Executors.newFixedThreadPool(2)) {
            f.addPipeline("$quota"); var spec = f.denseComparison("$quota", 350); var sample = f.create(spec);
            long charge = MongoValidationTaskCodec.reservedBytes(MongoValidationTaskCodec.initial(sample));
            int fit = (int) (MongoValidationTaskCodec.MAX_PIPELINE_TASK_BYTES / charge); assertThat(fit).isBetween(2, 200);
            var created = new ArrayList<Create>();
            for (int n = 0; n < fit - 1; n++) { var request = f.create(spec); assertThat(f.tasks.create(request)).isEqualTo(Write.APPLIED); created.add(request); }
            var a = f.create(spec); var b = f.create(spec); var gate = new CountDownLatch(1); long before = f.configuration.configurationRevision();
            var one = workers.submit(() -> { gate.await(); return capacityCreate(f.tasks, a, "validation.pipelineTaskBytes"); });
            var two = workers.submit(() -> { gate.await(); return capacityCreate(other.validationTasks(() -> {}), b, "validation.pipelineTaskBytes"); }); gate.countDown();
            assertThat(List.of(one.get(30, TimeUnit.SECONDS), two.get(30, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
            assertThat(f.collection().countDocuments(new Document("_id.pipelineId", "$quota"))).isEqualTo(fit);
            assertThat(f.configuration.configurationRevision()).isEqualTo(before + 1);
            assertThat(f.tasks.close(created.getFirst().task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(capacityCreate(f.tasks, f.create(spec), "validation.pipelineTaskBytes")).isFalse();
            assertThat(f.collection().countDocuments(new Document("_id.pipelineId", "$quota"))).isEqualTo(fit);
        }
    }

    @Test void differentPipelinesStillCompeteForOneClusterMetadataBudget() throws Exception {
        try (var f = new Fixture(); var other = MongoConfigurationDomain.open(f.settings, "cluster"); var workers = Executors.newFixedThreadPool(2)) {
            var specs = new ArrayList<ValidationTaskSpec>();
            for (String pipeline : List.of("quota-a", "quota-b", "quota-c", "quota-d", "quota-e")) { f.addPipeline(pipeline); specs.add(f.denseComparison(pipeline, 350)); }
            long charge = MongoValidationTaskCodec.reservedBytes(MongoValidationTaskCodec.initial(f.create(specs.getFirst())));
            int perPipeline = (int) (MongoValidationTaskCodec.MAX_PIPELINE_TASK_BYTES / charge);
            int perCluster = (int) (MongoValidationTaskCodec.MAX_CLUSTER_TASK_BYTES / charge); assertThat(perCluster).isBetween(8, 800);
            int count = 0;
            for (int pipeline = 0; pipeline < 4; pipeline++) {
                int limit = perPipeline - (pipeline == 3 ? 1 : 0);
                for (int n = 0; n < limit; n++) { assertThat(f.tasks.create(f.create(specs.get(pipeline)))).isEqualTo(Write.APPLIED); count++; }
            }
            var last = specs.get(4);
            while (count < perCluster - 1) { assertThat(f.tasks.create(f.create(last))).isEqualTo(Write.APPLIED); count++; }
            var a = f.create(last); var b = f.create(last); var gate = new CountDownLatch(1); long before = f.configuration.configurationRevision();
            var one = workers.submit(() -> { gate.await(); return capacityCreate(f.tasks, a, "validation.clusterTaskBytes"); });
            var two = workers.submit(() -> { gate.await(); return capacityCreate(other.validationTasks(() -> {}), b, "validation.clusterTaskBytes"); }); gate.countDown();
            assertThat(List.of(one.get(30, TimeUnit.SECONDS), two.get(30, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
            assertThat(f.collection().countDocuments()).isEqualTo(perCluster); assertThat(f.configuration.configurationRevision()).isEqualTo(before + 1);
        }
    }

    @Test void firstCountClaimIsUsableOnlyAfterConfigCompletion() {
        try (var f = new Fixture()) {
            var node = f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    new WorkloadOwner("node", "boot"), 1, TTL).claim();
            var config = f.configuration.validationPreparations();
            var issued = config.issue("flow", f.scope);
            var proof = f.cache.validationPreparations(f.scope).prepare(issued, WorkloadClaimFence.from(node),
                    new MongoValidationCachePreparations.InitialCountLease(1, TTL));
            var claim = proof.initialClaim(issued.subject());
            assertThat(claim.claimGeneration()).isOne();
            assertThat(claim.executionGeneration()).isOne();
            assertThatThrownBy(() -> f.configuration.loadValidationAccess("flow", f.scope, f.cache, () -> {}))
                    .isInstanceOf(TapstateException.class);

            config.complete(issued, proof);
            var access = f.configuration.loadValidationAccess("flow", f.scope, f.cache, () -> {});
            assertThat(access.claims().read(claim.key())).hasValueSatisfying(value -> {
                assertThat(value.leased()).isTrue();
                assertThat(value.claim()).isEqualTo(claim);
            });
            var epoch = SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).find(new Document("_id", "flow")).first()
                    .get("validationCountOwner", Document.class);
            assertThat(epoch).containsEntry("claimGeneration", 1L).containsEntry("executionGeneration", 1L);
        }
    }

    @Test void committedCountClaimCannotCompleteAClosingPreparation() {
        try (var f = new Fixture()) {
            var node = f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    new WorkloadOwner("node", "boot"), 1, TTL).claim();
            var config = f.configuration.validationPreparations();
            var issued = config.issue("flow", f.scope);
            var proof = f.cache.validationPreparations(f.scope).prepare(issued, WorkloadClaimFence.from(node),
                    new MongoValidationCachePreparations.InitialCountLease(1, TTL));
            assertThat(proof.initialClaim(issued.subject())).isNotNull();
            config.beginClose("flow", issued.subject().generation(), UUID.randomUUID());
            assertThatThrownBy(() -> config.complete(issued, proof)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> f.configuration.loadValidationAccess("flow", f.scope, f.cache, () -> {}))
                    .isInstanceOf(TapstateException.class);
        }
    }

    @Test void oldManualCountOwnerCannotOpenOrPublishAfterConfigEpochChanges() {
        try (var f = new Fixture()) {
            var create = f.create("flow");
            assertThat(f.tasks.create(create)).isEqualTo(Write.APPLIED);
            var saved = f.read(create.task());
            var node = f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    new WorkloadOwner("node", "boot"), 1, TTL).claim();
            var access = f.configuration.prepareCountValidationAccess("flow", f.scope, f.cache, WorkloadClaimFence.from(node), 1, TTL, () -> {});
            var first = access.takeInitialCountClaim().orElseThrow();
            assertThat(access.takeInitialCountClaim()).isEmpty();
            var owner = ValidationClaims.owner("flow", first);
            var scoped = access.forManualCount(owner);
            assertThat(scoped.observeClosedCountLedger(owner)).hasValueSatisfying(ledger ->
                    assertThat(ledger.countingGeneration()).isZero());
            assertThat(scoped.countPermissionsCurrent(owner)).isTrue();
            var spec = new ValidationRunSpec(saved.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var id = new ValidationRunIdentity(owner, saved.task().taskId(), "old-count", spec.mode(), spec.fingerprint(),
                    spec.task().mappingRevision(), spec.task().comparisonRulesVersion());
            var start = new ValidationReportAdmission.Start(saved.task(), saved.revision(), 1, UUID.randomUUID().toString(), id);
            var open = new ValidationReportAdmission.Open(start, spec);
            assertThat(scoped.admissions().reserveAndOpen(open)).contains(ValidationReportAdmission.Reservation.RESERVED);
            var run = new ValidationControlStore.Run(id, 1, start, spec);
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            var report = new Document("_id", MongoValidationAdmissionStore.reportId(id));
            reports.updateOne(report, new Document("$set", new Document("closed", true)));
            assertThatThrownBy(() -> scoped.control().joinRunning(run)).isInstanceOf(TapstateException.class);
            assertThat(scoped.control().read(owner, run)).isEmpty();
            reports.updateOne(report, new Document("$set", new Document("closed", false)));
            var control = scoped.countHandles().orElseThrow().control();
            var schema = SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb);
            schema.updateOne(new Document("_id", "config"), new Document("$set", new Document("validation.phase", "PREPARING")));
            assertThatThrownBy(() -> control.joinRunning(run)).isInstanceOf(TapstateException.class);
            schema.updateOne(new Document("_id", "config"), new Document("$set", new Document("validation.phase", "READY")));
            assertThat(control.read(owner, run)).isEmpty();
            assertThat(control.joinRunning(run)).contains(ValidationControlStore.Join.JOINED);
            assertThat(scoped.control().joinRunning(run)).contains(ValidationControlStore.Join.ALREADY_JOINED);
            assertThat(scoped.observeClosedCountLedger(owner)).isEmpty();
            var now = java.time.Instant.now();
            var read = new ValidationCheckEvent.ReadBoundary("read", "count-v1", now, now);
            var write = new ValidationResultStore.CountWrite(start.report(), spec,
                    new ValidationCountCheck(id, "mapping", "out", 1, 1, read, read));
            assertThat(scoped.results().publishCount(write)).isEqualTo(ValidationResultStore.Publication.APPLIED);

            var next = access.acquireCountTenure(WorkloadClaimFence.from(node), 1, TTL).orElseThrow();
            assertThat(next.claim().claimGeneration()).isEqualTo(first.claimGeneration() + 1);
            assertThat(next.access().countPermissionsCurrent(ValidationClaims.owner("flow", next.claim()))).isFalse();
            assertThatThrownBy(() -> scoped.countPermissionsCurrent(owner)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> scoped.observeClosedCountLedger(owner)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> scoped.admissions().reserveAndOpen(open)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> scoped.results().publishCount(write)).isInstanceOf(TapstateException.class);
            var staleRun = new ValidationControlStore.Run(id, 1, start, spec);
            assertThatThrownBy(() -> scoped.control().joinRunning(staleRun)).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isEqualTo(1);
        }
    }

    @Test void reservingAndOpeningPublishesOneReportBeforeJoiningCache() {
        try (var f = new Fixture()) {
            var create = f.create("flow");
            assertThat(f.tasks.create(create)).isEqualTo(Write.APPLIED);
            var saved = f.tasks.read("flow", create.task().taskId()).orElseThrow();
            var initial = f.reserve(saved, "first");
            var admissions = initial.access().admissions();
            assertThat(admissions.close(initial.start())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            var snapshot = new ValidationRunSpec(saved.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var first = initial.start().run();
            var identity = new ValidationRunIdentity(first.owner(), first.taskId(), "next", snapshot.mode(),
                    snapshot.fingerprint(), snapshot.task().mappingRevision(), snapshot.task().comparisonRulesVersion());
            var next = new ValidationReportAdmission.Start(saved.task(), saved.revision(), 2, UUID.randomUUID().toString(), identity);
            var open = new ValidationReportAdmission.Open(next, snapshot);
            assertThat(admissions.reserveAndOpen(open)).contains(ValidationReportAdmission.Reservation.RESERVED);
            var run = new ValidationControlStore.Run(identity, 1, next, snapshot);
            assertThat(initial.access().control().read(first.owner(), run)).isEmpty();
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            assertThat(reports.countDocuments()).isEqualTo(1);
            assertThat(reports.find(new Document("_id", MongoValidationAdmissionStore.reportId(identity))).first())
                    .containsEntry("closed", false);
            assertThat(admissions.reserveAndOpen(open)).contains(ValidationReportAdmission.Reservation.DUPLICATE);
            assertThat(reports.countDocuments()).isEqualTo(1);
            assertThat(f.tasks.read("flow", saved.task().taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(3);
            var control = initial.access().control();
            assertThat(control.joinRunning(run)).contains(ValidationControlStore.Join.JOINED);
            assertThat(control.joinRunning(run)).contains(ValidationControlStore.Join.ALREADY_JOINED);
            assertThat(control.read(first.owner(), run).orElseThrow().state()).isEqualTo(ValidationRunState.RUNNING);
        }
    }

    @Test void originalSnapshotSurvivesAnEditBeforeBirthAndCompetesWithConfigurationClosure() throws Exception {
        try (var f = new Fixture(); var other = MongoConfigurationDomain.open(f.settings, "cluster"); var workers = Executors.newFixedThreadPool(2)) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "before-edit");
            var snapshot = new ValidationRunSpec(create.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var pipeline = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            f.configuration.artifacts().replace("flow", CanonicalHash.of(pipeline), new PipelineResource("flow", new Metadata(Map.of(), "edit before report birth"),
                    pipeline.sources(), pipeline.transforms(), pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental()));
            var edited = f.comparison("flow"); assertThat(edited.fingerprint()).isNotEqualTo(create.comparison().fingerprint());
            assertThat(f.tasks.update(new Update(create.task(), 1, edited, create.settings(), UUID.randomUUID()))).isEqualTo(Write.APPLIED);
            var gate = new CountDownLatch(1);
            var birth = workers.submit(() -> { gate.await(); return reserved.access().admissions().open(new ValidationReportAdmission.Open(reserved.start(), snapshot)); });
            var close = workers.submit(() -> { gate.await(); return other.validationTasks(() -> {}).close(create.task()); }); gate.countDown();
            var opened = birth.get(15, TimeUnit.SECONDS); assertThat(opened).isIn(ValidationReportAdmission.Birth.CREATED, ValidationReportAdmission.Birth.CLOSED);
            assertThat(close.get(15, TimeUnit.SECONDS)).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            var current = f.read(create.task()); assertThat(current.closed()).isTrue(); assertThat(current.full().permission().phase()).isEqualTo(Phase.CLOSED);
            assertThat(current.full().permission().start()).isEqualTo(reserved.start());
            var report = SystemCollections.VALIDATION_REPORTS.on(f.configDb).find().first();
            if (report == null) assertThat(opened).isEqualTo(ValidationReportAdmission.Birth.CLOSED);
            else { assertThat(report).containsEntry("closed", true); assertThat(MongoValidationTaskCodec.run(report.get("specSnapshot", Document.class))).isEqualTo(snapshot); }
            assertThat(reserved.access().admissions().open(reserved.start())).isEqualTo(ValidationReportAdmission.Birth.CLOSED);
        }
    }

    @Test void aTypedRunMissingItsSnapshotCannotBeReadAsLegacyUnknownMetadata() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "missing-description");
            var spec = new ValidationRunSpec(create.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var run = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), spec); var control = reserved.access().control();
            control.join(run);
            SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(new Document("_id", MongoValidationControlStore.runId(run)),
                    new Document("$unset", new Document("specSnapshot", "")));
            var coordinates = new ValidationControlStore.Run(run.identity(), 1, run.admission());
            assertThatThrownBy(() -> control.read(run.identity().owner(), coordinates)).isInstanceOf(TapstateException.class);
            assertThat(control.snapshot(run.identity().owner()).active()).hasSize(1);
            f.tasks.close(create.task());
            assertThat(control.transition(new ValidationControlStore.Transition(coordinates, ValidationRunState.STARTING, ValidationRunState.STOPPING))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.transition(new ValidationControlStore.Transition(coordinates, ValidationRunState.STOPPING, ValidationRunState.STOPPED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.retire(new ValidationControlStore.Retirement(coordinates, coordinates.report(), ValidationRunState.STOPPED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
        }
    }

    @Test void hotDelayKeepsSavedIntentSeparateFromExactRunningAcknowledgment() {
        try (var f = new Fixture()) {
            var create = f.create(f.denseComparison("flow", 1)); f.tasks.create(create);
            var saved = f.read(create.task()); var reserved = f.reserve(saved, "incremental", ValidationMode.INCREMENTAL);
            var spec = new ValidationRunSpec(create.comparison(), ValidationMode.INCREMENTAL, ValidationMethod.FULL_COLUMN);
            var run = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), spec); var control = reserved.access().control();
            assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
            var first = new ValidationControlStore.Delay(run, saved.schedulingRevision(), saved.schedulingCommandId(), 1_000);
            assertThat(control.requestDelay(first)).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.delays(run.identity().owner(), run).requested().schedulingRevision()).isOne();
            assertThat(control.delays(run.identity().owner(), run).applied()).isNull();
            assertThat(control.acknowledgeDelay(first)).isEqualTo(ValidationControlStore.Mutation.STALE);
            reserved.access().admissions().open(new ValidationReportAdmission.Open(run.admission(), spec));
            control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING));
            assertThat(control.acknowledgeDelay(first)).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.acknowledgeDelay(first)).isEqualTo(ValidationControlStore.Mutation.ALREADY_APPLIED);
            assertThat(control.requestDelay(first)).isEqualTo(ValidationControlStore.Mutation.ALREADY_APPLIED);
            var edit = new Update(create.task(), 1, create.comparison(), Settings.defaults(ValidationMethod.COUNT, 2_000), UUID.randomUUID());
            assertThat(f.tasks.update(edit)).isEqualTo(Write.APPLIED);
            var second = new ValidationControlStore.Delay(run, 2, edit.commandId(), 2_000);
            assertThat(control.acknowledgeDelay(second)).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.requestDelay(second)).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            var pending = control.delays(run.identity().owner(), run);
            assertThat(pending.requested().schedulingRevision()).isEqualTo(2); assertThat(pending.applied().schedulingRevision()).isOne();
            assertThat(control.requestDelay(first)).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.acknowledgeDelay(first)).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.requestDelay(new ValidationControlStore.Delay(run, 2, UUID.randomUUID(), 2_000))).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.requestDelay(new ValidationControlStore.Delay(run, 2, edit.commandId(), 3_000))).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.acknowledgeDelay(second)).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            control.transition(new ValidationControlStore.Transition(run, ValidationRunState.RUNNING, ValidationRunState.STOPPING));
            assertThat(control.acknowledgeDelay(second)).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.requestDelay(second)).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(f.tasks.close(create.task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(control.requestDelay(second)).isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.delays(run.identity().owner(), run).applied().schedulingRevision()).isEqualTo(2);
        }
    }

    @Test void aCommittedDelayOperationReportsUnknownWhenConfigurationChangesBeforeItsReply() throws Exception {
        for (boolean acknowledge : List.of(false, true)) {
            try (var f = new Fixture(); var workers = Executors.newFixedThreadPool(1)) {
                var create = f.create(f.denseComparison("flow", 1)); f.tasks.create(create);
                var saved = f.read(create.task()); var reserved = f.reserve(saved, "delay-reply", ValidationMode.INCREMENTAL);
                var spec = new ValidationRunSpec(create.comparison(), ValidationMode.INCREMENTAL, ValidationMethod.FULL_COLUMN);
                var run = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), spec); var ordinary = reserved.access().control();
                ordinary.join(run); reserved.access().admissions().open(new ValidationReportAdmission.Open(run.admission(), spec));
                ordinary.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING));
                var change = new ValidationControlStore.Delay(run, 1, saved.schedulingCommandId(), 1_000);
                if (acknowledge) ordinary.requestDelay(change);
                var committed = new CountDownLatch(1); var releaseReply = new CountDownLatch(1); var once = new java.util.concurrent.atomic.AtomicBoolean(true);
                var listener = new com.mongodb.event.CommandListener() {
                    @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                        if (!event.getCommandName().equals("commitTransaction") || !once.compareAndSet(true, false)) return;
                        committed.countDown();
                        try { if (!releaseReply.await(15, TimeUnit.SECONDS)) throw new AssertionError("test reply gate timed out"); }
                        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                    }
                };
                var clientSettings = com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(CACHE.getReplicaSetUrl(f.cacheDb.getName())))
                        .addCommandListener(listener).build();
                try (var cacheClient = MongoClients.create(clientSettings)) {
                    var permission = f.configuration.validationPreparations().issue("flow", f.scope);
                    var intercepted = new MongoValidationControlStore(cacheClient, cacheClient.getDatabase(f.cacheDb.getName()), f.scope, () -> {},
                            new MongoValidationPreparations.Authority(permission));
                    var operation = workers.submit(() -> acknowledge ? intercepted.acknowledgeDelay(change) : intercepted.requestDelay(change));
                    try {
                        assertThat(committed.await(10, TimeUnit.SECONDS)).isTrue();
                        assertThat(f.tasks.update(new Update(create.task(), 1, create.comparison(), Settings.defaults(ValidationMethod.COUNT, 2_000), UUID.randomUUID()))).isEqualTo(Write.APPLIED);
                    } finally { releaseReply.countDown(); }
                    assertThatThrownBy(() -> operation.get(10, TimeUnit.SECONDS)).isInstanceOf(java.util.concurrent.ExecutionException.class)
                            .hasCauseInstanceOf(TapstateException.class).hasStackTraceContaining("delay-saved-changed");
                    var original = ordinary.delays(run.identity().owner(), run); assertThat(original.requested().schedulingRevision()).isOne();
                    if (acknowledge) assertThat(original.applied().schedulingRevision()).isOne(); else assertThat(original.applied()).isNull();
                    assertThat(f.read(create.task()).schedulingRevision()).isEqualTo(2);
                }
            }
        }
    }

    @Test void malformedDelayFactsAreDiagnosedButNeverBlockOriginalRunClosure() {
        try (var f = new Fixture()) {
            var create = f.create(f.denseComparison("flow", 1)); f.tasks.create(create); var saved = f.read(create.task());
            var reserved = f.reserve(saved, "delay-corruption", ValidationMode.INCREMENTAL);
            var spec = new ValidationRunSpec(create.comparison(), ValidationMode.INCREMENTAL, ValidationMethod.FULL_COLUMN);
            var run = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), spec); var control = reserved.access().control();
            control.join(run); var change = new ValidationControlStore.Delay(run, 1, saved.schedulingCommandId(), 1_000); control.requestDelay(change);
            var rows = SystemCollections.VALIDATION_RUNS.on(f.cacheDb); var id = new Document("_id", MongoValidationControlStore.runId(run));
            var correct = rows.find(id).first().get("delayRequested", Document.class);
            for (var bad : List.of(new Document(correct).append("formatVersion", null), new Document(correct).append("commandId", "bad"),
                    new Document(correct).append("schedulingRevision", 0L), new Document(correct).append("extra", true))) {
                rows.updateOne(id, new Document("$set", new Document("delayRequested", bad)));
                assertThatThrownBy(() -> control.delays(run.identity().owner(), run)).isInstanceOf(TapstateException.class).hasMessageContaining("delay-facts");
                assertThatThrownBy(() -> control.requestDelay(change)).isInstanceOf(TapstateException.class).hasMessageContaining("delay-facts");
            }
            f.tasks.close(create.task());
            control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.STOPPING));
            control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STOPPING, ValidationRunState.STOPPED));
            assertThat(control.retire(new ValidationControlStore.Retirement(run, run.report(), ValidationRunState.STOPPED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
        }
    }

    @Test void cacheQueriesKeepTheOriginalRunSnapshotAndExposeRetirementWithoutResumingIt() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "queried");
            var spec = new ValidationRunSpec(create.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var run = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), spec); var owner = run.identity().owner();
            var control = reserved.access().control(); var empty = control.snapshot(owner);
            assertThat(empty.countingGeneration()).isZero(); assertThat(empty.active()).isEmpty();
            assertThatThrownBy(() -> control.join(new ValidationControlStore.Run(run.identity(), 1, run.admission())))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("control.specSnapshot");
            assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
            assertThat(reserved.access().admissions().open(new ValidationReportAdmission.Open(run.admission(), spec))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            var starting = control.snapshot(owner); assertThat(starting.ledgerOwner()).isEqualTo(owner); assertThat(starting.active()).hasSize(1);
            assertThat(starting.active().getFirst().run().snapshot()).isNull(); assertThat(starting.active().getFirst().run().identity()).isEqualTo(run.identity());
            assertThat(starting.active().getFirst().state()).isEqualTo(ValidationRunState.STARTING);
            var coordinates = new ValidationControlStore.Run(run.identity(), 1, run.admission());
            assertThat(control.read(owner, coordinates).orElseThrow().run().snapshot()).isEqualTo(spec);
            assertThat(control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.read(owner, run).orElseThrow().state()).isEqualTo(ValidationRunState.RUNNING);
            assertThat(f.tasks.update(new Update(create.task(), 1, create.comparison(), Settings.defaults(ValidationMethod.COUNT, 2_000), UUID.randomUUID()))).isEqualTo(Write.APPLIED);
            assertThat(control.read(owner, run).orElseThrow().run().snapshot()).isEqualTo(spec);
            assertThat(f.tasks.close(create.task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(control.transition(new ValidationControlStore.Transition(coordinates, ValidationRunState.RUNNING, ValidationRunState.STOPPING))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.transition(new ValidationControlStore.Transition(coordinates, ValidationRunState.STOPPING, ValidationRunState.STOPPED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.retire(new ValidationControlStore.Retirement(coordinates, run.report(), ValidationRunState.STOPPED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            var terminal=control.read(owner, coordinates).orElseThrow();
            assertThat(terminal.run()).isEqualTo(run);assertThat(terminal.state()).isEqualTo(ValidationRunState.STOPPED);
            assertThat(terminal.retired()).isTrue();assertThat(terminal.endedAt()).isNotNull();
            assertThat(control.retire(new ValidationControlStore.Retirement(coordinates, run.report(), ValidationRunState.STOPPED)))
                    .isEqualTo(ValidationControlStore.Mutation.ALREADY_APPLIED);
            assertThat(control.read(owner, coordinates).orElseThrow().endedAt()).isEqualTo(terminal.endedAt());
            var stopped = control.snapshot(owner); assertThat(stopped.closed()).isTrue(); assertThat(stopped.active()).isEmpty(); assertThat(stopped.retainedRuns()).isOne();
            SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(new Document("_id", MongoValidationControlStore.runId(run)),
                    new Document("$unset", new Document("formatVersion", "")));
            assertThatThrownBy(() -> control.read(owner, coordinates)).isInstanceOf(TapstateException.class);
            SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(new Document("_id", MongoValidationControlStore.runId(run)),
                    new Document("$set", new Document("formatVersion", null)));
            assertThatThrownBy(() -> control.read(owner, coordinates)).isInstanceOf(TapstateException.class);
        }
    }

    @Test void successorClosesOnlyObsoleteRightsAndTerminatesOldMetadataBeforeAdmittingANewRun() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create); var reserved = f.reserve(f.read(create.task()), "obsolete");
            var spec = new ValidationRunSpec(create.comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
            var old = new ValidationControlStore.Run(reserved.start().run(), 1, reserved.start(), spec); var oldOwner = old.identity().owner();
            var control = reserved.access().control(); assertThat(control.join(old)).isEqualTo(ValidationControlStore.Join.JOINED);
            reserved.access().admissions().open(new ValidationReportAdmission.Open(old.admission(), spec));
            var orphan = f.create("flow"); f.tasks.create(orphan);
            var orphanIdentity = new ValidationRunIdentity(oldOwner, orphan.task().taskId(), "orphan", ValidationMode.FULL, spec.fingerprint(), 1, "rules-v1");
            var orphanStart = new ValidationReportAdmission.Start(orphan.task(), 1, 1, UUID.randomUUID().toString(), orphanIdentity);
            assertThat(reserved.access().admissions().reserve(orphanStart)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            var oldClaims = reserved.access().claims(); var key = ValidationClaims.key("cluster", "flow");
            var oldClaim = oldClaims.read(key).orElseThrow().claim(); assertThat(oldClaims.release(oldClaim)).isTrue();
            var node = f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "successor-node"),
                    new WorkloadOwner("successor-node", "successor-boot"), 1, TTL).claim();
            var successor = f.configuration.prepareValidationAccess("flow", f.scope, f.cache, WorkloadClaimFence.from(node), () -> {});
            var claims = successor.claims(); var acquired = claims.acquire(key, node.owner(), 1, TTL).claim();
            var executing = claims.advanceExecution(acquired, 1, Set.of(node.owner().nodeId())).orElseThrow(); var owner = ValidationClaims.owner("flow", executing);
            assertThat(owner.claimGeneration()).isGreaterThan(oldOwner.claimGeneration());
            var current = successor.control(); assertThat(current.snapshot(owner).ledgerOwner()).isEqualTo(oldOwner);
            assertThat(successor.closeObsoletePermissions(owner, 20)).isTrue();
            assertThat(f.read(create.task()).closed()).isFalse(); assertThat(f.read(create.task()).full().permission().phase()).isEqualTo(Phase.CLOSED);
            assertThat(f.read(orphan.task()).closed()).isFalse(); assertThat(f.read(orphan.task()).full().permission().phase()).isEqualTo(Phase.CLOSED);
            var obsoleteId = new Document("_id", MongoValidationControlStore.runId(old));
            SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(obsoleteId,
                    new Document("$set", new Document("specSnapshot", new Document("formatVersion", 999))));
            assertThatThrownBy(() -> current.read(owner, old)).isInstanceOf(TapstateException.class);
            assertThatCode(() -> assertThat(current.terminateLostOwner(new ValidationControlStore.LostOwner(owner,
                    new ValidationControlStore.Run(old.identity(), 1, old.admission()), old.report()))).isEqualTo(ValidationControlStore.Mutation.APPLIED))
                    .doesNotThrowAnyException();
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).find(obsoleteId).first()).containsEntry("state", "FAILED").containsEntry("retired", true);
            assertThatThrownBy(() -> current.read(owner, old)).isInstanceOf(TapstateException.class);
            assertThat(current.snapshot(owner).active()).isEmpty();
            var identity = new ValidationRunIdentity(owner, create.task().taskId(), "fresh", ValidationMode.FULL, spec.fingerprint(), 1, "rules-v1");
            var start = new ValidationReportAdmission.Start(create.task(), 1, 2, UUID.randomUUID().toString(), identity);
            assertThat(successor.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            var next = new ValidationControlStore.Run(identity, 2, start, spec); assertThat(current.join(next)).isEqualTo(ValidationControlStore.Join.JOINED);
            assertThat(successor.closeObsoletePermissions(owner, 20)).isTrue();
            assertThat(f.read(create.task()).full().permission().start()).isEqualTo(start); assertThat(f.read(create.task()).full().permission().phase()).isEqualTo(Phase.OPEN);
            assertThatThrownBy(() -> reserved.access().closeObsoletePermissions(oldOwner, 20)).isInstanceOf(TapstateException.class);
            assertThat(f.read(create.task()).full().permission().start()).isEqualTo(start);
            assertThat(successor.admissions().open(new ValidationReportAdmission.Open(start, spec))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            assertThat(current.snapshot(owner).active()).hasSize(1);
        }
    }

    private static boolean capacityCreate(ValidationTaskStore tasks, Create request, String limit) {
        try { assertThat(tasks.create(request)).isEqualTo(Write.APPLIED); return true; }
        catch (TapstateException refusal) {
            assertThat(refusal.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED); assertThat(refusal.getMessage()).contains(limit); return false;
        }
    }

    record Reserved(MongoConfigurationDomain.ValidationAccess access, ValidationReportAdmission.Start start) {}
    @Test void positiveScheduledCoverageRefusesLegacyRowsAcrossAllOrdinaryTaskPaths() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create);
            var legacy = f.document(create.task()); legacy.put("formatVersion", 1);
            legacy.get("modes", Document.class).get("full", Document.class).remove("scheduledAdmission");
            f.collection().replaceOne(new Document("_id", legacy.get("_id")), legacy);
            long version = f.configuration.configurationRevision();
            for (Runnable action : List.<Runnable>of(
                    () -> f.tasks.update(new Update(create.task(), 1, create.comparison(), create.settings(), UUID.randomUUID())),
                    () -> f.tasks.disableSchedule(new DisableSchedule(create.task(), 1, UUID.randomUUID())),
                    () -> f.tasks.inputs(create.task(), 1), () -> f.tasks.list("flow", 0, 20),
                    () -> f.tasks.create(create), () -> f.tasks.close(create.task()))) {
                assertThatThrownBy(action::run).isInstanceOf(TapstateException.class);
                assertThat(f.document(create.task())).isEqualTo(legacy);
                assertThat(f.configuration.configurationRevision()).isEqualTo(version);
            }
        }
    }

    @Test void reportBirthRefusesLegacyBytesRestoredUnderPositiveScheduledCoverage() {
        try(var f=new Fixture()) {
            var create=f.create("flow");f.tasks.create(create);var saved=f.read(create.task());
            var start=scheduled(saved,java.time.Instant.parse("2026-11-01T00:01:00Z"),1);
            var admissions=new MongoValidationAdmissionStore(f.configClient,f.configDb,"cluster",()->{});
            assertThat(admissions.reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            var legacy=f.document(create.task());legacy.put("formatVersion",1);
            legacy.get("modes",Document.class).get("full",Document.class).remove("scheduledAdmission");
            f.collection().replaceOne(new Document("_id",legacy.get("_id")),legacy);
            var spec=new ValidationRunSpec(saved.comparison(),ValidationMode.FULL,saved.settings().full().method());
            assertThatThrownBy(()->admissions.open(new ValidationReportAdmission.Open(start,spec)))
                    .isInstanceOfSatisfying(TapstateException.class,failure->assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(f.document(create.task())).isEqualTo(legacy);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isZero();
        }
    }

    @Test void reportBirthRejectsANoncanonicalScheduledCommandInTheOriginalHeader() {
        try(var f=new Fixture()) {
            var create=f.create("flow");f.tasks.create(create);var saved=f.read(create.task());
            var due=java.time.Instant.parse("2026-11-01T00:01:00Z");var start=scheduled(saved,due,1);
            var admissions=new MongoValidationAdmissionStore(f.configClient,f.configDb,"cluster",()->{});
            assertThat(admissions.reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            var corrupt=f.document(create.task());
            corrupt.get("modes",Document.class).get("full",Document.class).put("scheduledAdmission",
                    MongoValidationTaskCodec.watermark(new ScheduledAdmission(1,due,UUID.fromString("00000000-0000-4000-8000-000000000001"),1L)));
            f.collection().replaceOne(new Document("_id",corrupt.get("_id")),corrupt);
            assertThatThrownBy(()->f.read(create.task())).isInstanceOf(TapstateException.class);
            var spec=new ValidationRunSpec(saved.comparison(),ValidationMode.FULL,saved.settings().full().method());
            assertThatThrownBy(()->admissions.open(new ValidationReportAdmission.Open(start,spec)))
                    .isInstanceOfSatisfying(TapstateException.class,failure->assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(f.document(create.task())).isEqualTo(corrupt);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isZero();
        }
    }

    @Test void directAdmissionRejectsMalformedWatermarksWithCodedStorageErrors() {
        try(var f=new Fixture()) {
            var create=f.create("flow");f.tasks.create(create);
            var start=scheduled(f.read(create.task()),java.time.Instant.parse("2026-11-01T00:01:00Z"),1);
            var admissions=new MongoValidationAdmissionStore(f.configClient,f.configDb,"cluster",()->{});
            var original=f.document(create.task());
            for(Object broken:List.of("wrong-bson-type",new Document("scopeRevision",1L).append("lastDue","invalid")
                    .append("lastCommand",UUID.randomUUID().toString()).append("lastSequence",1L))) {
                var row=new org.bson.RawBsonDocument(original,new org.bson.codecs.DocumentCodec()).decode(new org.bson.codecs.DocumentCodec());
                row.get("modes",Document.class).get("full",Document.class).put("scheduledAdmission",broken);
                f.collection().replaceOne(new Document("_id",row.get("_id")),row);
                for(Runnable action:List.<Runnable>of(()->admissions.reserve(start),()->admissions.open(start),()->admissions.close(start))) {
                    assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,failure->assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                    assertThat(f.document(create.task())).isEqualTo(row);
                }
            }
        }
    }

    @Test void scheduledRetryRechecksTheWindowOnlyBeforeFirstGrant() {
        try (var f = new Fixture()) {
            var create = f.create("flow");
            var due = java.time.Instant.parse("2026-11-01T00:01:00Z");
            var schedule = new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, due.minusSeconds(60), "UTC");
            var settings = new Settings(new Full(ValidationMethod.COUNT, 1, schedule, true, 1), create.settings().incremental());
            f.tasks.create(new Create(create.task(), create.comparison(), settings, create.commandId()));
            var admission = new MongoValidationAdmissionStore(f.configClient, f.configDb, "cluster", () -> {});
            var start = scheduled(f.read(create.task()), due, 1);
            var before = f.document(create.task());
            var attempts = new java.util.concurrent.atomic.AtomicInteger();
            var admin = f.configClient.getDatabase("admin");
            try {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("update")).append("errorCode", 112)
                                .append("errorLabels", List.of("TransientTransactionError"))));
                assertThat(admission.reserveScheduled(start, due, intervalCalculator(), () -> attempts.incrementAndGet() == 1))
                        .isEqualTo(ValidationReportAdmission.Reservation.WINDOW_EXPIRED);
            } finally {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
            assertThat(attempts.get()).isEqualTo(2);
            assertThat(f.document(create.task())).isEqualTo(before);
            assertThat(admission.reserveScheduled(start, due, intervalCalculator(), () -> true))
                    .isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(admission.reserveScheduled(start, due, intervalCalculator(), () -> false))
                    .isEqualTo(ValidationReportAdmission.Reservation.DUPLICATE);
            assertThat(f.read(create.task()).full().nextStartSequence()).isEqualTo(2);
        }
    }

    @Test void scheduledWatermarkSurvivesManualPermissionAndReportHistoryLoss() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); var due = java.time.Instant.parse("2026-11-01T00:01:00Z");
            var schedule = new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, due.minusSeconds(60), "UTC");
            var settings = new Settings(new Full(ValidationMethod.COUNT, 1, schedule, true, 1), create.settings().incremental());
            f.tasks.create(new Create(create.task(), create.comparison(), settings, create.commandId()));
            var admissions = new MongoValidationAdmissionStore(f.configClient, f.configDb, "cluster", () -> {});
            var first = scheduled(f.read(create.task()), due, 1);
            assertThat(admissions.reserveScheduled(first, due, intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(admissions.reserveScheduled(first, due, intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.DUPLICATE);
            assertThat(admissions.close(first)).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            var manual = new ValidationReportAdmission.Start(first.task(), 1, 2, UUID.randomUUID().toString(),
                    new ValidationRunIdentity(first.run().owner(), first.task().taskId(), "manual", ValidationMode.FULL, first.run().specHash(), 1, first.run().comparisonRulesVersion()));
            assertThat(admissions.reserve(manual)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            admissions.close(manual);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteMany(new Document());
            var delayed = scheduled(f.read(create.task()), due, 3);
            assertThat(admissions.reserveScheduled(delayed, due, intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.STALE);
            assertThat(f.read(create.task()).full().nextStartSequence()).isEqualTo(3);
            assertThat(f.read(create.task()).full().scheduledAdmission().lastDue()).isEqualTo(due);
            var future = scheduled(f.read(create.task()), due.plusSeconds(60), 3);
            assertThat(admissions.reserveScheduled(future, due.plusSeconds(60), intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(admissions.reserveScheduled(first, due, intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.STALE);
            admissions.close(future);
            var saved = f.read(create.task());
            f.tasks.update(new Update(saved.task(), saved.revision(), saved.comparison(), saved.settings(), UUID.randomUUID()));
            assertThat(f.read(create.task()).full().scheduledAdmission()).isEqualTo(new ScheduledAdmission(2, null, null, null));
            assertThat(admissions.reserveScheduled(delayed, due, intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.STALE);
        }
    }

    @Test void replacingLostCachePreservesTheAuthoritativeScheduledWatermark() {
        try(var f=new Fixture()) {
            f.configuration.bindings().complete(new StorageSetupScope("cluster","installation","setup",1));
            f.configuration.firstAdmin().create(f.configuration.firstAdmin().load().orElseThrow().scope(),new User("admin","fixture-hash","admin"));
            var create=f.create("flow");var due=java.time.Instant.parse("2026-11-01T00:01:00Z");
            var schedule=new ValidationSchedule.Interval(1,ValidationSchedule.Unit.MINUTES,due.minusSeconds(60),"UTC");
            f.tasks.create(new Create(create.task(),create.comparison(),new Settings(new Full(ValidationMethod.COUNT,1,schedule,true,1),create.settings().incremental()),create.commandId()));
            var admission=new MongoValidationAdmissionStore(f.configClient,f.configDb,"cluster",()->{});
            var start=scheduled(f.read(create.task()),due,1);
            assertThat(admission.reserveScheduled(start,due,intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            admission.close(start);
            var before=f.document(create.task()).get("modes",Document.class).get("full",Document.class).get("scheduledAdmission",Document.class);
            var marker=SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).find(new Document("_id","config")).first().get("validation",Document.class).get("scheduledAdmission",Document.class);
            f.cacheDb.drop();
            try(var target=MongoCacheDomain.connect(f.endpoint,Duration.ofSeconds(5),"watermark-cache-loss")) {
                var auth=f.configuration.prepareAuthenticationRecovery(target,()->{});
                var hashes=new TreeMap<String,String>();f.configuration.artifacts().list().forEach(resource->hashes.put(resource.id(),CanonicalHash.of(resource)));
                var manifest=new StorageRecoveryCommands.Manifest(new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER,Set.of()),Set.of("flow"),hashes,
                        CacheRecoveryStore.clusterDependencyHash(auth.authScope(),f.configuration.cacheRecoveries().inspectCluster(auth.authScope())),f.configuration.configurationRevision());
                var commands=f.configuration.recoveryCommands();
                f.configuration.cacheRecoveries().stageCluster(commands.confirm(commands.plan(auth.authScope(),manifest,null,null)));
                var running=commands.current(auth.authScope()).orElseThrow();
                f.configuration.prepareStoppedRecovery(target,running,()->{});commands.complete(running);
                assertThat(f.read(create.task()).full().scheduledAdmission().lastDue()).isEqualTo(due);
                assertThat(f.document(create.task()).get("modes",Document.class).get("full",Document.class).get("scheduledAdmission",Document.class)).isEqualTo(before);
                assertThat(SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).find(new Document("_id","config")).first().get("validation",Document.class).get("scheduledAdmission",Document.class)).isEqualTo(marker);
                var delayed=scheduled(f.read(create.task()),due,2);
                assertThat(admission.reserveScheduled(delayed,due,intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.STALE);
            }
        }
    }

    @Test void scheduledRaceUsesOneConfigTransactionAndNeverRebasesTheLoser() throws Exception {
        try (var f = new Fixture(); var workers = Executors.newFixedThreadPool(2)) {
            var create = f.create("flow"); var due = java.time.Instant.parse("2026-11-01T00:01:00Z");
            var schedule = new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, due.minusSeconds(60), "UTC");
            f.tasks.create(new Create(create.task(), create.comparison(), new Settings(new Full(ValidationMethod.COUNT, 1, schedule, true, 1), create.settings().incremental()), create.commandId()));
            var a = new MongoValidationAdmissionStore(f.configClient, f.configDb, "cluster", () -> {});
            var b = new MongoValidationAdmissionStore(f.configClient, f.configDb, "cluster", () -> {});
            var start = scheduled(f.read(create.task()), due, 1); var gate = new CountDownLatch(1);
            var one = workers.submit(() -> { gate.await(); return a.reserveScheduled(start, due, intervalCalculator()); });
            var two = workers.submit(() -> { gate.await(); return b.reserveScheduled(start, due, intervalCalculator()); }); gate.countDown();
            assertThat(List.of(one.get(10, TimeUnit.SECONDS), two.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(ValidationReportAdmission.Reservation.RESERVED, ValidationReportAdmission.Reservation.DUPLICATE);
            assertThat(f.read(create.task()).full().nextStartSequence()).isEqualTo(2);
            assertThat(f.read(create.task()).full().scheduledAdmission().lastSequence()).isEqualTo(1);
            a.close(start);
            var wrongDue = due.plusSeconds(1); var wrong = scheduled(f.read(create.task()), wrongDue, 2);
            assertThat(a.reserveScheduled(wrong, wrongDue, intervalCalculator())).isEqualTo(ValidationReportAdmission.Reservation.STALE);
        }
    }

    @Test void legacyScheduledUpgradeIsExplicitBoundedResumableAndPreservesClosedRuns() {
        try (var f = new Fixture()) {
            var create = f.create("flow"); f.tasks.create(create);
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb);
            var schema = schemas.find(new Document("_id", "config")).first();
            var marker = new Document(schema.get("validation", Document.class)); marker.put("formatVersion", 1); marker.remove("scheduledAdmission");
            schemas.updateOne(new Document("_id", "config"), new Document("$set", new Document("validation", marker)));
            var legacy = new Document(f.document(create.task())); legacy.put("formatVersion", 1);
            legacy.get("modes", Document.class).get("full", Document.class).remove("scheduledAdmission");
            f.collection().replaceOne(new Document("_id", legacy.get("_id")), legacy);
            try (var ordinary = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(ordinary.validationTasks(() -> {}).read("flow", create.task().taskId()).orElseThrow().full().scheduledAdmission()).isNull();
            }
            assertThat(f.document(create.task())).isEqualTo(legacy);
            var cacheBefore = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.cacheDb).find().first();
            var operation = UUID.randomUUID();
            try (var upgrade = MongoConfigurationDomain.ValidationScheduledPreparation.open(f.settings, "cluster", operation)) {
                assertThatThrownBy(() -> f.tasks.update(new Update(create.task(), 1, create.comparison(), create.settings(), UUID.randomUUID()))).isInstanceOf(TapstateException.class);
                assertThat(upgrade.advance(1).ready()).isFalse();
                assertThat(f.document(create.task()).getLong("revision")).isEqualTo(2);
            }
            assertThatThrownBy(() -> MongoConfigurationDomain.ValidationScheduledPreparation.open(f.settings, "cluster", UUID.randomUUID())).isInstanceOf(TapstateException.class);
            try (var resumed = MongoConfigurationDomain.ValidationScheduledPreparation.open(f.settings, "cluster", operation)) {
                assertThat(resumed.advance(1).ready()).isTrue();
                assertThat(resumed.advance(1).initializedTasks()).isEqualTo(1);
            }
            var saved = f.read(create.task());
            assertThat(saved.task()).isEqualTo(create.task()); assertThat(saved.revision()).isEqualTo(2);
            assertThat(saved.full().nextStartSequence()).isEqualTo(1); assertThat(saved.settings()).isEqualTo(create.settings());
            assertThat(saved.full().scheduledAdmission()).isEqualTo(new ScheduledAdmission(2, null, null, null));
            assertThat(SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.cacheDb).find().first()).isEqualTo(cacheBefore);
            assertThat(schemas.find(new Document("_id", "config")).first().getInteger("installedVersion")).isEqualTo(schema.getInteger("installedVersion"));
            var damaged = f.document(create.task()); damaged.get("modes", Document.class).get("full", Document.class).remove("scheduledAdmission");
            f.collection().replaceOne(new Document("_id", damaged.get("_id")), damaged);
            assertThatThrownBy(() -> f.read(create.task())).isInstanceOf(TapstateException.class);
        }
    }

    private static ValidationReportAdmission.Start scheduled(Snapshot snapshot, java.time.Instant due, long sequence) {
        var task = snapshot.task();
        var command = ValidationScheduleIdentity.command(task.clusterId(), task.pipelineId(), task.taskId(), task.generation(), snapshot.revision(), due);
        var spec = new ValidationRunSpec(snapshot.comparison(), ValidationMode.FULL, snapshot.settings().full().method());
        var owner = new ValidationOwner(task.clusterId(), task.pipelineId(), "node", "boot", 1, 1, 1);
        return new ValidationReportAdmission.Start(task, snapshot.revision(), sequence, command.toString(),
                new ValidationRunIdentity(owner, task.taskId(), "cycle-" + sequence, ValidationMode.FULL, spec.fingerprint(), snapshot.comparison().mappingRevision(), snapshot.comparison().comparisonRulesVersion()));
    }
    static ValidationSchedule.Calculator intervalCalculator() {
        return new ValidationSchedule.Calculator() {
            public ValidationSchedule.Preview preview(ValidationSchedule schedule, java.time.Instant base, long revision, ValidationSchedule.SearchBudget budget) { throw new UnsupportedOperationException(); }
            public java.time.Instant nextAfter(ValidationSchedule schedule, java.time.Instant after, ValidationSchedule.SearchBudget budget) {
                var interval = (ValidationSchedule.Interval) schedule; long seconds = Math.multiplyExact(interval.every(), 60);
                return interval.anchor().plusSeconds(Math.multiplyExact(Math.floorDiv(java.time.Duration.between(interval.anchor(), after).getSeconds(), seconds) + 1, seconds));
            }
        };
    }


    @Test void successHandoffRequiredByServerRefusesUnpreparedFullWithoutRejectingIncremental() {
        try (var f = new Fixture()) {
            f.configuration.requireValidationHandoffOnAdmission();
            var owner = handoffOwner(f, false);
            var due = java.time.Instant.parse("2026-11-01T00:01:00Z");
            var dueSettings = new Full(ValidationMethod.COUNT, 1,
                    new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, due.minusSeconds(60), "UTC"), true, 1);
            var task = handoffTask(f, dueSettings);
            var manual = owner.start(task, "manual", ValidationMode.FULL);
            var scheduled = new ValidationReportAdmission.Start(manual.task(), manual.configurationRevision(), manual.sequence(),
                    ValidationScheduleIdentity.command("cluster", "flow", task.task().taskId(), task.task().generation(), task.revision(), due).toString(),
                    owner.start(task, "scheduled", ValidationMode.FULL).run());
            var run = owner.run(task, "atomic");
            var admissions = owner.access().admissions();
            var version = f.configuration.configurationRevision();
            var before = f.document(task.task());
            for (Runnable attempt : List.<Runnable>of(() -> admissions.reserve(manual),
                    () -> admissions.reserveScheduled(scheduled, due, intervalCalculator()),
                    () -> admissions.reserveAndOpen(new ValidationReportAdmission.Open(run.admission(), run.snapshot())))) {
                assertThatThrownBy(attempt::run).isInstanceOfSatisfying(TapstateException.class,
                        refusal -> assertThat(refusal.code()).isEqualTo(StoreError.INITIALIZATION_REFUSED));
            }
            assertThat(f.document(task.task())).isEqualTo(before);
            assertThat(f.configuration.configurationRevision()).isEqualTo(version);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isZero();
            assertThat(f.configDb.listCollectionNames()).doesNotContain(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName());

            var incremental = f.create(f.denseComparison("flow", 4));
            assertThat(f.tasks.create(incremental)).isEqualTo(Write.APPLIED);
            var admitted = owner.start(f.read(incremental.task()), "incremental", ValidationMode.INCREMENTAL);
            assertThat(admissions.reserve(admitted)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
        }
    }

    @Test void successHandoffCapacityRefusesAllFullEntriesWithoutChangingOriginalConfig() throws Exception {
        try (var f = new Fixture(); var workers = Executors.newFixedThreadPool(2)) {
            var original = handoffOwner(f);
            var due = java.time.Instant.parse("2026-11-01T00:01:00Z");
            var dueSettings = new Full(ValidationMethod.COUNT, 1,
                    new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, due.minusSeconds(60), "UTC"), true, 1);
            var manual = handoffTask(f, null);
            var scheduled = handoffTask(f, dueSettings);
            var atomic = handoffTask(f, null);
            var manualStart = original.start(manual, "manual", ValidationMode.FULL);
            var oldRevision = f.configuration.configurationRevision();
            var scheduledRun = original.start(scheduled, "scheduled", ValidationMode.FULL);
            var scheduledStart = new ValidationReportAdmission.Start(scheduledRun.task(), scheduledRun.configurationRevision(),
                    scheduledRun.sequence(), ValidationScheduleIdentity.command("cluster", "flow", scheduled.task().taskId(),
                    scheduled.task().generation(), scheduled.revision(), due).toString(), scheduledRun.run());
            var atomicStart = original.start(atomic, "atomic", ValidationMode.FULL);
            var atomicSpec = new ValidationRunSpec(atomic.comparison(), ValidationMode.FULL, atomic.settings().full().method());
            var admissions = original.access().admissions();
            var full = MongoValidationSuccessHandoffStore.RESERVATION_SLOTS;
            var rows = handoffRows(f);
            var quota = new Document("_id", "quota");
            rows.updateOne(quota, new Document("$set", new Document("reservations", full)));
            var preimages = List.of(f.document(manual.task()), f.document(scheduled.task()), f.document(atomic.task()));
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            var reserveAtomic = new ValidationReportAdmission.Open(atomicStart, atomicSpec);
            for (Runnable attempt : List.<Runnable>of(() -> admissions.reserve(manualStart),
                    () -> admissions.reserveScheduled(scheduledStart, due, intervalCalculator()),
                    () -> admissions.reserveAndOpen(reserveAtomic))) {
                assertThatThrownBy(attempt::run).isInstanceOfSatisfying(TapstateException.class, refusal -> {
                    assertThat(refusal.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED);
                    assertThat(refusal.args()).containsEntry("limit", "validation.successHandoffReservations");
                });
            }
            assertThat(List.of(f.document(manual.task()), f.document(scheduled.task()), f.document(atomic.task())))
                    .isEqualTo(preimages);
            assertThat(f.configuration.configurationRevision()).isEqualTo(oldRevision);
            assertThat(reports.countDocuments()).isZero();
            assertThat(rows.countDocuments()).isOne();

            var incremental = f.create(f.denseComparison("flow", 4));
            assertThat(f.tasks.create(incremental)).isEqualTo(Write.APPLIED);
            var incrementalStart = original.start(f.read(incremental.task()), "incremental", ValidationMode.INCREMENTAL);
            assertThat(admissions.reserve(incrementalStart)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(rows.countDocuments()).isOne();

            rows.updateOne(quota, new Document("$set", new Document("reservations", full - 1)));
            var gate = new CountDownLatch(1);
            var dueFuture = workers.submit(() -> handoffRace(gate, () -> admissions.reserveScheduled(scheduledStart, due, intervalCalculator())));
            var atomicFuture = workers.submit(() -> handoffRace(gate, () -> admissions.reserveAndOpen(reserveAtomic).orElseThrow()));
            gate.countDown();
            boolean dueWon = dueFuture.get(15, TimeUnit.SECONDS);
            boolean atomicWon = atomicFuture.get(15, TimeUnit.SECONDS);
            assertThat(dueWon).isNotEqualTo(atomicWon);
            assertThat(rows.find(quota).first()).containsEntry("reservations", full);
            assertThat(rows.countDocuments()).isEqualTo(2);
            if (dueWon) {
                assertThat(f.document(atomic.task())).isEqualTo(preimages.get(2));
                assertThat(f.read(scheduled.task()).full().scheduledAdmission().lastDue()).isEqualTo(due);
                assertThat(reports.countDocuments()).isZero();
                assertThat(admissions.reserveScheduled(scheduledStart, due, intervalCalculator()))
                        .isEqualTo(ValidationReportAdmission.Reservation.DUPLICATE);
            } else {
                assertThat(f.document(scheduled.task())).isEqualTo(preimages.get(1));
                assertThat(reports.countDocuments()).isOne();
                assertThat(admissions.reserveAndOpen(reserveAtomic))
                        .contains(ValidationReportAdmission.Reservation.DUPLICATE);
            }
            assertThat(rows.countDocuments()).isEqualTo(2);
            var incrementalAfterAdmission = f.document(incremental.task());
            var setup = f.configuration.bindings().load().orElseThrow().setup();
            var alertHost = new AlertStore.Host(new AlarmKey.Scope(setup.installationId(), setup.clusterId()), setup,
                    AlertChannelPolicy.Deployment.ON_PREM, () -> {});
            var alerts = f.configuration.alerts(alertHost, BuiltinAlarmTypes.catalog(), java.time.Clock.systemUTC());
            finishReservedHandoff(f, original, dueWon ? scheduledStart : atomicStart,
                    dueWon ? scheduled : atomic, !dueWon, alerts);
            assertThat(rows.find(quota).first()).containsEntry("reservations", full - 1);
            assertThat(rows.countDocuments()).isOne();

            var next = replaceHandoffOwner(original);
            var retryManual = next.start(f.read(manual.task()), "manual", ValidationMode.FULL);
            assertThat(next.access().admissions().reserve(retryManual)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            finishReservedHandoff(f, next, retryManual, manual, false, alerts);
            assertThat(rows.find(quota).first()).containsEntry("reservations", full - 1);

            var scheduledOwner = replaceHandoffOwner(next);
            var nextDue = dueWon ? due.plusSeconds(60) : due;
            var afterRace = f.read(scheduled.task());
            var retryScheduled = scheduledOwner.start(afterRace, "scheduled-after-release", ValidationMode.FULL);
            retryScheduled = new ValidationReportAdmission.Start(retryScheduled.task(), retryScheduled.configurationRevision(),
                    retryScheduled.sequence(), ValidationScheduleIdentity.command("cluster", "flow", scheduled.task().taskId(),
                    scheduled.task().generation(), afterRace.revision(), nextDue).toString(), retryScheduled.run());
            assertThat(scheduledOwner.access().admissions().reserveScheduled(retryScheduled, nextDue, intervalCalculator()))
                    .isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            finishReservedHandoff(f, scheduledOwner, retryScheduled, afterRace, false, alerts);
            assertThat(rows.find(quota).first()).containsEntry("reservations", full - 1);
            assertThat(rows.countDocuments()).isOne();
            assertThat(f.document(incremental.task())).isEqualTo(incrementalAfterAdmission);
        }
    }

    private static void finishReservedHandoff(Fixture f, HandoffOwner owner, ValidationReportAdmission.Start start,
            Snapshot task, boolean reportAlreadyOpen, AlertStore alerts) {
        var access = owner.access();
        var control = access.control();
        var ledger = control.snapshot(owner.owner());
        var spec = new ValidationRunSpec(task.comparison(), ValidationMode.FULL, task.settings().full().method());
        var run = new ValidationControlStore.Run(start.run(), ledger.countingGeneration() + (ledger.closed() ? 1 : 0), start, spec);
        assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
        if (!reportAlreadyOpen) {
            assertThat(access.admissions().open(new ValidationReportAdmission.Open(start, spec)))
                    .isEqualTo(ValidationReportAdmission.Birth.CREATED);
        }
        assertThat(control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
        assertThat(access.admissions().close(start)).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
        assertThat(control.transition(new ValidationControlStore.Transition(run, ValidationRunState.RUNNING, ValidationRunState.COMPLETED)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
        var terminal = retireHandoff(owner, run);
        f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
        var completion = f.configuration.validationSuccessCompletions(null, 8).getFirst();
        assertThat(completion.original()).isEqualTo(start);
        assertThat(completion.completedAt()).isEqualTo(terminal.endedAt());
        assertThat(alerts.freezeValidationHandoff(start, terminal.endedAt(), alerts.planning().version(), List.of(), List.of()))
                .isTrue();
        f.configuration.releaseValidationSuccessHandoff(f.cache, f.scope, completion, () -> {});
        assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
    }

    @Test void successHandoffReplaysTheOriginalCompletionAfterTakeoverAndTaskClosure() {
        try (var f = new Fixture()) {
            var original = handoffOwner(f);
            var task = handoffTask(f, null);
            var run = original.run(task, "replay");
            completeHandoffRun(original.access(), run);
            var before = original.access().control().read(original.owner(), run).orElseThrow();
            assertThat(before.state()).isEqualTo(ValidationRunState.COMPLETED);
            assertThat(before.retired()).isFalse();
            f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
            var successor = replaceHandoffOwner(original);
            assertThat(original.access().control().terminateLostOwner(new ValidationControlStore.LostOwner(successor.owner(), run, run.report())))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(f.tasks.close(task.task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);

            // A reopened CONFIG connection and the pending row suffice even for a closed task.
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.validationSuccessCompletions(null, 8)).isEmpty();
                reopened.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
                var expected = new MongoConfigurationDomain.ValidationSuccessCompletion(
                        MongoValidationSuccessHandoffStore.key(run.admission()), run.admission(), before.endedAt());
                assertThat(reopened.validationSuccessCompletions(null, 8)).containsExactly(expected);
                reopened.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
                assertThat(reopened.validationSuccessCompletions(null, 8)).containsExactly(expected);
            }
        }
    }

    @Test void successHandoffKeepsTheLatestFullReceiptOfAnOpenTaskWithoutAReport() {
        try (var f = new Fixture()) {
            var original = handoffOwner(f);
            var task = handoffTask(f, null);
            var run = original.run(task, "protected");
            completeHandoffRun(original.access(), run);
            var receipt = retireHandoff(original, run);
            assertThat(f.read(task.task()).full().permission().start()).isEqualTo(run.admission());
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteOne(
                    new Document("_id", MongoValidationAdmissionStore.reportId(run.identity()))).getDeletedCount()).isOne();
            var key = new Document("_id", MongoValidationSuccessHandoffStore.key(run.admission()));
            var pending = handoffRows(f).find(key).first();
            assertThat(pending).isNotNull();
            var control = original.access().control();
            assertThat(control.expire(new ValidationControlStore.Expiration(original.owner(), receipt)))
                    .isEqualTo(ValidationControlStore.Mutation.STALE);
            assertThat(control.read(original.owner(), run)).contains(receipt);
            assertThat(handoffRows(f).find(key).first()).isEqualTo(pending);
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
        }
    }

    @Test void successHandoffExpiresCacheOnlyAfterCopyingTheOriginalRetiredSuccess() {
        try (var f = new Fixture()) {
            var original = handoffOwner(f);
            var task = handoffTask(f, null);
            var run = original.run(task, "expiry");
            completeHandoffRun(original.access(), run);
            var control = original.access().control();
            assertThat(control.retire(new ValidationControlStore.Retirement(run, run.report(), ValidationRunState.COMPLETED)))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            var receipt = control.read(original.owner(), run).orElseThrow();
            assertThat(f.tasks.close(run.admission().task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            // Model a closed report already absent at the cleanup boundary.
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteOne(new Document("_id", MongoValidationAdmissionStore.reportId(run.identity())));
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
            assertThat(control.expire(new ValidationControlStore.Expiration(original.owner(), receipt)))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.read(original.owner(), run)).isEmpty();
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).singleElement().satisfies(
                    complete -> {
                        assertThat(complete.original()).isEqualTo(run.admission());
                        assertThat(complete.completedAt()).isEqualTo(receipt.endedAt());
                    });
        }
    }

    @Test void successHandoffReleasesFailedAndPermanentlyFencedStartsButKeepsAmbiguousAbsence() {
        try (var f = new Fixture()) {
            var original = handoffOwner(f);
            var task = handoffTask(f, null);
            var failedTask = handoffTask(f, null);
            var neverJoined = original.run(task, "missing");
            var failed = original.run(failedTask, "failed");
            var admission = original.access().admissions();
            assertThat(admission.reserve(neverJoined.admission())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(admission.close(neverJoined.admission())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(admission.reserve(failed.admission())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(admission.close(failed.admission())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(original.access().control().abandonClosedStart(new ValidationControlStore.Abandonment(failed, ValidationRunState.FAILED)))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);

            f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
            var ledger = handoffRows(f);
            assertThat(ledger.find(new Document("_id", "quota")).first()).containsEntry("reservations", 1);
            assertThat(ledger.find(new Document("_id", MongoValidationSuccessHandoffStore.key(neverJoined.admission()))).first()).isNotNull();
            var successor = replaceHandoffOwner(original);
            assertThat(successor.owner().claimGeneration()).isGreaterThan(original.owner().claimGeneration());
            f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
            f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
            assertThat(ledger.find(new Document("_id", "quota")).first()).containsEntry("reservations", 0);
            assertThat(ledger.countDocuments()).isOne();
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
        }
    }


    @Test void successHandoffKeepsExpiredReportsUntilConfigOwnsTheCompletion() {
        try (var f = new Fixture()) {
            var firstOwner = handoffOwner(f);
            var task = handoffTask(f, new Full(ValidationMethod.COUNT, 1, null, false, 1));
            var first = firstOwner.run(task, "older");
            completeHandoffRun(firstOwner.access(), first);
            var firstReceipt = retireHandoff(firstOwner, first);
            var successor = replaceHandoffOwner(firstOwner);
            var second = successor.run(f.read(task.task()), "newer", 2);
            completeHandoffRun(successor.access(), second);
            var secondReceipt = retireHandoff(successor, second);
            assertThat(secondReceipt.endedAt()).isAfter(firstReceipt.endedAt());

            var reportRows = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            var reports = successor.access().reports();
            var retention = new ValidationReports.Retention(task.task(), ValidationMode.FULL, 1, List.of(firstReceipt, secondReceipt));
            assertThat(reports.retain(retention)).isEqualTo(new ValidationReports.Cleanup(0, 1, true));
            assertThat(reportRows.countDocuments()).isEqualTo(2);

            f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, () -> {});
            assertThat(reports.retain(retention)).isEqualTo(new ValidationReports.Cleanup(1, 1, false));
            var oldId = new Document("_id", MongoValidationAdmissionStore.reportId(first.identity()));
            assertThat(reportRows.find(oldId).first()).isNull();
            assertThat(f.configuration.validationSuccessCompletions(null, 8).stream().map(MongoConfigurationDomain.ValidationSuccessCompletion::original))
                    .containsExactlyInAnyOrder(first.admission(), second.admission());
        }
    }


    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void successHandoffKeepsTheLastCacheReceiptWhenThePromisedConfigRowIsMissing(boolean optimizedCount) {
        try (var f = new Fixture()) {
            var task = handoffTask(f, null);
            HandoffOwner original;
            if (optimizedCount) {
                MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", UUID.randomUUID());
                var node = f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                        new WorkloadOwner("node", "boot"), 1, TTL).claim();
                var access = f.configuration.prepareCountValidationAccess("flow", f.scope, f.cache,
                        WorkloadClaimFence.from(node), 1, TTL, () -> {});
                var claim = access.takeInitialCountClaim().orElseThrow();
                original = new HandoffOwner(access.forManualCount(ValidationClaims.owner("flow", claim)), claim);
            } else original = handoffOwner(f);
            var run = original.run(task, "missing-handoff");
            if (optimizedCount) {
                var handles = original.access().countHandles().orElseThrow();
                assertThat(handles.admissions().reserveAndOpen(new ValidationReportAdmission.Open(run.admission(), run.snapshot())))
                        .contains(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(handles.control().joinRunning(run)).contains(ValidationControlStore.Join.JOINED);
                assertThat(handles.admissions().close(run.admission())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
                assertThat(handles.control().transition(new ValidationControlStore.Transition(run, ValidationRunState.RUNNING, ValidationRunState.COMPLETED)))
                        .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            } else completeHandoffRun(original.access(), run);
            var receipt = retireHandoff(original, run);
            assertThat(f.tasks.close(run.admission().task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            // Leave the quota and schema intact, but make the exact original transfer proof unreadable.
            assertThat(handoffRows(f).deleteOne(new Document("_id",
                    MongoValidationSuccessHandoffStore.key(run.admission()))).getDeletedCount()).isOne();
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteOne(
                    new Document("_id", MongoValidationAdmissionStore.reportId(run.identity()))).getDeletedCount()).isOne();
            var control = original.access().control();
            assertThatThrownBy(() -> control.expire(new ValidationControlStore.Expiration(original.owner(), receipt)))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("field", "success-handoff-reservation");
                    });
            assertThat(control.read(original.owner(), run)).contains(receipt);
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
        }
    }


    @Test void successHandoffAllowsExpiryOfACompletionRetiredBeforePreparation() {
        try (var f = new Fixture()) {
            var legacy = handoffOwner(f, false);
            var run = legacy.run(handoffTask(f, null), "before-prepare");
            completeHandoffRun(legacy.access(), run);
            var receipt = retireHandoff(legacy, run);
            assertThat(f.tasks.close(run.admission().task())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(legacy.access().claims().release(legacy.claim())).isTrue();
            var claims = f.cache.workloadClaims(f.scope);
            var nodeKey = new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node");
            assertThat(claims.release(claims.read(nodeKey).orElseThrow().claim())).isTrue();

            var current = handoffOwner(f);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteOne(new Document("_id", MongoValidationAdmissionStore.reportId(run.identity())));
            var control = current.access().control();
            assertThat(control.expire(new ValidationControlStore.Expiration(current.owner(), receipt)))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.read(current.owner(), run)).isEmpty();
            assertThat(f.configuration.validationSuccessCompletions(null, 8)).isEmpty();
        }
    }

    private static ValidationControlStore.Status retireHandoff(HandoffOwner owner, ValidationControlStore.Run original) {
        var control = owner.access().control();
        assertThat(control.retire(new ValidationControlStore.Retirement(original, original.report(), ValidationRunState.COMPLETED)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
        return control.read(owner.owner(), original).orElseThrow();
    }

    private static void completeHandoffRun(MongoConfigurationDomain.ValidationAccess access, ValidationControlStore.Run run) {
        var admission = access.admissions();
        var control = access.control();
        assertThat(admission.reserve(run.admission())).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
        assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
        assertThat(admission.open(new ValidationReportAdmission.Open(run.admission(), run.snapshot())))
                .isEqualTo(ValidationReportAdmission.Birth.CREATED);
        assertThat(control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
        assertThat(admission.close(run.admission())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
        assertThat(control.transition(new ValidationControlStore.Transition(run, ValidationRunState.RUNNING, ValidationRunState.COMPLETED)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
    }

    private static boolean handoffRace(CountDownLatch gate, java.util.function.Supplier<ValidationReportAdmission.Reservation> reserve)
            throws InterruptedException {
        assertThat(gate.await(5, TimeUnit.SECONDS)).isTrue();
        try {
            assertThat(reserve.get()).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            return true;
        } catch (TapstateException capacity) {
            assertThat(capacity.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED);
            assertThat(capacity.args()).containsEntry("limit", "validation.successHandoffReservations");
            return false;
        }
    }

    private static Snapshot handoffTask(Fixture f, Full full) {
        var input = f.create("flow");
        if (full != null) input = new Create(input.task(), input.comparison(), new Settings(full, input.settings().incremental()), input.commandId());
        assertThat(f.tasks.create(input)).isEqualTo(Write.APPLIED);
        return f.read(input.task());
    }

    private static com.mongodb.client.MongoCollection<Document> handoffRows(Fixture f) {
        return SystemCollections.VALIDATION_SUCCESS_HANDOFFS.on(f.configDb);
    }

    private record HandoffOwner(MongoConfigurationDomain.ValidationAccess access, WorkloadClaim claim) {
        ValidationOwner owner() { return ValidationClaims.owner("flow", claim); }
        ValidationReportAdmission.Start start(Snapshot task, String run, ValidationMode mode) {
            var spec = new ValidationRunSpec(task.comparison(), mode, mode == ValidationMode.FULL
                    ? task.settings().full().method() : ValidationMethod.FULL_COLUMN);
            var identity = new ValidationRunIdentity(owner(), task.task().taskId(), run, mode, spec.fingerprint(),
                    task.comparison().mappingRevision(), task.comparison().comparisonRulesVersion());
            return new ValidationReportAdmission.Start(task.task(), task.revision(), task.mode(mode).nextStartSequence(),
                    UUID.randomUUID().toString(), identity);
        }
        ValidationControlStore.Run run(Snapshot task, String run) { return run(task, run, 1); }
        ValidationControlStore.Run run(Snapshot task, String run, long countingGeneration) {
            var spec = new ValidationRunSpec(task.comparison(), ValidationMode.FULL, task.settings().full().method());
            var original = start(task, run, ValidationMode.FULL);
            return new ValidationControlStore.Run(original.run(), countingGeneration, original, spec);
        }
    }

    private static HandoffOwner handoffOwner(Fixture f) { return handoffOwner(f, true); }

    private static HandoffOwner handoffOwner(Fixture f, boolean prepare) {
        if (prepare) MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", UUID.randomUUID());
        var node = f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, TTL).claim();
        var access = f.configuration.prepareValidationAccess("flow", f.scope, f.cache, WorkloadClaimFence.from(node), () -> {});
        var claim = access.claims().acquire(ValidationClaims.key("cluster", "flow"), node.owner(), 1, TTL).claim();
        return new HandoffOwner(access, access.claims().advanceExecution(claim, 1, Set.of(node.owner().nodeId())).orElseThrow());
    }

    private static HandoffOwner replaceHandoffOwner(HandoffOwner original) {
        var claims = original.access().claims();
        assertThat(claims.release(original.claim())).isTrue();
        var acquired = claims.acquire(original.claim().key(), original.claim().owner(), 1, TTL).claim();
        return new HandoffOwner(original.access(), claims.advanceExecution(acquired, 1, Set.of(acquired.owner().nodeId())).orElseThrow());
    }

    static final class Fixture implements AutoCloseable {
        final String suffix = UUID.randomUUID().toString().replace("-", "");
        final com.mongodb.client.MongoClient configClient = MongoClients.create(CONFIG.getReplicaSetUrl()), cacheClient = MongoClients.create(CACHE.getReplicaSetUrl());
        final com.mongodb.client.MongoDatabase configDb = configClient.getDatabase("task_config_" + suffix), cacheDb = cacheClient.getDatabase("task_cache_" + suffix);
        final MongoConnectionSettings settings = new MongoConnectionSettings(CONFIG.getReplicaSetUrl(configDb.getName()), null, Duration.ofSeconds(5));
        final MongoConfigurationDomain configuration = MongoConfigurationBootstrap.prepare(settings, "cluster", "installation", "setup", 1);
        final StorageBinding.Connection endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, CACHE.getReplicaSetUrl(cacheDb.getName()), cacheDb.getName(), null);
        final MongoCacheDomain cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(5), "validation-task-fixture");
        final CacheBusinessScope scope; final ValidationTaskStore tasks;
        Fixture() {
            var master = new SourceResource("views", null, "mongodb", Map.of("uri", "mongodb://business.invalid/master"), null, null, null, null);
            var binding = configuration.bindings().commitWithFirstCache(new StorageSetupScope("cluster", "installation", "setup", 1), StorageBinding.Mode.OP, endpoint, master);
            scope = binding.preparation().businessScope(); cache.prepareFirstAuth(binding.firstCreation().orElseThrow()); cache.prepareInitialBusiness(binding.preparation(), () -> {});
            configuration.artifacts().create(new SourceResource("input", null, "mongodb", Map.of("uri", "mongodb://business.invalid/source"), SourceMode.CDC,
                    List.of(TableRef.literal("orders")), null, null));
            addPipeline("flow");
            try (var prepare = MongoConfigurationDomain.prepareValidationSchema(settings, "cluster", UUID.randomUUID())) { prepare.prepareCache(cache); while (!prepare.advance(20).ready()) {} }
            tasks = configuration.validationTasks(() -> {});
        }
        void addPipeline(String id) {
            configuration.artifacts().create(new PipelineResource(id, null, List.of(SourceRef.spec("input", false)), null, null,
                    new ServeBlock.Inline("serve", FromRef.literal("orders"), List.of(new SyncElement("out", "views", null, null, null)), null, null), null, null));
        }
        ValidationTaskSpec comparison(String pipeline) {
            var hashes = new TreeMap<String, String>(); for (var id : List.of(pipeline, "input", "views")) hashes.put(id, CanonicalHash.of(configuration.artifacts().get(id).orElseThrow()));
            return new ValidationTaskSpec(pipeline, hashes, 1, "rules-v1", List.of(new ValidationTaskSpec.Mapping("mapping", ValidationTaskSpec.OutputKind.SYNC, "out",
                    new ValidationTaskSpec.Table("input", "input", "source", null, "orders", null, null),
                    new ValidationTaskSpec.Table("out", "views", "master", null, "orders", null, null), null)));
        }
        Create create(String pipeline) { return create(comparison(pipeline)); }
        Create create(ValidationTaskSpec spec) { return new Create(new ValidationReportAdmission.Task("cluster", spec.pipelineId(), UUID.randomUUID().toString(), UUID.randomUUID()), spec, Settings.defaults(ValidationMethod.COUNT, 1_000), UUID.randomUUID()); }
        ValidationTaskSpec denseComparison(String pipeline, int textLength) {
            var base = comparison(pipeline); var types = new LinkedHashSet<String>(); for (int n = 0; n < 32; n++) types.add("type-" + n + "-" + "x".repeat(textLength));
            var fields = new ArrayList<ValidationKeyBinding.Component>(); for (int n = 0; n < 8; n++) fields.add(new ValidationKeyBinding.Component(List.of("field-" + n), ValidationKey.Kind.EXACT_NUMBER, types));
            var mapping = base.mappings().getFirst();
            // COUNT does not read this optional configured key metadata; its actual stored bytes still consume capacity.
            return new ValidationTaskSpec(pipeline, base.dependencyHashes(), 1, "rules-v1", List.of(new ValidationTaskSpec.Mapping("mapping", mapping.outputKind(), mapping.outputId(),
                    new ValidationTaskSpec.Table("input", "input", "source", null, "orders", "configured-model", "configured-codec"),
                    new ValidationTaskSpec.Table("out", "views", "master", null, "orders", "configured-model", "configured-codec"),
                    new ValidationTaskSpec.Keys("configured-confirmation", fields, fields))));
        }
        Snapshot read(ValidationReportAdmission.Task task) { return tasks.read(task.pipelineId(), task.taskId()).orElseThrow(); }
        Document document(ValidationReportAdmission.Task task) { return collection().find(new Document("_id", MongoValidationAdmissionStore.taskId(task))).first(); }
        com.mongodb.client.MongoCollection<Document> collection() { return SystemCollections.VALIDATION_TASKS.on(configDb); }
        Reserved reserve(Snapshot snapshot, String runId) {
            return reserve(snapshot, runId, ValidationMode.FULL);
        }
        Reserved reserve(Snapshot snapshot, String runId, ValidationMode mode) {
            var node = cache.workloadClaims(scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"), new WorkloadOwner("node", "boot"), 1, TTL).claim();
            var access = configuration.prepareValidationAccess(snapshot.task().pipelineId(), scope, cache, WorkloadClaimFence.from(node), () -> {});
            var claims = access.claims(); var acquired = claims.acquire(ValidationClaims.key("cluster", snapshot.task().pipelineId()), node.owner(), 1, TTL).claim();
            var claim = claims.advanceExecution(acquired, 1, Set.of(node.owner().nodeId())).orElseThrow();
            var spec = new ValidationRunSpec(snapshot.comparison(), mode, mode == ValidationMode.FULL ? snapshot.settings().full().method() : ValidationMethod.FULL_COLUMN);
            var identity = new ValidationRunIdentity(ValidationClaims.owner(snapshot.task().pipelineId(), claim), snapshot.task().taskId(), runId, spec.mode(), spec.fingerprint(),
                    snapshot.comparison().mappingRevision(), snapshot.comparison().comparisonRulesVersion());
            var start = new ValidationReportAdmission.Start(snapshot.task(), snapshot.revision(), mode == ValidationMode.FULL ? snapshot.full().nextStartSequence() : snapshot.incremental().nextStartSequence(), UUID.randomUUID().toString(), identity);
            assertThat(access.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED); return new Reserved(access, start);
        }
        @Override public void close() { try { configDb.drop(); cacheDb.drop(); } finally { configuration.close(); cache.close(); configClient.close(); cacheClient.close(); } }
    }
}
