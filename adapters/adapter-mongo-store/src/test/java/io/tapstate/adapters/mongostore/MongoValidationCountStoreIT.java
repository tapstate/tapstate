package io.tapstate.adapters.mongostore;

import com.mongodb.client.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import io.tapstate.testsupport.RequiresDocker;
import static org.assertj.core.api.Assertions.*;

/** Native count summaries share the original CONFIG report fence and never create row roots. */
@RequiresDocker
class MongoValidationCountStoreIT {
    @Container static final MongoDBContainer MONGO=new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static String mongoUri() {
        var fresh = MONGO.getDockerClient().inspectContainerCmd(MONGO.getContainerId()).exec();
        var binding = fresh.getNetworkSettings().getPorts().getBindings()
                .get(com.github.dockerjava.api.model.ExposedPort.tcp(27017))[0];
        return MONGO.getReplicaSetUrl().replace(":" + MONGO.getMappedPort(27017), ":" + binding.getHostPortSpec());
    }
    @Test void exactCountsAndZeroArePersistedWithoutSyntheticRootsAndReplayCannotReplaceFacts() {
        try(var f=new Fixture()) {
            var first=f.write("one",9007199254740993L,9007199254740992L);
            assertThat(f.first.publishCount(first)).isEqualTo(ValidationResultStore.Publication.APPLIED);
            assertThat(f.second.publishCount(first)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
            assertThatThrownBy(()->f.second.publishCount(f.write("one",1,1))).isInstanceOf(TapstateException.class).hasMessageContaining("conflictingCountReplay");
            assertThat(f.second.publishCount(f.write("two",0,0))).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var report=f.report();var summaries=report.getList("countSummaries",Document.class);
            assertThat(summaries).hasSize(2);assertThat(summaries.getFirst()).containsEntry("sourceCount",9007199254740993L);
            assertThat(summaries.get(1)).containsEntry("sourceCount",0L).containsEntry("targetCount",0L);
            assertThat(report.getLong("resultBytes")).isEqualTo(report.getLong("countSummaryBytes")).isPositive();
            assertThat(report.getLong("rootCount")).isZero();
            assertThat(SystemCollections.VALIDATION_DIFFERENCES.on(f.database).countDocuments()).isZero();
        }
    }
    @Test void replayAfterAnUnobservedCountReceiptKeepsTheOriginalReadBoundaries() {
        try(var f=new Fixture()){
            var frozen=f.write("one",350,349);
            // The first publish commits in CONFIG. The caller deliberately discards its receipt.
            f.first.publishCount(frozen);
            var committed=f.report();
            assertThat(f.second.publishCount(frozen)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
            var c=frozen.check();
            var reread=new ValidationCheckEvent.ReadBoundary("later-source-read",c.sourceRead().contractVersion(),
                    Instant.EPOCH.plusSeconds(1),Instant.EPOCH.plusSeconds(2));
            var replacement=new ValidationResultStore.CountWrite(f.start.report(),f.spec,
                    new ValidationCountCheck(c.run(),c.mappingId(),c.outputId(),350,349,reread,c.targetRead()));
            assertThatThrownBy(()->f.second.publishCount(replacement)).isInstanceOf(TapstateException.class)
                    .hasMessageContaining("conflictingCountReplay");
            var reference=new ValidationReports.Reference("flow","task",ValidationMode.FULL,"run",f.task.generation(),1);
            assertThat(f.second.find(reference).orElseThrow().counts()).containsExactly(c);
            assertThat(f.report()).isEqualTo(committed);
            assertThat(SystemCollections.VALIDATION_DIFFERENCES.on(f.database).countDocuments()).isZero();
        }
    }

    @Test void failedTableAndSuccessfulCountSurviveTheSameCompletedReport() {
        try(var f=new Fixture()) {
            var report=f.start.report();
            var failure=new ValidationTableFailure("one",ValidationTableFailure.Side.TARGET,ValidationError.READ_FAILED.code(),"Table read failed");
            var write=new ValidationResultStore.TableFailureWrite(report,f.spec,failure);
            assertThat(f.first.publishTableFailure(write)).isEqualTo(ValidationResultStore.Publication.APPLIED);
            assertThat(f.second.publishTableFailure(write)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
            var conflicting=new ValidationResultStore.TableFailureWrite(report,f.spec,
                    new ValidationTableFailure("one",ValidationTableFailure.Side.SOURCE,ValidationError.READ_FAILED.code(),"Table read failed"));
            assertThatThrownBy(()->f.second.publishTableFailure(conflicting)).isInstanceOf(TapstateException.class)
                    .hasMessageContaining("conflictingTableFailureReplay");
            assertThatThrownBy(()->f.second.publishCount(f.write("one",1,1))).isInstanceOf(TapstateException.class)
                    .hasMessageContaining("conflictingTableOutcome");
            assertThat(f.second.publishCount(f.write("two",2,2))).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var successful=new ValidationResultStore.TableFailureWrite(report,f.spec,
                    new ValidationTableFailure("two",ValidationTableFailure.Side.TARGET,ValidationError.READ_FAILED.code(),"Table read failed"));
            assertThatThrownBy(()->f.first.publishTableFailure(successful)).isInstanceOf(TapstateException.class)
                    .hasMessageContaining("conflictingTableOutcome");
            assertThat(f.first.seal(report)).isEqualTo(ValidationResultStore.Seal.SEALED);
            var terminal=new Document("formatVersion",1).append("state","COMPLETED").append("countingGeneration",1L)
                    .append("knownAt",Instant.EPOCH.toString());
            SystemCollections.VALIDATION_REPORTS.on(f.database).updateOne(
                    new Document("_id",MongoValidationAdmissionStore.reportId(f.start.run())),
                    new Document("$set",new Document("terminalMetadata",terminal)));

            var reference=new ValidationReports.Reference("flow","task",ValidationMode.FULL,"run",f.task.generation(),1);
            var stored=f.second.find(reference).orElseThrow();
            assertThat(stored.tableFailures()).containsExactly(failure);
            assertThat(stored.counts()).extracting(ValidationCountCheck::mappingId).containsExactly("two");
            assertThat(stored.terminal()).isEqualTo(ValidationRunState.COMPLETED);
            assertThat(f.report().getList("tableFailures",Document.class)).singleElement()
                    .satisfies(row->assertThat(row).containsEntry("ordinal",0).doesNotContainKey("mappingId"));
            assertThat(f.first.publishTableFailure(write)).isEqualTo(ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
        }
    }
    @Test void legacyAndProductFailuresSurviveRestartAndRemainReadableWithoutRewriting() throws Exception {
        try (var f = new Fixture()) {
            var failures = List.of(
                    new ValidationTableFailure("one", ValidationTableFailure.Side.SOURCE, "validation.read-failed", "Old retained failure"),
                    new ValidationTableFailure("two", ValidationTableFailure.Side.TARGET, ValidationError.READ_FAILED.code(), "New retained failure"));
            for (var failure : failures)
                assertThat(f.first.publishTableFailure(new ValidationResultStore.TableFailureWrite(f.start.report(), f.spec, failure)))
                        .isEqualTo(ValidationResultStore.Publication.APPLIED);
            assertThat(f.first.seal(f.start.report())).isEqualTo(ValidationResultStore.Seal.SEALED);
            var original = f.report();
            MONGO.getDockerClient().restartContainerCmd(MONGO.getContainerId()).exec();
            try (var reopened = MongoClients.create(mongoUri())) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                boolean ready = false;
                while (System.nanoTime() < deadline) {
                    try {
                        ready = Boolean.TRUE.equals(reopened.getDatabase("admin").runCommand(new Document("hello", 1)).getBoolean("isWritablePrimary"));
                        if (ready) break;
                    } catch (com.mongodb.MongoException waiting) { }
                    Thread.sleep(100);
                }
                assertThat(ready).as("restarted replica set becomes writable").isTrue();
                var reader = new MongoValidationResultStore(reopened, reopened.getDatabase(f.database.getName()), "cluster", () -> {});
                var reference = new ValidationReports.Reference("flow", "task", ValidationMode.FULL, "run", f.task.generation(), 1);
                assertThat(reader.find(reference).orElseThrow().tableFailures()).containsExactlyElementsOf(failures);
                assertThat(SystemCollections.VALIDATION_REPORTS.on(reopened.getDatabase(f.database.getName()))
                        .find(new Document("_id", original.get("_id"))).first()).isEqualTo(original);
            }
            verifyReaderArtifact(f, "validation.recovery.classpath", "ValidationRecoveryProbe",
                    "RECOVERED_MIXED_REPORT [validation.read-failed, TS0300015]");
            verifyReaderArtifact(f, "validation.legacy.classpath", "ValidationLegacyReaderProbe",
                    "LEGACY_READER_REJECTED_PRODUCT_CODE");
        }
    }
    private static void verifyReaderArtifact(Fixture f, String property, String main, String expected) throws Exception {
        String classpath = System.getProperty(property);
        if (classpath == null) return;
        var process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp", classpath,
                "io.tapstate.adapters.mongostore." + main, mongoUri(),
                f.database.getName(), f.task.generation().toString()).redirectErrorStream(true).start();
        try {
            assertThat(process.waitFor(60, TimeUnit.SECONDS)).isTrue();
            var output = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            assertThat(process.exitValue()).as(output).isZero();
            assertThat(output).contains(expected);
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
    @Test void publishCompetesWithSealAndCannotResurrectAnExpiredReport()throws Exception {
        try(var f=new Fixture();var workers=Executors.newFixedThreadPool(2)) {
            var gate=new CountDownLatch(1);
            var publish=workers.submit(()->{gate.await();return f.first.publishCount(f.write("one",3,2));});
            var seal=workers.submit(()->{gate.await();return f.second.seal(f.start.report());});gate.countDown();
            assertThat(publish.get(10,TimeUnit.SECONDS)).isIn(ValidationResultStore.Publication.APPLIED,ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
            assertThat(seal.get(10,TimeUnit.SECONDS)).isEqualTo(ValidationResultStore.Seal.SEALED);
            assertThat(f.first.publishCount(f.write("two",0,0))).isEqualTo(ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
            var reports=SystemCollections.VALIDATION_REPORTS.on(f.database);reports.deleteOne(new Document("_id",MongoValidationAdmissionStore.reportId(f.start.run())));
            assertThat(f.second.publishCount(f.write("one",3,2))).isEqualTo(ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
            assertThat(reports.countDocuments()).isZero();
        }
    }
    @Test void theSnapshotMappingAndOriginalReportEpochAreNotBorrowable() {
        try(var f=new Fixture()) {
            var check=f.write("one",3,2).check();
            var wrong=new ValidationResultStore.Report(f.start.run(),2);
            assertThat(f.first.publishCount(new ValidationResultStore.CountWrite(wrong,f.spec,check))).isEqualTo(ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
            assertThatThrownBy(()->new ValidationResultStore.CountWrite(f.start.report(),f.spec,
                    new ValidationCountCheck(f.start.run(),"foreign","out",3,2,check.sourceRead(),check.targetRead())))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.report()).doesNotContainKey("countSummaries");
        }
    }
    @Test void aCorruptedSummaryLedgerCannotBeAcceptedAsAnIdempotentReplay() {
        try(var f=new Fixture()) {
            var write=f.write("one",3,2);f.first.publishCount(write);
            SystemCollections.VALIDATION_REPORTS.on(f.database).updateOne(new Document("_id",MongoValidationAdmissionStore.reportId(f.start.run())),
                    new Document("$inc",new Document("countSummaryBytes",1L)));
            assertThatThrownBy(()->f.first.publishCount(write)).isInstanceOf(TapstateException.class).hasMessageContaining("count-summary-accounting");
        }
    }
    static final class Fixture implements AutoCloseable {
        final MongoClient client=MongoClients.create(mongoUri()),other=MongoClients.create(mongoUri());
        final MongoDatabase database=client.getDatabase("count_results_"+UUID.randomUUID().toString().replace("-",""));
        final ValidationReportAdmission.Task task=new ValidationReportAdmission.Task("cluster","flow","task",UUID.randomUUID());
        final MongoValidationAdmissionStore admission=new MongoValidationAdmissionStore(client,database,"cluster",()->{});
        final MongoValidationResultStore first=new MongoValidationResultStore(client,database,"cluster",()->{});
        final MongoValidationResultStore second=new MongoValidationResultStore(other,other.getDatabase(database.getName()),"cluster",()->{});
        final ValidationRunSpec spec;
        final ValidationReportAdmission.Start start;
        Fixture() {
            try(var session=client.startSession()) {
                for(var table:List.of(SystemCollections.VALIDATION_TASKS,SystemCollections.VALIDATION_REPORTS,SystemCollections.VALIDATION_DIFFERENCES)) {
                    table.prepareCollectionOn(database,session);for(var index:table.indexes())IndexEnsure.createInTransaction(session,table.on(database),index);
                }
            }
            var table=new ValidationTaskSpec.Table("input","input","db",null,"records",null,null);
            var target=new ValidationTaskSpec.Table("out","target","db",null,"records",null,null);
            var comparison=new ValidationTaskSpec("flow",Map.of("flow","a".repeat(64),"input","b".repeat(64),"target","c".repeat(64)),1,"rules",
                    List.of(new ValidationTaskSpec.Mapping("one",ValidationTaskSpec.OutputKind.SYNC,"out",table,target,null),
                            new ValidationTaskSpec.Mapping("two",ValidationTaskSpec.OutputKind.SYNC,"out",
                                    new ValidationTaskSpec.Table("input","input","db",null,"other",null,null),
                                    new ValidationTaskSpec.Table("out","target","db",null,"other",null,null),null)));
            spec=new ValidationRunSpec(comparison,ValidationMode.FULL,ValidationMethod.COUNT);
            var run=new ValidationRunIdentity(new ValidationOwner("cluster","flow","node","boot",1,1,0),"task","run",ValidationMode.FULL,spec.fingerprint(),1,"rules");
            start=new ValidationReportAdmission.Start(task,1,1,"command",run);
            SystemCollections.VALIDATION_TASKS.on(database).insertOne(new Document("_id",MongoValidationAdmissionStore.taskId(task)).append("formatVersion",1)
                    .append("taskGeneration",task.generation().toString()).append("revision",1L)
                    .append("modes",new Document("full",new Document("nextStartSequence",1L)).append("incremental",new Document("nextStartSequence",1L))));
            assertThat(admission.reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(admission.open(new ValidationReportAdmission.Open(start,spec))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
        }
        ValidationResultStore.CountWrite write(String mapping,long source,long target) {
            var left=new ValidationCheckEvent.ReadBoundary("source-read","fixed-native-count-v1",Instant.EPOCH,Instant.EPOCH);
            var right=new ValidationCheckEvent.ReadBoundary("target-read","fixed-native-count-v1",Instant.EPOCH,Instant.EPOCH);
            return new ValidationResultStore.CountWrite(start.report(),spec,new ValidationCountCheck(start.run(),mapping,"out",source,target,left,right));
        }
        Document report(){return SystemCollections.VALIDATION_REPORTS.on(database).find(new Document("_id",MongoValidationAdmissionStore.reportId(start.run()))).first();}
        public void close(){try(var cleanup=MongoClients.create(mongoUri())){cleanup.getDatabase(database.getName()).drop();}finally{other.close();client.close();}}
    }
}
