package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Instant;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import static org.assertj.core.api.Assertions.*;

/** Actual CONFIG/CACHE transactions; no business connector or UI acceptance is implied. */
@RequiresDocker
class MongoValidationReportsIT {
    @Container static final MongoDBContainer CONFIG=MongoValidationTaskStoreIT.CONFIG;
    @Container static final MongoDBContainer CACHE=MongoValidationTaskStoreIT.CACHE;
    private record Run(MongoValidationTaskStoreIT.Reserved reservation,ValidationControlStore.Run run){}

    @Test void recentFullBoundsHistoryBeforeProjectionAndIsolatesTaskGenerations() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var create = f.create("flow");
            f.tasks.create(create);
            var task = create.task();
            var first = open(f, task, "first");
            retire(first, ValidationRunState.COMPLETED);
            var second = open(f, task, "second");
            var reports = second.reservation().access().reports();
            for (int invalid : List.of(0, 13)) {
                assertThatThrownBy(() -> reports.recentFull(task, invalid, row -> true))
                        .isInstanceOf(io.tapstate.core.common.TapstateException.class);
            }
            var foreign = new ValidationReportAdmission.Task("other-cluster", task.pipelineId(), task.taskId(), task.generation());
            assertThatThrownBy(() -> reports.recentFull(foreign, 12, row -> true))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
            assertThat(reports.recentFull(task, 12, row -> reference(row.admission()).runId()))
                    .containsExactly("second", "first");
            assertThat(reports.recentFull(task, 1, row -> reference(row.admission()).runId()))
                    .containsExactly("second");
            assertThat(reports.recentFull(task, 12, row -> row.closed() ? "closed" : null))
                    .containsExactly("closed");
            var other = new ValidationReportAdmission.Task(task.clusterId(), task.pipelineId(),
                    task.taskId(), UUID.randomUUID());
            assertThat(reports.recentFull(other, 12, row -> true)).isEmpty();
        }
    }

    @Test void limitSurvivesAReplacementGenerationBeforeTheOriginalReportIsMirrored() throws Exception {
        try(var f=new MongoValidationTaskStoreIT.Fixture(); var permit=f.configuration.permitOperatorValidation(f.cache)){
            var create=f.create("flow");f.tasks.create(create);var first=open(f,create.task(),"limited");
            var access=first.reservation().access();
            assertThat(access.control().latchProblemLimit(first.run())).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            retire(first,ValidationRunState.STOPPED);
            var next=open(f,create.task(),"later");
            assertThat(next.reservation().access().control().snapshot(next.run().identity().owner()).problemLimit()).isFalse();
            var known=next.reservation().access().control().read(next.run().identity().owner(),first.run()).orElseThrow();
            var mirror=new ValidationReports.TerminalMirror(known,Instant.EPOCH,null,null);
            assertThat(access.reports().mirror(mirror)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(access.reports().mirror(mirror)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            var stored=SystemCollections.VALIDATION_REPORTS.on(f.configDb).find(
                    new Document("_id",MongoValidationAdmissionStore.reportId(first.run().identity()))).first();
            assertThat(stored.get("terminalMetadata",Document.class).get("stopReason")).isEqualTo("PROBLEM_LIMIT");
        }
    }
    @Test void directStopsOnlyPublishAConfirmedLimitOnAnIsolatedFirstMirror() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            for (boolean isolated : List.of(false, true)) {
                var original = open(f, create.task(), isolated ? "isolated" : "ordinary");
                var access = original.reservation().access();
                var ref = reference(original.reservation().start());
                var check = rowCheck(original.run().identity(), 7, 1, Map.of("amount", 9L));
                assertThat(access.results().publish(new ValidationResultStore.RootWrite(original.run().report(), check)))
                        .isEqualTo(ValidationResultStore.Publication.APPLIED);
                ValidationControlStore.Status known;
                try (var permit = f.configuration.permitOperatorValidation(f.cache)) {
                    assertThat(access.control().latchProblemLimit(original.run())).isEqualTo(ValidationControlStore.Mutation.APPLIED);
                    known = retire(original, ValidationRunState.STOPPED);
                }
                assertThat(known.stopReason()).isEqualTo(ValidationControlStore.StopReason.PROBLEM_LIMIT);
                var mirror = new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null);
                var reports = access.reports();
                try (var permit = isolated ? f.configuration.permitOperatorValidation(f.cache) : null) {
                    assertThat(reports.mirror(mirror)).isEqualTo(ValidationReports.Mirror.APPLIED);
                }
                assertThat(reports.mirror(mirror)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
                try (var permit = f.configuration.permitOperatorValidation(f.cache)) {
                    assertThat(reports.mirror(mirror)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
                }
                var legacy = new ValidationControlStore.Status(known.run(), known.state(), true, known.endedAt());
                assertThat(reports.mirror(new ValidationReports.TerminalMirror(legacy, Instant.EPOCH, null, null)))
                        .isEqualTo(ValidationReports.Mirror.DUPLICATE);
                var snapshot = reports.find(ref).orElseThrow();
                assertThat(snapshot.stopReason()).isEqualTo(isolated ? known.stopReason() : null);
                assertThat(snapshot.rootCount()).isOne();
                var root = reports.roots(ref, new ValidationReports.Paging(0, 1)).items().getFirst();
                assertThat(reports.publishedRoot(ref, root.id()).isPresent()).isEqualTo(isolated);
                if (isolated) {
                    var wrong = new ValidationControlStore.Status(known.run(), known.state(), true, known.endedAt(),
                            ValidationControlStore.StopReason.MANUAL);
                    assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(wrong, Instant.EPOCH, null, null)))
                            .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                                    error -> assertThat(error.args()).containsEntry("field", "report.conflictingStopReason"));
                }
            }
        }
    }

    @Test void stoppedDrainEvidenceSurvivesHistoryReplayOnlyForTheSameRetirement() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var create = f.create("flow");
            f.tasks.create(create);
            var original = open(f, create.task(), "stopped");
            var known = retire(original, ValidationRunState.STOPPED);
            var ref = reference(original.reservation().start());
            var reports = original.reservation().access().reports();
            var window = new ValidationReportMetadata.Window(Instant.EPOCH, known.endedAt());
            var history = new ValidationReports.TerminalMirror(known, known.endedAt(), window, null);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.find(ref).orElseThrow().drainedAt()).isNull();

            var drained = known.endedAt().plusNanos(123);
            var different = new ValidationControlStore.Status(known.run(), known.state(), true, known.endedAt().plusSeconds(1));
            assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(
                    different, drained, null, null, Set.of(), drained)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.args()).containsEntry("field", "report.conflictingTerminalTime"));
            assertThat(reports.find(ref).orElseThrow().drainedAt()).isNull();
            assertThat(reports.mirror(new ValidationReports.TerminalMirror(known, drained, null, null, Set.of(), drained)))
                    .isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            assertThat(reports.mirror(new ValidationReports.TerminalMirror(known, drained, null, null, Set.of(), drained.plusSeconds(1))))
                    .isEqualTo(ValidationReports.Mirror.DUPLICATE);
            var saved = f.configuration.validationReports(() -> {}).find(ref).orElseThrow();
            assertThat(saved.drainedAt()).isEqualTo(drained);
            assertThat(saved.window()).isEqualTo(window);
            assertThat(saved.terminalKnownAt()).isEqualTo(known.endedAt());

            SystemCollections.VALIDATION_REPORTS.on(f.configDb).updateOne(
                    new Document("_id", MongoValidationAdmissionStore.reportId(original.run().identity())),
                    new Document("$set", new Document("terminalMetadata.drainedAt", "invalid")));
            assertThatThrownBy(() -> reports.find(ref)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        }
    }

    @Test void replayRejectsDrainEvidenceOnAnIneligibleTerminal() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var create = f.create(f.denseComparison("flow", 1));
            f.tasks.create(create);
            var original = open(f, create.task(), "completed");
            var known = retire(original, ValidationRunState.COMPLETED);
            rejectDrainEvidence(known);
            var reports = original.reservation().access().reports();
            var history = new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.APPLIED);

            var incremental = f.reserve(f.read(create.task()), "incremental", ValidationMode.INCREMENTAL);
            var spec = new ValidationRunSpec(create.comparison(), ValidationMode.INCREMENTAL, ValidationMethod.FULL_COLUMN);
            var run = new ValidationControlStore.Run(incremental.start().run(), 1, incremental.start(), spec);
            rejectDrainEvidence(new ValidationControlStore.Status(run, ValidationRunState.STOPPED, true, Instant.EPOCH));
            rejectDrainEvidence(new ValidationControlStore.Status(run, ValidationRunState.FAILED, true, Instant.EPOCH));

            SystemCollections.VALIDATION_REPORTS.on(f.configDb).updateOne(
                    new Document("_id", MongoValidationAdmissionStore.reportId(original.run().identity())),
                    new Document("$set", new Document("terminalMetadata.drainedAt", Instant.EPOCH.toString())));
            assertThatThrownBy(() -> reports.mirror(history))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.args()).containsEntry("field", "report-drain"));
        }
    }

    private static void rejectDrainEvidence(ValidationControlStore.Status known) {
        assertThatThrownBy(() -> new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null, Set.of(), Instant.EPOCH))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.args()).containsEntry("field", "report.drainedAt"));
        assertThatThrownBy(() -> new ValidationReports.Snapshot(known.run().admission(), known.run().snapshot(), true,
                known.state(), Instant.EPOCH, known.endedAt(), null, null, 0, 0, List.of(), List.of(), null, Set.of(), Instant.EPOCH))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.args()).containsEntry("field", "report.drainedAt"));
    }

    @Test void aLegacyMirrorRetainsTheConfirmedManualStopOnlyForTheSameTerminal() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var create = f.create("flow");
            f.tasks.create(create);
            var original = open(f, create.task(), "manual");
            var access = original.reservation().access();
            var reports = access.reports();
            ValidationControlStore.Status known;
            try (var permit = f.configuration.permitOperatorValidation(f.cache)) {
                assertThat(access.control().transition(new ValidationControlStore.Transition(original.run(),
                        ValidationRunState.RUNNING, ValidationRunState.STOPPING, true))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
                known = retire(original, ValidationRunState.STOPPED);
                assertThat(known.stopReason()).isEqualTo(ValidationControlStore.StopReason.MANUAL);
                assertThat(reports.mirror(new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null)))
                        .isEqualTo(ValidationReports.Mirror.APPLIED);
            }
            var ref = reference(original.reservation().start());
            var legacy = new ValidationControlStore.Status(known.run(), known.state(), true, known.endedAt());
            assertThat(reports.mirror(new ValidationReports.TerminalMirror(legacy, Instant.EPOCH.plusSeconds(1), null, null)))
                    .isEqualTo(ValidationReports.Mirror.DUPLICATE);
            var changed = new ValidationControlStore.Status(known.run(), known.state(), true, known.endedAt().plusSeconds(1));
            assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(changed, Instant.EPOCH, null, null)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.args()).containsEntry("field", "report.conflictingTerminalTime"));
            var snapshot = reports.find(ref).orElseThrow();
            assertThat(snapshot.stopReason()).isEqualTo(ValidationControlStore.StopReason.MANUAL);
            assertThat(snapshot.observationsVisible()).isFalse();
        }
    }

    @Test void directAggregatesAreFencedAndOnlyVisibleAfterSuccessfulTerminalMirror() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            for (var state : List.of(ValidationRunState.COMPLETED, ValidationRunState.STOPPED, ValidationRunState.FAILED)) {
                var run = open(f, create.task(), "aggregate-" + state.name());
                var access = run.reservation().access();
                var ref = reference(run.reservation().start());
                var totals = new ValidationAggregate("mapping", "out", 100000, 99999, 99998, 0, 0, 1, 0, 0, 0);
                var write = new ValidationResultStore.AggregateWrite(run.run().report(), run.run().snapshot(), totals);
                var collection = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
                var id = new Document("_id", MongoValidationAdmissionStore.reportId(run.run().identity()));
                // Model existing external result bytes without allocating a 64 MiB payload.
                long ceiling = MongoValidationResultStore.MAX_REPORT_BYTES - 80L * 1024;
                collection.updateOne(id, new Document("$set", new Document("resultBytes", ceiling)));
                assertThatThrownBy(() -> access.results().publishAggregate(write))
                        .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                        .hasMessageContaining(ValidationError.VALUE_LIMIT_EXCEEDED.code());
                assertThat(collection.find(id).first()).doesNotContainKey("aggregateSummaries");
                long existing = ceiling - 16 * 1024;
                collection.updateOne(id, new Document("$set", new Document("resultBytes", existing)));
                assertThat(access.results().publishAggregate(write)).isEqualTo(ValidationResultStore.Publication.APPLIED);
                var lateRoot = rowCheck(run.run().identity(), 8, 1, Map.of("amount", 2L));
                var lateWrite = new ValidationResultStore.RootWrite(run.run().report(), lateRoot);
                assertThatThrownBy(() -> access.results().publish(lateWrite))
                        .hasMessageContaining("report.mappingFinalized");
                assertThat(access.results().publishAggregate(write)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
                assertThat(access.reports().find(ref).orElseThrow().aggregates()).isEmpty();
                var header = collection.find(id).first();
                assertThat(header.getLong("resultBytes")).isEqualTo(existing + header.getLong("aggregateSummaryBytes"));
                var failure = new ValidationTableFailure("mapping", ValidationTableFailure.Side.SOURCE,
                        ValidationError.READ_FAILED.code(), "Read failed");
                assertThatThrownBy(() -> access.results().publishTableFailure(new ValidationResultStore.TableFailureWrite(
                        run.run().report(), run.run().snapshot(), failure))).hasMessageContaining("conflictingTableOutcome");
                var conflict = new ValidationAggregate("mapping", "out", 100000, 99999, 99999, 0, 0, 0, 0, 0, 0);
                assertThatThrownBy(() -> access.results().publishAggregate(new ValidationResultStore.AggregateWrite(
                        run.run().report(), run.run().snapshot(), conflict))).hasMessageContaining("conflictingAggregateReplay");
                var known = retire(run, state);
                assertThat(access.results().publishAggregate(write)).isEqualTo(ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
                assertThat(access.reports().find(ref).orElseThrow().aggregates()).isEmpty();
                var window = new ValidationReportMetadata.Window(Instant.EPOCH, Instant.EPOCH.plusSeconds(10));
                var mirror = new ValidationReports.TerminalMirror(known, Instant.EPOCH.plusSeconds(11), window, null);
                assertThat(access.reports().mirror(mirror)).isEqualTo(ValidationReports.Mirror.APPLIED);
                var saved = access.reports().find(ref).orElseThrow();
                var sealed = collection.withDocumentClass(org.bson.RawBsonDocument.class).find(id).first();
                // Older readers count the whole header as well as all external result bytes.
                assertThat(sealed.getByteLength() + sealed.getInt64("resultBytes").getValue())
                        .isLessThanOrEqualTo(MongoValidationResultStore.MAX_REPORT_BYTES);
                assertThat(saved.retainedBytes()).isGreaterThan(existing);
                if (state == ValidationRunState.COMPLETED) assertThat(saved.aggregates()).containsExactly(totals);
                else assertThat(saved.aggregates()).isEmpty();
            }
        }
    }

    @Test void finalizedMappingAllowsOnlyReplayOfItsRecordedRoot() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var run = open(f, create.task(), "final-root");
            var access = run.reservation().access();
            var results = access.results();
            var report = run.run().report();
            var identity = run.run().identity();
            var first = new ValidationResultStore.RootWrite(report, rowCheck(identity, 7, 1, null));
            var latest = new ValidationResultStore.RootWrite(report, rowCheck(identity, 7, 2, Map.of("amount", 2L)));
            var conflict = new ValidationResultStore.RootWrite(report, rowCheck(identity, 7, 2, null));
            var newer = new ValidationResultStore.RootWrite(report, rowCheck(identity, 7, 3, null));
            assertThat(results.publish(first)).isEqualTo(ValidationResultStore.Publication.APPLIED);
            assertThat(results.publish(latest)).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var counts = new ValidationAggregate("mapping", "out", 1, 1, 0, 0, 0, 1, 0, 0, 0);
            var summary = new ValidationResultStore.AggregateWrite(report, run.run().snapshot(), counts);
            assertThat(results.publishAggregate(summary)).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var ref = reference(run.reservation().start());
            var before = access.reports().find(ref).orElseThrow();
            assertThat(results.publish(latest)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
            assertThat(results.publish(first)).isEqualTo(ValidationResultStore.Publication.STALE_OBSERVATION);
            assertThatThrownBy(() -> results.publish(conflict)).hasMessageContaining("report.conflictingReplay");
            assertThatThrownBy(() -> results.publish(newer)).hasMessageContaining("report.mappingFinalized");
            var after = access.reports().find(ref).orElseThrow();
            assertThat(after.rootCount()).isOne();
            assertThat(after.retainedBytes()).isEqualTo(before.retainedBytes());
            assertThat(results.publishAggregate(summary)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
        }
    }

    @Test void aggregateCannotReplaceAPreviouslyRecordedMappingFailure() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var run = open(f, create.task(), "failure-before-aggregate");
            var access = run.reservation().access();
            var failure = new ValidationTableFailure("mapping", ValidationTableFailure.Side.SOURCE,
                    ValidationError.READ_FAILED.code(), "Read failed");
            assertThat(access.results().publishTableFailure(new ValidationResultStore.TableFailureWrite(
                    run.run().report(), run.run().snapshot(), failure))).isEqualTo(ValidationResultStore.Publication.APPLIED);

            var aggregate = new ValidationAggregate("mapping", "out", 2, 2, 2, 0, 0, 0, 0, 0, 0);
            var write = new ValidationResultStore.AggregateWrite(run.run().report(), run.run().snapshot(), aggregate);
            assertThatThrownBy(() -> access.results().publishAggregate(write)).hasMessageContaining("report.conflictingTableOutcome");
            var report = access.reports().find(reference(run.reservation().start())).orElseThrow();
            assertThat(report.tableFailures()).containsExactly(failure);
            assertThat(report.aggregates()).isEmpty();
        }
    }

    @Test void aggregatePublicationRejectsInconsistentStoredAccountingWithoutOverwritingIt() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var run = open(f, create.task(), "aggregate-accounting");
            var access = run.reservation().access();
            var aggregate = new ValidationAggregate("mapping", "out", 1, 1, 1, 0, 0, 0, 0, 0, 0);
            var write = new ValidationResultStore.AggregateWrite(run.run().report(), run.run().snapshot(), aggregate);
            var collection = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            var id = new Document("_id", MongoValidationAdmissionStore.reportId(run.run().identity()));
            var original = collection.find(id).first();
            for (var invalid : List.of(new Document("countSummaries", List.of()),
                    new Document("publicationRevision", Long.MAX_VALUE),
                    new Document("resultBytes", MongoValidationResultStore.MAX_REPORT_BYTES + 1L),
                    new Document("aggregateSummaryBytes", 1L),
                    new Document("aggregateSummaries", List.of()).append("aggregateSummaryBytes", 1L))) {
                var damaged = new Document(original);
                damaged.putAll(invalid);
                collection.replaceOne(id, damaged);
                assertThatThrownBy(() -> access.results().publishAggregate(write))
                        .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                        .hasMessageContaining(IoError.DOCUMENT_UNREADABLE.code());
                assertThat(collection.find(id).first()).isEqualTo(damaged);
            }
            collection.replaceOne(id, original);
            assertThat(access.results().publishAggregate(write)).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var saved = collection.find(id).first();
            // Ordinals must reference an existing mapping and use the original BSON type.
            for (var invalid : List.of(new Document("ordinal", -1), new Document("ordinal", 1),
                    new Document("ordinal", 0L), new Document("formatVersion", 2))) {
                var entry = new Document(saved.getList("aggregateSummaries", Document.class).getFirst());
                entry.putAll(invalid);
                var entries = List.of(entry);
                var damaged = new Document(saved);
                damaged.put("aggregateSummaries", entries);
                long bytes = bsonBytes(new Document("aggregateSummaries", entries));
                damaged.put("aggregateSummaryBytes", bytes);
                damaged.put("resultBytes", bytes);
                collection.replaceOne(id, damaged);
                var publisher = access.results();
                assertThatExceptionOfType(TapstateException.class).isThrownBy(() -> publisher.publishAggregate(write))
                        .satisfies(error -> {
                            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                            assertThat(error.args()).containsEntry("field", "aggregate-format");
                        });
                assertThat(collection.find(id).first()).isEqualTo(damaged);
            }
            collection.replaceOne(id, saved);
            // Same BSON width, but a present count greater than the expected count is impossible.
            collection.updateOne(id, new Document("$set", new Document("aggregateSummaries.0.present", 2L)));
            var corrupted = collection.find(id).first();
            var root = new ValidationResultStore.RootWrite(run.run().report(),
                    rowCheck(run.run().identity(), 8, 1, Map.of("amount", 2L)));
            var failure = new ValidationResultStore.TableFailureWrite(run.run().report(), run.run().snapshot(),
                    new ValidationTableFailure("mapping", ValidationTableFailure.Side.SOURCE,
                            ValidationError.READ_FAILED.code(), "Read failed"));
            var results = access.results();
            assertCorruptAggregate(() -> results.publishAggregate(write));
            assertCorruptAggregate(() -> results.publish(root));
            assertCorruptAggregate(() -> results.publishTableFailure(failure));
            var reports = access.reports();
            var ref = reference(run.reservation().start());
            var task = create.task();
            org.junit.jupiter.api.Assertions.assertAll(
                    () -> assertCorruptAggregate(() -> reports.find(ref)),
                    () -> assertCorruptAggregate(() -> reports.recentFull(task, 12, ValidationReports.Snapshot::reference)));
            assertThat(collection.find(id).first()).isEqualTo(corrupted);
            collection.replaceOne(id, saved);
            assertThat(results.publishAggregate(write)).isEqualTo(ValidationResultStore.Publication.DUPLICATE);
        }
    }

    private static void assertCorruptAggregate(org.assertj.core.api.ThrowableAssert.ThrowingCallable operation) {
        assertThatExceptionOfType(TapstateException.class).isThrownBy(operation).satisfies(error -> {
            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
            assertThat(error.args()).containsEntry("field", "aggregate-counts");
            assertThat(error.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                assertThat(cause.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                assertThat(cause.args()).containsEntry("field", "aggregate.counts");
            });
        });
    }

    @Test void completedAggregatesStayHiddenWhenTheReportHasNoFinishedWindow() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var run = open(f, create.task(), "aggregate-with-open-window");
            var access = run.reservation().access();
            var totals = new ValidationAggregate("mapping", "out", 2, 2, 2, 0, 0, 0, 0, 0, 0);
            assertThat(access.results().publishAggregate(new ValidationResultStore.AggregateWrite(
                    run.run().report(), run.run().snapshot(), totals))).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var known = retire(run, ValidationRunState.COMPLETED);
            var window = new ValidationReportMetadata.Window(Instant.EPOCH, null);
            assertThat(access.reports().mirror(new ValidationReports.TerminalMirror(
                    known, Instant.EPOCH.plusSeconds(1), window, null))).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(access.reports().find(reference(run.reservation().start())).orElseThrow().aggregates()).isEmpty();
        }
    }

    @Test void generatedRootIdEvidenceUsesTheOriginalMappingOrderAndNeverGuessesForOldReports() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var original = open(f, create.task(), "original");
            var known = retire(original, ValidationRunState.COMPLETED);
            var reports = original.reservation().access().reports();
            var ref = reference(original.reservation().start());
            var mirror = new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null);
            assertThat(reports.mirror(mirror)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.find(ref).orElseThrow().generatedRootIds()).isEmpty();
            var rows = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            var id = new Document("_id", MongoValidationAdmissionStore.reportId(original.run().identity()));
            String path = "terminalMetadata.generatedRootIdsV1";
            rows.updateOne(id, new Document("$set", new Document(path, new org.bson.types.Binary(new byte[] {1}))));
            assertThat(reports.find(ref).orElseThrow().generatedRootIds())
                    .containsExactly(create.comparison().mappings().getFirst().mappingId());
            rows.updateOne(id, new Document("$set", new Document(path, new org.bson.types.Binary(new byte[] {2}))));
            assertThatThrownBy(() -> reports.find(ref)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        }
    }

    @Test void onlyAnIsolatedFirstMirrorCanWriteGeneratedIdEvidenceAndRecoveryKeepsIt() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var mappings = Set.of(create.comparison().mappings().getFirst().mappingId());
            for (boolean allowed : List.of(false, true)) {
                var original = open(f, create.task(), allowed ? "isolated" : "ordinary");
                var known = retire(original, ValidationRunState.COMPLETED);
                var reports = original.reservation().access().reports();
                var ref = reference(original.reservation().start());
                var mirror = new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null, mappings);
                try (var permission = allowed ? f.configuration.permitOperatorValidation(f.cache) : null) {
                    assertThat(reports.mirror(mirror)).isEqualTo(ValidationReports.Mirror.APPLIED);
                }
                assertThat(reports.mirror(new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null)))
                        .isEqualTo(ValidationReports.Mirror.DUPLICATE);
                try (var permission = f.configuration.permitOperatorValidation(f.cache)) {
                    assertThat(reports.mirror(mirror)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
                }
                assertThat(reports.find(ref).orElseThrow().generatedRootIds()).isEqualTo(allowed ? mappings : Set.of());
            }
        }
    }

    @Test void monitorEvidenceIsSeparateAndCannotChangeOnReplay() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var original = open(f, create.task(), "direct");
            var status = retire(original, ValidationRunState.COMPLETED);
            var reports = original.reservation().access().reports();
            var ref = reference(original.reservation().start());
            var window = new ValidationReportMetadata.Window(Instant.EPOCH, Instant.EPOCH.plusSeconds(12));
            var known = Instant.EPOCH.plusSeconds(13);
            var history = new ValidationReports.TerminalMirror(status, known, null, null);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.find(ref).orElseThrow().confirmation()).isNull();
            assertThat(reports.find(ref).orElseThrow().monitorWindow()).isNull();
            var evidence = new ValidationReports.MonitorWindow(Instant.EPOCH, Instant.EPOCH.plusSeconds(10), 2, 4, 4, 1, 2);
            assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(
                    status, known, null, null, Set.of(), null, null, evidence)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("field", "report.invalidMonitorWindow"));
            var reader = new ValidationReports.TerminalMirror(status, known, window, null, Set.of(), null, null, evidence);
            assertThat(reports.mirror(reader)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            assertThat(reports.mirror(reader)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            var other = new ValidationReports.MonitorWindow(Instant.EPOCH, Instant.EPOCH.plusSeconds(10), 2, 4, 4, 1, 3);
            assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(
                    status, known, window, null, Set.of(), null, null, other)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("field", "report.conflictingMonitorWindow"));
            assertThat(reports.find(ref).orElseThrow().monitorWindow()).isEqualTo(evidence);
            assertThat(reports.find(ref).orElseThrow().confirmation()).isNull();
        }
    }

    @Test void directProofSurvivesHistoryReplayWithoutAnOperatorPermit() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var original = open(f, create.task(), "direct");
            var status = retire(original, ValidationRunState.COMPLETED);
            var reports = original.reservation().access().reports();
            var ref = reference(original.reservation().start());
            var window = new ValidationReportMetadata.Window(Instant.EPOCH, Instant.EPOCH.plusSeconds(2));
            var known = Instant.EPOCH.plusSeconds(3);
            var history = new ValidationReports.TerminalMirror(status, known, null, null);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.find(ref).orElseThrow().confirmation()).isNull();
            var proof = new ValidationReports.Confirmation(Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 2, 0);
            assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(
                    status, known, null, null, Set.of(), null, proof, null)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("field", "report.invalidConfirmation"));
            var reader = new ValidationReports.TerminalMirror(status, known, window, null, Set.of(), null, proof, null);
            assertThat(reports.mirror(reader)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            assertThat(reports.mirror(reader)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            var conflicting = new ValidationReports.Confirmation(Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 5, 0);
            assertThatThrownBy(() -> reports.mirror(new ValidationReports.TerminalMirror(
                    status, known, window, null, Set.of(), null, conflicting, null)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("field", "report.conflictingConfirmation"));
            assertThat(reports.find(ref).orElseThrow().confirmation()).isEqualTo(proof);
        }
    }

    @Test void theOriginalReaderCanSupplyGeneratedIdEvidenceAfterHistoryMirrorsTheStatus() throws Exception {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create(rowComparison(f));
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var mappings = Set.of(create.comparison().mappings().getFirst().mappingId());
            var window = new ValidationReportMetadata.Window(Instant.EPOCH, Instant.EPOCH.plusSeconds(1));
            for (boolean isolated : List.of(false, true)) {
                var original = open(f, create.task(), isolated ? "isolated" : "ordinary");
                var known = retire(original, ValidationRunState.COMPLETED);
                var reports = original.reservation().access().reports();
                var ref = reference(original.reservation().start());
                var history = new ValidationReports.TerminalMirror(known, Instant.EPOCH.plusSeconds(2), null, null);
                var reader = new ValidationReports.TerminalMirror(known, Instant.EPOCH.plusSeconds(3), window, null, mappings);
                try (var permission = isolated ? f.configuration.permitOperatorValidation(f.cache) : null) {
                    assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.APPLIED);
                    assertThat(reports.find(ref).orElseThrow().generatedRootIds()).isEmpty();
                    if (isolated) {
                        var unknown = new ValidationReports.TerminalMirror(known, reader.knownAt(), window, null, Set.of("other"));
                        assertThatThrownBy(() -> reports.mirror(unknown)).isInstanceOfSatisfying(
                                io.tapstate.core.common.TapstateException.class,
                                failure -> assertThat(failure.args()).containsEntry("field", "report.generatedRootIds"));
                        assertThat(reports.find(ref).orElseThrow().generatedRootIds()).isEmpty();
                    }
                    assertThat(reports.mirror(reader)).isEqualTo(ValidationReports.Mirror.APPLIED);
                    assertThat(reports.mirror(history)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
                    assertThat(reports.mirror(reader)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
                    var snapshot = reports.find(ref).orElseThrow();
                    assertThat(snapshot.terminalKnownAt()).isEqualTo(history.knownAt());
                    assertThat(snapshot.window()).isEqualTo(window);
                    assertThat(snapshot.generatedRootIds()).isEqualTo(isolated ? mappings : Set.of());
                }
            }
        }
    }

    @Test void typedReportQueriesKeepExactEpochsValuesAndKnownTerminalDiagnostics(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create(rowComparison(f));
            var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var original=open(f,create.task(),"original");var start=original.reservation().start();
            var writer=original.reservation().access().results();var reports=f.configuration.validationReports(()->{});
            var check=rowCheck(start.run(),7,1,Map.of("number",9007199254740993L,
                    "binary",new ValidationValues.Binary(128,new byte[]{0,1,-1})));
            assertThat(writer.publish(new ValidationResultStore.RootWrite(start.report(),check))).isEqualTo(ValidationResultStore.Publication.APPLIED);
            var reference=reference(start);var snapshot=reports.find(reference).orElseThrow();
            assertThat(snapshot.closed()).isFalse();assertThat(snapshot.terminal()).isNull();
            var page=reports.roots(reference,new ValidationReports.Paging(0,1));assertThat(page.total()).isOne();
            var root=reports.root(reference,page.items().getFirst().id()).orElseThrow();
            assertThat(root.observation().toString()).contains("9007199254740993","LOCAL_OBSERVATION");
            assertThat(reports.roots(reference,new ValidationReports.Paging(1,1)).items()).isEmpty();
            var stale=new ValidationReports.Reference(reference.pipelineId(),reference.taskId(),reference.mode(),reference.runId(),UUID.randomUUID(),reference.sequence());
            assertThat(reports.find(stale)).isEmpty();assertThat(reports.root(stale,page.items().getFirst().id())).isEmpty();
            var known=retire(original,ValidationRunState.FAILED);
            var failure=new ValidationReportMetadata.Failure(ValidationError.READ_FAILED.code(),Map.of("table","orders"),
                    "io.tapstate.core.common.TapstateException","read failed","bounded fixture diagnostic",false);
            var mirror=new ValidationReports.TerminalMirror(known,Instant.EPOCH.plusSeconds(3),
                    new ValidationReportMetadata.Window(Instant.EPOCH.plusSeconds(1),Instant.EPOCH.plusSeconds(2)),failure);
            assertThat(original.reservation().access().reports().mirror(mirror)).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(original.reservation().access().reports().mirror(mirror)).isEqualTo(ValidationReports.Mirror.DUPLICATE);
            snapshot=reports.find(reference).orElseThrow();assertThat(snapshot.terminal()).isEqualTo(ValidationRunState.FAILED);
            assertThat(snapshot.failure()).isEqualTo(failure);assertThat(snapshot.window()).isEqualTo(mirror.window());
            assertThat(reports.history("flow",create.task().taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).items())
                    .singleElement().satisfies(row->{assertThat(row.terminal()).isEqualTo(ValidationRunState.FAILED);assertThat(row.rootCount()).isOne();});
            assertThat(writer.publish(new ValidationResultStore.RootWrite(start.report(),check))).isEqualTo(ValidationResultStore.Publication.CLOSED_OR_EXPIRED);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).deleteOne(new Document("_id",MongoValidationAdmissionStore.reportId(start.run())));
            assertThat(reports.find(reference)).isEmpty();assertThat(reports.root(reference,page.items().getFirst().id())).isEmpty();
            assertThat(original.reservation().access().reports().mirror(mirror)).isEqualTo(ValidationReports.Mirror.CLOSED_OR_EXPIRED);
        }
    }

    @Test void mixedHistoryReadsOperatorEvidenceAndRefusesNewOperatorAdmission() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var oldComparison = rowComparison(f);
            var proposal = f.create(oldComparison);
            var settings = ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000);
            var create = new ValidationTaskStore.Create(proposal.task(), oldComparison, settings, proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var old = open(f, create.task(), "old");
            retire(old, ValidationRunState.COMPLETED);
            var historical = open(f, create.task(), "operator");
            var access = historical.reservation().access();
            var original = historical.reservation().start();
            var oldRoot = rowCheck(original.run(), 7, 1, null);
            assertThat(access.results().publish(new ValidationResultStore.RootWrite(original.report(), oldRoot)))
                    .isEqualTo(ValidationResultStore.Publication.APPLIED);
            // Install the retained rows a different writer would have produced.
            var comparison = MongoValidationOperatorEvidenceTest.comparison(oldComparison, ValidationOperatorBinding.Origin.DECLARATION);
            var spec = new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.FULL_COLUMN);
            var identity = new ValidationRunIdentity(original.run().owner(), original.task().taskId(), original.run().runId(),
                    ValidationMode.FULL, spec.fingerprint(), comparison.mappingRevision(), comparison.comparisonRulesVersion());
            var start = new ValidationReportAdmission.Start(original.task(), original.configurationRevision(), original.sequence(), original.commandId(), identity);
            var run = new ValidationControlStore.Run(identity, historical.run().countingGeneration(), start, spec);
            var admission = MongoValidationAdmissionStore.identity(start);

            var task = f.document(create.task());
            var modes = task.get("modes", Document.class);
            modes.get("full", Document.class).get("permission", Document.class).put("identity", admission);
            var due = Instant.EPOCH.plusSeconds(3600);
            var schedule = new ValidationSchedule.Interval(60, ValidationSchedule.Unit.MINUTES, Instant.EPOCH, "UTC");
            var scheduledSettings = new ValidationTaskStore.Settings(new ValidationTaskStore.Full(
                    ValidationMethod.FULL_COLUMN, 1, schedule, true, 10), settings.incremental());
            task.put("definition", MongoValidationTaskCodec.definition(comparison, scheduledSettings));
            f.collection().replaceOne(new Document("_id", task.get("_id")), task);

            var runs = SystemCollections.VALIDATION_RUNS.on(f.cacheDb);
            runs.updateOne(new Document("_id.runId", identity.runId()), new Document("$set", new Document("admission", admission)
                    .append("identity", MongoValidationControlStore.identity(run)).append("specSnapshot", MongoValidationTaskCodec.run(spec))));
            var reference = reference(start);
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            var reportId = MongoValidationAdmissionStore.reportId(identity);
            var differences = SystemCollections.VALIDATION_DIFFERENCES.on(f.configDb);
            var root = differences.find(new Document("_id.report", reportId)).first();
            var payload = root.get("payload", Document.class);
            var finding = new Document(payload.getList("findings", Document.class).getFirst());
            finding.remove("count");
            var source = new Document("state", "NO_PHYSICAL_ROW").append("logicalType", null).append("value", null);
            var target = new Document("state", "VALUE").append("logicalType", "integer")
                    .append("value", new Document("kind", "LONG").append("value", 9007199254740993L));
            payload.append("evidenceVersion", 2).append("noSourceRow", true).append("sourceExhausted", true)
                    .append("operands", List.of(new Document("finding", finding).append("ruleStepId", "transform")
                            .append("source", source).append("target", target))).append("unboundMembers", List.of());
            root.put("bytes", (long) MongoValidationTaskCodec.bsonBytes(root));
            differences.replaceOne(new Document("_id", root.get("_id")), root);
            reports.updateOne(new Document("_id", reportId), new Document("$set", new Document("admission", admission)
                    .append("specSnapshot", MongoValidationTaskCodec.run(spec)).append("resultBytes", root.getLong("bytes"))));

            assertThat(f.read(create.task()).comparison()).isEqualTo(comparison);
            var denied = new ValidationResultStore.RootWrite(start.report(), rowCheck(identity, 8, 1, null));
            assertThatThrownBy(() -> access.results().publish(denied))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
            assertThat(differences.countDocuments(new Document("_id.report", reportId))).isOne();
            var status = retire(new Run(historical.reservation(), run), ValidationRunState.COMPLETED);
            assertThat(status.state()).isEqualTo(ValidationRunState.COMPLETED);
            assertThat(access.reports().mirror(new ValidationReports.TerminalMirror(status, due, null, null)))
                    .isEqualTo(ValidationReports.Mirror.APPLIED);
            var read = f.configuration.validationReports(() -> {});
            assertThat(read.find(reference(old.reservation().start())).orElseThrow().specification().task()).isEqualTo(oldComparison);
            assertThat(read.find(reference).orElseThrow().specification()).isEqualTo(spec);
            var page = read.roots(reference, new ValidationReports.Paging(0, 10));
            assertThat(page.items()).singleElement().satisfies(item -> {
                assertThat(item.summary()).containsEntry("evidenceVersion", 2);
                assertThat(read.root(reference, item.id()).orElseThrow().observation().toString())
                        .contains("NO_PHYSICAL_ROW", "9007199254740993");
            });

            var closedTask = f.document(create.task());
            var next = new ValidationRunIdentity(identity.owner(), identity.taskId(), "refused", ValidationMode.FULL,
                    spec.fingerprint(), comparison.mappingRevision(), comparison.comparisonRulesVersion());
            var scheduled = ValidationScheduleIdentity.command("cluster", create.task().pipelineId(), create.task().taskId(),
                    create.task().generation(), start.configurationRevision(), due);
            var nextStart = new ValidationReportAdmission.Start(create.task(), start.configurationRevision(),
                    start.sequence() + 1, scheduled.toString(), next);
            assertThat(access.admissions().reserveAndOpen(new ValidationReportAdmission.Open(nextStart, spec)))
                    .contains(ValidationReportAdmission.Reservation.STALE);
            assertThat(access.admissions().reserveScheduled(nextStart, due, MongoValidationTaskStoreIT.intervalCalculator()))
                    .isEqualTo(ValidationReportAdmission.Reservation.STALE);
            assertThat(f.document(create.task())).isEqualTo(closedTask);
            assertThat(reports.countDocuments()).isEqualTo(2);
            assertThat(runs.countDocuments(new Document("_id.runId", next.runId()))).isZero();
            var off = new ValidationTaskStore.DisableSchedule(create.task(), start.configurationRevision(), UUID.randomUUID());
            assertThat(f.tasks.disableSchedule(off)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            assertThat(f.tasks.disableSchedule(off)).isEqualTo(ValidationTaskStore.Write.DUPLICATE);
            assertThat(f.read(create.task()).settings().full().scheduleEnabled()).isFalse();
            assertThat(f.document(create.task()).get("definition", Document.class).get("comparison"))
                    .isEqualTo(closedTask.get("definition", Document.class).get("comparison"));
        }
    }

    @Test void countHistoryDoesNotTurnZeroProblemRootsIntoAnAgreement(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var create=f.create("flow");f.tasks.create(create);var original=open(f,create.task(),"counts");
            var start=original.reservation().start();var boundary=new ValidationCheckEvent.ReadBoundary("native","native-count-v1",Instant.EPOCH,Instant.EPOCH.plusSeconds(1));
            var check=new ValidationCountCheck(start.run(),"mapping","out",9007199254740993L,9007199254740992L,boundary,boundary);
            original.reservation().access().results().publishCount(new ValidationResultStore.CountWrite(start.report(),original.run().snapshot(),check));
            var reports=f.configuration.validationReports(()->{});
            var summary=reports.history("flow",create.task().taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).items().getFirst();
            assertThat(summary.rootCount()).isZero();assertThat(summary.countedTables()).isOne();assertThat(summary.mismatchedTables()).isOne();
            assertThat(reports.find(reference(start)).orElseThrow().counts()).singleElement()
                    .satisfies(row->assertThat(row.sourceCount()).isEqualTo(9007199254740993L));
        }
    }

    @Test void retentionCountsPendingTerminalsOnceAndCannotRecreateExpiredReports(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create("flow");var settings=new ValidationTaskStore.Settings(
                    new ValidationTaskStore.Full(ValidationMethod.COUNT,1,null,false,1),proposal.settings().incremental());
            var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),settings,proposal.commandId());f.tasks.create(create);
            var runs=new ArrayList<Run>();
            for(int sequence=1;sequence<=3;sequence++){
                var original=open(f,create.task(),"run-"+sequence);runs.add(original);var start=original.reservation().start();
                var read=new ValidationCheckEvent.ReadBoundary("count","v1",Instant.EPOCH,Instant.EPOCH);
                original.reservation().access().results().publishCount(new ValidationResultStore.CountWrite(start.report(),original.run().snapshot(),
                        new ValidationCountCheck(start.run(),"mapping","out",1,1,read,read)));
                var known=retire(original,ValidationRunState.COMPLETED);
                if(sequence<3)original.reservation().access().reports().mirror(new ValidationReports.TerminalMirror(known,Instant.EPOCH.plusSeconds(sequence),null,null));
            }
            var last=runs.getLast();var known=last.reservation().access().control().read(last.run().identity().owner(),last.run()).orElseThrow();
            var reports=f.configuration.validationReports(()->{});
            var retention = new ValidationReports.Retention(create.task(), ValidationMode.FULL, 1, List.of(known));
            long before = f.configuration.configurationRevision();
            var cleaned = reports.retain(retention);
            assertThat(cleaned.removed()).isEqualTo(2);assertThat(cleaned.blocked()).isFalse();
            assertThat(f.configuration.configurationRevision()).isEqualTo(before + 1);
            assertThat(reports.retain(retention).removed()).isZero();
            assertThat(f.configuration.configurationRevision()).isEqualTo(before + 1);
            assertThat(reports.history("flow",create.task().taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).items()).hasSize(1);
            assertThat(reports.find(reference(runs.getFirst().reservation().start()))).isEmpty();
            assertThat(runs.getFirst().reservation().access().admissions().open(new ValidationReportAdmission.Open(runs.getFirst().reservation().start(),runs.getFirst().run().snapshot())))
                    .isIn(ValidationReportAdmission.Birth.CLOSED,ValidationReportAdmission.Birth.STALE);
            assertThat(reports.find(reference(last.reservation().start()))).isPresent();
        }
    }

    @Test void readsRejectSameWidthCorruptionInsteadOfPresentingAnAgreement(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create(rowComparison(f));var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),proposal.commandId());f.tasks.create(create);
            var original=open(f,create.task(),"corrupted-root");var start=original.reservation().start();
            original.reservation().access().results().publish(new ValidationResultStore.RootWrite(start.report(),rowCheck(start.run(),7,1,Map.of())));
            var reports=f.configuration.validationReports(()->{});var reference=reference(start);var root=reports.roots(reference,new ValidationReports.Paging(0,10)).items().getFirst();
            var collection=SystemCollections.VALIDATION_DIFFERENCES.on(f.configDb);var stored=collection.find().first();
            var counts=stored.get("payload",Document.class).get("counts",Document.class);var kind=counts.keySet().iterator().next();
            var exact=(Long)counts.get(kind);collection.updateOne(new Document("_id",stored.get("_id")),new Document("$set",new Document("payload.counts."+kind,exact.doubleValue())));
            assertThatThrownBy(()->reports.root(reference,root.id())).isInstanceOf(io.tapstate.core.common.TapstateException.class).hasMessageContaining(IoError.DOCUMENT_UNREADABLE.code());
            assertThatThrownBy(()->reports.roots(reference,new ValidationReports.Paging(0,10))).isInstanceOf(io.tapstate.core.common.TapstateException.class).hasMessageContaining(IoError.DOCUMENT_UNREADABLE.code());
        }
    }
    @Test void countHistoryRejectsSameWidthCorruptionAndForeignMapping(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var create=f.create("flow");f.tasks.create(create);var original=open(f,create.task(),"corrupted-count");var start=original.reservation().start();
            var read=new ValidationCheckEvent.ReadBoundary("count","v1",Instant.EPOCH,Instant.EPOCH);
            original.reservation().access().results().publishCount(new ValidationResultStore.CountWrite(start.report(),original.run().snapshot(),new ValidationCountCheck(start.run(),"mapping","out",1,1,read,read)));
            var collection=SystemCollections.VALIDATION_REPORTS.on(f.configDb);var id=new Document("_id",MongoValidationAdmissionStore.reportId(start.run()));
            collection.updateOne(id,new Document("$set",new Document("countSummaries.0.sourceCount",1.0d)));
            var reports=f.configuration.validationReports(()->{});
            assertThatThrownBy(()->reports.history("flow",create.task().taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class).hasMessageContaining(IoError.DOCUMENT_UNREADABLE.code());
            collection.updateOne(id,new Document("$set",new Document("countSummaries.0.sourceCount",1L).append("countSummaries.0.mappingId","foreign")));
            assertThatThrownBy(()->reports.find(reference(start))).isInstanceOf(io.tapstate.core.common.TapstateException.class).hasMessageContaining(IoError.DOCUMENT_UNREADABLE.code());
        }
    }
    @Test void currentFullReleaseSurvivesRetentionAcrossClockSkewAndTies() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var proposal = f.create("flow");
            var settings = new ValidationTaskStore.Settings(new ValidationTaskStore.Full(ValidationMethod.COUNT, 1, null, false, 1),
                    proposal.settings().incremental());
            var create = new ValidationTaskStore.Create(proposal.task(), proposal.comparison(), settings, proposal.commandId());
            f.tasks.create(create);
            var reports = f.configuration.validationReports(() -> {});
            var keepOne = new ValidationReports.Retention(create.task(), ValidationMode.FULL, 1);
            var later = Instant.EPOCH.plusSeconds(10);
            var first = retireAt(f, open(f, create.task(), "a"), ValidationRunState.STOPPED, later);
            reports.mirror(new ValidationReports.TerminalMirror(first, later, null, null, Set.of(), later));
            var failed = retireAt(f, open(f, create.task(), "b"), ValidationRunState.FAILED, Instant.EPOCH);
            reports.mirror(new ValidationReports.TerminalMirror(failed, later, null, null, Set.of(), later));
            assertThat(reports.retain(keepOne).removed()).isOne();
            var failedRef = reference(failed.run().admission());
            assertThat(reports.find(failedRef)).get().extracting(ValidationReports.Snapshot::drainedAt).isEqualTo(later);
            assertThat(reports.find(reference(first.run().admission()))).isEmpty();

            var stopped = retireAt(f, open(f, create.task(), "c"), ValidationRunState.STOPPED, Instant.EPOCH);
            var pending = new ValidationReports.Retention(create.task(), ValidationMode.FULL, 1, List.of(stopped));
            assertThat(reports.retain(pending).removed()).isOne();
            assertThat(reports.find(failedRef)).isEmpty();
            assertThat(reports.mirror(new ValidationReports.TerminalMirror(stopped, later, null, null, Set.of(), later)))
                    .isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(reports.find(reference(stopped.run().admission())).orElseThrow().drainedAt()).isEqualTo(later);
        }
    }

    private static ValidationControlStore.Status retireAt(MongoValidationTaskStoreIT.Fixture f, Run original,
            ValidationRunState terminal, Instant end) {
        retire(original, terminal);
        var run = original.run();
        SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(new Document("_id", MongoValidationControlStore.runId(run)),
                new Document("$set", new Document("endedAt", end.toString())));
        return original.reservation().access().control().read(run.identity().owner(), run).orElseThrow();
    }

    @Test void retentionUsesOriginalTerminalTimeAcrossPendingAndDelayedMirrors(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create("flow");var settings=new ValidationTaskStore.Settings(new ValidationTaskStore.Full(ValidationMethod.COUNT,1,null,false,1),proposal.settings().incremental());
            var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),settings,proposal.commandId());f.tasks.create(create);
            var runs=new ArrayList<Run>();var known=new ArrayList<ValidationControlStore.Status>();
            for(int sequence=1;sequence<=3;sequence++){
                var original=open(f,create.task(),"ordered-"+sequence);runs.add(original);
                var read=new ValidationCheckEvent.ReadBoundary("count","v1",Instant.EPOCH,Instant.EPOCH);
                original.reservation().access().results().publishCount(new ValidationResultStore.CountWrite(original.run().report(),original.run().snapshot(),
                        new ValidationCountCheck(original.run().identity(),"mapping","out",1,1,read,read)));
                retire(original,ValidationRunState.COMPLETED);
                // Controlled original CACHE terminal clocks; CONFIG arrival deliberately has another order.
                var ended=Instant.EPOCH.plusSeconds(sequence==1?30:sequence==2?10:20);
                SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(new Document("_id",MongoValidationControlStore.runId(original.run())),new Document("$set",new Document("endedAt",ended.toString())));
                var status=original.reservation().access().control().read(original.run().identity().owner(),original.run()).orElseThrow();known.add(status);
                if(sequence!=1)original.reservation().access().reports().mirror(new ValidationReports.TerminalMirror(status,Instant.EPOCH.plusSeconds(100-sequence),null,null));
            }
            var reports=f.configuration.validationReports(()->{});var cleaned=reports.retain(new ValidationReports.Retention(create.task(),ValidationMode.FULL,1,List.of(known.getFirst(),known.getLast())));
            assertThat(cleaned.removed()).isEqualTo(2);assertThat(reports.find(reference(runs.getFirst().reservation().start()))).isPresent();
            assertThat(reports.find(reference(runs.getLast().reservation().start()))).isEmpty();
        }
    }

    @Test void historyPagesUseExactTerminalInstantsRatherThanIsoLexicalOrder(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var create=f.create("flow");f.tasks.create(create);var ends=List.of(Instant.EPOCH,Instant.EPOCH.plusNanos(1000000),Instant.EPOCH.plusNanos(123000000),Instant.EPOCH.plusNanos(123001000));
            for(int index=0;index<ends.size();index++){
                var original=open(f,create.task(),"time-"+index);retire(original,ValidationRunState.STOPPED);
                SystemCollections.VALIDATION_RUNS.on(f.cacheDb).updateOne(new Document("_id",MongoValidationControlStore.runId(original.run())),new Document("$set",new Document("endedAt",ends.get(index).toString())));
                var known=original.reservation().access().control().read(original.run().identity().owner(),original.run()).orElseThrow();
                original.reservation().access().reports().mirror(new ValidationReports.TerminalMirror(known,Instant.EPOCH.plusSeconds(20-index),null,null));
            }
            var reports=f.configuration.validationReports(()->{});
            for(int page=0;page<ends.size();page++)assertThat(reports.history("flow",create.task().taskId(),ValidationMode.FULL,new ValidationReports.Paging(page,1)).items())
                    .singleElement().extracting(value->value.reference().runId()).isEqualTo("time-"+(3-page));
        }
    }

    @Test void storedSamplesCannotCrossTheSavedPhysicalSourceScope(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create(rowComparison(f));var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),proposal.commandId());f.tasks.create(create);
            var original=open(f,create.task(),"sample-scope");var start=original.reservation().start();
            original.reservation().access().results().publish(new ValidationResultStore.RootWrite(start.report(),rowCheck(start.run(),7,1,Map.of("amount",1L))));
            var reports=f.configuration.validationReports(()->{});var root=reports.roots(reference(start),new ValidationReports.Paging(0,1)).items().getFirst();
            var collection=SystemCollections.VALIDATION_DIFFERENCES.on(f.configDb);var row=collection.find().first();
            collection.updateOne(new Document("_id",row.get("_id")),new Document("$set",new Document("payload.samples.0.source.identity.sourceId","other")));
            assertThatThrownBy(()->reports.root(reference(start),root.id())).isInstanceOf(io.tapstate.core.common.TapstateException.class).hasMessageContaining(IoError.DOCUMENT_UNREADABLE.code());
        }
    }
    @Test void aLegalLargeExactCompoundKeyRemainsReadableAfterPublication(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var base=rowComparison(f);var mapping=base.mappings().getFirst();var components=new ArrayList<ValidationKeyBinding.Component>();
            for(int index=0;index<3;index++)components.add(new ValidationKeyBinding.Component(List.of("id-"+index),ValidationKey.Kind.EXACT_NUMBER,Set.of("number")));
            var comparison=new ValidationTaskSpec(base.pipelineId(),base.dependencyHashes(),base.mappingRevision(),base.comparisonRulesVersion(),List.of(
                    new ValidationTaskSpec.Mapping(mapping.mappingId(),mapping.outputKind(),mapping.outputId(),mapping.source(),mapping.target(),new ValidationTaskSpec.Keys("confirmed",components,components))));
            var proposal=f.create(comparison);var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),proposal.commandId());f.tasks.create(create);
            var original=open(f,create.task(),"large-exact-key");var start=original.reservation().start();
            var parts=new ArrayList<ValidationKey.Part>();for(int index=0;index<3;index++)parts.add(ValidationKey.Part.number(new java.math.BigDecimal("9".repeat(30000))));
            var check=rowCheck(start.run(),new ValidationKey(parts),1,null);assertThat(check.accountedBytes()).isLessThan(256*1024);
            original.reservation().access().results().publish(new ValidationResultStore.RootWrite(start.report(),check));
            var reports=f.configuration.validationReports(()->{});var roots=reports.roots(reference(start),new ValidationReports.Paging(0,1));
            assertThat(roots.items()).hasSize(1);assertThat(roots.items().getFirst().root().rootKey()).isEqualTo(check.observation().root().rootKey());
            assertThat(reports.root(reference(start),roots.items().getFirst().id()).orElseThrow().root().rootKey()).isEqualTo(check.observation().root().rootKey());
        }
    }

    @Test void observationAndTerminalReserveOnlyOneMetadataAllowanceAtTheReportLimit(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create(rowComparison(f));var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),proposal.commandId());f.tasks.create(create);
            var original=open(f,create.task(),"metadata-capacity");var start=original.reservation().start();var writer=original.reservation().access().results();var reports=original.reservation().access().reports();
            writer.publish(new ValidationResultStore.RootWrite(start.report(),rowCheck(start.run(),7,1,Map.of())));
            var collection=SystemCollections.VALIDATION_REPORTS.on(f.configDb);var id=new Document("_id",MongoValidationAdmissionStore.reportId(start.run()));var before=collection.find(id).first();
            // Model already accounted retained payload at the limit without allocating a 64 MiB data fixture.
            long occupied=MongoValidationResultStore.MAX_REPORT_BYTES-bsonBytes(before)-80L*1024;
            collection.updateOne(id,new Document("$set",new Document("resultBytes",occupied)));
            var failure=new ValidationReportMetadata.Failure(ValidationError.READ_FAILED.code(),Map.of("table","orders"),"Failure","first cause","x".repeat(6000),false);
            assertThat(reports.observe(new ValidationReports.Observation(start.report(),null,failure))).isEqualTo(ValidationReports.Mirror.APPLIED);
            assertThat(writer.publish(new ValidationResultStore.RootWrite(start.report(),rowCheck(start.run(),7,2,Map.of())))).isEqualTo(ValidationResultStore.Publication.APPLIED);
            assertThat(collection.find(id).first().getLong("resultBytes")).isEqualTo(occupied);
        }
    }
    @Test void boundedRawPagesRetainAllLargeValidRootFacts(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            var proposal=f.create(rowComparison(f));var create=new ValidationTaskStore.Create(proposal.task(),proposal.comparison(),ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,0),proposal.commandId());
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);var original=open(f,create.task(),"large-root-page");var start=original.reservation().start();
            var writer=original.reservation().access().results();var text="x".repeat(12*1024);
            for(int index=0;index<20;index++)assertThat(writer.publish(new ValidationResultStore.RootWrite(start.report(),rowCheck(start.run(),index,1,Map.of("amount",text)))))
                    .isEqualTo(ValidationResultStore.Publication.APPLIED);
            var reports=f.configuration.validationReports(()->{});var page=reports.roots(reference(start),new ValidationReports.Paging(0,20));
            assertThat(page.total()).isEqualTo(20);assertThat(page.items()).hasSize(20);
            for(var item:page.items())assertThat(reports.root(reference(start),item.id()).orElseThrow().observation().toString()).contains(text);
            assertThat(reports.history("flow",create.task().taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,20)).items()).hasSize(1);
        }
    }

    @Test void multiTaskListAndLatestSummariesStayBoundedAcrossPageSizeAndUnrelatedPipelines(){
        try(var f=new MongoValidationTaskStoreIT.Fixture()){
            f.addPipeline("other-flow");
            var created=new ArrayList<ValidationTaskStore.Create>();
            for(int index=0;index<5;index++){
                var spec=f.comparison("flow");
                var task=new ValidationReportAdmission.Task("cluster","flow","task-"+index,UUID.randomUUID());
                var cmd=new ValidationTaskStore.Create(task,spec,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),UUID.randomUUID());
                assertThat(f.tasks.create(cmd)).isEqualTo(ValidationTaskStore.Write.APPLIED);
                created.add(cmd);
            }
            var closedSpec=f.comparison("flow");
            var closedTask=new ValidationReportAdmission.Task("cluster","flow","task-closed",UUID.randomUUID());
            assertThat(f.tasks.create(new ValidationTaskStore.Create(closedTask,closedSpec,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
            assertThat(f.tasks.close(closedTask)).isEqualTo(ValidationReportAdmission.Closure.CLOSED);

            for(int index=0;index<3;index++){
                var task=created.get(index).task();
                for(int runNo=1;runNo<=2;runNo++){
                    var original=open(f,task,"run-"+index+"-"+runNo);
                    var read=new ValidationCheckEvent.ReadBoundary("count","v1",Instant.EPOCH,Instant.EPOCH);
                    original.reservation().access().results().publishCount(new ValidationResultStore.CountWrite(
                            original.run().report(),original.run().snapshot(),
                            new ValidationCountCheck(original.run().identity(),"mapping","out",10,runNo==2?9:10,read,read)));
                    var known=retire(original,ValidationRunState.COMPLETED);
                    original.reservation().access().reports().mirror(new ValidationReports.TerminalMirror(known,Instant.EPOCH.plusSeconds(runNo*10L+index),null,null));
                }
            }
            var reports=f.configuration.validationReports(()->{});
            var smallCommands=new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(smallCommands::add);
            try{
                var smallPage=f.tasks.list("flow",0,1,false);
                assertThat(smallPage.total()).isEqualTo(5);
                assertThat(smallPage.items()).singleElement().extracting(row->row.task().taskId()).isEqualTo("task-0");
                var smallLatest=reports.latestSummaries("flow",List.of("task-0"),ValidationMode.FULL);
                assertThat(smallLatest).containsOnlyKeys("task-0");
                assertThat(smallLatest.get("task-0").reference().runId()).isEqualTo("run-0-2");
                assertThat(smallLatest.get("task-0").mismatchedTables()).isOne();
            }finally{MongoCommandObservation.CURRENT.remove();}

            for(int extra=0;extra<4;extra++){
                var other=new ValidationReportAdmission.Task("cluster","other-flow","other-"+extra,UUID.randomUUID());
                assertThat(f.tasks.create(new ValidationTaskStore.Create(other,f.comparison("other-flow"),
                        ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
            }

            var fullCommands=new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(fullCommands::add);
            try{
                var activePage=f.tasks.list("flow",0,20,false);
                assertThat(activePage.total()).isEqualTo(5);
                assertThat(activePage.items()).extracting(row->row.task().taskId())
                        .containsExactly("task-0","task-1","task-2","task-3","task-4");
                var ids=activePage.items().stream().map(row->row.task().taskId()).toList();
                var fullLatest=reports.latestSummaries("flow",ids,ValidationMode.FULL);
                assertThat(fullLatest).containsOnlyKeys("task-0","task-1","task-2");
                assertThat(fullLatest.get("task-1").reference().runId()).isEqualTo("run-1-2");
                assertThat(fullLatest.get("task-2").reference().runId()).isEqualTo("run-2-2");
            }finally{MongoCommandObservation.CURRENT.remove();}

            assertThat(fullCommands).as("list + batch latestSummaries stays constant across page size and unrelated data")
                    .hasSameSizeAs(smallCommands);
            verifyReportCursorContinuation(f, created, reports);
            assertThat(f.tasks.list("flow",0,20,true).total()).isEqualTo(6);
            assertThat(f.tasks.list("flow",0,20).total()).isEqualTo(6);
            assertThat(reports.latestSummaries("flow",List.of(),ValidationMode.FULL)).isEmpty();
            assertThatThrownBy(()->reports.latestSummaries("flow",List.of(" "),ValidationMode.FULL))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
            assertThatThrownBy(()->reports.latestSummaries("flow",Collections.nCopies(21,"task-0"),ValidationMode.FULL))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        }
    }
    private static void verifyReportCursorContinuation(MongoValidationTaskStoreIT.Fixture f,
            List<ValidationTaskStore.Create> created, ValidationReports reports) {
        for (int index = 3; index < created.size(); index++) {
            var extra = open(f, created.get(index).task(), "extra-" + index);
            var known = retire(extra, ValidationRunState.STOPPED);
            reports.mirror(new ValidationReports.TerminalMirror(known, Instant.EPOCH, null, null));
        }
        var batches = new ArrayList<Integer>();
        MongoCommandObservation.CURSOR_BATCHES.set((name, size) -> {
            if (name.endsWith(".validation_reports")) batches.add(size);
        });
        try {
            var allIds = created.stream().map(command -> command.task().taskId()).toList();
            assertThat(reports.latestSummaries("flow", allIds, ValidationMode.FULL)).containsOnlyKeys(allIds);
            assertThat(batches).containsExactly(4, 1);
        } finally {
            MongoCommandObservation.CURSOR_BATCHES.remove();
        }
    }
    @Test void closeFenceRejectsANewRevisionOrAdmissionSinceTheDrainCheck() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var create = f.create("flow");
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var observed = f.read(create.task());
            var update = new ValidationTaskStore.Update(observed.task(), observed.revision(), observed.comparison(),
                    ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 11), UUID.randomUUID());
            assertThat(f.tasks.update(update)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            assertThat(f.tasks.closeIfCurrent(observed, observed.revision())).isEqualTo(ValidationReportAdmission.Closure.STALE);
            var afterEdit = f.read(create.task());
            assertThat(afterEdit.closed()).isFalse();

            var reserved = f.reserve(afterEdit, "new-admission");
            assertThat(f.tasks.closeIfCurrent(afterEdit, afterEdit.revision())).isEqualTo(ValidationReportAdmission.Closure.STALE);
            var afterStart = f.read(create.task());
            assertThat(afterStart.closed()).isFalse();
            assertThat(afterStart.full().permission().start()).isEqualTo(reserved.start());
            assertThat(afterStart.full().permission().phase()).isEqualTo(ValidationTaskStore.Phase.OPEN);

            assertThat(reserved.access().admissions().close(reserved.start())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            var drained = f.read(create.task());
            assertThat(f.tasks.closeIfCurrent(drained, drained.revision())).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
            assertThat(f.tasks.closeIfCurrent(drained, drained.revision())).isEqualTo(ValidationReportAdmission.Closure.ALREADY_CLOSED);
        }
    }

    @Test void fullTaskCloseCannotSealAnActiveIncrementalAdmission() {
        try (var f = new MongoValidationTaskStoreIT.Fixture()) {
            var create = f.create(f.denseComparison("flow", 1));
            assertThat(f.tasks.create(create)).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var idle = f.read(create.task());
            var reserved = f.reserve(idle, "incremental", ValidationMode.INCREMENTAL);
            assertThat(f.tasks.closeIfCurrent(idle, idle.revision())).isEqualTo(ValidationReportAdmission.Closure.STALE);
            var active = f.read(create.task());
            assertThat(f.tasks.closeIfCurrent(active, active.revision())).isEqualTo(ValidationReportAdmission.Closure.STALE);
            assertThat(f.read(create.task()).closed()).isFalse();
            assertThat(f.read(create.task()).incremental().permission().start()).isEqualTo(reserved.start());
        }
    }

    private static int bsonBytes(Document value){
        try(var output=new org.bson.io.BasicOutputBuffer();var writer=new org.bson.BsonBinaryWriter(output)){
            new org.bson.codecs.DocumentCodec().encode(writer,value,org.bson.codecs.EncoderContext.builder().build());return output.getSize();
        }
    }

    private static ValidationTaskSpec rowComparison(MongoValidationTaskStoreIT.Fixture f){
        var base=f.denseComparison("flow",1);var mapping=base.mappings().getFirst();
        var fields=List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("number")));
        return new ValidationTaskSpec(base.pipelineId(),base.dependencyHashes(),base.mappingRevision(),base.comparisonRulesVersion(),
                List.of(new ValidationTaskSpec.Mapping(mapping.mappingId(),mapping.outputKind(),mapping.outputId(),mapping.source(),mapping.target(),
                        new ValidationTaskSpec.Keys("confirmed-key",fields,fields))));
    }
    private static ValidationRootCheck rowCheck(ValidationRunIdentity run,long key,long revision,Map<String,Object> fields){
        return rowCheck(run,new ValidationKey(List.of(ValidationKey.Part.number(key))),revision,fields);
    }
    private static ValidationRootCheck rowCheck(ValidationRunIdentity run,ValidationKey key,long revision,Map<String,Object> fields){
        var root=new ValidationRoot("mapping","out",key,List.of());
        try(var result=ValidationRootCheck.builder(new ValidationObservation(run,root,revision),ValidationMethod.FULL_COLUMN,
                ValidationCheckEvent.Participation.SHOULD_EXIST,ValidationRootCheck.TargetPresence.PRESENT,new ValidationRootCheck.Limits(256*1024,10,10,10,1))){
            var read=new ValidationCheckEvent.ReadBoundary("read","v1",Instant.EPOCH,Instant.EPOCH);
            result.read(ValidationRootCheck.Side.SOURCE,read).read(ValidationRootCheck.Side.TARGET,read);
            var finding=new ValidationRootCheck.Finding(ValidationRootCheck.Kind.TARGET_VALUE,new ValidationRootCheck.Location(root,List.of("amount")));
            if(fields==null)result.finding(finding);
            else result.finding(finding,Optional.of(new ValidationRootCheck.SampledSide(new ValidationPhysicalIdentity("input","source",null,"orders",
                    key.parts().stream().map(part->List.of("id")).toList(),key),ValidationValues.ownRow(fields,new ValidationValues.Limits(65536,1024,16)),"read")),Optional.empty());
            for(var check:ValidationRootCheck.Check.values())result.checked(check);return result.finish();
        }
    }

    private static Run open(MongoValidationTaskStoreIT.Fixture f,ValidationReportAdmission.Task task,String id){
        var saved=f.read(task);var reserved=f.reserve(saved,id);var start=reserved.start();
        var spec=new ValidationRunSpec(saved.comparison(),ValidationMode.FULL,saved.settings().full().method());
        assertThat(reserved.access().admissions().open(new ValidationReportAdmission.Open(start,spec))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
        var control=reserved.access().control();var snapshot=control.snapshot(start.run().owner());
        var run=new ValidationControlStore.Run(start.run(),snapshot.countingGeneration()+(snapshot.closed()?1:0),start,spec);
        assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
        assertThat(control.transition(new ValidationControlStore.Transition(run,ValidationRunState.STARTING,ValidationRunState.RUNNING))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
        return new Run(reserved,run);
    }
    private static ValidationControlStore.Status retire(Run original,ValidationRunState terminal){
        var access=original.reservation().access();var run=original.run();access.admissions().close(run.admission());
        var previous=ValidationRunState.RUNNING;
        if(terminal==ValidationRunState.STOPPED){access.control().transition(new ValidationControlStore.Transition(run,previous,ValidationRunState.STOPPING));previous=ValidationRunState.STOPPING;}
        assertThat(access.control().transition(new ValidationControlStore.Transition(run,previous,terminal))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
        assertThat(access.control().retire(new ValidationControlStore.Retirement(run,run.report(),terminal))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
        return access.control().read(run.identity().owner(),run).orElseThrow();
    }
    private static ValidationReports.Reference reference(ValidationReportAdmission.Start start){
        return new ValidationReports.Reference(start.task().pipelineId(),start.task().taskId(),start.run().mode(),start.run().runId(),start.task().generation(),start.sequence());
    }
}
