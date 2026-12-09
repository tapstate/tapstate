package io.tapstate.adapters.mongostore;

import com.mongodb.MongoNamespace;
import com.mongodb.TransactionOptions;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.TransactionBody;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.core.validation.ValidationRunSpec;
import io.tapstate.core.validation.ValidationSchedule;
import io.tapstate.core.validation.ValidationScheduleIdentity;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationTaskStore;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import static io.tapstate.spi.store.ValidationReportAdmission.Reservation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MongoValidationAdmissionDecisionsTest {
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 3, "cache");
    private static final UUID GENERATION = UUID.fromString("002f66e8-7743-4472-98ec-00e21c56b0fc");
    private static final ValidationReportAdmission.Task TASK =
            new ValidationReportAdmission.Task("cluster", "pipeline", "task", GENERATION);
    private static final Instant DUE = Instant.parse("2026-12-08T00:00:00Z");
    private static final ValidationSchedule.Interval EVERY_HOUR =
            new ValidationSchedule.Interval(1, ValidationSchedule.Unit.HOURS, DUE.minusSeconds(3600), "UTC");
    private static final ValidationTaskSpec SPEC = new ValidationTaskSpec("pipeline",
            Map.of("pipeline", "a".repeat(64), "source", "b".repeat(64), "target", "c".repeat(64)), 1, "rules",
            List.of(new ValidationTaskSpec.Mapping("mapping", ValidationTaskSpec.OutputKind.SYNC, "output",
                    new ValidationTaskSpec.Table("input", "source", "db", null, "orders", null, null),
                    new ValidationTaskSpec.Table("output", "target", "db", null, "orders", null, null), null)));

    @Test
    void theOriginalScheduledReservationWritesOneBoundPermissionAndWatermark() {
        var f = new Fixture();
        var task = definition(true);
        f.task(task);
        var current = scheduledStart(1, 1, DUE);
        var calculator = calendar(DUE);

        assertThat(f.store(null).reserveScheduled(current, DUE, calculator)).isEqualTo(Reservation.RESERVED);

        var filter = ArgumentCaptor.forClass(Bson.class);
        var write = ArgumentCaptor.forClass(Bson.class);
        verify(f.tasks).updateOne(same(f.session), filter.capture(), write.capture());
        assertThat(filter.getValue()).isEqualTo(new Document("_id", task.get("_id"))
                .append("taskGeneration", GENERATION.toString()).append("revision", 1L).append("modes", task.get("modes")));
        var full = ((Document) write.getValue()).get("$set", Document.class)
                .get("modes", Document.class).get("full", Document.class);
        assertThat(full.getLong("nextStartSequence")).isEqualTo(2L);
        assertThat(full.get("permission", Document.class)).containsEntry("phase", "OPEN")
                .containsEntry("identity", MongoValidationAdmissionStore.identity(current));
        assertThat(MongoValidationTaskCodec.watermark(full.get("scheduledAdmission", Document.class)))
                .isEqualTo(new ValidationTaskStore.ScheduledAdmission(1, DUE, UUID.fromString(current.commandId()), 1L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"disabled", "other-revision", "other-command", "noncanonical-time", "incremental"})
    void anUnprovenScheduleDoesNotWriteAPermission(String mismatch) {
        var f = new Fixture();
        f.task(definition(!mismatch.equals("disabled")));
        long revision = mismatch.equals("other-revision") ? 2 : 1;
        var current = switch (mismatch) {
            case "other-command" -> start(1, 1, "foreign-command", "run", ValidationMode.FULL, SPEC.mappingRevision());
            case "incremental" -> start(1, 1, "incremental", "run", ValidationMode.INCREMENTAL, SPEC.mappingRevision());
            default -> scheduledStart(revision, 1, DUE);
        };
        Instant candidate = mismatch.equals("noncanonical-time") ? DUE.plusSeconds(1) : DUE;

        assertThat(f.store(null).reserveScheduled(current, DUE, calendar(candidate))).isEqualTo(Reservation.STALE);
        f.noTaskWrite();
    }

    @ParameterizedTest
    @ValueSource(strings = {"OPEN", "BORN", "CLOSED"})
    void onlyTheOriginalScheduledStartCanReplayTheLastWatermark(String phase) {
        var f = new Fixture();
        var original = scheduledStart(1, 1, DUE);
        var stored = withPermission(definition(true), original, phase);
        stored.get("modes", Document.class).get("full", Document.class).put("scheduledAdmission",
                MongoValidationTaskCodec.watermark(new ValidationTaskStore.ScheduledAdmission(1, DUE,
                        UUID.fromString(original.commandId()), 1L)));
        f.task(stored);
        var admission = f.store(null);
        var calculator = calendar(DUE);

        assertThat(admission.reserveScheduled(original, DUE, calculator))
                .isEqualTo(phase.equals("CLOSED") ? Reservation.CLOSED : Reservation.DUPLICATE);
        assertThat(admission.reserveScheduled(scheduledStart(1, 2, DUE), DUE, calculator))
                .isEqualTo(Reservation.STALE);
        var copiedCommand = start(1, 1, original.commandId(), "other-run", ValidationMode.FULL, SPEC.mappingRevision());
        assertThat(admission.reserveScheduled(copiedCommand, DUE, calculator)).isEqualTo(Reservation.STALE);
        var older = DUE.minusSeconds(3600);
        assertThat(admission.reserveScheduled(scheduledStart(1, 1, older), older, calendar(older)))
                .isEqualTo(Reservation.STALE);
        f.noTaskWrite();
    }

    @Test
    void theCurrentModeAndOriginalDefinitionRejectUnrelatedStarts() {
        var f = new Fixture();
        var first = scheduledStart(1, 1, DUE);
        var admission = f.store(null);
        f.task(withPermission(definition(true), first, "OPEN"));
        assertThat(admission.reserve(scheduledStart(1, 2, DUE.plusSeconds(3600))))
                .isEqualTo(Reservation.MODE_BUSY);

        f.task(definition(true));
        assertThat(admission.reserve(start(1, 1, "manual", "run", ValidationMode.FULL, 2)))
                .isEqualTo(Reservation.STALE);

        f.task(definition(true).append("closed", true));
        assertThat(admission.reserve(first)).isEqualTo(Reservation.CLOSED);
        f.noTaskWrite();
    }

    @Test
    void provisionalRevisionReservationIsAbortedBeforeReplayingAnAlreadyAcceptedStart() {
        var f = new Fixture();
        var current = scheduledStart(1, 1, DUE);
        var existing = withPermission(definition(true), current, "OPEN");
        f.task(existing);
        when(f.versions.findOneAndUpdate(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(new Document("revision", 7L));

        assertThat(f.store(f.authority()).reserve(current)).isEqualTo(Reservation.DUPLICATE);

        var order = inOrder(f.versions, f.session);
        order.verify(f.versions).findOneAndUpdate(eq(f.session), any(Bson.class), any(Bson.class));
        order.verify(f.session).abortTransaction();
        verify(f.session, times(2)).withTransaction(any(), any(TransactionOptions.class));
        f.noTaskWrite();
    }

    @Test
    void aCurrentFullStartUsesTheReservedRevisionAndAnOutdatedResourceCannotUseIt() {
        var f = new Fixture();
        f.task(definition(true));
        var current = scheduledStart(1, 1, DUE);
        when(f.versions.findOneAndUpdate(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(new Document("revision", 7L));
        var authority = f.authority();
        when(authority.currentResources(eq(f.session), eq(SPEC))).thenReturn(false);
        assertThat(f.store(authority).reserve(current)).isEqualTo(Reservation.STALE);
        verify(f.session).abortTransaction();
        f.noTaskWrite();

        when(authority.currentResources(eq(f.session), eq(SPEC))).thenReturn(true);
        assertThat(f.store(authority).reserve(current)).isEqualTo(Reservation.RESERVED);
        verify(f.versions, times(2)).findOneAndUpdate(eq(f.session), any(Bson.class), any(Bson.class));
        verify(f.versions, never()).updateOne(eq(f.session), any(Bson.class), any(Bson.class));
        verify(f.tasks).updateOne(eq(f.session), any(Bson.class), any(Bson.class));
    }

    private static ValidationSchedule.Calculator calendar(Instant candidate) {
        var calculator = mock(ValidationSchedule.Calculator.class);
        when(calculator.nextAfter(eq(EVERY_HOUR), any(Instant.class), eq(ValidationSchedule.SearchBudget.DEFAULT)))
                .thenReturn(candidate);
        return calculator;
    }

    private static ValidationReportAdmission.Start scheduledStart(long revision, long serial, Instant time) {
        String command = ValidationScheduleIdentity.command(TASK.clusterId(), TASK.pipelineId(), TASK.taskId(),
                TASK.generation(), revision, time).toString();
        return start(revision, serial, command, "run-" + serial, ValidationMode.FULL, SPEC.mappingRevision());
    }

    private static ValidationReportAdmission.Start start(long revision, long serial, String command, String run,
            ValidationMode mode, long mapping) {
        var owner = new ValidationOwner("cluster", "pipeline", "node", "boot", 2, 1, 1);
        var spec = new ValidationRunSpec(SPEC, ValidationMode.FULL, ValidationMethod.COUNT);
        return new ValidationReportAdmission.Start(TASK, revision, serial, command,
                new ValidationRunIdentity(owner, TASK.taskId(), run, mode, spec.fingerprint(), mapping, "rules"));
    }

    private static Document definition(boolean enabled) {
        var settings = new ValidationTaskStore.Settings(new ValidationTaskStore.Full(
                ValidationMethod.COUNT, 1, EVERY_HOUR, enabled, 10), new ValidationTaskStore.Incremental(1000, 10));
        return MongoValidationTaskCodec.initial(new ValidationTaskStore.Create(TASK, SPEC, settings, GENERATION));
    }

    private static Document withPermission(Document task, ValidationReportAdmission.Start start, String phase) {
        var full = task.get("modes", Document.class).get("full", Document.class);
        full.put("nextStartSequence", 2L);
        full.put("permission", new Document("sequence", 1L).append("phase", phase)
                .append("identity", MongoValidationAdmissionStore.identity(start)));
        return task;
    }

    private static final class Fixture {
        final MongoClient client = mock(MongoClient.class);
        final MongoDatabase db = mock(MongoDatabase.class);
        final ClientSession session = mock(ClientSession.class);
        final MongoCollection<Document> tasks = collection(SystemCollections.VALIDATION_TASKS);
        final MongoCollection<Document> versions = collection(SystemCollections.CONFIGURATION_VERSION);
        final FindIterable<Document> task = find(tasks);

        Fixture() {
            collection(SystemCollections.VALIDATION_REPORTS);
            collection(SystemCollections.VALIDATION_SUCCESS_HANDOFFS);
            var schema = find(collection(SystemCollections.SCHEMA_MIGRATIONS));
            when(schema.first()).thenReturn(new Document("installedVersion", MongoValidationSchema.VERSION).append("validation",
                    MongoValidationSchema.configurationMarker("CONFIG", "READY", 0L, SCOPE)));
            when(client.startSession()).thenReturn(session);
            when(client.getDatabase("config")).thenReturn(db);
            when(db.getName()).thenReturn("config");
            when(versions.getNamespace()).thenReturn(new MongoNamespace("config.configuration_version"));
            when(session.hasActiveTransaction()).thenReturn(true);
            when(session.withTransaction(any(), any(TransactionOptions.class))).thenAnswer(call ->
                    call.<TransactionBody<Object>>getArgument(0).execute());
            aggregate(versions, new Document("revision", 8L).append("schema", List.of()).append("identity", List.of()));
            aggregate(tasks, new Document("bytes", 1024L));
            when(tasks.updateOne(eq(session), any(Bson.class), any(Bson.class)))
                    .thenReturn(UpdateResult.acknowledged(1, 1L, null));
        }

        MongoValidationAdmissionStore store(MongoValidationPreparations.Authority authority) {
            return new MongoValidationAdmissionStore(client, db, TASK.clusterId(), () -> {}, authority);
        }

        MongoValidationPreparations.Authority authority() {
            var authority = mock(MongoValidationPreparations.Authority.class);
            when(authority.pipelineId()).thenReturn(TASK.pipelineId());
            when(authority.subject()).thenReturn(new MongoValidationPreparationFacts.Subject(
                    SCOPE, TASK.pipelineId(), GENERATION, GENERATION));
            return authority;
        }

        void task(Document stored) { when(task.first()).thenReturn(stored); }

        void noTaskWrite() { verify(tasks, never()).updateOne(eq(session), any(Bson.class), any(Bson.class)); }

        @SuppressWarnings("unchecked")
        MongoCollection<Document> collection(SystemCollections name) {
            var value = (MongoCollection<Document>) mock(MongoCollection.class, RETURNS_SELF);
            when(db.getCollection(name.collectionName())).thenReturn(value);
            return value;
        }

        @SuppressWarnings("unchecked")
        FindIterable<Document> find(MongoCollection<Document> collection) {
            var result = (FindIterable<Document>) mock(FindIterable.class, RETURNS_SELF);
            when(collection.find(eq(session), any(Bson.class))).thenReturn(result);
            when(collection.find(any(Bson.class))).thenReturn(result);
            return result;
        }

        @SuppressWarnings("unchecked")
        void aggregate(MongoCollection<Document> collection, Document row) {
            var result = (AggregateIterable<Document>) mock(AggregateIterable.class, RETURNS_SELF);
            when(collection.aggregate(eq(session), any(List.class))).thenReturn(result);
            when(result.first()).thenReturn(row);
        }
    }
}
