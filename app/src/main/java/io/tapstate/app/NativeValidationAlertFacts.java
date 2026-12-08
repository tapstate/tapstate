package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.logging.SecretRedactor;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationReportMetadata;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.spi.store.ValidationControlStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationReports;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Original observations for alert evaluation. Validation execution never waits for alert I/O. */
final class NativeValidationAlertFacts implements AutoCloseable {
    private static final int MAX_PENDING = 128;
    private static final int MAX_FAILURES = 512;
    private static final int MAX_READ_ATTEMPTS = 3;

    enum Source { SCHEDULER, SUCCESSOR, ORIGINAL_RUN }

    // A scheduled attempt and its run use the same command. Discovery has only revision and cause.
    record Occurrence(ValidationReportAdmission.Task task, ValidationMode mode, String command,
                      Long scheduleRevision, String discoveryCode) {
        static Occurrence command(ValidationReportAdmission.Task task, ValidationMode mode, String command) {
            return new Occurrence(task, mode, command, null, null);
        }
    }

    record Failure(Occurrence occurrence, Source source, long revision, String runId, Instant occurredAt,
                   ValidationReportAdmission.Start original, String originalCode,
                   ValidationReportMetadata.Failure localDiagnosis, long firstLaterFullSequence) {
        String errorCode() {
            return originalCode == null ? ValidationError.UNEXPECTED_FAILURE.code() : originalCode;
        }

        private int authority() {
            if (runId != null) return 2;
            return original == null ? 0 : 1;
        }

        Failure combine(Failure observation) {
            if (authority() != observation.authority())
                return authority() > observation.authority() ? this : observation;
            // The exact original's replay can enrich its diagnosis without moving the earlier bound.
            var winning = source.ordinal() < observation.source.ordinal() ? observation : this;
            var other = winning == this ? observation : this;
            long floor = original != null && !original.equals(observation.original)
                    ? Math.max(firstLaterFullSequence, observation.firstLaterFullSequence)
                    : Math.min(firstLaterFullSequence, observation.firstLaterFullSequence);
            return new Failure(occurrence, winning.source, winning.revision, winning.runId, winning.occurredAt,
                    winning.original, winning.originalCode != null ? winning.originalCode : other.originalCode,
                    winning.localDiagnosis != null ? winning.localDiagnosis : other.localDiagnosis, floor);
        }
    }

    /** This view is member-local. Shared fault evaluation must establish its own authoritative fact set. */
    record Snapshot(List<Failure> failures, boolean complete) {
        /** Check the original fault and all independent failures supplied by the fact set. */
        boolean provesRecovery(Occurrence opened, String errorCode, MongoConfigurationDomain.ValidationSuccessCompletion success) {
            var start = success.original();
            if (!complete || start.run().mode() != ValidationMode.FULL || !opened.task().equals(start.task())) return false;
            var matching = failures.stream().filter(failure -> failure.occurrence.task().equals(opened.task())
                    && failure.errorCode().equals(errorCode)).toList();
            return matching.stream().anyMatch(failure -> failure.occurrence.equals(opened))
                    && matching.stream().allMatch(failure -> start.sequence() >= failure.firstLaterFullSequence);
        }
    }

    private final MongoConfigurationDomain configuration;
    private final Runnable active;
    private final SecretRedactor redactor;
    private final ScheduledThreadPoolExecutor worker;
    private final LinkedHashMap<Occurrence, Failure> failures = new LinkedHashMap<>();
    private int pending;
    private boolean incomplete, closed;

    NativeValidationAlertFacts(MongoConfigurationDomain configuration, Runnable active, SecretRedactor redactor) {
        this.configuration = configuration;
        this.active = active;
        this.redactor = redactor;
        worker = new ScheduledThreadPoolExecutor(1, work -> {
            var thread = new Thread(work, "validation-alert-facts");
            thread.setDaemon(true);
            return thread;
        });
    }

    void schedule(ValidationReportAdmission.Task task, long revision, Instant at, String command, String code, Throwable cause) {
        var diagnosis = NativeValidationReportFailure.capture(cause, redactor);
        var occurrence = command == null
                ? new Occurrence(task, ValidationMode.FULL, null, revision, code)
                : Occurrence.command(task, ValidationMode.FULL, command);
        submit(() -> verify(new Failure(occurrence, Source.SCHEDULER, revision, null, at, null, code, diagnosis, 0), revision));
    }

    void admissionRefused(ValidationReportAdmission.Start start, Instant at, ValidationReportMetadata.Failure diagnosis) {
        var attempt = Occurrence.command(start.task(), start.run().mode(), start.commandId());
        submit(() -> verify(new Failure(attempt, Source.ORIGINAL_RUN, start.configurationRevision(), null, at, start,
                diagnosis == null ? null : diagnosis.code(), diagnosis, 0), null));
    }

    void retired(ValidationControlStore.Status known, ValidationReportMetadata.Failure diagnosis) {
        if (failed(known)) submit(() -> terminal(known, Source.ORIGINAL_RUN, diagnosis));
    }

    void takeover(Supplier<Optional<ValidationControlStore.Status>> receipt) {
        submit(() -> {
            var known = receipt.get().orElse(null);
            if (known == null) return false;
            if (!failed(known)) return true;
            var start = known.run().admission();
            var reference = new ValidationReports.Reference(start.task().pipelineId(), start.task().taskId(),
                    start.run().mode(), start.run().runId(), start.task().generation(), start.sequence());
            var diagnosis = configuration.validationReports(active).find(reference).map(ValidationReports.Snapshot::failure).orElse(null);
            terminal(known, Source.SUCCESSOR, diagnosis);
            return true;
        });
    }

    private static boolean failed(ValidationControlStore.Status known) {
        return known != null && known.retired() && known.state() == ValidationRunState.FAILED && known.endedAt() != null;
    }

    private void terminal(ValidationControlStore.Status known, Source source, ValidationReportMetadata.Failure diagnosis) {
        var start = known.run().admission();
        var attempt = Occurrence.command(start.task(), start.run().mode(), start.commandId());
        verify(new Failure(attempt, source, start.configurationRevision(), start.run().runId(), known.endedAt(), start,
                diagnosis == null ? null : diagnosis.code(), diagnosis, 0), null);
    }

    private void verify(Failure fact, Long scheduleRevision) {
        var floor = configuration.validationFullRecoveryFloor(fact.occurrence.task(), scheduleRevision, active);
        if (floor.isEmpty()) return;
        synchronized (this) {
            if (closed) return;
            if (!failures.containsKey(fact.occurrence) && failures.size() == MAX_FAILURES) {
                incomplete = true;
                return;
            }
            failures.merge(fact.occurrence, new Failure(fact.occurrence, fact.source, fact.revision, fact.runId,
                    fact.occurredAt, fact.original, fact.originalCode, fact.localDiagnosis, floor.orElseThrow()), Failure::combine);
        }
    }

    private void submit(Runnable capture) {
        submit(() -> {
            capture.run();
            return true;
        });
    }

    private synchronized void submit(BooleanSupplier capture) {
        if (closed) return;
        if (pending == MAX_PENDING) {
            incomplete = true;
            return;
        }
        pending++;
        worker.execute(() -> read(capture, 1));
    }

    private void read(BooleanSupplier capture, int attempt) {
        boolean collected;
        try {
            collected = capture.getAsBoolean();
        } catch (TapstateException unavailable) {
            collected = false;
        } catch (RuntimeException | Error defect) {
            synchronized (this) { incomplete = true; pending--; }
            throw defect;
        }
        synchronized (this) {
            if (!collected && !closed && attempt < MAX_READ_ATTEMPTS) {
                worker.schedule(() -> read(capture, attempt + 1), 1, TimeUnit.SECONDS);
                return;
            }
            incomplete |= !collected;
            pending--;
        }
    }

    synchronized Snapshot snapshot() {
        return new Snapshot(List.copyOf(failures.values()), !closed && !incomplete && pending == 0);
    }

    List<MongoConfigurationDomain.ValidationSuccessCompletion> successes(String after, int limit) {
        active.run();
        return configuration.validationSuccessCompletions(after, limit);
    }

    @Override public synchronized void close() {
        closed = true;
        worker.shutdownNow();
        failures.clear();
    }
}
