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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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
                   ValidationReportMetadata.Failure localDiagnosis, long firstLaterFullSequence, Instant scheduledDue) {
        Failure(Occurrence occurrence, Source source, long revision, String runId, Instant occurredAt,
                ValidationReportAdmission.Start original, String originalCode,
                ValidationReportMetadata.Failure localDiagnosis, long firstLaterFullSequence) {
            this(occurrence, source, revision, runId, occurredAt, original, originalCode, localDiagnosis, firstLaterFullSequence, null);
        }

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
                    winning.localDiagnosis != null ? winning.localDiagnosis : other.localDiagnosis, floor, winning.scheduledDue);
        }
    }

    /** This view is member-local. Shared fault evaluation must establish its own authoritative fact set. */
    record Snapshot(List<Failure> failures, boolean available, Set<ValidationReportAdmission.Task> unconfirmed) {
        Snapshot(List<Failure> failures, boolean complete) {
            this(failures, complete, Set.of());
        }

        boolean complete() {
            return available && unconfirmed.isEmpty();
        }

        boolean complete(ValidationReportAdmission.Task task) {
            return available && !unconfirmed.contains(task);
        }

        /** Check the original fault and all independent failures supplied by the fact set. */
        boolean provesRecovery(Occurrence opened, String errorCode, MongoConfigurationDomain.ValidationSuccessCompletion success) {
            var start = success.original();
            if (!complete(start.task()) || start.run().mode() != ValidationMode.FULL || !opened.task().equals(start.task())) return false;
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
    private final Map<ValidationReportAdmission.Task, Integer> outstanding = new HashMap<>();
    private final Set<ValidationReportAdmission.Task> lostEvidence = new LinkedHashSet<>();
    private int pending;
    private boolean closed, checkingObsolete;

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
        schedule(task, revision, at, command, null, code, cause);
    }

    void schedule(ValidationReportAdmission.Task task, long revision, Instant at, String command, Instant due, String code, Throwable cause) {
        var diagnosis = NativeValidationReportFailure.capture(cause, redactor);
        var occurrence = command == null
                ? new Occurrence(task, ValidationMode.FULL, null, revision, code)
                : Occurrence.command(task, ValidationMode.FULL, command);
        submit(task, () -> verify(new Failure(occurrence, Source.SCHEDULER, revision, null, at, null, code, diagnosis, 0, due), revision, false));
    }

    void admissionRefused(ValidationReportAdmission.Start start, Instant at, ValidationReportMetadata.Failure diagnosis) {
        var attempt = Occurrence.command(start.task(), start.run().mode(), start.commandId());
        submit(start.task(), () -> verify(new Failure(attempt, Source.ORIGINAL_RUN, start.configurationRevision(), null, at, start,
                diagnosis == null ? null : diagnosis.code(), diagnosis, 0), null, false));
    }

    void retired(ValidationControlStore.Status known, ValidationReportMetadata.Failure diagnosis) {
        retired(known, diagnosis, false);
    }

    void retired(ValidationControlStore.Status known, ValidationReportMetadata.Failure diagnosis, boolean confirmedWithoutReport) {
        if (failed(known)) submit(known.run().admission().task(),
                () -> terminal(known, Source.ORIGINAL_RUN, diagnosis, confirmedWithoutReport));
    }

    void takeover(ValidationReportAdmission.Task task, Supplier<Optional<ValidationControlStore.Status>> receipt) {
        submit(task, () -> {
            var known = receipt.get().orElse(null);
            if (known == null) return false;
            if (!failed(known)) return true;
            var start = known.run().admission();
            if (!task.equals(start.task())) return false;
            var reference = new ValidationReports.Reference(start.task().pipelineId(), start.task().taskId(),
                    start.run().mode(), start.run().runId(), start.task().generation(), start.sequence());
            var diagnosis = configuration.validationReports(active).find(reference).map(ValidationReports.Snapshot::failure).orElse(null);
            terminal(known, Source.SUCCESSOR, diagnosis, false);
            return true;
        });
    }

    private static boolean failed(ValidationControlStore.Status known) {
        return known != null && known.retired() && known.state() == ValidationRunState.FAILED && known.endedAt() != null;
    }

    private void terminal(ValidationControlStore.Status known, Source source, ValidationReportMetadata.Failure diagnosis,
            boolean confirmedWithoutReport) {
        var start = known.run().admission();
        var attempt = Occurrence.command(start.task(), start.run().mode(), start.commandId());
        verify(new Failure(attempt, source, start.configurationRevision(), start.run().runId(), known.endedAt(), start,
                diagnosis == null ? null : diagnosis.code(), diagnosis, 0), null, confirmedWithoutReport);
    }

    private void verify(Failure fact, Long scheduleRevision, boolean confirmedWithoutReport) {
        var task = fact.occurrence.task();
        var floor = fact.original == null ? configuration.validationFullRecoveryFloor(task, scheduleRevision, active)
                : configuration.validationFailureRecoveryFloor(fact.original, confirmedWithoutReport, active);
        if (floor.isEmpty()) {
            // An expired original event or old schedule revision does not retire the task.
            if (configuration.validationFullRecoveryFloor(task, null, active).isEmpty()) retireTask(task);
            return;
        }
        synchronized (this) {
            if (closed) return;
            if (!failures.containsKey(fact.occurrence) && failures.size() == MAX_FAILURES) {
                lostEvidence.add(fact.occurrence.task());
                return;
            }
            failures.merge(fact.occurrence, new Failure(fact.occurrence, fact.source, fact.revision, fact.runId,
                    fact.occurredAt, fact.original, fact.originalCode, fact.localDiagnosis, floor.orElseThrow(), fact.scheduledDue), Failure::combine);
        }
    }

    synchronized void retireTask(ValidationReportAdmission.Task task) {
        lostEvidence.remove(task);
        failures.keySet().removeIf(occurrence -> occurrence.task().equals(task));
    }

    private void submit(ValidationReportAdmission.Task task, Runnable capture) {
        submit(task, () -> {
            capture.run();
            return true;
        });
    }

    private synchronized void submit(ValidationReportAdmission.Task task, BooleanSupplier capture) {
        if (closed) return;
        if (pending == MAX_PENDING) {
            lostEvidence.add(task);
            return;
        }
        pending++;
        outstanding.merge(task, 1, Integer::sum);
        worker.execute(() -> read(task, capture, 1));
    }

    private void read(ValidationReportAdmission.Task task, BooleanSupplier capture, int attempt) {
        boolean collected;
        try {
            collected = capture.getAsBoolean();
        } catch (TapstateException unavailable) {
            collected = false;
        } catch (RuntimeException | Error defect) {
            synchronized (this) { finish(task, false); }
            throw defect;
        }
        synchronized (this) {
            if (!collected && !closed && attempt < MAX_READ_ATTEMPTS) {
                worker.schedule(() -> read(task, capture, attempt + 1), 1, TimeUnit.SECONDS);
                return;
            }
            finish(task, collected);
        }
    }

    private void finish(ValidationReportAdmission.Task task, boolean collected) {
        if (closed) return;
        if (!collected) lostEvidence.add(task);
        outstanding.computeIfPresent(task, (key, count) -> count == 1 ? null : count - 1);
        pending--;
    }

    synchronized void checkLostTaskGeneration() {
        if (closed || checkingObsolete || pending >= MAX_PENDING || lostEvidence.isEmpty()) return;
        var first = lostEvidence.iterator().next();
        lostEvidence.remove(first);
        lostEvidence.add(first);
        checkingObsolete = true;
        worker.execute(() -> {
            try {
                if (configuration.validationFullRecoveryFloor(first, null, active).isEmpty()) retireTask(first);
            } catch (TapstateException unavailable) {
                // Keep the task's missing-evidence fence when its generation cannot be verified.
            } finally {
                synchronized (this) { checkingObsolete = false; }
            }
        });
    }

    synchronized void acknowledge(Failure failure) {
        failures.remove(failure.occurrence(), failure);
    }

    synchronized Snapshot snapshot() {
        var unconfirmed = new HashSet<>(outstanding.keySet());
        unconfirmed.addAll(lostEvidence);
        return new Snapshot(List.copyOf(failures.values()), !closed, Set.copyOf(unconfirmed));
    }

    List<MongoConfigurationDomain.ValidationSuccessCompletion> successes(String after, int limit) {
        active.run();
        return configuration.validationSuccessCompletions(after, limit);
    }

    @Override public synchronized void close() {
        closed = true;
        worker.shutdownNow();
        failures.clear();
        outstanding.clear();
        lostEvidence.clear();
    }
}
