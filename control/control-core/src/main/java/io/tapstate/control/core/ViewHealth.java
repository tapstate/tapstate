package io.tapstate.control.core;

import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.ValidationReports;
import io.tapstate.spi.store.ValidationTaskStore;
import java.util.List;
import java.util.Objects;

/** One output, one task generation, at most twelve retained full checks. No data-plane accesses. */
public final class ViewHealth {
    private ViewHealth() {}

    public record Result(String state, String task, List<String> choices, boolean truncated,
                         String attempt, List<Run> history, List<Delivery> cdcDelivery) {}

    public record Delivery(String at, String samples, Double averageMillis) {}
    public record Confirmation(String from, String through, String checkedRoots, String differentRoots) {}

    public record MonitorWindow(String from, String through, String checkedRoots, String sourceReads, String targetWrites) {}

    public record Run(ValidationReportService.Reference reference, String method, String revision,
                      String terminal, String stopReason, ValidationReportService.Window window,
                      String scope, String mapping, String sourceCount, String targetCount,
                      String retainedObservations, Confirmation confirmation, MonitorWindow monitorWindow) {}

    static Result read(ViewCatalogService.HealthTarget target, ValidationTaskStore tasks,
                       ValidationReports reports, String selected) {
        var pipeline = target.view().pipelineId();
        var page = tasks.list(pipeline, 0, 20);
        var matches = page.items().stream().filter(task -> !task.closed() && covers(target, task.comparison())).toList();
        var choices = matches.stream().map(task -> task.task().taskId()).toList();
        boolean truncated = page.total() > page.items().size();
        var candidate = selected == null ? matches.stream().findFirst()
                : tasks.read(pipeline, selected).filter(task -> !task.closed() && covers(target, task.comparison()));
        if (candidate.isEmpty()) {
            String state = missingTask(selected, truncated, page.total());
            return new Result(state, null, choices, truncated, null, List.of(), target.delivery());
        }
        var task = candidate.get();
        var identity = task.task();
        var id = identity.taskId();
        if (!identity.pipelineId().equals(pipeline)) throw new IllegalStateException("Unexpected validation scope");
        // Revalidate the saved dependency closure in CONFIG after reading history. If the
        // definition or latest command moved, none of these rows can stand for the latest attempt.
        var history = reports.recentFull(identity, 12, row -> project(target, task, row))
                .stream().filter(Objects::nonNull).toList();
        var current = tasks.inputs(identity, task.revision());
        if (current.isEmpty() || !current.get().task().comparison().equals(task.comparison())
                || !current.get().task().full().equals(task.full())) {
            return new Result("DEFINITION_CHANGED", id, choices, truncated, null, history, target.delivery());
        }
        var permission = task.full().permission();
        if (permission == null) {
            return new Result(task.incremental().permission() == null ? "NOT_RUN" : "INCREMENTAL_ONLY",
                    id, choices, truncated, null, history, target.delivery());
        }
        return new Result(latestState(task, permission, history), id, choices, truncated,
                permission.start().run().runId(), history, target.delivery());
    }

    private static String missingTask(String selected, boolean truncated, long total) {
        if (selected != null) return "TASK_UNAVAILABLE";
        if (truncated) return "PARTIAL_INVENTORY";
        return total == 0 ? "NOT_CONFIGURED" : "NOT_COVERED";
    }

    private static String latestState(ValidationTaskStore.Snapshot task, ValidationTaskStore.Permission permission,
                                      List<Run> history) {
        if (permission.phase() == ValidationTaskStore.Phase.OPEN) return "START_UNCONFIRMED";
        if (history.isEmpty()) return "REPORT_UNAVAILABLE";
        var start = permission.start();
        var latest = history.getFirst();
        if (!latest.reference().run().equals(start.run().runId())
                || !latest.reference().sequence().equals(Long.toString(start.sequence()))) return "REPORT_UNAVAILABLE";
        if (start.configurationRevision() != task.revision()) return "DEFINITION_CHANGED";
        return latest.scope();
    }

    private static boolean covers(ViewCatalogService.HealthTarget target, ValidationTaskSpec spec) {
        var location = target.view().location();
        return spec.pipelineId().equals(target.view().pipelineId()) && spec.mappings().stream().anyMatch(mapping ->
                mapping.outputId().equals(target.element()) && mapping.target().sourceId().equals(location.storeId())
                && mapping.target().table().equals(location.collection())
                && (mapping.target().database() == null || mapping.target().database().equals(location.database())));
    }

    static Run project(ViewCatalogService.HealthTarget target, ValidationTaskStore.Snapshot task,
                       ValidationReports.Snapshot row) {
        var spec = row.specification();
        if (!covers(target, spec.task())) return null;
        var binding = ViewHealthReportScope.resolve(target.view(), target.element(), task.task(), task.comparison(), row);
        if (binding.state() == ViewHealthReportScope.State.UNRELATED) return null;
        var mapping = binding.mappingId();
        var count = row.counts().stream().filter(c -> c.mappingId().equals(mapping)
                && c.outputId().equals(target.element())).findFirst().orElse(null);
        // A retained count is an observation index size, never a confirmed discrepancy count.
        boolean scoped = mapping != null && spec.method() != ValidationMethod.COUNT && spec.task().mappings().size() == 1;
        var proof = binding.state() == ViewHealthReportScope.State.OBSERVATIONS ? row.confirmation() : null;
        var observed = binding.state() == ViewHealthReportScope.State.OBSERVATIONS ? row.monitorWindow() : null;
        return new Run(ValidationReportService.reference(row.reference()), spec.method().name(),
                Long.toString(spec.task().mappingRevision()), row.terminal() == null ? null : row.terminal().name(),
                row.stopReason() == null ? null : row.stopReason().name(), ValidationReportService.window(row.window()),
                binding.state().name(), mapping, count == null ? null : Long.toString(count.sourceCount()),
                count == null ? null : Long.toString(count.targetCount()), scoped ? Long.toString(row.rootCount()) : null,
                proof == null ? null : new Confirmation(proof.from().toString(), proof.through().toString(),
                        Long.toString(proof.checkedRoots()), Long.toString(proof.differentRoots())),
                observed == null ? null : new MonitorWindow(observed.from().toString(), observed.through().toString(),
                        Long.toString(observed.checkedRoots()), Long.toString(observed.sourceReads()), Long.toString(observed.targetWrites())));
    }
}
