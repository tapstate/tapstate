package io.tapstate.control.core;

import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationReports;

/**
 * Binds an already authorized FULL report to one direct output. The caller supplies the
 * current, dependency-checked task and the resolved catalog element, never a parsed view id.
 * A binding identifies inspectable observations only. It grants no access and makes no
 * claim about recency, confirmed discrepancies, or a shared comparison boundary.
 */
final class ViewHealthReportScope {
    private ViewHealthReportScope() {}

    enum State {
        UNRELATED, DEFINITION_CHANGED, OUTPUT_NOT_COVERED, AMBIGUOUS_OUTPUT,
        UNSUPPORTED_OUTPUT, UNPUBLISHED, MAPPING_FAILED, PARTIAL, OBSERVATIONS
    }

    record Binding(State state, String mappingId) {
        private Binding(State state) {
            this(state, null);
        }
    }

    static Binding resolve(ViewCatalogItem view, String element, ValidationReportAdmission.Task task,
            ValidationTaskSpec current, ValidationReports.Snapshot report) {
        var saved = report.specification();
        if (!task.equals(report.admission().task()) || !task.pipelineId().equals(view.pipelineId())
                || !task.pipelineId().equals(current.pipelineId()) || !task.pipelineId().equals(saved.task().pipelineId())
                || report.reference().mode() != ValidationMode.FULL || saved.mode() != ValidationMode.FULL) {
            return new Binding(State.UNRELATED);
        }
        if (!current.equals(saved.task())) return new Binding(State.DEFINITION_CHANGED);

        // A pipeline with other transformed outputs can label a direct sync as kind "view".
        // The task can also map multiple tables through one sync element.
        ValidationTaskSpec.Mapping match = null;
        for (var mapping : saved.task().mappings()) {
            if (!matches(mapping, element, view.location())) continue;
            if (match != null) return new Binding(State.AMBIGUOUS_OUTPUT);
            match = mapping;
        }
        if (match == null) return new Binding(State.OUTPUT_NOT_COVERED);
        if (match.outputKind() != ValidationTaskSpec.OutputKind.SYNC || match.operator() != null) {
            return new Binding(State.UNSUPPORTED_OUTPUT);
        }
        if (!report.observationsVisible()) return new Binding(State.UNPUBLISHED);
        var id = match.mappingId();
        if (report.tableFailures().stream().anyMatch(failure -> id.equals(failure.mappingId()))) {
            return new Binding(State.MAPPING_FAILED);
        }
        // A problem-limit stop may expose evidence without completing the output.
        // Report-wide rootCount cannot be attributed to this mapping.
        return new Binding(report.terminal() == ValidationRunState.COMPLETED
                ? State.OBSERVATIONS : State.PARTIAL, id);
    }

    private static boolean matches(ValidationTaskSpec.Mapping mapping, String element, ViewCatalogItem.Location location) {
        var target = mapping.target();
        return mapping.outputId().equals(element) && target.nodeId().equals(element)
                && target.sourceId().equals(location.storeId()) && target.table().equals(location.collection())
                && (target.database() == null || target.database().equals(location.database()));
    }
}
