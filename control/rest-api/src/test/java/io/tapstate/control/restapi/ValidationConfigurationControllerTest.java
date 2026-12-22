package io.tapstate.control.restapi;

import io.tapstate.control.core.*;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.probe.*;
import io.tapstate.spi.store.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import tools.jackson.databind.json.JsonMapper;
import static org.assertj.core.api.Assertions.*;

class ValidationConfigurationControllerTest {
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-10-29T00:00:00Z"), ZoneOffset.UTC);
    private static final UUID GENERATION = UUID.fromString("00000000-0000-0000-0000-000000000010");

    @AfterEach
    void clearSecurityContext() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void listReturnsNoStorePageAndRejectsInvalidPaging() throws Exception {
        var task = new ValidationReportAdmission.Task("cluster", "flow", "count-1", GENERATION);
        var comparison = comparison();
        var snapshot = new ValidationTaskStore.Snapshot(task, 2, UUID.randomUUID(), comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 10), 1, UUID.randomUUID(), false,
                new ValidationTaskStore.Mode(1, null), new ValidationTaskStore.Mode(1, null));
        var store = new StubStore(snapshot, ValidationReportAdmission.Closure.CLOSED);
        var reports = new StubReports(Map.of("count-1", new ValidationReports.Summary(
                new ValidationReports.Reference("flow", "count-1", ValidationMode.FULL, "run-1", GENERATION, 1),
                ValidationMethod.COUNT, true, ValidationRunState.COMPLETED, Instant.EPOCH, Instant.EPOCH.plusSeconds(10),
                null, 0, 64, 2, 0)));
        var budget = new ValidationMetadataBudget();
        reports.beforeRead = () -> assertThat(budget.inUse()).isOne();
        var controller = controller(store, reports, null, budget);
        var response = new MockHttpServletResponse() {
            @Override public jakarta.servlet.ServletOutputStream getOutputStream() {
                assertThat(budget.inUse()).isOne();
                return super.getOutputStream();
            }
        };
        controller.list("flow", "0", "20", false, response);
        assertThat(response.getStatus()).isEqualTo(HttpStatus.OK.value());
        assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
        var page = JsonMapper.builder().build().readTree(response.getContentAsByteArray());
        assertThat(page.get("total").asString()).isEqualTo("1");
        assertThat(page.get("items").size()).isOne();
        var item = page.get("items").get(0);
        assertThat(item.get("task").get("taskId").asString()).isEqualTo("count-1");
        assertThat(item.get("latestReport").get("runId").asString()).isEqualTo("run-1");
        assertThat(item.get("latestReport").get("countedTables").asString()).isEqualTo("2");
        assertThat(budget.inUse()).isZero();
        assertThatThrownBy(() -> controller.list("flow", "0", "99", false, response))
                .isInstanceOf(BadRequestCodedException.class);
        var disconnected = new MockHttpServletResponse() {
            @Override public jakarta.servlet.ServletOutputStream getOutputStream() {
                assertThat(budget.inUse()).isOne();
                throw new java.io.UncheckedIOException(new java.io.IOException("disconnected"));
            }
        };
        assertThatThrownBy(() -> controller.list("flow", "0", "20", false, disconnected))
                .isInstanceOf(java.io.UncheckedIOException.class);
        assertThat(budget.inUse()).isZero();
        verifyControlHeadroom(controller, reports, budget);
    }

    private static void verifyControlHeadroom(ValidationConfigurationController controller, StubReports reports,
            ValidationMetadataBudget budget) throws Exception {
        try (var first = budget.acquireRetained(controller); var second = budget.acquireRetained(controller)) {
            reports.beforeRead = () -> {
                try (var stop = budget.acquire(controller)) {
                    assertThat(budget.inUse()).isEqualTo(4);
                }
            };
            controller.list("flow", "0", "20", false, new MockHttpServletResponse());
            assertThat(budget.inUse()).isEqualTo(2);
        }
        try (var first = budget.acquireRetained(controller); var second = budget.acquireRetained(controller); var third = budget.acquireWork(controller)) {
            assertThatThrownBy(() -> controller.list("flow", "0", "20", false, new MockHttpServletResponse()))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
            assertThat(budget.inUse()).isEqualTo(3);
        }
        assertThat(budget.inUse()).isZero();
    }

    @Test
    void closeMapsClosedAndAlreadyClosedToOkAndConflictOrStoppingToConflict() throws Exception {
        SecurityContextHolder.getContext().setAuthentication(new TestingAuthenticationToken(
                new TapstatePrincipal("alice", CredentialType.HUMAN_JWT, Set.of(Scope.WRITE, Scope.READ), Optional.empty()),
                null));
        var task = new ValidationReportAdmission.Task("cluster", "flow", "count-1", GENERATION);
        var comparison = comparison();
        var idle = new ValidationTaskStore.Snapshot(task, 3, UUID.randomUUID(), comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 10), 1, UUID.randomUUID(), false,
                new ValidationTaskStore.Mode(1, null), new ValidationTaskStore.Mode(1, null));
        var controller = controller(new StubStore(idle, ValidationReportAdmission.Closure.CLOSED), null, null);
        var cmd = UUID.randomUUID().toString();

        var conflict = controller.close(jsonRequest(
                "{\"pipeline\":\"flow\",\"task\":\"count-1\",\"taskGeneration\":\"" + GENERATION
                        + "\",\"expectedRevision\":\"2\",\"command\":\"" + cmd + "\"}"));
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflict.getHeaders().getCacheControl()).isEqualTo("no-store");
        assertThat(conflict.getBody().outcome()).isEqualTo("CONFLICT");

        var closed = controller.close(jsonRequest(
                "{\"pipeline\":\"flow\",\"task\":\"count-1\",\"taskGeneration\":\"" + GENERATION
                        + "\",\"expectedRevision\":\"3\",\"command\":\"" + cmd + "\"}"));
        assertThat(closed.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(closed.getHeaders().getCacheControl()).isEqualTo("no-store");
        assertThat(closed.getBody().outcome()).isEqualTo("CLOSED");
        assertThat(closed.getBody().closed()).isTrue();

        var owner = new ValidationOwner("cluster", "flow", "node", "boot", 1, 1, 1);
        var spec = new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.COUNT);
        var run = new ValidationRunIdentity(owner, "count-1", "run-active", ValidationMode.FULL, spec.fingerprint(), 1, comparison.comparisonRulesVersion());
        var active = new ValidationTaskStore.Snapshot(task, 3, UUID.randomUUID(), comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 10), 1, UUID.randomUUID(), false,
                new ValidationTaskStore.Mode(2, new ValidationTaskStore.Permission(
                        new ValidationReportAdmission.Start(task, 3, 1, UUID.randomUUID().toString(), run),
                        ValidationTaskStore.Phase.OPEN)),
                new ValidationTaskStore.Mode(1, null));
        var stoppingController = controller(new StubStore(active, ValidationReportAdmission.Closure.CLOSED), null, null);
        var stopping = stoppingController.close(jsonRequest(
                "{\"pipeline\":\"flow\",\"task\":\"count-1\",\"taskGeneration\":\"" + GENERATION
                        + "\",\"expectedRevision\":\"3\",\"command\":\"" + cmd + "\"}"));
        assertThat(stopping.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(stopping.getBody().outcome()).isEqualTo("STOPPING");

        assertThatThrownBy(() -> controller.close(jsonRequest("{\"pipeline\":\"flow\",\"unknown\":true}")))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0210001");
    }

    private static MockHttpServletRequest jsonRequest(String body) {
        var request = new MockHttpServletRequest("POST", "/validation:close");
        request.setContentType("application/json");
        request.setContent(body.getBytes(StandardCharsets.UTF_8));
        return request;
    }

    private static ValidationConfigurationController controller(ValidationTaskStore store, ValidationReports reports, ValidationStopProbe stops) {
        return controller(store, reports, stops, new ValidationMetadataBudget());
    }

    private static ValidationConfigurationController controller(ValidationTaskStore store, ValidationReports reports,
            ValidationStopProbe stops, ValidationMetadataBudget budget) {
        ValidationEvaluationProbe probe = request -> { throw new AssertionError("evaluate unused"); };
        ValidationSchedule.Calculator calculator = new ValidationSchedule.Calculator() {
            @Override public ValidationSchedule.Preview preview(ValidationSchedule schedule, Instant base, long revision, ValidationSchedule.SearchBudget budget) { throw new AssertionError("unused"); }
            @Override public Instant nextAfter(ValidationSchedule schedule, Instant after, ValidationSchedule.SearchBudget budget) { throw new AssertionError("unused"); }
        };
        var service = new ValidationConfigurationService("cluster", store, probe, calculator, new AuditGate(ignored -> {}, CLOCK),
                CLOCK, new ValidationConfigurationService.Dependencies(null, ValidationScheduleObservations.EMPTY,
                        ignored -> ValidationOperation.OwnerLease.UNKNOWN, reports, stops, null));
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("config", service);
        beans.registerSingleton("budget", budget);
        return new ValidationConfigurationController(
                beans.getBeanProvider(ValidationConfigurationService.class),
                beans.getBeanProvider(ValidationExecutionService.class),
                JsonMapper.builder().build(), beans.getBeanProvider(ValidationMetadataBudget.class));
    }

    private static ValidationTaskSpec comparison() {
        return new ValidationTaskSpec("flow", Map.of("flow", "a".repeat(64), "source", "b".repeat(64), "target", "c".repeat(64)),
                1, "direct-full-v1", List.of(new ValidationTaskSpec.Mapping("orders", ValidationTaskSpec.OutputKind.SYNC, "out",
                new ValidationTaskSpec.Table("source", "source", null, null, "orders", null, null),
                new ValidationTaskSpec.Table("out", "target", null, null, "checked_orders", null, null), null)));
    }

    private static final class StubStore implements ValidationTaskStore {
        private final Snapshot current;
        @Override public ValidationReportAdmission.Closure closeIfCurrent(Snapshot observed,long revision){return close(observed.task());}
        private final ValidationReportAdmission.Closure closure;
        StubStore(Snapshot current, ValidationReportAdmission.Closure closure) { this.current = current; this.closure = closure; }
        @Override public Optional<Snapshot> read(String pipeline, String task) { return Optional.ofNullable(current); }
        @Override public Page list(String pipeline, int offset, int limit, boolean includeClosed) {
            return new Page(current == null ? List.of() : List.of(current), current == null ? 0 : 1, offset, limit);
        }
        @Override public Write create(Create command) { throw new AssertionError("unused"); }
        @Override public Write update(Update command) { throw new AssertionError("unused"); }
        @Override public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task task) { return closure; }
    }

    private static final class StubReports implements ValidationReports {
        private Runnable beforeRead = () -> {};
        private final Map<String, Summary> latest;
        StubReports(Map<String, Summary> latest) { this.latest = latest; }
        @Override public Page<Summary> history(String pipeline, String task, ValidationMode mode, Paging page) { throw new AssertionError("unused"); }
        @Override public Map<String, Summary> latestSummaries(String pipeline, Collection<String> taskIds, ValidationMode mode) { beforeRead.run(); return latest; }
        @Override public Optional<Snapshot> find(Reference reference) { throw new AssertionError("unused"); }
        @Override public Page<RootSummary> roots(Reference reference, Paging page) { throw new AssertionError("unused"); }
        @Override public Optional<RootDetail> root(Reference reference, String hash) { throw new AssertionError("unused"); }
        @Override public Mirror mirror(TerminalMirror command) { throw new AssertionError("unused"); }
        @Override public Mirror observe(Observation command) { throw new AssertionError("unused"); }
        @Override public Cleanup retain(Retention command) { throw new AssertionError("unused"); }
    }
}
