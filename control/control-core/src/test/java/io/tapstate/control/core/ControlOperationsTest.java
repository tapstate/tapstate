package io.tapstate.control.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ControlOperationsTest {

    private final OperationRegistry registry = ControlOperations.registry();

    @Test
    void registersExactlyTheL1OperationSet() {
        assertThat(registry.ids())
                .containsExactlyInAnyOrder(
                        "validation.evaluate", "validation.save", "validation.list", "validation.get", "validation.close", "validation.schedule-preview",
                        "validation.start", "validation.progress", "validation.stop", "validation.history",
                        "validation.report", "validation.roots", "validation.root", "validation.schedule-disable",
                        "alert.rule-preview", "alert.route-preview", "alert.catalog", "alert.resources", "alert.center", "alert.detail", "alert.deliveries", "alert.health", "alert.configuration.list", "alert.configuration.save", "alert.configuration.retire", "alert.preview", "alert.test", "alert.test-result", "alert.retry",
                        "storage.status", "storage.test", "storage.setup.commit", "storage.setup.status", "storage.setup.activate", "storage.recovery.plan", "storage.recovery.confirm", "storage.recovery.status",
                        "configuration.export", "configuration.import.preflight", "configuration.import.commit", "configuration.import.status",
                        "ai-provider.get", "ai-provider.replace", "ai-provider.select", "ai-provider.delete", "ai-provider.check", "ai-provider.models",
                        "retry-settings.get", "retry-settings.replace",
                        "pipeline-draft.assistant", "pipeline-draft.assistant-validate",
                        "ai-conversation.read", "ai-conversation.create", "ai-conversation.rename", "ai-conversation.delete",
                        "ai-conversation.submit", "ai-conversation.retry", "ai-conversation.stop",
                        "ai-conversation.review", "ai-conversation.reject",
                        "system.version", "system.pdk-version",
                        "artifact.apply",
                        "artifact.validate",
                        "artifact.get",
                        "artifact.list",
                        "artifact.delete",
                        "source.create",
                        "source.draft",
                        "source.list",
                        "source.get",
                        "source.reveal-config",
                        "source.schema",
                        "source.discover-schema",
                        "source.update",
                        "source.delete",
                        "sample-source.list",
                        "sample-source.install",
                        "state-store.connect", "state-store.connection-uri",
                        "connection.test",
                        "connection.test-result",
                        "connection.discover-schema",
                        "connection.schema",
                        "connector.register",
                        "connector.list",
                        "connector.get",
                        "connector.icon",
                        "connector-center.list", "connector-center.refresh", "connector-center.download",
                        "connector-center.operation", "connector-center.upload",
                        "data-browser.collections",
                        "data-browser.find",
                        "data-browser.stats",
                        "cluster.members",
                        "cluster.context",
                        "pipeline.list",
                        "pipeline.catalog",
                        "pipeline.delete",
                        "view.list", "view.health",
                        "pipeline.get",
                        "pipeline.layout.get",
                        "pipeline.layout.update",
                        "pipeline.request-join-target", "pipeline.submit-join-receipt",
                        "pipeline.id-availability",
                        "pipeline.create",
                        "pipeline.update",
                        "pipeline-draft.list",
                        "pipeline-draft.get",
                        "pipeline-draft.create",
                        "pipeline-draft.replace",
                        "pipeline-draft.delete",
                        "pipeline-draft.preview", "pipeline-draft.node-models",
                        "pipeline.preview",
                        "pipeline-draft.publish",
                        "pipeline-draft.rebase",
                        "pipeline.start",
                        "pipeline.start-checks",
                        "pipeline.stop",
                        "pipeline.pause",
                        "pipeline.resume",
                        "pipeline.status",
                        "pipeline.run-progress",
                        "pipeline.metrics",
                        "pipeline.snapshot",
                        "pipeline.logs",
                        "pipeline.log-level",
                        "pipeline.metrics.history",
                        "pipeline.explain",
                        "pipeline.position",
                        "pipeline.set-position",
                        "pipeline.derived-schema",
                        "pipeline.accept-derived-schema",
                        "pipeline.aggregate-check",
                        "pipeline.aggregate-repair",
                        "auth.current-user",
                        "user.create",
                        "user.passwd",
                        "user.list",
                        "token.create",
                        "token.revoke",
                        "token.list");
    }

    @Test
    void scopesMatchTheOperationInventory() {
        assertThat(registry.resolve("artifact.apply").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("storage.setup.activate").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("artifact.validate").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("pipeline.preview").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("artifact.get").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("artifact.list").scope()).isEqualTo(Scope.READ);
        // artifact.delete removes a stored resource for good, so it is the most consequential write in
        // the domain rather than a lesser one; nothing about it is read-only.
        assertThat(registry.resolve("artifact.delete").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("source.create").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("source.draft").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("source.list").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("source.get").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("source.reveal-config").scope()).isEqualTo(Scope.ADMIN);
        assertThat(registry.resolve("source.schema").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("source.discover-schema").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("source.update").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("source.delete").scope()).isEqualTo(Scope.WRITE);
        // connection.test persists its result for later query, so it is a state-mutating write.
        assertThat(registry.resolve("connection.test").scope()).isEqualTo(Scope.WRITE);
        // connection.test-result reads back the latest persisted result; it mutates nothing, so it is read.
        assertThat(registry.resolve("connection.test-result").scope()).isEqualTo(Scope.READ);
        // connection.discover-schema persists the discovered source model for later query, so it is a
        // state-mutating write.
        assertThat(registry.resolve("connection.discover-schema").scope()).isEqualTo(Scope.WRITE);
        // connection.schema reads back the latest persisted source model; it mutates nothing, so it is read.
        assertThat(registry.resolve("connection.schema").scope()).isEqualTo(Scope.READ);
        // connector.register ingests a connector artifact into the distribution store, so it is a
        // state-mutating write.
        assertThat(registry.resolve("connector.register").scope()).isEqualTo(Scope.WRITE);
        // connector.list reads registered authoring candidates from the online catalog view; it mutates
        // nothing, so it is read.
        assertThat(registry.resolve("connector.list").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("connector.get").scope()).isEqualTo(Scope.READ);
        assertThat(registry.resolve("connector.icon").scope()).isEqualTo(Scope.READ);
        for (String id : List.of("connector-center.list", "connector-center.operation")) {
            assertThat(registry.resolve(id).scope()).isEqualTo(Scope.READ);
            assertThat(registry.resolve(id).audited()).isFalse();
        }
        for (String id : List.of("connector-center.refresh", "connector-center.download", "connector-center.upload")) {
            assertThat(registry.resolve(id).scope()).isEqualTo(Scope.ADMIN);
            assertThat(registry.resolve(id).audited()).isTrue();
        }
        for (Operation operation : registry.all()) {
            Scope cloudScope = switch (operation.id()) {
                case "connector-center.refresh", "connector-center.download" -> Scope.WRITE;
                default -> operation.scope();
            };
            assertThat(ControlOperations.requiredScope(operation, CredentialType.CLOUD_SESSION))
                    .as(operation.id()).isEqualTo(cloudScope);
            assertThat(ControlOperations.requiredScope(operation, CredentialType.HUMAN_JWT))
                    .as(operation.id()).isEqualTo(operation.scope());
            assertThat(ControlOperations.requiredScope(operation, CredentialType.MACHINE_TOKEN))
                    .as(operation.id()).isEqualTo(operation.scope());
        }
        // the three data-browser verbs look at what a declared source's own database holds. They read
        // through to the connector and persist nothing at all — not even the result, unlike the two
        // connection probes — so they are read-scoped.
        for (String id : List.of("data-browser.collections", "data-browser.find", "data-browser.stats")) {
            assertThat(registry.resolve(id).scope()).as(id).isEqualTo(Scope.READ);
        }
        // cluster.members reads live topology; it is authenticated like every registry operation, but
        // needs no write or admin privilege.
        assertThat(registry.resolve("cluster.members").scope()).isEqualTo(Scope.READ);
        // The layout update replaces editor metadata, while the lifecycle verbs write desired state.
        for (String id : List.of(
                "pipeline.layout.update", "pipeline.create", "pipeline.update", "pipeline.delete", "pipeline.start", "pipeline.stop", "pipeline.pause", "pipeline.resume")) {
            assertThat(registry.resolve(id).scope()).as(id).isEqualTo(Scope.WRITE);
        }
        // The static Pipeline projection, layout read, and observation reads are all
        // read faces; read-scoped, unaudited.
        for (String id : List.of(
                "pipeline.list", "pipeline.catalog", "pipeline.get", "pipeline.layout.get", "pipeline.status", "pipeline.metrics",
                "pipeline.snapshot", "pipeline.logs", "pipeline.metrics.history", "pipeline.explain", "pipeline.run-progress",
                "pipeline.start-checks")) {
            assertThat(registry.resolve(id).scope()).as(id).isEqualTo(Scope.READ);
        }
        assertThat(registry.resolve("pipeline.log-level").scope()).isEqualTo(Scope.WRITE);
        for (String id : List.of("user.create", "user.passwd", "user.list", "token.create", "token.revoke", "token.list")) {
            assertThat(registry.resolve(id).scope()).as(id).isEqualTo(Scope.ADMIN);
        }
    }

    @Test
    void auditFlagMarksOnlyTheStateMutatingOperations() {
        for (String id :
                List.of(
                        "storage.setup.commit", "storage.setup.activate", "storage.recovery.plan", "storage.recovery.confirm", "configuration.export", "configuration.import.preflight", "configuration.import.commit",
                        "artifact.apply",
                        "artifact.delete",
                        "source.create",
                        "source.discover-schema",
                        "source.update",
                        "source.delete",
                        "source.reveal-config",
                        "connection.test",
                        "connection.discover-schema",
                        "connector.register",
                        "pipeline-draft.rebase",
                        "pipeline.start",
                        "pipeline.stop",
                        "pipeline.pause",
                        "pipeline.resume",
                        "pipeline.update",
                        "pipeline.delete",
                        "pipeline.create",
                        "pipeline.log-level",
                        "user.create",
                        "user.passwd",
                        "token.create",
                        "token.revoke")) {
            assertThat(registry.resolve(id).audited()).as(id).isTrue();
        }
        for (String id : List.of(
                "storage.status", "storage.test", "storage.setup.status", "storage.recovery.status",
                        "configuration.import.status", "system.version",
                "artifact.get",
                "artifact.list",
                "artifact.validate",
                "pipeline.preview",
                "source.draft",
                "source.list",
                "source.get",
                "source.schema",
                "connection.test-result",
                "connection.schema",
                "connector.list",
                "connector.get",
                "connector.icon",
                "data-browser.collections",
                "data-browser.find",
                "data-browser.stats",
                "cluster.members",
                "user.list",
                "token.list",
                "pipeline.list",
                "pipeline.catalog",
                "pipeline.get",
                "pipeline.layout.get",
                "pipeline.layout.update",
                "pipeline.status",
                "pipeline.metrics",
                "pipeline.snapshot",
                "pipeline.logs",
                "pipeline.metrics.history",
                "pipeline.explain",
                "pipeline.start-checks")) {
            assertThat(registry.resolve(id).audited()).as(id).isFalse();
        }
    }

    @Test
    void theRegistryOpensEveryUsableOperationOnCliAndKeepsTheRevealReservationClosed() {
        // Console-only operations stay out of CLI. The reveal reservation stays unpublished
        // until its dedicated authorizer exists.
        assertThat(registry.exposedOn(Frontend.CLI)).hasSize(90);
        assertThat(registry.all()).filteredOn(op -> !"source.reveal-config".equals(op.id())
                && !"state-store.connection-uri".equals(op.id())
                && !"system.pdk-version".equals(op.id())
                && !"cluster.context".equals(op.id()) && !"pipeline.delete".equals(op.id())
                && !"pipeline.request-join-target".equals(op.id()) && !"pipeline.submit-join-receipt".equals(op.id())
                && !"pipeline.id-availability".equals(op.id())
                && !"pipeline.run-progress".equals(op.id()) && !"view.health".equals(op.id())
                && !"ai-provider.select".equals(op.id()) && !"source.discover-schema".equals(op.id())
                && !op.id().startsWith("ai-conversation.")
                && !op.id().startsWith("retry-settings.")
                && !op.id().startsWith("validation.") && !op.id().startsWith("alert.")
                && !op.id().startsWith("connector-center.")).allSatisfy(op ->

                assertThat(op.exposure()).as(op.id()).containsEntry(Frontend.CLI, Maturity.CURRENT));
        assertThat(registry.all()).filteredOn(op -> op.id().startsWith("ai-conversation.")).hasSize(9).allSatisfy(op -> {
            assertThat(op.exposure()).as(op.id()).containsExactlyEntriesOf(Map.of(Frontend.REST, Maturity.CURRENT));
            boolean read = op.id().equals("ai-conversation.read");
            assertThat(op.scope()).as(op.id()).isEqualTo(read ? Scope.READ : Scope.WRITE);
            assertThat(op.audited()).as(op.id()).isEqualTo(!read && !op.id().equals("ai-conversation.review"));
        });
        assertThat(registry.all()).filteredOn(op -> op.id().startsWith("alert.")).hasSize(15).allSatisfy(op ->
                assertThat(op.exposure()).containsOnlyKeys(Frontend.REST));
        assertThat(registry.resolve("source.reveal-config").exposure()).isEmpty();
        assertThat(registry.resolve("cluster.context").exposure())
                .containsEntry(Frontend.REST, Maturity.CURRENT).doesNotContainKey(Frontend.CLI);
        assertThat(registry.resolve("ai-provider.select").exposure())
                .containsEntry(Frontend.REST, Maturity.CURRENT).containsOnlyKeys(Frontend.REST);
        for (var id : List.of("pipeline.request-join-target", "pipeline.submit-join-receipt")) {
            var operation = registry.resolve(id);
            assertThat(operation.scope()).isEqualTo(registry.resolve("pipeline.start").scope());
            assertThat(operation.audited()).isTrue();
            assertThat(operation.exposure()).containsOnlyKeys(Frontend.REST);
        }
        var availability = registry.resolve("pipeline.id-availability");
        assertThat(availability.exposure()).containsExactlyEntriesOf(Map.of(Frontend.REST, Maturity.CURRENT));
        assertThat(availability.scope()).isEqualTo(Scope.WRITE);
        assertThat(availability.audited()).isFalse();
        assertThat(registry.resolve("retry-settings.get").scope()).isEqualTo(Scope.ADMIN);
        assertThat(registry.resolve("retry-settings.replace").scope()).isEqualTo(Scope.ADMIN);
        assertThat(registry.resolve("retry-settings.replace").audited()).isTrue();
    }

    @Test
    void everyOperationIsStagedAtTheOneShippedStageOnEveryFaceItIsOpenOn() {
        // One stage across every published face, not one per face. The reserved reveal operation has no
        // published face in this release; an empty exposure is the fail-closed state this test excludes.
        // A second non-empty stage in here is what makes a
        // face's surface depend on which ceiling it happened to name, which is the thing the ceilingless
        // exposedOn(Frontend) exists to remove — an entry left at another stage would put it back.
        assertThat(registry.all()).filteredOn(op -> !op.exposure().isEmpty()).allSatisfy(op ->
                assertThat(op.exposure().values()).as(op.id()).containsOnly(Maturity.CURRENT));
        assertThat(registry.all()).filteredOn(op -> op.exposure().isEmpty())
                .extracting(Operation::id).containsExactly("source.reveal-config");
    }

    @Test
    void mcpFaceIsTheOnlineAuthoringClosureAndRestCarriesWebDraftAuthoring() {
        // The read face joins on the same terms as everything else here — a mark on the registry entry.
        // The three are read-scoped, so a caller holding no write capability still gets all three.
        // pause / resume are here for the stop's sake: with only the clearing verb open, the answer it
        // demands is a question with one available answer, and the caller on this face is a model.
        assertThat(registry.exposedOn(Frontend.MCP))
                .extracting(Operation::id)
                .containsExactlyInAnyOrder(
                        "storage.status", "storage.test", "storage.setup.commit", "storage.setup.status", "storage.setup.activate", "storage.recovery.plan", "storage.recovery.confirm", "storage.recovery.status",
                        "configuration.export", "configuration.import.preflight", "configuration.import.commit", "configuration.import.status", "system.version",
                        "connector.list", "connector.get",
                        "source.create", "source.draft", "source.list", "source.get", "source.schema", "source.discover-schema", "source.update", "source.delete",
                        "connection.test", "connection.test-result",
                        "connection.discover-schema", "connection.schema",
                        "artifact.validate", "artifact.apply", "artifact.delete", "artifact.get",
                        "pipeline.list", "pipeline.delete", "pipeline-draft.delete", "pipeline.preview", "pipeline.start", "pipeline.stop", "pipeline.pause", "pipeline.resume",
                        // read-scoped, so a caller with no write capability sees why a start would stop
                        "pipeline.start-checks",
                        "pipeline.status",
                        "pipeline.metrics", "pipeline.snapshot", "pipeline.logs",
                        "pipeline.metrics.history", "pipeline.explain",
                        // Neither half of the resume-point pair is here: where to resume from turns on
                        // the source's retention window, which nothing on this face can see.
                        "data-browser.collections", "data-browser.find", "data-browser.stats");
        assertThat(registry.exposedOn(Frontend.REST, Maturity.GA))
                .extracting(Operation::id)
                .containsExactlyInAnyOrder(
                        "system.pdk-version",
                        "connector-center.list", "connector-center.refresh", "connector-center.download",
                        "connector-center.operation", "connector-center.upload",
                        "validation.evaluate", "validation.save", "validation.list", "validation.get", "validation.close", "validation.schedule-preview",
                        "validation.start", "validation.progress", "validation.stop", "validation.history",
                        "validation.report", "validation.roots", "validation.root", "validation.schedule-disable",
                        "alert.rule-preview", "alert.route-preview", "alert.catalog", "alert.resources", "alert.center", "alert.detail", "alert.deliveries", "alert.health", "alert.configuration.list", "alert.configuration.save", "alert.configuration.retire", "alert.preview", "alert.test", "alert.test-result", "alert.retry",
                        "ai-provider.get", "ai-provider.replace", "ai-provider.select", "ai-provider.delete", "ai-provider.check", "ai-provider.models",
                        "retry-settings.get", "retry-settings.replace",
                        "pipeline-draft.assistant", "pipeline-draft.assistant-validate",
                        "ai-conversation.read", "ai-conversation.create", "ai-conversation.rename", "ai-conversation.delete",
                        "ai-conversation.submit", "ai-conversation.retry", "ai-conversation.stop",
                        "ai-conversation.review", "ai-conversation.reject",
                        "sample-source.list", "sample-source.install", "source.discover-schema", "state-store.connect", "state-store.connection-uri",
                        "storage.status", "storage.test", "storage.setup.commit", "storage.setup.status", "storage.setup.activate", "storage.recovery.plan", "storage.recovery.confirm", "storage.recovery.status",
                        "configuration.export", "configuration.import.preflight", "configuration.import.commit", "configuration.import.status",
                        "cluster.context", "view.list", "view.health",
                        "pipeline-draft.list", "pipeline-draft.get", "pipeline-draft.create",
                        "pipeline-draft.replace", "pipeline-draft.delete", "pipeline-draft.preview", "pipeline-draft.node-models",
                        "pipeline.preview",
                        "pipeline-draft.publish", "pipeline-draft.rebase", "pipeline.catalog", "pipeline.delete",
                        "pipeline.request-join-target", "pipeline.submit-join-receipt",
                        "pipeline.id-availability", "pipeline.run-progress");
    }

    /**
     * The precondition a removal demands has to be obtainable on the same face that offers the removal.
     * artifact.delete requires a content hash, and a remote model cannot compute SHA-256 for itself, so
     * its only route to one is reading the artifact here. Pinning the implication — "delete requires the
     * hash" therefore "get is exposed on this face" — is what stops the two from drifting apart: the
     * removal shipped on MCP while the read stayed CLI-only, which left the verb callable in principle
     * and unusable in fact for every kind whose structured read does not carry a hash of its own.
     */
    @Test
    void theMcpFaceCarriesAReadForThePreconditionItsRemovalDemands() {
        Map<String, Object> deleteRequest =
                ControlApiSchema.resolve(registry.resolve("artifact.delete").schema().params());
        List<?> required = (List<?>) deleteRequest.get("required");
        assertThat(required.stream().map(String::valueOf).toList()).contains("expectedContentHash");

        Operation get = registry.resolve("artifact.get");
        // The stage is the one the build ships at, not a stage this assertion names: what it pins is
        // that the read is on the face at all.
        assertThat(get.exposure()).containsEntry(Frontend.MCP, Maturity.CURRENT);
        assertThat(get.scope())
                .as("the read that supplies a precondition must not itself need write access")
                .isEqualTo(Scope.READ);
        assertThat(get.audited())
                .as("a read leaves no audit record")
                .isFalse();
    }

    /**
     * artifact.delete is the first operation on the MCP face that destroys a named resource, so its
     * exposure is pinned on its own rather than left to the set assertion above: a remote model may reach
     * it only in a session that was explicitly started with write access, which is what the WRITE scope
     * buys — the sidecar filters by scope, so a delete silently re-scoped to READ would become callable
     * in every read-only session.
     */
    @Test
    void theDestructiveArtifactVerbIsWriteScopedOnTheMcpFace() {
        for (String id : List.of("artifact.delete", "source.delete", "pipeline.delete", "pipeline-draft.delete")) {
            Operation delete = registry.resolve(id);
            assertThat(delete.exposure()).as(id).containsEntry(Frontend.MCP, Maturity.CURRENT);
            assertThat(delete.scope())
                    .as("a READ-scoped delete would be exposed in read-only MCP sessions: " + id)
                    .isEqualTo(Scope.WRITE);
            assertThat(delete.audited()).as(id).isTrue();
            assertThat(delete.schema()).as("an MCP operation must carry a schema ref: " + id).isNotNull();
            assertThat(delete.description()).as("an MCP tool must carry a description: " + id).isNotBlank();
        }
    }
    @Test
    void directFullValidationKeepsItsWriteAuditAndReadOnlyQueryBoundaries() {
        for (String id : List.of("validation.save", "validation.close", "validation.start", "validation.stop", "validation.schedule-disable")) {
            assertThat(registry.resolve(id).scope()).as(id).isEqualTo(Scope.WRITE);
            assertThat(registry.resolve(id).audited()).as(id).isTrue();
        }
        assertThat(registry.resolve("validation.evaluate").scope()).isEqualTo(Scope.WRITE);
        assertThat(registry.resolve("validation.evaluate").audited()).isFalse();
        for (String id : List.of("view.health", "validation.list", "validation.get", "validation.schedule-preview", "validation.progress", "validation.history",
                "validation.report", "validation.roots", "validation.root")) {
            assertThat(registry.resolve(id).scope()).as(id).isEqualTo(Scope.READ);
            assertThat(registry.resolve(id).audited()).as(id).isFalse();
        }
        for (String id : List.of("view.health", "validation.evaluate", "validation.save", "validation.list", "validation.get", "validation.close", "validation.schedule-preview",
                "validation.start", "validation.progress", "validation.stop", "validation.history", "validation.report",
                "validation.roots", "validation.root", "validation.schedule-disable")) {
            assertThat(registry.resolve(id).exposure()).as(id).containsEntry(Frontend.REST, Maturity.CURRENT)
                    .doesNotContainKey(Frontend.CLI).doesNotContainKey(Frontend.MCP);
        }
    }

}
