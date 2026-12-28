package io.tapstate.control.core;

import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelineDraftServiceTest {

    private static final Instant NOW = Instant.parse("2026-09-24T00:00:00Z");
    private final MemoryDraftStore store = new MemoryDraftStore();
    private final PipelineDraftService service = new PipelineDraftService(store,
            new PipelineDraftCompiler(), new CanonicalWriter(), Clock.fixed(NOW, ZoneOffset.UTC), null, null);

    @Test
    void exactOccupancyDoesNotReadDefinitionsAndLookupFailuresCannotBecomeAvailable() {
        var exactStore = new MemoryDraftStore() {
            private int observations;

            @Override public Optional<Boolean> idOccupied(String id) {
                assertThat(id).isEqualTo("orders");
                return switch (++observations) {
                    case 1 -> Optional.of(false);
                    case 2 -> Optional.of(true);
                    default -> throw new IllegalStateException("primary unavailable");
                };
            }

            @Override public Optional<PipelineDraft> get(String id) {
                throw new AssertionError("availability must not read the draft body");
            }
        };
        var service = new PipelineDraftService(exactStore);
        assertThat(service.idAvailable("orders")).isTrue();
        assertThat(service.idAvailable("orders")).isFalse();
        assertThatThrownBy(() -> service.idAvailable("orders")).hasMessage("primary unavailable");
    }

    @Test
    void findSummaryDelegatesToMetadataProjectionWithoutReadingFullBody() {
        var summary = new io.tapstate.spi.store.PipelineDraftSummary(
                "orders", PipelineDraft.Mode.DAG, "Orders", null, 3, null, null, null, NOW, NOW, "alice");
        var summaryStore = new MemoryDraftStore() {
            @Override public Optional<io.tapstate.spi.store.PipelineDraftSummary> findSummary(String id) {
                return "orders".equals(id) ? Optional.of(summary) : Optional.empty();
            }

            @Override public Optional<PipelineDraft> get(String id) {
                throw new AssertionError("summary lookup must not read the full draft body");
            }
        };
        var summaryService = new PipelineDraftService(summaryStore);
        assertThat(summaryService.findSummary("orders")).contains(summary);
        assertThat(summaryService.findSummary("missing")).isEmpty();
    }

    @Test
    void validatesCanonicalIdsAndNeverAssumesAnUnwiredPortableStoreIsFree() {
        for (String id : new String[]{null, "   ", "a.b", "a\nb"}) {
            assertThatThrownBy(() -> service.idAvailable(id))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        }
        assertThatThrownBy(() -> service.idAvailable("valid id")).hasMessage("artifact store is not configured");
    }

    @Test
    void createAssignsInitialRevisionAndServerOwnedMetadata() {
        PipelineDraft submitted = draft(9, "client", null, 8L, "forged-published",
                Instant.EPOCH, Instant.EPOCH);

        assertThat(service.create("alice", submitted)).isEqualTo(PipelineDraftMutation.CREATED);

        PipelineDraft saved = store.get("orders").orElseThrow();
        assertThat(saved.revision()).isEqualTo(1);
        assertThat(saved.baseArtifactHash()).isNull();
        assertThat(saved.publishedDraftRevision()).isNull();
        assertThat(saved.publishedArtifactHash()).isNull();
        assertThat(saved.createdAt()).isEqualTo(NOW);
        assertThat(saved.updatedAt()).isEqualTo(NOW);
        assertThat(saved.updatedBy()).isEqualTo("alice");
    }

    @Test
    void rebaseRequiresTheCurrentArtifactHashAndAdvancesTheDraftRevision() {
        store.seed(draft(5, "alice", "old-hash", 4L, "published-hash", NOW, NOW));

        assertThat(service.rebase("bob", "orders", 5, "new-hash"))
                .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
        assertThat(service.rebase("bob", "orders", 5, null)).isEqualTo(PipelineDraftMutation.REPLACED);

        PipelineDraft rebased = store.get("orders").orElseThrow();
        assertThat(rebased.revision()).isEqualTo(6);
        assertThat(rebased.baseArtifactHash()).isNull();
        assertThat(rebased.publishedDraftRevision()).isEqualTo(4L);
        assertThat(rebased.publishedArtifactHash()).isEqualTo("published-hash");
        assertThat(rebased.updatedBy()).isEqualTo("bob");
    }

    @Test
    void createRejectsAnUnverifiedClientArtifactHash() {
        assertThat(service.create(draft(1, "alice", "unverified", null, null, NOW, NOW)))
                .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
        assertThat(store.get("orders")).isEmpty();
    }

    @Test
    void savePreservesPublicationBaseAndCreationMetadata() {
        store.seed(draft(5, "original", "server-base", 4L, "server-published",
                Instant.parse("2026-09-20T00:00:00Z"), Instant.parse("2026-09-23T00:00:00Z")));
        PipelineDraft replacement = draft(88, "client", "forged-base", 77L, "forged-published",
                Instant.EPOCH, Instant.EPOCH);

        assertThat(service.save("bob", "orders", 5, replacement)).isEqualTo(PipelineDraftMutation.REPLACED);

        PipelineDraft saved = store.get("orders").orElseThrow();
        assertThat(saved.revision()).isEqualTo(6);
        assertThat(saved.baseArtifactHash()).isEqualTo("server-base");
        assertThat(saved.publishedDraftRevision()).isEqualTo(4L);
        assertThat(saved.publishedArtifactHash()).isEqualTo("server-published");
        assertThat(saved.createdAt()).isEqualTo(Instant.parse("2026-09-20T00:00:00Z"));
        assertThat(saved.updatedAt()).isEqualTo(NOW);
        assertThat(saved.updatedBy()).isEqualTo("bob");
    }

    @Test
    void findAndListExposeTheDraftStoreReadModel() {
        PipelineDraft saved = draft(2, "alice", null, null, null, NOW, NOW);
        store.seed(saved);

        assertThat(service.find("orders")).contains(saved);
        assertThat(service.find("missing")).isEmpty();
        assertThat(service.list()).containsExactly(saved);
    }

    @Test
    void saveReturnsNotFoundAndModeConflictWithoutReplacingTheDraft() {
        PipelineDraft current = draft(1, "alice", null, null, null, NOW, NOW);
        store.seed(current);
        PipelineDraft dag = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.DAG,
                "Orders", "", new PipelineDraft.Graph(List.of(), List.of(),
                        new PipelineDraft.Viewport(0, 0, 1)), null,
                null, null, null, NOW, NOW, "bob");

        assertThat(service.save("orders", 1, current)).isEqualTo(PipelineDraftMutation.REPLACED);
        assertThat(service.save("missing", 1, current)).isEqualTo(PipelineDraftMutation.NOT_FOUND);
        store.seed(current);
        assertThat(service.save("orders", 1, dag)).isEqualTo(PipelineDraftMutation.MODE_CONFLICT);
        assertThat(store.get("orders")).contains(current);
    }

    @Test
    void discardUsesExpectedRevisionAndRemovesOnlyTheMatchingDraft() {
        store.seed(draft(3, "alice", null, null, null, NOW, NOW));

        assertThat(service.discard("alice", "orders", 2)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        assertThat(service.find("orders")).isPresent();
        assertThat(service.discard("alice", "orders", 3)).isEqualTo(PipelineDraftMutation.DELETED);
        assertThat(service.find("orders")).isEmpty();
        assertThat(service.discard("alice", "orders", 3)).isEqualTo(PipelineDraftMutation.NOT_FOUND);
    }

    @Test
    void recreatedDraftDoesNotReuseRevisionAndRejectsRequestsFromItsPreviousIncarnation() {
        PipelineDraft initial = draft(1, "alice", null, null, null, NOW, NOW);
        assertThat(service.create(initial)).isEqualTo(PipelineDraftMutation.CREATED);
        assertThat(service.discard("alice", "orders", 1)).isEqualTo(PipelineDraftMutation.DELETED);

        assertThat(service.create(initial)).isEqualTo(PipelineDraftMutation.CREATED);
        PipelineDraft recreated = service.find("orders").orElseThrow();
        assertThat(recreated.revision()).isEqualTo(2);
        assertThat(service.save("alice", "orders", 1, initial)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        assertThat(service.publish("orders", 1, null, "alice").mutation())
                .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        assertThat(service.find("orders")).contains(recreated);
    }

    @Test
    void previewCompilesOnlyTheRequestedRevision() {
        PipelineDraft complete = draft(4, "alice", null, null, null, NOW, NOW);
        store.seed(complete);

        PipelineResource preview = service.preview("orders", 4);

        assertThat(preview.id()).isEqualTo("orders");
        assertThat(((io.tapstate.core.model.ServeBlock.Inline) preview.serve()).sync().getFirst().id())
                .isEqualTo("atlas_orders");
        assertThatThrownBy(() -> service.preview("missing", 1))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        assertThatThrownBy(() -> service.preview("orders", 3))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }

    @Test
    void previewCandidateCompilesTransientEditsWithoutSavingAndRejectsMissingOrDifferentModeDrafts() {
        PipelineDraft current = draft(4, "alice", "base-hash", 3L, "published-hash", NOW, NOW);
        store.seed(current);
        PipelineDraft candidate = new PipelineDraft("orders", 1, 99, PipelineDraft.Mode.WIZARD,
                "Edited orders", "unsaved description", null,
                new PipelineDraft.Wizard(new PipelineDraft.Root("root", "crm", "orders", List.of(), List.of()),
                        List.of(), List.of(), new PipelineDraft.Output("atlas",
                                Map.of("sourceId", "atlas", "table", "orders"))),
                "forged-base", 88L, "forged-published", Instant.EPOCH, Instant.EPOCH, "editor");

        PipelineResource preview = service.previewCandidate("orders", candidate);

        assertThat(preview.id()).isEqualTo("orders");
        assertThat(store.get("orders")).contains(current);
        assertThatThrownBy(() -> service.previewCandidate("missing", candidate))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        PipelineDraft dagCandidate = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.DAG,
                "Orders", "", new PipelineDraft.Graph(List.of(), List.of(),
                        new PipelineDraft.Viewport(0, 0, 1)), null,
                null, null, null, NOW, NOW, "alice");
        assertThatThrownBy(() -> service.previewCandidate("orders", dagCandidate))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }

    @Test
    void rejectsNewPaddedWizardMarkersOnCreateSaveAndCandidatePreview() {
        List<PipelineDraft> padded = List.of(draftWithMapMarker("\u00A0is_deleted"), draftWithMapMarker("is_deleted "));
        for (PipelineDraft draft : padded) {
            assertThatThrownBy(() -> service.create(draft)).hasMessageContaining("softDelete");
        }

        PipelineDraft current = draftWithMapMarker("is_deleted");
        store.seed(current);
        for (PipelineDraft draft : padded) {
            assertThatThrownBy(() -> service.save("orders", 1, draft)).hasMessageContaining("softDelete");
            assertThatThrownBy(() -> service.previewCandidate("orders", draft)).hasMessageContaining("softDelete");
        }
        assertThat(store.get("orders")).contains(current);
    }

    @Test
    void retainsAnExistingPaddedWizardMarkerWhenTheDraftIsEdited() {
        PipelineDraft existing = draftWithMapMarker(" is_deleted ");
        store.seed(existing);

        assertThat(service.save("orders", 1, existing)).isEqualTo(PipelineDraftMutation.REPLACED);
        assertThat(store.get("orders").orElseThrow().wizard().transforms().getFirst().softDelete())
                .isEqualTo(" is_deleted ");
        assertThat(new CanonicalWriter().write(service.previewCandidate("orders", existing)))
                .contains("soft_delete: \" is_deleted \"");
    }

    private static PipelineDraft draftWithMapMarker(String marker) {
        PipelineDraft template = draft(1, "alice", null, null, null, NOW, NOW);
        PipelineDraft.Wizard wizard = new PipelineDraft.Wizard(template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("mark-deleted", "map", Map.of(), marker)),
                template.wizard().output());
        return new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", "", null, wizard,
                null, null, null, NOW, NOW, "alice");
    }

    @Test
    void previewCandidateValidatesCanonicalDslExpressionsAndPreservesTheCodedCause() {
        PipelineDraft current = draft(4, "alice", null, null, null, NOW, NOW);
        store.seed(current);
        PipelineDraft candidate = new PipelineDraft("orders", 1, 99, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(current.wizard().root(), List.of(),
                        List.of(new PipelineDraft.Transform("assistant-filter", "filter",
                                Map.of("expr", "afterr.region == 'US'"))), current.wizard().output()),
                null, null, null, NOW, NOW, "alice");

        assertThatThrownBy(() -> service.previewCandidate("orders", candidate))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
                    assertThat(failure.getCause()).isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class,
                            diagnostic -> {
                                assertThat(diagnostic.code().code()).isEqualTo("TS0010010");
                                assertThat(diagnostic.path()).isEqualTo("transforms[0].expr");
                            });
                });
        assertThat(store.get("orders")).contains(current);
    }

    @Test
    void unmatchedAssemblyInputsKeepSafeTypedCausesAndNeverPublish() {
        for (boolean retained : List.of(true, false)) for (String type : List.of("nest", "join")) {
            var body = type.equals("nest")
                    ? Map.<String, Object>of("from", Map.of("o", "mysql.private_orders"),
                            "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                    : Map.<String, Object>of("from", Map.of("o", "mysql.private_orders", "c", "crm.customers"),
                            "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("input", "source", "mysql", "/old_.*/", Map.of(), Map.of()),
                    new PipelineDraft.Node("dimension", "source", "crm", "customers", Map.of(), Map.of()),
                    new PipelineDraft.Node("assembled", type, null, null, body, Map.of()),
                    new PipelineDraft.Node("output", "target", "warehouse", "live_private_orders",
                            retained ? Map.of("rename", Map.of("prefix", "live_"),
                                    "matchFieldsByTable", Map.of("live_private_orders", List.of("id")))
                                    : Map.of("rename", Map.of("prefix", "live_")) ,
                            retained ? Map.of("retainedTableNames", List.of(Map.of("sourceTable", "private_orders", "targetTable", "live_private_orders"))) : Map.of())),
                    List.of(new PipelineDraft.Edge("i-a", "input", "assembled"),
                            new PipelineDraft.Edge("d-a", "dimension", "assembled"),
                            new PipelineDraft.Edge("a-o", "assembled", "output")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.DAG, "Orders", "", graph, null,
                    null, null, null, NOW, NOW, "alice");
            store.seed(draft);
            for (Runnable operation : List.<Runnable>of(() -> service.preview("orders", 3),
                    () -> service.previewCandidate("orders", draft), () -> service.publish("orders", 3, null, "alice"))) {
                assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(PipelineDraftError.INVALID);
                    assertThat(error.args()).containsEntry("reason", "transforms.from does not resolve to a declared assembly input");
                    assertThat(error.getMessage()).doesNotContain("private_", "Literal", "invalid target rename");
                    assertThat(error.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                        assertThat(cause.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                        assertThat(cause.args()).containsOnlyKeys("reason");
                        assertThat(cause.getMessage()).doesNotContain("private_", "Literal");
                    });
                });
                assertThat(store.get("orders")).contains(draft);
                assertThat(store.lastPublication).isNull();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"[private-value", "customers"})
    void storedSourceRegexCannotBecomeEmptyDiscoveryBeforeRetainedKeyValidation(String selector) {
        var source = new io.tapstate.core.model.SourceResource("src", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.regex(selector)), null, null);
        var target = new io.tapstate.core.model.SourceResource("warehouse", null, "mongodb", Map.of("uri", "u"), null, null, null, null);
        var resources = new LinkedHashMap<String, Resource>(Map.of(source.id(), source, target.id(), target));
        var artifactWrites = new java.util.concurrent.atomic.AtomicInteger();
        var artifacts = new io.tapstate.spi.store.ArtifactStore() {
            @Override public void saveAll(List<Resource> values) { artifactWrites.incrementAndGet(); }
            @Override public Optional<Resource> get(String id) { return Optional.ofNullable(resources.get(id)); }
            @Override public List<Resource> list() { return List.copyOf(resources.values()); }
        };
        var discovered = new io.tapstate.spi.store.DiscoveredSourceModel("src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "int", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("external_no", "int", io.tapstate.core.common.TapstateType.INT64)), List.of("id"), List.of()))));
        var schemas = new io.tapstate.spi.store.SchemaStore() {
            @Override public void save(io.tapstate.spi.store.DiscoveredSourceModel model) { throw new AssertionError("read-only schema fixture"); }
            @Override public Optional<io.tapstate.spi.store.DiscoveredSourceModel> get(String id) { return "src".equals(id) ? Optional.of(discovered) : Optional.empty(); }
        };
        var auditWrites = new java.util.concurrent.atomic.AtomicInteger();
        var audit = new AuditGate(record -> auditWrites.incrementAndGet(), Clock.fixed(NOW, ZoneOffset.UTC));
        var apply = new ApplyService(io.tapstate.core.catalog.TapstateCatalog::load, artifacts, audit, schemas,
                PlanAdvisories.none(), SchemaDerivation.none());
        var checked = new PipelineDraftService(store, audit, apply);
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("input", "source", "src", "/orders/", Map.of(), Map.of("sourceSrs", true)),
                new PipelineDraft.Node("output", "target", "warehouse", "live_orders", Map.of("rename", Map.of("prefix", "live_"),
                        "matchFieldsByTable", Map.of("live_orders", List.of("external_no"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_orders"))))),
                List.of(new PipelineDraft.Edge("i-o", "input", "output")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.DAG, "Orders", "", graph, null,
                null, null, null, NOW, NOW, "alice");
        store.seed(draft);
        if (selector.startsWith("[")) {
            int operationIndex = 0;
            for (Runnable operation : List.<Runnable>of(() -> checked.preview("orders", 3),
                    () -> checked.previewCandidate("orders", draft), () -> checked.publish("orders", 3, null, "alice"))) {
                boolean preview = operationIndex++ < 2;
                assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    TapstateException diagnostic = failure;
                    if (preview) {
                        assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
                        assertThat(failure.args()).containsEntry("reason", ControlError.MALFORMED_REQUEST.code()
                                + ": source.tables contains an invalid regex");
                        assertThat(failure.getMessage()).doesNotContain("private-value", "Unclosed");
                        assertThat(failure.getCause()).isInstanceOf(TapstateException.class);
                        diagnostic = (TapstateException) failure.getCause();
                    }
                    assertThat(diagnostic.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(diagnostic.args()).containsExactlyEntriesOf(Map.of("reason", "source.tables contains an invalid regex"));
                    assertThat(diagnostic.getMessage()).doesNotContain("private-value", "Unclosed");
                    assertThat(diagnostic.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
                });
                assertThat(store.get("orders")).contains(draft);
                assertThat(store.lastPublication).isNull();
                assertThat(artifactWrites).hasValue(0);
                assertThat(auditWrites).hasValue(preview ? 0 : 1);
                assertThat(artifacts.get("orders")).isEmpty();
            }
        } else {
            for (var preview : List.of(checked.preview("orders", 3), checked.previewCandidate("orders", draft)))
                assertThat(((io.tapstate.core.model.ServeBlock.Inline) preview.serve()).sync().getFirst().matchFieldsByTable()).isNullOrEmpty();
            assertThat(checked.publish("orders", 3, null, "alice").mutation()).isEqualTo(PipelineDraftMutation.PUBLISHED);
            assertThat(store.lastPublication).isNotNull();
            assertThat(artifactWrites).hasValue(0);
        }
    }

    @Test
    void malformedFromSelectorKeepsTheDraftAndTheCodedCauseWithoutPublishing() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("input", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("kept", "filter", null, null,
                        Map.of("from", "/[private-value/", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("output", "target", "warehouse", "live_orders", Map.of(
                        "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"))))),
                List.of(new PipelineDraft.Edge("i-f", "input", "kept"), new PipelineDraft.Edge("f-o", "kept", "output")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.DAG, "Orders", "", graph, null,
                null, null, null, NOW, NOW, "alice");
        store.seed(draft);
        for (Runnable operation : List.<Runnable>of(() -> service.preview("orders", 3),
                () -> service.previewCandidate("orders", draft), () -> service.publish("orders", 3, null, "alice"))) {
            assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
                assertThat(failure.args()).containsEntry("reason", "transforms.from contains an invalid regex");
                assertThat(failure.getMessage()).doesNotContain("private-", "Unclosed");
                assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                    assertThat(cause.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(cause.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
                });
            });
            assertThat(store.get("orders")).contains(draft);
            assertThat(store.lastPublication).isNull();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"nest,orders", "nest,mysql.orders", "join,orders", "join,mysql.orders"})
    void malformedAssemblySourceSelectorKeepsTheDraftAndTypedCause(String kind, String fact) {
        var body = kind.equals("nest") ? Map.<String, Object>of("from", Map.of("o", fact),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                : Map.<String, Object>of("from", Map.of("o", fact, "c", "crm.customers"), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("input", "source", "mysql", "/[private-value/", Map.of(), Map.of()),
                new PipelineDraft.Node("dimension", "source", "crm", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("assembled", kind, null, null, body, Map.of()),
                new PipelineDraft.Node("output", "target", "warehouse", "out", Map.of("rename", Map.of("prefix", "live_")), Map.of())),
                List.of(new PipelineDraft.Edge("a-o", "assembled", "output")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.DAG, "Orders", "", graph, null,
                null, null, null, NOW, NOW, "alice");
        store.seed(draft);
        for (Runnable operation : List.<Runnable>of(() -> service.preview("orders", 3),
                () -> service.previewCandidate("orders", draft), () -> service.publish("orders", 3, null, "alice"))) {
            assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
                assertThat(failure.args()).containsEntry("reason", "source.tables contains an invalid regex");
                assertThat(failure.getMessage()).doesNotContain("private-", "Unclosed");
                assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                    assertThat(cause.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(cause.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
                });
            });
            assertThat(store.get("orders")).contains(draft);
            assertThat(store.lastPublication).isNull();
        }
    }

    @Test
    void legacySingleJoinTargetSurvivesSavedCandidatePreviewAndPublication() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "/ord.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("output", "target", "warehouse", "legacy_summary", Map.of(), Map.of()),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-o", "joined", "output")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.DAG, "Orders", "", graph, null,
                null, null, null, NOW, NOW, "alice");
        store.seed(draft);
        for (var preview : List.of(service.preview("orders", 3), service.previewCandidate("orders", draft))) {
            var rename = ((io.tapstate.core.model.ServeBlock.Inline) preview.serve()).sync().getFirst().rename();
            assertThat(rename.map()).containsExactlyInAnyOrderEntriesOf(Map.of("orders", "legacy_summary", "right.orders", "legacy_summary"));
        }
        service.publish("orders", 3, null, "alice");
        var published = (PipelineResource) store.lastPublication.artifact();
        assertThat(((io.tapstate.core.model.ServeBlock.Inline) published.serve()).sync().getFirst().rename().map())
                .containsExactlyInAnyOrderEntriesOf(Map.of("orders", "legacy_summary", "right.orders", "legacy_summary"));
    }

    @Test
    void blankTargetDiagnosticRetainsOnlyTheSafeExpectationAndCodedCause() {
        var code = io.tapstate.core.dsl.DslError.ILLEGAL_VALUE;
        var cause = new TapstateException(code, Map.of("path", "serve.sync[0].rename",
                "value", "private_orders", "expected", "a non-blank target table name"), null);
        var failure = PipelineDraftService.invalidDefinition("orders", cause);
        assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
        assertThat(failure.getCause()).isSameAs(cause);
        assertThat(failure.args()).containsEntry("reason", code.code()
                + " at serve.sync[0].rename (expected a non-blank target table name)");
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(code.code(),
                Map.of("path", "serve.sync[0].rename", "expected", "private-text", "value", "private_orders"))))
                .isEqualTo(code.code() + " at serve.sync[0].rename");
    }

    @Test
    void malformedTargetRenameKeepsTheDraftAndTheCodedCauseWithoutPublishing() {
        var rules = Map.of("replace", Map.of("from", "", "to", "live_"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("input", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("output", "target", "warehouse", "orders",
                        Map.of("rename", rules), Map.of())),
                List.of(new PipelineDraft.Edge("copy", "input", "output")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.DAG, "Orders", "", graph, null,
                null, null, null, NOW, NOW, "alice");
        store.seed(draft);

        for (Runnable compile : List.<Runnable>of(
                () -> service.preview("orders", 3),
                () -> service.previewCandidate("orders", draft),
                () -> service.publish("orders", 3, null, "alice"))) {
            assertThatThrownBy(compile::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
                assertThat(failure.args()).containsEntry("id", "orders")
                        .containsEntry("reason", "invalid target rename: rename.replace.from must be non-empty");
                assertThat(failure.getCause()).isInstanceOf(IllegalArgumentException.class)
                        .cause().isInstanceOfSatisfying(TapstateException.class, cause -> {
                            assertThat(cause.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                            assertThat(cause.args()).containsEntry("reason", "rename.replace.from must be non-empty");
                        });
            });
            assertThat(store.lastPublication).isNull();
            assertThat(store.get("orders")).contains(draft);
        }
    }

    @Test
    void previewWrapsCompilerFailuresAsInvalidDrafts() {
        PipelineDraft incomplete = new PipelineDraft("orders", 1, 2, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(new PipelineDraft.Root("root", "crm", "orders", List.of(), List.of()),
                        List.of(), List.of(), null),
                null, null, null, NOW, NOW, "alice");
        store.seed(incomplete);

        assertThatThrownBy(() -> service.preview("orders", 2))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("wizard output is required for publication");
    }

    @Test
    void previewReportsMissingWizardUnionInputsWithTheExistingInvalidDraftCode() {
        PipelineDraft incompleteUnion = new PipelineDraft("orders", 1, 2, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(new PipelineDraft.Root("root", "crm", "orders", List.of(), List.of()),
                        List.of(), List.of(new PipelineDraft.Transform("merge", "union", Map.of())),
                        new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "orders"))),
                null, null, null, NOW, NOW, "alice");
        store.seed(incompleteUnion);

        assertThatThrownBy(() -> service.preview("orders", 2))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(PipelineDraftError.INVALID);
                    assertThat(error.args()).containsEntry("reason",
                            "wizard union requires at least one additional input");
                });
    }

    @Test
    void savesWhitespacePaddedUnionInputsButRejectsThemBeforePreviewOrPublication() {
        PipelineDraft template = draft(1, "alice", null, null, null, NOW, NOW);
        PipelineDraft.Transform union = new PipelineDraft.Transform("merge", "union",
                Map.of("from", List.of(" crm.extra")));
        PipelineDraft malformed = new PipelineDraft(template.pipelineId(), template.schemaVersion(),
                template.revision(), template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(template.wizard().root(), List.of(), List.of(union),
                        template.wizard().output()), null, null, null, NOW, NOW, "alice");

        assertThat(service.create("alice", malformed)).isEqualTo(PipelineDraftMutation.CREATED);
        assertThat(service.save("alice", "orders", 1, malformed)).isEqualTo(PipelineDraftMutation.REPLACED);
        PipelineDraft saved = store.get("orders").orElseThrow();
        assertThat(saved.wizard().transforms()).containsExactly(union);

        for (Runnable compile : List.<Runnable>of(
                () -> service.preview("orders", 2),
                () -> service.previewCandidate("orders", saved),
                () -> service.publish("orders", 2, null, "alice"))) {
            assertThatThrownBy(compile::run)
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(PipelineDraftError.INVALID);
                        assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of("id", "orders",
                                "reason", "wizard union input must be a source-qualified table reference"));
                    });
            assertThat(store.lastPublication).isNull();
            assertThat(store.get("orders")).contains(saved);
        }
    }

    @Test
    void publishReturnsTheArtifactOnlyAfterTheStorePublishesIt() {
        PipelineDraft complete = draft(6, "alice", null, null, null, NOW, NOW);
        store.seed(complete);

        PipelineDraftService.PublishResult published = service.publish("orders", 6, null, "alice");

        assertThat(published.mutation()).isEqualTo(PipelineDraftMutation.PUBLISHED);
        assertThat(published.published()).isTrue();
        assertThat(published.artifact()).isNotNull();
        assertThat(published.artifactHash()).hasSize(64);
        assertThat(store.lastPublication.pipelineId()).isEqualTo("orders");
        assertThat(service.publish("missing", 1, null, "alice").mutation()).isEqualTo(PipelineDraftMutation.NOT_FOUND);
        assertThat(service.publish("orders", 5, null, "alice").mutation())
                .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        assertThat(service.publish("orders", 6, "stale-hash", "alice").mutation())
                .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
    }

    @Test
    void publicationWithoutAModelProviderPreservesTheDraftWithItsExplicitSelection() {
        var template = draft(6, "alice", null, null, null, NOW, NOW);
        var output = new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "orders", "matchFields", List.of("order_no")));
        var candidate = new PipelineDraft("orders", 1, 6, PipelineDraft.Mode.WIZARD, "Orders", "", null,
                new PipelineDraft.Wizard(template.wizard().root(), List.of(), List.of(), output),
                null, null, null, NOW, NOW, "alice");
        store.seed(candidate);
        assertThatThrownBy(() -> service.publish("orders", 6, null, "alice"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(PipelineDraftError.INVALID));
        assertThat(store.lastPublication).isNull();
        assertThat(store.get("orders")).contains(candidate);
    }

    @Test
    void observesFirstPublicationStartsAndConfirmedResultsWithoutCountingUpdates() {
        var events = new ArrayList<String>();
        var publications = new MemoryDraftStore() {
            private boolean refuseWrite = true;

            @Override public PipelineDraftMutation publish(PipelineDraft.Publication publication) {
                events.add("write");
                if (refuseWrite) {
                    refuseWrite = false;
                    return PipelineDraftMutation.ARTIFACT_CONFLICT;
                }
                return super.publish(publication);
            }
        };
        publications.seed(draft(6, "alice", null, null, null, NOW, NOW));
        var observed = new PipelineDraftService(publications).onFirstPublicationAttempt(retry -> {
            events.add("start");
            return new PipelineDraftService.FirstPublicationAttempt() {
                @Override public void created(PipelineResource definition) {
                    events.add("created " + definition.id());
                }

                @Override public void failed(TapstateErrorCode code, Phase phase, PipelineResource definition) {
                    events.add(phase + " " + code.code());
                }
            };
        });

        assertThat(observed.publish("orders", 5, null, "alice").mutation()).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        assertThat(observed.publish("orders", 6, null, "alice").mutation()).isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
        var created = observed.publish("orders", 6, null, "alice");
        assertThat(created.mutation()).isEqualTo(PipelineDraftMutation.PUBLISHED);
        publications.seed(draft(7, "alice", created.artifactHash(), 6L, created.artifactHash(), NOW, NOW));
        assertThat(observed.publish("orders", 7, created.artifactHash(), "alice").mutation()).isEqualTo(PipelineDraftMutation.PUBLISHED);

        assertThat(events).containsExactly("start", "REQUEST_VALIDATION " + PipelineDraftError.REVISION_CONFLICT.code(),
                "start", "write", "ARTIFACT_WRITE " + PipelineDraftError.ARTIFACT_CONFLICT.code(),
                "start", "write", "created orders", "write");
    }

    @Test
    void reportsAConfirmedPublicationRollbackOnceAndPreservesTheOriginalFailure() {
        for (var refusal : List.of(
                new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null),
                new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", "orders"), null))) {
            var publications = new MemoryDraftStore() {
                @Override public Published publishWithGeneration(PipelineDraft.Publication publication) { throw refusal; }
            };
            publications.seed(draft(6, "alice", null, null, null, NOW, NOW));
            var events = new ArrayList<String>();
            var observed = new PipelineDraftService(publications).onFirstPublicationAttempt(retry -> {
                events.add("start");
                return new PipelineDraftService.FirstPublicationAttempt() {
                    @Override public void created(PipelineResource definition) { events.add("success"); }
                    @Override public void failed(TapstateErrorCode failure, Phase phase, PipelineResource definition) {
                        assertThat(failure).isSameAs(refusal.code());
                        assertThat(phase).isEqualTo(Phase.ARTIFACT_WRITE);
                        assertThat(definition.id()).isEqualTo("orders");
                        events.add("failed");
                    }
                };
            });

            assertThatThrownBy(() -> observed.publish("orders", 6, null, "alice")).isSameAs(refusal);
            assertThat(events).containsExactly("start", "failed");
        }
    }

    @Test
    void doesNotReportAnUncertainCommitAsAFailedCreation() {
        for (var uncertain : List.of(
                new TapstateException(IoError.PIPELINE_COMMIT_OUTCOME_UNKNOWN, Map.of("pipeline", "orders"), null),
                new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "unconfirmed transport"), null),
                new IllegalStateException("programmer failure fixture"))) {
            var publications = new MemoryDraftStore() {
                @Override public PipelineDraftMutation publish(PipelineDraft.Publication publication) {
                    throw uncertain;
                }
            };
            publications.seed(draft(6, "alice", null, null, null, NOW, NOW));
            var observed = new PipelineDraftService(publications).onFirstPublicationAttempt(retry -> new PipelineDraftService.FirstPublicationAttempt() {
                @Override public void created(PipelineResource definition) {
                    throw new AssertionError("unconfirmed creation sent a success event");
                }

                @Override public void failed(TapstateErrorCode code, Phase phase, PipelineResource definition) {
                    throw new AssertionError("unconfirmed creation sent a failure event");
                }
            });

            assertThatThrownBy(() -> observed.publish("orders", 6, null, "alice")).isSameAs(uncertain);
        }
    }

    @Test
    void previewsAndPublishesWizardJavaScriptAndUnwind() {
        PipelineDraft template = draft(6, "alice", null, null, null, NOW, NOW);
        PipelineDraft complete = new PipelineDraft(template.pipelineId(), template.schemaVersion(),
                template.revision(), template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(template.wizard().root(), List.of(), List.of(
                        new PipelineDraft.Transform("script", "js", Map.of("script",
                                "function process(record, ctx) { return record; }")),
                        new PipelineDraft.Transform("expand", "unwind", Map.of("path", "items",
                                "source_id_field", "original_order_id"))),
                        template.wizard().output()), null, null, null, NOW, NOW, "alice");
        store.seed(complete);

        assertThat(service.preview("orders", 6).transforms()).extracting(io.tapstate.core.model.Step::id)
                .containsExactly("script", "expand");
        PipelineResource preview = service.preview("orders", 6);
        assertThat(((io.tapstate.core.model.TransformBody.Unwind)
                ((io.tapstate.core.model.Step.Inline) preview.transforms().get(1)).body()).sourceIdField())
                .isEqualTo("original_order_id");
        assertThat(new CanonicalWriter().write(preview)).contains("source_id_field: original_order_id");
        assertThat(service.publish("orders", 6, null, "alice").mutation())
                .isEqualTo(PipelineDraftMutation.PUBLISHED);
        assertThat(((PipelineResource) store.lastPublication.artifact()).transforms())
                .extracting(io.tapstate.core.model.Step::id).containsExactly("script", "expand");
    }

    @Test
    void validationReasonKeepsReferenceLocationAndTarget() {
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0010005", Map.of("path", "transforms[0].from", "ref", "missing-table"))))
                .isEqualTo("TS0010005 at transforms[0].from (ref: missing-table)");
    }

    @Test
    void validationReasonNamesTheKeylessUpsertInput() {
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0010023", Map.of("path", "serve.sync", "source", "mysql", "table", "BB_0727"))))
                .isEqualTo("TS0010023 at serve.sync (source: mysql, table: BB_0727)");
    }

    @Test
    void validationReasonPrefersDetailsAndOmitsIncompleteLocationHints() {
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "dsl.invalid", Map.of("detail", "unsupported field", "path", "ignored"))))
                .isEqualTo("dsl.invalid: unsupported field");
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic("dsl.invalid", Map.of())))
                .isEqualTo("dsl.invalid");
        assertThat(PipelineDraftService.validationReason(new ValidationDiagnostic(
                "TS0010023", Map.of("path", "serve.sync", "source", "mysql"))))
                .isEqualTo("TS0010023 at serve.sync");
    }

    @Test
    void previewPreviewCandidateAndPublishPreserveLegacyAliasesFromStoredArtifact() {
        String legacyRoot = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("orders");
        String legacyPolicy = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("policy");
        PipelineResource stored = new PipelineResource("orders", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), legacyRoot),
                io.tapstate.core.model.SourceRef.of("crm", false, Map.of("preImage", false), legacyPolicy)),
                List.of(), null, null, null, Map.of());
        String baseHash = io.tapstate.core.model.canonical.CanonicalHash.of(stored);
        Map<String, Resource> storedResources = new LinkedHashMap<>();
        storedResources.put(stored.id(), stored);
        var artifactStore = new io.tapstate.spi.store.ArtifactStore() {
            @Override public void saveAll(List<Resource> items) {
                items.forEach(item -> storedResources.put(item.id(), item));
            }
            @Override public Optional<Resource> get(String id) {
                return Optional.ofNullable(storedResources.get(id));
            }
            @Override public List<Resource> list() {
                return List.copyOf(storedResources.values());
            }
        };
        PipelineDraftService artifactAware = new PipelineDraftService(
                store, new ArtifactQueryService(artifactStore), null, null);

        var root = new PipelineDraft.Root("orders", "crm", "orders", List.of("id"), List.of());
        var policy = new PipelineDraft.Related("policy", "orders", "crm", "policies",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.OBJECT, "policy", List.of()), List.of());
        var output = new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "customer_orders"));
        PipelineDraft saved = new PipelineDraft("orders", 1, 2, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(root, List.of(policy), List.of(), output,
                        Map.of("orders", Map.of("preImage", true), "policy", Map.of("preImage", false))),
                baseHash, 1L, baseHash, NOW, NOW, "alice");
        store.seed(saved);

        assertThat(artifactAware.preview("orders", 2).sourceBindings())
                .containsExactly(legacyRoot, legacyPolicy);

        PipelineDraft unfinishedCandidate = new PipelineDraft("orders", 1, 2, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(root, List.of(policy), List.of(), null,
                        Map.of("orders", Map.of("preImage", true), "policy", Map.of("preImage", false))),
                baseHash, 1L, baseHash, NOW, NOW, "alice");
        assertThat(artifactAware.previewCandidate("orders", unfinishedCandidate).sourceBindings())
                .containsExactly(legacyRoot, legacyPolicy);

        PipelineDraftService.PublishResult published = artifactAware.publish("orders", 2, baseHash, "alice");
        assertThat(published.published()).isTrue();
        assertThat(published.artifact().sourceBindings()).containsExactly(legacyRoot, legacyPolicy);

        // Clearing policy's override drops its legacy alias cleanly while retaining orders's legacy alias.
        PipelineDraft clearedPolicy = new PipelineDraft("orders", 1, 3, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(root, List.of(policy), List.of(), output,
                        Map.of("orders", Map.of("preImage", true))),
                baseHash, 1L, baseHash, NOW, NOW, "alice");
        store.seed(clearedPolicy);
        assertThat(artifactAware.preview("orders", 3).sourceBindings()).containsExactly(legacyRoot, "crm");
    }

    @Test
    void publishAndPreviewReportArtifactConflictWhenStoredArtifactDriftedFromDraftBase() {
        String storedNodeAlias = "crm_orders_"
                + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1").substring(0, 32);
        PipelineResource artifactA = new PipelineResource("drifted", null, List.of(
                io.tapstate.core.model.SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
        // Independently applied artifact B binds n1 to storedNodeAlias, which collides with stepId in the draft.
        PipelineResource artifactB = new PipelineResource("drifted", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), storedNodeAlias),
                io.tapstate.core.model.SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
        String hashA = io.tapstate.core.model.canonical.CanonicalHash.of(artifactA);

        Map<String, Resource> storedResources = new LinkedHashMap<>();
        storedResources.put("drifted", artifactB);
        var artifactStore = new io.tapstate.spi.store.ArtifactStore() {
            @Override public void saveAll(List<Resource> items) {
                items.forEach(item -> storedResources.put(item.id(), item));
            }
            @Override public Optional<Resource> get(String id) {
                return Optional.ofNullable(storedResources.get(id));
            }
            @Override public List<Resource> list() {
                return List.copyOf(storedResources.values());
            }
        };
        PipelineDraftService artifactAware = new PipelineDraftService(
                store, new ArtifactQueryService(artifactStore), null, null);

        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of()),
                new PipelineDraft.Node("f1", "filter", null, null,
                        Map.of("expr", "id > 0"), Map.of("stepId", storedNodeAlias)),
                new PipelineDraft.Node("v1", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "n1", "f1"),
                        new PipelineDraft.Edge("e2", "f1", "v1"),
                        new PipelineDraft.Edge("e3", "n2", "f1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)));
        PipelineDraft staleDag = new PipelineDraft("drifted", 1, 2, PipelineDraft.Mode.DAG,
                "Drifted", "", graph, null, hashA, 1L, hashA, NOW, NOW, "alice");
        store.seed(staleDag);

        assertThat(artifactAware.publish("drifted", 2, hashA, "alice").mutation())
                .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
        assertThat(store.lastPublication).isNull();
        assertThatThrownBy(() -> artifactAware.preview("drifted", 2))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(PipelineDraftError.ARTIFACT_CONFLICT));
        assertThatThrownBy(() -> artifactAware.previewCandidate("drifted", staleDag))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(PipelineDraftError.ARTIFACT_CONFLICT));

        // Incomplete wizard candidate and deleted stored artifact also report ARTIFACT_CONFLICT before compiling.
        var root = new PipelineDraft.Root("orders", "crm", "orders", List.of("id"), List.of());
        PipelineDraft staleWizard = new PipelineDraft("drifted_wiz", 1, 2, PipelineDraft.Mode.WIZARD,
                "Drifted wizard", "", null, new PipelineDraft.Wizard(root, List.of(), List.of(), null),
                hashA, 1L, hashA, NOW, NOW, "alice");
        store.seed(staleWizard);
        assertThatThrownBy(() -> artifactAware.previewCandidate("drifted_wiz", staleWizard))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(PipelineDraftError.ARTIFACT_CONFLICT));
    }

    private static PipelineDraft draft(long revision, String updatedBy, String baseHash,
            Long publishedRevision, String publishedHash, Instant createdAt, Instant updatedAt) {
        return new PipelineDraft("orders", 1, revision, PipelineDraft.Mode.WIZARD,
                "Orders", "", null,
                new PipelineDraft.Wizard(new PipelineDraft.Root("root", "crm", "orders", List.of(), List.of()),
                        List.of(), List.of(), new PipelineDraft.Output("atlas",
                                Map.of("sourceId", "atlas", "table", "orders"))),
                baseHash, publishedRevision, publishedHash, createdAt, updatedAt, updatedBy);
    }

    private static class MemoryDraftStore implements PipelineDraftStore {
        private final Map<String, PipelineDraft> drafts = new LinkedHashMap<>();
        private final Map<String, Long> lastRevision = new LinkedHashMap<>();
        private PipelineDraft.Publication lastPublication;

        void seed(PipelineDraft draft) {
            drafts.put(draft.pipelineId(), draft);
            lastRevision.merge(draft.pipelineId(), draft.revision(), Math::max);
        }

        @Override
        public Optional<PipelineDraft> get(String pipelineId) {
            return Optional.ofNullable(drafts.get(pipelineId));
        }

        @Override
        public List<PipelineDraft> list() {
            return new ArrayList<>(drafts.values());
        }

        @Override
        public PipelineDraftMutation create(PipelineDraft draft) {
            if (drafts.containsKey(draft.pipelineId())) return PipelineDraftMutation.ALREADY_EXISTS;
            long revision = Math.max(draft.revision(), lastRevision.getOrDefault(draft.pipelineId(), 0L) + 1);
            PipelineDraft created = withRevision(draft, revision);
            drafts.put(draft.pipelineId(), created);
            lastRevision.put(draft.pipelineId(), revision);
            return PipelineDraftMutation.CREATED;
        }

        @Override
        public PipelineDraftMutation replace(String pipelineId, long expectedRevision,
                PipelineDraft replacement) {
            return replaceGuarded(pipelineId, expectedRevision, replacement.baseArtifactHash(), replacement);
        }

        @Override
        public PipelineDraftMutation rebase(String pipelineId, long expectedRevision,
                String expectedBaseArtifactHash, PipelineDraft replacement) {
            return replaceGuarded(pipelineId, expectedRevision, expectedBaseArtifactHash, replacement);
        }

        private PipelineDraftMutation replaceGuarded(String pipelineId, long expectedRevision,
                String expectedBaseArtifactHash, PipelineDraft replacement) {
            PipelineDraft current = drafts.get(pipelineId);
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            if (current.mode() != replacement.mode()) return PipelineDraftMutation.MODE_CONFLICT;
            if (!Objects.equals(current.baseArtifactHash(), expectedBaseArtifactHash)
                    || !Objects.equals(current.publishedDraftRevision(), replacement.publishedDraftRevision())
                    || !Objects.equals(current.publishedArtifactHash(), replacement.publishedArtifactHash())) {
                return PipelineDraftMutation.REVISION_CONFLICT;
            }
            drafts.put(pipelineId, replacement);
            lastRevision.put(pipelineId, replacement.revision());
            return PipelineDraftMutation.REPLACED;
        }

        @Override
        public PipelineDraftMutation delete(String pipelineId, long expectedRevision) {
            PipelineDraft current = drafts.get(pipelineId);
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            drafts.remove(pipelineId);
            return PipelineDraftMutation.DELETED;
        }

        @Override
        public PipelineDraftMutation publish(PipelineDraft.Publication publication) {
            PipelineDraft current = drafts.get(publication.pipelineId());
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != publication.expectedDraftRevision()) return PipelineDraftMutation.REVISION_CONFLICT;
            if (!Objects.equals(current.baseArtifactHash(), publication.expectedArtifactHash())) {
                return PipelineDraftMutation.ARTIFACT_CONFLICT;
            }
            lastPublication = publication;
            return PipelineDraftMutation.PUBLISHED;
        }

        private static PipelineDraft withRevision(PipelineDraft draft, long revision) {
            return new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), revision, draft.mode(), draft.name(),
                    draft.description(), draft.graph(), draft.wizard(), draft.baseArtifactHash(),
                    draft.publishedDraftRevision(), draft.publishedArtifactHash(), draft.createdAt(),
                    draft.updatedAt(), draft.updatedBy());
        }
    }
}
