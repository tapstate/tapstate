package io.tapstate.control.core;

import io.tapstate.core.catalog.CatalogEntryReader;
import io.tapstate.core.catalog.ConnectorCatalogEntry;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.CaptureErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.DslException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ArtifactBatchWrite;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.AuditRecord;
import io.tapstate.spi.store.AuditStore;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StoredArtifactRecord;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.tuple;

/**
 * The resource-type-agnostic apply pipeline. {@code plan} validates a batch (structural, reference
 * closure, connector capability matrix, batch duplicate id) and emits each resource's canonical form
 * and content hash, writing no store state. {@code apply} runs a plan and then upserts each artifact by id
 * into the store, skipping the write when the stored artifact's content hash is unchanged — the
 * idempotency key is the hash over the canonical form, so re-applying unchanged content writes
 * nothing. A validation failure aborts before any write.
 */
class ApplyServiceTest {

    private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-07-15T10:15:30Z"), ZoneOffset.UTC);

    private final RecordingArtifactStore store = new RecordingArtifactStore();
    private final RecordingAuditStore auditStore = new RecordingAuditStore();
    private final ApplyService service = new ApplyService(
            TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
            PlanAdvisories.none(), SchemaDerivation.none());

    /** An audit store that captures every record it is asked to write. */
    private static final class RecordingAuditStore implements AuditStore {
        final List<AuditRecord> records = new ArrayList<>();

        @Override
        public void record(AuditRecord record) {
            records.add(record);
        }
    }

    /** An audit store that always fails, standing in for an unavailable audit backend. */
    private static final class FailingAuditStore implements AuditStore {
        @Override
        public void record(AuditRecord record) {
            throw new IllegalStateException("audit backend down");
        }
    }

    private enum StoreRefusal implements io.tapstate.core.common.TapstateErrorCode {
        RETIREMENT_REQUIRED;

        @Override public String code() { return io.tapstate.core.common.StoreErrorDefinitions.PIPELINE_RETIREMENT_REQUIRED.code(); }
        @Override public io.tapstate.core.common.Severity severity() {
            return io.tapstate.core.common.StoreErrorDefinitions.PIPELINE_RETIREMENT_REQUIRED.severity();
        }
        @Override public java.util.Set<String> placeholders() {
            return io.tapstate.core.common.StoreErrorDefinitions.PIPELINE_RETIREMENT_REQUIRED.parameters();
        }
    }

    // A guaranteed-valid mongodb source used as a pure connection (X18 dual-role: no mode / tables).
    private static final String TGT_MG = """
            version: tapstate/v1
            kind: source
            id: tgt_mg
            connector: mongodb
            config: { uri: "mongodb://10.30.0.11:27017/ods", auth_source: admin }
            """;

    private static final String CDC_MG = TGT_MG + "mode: cdc\ntables: [orders]\n";

    @Test
    void publishingAnOlderNestEnablesArrayTrackingWithoutRewritingItOnUnrelatedApply() {
        String pipeline = nestPipeline(null);
        store.saveAll(List.of(new DslParser().parse(pipeline)));
        service.apply("author", List.of(draft(NEST_SOURCE), draft(TGT_MG)));
        assertThat(stored("nested_orders")).doesNotContain("trackKeyChanges:");

        service.apply("author", nestBatch(null));

        assertThat(stored("nested_orders")).contains("trackKeyChanges: true");
    }

    @Test
    void publishingARollupTracksKeysAndKeepsAnExplicitOptOut() {
        String rollup = nestPipeline(null).replace("as: array", "as: rollup")
                .replace("path: orders", "rollup: { order_count: { count: true } }");
        service.apply("author", List.of(draft(NEST_SOURCE), draft(TGT_MG), draft(rollup)));
        assertThat(stored("nested_orders")).contains("trackKeyChanges: true");

        String optedOut = rollup.replace("as: rollup", "as: rollup\n          trackKeyChanges: false");
        service.apply("author", List.of(draft(NEST_SOURCE), draft(TGT_MG), draft(optedOut)));

        assertThat(stored("nested_orders")).contains("trackKeyChanges: false");
    }

    @Test
    void publishingAnAppendNestLeavesAnOmittedTrackingSwitchOff() {
        String append = nestPipeline(null).replace("key: [id]", "key: [id]\n      mode: append");
        service.apply("author", List.of(draft(NEST_SOURCE), draft(TGT_MG), draft(append)));

        assertThat(stored("nested_orders")).contains("mode: append").doesNotContain("trackKeyChanges:");
    }

    @Test
    void countsOnlyNewlyCommittedPipelinesAcrossRepeatedWorkspaceApplies() {
        var creations = new ArrayList<PipelineResource>();
        service.onPipelineCreatedWithDefinition(creations::add);
        var batch = nestBatch(null);
        service.apply("author", batch);
        service.apply("author", batch);
        assertThat(creations).singleElement().satisfies(pipeline -> {
            assertThat(pipeline.id()).isEqualTo("nested_orders");
            assertThat(pipeline.serve()).isNotNull();
            assertThat(pipeline.view()).isNull();
        });
    }

    @Test
    void measuresCreatedPipelinesOnceAndRecordsATypedCreationRefusal() {
        var calls = new ArrayList<String>();
        var retry = new AnalyticsRetry(java.util.UUID.randomUUID(), 1);
        service.onPipelineCreationAttempt((context, pipeline) -> {
            calls.add(context == null ? "batch_start" : "retry_start");
            return new PipelineDraftService.FirstPublicationAttempt() {
                @Override public void created(PipelineResource definition) {
                    calls.add("created");
                }

                @Override public void failed(io.tapstate.core.common.TapstateErrorCode code, Phase phase,
                        PipelineResource definition) {
                    assertThat(code).isEqualTo(PipelineError.ALREADY_EXISTS);
                    assertThat(phase).isEqualTo(Phase.ARTIFACT_WRITE);
                    calls.add("failed");
                }
            };
        });
        var batch = nestBatch(null);
        service.apply("author", batch);
        service.apply("author", batch);
        var stored = store.get("nested_orders").orElseThrow();
        assertThat(service.create("author", stored, ControlOperations.PIPELINE_CREATE, retry).write().appliedSuccessfully())
                .isFalse();
        assertThat(calls).containsExactly("batch_start", "created", "retry_start", "failed");
    }

    @Test
    void reportsConfirmedStoreRollbackForTypedAndBatchPipelineCreation() {
        service.apply("author", List.of(draft(NEST_SOURCE), draft(TGT_MG)));
        var pipeline = new DslParser().parse(nestPipeline(null));
        var code = StoreRefusal.RETIREMENT_REQUIRED;
        var refusal = new TapstateException(code, Map.of("pipeline", "rebuilt_dependency"), null);
        var nextFailure = new java.util.concurrent.atomic.AtomicReference<RuntimeException>(refusal);
        ArtifactStore refusingStore = new ArtifactStore() {
            @Override public Optional<Resource> get(String id) { return store.get(id); }
            @Override public List<Resource> list() { return store.list(); }
            @Override public void saveAll(List<Resource> values) { throw nextFailure.get(); }
            @Override public ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) { throw nextFailure.get(); }
        };
        var observed = new ApplyService(TapstateCatalog::load, refusingStore, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none());
        var events = new ArrayList<String>();
        observed.onPipelineCreationAttempt((retry, definition) -> {
            events.add("start");
            return new PipelineDraftService.FirstPublicationAttempt() {
                @Override public void created(PipelineResource created) { events.add("success"); }
                @Override public void failed(io.tapstate.core.common.TapstateErrorCode failure, Phase phase, PipelineResource definition) {
                    assertThat(failure).isSameAs(code);
                    assertThat(phase).isEqualTo(Phase.ARTIFACT_WRITE);
                    events.add("failed");
                }
            };
        });

        assertThatThrownBy(() -> observed.create("author", pipeline, ControlOperations.PIPELINE_CREATE)).isSameAs(refusal);
        assertThat(events).containsExactly("start", "failed");
        events.clear();
        assertThatThrownBy(() -> observed.apply("author", nestBatch(null))).isSameAs(refusal);
        assertThat(events).containsExactly("start", "failed");
        assertThat(store.get("nested_orders")).isEmpty();
        for (var unconfirmed : List.of(
                new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "unconfirmed transport"), null),
                new TapstateException(IoError.PIPELINE_COMMIT_OUTCOME_UNKNOWN, Map.of("pipeline", "nested_orders"), null),
                new IllegalStateException("programmer failure fixture"))) {
            nextFailure.set(unconfirmed);
            events.clear();
            assertThatThrownBy(() -> observed.create("author", pipeline, ControlOperations.PIPELINE_CREATE)).isSameAs(unconfirmed);
            assertThat(events).containsExactly("start");
            events.clear();
            assertThatThrownBy(() -> observed.apply("author", nestBatch(null))).isSameAs(unconfirmed);
            assertThat(events).containsExactly("start");
        }
    }

    @Test
    void materializesThePreImageDefaultOnceAndPreservesAnExplicitFalse() {
        var probes = new AtomicInteger();
        ApplyService preImage = withPreImageProbe(probes, true, "boolean");
        preImage.apply("bob", List.of(draft(CDC_MG)));
        assertThat(((SourceResource) store.get("tgt_mg").orElseThrow()).config()).containsEntry("preImage", true);
        assertThat(preImage.validate(List.of(draft(CDC_MG))).outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UNCHANGED);
        assertThat(preImage.apply("bob", List.of(draft(CDC_MG))).outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UNCHANGED);

        String disabled = CDC_MG.replace("auth_source: admin", "auth_source: admin, preImage: false");
        preImage.apply("bob", List.of(draft(disabled)));
        assertThat(preImage.apply("bob", List.of(draft(CDC_MG))).outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UNCHANGED);
        preImage.create("bob", new DslParser().parse(disabled.replace("tgt_mg", "opt_out")));
        assertThat(((SourceResource) store.get("opt_out").orElseThrow()).config()).containsEntry("preImage", false);
        assertThat(probes.get()).isEqualTo(1);
    }

    @Test
    void requiresBothConnectorDeclarationAndConnectionCapabilityWithoutBackfillingExistingSources() {
        var probes = new AtomicInteger();
        Resource legacy = new DslParser().parse(CDC_MG.replace("tgt_mg", "legacy"));
        store.save(legacy);
        ApplyService preImage = withPreImageProbe(probes, true, "boolean");
        preImage.apply("bob", List.of(draft(CDC_MG.replace("tgt_mg", "legacy"))));
        assertThat(store.get("legacy")).contains(legacy);
        assertThat(probes.get()).isZero();

        ApplyService noDeclaration = withPreImageProbe(probes, true, "string");
        noDeclaration.create("bob", new DslParser().parse(CDC_MG.replace("tgt_mg", "undeclared")));
        assertThat(((SourceResource) store.get("undeclared").orElseThrow()).config()).doesNotContainKey("preImage");
        assertThat(probes.get()).isZero();

        ApplyService unsupported = withPreImageProbe(probes, false, "boolean");
        unsupported.create("bob", new DslParser().parse(CDC_MG.replace("tgt_mg", "unsupported")));
        assertThat(((SourceResource) store.get("unsupported").orElseThrow()).config()).doesNotContainKey("preImage");
        assertThat(probes.get()).isEqualTo(1);
    }

    @Test
    void anApplyDefaultCannotOverwriteAConcurrentCreate() {
        var probes = new AtomicInteger();
        ApplyService preImage = withPreImageProbe(probes, true, "boolean");
        Resource concurrent = new DslParser().parse(CDC_MG.replace("auth_source: admin",
                "auth_source: admin, preImage: false"));
        store.concurrentWriter = () -> store.save(concurrent);
        assertThatThrownBy(() -> preImage.apply("bob", List.of(draft(CDC_MG))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT));
        assertThat(store.get("tgt_mg")).contains(concurrent);
    }

    @Test
    void applyInheritsPreImageWhenTheSourceWasCreatedAfterThePlanningRead() {
        var probes = new AtomicInteger();
        ApplyService preImage = withPreImageProbe(probes, true, "boolean");
        Resource concurrent = new DslParser().parse(CDC_MG.replace("auth_source: admin",
                "auth_source: admin, preImage: false"));
        store.afterRead = () -> store.save(concurrent);
        assertThat(preImage.apply("bob", List.of(draft(CDC_MG))).outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UNCHANGED);
        assertThat(store.get("tgt_mg")).contains(concurrent);
        assertThat(probes.get()).isZero();
    }

    private ApplyService withPreImageProbe(AtomicInteger probes, boolean supported, String fieldType) {
        String spec = """
                {"configOptions": {"node": {"properties": {"preImage": {"type": "%s"}}}}}
                """.formatted(fieldType);
        return new ApplyService(TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none(), null,
                ResourceAttributionPolicy.onPrem(), StateDatabasePolicy.ON_PREM, DeploymentProfile.ON_PREM,
                id -> new ConnectorDetail(id, id, "", "database", List.of(), "", false, false, "",
                        List.of(), SpecSource.of("hash", spec), true),
                connection -> {
                    probes.incrementAndGet();
                    return new ConnectionTestResult(connection.id(), connection.connectorId(),
                            ConnectionTestResult.Outcome.PASSED, List.of(), FIXED_CLOCK.millis(), false, supported);
                });
    }

    @Test
    void managedCloudApplyPersistsServerGeneratedAttributionAndKeepsItOnReplay() {
        ApplyService cloud = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), SchemaDerivation.none(), null,
                ResourceAttributionPolicy.managedCloud());

        ApplyResult created = cloud.apply("cloud-user-7", List.of(draft(TGT_MG)));
        SourceResource stored = (SourceResource) store.get("tgt_mg").orElseThrow();
        String readBack = new ArtifactQueryService(store).get("tgt_mg").orElseThrow().canonicalForm();

        assertThat(created.outcomes()).singleElement().extracting(ArtifactOutcome::change)
                .isEqualTo(ArtifactOutcome.Change.CREATED);
        assertThat(stored.metadata().cloud()).isTrue();
        assertThat(stored.metadata().userId()).isEqualTo("cloud-user-7");
        assertThat(readBack).contains("cloud: true", "user_id: cloud-user-7");
        assertThat(cloud.apply("cloud-user-7", List.of(draft(readBack))).outcomes())
                .singleElement().extracting(ArtifactOutcome::change)
                .isEqualTo(ArtifactOutcome.Change.UNCHANGED);
    }

    @Test
    void managedCloudApplyRejectsCallerChosenAttributionBeforeAnyWrite() {
        ApplyService cloud = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), SchemaDerivation.none(), null,
                ResourceAttributionPolicy.managedCloud());
        String forged = TGT_MG + "metadata: { cloud: true, user_id: forged-user }\n";

        assertThatThrownBy(() -> cloud.apply("cloud-user-7", List.of(draft(forged))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThat(store.get("tgt_mg")).isEmpty();
    }

    @Test
    void managedCloudApplyCannotReplaceAConcurrentCreatorOrWriteItsBatchSiblings() {
        ApplyService cloud = cloudForAttribution();
        Resource firstCreator = ResourceAttributionPolicy.managedCloud().attribute("first-cloud-user",
                new DslParser().parse(TGT_MG), null);
        store.concurrentWriter = () -> store.landDirectly(firstCreator);

        assertThatThrownBy(() -> cloud.apply("later-cloud-user", List.of(
                draft(TGT_MG.replace("tgt_mg", "new_sibling")), draft(TGT_MG))))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT);
                    assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of("id", "tgt_mg"));
                });

        assertThat(store.get("tgt_mg")).contains(firstCreator);
        assertThat(store.get("new_sibling")).isEmpty();
        assertThat(store.saveCount).isZero();
    }

    @Test
    void managedCloudApplyCannotRestoreAttributionFromAReplacedResource() {
        ApplyService cloud = cloudForAttribution();
        String transform = """
                version: tapstate/v1
                kind: transform
                id: attributed_transform
                type: filter
                expr: "true"
                """;
        cloud.apply("original-cloud-user", List.of(draft(transform)));
        Resource replacement = ResourceAttributionPolicy.managedCloud().attribute("replacement-cloud-user",
                new DslParser().parse(transform), null);
        // Another request deletes and recreates the id after this request copied its old creator.
        store.concurrentWriter = () -> store.landDirectly(replacement);

        assertThatThrownBy(() -> cloud.apply("editing-cloud-user",
                List.of(draft(transform + "metadata: { description: edited }\n"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT));

        assertThat(store.get("attributed_transform")).contains(replacement);
    }

    @Test
    void onPremApplyKeepsItsUnconditionalCreateBehaviorDuringAConcurrentCreate() {
        Resource earlier = new DslParser().parse(TGT_MG_EDITED);
        store.concurrentWriter = () -> store.landDirectly(earlier);

        service.apply("on-prem-user", List.of(draft(TGT_MG)));

        assertThat(stored("tgt_mg")).isEqualTo(canonicalOf(TGT_MG));
    }

    private ApplyService cloudForAttribution() {
        return new ApplyService(TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none(), null,
                ResourceAttributionPolicy.managedCloud());
    }

    @Test
    void cloudRejectsInlineStatePlacementInValidateAndApplyBeforeAnyBatchWrite() {
        ApplyService cloud = cloudWithStatePolicy();
        List<ArtifactDraft> batch = nestBatch("custom_ops");

        ArtifactValidationResult validation = cloud.validate(batch);
        assertThat(validation.valid()).isFalse();
        assertThat(validation.diagnostics()).singleElement().extracting(ValidationDiagnostic::code)
                .isEqualTo(ControlError.STATE_DATABASE_UNAVAILABLE.code());
        assertThatThrownBy(() -> cloud.apply("verified-cloud-user", batch))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.STATE_DATABASE_UNAVAILABLE));
        assertThat(store.list()).isEmpty();
        assertThat(auditStore.records).isEmpty();
    }

    @Test
    void cloudAcceptsAnImplicitStateDatabaseButEvenAnExplicitDefaultIsRefused() {
        ApplyService cloud = cloudWithStatePolicy();
        assertThat(cloud.validate(nestBatch(null)).valid()).isTrue();
        assertThat(cloud.apply("verified-cloud-user", nestBatch(null)).outcomes())
                .allSatisfy(outcome -> assertThat(outcome.change()).isEqualTo(ArtifactOutcome.Change.CREATED));
        assertThat(cloud.validate(nestBatch("tapstate_nest")).valid()).isFalse();
    }

    @Test
    void cloudTypedCreateAndReplaceCannotBypassTheStatePlacementGate() {
        service.apply("local-author", nestBatch(null));
        Resource explicit = new DslParser().parse(nestPipeline("custom_ops"));
        ApplyService cloud = cloudWithStatePolicy();
        String prior = stored("nested_orders");

        assertThatThrownBy(() -> cloud.create("verified-cloud-user", explicit))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.STATE_DATABASE_UNAVAILABLE));
        assertThatThrownBy(() -> cloud.replace("verified-cloud-user", explicit,
                CanonicalHash.of(store.get(explicit.id()).orElseThrow())))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.STATE_DATABASE_UNAVAILABLE));
        assertThat(stored("nested_orders")).isEqualTo(prior);
    }

    @Test
    void cloudRejectsReusableNestPlacementIncludingAStoredUseDependency() {
        String reusable = """
                version: tapstate/v1
                kind: transform
                id: reusable_nest
                type: nest
                state: { database: custom_ops }
                root: { from: c, key: [id] }
                """;
        ApplyService cloud = cloudWithStatePolicy();
        Resource transform = new DslParser().parse(reusable);
        assertThat(cloud.validate(List.of(draft(reusable))).valid()).isFalse();
        assertThatThrownBy(() -> cloud.create("verified-cloud-user", transform))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.STATE_DATABASE_UNAVAILABLE));
        // A stored dependency must not provide an escape hatch through the typed Pipeline path.
        service.apply("local-author", List.of(draft(NEST_SOURCE), draft(TGT_MG), draft(reusable)));
        PipelineResource parsed = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: uses_nest
                source: src_orders
                transforms:
                  - id: doc
                    use: reusable_nest
                    from: customers
                serve:
                  from: doc
                  sync: [{ id: out, source: tgt_mg, write_mode: upsert }]
                """);
        PipelineResource referring = new PipelineResource(parsed.id(), parsed.metadata(), parsed.sources(),
                List.of(Step.use("doc", "reusable_nest", FromClause.aliases(Map.of(
                        "c", FromRef.literal("customers"))))),
                parsed.view(), parsed.serve(), parsed.settings(), parsed.experimental());
        assertThatThrownBy(() -> cloud.create("verified-cloud-user", referring))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.STATE_DATABASE_UNAVAILABLE));
        assertThat(store.get("uses_nest")).isEmpty();
    }

    @Test
    void onPremStillAcceptsAndPreservesAuthoredStatePlacement() {
        assertThat(service.validate(nestBatch("custom_ops")).valid()).isTrue();
        service.apply("local-author", nestBatch("custom_ops"));
        assertThat(stored("nested_orders")).contains("database: custom_ops");
    }

    private ApplyService cloudWithStatePolicy() {
        return new ApplyService(TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none(), null,
                ResourceAttributionPolicy.managedCloud(), StateDatabasePolicy.CLOUD);
    }

    private static final String NEST_SOURCE = """
            version: tapstate/v1
            kind: source
            id: src_orders
            connector: mysql
            config: { host: db.example, username: test, password: test }
            mode: cdc
            tables: [customers, orders]
            """;

    @Test
    void nestedBatchUsesMergedSourceAndRecordedNodeSwitchInEitherOrder() {
        service.apply("author", nestBatch(null));
        String previous = stored("nested_orders");
        String original = stored("src_orders");
        assertThat(previous).contains("srs: true");
        String patch = """
                version: tapstate/v1
                kind: source
                id: src_orders
                connector: mysql
                """;
        var disabled = draft(patch + "srs: { enabled: false }\n");
        var changed = draft(nestPipeline(null).replace("path: orders", "path: purchases"));
        var rejected = List.of(changed, draft(TGT_MG), disabled);
        assertSharedRefusal(rejected, CaptureErrorDefinitions.PIPELINE_SOURCE_SRS_DISABLED.code());
        assertThat(stored("src_orders")).isEqualTo(original);
        assertThat(stored("nested_orders")).isEqualTo(previous);

        service.apply("author", List.of(disabled));
        var existing = (PipelineResource) store.get("nested_orders").orElseThrow();
        var candidate = (PipelineResource) new DslParser().parse(nestPipeline(null));
        var check = service.checkDraftDefinition(candidate, existing);
        assertThat(check.findings()).isEqualTo(service.validate(rejected).diagnostics());
        assertThat(check.findings()).singleElement().satisfies(finding ->
                assertThat(finding.code()).isEqualTo(CaptureErrorDefinitions.PIPELINE_SOURCE_SRS_DISABLED.code()));
        var enabled = draft(patch + "srs: { enabled: true }\n");
        var direct = draft(nestPipeline(null).replace("source: src_orders", "source: [{ id: src_orders, srs: false }]"));
        assertSharedRefusal(List.of(enabled, direct, draft(TGT_MG)),
                CaptureErrorDefinitions.PIPELINE_SHARED_SRS_REQUIRED.code());
        assertThat(((SourceResource) store.get("src_orders").orElseThrow()).srsEnabled()).isFalse();
        assertThat(stored("nested_orders")).isEqualTo(previous);

        var repaired = List.of(enabled, changed, draft(TGT_MG));
        assertThat(service.validate(repaired).valid()).isTrue();
        service.apply("author", repaired);
        assertThat(stored("src_orders")).isEqualTo(original);
        assertThat(((SourceResource) store.get("src_orders").orElseThrow()).srsEnabled()).isTrue();
        assertThat(stored("nested_orders")).contains("purchases", "srs: true");
        var rechecked = service.checkDraftDefinition(candidate, existing);
        assertThat(rechecked.findings()).isEmpty();
        assertThat(rechecked.dependencyVersions()).containsKey("src_orders")
                .doesNotContainEntry("src_orders", check.dependencyVersions().get("src_orders"));
    }

    private void assertSharedRefusal(List<ArtifactDraft> batch, String expected) {
        var result = service.validate(batch);
        assertThat(result.diagnostics()).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.code()).isEqualTo(expected);
            assertThat(diagnostic.params()).containsEntry("source", "src_orders").containsEntry("node", "src_orders")
                    .containsEntry("operator", "nest").containsEntry("pipeline", "nested_orders");
        });
        assertThatThrownBy(() -> service.apply("author", batch)).isInstanceOfSatisfying(TapstateException.class, e -> {
            assertThat(e.code().code()).isEqualTo(expected);
            assertThat(e.args()).isEqualTo(result.diagnostics().getFirst().params());
        });
    }

    private static List<ArtifactDraft> nestBatch(String database) {
        return List.of(draft(NEST_SOURCE), draft(TGT_MG), draft(nestPipeline(database)));
    }

    private static String nestPipeline(String database) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: nested_orders
                source: src_orders
                transforms:
                  - id: doc
                    type: nest
                %s    from: { c: customers, o: orders }
                    root:
                      from: c
                      key: [id]
                      embed:
                        - from: o
                          on: { customer_id: id }
                          as: array
                          path: orders
                          arrayKey: [id]
                serve:
                  from: doc
                  sync: [{ id: out, source: tgt_mg, write_mode: upsert }]
                """.formatted(database == null ? "" : "    state: { database: " + database + " }\n");
    }

    @Test
    void reapplyingAConfigOmittingSourceReadKeepsItsConnectionAndIsANoOp() {
        service.apply("author", List.of(draft(TGT_MG)));
        SourceResource original = (SourceResource) store.get("tgt_mg").orElseThrow();
        String publicRead = new ArtifactQueryService(store).get("tgt_mg").orElseThrow().canonicalForm();
        assertThat(publicRead).doesNotContain("config:");

        ApplyResult replay = service.apply("author", List.of(draft(publicRead)));

        assertThat(replay.outcomes()).singleElement().extracting(ArtifactOutcome::change)
                .isEqualTo(ArtifactOutcome.Change.UNCHANGED);
        assertThat(((SourceResource) store.get("tgt_mg").orElseThrow()).config())
                .isEqualTo(original.config());
        assertThat(CanonicalHash.of(store.get("tgt_mg").orElseThrow()))
                .isEqualTo(CanonicalHash.of(original));
    }

    @Test
    void configOmittingSourceReadsCanBeReappliedWithoutExposingOrChangingCredentials() {
        String original = """
                version: tapstate/v1
                kind: source
                id: atlas
                connector: mongodb-atlas
                config: { isUri: true, uri: "mongodb+srv://probe:sentinel@cluster.example/test" }
                """;
        service.apply("author", List.of(draft(original)));
        String storedBefore = stored("atlas");
        String display = new ArtifactQueryService(store).get("atlas").orElseThrow().canonicalForm();
        assertThat(display).doesNotContain("config:", "sentinel");

        ApplyResult replay = service.apply("author", List.of(draft(display), draft(TGT_MG)));

        assertThat(replay.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.UNCHANGED, ArtifactOutcome.Change.CREATED);
        assertThat(stored("atlas")).isEqualTo(storedBefore);
        assertThat(((SourceResource) store.get("atlas").orElseThrow()).config())
                .containsEntry("uri", "mongodb+srv://probe:sentinel@cluster.example/test");

        assertThatThrownBy(() -> service.apply("author", List.of(draft(SourceReadProjection.WITHHELD))))
                .isInstanceOf(TapstateException.class);
        assertThat(stored("atlas")).isEqualTo(storedBefore);
    }

    @Test
    void omittedSourceFieldsArePreservedWhileSubmittedTopLevelFieldsChange() {
        String initial = TGT_MG + "metadata: { labels: { team: ops }, description: original }\n"
                + "experimental: { retained: true }\n";
        service.apply("author", List.of(draft(initial)));

        ApplyResult edit = service.apply("author", List.of(draft("""
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mongodb
                metadata: { description: updated }
                """)));

        assertThat(edit.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.UPDATED);
        SourceResource after = (SourceResource) store.get("tgt_mg").orElseThrow();
        assertThat(after.config()).containsExactlyInAnyOrderEntriesOf(
                Map.of("uri", "mongodb://10.30.0.11:27017/ods", "auth_source", "admin"));
        assertThat(after.metadata().description()).isEqualTo("updated");
        assertThat(after.metadata().labels()).isEmpty();
        assertThat(after.experimental()).containsEntry("retained", true);
    }

    @Test
    void explicitlySubmittedSourceConfigReplacesTheWholeConfigMap() {
        service.apply("author", List.of(draft(TGT_MG + "metadata: { description: retained }\n")));

        service.apply("author", List.of(draft("""
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mongodb
                config: { uri: "mongodb://10.30.0.12:27017/ods" }
                """)));

        SourceResource after = (SourceResource) store.get("tgt_mg").orElseThrow();
        assertThat(after.config()).containsExactlyInAnyOrderEntriesOf(
                Map.of("uri", "mongodb://10.30.0.12:27017/ods"));
        assertThat(after.metadata().description()).isEqualTo("retained");
    }

    @Test
    void explicitlyEmptySourceConfigClearsThePreviouslyStoredConfig() {
        service.apply("author", List.of(draft(TGT_MG)));

        service.apply("author", List.of(draft("""
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mongodb
                config: {}
                """)));

        assertThat(((SourceResource) store.get("tgt_mg").orElseThrow()).config()).isEmpty();
    }

    @Test
    void changingSourceConnectorRequiresAnExplicitConfig() {
        service.apply("author", List.of(draft(TGT_MG)));

        assertThatThrownBy(() -> service.apply("author", List.of(draft("""
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mysql
                """))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThat(((SourceResource) store.get("tgt_mg").orElseThrow()).connector())
                .isEqualTo("mongodb");
    }

    @Test
    void aRedactionOutsideSourceConfigCannotBeReapplied() {
        String original = """
                version: tapstate/v1
                kind: source
                id: documented-atlas
                metadata:
                  description: "mongodb://probe:sentinel-secret@cluster.example/test"
                connector: mongodb-atlas
                config: { uri: "mongodb+srv://cluster.example/test" }
                """;
        service.apply("author", List.of(draft(original)));
        String storedBefore = stored("documented-atlas");
        StoredArtifact display = new ArtifactQueryService(store).get("documented-atlas").orElseThrow();

        assertThat(display.canonicalForm())
                .contains("mongodb://<redacted>@cluster.example/test")
                .doesNotContain("probe", "sentinel-secret");
        assertThatThrownBy(() -> service.apply(
                "author", List.of(draft(display.canonicalForm(), display.contentHash()))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThat(stored("documented-atlas")).isEqualTo(storedBefore);
    }

    /**
     * The refusal is reached through apply, which is the path an edit to a stored Source usually takes.
     *
     * <p>Guarding only the other write path would be a guard in name: the two services write through
     * different calls, so a check on one of them leaves the other wide open, and the open one here is
     * the one the command line uses.
     */
    @Test
    void applyRefusesToTurnTheReplayStoreOffWhileAPipelineReadingItIsUp() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        TestLifecycleStores.Desired desired = new TestLifecycleStores.Desired();
        TestLifecycleStores.State actual = new TestLifecycleStores.State();
        desired.put("p1", PipelineState.RUNNING);
        actual.put("p1", PipelineState.RUNNING);
        ApplyService guarded = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none(), new LivePipelines(desired, actual));

        assertThatThrownBy(() -> guarded.apply("author", List.of(draft(UNBUFFERED_SRC))))
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(SourceError.SRS_CHANGE_WHILE_RUNNING));
    }

    /** The same edit lands once the pipeline reading the source is stopped. */
    @Test
    void applyAllowsTheChangeOnceThePipelineReadingItIsStopped() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        TestLifecycleStores.Desired desired = new TestLifecycleStores.Desired();
        TestLifecycleStores.State actual = new TestLifecycleStores.State();
        desired.put("p1", PipelineState.STOPPED);
        actual.put("p1", PipelineState.STOPPED);
        ApplyService guarded = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none(), new LivePipelines(desired, actual));

        guarded.apply("author", List.of(draft(UNBUFFERED_SRC)));

        assertThat(stored("orders_src")).contains("enabled: false");
    }

    @Test
    void typedReplaceAlsoRefusesToTurnTheReplayStoreOffWhileAReaderIsUp() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        ApplyService guarded = guardedWith(PipelineState.RUNNING);
        Resource replacement = new DslParser().parse(UNBUFFERED_SRC);

        assertThatThrownBy(() -> guarded.replace(
                "author", replacement, CanonicalHash.of(store.get("orders_src").orElseThrow())))
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(SourceError.SRS_CHANGE_WHILE_RUNNING));
    }

    @Test
    void refusesAConnectorReplacementThatInvalidatesAnExistingPipelineOverride() {
        ApplyService configured = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), SchemaDerivation.none(), null, ResourceAttributionPolicy.onPrem(),
                StateDatabasePolicy.ON_PREM, DeploymentProfile.ON_PREM,
                id -> new ConnectorDetail(id, id, "", "database", List.of(), "", true, false, "",
                        List.of(), SpecSource.of("hash", id.equals("postgres")
                                ? "{}" : """
                                        {"configOptions":{"node":{"properties":{"preImage":{"type":"boolean"}}}}}
                                        """), true));
        String reader = READER_PIPELINE.replace("source: orders_src",
                "source: { id: orders_src, nodeConfig: { preImage: false } }");
        configured.apply("author", List.of(draft(BUFFERED_SRC), draft(reader)));
        Resource original = store.get("orders_src").orElseThrow();
        SourceResource source = (SourceResource) original;
        Map<String, Object> postgres = new LinkedHashMap<>(source.config());
        postgres.put("schema", "public");
        SourceResource replacement = new SourceResource(source.id(), source.metadata(), "postgres", postgres,
                source.mode(), source.tables(), source.srs(), source.execution(), source.experimental());

        assertThat(stored("p1")).contains("preImage: false");
        assertThatThrownBy(() -> configured.replace("author", replacement, CanonicalHash.of(original)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("undeclared field");
        assertThat(store.get("orders_src")).contains(original);
    }

    @Test
    void dslConnectorReplacementFencesTheStoredPipelineItValidated() {
        ApplyService configured = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), SchemaDerivation.none(), null, ResourceAttributionPolicy.onPrem(),
                StateDatabasePolicy.ON_PREM, DeploymentProfile.ON_PREM,
                id -> new ConnectorDetail(id, id, "", "database", List.of(), "", true, false, "",
                        List.of(), SpecSource.of("hash", """
                                {"configOptions":{"node":{"properties":{%s"preImage":{"type":"boolean"}}}}}
                                """.formatted(id.equals("postgres") ? "" : "\"legacyFlag\":{}, ")), true));
        String reader = READER_PIPELINE.replace("source: orders_src",
                "source: { id: orders_src, nodeConfig: { preImage: false } }");
        configured.apply("author", List.of(draft(BUFFERED_SRC), draft(reader)));
        SourceResource original = (SourceResource) store.get("orders_src").orElseThrow();
        Map<String, Object> postgres = new LinkedHashMap<>(original.config());
        postgres.put("schema", "public");
        SourceResource replacement = new SourceResource(original.id(), original.metadata(), "postgres", postgres,
                original.mode(), original.tables(), original.srs(), original.execution(), original.experimental());

        store.concurrentWriter = () -> store.landDirectly(new DslParser().parse(
                reader.replace("preImage: false", "legacyFlag: true")));
        assertThatThrownBy(() -> configured.apply("author", List.of(draft(new CanonicalWriter().write(replacement)))))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ArtifactError.VERSION_CONFLICT);
                    assertThat(refused.args()).containsEntry("id", "p1");
                });
        assertThat(store.get("orders_src")).contains(original);
    }

    @Test
    void draftPublicationPlanningAlsoRefusesToChangeTheLivePipelinesBufferingSwitch() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        ApplyService guarded = guardedWith(PipelineState.RUNNING);
        Resource replacement = new DslParser().parse(PINNED_OFF_PIPELINE);

        assertThatThrownBy(() -> guarded.planDraftPublication(replacement))
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(SourceError.SRS_CHANGE_WHILE_RUNNING));
    }

    @Test
    void typedReplaceFailsClosedWhenALivePipelineIsUnreadable() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        String sourceBefore = stored("orders_src");
        store.makeUnreadable("p1");
        ApplyService guarded = guardedWith(PipelineState.RUNNING);
        Resource replacement = new DslParser().parse(UNBUFFERED_SRC);

        assertThatThrownBy(() -> guarded.replace(
                "author", replacement, CanonicalHash.of(store.get("orders_src").orElseThrow())))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(refused.args()).containsExactlyInAnyOrderEntriesOf(
                            Map.of("id", "p1", "field", "body"));
                });
        assertThat(stored("orders_src")).isEqualTo(sourceBefore);
    }

    @Test
    void batchApplyFailsClosedWhenALivePipelineIsUnreadable() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        String sourceBefore = stored("orders_src");
        store.makeUnreadable("p1");
        ApplyService guarded = guardedWith(PipelineState.RUNNING);

        assertThatThrownBy(() -> guarded.apply("author", List.of(draft(UNBUFFERED_SRC))))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(refused.args()).containsExactlyInAnyOrderEntriesOf(
                            Map.of("id", "p1", "field", "body"));
                });
        assertThat(stored("orders_src")).isEqualTo(sourceBefore);
    }

    /** A cdc source whose changes are buffered through the shared replay store. */
    private static final String BUFFERED_SRC = """
            version: tapstate/v1
            kind: source
            id: orders_src
            connector: mysql
            mode: cdc
            config: { host: 10.30.0.5, database: orders, username: writer, password: My_2026 }
            tables: [orders]
            srs: { enabled: true }
            """;

    /** The same source with the buffering turned off -- the one field the guard watches. */
    private static final String UNBUFFERED_SRC = BUFFERED_SRC.replace("enabled: true", "enabled: false");

    /**
     * The peer of the two cases above, for the half of the same switch that lives on the pipeline.
     *
     * <p>Guarding only the source side would now be a guard in name: after the switch moved, the value
     * the capture path actually reads is the pipeline's own, so an author who edits it there reaches
     * exactly the state the source-side refusal exists to prevent, by the shorter route.
     */
    @Test
    void applyRefusesToChangeAPipelinesOwnBufferingSwitchWhileThatPipelineIsUp() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        ApplyService guarded = guardedWith(PipelineState.RUNNING);

        assertThatThrownBy(() -> guarded.apply(
                "author", List.of(draft(BUFFERED_SRC), draft(PINNED_OFF_PIPELINE))))
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(SourceError.SRS_CHANGE_WHILE_RUNNING));
    }

    /** And it lands once that pipeline is stopped -- the refusal is about timing, not about the edit. */
    @Test
    void theSameEditToAPipelinesOwnSwitchLandsOnceItIsStopped() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        ApplyService guarded = guardedWith(PipelineState.STOPPED);

        guarded.apply("author", List.of(draft(BUFFERED_SRC), draft(PINNED_OFF_PIPELINE)));

        assertThat(stored("p1")).contains("srs: false");
    }

    /**
     * A live pipeline whose switch did not move is left alone. Without this, the guard could be
     * satisfied by refusing every edit to a running pipeline, which is a different rule and one this
     * layer does not make.
     */
    @Test
    void aLivePipelineEditedAnywhereElseIsNotRefused() {
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        ApplyService guarded = guardedWith(PipelineState.RUNNING);

        assertThatCode(() -> guarded.apply("author", List.of(
                draft(BUFFERED_SRC), draft(READER_PIPELINE.replace("op != 'd'", "op != 'u'")))))
                .doesNotThrowAnyException();
    }

    /**
     * Recording a switch for the first time is materialization, not an edit: it is how the value gets
     * onto the artifact at all, so a pipeline that is already up must not be refused for it. This is the
     * case a guard written as "the stored and incoming switches differ" gets wrong, because before the
     * first apply the stored one is absent rather than equal.
     */
    @Test
    void aFirstRecordingOnALivePipelineIsNotRefused() {
        // Land a pipeline with no switch recorded at all, the way one stored before this field existed
        // reads, then bring it up and re-apply the same text.
        service.apply("author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE)));
        store.landDirectly(new DslParser().parse(READER_PIPELINE));
        ApplyService guarded = guardedWith(PipelineState.RUNNING);

        assertThatCode(() -> guarded.apply(
                "author", List.of(draft(BUFFERED_SRC), draft(READER_PIPELINE))))
                .doesNotThrowAnyException();
    }

    private ApplyService guardedWith(PipelineState state) {
        TestLifecycleStores.Desired desired = new TestLifecycleStores.Desired();
        TestLifecycleStores.State actual = new TestLifecycleStores.State();
        desired.put("p1", state);
        actual.put("p1", state);
        return new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none(), new LivePipelines(desired, actual));
    }

    /** A pipeline reading that source, in the minimal valid shape. */
    private static final String READER_PIPELINE = """
            version: tapstate/v1
            kind: pipeline
            id: p1
            source: orders_src
            transforms:
              - id: selected
                type: filter
                from: [orders]
                expr: "op != 'd'"
            view:
              id: orders_view
              from: selected
              primary_key: id
              storage:
                warm:
                  collection: orders_view
            """;

    /** The same pipeline with its own switch for that source written off. */
    private static final String PINNED_OFF_PIPELINE =
            READER_PIPELINE.replace("source: orders_src", "source: [ { id: orders_src, srs: false } ]");

    private static ArtifactDraft draft(String content) {
        return new ArtifactDraft(null, content);
    }

    /** A draft carrying the version of the stored artifact the author based this edit on. */
    private static ArtifactDraft draft(String content, String expectedContentHash) {
        return new ArtifactDraft(null, content, expectedContentHash);
    }

    /** The canonical text a stored artifact currently holds. */
    private String stored(String id) {
        return new CanonicalWriter().write(store.get(id).orElseThrow());
    }

    /** The canonical text the given authored YAML would be stored as. */
    private static String canonicalOf(String yaml) {
        return new CanonicalWriter().write(new DslParser().parse(yaml));
    }

    // ---- the write-free front half: validate -> canonical -> hash ----

    @Test
    void planCanonicalizesAndHashesAValidResource() {
        ApplyPlan plan = service.plan(List.of(draft(TGT_MG)));

        assertThat(plan.artifacts()).hasSize(1);
        PreparedArtifact prepared = plan.artifacts().get(0);
        assertThat(prepared.id()).isEqualTo("tgt_mg");
        assertThat(prepared.kind()).isEqualTo("source");
        String expectedCanonical = new CanonicalWriter().write(prepared.resource());
        assertThat(prepared.canonicalForm())
                .as("the canonical form is the deterministic serializer's output")
                .isEqualTo(expectedCanonical);
        assertThat(prepared.contentHash())
                .as("the content hash is taken over the resource's structure, not over the text beside it")
                .isEqualTo(CanonicalHash.of(prepared.resource()));
    }

    @Test
    void validateReportsThePlannedChangesWithoutWritingOrAuditing() {
        service.apply("alice", List.of(draft(TGT_MG)));
        int writesBeforeValidation = store.saveCount;
        auditStore.records.clear();

        ArtifactValidationResult result = service.validate(List.of(
                draft(TGT_MG), draft(SRC_ORA_STANDALONE)));

        assertThat(result.valid()).isTrue();
        assertThat(result.diagnostics()).isEmpty();
        assertThat(result.outcomes()).extracting(ArtifactOutcome::id)
                .containsExactly("tgt_mg", "src_ora");
        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.UNCHANGED, ArtifactOutcome.Change.CREATED);
        assertThat(store.saveCount).isEqualTo(writesBeforeValidation);
        assertThat(auditStore.records).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "type: nest\nroot: {from: o, key: [id], embed: []}\n",
            "type: join\nengine: builtin\nsql: SELECT o.id FROM o INNER JOIN i ON o.id = i.owner\n"})
    void reusableAssemblyRequiresAliasInputs(String body) {
        String definition = "version: tapstate/v1\nkind: transform\nid: combine\n" + body;
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [src_ora]
                transforms: [{id: assembled, use: combine, from: [src_ora.ORDERS, src_ora.ORDER_ITEMS]}]
                serve: {from: assembled, sync: [{source: tgt_mg}]}
                """;
        var result = service.validate(List.of(draft(SRC_ORA), draft(TGT_MG), draft(definition), draft(pipeline)));
        assertThat(result.valid()).isFalse();
        assertThat(result.outcomes()).isEmpty();
        assertThat(result.diagnostics()).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.code()).isEqualTo("TS0010011");
            assertThat(diagnostic.params()).containsEntry("path", "transforms[0].from");
        });
        assertThat(store.saveCount).isZero();
        assertThat(auditStore.records).isEmpty();
    }

    @Test
    void invalidValidationReturnsOneStructuredDiagnosticWithoutWritingOrAuditing() {
        ArtifactValidationResult result = service.validate(List.of(
                draft(TGT_MG + "bogus_field: 1\n")));

        assertThat(result.valid()).isFalse();
        assertThat(result.outcomes()).isEmpty();
        assertThat(result.diagnostics()).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.code()).isEqualTo("TS0010002");
            assertThat(diagnostic.params()).containsEntry("field", "bogus_field");
        });
        assertThat(store.saveCount).isZero();
        assertThat(auditStore.records).isEmpty();
    }

    @Test
    void anUnknownFieldIsRejectedAtValidationWithItsDslCode() {
        // The structural tier: a field outside the tapstate/v1 schema.
        String withUnknownField = TGT_MG + "bogus_field: 1\n";

        Throwable t = catchThrowable(() -> service.plan(List.of(draft(withUnknownField))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).code()).isEqualTo(DslError.UNKNOWN_FIELD);
    }

    @Test
    void aMissingReferenceInTheBatchIsRejected() {
        // The reference-closure tier: a pipeline whose source is not in the batch.
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: mirror
                source: src_absent
                serve:
                  from: /.*/
                  sync:
                    - id: out
                      source: tgt_absent
                      write_mode: upsert
                """;

        Throwable t = catchThrowable(() -> service.plan(List.of(draft(pipeline))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).code()).isEqualTo(DslError.MISSING_REFERENCE);
    }

    @Test
    void aCapabilityViolationIsRejected() {
        // The capability-matrix tier: kafka declares only [stream]; cdc is outside its matrix.
        String kafkaCdc = """
                version: tapstate/v1
                kind: source
                id: src_k
                connector: kafka
                config: { nameSrvAddr: "k1:9092" }
                mode: cdc
                tables: [ events ]
                """;

        Throwable t = catchThrowable(() -> service.plan(List.of(draft(kafkaCdc))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).code()).isEqualTo(DslError.UNSUPPORTED_MODE);
    }

    // A registered connector 'acme' (absent from the bundled snapshot) whose declared source modes differ
    // between the two rows — [cdc] then [snapshot] — so a cdc source is legal against the first, illegal
    // against the second; and a config field 'host' so the source's config validates.
    private static String acmeRow(String mode) {
        return ("""
                {
                  "id": "acme", "name": "Acme", "displayName": "Acme", "icon": null,
                  "group": "database", "modes": ["%MODE%"], "discovery": "catalog",
                  "sink": {"capable": false, "writeSemantics": []}, "pushOut": false,
                  "config": [{"name": "host", "type": "string", "label": {}, "required": false,
                    "default": null, "secret": false, "options": [], "visibleWhen": null}],
                  "provenance": {"specPath": "spec.json", "specContentHash": "h",
                    "pdkApiVersion": "1.0.0", "requiredLevel": null, "modeSource": {"%MODE%": "declared"}}
                }
                """).replace("%MODE%", mode);
    }

    private static final String ACME_CDC_SOURCE = """
            version: tapstate/v1
            kind: source
            id: src_a
            connector: acme
            config: { host: db }
            mode: cdc
            tables: [ orders ]
            """;

    @Test
    void planValidatesAgainstTheLiveMergedViewSoARuntimeRegisteredConnectorIsHonoured() {
        // The change's headline: plan() reads the catalog supplier per call, so a connector registered at
        // runtime is honoured without a restart and its capability matrix is enforced live. acme is
        // registered supporting [cdc] -> a cdc source validates; re-registered supporting only [snapshot] ->
        // the same source now violates its matrix. This fails if plan captured the catalog once (both plans
        // would see [cdc]) or were reverted to the fixed bundled snapshot (acme absent, the flip impossible).
        List<ConnectorCatalogEntry> registered = new ArrayList<>();
        registered.add(CatalogEntryReader.read(acmeRow("cdc")));
        Supplier<TapstateCatalog> live = () -> TapstateCatalog.merged(TapstateCatalog.load(), List.copyOf(registered));
        ApplyService liveService = new ApplyService(
                live, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none());

        assertThatCode(() -> liveService.plan(List.of(draft(ACME_CDC_SOURCE)))).doesNotThrowAnyException();

        registered.clear();
        registered.add(CatalogEntryReader.read(acmeRow("snapshot")));

        Throwable t = catchThrowable(() -> liveService.plan(List.of(draft(ACME_CDC_SOURCE))));
        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).code()).isEqualTo(DslError.UNSUPPORTED_MODE);
    }

    @Test
    void anUnknownKindIsRejectedWithACodedDiagnostic() {
        // An illegal resource must surface a coded dsl.* diagnostic at validation, never an uncoded
        // exception that a caller (rest-api) would map to a 500 for a plain user typo.
        String unknownKind = """
                version: tapstate/v1
                kind: bogus
                id: x
                """;

        Throwable t = catchThrowable(() -> service.plan(List.of(draft(unknownKind))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).code()).isEqualTo(DslError.ILLEGAL_VALUE);
    }

    @Test
    void aDuplicateIdAcrossTheBatchIsRejected() {
        Throwable t = catchThrowable(() -> service.plan(List.of(draft(TGT_MG), draft(TGT_MG))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).code()).isEqualTo(DslError.DUPLICATE_ID);
    }

    @Test
    void aParseErrorIsAttributedToItsDraftSource() {
        String withUnknownField = TGT_MG + "bogus_field: 1\n";

        Throwable t = catchThrowable(() ->
                service.plan(List.of(new ArtifactDraft("tgt_mg.tap.yml", withUnknownField))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(((DslException) t).source())
                .as("a parse error is located at its originating draft")
                .isEqualTo("tgt_mg.tap.yml");
    }

    @Test
    void theContentHashIsOverTheCanonicalFormNotTheRawText() {
        // Same resource, different raw key order in config — canonical sorts free-map keys, so both
        // canonicalize identically and must hash identically (the idempotency key property).
        String reordered = """
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mongodb
                config: { auth_source: admin, uri: "mongodb://10.30.0.11:27017/ods" }
                """;

        String hashA = service.plan(List.of(draft(TGT_MG))).artifacts().get(0).contentHash();
        String hashB = service.plan(List.of(draft(reordered))).artifacts().get(0).contentHash();

        assertThat(hashA).isEqualTo(hashB);
    }

    @Test
    void aMultiResourceWorkspaceIsPreparedPerResource() {
        ApplyPlan plan = service.plan(List.of(draft(SRC_ORA), draft(PIPELINE), draft(TGT_MG)));

        assertThat(plan.artifacts()).extracting(PreparedArtifact::id)
                .containsExactly("src_ora", "ora2my_ods", "tgt_mg");
        assertThat(plan.artifacts()).allSatisfy(a ->
                assertThat(a.contentHash()).matches("[0-9a-f]{64}"));
    }

    @Test
    void anEmptyBatchProducesAnEmptyPlan() {
        assertThat(service.plan(List.of()).artifacts()).isEmpty();
    }

    @Test
    void aNullCatalogIsRejected() {
        assertThatThrownBy(() -> new ApplyService(
                null, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void aNullStoreIsRejected() {
        assertThatThrownBy(() -> new ApplyService(
                TapstateCatalog::load, null, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), SchemaDerivation.none()))
                .isInstanceOf(NullPointerException.class);
    }

    // ---- upsert by id, hash-unchanged = no-op ----

    @Test
    void applyToAnEmptyStoreCreatesTheResourceAndWritesOnce() {
        ApplyResult result = service.apply("alice", List.of(draft(TGT_MG)));

        assertThat(result.outcomes()).singleElement().satisfies(o -> {
            assertThat(o.id()).isEqualTo("tgt_mg");
            assertThat(o.kind()).isEqualTo("source");
            assertThat(o.change()).isEqualTo(ArtifactOutcome.Change.CREATED);
            assertThat(o.contentHash()).matches("[0-9a-f]{64}");
        });
        assertThat(store.saveCount).as("a create writes exactly once").isEqualTo(1);
        assertThat(store.get("tgt_mg")).isPresent();
    }

    @Test
    void reapplyingIdenticalContentIsANoOpAndDoesNotWrite() {
        // The core no-op guarantee: applying the same resource twice writes only once; the second apply
        // reads the stored artifact, finds an equal content hash, and skips the store write.
        service.apply("alice", List.of(draft(TGT_MG)));

        ApplyResult second = service.apply("alice", List.of(draft(TGT_MG)));

        assertThat(second.outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UNCHANGED);
        assertThat(store.saveCount).as("re-applying unchanged content performs no second write").isEqualTo(1);
    }

    @Test
    void aNullDerivationIsRejected() {
        assertThatThrownBy(() -> new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void everyPipelineInTheBatchIsRederivedEvenWhenTheApplyWroteNothing() {
        // The whole reason this hangs off the batch rather than off the write. A pipeline holds its own
        // copy of what its sources were discovered to be, and the case that most needs refreshing is a
        // source moving under a pipeline nobody edited - which leaves the pipeline's content hash
        // byte-identical, so the write is skipped. Keyed on the write, the refresh would be silent in
        // exactly that case. The second apply below writes nothing and must still derive.
        List<String> derived = new ArrayList<>();
        ApplyService deriving = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), derived::add);
        List<ArtifactDraft> batch = List.of(draft(SRC_ORA), draft(PIPELINE), draft(TGT_MG));
        deriving.apply("alice", batch);
        derived.clear();

        ApplyResult second = deriving.apply("alice", batch);

        assertThat(second.outcomes()).extracting(ArtifactOutcome::change)
                .containsOnly(ArtifactOutcome.Change.UNCHANGED);
        // The pipeline, and only the pipeline: a source and a target have no derived model of their own,
        // and deriving one would file a record under an id that is not a pipeline's.
        assertThat(derived).containsExactly("ora2my_ods");
    }

    @Test
    void aPostCommitRefreshFailureWarnsAndStillRefreshesLaterPipelines() {
        List<String> attempted = new ArrayList<>();
        List<String> refreshed = new ArrayList<>();
        boolean[] fail = {true};
        ValidationDiagnostic advisory = new ValidationDiagnostic("TS0210005", Map.of());
        ApplyService deriving = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                (resources, discovered) -> List.of(advisory), pipeline -> {
                    attempted.add(pipeline);
                    if (fail[0] && pipeline.equals("ora2my_ods")) {
                        throw new TapstateException(ArtifactError.NOT_FOUND, Map.of("id", "missing_model"), null);
                    }
                    refreshed.add(pipeline);
                });
        List<ArtifactDraft> batch = List.of(draft(SRC_ORA), draft(PIPELINE),
                draft(PIPELINE.replace("ora2my_ods", "second_pipeline")), draft(TGT_MG));

        ApplyResult first = deriving.apply("alice", batch);

        assertThat(first.outcomes()).hasSize(4).allSatisfy(outcome ->
                assertThat(outcome.change()).isEqualTo(ArtifactOutcome.Change.CREATED));
        assertThat(store.list()).hasSize(4);
        assertThat(attempted).containsExactly("ora2my_ods", "second_pipeline");
        assertThat(refreshed).containsExactly("second_pipeline");
        assertThat(first.warnings()).hasSize(2).contains(advisory);
        assertThat(first.warnings().get(1)).satisfies(warning -> {
            assertThat(warning.code()).isEqualTo("TS0210016");
            assertThat(warning.params()).containsEntry("pipeline", "ora2my_ods")
                    .containsEntry("causeCode", ArtifactError.NOT_FOUND.code())
                    .containsEntry("causeParams", Map.of("id", "missing_model"));
        });

        fail[0] = false;
        attempted.clear();
        refreshed.clear();
        ApplyResult retried = deriving.apply("alice", batch);

        assertThat(retried.outcomes()).hasSize(4).allSatisfy(outcome ->
                assertThat(outcome.change()).isEqualTo(ArtifactOutcome.Change.UNCHANGED));
        assertThat(retried.warnings()).containsExactly(advisory);
        assertThat(refreshed).containsExactly("ora2my_ods", "second_pipeline");
        assertThat(store.saveCount).isEqualTo(4);
    }

    @Test
    void aProgrammerFailureDuringRefreshIsNotConvertedToAnAdvisory() {
        IllegalStateException bug = new IllegalStateException("broken derivation invariant");
        ApplyService deriving = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                PlanAdvisories.none(), pipeline -> { throw bug; });

        assertThatThrownBy(() -> deriving.apply("alice",
                List.of(draft(SRC_ORA), draft(PIPELINE), draft(TGT_MG)))).isSameAs(bug);
    }

    @Test
    void theNoOpIsKeyedByCanonicalHashNotRawText() {
        // Re-apply the same resource with a different raw config key order. It canonicalizes and hashes
        // identically, so it is still a no-op — the idempotency key is the hash over the canonical form.
        String reordered = """
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mongodb
                config: { auth_source: admin, uri: "mongodb://10.30.0.11:27017/ods" }
                """;
        service.apply("alice", List.of(draft(TGT_MG)));

        ApplyResult second = service.apply("alice", List.of(draft(reordered)));

        assertThat(second.outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UNCHANGED);
        assertThat(store.saveCount).isEqualTo(1);
    }

    @Test
    void reapplyingChangedContentUpdatesAndWritesAgain() {
        String changed = """
                version: tapstate/v1
                kind: source
                id: tgt_mg
                connector: mongodb
                config: { uri: "mongodb://10.30.0.12:27017/ods", auth_source: admin }
                """;
        service.apply("alice", List.of(draft(TGT_MG)));

        ApplyResult second = service.apply("alice", List.of(draft(changed)));

        assertThat(second.outcomes()).singleElement()
                .extracting(ArtifactOutcome::change).isEqualTo(ArtifactOutcome.Change.UPDATED);
        assertThat(store.saveCount).as("changed content writes a second time").isEqualTo(2);
        // The store now holds the changed canonical form (server-as-truth: the last write wins).
        assertThat(new CanonicalWriter().write(store.get("tgt_mg").orElseThrow()))
                .contains("10.30.0.12");
    }

    @Test
    void aMultiResourceBatchUpsertsEachByIdInSubmissionOrder() {
        ApplyResult result = service.apply("alice", List.of(draft(SRC_ORA), draft(PIPELINE), draft(TGT_MG)));

        assertThat(result.outcomes()).extracting(ArtifactOutcome::id)
                .containsExactly("src_ora", "ora2my_ods", "tgt_mg");
        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsOnly(ArtifactOutcome.Change.CREATED);
        assertThat(store.saveCount).isEqualTo(3);
    }

    @Test
    void aMixedBatchWritesOnlyTheChangedAndNewResources() {
        // Seed tgt_mg. Then apply a batch of [tgt_mg unchanged, src_ora new]: only the new resource is
        // written — the no-op is decided per artifact, not per batch.
        service.apply("alice", List.of(draft(TGT_MG)));
        assertThat(store.saveCount).isEqualTo(1);

        ApplyResult result = service.apply("alice", List.of(draft(TGT_MG), draft(SRC_ORA_STANDALONE)));

        assertThat(result.outcomes()).extracting(ArtifactOutcome::id).containsExactly("tgt_mg", "src_ora");
        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.UNCHANGED, ArtifactOutcome.Change.CREATED);
        assertThat(store.saveCount).as("only the new resource is written").isEqualTo(2);
    }

    @Test
    void anInvalidResourceInTheBatchAbortsBeforeAnyWrite() {
        // Validation runs over the whole batch before any upsert, so an invalid member leaves the store
        // untouched — no partial write. This is the validation-failure half of atomic batch; the
        // write-failure half is asserted by aWriteFailureMidBatchLeavesTheStoreUnchanged.
        String bad = TGT_MG + "bogus_field: 1\n";

        Throwable t = catchThrowable(() -> service.apply("alice", List.of(draft(SRC_ORA), draft(bad))));

        assertThat(t).isInstanceOf(DslException.class);
        assertThat(store.saveCount).as("a validation failure writes nothing").isZero();
        assertThat(store.get("src_ora")).isEmpty();
    }

    // ---- atomic batch: a write failure mid-batch rolls the whole batch back ----

    @Test
    void aWriteFailureMidBatchLeavesTheStoreUnchanged() {
        // Both resources are valid, so the batch reaches the write phase; the store then fails on the
        // second write. Because apply hands the whole changed set to one atomic saveAll, the failure
        // rolls the batch back and nothing is stored — not even the first, earlier-ordered resource.
        store.failOnId = "tgt_mg";

        Throwable t = catchThrowable(() -> service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG))));

        assertThat(t).isInstanceOf(RuntimeException.class);
        assertThat(store.get("src_ora")).as("the earlier-ordered write is rolled back, not left partial").isEmpty();
        assertThat(store.get("tgt_mg")).isEmpty();
        assertThat(store.list()).isEmpty();
    }

    @Test
    void applyWritesTheChangedSetAsOneAtomicBatch() {
        // Two new resources in one apply are written as a single atomic batch, not one write per
        // artifact: the store records exactly one batch carrying both ids in submission order.
        service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG)));

        assertThat(store.saveAllBatches).containsExactly(List.of("src_ora", "tgt_mg"));
    }

    // ---- no audit, no execute: apply is an audited write and leaves a record per changed artifact ----

    @Test
    void applyRecordsOneAuditEntryPerChangedArtifactAttributedToItsOwnId() {
        // artifact.apply is a registered audited verb, so the write must leave an audit record — and the
        // record's resourceId names the artifact it changed, so the log answers "who changed which one".
        service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG)));

        assertThat(auditStore.records).hasSize(2);
        assertThat(auditStore.records).allSatisfy(record -> {
            assertThat(record.operationId()).isEqualTo("artifact.apply");
            assertThat(record.principal()).isEqualTo("alice");
        });
        assertThat(auditStore.records).extracting(AuditRecord::resourceId)
                .containsExactly("src_ora", "tgt_mg");
    }

    @Test
    void aVersionCheckedApplyRecordsTheVersionItDeclaredItWasEditing() {
        // Without this the record is byte-identical to a blind overwrite of the same id, so the log
        // cannot answer whether the writer had read what it replaced — which is the question a
        // precondition exists to make answerable in the first place.
        String current = service.apply("alice", List.of(draft(TGT_MG)))
                .outcomes().get(0).contentHash();
        auditStore.records.clear();

        service.apply("alice", List.of(draft(TGT_MG_EDITED, current)));

        assertThat(auditStore.records).singleElement().satisfies(record -> {
            assertThat(record.resourceId()).isEqualTo("tgt_mg");
            assertThat(record.expectedContentHash()).isEqualTo(current);
        });
    }

    @Test
    void anApplyThatDeclaredNoVersionRecordsNone() {
        // The absence has to mean something: a record with no declared version is the unconditional
        // overwrite, and filling in the stored hash here would make every apply look version-checked.
        service.apply("alice", List.of(draft(TGT_MG)));

        assertThat(auditStore.records).singleElement()
                .satisfies(record -> assertThat(record.expectedContentHash()).isNull());
    }

    @Test
    void aBatchRecordsEachArtifactsOwnDeclaredVersionAndNotAnothers() {
        // The drafts are matched to ids by what each one parsed to, not by position in the plan: the
        // plan is built from the validated workspace, whose order is its own. Getting this wrong files
        // one artifact's declared version under a different artifact's record.
        String current = service.apply("alice", List.of(draft(TGT_MG)))
                .outcomes().get(0).contentHash();
        auditStore.records.clear();

        service.apply("alice", List.of(draft(SRC_ORA_STANDALONE), draft(TGT_MG_EDITED, current)));

        assertThat(auditStore.records)
                .extracting(AuditRecord::resourceId, AuditRecord::expectedContentHash)
                .containsExactlyInAnyOrder(
                        tuple("src_ora", null),
                        tuple("tgt_mg", current));
    }

    @Test
    void applyRecordsNoAuditEntryForAnUnchangedArtifact() {
        // The no-op changes nothing, so it is not an auditable effect: re-applying identical content
        // leaves no second record, exactly as it performs no second write.
        service.apply("alice", List.of(draft(TGT_MG)));
        assertThat(auditStore.records).hasSize(1);

        service.apply("alice", List.of(draft(TGT_MG)));

        assertThat(auditStore.records)
                .as("a no-op apply mutates nothing and so records nothing")
                .hasSize(1);
    }

    @Test
    void aMixedBatchRecordsOnlyTheChangedArtifacts() {
        service.apply("alice", List.of(draft(TGT_MG)));
        auditStore.records.clear();

        service.apply("alice", List.of(draft(TGT_MG), draft(SRC_ORA_STANDALONE)));

        assertThat(auditStore.records).extracting(AuditRecord::resourceId)
                .as("the audit log mirrors the write batch — only what actually changed")
                .containsExactly("src_ora");
    }

    @Test
    void anAuditWriteFailureRefusesTheApplyAndLeavesTheStoreUntouched() {
        // No audit, no execute: if the record cannot be written the apply is refused with a coded
        // control.audit-blocked and nothing reaches the artifact store.
        ApplyService refusing = new ApplyService(
                TapstateCatalog::load, store, new AuditGate(new FailingAuditStore(), FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none());

        var failures = new ArrayList<io.tapstate.core.common.TapstateErrorCode>();
        refusing.onPipelineCreationAttempt((retry, pipeline) -> new PipelineDraftService.FirstPublicationAttempt() {
            @Override public void created(PipelineResource definition) {
                throw new AssertionError("an unaudited Pipeline cannot be created");
            }

            @Override public void failed(io.tapstate.core.common.TapstateErrorCode code, Phase phase,
                    PipelineResource definition) {
                failures.add(code);
            }
        });
        Throwable t = catchThrowable(() -> refusing.apply("alice", nestBatch(null)));

        assertThat(t).isInstanceOf(TapstateException.class);
        assertThat(((TapstateException) t).code()).isEqualTo(ControlError.AUDIT_BLOCKED);
        assertThat(store.saveCount).as("an unaudited apply does not execute").isZero();
        assertThat(store.get("tgt_mg")).isEmpty();
        assertThat(failures).containsExactly(ControlError.AUDIT_BLOCKED);
    }

    @Test
    void aNullAuditGateIsRejected() {
        assertThatThrownBy(() -> new ApplyService(
                TapstateCatalog::load, store, null, new EmptySchemaStore(), PlanAdvisories.none(), SchemaDerivation.none()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void aNullSchemaStoreIsRejected() {
        // The row-expression type check is not optional: a service built without a schema store would
        // silently skip it, and skipping it is exactly the state the check exists to end.
        assertThatThrownBy(() -> new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), null, PlanAdvisories.none(), SchemaDerivation.none()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void applyExcludesUnchangedResourcesFromTheWriteBatch() {
        // Seed tgt_mg, then apply [tgt_mg unchanged, src_ora new]: the one atomic batch carries only the
        // new resource — the unchanged one is not rewritten.
        service.apply("alice", List.of(draft(TGT_MG)));

        service.apply("alice", List.of(draft(TGT_MG), draft(SRC_ORA_STANDALONE)));

        assertThat(store.saveAllBatches).containsExactly(List.of("tgt_mg"), List.of("src_ora"));
    }

    @Test
    void anAllNoOpBatchPerformsNoWrite() {
        // A batch whose every member is unchanged writes nothing: the changed set is empty, so the one
        // atomic batch apply performs carries no resources.
        service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG)));
        int writesAfterSeed = store.saveCount;

        ApplyResult result = service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG)));

        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsOnly(ArtifactOutcome.Change.UNCHANGED);
        assertThat(store.saveCount).as("a wholly-unchanged batch writes nothing further").isEqualTo(writesAfterSeed);
    }

    // ---- the advisory channel: findings that inform the author without refusing the batch ----

    @Test
    void aPlannedBatchCarriesTheAdvisoryFindingsAndStillPreparesEveryArtifact() {
        ApplyService advised = advisedBy(reporting(WIDE_NAMESPACE));

        ApplyPlan plan = advised.plan(List.of(draft(TGT_MG), draft(SRC_ORA_STANDALONE)));

        assertThat(plan.warnings()).containsExactly(WIDE_NAMESPACE);
        assertThat(plan.artifacts()).extracting(PreparedArtifact::id)
                .as("an advisory finding is a note, not a refusal — the batch is planned in full")
                .containsExactly("tgt_mg", "src_ora");
    }

    @Test
    void validationReportsAdvisoryFindingsApartFromTheDiagnostics() {
        // The two lists answer different questions — "why was this refused" and "what should you know
        // about a batch that was not". A caller must never have to read a severity field to tell them
        // apart, so a finding lands in warnings and leaves valid / diagnostics untouched.
        ApplyService advised = advisedBy(reporting(WIDE_NAMESPACE));

        ArtifactValidationResult result = advised.validate(List.of(draft(TGT_MG)));

        assertThat(result.valid()).as("a finding never invalidates the batch").isTrue();
        assertThat(result.diagnostics()).as("a finding is not merged into the refusal reasons").isEmpty();
        assertThat(result.warnings()).containsExactly(WIDE_NAMESPACE);
    }

    @Test
    void applyCarriesTheAdvisoryFindingsAndStillWritesTheBatch() {
        ApplyService advised = advisedBy(reporting(WIDE_NAMESPACE));

        ApplyResult result = advised.apply("alice", List.of(draft(TGT_MG)));

        assertThat(result.warnings()).containsExactly(WIDE_NAMESPACE);
        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.CREATED);
        assertThat(store.get("tgt_mg")).as("a warned apply is still an apply").isPresent();
    }

    @Test
    void aRefusedBatchIsNeverReviewedForAdvisoryFindings() {
        // There is no plan to review when validation failed, and the refusal is already the message. A
        // rule that ran anyway would be judging half-parsed resources and would bury the actual reason.
        List<List<Resource>> reviewed = new ArrayList<>();
        ApplyService advised = advisedBy((resources, tablesBySource) -> {
            reviewed.add(resources);
            return List.of(WIDE_NAMESPACE);
        });

        ArtifactValidationResult result = advised.validate(List.of(draft(TGT_MG + "bogus_field: 1\n")));

        assertThat(result.valid()).isFalse();
        assertThat(result.diagnostics()).extracting(ValidationDiagnostic::code)
                .containsExactly("TS0010002");
        assertThat(result.warnings()).as("a batch that was refused carries no advisory findings").isEmpty();
        assertThat(reviewed).as("the advisory pass is not reached at all").isEmpty();
    }

    @Test
    void anAssemblyWithNoAdvisoryRulesReportsNoWarningsAnywhere() {
        // The positive control for the three cases above: the same batches, reviewed by the no-op pass,
        // report nothing — so a populated warnings list can only have come from the advisory rules.
        assertThat(service.plan(List.of(draft(TGT_MG))).warnings()).isEmpty();
        assertThat(service.validate(List.of(draft(TGT_MG))).warnings()).isEmpty();
        assertThat(service.apply("alice", List.of(draft(TGT_MG))).warnings()).isEmpty();
    }

    @Test
    void aNullAdvisoryPassIsRejected() {
        // A service built without one would silently answer "nothing to report" for every batch, which
        // is indistinguishable from a clean batch — the assembly must name the no-op pass to get it.
        assertThatThrownBy(() -> new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(), null, SchemaDerivation.none()))
                .isInstanceOf(NullPointerException.class);
    }

    /** A stand-in advisory rule that reports the same findings for every batch it is handed. */
    private static PlanAdvisories reporting(ValidationDiagnostic... findings) {
        return (resources, tablesBySource) -> List.of(findings);
    }

    /** The service under test, wired to one advisory pass instead of the default no-op. */
    private ApplyService advisedBy(PlanAdvisories advisories) {
        return new ApplyService(
                TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK), new EmptySchemaStore(),
                advisories, SchemaDerivation.none());
    }

    // ---- optimistic concurrency: an optional per-draft precondition on apply ----

    @Test
    void applyWithoutAPreconditionBehavesExactlyAsItDidBefore() {
        // The compatibility case: an existing caller passes no hash and keeps overwriting whatever is
        // stored. Without this, adding the precondition could silently start refusing today's callers.
        service.apply("alice", List.of(draft(TGT_MG)));

        ApplyResult result = service.apply("alice", List.of(draft(TGT_MG_EDITED)));

        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.UPDATED);
        assertThat(stored("tgt_mg")).isEqualTo(canonicalOf(TGT_MG_EDITED));
    }

    @Test
    void applyWithTheCurrentPreconditionUpdatesTheArtifact() {
        String current = service.apply("alice", List.of(draft(TGT_MG)))
                .outcomes().get(0).contentHash();

        ApplyResult result = service.apply("alice", List.of(draft(TGT_MG_EDITED, current)));

        assertThat(result.outcomes()).extracting(ArtifactOutcome::change)
                .containsExactly(ArtifactOutcome.Change.UPDATED);
        assertThat(stored("tgt_mg")).isEqualTo(canonicalOf(TGT_MG_EDITED));
    }

    @Test
    void applyWithAStalePreconditionIsRefusedWithTheStoredBytesUnchanged() {
        service.apply("alice", List.of(draft(TGT_MG)));
        String before = stored("tgt_mg");
        int writesBefore = store.saveCount;

        assertThatThrownBy(() -> service.apply("alice", List.of(draft(TGT_MG_EDITED, "0".repeat(64)))))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT);
                    assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of("id", "tgt_mg"));
                });
        assertThat(stored("tgt_mg"))
                .as("a refused apply leaves the stored canonical bytes exactly as they were")
                .isEqualTo(before);
        assertThat(store.saveCount).isEqualTo(writesBefore);
    }

    @Test
    void oneStaleDraftRefusesTheWholeBatchIncludingItsValidSiblings() {
        service.apply("alice", List.of(draft(TGT_MG)));
        int writesBefore = store.saveCount;

        assertThatThrownBy(() -> service.apply("alice", List.of(
                draft(SRC_ORA_STANDALONE), draft(TGT_MG_EDITED, "0".repeat(64)))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT));
        assertThat(store.get("src_ora"))
                .as("the batch is one closure, so a sibling of a stale draft is not written either")
                .isEmpty();
        assertThat(store.saveCount).isEqualTo(writesBefore);
    }

    @Test
    void aPreconditionOnAnArtifactThatIsNotStoredIsRefusedAsNotFound() {
        assertThatThrownBy(() -> service.apply("alice", List.of(draft(TGT_MG, "0".repeat(64)))))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ArtifactError.NOT_FOUND);
                    assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of("id", "tgt_mg"));
                });
        assertThat(store.saveCount).isZero();
    }

    @Test
    void aWriterThatLandsAfterThePreconditionWasComparedStillRefusesTheApply() {
        // The lost update the precondition exists to prevent, in the shape it actually happens in: not
        // "the version was already stale when the author submitted" — plan() catches that — but "it went
        // stale while this apply was validating". plan() runs a whole workspace validation and a schema
        // read between its comparison and the write, so the window is wide enough to lose a real edit.
        //
        // This is what discriminates a precondition that is only checked from one that is enforced: an
        // unconditional batch write passes every other test in this class and fails only this one.
        String readByBoth = service.apply("alice", List.of(draft(TGT_MG))).outcomes().get(0).contentHash();
        Resource alicesEdit = new DslParser().parse(TGT_MG_EDITED);
        store.concurrentWriter = () -> store.landDirectly(alicesEdit);

        assertThatThrownBy(() -> service.apply("bob", List.of(draft(TGT_MG_EDITED_AGAIN, readByBoth))))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT);
                    assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of("id", "tgt_mg"));
                });
        assertThat(stored("tgt_mg"))
                .as("the edit that landed first survives; the loser is refused rather than silently dropped")
                .isEqualTo(canonicalOf(TGT_MG_EDITED));
    }

    @Test
    void aPartialSourceApplyRefusesToOverwriteAConcurrentConnectionChange() {
        // A partial Source edit copies omitted fields from the stored version. Even without a caller-
        // declared hash, the copied fields must be guarded by an atomic precondition.
        service.apply("alice", List.of(draft(TGT_MG)));
        Resource alicesEdit = new DslParser().parse(TGT_MG_EDITED);
        store.concurrentWriter = () -> store.landDirectly(alicesEdit);

        assertThatThrownBy(() -> service.apply("bob", List.of(draft(TGT_MG_EDITED_AGAIN))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ArtifactError.VERSION_CONFLICT));

        assertThat(stored("tgt_mg")).isEqualTo(canonicalOf(TGT_MG_EDITED));
    }

    @Test
    void typedPipelineCreateRefusesWhenItsSourceChangesAfterWorkspaceValidation() {
        service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG)));
        Resource sourceEdit = new DslParser().parse(SRC_ORA.replace("10.20.0.15", "10.20.0.16"));
        store.concurrentWriter = () -> store.landDirectly(sourceEdit);

        ArtifactWriteResult result = service.create("bob", new DslParser().parse(PIPELINE));

        assertThat(result.write().appliedSuccessfully()).isFalse();
        assertThat(result.write().refusedId()).isEqualTo("src_ora");
        assertThat(result.write().refusal()).isEqualTo(ArtifactMutation.VERSION_CONFLICT);
        assertThat(store.get("ora2my_ods")).isEmpty();
        assertThat(stored("src_ora")).isEqualTo(canonicalOf(SRC_ORA.replace("10.20.0.15", "10.20.0.16")));
    }

    @Test
    void offlinePlanningIgnoresStoredArtifactsOutsideTheSubmittedClosure() {
        store.landDirectly(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: stale_pipeline
                source: missing_source
                serve: { from: /.*/ }
                """));

        ApplyPlan plan = service.plan(List.of(draft(TGT_MG)));

        assertThat(plan.artifacts()).extracting(PreparedArtifact::id).containsExactly("tgt_mg");
        assertThat(plan.workspacePreconditions()).isEmpty();
    }

    @Test
    void typedCreateDoesNotConflictWithAnUnrelatedArtifactEdit() {
        service.apply("alice", List.of(draft(SRC_ORA), draft(TGT_MG)));
        Resource unrelated = new DslParser().parse(PIPELINE.replace("ora2my_ods", "unrelated_pipeline"));
        store.landDirectly(unrelated);
        Resource unrelatedEdit = new DslParser().parse(
                PIPELINE.replace("ora2my_ods", "unrelated_pipeline")
                        .replace("snapshot_and_cdc", "cdc_only"));
        store.concurrentWriter = () -> store.landDirectly(unrelatedEdit);
        SourceResource created = (SourceResource) new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: new_source
                connector: mysql
                config: { host: localhost, database: inventory, username: reader }
                """);

        ArtifactWriteResult result = service.create("bob", created);

        assertThat(result.write().appliedSuccessfully()).isTrue();
        assertThat(store.get("new_source")).contains(created);
    }

    @Test
    void validateReportsAStalePreconditionAsADiagnosticRatherThanThrowing() {
        service.apply("alice", List.of(draft(TGT_MG)));

        ArtifactValidationResult result = service.validate(
                List.of(draft(TGT_MG_EDITED, "0".repeat(64))));

        assertThat(result.valid()).isFalse();
        assertThat(result.diagnostics()).singleElement().satisfies(diagnostic ->
                assertThat(diagnostic.code()).isEqualTo("TS0240003"));
    }

    // ---- fixtures ----

    /** A stand-in finding, shaped like the capacity precheck's: a code plus the named subject it is about. */
    private static final ValidationDiagnostic WIDE_NAMESPACE =
            new ValidationDiagnostic("nest.resident-demand-over-budget", Map.of("path", "orders.items"));

    private static final String SRC_ORA = """
            version: tapstate/v1
            kind: source
            id: src_ora
            connector: oracle
            config: { host: 10.20.0.15, port: 1521, service_name: ORCL,
                      username: cdc_user, password: Ora_2026 }
            mode: cdc
            tables: [ ORDERS, ORDER_ITEMS, CUSTOMERS ]
            """;

    @Test
    void changedSharedDefinitionsReverifyMatchFieldConsumers() {
        var verified = new ArrayList<String>();
        var capturedViewStores = new ArrayList<Boolean>();
        var derivation = new SchemaDerivation() {
            @Override
            public void derive(String pipelineId) {}

            @Override
            public boolean sameTargetDatabase(SourceResource original, SourceResource replacement) {
                return original.config().get("uri").equals(replacement.config().get("uri"));
            }

            @Override
            public void validateMatchFields(PipelineResource pipeline, PublishedInputs inputs) {
                verified.add(pipeline.id());
                capturedViewStores.add(inputs.definitions().containsKey("atlas-store"));
            }
        };
        var checked = new ApplyService(TapstateCatalog::load, store, new AuditGate(auditStore, FIXED_CLOCK),
                new EmptySchemaStore(), PlanAdvisories.none(), derivation);
        String src = """
                version: tapstate/v1
                kind: source
                id: src_mysql
                connector: mysql
                config: { host: 10.0.0.1 }
                mode: cdc
                tables: [orders]
                """;
        String mongo = """
                version: tapstate/v1
                kind: source
                id: tgt_mongo
                connector: mongodb
                config: { uri: 'mongodb://a/orders' }
                """;
        String atlasStore = """
                version: tapstate/v1
                kind: source
                id: atlas-store
                connector: mongodb
                config: { uri: 'mongodb://a/orders' }
                """;
        String map = """
                version: tapstate/v1
                kind: transform
                id: shared_map
                type: map
                fields: { num: "$id" }
                """;
        String serve = """
                version: tapstate/v1
                kind: serve
                id: shared_serve
                sync: [{ id: out, source: tgt_mongo, match_fields: [num] }]
                """;
        String view = """
                version: tapstate/v1
                kind: view
                id: shared_view
                primary_key: id
                storage: { warm: { collection: view_orders } }
                """;
        String consumer = """
                version: tapstate/v1
                kind: pipeline
                id: keyed_consumer
                source: src_mysql
                transforms: [{ id: mapped, use: shared_map, from: src_mysql.orders }]
                view: { use: shared_view, from: mapped }
                serve: { use: shared_serve, from: mapped }
                """;
        checked.apply("alice", List.of(draft(src), draft(mongo), draft(atlasStore), draft(map), draft(serve), draft(view), draft(consumer)));
        verified.clear();
        capturedViewStores.clear();

        // Editing ViewResource storage or primary_key reverifies the ViewBlock.Use consumer and includes the view store.
        checked.plan(List.of(draft(view.replace("view_orders", "orders"))));
        assertThat(verified).containsExactly("keyed_consumer");
        assertThat(capturedViewStores).containsExactly(true);

        verified.clear();
        checked.plan(List.of(draft(view.replace("primary_key: id", "primary_key: num"))));
        assertThat(verified).containsExactly("keyed_consumer");

        // Unchanged ViewResource / ServeResource / TransformResource metadata edits skip consumer re-verification.
        verified.clear();
        checked.plan(List.of(
                draft(view.replace("id: shared_view", "id: shared_view\nmetadata: { description: d }")),
                draft(serve.replace("id: shared_serve", "id: shared_serve\nmetadata: { description: d }")),
                draft(map.replace("id: shared_map", "id: shared_map\nmetadata: { description: d }"))));
        assertThat(verified).isEmpty();

        // Changed ServeResource, TransformResource, and moved target SourceResource each reverify the consumer.
        checked.plan(List.of(draft(serve.replace("[num]", "[id]"))));
        assertThat(verified).containsExactly("keyed_consumer");

        verified.clear();
        checked.plan(List.of(draft(map.replace("$id", "$other"))));
        assertThat(verified).containsExactly("keyed_consumer");

        verified.clear();
        checked.plan(List.of(draft(mongo.replace("a/orders", "b/archive"))));
        assertThat(verified).containsExactly("keyed_consumer");
    }

    // The same oracle source with no pipeline referencing it — a standalone resource for batch tests.
    private static final String SRC_ORA_STANDALONE = SRC_ORA;

    // TGT_MG after an edit: same id, one changed connection field, so it is an update rather than a no-op.
    private static final String TGT_MG_EDITED = """
            version: tapstate/v1
            kind: source
            id: tgt_mg
            connector: mysql
            config: { host: 10.30.0.9, username: writer, password: My_2026 }
            """;

    // A third version of the same id, so two authors' edits can be told apart in the store.
    private static final String TGT_MG_EDITED_AGAIN = """
            version: tapstate/v1
            kind: source
            id: tgt_mg
            connector: mysql
            config: { host: 10.30.0.11, username: writer, password: My_2026 }
            """;

    private static final String PIPELINE = """
            version: tapstate/v1
            kind: pipeline
            id: ora2my_ods
            source: src_ora
            settings: { read_mode: snapshot_and_cdc }
            serve:
              from: /.*/
              sync:
                - id: my_ods
                  source: tgt_mg
                  write_mode: upsert
                  ddl: apply
            """;

    /**
     * An in-memory {@link ArtifactStore} that mirrors the Mongo store's canonical round-trip — it holds
     * each artifact as its canonical text and reconstructs it on read through the parser — and models
     * the store's atomic batch write: {@code saveAll} stages the whole batch and commits it only if none
     * of it is the injected poison id, so a mid-batch failure leaves nothing written, exactly as the
     * real transaction does. It records each batch (by id) and counts resources written so a test can
     * assert the write set and that a no-op performs no store write.
     */
    private static final class RecordingArtifactStore implements ArtifactStore {

        private final CanonicalWriter writer = new CanonicalWriter();
        private final DslParser parser = new DslParser();
        private final Map<String, String> byId = new LinkedHashMap<>();
        private final List<String> unreadable = new ArrayList<>();
        private final List<List<String>> saveAllBatches = new ArrayList<>();
        private int saveCount = 0;
        private String failOnId = null;
        /** A writer that commits between the plan's comparison and this store's write. */
        private Runnable concurrentWriter = null;
        private Runnable afterRead = null;

        @Override
        public void saveAll(List<Resource> artifacts) {
            saveAll(artifacts, Map.of());
        }

        @Override
        public synchronized ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) {
            if (concurrentWriter != null) {
                Runnable other = concurrentWriter;
                concurrentWriter = null;
                other.run();
            }
            for (ArtifactWrite write : writes) {
                for (Map.Entry<String, String> precondition : write.readPreconditions().entrySet()) {
                    String canonical = byId.get(precondition.getKey());
                    if (canonical == null || !storedHash(canonical).equals(precondition.getValue())) {
                        return ArtifactBatchWrite.refused(precondition.getKey(), ArtifactMutation.VERSION_CONFLICT);
                    }
                }
            }
            for (ArtifactWrite write : writes) {
                if (write.intent() == ArtifactWrite.Intent.CREATE_ONLY && byId.containsKey(write.resource().id())) {
                    return ArtifactBatchWrite.refused(write.resource().id(), ArtifactMutation.ALREADY_EXISTS);
                }
                if (write.intent() == ArtifactWrite.Intent.REPLACE_ONLY) {
                    String canonical = byId.get(write.resource().id());
                    if (canonical == null) {
                        return ArtifactBatchWrite.refused(write.resource().id(), ArtifactMutation.NOT_FOUND);
                    }
                    if (!storedHash(canonical).equals(write.expectedContentHash())) {
                        return ArtifactBatchWrite.refused(write.resource().id(), ArtifactMutation.VERSION_CONFLICT);
                    }
                }
            }
            Map<String, String> staged = new LinkedHashMap<>();
            for (ArtifactWrite write : writes) {
                if (write.resource().id().equals(failOnId)) {
                    throw new RuntimeException("simulated store write failure at " + failOnId);
                }
                staged.put(write.resource().id(), writer.write(write.resource()));
            }
            byId.putAll(staged);
            unreadable.removeAll(staged.keySet());
            saveCount += writes.size();
            saveAllBatches.add(writes.stream().map(write -> write.resource().id()).toList());
            return ArtifactBatchWrite.applied();
        }

        @Override
        public Optional<String> saveAll(List<Resource> artifacts, Map<String, String> expectedContentHashes) {
            // The other writer lands here: after the caller planned against what it read, before this
            // write compares. Modelling it inside the store is the only place it can go — that is
            // precisely the window an outside-the-write comparison leaves open.
            if (concurrentWriter != null) {
                Runnable other = concurrentWriter;
                concurrentWriter = null;
                other.run();
            }
            // The comparison is part of the write, not a step before it: a declared version that no
            // longer names the stored bytes refuses the whole batch and stages nothing.
            for (Map.Entry<String, String> expected : expectedContentHashes.entrySet()) {
                String canonical = byId.get(expected.getKey());
                if (canonical == null || !storedHash(canonical).equals(expected.getValue())) {
                    return Optional.of(expected.getKey());
                }
            }
            // Atomic: stage the whole batch, then commit it in one step — but if any member is the
            // injected poison, fail before committing anything, so no partial batch survives.
            Map<String, String> staged = new LinkedHashMap<>();
            for (Resource artifact : artifacts) {
                if (artifact.id().equals(failOnId)) {
                    throw new RuntimeException("simulated store write failure at " + failOnId);
                }
                staged.put(artifact.id(), writer.write(artifact));
            }
            byId.putAll(staged);
            unreadable.removeAll(staged.keySet());
            saveCount += artifacts.size();
            saveAllBatches.add(artifacts.stream().map(Resource::id).toList());
            return Optional.empty();
        }

        /**
         * The stored version identity for a stored body: taken over the structure the canonical text
         * describes, not over the text. Hashing the text here would let the fake agree with a caller
         * that also hashed text, and the store this fake stands in for would agree with neither.
         */
        private String storedHash(String canonical) {
            return CanonicalHash.of(parser.parse(canonical));
        }

        /** Commits {@code canonical} for {@code id} directly, as another author's apply would. */
        void landDirectly(Resource artifact) {
            byId.put(artifact.id(), writer.write(artifact));
            unreadable.remove(artifact.id());
        }

        @Override
        public Optional<Resource> get(String id) {
            if (unreadable.contains(id)) {
                throw unreadable(id);
            }
            String canonical = byId.get(id);
            if (afterRead != null) {
                Runnable other = afterRead;
                afterRead = null;
                other.run();
            }
            return canonical == null ? Optional.empty() : Optional.of(parser.parse(canonical));
        }

        @Override
        public List<Resource> list() {
            if (!unreadable.isEmpty()) {
                throw unreadable(unreadable.getFirst());
            }
            List<Resource> resources = new ArrayList<>();
            for (String canonical : byId.values()) {
                resources.add(parser.parse(canonical));
            }
            return resources;
        }

        @Override
        public List<StoredArtifactRecord> listStored() {
            List<StoredArtifactRecord> rows = new ArrayList<>();
            for (Map.Entry<String, String> entry : byId.entrySet()) {
                Resource resource = parser.parse(entry.getValue());
                rows.add(unreadable.contains(entry.getKey())
                        ? new StoredArtifactRecord(
                                resource.id(), resource.kind(), null, CanonicalHash.of(resource), false)
                        : StoredArtifactRecord.of(resource));
            }
            return List.copyOf(rows);
        }

        void makeUnreadable(String id) {
            if (!byId.containsKey(id)) {
                throw new IllegalArgumentException("no stored artifact " + id);
            }
            unreadable.add(id);
        }

        private static TapstateException unreadable(String id) {
            return new TapstateException(
                    IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", "settings"), null);
        }
    }
}
