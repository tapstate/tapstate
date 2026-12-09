package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CdcCompiledInputsTest {
    private final DslParser parser = new DslParser();
    private final InMemoryStorePort stores = new InMemoryStorePort();

    @Test
    void filterRetractionUsesUpdateEvidenceEvenIfTheSourceDoesNotEmitDeletes() {
        var subjects = compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "after.category == 'retained'" }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).hasSize(1);
        var input = subjects.getFirst();
        assertThat(input.selection().sourceId()).isEqualTo("src");
        assertThat(input.table()).isEqualTo("orders");
        assertThat(input.requirement().event()).isEqualTo(Op.UPDATE);
        assertThat(input.requirement().path()).contains("id", "category");
        assertThat(CdcStartEvidence.evaluate(input.requirement().requirement(), input.requirement().pathEvidence(),
                false, CdcEventCapability.Emission.UNKNOWN,
                new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE)))
                .isEqualTo(CdcStartEvidence.Decision.BLOCK);
    }

    @Test
    void anOperationOnlyFilterDoesNotInventAnOldValueRequirement() {
        assertThat(compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "op == 'u'" }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """)).isEmpty();
    }

    @Test
    void anUnprovenPredicateCannotTurnMissingImagesIntoAHardRefusal() {
        var subjects = compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "after.category == after.category" }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).singleElement().satisfies(input -> {
            assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.UNKNOWN);
            assertThat(CdcStartEvidence.evaluate(input.requirement().requirement(), input.requirement().pathEvidence(),
                    false, CdcEventCapability.Emission.UNKNOWN,
                    new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE)))
                    .isEqualTo(CdcStartEvidence.Decision.WARN);
        });
    }

    @Test
    void softDeleteNeedsTheSourceRowIdentityAndDefaultSyncDoesNotAddAnUpdateRequirement() {
        var subjects = compile("""
                transforms:
                  - { id: guarded, type: map, from: orders, soft_delete: deleted }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).singleElement().satisfies(input -> {
            assertThat(input.requirement().event()).isEqualTo(Op.DELETE);
            assertThat(input.requirement().path()).isEqualTo("id");
            assertThat(input.requirement().requirement()).isEqualTo(CdcStartEvidence.Requirement.OLD_COLUMNS);
        });
    }

    @Test
    void defaultKeyedSyncNeedsOldIdentityOnlyForDelete() {
        assertThat(compile("""
                serve:
                  from: orders
                  sync: [{ source: sink, write_mode: upsert }]
                """)).singleElement().satisfies(input -> {
            assertThat(input.requirement().event()).isEqualTo(Op.DELETE);
            assertThat(input.requirement().path()).isEqualTo("id");
        });
    }

    @Test
    void appendSyncDoesNotRequireOldIdentity() {
        assertThat(compile("""
                serve:
                  from: orders
                  sync: [{ source: sink, write_mode: append }]
                """)).isEmpty();
    }

    private List<StoreBackedDagSource.CdcStartInput> compile(String body) {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: fixture
                tables: [orders]
                """));
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: sink
                connector: fixture
                """));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: orders_flow
                source: src
                """ + body);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var table = new SourceTable("orders",
                List.of(new SourceField("id", "integer"), new SourceField("category", "string", io.tapstate.core.common.TapstateType.STRING)),
                List.of("id"), List.of());
        var reader = new StoreBackedDagSource(stores, NestSettings.defaults(), stores.artifacts());
        return reader.cdcStartInputs(pipeline, stores.artifacts(), ignored -> new SourceModel(List.of(table)), scope);
    }
}
