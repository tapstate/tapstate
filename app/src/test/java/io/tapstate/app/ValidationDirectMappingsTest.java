package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class ValidationDirectMappingsTest {
    @Test void fullCountWithoutAReservationRefusesBeforeProbing() {
        var saved = saved("serve: {from: input.orders, sync: [{id: out, source: target}]}",
                List.of("orders"), List.of("orders"), false);
        var configuration = org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class);
        var connector = org.mockito.Mockito.mock(io.tapstate.adapters.pdk.ConnectorProvisioner.class);
        var metadata = new NativeValidationMetadata(configuration, org.mockito.Mockito.mock(ValidationMemberResources.Member.class),
                connector, java.time.Clock.systemUTC());
        var startup = new NativeValidationStartup(org.mockito.Mockito.mock(io.tapstate.runtime.engine.Engine.class),
                org.mockito.Mockito.mock(ValidationPipelineInitials.class), configuration,
                org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class),
                new CacheBusinessScope("cluster", 1, "cache"), () -> {}, metadata);
        var spec = new ValidationRunSpec(saved.original().task().comparison(), ValidationMode.FULL, ValidationMethod.COUNT);
        assertThatThrownBy(() -> startup.inspect(saved, spec)).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
            assertThat(failure.args()).containsEntry("field", "metadata.startupMetadata");
        });
        org.mockito.Mockito.verifyNoInteractions(configuration, connector);
    }

    @Test void multipleDirectTablesUseTheSavedRenameRulesAndIndependentPhysicalMetadata() {
        var saved=saved("serve: { from: [input.orders, input.items], sync: [{ id: out, source: target, rename: { prefix: checked_ } }] }",
                List.of("orders","items"),List.of("checked_orders","checked_items"),false);
        var compiled=ValidationDirectMappings.compile(saved,ValidationDirectMappingsTest::metadata);
        assertThat(compiled).extracting(m->m.original().source().table()).containsExactly("orders","items");
        assertThat(compiled).extracting(m->m.targetModel().name()).containsExactly("checked_orders","checked_items");
        assertThat(compiled.toString()).doesNotContain("secret","password");
        assertThat(compiled.getFirst().source().config()).containsEntry("password","source-secret");
    }
    @Test
    void directValidationUsesTheWritersMappingBeforeReplacement() {
        java.util.Map.of("map: {input.orders: archive}", "archive",
                "map: {input.orders: archive, orders: physical}", "physical",
                "map: {input.orders: archive}, literalTables: [input.orders]", "invoices").forEach((rule, destination) -> {
            var saved = saved("serve: {from: input.orders, sync: [{id: out, source: target, rename: {"
                    + rule + ", replace: {from: orders, to: invoices}}}]}", List.of("orders"), List.of(destination), false);
            assertThat(ValidationDirectMappings.declare(saved)).hasSize(1);
        });
    }

    @Test
    void unqualifiedRoutesCannotGuessBetweenAliases() {
        var rule = new RenameSpec(Map.of("right.orders", "archive"), null, null, null);
        var sink = new SyncElement("out", "target", null, rule, null);
        var aliases = List.<SourceRef>of(new SourceRef.Spec("input", null, null, "left", null),
                new SourceRef.Spec("input", null, null, "right", null));
        for (var order : List.of(aliases, aliases.reversed())) {
            var flow = new PipelineResource("flow", null, order, null, null, null, null, null);
            var right = new ValidationDeclarations.Route("input", "orders", FromRef.literal("right.orders"), List.of());
            assertThat(ValidationSelectedDeclarations.directTable(flow, right, "orders", sink)).isEqualTo("archive");
            for (var ref : List.of(FromRef.regex(".*orders"), FromRef.literal("orders"))) {
                var route = new ValidationDeclarations.Route("input", "orders", ref, List.of());
                assertThatThrownBy(() -> ValidationSelectedDeclarations.directTable(flow, route, "orders", sink))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                            assertThat(failure.args()).containsEntry("field", "selection.sourceScope");
                        });
            }
        }
    }

    @Test
    void eitherQualifiedRouteMayOwnASavedDestination() {
        for (String refs : List.of("[left.orders, right.orders]", "[right.orders, left.orders]")) {
            var task = saved("serve: {from: " + refs + ", sync: [{id: out, source: target, rename: {map: {left.orders: archive}}}]}",
                    List.of("orders", "orders"), List.of("orders", "archive"), false, false,
                    "[{id: input, as: left}, {id: input, as: right}]");
            assertThat(ValidationDirectMappings.declare(task)).hasSize(2);
            var inputs = task.original();
            var spec = inputs.task().comparison();
            var declarations = new ValidationTaskStore.DeclarationInputs(new ValidationTaskStore.Selection("flow", List.of("out")),
                    5, spec.dependencyHashes(), inputs.canonicalResources(), UUID.randomUUID());
            var choices = spec.mappings().stream().map(m -> new ValidationSelectedDeclarations.Choice(
                    m.mappingId(), m.outputId(), m.source().sourceId(), m.source().table())).toList();
            assertThatThrownBy(() -> ValidationSelectedDeclarations.preflight(declarations, choices))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("targetTableScope");
            var requestChoices = spec.mappings().stream().map(m -> new io.tapstate.runtime.probe.ValidationEvaluation.Choice(
                    m.mappingId(), m.outputId(), m.source().sourceId(), m.source().table())).toList();
            var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
            var inspected = new IllegalStateException("inspected");
            org.mockito.Mockito.doAnswer(call -> {
                var scope = ValidationSelectedDeclarations.preflight(declarations, call.getArgument(1));
                assertThat(scope.mappings()).extracting(m -> m.mapping().target().table()).containsExactly("orders", "archive");
                throw inspected;
            }).when(reader).inspect(org.mockito.Mockito.any(), org.mockito.Mockito.anyList(), org.mockito.Mockito.any(),
                    org.mockito.Mockito.anyMap(), org.mockito.Mockito.any(), org.mockito.Mockito.anyBoolean());
            for (boolean refresh : List.of(false, true)) {
                var request = new io.tapstate.runtime.probe.ValidationEvaluation.Request(declarations.selection(), requestChoices,
                        ValidationMethod.COUNT, Map.of(), spec, java.time.Instant.now().plusSeconds(5), refresh, ValidationMethod.COUNT);
                assertThatThrownBy(() -> new NativeValidationEvaluation(reader).evaluate(request)).isSameAs(inspected);
            }
            var checked = ValidationSelectedDeclarations.preflight(declarations,
                    spec.mappings().stream().map(ValidationSelectedDeclarations.Choice::saved).toList());
            assertThat(checked.mappings()).extracting(m -> m.mapping().target().table()).containsExactly("orders", "archive");
        }
    }

    @Test
    void bareValidationUsesTheResolvedAlias() {
        var task = saved("serve: {from: orders, sync: [{id: out, source: target, rename: {map: {local.orders: archive}}}]}",
                List.of("orders"), List.of("archive"), false, false, "[{id: input, as: local}]");
        assertThat(ValidationDirectMappings.declare(task)).hasSize(1);
    }

    @Test
    void nativeValidationResolvesQualifiedAliasesOfTheSamePhysicalSource() {
        var saved = saved("serve: { from: [root_input.orders, child_input.items], sync: [{ id: out, source: target }] }",
                List.of("orders", "items"), List.of("orders", "items"), false, false,
                "[{id: input, as: root_input}, {id: input, as: child_input}]");

        var declarations = ValidationDirectMappings.declare(saved);
        ValidationDirectMappings.requireObservedSourceTable(declarations.getFirst(), "orders");
        assertThat(ValidationDirectMappings.compile(saved, ValidationDirectMappingsTest::metadata))
                .extracting(mapping -> mapping.sourceModel().name()).containsExactly("orders", "items");
    }

    @Test void transformationsAreRefusedBeforeAnyIndependentReadIncludingCount() {
        var saved=saved("""
                transforms:
                  - { id: filtered, from: input.orders, type: filter, expr: 'true' }
                serve: { from: filtered, sync: [{ id: out, source: target }] }
                """,List.of("orders"),List.of("orders"),false);
        var reads=new AtomicInteger();
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,table->{reads.incrementAndGet();return metadata(table);}))
                .isInstanceOfSatisfying(TapstateException.class,failed->{
                    assertThat(failed.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                    assertThat(failed.args()).containsEntry("node","filtered");
                });
        assertThat(reads).hasValue(0);
    }
    @Test void twoTablesCannotBecomeAnUnmodeledFanInAtOnePhysicalTarget(){
        var saved=saved("serve: { from: [input.orders, input.items], sync: [{ id: out, source: target, rename: { map: {orders: joined, items: joined} } }] }",
                List.of("orders","items"),List.of("joined","joined"),false);
        var reads=new AtomicInteger();
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,table->{reads.incrementAndGet();return metadata(table);}))
                .isInstanceOfSatisfying(TapstateException.class,failure->{
                    assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                    assertThat(failure.args()).containsEntry("rule","direct.target-fan-in");
                });
        assertThat(reads).hasValue(0);
    }
    @Test void selectingOnlyOneTableDoesNotHideAnotherDeclaredContributorToItsTarget(){
        var saved=saved("serve: { from: [input.orders, input.items], sync: [{ id: out, source: target, rename: { map: {orders: joined, items: joined} } }] }",
                List.of("orders"),List.of("joined"),false);
        var reads=new AtomicInteger();
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,table->{reads.incrementAndGet();return metadata(table);}))
                .isInstanceOfSatisfying(TapstateException.class,failure->assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
        assertThat(reads).hasValue(0);
    }
    @Test void everySelectedMappingIsPreflightedBeforeTheFirstMetadataRead() {
        var saved=saved("""
                view: { id: view_out, from: input.orders, primary_key: id }
                serve: { from: input.orders, sync: [{ id: out, source: target }] }
                """,List.of("orders"),List.of("orders"),false,true);
        var reads=new AtomicInteger();
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,table->{reads.incrementAndGet();return metadata(table);}))
                .isInstanceOfSatisfying(TapstateException.class,failed->assertThat(failed.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
        assertThat(reads).hasValue(0);
    }
    @Test void forgedPhysicalDestinationCannotBypassTheSavedRenameBeforeReadingIt() {
        var saved=saved("serve: { from: input.orders, sync: [{ id: out, source: target, rename: { prefix: checked_ } }] }",
                List.of("orders"),List.of("unrelated"),false);
        var reads=new AtomicInteger();
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,table->{reads.incrementAndGet();return metadata(table);}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("targetTableScope");
        assertThat(reads).hasValue(0);
    }
    @Test void anotherBranchCannotWidenTheSelectedOutputToAnUnrelatedDeclaredTable() {
        var saved=saved("""
                transforms:
                  - { id: other, from: input.items, type: filter, expr: 'true' }
                serve: { from: input.orders, sync: [{ id: out, source: target }] }
                """,List.of("items"),List.of("items"),false);
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,ValidationDirectMappingsTest::metadata))
                .isInstanceOf(TapstateException.class).hasMessageContaining("sourceTableScope");
    }
    @Test void dynamicTableSelectorsAreCheckedAgainstTheActualObservedTableName() {
        var saved=saved("serve: { from: input, sync: [{ id: out, source: target }] }",
                List.of("orders"),List.of("orders"),true);
        assertThat(ValidationDirectMappings.compile(saved,ValidationDirectMappingsTest::metadata)).hasSize(1);
        var excluded=saved("serve: { from: input, sync: [{ id: out, source: target }] }",
                List.of("items"),List.of("items"),true);
        assertThatThrownBy(()->ValidationDirectMappings.compile(excluded,ValidationDirectMappingsTest::metadata))
                .isInstanceOf(TapstateException.class).hasMessageContaining("sourceTableScope");
    }
    @Test void keywordDeletionMayHideAnotherSourceInADynamicSelection() {
        var saved = saved("serve: { from: input, sync: [{ id: out, source: target, rename: "
                        + "{ replace: {from: old_, to: ''} } }] }",
                List.of("orders"), List.of("orders"), true);
        assertThatThrownBy(() -> ValidationDirectMappings.declare(saved))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                    assertThat(failure.args()).containsEntry("rule", "direct.table-scope-unknown")
                            .containsEntry("field", "from");
                });
    }
    @Test void dynamicRenamesMustProveOneToOneScopeWithoutProbing() {
        var saved = saved("serve: { from: input, sync: [{ id: out, source: target, rename: { case: lower } }] }",
                List.of("orders"), List.of("orders"), true);
        var reads = new AtomicInteger();
        assertThatThrownBy(() -> ValidationDirectMappings.compile(saved, table -> {
            reads.incrementAndGet();
            return metadata(table);
        })).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.args()).containsEntry("rule", "direct.table-scope-unknown"));
        assertThat(reads).hasValue(0);
    }
    @Test void aReturnedModelFromAnotherTableCannotSupplyTheSavedMapping() {
        var saved=saved("serve: { from: input.orders, sync: [{ id: out, source: target }] }",
                List.of("orders"),List.of("orders"),false);
        assertThatThrownBy(()->ValidationDirectMappings.compile(saved,table->new SourceTable("other",List.of(),List.of(),List.of())))
                .isInstanceOf(TapstateException.class).hasMessageContaining("modelTableScope");
    }
    private static SourceTable metadata(ValidationTaskSpec.Table table) {
        return new SourceTable(table.table(),List.of(new SourceField("id","integer")),List.of("id"),List.of());
    }
    private static ValidationSavedDeclarations saved(String body,List<String> sourceTables,List<String> targetTables,boolean regex) {
        return saved(body,sourceTables,targetTables,regex,false);
    }
    private static ValidationSavedDeclarations saved(String body,List<String> sourceTables,List<String> targetTables,boolean regex,boolean view) {
        return saved(body, sourceTables, targetTables, regex, view, "[input]");
    }

    private static ValidationSavedDeclarations saved(String body, List<String> sourceTables,
            List<String> targetTables, boolean regex, boolean view, String sourceRefs) {
        var input=new SourceResource("input",null,"fixture",Map.of("database","source","password","source-secret"),SourceMode.CDC,
                regex?List.of(TableRef.regex("ord.*")):List.of(TableRef.literal("orders"),TableRef.literal("items")),null,null);
        var target=new SourceResource("target",null,"fixture",Map.of("database","target","password","target-secret"),null,null,null,null);
        var pipeline=new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: "+sourceRefs+"\n"+body+"\n");
        var resources=List.of(input,target,pipeline);var hashes=new TreeMap<String,String>();var canonical=new TreeMap<String,String>();
        resources.forEach(resource->{hashes.put(resource.id(),CanonicalHash.of(resource));canonical.put(resource.id(),new CanonicalWriter().write(resource));});
        var mappings=new ArrayList<ValidationTaskSpec.Mapping>();
        for(int index=0;index<sourceTables.size();index++)mappings.add(new ValidationTaskSpec.Mapping("mapping"+index,ValidationTaskSpec.OutputKind.SYNC,"out",
                new ValidationTaskSpec.Table("input","input","source",null,sourceTables.get(index),null,null),
                new ValidationTaskSpec.Table("out","target","target",null,targetTables.get(index),null,null),null));
        if(view)mappings.add(new ValidationTaskSpec.Mapping("view-mapping",ValidationTaskSpec.OutputKind.VIEW,"view_out",
                new ValidationTaskSpec.Table("input","input","source",null,"orders",null,null),
                new ValidationTaskSpec.Table("view_out","target","target",null,"view_out",null,null),null));
        var comparison=new ValidationTaskSpec("flow",hashes,1,"rules",mappings);
        var task=new ValidationReportAdmission.Task("cluster","flow","task",UUID.randomUUID());var command=UUID.randomUUID();
        var snapshot=new ValidationTaskStore.Snapshot(task,1,command,comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,0),
                1,command,false,new ValidationTaskStore.Mode(1,null),new ValidationTaskStore.Mode(1,null));
        return ValidationSavedDeclarations.inspect(new ValidationTaskStore.Inputs(snapshot,5,canonical),"target");
    }
}
