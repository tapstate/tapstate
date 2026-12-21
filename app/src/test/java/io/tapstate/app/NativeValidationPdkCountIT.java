package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorIntrospector;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkValidationReads;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationProcessorRegistry;
import io.tapstate.runtime.probe.ValidationEvaluation;
import io.tapstate.control.core.ValidationConfigurationService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.runtime.engine.validation.ValidationCountScan;
import io.tapstate.runtime.engine.validation.ValidationFullScan;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.*;

/** Saved native definitions to actual isolated PDK counts, original owner Job and CONFIG report. */
@RequiresDocker
class NativeValidationPdkCountIT {
    @Container static final MongoDBContainer MONGO=NativeValidationOwnerReservationsIT.MONGO;
    private static final String DB="validation_factory",PASSWORD="pdk-count-fixture";
    @Test @Timeout(180) void mysqlSavedMappingsRunThroughTheProductionCountFactory()throws Exception{verify(true,ValidationMethod.COUNT);}
    @Test @Timeout(180) void postgresSavedMappingsRunThroughTheProductionCountFactory()throws Exception{verify(false,ValidationMethod.COUNT);}
    @Test @Timeout(180) void mysqlSavedMappingsRunThroughTheProductionKeyFactory()throws Exception{verify(true,ValidationMethod.UNIQUE_KEY);}
    @Test @Timeout(180) void postgresSavedMappingsRunThroughTheProductionKeyFactory()throws Exception{verify(false,ValidationMethod.UNIQUE_KEY);}
    @Test @Timeout(180) void mysqlSavedMappingsRunThroughTheProductionFullColumnFactory()throws Exception{verify(true,ValidationMethod.FULL_COLUMN);}
    @Test @Timeout(180) void postgresSavedMappingsRunThroughTheProductionFullColumnFactory()throws Exception{verify(false,ValidationMethod.FULL_COLUMN);}
    @Test @Timeout(180) void canonicalLookingStringsCannotPassAsNativeGeneratedIdentifiers()throws Exception{verify(true,ValidationMethod.FULL_COLUMN,true);}
    @Test @Timeout(120)
    void lostReceiptAfterBothOrderedScansCannotRereadOrCompleteTheTable() throws Exception {
        var artifact = artifact("mongodb");
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
             var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers);
             var registry = new ValidationProcessorRegistry(f.member, () -> {})) {
            var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, ValidationMethod.COUNT);
            var mapping = f.comparison.mappings().getFirst();
            var source = seedScan(f, mapping.source(), 350);
            var target = seedScan(f, mapping.target(), 349);
            var request = f.request("FULL", 1);
            var accepted = f.owners.reserve(request);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), ValidationMode.FULL,
                    spec.fingerprint(), 1, "rules");
            var start = new ValidationReportAdmission.Start(f.task, 1, 1, request.command().toString(), identity);
            var reservation = f.owners.take(start);
            var access = reservation.access();
            var store = access.results();
            var committed = new java.util.concurrent.atomic.AtomicReference<ValidationResultStore.CountWrite>();
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            var intercepted = org.mockito.Mockito.mock(ValidationResultStore.class, org.mockito.AdditionalAnswers.delegatesTo(store));
            org.mockito.Mockito.doAnswer(invocation -> {
                ValidationResultStore.CountWrite write = invocation.getArgument(0);
                assertThat(store.publishCount(write)).isEqualTo(ValidationResultStore.Publication.APPLIED);
                assertThat(committed.compareAndSet(null, write)).isTrue();
                throw new io.tapstate.core.common.TapstateException(ValidationError.READ_FAILED,Map.of("table","lost-count-receipt"),null);
            }).when(intercepted).publishCount(org.mockito.Mockito.any());
            var fault = org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess.class,
                    org.mockito.AdditionalAnswers.delegatesTo(access));
            org.mockito.Mockito.doReturn(intercepted).when(fault).results();
            reservation.access = fault;
            var scanSide = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,
                    mapping.keys().source(),artifact.contentHash(),"b".repeat(64));
            var binding = new ValidationOperatorBinding(scanSide,scanSide,List.of(),List.of(),List.of());
            var selected = new ValidationTaskSpec.Mapping(mapping.mappingId(),mapping.outputKind(),mapping.outputId(),
                    mapping.source(),mapping.target(),null,binding);
            var scanTask = new ValidationTaskSpec("flow",spec.task().dependencyHashes(),1,"rules",List.of(selected));
            var scanSpec = new ValidationRunSpec(scanTask, ValidationMode.FULL, ValidationMethod.COUNT);
            reservation.dataEnvelope = NativeValidationOwnerReservations.executionBudget(scanSpec,1);
            // The isolated plan uses real readers under the original job. No saved scan is enabled by this fixture.
            runs.start(start, new NativeValidationFullJob(reservation, registry, f.member, f.process, runs,
                    original -> new NativeValidationFullJob.Plan() {
                private volatile boolean closed;
                public List<ValidationFullScan.Mapping> mappings() { throw new AssertionError("unexpected root publication"); }
                public List<ValidationCountScan.Mapping> counts() {
                    return List.of(new ValidationCountScan.Mapping(mapping.mappingId(),
                            guard -> scanCount(source, mapping.source(), artifact, original, calls, guard),
                            guard -> scanCount(target, mapping.target(), artifact, original, calls, guard)));
                }
                public void close() { closed = true; }
                public boolean drained() { return closed; }
            }));
            var reference = new ValidationReports.Reference("flow","task",ValidationMode.FULL,identity.runId(),f.task.generation(),1);
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(() ->
                    access.reports().find(reference).filter(row -> row.closed() && row.terminal()!=null).isPresent());
            var report = access.reports().find(reference).orElseThrow();
            assertThat(committed.get()).as("original report failure: %s",report.failure()).isNotNull();
            var check = committed.get().check();
            assertThat(check.sourceCount()).isEqualTo(350);
            assertThat(check.targetCount()).isEqualTo(349);
            assertThat(report.terminal()).isEqualTo(ValidationRunState.FAILED);
            assertThat(report.counts()).containsExactly(check);
            assertThat(calls).hasValue(2);
            assertThat(report.rootCount()).isZero();
            assertThat(f.member.getJet().getJobs()).hasSize(1);
            NativeValidationFullJobIT.await(() -> f.resources.snapshot().metadataFrames()==0 && f.resources.snapshot().processReserved().isEmpty());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value=ValidationMethod.class, names={"COUNT","UNIQUE_KEY","FULL_COLUMN"})
    @Timeout(180)
    void isolatedFilterMapUsesSavedOperatorBindingsAndIndependentNativeTarget(ValidationMethod method) throws Exception {
        verifyOperators(method,false,null);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value=ValidationMethod.class, names={"COUNT","UNIQUE_KEY","FULL_COLUMN"})
    @Timeout(180)
    void isolatedNestedArraysReadEachPhysicalRelationship(ValidationMethod method) throws Exception {
        verifyOperators(method,true,null);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value=ValidationMethod.class, names={"COUNT","UNIQUE_KEY"})
    @Timeout(180)
    void isolatedUnionCombinesOverlappingUpsertIdentities(ValidationMethod method) throws Exception {
        verifyOperators(method,false,"UNION");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(180)
    void countUsesAllGatheredMembersBeforeOrdinalExpansion(boolean duplicate) throws Exception {
        verifyOperators(ValidationMethod.COUNT, false, duplicate ? "GATHER_DUPLICATE" : "GATHER_COUNT");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"ELEMENT", "ELEMENT_INDEX", "ELEMENT_DUPLICATE", "ELEMENT_MISSING"})
    @Timeout(180)
    void gatheredElementCountRequiresCompleteMembersWithinEachParent(String variant) throws Exception {
        verifyOperators(ValidationMethod.COUNT, false, variant);
    }

    @Test @Timeout(180)
    void theDefaultGatherWriteKeyRetainsTheEntireParentAndOrdinal() throws Exception {
        verifyOperators(ValidationMethod.COUNT, false, "GATHER_DEFAULT");
    }

    @Test @Timeout(180)
    void operatorStartChecksTheOriginalGrantAndRechecksItAfterTheRunningCommit() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, false, "UNION_ADMISSION");
    }

    @Test @Timeout(180)
    void isolatedUnionFullColumnChecksDisjointRowsWithoutChoosingAnUpsertWinner() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, false, "UNION_FULL");
    }

    @Test @Timeout(180)
    void isolatedNestedMissingMemberKeyPreservesParentPositionAndActualDocument() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.MISSING_MEMBER_KEY);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(180)
    void isolatedNestRollupsUseEachParentsCompleteChildren(boolean renderArray) throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, renderArray ? NestFault.ARRAY_ROLLUP : NestFault.ROLLUP);
    }

    @Test @Timeout(180)
    void isolatedFlatObjectReportsTheVisibleFieldFromCurrentRows() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.FLAT_NESTED_OBJECT);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedNestFilterMissingChildFieldKeepsTheActualMemberIdentity(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.FILTER_MISSING_MEMBER_VALUE);
    }

    @Test @Timeout(180)
    void isolatedNestWithStaticMapKeepsMemberPaths() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.NEST_MAP);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedOrdinalExpansionPreservesTheRenamedParentIdentity(ValidationMethod method) throws Exception {
        verifyOperators(method, false, "EXPAND_RENAME");
    }

    @Test @Timeout(180)
    void anUnreadableNestedSourceValueKeepsItsRelationPathInTheFailedReport() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.CHILD_CODEC);
    }

    @Test @Timeout(180)
    void sameSourceAppendUnionCountsBothNativeBranches() throws Exception {
        verifyOperators(ValidationMethod.COUNT, false, "UNION_APPEND");
    }

    @Test @Timeout(180)
    void anArrayInsideAnObjectRetainsTheUnboundMemberPosition() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.OBJECT_MEMBER_MISSING_KEY);
    }

    @Test @Timeout(180)
    void anArrayInsideAnObjectRetainsTheBoundMemberPath() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.OBJECT_MEMBER_VALUE);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "flat,COUNT", "flat,UNIQUE_KEY", "flat,FULL_COLUMN",
            "rollup,COUNT", "rollup,UNIQUE_KEY", "rollup,FULL_COLUMN",
            "descendant,COUNT", "descendant,UNIQUE_KEY"
    })
    @Timeout(120)
    void liftedFilterUsesIndependentChildValues(String shape, ValidationMethod method) throws Exception {
        var artifact = artifact("mongodb");
        ConnectorProvisioner provisioner = id -> artifact;
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
             var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers);
             var processors = new ValidationProcessorRegistry(f.member, () -> {});
             var permit = io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache)) {
            var source = "lifted_source_" + f.suffix;
            var target = "lifted_target_" + f.suffix;
            boolean descendant = shape.equals("descendant");
            var tables = new ArrayList<TableRef>(List.of(TableRef.literal("orders"), TableRef.literal("items")));
            if (descendant) tables.add(TableRef.literal("parts"));
            var input = new SourceResource("input", null, "mongodb", Map.of("uri", MONGO.getReplicaSetUrl(source),
                    "isUri", true), SourceMode.SNAPSHOT, tables, null, null);
            var dest = new SourceResource("dest", null, "mongodb", Map.of("uri", MONGO.getReplicaSetUrl(target),
                    "isUri", true), null, null, null, null);
            var db = f.raw.getDatabase(source);
            db.getCollection("orders").insertMany(List.of(new Document("_id", 1L), new Document("_id", 2L)));
            db.getCollection("items").insertMany(List.of(
                    new Document("_id", 11L).append("owner", 1L).append("amount", 9L),
                    new Document("_id", 12L).append("owner", 2L).append("amount", 2L)));
            if (descendant) db.getCollection("parts").insertMany(List.of(
                    new Document("_id", 21L).append("item_id", 11L).append("amount", 3L),
                    new Document("_id", 22L).append("item_id", 11L).append("amount", 4L),
                    new Document("_id", 23L).append("item_id", 12L).append("amount", 1L)));
            boolean flat = shape.equals("flat");
            var embed = switch (shape) {
                case "flat" -> "flat";
                case "rollup" -> "rollup, rollup: {total: {sum: $amount, type: int64}}";
                case "descendant" -> "array, path: items, arrayKey: [_id], rollup: {total: {sum: $line_total, type: int64}}, "
                        + "embed: [{from: p, key: [_id], on: {item_id: _id}, as: array, path: parts, arrayKey: [_id], "
                        + "rollup: {line_total: {sum: $amount, type: int64, default: 0}}}]";
                default -> throw new AssertionError(shape);
            };
            var field = flat ? "amount" : "total";
            f.raw.getDatabase(target).getCollection("orders").insertMany(List.of(
                    new Document("_id", 1L).append(field, 3L), new Document("_id", 2L).append(field, 8L)));
            var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: {o: input.orders, i: input.items%s}
                        root:
                          from: o
                          key: [_id]
                          embed: [{from: i, key: [_id], on: {owner: _id}, as: %s}]
                      - {id: eligible, from: assembled, type: filter, expr: 'after.%s > 5'}
                    serve: {from: eligible, sync: [{id: out, source: dest}]}
                    """.formatted(descendant ? ", p: input.parts" : "", embed, field));
            var service = NativeValidationOperatorIT.configuration(f, input, dest, pipeline, artifact, provisioner);
            var choice = new ValidationConfigurationService.Choice("orders", "out", "input", "orders");
            var confirmation = new ValidationConfigurationService.Confirmation(UUID.randomUUID().toString(),
                    List.of(new ValidationConfigurationService.Pair("_id", "_id")));
            var request = new ValidationConfigurationService.Input("flow", "task", f.task.generation().toString(), "1",
                    method.name(), List.of(choice), method == ValidationMethod.COUNT ? Map.of() : Map.of("orders", confirmation));
            String fingerprint;
            try (var evaluation = service.evaluate(request)) {
                var mapping = evaluation.view().mappings().getFirst();
                assertThat(mapping.readiness()).as("findings: %s", mapping.findings()).isEqualTo("AVAILABLE");
                fingerprint = evaluation.view().fingerprint();
            }
            var save = new ValidationConfigurationService.Save(request, fingerprint, UUID.randomUUID().toString(), 10, null, false);
            assertThat(service.save("operator", save).outcome()).isEqualTo("APPLIED");
            var comparison = f.tasks.read("flow", "task").orElseThrow().comparison();
            var report = runSaved(f, runs, processors, provisioner, new ValidationRunSpec(comparison, ValidationMode.FULL, method));
            assertThat(report.terminal()).as("failure: %s", report.failure()).isEqualTo(ValidationRunState.COMPLETED);
            if (method == ValidationMethod.COUNT) {
                assertThat(report.counts()).singleElement().satisfies(pair -> {
                    assertThat(pair.sourceCount()).isOne();
                    assertThat(pair.targetCount()).isEqualTo(2);
                });
            } else {
                var differences = f.raw.getDatabase(f.configName).getCollection("validation_differences").find().into(new ArrayList<>());
                assertThat(root(differences, "orders", 2).getEmbedded(List.of("payload", "counts"), Document.class))
                        .containsKey("TARGET_EXTRA");
                if (method == ValidationMethod.FULL_COLUMN) {
                    assertThat(root(differences, "orders", 1).getEmbedded(List.of("payload", "counts"), Document.class))
                            .containsKey("TARGET_VALUE");
                }
            }
        }
    }

    @Test @Timeout(180)
    void sparseFactKeepsTheLeftRootWithNullProjection() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, false, "SPARSE_LEFT");
    }

    @Test @Timeout(180)
    void sparseFactDoesNotParticipateInAnInnerCount() throws Exception {
        verifyOperators(ValidationMethod.COUNT, false, "SPARSE_INNER");
    }

    @Test @Timeout(180)
    void objectValueUnderAnArrayRetainsItsOwnPhysicalSample() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.MEMBER_OBJECT_VALUE);
    }

    @Test @Timeout(180)
    void repeatedDimensionKeysStillCountEachMatchingFactOnce() throws Exception {
        verifyOperators(ValidationMethod.COUNT, false, "REPEATED_INNER");
    }

    @Test @Timeout(180)
    void repeatedDimensionKeysRemainAnExactSourceProblem() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, false, "REPEATED_LEFT");
    }

    @Test @Timeout(180)
    void aDottedArrayPreservesTheMemberFindingInTheReport() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.DOTTED_ARRAY);
    }

    enum NestFault {
        DOTTED_ARRAY,
        OBJECT_MEMBER_MISSING_KEY, OBJECT_MEMBER_VALUE, MEMBER_OBJECT_VALUE,
        NONE, CHILD_CODEC, MISSING_MEMBER_KEY, WRONG_PARENT, NEST_MAP, TWO_NESTS_MAP, NEST_PREFIX, ROLLUP, ARRAY_ROLLUP, DESCENDANT_ROLLUP, REFERENCE_ROLLUP, FLAT, ROLLUP_OVERFLOW,
        FILTER, FILTER_MEMBER_OBJECT, FILTER_MISSING_MEMBER_VALUE, FILTER_DUPLICATE_MEMBER, FLAT_NESTED, FLAT_NESTED_MISSING_KEY, FLAT_NESTED_OBJECT
    }

    static void verifyOperators(ValidationMethod method, boolean nested, String join) throws Exception {
        verifyOperators(method, nested, join, NestFault.NONE);
    }

    static void verifyOperators(ValidationMethod method, boolean nested, String join, NestFault nestFault) throws Exception {
        boolean dotted = nestFault == NestFault.DOTTED_ARRAY;
        boolean objectParent = nestFault == NestFault.OBJECT_MEMBER_MISSING_KEY || nestFault == NestFault.OBJECT_MEMBER_VALUE;
        boolean missingKey = nestFault == NestFault.MISSING_MEMBER_KEY || nestFault == NestFault.OBJECT_MEMBER_MISSING_KEY;
        boolean wrongParent = nestFault == NestFault.WRONG_PARENT;
        boolean twoNests = nestFault == NestFault.TWO_NESTS_MAP;
        boolean nestMap = nestFault == NestFault.NEST_MAP || twoNests;
        boolean prefixNest = nestFault == NestFault.NEST_PREFIX;
        boolean flatMissingKey = nestFault == NestFault.FLAT_NESTED_MISSING_KEY;
        boolean flatObject = nestFault == NestFault.FLAT_NESTED_OBJECT;
        boolean flatNested = nestFault == NestFault.FLAT_NESTED || flatMissingKey || flatObject;
        boolean flat = nestFault == NestFault.FLAT || flatNested;
        boolean descendantRollup = nestFault == NestFault.DESCENDANT_ROLLUP;
        boolean referenceRollup = nestFault == NestFault.REFERENCE_ROLLUP;
        boolean arrayRollup = nestFault == NestFault.ARRAY_ROLLUP || descendantRollup || referenceRollup;
        boolean overflow = nestFault == NestFault.ROLLUP_OVERFLOW;
        boolean filterMissingValue = nestFault == NestFault.FILTER_MISSING_MEMBER_VALUE;
        boolean filterDuplicate = nestFault == NestFault.FILTER_DUPLICATE_MEMBER;
        boolean objectValue = nestFault == NestFault.MEMBER_OBJECT_VALUE;
        boolean filterMemberObject = nestFault == NestFault.FILTER_MEMBER_OBJECT || objectValue;
        boolean nestFilter = nestFault == NestFault.FILTER || filterMemberObject || filterMissingValue || filterDuplicate;
        boolean rollup = arrayRollup || nestFault == NestFault.ROLLUP || overflow;
        var firstItems = List.of(new Document("_id", 11L).append("order_id", 101L)
                        .append("amount", overflow ? Long.MAX_VALUE : 2L),
                new Document("_id", 12L).append("order_id", 101L).append("amount", 3L));
        var secondItems = List.of(new Document("_id", 13L).append("order_id", 102L).append("amount", 7L));
        var rollupParts = descendantRollup ? List.of(new Document("_id", 51L).append("item_id", 11L).append("amount", 2L),
                new Document("_id", 52L).append("item_id", 11L).append("amount", 3L),
                new Document("_id", 53L).append("item_id", 13L).append("amount", 7L)) : List.<Document>of();
        var firstDetail = new Document("_id", 61L).append("score", 2L).append("code", "reward");
        var secondDetail = new Document("_id", 62L).append("score", 3L).append("code", "ignored");
        var missingReference = new Document("_id", 15L).append("order_id", 104L).append("amount", 4L).append("part_id", 63L);
        var completeAlongsideMissing = new Document("_id", 16L).append("order_id", 104L).append("amount", 8L).append("part_id", 61L);
        if (referenceRollup) {
            firstItems.getFirst().append("part_id", 61L);
            firstItems.getLast().append("part_id", 62L);
            secondItems.getFirst().append("part_id", 61L);
        }
        boolean elementGather = join != null && join.startsWith("ELEMENT");
        boolean displayIndex = "ELEMENT_INDEX".equals(join);
        boolean missingMember = "ELEMENT_MISSING".equals(join);
        boolean duplicateMember = "GATHER_DUPLICATE".equals(join) || "ELEMENT_DUPLICATE".equals(join);
        boolean defaultGather = "GATHER_DEFAULT".equals(join);
        boolean gathered = elementGather || duplicateMember || defaultGather || "GATHER_COUNT".equals(join);
        boolean renameExpand = "EXPAND_RENAME".equals(join);
        boolean expand = renameExpand || "EXPAND".equals(join);
        boolean sparse = "SPARSE_LEFT".equals(join) || "SPARSE_INNER".equals(join);
        boolean twoDimensions = "REPEATED_INNER".equals(join);
        boolean repeated = twoDimensions || "REPEATED_LEFT".equals(join);
        boolean left = "LEFT".equals(join) || "SPARSE_LEFT".equals(join) || "REPEATED_LEFT".equals(join);
        boolean filteredUnion = "UNION_FILTER".equals(join) || "UNION_FILTER_FULL".equals(join);
        boolean fullUnion = "UNION_FULL".equals(join) || "UNION_ADMISSION".equals(join) || "UNION_FILTER_FULL".equals(join);
        boolean appendUnion = "UNION_APPEND".equals(join);
        boolean union = appendUnion || filteredUnion || fullUnion || "UNION".equals(join);
        boolean aggregate="AGGREGATE".equals(join);
        boolean replay="REPLAY".equals(join) || aggregate;
        var artifact = artifact("mongodb");
        boolean primaryTuple = renameExpand && method != ValidationMethod.COUNT;
        var targetArtifact = primaryTuple ? artifact("postgres") : artifact;
        ConnectorProvisioner provisioner = id -> id.equals("postgres") ? targetArtifact : artifact;
        try (var sql = primaryTuple ? new GenericContainer<>(DockerImageName.parse("postgres:16"))
                    .withExposedPorts(5432).withStartupTimeout(Duration.ofSeconds(75))
                    .withEnv("POSTGRES_PASSWORD", PASSWORD).withEnv("POSTGRES_USER", "validation").withEnv("POSTGRES_DB", DB)
                    .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\n", 2)) : null;
             var f = new NativeValidationOwnerReservationsIT.Fixture();
             var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers);
             var registry = new ValidationProcessorRegistry(f.member, () -> {})) {
            assertThat(f.member.getCluster().getMembers()).hasSize(1);
            assertThat(f.configuration.operatorValidationWritesEnabled()).isFalse();
            var sourceDb = "linear_src_" + f.suffix;
            var input = new SourceResource("input",null,"mongodb",Map.of("uri",MONGO.getReplicaSetUrl(sourceDb),"isUri",true),
                    SourceMode.SNAPSHOT, twoDimensions ? List.of(TableRef.literal("orders"), TableRef.literal("items"), TableRef.literal("parts"))
                            : join!=null?List.of(TableRef.literal("orders"),TableRef.literal("items")):nested ? List.of(TableRef.literal("orders"),TableRef.literal("items"),TableRef.literal("parts"),
                            TableRef.literal("tags")) : List.of(TableRef.literal("orders")),null,null);
            var sourceRows = f.raw.getDatabase(sourceDb).getCollection("orders");
            if (gathered) {
                sourceRows.insertMany(List.of(new Document("_id", 1L), new Document("_id", 2L), new Document("_id", 3L)));
                f.raw.getDatabase(sourceDb).getCollection("items").insertMany(List.of(
                        new Document("_id", 11L).append("order_id", 1L).append("sku", 40L),
                        missingMember ? new Document("_id", 12L).append("order_id", 1L)
                                : new Document("_id", 12L).append("order_id", 1L).append("sku", duplicateMember ? 40L : 30L),
                        new Document("_id", 13L).append("order_id", 1L).append("sku", 20L),
                        new Document("_id", 31L).append("order_id", 3L).append("sku", 40L),
                        new Document("_id", 88L).append("order_id", 8L).append("sku", 10L)));
            } else if (renameExpand) {
                sourceRows.insertMany(List.of(new Document("_id", 1L).append("active", true).append("items", List.of(3L, 4L, 5L)),
                        new Document("_id", 2L).append("active", false).append("items", List.of(6L))));
            } else if(expand) {
                sourceRows.insertOne(new Document("_id",1L).append("items",List.of(3L,4L,5L,6L)));
            } else if(aggregate) {
                sourceRows.insertOne(new Document("_id",1L).append("amount",349L));
            } else if(replay) {
                sourceRows.insertOne(new Document("_id",1L).append("amount",348L));
            } else if (fullUnion) {
                sourceRows.insertMany(List.of(new Document("_id", 1L).append("amount", 349L),
                        new Document("_id", 2L).append("amount", 20L)));
                f.raw.getDatabase(sourceDb).getCollection("items").insertMany(List.of(
                        new Document("_id", 2L).append("amount", 21L), new Document("_id", 3L),
                        new Document("_id", 4L).append("amount", 40L)));
                if (filteredUnion) {
                    var items = f.raw.getDatabase(sourceDb).getCollection("items");
                    items.updateOne(new Document("_id", 3L), new Document("$set", new Document("amount", 30L)));
                    items.insertOne(new Document("_id", 5L).append("amount", 50L));
                }
            } else if (union) {
                sourceRows.insertMany(List.of(new Document("_id",1L),new Document("_id",2L)));
                f.raw.getDatabase(sourceDb).getCollection("items").insertMany(List.of(new Document("_id",2L),new Document("_id",3L)));
                if (filteredUnion) {
                    var items = f.raw.getDatabase(sourceDb).getCollection("items");
                    items.updateMany(new Document(), new Document("$set", new Document("active", true)));
                    items.insertOne(new Document("_id", 5L).append("active", false));
                }
            } else if (join!=null) {
                var second = new Document("_id", 2L);
                if (!sparse) second.append("item_id", twoDimensions ? 11L : 12L);
                // Both facts match two items. Only the first also matches the other INNER dimension.
                if (twoDimensions) f.raw.getDatabase(sourceDb).getCollection("parts").insertOne(new Document("_id", 1L));
                sourceRows.insertMany(List.of(new Document("_id", 1L).append("item_id", 11L), second));
                var dimension = f.raw.getDatabase(sourceDb).getCollection("items");
                var item = new Document("_id", 11L).append("amount", 349L);
                if (repeated) dimension.insertMany(List.of(item.append("code", 11L),
                        new Document("_id", 22L).append("code", 11L).append("amount", 399L)));
                else dimension.insertOne(item);
            } else if (nestFilter) {
                sourceRows.insertMany(List.of(new Document("_id", 101L), new Document("_id", 102L),
                        new Document("_id", 103L), new Document("_id", 104L)));
                f.raw.getDatabase(sourceDb).getCollection("items").insertMany(List.of(
                        new Document("_id", 11L).append("order_id", 101L).append("amount", 5L).append("slot", 12L),
                        new Document("_id", 12L).append("order_id", 101L).append("amount", 2L).append("slot", 11L),
                        new Document("_id", 13L).append("order_id", 102L).append("amount", 1L).append("slot", 13L),
                        new Document("_id", 14L).append("order_id", 103L).append("amount", 7L).append("slot", 14L)));
                if (filterMemberObject) f.raw.getDatabase(sourceDb).getCollection("parts").insertMany(List.of(
                        new Document("_id", 111L).append("item_id", 11L).append("score", 5L),
                        new Document("_id", 112L).append("item_id", 12L).append("score", 2L),
                        new Document("_id", 113L).append("item_id", 13L).append("score", 1L),
                        new Document("_id", 114L).append("item_id", 14L).append("score", 7L)));
                if (objectValue) f.raw.getDatabase(sourceDb).getCollection("items").updateOne(
                        new Document("_id", 12L), new Document("$set", new Document("detail", "occupied")));
                if (filterDuplicate) f.raw.getDatabase(sourceDb).getCollection("items")
                        .insertOne(new Document("_id", 16L).append("order_id", 101L).append("amount", 1L).append("slot", 11L));
                if (filterMissingValue) f.raw.getDatabase(sourceDb).getCollection("items")
                        .insertOne(new Document("_id", 15L).append("order_id", 102L));
            } else if (flat) {
                sourceRows.insertMany(List.of(new Document("_id", 101L), new Document("_id", 102L),
                        new Document("_id", 103L), new Document("_id", 104L)));
                f.raw.getDatabase(sourceDb).getCollection("items").insertMany(List.of(
                        new Document("_id", 11L).append("order_id", 102L).append("amount", 349L),
                        new Document("_id", 12L).append("order_id", 103L).append("amount", 2L),
                        new Document("_id", 13L).append("order_id", 103L).append("amount", 3L)));
                if (flatNested) {
                    var parts = f.raw.getDatabase(sourceDb).getCollection("parts");
                    parts.insertOne(new Document("_id", 501L).append("item_id", 11L).append("amount", 349L));
                    if (!flatObject) parts.insertOne(new Document("_id", 502L).append("item_id", 11L).append("amount", 22L));
                }
            } else if (rollup) {
                sourceRows.insertMany(List.of(new Document("_id", 101L), new Document("_id", 102L), new Document("_id", 103L)));
                var items = f.raw.getDatabase(sourceDb).getCollection("items");
                items.insertMany(firstItems);
                items.insertMany(secondItems);
                if (descendantRollup) f.raw.getDatabase(sourceDb).getCollection("parts").insertMany(rollupParts);
                if (referenceRollup) {
                    sourceRows.insertOne(new Document("_id", 104L));
                    items.insertMany(List.of(missingReference, completeAlongsideMissing));
                    f.raw.getDatabase(sourceDb).getCollection("parts").insertMany(List.of(firstDetail, secondDetail));
                }
            } else if (prefixNest) {
                sourceRows.insertMany(List.of(new Document("_id", 101L).append("status", "open").append("amount", 5L),
                        new Document("_id", 102L).append("status", "closed").append("amount", 9L),
                        new Document("_id", 103L).append("status", "open").append("amount", 2L)));
                f.raw.getDatabase(sourceDb).getCollection("items").insertMany(List.of(
                        new Document("_id", 11L).append("order_id", 101L).append("amount", 2L),
                        new Document("_id", 13L).append("order_id", 103L).append("amount", 22L)));
            } else if (nested) {
                var db=f.raw.getDatabase(sourceDb);
                var root = new Document("_id", 102L);
                if (nestMap) root.append("amount", 349L);
                sourceRows.insertOne(root);
                db.getCollection("items").insertOne(new Document("_id",11L).append("order_id",102L));
                if (!objectParent) db.getCollection("items").insertOne(new Document("_id",12L).append("order_id",102L));
                var part = new Document("_id",501L).append("item_id",11L).append("amount",349L);
                if (nestFault == NestFault.CHILD_CODEC)
                    part.append("detail", new Document("fee", org.bson.types.Decimal128.NEGATIVE_ZERO));
                db.getCollection("parts").insertMany(List.of(part,
                        new Document("_id",502L).append("item_id",12L).append("amount",22L)));
                var tag = new Document("_id", 77L).append("order_id", 102L);
                if (twoNests) tag.append("fee", 20L);
                db.getCollection("tags").insertOne(tag);
            } else sourceRows.insertMany(java.util.stream.LongStream.rangeClosed(1,350)
                    .mapToObj(id -> new Document("_id", id).append("amount",id)).toList());
            var database = "linear_" + f.suffix;
            final SourceResource target;
            if (primaryTuple) {
                sql.start();
                var seeded = sql.execInContainer("psql", "-U", "validation", "-d", DB, "-c", """
                        CREATE TABLE orders (
                            _id BIGINT NOT NULL, order_id BIGINT NOT NULL, seq BIGINT NOT NULL,
                            active BOOLEAN NOT NULL, items BIGINT NOT NULL,
                            PRIMARY KEY (order_id, seq)
                        );
                        INSERT INTO orders VALUES (1000,1,0,true,3), (1001,1,1,true,99), (2000,2,0,false,6);
                        """);
                assertThat(seeded.getExitCode()).as(seeded.getStderr()).isZero();
                target = new SourceResource("dest", null, "postgres",
                        Map.of("host", sql.getHost(), "port", sql.getMappedPort(5432), "database", DB, "schema", "public",
                                "user", "validation", "password", PASSWORD, "timezone", "+00:00", "oldVersionTimezone", false),
                        null, null, null, null);
            } else {
                target = new SourceResource("dest", null, "mongodb", Map.of("uri", MONGO.getReplicaSetUrl(database),
                        "isUri", true), null, null, null, null);
            }
            if (elementGather) {
                var output = f.raw.getDatabase(database).getCollection("orders");
                output.createIndex(new Document("order_id", 1).append("sku", 1), new com.mongodb.client.model.IndexOptions().unique(true));
                output.insertMany(List.of(new Document("order_id", 1L).append("sku", 20L).append("seq", 2L),
                        new Document("order_id", 3L).append("sku", 40L),
                        new Document("order_id", 9L).append("sku", 90L)));
            } else if (gathered || renameExpand && !primaryTuple) {
                var output = f.raw.getDatabase(database).getCollection("orders");
                output.createIndex(new Document("order_id", 1).append("seq", 1), new com.mongodb.client.model.IndexOptions().unique(true));
                output.insertMany(List.of(
                        new Document("_id", 1000L).append("order_id", 1L).append("seq", 0L).append("active", true).append("items", 3L),
                        new Document("_id", 1001L).append("order_id", 1L).append("seq", 1L).append("active", true).append("items", 99L),
                        new Document("_id", 2000L).append("order_id", 2L).append("seq", 0L).append("active", false).append("items", 6L)));
            } else if(aggregate){
                f.raw.getDatabase(database).getCollection("totals").insertOne(new Document("_id",1L).append("price",999L).append("n",1L));
            } else if(replay){
                f.raw.getDatabase(database).getCollection("orders").insertOne(new Document("_id",1L).append("amount",348L)
                        .append("price",999L).append("flag",1L));
            } else if (fullUnion) {
                f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(
                        new Document("_id", 1L).append("amount", 999L), new Document("_id", 2L).append("amount", 20L),
                        new Document("_id", 4L).append("amount", 41L)));
            } else if(join!=null) {
                f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(
                        new Document("_id",1L).append("price",999L),new Document("_id",2L).append("price",null)));
            } else if (nestFilter) {
                var first = new Document("_id", 11L).append("order_id", 101L).append("amount", 1L).append("slot", 12L);
                var second = new Document("_id", 12L).append("order_id", 101L).append("amount", 2L).append("slot", 11L);
                var extra = new Document("_id", 13L).append("order_id", 102L).append("amount", 1L).append("slot", 13L);
                if (filterMemberObject) {
                    first.append("detail", new Document("_id", 111L).append("item_id", 11L).append("score", objectValue ? 9L : 5L));
                    second.append("detail", new Document("_id", 112L).append("item_id", 12L).append("score", 2L));
                    extra.append("detail", new Document("_id", 113L).append("item_id", 13L).append("score", 1L));
                }
                f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(
                        new Document("_id", 101L).append("items", List.of(second, first)),
                        new Document("_id", 102L).append("items", List.of(extra))));
            } else if (flat) {
                var order = new Document("_id", 102L).append("order_id", 102L).append("amount", flatNested ? 349L : 999L);
                var blocked = new Document("_id", 103L).append("order_id", 103L).append("amount", 99L);
                if (flatNested) {
                    var part = new Document("_id", 501L).append("item_id", 11L).append("amount", 999L);
                    if (flatMissingKey) part.remove("_id");
                    var leftover = new Document("_id", 503L).append("item_id", 12L).append("amount", 99L);
                    if (flatObject) {
                        order.append("package", part);
                        blocked.append("package", leftover);
                    } else {
                        order.append("packages", List.of(new Document("_id", 502L).append("item_id", 11L).append("amount", 22L), part));
                        blocked.append("packages", List.of(leftover));
                    }
                }
                f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(new Document("_id", 101L), order, blocked));
            } else if (rollup) {
                var first = new Document("_id", 101L).append("n", 2L).append("total", 5L);
                var second = new Document("_id", 102L).append("n", 1L).append("total", 8L);
                var empty = new Document("_id", 103L).append("n", 0L).append("total", null);
                if (descendantRollup) {
                    first.append("items", List.of(new Document(firstItems.getLast()).append("line_total", 0L).append("parts", List.of()),
                            new Document(firstItems.getFirst()).append("line_total", 5L).append("parts", rollupParts.subList(0, 2).reversed())));
                    second.append("items", List.of(new Document(secondItems.getFirst()).append("line_total", 7L).append("parts", List.of(rollupParts.getLast()))));
                    empty.append("items", List.of());
                } else if (referenceRollup) {
                    first.put("total", 13L);
                    second.put("total", 15L);
                    empty.put("total", 42L);
                    first.append("tolerant", 13L).append("reward", 4L);
                    second.append("tolerant", 14L).append("reward", 14L);
                    empty.append("tolerant", 42L).append("reward", 42L);
                    first.append("items", List.of(new Document(firstItems.getLast()).append("detail", secondDetail),
                            new Document(firstItems.getFirst()).append("detail", firstDetail)));
                    second.append("items", List.of(new Document(secondItems.getFirst()).append("detail", firstDetail)));
                    empty.append("items", List.of());
                    f.raw.getDatabase(database).getCollection("orders").insertOne(new Document("_id", 104L)
                            .append("n", 2L).append("total", null).append("tolerant", 16L).append("reward", null)
                            .append("items", List.of(missingReference,
                                    new Document(completeAlongsideMissing).append("detail", firstDetail))));
                } else if (arrayRollup) {
                    first.append("items", firstItems.reversed());
                    second.append("items", secondItems);
                    empty.append("items", List.of());
                }
                f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(first, second, empty));
            } else if (prefixNest) {
                f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(
                        new Document("_id", 101L).append("status", "open").append("price", 999L).append("tag", "kept")
                                .append("items", List.of(new Document("_id", 11L).append("order_id", 101L).append("amount", 2L))),
                        new Document("_id", 102L).append("status", "closed").append("price", 9L).append("tag", "kept")
                                .append("items", List.of())));
            } else if (nested) {
                var items=List.of(new Document("_id",12L).append("order_id",102L).append("parts",List.of(
                                new Document("_id",502L).append("item_id",12L).append("amount",22L))),
                        new Document("_id",11L).append("order_id",102L).append("parts",List.of(
                                new Document("_id",501L).append("item_id",11L).append("amount",999L))));
                if (missingKey) items.getLast().getList("parts", Document.class).getFirst().remove("_id");
                if (wrongParent) {
                    var misplaced = items.getLast().getList("parts", Document.class).getFirst().append("amount", 349L);
                    var existing = items.getFirst().getList("parts", Document.class).getFirst();
                    items.getFirst().put("parts", List.of(existing, misplaced));
                    items.getLast().put("parts", List.of());
                }
                var root = new Document("_id", 102L).append("items", objectParent ? items.getLast() : items);
                if (dotted) root.append("detail", new Document("items", root.remove("items")));
                var tag = new Document("_id", 77L).append("order_id", 102L);
                if (twoNests) tag.append("fee", 25L);
                root.append(twoNests ? "shipments" : "tags", List.of(tag));
                if (nestMap) root.append("total", 999L);
                f.raw.getDatabase(database).getCollection("orders").insertOne(root);
            } else if (!primaryTuple) f.raw.getDatabase(database).getCollection("orders").insertMany(List.of(
                    new Document("_id", 349L).append("price", 999L), new Document("_id", 351L).append("price", 351L)));
            var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse(gathered ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: {o: input.orders, i: input.items}
                        root:
                          from: o
                          key: [_id]
                          embed: [{from: i, key: [_id], on: {order_id: _id}, as: array, path: items, arrayKey: [sku]}]
                      - {id: renamed, from: assembled, type: map, fields: {order_id: $_id}}
                      - {id: expanded, from: renamed, type: unwind, path: items, %s}
                    serve: {from: expanded, sync: [{id: out, source: dest%s}]}
                    """.formatted(!elementGather ? "include_array_index: seq" : displayIndex
                            ? "element_key: sku, include_array_index: seq" : "element_key: sku",
                            defaultGather || "ELEMENT".equals(join) ? "" : elementGather
                                    ? ", match_fields: [order_id, sku]" : ", match_fields: [order_id, seq]") : renameExpand ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: selected, from: input.orders, type: filter, expr: 'after.active == true' }
                      - { id: named, from: selected, type: map, fields: { order_id: $_id } }
                      - { id: expanded, from: named, type: unwind, path: items, include_array_index: seq }
                      - { id: keyed, from: expanded, type: map, fields: { _id: '=after.seq + 1000' } }
                    serve: { from: keyed, sync: [{ id: out, source: dest, match_fields: [order_id, seq] }] }
                    """ : expand ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: expanded, type: unwind, from: input.orders, path: items, include_array_index: seq }
                      - { id: selected, from: expanded, type: filter, expr: 'after.seq > 0' }
                    serve: { from: selected, sync: [{ id: out, source: dest }] }
                    """ : aggregate ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: totals
                        type: aggregate
                        from: input.orders
                        key: [_id]
                        groupBy: { _id: $_id }
                        fields: { n: { count: true }, price: { sum: $amount } }
                    serve: { from: totals, sync: [{ id: out, source: dest }] }
                    """ : replay ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: price, from: input.orders, type: map, fields: { price: '=after.amount + 1' } }
                      - { id: scripted, from: price, type: js, script: 'function process(r,ctx){r.after.flag=1;ctx.emit(r);return null;}' }
                    serve: { from: scripted, sync: [{ id: out, source: dest }] }
                    """ : filteredUnion ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: eligible, type: filter, from: input.items, expr: '%s' }
                      - { id: merged, type: union, from: [input.orders, eligible] }
                    serve: { from: merged, sync: [{ id: out, source: dest, rename: { map: { items: orders } } }] }
                    """.formatted(fullUnion ? "after.amount < 50" : "after.active == true") : union ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: merged, type: union, from: [input.orders, input.items] }
                    serve: { from: merged, sync: [{ id: out, source: dest%s, rename: { map: { items: orders } } }] }
                    """.formatted(appendUnion ? ", write_mode: append" : "") : join!=null ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: join
                        engine: builtin
                        from: { o: input.orders, i: input.items%s }
                        sql: 'SELECT o._id, i.amount AS price FROM o %s JOIN i ON o.item_id = i.%s%s'
                    serve: { from: assembled, sync: [{ id: out, source: dest }] }
                    """.formatted(twoDimensions ? ", p: input.parts" : "", left ? "LEFT" : "INNER", repeated ? "code" : "_id",
                            twoDimensions ? " INNER JOIN p ON o._id = p._id" : "") : nestFilter ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: { o: input.orders, i: input.items%s }
                        root:
                          from: o
                          key: [_id]
                          embed: [{ from: i, key: [_id], on: { order_id: _id }, as: array, path: items%s }]
                      - { id: selected, from: assembled, type: filter, expr: 'after.items.exists(item, item.%s >= 5)' }
                    serve: { from: selected, sync: [{ id: out, source: dest }] }
                    """.formatted(filterMemberObject ? ", p: input.parts" : "", filterDuplicate ? ", arrayKey: [slot]"
                            : filterMemberObject ? ", embed: [{ from: p, key: [_id], on: { item_id: _id }, as: object, path: detail }]" : "",
                            filterMemberObject ? "detail.score" : "amount") : flatNested ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: { o: input.orders, i: input.items, p: input.parts }
                        root:
                          from: o
                          key: [_id]
                          embed:
                            - from: i
                              key: [_id]
                              on: { order_id: _id }
                              as: flat
                              embed:
                                - { from: p, key: [_id], on: { item_id: _id }, as: %s, path: %s }
                    serve: { from: assembled, sync: [{ id: out, source: dest }] }
                    """.formatted(flatObject ? "object" : "array", flatObject ? "package" : "packages") : flat ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: { o: input.orders, i: input.items }
                        root:
                          from: o
                          key: [_id]
                          embed: [{ from: i, key: [_id], on: { order_id: _id }, as: flat }]
                    serve: { from: assembled, sync: [{ id: out, source: dest }] }
                    """ : rollup ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: { o: input.orders, i: input.items%s }
                        root:
                          from: o
                          key: [_id]
                          embed:
                            - from: i
                              key: [_id]
                              on: { order_id: _id }
                              %s
                              rollup: { n: { count: true }, total: { sum: %s, type: int64%s }%s }%s
                    serve: { from: assembled, sync: [{ id: out, source: dest }] }
                    """.formatted(descendantRollup || referenceRollup ? ", p: input.parts" : "", arrayRollup ? "as: array\n          path: items\n          arrayKey: [_id]" : "as: rollup", descendantRollup ? "$line_total" : referenceRollup ? "'=after.amount * after.detail.score'" : "$amount",
                            referenceRollup ? ", default: 42" : "",
                            referenceRollup ? ", tolerant: { sum: '=has(after.detail) ? after.amount * after.detail.score : 0', type: int64, default: 42 }"
                                    + ", reward: { sum: '=after.amount * after.detail.score', filter: \"=after.detail.code == 'reward'\", type: int64, default: 42 }" : "",
                            descendantRollup ? "\n          embed: [{ from: p, key: [_id], on: { item_id: _id }, as: array, path: parts, rollup: { line_total: { sum: $amount, type: int64, default: 0 } } }]"
                            : referenceRollup ? "\n          embed: [{ from: p, key: [_id], on: { _id: part_id }, as: object, path: detail }]" : "") : prefixNest ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: selected, type: filter, from: input.orders, expr: "after.status == 'open'" }
                      - { id: priced, from: selected, type: map, fields: { price: $amount, tag: kept } }
                      - id: assembled
                        type: nest
                        from: { o: priced, i: input.items }
                        root:
                          from: o
                          key: [_id]
                          embed: [{ from: i, key: [_id], on: { order_id: _id }, as: array, path: items, arrayKey: [_id] }]
                    serve: { from: assembled, sync: [{ id: out, source: dest }] }
                    """ : nested ? """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: { o: input.orders, i: input.items, p: input.parts%s }
                        root:
                          from: o
                          key: [_id]
                          embed:
                            - from: i
                              key: [_id]
                              on: { order_id: _id }
                              as: %s
                              path: %s%s
                              embed:
                                - { from: p, key: [_id], on: { item_id: _id }, as: array, path: parts, arrayKey: [_id] }
                    %s%sserve: { from: %s, sync: [{ id: out, source: dest }] }
                    """.formatted(twoNests ? "" : ", t: input.tags", objectParent ? "object" : "array",
                            dotted ? "detail.items" : "items", objectParent ? "" : "\n          arrayKey: [_id]", twoNests ? """
                      - id: shipped
                        type: nest
                        from: { document: assembled, t: input.tags }
                        root:
                          from: document
                          key: [_id]
                          embed: [{ from: t, key: [_id], on: { order_id: _id }, as: array, path: shipments, arrayKey: [_id] }]
                    """ : "        - { from: t, key: [_id], on: { order_id: _id }, as: array, path: tags, arrayKey: [_id] }\n",
                            nestMap ? "  - { id: priced, from: " + (twoNests ? "shipped" : "assembled")
                                    + ", type: map, fields: { total: $amount } }\n" : "",
                            nestMap ? "priced" : "assembled") : """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - { id: priced, from: input.orders, type: map, fields: { price: $amount } }
                      - { id: eligible, from: priced, type: filter, expr: "after.price >= 348" }
                    serve: { from: eligible, sync: [{ id: out, source: dest }] }
                    """);
            if (gathered) io.tapstate.core.dsl.Workspace.of(List.of(input, target, pipeline));
            var store = f.configuration.artifacts();
            assertThat(store.replace("input",CanonicalHash.of(store.get("input").orElseThrow()),input)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(store.create(target)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(store.replace("flow",CanonicalHash.of(store.get("flow").orElseThrow()),pipeline)).isEqualTo(ArtifactMutation.REPLACED);
            var selection=new ValidationTaskStore.Selection("flow",List.of("out"));
            var schemas = f.cache.schemas(f.scope,()->{});
            for (var resource : List.of(input,target)) {
                var discovered = new io.tapstate.adapters.pdk.PdkSchemaDiscoverer(provisioner).discoverWithArtifact(
                        new ConnectionConfig(resource.id(),resource.connector(),resource.config()));
                var provenance = new SchemaStore.Provenance(CanonicalHash.of(resource),provisioner.resolve(resource.connector()).contentHash());
                schemas.save(new DiscoveredSourceModel(resource.id(),resource.connector(),System.currentTimeMillis(),discovered.model()),
                        provenance,discovered.validationModels());
                var publishedTable = aggregate && resource == target ? "totals" : "orders";
                assertThat(schemas.observedTable(resource.id(),publishedTable,provenance,Duration.ofSeconds(5)).orElseThrow().modelVersion()).isNotBlank();
            }
            boolean count = method == ValidationMethod.COUNT;
            ValidationTaskSpec comparison;
            try (var permit=io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO,f.suffix,f.configuration,f.cache)) {
                var metadata = new NativeValidationMetadata(f.configuration,f.resources,provisioner,Clock.systemUTC(),()->schemas);
                if (!nested && join==null && count) {
                    var collapsed = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                            version: tapstate/v1
                            kind: pipeline
                            id: flow
                            source: input
                            transforms:
                              - { id: collapsed, from: input.orders, type: map, fields: { _id: 1 } }
                            serve: { from: collapsed, sync: [{ id: out, source: dest, match_fields: [_id] }] }
                            """);
                    assertThat(store.replace("flow",CanonicalHash.of(pipeline),collapsed)).isEqualTo(ArtifactMutation.REPLACED);
                    try (var check = new NativeValidationEvaluation(metadata).evaluate(new ValidationEvaluation.Request(
                            selection,List.of(new ValidationEvaluation.Choice("orders","out","input","orders")),
                            method,Map.of(),f.comparison,java.time.Instant.now().plusSeconds(30)))) {
                        assertThat(check.comparison()).as("constant upsert key cannot certify raw source count").isEmpty();
                    }
                    assertThat(store.replace("flow",CanonicalHash.of(collapsed),pipeline)).isEqualTo(ArtifactMutation.REPLACED);
                }
                f.startup=new NativeValidationStartup(org.mockito.Mockito.mock(io.tapstate.runtime.engine.Engine.class),
                        org.mockito.Mockito.mock(ValidationPipelineInitials.class),f.configuration,f.cache,f.scope,()->{},metadata);
                var evaluator = new NativeValidationEvaluation(metadata);
                var service = new ValidationConfigurationService("cluster",f.tasks,evaluator,
                        org.mockito.Mockito.mock(ValidationSchedule.Calculator.class),new AuditGate(event->{},Clock.systemUTC()),Clock.systemUTC());
                var choices=List.of(new ValidationConfigurationService.Choice("orders","out","input","orders"));
                if (gathered && !duplicateMember && (!elementGather || displayIndex)) {
                    assertGatheredOrdinalRefused(service, displayIndex, f.task.generation().toString(), "1", choices);
                }
                var confirmations=count?Map.<String,ValidationConfigurationService.Confirmation>of():
                        Map.of("orders",new ValidationConfigurationService.Confirmation(UUID.randomUUID().toString(),
                                renameExpand ? List.of(new ValidationConfigurationService.Pair("order_id", "order_id"),
                                        new ValidationConfigurationService.Pair("seq", "seq"))
                                        : List.of(new ValidationConfigurationService.Pair("_id","_id"))));
                var authored=new ValidationConfigurationService.Input("flow","task",f.task.generation().toString(),"1",
                        method.name(),choices,confirmations);
                String fingerprint;
                try(var evaluation=service.evaluate(authored)){
                    assertThat(evaluation.view().mappings().getFirst().readiness()).as("observations: %s",evaluation.view().mappings()).isEqualTo("AVAILABLE");
                    if (appendUnion || "INNER".equals(join) || objectParent) {
                        var inputs = evaluation.view().mappings().getFirst().inputs();
                        assertThat(inputs).filteredOn(inputPlan -> inputPlan.role().equals("DEPENDENCY"))
                                .isNotEmpty().allSatisfy(dependency -> assertThat(dependency.readCandidate())
                                        .isEqualTo(appendUnion ? "NATIVE_COUNT" : "LOOKUP"));
                        assertThat(inputs.getLast().readCandidate()).isEqualTo(count ? "NATIVE_COUNT" : "ORDERED_SCAN");
                    }
                    fingerprint=evaluation.view().fingerprint();
                }
                var command=new ValidationConfigurationService.Save(authored,fingerprint,UUID.randomUUID().toString(),10,null,false);
                assertThat(service.save("operator",command).outcome()).isEqualTo("APPLIED");
                assertThat(service.save("operator",command).outcome()).isEqualTo("DUPLICATE");
                comparison=f.tasks.read("flow","task").orElseThrow().comparison();
                assertThat(comparison.hasOperatorBindings()).isTrue();
                if (gathered && !duplicateMember && (!elementGather || displayIndex)) {
                    var saved = f.tasks.read("flow", "task").orElseThrow();
                    assertGatheredOrdinalRefused(service, displayIndex, f.task.generation().toString(), Long.toString(saved.revision()), choices);
                    assertThat(f.tasks.read("flow", "task").orElseThrow().comparison()).isEqualTo(comparison);
                }
                if (appendUnion) {
                    var binding = comparison.mappings().getFirst().operator();
                    assertThat(binding.source().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.NATIVE_COUNT);
                    assertThat(binding.branches()).singleElement().satisfies(branch -> {
                        assertThat(branch.table().sourceId()).isEqualTo("input");
                        assertThat(branch.table().table()).isEqualTo("items");
                        assertThat(branch.read().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.NATIVE_COUNT);
                    });
                }
                if ((nestFilter || prefixNest) && count) {
                    var binding = comparison.mappings().getFirst().operator();
                    assertThat(binding.source().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.ORDERED_SCAN);
                    assertThat(binding.target().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.NATIVE_COUNT);
                    if (filterMemberObject)
                        assertThat(NativeValidationOwnerReservations.executionBudget(new ValidationRunSpec(comparison, ValidationMode.FULL, method), 1).reads()).isEqualTo(3);
                }
                if (renameExpand) {
                    var binding = comparison.mappings().getFirst().operator();
                    assertThat(binding.source().physicalKey()).extracting(ValidationKeyBinding.Component::path).containsExactly(List.of("_id"));
                    if (!count) assertThat(binding.comparisonKey()).extracting(component -> component.binding().path())
                            .containsExactly(List.of("order_id"), List.of("seq"));
                }
                if (flat || rollup && !count) {
                    var expected = flat ? ValidationOperatorBinding.Shape.FLAT
                            : arrayRollup ? ValidationOperatorBinding.Shape.ARRAY : ValidationOperatorBinding.Shape.GROUP;
                    var relations = comparison.mappings().getFirst().operator().relations();
                    if (descendantRollup && !count) {
                        assertThat(relations).extracting(ValidationOperatorBinding.Relation::shape)
                                .containsExactly(ValidationOperatorBinding.Shape.ARRAY, ValidationOperatorBinding.Shape.ARRAY);
                        assertThat(relations.getLast().parentId()).isEqualTo(relations.getFirst().id());
                    } else if (referenceRollup) {
                        assertThat(relations).extracting(ValidationOperatorBinding.Relation::shape)
                                .containsExactly(ValidationOperatorBinding.Shape.ARRAY, ValidationOperatorBinding.Shape.OBJECT);
                    } else if (flatNested) {
                        assertThat(relations).extracting(ValidationOperatorBinding.Relation::shape)
                                .containsExactly(ValidationOperatorBinding.Shape.FLAT,
                                        flatObject ? ValidationOperatorBinding.Shape.OBJECT : ValidationOperatorBinding.Shape.ARRAY);
                        assertThat(relations.getLast().parentId()).isEqualTo(relations.getFirst().id());
                    } else {
                        assertThat(relations).singleElement().extracting(ValidationOperatorBinding.Relation::shape).isEqualTo(expected);
                    }
                }
                var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,method);
                try (var occupiedReads = (nestFilter || prefixNest) && count && !filterMissingValue ? leaveExactNestReadSlots(f, spec, sourceDb, database) : null) {
                var request=new ValidationOwnerRouter.Request("flow","task",f.task.generation(),2,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
                var accepted=f.owners.reserve(request);
                assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                var identity=new ValidationRunIdentity(accepted.owner(),"task",request.run(),ValidationMode.FULL,spec.fingerprint(),2,comparison.comparisonRulesVersion());
                var start=new ValidationReportAdmission.Start(f.task,2,1,request.command().toString(),identity);
                var reservation=f.owners.take(start);
                if ((nestFilter || prefixNest) && count) {
                    int expectedReaders = filterMemberObject ? 3 : 2;
                    assertThat(reservation.dataEnvelope.connections()).isEqualTo(expectedReaders);
                    assertThat(reservation.dataEnvelope.reads()).isEqualTo(expectedReaders);
                }
                var access=reservation.access();
                runs.start(start,new NativeValidationFullJob(reservation,registry,f.member,f.process,runs,
                        new NativeValidationPdkPlans(provisioner, Clock.systemUTC())));
                var reference=new ValidationReports.Reference("flow","task",ValidationMode.FULL,identity.runId(),f.task.generation(),1);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(() ->
                        access.reports().find(reference).filter(row -> row.closed() && row.terminal()!=null).isPresent());
                var report=access.reports().find(reference).orElseThrow();
                if (gathered) {
                    var binding = comparison.mappings().getFirst().operator();
                    assertThat(binding.source().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.ORDERED_SCAN);
                    assertThat(binding.target().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.NATIVE_COUNT);
                    assertThat(binding.relations()).hasSize(1);
                    assertThat(NativeValidationOwnerReservations.executionBudget(spec, 1).reads()).isEqualTo(2);
                    assertThat(report.rootCount()).isZero();
                    if (duplicateMember || missingMember) {
                        assertThat(report.terminal()).isEqualTo(ValidationRunState.FAILED);
                        assertThat(report.failure().code()).isEqualTo(ValidationError.READ_FAILED.code());
                        assertThat(report.counts()).isEmpty();
                    } else {
                        assertThat(report.terminal()).as("failure: %s", report.failure()).isEqualTo(ValidationRunState.COMPLETED);
                        assertThat(report.specification()).isEqualTo(spec);
                        assertThat(report.counts()).singleElement().satisfies(summary -> {
                            assertThat(summary.sourceCount()).isEqualTo(4L);
                            assertThat(summary.targetCount()).isEqualTo(3L);
                        });
                    }
                    NativeValidationFullJobIT.await(() -> f.resources.snapshot().metadataFrames() == 0
                            && f.resources.snapshot().processReserved().isEmpty());
                    return;
                }
                if (nestFault == NestFault.CHILD_CODEC) {
                    assertThat(report.terminal()).isEqualTo(ValidationRunState.FAILED);
                    assertThat(report.rootCount()).isZero();
                    assertThat(report.tableFailures()).isEmpty();
                    assertThat(report.failure().code()).isEqualTo(ValidationError.CODEC_VALUE_UNAVAILABLE.code());
                    assertThat(report.failure().params()).containsEntry("connector", "mongodb")
                            .containsEntry("field", "items/parts/detail/fee");
                    assertThat(report.failure().message()).contains("mongodb", "items/parts/detail/fee");
                    assertThat(report.failure().technical()).contains("PdkValidationCodecs");
                    assertThat(access.reports().find(reference).orElseThrow().failure()).isEqualTo(report.failure());
                    return;
                }
                if (filterMissingValue && count) {
                    assertThat(report.terminal()).isEqualTo(ValidationRunState.FAILED);
                    assertThat(report.failure().code()).as("first run failure: %s", report.failure()).isEqualTo(ValidationError.READ_FAILED.code());
                    assertThat(report.counts()).isEmpty();
                    assertThat(report.rootCount()).isZero();
                    return;
                }
                if (overflow && method == ValidationMethod.FULL_COLUMN) {
                    assertThat(report.terminal()).isEqualTo(ValidationRunState.FAILED);
                    assertThat(report.failure().code()).isEqualTo(
                            io.tapstate.core.dsl.aggregate.RollupError.OVERFLOW.code());
                    assertThat(report.rootCount()).isZero();
                    return;
                }
                assertThat(report.terminal()).as("run failure: %s",report.failure()).isEqualTo(ValidationRunState.COMPLETED);
                assertThat(report.specification()).isEqualTo(spec);
                if (count) {
                assertThat(report.rootCount()).isZero();
                assertThat(report.counts()).singleElement().satisfies(check -> {
                    if (appendUnion) assertThat(check.sourceCount()).isEqualTo(4);
                    else assertThat(check.sourceCount()).isEqualTo(nestFilter || prefixNest ? 2 : union || expand || descendantRollup ? 3 : nested || join!=null?1:3);
                    assertThat(check.targetCount()).isEqualTo(descendantRollup || renameExpand ? 3 : !nestFilter && !prefixNest && (nested || replay) ? 1 : 2);
                });
                if (nestFilter || prefixNest) {
                    assertThat(businessReads(f, sourceDb, "orders")).isPositive();
                    assertThat(businessReads(f, sourceDb, "items")).isGreaterThanOrEqualTo(prefixNest ? 2 : 4);
                    if (filterMemberObject) assertThat(businessReads(f, sourceDb, "parts")).isGreaterThanOrEqualTo(4);
                    assertThat(businessReads(f, database, "orders")).isPositive();
                }
                } else {
                    assertThat(report.rootCount()).isEqualTo(renameExpand ? method == ValidationMethod.FULL_COLUMN ? 3 : 2 : referenceRollup ? 2 : fullUnion ? 4 : nestFilter || prefixNest ? method == ValidationMethod.FULL_COLUMN || filterDuplicate ? 3 : 2 : flat ? 3 : wrongParent || left ? 1 : join!=null && !replay ? (method==ValidationMethod.UNIQUE_KEY ? 1 : 2) : nested || replay ? (method==ValidationMethod.UNIQUE_KEY ? 0 : 1) : method==ValidationMethod.UNIQUE_KEY ? 3 : 4);
                    var roots=access.reports().roots(reference,new ValidationReports.Paging(0,100));
                    assertThat(roots.items()).hasSize((int)report.rootCount());
                    for (var summary:roots.items())assertThat(access.reports().root(reference,summary.id()).orElseThrow().root()).isEqualTo(summary.root());
                    var differences=f.raw.getDatabase(f.configName).getCollection("validation_differences").find().into(new ArrayList<>());
                    assertThat(differences).hasSize((int)report.rootCount());
                    if (repeated) {
                        var payload = root(differences, "orders", 1).get("payload", Document.class);
                        assertThat(payload.get("counts", Document.class)).containsOnlyKeys("SOURCE_CARDINALITY");
                        assertThat(payload.getList("findings", Document.class)).singleElement().satisfies(issue ->
                                assertThat(issue.get("multiplicity", Document.class))
                                        .containsEntry("occurrences", 2L).containsEntry("exact", true));
                        assertThat(payload.getList("notCompared", Document.class)).isNotEmpty();
                    }
                    boolean sawValue=false;
                    if (renameExpand) {
                        assertThat(expandedRoot(differences, 1, 2).getEmbedded(List.of("payload", "counts"), Document.class))
                                .containsOnlyKeys("TARGET_MISSING");
                        assertThat(expandedRoot(differences, 2, 0).getEmbedded(List.of("payload", "counts"), Document.class))
                                .containsOnlyKeys("TARGET_EXTRA");
                    }
                    if (referenceRollup) {
                        var missing = root(differences, "orders", 104).get("payload", Document.class);
                        assertThat(missing.get("counts", Document.class)).containsOnlyKeys("SOURCE_REFERENCE_MISSING");
                        assertThat(missing.getList("operands", Document.class)).isEmpty();
                        assertThat(missing.getList("findings", Document.class).getFirst().toJson()).contains("items", "detail", "15");
                    }
                    if (fullUnion) {
                        // A disjoint row found only on the second branch must retain its non-key fields.
                        var disjoint = root(differences, "orders", 4).get("payload", Document.class);
                        assertThat(disjoint.get("counts", Document.class)).containsOnlyKeys("TARGET_VALUE");
                        var overlap = root(differences, "orders", 2).get("payload", Document.class);
                        assertThat(overlap.get("counts", Document.class)).containsOnlyKeys("SOURCE_DUPLICATE");
                        assertThat(overlap.get("checks", Document.class))
                                .containsEntry("IDENTITY", ValidationRootCheck.Status.COMPLETE.name())
                                .containsEntry("PARTICIPATION", ValidationRootCheck.Status.COMPLETE.name())
                                .containsEntry("VALUES", ValidationRootCheck.Status.BLOCKED.name());
                        assertThat(overlap.getList("operands", Document.class)).isEmpty();
                        assertThat(root(differences, "orders", 3).getEmbedded(List.of("payload", "counts"), Document.class))
                                .containsOnlyKeys("TARGET_MISSING");
                    }
                    if (nestFilter || prefixNest) {
                        if (filterDuplicate) {
                            var ambiguous = root(differences, "orders", 101).get("payload", Document.class);
                            assertThat(ambiguous).containsEntry("participation", "SHOULD_EXIST");
                            assertThat(ambiguous.get("counts", Document.class)).containsOnlyKeys("SOURCE_DUPLICATE");
                        }
                        var residual = root(differences, "orders", 102).get("payload", Document.class);
                        if (filterMissingValue) {
                            assertThat(residual).containsEntry("participation", "UNKNOWN").containsEntry("targetPresence", "NOT_READ");
                            assertThat(residual.get("counts", Document.class)).containsOnlyKeys("SOURCE_FIELD_MISSING");
                            var location = residual.getList("findings", Document.class).getFirst().get("location", Document.class);
                            assertThat(location.getList("fieldPath", Object.class)).containsExactly("amount");
                            assertThat(location.get("scope", Document.class).getList("ancestors", Document.class))
                                    .singleElement().satisfies(member -> {
                                        assertThat(member.getList("fieldPath", String.class)).containsExactly("items");
                                        assertThat(member.getList("key", Document.class).getFirst()
                                                .getEmbedded(List.of("value", "unscaled"), String.class)).isEqualTo("15");
                                    });
                        } else {
                            assertThat(residual.get("counts", Document.class)).containsOnlyKeys("TARGET_EXTRA");
                        }
                        assertThat(root(differences, "orders", 103).getEmbedded(List.of("payload", "counts"), Document.class))
                                .containsOnlyKeys("TARGET_MISSING");
                    }
                    for (var difference : differences) {
                        var payload = difference.get("payload",Document.class);
                        assertThat(payload.getInteger("evidenceVersion")).isEqualTo(2);
                        if(missingKey){
                            assertThat(payload.get("counts",Document.class)).containsKey("TARGET_KEY_INVALID").doesNotContainKey("TARGET_MISSING");
                            var unbound=payload.getList("unboundMembers",Document.class).getFirst();
                            assertThat(unbound).containsEntry("position",0).containsEntry("side","TARGET");
                            assertThat(unbound.get("identity",Document.class).toJson()).contains("102","orders");
                            if (objectParent) {
                                assertThat(unbound.getEmbedded(List.of("finding", "location", "fieldPath"), List.class))
                                        .containsExactly("items", "parts", 0, "_id");
                            } else {
                                assertThat(unbound.get("finding",Document.class).toJson()).contains("items","parts","11").doesNotContain("501");
                            }
                        }
                        if (flat) {
                            var counts = payload.get("counts", Document.class);
                            if (root(differences, "orders", 102).equals(difference)) {
                                assertThat(counts).containsKey("SOURCE_FIELD_CONFLICT");
                                assertThat(counts.containsKey("TARGET_VALUE")).isEqualTo(method == ValidationMethod.FULL_COLUMN && !flatMissingKey);
                                if (flatMissingKey) {
                                    assertThat(counts).containsKey("TARGET_KEY_INVALID").doesNotContainKey("TARGET_MISSING");
                                    assertThat(payload.getList("unboundMembers", Document.class)).singleElement().satisfies(member -> {
                                        assertThat(member).containsEntry("position", 1);
                                        assertThat(member.getEmbedded(List.of("finding", "location", "fieldPath"), List.class))
                                                .containsExactly("packages", 1, "_id");
                                    });
                                }
                            } else if (root(differences, "orders", 103).equals(difference)) {
                                assertThat(counts).containsOnlyKeys("SOURCE_CARDINALITY");
                                var finding = payload.getList("findings", Document.class).getFirst();
                                assertThat(finding.get("multiplicity", Document.class))
                                        .containsEntry("occurrences", 2L).containsEntry("exact", true);
                                assertThat(payload.getList("samples", Document.class)).singleElement().satisfies(sample ->
                                        assertThat(sample.getEmbedded(List.of("source", "identity", "table"), String.class))
                                                .isEqualTo("orders"));
                            } else {
                                assertThat(difference).isEqualTo(root(differences, "orders", 104));
                                assertThat(counts).containsOnlyKeys("TARGET_MISSING");
                            }
                        }
                        if (wrongParent) {
                            assertThat(payload.get("counts", Document.class)).containsOnlyKeys("TARGET_MISSING", "TARGET_EXTRA");
                            assertThat(payload.getList("findings", Document.class)).satisfiesExactlyInAnyOrder(
                                    finding -> assertNestMemberFinding(finding, "TARGET_MISSING", "11"),
                                    finding -> assertNestMemberFinding(finding, "TARGET_EXTRA", "12"));
                        }
                        if (payload.get("counts",Document.class).containsKey("TARGET_VALUE")) {
                            sawValue=true;
                            var comparisonValue = payload.getList("operands",Document.class).getFirst();
                            if (renameExpand) {
                                assertThat(difference).isEqualTo(expandedRoot(differences, 1, 1));
                                assertComposedValue(payload.getList("operands", Document.class),
                                        "items", List.of(), List.of(), "4", "99");
                            } else if (objectParent) {
                                assertThat(comparisonValue.get("source", Document.class).toJson()).contains("349");
                                assertThat(comparisonValue.get("target", Document.class).toJson()).contains("999");
                                var location = comparisonValue.getEmbedded(List.of("finding", "location"), Document.class);
                                assertThat(location.getList("fieldPath", String.class)).containsExactly("amount");
                                assertThat(location.get("scope", Document.class).getList("ancestors", Document.class))
                                        .singleElement().satisfies(member -> {
                                            assertThat(member.getList("fieldPath", String.class)).containsExactly("items", "parts");
                                            assertThat(member.getList("key", Document.class).getFirst()
                                                    .getEmbedded(List.of("value", "unscaled"), String.class)).isEqualTo("501");
                                        });
                            } else if (nestMap) {
                                assertThat(difference).isEqualTo(root(differences, "orders", 102));
                                var operands = payload.getList("operands", Document.class);
                                assertThat(operands).hasSize(twoNests ? 3 : 2);
                                assertThat(operands).allSatisfy(operand -> {
                                    var location = operand.getEmbedded(List.of("finding", "location"), Document.class);
                                    boolean atRoot = location.get("scope", Document.class).getList("ancestors", Document.class).isEmpty();
                                    assertThat(operand.getString("ruleStepId")).isEqualTo(atRoot ? "priced" : "assembled");
                                });
                                assertComposedValue(operands, "total", List.of(), List.of(), "349", "999");
                                assertComposedValue(operands, "amount", List.of("items", "parts"), List.of("11", "501"), "349", "999");
                                if (twoNests) assertComposedValue(operands, "fee", List.of("shipments"), List.of("77"), "20", "25");
                            } else if (flatObject) {
                                assertThat(difference).isEqualTo(root(differences, "orders", 102));
                                var location = comparisonValue.get("finding", Document.class).get("location", Document.class);
                                assertThat(location.getList("fieldPath", String.class)).containsExactly("package", "amount");
                                assertThat(location.get("scope", Document.class).getList("ancestors", Document.class)).isEmpty();
                                assertThat(comparisonValue.get("source", Document.class).toJson()).contains("349");
                                assertThat(comparisonValue.get("target", Document.class).toJson()).contains("999");
                            } else if (flatNested) {
                                assertThat(difference).isEqualTo(root(differences, "orders", 102));
                                var location = comparisonValue.get("finding", Document.class).get("location", Document.class);
                                assertThat(location.getList("fieldPath", String.class)).containsExactly("amount");
                                assertThat(location.get("scope", Document.class).getList("ancestors", Document.class))
                                        .singleElement().satisfies(member -> {
                                            assertThat(member.getList("fieldPath", String.class)).containsExactly("packages");
                                            assertThat(member.getList("key", Document.class).getFirst()
                                                    .getEmbedded(List.of("value", "unscaled"), String.class)).isEqualTo("501");
                                        });
                                assertThat(comparisonValue.get("source", Document.class).toJson()).contains("349");
                                assertThat(comparisonValue.get("target", Document.class).toJson()).contains("999");
                            } else if (prefixNest) {
                                assertThat(difference).isEqualTo(root(differences, "orders", 101));
                                assertComposedValue(payload.getList("operands", Document.class), "price", List.of(), List.of(), "5", "999");
                            } else if (objectValue) {
                                assertThat(difference).isEqualTo(root(differences, "orders", 101));
                                assertThat(payload.getList("samples", Document.class)).anySatisfy(sample -> {
                                    assertThat(sample.get("finding", Document.class).getString("kind")).isEqualTo("SOURCE_FIELD_CONFLICT");
                                    var parent = sample.getEmbedded(List.of("source", "identity"), Document.class);
                                    assertThat(parent.getString("table")).isEqualTo("items");
                                    assertThat(parent.getList("actualKey", Document.class).getFirst()
                                            .getEmbedded(List.of("value", "unscaled"), String.class)).isEqualTo("12");
                                }).anySatisfy(sample -> {
                                    assertThat(sample.get("finding", Document.class).getString("kind")).isEqualTo("TARGET_VALUE");
                                    var sampleIdentity = sample.getEmbedded(List.of("source", "identity"), Document.class);
                                    assertThat(sampleIdentity.getString("table")).isEqualTo("parts");
                                    assertThat(sampleIdentity.getList("actualKey", Document.class).getFirst()
                                            .getEmbedded(List.of("value", "unscaled"), String.class)).isEqualTo("111");
                                    var location = sample.getEmbedded(List.of("finding", "location"), Document.class);
                                    assertThat(location.getList("fieldPath", String.class)).containsExactly("detail", "score");
                                    assertThat(location.get("scope", Document.class).getList("ancestors", Document.class))
                                            .singleElement().satisfies(member -> assertThat(member.getList("fieldPath", String.class))
                                                    .containsExactly("items"));
                                });
                            } else if (nestFilter) {
                                assertThat(difference).isEqualTo(root(differences, "orders", 101));
                                assertThat(comparisonValue.get("source", Document.class).toJson()).contains("5");
                                assertThat(comparisonValue.get("target", Document.class).toJson()).contains("1");
                                var location = comparisonValue.get("finding", Document.class).get("location", Document.class);
                                assertThat(location.getList("fieldPath", String.class)).containsExactly("amount");
                                assertThat(location.get("scope", Document.class).getList("ancestors", Document.class))
                                        .singleElement().satisfies(member -> {
                                            assertThat(member.getList("fieldPath", String.class)).containsExactly("items");
                                            assertThat(member.getList("key", Document.class).getFirst()
                                                    .getEmbedded(List.of("value", "unscaled"), String.class)).isEqualTo("11");
                                        });
                            } else if (rollup) {
                                assertThat(comparisonValue.get("finding", Document.class).getEmbedded(List.of("location", "fieldPath"), List.class))
                                        .containsExactly("total");
                                assertThat(difference.get("root", Document.class).toJson()).contains("102");
                                assertThat(comparisonValue.get("source", Document.class).toJson()).contains(referenceRollup ? "14" : "7");
                                assertThat(comparisonValue.get("target", Document.class).toJson()).contains(referenceRollup ? "15" : "8");
                            } else if (fullUnion && difference.equals(root(differences, "orders", 4))) {
                                assertThat(comparisonValue.get("source", Document.class)
                                        .getEmbedded(List.of("value", "value", "value"), Long.class)).isEqualTo(40L);
                                assertThat(comparisonValue.get("target", Document.class)
                                        .getEmbedded(List.of("value", "value", "value"), Long.class)).isEqualTo(41L);
                            } else {
                                if (dotted) assertThat(comparisonValue.getEmbedded(List.of("finding", "location", "scope"), Document.class)
                                        .getList("ancestors", Document.class)).extracting(member -> member.getList("fieldPath", String.class))
                                        .containsExactly(List.of("detail", "items"), List.of("parts"));
                                if(nested && !flat)assertThat(comparisonValue.get("finding",Document.class).toJson()).contains("items","parts","501","amount");
                                assertThat(comparisonValue.get("source",Document.class).toJson()).contains("349");
                                assertThat(comparisonValue.get("target",Document.class).toJson()).contains("999");
                            }
                        }
                    }
                    assertThat(sawValue).isEqualTo(method==ValidationMethod.FULL_COLUMN && !missingKey && !wrongParent && !flatMissingKey && !repeated);
                }
                }
                NativeValidationFullJobIT.await(()->f.resources.snapshot().metadataFrames()==0&&f.resources.snapshot().processReserved().isEmpty());
                if ("UNION_ADMISSION".equals(join)) {
                    checkOperatorAdmission(f);
                }
                if ("UNION_FULL".equals(join)) {
                    var saved = f.tasks.read("flow", "task").orElseThrow();
                    var node = WorkloadClaimFence.from(f.node);
                    var history = f.configuration.loadValidationAccess("flow", f.scope, f.cache, () -> {});
                    var page = new ValidationReports.Paging(0, 10);
                    var originals = history.reports().history("flow", "task", ValidationMode.FULL, page).items();
                    assertThat(originals).hasSize(1);
                    assertThat(history.settledFullHistory(node, saved, spec)).isTrue();
                    assertThat(history.settledManualHistory(node, saved, spec)).isFalse();
                    var original = new Document("_id.runId", originals.getFirst().reference().runId());
                    var controls = f.raw.getDatabase(f.cacheName).getCollection("validation_runs");
                    assertThat(controls.updateOne(original, new Document("$set", new Document("retired", false)))
                            .getModifiedCount()).isOne();
                    assertThat(history.settledFullHistory(node, saved, spec)).isFalse();
                    assertThat(controls.updateOne(original, new Document("$set", new Document("retired", true)))
                            .getModifiedCount()).isOne();
                    assertThat(history.settledFullHistory(node, saved, spec)).isTrue();
                    var reports = f.raw.getDatabase(f.configName).getCollection("validation_reports");
                    var detached = reports.findOneAndDelete(original);
                    assertThat(detached).isNotNull();
                    assertThat(history.settledFullHistory(node, saved, spec)).isFalse();
                    reports.insertOne(detached);
                    assertThat(history.settledFullHistory(node, saved, spec)).isTrue();
                    assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, saved.revision(), comparison,
                            saved.settings(), UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
                    var next = f.tasks.read("flow", "task").orElseThrow();
                    assertThat(next.revision()).isGreaterThan(saved.revision());
                    assertThat(history.settledFullHistory(node, saved, spec)).isFalse();
                    assertThat(history.settledFullHistory(node, next, spec)).isFalse();
                    var prior = saved.full().permission().start().run().owner();
                    var successor = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), next.revision(),
                            next.full().nextStartSequence(), "FULL", UUID.randomUUID(), UUID.randomUUID().toString());
                    var grant = f.owners.reserveManualOperators(successor);
                    assertThat(grant.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                    assertThat(grant.owner().claimGeneration()).isGreaterThan(prior.claimGeneration());
                    assertThat(grant.owner().executionGeneration()).isGreaterThan(prior.executionGeneration());
                    assertThat(f.owners.reserveManualOperators(successor)).isEqualTo(grant);
                    var reserved = f.owners.original(successor, grant.owner());
                    try (var attempt = f.owners.take(reserved)) {
                        assertThat(attempt.manualDirectFull()).isFalse();
                        assertThat(attempt.access().countHandles()).isEmpty();
                        assertThatThrownBy(() -> attempt.access().control().snapshot(prior)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
                        var run = new ValidationControlStore.Run(reserved.run(), attempt.countingGeneration(), reserved, attempt.spec());
                        assertThatThrownBy(() -> attempt.startControl().join(run)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
                        assertThat(f.tasks.read("flow", "task")).contains(next);
                    }
                    assertThat(history.reports().history("flow", "task", ValidationMode.FULL, page).items()).isEqualTo(originals);
                }
            }
            assertThat(f.configuration.operatorValidationWritesEnabled()).isFalse();
        }
    }

    private static ValidationMemberResources.Unbound leaveExactNestReadSlots(NativeValidationOwnerReservationsIT.Fixture f,
            ValidationRunSpec spec, String source, String target) {
        f.raw.getDatabase(source).runCommand(new Document("profile", 2));
        f.raw.getDatabase(target).runCommand(new Document("profile", 2));
        int reads = NativeValidationOwnerReservations.executionBudget(spec, 1).reads();
        int spare = f.resources.snapshot().data().capacity().reads() - reads;
        try (var deniedSlot = f.resources.reserve(new ValidationLocalBudget.Amount(0, 0, 0, spare + 1), 0)) {
            var request = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), 2, 1, "FULL",
                    UUID.randomUUID(), UUID.randomUUID().toString());
            var refusal = f.owners.reserve(request);
            assertThat(refusal.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.CAPACITY);
            assertThat(refusal.reasonCode()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED.code());
            assertThat(f.member.getJet().getJobs()).isEmpty();
            assertThat(businessReads(f, source, "orders")).isZero();
            assertThat(businessReads(f, source, "items")).isZero();
            assertThat(businessReads(f, source, "parts")).isZero();
            assertThat(businessReads(f, target, "orders")).isZero();
        }
        return f.resources.reserve(new ValidationLocalBudget.Amount(0, 0, 0, spare), 0);
    }

    private static long businessReads(NativeValidationOwnerReservationsIT.Fixture f, String database, String table) {
        return f.raw.getDatabase(database).getCollection("system.profile").countDocuments(new Document("$or", List.of(
                new Document("command.find", table), new Document("command.aggregate", table), new Document("command.count", table),
                new Document("ns", database + "." + table).append("op", "getmore"))));
    }


    private static void checkOperatorAdmission(NativeValidationOwnerReservationsIT.Fixture f) throws Exception {
        var saved = f.tasks.read("flow", "task").orElseThrow();
        var request = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), saved.revision(),
                saved.full().nextStartSequence(), "FULL", UUID.randomUUID(), UUID.randomUUID().toString());
        var grant = f.owners.reserveManualOperators(request);
        assertThat(grant.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
        var reserved = f.owners.original(request, grant.owner());
        try (var attempt = f.owners.take(reserved)) {
            assertThat(attempt.manualDirectFull()).isFalse();
            var run = new ValidationControlStore.Run(reserved.run(), attempt.countingGeneration(), reserved, attempt.spec());
            assertThatThrownBy(() -> attempt.startControl().join(run)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
            var control = attempt.startControl();
            var admission = attempt.access().admissions();
            assertThat(admission.reserve(reserved)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
            var begin = new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING);
            assertThatThrownBy(() -> control.transition(begin)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
            assertThat(control.read(grant.owner(), run).orElseThrow().state()).isEqualTo(ValidationRunState.STARTING);
            assertThat(admission.open(new ValidationReportAdmission.Open(reserved, attempt.spec())))
                    .isEqualTo(ValidationReportAdmission.Birth.CREATED);
            var field = Class.forName("io.tapstate.adapters.mongostore.MongoCommandObservation").getDeclaredField("COLLECTIONS");
            field.setAccessible(true);
            @SuppressWarnings("unchecked")
            var observer = (ThreadLocal<java.util.function.BiConsumer<String, String>>) field.get(null);
            var phase = new java.util.concurrent.atomic.AtomicInteger();
            var thread = Thread.currentThread();
            observer.set((op, collection) -> {
                if (op.equals("findAndModify") && collection.equals("workload_claims")) phase.compareAndSet(0, 1);
                if (op.equals("commitTransaction")) phase.compareAndSet(1, 2);
            });
            f.localGuard = () -> {
                if (Thread.currentThread() == thread && phase.compareAndSet(2, 3)) admission.close(reserved);
            };
            try { assertThatThrownBy(() -> control.transition(begin)).isInstanceOf(io.tapstate.core.common.TapstateException.class); }
            finally { f.localGuard = () -> {}; observer.remove(); }
            assertThat(phase).hasValue(3);
            assertThat(control.read(grant.owner(), run).orElseThrow().state()).isEqualTo(ValidationRunState.RUNNING);
            assertThat(f.tasks.read("flow", "task").orElseThrow().full().permission().phase()).isEqualTo(ValidationTaskStore.Phase.CLOSED);
            control.transition(new ValidationControlStore.Transition(run, ValidationRunState.RUNNING, ValidationRunState.STOPPING));
            control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STOPPING, ValidationRunState.STOPPED));
            assertThat(control.retire(new ValidationControlStore.Retirement(run, run.report(), ValidationRunState.STOPPED)))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(control.snapshot(grant.owner()).active()).isEmpty();
        }
    }

    private static void assertComposedValue(List<Document> operands, String field, List<String> paths,
            List<String> keys, String source, String target) {
        assertThat(operands.stream().filter(operand -> operand.getEmbedded(
                List.of("finding", "location", "fieldPath"), List.class).equals(List.of(field))).toList())
                .singleElement().satisfies(operand -> {
                    var ancestors = operand.getEmbedded(List.of("finding", "location", "scope"), Document.class)
                            .getList("ancestors", Document.class);
                    assertThat(ancestors).extracting(member -> member.getList("fieldPath", String.class).getFirst())
                            .containsExactlyElementsOf(paths);
                    assertThat(ancestors).extracting(member -> member.getList("key", Document.class).getFirst()
                                    .getEmbedded(List.of("value", "unscaled"), String.class)).containsExactlyElementsOf(keys);
                    assertThat(operand.get("source", Document.class).toJson()).contains(source);
                    assertThat(operand.get("target", Document.class).toJson()).contains(target);
                });
    }

    private static void assertNestMemberFinding(Document finding, String kind, String item) {
        assertThat(finding.getString("kind")).isEqualTo(kind);
        var scope = finding.getEmbedded(List.of("location", "scope"), Document.class);
        var ancestors = scope.getList("ancestors", Document.class);
        assertThat(ancestors).extracting(ancestor -> ancestor.getList("fieldPath", String.class))
                .containsExactly(List.of("items"), List.of("parts"));
        assertThat(ancestors).extracting(ancestor -> ancestor.getList("key", Document.class).getFirst()
                        .getEmbedded(List.of("value", "unscaled"), String.class))
                .containsExactly(item, "501");
    }

    private static SourceResource seedScan(NativeValidationOwnerReservationsIT.Fixture f, ValidationTaskSpec.Table table, int count) {
        String database = "receipt_" + f.suffix + "_" + table.sourceId();
        var collection = f.raw.getDatabase(database).getCollection(table.table());
        collection.insertMany(java.util.stream.LongStream.rangeClosed(1,count).mapToObj(id -> new Document("id",id)).toList());
        return new SourceResource(table.sourceId(),null,"mongodb",Map.of("uri",MONGO.getReplicaSetUrl(database),"isUri",true),
                SourceMode.SNAPSHOT,List.of(TableRef.literal(table.table())),null,null);
    }

    private static ValidationCountScan.Scalar scanCount(SourceResource source, ValidationTaskSpec.Table table,
            ConnectorRef artifact, NativeValidationOwnerReservations.Reservation original,
            java.util.concurrent.atomic.AtomicInteger calls, Runnable guard) {
        guard.run();
        calls.incrementAndGet();
        var connection = new ConnectionConfig(source.id(),source.connector(),source.config());
        var limits = new ValidationValues.Limits(64 * 1024,8192,32);
        var key = new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number"));
        var query = original.resources().queryExecutor();
        var decode = original.resources().decodeExecutor();
        try (var lease = original.resources().budget().reserve(new ValidationLocalBudget.Amount(16L * 1024 * 1024,2,1,1))) {
            PdkValidationReads.Binding binding;
            try (var metadata = PdkValidationReads.inspect(connection,artifact,CanonicalHash.of(source),table.table(),
                    List.of("id"),guard,query,decode,limits)) {
                binding = metadata.result().binding();
                metadata.close();
                metadata.workersExited().toCompletableFuture().join();
                metadata.rowsReleased().toCompletableFuture().join();
                metadata.cleanupCompleted().toCompletableFuture().join();
            }
            var begin = java.time.Instant.now();
            long count = 0;
            var reader = PdkValidationReads.scan(connection,artifact,CanonicalHash.of(source),table.table(),binding,
                    List.of(key),false,guard,query,decode,2,limits);
            try (reader) {
                while (true) {
                    guard.run();
                    var next = reader.next();
                    if (next.isEmpty()) break;
                    try (var row = next.orElseThrow()) {
                        assertThat(row.values().fields()).containsKey("id");
                        count = Math.incrementExact(count);
                    }
                }
            } finally {
                reader.workersExited().toCompletableFuture().join();
                reader.rowsReleased().toCompletableFuture().join();
                PdkValidationReads.cleanupCompleted(reader).toCompletableFuture().join();
            }
            return new ValidationCountScan.Scalar(table,count,new ValidationCheckEvent.ReadBoundary(
                    UUID.randomUUID().toString(),"ordered-scan",begin,java.time.Instant.now()));
        }
    }

    private void verify(boolean mysql,ValidationMethod method)throws Exception{
        verify(mysql,method,false);
    }
    private void verify(boolean mysql,ValidationMethod method,boolean stringIdentifiers)throws Exception{
        verify(mysql, method, stringIdentifiers, RangeFixture.NONE);
    }

    private enum RangeFixture { NONE, FILTER, FILTER_THEN_NEST, UNIQUE_FILTER, NULLABLE_FILTER }

    @Test @Timeout(180)
    void aSavedNativeRangeCannotExcludeNullsAfterTheColumnBecomesNullable() throws Exception {
        verify(true, ValidationMethod.COUNT, false, RangeFixture.NULLABLE_FILTER);
    }

    @Test @Timeout(180)
    void aRequiredMysqlUniqueIndexCanProveAnIntegerRangeBeyondThePrimaryKey() throws Exception {
        verify(true, ValidationMethod.COUNT, false, RangeFixture.UNIQUE_FILTER);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,FILTER", "false,FILTER", "false,FILTER_THEN_NEST"})
    @Timeout(180)
    void anIntegerRangeCountsOnlyEligibleSourceRowsAndTheWholeTarget(boolean mysql, RangeFixture range) throws Exception {
        verify(mysql, ValidationMethod.COUNT, false, range);
    }

    private void verify(boolean mysql, ValidationMethod method, boolean stringIdentifiers, RangeFixture range) throws Exception {
        boolean count=method==ValidationMethod.COUNT;
        var kind=mysql?"mysql":"postgres";var sourceArtifact=artifact(kind);var targetArtifact=artifact("mongodb");int port=mysql?3306:5432;
        try(var sql=new GenericContainer<>(DockerImageName.parse(mysql?"mysql:8.0":"postgres:16")).withExposedPorts(port).withStartupTimeout(Duration.ofSeconds(75))){
            if(mysql)sql.withEnv("MYSQL_ROOT_PASSWORD",PASSWORD).withEnv("MYSQL_DATABASE",DB).withEnv("MYSQL_USER","validation")
                    .withEnv("MYSQL_PASSWORD",PASSWORD).withCommand("--innodb-buffer-pool-size=64M","--max-connections=20")
                    .waitingFor(Wait.forLogMessage(".*mysqld: ready for connections\\..*port: 3306.*\\n",1));
            else sql.withEnv("POSTGRES_PASSWORD",PASSWORD).withEnv("POSTGRES_USER","validation").withEnv("POSTGRES_DB",DB)
                    .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\n",2));
            sql.start();
            var rangeOrders = range == RangeFixture.UNIQUE_FILTER || range == RangeFixture.NULLABLE_FILTER
                    ? "CREATE TABLE orders (id BIGINT PRIMARY KEY, amount BIGINT NOT NULL, UNIQUE KEY by_amount(amount));"
                        + " INSERT INTO orders VALUES (1,9),(2,10),(3,11);"
                    : "CREATE TABLE orders (amount BIGINT PRIMARY KEY); INSERT INTO orders VALUES (9),(10),(11);";
            var statement = range != RangeFixture.NONE
                    ? rangeOrders
                        + "CREATE TABLE items (id BIGINT PRIMARY KEY, parent BIGINT NOT NULL); INSERT INTO items VALUES (1,10),(2,10);"
                    : count
                    ?"CREATE TABLE orders (id BIGINT PRIMARY KEY); CREATE TABLE empty_orders (id BIGINT PRIMARY KEY); CREATE TABLE items (id BIGINT PRIMARY KEY); INSERT INTO orders VALUES (1),(2),(3); INSERT INTO items VALUES(9);"
                    :"CREATE TABLE orders (id BIGINT, payload VARCHAR(32), amount BIGINT DEFAULT 9007199254740993); CREATE TABLE empty_orders (id BIGINT PRIMARY KEY); CREATE TABLE items (id BIGINT PRIMARY KEY, secondary BIGINT, alias_id BIGINT, alias_secondary BIGINT, payload VARCHAR(32)); INSERT INTO orders(id,payload) VALUES (0,'head'),(1,'same'),(2,'two'),(3,'missing'),(5,'duplicate-a'),(5,'duplicate-b'),(6,'expected'),(7,'numeric'),(12,NULL),(13,''); INSERT INTO items VALUES(9,90,9,90,'item'),(11,110,11,110,'tail');";
            var seeded=mysql?sql.execInContainer("mysql","--protocol=TCP","--host=127.0.0.1","--user=validation","--password="+PASSWORD,"--batch",DB,"-e",statement)
                    :sql.execInContainer("psql","-U","validation","-d",DB,"-c",statement);
            assertThat(seeded.getExitCode()).as(seeded.getStderr()).isZero();
            var sourceSettings=new LinkedHashMap<String,Object>();sourceSettings.put("host",sql.getHost());sourceSettings.put("port",sql.getMappedPort(port));
            sourceSettings.put("database",DB);sourceSettings.put(mysql?"username":"user","validation");sourceSettings.put("password",PASSWORD);
            sourceSettings.put("timezone","+00:00");sourceSettings.put("oldVersionTimezone",false);
            if(mysql)sourceSettings.put("addtionalString","useSSL=false&allowPublicKeyRetrieval=true");else sourceSettings.put("schema","public");
            try(var f=new NativeValidationOwnerReservationsIT.Fixture();var runs=new NativeValidationRuns(f.owners,f.resources,f.process,f.timers);
                var processors=new ValidationProcessorRegistry(f.member,()->{});
                var evidence = !mysql && method == ValidationMethod.FULL_COLUMN
                        ? io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache) : null) {
                String destination="validation_target_"+f.suffix;var target=f.raw.getDatabase(destination);
                if (range != RangeFixture.NONE) {
                    try {
                        target.getCollection("orders").insertMany(List.of(new Document("amount", 9L),
                                new Document("amount", 10L), new Document("amount", 11L)));
                        var source = new SourceResource("input", null, kind, sourceSettings, SourceMode.SNAPSHOT,
                                List.of(TableRef.literal("orders"), TableRef.literal("items")), null, null);
                        var dest = new SourceResource("dest", null, "mongodb",
                                Map.of("uri", MONGO.getReplicaSetUrl(destination), "isUri", true), null, null, null, null);
                        verifyRange(f, runs, processors, source, dest, range, sql, id -> id.equals(kind) ? sourceArtifact : targetArtifact);
                    } finally { target.drop(); }
                    return;
                }
                var documents=count?List.of(new Document("id",1L),new Document("id",2L))
                        :List.of(new Document("id",1L).append("payload","same").append("extra_only",Date.from(java.time.Instant.parse("2026-10-21T01:02:03.123Z"))),new Document("id",2L).append("payload","two-a"),
                                new Document("id",2L).append("payload","two-b"),new Document("id",4L).append("payload","extra"),
                                new Document("id",5L).append("payload","duplicate-a"),new Document("id",5L).append("payload","duplicate-b"),
                                new Document("id",6L).append("payload","wrong").append("extra",true),new Document("id",7L).append("payload","numeric"),
                                new Document("id",8L).append("payload","target-tail"),new Document("id",12L),new Document("id",13L).append("payload"," "));
                if(!count)documents.forEach(document->document.put("amount",document.getLong("id")==7?9007199254740992L:9007199254740993L));
                if(stringIdentifiers)documents.forEach(document->document.put("_id",new org.bson.types.ObjectId().toHexString()));
                target.getCollection("checked_orders").insertMany(documents);
                var item=new Document("id",9L).append("secondary",90L).append("alias_id",9L).append("alias_secondary",90L).append("payload",count?"item":"wrong");
                if(stringIdentifiers)item.put("_id",new org.bson.types.ObjectId().toHexString());
                target.getCollection("checked_items").insertOne(item);
                target.createCollection("checked_empty_orders");target.runCommand(new Document("profile",2));
                try{
                    var input=new SourceResource("input",null,kind,sourceSettings,SourceMode.SNAPSHOT,
                            List.of(TableRef.literal("orders"),TableRef.literal("empty_orders"),TableRef.literal("items")),null,null);
                    assertThat(f.configuration.artifacts().replace("input",CanonicalHash.of(f.configuration.artifacts().get("input").orElseThrow()),input)).isEqualTo(ArtifactMutation.REPLACED);
                    var dest=new SourceResource("dest",null,"mongodb",Map.of("uri",MONGO.getReplicaSetUrl(destination),"database",destination,"isUri",true),null,null,null,null);
                    assertThat(f.configuration.artifacts().create(dest)).isEqualTo(ArtifactMutation.CREATED);
                    var pipeline=new PipelineResource("flow",null,List.of(SourceRef.spec("input",false)),null,null,
                            new ServeBlock.Inline("serving",FromClause.list(FromRef.literal("input.orders"),FromRef.literal("input.empty_orders"),FromRef.literal("input.items")),
                                    List.of(new SyncElement("out","dest",null,new RenameSpec(null,null,"checked_",null),null)),null,null),null,null);
                    assertThat(f.configuration.artifacts().replace("flow",CanonicalHash.of(f.configuration.artifacts().get("flow").orElseThrow()),pipeline)).isEqualTo(ArtifactMutation.REPLACED);
                    var hashes=new TreeMap<String,String>();for(var resource:List.of(input,dest,pipeline))hashes.put(resource.id(),CanonicalHash.of(resource));
                    var mappings=new ArrayList<ValidationTaskSpec.Mapping>();
                    try(var query=java.util.concurrent.Executors.newSingleThreadExecutor();var decode=java.util.concurrent.Executors.newSingleThreadExecutor()){
                    for(var table:count?List.of("orders","empty_orders"):List.of("orders","items")){
                        var sourceTable=new ValidationTaskSpec.Table("input","input",DB,mysql?null:"public",table,null,null);
                        var targetTable=new ValidationTaskSpec.Table("out","dest",destination,null,"checked_"+table,null,null);
                        var fields=List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number")));
                        var targetFields=fields;
                        if(!count&&table.equals("items")){
                            fields=List.of(fields.getFirst(),new ValidationKeyBinding.Component(List.of("secondary"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number")));
                            targetFields=List.of(new ValidationKeyBinding.Component(List.of("alias_id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number")),
                                    new ValidationKeyBinding.Component(List.of("alias_secondary"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number")));
                        }
                        if(!count){
                            sourceTable=bind(input,sourceArtifact,sourceTable,method,fields,query,decode);
                            targetTable=bind(dest,targetArtifact,targetTable,method,targetFields,query,decode);
                        }
                        mappings.add(new ValidationTaskSpec.Mapping("mapping_"+table,ValidationTaskSpec.OutputKind.SYNC,"out",sourceTable,targetTable,
                                count?null:new ValidationTaskSpec.Keys("fixture-confirmed",fields,targetFields)));
                    }
                    }
                    var comparison=new ValidationTaskSpec("flow",hashes,2,"rules",mappings);
                    assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task,1,comparison,ValidationTaskStore.Settings.defaults(method,1000),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
                    var request=new ValidationOwnerRouter.Request("flow","task",f.task.generation(),2,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
                    var accepted=f.owners.reserve(request);assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                    var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,method);
                    var identity=new ValidationRunIdentity(accepted.owner(),"task",request.run(),ValidationMode.FULL,spec.fingerprint(),comparison.mappingRevision(),"rules");
                    var start=new ValidationReportAdmission.Start(f.task,2,1,request.command().toString(),identity);var reservation=f.owners.take(start);
                    ConnectorProvisioner provisioner=id->{
                        if(id.equals(kind))return sourceArtifact;if(id.equals("mongodb"))return targetArtifact;
                        throw new AssertionError("a connector outside the saved closure was requested");
                    };
                    var factory=new NativeBusinessContext.Wiring().nativeValidationFullPlans(provisioner,Clock.systemUTC());
                    var actualPlan=new java.util.concurrent.atomic.AtomicReference<NativeValidationFullJob.Plan>();
                    runs.start(start,new NativeValidationFullJob(reservation,processors,f.member,f.process,runs,original->{
                        var plan=factory.prepare(original);actualPlan.set(plan);return plan;
                    }));
                    var stored=f.raw.getDatabase(f.cacheName).getCollection("validation_runs");
                    var exactRun=new Document("_id.kind","run").append("_id.clusterId",identity.owner().clusterId())
                            .append("_id.pipelineId",identity.owner().pipelineId()).append("_id.taskId",identity.taskId())
                            .append("_id.mode",identity.mode().name()).append("_id.runId",identity.runId());
                    var terminal=new java.util.concurrent.atomic.AtomicReference<Document>();
                    // Inspect this original fixture run even after its live owner has retired.
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(45)).until(()->{
                        var state=stored.find(exactRun).first();
                        if(state==null||!Boolean.TRUE.equals(state.getBoolean("retired"))||!ValidationRunState.valueOf(state.getString("state")).terminal())return false;
                        if(f.tasks.read("flow","task").orElseThrow().full().permission().phase()!=ValidationTaskStore.Phase.CLOSED)return false;
                        terminal.set(state);return true;
                    });
                    assertThat(terminal.get()).as("factory failure: %s",actualPlan.get()==null?null:actualPlan.get().failure())
                            .containsEntry("state",ValidationRunState.COMPLETED.name());
                    NativeValidationFullJobIT.await(()->f.resources.snapshot().metadataFrames()==0&&f.resources.snapshot().processReserved().isEmpty());
                    var report=f.raw.getDatabase(f.configName).getCollection("validation_reports").find().first();
                    assertThat(report).containsEntry("closed",true).containsEntry("rootCount",count?0L:method==ValidationMethod.UNIQUE_KEY?7L:13L);
                    if (method == ValidationMethod.FULL_COLUMN) {
                        var service = new io.tapstate.control.core.ValidationReportService(f.configuration.validationReports(() -> {}),
                                new ValidationMetadataBudget());
                        var reference = new io.tapstate.control.core.ValidationReportService.Reference(
                                "flow", "task", f.task.generation().toString(), "1", identity.runId());
                        try (var result = service.report(reference)) {
                            assertThat(result.value().mappings()).hasSize(2).allSatisfy(mapping ->
                                    assertThat(mapping.generatedRootIdValueExempt()).isEqualTo(evidence == null ? null : Boolean.TRUE));
                        }
                    }
                    if(count){
                    var summaries=report.getList("countSummaries",Document.class);assertThat(summaries).hasSize(2);
                    assertThat(summaries).anySatisfy(row->assertThat(row).containsEntry("mappingId","mapping_orders").containsEntry("sourceCount",3L).containsEntry("targetCount",2L));
                    assertThat(summaries).anySatisfy(row->assertThat(row).containsEntry("mappingId","mapping_empty_orders").containsEntry("sourceCount",0L).containsEntry("targetCount",0L));
                    assertThat(f.raw.getDatabase(f.configName).getCollection("validation_differences").countDocuments()).isZero();
                    }else{
                        var differences=f.raw.getDatabase(f.configName).getCollection("validation_differences").find().into(new ArrayList<>());
                        assertThat(differences).hasSize(method==ValidationMethod.UNIQUE_KEY?7:13);
                        assertThat(differences.toString()).contains("SOURCE_DUPLICATE","TARGET_DUPLICATE","TARGET_MISSING","TARGET_EXTRA");
                        if(method==ValidationMethod.UNIQUE_KEY)assertThat(differences.toString()).doesNotContain("TARGET_VALUE","TARGET_TYPE");
                        else{
                            assertThat(differences.toString()).contains("TARGET_VALUE","extra_only");
                            assertThat(root(differences,"mapping_orders",1).get("payload",Document.class).get("counts",Document.class))
                                    .containsExactlyInAnyOrderEntriesOf(stringIdentifiers?Map.of("TARGET_EXTRA",1L,"TARGET_TYPE",1L):Map.of("TARGET_EXTRA",1L));
                            assertThat(root(differences,"mapping_orders",7).get("payload",Document.class).get("counts",Document.class))
                                    .containsExactlyInAnyOrderEntriesOf(stringIdentifiers?Map.of("TARGET_VALUE",1L,"TARGET_TYPE",1L):Map.of("TARGET_VALUE",1L));
                            assertThat(root(differences,"mapping_orders",7).toString()).contains("9007199254740993","9007199254740992");
                            assertThat(root(differences,"mapping_orders",12).get("payload",Document.class).get("counts",Document.class))
                                    .containsExactlyInAnyOrderEntriesOf(stringIdentifiers?Map.of("TARGET_MISSING",1L,"TARGET_TYPE",1L):Map.of("TARGET_MISSING",1L));
                            assertThat(root(differences,"mapping_orders",13).get("payload",Document.class).get("counts",Document.class))
                                    .containsExactlyInAnyOrderEntriesOf(stringIdentifiers?Map.of("TARGET_VALUE",1L,"TARGET_TYPE",1L):Map.of("TARGET_VALUE",1L));
                            if(stringIdentifiers)assertThat(root(differences,"mapping_orders",1).get("payload",Document.class).getList("findings",Document.class))
                                    .anySatisfy(finding->{assertThat(finding).containsEntry("kind","TARGET_TYPE");
                                        assertThat(finding.get("location",Document.class)).containsEntry("fieldPath",List.of("_id"));});
                            var composite=root(differences,"mapping_items",9).get("payload",Document.class).getList("samples",Document.class).getFirst();
                            assertThat(composite.get("source",Document.class).get("identity",Document.class).get("keyFields"))
                                    .isEqualTo(List.of(List.of("id"),List.of("secondary")));
                            assertThat(composite.get("target",Document.class).get("identity",Document.class).get("keyFields"))
                                    .isEqualTo(List.of(List.of("alias_id"),List.of("alias_secondary")));
                        }
                        assertThat(root(differences,"mapping_orders",8).get("payload",Document.class).get("counts",Document.class)).containsEntry("TARGET_EXTRA",1L);
                        assertThat(root(differences,"mapping_items",11).get("payload",Document.class).get("counts",Document.class)).containsEntry("TARGET_MISSING",1L);
                        var duplicate=root(differences,"mapping_orders",5).get("payload",Document.class);
                        assertThat(duplicate.get("counts",Document.class)).containsEntry("SOURCE_DUPLICATE",1L).containsEntry("TARGET_DUPLICATE",1L)
                                .doesNotContainKeys("TARGET_VALUE","TARGET_TYPE");
                        assertThat(duplicate.getList("findings",Document.class)).hasSize(2).allSatisfy(finding->
                                assertThat(finding.get("multiplicity",Document.class)).containsEntry("occurrences",2L).containsEntry("exact",true));
                    }
                    assertThat(f.member.getJet().getJobs()).singleElement().satisfies(job->assertThat(job.getConfig().isAutoScaling()).isFalse());
                    var commands=target.getCollection("system.profile").find().into(new ArrayList<>()).stream().map(row->row.get("command",Document.class)).filter(Objects::nonNull).toList();
                    if(count){
                        assertThat(commands).filteredOn(command -> command.containsKey("count")
                                || command.containsKey("aggregate")).hasSize(2);
                        assertThat(commands).noneMatch(command -> command.containsKey("find")
                                || command.toJson().contains("$sample"));
                    }else {
                        assertThat(commands).anySatisfy(command->assertThat(command).containsKey("find"));
                        assertThat(commands).filteredOn(command->command.get("find") instanceof String table&&Set.of("checked_orders","checked_items").contains(table))
                                .as("one ordered business scan per target table, regardless of root count").hasSize(2);
                    }
                }finally{target.drop();}
            }
        }
    }
    private static void verifyRange(NativeValidationOwnerReservationsIT.Fixture f, NativeValidationRuns runs,
            ValidationProcessorRegistry processors, SourceResource input, SourceResource dest,
            RangeFixture range, GenericContainer<?> sql, ConnectorProvisioner provisioner) throws Exception {
        var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: input
                transforms:
                  - {id: eligible, type: filter, from: input.orders, expr: 'after.amount >= 10'}
                """ + (range == RangeFixture.FILTER_THEN_NEST ? """
                  - id: assembled
                    type: nest
                    from: {o: eligible, i: input.items}
                    root:
                      from: o
                      key: [amount]
                      embed: [{from: i, key: [id], on: {parent: amount}, as: array, path: items, arrayKey: [id]}]
                serve: {from: assembled, sync: [{id: out, source: dest}]}
                """ : "serve: {from: eligible, sync: [{id: out, source: dest}]}"));
        var store = f.configuration.artifacts();
        assertThat(store.replace("input", CanonicalHash.of(store.get("input").orElseThrow()), input)).isEqualTo(ArtifactMutation.REPLACED);
        assertThat(store.create(dest)).isEqualTo(ArtifactMutation.CREATED);
        assertThat(store.replace("flow", CanonicalHash.of(store.get("flow").orElseThrow()), pipeline)).isEqualTo(ArtifactMutation.REPLACED);
        var schemas = f.cache.schemas(f.scope, () -> {});
        var discovered = new io.tapstate.adapters.pdk.PdkSchemaDiscoverer(provisioner).discoverWithArtifact(
                new ConnectionConfig(input.id(), input.connector(), input.config()));
        schemas.save(new DiscoveredSourceModel(input.id(), input.connector(), System.currentTimeMillis(), discovered.model()),
                new SchemaStore.Provenance(CanonicalHash.of(input), provisioner.resolve(input.connector()).contentHash()), discovered.validationModels());
        try (var permit = io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache)) {
            var metadata = new NativeValidationMetadata(f.configuration, f.resources, provisioner, Clock.systemUTC(), () -> schemas);
            f.startup = new NativeValidationStartup(org.mockito.Mockito.mock(io.tapstate.runtime.engine.Engine.class),
                    org.mockito.Mockito.mock(ValidationPipelineInitials.class), f.configuration, f.cache, f.scope, () -> {}, metadata);
            var service = new ValidationConfigurationService("cluster", f.tasks, new NativeValidationEvaluation(metadata),
                    new ValidationScheduleCalculator(), new AuditGate(event -> {}, Clock.systemUTC()), Clock.systemUTC());
            var choice = new ValidationConfigurationService.Choice("orders", "out", "input", "orders");
            var authored = new ValidationConfigurationService.Input("flow", "task", f.task.generation().toString(),
                    "1", "COUNT", List.of(choice), Map.of());
            String fingerprint;
            try (var evaluation = service.evaluate(authored)) {
                var mapping = evaluation.view().mappings().getFirst();
                assertThat(mapping.readiness()).as("range preflight: %s", mapping).isEqualTo("AVAILABLE");
                fingerprint = evaluation.view().fingerprint();
            }
            var command = new ValidationConfigurationService.Save(authored, fingerprint, UUID.randomUUID().toString(), 10, null, false);
            assertThat(service.save("operator", command).outcome()).isEqualTo("APPLIED");
            var comparison = f.tasks.read("flow", "task").orElseThrow().comparison();
            var binding = comparison.mappings().getFirst().operator();
            assertThat(binding.source().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.NATIVE_COUNT);
            assertThat(binding.target().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.NATIVE_COUNT);
            var spec = new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.COUNT);
            if (range == RangeFixture.NULLABLE_FILTER) {
                var changed = sql.execInContainer("mysql", "--protocol=TCP", "--host=127.0.0.1", "--user=validation",
                        "--password=" + PASSWORD, "--batch", DB, "-e",
                        "ALTER TABLE orders MODIFY amount BIGINT NULL; INSERT INTO orders VALUES (4,NULL); SHOW INDEX FROM orders;");
                assertThat(changed.getExitCode()).as(changed.getStderr()).isZero();
                assertThat(changed.getStdout()).contains("by_amount");
                var stale = runSaved(f, runs, processors, provisioner, spec);
                assertThat(stale.terminal()).as("stale totals: %s", stale.counts()).isEqualTo(ValidationRunState.FAILED);
                assertThat(stale.counts()).isEmpty();
                assertThat(stale.failure().code()).isEqualTo(ValidationError.INVALID_CONTRACT.code());
                assertThat(stale.failure().params()).containsEntry("field", "count.range.amount");
                return;
            }
            var report = runSaved(f, runs, processors, provisioner, spec);
            assertThat(report.terminal()).as("failure: %s", report.failure()).isEqualTo(ValidationRunState.COMPLETED);
            assertThat(report.specification()).isEqualTo(spec);
            assertThat(report.counts()).singleElement().satisfies(pair -> {
                assertThat(pair.sourceCount()).isEqualTo(2);
                assertThat(pair.targetCount()).isEqualTo(3);
            });
        }
    }


    static ValidationReports.Snapshot runSaved(NativeValidationOwnerReservationsIT.Fixture f,
            NativeValidationRuns runs, ValidationProcessorRegistry processors, ConnectorProvisioner provisioner,
            ValidationRunSpec spec) throws Exception {
        var comparison = spec.task();
        var request = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), 2, 1, "FULL",
                UUID.randomUUID(), UUID.randomUUID().toString());
        var accepted = f.owners.reserve(request);
        assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
        var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), ValidationMode.FULL,
                spec.fingerprint(), comparison.mappingRevision(), comparison.comparisonRulesVersion());
        var start = new ValidationReportAdmission.Start(f.task, 2, 1, request.command().toString(), identity);
        var reservation = f.owners.take(start);
        var reports = reservation.access().reports();
        runs.start(start, new NativeValidationFullJob(reservation, processors, f.member, f.process, runs,
                new NativeValidationPdkPlans(provisioner, Clock.systemUTC())));
        var ref = new ValidationReports.Reference("flow", "task", ValidationMode.FULL, identity.runId(), f.task.generation(), 1);
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(() ->
                reports.find(ref).filter(row -> row.closed() && row.terminal() != null).isPresent());
        return reports.find(ref).orElseThrow();
    }

    private static Document expandedRoot(List<Document> differences, long parent, long ordinal) {
        return differences.stream().filter(row -> {
            var parts = row.get("root", Document.class).getList("key", Document.class);
            return parts.size() == 2
                    && Long.toString(parent).equals(parts.getFirst().getEmbedded(List.of("value", "unscaled"), String.class))
                    && Long.toString(ordinal).equals(parts.getLast().getEmbedded(List.of("value", "unscaled"), String.class));
        }).findFirst().orElseThrow();
    }

    private static Document root(List<Document> differences,String mapping,long key){
        return differences.stream().filter(row->{
            var root=row.get("root",Document.class);if(!mapping.equals(root.getString("mappingId")))return false;
            var value=root.getList("key",Document.class).getFirst().get("value",Document.class);
            return new java.math.BigDecimal(new java.math.BigInteger(value.getString("unscaled")),value.getInteger("scale")).longValueExact()==key;
        }).findFirst().orElseThrow();
    }
    private static ValidationTaskSpec.Table bind(SourceResource resource,ConnectorRef artifact,ValidationTaskSpec.Table table,ValidationMethod method,
            List<ValidationKeyBinding.Component> fields,
            java.util.concurrent.ExecutorService query,java.util.concurrent.ExecutorService decode)throws Exception{
        try(var read=PdkValidationReads.inspect(new ConnectionConfig(resource.id(),resource.connector(),resource.config()),artifact,CanonicalHash.of(resource),
                table.table(),method==ValidationMethod.FULL_COLUMN?List.of():fields.stream().map(component->component.path().getFirst()).toList(),()->{},query,decode,new ValidationValues.Limits(64*1024,8192,32))){
            var metadata=read.result();read.close();read.workersExited().toCompletableFuture().get(5,java.util.concurrent.TimeUnit.SECONDS);
            read.rowsReleased().toCompletableFuture().get(5,java.util.concurrent.TimeUnit.SECONDS);
            return new ValidationTaskSpec.Table(table.nodeId(),table.sourceId(),table.database(),table.schema(),table.table(),
                    metadata.binding().modelVersion(),metadata.binding().codecBinding());
        }
    }
    static ConnectorRef artifact(String kind)throws Exception{
        var configured=System.getProperty("tapstate.pdk.it."+kind+"-jar");assertThat(configured).as("real connector artifact for %s",kind).isNotBlank();
        var path=Path.of(configured);var hash=MessageDigest.getInstance("SHA-256");
        try(var input=Files.newInputStream(path)){var buffer=new byte[8192];for(int read;(read=input.read(buffer))!=-1;)hash.update(buffer,0,read);}
        var metadata=new ConnectorIntrospector().introspect(List.of(path));
        return new ConnectorRef(List.of(path),metadata.className(),metadata.pdkApiVersion(),null,metadata.spec(),HexFormat.of().formatHex(hash.digest()),false);
    }

    private static void assertGatheredOrdinalRefused(ValidationConfigurationService service, boolean displayIndex,
            String generation, String revision,
            List<ValidationConfigurationService.Choice> choices) {
        var pairs = List.of(new ValidationConfigurationService.Pair("order_id", "order_id"),
                displayIndex ? new ValidationConfigurationService.Pair("sku", "sku") : new ValidationConfigurationService.Pair("seq", "seq"));
        var expected = new ValidationConfigurationService.Finding(ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(),
                Map.of("node", "expanded", "field", "seq"));
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            for (var fields : List.of(pairs, pairs.subList(0, 1), pairs.reversed())) {
                var confirmation = new ValidationConfigurationService.Confirmation(UUID.randomUUID().toString(), fields);
                var request = new ValidationConfigurationService.Input("flow", "task", generation, revision,
                        method.name(), choices, Map.of("orders", confirmation));
                try (var evaluation = service.evaluate(request)) {
                    var mapping = evaluation.view().mappings().getFirst();
                    assertThat(evaluation.view().fingerprint()).isNull();
                    if (fields.equals(pairs) && (!displayIndex || method == ValidationMethod.FULL_COLUMN)) {
                        assertThat(mapping.findings()).containsExactly(expected);
                        assertThat(mapping.readiness()).isEqualTo("UNAVAILABLE");
                    } else {
                        assertThat(mapping.findings()).doesNotContain(expected);
                        assertThat(mapping.readiness()).isEqualTo("NOT_CHECKED");
                    }
                }
            }
        }
    }
}
