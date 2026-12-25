package io.tapstate.app;

import io.tapstate.core.common.*;
import io.tapstate.core.validation.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.*;
import io.tapstate.spi.store.*;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.math.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class NativeValidationMetadataTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"COUNT,true", "COUNT,false", "UNIQUE_KEY,false", "FULL_COLUMN,false"})
    @org.junit.jupiter.api.Timeout(20)
    void startupCancellationReturnsBeforeTheNativeProbeDrains(ValidationMethod method, boolean direct,
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var enumerating = new CountDownLatch(1);
        var stop = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var key = "tapstate.metadata.fixture." + UUID.randomUUID();
        var artifact = io.tapstate.adapters.pdk.ValidationMetadataBlockingFixture.artifact(directory);
        var saved = savedForProbe(method, direct, key, artifact.contentHash());
        var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
        var request = new ValidationOwnerRouter.Request("flow", "task", saved.original().task().task().generation(),
                1, 1, "FULL", UUID.randomUUID(), "run");
        var check = new NativeValidationOwnerReservations.StartupCheck(request, () -> {
            if (cancelled.get()) throw new NativeValidationCancellation("node");
        });
        System.getProperties().put(key, Map.of("enumerating", enumerating, "entered", stop, "release", release));
        try (var process = new ValidationMemberResources(); var caller = Executors.newSingleThreadExecutor()) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {});
            var config = org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class);
            org.mockito.Mockito.when(config.operatorValidationWritesEnabled()).thenReturn(true);
            var metadata = new NativeValidationMetadata(config, member, id -> artifact, Clock.systemUTC());
            try (var retained = member.admitRetainedMetadata()) {
                var work = caller.submit(() -> metadata.requireSavedFull(saved, method, retained, check));
                try {
                    assertThat(enumerating.await(3, TimeUnit.SECONDS)).isTrue();
                    cancelled.set(true);
                    assertThatThrownBy(() -> work.get(2, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                            .hasCauseInstanceOf(NativeValidationCancellation.class);
                    assertThat(stop.await(2, TimeUnit.SECONDS)).isTrue();
                    assertThat(member.snapshot().metadataFrames()).isEqualTo(2);
                    assertThat(member.snapshot().processReserved().isEmpty()).isFalse();
                } finally { release.countDown(); }
            }
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() ->
                    member.snapshot().metadataFrames() == 0 && member.snapshot().processReserved().isEmpty());
        } finally {
            release.countDown();
            System.getProperties().remove(key);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {6, 30})
    @org.junit.jupiter.api.Timeout(20)
    void directCountPreparationBoundsBothConnectorProbes(int elapsedSeconds,
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var key = "tapstate.metadata.fixture." + UUID.randomUUID();
        var artifact = io.tapstate.adapters.pdk.ValidationMetadataBlockingFixture.artifact(directory);
        var saved = savedForProbe(ValidationMethod.COUNT, true, key, artifact.contentHash());
        var request = new ValidationOwnerRouter.Request("flow", "task", saved.original().task().task().generation(),
                1, 1, "FULL", UUID.randomUUID(), "run");
        var check = new NativeValidationOwnerReservations.StartupCheck(request, () -> {});
        var stops = new CountDownLatch(2);
        var clock = org.mockito.Mockito.mock(Clock.class);
        var start = java.time.Instant.parse("2026-10-29T00:00:00Z");
        org.mockito.Mockito.when(clock.instant()).thenAnswer(call ->
                stops.getCount() == 2 ? start : start.plusSeconds(elapsedSeconds));
        System.getProperties().put(key, Map.of("enumerating", new CountDownLatch(1), "entered", stops,
                "release", new CountDownLatch(0)));
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {});
            var config = org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class);
            var metadata = new NativeValidationMetadata(config, member, id -> artifact, clock);
            try (var retained = member.admitRetainedMetadata()) {
                if (elapsedSeconds == 6) {
                    metadata.requireSavedFull(saved, ValidationMethod.COUNT, retained, check);
                    assertThat(stops.getCount()).isZero();
                } else {
                    assertThatThrownBy(() -> metadata.requireSavedFull(saved, ValidationMethod.COUNT, retained, check))
                            .isInstanceOfSatisfying(TapstateException.class, error ->
                                    assertThat(error.code()).isEqualTo(ValidationError.READ_CANCELLED));
                    assertThat(stops.getCount()).isOne();
                }
            }
        } finally {
            System.getProperties().remove(key);
        }
    }

    @Test void malformedOperatorConfirmationsAreRejectedBeforeMetadataAccess() {
        var hash = "a".repeat(64);
        var id = UUID.randomUUID();
        var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        var metadata = new NativeValidationMetadata(org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class),
                org.mockito.Mockito.mock(ValidationMemberResources.Member.class), ignored -> null, Clock.systemUTC());
        var method = ValidationMethod.FULL_COLUMN;
        var choice = new ValidationEvaluation.Choice("orders", "out", "input", "orders");
        var key = new ValidationEvaluation.Confirmation(id, List.of(new ValidationEvaluation.Pair("id", "id")));
        for (var rules : List.of(List.<ValidationOperatorBinding.Rule>of(),
                List.of(new ValidationOperatorBinding.Rule("keep", "filter", id.toString(), hash)),
                List.of(new ValidationOperatorBinding.Rule("keep", "confirmed-key", "linear-v1", hash)),
                List.of(new ValidationOperatorBinding.Rule("keep", "confirmed-key", "1-1-1-1-1", hash)))) {
            var saved = savedForProbe(method, false, "fixture", hash, rules);
            var request = new ValidationEvaluation.Request(new ValidationTaskStore.Selection("flow", List.of("out")),
                    List.of(choice), method, Map.of("orders", key), saved.original().task().comparison(),
                    java.time.Instant.now().plusSeconds(5), false, method, true);
            for (var operation : List.<Runnable>of(() -> new NativeValidationEvaluation(reader).evaluate(request),
                    () -> metadata.requireSavedFull(saved, method, null, null),
                    () -> ValidationOperatorProgram.compile(saved, Map.of()))) {
                assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                    assertThat(failure.args()).containsEntry("field", "operator.confirmation");
                });
            }
        }
        org.mockito.Mockito.verifyNoInteractions(reader);
        assertThatThrownBy(() -> ValidationOperatorProgram.confirmed(List.of(), id))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                    assertThat(failure.args()).containsEntry("field", "operator.rules");
                });
        assertThat(ValidationOperatorProgram.confirmed(List.of(), null)).isEmpty();
    }

    private static ValidationSavedDeclarations savedForProbe(ValidationMethod method, boolean direct, String gate, String hash) {
        return savedForProbe(method, direct, gate, hash, List.of(method == ValidationMethod.COUNT
                ? new ValidationOperatorBinding.Rule("keep", "filter", "linear-v1", hash)
                : new ValidationOperatorBinding.Rule("keep", "confirmed-key", UUID.randomUUID().toString(), hash)));
    }

    private static ValidationSavedDeclarations savedForProbe(ValidationMethod method, boolean direct, String gate, String hash,
            List<ValidationOperatorBinding.Rule> rules) {
        boolean count = method == ValidationMethod.COUNT;
        var source = new SourceResource("input", null, "fixture", Map.of("gateKey", gate),
                SourceMode.SNAPSHOT, List.of(TableRef.literal("orders")), null, null);
        var target = new SourceResource("target", null, "fixture", Map.of("gateKey", gate), null, null, null, null);
        var pipeline = new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: input
                %s
                serve: {from: %s, sync: [{id: out, source: target}]}
                """.formatted(direct ? "" : "transforms: [{id: keep, type: filter, from: input.orders, expr: 'after.id > 0'}]",
                        direct ? "input.orders" : "keep"));
        var hashes = new TreeMap<String,String>();
        var canonical = new TreeMap<String,String>();
        for (var resource : List.of(source, target, pipeline)) {
            hashes.put(resource.id(), CanonicalHash.of(resource));
            canonical.put(resource.id(), new CanonicalWriter().write(resource));
        }
        var field = new ValidationKeyBinding.Component(List.of("id"), ValidationKey.Kind.EXACT_NUMBER, Set.of("exact-number"));
        var scan = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN, List.of(field), hash, hash);
        var binding = new ValidationOperatorBinding(scan, scan, count ? List.of() : List.of(new ValidationOperatorBinding.Component(
                ValidationOperatorBinding.Origin.FIELD, null, field)), List.of(), rules);
        var mapping = new ValidationTaskSpec.Mapping("orders", ValidationTaskSpec.OutputKind.SYNC, "out",
                new ValidationTaskSpec.Table("input","input",null,null,"orders",direct ? null : "model",direct ? null : "codec"),
                new ValidationTaskSpec.Table("out","target",null,null,"orders",direct ? null : "model",direct ? null : "codec"),
                null, direct ? null : binding);
        var spec = new ValidationTaskSpec("flow", hashes, 1, direct ? "direct-full-v1" : "operator-full-v1", List.of(mapping));
        var task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        var command = UUID.randomUUID();
        var snapshot = new ValidationTaskStore.Snapshot(task, 1, command, spec, ValidationTaskStore.Settings.defaults(method, 0),
                1, command, false, new ValidationTaskStore.Mode(1, null), new ValidationTaskStore.Mode(1, null));
        return ValidationSavedDeclarations.inspect(new ValidationTaskStore.Inputs(snapshot, 1, canonical), "target");
    }

    @Test void uniqueKeyEvidenceNeedsTheCurrentCompleteIndexInTheSameOrder() {
        var key = List.of("tenant", "id");
        var fields = key.stream().map(name -> new SourceField(name, "bigint", TapstateType.INT64)).toList();
        var indexes = List.of(new SourceIndex("uk", key, true));
        var table = new SourceTable("orders", fields, List.of(), indexes, null, List.of(key));
        var plain = new SourceTable("orders", fields, List.of(), indexes);
        var provenance = new SchemaStore.Provenance("a".repeat(64), "b".repeat(64));
        var observed = new SchemaStore.TableObservation(table, "generation", provenance, "version");
        var unknown = new SchemaStore.TableObservation(plain, "generation", provenance, "version");
        var current = List.of(new ValidationEvaluation.Index(key, false));
        assertThat(NativeValidationMetadata.withCurrentIndexes(observed, current)).isEqualTo(observed);
        assertThat(NativeValidationMetadata.withCurrentIndexes(unknown, current)).isEqualTo(unknown);
        assertThat(NativeValidationMetadata.withCurrentIndexes(observed, List.of())).isEqualTo(unknown);
        assertThat(NativeValidationMetadata.withCurrentIndexes(observed,
                List.of(new ValidationEvaluation.Index(key.reversed(), false)))).isEqualTo(unknown);
        assertThat(NativeValidationMetadata.modelBytes(table)).isGreaterThan(NativeValidationMetadata.modelBytes(plain));
    }

    @Test void numericMetadataChargesOwnedPrecisionRatherThanAFixedGuess(){
        var bound=new BigDecimal(BigInteger.ONE.shiftLeft(8*1024*1024));
        var numeric=new NumericType(null,true,false,null,bound.negate(),bound,null,null);
        var model=new SourceTable("records",List.of(new SourceField("id","numeric",TapstateType.DECIMAL,null,numeric)),List.of(),List.of());
        assertThat(NativeValidationMetadata.modelBytes(model)).isGreaterThan(2L*1024*1024).isLessThan(4L*1024*1024);
    }
    @Test void oversizedMetadataStopsAtTheBoundWithoutRenderingAValueOrGuessingAType(){
        var model=new SourceTable("records",List.of(new SourceField("id","x".repeat(2*1024*1024),TapstateType.STRING)),List.of(),List.of());
        assertThatThrownBy(()->NativeValidationMetadata.modelBytes(model)).isInstanceOfSatisfying(TapstateException.class,
                failed->assertThat(failed.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED));
    }
}
