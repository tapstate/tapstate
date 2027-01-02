package io.tapstate.app;

import com.hazelcast.jet.core.JobStatus;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapFloatValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.adapters.pdk.SyntheticSinkJars.JoinFault;
import io.tapstate.adapters.pdk.TapEventCodec;
import io.tapstate.app.fixture.PreparedPinnedSnapshotSource;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowValueError;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.join.JoinStateEncoding;
import io.tapstate.runtime.engine.join.JoinStores;
import io.tapstate.runtime.engine.join.JoinStoresBinding;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.RootAssembly;
import io.tapstate.runtime.engine.nest.ElementRef;
import org.assertj.core.util.Throwables;
import org.bson.Document;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.srs.NativeSrsCaptureRunUnit;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.runtime.srs.SnapshotPhase;
import io.tapstate.runtime.srs.SrsRingReader;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.runtime.srs.SrsSnapshotPreparation;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;

/** Native storage and the actual isolated PDK host callback; no production connector or Jet job runs. */
@RequiresDocker
class PreparedSrsSnapshotIT {
    @TempDir Path joinDirectory;
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    @ParameterizedTest
    @ValueSource(ints = {7, 12})
    void twoAcknowledgementsLeaveTheOriginalWindowReadableAcrossRestart(int days) throws Exception {
        withFixture(-1L, false, "t2", null, f -> {
            var cache = f.run.cacheScope();
            var tables = Set.of("t1", "t2");
            var stores = retentionStores(f, tables);
            var ring = SrsRingbuffer.ringName(f.chain(), "t2");
            var secondary = new SourceResource("other", null, f.source.connector(), f.source.config(), f.source.mode(),
                    List.of(TableRef.literal("t2")), new Srs("chain", days == 7 ? "3d" : "12d", null, null, true), null);
            f.configuration.artifacts().create(secondary);
            var peer = f.peer(secondary);
            var consumers = stores.consumers();
            var snapshot = consumers.retentionSnapshot(f.chain()).orElseThrow();
            var primary = new ScopedPipelineCaptureCoordinator.SourceLogDemand(tables,
                    ScopedPipelineCaptureCoordinator.retentionDays(f.source));
            var other = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("t2"),
                    ScopedPipelineCaptureCoordinator.retentionDays(secondary));
            var effective = ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                    Map.of("source", primary, "other", other), snapshot, null).orElseThrow();
            assertThat(effective).containsEntry("t1", 7).containsEntry("t2", days);
            var now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            var first = now.minus(Duration.ofDays(days == 7 ? 1 : 9));
            var records = List.of(
                    new SrsLogRecord("first", Op.INSERT, first.toEpochMilli(), null, Map.of("id", 41), 0, f.capture, 1),
                    new SrsLogRecord("last", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 42), 0, f.capture, 1));
            stores.log().storeAll(ring, 0, records);
            for (var run : List.of(f.run, peer)) {
                var targets = run == peer ? Map.of("t2", List.of("sink")) : Map.of("t1", List.of("sink"), "t2", List.of("sink"));
                assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), "run", targets, run.originalClaim())).isTrue();
                var ack = new ChainPosition(new SourceOrder(1, 1), "last");
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), "run", "t2", "sink",
                        new WriterProgress(ack.order(), ack), run.originalClaim())).isTrue();
                assertThat(consumers.progress(run.context()).orElseThrow().ringDoneThrough()).containsEntry("t2", 1L);
            }
            assertThat(stores.chains().retentionPolicy(f.chain())).isEmpty();
            stores.log().trim(ring, 1, f.capture);
            assertThat(stores.log().bounds(ring).trimmedThrough()).isEqualTo(-1);
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, effective, false, f.capture).orElseThrow();
            var member = org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class);
            try (var unit = new NativeSrsCaptureRunUnit(cache, stores, member)) {
                for (int i = 0; i < 3; i++) unit.retain(cache, f.chain(), f.capture, () -> {});
            }
            try (var cold = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "cold-retention")) {
                var reopened = cold.runtimeSrs(cache, () -> {});
                try (var unit = new NativeSrsCaptureRunUnit(cache, reopened, member)) {
                    unit.retain(cache, f.chain(), f.capture, () -> {});
                }
                var log = reopened.log();
                assertThat(log.bounds(ring).trimmedThrough()).isEqualTo(-1);
                assertThat(log.readBatch(ring, 0, 2).records()).containsExactly(entry(0L, records.getFirst()), entry(1L, records.getLast()));
                log.trim(ring, 1, f.capture);
                var cutoff = first.plus(Duration.ofDays(days));
                assertThat(log.trimExpired(f.chain(), ring, "t2", policy.revision(), cutoff.minusMillis(1), f.capture)).isFalse();
                assertThat(log.bounds(ring).trimmedThrough()).isEqualTo(-1);
                assertThat(log.trimExpired(f.chain(), ring, "t2", policy.revision(), cutoff, f.capture)).isTrue();
                assertThat(log.bounds(ring).trimmedThrough()).isZero();
                assertThat(log.load(ring, 0)).isEmpty();
                assertThat(log.load(ring, 1)).contains(records.getLast());
            }
        });
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void onlyCompletedExpiryTurnsEnterTheIdleInterval(boolean stale) throws Exception {
        withFixture(f -> {
            var cache = f.run.cacheScope();
            var stores = retentionStores(f, Set.of("t1", "t2"));
            var ring = SrsRingbuffer.ringName(f.chain(), "t2");
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, Map.of("t2", 1), false, f.capture).orElseThrow();
            var planned = stores.consumers().retentionSnapshot(f.chain()).orElseThrow();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            var fresh = new SrsLogRecord("fresh", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 2), 0, f.capture, 1);
            stores.log().storeAll(ring, 0, List.of(old, fresh, old));
            if (stale) stores.chains().setRetentionPolicy(f.chain(), policy.revision(),
                    Map.of("t2", 3), false, f.capture).orElseThrow();
            try (var unit = new NativeSrsCaptureRunUnit(cache, stores, org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class))) {
                unit.retain(cache, f.chain(), f.capture, () -> {}, planned);
                assertThat(stores.log().bounds(ring).trimmedThrough()).isEqualTo(stale ? -1L : 0L);
                assertThat(stores.log().readBatch(ring, 1, 2).records()).containsExactly(entry(1L, fresh), entry(2L, old));
                if (stale) assertThat(unit.expiryDelayNanos(cache, f.chain(), policy)).isZero();
                else assertThat(unit.expiryDelayNanos(cache, f.chain(), policy)).isPositive();
            }
        });
    }

    @Test void aSmallRingExpiresBeforeTheLargeRingDrainsAndCleanupResumesAfterRestart() throws Exception {
        withFixture(f -> {
            var cache = f.run.cacheScope();
            var stores = retentionStores(f, Set.of("t1", "t2"));
            var large = SrsRingbuffer.ringName(f.chain(), "t1");
            var small = SrsRingbuffer.ringName(f.chain(), "t2");
            stores.consumers().detach(f.run.context(), f.run.membershipRevision(), f.run.originalClaim()).orElseThrow();
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, Map.of("t1", 1, "t2", 1), false, f.capture).orElseThrow();
            var log = stores.log();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            var fresh = new SrsLogRecord("fresh", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 2), 0, f.capture, 1);
            int count = 4608;
            log.storeAll(large, 0, Collections.nCopies(count, old));
            log.storeAll(small, 0, List.of(old, fresh, old));
            var member = org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class);
            try (var unit = new NativeSrsCaptureRunUnit(cache, stores, member)) {
                unit.retain(cache, f.chain(), f.capture, () -> {});
                assertThat(log.bounds(large).trimmedThrough()).isBetween(0L, 2047L);
                if (log.bounds(small).trimmedThrough() < 0) unit.retain(cache, f.chain(), f.capture, () -> {});
                assertThat(log.bounds(small).trimmedThrough()).isZero();
                assertThat(log.readBatch(small, 1, 2).records()).containsExactly(entry(1L, fresh), entry(2L, old));
                assertThat(unit.expiryDelayNanos(cache, f.chain(), policy)).isZero();
            }
            long boundary = log.bounds(large).trimmedThrough();
            assertThat(boundary).isLessThan(count - 1L);
            try (var cold = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "cold-expiry")) {
                var reopened = cold.runtimeSrs(cache, () -> {});
                var after = reopened.log();
                assertThat(after.bounds(large).trimmedThrough()).isEqualTo(boundary);
                assertThat(after.load(large, boundary)).isEmpty();
                assertThat(after.load(large, boundary + 1)).contains(old);
                var extended = reopened.chains().setRetentionPolicy(f.chain(), policy.revision(),
                        Map.of("t1", 3, "t2", 1), false, f.capture).orElseThrow();
                try (var unit = new NativeSrsCaptureRunUnit(cache, reopened, member)) {
                    unit.retain(cache, f.chain(), f.capture, () -> {});
                    assertThat(after.bounds(large).trimmedThrough()).isEqualTo(boundary);
                    var reduced = reopened.chains().setRetentionPolicy(f.chain(), extended.revision(),
                            policy.daysByTable(), false, f.capture).orElseThrow();
                    for (int i = 0; i < 12 && unit.expiryDelayNanos(cache, f.chain(), reduced) == 0; i++) {
                        unit.retain(cache, f.chain(), f.capture, () -> {});
                    }
                    assertThat(unit.expiryDelayNanos(cache, f.chain(), reduced)).isPositive();
                    assertThat(after.bounds(large).trimmedThrough()).isEqualTo(count - 1L);
                    assertThat(after.load(large, count - 1L)).isEmpty();
                    assertThat(after.bounds(small).trimmedThrough()).isZero();
                }
            }
        });
    }

    private static SrsStores retentionStores(Fixture f, Set<String> tables) {
        var cache = f.run.cacheScope();
        f.domain.prepareSrsLogManagement(cache, () -> {});
        var stores = f.domain.runtimeSrs(cache, () -> {});
        stores.chains().requestTables(f.chain(), tables, f.capture);
        for (String table : tables) {
            var key = new SrsModelKey(f.chain(), table, cache.cacheIncarnation(), 1, 0);
            var shape = new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), table), shape, 0), f.capture);
        }
        assertThat(stores.chains().publishServingTables(f.chain(), 1, tables, f.capture)).isTrue();
        return stores;
    }

    @Test void nestedRawBoxesSurviveTheStoredSourceLog() throws Exception {
        withFixture(f -> {
            var ring = SrsRingbuffer.ringName(f.chain(), "t1");
            var model = new SrsModelKey(f.chain(), "t1", f.run.cacheScope().cacheIncarnation(), 1, 0);
            var shape = new SourceTable("t1", List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            f.stores.models().publish(new SrsModel(model, ring, shape, 0), f.capture);
            var wide = BigInteger.TEN.pow(38);
            var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-05:00[America/New_York]");
            var values = List.of((short) 7, 0.1f, -0.0f, BigInteger.ONE, new BigDecimal("7.00"),
                    zone, zone.toOffsetDateTime(), zone.toLocalDateTime(), Map.of("n", 25));
            var boxes = new ArrayList<TapRawValue>();
            boxes.add(new TapRawValue(
                    TapNumberValue.ofNumber(wide)));
            values.forEach(value -> boxes.add(new TapRawValue(
                    new TapRawValue(value))));
            record DriverNumber(BigInteger number) {}
            var sourceCalls = new AtomicInteger();
            var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
                sourceCalls.incrementAndGet();
                return TapNumberValue.ofNumber(((DriverNumber) value).number());
            });
            boxes.add(new TapRawValue(new TapRawValue(
                    Map.of("i/d~", List.of(new DriverNumber(wide), (short) 7)))));
            var event = TapInsertRecordEvent.create().table("t1")
                    .after(Map.of("id", 1L, "boxes", boxes));
            var converted = TapEventCodec.decodeSnapshotRow(event, source, Map.of());
            assertThat(sourceCalls.get()).isOne();
            var log = f.stores.log();
            log.storeAll(ring, 0, List.of(new SrsLogRecord("boxes", Op.INSERT, 1L,
                    null, converted.after(), 0, f.capture, 1)));
            var restored = log.load(ring, 0).orElseThrow().after();
            var preview = PreviewDocumentStorage.decode(PreviewDocumentStorage.encode(converted.after()));
            var expected = new ArrayList<Object>();
            expected.add(new BigDecimal(wide));
            expected.addAll(values);
            expected.add(Map.of("i/d~", List.of(new BigDecimal(wide), (short) 7)));
            for (var row : List.of(converted.after(), restored, preview)) {
                var calls = new AtomicInteger();
                var target = new TapCodecsRegistry()
                        .registerFromTapValue(TapRawValue.class, raw -> {
                            calls.incrementAndGet();
                            return raw.getValue();
                        });
                var result = (TapInsertRecordEvent) TapEventCodec.encode(
                        Envelope.insert(1L, "t1", row, null), target);
                assertThat(result.getAfter()).containsEntry("boxes", expected);
                assertThat(calls.get()).isEqualTo(boxes.size());
            }
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sharedLogCarriesReferenceArrayLeaves(boolean invalid) throws Exception {
        withFixture(f -> {
            var ring = SrsRingbuffer.ringName(f.chain(), "t1");
            var model = new SrsModelKey(f.chain(), "t1", f.run.cacheScope().cacheIncarnation(), 1, 0);
            var shape = new SourceTable("t1", List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            f.stores.models().publish(new SrsModel(model, ring, shape, 0), f.capture);
            var wide = BigInteger.TEN.pow(38);
            var clock = invalid ? java.time.LocalDateTime.MAX : java.time.LocalDateTime.parse("2026-11-01T01:30:12.123456789");
            var binary = new byte[] {1, 2};
            var array = new Object[] {new Object[] {wide, clock}, binary};
            var event = TapInsertRecordEvent.create().table("t1").after(Map.of("id", 1L, "v", new TapRawValue(array)));
            var converted = TapEventCodec.decodeChange(event, new TapCodecsRegistry(), Map.of());
            var log = f.stores.log();
            var consumer = f.stores.consumers();
            var initial = consumer.progress(f.run.context());
            var record = new SrsLogRecord("array", Op.INSERT, 1L, null, converted.after(), 0, f.capture, 1);
            if (invalid) {
                assertThatThrownBy(() -> log.store(ring, 0, record)).isInstanceOfSatisfying(TapstateException.class, e -> {
                    assertThat(e.code()).isEqualTo(RowValueError.LOCAL_DATE_OUT_OF_RANGE);
                    assertThat(e.args()).containsExactly(Map.entry("targetType", "BSON Date"));
                });
                assertThat(log.load(ring, 0)).isEmpty();
                assertThat(consumer.progress(f.run.context())).isEqualTo(initial);
                return;
            }
            log.store(ring, 0, record);
            var restored = log.load(ring, 0).orElseThrow().after();
            for (var image : List.of(converted.after(), restored)) {
                var result = (TapInsertRecordEvent) TapEventCodec.encode(
                        Envelope.insert(1L, "t1", image, null), new TapCodecsRegistry());
                var delivered = (Object[]) result.getAfter().get("v");
                assertThat((Object[]) delivered[0]).containsExactly(new BigDecimal(wide), clock);
                assertThat(delivered[1]).isEqualTo(binary);
            }
        });
    }

    @Test void rawClockDescriptorAndLogicalKeysSurviveTheStoredSourceLog() throws Exception {
        withFixture(f -> {
            var ring = SrsRingbuffer.ringName(f.chain(), "t1");
            var model = new SrsModelKey(f.chain(), "t1", f.run.cacheScope().cacheIncarnation(), 1, 0);
            var shape = new SourceTable("t1", List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            f.stores.models().publish(new SrsModel(model, ring, shape, 0), f.capture);
            var time = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-05:00[America/New_York]");
            var values = List.of(time, time.toOffsetDateTime(), time.toLocalDateTime(), time.toLocalDate(), time.toLocalTime());
            var clocks = values.stream().map(item -> {
                var raw = new TapRawValue(item);
                var type = new TapRaw();
                type.setCannotWrite(true);
                raw.setTapType(type);
                raw.setOriginType("time-column");
                return raw;
            }).toList();
            var event = TapInsertRecordEvent.create().table("t1")
                    .after(Map.of("id", 1L, "clocks", clocks));
            var converted = TapEventCodec.decodeChange(event,
                    new TapCodecsRegistry(), Map.of());
            var log = f.stores.log();
            log.storeAll(ring, 0, List.of(new SrsLogRecord("clock", Op.INSERT, 1L,
                    null, converted.after(), 0, f.capture, 1)));
            var restored = log.load(ring, 0).orElseThrow().after();
            assertThat(RowKeyV1.encode(restored))
                    .isEqualTo(RowKeyV1.encode(Map.of("id", 1L, "clocks", values)));
            var target = new TapCodecsRegistry()
                    .registerFromTapValue(TapRawValue.class, raw -> {
                        assertThat(raw.getOriginType()).isEqualTo("time-column");
                        assertThat(raw.getTapType()).isNotNull();
                        assertThat(raw.getTapType().getCannotWrite()).isTrue();
                        return raw.getValue();
                    });
            var result = (TapInsertRecordEvent) TapEventCodec.encode(
                    Envelope.insert(1L, "t1", restored, null), target);
            assertThat(result.getAfter()).containsEntry("clocks", values);
        });
    }

    @Test void replicaJoinHoldsItsSnapshotUntilTargetAndPrivateReceiptsAndSettlesAbsentFacts() throws Exception {
        replicaJoin(JoinScenario.REPLAY);
    }

    @Test void aDimensionMoveFindsThePreviousFactOnTakeover() throws Exception {
        replicaJoin(JoinScenario.REPLAY_DIMENSION);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"UPDATE_SUCCESSOR", "UPDATE_GAP", "UPDATE_END", "INSERT_SUCCESSOR", "MOVE_SUCCESSOR", "REUSED_OWNER"})
    void aRescanUpdateDoesNotProveAnIncarnation(JoinScenario scenario, @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @Test void aLaterIncarnationMustFitWithItsRecoveryPosition() throws Exception {
        replicaJoin(JoinScenario.LARGE_SUCCESSOR);
    }

    @Test void aZoneChangeCannotRetractTheSameInstant() throws Exception {
        replicaJoin(JoinScenario.ZONE);
    }

    @Test void countedIntegersKeepSeparateImagesAcrossReplacementAndRetraction() throws Exception {
        replicaJoin(JoinScenario.WIDTH);
    }

    @Test void untouchedProjectionCanRetire() throws Exception {
        replicaJoin(JoinScenario.COMPUTED, joinDirectory);
    }

    @Test void anOversizedProjectionCanRetire() throws Exception {
        replicaJoin(JoinScenario.DUPLICATED, joinDirectory);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {128, 129})
    void missingFutureImageDoesNotOpenAWithdrawal(int position) throws Exception {
        replicaJoin(position == 128 ? JoinScenario.MISSING_END : JoinScenario.MISSING_START);
    }

    @Test void hotDecimalKeyCanResume() throws Exception {
        replicaJoin(JoinScenario.HOT_DECIMAL_KEY, joinDirectory);
    }

    @Test void aHotKeyedUpdateCanResume() throws Exception {
        replicaJoin(JoinScenario.HOT_DECIMAL_UPDATE, joinDirectory);
    }

    @Test void hotInsertSurvivesExactDecimalRescalingOnTakeover() throws Exception {
        replicaJoin(JoinScenario.HOT_DECIMAL);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"PRIOR_RECEIPT_KEY", "PRIOR_RECEIPT_COUNT", "PRIOR_ROW_KEY", "PRIOR_ROW_COUNT"})
    void pendingContributionChecksThePreviousReceipt(JoinScenario scenario) throws Exception {
        replicaJoin(scenario);
    }

    @Test void mixedDimensionImagesOfOneFactSurviveInterruptedDispatchAndTwoTakeovers() throws Exception {
        replicaJoin(JoinScenario.MIXED);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void pendingNumericRefusalReachesTheTerminalCheckpoint(boolean decimal) throws Exception {
        replicaJoin(decimal ? JoinScenario.PENDING_DECIMAL : JoinScenario.PENDING_INTEGER);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void legacyContainersInCurrentJoinProgressStillValidateNumericLeaves(boolean decimal) throws Exception {
        replicaJoin(decimal ? JoinScenario.ARRAY_DECIMAL : JoinScenario.ARRAY_INTEGER);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"BOX_INTEGER", "BOX_DECIMAL"})
    void boxedNumbersAreCheckedBeforePendingDelivery(JoinScenario scenario) throws Exception {
        replicaJoin(scenario);
    }

    @Test void physicalDimensionIntegersKeepTheirFullRange() throws Exception {
        replicaJoin(JoinScenario.UNSIGNED);
    }

    @Test void anInconsistentRetainedVariantFailsBeforeTargetLookup() throws Exception {
        replicaJoin(JoinScenario.COLLISION);
    }

    @Test void aFullStagingWindowStopsRecoveryBeforeDispatch() throws Exception {
        replicaJoin(JoinScenario.CAPACITY);
    }

    @Test void theSameWideKeyCannotRetractItselfOrDisplaceAnotherOwner() throws Exception {
        replicaJoin(JoinScenario.WIDE_KEY);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"JSON_KEY", "JSON_OWNER", "NESTED_KEY", "NESTED_OWNER"})
    void equalJsonKeysKeepOneOwnerUntilExplicitWithdrawal(JoinScenario scenario) throws Exception {
        replicaJoin(scenario);
    }

    @Test void countedMapOrderDoesNotSplitOneResultGroup(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.MAP_ORDER, dir);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTargetRefusalSurvivesTakeover(boolean lookupFails, @TempDir Path dir) throws Exception {
        replicaJoin(lookupFails ? JoinScenario.TARGET_LOOKUP : JoinScenario.TARGET_REFUSAL, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"VARIANT_READ", "CLEAR_READ"})
    void aFailedVariantReadKeepsItsTerminalCode(JoinScenario scenario, @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"FENCE_ROLLBACK", "CLAIM_ROLLBACK", "STORE_ROLLBACK", "SUCCESS_ROLLBACK", "UNAUTHORIZED_ROLLBACK", "AUTH_ROLLBACK", "RECEIPT_ROLLBACK"})
    void rollbackKeepsTheTerminalRefusalSafe(JoinScenario scenario, @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"ARRAY_DIGEST", "SHARED_DIGEST", "KEYED_ATTEMPT", "COUNTED_ATTEMPT"})
    void contradictoryOwnersCannotAuthorizeDelivery(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("attemptCases")
    void aPendingOwnerMustIdentifyItsAttempt(JoinScenario scenario, AttemptDamage damage,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir, damage);
    }

    private static Stream<Arguments> attemptCases() {
        return Stream.of(JoinScenario.KEYED_ATTEMPT, JoinScenario.COUNTED_ATTEMPT)
                .flatMap(scenario -> java.util.Arrays.stream(AttemptDamage.values())
                        .map(damage -> Arguments.of(scenario, damage)));
    }

    private enum AttemptDamage {
        MISSING, NUMBER, ARRAY, POSITIVE, PROGRESS, TRUNCATED, TRUNCATED_PROGRESS;

        boolean progress() { return this == PROGRESS || this == TRUNCATED_PROGRESS; }
    }

    @Test void anEmptySnapshotProtectsARejectedLookup(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.EMPTY, dir);
    }

    @Test void anUnsupportedClockAssociationStopsBeforeAnyLeftJoinOutput() throws Exception {
        replicaJoin(JoinScenario.OFFSET_ASSOCIATION);
    }

    @Test void aRejectedCdcClockLeavesTheTargetRetirable() throws Exception {
        replicaJoin(JoinScenario.OFFSET_CHANGE);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"OVERSIZED_CHANGE", "OVERSIZED_UPDATE", "KEYED_LIMIT"})
    void aRejectedCdcImageLeavesTheTargetRetirable(JoinScenario scenario) throws Exception {
        replicaJoin(scenario);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"MISSING_CHANGE", "MISSING_DIMENSION", "MISSING_RECORD", "WRONG_EPOCH"})
    void missingChangeImageReachesTheTerminalCheckpoint(JoinScenario scenario) throws Exception {
        replicaJoin(scenario);
    }

    @Test void aSingleOversizedRecoveryImagePreservesTheDiagnostic() throws Exception {
        replicaJoin(JoinScenario.OVERSIZED);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void evictionBeforeLookupProtectsBothFreshAndResumedReplacements(boolean acknowledged,
            @TempDir Path dir) throws Exception {
        replicaJoin(acknowledged ? JoinScenario.EVICTED_ACK : JoinScenario.EVICTED_KEY, dir);
    }

    @Test void nativeKeyReplacementCannotAbandonTheOriginalRow(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.NATIVE_KEY, dir);
    }

    @Test void freshlyCapturedAdjacentIntegersMatchOnlyTheirOwnDimension() throws Exception {
        replicaJoin(JoinScenario.ADJACENT);
    }

    @Test void keyedDeliveryReplacesOnlyTheChangedRepresentation(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.KEYED_DELIVERY, dir);
    }

    @Test void nativeKeyReplacementValidatesReorderedDocuments(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.NATIVE_MAP, dir);
    }

    @Test void equivalentNativeArraysConsumeEachConfirmedContributionOnce(
            @TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.ARRAY_PEERS, dir);
    }

    @Test void containingArrayPeersKeepTheirNestedDocumentOrder(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.ARRAY_ORDER, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"UNREADABLE", "MISSING_IMAGE", "BAD_IMAGE", "BAD_COUNT", "ZERO_COUNT", "INVALID_BINARY"})
    void unreadableContributionSurvivesTakeoverWithoutDispatch(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"NO_RECEIPT", "INVALID_RECEIPT", "INVALID_COUNT", "REPLAY_OWNER"})
    void invalidKeyedReceiptCannotResumeDelivery(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"FLOAT_FIRST", "DOUBLE_FIRST"})
    void countedFloatsRetainBothContributionsAcrossWidenedReadback(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @Test void nestedAssociationMatchesWideIntegersAndTheirDecimalReplica() throws Exception {
        replicaJoin(JoinScenario.WIDE_MATCH);
    }

    @Test void countedLocalClocksShareAGroupAcrossRawDescriptors(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.LOCAL_CLOCK, dir);
    }

    @Test void nestedAssociationMatchesNativeReplicaIntegersAndReverseReferences() throws Exception {
        replicaJoin(JoinScenario.NESTED_MATCH);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"ORDERED_KEY", "REVERSE_KEY", "WIDTH_KEY", "REVERSE_WIDTH_KEY"})
    void aNativeOrderedKeyCannotAbandonThePriorDocument(JoinScenario scenario, @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"ORDERED_COUNT", "REVERSE_COUNT", "WIDTH_COUNT", "REVERSE_WIDTH_COUNT"})
    void aCountedPredicateOnlyReplacesMatchingDocuments(JoinScenario scenario, @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"ZONE_NATIVE", "OFFSET_NATIVE"})
    void anUnprovenNativeClockReplacementLeavesThePriorKey(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"WIDEN_COUNT", "REVERSE_WIDEN_COUNT",
            "RECEIPT", "MISSING_RECEIPT", "BEFORE_COMMIT"})
    void aWidenedDocumentLookupRequiresProvenCoverage(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"FLOAT_KEY", "DOUBLE_KEY", "FLOAT_OWNER", "DOUBLE_OWNER", "IDENTICAL_OWNER",
            "FLOAT_NEIGHBOR", "DOUBLE_NEIGHBOR", "BOXED_OWNER", "EXPANDED_OWNER", "SAME_FLOAT_OWNER", "SAME_BOXED_OWNER"})
    void aSelectedFloatAndItsExpansionHaveOneOwner(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"BINARY_FIRST", "DECIMAL_FIRST", "HALF_FIRST", "HALF_SECOND",
            "SHARED_HALF", "REVERSE_SHARED_HALF", "KEY_BINARY", "KEY_DECIMAL",
            "KEY_LONG_DOUBLE", "KEY_DOUBLE_LONG", "KEY_LONG_DECIMAL", "KEY_DECIMAL_LONG",
            "COUNT_LONG_DOUBLE", "COUNT_DOUBLE_LONG", "COUNT_LONG_DECIMAL", "COUNT_DECIMAL_LONG",
            "COUNT_SCALE", "KEY_SCALE", "COUNT_IDENTICAL", "SHARED_LONG_DOUBLE", "SHARED_DECIMAL_LONG", "SHARED_SCALE"})
    void countedBinaryAndDecimalPredicatesCheckActualCoverage(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @Test
    void mixedArrayPeersConsumeExactOccurrencesFirst(@TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.MIXED_ARRAYS, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"WRONG_PRIOR", "NATIVE_PRIOR", "INVALID_INT32", "INVALID_FLOAT32", "INVALID_EXACT", "INVALID_RAW",
            "ACK_IMAGE", "ACK_OWNER", "ACK_COUNTED_OWNER", "ACK_WRONG_PRIOR", "TAGGED_PEER", "TAGGED_COUNT", "TAGGED_ROW",
            "KEYED_REVISION", "COUNTED_REVISION", "INVALID_CLOCK", "INVALID_ZONE", "RAW_ZONE_PAIR", "RAW_OFFSET_PAIR",
            "NUMBER_CLOCK", "EXACT_CLOCK", "STAGED_TOTAL", "INT_CLOCK", "ZONE_CLOCK",
            "MISSING_KEY", "NULL_KEY", "EXACT_DESCRIPTOR", "RAW_DESCRIPTOR"})
    void damagedResultImagesStopTakeoverBeforeAnyTargetEffect(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"KEYED_RESERVATION", "COUNTED_RESERVATION", "STAGED_ITEMS", "STAGED_BYTES",
            "MISSING_STAGE_KEY", "MISSING_STAGE_COUNT", "FRAGMENT_TYPE", "FRAGMENT_ABSENT", "INCOMPLETE_PRIOR",
            "STAGED_REMAINDER"})
    void replayChecksTheCurrentReservationBeforeDelivery(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"ALIAS_KEY_IMAGE", "ALIAS_COUNT_IMAGE", "ALIAS_KEY_FOREIGN", "SHARED_IDENTICAL_REVISION",
            "SHARED_FOREIGN_REVISION", "SHARED_FIRST_REVISION"})
    void replayRechecksEachFrozenOwner(JoinScenario scenario, @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"TAGGED_BINARY", "TAGGED_TOTAL", "TAGGED_REVISION", "ACK_REVISION",
            "SHARED_REVISION", "SHARED_ACK_OVERFLOW"})
    void retainedOwnersCannotContradictTheFrozenOperation(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"SHARED_REFRESH", "SHARED_EMPTY", "SHARED_EMPTY_WITHDRAW", "SHARED_REPLAY", "SHARED_LOST",
            "SHARED_BEFORE", "SHARED_REPAIR", "SHARED_OVERFLOW", "SHARED_PRIOR_OVERFLOW", "SHARED_VARIANT_OVERFLOW", "SHARED_SUM_OVERFLOW"})
    void sharedRowsRespectTheFrozenCountsAcrossAReplay(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"BAD_WITHDRAWAL", "BAD_COUNTED", "BAD_FROZEN", "BAD_TOTAL", "BAD_OWNER",
            "DELETED_COUNT", "SHARED_COUNT", "SHARED_IDENTICAL", "SHARED_REWRITE", "EXCESS_COUNT", "WITHDRAW_OWNER", "REPLACED_COUNT",
            "MISSING_ACTIVE", "FALSE_ACTIVE", "KEYED_REPLACED_COUNT", "LIVE_PRIOR"})
    void aDamagedRetractionNeverTouchesTheNeighbor(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    @ParameterizedTest
    @EnumSource(value = JoinScenario.class, names = {"ALIAS_KEY", "ALIAS_KEY_REVERSE", "ALIAS_OWNER",
            "ALIAS_OWNER_REVERSE", "ALIAS_COUNT", "ALIAS_COUNT_REVERSE", "ALIAS_KEY_LOST",
            "ALIAS_KEY_CONFIRMED", "ALIAS_COUNT_LOST", "ALIAS_COUNT_CONFIRMED"})
    void distinctLogicalRowsCannotClaimOneReverseCodecImage(JoinScenario scenario,
            @TempDir Path dir) throws Exception {
        replicaJoin(scenario, dir);
    }

    private record WrappedDouble(double value) {}

    private static final class ConnectorNumber extends io.tapdata.entity.schema.value.TapValue<Double, TapNumber> {
        ConnectorNumber(double number) { value = number; }
        @Override public TapType createDefaultTapType() {
            return new TapNumber();
        }
        @Override public Class<? extends TapType> tapTypeClass() {
            return TapNumber.class;
        }
    }

    @Test void currentNumberWrappersRemainUsableAfterSourceAndJoinReplay(
            @TempDir Path dir) throws Exception {
        replicaJoin(JoinScenario.CURRENT_NUMBER, dir);
    }

    private enum JoinScenario {
        SHARED_REFRESH, SHARED_EMPTY, SHARED_EMPTY_WITHDRAW, SHARED_REPLAY, SHARED_LOST, SHARED_BEFORE, SHARED_REPAIR,
        SHARED_OVERFLOW, SHARED_PRIOR_OVERFLOW, SHARED_VARIANT_OVERFLOW, SHARED_SUM_OVERFLOW, TAGGED_INFLATED,
        KEYED_WRITER, COUNTED_WRITER, KEYED_MODE, COUNTED_MODE, TAGGED_BINARY, TAGGED_TOTAL, TAGGED_REVISION,
        ACK_REVISION, SHARED_REVISION, SHARED_ACK_OVERFLOW, TAGGED_COUNT, TAGGED_ROW, KEYED_REVISION, COUNTED_REVISION,
        SHARED_IDENTICAL, COUNT_IDENTICAL, ACK_IMAGE, ACK_OWNER, ACK_COUNTED_OWNER, ACK_WRONG_PRIOR, TAGGED_PEER,
        INVALID_CLOCK, INVALID_ZONE, RAW_ZONE_PAIR, RAW_OFFSET_PAIR, NUMBER_CLOCK, EXACT_CLOCK, STAGED_TOTAL,
        INT_CLOCK, ZONE_CLOCK, KEYED_RESERVATION, COUNTED_RESERVATION, STAGED_ITEMS, STAGED_BYTES, STAGED_REMAINDER,
        MISSING_STAGE_KEY, MISSING_STAGE_COUNT, FRAGMENT_TYPE, FRAGMENT_ABSENT, INCOMPLETE_PRIOR, ALIAS_KEY_IMAGE,
        ALIAS_COUNT_IMAGE, ALIAS_KEY_FOREIGN, SHARED_IDENTICAL_REVISION, SHARED_FOREIGN_REVISION,
        SHARED_FIRST_REVISION, ALIAS_KEY_LOST, ALIAS_KEY_CONFIRMED, ALIAS_COUNT_LOST, ALIAS_COUNT_CONFIRMED, ALIAS_KEY,
        ALIAS_KEY_REVERSE, ALIAS_OWNER, ALIAS_OWNER_REVERSE, ALIAS_COUNT, ALIAS_COUNT_REVERSE, WRONG_PRIOR,
        NATIVE_PRIOR, INVALID_INT32, INVALID_FLOAT32, INVALID_EXACT, INVALID_RAW, CURRENT_NUMBER, HALF_FIRST,
        HALF_SECOND, SHARED_HALF, REVERSE_SHARED_HALF, KEY_BINARY, KEY_DECIMAL, SHARED_LONG_DOUBLE,
        SHARED_DECIMAL_LONG, SHARED_SCALE, KEY_LONG_DOUBLE, KEY_DOUBLE_LONG, KEY_LONG_DECIMAL, KEY_DECIMAL_LONG,
        KEY_SCALE, COUNT_LONG_DOUBLE, COUNT_DOUBLE_LONG, COUNT_LONG_DECIMAL, COUNT_DECIMAL_LONG, COUNT_SCALE,
        BAD_WITHDRAWAL, BAD_COUNTED, BAD_FROZEN, BAD_TOTAL, BAD_OWNER, BINARY_FIRST, DECIMAL_FIRST, MIXED_ARRAYS,
        FLOAT_KEY, DOUBLE_KEY, FLOAT_OWNER, DOUBLE_OWNER, IDENTICAL_OWNER, BOXED_OWNER, EXPANDED_OWNER, SAME_FLOAT_OWNER, SAME_BOXED_OWNER,
        FLOAT_NEIGHBOR, DOUBLE_NEIGHBOR, ZONE_NATIVE, OFFSET_NATIVE,
        WIDEN_COUNT, REVERSE_WIDEN_COUNT, RECEIPT, MISSING_RECEIPT, BEFORE_COMMIT, ARRAY_DIGEST, SHARED_DIGEST,
        KEYED_ATTEMPT, COUNTED_ATTEMPT, NATIVE_MAP, ARRAY_PEERS, ARRAY_ORDER, UNREADABLE, NESTED_MATCH, ORDERED_KEY,
        ORDERED_COUNT, REVERSE_KEY, REVERSE_COUNT, WIDTH_KEY, REVERSE_WIDTH_KEY, WIDTH_COUNT, REVERSE_WIDTH_COUNT,
        FLOAT_FIRST, DOUBLE_FIRST, NO_RECEIPT, INVALID_RECEIPT, INVALID_COUNT, REPLAY_OWNER, INVALID_BINARY,
        MISSING_IMAGE, BAD_IMAGE, BAD_COUNT, ZERO_COUNT, KEYED_DELIVERY, WIDE_MATCH, LOCAL_CLOCK, MISSING_KEY,
        NULL_KEY, EXACT_DESCRIPTOR, RAW_DESCRIPTOR, DELETED_COUNT, SHARED_COUNT, SHARED_REWRITE, EXCESS_COUNT,
        WITHDRAW_OWNER, REPLACED_COUNT, MISSING_ACTIVE, FALSE_ACTIVE, KEYED_REPLACED_COUNT, LIVE_PRIOR, ADJACENT,
        EMPTY, OVERSIZED, OVERSIZED_CHANGE, OVERSIZED_UPDATE, KEYED_LIMIT, MISSING_CHANGE, MISSING_DIMENSION, MISSING_RECORD, WRONG_EPOCH, OFFSET_ASSOCIATION, OFFSET_CHANGE, NATIVE_KEY, EVICTED_KEY, EVICTED_ACK, REPLAY, REPLAY_DIMENSION, ZONE, WIDTH, HOT_DECIMAL, HOT_DECIMAL_KEY, HOT_DECIMAL_UPDATE, LARGE_SUCCESSOR, UPDATE_SUCCESSOR, UPDATE_GAP, UPDATE_END, INSERT_SUCCESSOR, MOVE_SUCCESSOR, REUSED_OWNER, COMPUTED, DUPLICATED, MISSING_END, MISSING_START,
        PRIOR_ROW_KEY, PRIOR_ROW_COUNT, SETTLED_KEY, PRIOR_RECEIPT_KEY, PRIOR_RECEIPT_COUNT, MIXED, UNSIGNED, WIDE_KEY,
        JSON_KEY, JSON_OWNER, NESTED_KEY, NESTED_OWNER, COLLISION, CAPACITY, PENDING_INTEGER, PENDING_DECIMAL,
        MAP_ORDER, FENCE_ROLLBACK, AUTH_ROLLBACK, CLAIM_ROLLBACK, STORE_ROLLBACK, SUCCESS_ROLLBACK, VARIANT_READ, CLEAR_READ,
        UNAUTHORIZED_ROLLBACK, RECEIPT_ROLLBACK, TARGET_REFUSAL, TARGET_LOOKUP, ARRAY_INTEGER, ARRAY_DECIMAL,
        BOX_INTEGER, BOX_DECIMAL;

        boolean variantRead() {
            return this == VARIANT_READ || this == CLEAR_READ;
        }

        List<Number> numericPair() {
            var decimal = new BigDecimal("7.00");
            return switch (this) {
                case SHARED_COUNT, SHARED_REVISION, SHARED_FOREIGN_REVISION, EXCESS_COUNT, SHARED_OVERFLOW, SHARED_VARIANT_OVERFLOW -> List.of(25L, 25);
                case SHARED_IDENTICAL, SHARED_IDENTICAL_REVISION, SHARED_FIRST_REVISION, SHARED_ACK_OVERFLOW, COUNT_IDENTICAL, SHARED_REFRESH, SHARED_REPLAY, SHARED_LOST,
                        SHARED_BEFORE, SHARED_REPAIR, SHARED_EMPTY, SHARED_EMPTY_WITHDRAW, SHARED_PRIOR_OVERFLOW, SHARED_SUM_OVERFLOW -> List.of(25L, 25L);
                case SHARED_REWRITE, SHARED_DIGEST -> List.of(25, 25L);
                case KEY_LONG_DOUBLE, COUNT_LONG_DOUBLE, SHARED_LONG_DOUBLE -> List.of(7L, 7.0d);
                case KEY_DOUBLE_LONG, COUNT_DOUBLE_LONG -> List.of(7.0d, 7L);
                case KEY_LONG_DECIMAL, COUNT_LONG_DECIMAL -> List.of(7L, decimal);
                case KEY_DECIMAL_LONG, COUNT_DECIMAL_LONG, SHARED_DECIMAL_LONG -> List.of(decimal, 7L);
                case KEY_SCALE, COUNT_SCALE, SHARED_SCALE -> List.of(new BigDecimal("7.0"), decimal);
                case HALF_FIRST, SHARED_HALF -> List.of(0.5d, new BigDecimal("0.50"));
                case HALF_SECOND, REVERSE_SHARED_HALF -> List.of(new BigDecimal("0.50"), 0.5d);
                case BINARY_FIRST, KEY_BINARY -> List.of(0.1d, new BigDecimal("0.10"));
                case DECIMAL_FIRST, KEY_DECIMAL -> List.of(new BigDecimal("0.10"), 0.1d);
                default -> List.of();
            };
        }

        boolean evictedKey() { return this == EVICTED_KEY || this == EVICTED_ACK; }
        boolean changedPrior() { return this == INCOMPLETE_PRIOR || this == WRONG_PRIOR || this == NATIVE_PRIOR || this == ACK_WRONG_PRIOR; }
        boolean conflictingMetadata() {
            return this == RAW_ZONE_PAIR || this == RAW_OFFSET_PAIR || this == NUMBER_CLOCK || this == EXACT_CLOCK
                    || this == INT_CLOCK || this == ZONE_CLOCK || this == RAW_DESCRIPTOR || this == EXACT_DESCRIPTOR;
        }
        boolean taggedPeer() { return this == TAGGED_PEER || this == TAGGED_COUNT || this == TAGGED_ROW
                || this == TAGGED_INFLATED || this == TAGGED_BINARY || this == TAGGED_TOTAL || this == TAGGED_REVISION; }
        boolean wrongRevision() { return this == KEYED_REVISION || this == COUNTED_REVISION; }
        boolean missingStage() { return this == MISSING_STAGE_KEY || this == MISSING_STAGE_COUNT; }
        boolean invalidFragment() { return this == FRAGMENT_TYPE || this == FRAGMENT_ABSENT; }
        boolean priorReceipt() {
            return this == PRIOR_RECEIPT_KEY || this == PRIOR_RECEIPT_COUNT || this == PRIOR_ROW_KEY || this == PRIOR_ROW_COUNT;
        }
        boolean damagedIntent() {
            return priorReceipt() || missingStage() || invalidFragment() || this == MISSING_KEY || this == NULL_KEY || this == NO_RECEIPT || this == INVALID_RECEIPT || this == INVALID_COUNT
                    || this == KEYED_MODE || this == COUNTED_MODE
                    || this == KEYED_WRITER || this == COUNTED_WRITER || this == REPLAY_OWNER || changedPrior() || this == INVALID_INT32 || this == INVALID_FLOAT32
                    || this == INVALID_EXACT || this == INVALID_RAW
                    || this == KEYED_RESERVATION || this == COUNTED_RESERVATION || this == STAGED_ITEMS || this == STAGED_BYTES || this == STAGED_REMAINDER
                    || taggedPeer() || wrongRevision() || this == ACK_IMAGE || this == ACK_OWNER || this == ACK_REVISION || this == ACK_COUNTED_OWNER
                    || conflictingMetadata() || this == STAGED_TOTAL || this == INVALID_CLOCK || this == INVALID_ZONE;
        }
        boolean damaged() {
            return this == INVALID_BINARY || this == UNREADABLE || this == MISSING_IMAGE
                    || this == BAD_IMAGE || this == BAD_COUNT || this == ZERO_COUNT;
        }
        boolean lookupFails() { return this == TARGET_LOOKUP || this == EMPTY; }
        boolean pendingNumber() { return this == PENDING_INTEGER || this == PENDING_DECIMAL || legacyContainer() || boxedNumber(); }
        boolean boxedNumber() { return this == BOX_INTEGER || this == BOX_DECIMAL; }
        boolean legacyContainer() { return this == ARRAY_INTEGER || this == ARRAY_DECIMAL; }
        boolean integer() { return this == PENDING_INTEGER || this == ARRAY_INTEGER || this == BOX_INTEGER; }
    }

    private void replicaJoin(JoinScenario scenario) throws Exception {
        replicaJoin(scenario, null);
    }

    private void replicaJoin(JoinScenario scenario, Path directory) throws Exception {
        replicaJoin(scenario, directory, null);
    }

    private void replicaJoin(JoinScenario scenario, Path directory, AttemptDamage attemptDamage) throws Exception {
        boolean offsetKey = scenario == JoinScenario.OFFSET_ASSOCIATION || scenario == JoinScenario.OFFSET_CHANGE;
        boolean alias = scenario.name().startsWith("ALIAS_");
        boolean countedAlias = scenario.name().startsWith("ALIAS_COUNT");
        boolean countedOwner = scenario == JoinScenario.ACK_COUNTED_OWNER;
        boolean taggedPeer = scenario.taggedPeer();
        boolean countedIntent = scenario == JoinScenario.COUNTED_MODE
                || scenario == JoinScenario.COUNTED_WRITER || scenario == JoinScenario.STAGED_TOTAL || scenario == JoinScenario.COUNTED_REVISION
                || scenario == JoinScenario.PRIOR_RECEIPT_COUNT || scenario == JoinScenario.PRIOR_ROW_COUNT
                || scenario == JoinScenario.COUNTED_RESERVATION || scenario == JoinScenario.STAGED_BYTES || scenario == JoinScenario.MISSING_STAGE_COUNT
                || countedOwner || taggedPeer || scenario.variantRead();
        boolean ackOwner = scenario == JoinScenario.ACK_OWNER || scenario == JoinScenario.ACK_REVISION || countedOwner;
        boolean acknowledged = scenario == JoinScenario.ACK_IMAGE || ackOwner || scenario == JoinScenario.ACK_WRONG_PRIOR;
        boolean incompletePrior = scenario == JoinScenario.INCOMPLETE_PRIOR;
        boolean delivery = incompletePrior || scenario == JoinScenario.KEYED_DELIVERY || scenario == JoinScenario.INVALID_CLOCK
                || scenario == JoinScenario.INVALID_ZONE || scenario.conflictingMetadata();
        boolean wideMatch = scenario == JoinScenario.WIDE_MATCH;
        boolean association = scenario == JoinScenario.NESTED_MATCH || wideMatch;
        boolean localClock = scenario == JoinScenario.LOCAL_CLOCK;
        boolean widened = scenario == JoinScenario.FLOAT_FIRST || scenario == JoinScenario.DOUBLE_FIRST;
        boolean widthKey = scenario == JoinScenario.WIDTH_KEY || scenario == JoinScenario.REVERSE_WIDTH_KEY;
        boolean sameFloat = scenario == JoinScenario.SAME_FLOAT_OWNER || scenario == JoinScenario.SAME_BOXED_OWNER;
        boolean boxedOwner = sameFloat || scenario == JoinScenario.BOXED_OWNER || scenario == JoinScenario.EXPANDED_OWNER;
        boolean identicalOwner = scenario == JoinScenario.IDENTICAL_OWNER || sameFloat;
        boolean otherOwner = identicalOwner || boxedOwner || scenario == JoinScenario.FLOAT_OWNER || scenario == JoinScenario.DOUBLE_OWNER;
        boolean neighbor = scenario == JoinScenario.FLOAT_NEIGHBOR || scenario == JoinScenario.DOUBLE_NEIGHBOR;
        boolean selectedFloat = otherOwner || neighbor || scenario == JoinScenario.FLOAT_KEY || scenario == JoinScenario.DOUBLE_KEY;
        boolean sharedPredicate = scenario == JoinScenario.EXCESS_COUNT || scenario.name().startsWith("SHARED_") || scenario == JoinScenario.REVERSE_SHARED_HALF;
        var numericPair = scenario.numericPair();
        boolean keyedNumbers = !numericPair.isEmpty() && scenario.name().startsWith("KEY_");
        boolean countedNumbers = !numericPair.isEmpty() && !keyedNumbers;
        boolean badOwner = scenario == JoinScenario.BAD_OWNER || scenario == JoinScenario.WITHDRAW_OWNER;
        boolean missingActive = scenario == JoinScenario.MISSING_ACTIVE;
        boolean interruptedDelete = scenario == JoinScenario.FALSE_ACTIVE;
        boolean badCounted = scenario == JoinScenario.COUNTED_ATTEMPT || badOwner || missingActive || interruptedDelete || scenario == JoinScenario.BAD_COUNTED || scenario == JoinScenario.BAD_TOTAL
                || scenario == JoinScenario.DELETED_COUNT || scenario == JoinScenario.REPLACED_COUNT;
        boolean badWithdrawal = scenario == JoinScenario.KEYED_ATTEMPT || scenario == JoinScenario.BAD_WITHDRAWAL || scenario == JoinScenario.BAD_FROZEN
                || scenario == JoinScenario.KEYED_REPLACED_COUNT || scenario == JoinScenario.LIVE_PRIOR;
        boolean mixedArrays = scenario == JoinScenario.MIXED_ARRAYS;
        boolean clockKey = scenario == JoinScenario.ZONE_NATIVE || scenario == JoinScenario.OFFSET_NATIVE;
        boolean interrupted = scenario == JoinScenario.RECEIPT || scenario == JoinScenario.MISSING_RECEIPT
                || scenario == JoinScenario.BEFORE_COMMIT;
        boolean widenDocuments = interrupted || scenario == JoinScenario.WIDEN_COUNT || scenario == JoinScenario.REVERSE_WIDEN_COUNT;
        boolean widthCount = widenDocuments || scenario == JoinScenario.WIDTH_COUNT || scenario == JoinScenario.REVERSE_WIDTH_COUNT;
        boolean orderedKey = widthKey || scenario == JoinScenario.ORDERED_KEY || scenario == JoinScenario.REVERSE_KEY;
        boolean orderedCount = widthCount || scenario == JoinScenario.ORDERED_COUNT || scenario == JoinScenario.REVERSE_COUNT;
        boolean arrayPeers = scenario == JoinScenario.ARRAY_PEERS || scenario == JoinScenario.ARRAY_DIGEST;
        boolean order = countedIntent || countedAlias || badCounted || countedNumbers || mixedArrays || widened || localClock || orderedCount || scenario == JoinScenario.MAP_ORDER || scenario == JoinScenario.ARRAY_ORDER
                || arrayPeers;
        boolean rollback = scenario.name().endsWith("_ROLLBACK") || scenario.variantRead();
        boolean refusal = rollback || scenario == JoinScenario.TARGET_REFUSAL || scenario.lookupFails();
        boolean keyed = scenario == JoinScenario.ZONE;
        boolean mixed = scenario == JoinScenario.MIXED;
        boolean unsigned = scenario == JoinScenario.UNSIGNED;
        boolean collision = scenario == JoinScenario.COLLISION || scenario.damaged();
        boolean full = scenario == JoinScenario.CAPACITY;
        boolean nested = scenario == JoinScenario.NESTED_KEY || scenario == JoinScenario.NESTED_OWNER;
        boolean conflict = scenario == JoinScenario.JSON_OWNER || scenario == JoinScenario.NESTED_OWNER;
        boolean computed = scenario == JoinScenario.COMPUTED;
        boolean duplicatedProjection = scenario == JoinScenario.DUPLICATED;
        boolean hotUpdate = scenario == JoinScenario.HOT_DECIMAL_UPDATE;
        boolean hotKey = hotUpdate || scenario == JoinScenario.HOT_DECIMAL_KEY;
        boolean keyedLimit = scenario == JoinScenario.KEYED_LIMIT;
        boolean reusedOwner = scenario == JoinScenario.REUSED_OWNER;
        boolean rescanUpdate = reusedOwner || scenario == JoinScenario.INSERT_SUCCESSOR
                || scenario == JoinScenario.MOVE_SUCCESSOR
                || scenario == JoinScenario.UPDATE_SUCCESSOR || scenario == JoinScenario.UPDATE_GAP
                || scenario == JoinScenario.UPDATE_END;
        boolean nativeKey = rescanUpdate || keyedLimit || hotKey || alias && !countedAlias || keyedNumbers || badWithdrawal || clockKey
                || scenario == JoinScenario.NATIVE_KEY || scenario.evictedKey() || scenario == JoinScenario.NATIVE_MAP;
        boolean json = scenario == JoinScenario.CURRENT_NUMBER || selectedFloat || orderedKey || nativeKey || nested || conflict || scenario == JoinScenario.JSON_KEY;
        boolean wideKey = json || scenario == JoinScenario.WIDE_KEY;
        String dimensionTable = "t2";
        withFixture(-1L, false, dimensionTable, "retention", f -> {
            var run = f.run;
            var cache = run.cacheScope();
            var keys = new LinkedHashMap<String, SrsModelKey>();
            for (String name : List.of("t1", dimensionTable)) {
                var key = new SrsModelKey(f.chain(), name, cache.cacheIncarnation(), 1, 0);
                var fields = List.of(new SourceField("id", "integer"), new SourceField("code", "integer"));
                var table = new SourceTable(name, fields, List.of("id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), name), table, 0), f.capture);
                keys.put(name, key);
            }
            var consumers = f.stores.consumers();
            var before = consumers.progress(run.context()).orElseThrow();
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(), before.revision(),
                    new SrsSnapshotPin(1, "snapshot-seam", keys), run.originalClaim())).isTrue();
            var pinned = consumers.progress(run.context()).orElseThrow();
            Runnable assertPinned = () -> assertThat(consumers.progress(run.context())).contains(pinned);
            var source = new SourceResource("source", null, "fixture", Map.of(), null, null, null, null);
            var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("t1", -1L, dimensionTable, -1L));
            var inputs = Map.of("o", new JoinReplicaPreparation.Input(binding, source, "t1", "t1"),
                    "c", new JoinReplicaPreparation.Input(binding, source, dimensionTable, "t2"));
            var capture = f.stores.chains().load(f.chain()).orElseThrow().captureId();
            var identity = NativeSrsManagement.identity(source, capture, dimensionTable);
            var settings = org.mockito.Mockito.mock(SrsReplicaSettingsStore.class);
            var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("id"));
            org.mockito.Mockito.when(settings.get(identity)).thenReturn(
                    Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
            var id = new SrsReplicaId(cache, "source", capture, "", "", dimensionTable);
            var controls = f.domain.srsReplicaControls(cache, () -> {});
            var reserved = controls.reserveFirst(id, 1);
            var point = new SrsTableCheckpoint(keys.get(dimensionTable), -1);
            var building = reserved.startBuild("job", 1, point);
            assertThat(controls.replace(reserved, building)).isTrue();
            var columns = List.of(new io.tapstate.core.sql.SourceColumn("code",
                    offsetKey ? TapstateType.TIME
                            : association ? TapstateType.JSON : TapstateType.INT64, false),
                    new io.tapstate.core.sql.SourceColumn("amount", computed ? TapstateType.DECIMAL : json || order || delivery || duplicatedProjection
                            ? TapstateType.JSON : TapstateType.INT64, false),
                    new io.tapstate.core.sql.SourceColumn("stamp", TapstateType.DATETIME, false));
            var plan = io.tapstate.core.sql.SqlFrontEnd.derive(
                    computed ? "SELECT o.code, o.amount + 1 AS amount FROM t1 o JOIN t2 c ON o.code=c.code"
                            : duplicatedProjection ? "SELECT o.code, o.amount, o.amount AS extra FROM t1 o JOIN t2 c ON o.code=c.code"
                            : offsetKey ? "SELECT o.amount AS code FROM t1 o LEFT JOIN t2 c ON o.code=c.code"
                            : delivery ? "SELECT o.code, o.amount FROM t1 o JOIN t2 c ON o.code=c.code"
                            : scenario.pendingNumber() ? "SELECT o.code, c.amount FROM t1 o JOIN t2 c ON o.code=c.code"
                            : wideKey || order ? "SELECT o.amount AS code FROM t1 o JOIN t2 c ON o.code=c.code"
                            : keyed ? "SELECT o.stamp FROM t1 o JOIN t2 c ON o.code=c.code"
                            : mixed || unsigned ? "SELECT c.amount AS code FROM t1 o JOIN t2 c ON o.code=c.code"
                            : "SELECT o.code FROM t1 o JOIN t2 c ON o.code=c.code",
                    List.of(new io.tapstate.core.sql.SourceTable("t1", columns), new io.tapstate.core.sql.SourceTable("t2", columns)));
            var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            var authority = new io.tapstate.adapters.mongostore.JoinTargetAllocation(issuer.getPublic(), "principal");
            var target = org.mockito.Mockito.mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
            var totals = new ArrayList<Long>();
            var afterPage = new AtomicReference<Runnable>();
            var delivered = new ArrayList<Object>();
            org.mockito.Mockito.doAnswer(invocation -> {
                invocation.getArgument(3, Runnable.class).run();
                if (collision) {
                    invocation.getArgument(2, io.tapstate.adapters.pdk.PdkJoinWriter.CountedPeers.class).variant(null);
                }
                if (association || scenario.pendingNumber() || unsigned || json) {
                    var event = Envelope.insert(1L, "physical", invocation.getArgument(0), null);
                    var encoded = (TapInsertRecordEvent)
                            TapEventCodec.encode(event, new TapCodecsRegistry());
                    delivered.add(encoded.getAfter().get("code"));
                }
                totals.add(invocation.getArgument(1, Long.class));
                if (totals.size() == 256 && afterPage.get() != null) afterPage.getAndSet(null).run();
                if (mixed && totals.size() == 2) throw new IllegalStateException("interrupt second delivery");
                return null;
            }).when(target).reconcile(org.mockito.ArgumentMatchers.anyMap(), org.mockito.ArgumentMatchers.anyLong(),
                    ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any());
            java.util.function.Supplier<Optional<JoinReplicaPreparation>> open = () ->
                    JoinReplicaPreparation.prepare(f.domain, settings, "join", plan, inputs, "physical", authority, (replica, chain) -> {}, () -> {});
            assertThat(open.get()).isEmpty();
            org.mockito.Mockito.when(settings.get(identity)).thenReturn(Optional.empty());
            assertThatThrownBy(open::get).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
            org.mockito.Mockito.when(settings.get(identity)).thenReturn(
                    Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
            var left = new Document("_id", 1).append("code", 7);
            var right = new Document("_id", 2).append("code",
                    keyed || wideKey || order || delivery || computed || duplicatedProjection ? 8 : 7);
            var min = new BigDecimal("9223372036854775808");
            var max = new BigDecimal("18446744073709551615");
            long exact = 9_007_199_254_740_993L;
            if (scenario == JoinScenario.ADJACENT) {
                left.put("code", exact);
            } else if (association) {
                var first = wideMatch ? new Decimal128(min) : 25;
                var next = wideMatch ? new Decimal128(min.add(BigDecimal.ONE)) : 26;
                left.put("code", new Document("items", List.of(new Document("qty", first))));
                right.put("code", new Document("items", List.of(new Document("qty", next))));
            } else if (unsigned) {
                left.append("amount", new Decimal128(min));
                right.append("amount", new Decimal128(max));
            } else if (mixed) {
                left.append("amount", 7L);
                right.append("amount", 7);
            }
            f.database.getCollection(reserved.collection()).insertMany(List.of(left, right));
            var caught = building.finishScan("job", point);
            assertThat(controls.replace(building, caught)).isTrue();
            assertThat(controls.replace(caught, caught.publishReady("job"))).isTrue();
            if (scenario == JoinScenario.ADJACENT) {
                var verified = open.get().orElseThrow();
                for (var number : List.of(exact, exact - 1)) {
                    var sourceEvent = TapInsertRecordEvent.create().table("t1")
                            .after(Map.of("id", 41L, "code", TapNumberValue.ofNumber(number)));
                    var current = TapEventCodec.decodeSnapshotRow(sourceEvent,
                            new TapCodecsRegistry(), Map.of()).after();
                    var matches = new ArrayList<JoinReplicaMatches.Result>();
                    assertThat(verified.matches().enumerate(current, matches::add)).isTrue();
                    assertThat(matches).hasSize(number == exact ? 1 : 0);
                }
                assertPinned.run();
                assertThat(totals).isEmpty();
                return;
            }
            var preparing = open.get().orElseThrow();
            var requestStore = preparing.results();
            var challenge = requestStore.challenge();
            long expires = Instant.now().plusSeconds(120).getEpochSecond();
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(issuer.getPrivate());
            var table = duplicatedProjection ? new TargetTable("physical", List.of(new TargetField("code", "integer", true),
                    new TargetField("amount", "json", false), new TargetField("extra", "json", false)))
                    : order ? new TargetTable("physical",
                    List.of(new TargetField("code", "json", false)))
                    : json ? new TargetTable("physical",
                    List.of(new TargetField("code", "json", false)), List.of(), null,
                    List.of("code"), null, false, false)
                    : new TargetTable("physical", scenario.pendingNumber() || computed || delivery ? List.of(
                    new TargetField("code", "integer", true),
                    new TargetField("amount", delivery ? "json" : "decimal", false)) : List.of(
                    keyed ? new TargetField("stamp", "datetime", true)
                            : new TargetField("code", "integer",
                                    wideKey || refusal || scenario.damagedIntent())));
            var config = new io.tapstate.spi.sink.SinkConfig("test", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                    io.tapstate.spi.sink.DdlPolicy.IGNORE, table);
            var destination = new JoinReplicaPreparation.Target(config, table, "binding");
            var sinks = org.mockito.Mockito.mock(io.tapstate.adapters.pdk.PdkSinkPort.class);
            var targetRows = new ArrayList<Map<String, Object>>();
            var withdrawals = new ArrayList<Map<String, Object>>();
            var revoked = new AtomicBoolean();
            var calls = new ArrayList<String>() {
                @Override public boolean add(String name) {
                    super.add(name);
                    if (rollback && name.equals("begin")) revoked.set(true);
                    if (scenario == JoinScenario.FENCE_ROLLBACK && name.equals("begin"))
                        open.get().orElseThrow().results().prepare(destination.contract(), "allocation", expires);
                    if (rollback && scenario != JoinScenario.SUCCESS_ROLLBACK && name.equals("rollback"))
                        throw new IllegalStateException("private-rollback-record");
                    return true;
                }
            };
            if (refusal && !rollback) targetRows.add(Map.of("code", "private-target-record"));
            if (directory != null) {
                Mockito.when(sinks.openPreparedJoin(config, table, table.writeKey())).thenAnswer(invocation ->
                        io.tapstate.adapters.pdk.SyntheticSinkJars.joinWriter(directory, table.writeKey(), targetRows,
                                calls, scenario.lookupFails(), nativeKey || countedAlias || acknowledged || countedNumbers && !sharedPredicate || scenario.changedPrior()
                                        || badCounted, orderedKey || orderedCount && !interrupted,
                                widened || selectedFloat, widenDocuments,
                                duplicatedProjection ? List.of("code", "amount", "extra")
                                        : delivery || computed ? List.of("code", "amount") : List.of("code"),
                                withdrawals, switch (scenario) {
                                    case RECEIPT_ROLLBACK -> JoinFault.MISSING_RECEIPT;
                                    case EVICTED_KEY, EVICTED_ACK -> JoinFault.EVICT_KEY_MODEL;
                                    default -> JoinFault.NONE;
                                }));
            } else {
                Mockito.when(sinks.openPreparedJoin(config, table, table.writeKey())).thenReturn(target);
            }
            var pending = requestStore.request(challenge, destination.contract(), "allocation", expires);
            signer.update(pending);
            var onBlockedRead = new AtomicReference<Runnable>();
            java.util.function.Supplier<JoinReplicaPreparation.Authorized> submitted = () ->
                    JoinReplicaPreparation.submitted(f.domain, settings, "join", plan, inputs, destination,
                            issuer.getPublic(), (replica, chain) -> {
                                assertThat(replica).isEqualTo(id);
                                assertThat(chain).isEqualTo(run.miningChainId());
                                onBlockedRead.getAndSet(null).run();
                            }, () -> {
                                if (!revoked.get()) return;
                                if (scenario == JoinScenario.CLAIM_ROLLBACK) throw ThreeLayerStorePort.refused();
                                if (scenario == JoinScenario.STORE_ROLLBACK || scenario == JoinScenario.SUCCESS_ROLLBACK)
                                    throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "MongoTimeoutException"), null);
                                if (scenario == JoinScenario.UNAUTHORIZED_ROLLBACK)
                                    throw new TapstateException(IoError.STORE_UNAUTHORIZED, Map.of(), null);
                                if (scenario == JoinScenario.AUTH_ROLLBACK)
                                    throw new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED,
                                            Map.of("pipeline", run.scope().pipelineId()), null);
                            }).orElseThrow();
            assertThatThrownBy(submitted::get).isInstanceOf(TapstateException.class);
            var signature = signer.sign();
            requestStore.submit(destination.contract(), signature);
            var admission = submitted.get();
            var prepared = admission.prepared();
            var results = prepared.results();
            assertThat(results.pendingRequest().orElseThrow()).isEqualTo(pending);
            assertThat(results.challenge()).isEqualTo(challenge);
            var receipt = new io.tapstate.adapters.mongostore.JoinTargetAllocation.Receipt("allocation", expires, signature);
            var cleanup = new ArrayList<Runnable>();
            var privateState = org.mockito.Mockito.spy(new io.tapstate.runtime.engine.join.MapJoinStores());
            var load = admission.open(sinks, cleanup::add, privateState);
            assertThat(results.pendingRequest()).isEmpty();
            assertThatThrownBy(() -> preparing.open(challenge, receipt, destination, sinks, cleanup::add, privateState))
                    .isInstanceOf(TapstateException.class);
            Mockito.verify(sinks).openPreparedJoin(config, table, table.writeKey());
            long scan = load.beginScan();
            if (scenario == JoinScenario.MISSING_CHANGE || scenario == JoinScenario.MISSING_DIMENSION
                    || scenario == JoinScenario.MISSING_RECORD || scenario == JoinScenario.WRONG_EPOCH) {
                boolean dimension = scenario != JoinScenario.MISSING_CHANGE;
                String stream = dimension ? "t2" : "t1";
                var missing = new MongoJoinResultStore.Event(stream, scenario == JoinScenario.WRONG_EPOCH ? 2 : 1, 0);
                var distinct = new SrsConsumerRun(run.scope(), "other-fact-chain", run.sourceId(), run.membershipRevision(),
                        run.ownerNodeId(), run.ownerBootId(), run.claimGeneration(), run.executionGeneration(), run.topologyRevision());
                var factSource = new PipelineCaptureBindings.LoggedSource(distinct, 1, Map.of("t1", -1L));
                var separate = Map.of("o", new JoinReplicaPreparation.Input(factSource, source, "t1", "t1"),
                        "c", prepared.inputs().get("c"));
                try (load) {
                    results.finishScan(scan);
                    var ring = SrsRingbuffer.ringName(f.chain(), stream);
                    if (scenario != JoinScenario.MISSING_RECORD) f.stores.log().store(ring, 0, dimension
                            ? new SrsLogRecord("change", Op.DELETE, 1L, null, null, 0, f.capture, 1)
                            : new SrsLogRecord("change", Op.UPDATE, 1L, Map.of("id", 41L), null, 0, f.capture, 1));
                    var beforeProjection = results.checkpoint();
                    var projected = (dimension
                            ? Envelope.update(1L, stream, Map.of("id", 7L),
                                    Map.of("id", 7L, "nested.clock", java.time.OffsetTime.parse("07:45:12+05:45")), null)
                            : Envelope.update(1L, stream, Map.of("id", 41L), Map.of("id", 41L, "code", 7L), null))
                            .withOrder(new SourceOrder(missing.epoch(), missing.sequence()));
                    var live = new JoinReplicaPreparation(prepared.matches(), results, prepared.anchors(),
                            prepared.pipeline(), dimension ? separate : prepared.inputs(), prepared.stores(), prepared.controls());
                    var changes = new JoinReplicaChanges(live, load, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    assertThatThrownBy(() -> changes.accept(projected)).isInstanceOfSatisfying(TapstateException.class,
                            failure -> {
                                assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE);
                                assertThat(failure.args()).containsOnly(Map.entry("chain", f.chain()));
                            });
                    assertThat(results.openEvent()).isEmpty();
                    assertThat(results.checkpoint()).isEqualTo(beforeProjection);
                    assertThat(results.pending()).isEmpty();
                    assertThat(calls).isEmpty();
                    assertThat(results.beginEvent(missing, -1)).isTrue();
                }
                var checkpoint = results.checkpoint();
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                if (dimension) {
                    var saved = takeover.prepared();
                    takeover = new JoinReplicaPreparation.Authorized(new JoinReplicaPreparation(saved.matches(), saved.results(),
                            saved.anchors(), saved.pipeline(), separate, saved.stores(), saved.controls()), takeover.proof(), takeover.target());
                }
                verifyTerminal(f, plan, takeover, sinks, privateState,
                        Envelope.read(1L, "t1", Map.of("id", 41L, "code", 7L), null)
                                .withOrder(SourceOrder.snapshotRow(1)), scenario);
                var saved = takeover.prepared().results();
                assertThat(saved.checkpoint()).isEqualTo(checkpoint);
                assertThat(saved.openEvent()).contains(missing);
                assertThat(saved.pending()).isEmpty();
                assertThat(totals).isEmpty();
                assertPinned.run();
                return;
            }
            if (keyedLimit || scenario == JoinScenario.OVERSIZED_CHANGE || scenario == JoinScenario.OVERSIZED_UPDATE) {
                boolean update = keyedLimit || scenario == JoinScenario.OVERSIZED_UPDATE;
                var sourceBefore = update ? Map.<String, Object>of("id", 41L, "code", 7L) : null;
                if (update) privateState.putFact("41", sourceBefore);
                var fields = new LinkedHashMap<String, Object>(Map.of("id", 41L, "code", 7L));
                if (keyedLimit) {
                    fields.put("amount", 7L);
                    fields.put("pad", "");
                    fields.put("pad", "x".repeat(1_048_576 - 70 - JoinStateEncoding.encodeRow(fields).length));
                } else fields.put("data", Collections.nCopies(20_000, 25));
                var largeEvent = TapInsertRecordEvent.create().table("t1").after(fields);
                var row = TapEventCodec.decodeChange(largeEvent, new TapCodecsRegistry(), Map.of()).after();
                var ringName = SrsRingbuffer.ringName(f.chain(), "t1");
                var member = member(f.stores.log());
                Envelope replay;
                try (load) {
                    results.finishScan(scan);
                    var ring = new SrsRingbuffer(member.getRingbuffer(ringName));
                    long position = ring.append(new io.tapstate.runtime.srs.SrsItem(null, update ? Op.UPDATE : Op.INSERT, 1L,
                            sourceBefore, row, 0, f.capture, 1));
                    var hot = ring.readOne(position).after();
                    var cold = f.stores.log().load(ringName, position).orElseThrow().after();
                    if (keyedLimit) assertThat(JoinStateEncoding.encodeRow(cold).length).isBetween(1_048_480, 1_048_520);
                    else assertThat(JoinStateEncoding.encodeRow(cold).length).isGreaterThan(1_048_576);
                    replay = (update ? Envelope.update(1L, "t1", sourceBefore, cold, null)
                            : Envelope.insert(1L, "t1", cold, null)).withOrder(new SourceOrder(1, position));
                    var changes = new JoinReplicaChanges(prepared, load, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    var checkpoint = results.checkpoint();
                    for (var image : List.of(hot, cold)) {
                        var event = (update ? Envelope.update(1L, "t1", sourceBefore, image, null)
                                : Envelope.insert(1L, "t1", image, null)).withOrder(new SourceOrder(1, position));
                        assertThatThrownBy(() -> changes.accept(event)).isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_TOO_LARGE));
                        assertThat(results.checkpoint()).isEqualTo(checkpoint);
                        assertThat(results.pending()).isEmpty();
                        assertPinned.run();
                        assertThat(totals).isEmpty();
                    }
                } finally {
                    member.shutdown();
                }
                assertThat(results.openEvent()).isEmpty();
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                verifyTerminal(f, plan, takeover, sinks, privateState, replay, scenario);
                var saved = takeover.prepared().results();
                assertThat(saved.openEvent()).isEmpty();
                assertThat(saved.pending()).isEmpty();
                assertThat(totals).isEmpty();
                assertPinned.run();
                signAndSubmit(open.get().orElseThrow().results(), MongoJoinResultStore.retirementContract("out"),
                        expires, issuer, signer);
                return;
            }
            if (scenario == JoinScenario.OFFSET_CHANGE) {
                try (load) {
                    results.finishScan(scan);
                    var time = java.time.OffsetTime.parse("07:45:12.123456789+05:45");
                    var beforeRow = Map.<String, Object>of("id", 41L);
                    var afterRow = factImage(new TapCodecsRegistry(), Map.of("id", 41L, "code", time, "amount", 17L));
                    var ring = SrsRingbuffer.ringName(f.chain(), "t1");
                    var log = f.stores.log();
                    log.store(ring, 0, new SrsLogRecord("change", Op.UPDATE, 1L, beforeRow, afterRow, 0, f.capture, 1));
                    var held = log.load(ring, 0).orElseThrow();
                    var event = Envelope.update(1L, "t1", held.before(), held.after(), null).withOrder(new SourceOrder(1, 0));
                    var changes = new JoinReplicaChanges(prepared, load, privateState, "o", List.of("id"),
                            row -> row.get("id").toString(), () -> {});
                    for (int attempt = 0; attempt < 2; attempt++) {
                        assertThatThrownBy(() -> changes.accept(event)).isInstanceOfSatisfying(TapstateException.class,
                                failure -> {
                                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_INVALID);
                                    assertThat(failure.args()).containsEntry("field", "join-association-key");
                                });
                    }
                    assertPinned.run();
                    assertThat(results.pending()).isEmpty();
                    assertThat(totals).isEmpty();
                }
                var event = results.openEvent();
                var retiring = open.get().orElseThrow().results();
                org.junit.jupiter.api.Assertions.assertAll(
                        () -> assertThat(event).isEmpty(),
                        () -> signAndSubmit(retiring, MongoJoinResultStore.retirementContract("out"), expires, issuer, signer));
                return;
            }
            if (rescanUpdate) {
                var row = Map.<String, Object>of("id", 41L, "code", 7L, "amount", 11L);
                boolean moved = scenario == JoinScenario.MOVE_SUCCESSOR;
                var prior = Map.<String, Object>of("id", moved ? 42L : 41L, "code", 7L, "amount", 10L);
                var ring = SrsRingbuffer.ringName(f.chain(), "t1");
                var records = new ArrayList<SrsLogRecord>();
                boolean inserted = scenario == JoinScenario.INSERT_SUCCESSOR;
                var other = Map.<String, Object>of("id", 42L, "code", 7L, "amount", 11L);
                if (reusedOwner) records.add(new SrsLogRecord("first", Op.INSERT, 0L, null, prior, 0, f.capture, 1));
                records.add(inserted ? new SrsLogRecord("insert", Op.INSERT, 1L, null, row, 0, f.capture, 1)
                        : new SrsLogRecord("update", Op.UPDATE, 1L, prior, row, 0, f.capture, 1));
                records.add(new SrsLogRecord("delete", Op.DELETE, 2L, row, null, 0, f.capture, 1));
                if (scenario == JoinScenario.UPDATE_GAP)
                    records.add(new SrsLogRecord("gap", Op.UPDATE, 3L, Map.of("id", 42L), null, 0, f.capture, 1));
                if (reusedOwner) {
                    records.add(new SrsLogRecord("owner", Op.INSERT, 3L, null, other, 0, f.capture, 1));
                    records.add(new SrsLogRecord("release", Op.DELETE, 4L, other, null, 0, f.capture, 1));
                }
                if (scenario != JoinScenario.UPDATE_END)
                    records.add(new SrsLogRecord("next", Op.INSERT, 5L, null, row, 0, f.capture, 1));
                f.stores.log().storeAll(ring, 0, records);
                try (load) {
                    long nextScan = load.beginScan();
                    assertThat(nextScan).isEqualTo(2);
                    assertThat(load.fact("41", row)).isTrue();
                    results.finishScan(nextScan);
                    var changes = new JoinReplicaChanges(prepared, load, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    if (reusedOwner) {
                        for (int i = 0; i < records.size(); i++) {
                            var entry = records.get(i);
                            var change = switch (entry.op()) {
                                case INSERT -> Envelope.insert(entry.ts(), "t1", entry.after(), null);
                                case UPDATE -> Envelope.update(entry.ts(), "t1", entry.before(), entry.after(), null);
                                case DELETE -> Envelope.delete(entry.ts(), "t1", entry.before(), null);
                                default -> throw new AssertionError();
                            };
                            changes.accept(change.withOrder(new SourceOrder(1, i)));
                            if (i == 1) {
                                var coverage = results.origins("41").orElseThrow();
                                assertThat(coverage.origin()).isEqualTo(new MongoJoinResultStore.Event("t1", 1, 0));
                                assertThat(coverage.retryOrigin()).isEqualTo(new MongoJoinResultStore.Event("t1", 1, 1));
                            }
                            if (i == 3) {
                                assertThat(privateState.fact("41")).isNull();
                                assertThat(privateState.fact("42")).containsEntry("amount", 11L);
                            }
                            assertThat(results.openEvent()).isEmpty();
                        }
                        assertThat(privateState.fact("42")).isNull();
                        assertThat(privateState.fact("41")).containsEntry("amount", 11L);
                        assertThat(results.origins("41").orElseThrow().retryOrigin()).isNull();
                        assertThat(targetRows).containsExactly(Map.of("code", 11L));
                        assertThat(results.pending()).isEmpty();
                        return;
                    }
                    var start = inserted ? Envelope.insert(1L, "t1", row, null) : Envelope.update(1L, "t1", prior, row, null);
                    changes.accept(start.withOrder(new SourceOrder(1, 0)));
                    assertThat(targetRows).containsExactly(Map.of("code", 11L));
                    var event = Envelope.delete(2L, "t1", row, null).withOrder(new SourceOrder(1, 1));
                    var saved = results.checkpoint();
                    if (scenario == JoinScenario.UPDATE_GAP) {
                        assertThatThrownBy(() -> changes.accept(event)).isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
                        assertThat(results.checkpoint()).isEqualTo(saved);
                    } else changes.accept(event);
                    if (inserted || moved || scenario == JoinScenario.UPDATE_END) {
                        assertThat(targetRows).isEmpty();
                        assertThat(privateState.fact("41")).isNull();
                    } else {
                        assertThat(targetRows).containsExactly(Map.of("code", 11L));
                        assertThat(privateState.fact("41")).containsEntry("amount", 11L);
                        if (scenario == JoinScenario.UPDATE_SUCCESSOR)
                            assertThat(results.origin("41")).contains(new MongoJoinResultStore.Event("t1", 1, 2));
                    }
                    assertThat(results.pending()).isEmpty();
                    assertThat(results.openEvent()).isEmpty();
                }
                return;
            }
            boolean largeSuccessor = scenario == JoinScenario.LARGE_SUCCESSOR;
            if (largeSuccessor || scenario == JoinScenario.MISSING_END || scenario == JoinScenario.MISSING_START) {
                var row = new LinkedHashMap<String, Object>(Map.of("id", 41L, "code", 7L));
                if (largeSuccessor) {
                    row.put("pad", "");
                    row.put("pad", "x".repeat(1_048_576 - 70 - JoinStateEncoding.encodeRow(row).length));
                }
                var ring = SrsRingbuffer.ringName(f.chain(), "t1");
                int position = scenario == JoinScenario.MISSING_END ? 128 : 129;
                var log = new ArrayList<SrsLogRecord>();
                log.add(new SrsLogRecord("delete", Op.DELETE, 1L, row, null, 0, f.capture, 1));
                while (log.size() < position) log.add(new SrsLogRecord("insert", Op.INSERT, 1L, null,
                        Map.of("id", 101L + log.size()), 0, f.capture, 1));
                log.add(largeSuccessor ? new SrsLogRecord("next", Op.INSERT, 1L, null, row, 0, f.capture, 1)
                        : new SrsLogRecord("update", Op.UPDATE, 1L, Map.of("id", 43L), null, 0, f.capture, 1));
                f.stores.log().storeAll(ring, 0, log);
                try (load) {
                    long nextScan = load.beginScan();
                    assertThat(nextScan).isEqualTo(2);
                    assertThat(load.fact("41", row)).isTrue();
                    results.finishScan(nextScan);
                    assertThat(results.origin("41")).isEmpty();
                    totals.clear();
                    var changes = new JoinReplicaChanges(prepared, load, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    var event = Envelope.delete(1L, "t1", row, null).withOrder(new SourceOrder(1, 0));
                    var checkpoint = results.checkpoint();
                    for (int pass = 0; pass < 2; pass++) {
                        assertThatThrownBy(() -> changes.accept(event)).isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(largeSuccessor
                                        ? IoError.DOCUMENT_TOO_LARGE : IoError.SRS_CONSUMER_UNAVAILABLE));
                    }
                    assertThat(results.checkpoint()).isEqualTo(checkpoint);
                    assertThat(totals).isEmpty();
                    assertThat(results.pending()).isEmpty();
                    org.junit.jupiter.api.Assertions.assertAll(
                            () -> assertThat(results.openEvent()).isEmpty(),
                            () -> signAndSubmit(open.get().orElseThrow().results(), MongoJoinResultStore.retirementContract("out"),
                                    expires, issuer, signer));
                }
                return;
            }
            if (computed || duplicatedProjection) {
                var row = factImage(new TapCodecsRegistry(), Map.of("id", 41L, "code", 7L, "amount",
                        computed ? BigDecimal.TEN.pow(34) : Collections.nCopies(10_000, 25)));
                var ring = SrsRingbuffer.ringName(f.chain(), "t1");
                f.stores.log().store(ring, 0, new SrsLogRecord("change", Op.INSERT, 1L, null, row, 0, f.capture, 1));
                var cold = f.stores.log().load(ring, 0).orElseThrow().after();
                assertThat(JoinStateEncoding.encodeRow(cold).length).isLessThan(1_048_576);
                var event = Envelope.insert(1L, "t1", cold, null).withOrder(new SourceOrder(1, 0));
                try (load) {
                    results.finishScan(scan);
                    var changes = new JoinReplicaChanges(prepared, load, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    assertThatThrownBy(() -> changes.accept(event)).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code().code()).isEqualTo(computed
                                    ? RowValueError.DECIMAL_NOT_EXACT.code() : IoError.DOCUMENT_TOO_LARGE.code()));
                    assertThat(results.checkpoint().prefix()).isZero();
                    assertThat(results.pending()).isEmpty();
                    assertThat(targetRows).isEmpty();
                    assertThat(calls).isEmpty();
                }
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                verifyTerminal(f, plan, takeover, sinks, privateState, event, scenario);
                var saved = takeover.prepared().results();
                assertThat(saved.checkpoint().prefix()).isZero();
                assertThat(saved.pending()).isEmpty();
                assertThat(targetRows).isEmpty();
                assertThat(calls).isEmpty();
                org.junit.jupiter.api.Assertions.assertAll(
                        () -> assertThat(saved.checkpoint().fact()).isNull(),
                        () -> assertThat(saved.openEvent()).isEmpty(),
                        () -> signAndSubmit(open.get().orElseThrow().results(), MongoJoinResultStore.retirementContract("out"),
                                expires, issuer, signer));
                return;
            }
            if (scenario == JoinScenario.HOT_DECIMAL || hotKey) {
                var decimal = new BigDecimal(BigInteger.TEN.pow(55), 6177);
                var row = Map.<String, Object>of("id", 41L, "code", 7L, "amount", decimal);
                var ringName = SrsRingbuffer.ringName(f.chain(), "t1");
                var member = member(f.stores.log());
                try (load) {
                    var priorRow = Map.<String, Object>of("id", 41L, "code", 7L, "amount", BigDecimal.ONE);
                    if (hotUpdate) assertThat(load.fact("41", priorRow)).isTrue();
                    results.finishScan(scan);
                    var ring = new SrsRingbuffer(member.getRingbuffer(ringName));
                    long position = ring.append(new io.tapstate.runtime.srs.SrsItem(null, hotUpdate ? Op.UPDATE : Op.INSERT,
                            1L, hotUpdate ? priorRow : null, row, 0, f.capture, 1));
                    var hot = ring.readOne(position).after();
                    assertThat(hot.get("amount")).isEqualTo(decimal);
                    assertThat(f.stores.log().load(ringName, position).orElseThrow().after().get("amount"))
                            .isEqualTo(decimal.setScale(6155));
                    var changes = new JoinReplicaChanges(prepared, load, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    Mockito.doThrow(new IllegalStateException("interrupted")).doCallRealMethod()
                            .when(privateState).putFact(Mockito.eq("41"), Mockito.anyMap());
                    var event = (hotUpdate ? Envelope.update(1L, "t1", priorRow, hot, null)
                            : Envelope.insert(1L, "t1", hot, null)).withOrder(new SourceOrder(1, position));
                    assertThatThrownBy(() -> changes.accept(event)).hasMessage("interrupted");
                    assertThat(results.checkpoint().fact()).isEqualTo("41");
                    assertThat(results.recoveryInput("41")).isEqualTo(JoinStateEncoding.encodeRow(hot));
                } finally {
                    member.shutdown();
                }
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                try (var resumed = takeover.open(sinks, cleanup::add, privateState)) {
                    var changes = new JoinReplicaChanges(takeover.prepared(), resumed, privateState, "o", List.of("id"),
                            image -> image.get("id").toString(), () -> {});
                    var retained = changes.interrupted().orElseThrow();
                    resumed.beginScan();
                    changes.accept(retained);
                    assertThat(takeover.prepared().results().openEvent()).isEmpty();
                    if (hotKey) {
                        assertThat(targetRows).containsExactly(Map.of("code", decimal));
                        assertThat(privateState.fact("41").get("amount")).isEqualTo(decimal);
                        var later = Envelope.update(2L, "t1", row, retained.after(), null)
                                .withOrder(new SourceOrder(1, 1))
                                .withRowDelta(new io.tapstate.core.event.RowDelta("id", List.of("code", "amount"), List.of(), true));
                        assertThatThrownBy(() -> changes.accept(later))
                                .isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                        assertThat(targetRows).containsExactly(Map.of("code", decimal));
                    } else {
                        assertThat(privateState.fact("41").get("amount")).isEqualTo(decimal.setScale(6155));
                    }
                }
                return;
            }
            if (scenario == JoinScenario.CURRENT_NUMBER) {
                var registry = new TapCodecsRegistry();
                registry.registerToTapValue(WrappedDouble.class,
                        (value, type) -> new ConnectorNumber(((WrappedDouble) value).value()));
                var captured = factImage(registry, Map.of("id", 41L, "code", 7L, "amount", new WrappedDouble(0.1d)));
                var ring = SrsRingbuffer.ringName(f.chain(), "t1");
                var log = f.stores.log();
                log.storeAll(ring, 0, List.of(new SrsLogRecord("source", Op.INSERT, 1L, null, captured, 0, f.capture, 1)));
                try (load) {
                    assertThat(load.fact("41", captured)).isTrue();
                    assertThat(targetRows).containsExactly(Map.of("code", 0.1d));
                }
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                try (var resumed = submitted.get().open(sinks, cleanup::add, privateState)) {
                    resumed.beginScan();
                    calls.clear();
                    assertThat(resumed.fact("41", log.load(ring, 0).orElseThrow().after())).isTrue();
                    assertThat(calls).containsExactly("lookup");
                    assertThat(targetRows).containsExactly(Map.of("code", 0.1d));
                    assertThat(resumed.fact("41", null)).isTrue();
                    assertThat(targetRows).isEmpty();
                }
                return;
            }
            if (alias) {
                boolean reverse = scenario.name().endsWith("_REVERSE");
                boolean replace = scenario == JoinScenario.ALIAS_KEY || scenario == JoinScenario.ALIAS_KEY_REVERSE;
                boolean confirmed = scenario.name().endsWith("_CONFIRMED");
                boolean exclusive = confirmed || scenario.name().endsWith("_LOST");
                var codecs = new TapCodecsRegistry();
                var image = amountReader(codecs);
                var number = image.apply(TapNumberValue.ofNumber(7L));
                var text = image.apply("exact:7");
                var row = Map.<String, Object>of("code", "exact:7");
                java.util.function.Consumer<Throwable> conflictCheck = error -> {
                    assertThat(error).as("rows %s calls %s", targetRows, calls)
                            .isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                    assertThat(calls).containsExactly("lookup");
                    assertThat(targetRows).containsExactly(row);
                    assertPinned.run();
                };
                try (load) {
                    if (exclusive) {
                        // The target committed the text row, with or without a durable receipt.
                        var payload = JoinStateEncoding.encodeRow(row);
                        var group = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
                        results.beginFact("42", JoinStateEncoding.encodeRow(text));
                        var change = new MongoJoinResultStore.Change(
                                "42", countedAlias ? group + ":" + group : group, payload, 1, !countedAlias);
                        results.stage(change);
                        var intent = results.dispatch(change);
                        targetRows.add(row);
                        if (confirmed) results.committed(intent.operation());
                    } else {
                        assertThat(load.fact("41", reverse ? text : number)).isTrue();
                        assertThat(targetRows).containsExactly(row);
                        calls.clear();
                        var prefix = results.checkpoint().prefix();
                        conflictCheck.accept(catchThrowable(() -> load.fact(replace ? "41" : "42", reverse ? number : text)));
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                    }
                }
                boolean changedImage = scenario == JoinScenario.ALIAS_KEY_IMAGE || scenario == JoinScenario.ALIAS_COUNT_IMAGE;
                if (changedImage) {
                    var other = image.apply(TapNumberValue.ofNumber(8L));
                    var wrong = JoinStateEncoding.encodeRow(Map.of("code", other.get("amount")));
                    var owner = new Document("fact", "41").append("active", true);
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(owner,
                            new Document("$set", new Document("row", new Binary(wrong)))).getModifiedCount()).isOne();
                }
                var retained = results.pending().orElseThrow();
                if (scenario == JoinScenario.ALIAS_KEY_FOREIGN) {
                    var owners = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                    var current = owners.findOneAndDelete(new Document("fact", "41").append("active", true));
                    current.get("_id", Document.class).put("value", retained.identity());
                    current.put("value", retained.identity());
                    current.put("row", new Binary(retained.row()));
                    owners.insertOne(current);
                }
                var checkpoint = results.checkpoint();
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                try (var resumed = takeover.open(sinks, cleanup::add, privateState)) {
                    calls.clear();
                    var saved = takeover.prepared().results();
                    if (exclusive) {
                        resumed.beginScan();
                        assertThat(calls).containsOnly("lookup");
                        assertThat(saved.pending()).isEmpty();
                        assertThat(targetRows).containsExactly(row);
                        assertThat(resumed.fact("42", null)).isTrue();
                        assertThat(targetRows).isEmpty();
                    } else {
                        var error = catchThrowable(resumed::beginScan);
                        if (changedImage || scenario == JoinScenario.ALIAS_KEY_FOREIGN) {
                            assertThat(saved.pending()).as("calls %s", calls).contains(retained);
                            assertThat(error).as("calls %s pending %s", calls, saved.pending().isPresent())
                                    .isInstanceOfSatisfying(TapstateException.class, failure -> assertUnreadableResult(failure, run));
                            assertThat(calls).containsExactly("lookup");
                            assertThat(targetRows).containsExactly(row);
                            assertPinned.run();
                        } else conflictCheck.accept(error);
                        assertThat(saved.pending()).contains(retained);
                        assertThat(saved.checkpoint()).isEqualTo(checkpoint);
                    }
                }
                return;
            }
            if (badWithdrawal || badCounted) {
                try (load) {
                    boolean badTotal = scenario == JoinScenario.BAD_TOTAL;
                    long second = badTotal ? 7L : 8L;
                    assertThat(load.fact("41", Map.of("code", 7L, "amount", 7L))).isTrue();
                    assertThat(load.fact("42", Map.of("code", 7L, "amount", second))).isTrue();
                    assertThat(targetRows).containsExactly(Map.of("code", 7L), Map.of("code", second));
                    calls.clear();
                    boolean resume = !badOwner && !missingActive && !interruptedDelete && scenario != JoinScenario.BAD_WITHDRAWAL
                            && scenario != JoinScenario.LIVE_PRIOR;
                    var replacement = attemptDamage == AttemptDamage.POSITIVE ? Map.<String, Object>of("code", 7L, "amount", 7L)
                            : scenario == JoinScenario.REPLACED_COUNT || scenario == JoinScenario.KEYED_REPLACED_COUNT
                            ? Map.<String, Object>of("code", 7L, "amount", 9L) : null;
                    if (attemptDamage == AttemptDamage.POSITIVE) {
                        results.beginFact("41", JoinStateEncoding.encodeRow(replacement));
                        var prior = results.stale().orElseThrow();
                        var change = new MongoJoinResultStore.Change(
                                "41", prior.identity(), prior.row(), 1L, prior.keyed());
                        results.stage(change);
                        results.dispatch(change);
                    } else if (resume) {
                        results.beginFact("41", replacement == null ? new byte[0]
                                : JoinStateEncoding.encodeRow(replacement));
                        if (replacement != null) {
                            var bytes = JoinStateEncoding.encodeRow(Map.of("code", 9L));
                            var resultId = HexFormat.of().formatHex(
                                    MessageDigest.getInstance("SHA-256").digest(bytes));
                            var change = new MongoJoinResultStore.Change(
                                    "41", badWithdrawal ? resultId : resultId + ":" + resultId, bytes, 1, badWithdrawal);
                            results.stage(change);
                            var effect = results.dispatch(change);
                            targetRows.add(Map.of("code", 9L));
                            results.committed(effect.operation());
                            results.settle(effect.operation());
                        }
                        var withdrawal = results.dispatch(results.stale().orElseThrow());
                        assertThat(withdrawal.desired()).isEqualTo(badTotal ? 1L : 0L);
                    }
                    if (interruptedDelete) results.beginFact("41", new byte[0]);
                    boolean conflictingAttempt = scenario == JoinScenario.KEYED_ATTEMPT || scenario == JoinScenario.COUNTED_ATTEMPT;
                    var pendingOperation = results.pending();
                    var selector = resume && !conflictingAttempt ? new Document("_id", pendingOperation.orElseThrow().operation())
                            : new Document("fact", "41").append("active", true);
                    var collection = (resume && !conflictingAttempt ? SystemCollections.CACHE_JOIN_REPLAY : SystemCollections.CACHE_JOIN_RESULTS).on(f.database);
                    Object wrong = scenario == JoinScenario.BAD_FROZEN
                            ? new ConvertedValue(7.0d, null, "Float32", null, null) : 8L;
                    var damage = switch (scenario) {
                        case KEYED_ATTEMPT, COUNTED_ATTEMPT -> {
                            var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database).find(new Document("fact", "41")).first();
                            assertThat(progress.getString("attempt")).isNotBlank();
                            var attempt = progress.getString("attempt");
                            yield new Document("attempt", switch (attemptDamage) {
                                case NUMBER -> 1;
                                case ARRAY, PROGRESS -> List.of(attempt);
                                case TRUNCATED, TRUNCATED_PROGRESS -> "x";
                                case MISSING -> "";
                                case null, default -> attempt;
                            });
                        }
                        case BAD_OWNER, WITHDRAW_OWNER -> new Document("fact", "42");
                        case DELETED_COUNT, REPLACED_COUNT -> new Document("count", 2L).append("desired", 2L);
                        case KEYED_REPLACED_COUNT -> new Document("count", 1L).append("desired", 1L);
                        case MISSING_ACTIVE -> new Document("active", 1);
                        case FALSE_ACTIVE -> new Document("active", false);
                        case BAD_TOTAL -> new Document("desired", 0L);
                        default -> new Document("row", new Binary(
                                JoinStateEncoding.encodeRow(Map.of("code", wrong))));
                    };
                    if (attemptDamage != null && attemptDamage.progress()) {
                        collection = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
                        selector = new Document("fact", "41");
                    }
                    var prefix = results.checkpoint().prefix();
                    var update = new Document(missingActive || attemptDamage == AttemptDamage.MISSING ? "$unset" : "$set", damage);
                    assertThat(collection.updateOne(selector, update).getModifiedCount()).isOne();
                    if (missingActive || interruptedDelete)
                        selector = new Document("_id.fact", "41").append("_id.value", new Document("$exists", true));
                    if (badOwner) selector = new Document("_id.fact", "41").append("active", true);
                    var retained = collection.find(selector).first();
                    assertThat(retained).isNotNull();
                    var beforeRows = List.copyOf(targetRows);
                    var error = catchThrowable(() -> {
                        if (interruptedDelete) load.beginScan();
                        else if (resume) load.resume("41", replacement);
                        else if (scenario == JoinScenario.BAD_OWNER || scenario == JoinScenario.LIVE_PRIOR)
                            load.fact("41", Map.of("code", 7L, "amount", 7L));
                        else load.fact("41", null);
                    });
                    assertThat(calls).as("rows %s", targetRows).isEmpty();
                    assertThat(targetRows).containsExactlyElementsOf(beforeRows);
                    assertThat(error)
                            .isInstanceOfSatisfying(TapstateException.class, failure -> assertUnreadableResult(failure, run));
                    assertThat(collection.find(selector).first()).isEqualTo(retained);
                    if (attemptDamage != null && attemptDamage.progress()) {
                        assertThat(retained.getLong("prefix")).isEqualTo(prefix);
                        assertThat(retained.getString("pending")).isEqualTo(pendingOperation.orElseThrow().operation());
                    } else {
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                        if (conflictingAttempt) assertThat(results.pending()).isEqualTo(pendingOperation);
                    }
                    assertPinned.run();
                }
                return;
            }
            if (association) {
                try (load) {
                    var original = wideMatch ? Map.of("items", List.of(Map.of("qty", min.toBigIntegerExact()))) : left.get("code");
                    var fact = factImage(new TapCodecsRegistry(), Map.of("id", 41L, "code", original));
                    assertThat(ConvertedValue.unwrap(fact.get("code")))
                            .isEqualTo(Map.of("items", List.of(Map.of("qty", wideMatch ? min.toBigIntegerExact() : 25L))));
                    assertThat(load.fact("41", fact)).isTrue();
                    assertThat(totals).containsExactly(1L);
                    if (wideMatch) {
                        left.put("code", Map.of("items", List.of(Map.of("qty", min))));
                        right.put("code", Map.of("items", List.of(Map.of("qty", min.add(BigDecimal.ONE)))));
                    }
                    assertThat(delivered).containsExactly(left.get("code"));
                    var visited = new ArrayList<String>();
                    assertThat(prepared.matches().affected(Set.of("c"), left, null, privateState,
                            (keyName, row) -> visited.add(keyName))).isTrue();
                    assertThat(visited).containsExactly("41");
                    visited.clear();
                    assertThat(prepared.matches().affected(Set.of("c"), right, null, privateState,
                            (keyName, row) -> visited.add(keyName))).isTrue();
                    assertThat(visited).isEmpty();
                }
                return;
            }
            if (scenario == JoinScenario.KEYED_DELIVERY) {
                try (load) {
                    var stamp = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
                    var offset = stamp.toOffsetDateTime().withOffsetSameInstant(java.time.ZoneOffset.UTC);
                    var codecs = new TapCodecsRegistry();
                    for (Object value : List.of(25, 25L, 25, stamp, offset, stamp,
                            Map.of("qty", List.of(25)), Map.of("qty", List.of(25L)))) {
                        var image = factImage(codecs, Map.of("code", 7L, "amount", value));
                        var prior = List.copyOf(targetRows);
                        withdrawals.clear();
                        calls.clear();
                        assertThat(load.fact("41", image)).isTrue();
                        assertThat(withdrawals).isEqualTo(prior);
                        assertThat(targetRows).containsExactly(Map.of("code", 7L, "amount", value));
                        assertThat(calls).containsExactly("lookup", "begin", "commit", "lookup");
                        calls.clear();
                        assertThat(load.fact("41", image)).isTrue();
                        assertThat(calls).containsExactly("lookup");
                    }
                    var last = List.copyOf(targetRows);
                    withdrawals.clear();
                    assertThat(load.fact("41", null)).isTrue();
                    assertThat(withdrawals).isEqualTo(last);
                    assertThat(targetRows).isEmpty();
                }
                return;
            }
            if (keyed) {
                var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
                var other = first.toOffsetDateTime().withOffsetSameInstant(java.time.ZoneOffset.UTC);
                var codecs = new TapCodecsRegistry();
                var legacy = new TapRawValue(first.toInstant());
                legacy.setTapType(new TapRaw());
                for (Object stamp : List.of(legacy, first, other)) {
                    var image = factImage(codecs, Map.of("stamp", stamp, "code", 7));
                    assertThat(load.fact("41", image)).isTrue();
                }
                assertThat(totals).as("the existing instant must remain on the target").containsExactly(1L, 1L, 1L);
                var later = TapInsertRecordEvent.create().table("t1")
                        .after(Map.of("stamp", first.withLaterOffsetAtOverlap(), "code", 7));
                assertThat(load.fact("41", TapEventCodec.decodeChange(
                        later, codecs, Map.of()).after())).isTrue();
                assertThat(totals).as("a distinct instant must retract the earlier one").containsExactly(1L, 1L, 1L, 1L, 0L);
                load.close();
                return;
            }
            if (localClock) {
                try (load) {
                    var wall = java.time.LocalDateTime.parse("2026-11-01T01:30:00.123456789");
                    var zoned = wall.atZone(java.time.ZoneId.of("America/New_York"));
                    var offset = zoned.toOffsetDateTime().withOffsetSameInstant(java.time.ZoneOffset.of("+05:45"));
                    for (Object clock : List.of(wall.toLocalTime(), wall.toLocalDate(), wall,
                            offset.toOffsetTime(), zoned, offset)) {
                        var typed = new TapRawValue(clock);
                        typed.setTapType(new TapRaw());
                        var plain = new TapRawValue(clock);
                        var boxed = new TapRawValue(plain);
                        for (boolean inContainer : List.of(false, true)) {
                            var values = List.of(clock, typed, plain, boxed);
                            Function<Object, Object> shape = value ->
                                    inContainer ? Map.of("i/d~", List.of(value)) : value;
                            Map<String, Object> item = Map.of("code", shape.apply(clock));
                            for (int i = 0; i < values.size(); i++) {
                                var image = factImage(new TapCodecsRegistry(),
                                        Map.of("id", 41L + i, "code", 7L, "amount", shape.apply(values.get(i))));
                                assertThat(load.fact(Integer.toString(41 + i), image)).isTrue();
                                assertThat(targetRows).containsExactlyElementsOf(Collections.nCopies(i + 1, item));
                            }
                            int remaining = values.size();
                            for (String owner : List.of("42", "41", "44", "43")) {
                                assertThat(load.fact(owner, null)).isTrue();
                                assertThat(targetRows).containsExactlyElementsOf(Collections.nCopies(--remaining, item));
                            }
                        }
                    }
                }
                return;
            }
            if (scenario == JoinScenario.ARRAY_DIGEST || scenario == JoinScenario.SHARED_DIGEST) {
                try (load) {
                    var codecs = new TapCodecsRegistry();
                    var image = amountReader(codecs);
                    if (arrayPeers) {
                        assertThat(load.fact("41", image.apply(List.of(25L)))).isTrue();
                        var boxed = TapNumberValue.ofNumber(25L);
                        assertThat(load.fact("42", image.apply(List.of(boxed)))).isTrue();
                    } else {
                        var dimensions = f.database.getCollection(reserved.collection());
                        dimensions.insertOne(new Document("_id", 3).append("code", 7));
                        assertThat(load.fact("41", image.apply(25))).isTrue();
                        dimensions.deleteOne(new Document("_id", 3));
                    }
                    var rows = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                    var owner = new Document("fact", arrayPeers ? "42" : "41").append("active", true);
                    var bytes = JoinStateEncoding.encodeRow(
                            Map.of("code", arrayPeers ? List.of(26L) : 25L));
                    assertThat(rows.updateOne(owner, new Document("$set", new Document("row", new Binary(bytes))))
                            .getModifiedCount()).isOne();
                    var prior = rows.find(owner).first();
                    var initialTargets = List.copyOf(targetRows);
                    assertThat(initialTargets).hasSize(2);
                    calls.clear();
                    var prefix = results.checkpoint().prefix();
                    assertThatThrownBy(() -> load.fact(arrayPeers ? "43" : "42", image.apply(25L)))
                            .isInstanceOfSatisfying(TapstateException.class, failure -> assertUnreadableResult(failure, run));
                    if (arrayPeers) assertThat(calls).containsExactly("lookup");
                    else assertThat(calls).isEmpty();
                    assertThat(rows.find(owner).first()).isEqualTo(prior);
                    assertThat(targetRows).containsExactlyElementsOf(initialTargets);
                    assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                    assertPinned.run();
                }
                return;
            }
            if (countedNumbers || mixedArrays) {
                try (load) {
                    var codecs = new TapCodecsRegistry();
                    var projected = amountReader(codecs);
                    if (mixedArrays) {
                        var narrow = Map.<String, Object>of("code", List.of(25));
                        var wide = Map.<String, Object>of("code", List.of(25L));
                        assertThat(load.fact("41", projected.apply(List.of(25)))).isTrue();
                        assertThat(load.fact("42", projected.apply(List.of(25)))).isTrue();
                        assertThat(load.fact("43", projected.apply(List.of(25L)))).isTrue();
                        for (int position = 1; position <= 3; position++) {
                            assertThat(targetRows).containsExactlyInAnyOrder(narrow, narrow, wide);
                            targetRows.remove(wide);
                            targetRows.add(position % 3, wide);
                            assertThat(load.fact("44", projected.apply(25L))).isTrue();
                            assertThat(targetRows).containsExactlyInAnyOrder(narrow, narrow, wide, Map.of("code", 25L));
                            assertThat(load.fact("44", null)).isTrue();
                        }
                        assertThat(targetRows).containsExactlyInAnyOrder(narrow, narrow, wide);
                        return;
                    }
                    var first = projected.apply(numericPair.getFirst());
                    var second = projected.apply(numericPair.getLast());
                    var expected = new ArrayList<Map<String, Object>>();
                    expected.add(Map.of("code", numericPair.getFirst()));
                    expected.add(Map.of("code", numericPair.getLast()));
                    var dimensions = f.database.getCollection(reserved.collection());
                    if (scenario == JoinScenario.SHARED_REPAIR) {
                        dimensions.insertOne(new Document("_id", 3).append("code", 7));
                        assertThat(load.fact("41", first)).isTrue();
                        assertThat(targetRows).containsExactlyElementsOf(expected);
                        targetRows.removeFirst();
                        assertThat(load.fact("41", first)).isTrue();
                        assertThat(targetRows).containsExactlyElementsOf(expected);
                        targetRows.clear();
                        assertThat(load.fact("41", first)).isTrue();
                        assertThat(targetRows).containsExactlyElementsOf(expected);
                        return;
                    }
                    boolean duplicate = scenario == JoinScenario.SHARED_REWRITE;
                    if (duplicate) {
                        dimensions.insertOne(new Document("_id", 3).append("code", 7));
                        expected.add(Map.of("code", numericPair.getFirst()));
                    }
                    assertThat(load.fact("41", first)).isTrue();
                    if (duplicate) dimensions.deleteOne(new Document("_id", 3));
                    assertThat(load.fact("42", second)).isTrue();
                    assertThat(targetRows).containsExactlyInAnyOrderElementsOf(expected);
                    calls.clear();
                    assertThat(load.fact("42", second)).isTrue();
                    assertThat(calls).containsOnly("lookup");
                    if (scenario == JoinScenario.SHARED_REVISION || scenario == JoinScenario.SHARED_IDENTICAL_REVISION
                            || scenario == JoinScenario.SHARED_FOREIGN_REVISION) {
                        var prefix = results.checkpoint().prefix();
                        long revision = prefix + (scenario == JoinScenario.SHARED_FOREIGN_REVISION ? 1 : 2);
                        var owner = new Document("fact", "42").append("active", true);
                        var rows = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                        assertThat(rows.updateOne(owner, new Document("$set", new Document("revision", revision)))
                                .getModifiedCount()).isOne();
                        var retained = rows.find(owner).first();
                        calls.clear();
                        var failure = catchThrowable(() -> load.fact("41", null));
                        assertThat(calls).as("target rows %s", targetRows).isEmpty();
                        assertThat(failure)
                                .isInstanceOfSatisfying(TapstateException.class, error -> assertUnreadableResult(error, run));
                        assertThat(rows.find(owner).first()).isEqualTo(retained);
                        assertThat(targetRows).containsExactlyInAnyOrderElementsOf(expected);
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                        assertPinned.run();
                        return;
                    }
                    if (scenario == JoinScenario.SHARED_BEFORE || scenario == JoinScenario.SHARED_LOST
                            || scenario == JoinScenario.SHARED_ACK_OVERFLOW || scenario == JoinScenario.SHARED_FIRST_REVISION
                            || scenario == JoinScenario.SHARED_REPLAY) {
                        boolean countConflict = scenario == JoinScenario.SHARED_REPLAY;
                        boolean overflow = scenario == JoinScenario.SHARED_ACK_OVERFLOW;
                        if (countConflict) {
                            // Only the injected state has four retained occurrences and three proposed.
                            var owner = new Document("fact", "42").append("active", true);
                            assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database)
                                    .updateOne(owner, new Document("$set", new Document("count", 3L)))
                                    .getModifiedCount()).isOne();
                            calls.clear();
                            assertThatThrownBy(() -> load.fact("41", null)).isInstanceOfSatisfying(
                                    TapstateException.class, failure -> assertThat(failure.code().code()).isEqualTo("TS0060003"));
                            assertThat(calls).containsExactly("lookup");
                        } else {
                            results.beginFact("41", new byte[0]);
                            results.dispatch(results.stale().orElseThrow());
                            // Simulate the target commit immediately before saving its receipt.
                            if (scenario == JoinScenario.SHARED_LOST || overflow) targetRows.removeFirst();
                            if (scenario == JoinScenario.SHARED_FIRST_REVISION) {
                                var prior = new Document("fact", "41").append("active", true);
                                long batch = results.checkpoint().prefix() + 1;
                                assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(prior,
                                        new Document("$set", new Document("revision", batch))).getModifiedCount()).isOne();
                            }
                            if (overflow) {
                                results.committed(results.pending().orElseThrow().operation());
                                expected.removeFirst();
                                var prior = new Document("fact", "41").append("active", true);
                                assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(prior,
                                        new Document("$set", new Document("count", Long.MAX_VALUE))).getModifiedCount()).isOne();
                            }
                        }
                        var frozen = results.pending().orElseThrow();
                        var retained = results.checkpoint();
                        signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                        var takeover = submitted.get();
                        var saved = takeover.prepared().results();
                        try (var resumed = takeover.open(sinks, cleanup::add, privateState)) {
                            calls.clear();
                            if (countConflict || overflow || scenario == JoinScenario.SHARED_FIRST_REVISION) {
                                var error = catchThrowable(resumed::beginScan);
                                if (!countConflict) {
                                    assertThat(calls).as("pending %s, failure %s", saved.pending().isPresent(), error).isEmpty();
                                    assertThat(error)
                                            .isInstanceOfSatisfying(TapstateException.class, failure -> assertUnreadableResult(failure, run));
                                } else {
                                    assertThat(calls).as("rows %s", targetRows).containsExactly("lookup");
                                    assertThat(error)
                                            .isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                                }
                                assertThat(saved.pending()).contains(frozen);
                                assertThat(saved.checkpoint()).isEqualTo(retained);
                                assertThat(targetRows).containsExactlyElementsOf(expected);
                            } else {
                                resumed.beginScan();
                                if (scenario == JoinScenario.SHARED_LOST) assertThat(calls).containsOnly("lookup");
                                assertThat(saved.pending()).isEmpty();
                                assertThat(targetRows).containsExactly(Map.of("code", 25L));
                                assertThat(resumed.fact("42", null)).isTrue();
                                assertThat(targetRows).isEmpty();
                            }
                        }
                        assertPinned.run();
                        return;
                    }
                    if (scenario.name().endsWith("_OVERFLOW")) {
                        boolean variant = scenario == JoinScenario.SHARED_VARIANT_OVERFLOW;
                        boolean dispatch = scenario == JoinScenario.SHARED_SUM_OVERFLOW;
                        if (variant) {
                            assertThat(load.fact("43", second)).isTrue();
                            expected.add(Map.of("code", numericPair.getLast()));
                        }
                        var owner = new Document("fact", "42").append("active", true);
                        assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database)
                                .updateOne(owner, new Document("$set", new Document("count", Long.MAX_VALUE)))
                                .getModifiedCount()).isOne();
                        var prefix = results.checkpoint().prefix();
                        calls.clear();
                        var error = catchThrowable(() -> load.fact("41",
                                scenario == JoinScenario.SHARED_PRIOR_OVERFLOW ? null : first));
                        assertThat(error).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            if (scenario == JoinScenario.SHARED_OVERFLOW) {
                                assertThat(failure.code().code()).isEqualTo("TS0060003");
                                assertThat(failure.args()).containsOnly(Map.entry("connector", "demo"),
                                        Map.entry("table", "physical"), Map.entry("detail", "Join result count overflow"));
                            } else {
                                assertUnreadableResult(failure, run);
                            }
                        });
                        if (variant || dispatch) assertThat(calls).isEmpty();
                        else assertThat(calls).containsExactly("lookup");
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                        assertThat(targetRows).containsExactlyInAnyOrderElementsOf(expected);
                        assertPinned.run();
                        return;
                    }
                    boolean empty = scenario == JoinScenario.SHARED_EMPTY || scenario == JoinScenario.SHARED_EMPTY_WITHDRAW;
                    if (empty || duplicate || scenario == JoinScenario.SHARED_COUNT || scenario == JoinScenario.SHARED_IDENTICAL
                            || scenario == JoinScenario.SHARED_REFRESH
                            || scenario == JoinScenario.EXCESS_COUNT) {
                        var collection = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                        var owner = new Document("fact", "42").append("active", true);
                        long count = scenario == JoinScenario.EXCESS_COUNT ? 3L : 2L;
                        if (empty) {
                            targetRows.clear();
                            expected.clear();
                        } else {
                            assertThat(collection.updateOne(owner, new Document("$set", new Document("count", count)))
                                    .getModifiedCount()).isOne();
                        }
                        var prefix = results.checkpoint().prefix();
                        calls.clear();
                        boolean refresh = scenario == JoinScenario.SHARED_REFRESH || scenario == JoinScenario.SHARED_EMPTY;
                        var error = catchThrowable(() -> load.fact("41", refresh ? first : null));
                        assertThat(calls).as("rows %s", targetRows).containsExactly("lookup");
                        assertThat(targetRows).containsExactlyInAnyOrderElementsOf(expected);
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                        assertThat(error)
                                .isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                        assertThat(results.pending()).isPresent();
                        assertPinned.run();
                        return;
                    }
                    assertThat(load.fact("41", null)).isTrue();
                    assertThat(targetRows).containsExactly(Map.of("code", numericPair.getLast()));
                    assertThat(load.fact("42", null)).isTrue();
                    assertThat(targetRows).isEmpty();
                }
                return;
            }
            if (widened) {
                try (load) {
                    var values = new ArrayList<Number>(List.of(0.1f, (double) 0.1f));
                    if (scenario == JoinScenario.DOUBLE_FIRST) Collections.reverse(values);
                    var codecs = new TapCodecsRegistry();
                    for (int i = 0; i < values.size(); i++) {
                        var image = factImage(codecs, Map.of("code", 7L, "amount", values.get(i)));
                        assertThat(load.fact(Integer.toString(41 + i), image)).isTrue();
                        assertThat(targetRows).hasSize(i + 1);
                    }
                    assertThat(targetRows).containsExactlyInAnyOrder(Map.of("code", 0.1f), Map.of("code", (double) 0.1f));
                    var separate = factImage(codecs, Map.of("code", 7L, "amount", 0.1d));
                    assertThat(load.fact("43", separate)).isTrue();
                    assertThat(targetRows).containsExactlyInAnyOrder(Map.of("code", 0.1f), Map.of("code", (double) 0.1f),
                            Map.of("code", 0.1d));
                    calls.clear();
                    assertThat(load.fact("43", separate)).isTrue();
                    assertThat(calls).containsOnly("lookup");
                    assertThat(load.fact("43", null)).isTrue();
                    assertThat(targetRows).containsExactlyInAnyOrder(Map.of("code", 0.1f), Map.of("code", (double) 0.1f));
                    assertThat(load.fact("41", null)).isTrue();
                    assertThat(targetRows).containsExactly(Map.of("code", values.getLast()));
                    assertThat(load.fact("42", null)).isTrue();
                    assertThat(targetRows).isEmpty();
                }
                return;
            }
            if (order && !countedIntent) {
                try (load) {
                    var doc = new LinkedHashMap<String, Object>();
                    doc.put("a", 25);
                    doc.put("b", 1);
                    var reversed = new LinkedHashMap<String, Object>();
                    reversed.put("b", 1L);
                    reversed.put("a", 25L);
                    var codecs = new TapCodecsRegistry();
                    if (scenario == JoinScenario.ARRAY_ORDER || arrayPeers) {
                        reversed.putAll(doc);
                        var image = amountReader(codecs);
                        if (arrayPeers) {
                            var boxed = TapNumberValue.ofNumber(25L);
                            var plain = image.apply(List.of(25L));
                            var typed = image.apply(List.of(boxed));
                            assertThat(plain).isNotEqualTo(typed);
                            Map<String, Object> array = Map.of("code", List.of(25L));
                            assertThat(load.fact("41", plain)).isTrue();
                            assertThat(load.fact("42", typed)).isTrue();
                            assertThat(targetRows).containsExactly(array, array);
                            assertThat(load.fact("43", image.apply(25L))).isTrue();
                            assertThat(targetRows).containsExactlyInAnyOrder(array, array, Map.of("code", 25L));
                            assertThat(load.fact("43", null)).isTrue();
                            assertThat(targetRows).containsExactly(array, array);
                            assertThat(load.fact("42", null)).isTrue();
                            assertThat(targetRows).containsExactly(array);
                            assertThat(load.fact("41", null)).isTrue();
                            assertThat(targetRows).isEmpty();
                            return;
                        }
                        assertThat(load.fact("41", image.apply(List.of(doc)))).isTrue();
                        assertThat(load.fact("42", image.apply(List.of(reversed)))).isTrue();
                        assertThat(load.fact("43", image.apply(doc))).isTrue();
                        assertThat(targetRows).hasSize(3);
                        assertThat(load.fact("43", null)).isTrue();
                        assertThat(targetRows).hasSize(2);
                        assertThat(targetRows.stream().map(row -> ((Map<?, ?>)
                                ((List<?>) row.get("code")).getFirst()).keySet().toString()).toList())
                                .containsExactlyInAnyOrder("[a, b]", "[b, a]");
                        return;
                    }
                    if (widthCount) {
                        reversed.clear();
                        reversed.put("a", 25L);
                        reversed.put("b", 1L);
                    } else if (orderedCount) reversed.putAll(doc);
                    boolean reverse = scenario == JoinScenario.REVERSE_COUNT || scenario == JoinScenario.REVERSE_WIDTH_COUNT
                            || scenario == JoinScenario.REVERSE_WIDEN_COUNT;
                    var firstDoc = reverse ? reversed : doc;
                    var secondDoc = reverse ? doc : reversed;
                    for (var value : List.of(firstDoc, secondDoc)) {
                        var event = TapInsertRecordEvent.create().table("t1")
                                .after(Map.of("code", 7L, "amount", value));
                        assertThat(load.fact(value == firstDoc ? "41" : "42",
                                TapEventCodec.decodeChange(event, codecs, Map.of()).after())).isTrue();
                        assertThat(targetRows).hasSize(value == firstDoc ? 1 : 2);
                    }
                    if (interrupted) {
                        results.beginFact("41", new byte[0]);
                        var effect = results.dispatch(results.stale().orElseThrow());
                        var checkpoint = results.checkpoint();
                        calls.clear();
                        // A target commit and its durable receipt can be separated by a crash.
                        if (scenario != JoinScenario.BEFORE_COMMIT) targetRows.removeFirst();
                        if (scenario != JoinScenario.MISSING_RECEIPT) {
                            if (scenario == JoinScenario.RECEIPT) results.committed(effect.operation());
                            assertThat(load.resume("41", null)).isTrue();
                            assertThat(results.pending()).isEmpty();
                            assertThat(targetRows).containsExactly(Map.of("code", secondDoc));
                        } else {
                            assertThatThrownBy(() -> load.resume("41", null))
                                    .isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                            assertThat(results.pending()).contains(effect);
                            assertThat(results.checkpoint()).isEqualTo(checkpoint);
                            assertThat(targetRows).containsExactly(Map.of("code", secondDoc));
                        }
                        if (scenario == JoinScenario.BEFORE_COMMIT)
                            assertThat(calls).containsExactly("lookup", "lookup", "begin", "commit", "lookup");
                        else assertThat(calls).containsExactly("lookup", "lookup");
                        assertPinned.run();
                        return;
                    }
                    if (widthCount) {
                        calls.clear();
                        var same = TapInsertRecordEvent.create().table("t1")
                                .after(Map.of("code", 7L, "amount", secondDoc));
                        assertThat(load.fact("42", TapEventCodec.decodeChange(
                                same, codecs, Map.of()).after())).isTrue();
                        assertThat(calls).containsExactly("lookup", "lookup");
                    }
                    assertThat(targetRows).containsExactlyInAnyOrder(Map.of("code", doc), Map.of("code", reversed));
                    assertThat(targetRows.stream().map(row -> ((Map<?, ?>) row.get("code")).keySet().toString()).toList())
                            .containsExactlyInAnyOrder("[a, b]", widthCount ? "[a, b]" : "[b, a]");
                    if (widenDocuments) {
                        var third = factImage(codecs, Map.of("code", 7L, "amount", secondDoc));
                        assertThat(load.fact("43", third)).isTrue();
                        assertThat(targetRows).containsExactlyInAnyOrder(
                                Map.of("code", firstDoc), Map.of("code", secondDoc), Map.of("code", secondDoc));
                        assertThat(load.fact("43", third)).isTrue();
                        assertThat(load.fact("43", null)).isTrue();
                        assertThat(targetRows).containsExactlyInAnyOrder(Map.of("code", firstDoc), Map.of("code", secondDoc));
                        assertThat(load.fact("43", third)).isTrue();
                        assertThat(load.fact("41", null)).isTrue();
                        assertThat(targetRows).containsExactly(Map.of("code", secondDoc), Map.of("code", secondDoc));
                        assertThat(load.fact("43", third)).isTrue();
                        assertThat(load.fact("43", null)).isTrue();
                    } else {
                        assertThat(load.fact("41", null)).isTrue();
                    }
                    assertThat(targetRows).containsExactly(Map.of("code", secondDoc));
                    assertThat(((Map<?, ?>) targetRows.getFirst().get("code")).keySet().stream().toList())
                            .isEqualTo(reverse || widthCount ? List.of("a", "b") : List.of("b", "a"));
                    assertThat(load.fact("42", null)).isTrue();
                    assertThat(targetRows).isEmpty();
                }
                return;
            }
            if (selectedFloat || nativeKey || orderedKey) {
                var factId = binding.snapshotEpoch() + "/" + Base64.getUrlEncoder().withoutPadding()
                        .encodeToString(RowKeyV1.encode(Map.of("key", List.of(41L))));
                try (load) {
                    var codecs = new TapCodecsRegistry();
                    var projected = amountReader(codecs);
                    if (keyedNumbers || clockKey || selectedFloat) {
                        var stamp = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
                        var values = keyedNumbers ? List.<Object>copyOf(numericPair)
                                : clockKey ? List.<Object>of(stamp, stamp.toOffsetDateTime())
                                : List.<Object>of(0.1f, (double) 0.1f);
                        if (scenario == JoinScenario.OFFSET_NATIVE || scenario == JoinScenario.DOUBLE_KEY
                                || scenario == JoinScenario.DOUBLE_OWNER || scenario == JoinScenario.DOUBLE_NEIGHBOR)
                            values = values.reversed();
                        if (boxedOwner) {
                            var single = new TapFloatValue();
                            single.setValue(1.25d);
                            values = sameFloat ? List.of(single, 1.25f) : List.of(single, 1.25d);
                            if (scenario == JoinScenario.SAME_FLOAT_OWNER || scenario == JoinScenario.EXPANDED_OWNER)
                                values = values.reversed();
                        }
                        var original = values.getFirst();
                        var replacement = scenario == JoinScenario.IDENTICAL_OWNER ? original : values.getLast();
                        var firstImage = projected.apply(original);
                        assertThat(load.fact("41", firstImage)).isTrue();
                        calls.clear();
                        assertThat(load.fact("41", firstImage)).isTrue();
                        assertThat(calls).containsExactly("lookup");
                        var prefix = results.checkpoint().prefix();
                        calls.clear();
                        if (neighbor) {
                            var adjacent = projected.apply(0.1d);
                            assertThat(load.fact("42", adjacent)).isTrue();
                            assertThat(targetRows).containsExactlyInAnyOrder(Map.of("code", original), Map.of("code", 0.1d));
                            calls.clear();
                            assertThat(load.fact("42", adjacent)).isTrue();
                            assertThat(calls).containsExactly("lookup");
                            assertThat(load.fact("41", null)).isTrue();
                            assertThat(targetRows).containsExactly(Map.of("code", 0.1d));
                            assertThat(load.fact("42", null)).isTrue();
                            assertThat(targetRows).isEmpty();
                            return;
                        }
                        var owners = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                        var active = new Document("active", true);
                        var priorOwner = owners.find(active).first();
                        assertThat(priorOwner).isNotNull().containsEntry("fact", "41");
                        assertThat(catchThrowable(() -> load.fact(otherOwner ? "42" : "41", projected.apply(replacement))))
                                .as("target after replacement %s", targetRows)
                                .isInstanceOfSatisfying(TapstateException.class, error -> {
                                    if (otherOwner) {
                                        assertOwnerConflict(error, run);
                                        return;
                                    }
                                    assertKeyConflict(error);
                                });
                        assertThat(calls).isEmpty();
                        assertThat(results.pending()).isEmpty();
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                        var expected = original instanceof TapFloatValue ? (Object) 1.25f : original;
                        assertThat(targetRows).containsExactly(Map.of("code", expected));
                        assertThat(owners.find(active).into(new ArrayList<>())).containsExactly(priorOwner);
                        if (identicalOwner) {
                            assertThat(results.checkpoint().fact()).isEqualTo("42");
                            assertThatThrownBy(() -> signAndSubmit(open.get().orElseThrow().results(),
                                    MongoJoinResultStore.retirementContract("out"), expires, issuer, signer))
                                    .isInstanceOfSatisfying(TapstateException.class,
                                            failure -> assertThat(failure.code()).isEqualTo(IoError.JOIN_TARGET_UNPROVEN));
                        } else if (otherOwner) {
                            org.junit.jupiter.api.Assertions.assertAll(
                                    () -> assertThat(results.checkpoint().fact()).isNull(),
                                    () -> signAndSubmit(open.get().orElseThrow().results(), MongoJoinResultStore.retirementContract("out"),
                                            expires, issuer, signer));
                        }
                        if (scenario == JoinScenario.KEY_SCALE) {
                            signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                            var takeover = submitted.get();
                            var saved = takeover.prepared().results();
                            try (var resumed = takeover.open(sinks, cleanup::add, privateState)) {
                                assertThatThrownBy(() -> {
                                    resumed.beginScan();
                                    resumed.fact("41", projected.apply(replacement));
                                }).isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                            }
                            assertThat(saved.pending()).isEmpty();
                            assertThat(saved.checkpoint().prefix()).isEqualTo(prefix);
                            assertThat(targetRows).containsExactly(Map.of("code", original));
                            assertThat(calls).isEmpty();
                            org.junit.jupiter.api.Assertions.assertAll(
                                    () -> assertThat(saved.checkpoint().fact()).isNull(),
                                    () -> signAndSubmit(open.get().orElseThrow().results(), MongoJoinResultStore.retirementContract("out"),
                                            expires, issuer, signer));
                        }
                        return;
                    }
                    if (orderedKey || scenario == JoinScenario.NATIVE_MAP) {
                        var doc = new LinkedHashMap<String, Object>();
                        doc.put("a", 1L);
                        doc.put("b", 2L);
                        var reversed = new LinkedHashMap<String, Object>();
                        reversed.put("b", 2L);
                        reversed.put("a", 1L);
                        if (widthKey) {
                            reversed.clear();
                            reversed.put("a", 1);
                            reversed.put("b", 2);
                        }
                        boolean reverse = scenario == JoinScenario.REVERSE_KEY || scenario == JoinScenario.REVERSE_WIDTH_KEY;
                        var firstDoc = reverse ? reversed : doc;
                        var secondDoc = reverse ? doc : reversed;
                        Object original = orderedKey ? firstDoc : "[a, b]";
                        assertThat(load.fact("41", projected.apply(firstDoc))).isTrue();
                        assertThat(targetRows).containsExactly(Map.of("code", original));
                        var prefix = results.checkpoint().prefix();
                        calls.clear();
                        var failure = catchThrowable(() -> load.fact("41", projected.apply(secondDoc)));
                        assertThat(targetRows).containsExactly(Map.of("code", original));
                        if (orderedKey) assertThat(((Map<?, ?>) targetRows.getFirst().get("code")).keySet().stream().toList())
                                .isEqualTo(List.copyOf(firstDoc.keySet()));
                        assertThat(failure)
                                .isInstanceOfSatisfying(TapstateException.class, PreparedSrsSnapshotIT::assertKeyConflict);
                        assertThat(calls).isEmpty();
                        assertThat(results.pending()).isEmpty();
                        assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                        return;
                    }
                    Function<Object, Map<String, Object>> retained = amount ->
                            factImage(codecs, Map.of("id", 41L, "code", 7L, "amount", amount));
                    assertThat(load.fact(factId, retained.apply(25L))).isTrue();
                    assertThat(targetRows).containsExactly(Map.of("code", 25L));
                    calls.clear();
                    assertThat(load.fact(factId, retained.apply(25L))).isTrue();
                    assertThat(calls).containsExactly("lookup");
                    calls.clear();
                    var prefix = results.checkpoint().prefix();
                    var changed = retained.apply(TapNumberValue.ofNumber(25L));
                    var problem = catchThrowable(() -> load.fact(factId, changed));
                    assertThat(targetRows).containsExactly(Map.of("code", 25L));
                    assertThat(problem).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failure.args()).containsOnly(Map.entry("connector", "demo"),
                                Map.entry("table", "physical"), Map.entry("detail", "target key equivalence conflict"));
                    });
                    assertThat(calls).isEmpty();
                    assertThat(results.pending().isPresent()).isEqualTo(scenario.evictedKey());
                    assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                    assertThat(privateState.fact(factId)).containsEntry("amount", 25L);
                }
                // The same numeric target image can already have a durable receipt before settlement.
                if (scenario == JoinScenario.EVICTED_ACK) results.committed(results.pending().orElseThrow().operation());
                var retained = results.checkpoint();
                var retainedOperation = results.pending();
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                // An unissued replacement was withdrawn. Replay the original source value on retry.
                var replay = factImage(new TapCodecsRegistry(),
                        Map.of("id", 41L, "code", 7L, "amount", TapNumberValue.ofNumber(25L)));
                var terminalFailure = catchThrowable(() -> verifyTerminal(f, plan, takeover, sinks, privateState,
                        Envelope.read(1L, "t1", replay, null).withOrder(SourceOrder.snapshotRow(1)), scenario));
                assertThat(calls).as("target rows %s", targetRows).isEmpty();
                assertThat(terminalFailure).isNull();
                var expected = scenario.evictedKey() ? retained
                        : new MongoJoinResultStore.Checkpoint(retained.prefix(), retained.scan() + 1, null, false);
                assertThat(takeover.prepared().results().checkpoint()).isEqualTo(expected);
                assertThat(takeover.prepared().results().pending()).isEqualTo(retainedOperation);
                assertThat(targetRows).containsExactly(Map.of("code", 25L));
                assertThat(privateState.fact(factId)).containsEntry("amount", 25L);
                assertPinned.run();
                return;
            }
            if (json) {
                var codecs = new TapCodecsRegistry();
                Function<Number, Map<String, Object>> input = number -> {
                    Object value = nested ? Map.of("qty", List.of(number, Map.of("weight", number))) : number;
                    return factImage(codecs, Map.of("code", 7L, "amount", value));
                };
                var integer = input.apply(min.toBigIntegerExact());
                var decimal = input.apply(min);
                Object expected = nested ? Map.of("qty", List.of(min, Map.of("weight", min))) : min;
                assertThat(load.fact("41", integer)).isTrue();
                assertThat(delivered).containsExactly(expected);
                if (conflict) {
                    long prefix = results.checkpoint().prefix();
                    assertThatThrownBy(() -> load.fact("42", decimal))
                            .isInstanceOfSatisfying(TapstateException.class, error -> assertOwnerConflict(error, run));
                    assertThat(totals).containsExactly(1L);
                    assertThat(results.pending()).isEmpty();
                    assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                    assertThat(privateState.fact("42")).isNull();
                    load.close();
                } else {
                    load.close();
                    signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                    try (var resumed = submitted.get().open(sinks, cleanup::add, privateState)) {
                        resumed.beginScan();
                        assertThat(resumed.fact("41", decimal)).isTrue();
                        assertThat(resumed.fact("41", integer)).isTrue();
                        assertThat(totals).containsExactly(1L, 1L, 1L);
                        assertThat(delivered).containsExactly(expected, expected, expected);
                        assertThat(resumed.fact("41", null)).isTrue();
                        assertThat(totals).containsExactly(1L, 1L, 1L, 0L);
                        assertThat(resumed.fact("42", decimal)).isTrue();
                        assertThat(totals).endsWith(0L, 1L);
                    }
                }
                assertPinned.run();
                return;
            }
            if (scenario == JoinScenario.WIDE_KEY) {
                var integer = io.tapstate.spi.sink.internal.SourceNumbers.carry(min.toBigIntegerExact());
                var carried = Map.<String, Object>of("code", 7L, "amount", integer);
                var replica = Map.<String, Object>of("code", 7L, "amount", min);
                for (var image : List.of(carried, replica, carried)) assertThat(load.fact("41", image)).isTrue();
                assertThat(totals).containsExactly(1L, 1L, 1L);
                var owners = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                var active = new Document("active", true);
                var priorOwner = owners.find(active).first();
                assertThat(priorOwner).isNotNull().containsEntry("fact", "41");
                var prefix = results.checkpoint().prefix();
                assertThatThrownBy(() -> load.fact("42", replica))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> assertOwnerConflict(failure, run));
                assertThat(totals).containsExactly(1L, 1L, 1L);
                assertThat(owners.find(active).into(new ArrayList<>())).containsExactly(priorOwner);
                assertThat(results.checkpoint().prefix()).isEqualTo(prefix);
                assertThat(results.pending()).isEmpty();
                org.junit.jupiter.api.Assertions.assertAll(
                        () -> assertThat(results.checkpoint().fact()).isNull(),
                        () -> signAndSubmit(open.get().orElseThrow().results(), MongoJoinResultStore.retirementContract("out"),
                                expires, issuer, signer));
                assertPinned.run();
                load.close();
                return;
            }
            if (unsigned) {
                assertThat(load.fact("41", Map.of("id", 41L, "code", 7L))).isTrue();
                assertThat(totals).containsExactly(1L, 1L);
                assertThat(delivered).containsExactlyInAnyOrder(min, max);
                load.close();
                return;
            }
            if (mixed) {
                var fact = Map.<String, Object>of("id", 41L, "code", 7L);
                assertThatThrownBy(() -> load.fact("41", fact)).hasMessage("interrupt second delivery");
                assertThat(results.pending()).isPresent();
                assertThat(results.checkpoint().prefix()).isZero();
                assertPinned.run();
                load.close();
                var live = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                var narrow = new ConvertedValue(7L, null, "Int32", null, null);
                for (int attempt = 0; attempt < 2; attempt++) {
                    signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                    var takeover = submitted.get();
                    try (var resumed = takeover.open(sinks, cleanup::add, privateState)) {
                        resumed.beginScan();
                        assertThat(resumed.fact("41", fact)).isTrue();
                        assertThat(takeover.prepared().results().pending()).isEmpty();
                        var rows = live.find(new Document("fact", "41").append("active", true)).into(new ArrayList<>());
                        assertThat(rows).allSatisfy(row -> assertThat(row.getLong("count")).isOne())
                                .extracting(row -> JoinStateEncoding.decodeRow(
                                        row.get("row", Binary.class).getData()).get("code"))
                                .containsExactlyInAnyOrder(7L, narrow);
                        if (attempt == 1) {
                            assertThat(resumed.fact("41", null)).isTrue();
                            assertThat(live.countDocuments(new Document("active", true))).isZero();
                            assertThat(totals).endsWith(0L, 0L);
                        }
                    }
                }
                assertPinned.run();
                return;
            }
            if (scenario == JoinScenario.WIDTH) {
                var current = new ConvertedValue(7L, null, "Int32", null, null);
                assertThat(load.fact("41", Map.of("code", 7L))).isTrue();
                assertThat(load.fact("42", Map.of("code", current))).isTrue();
                assertThat(load.fact("42", Map.of("code", current))).isTrue();
                assertThat(load.fact("41", null)).isTrue();
                assertThat(totals).containsExactly(2L, 2L, 2L, 0L);
                var live = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
                var remaining = live.find(new Document("active", true)).into(new ArrayList<>());
                assertThat(remaining).singleElement().satisfies(row -> {
                    assertThat(row.getLong("count")).isEqualTo(2L);
                    assertThat(JoinStateEncoding.decodeRow(
                            row.get("row", Binary.class).getData())).containsEntry("code", current);
                });
                assertThat(load.fact("42", Map.of("code", 7L))).isTrue();
                assertThat(load.fact("42", null)).isTrue();
                assertThat(totals).containsExactly(2L, 2L, 2L, 0L, 2L, 0L, 0L);
                // Force a digest collision. A different logical row must never join this count.
                results.beginFact("43", new byte[0]);
                var original = JoinStateEncoding.encodeRow(Map.of("code", current));
                var different = JoinStateEncoding.encodeRow(Map.of("code", 8L));
                results.stage(new MongoJoinResultStore.Change("43", "same", original, 1, false));
                assertThatThrownBy(() -> results.stage(new MongoJoinResultStore.Change(
                        "43", "same", different, 1, false))).isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(IoError.JOIN_TARGET_UNPROVEN));
                load.close();
                return;
            }
            if (scenario.damagedIntent() || offsetKey
                    || collision || full || refusal || scenario.pendingNumber() || scenario == JoinScenario.OVERSIZED) {
                var factId = binding.snapshotEpoch() + "/" + Base64.getUrlEncoder().withoutPadding()
                        .encodeToString(RowKeyV1.encode(Map.of("key", List.of(41L))));
                var image = JoinStateEncoding.encodeRow(countedIntent
                        ? Map.of("id", 41L, "code", 7L, "amount", 7L)
                        : Map.of("id", 41L, "code", 7L));
                var output = new LinkedHashMap<String, Object>();
                output.put("code", 7L);
                if (incompletePrior) output.put("amount", 2L);
                if (scenario.pendingNumber()) {
                    var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
                    Number value = scenario.integer() ? invalid : new BigDecimal(invalid);
                    Object payload = scenario.boxedNumber()
                            ? new ConvertedValue(value, null,
                                    scenario.integer() ? "ExactNumber" : "RawNumber", null, null) : value;
                    output.put("amount", scenario.legacyContainer()
                            ? new ConvertedValue(List.of(Map.of("n", value)), "array")
                            : new ConvertedValue(payload, null, "TapRawValue", null, null));
                }
                var result = JoinStateEncoding.encodeRow(output);
                var selected = JoinStateEncoding.encodeRow(Map.of("code", 7L));
                var resultKey = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(selected));
                if (collision) {
                    // Retain a different logical value under the pending group's digest prefix.
                    results.beginFact("40", image);
                    var other = JoinStateEncoding.encodeRow(Map.of("code", 8L));
                    var prior = results.dispatch(new MongoJoinResultStore.Change(
                            "40", resultKey + ":a", other, 1, false));
                    results.committed(prior.operation());
                    results.settle(prior.operation());
                    results.confirmPrivate("40", true);
                }
                if (scenario.damaged()) {
                    var variant = new Document("value", resultKey + ":a").append("active", true);
                    var damage = switch (scenario) {
                        case INVALID_BINARY -> new Document("$set", new Document("row",
                                new Binary(new byte[]{'{', '}'})));
                        case MISSING_IMAGE -> new Document("$unset", new Document("row", 1));
                        case BAD_IMAGE -> new Document("$set", new Document("row", "private-row"));
                        case BAD_COUNT -> new Document("$set", new Document("count", "private-count"));
                        case ZERO_COUNT -> new Document("$set", new Document("count", 0L));
                        default -> new Document("$set", new Document("version", 9));
                    };
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(variant, damage)
                            .getModifiedCount()).isOne();
                }
                var ownerIdentity = collision || countedIntent ? resultKey + ":" + resultKey : resultKey;
                if (scenario.changedPrior() || ackOwner) {
                    results.beginFact(factId, image);
                    var priorImage = incompletePrior ? JoinStateEncoding.encodeRow(
                            Map.of("code", 7L, "amount", 1L)) : acknowledged && !countedOwner ? JoinStateEncoding.encodeRow(
                            Map.of("code", new ConvertedValue(7L, null, "Int32", null, null))) : result;
                    var prior = results.dispatch(new MongoJoinResultStore.Change(
                            factId, ownerIdentity, priorImage, 1, !countedOwner));
                    results.committed(prior.operation());
                    results.settle(prior.operation());
                    results.confirmPrivate(factId, true);
                    if (incompletePrior) targetRows.add(Map.of("code", 7L, "amount", 1L));
                    else if (!acknowledged) {
                        targetRows.add(Map.of("code", 7L));
                        targetRows.add(scenario == JoinScenario.NATIVE_PRIOR ? Map.of("code", 7.0f) : Map.of("code", 8L));
                    }
                }
                byte[] peerImage = null;
                String peerKey = null;
                if (taggedPeer) {
                    var array = Map.<String, Object>of("code", List.of(7L));
                    peerImage = JoinStateEncoding.encodeRow(array);
                    var digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(peerImage));
                    peerKey = digest + ":" + digest;
                    results.beginFact("40", image);
                    var prior = results.dispatch(new MongoJoinResultStore.Change(
                            "40", peerKey, peerImage, 1, false));
                    results.committed(prior.operation());
                    results.settle(prior.operation());
                    results.confirmPrivate("40", true);
                    targetRows.add(array);
                }
                boolean freshInput = offsetKey || scenario == JoinScenario.OVERSIZED;
                if (!freshInput) results.beginFact(factId, image);
                if (full) {
                    // Simulate a full retained window without creating thousands of unrelated rows.
                    SystemCollections.CACHE_JOIN_PROGRESS.on(f.database).updateOne(new Document(),
                            new Document("$set", new Document("items", 16_384L)));
                } else if (scenario.priorReceipt()) {
                    var first = JoinStateEncoding.encodeRow(Map.of("code", 8L));
                    var hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(first));
                    var initial = new MongoJoinResultStore.Change(factId, countedIntent ? hash + ":" + hash : hash,
                            first, 1, !countedIntent);
                    results.stage(initial);
                    var issued = results.dispatch(initial);
                    results.committed(issued.operation());
                    results.settle(issued.operation());
                }
                if (!full && !freshInput) {
                    var change = new MongoJoinResultStore.Change(
                            factId, ownerIdentity, result, countedOwner ? 2 : 1,
                            (scenario.damagedIntent() || refusal) && !countedIntent || scenario.pendingNumber());
                    results.stage(change);
                    if (scenario == JoinScenario.STAGED_REMAINDER) {
                        var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
                        var fact = new Document("fact", factId);
                        var size = progress.find(fact).first().getInteger("candidateBytes");
                        var other = JoinStateEncoding.encodeRow(Map.of("code", 8L));
                        var otherKey = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(other));
                        results.stage(new MongoJoinResultStore.Change(
                                factId, otherKey, other, 1, change.keyed()));
                        assertThat(progress.updateOne(fact.append("candidateItems", 2),
                                new Document("$set", new Document("candidateBytes", size + 1))).getModifiedCount()).isOne();
                    }
                    var effect = results.dispatch(change);
                    if (taggedPeer) results.peer(effect.operation(), peerKey, peerImage, false);
                    if (acknowledged) {
                        targetRows.addAll(Collections.nCopies(countedOwner ? 2 : 1, Map.of("code", 7L)));
                        results.committed(effect.operation());
                    }
                }
                var beforeEffect = results.pending();
                assertThat(beforeEffect.isPresent()).isEqualTo(!full && !freshInput);
                assertThat(privateState.fact(factId)).isNull();
                var beforeTakeover = results.checkpoint();
                load.close();
                signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
                var takeover = submitted.get();
                var receipts = SystemCollections.CACHE_JOIN_REPLAY.on(f.database);
                if (scenario.priorReceipt()) {
                    var edit = switch (scenario) {
                        case PRIOR_ROW_KEY, PRIOR_ROW_COUNT -> new Document("row",
                                new Binary(JoinStateEncoding.encodeRow(Map.of("code", 9L))));
                        case SETTLED_KEY -> new Document("settled", false);
                        default -> new Document("target", false);
                    };
                    assertThat(receipts.updateOne(new Document("fragment", 1L).append("settled", true),
                            new Document("$set", edit)).getModifiedCount()).isOne();
                }
                if (ackOwner || taggedPeer) {
                    var prior = new Document("value", taggedPeer ? peerKey : ownerIdentity).append("active", true);
                    if (taggedPeer) prior.append("peerOf", beforeEffect.orElseThrow().operation());
                    var edit = switch (scenario) {
                        case TAGGED_INFLATED -> new Document("$set", new Document("peerTotal", 2L));
                        case TAGGED_TOTAL -> new Document("$set", new Document("count", 2L));
                        case TAGGED_BINARY -> new Document("$set", new Document("row",
                                new Binary("{}".getBytes(java.nio.charset.StandardCharsets.UTF_8))));
                        case TAGGED_REVISION, ACK_REVISION -> new Document("$set", new Document("revision", beforeTakeover.prefix() + 2));
                        case TAGGED_COUNT -> new Document("$unset", new Document("count", 1));
                        case TAGGED_ROW -> new Document("$unset", new Document("row", 1));
                        default -> new Document("$unset", new Document("active", 1));
                    };
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(prior, edit)
                            .getModifiedCount()).isOne();
                }
                if (scenario.missingStage() || scenario.invalidFragment()) {
                    var edit = scenario.missingStage()
                            ? new Document("$unset", new Document("candidateBytes", 1).append("candidateItems", 1))
                            : new Document(scenario == JoinScenario.FRAGMENT_TYPE
                                    ? "$set" : "$unset", new Document("fragment", 0));
                    assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(f.database).updateOne(
                            new Document("fact", factId), edit).getModifiedCount()).isOne();
                }
                if (scenario == JoinScenario.STAGED_ITEMS || scenario == JoinScenario.STAGED_BYTES) {
                    var counter = scenario == JoinScenario.STAGED_ITEMS
                            ? new Document("candidateItems", 1L) : new Document("candidateBytes", 1);
                    var pendingOperation = new Document("pending", beforeEffect.orElseThrow().operation());
                    assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(f.database).updateOne(
                            pendingOperation, new Document("$set", counter)).getModifiedCount()).isOne();
                }
                if (scenario.wrongRevision()) {
                    var stage = new Document("value", ownerIdentity).append("active", false);
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(stage,
                            new Document("$inc", new Document("revision", 1L))).getModifiedCount()).isOne();
                }
                if (scenario.changedPrior()) {
                    var prior = new Document("value", resultKey).append("active", true);
                    Object retainedKey = incompletePrior ? 7L : scenario == JoinScenario.NATIVE_PRIOR
                            ? new ConvertedValue(7.0d, null, "Float32", null, null) : 8L;
                    var wrong = JoinStateEncoding.encodeRow(Map.of("code", retainedKey));
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(prior,
                            new Document("$set", new Document("row", new Binary(wrong))))
                            .getModifiedCount()).isOne();
                }
                var damage = switch (scenario) {
                    case ACK_IMAGE, INVALID_CLOCK, INVALID_ZONE -> {
                        var clock = scenario == JoinScenario.INVALID_ZONE
                                ? new ConvertedValue(Instant.EPOCH, null, "ZonedDateTime", "private-row", null)
                                : new ConvertedValue("private-row", null, "LocalDateTime", null, null);
                        var wrong = new ConvertedValue(7.0d, null, "Float32", null, null);
                        var damaged = JoinStateEncoding.encodeRow(acknowledged
                                ? Map.of("code", wrong) : Map.of("code", 7L, "amount", clock));
                        yield new Document("$set", new Document("row", new Binary(damaged)));
                    }
                    case MISSING_KEY, NULL_KEY -> {
                        var incomplete = new LinkedHashMap<String, Object>();
                        if (scenario == JoinScenario.NULL_KEY) incomplete.put("code", null);
                        var damaged = JoinStateEncoding.encodeRow(incomplete);
                        yield new Document("$set", new Document("row", new Binary(damaged)));
                    }
                    case STAGED_TOTAL -> new Document("$set", new Document("count", 2L).append("desired", 2L));
                    case INVALID_INT32, INVALID_FLOAT32, INVALID_EXACT, INVALID_RAW,
                            RAW_ZONE_PAIR, RAW_OFFSET_PAIR, NUMBER_CLOCK, EXACT_CLOCK, INT_CLOCK, ZONE_CLOCK,
                            EXACT_DESCRIPTOR, RAW_DESCRIPTOR -> {
                        var time = "{\"seconds\":0,\"nano\":0,\"origin\":0,\"fraction\":0}";
                        var invalid = switch (scenario) {
                            case EXACT_DESCRIPTOR, RAW_DESCRIPTOR -> new ConvertedValue(
                                    7L, null, scenario == JoinScenario.EXACT_DESCRIPTOR ? "ExactNumber" : "RawNumber",
                                    "{private-row", null);
                            case INT_CLOCK -> new ConvertedValue(7L, null, "Int32", null, time);
                            case ZONE_CLOCK -> new ConvertedValue(
                                    Instant.EPOCH, null, "RawZonedDateTime", "UTC", time);
                            case RAW_ZONE_PAIR, RAW_OFFSET_PAIR -> new ConvertedValue(
                                    Instant.EPOCH, null, scenario == JoinScenario.RAW_ZONE_PAIR
                                            ? "RawZonedDateTime" : "RawOffsetDateTime", "[\"+05:45\",\"{}\"]", null);
                            case NUMBER_CLOCK, EXACT_CLOCK -> new ConvertedValue(
                                    7L, null, scenario == JoinScenario.NUMBER_CLOCK ? "RawNumber" : "ExactNumber",
                                    null, time);
                            case INVALID_INT32 -> new ConvertedValue(2147483648L, null, "Int32", null, null);
                            case INVALID_FLOAT32 -> new ConvertedValue(0.1d, null, "Float32", null, null);
                            default -> new ConvertedValue("private-row", null,
                                    scenario == JoinScenario.INVALID_EXACT ? "ExactNumber" : "RawNumber", null, null);
                        };
                        var damaged = JoinStateEncoding.encodeRow(
                                Map.of("code", 7L, "amount", List.of(Map.of("n", invalid))));
                        yield new Document("$set", new Document("row", new Binary(damaged)));
                    }
                    case KEYED_RESERVATION, COUNTED_RESERVATION ->
                            new Document("$set", new Document("size", Long.MAX_VALUE));
                    case NO_RECEIPT -> new Document("$unset", new Document("target", 1));
                    case INVALID_RECEIPT -> new Document("$set", new Document("target", "private-flag"));
                    case INVALID_COUNT -> new Document("$set", new Document("count", "private-count"));
                    case KEYED_MODE, COUNTED_MODE -> new Document("$set", new Document("keyed", countedIntent));
                    case KEYED_WRITER, COUNTED_WRITER -> new Document("$set", new Document("writer", "z".repeat(36)));
                    case REPLAY_OWNER -> new Document("$set", new Document("fact", "42"));
                    default -> null;
                };
                Document original = null;
                if (damage != null) {
                    var receiptId = new Document("_id", beforeEffect.orElseThrow().operation());
                    assertThat(receipts.updateOne(receiptId, damage).getModifiedCount()).isOne();
                    original = receipts.find(receiptId).first();
                }
                var event = Envelope.read(1L, "t1", Map.of("id", 41L, "code", 7L), null)
                        .withOrder(SourceOrder.snapshotRow(1));
                if (offsetKey) {
                    var timestamp = java.time.OffsetTime.parse("07:45:12.123456789+05:45");
                    var inputEvent = TapInsertRecordEvent.create().table("t1")
                            .after(Map.of("id", 41L, "code", timestamp, "amount", 17L));
                    var row = TapEventCodec.decodeChange(
                            inputEvent, new TapCodecsRegistry(), Map.of()).after();
                    var ring = SrsRingbuffer.ringName(f.chain(), "t1");
                    var log = f.stores.log();
                    log.storeAll(ring, 0, List.of(new SrsLogRecord("source", Op.INSERT, 1L,
                            null, row, 0, f.capture, 1)));
                    var restored = log.load(ring, 0).orElseThrow().after();
                    assertThat(ConvertedValue.unwrap(restored.get("code"))).isEqualTo(timestamp);
                    event = Envelope.read(1L, "t1", restored, null).withOrder(SourceOrder.snapshotRow(1));
                } else if (freshInput) {
                    var largeEvent = TapInsertRecordEvent.create().table("t1")
                            .after(Map.of("id", 41L, "code", 7L, "data", Collections.nCopies(20_000, 25)));
                    var row = TapEventCodec.decodeChange(
                            largeEvent, new TapCodecsRegistry(), Map.of()).after();
                    var earlier = Map.<String, Object>of("id", 41L, "code", 7L, "data", Collections.nCopies(20_000, 25L));
                    assertThat(JoinStateEncoding.encodeRow(earlier).length).isLessThan(1_048_576);
                    assertThat(JoinStateEncoding.encodeRow(row).length).isGreaterThan(1_048_576);
                    event = Envelope.read(1L, "t1", row, null).withOrder(SourceOrder.snapshotRow(1));
                }
                if (scenario.variantRead()) {
                    var savedPreparation = takeover.prepared();
                    var failing = Mockito.spy(savedPreparation.results());
                    var failure = new TapstateException(IoError.STORE_UNAVAILABLE,
                            Map.of("detail", "MongoTimeoutException"), null);
                    if (scenario == JoinScenario.CLEAR_READ) Mockito.doThrow(failure).when(failing).clearPeers(Mockito.anyString());
                    else Mockito.doThrow(failure).when(failing).nextVariant(Mockito.anyString(), Mockito.isNull());
                    takeover = new JoinReplicaPreparation.Authorized(new JoinReplicaPreparation(savedPreparation.matches(),
                            failing, savedPreparation.anchors(), savedPreparation.pipeline(), savedPreparation.inputs(), savedPreparation.stores(),
                            savedPreparation.controls()), takeover.proof(), takeover.target());
                }
                verifyTerminal(f, plan, takeover, sinks, privateState, event, scenario);
                var saved = takeover.prepared().results();
                if (freshInput) {
                    assertThat(saved.checkpoint().prefix()).isEqualTo(beforeTakeover.prefix());
                    assertThat(saved.checkpoint().fact()).isNull();
                    assertThat(saved.checkpoint().complete()).isFalse();
                    assertThat(saved.pending()).isEmpty();
                    assertPinned.run();
                    assertThat(totals).isEmpty();
                    return;
                }
                if (rollback) {
                    if (scenario.variantRead()) assertThat(calls).isEmpty();
                    else assertThat(calls).containsExactly("lookup", "begin", "rollback");
                    assertThat(receipts.find(new Document("_id", beforeEffect.orElseThrow().operation())).first())
                            .containsEntry("target", false).containsEntry("settled", false);
                    assertPinned.run();
                    return;
                }
                assertThat(saved.checkpoint()).isEqualTo(beforeTakeover);
                if (scenario == JoinScenario.STAGED_REMAINDER)
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database)
                            .countDocuments(new Document("fact", factId).append("active", false))).isEqualTo(2);
                if (scenario.invalidFragment()) {
                    assertThat(receipts.find(new Document("_id", beforeEffect.orElseThrow().operation())).first())
                            .containsEntry("target", false).containsEntry("settled", false);
                } else if (damage == null) assertThat(saved.pending()).isEqualTo(beforeEffect);
                else assertThat(receipts.find(new Document("_id", original.get("_id"))).first()).isEqualTo(original);
                if (refusal) {
                    assertThat(calls).containsExactly("lookup");
                    assertThat(targetRows).containsExactly(Map.of("code", "private-target-record"));
                }
                if (scenario.wrongRevision()) {
                    var stage = new Document("value", ownerIdentity).append("active", false)
                            .append("revision", beforeTakeover.prefix() + 2);
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).countDocuments(stage)).isOne();
                }
                if (taggedPeer) {
                    assertThat(calls).isEmpty();
                    var tag = new Document("peerOf", beforeEffect.orElseThrow().operation()).append("value", peerKey);
                    assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).countDocuments(tag)).isOne();
                    assertThat(targetRows).containsExactly(Map.of("code", List.of(7L)));
                } else if (incompletePrior) {
                    assertThat(targetRows).containsExactly(Map.of("code", 7L, "amount", 1L));
                    assertThat(calls).isEmpty();
                } else if (scenario.changedPrior() && !acknowledged) {
                    assertThat(targetRows).containsExactly(Map.of("code", 7L),
                            scenario == JoinScenario.NATIVE_PRIOR ? Map.of("code", 7.0f) : Map.of("code", 8L));
                    assertThat(calls).isEmpty();
                } else if (acknowledged) {
                    if (ackOwner) {
                        var owner = new Document("value", ownerIdentity);
                        if (scenario == JoinScenario.ACK_REVISION)
                            owner.append("active", true).append("revision", beforeTakeover.prefix() + 2);
                        else owner.append("active", new Document("$exists", false));
                        assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).countDocuments(owner)).isOne();
                    }
                    assertThat(targetRows).containsExactlyElementsOf(
                            Collections.nCopies(countedOwner ? 2 : 1, Map.of("code", 7L)));
                    assertThat(calls).isEmpty();
                } else if (scenario.damaged() || scenario.damagedIntent() || scenario.pendingNumber()) {
                    assertThat(targetRows).isEmpty();
                    assertThat(calls).isEmpty();
                }
                assertThat(saved.recoveryInput(factId)).isEqualTo(image);
                assertThat(privateState.fact(factId)).isNull();
                assertThat(totals).isEmpty();
                assertPinned.run();
                    return;
            }
            var fact = Map.<String, Object>of("code", 7);
            org.mockito.Mockito.doThrow(new IllegalStateException("interrupt")).doCallRealMethod()
                    .when(privateState).putFact("41", fact);
            assertThatThrownBy(() -> load.fact("41", fact))
                    .hasMessage("interrupt");
            assertThatThrownBy(() -> results.finishScan(scan)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> prepared.acknowledge(scan, (chain, position) -> {}))
                    .isInstanceOf(TapstateException.class);
            assertPinned.run();
            assertThat(io.tapstate.runtime.engine.join.JoinStateEncoding.decodeRow(results.recoveryInput("41")))
                    .isEqualTo(fact);
            assertThat(load.beginScan()).isGreaterThan(scan);
            assertThat(privateState.fact("41")).isEqualTo(fact);
            var ready = controls.load(id).orElseThrow();
            var concurrent = new SrsReplicaControl.Write("concurrent-write", 0);
            var writing = ready.beginWrite("job", concurrent);
            assertThat(controls.replace(ready, writing)).isTrue();
            onBlockedRead.set(() -> {
                assertPinned.run();
                assertThat(controls.replace(writing, writing.rejectWrite("job", concurrent))).isTrue();
            });
            assertThat(load.fact("41", fact)).isTrue();
            assertThat(onBlockedRead.get()).isNull();
            assertThat(load.fact("42", fact)).isTrue();
            assertThat(load.fact("43", Map.of("code", 99))).isTrue();
            var reverse = prepared.matches().references(Map.of("code", 7.0), true).get("c");
            var miss = prepared.matches().references(Map.of("code", 99L), true).get("c");
            assertThat(privateState.indexPage("c", reverse, 0)).containsExactly("41", "42");
            assertThat(privateState.indexPage("c", miss, 0)).containsExactly("43");
            long next = results.startScan().scan();
            assertThat(load.fact("42", fact)).isTrue();
            load.covered(next);
            assertThat(privateState.fact("41")).isNull();
            assertThat(privateState.fact("43")).isNull();
            assertThat(privateState.fact("42")).isEqualTo(fact);
            assertThat(privateState.indexPage("c", reverse, 0)).containsExactly("42");
            assertThat(privateState.indexPage("c", miss, 0)).isEmpty();
            assertThat(totals).containsExactly(2L, 2L, 2L, 4L, 4L, 2L);
            assertPinned.run();
            var runId = "join-load";
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), runId,
                    Map.of("t1", List.of("writer"), "t2", List.of("writer")), run.originalClaim())).isTrue();
            var ack = new io.tapstate.runtime.engine.SinkAck() {
                @Override public void advance(String chainName, ChainPosition position) {
                    throw new AssertionError("unexpected CDC progress");
                }

                @Override public void bounded(String stream, SourceOrder order, WorkloadClaimFence claim) {
                    assertThat(claim).isEqualTo(run.originalClaim());
                    assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), runId, stream,
                            "writer", new WriterProgress(order, null), claim)).isTrue();
                }
            };
            prepared.acknowledge(next, ack);
            assertThat(consumers.progress(run.context()).orElseThrow().cursor().snapshotCompletedTables())
                    .containsExactlyInAnyOrder("t1", "t2");
            load.close();
            assertThat(cleanup).hasSize(1);
            // Lose the first process after publishing the bound, before its cleanup can run.
            var replay = io.tapstate.adapters.mongostore.SystemCollections.CACHE_JOIN_REPLAY.on(f.database);
            assertThat(replay.countDocuments()).isPositive();
            signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
            var restart = submitted.get();
            var resumedCleanup = new ArrayList<Runnable>();
            try (var resumed = restart.open(sinks, resumedCleanup::add, privateState)) {
                assertThat(resumed.beginScan()).isEqualTo(next);
                resumedCleanup.forEach(Runnable::run);
                assertThat(replay.countDocuments()).isZero();
                assertThat(restart.prepared().results().checkpoint().complete()).isTrue();
                assertThat(restart.prepared().results().reclaim()).isZero();
                assertThat(privateState.fact("42")).isEqualTo(fact);
                var moved = verifyReplayedFactChanges(restart.prepared(), resumed, privateState, totals, id,
                        f.database.getCollection(reserved.collection()));
                if (scenario == JoinScenario.REPLAY) {
                    var changes = new JoinReplicaChanges(restart.prepared(), resumed, privateState, "o", List.of("id"),
                            row -> row.get("id").toString(), () -> {});
                    changes.accept(moved);
                    assertThat(totals.getLast()).isEqualTo(1L);
                    assertThat(restart.prepared().results().openEvent()).isEmpty();
                    return;
                }
                var ring = SrsRingbuffer.ringName(f.chain(), "t2");
                f.stores.log().store(ring, 2, new SrsLogRecord("move", Op.UPDATE, 8L,
                        null, moved.after(), 0, f.capture, 1, moved.rowDelta()));
                assertThat(restart.prepared().results().beginEvent(
                        new MongoJoinResultStore.Event("t2", 1, 2), -1)).isTrue();
            }
            signAndSubmit(open.get().orElseThrow().results(), destination.contract(), expires, issuer, signer);
            var takeover = submitted.get();
            try (var recovered = takeover.open(sinks, cleanup::add, privateState)) {
                var changes = new JoinReplicaChanges(takeover.prepared(), recovered, privateState, "o", List.of("id"),
                        row -> row.get("id").toString(), () -> {});
                var retained = changes.interrupted().orElseThrow();
                assertThat(retained.before()).isNull();
                recovered.beginScan();
                changes.accept(retained);
                assertThat(totals.getLast()).isEqualTo(1L);
                assertThat(takeover.prepared().results().openEvent()).isEmpty();
            }
        });
    }

    private static void assertKeyConflict(TapstateException failure) {
        assertThat(failure.code().code()).isEqualTo("TS0060003");
        assertThat(failure.args()).containsOnly(Map.entry("connector", "demo"),
                Map.entry("table", "physical"), Map.entry("detail", "target key equivalence conflict"));
    }

    private static void assertUnreadableResult(TapstateException failure, SrsConsumerRun run) {
        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
        assertThat(failure.args()).containsOnly(Map.entry("id", run.scope().pipelineId()),
                Map.entry("field", "join-results"));
    }

    private static void assertOwnerConflict(TapstateException failure, SrsConsumerRun run) {
        assertThat(failure.code()).isEqualTo(IoError.JOIN_RESULT_KEY_CONFLICT);
        assertThat(failure.args()).containsExactly(Map.entry("pipeline", run.scope().pipelineId()));
    }

    private static Map<String, Object> factImage(TapCodecsRegistry codecs, Map<String, Object> fields) {
        var event = TapInsertRecordEvent.create().table("t1").after(fields);
        return TapEventCodec.decodeChange(event, codecs, Map.of()).after();
    }

    private static Function<Object, Map<String, Object>> amountReader(TapCodecsRegistry codecs) {
        return amount -> factImage(codecs, Map.of("code", 7L, "amount", amount));
    }

    private static void signAndSubmit(MongoJoinResultStore store, String contract, long expires,
            KeyPair issuer, Signature signer) throws Exception {
        signer.initSign(issuer.getPrivate());
        signer.update(store.prepare(contract, "allocation", expires));
        store.submit(contract, signer.sign());
    }

    private static void verifyTerminal(Fixture f, io.tapstate.core.sql.JoinPlan plan,
            JoinReplicaPreparation.Authorized admission, io.tapstate.adapters.pdk.PdkSinkPort sinks,
            JoinStores state, Envelope event, JoinScenario scenario) throws Exception {
        JoinReplicaSink.Admission prepare = (step, sql, inputs, target, guard) -> Optional.of(admission);
        var run = f.run;
        var pipeline = run.scope().pipelineId();
        var destination = admission.target();
        var config = new com.hazelcast.config.Config().setClusterName("join-diagnostic-" + UUID.randomUUID());
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.getSerializationConfig().addSerializerConfig(new com.hazelcast.config.SerializerConfig()
                .setTypeClass(Envelope.class).setImplementation(new io.tapstate.runtime.engine.EnvelopeSerializer()));
        var member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
        try {
            var authorization = Mockito.mock(ExecutionAuthorization.class);
            Mockito.when(authorization.require(new ExecutionFence(run.scope(), run.originalClaim())))
                    .thenReturn(run.originalClaim());
            member.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
            member.getUserContext().put(JoinReplicaSink.STORE, prepare);
            var sink = Mockito.mock(PdkSinkWriterFactory.class);
            Mockito.when(sink.config()).thenReturn(destination.config());
            Mockito.when(sink.targets()).thenReturn(Map.of("join", destination.table()));
            Mockito.when(sink.joinPort(member)).thenReturn(sinks);
            var factory = new JoinReplicaSink("join", plan, List.of("id"), admission.prepared().inputs(),
                    (hz, name, step) -> state, sink, destination.bindingFingerprint());
            member.getUserContext().put("join.writer", factory.getEx());
            member.getUserContext().put("join.event", event);
            var dag = new com.hazelcast.jet.core.DAG();
            boolean empty = scenario == JoinScenario.EMPTY;
            var facts = dag.newVertex("facts", () -> new JoinEvent(empty ? "t1" : null)).localParallelism(1);
            var dimensions = dag.newVertex("dimensions", () -> empty ? new JoinEvent("t2") : new com.hazelcast.jet.core.AbstractProcessor() {})
                    .localParallelism(1);
            JoinStoresBinding snapshot = new io.tapstate.runtime.engine.join.ReplicaSnapshotInputs(
                    JoinStoresBinding.onTheCluster(), Map.of("t1", 1L, "t2", 1L));
            var gather = io.tapstate.runtime.engine.join.JoinDag.attach(dag, plan, pipeline, "join",
                    List.of("id"), Map.of("c", List.of("id")), name -> List.of(name.equals("o") ? facts : dimensions),
                    vertex -> 0, snapshot, io.tapstate.runtime.engine.join.DimensionRowDisplacedAlert.NONE,
                    new io.tapstate.runtime.engine.NodeWidth("join", 0, 1, null),
                    ChainAxes.assign(List.of("t1", "t2")),
                    name -> List.of(name.equals("o") ? "t1" : "t2"));
            var writer = dag.newVertex("serve.test", new JoinWriterSupplier(empty)).localParallelism(1);
            dag.edge(com.hazelcast.jet.core.Edge.between(gather, writer));
            var engine = new io.tapstate.runtime.engine.Engine(member);
            engine.submit(pipeline, dag);
            var end = org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(
                    () -> member.getJet().getJob(pipeline).getStatus(),
                    status -> status == JobStatus.FAILED
                            || status == JobStatus.COMPLETED);
            assertThat(end).isEqualTo(JobStatus.FAILED);
            var fact = engine.failureFactOf(pipeline).orElseThrow();
            var failure = PipelineFailures.of(pipeline, fact.cause(), fact.diagnostic(), fact.publicFailure());
            var states = f.domain.pipelineStates(run.scope(), run.originalClaim(), () -> {});
            states.fail(pipeline, states.read(pipeline).orElseThrow().epoch(), Instant.now(), failure);
            var terminal = SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first()
                    .get("terminalFailure", Document.class);
            if (scenario == JoinScenario.MISSING_CHANGE || scenario == JoinScenario.MISSING_DIMENSION
                    || scenario == JoinScenario.MISSING_RECORD || scenario == JoinScenario.WRONG_EPOCH) {
                assertThat(terminal.getString("code")).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE.code());
                assertThat(terminal.get("params", Document.class)).containsOnly(Map.entry("chain", f.chain()));
            } else if (scenario == JoinScenario.OFFSET_ASSOCIATION) {
                assertThat(terminal.getString("code")).isEqualTo(IoError.DOCUMENT_INVALID.code());
                assertThat(terminal.get("params", Document.class)).containsOnly(
                        Map.entry("id", pipeline), Map.entry("field", "join-association-key"));
                assertThat(terminal.toString()).doesNotContain("07:45:12", "+05:45");
            } else if (scenario.name().endsWith("_ROLLBACK") || scenario.variantRead()) {
                var expected = switch (scenario) {
                    case STORE_ROLLBACK, SUCCESS_ROLLBACK, VARIANT_READ, CLEAR_READ -> IoError.STORE_UNAVAILABLE.code();
                    case UNAUTHORIZED_ROLLBACK -> IoError.STORE_UNAUTHORIZED.code();
                    case AUTH_ROLLBACK -> EngineError.EXECUTION_NOT_AUTHORIZED.code();
                    case CLAIM_ROLLBACK -> IoError.WORKLOAD_CLAIM_FENCED.code();
                    case RECEIPT_ROLLBACK -> ConnectorError.TARGET_IDENTITY_CHECK_FAILED.code();
                    default -> IoError.JOIN_TARGET_UNPROVEN.code();
                };
                assertThat(terminal.getString("code")).isEqualTo(expected);
                var params = terminal.get("params", Document.class);
                if (scenario == JoinScenario.CLAIM_ROLLBACK || scenario == JoinScenario.UNAUTHORIZED_ROLLBACK)
                    assertThat(params).isEmpty();
                else if (scenario == JoinScenario.STORE_ROLLBACK || scenario == JoinScenario.SUCCESS_ROLLBACK
                        || scenario.variantRead())
                    assertThat(params).containsOnly(Map.entry("detail", "MongoTimeoutException"));
                else if (scenario == JoinScenario.RECEIPT_ROLLBACK)
                    assertThat(params).containsOnly(Map.entry("connector", "demo"), Map.entry("table", "physical"),
                            Map.entry("detail", "missing target write receipt"));
                else assertThat(params).containsOnly(Map.entry("pipeline", pipeline));
                assertThatThrownBy(member.getJet().getJob(pipeline)::join)
                        .satisfies(error -> assertThat(Throwables.getStackTrace(error))
                                .contains(expected).doesNotContain("private-rollback-record"));
                assertThat(terminal.toString()).doesNotContain("private-rollback-record");
            } else if (scenario == JoinScenario.TARGET_REFUSAL || scenario == JoinScenario.NATIVE_KEY
                    || scenario.evictedKey() || scenario == JoinScenario.NATIVE_PRIOR) {
                assertThat(terminal.getString("code")).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED.code());
                assertThat(terminal.get("params", Document.class)).containsOnly(Map.entry("connector", "demo"),
                        Map.entry("table", "physical"), Map.entry("detail", "target key equivalence conflict"));
                assertThat(terminal.toString()).doesNotContain("private-target-record", "private-password");
            } else if (scenario.damaged() || scenario.damagedIntent()) {
                assertThat(terminal.toString()).doesNotContain("private-row", "private-count", "private-flag");
                assertThat(terminal.getString("code")).isEqualTo("TS0480004");
                assertThat(terminal.get("params", Document.class)).containsOnly(
                        Map.entry("id", pipeline), Map.entry("field", "join-results"));
            } else if (scenario == JoinScenario.OVERSIZED || scenario == JoinScenario.OVERSIZED_CHANGE
                    || scenario == JoinScenario.OVERSIZED_UPDATE || scenario == JoinScenario.KEYED_LIMIT || scenario == JoinScenario.DUPLICATED) {
                assertThat(terminal.getString("code")).isEqualTo(IoError.DOCUMENT_TOO_LARGE.code());
                assertThat(terminal.get("params", Document.class)).containsExactly(Map.entry("id", pipeline));
            } else if (scenario.lookupFails()) {
                assertThat(terminal.getString("code")).isEqualTo(ConnectorError.WRITE_FAILED.code());
                assertThatThrownBy(member.getJet().getJob(pipeline)::join)
                        .satisfies(error -> assertThat(Throwables.getStackTrace(error))
                                .contains(ConnectorError.WRITE_FAILED.code())
                                .doesNotContain("private-password", "private-target-record"));
                assertThat(terminal.get("params", Document.class)).containsOnly(
                        Map.entry("connector", "demo"), Map.entry("detail", "Join target operation failed"));
                assertThat(terminal.toString()).doesNotContain("private-password", "private-target-record");
            } else if (scenario.pendingNumber() || scenario == JoinScenario.COMPUTED) {
                var expected = scenario.integer()
                        ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT;
                assertThat(terminal.getString("code")).isEqualTo(expected.code());
                assertThat(terminal.get("params", Document.class)).containsExactly(Map.entry("targetType", "Decimal128"));
                assertThat(terminal.toString()).doesNotContain(BigInteger.TEN.pow(34).add(BigInteger.ONE).toString());
            } else {
                var expected = switch (scenario) {
                    case COLLISION -> IoError.JOIN_TARGET_UNPROVEN;
                    case CAPACITY -> IoError.JOIN_STAGING_CAPACITY;
                    default -> throw new AssertionError(scenario);
                };
                assertThat(terminal.getString("code")).isEqualTo(expected.code());
                assertThat(terminal.get("params", Document.class)).containsExactly(Map.entry("pipeline", pipeline));
            }
        } finally {
            member.shutdown();
        }
    }

    private static final class JoinEvent extends com.hazelcast.jet.core.AbstractProcessor {
        private final String stream;
        private Object row;
        JoinEvent(String stream) { this.stream = stream; }
        @Override protected void init(Context context) {
            row = stream == null ? context.hazelcastInstance().getUserContext().get("join.event")
                    : new com.hazelcast.jet.core.Watermark(FrontierOrders.pack(stream, SourceOrder.snapshotRow(1)),
                            ChainAxes.assign(List.of("t1", "t2")).axisOf(stream));
        }
        @Override public boolean complete() { return tryEmit(row); }
    }

    private static final class JoinWriterSupplier implements com.hazelcast.jet.core.ProcessorSupplier {
        private final boolean empty;
        JoinWriterSupplier(boolean empty) { this.empty = empty; }
        private transient SinkWriter writer;
        @Override public void init(Context context) {
            writer = (SinkWriter) context.hazelcastInstance().getUserContext().get("join.writer");
        }
        @Override public Collection<? extends com.hazelcast.jet.core.Processor> get(int count) {
            return List.of(empty ? io.tapstate.runtime.engine.JoinSnapshotProbe.processor(writer,
                    ChainAxes.assign(List.of("t1", "t2"))) : new io.tapstate.runtime.engine.SinkProcessor(writer, 1, 1));
        }
    }

    private static Envelope verifyReplayedFactChanges(JoinReplicaPreparation prepared, JoinReplicaFullLoad resumed,
            io.tapstate.runtime.engine.join.JoinStores state, List<Long> targetCounts, SrsReplicaId dimension,
            com.mongodb.client.MongoCollection<Document> replicaRows) {
        var change = new JoinReplicaChanges(prepared, resumed, state, "o", List.of("id"),
                row -> row.get("id").toString(), () -> {});
        var newRow = Map.<String, Object>of("id", 44, "code", 7, "unchanged", "kept", "scratch", "remove");
        var inserted = Envelope.insert(1L, "t1", newRow, null).withOrder(new SourceOrder(1, 0));
        change.accept(inserted);
        assertThat(state.fact("44")).isEqualTo(newRow);
        assertThat(targetCounts.getLast()).isEqualTo(4L);
        int afterInsert = targetCounts.size();
        change.accept(inserted);
        assertThat(targetCounts).hasSize(afterInsert);

        var key = Map.<String, Object>of("id", 44);
        var sparse = Envelope.update(2L, "t1", key, Map.of("id", 44, "code", 99), null)
                .withOrder(new SourceOrder(1, 1))
                .withRowDelta(new io.tapstate.core.event.RowDelta("id", List.of("code"), List.of("scratch"), false));
        change.accept(sparse);
        assertThat(state.fact("44")).containsExactlyInAnyOrderEntriesOf(
                Map.of("id", 44, "code", 99, "unchanged", "kept"));
        assertThat(targetCounts.getLast()).isEqualTo(2L);

        change.accept(Envelope.delete(3L, "t1", key, null).withOrder(new SourceOrder(1, 2)));
        assertThat(state.fact("44")).isNull();
        assertThat(state.fact("42")).containsEntry("code", 7);
        assertThat(prepared.results().openEvent()).isEmpty();
        var gap = Envelope.insert(5L, "t1", newRow, null).withOrder(new SourceOrder(1, 4));
        assertThatThrownBy(() -> change.accept(gap)).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.JOIN_TARGET_UNPROVEN));
        assertThat(state.fact("44")).isNull();
        assertThat(targetCounts.getLast()).isEqualTo(2L);
        return verifyChangedDimension(change, prepared.controls(), dimension, replicaRows, targetCounts);
    }

    private static Envelope verifyChangedDimension(JoinReplicaChanges change, SrsReplicaControlStore controls,
            SrsReplicaId dimension, com.mongodb.client.MongoCollection<Document> replicaRows, List<Long> targetCounts) {
        var ready = controls.load(dimension).orElseThrow();
        var update = new SrsReplicaControl.Write("move-join-key", 0L);
        var pending = ready.beginWrite(ready.writer(), update);
        assertThat(controls.replace(ready, pending)).isTrue();
        assertThat(replicaRows.updateOne(new Document("_id", 1),
                new Document("$set", new Document("code", 99))).getModifiedCount()).isOne();
        var applied = pending.confirmWrite(ready.writer(), update);
        assertThat(controls.replace(pending, applied)).isTrue();
        // The original event lacks the old join field. Full coverage-key replay must still retract its match.
        change.accept(Envelope.update(6L, "t2", Map.of("id", 1), Map.of("id", 1, "code", 99), null)
                .withOrder(new SourceOrder(1, 0)));
        assertThat(targetCounts.getLast()).isEqualTo(1L);

        var insert = new SrsReplicaControl.Write("join-key-returned", 1L);
        var next = applied.beginWrite(ready.writer(), insert);
        assertThat(controls.replace(applied, next)).isTrue();
        replicaRows.insertOne(new Document("_id", 3).append("code", 7));
        assertThat(controls.replace(next, next.confirmWrite(ready.writer(), insert))).isTrue();
        change.accept(Envelope.insert(7L, "t2", Map.of("id", 3, "code", 7), null)
                .withOrder(new SourceOrder(1, 1)));
        assertThat(targetCounts.getLast()).isEqualTo(2L);

        var returned = controls.load(dimension).orElseThrow();
        var moved = new SrsReplicaControl.Write("move-without-before", 2L);
        var moving = returned.beginWrite(returned.writer(), moved);
        assertThat(controls.replace(returned, moving)).isTrue();
        assertThat(replicaRows.updateOne(new Document("_id", 3),
                new Document("$set", new Document("code", 99))).getModifiedCount()).isOne();
        assertThat(controls.replace(moving, moving.confirmWrite(returned.writer(), moved))).isTrue();
        return Envelope.update(8L, "t2", null, Map.of("id", 3, "code", 99), null)
                .withRowDelta(new io.tapstate.core.event.RowDelta("id", List.of("code"), List.of()))
                .withOrder(new SourceOrder(1, 2));
    }

    @Test void aFreshArrivalReceiptSkipsItsDuplicateReadAndStillPinsBeforeRows() throws Exception {
        withFixture(f -> {
            var runtime = f.domain.runtimeSrs(f.run.cacheScope(), () -> {});
            SrsStoreViews views = (scope, guard) -> { assertThat(scope).isEqualTo(f.run.cacheScope()); guard.run(); return runtime; };
            SrsConsumerProgress observed;
            long sampleCommands;
            try (var diagnostic = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                observed = runtime.consumers().progress(f.run.context()).orElseThrow();
                sampleCommands = commands(diagnostic);
            }
            long ordinaryCommands;
            try (var diagnostic = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                var ordinary = new SrsSnapshotPreparation(views, f.run, Map.of("t1", "ring-t1", "t2", "ring-t2"), 7, () -> {});
                ordinaryCommands = commands(diagnostic);
                ordinary.close();
            }
            System.out.println("SNAPSHOT_PROGRESS_BASE ordinary=" + ordinaryCommands + " sampled_progress=" + sampleCommands);
            SrsSnapshotPreparation owner;
            long reusedCommands;
            try (var diagnostic = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                owner = sampledOwner(f, observed, views);
                reusedCommands = commands(diagnostic);
            }
            System.out.println("SNAPSHOT_PROGRESS ordinary=" + ordinaryCommands + " supplied=" + reusedCommands + " saved=" + (ordinaryCommands - reusedCommands));
            assertThat(sampleCommands).isPositive();
            assertThat(ordinaryCommands - reusedCommands).isGreaterThanOrEqualTo(2);
            var port = f.port().withSnapshotPreparation((request, seam, actual) -> {
                assertThat(f.count("reads")).isZero();
                f.publish(actual, false);
                owner.prepare(request, seam, actual);
                assertThat(f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot()).isEqualTo(owner.accepted());
                f.flag("pinned").set(true);
            });
            var loaded = new ArrayList<String>();
            try (var load = SnapshotPhase.openPrepared(port, f.config(), owner)) {
                load.read(row -> { throw new AssertionError("fixture is empty"); }, loaded::add);
            }
            assertThat(loaded).containsExactly("t1", "t2");
            assertThat(f.count("earlyReads")).isZero();
            assertThat(f.count("reads")).isEqualTo(2);
        });
    }

    @Test void arrivalCannotReadWhenTheConsumerProgressHasAdvanced() throws Exception {
        assertStaleArrivalRefused("progress");
    }

    @Test void arrivalCannotPinWhenTheTableMembershipHasChanged() throws Exception {
        assertStaleArrivalRefused("membership");
    }

    @Test void arrivalCannotReadWithAnExpiredOwner() throws Exception {
        assertStaleArrivalRefused("expired");
    }

    @Test void arrivalCannotReadAfterTheOwnerHasBeenReplaced() throws Exception {
        assertStaleArrivalRefused("owner");
    }

    private void assertStaleArrivalRefused(String change) throws Exception {
        withFixture(-1L, change.equals("owner"), f -> {
            var runtime = f.domain.runtimeSrs(f.run.cacheScope(), () -> {});
            SrsStoreViews views = (scope, guard) -> { guard.run(); return runtime; };
            var observed = runtime.consumers().progress(f.run.context()).orElseThrow();
            var owner = sampledOwner(f, observed, views);
            if (change.equals("progress")) assertThat(f.stores.consumers().advanceReadSequence(f.run.context(),
                    f.run.membershipRevision(), "t1", 1, f.run.originalClaim())).isTrue();
            else if (change.equals("membership")) f.stores.consumers().attach(f.run.context(), f.run.membershipRevision(),
                    Set.of("t1", "t2"), f.run.originalClaim()).orElseThrow();
            else {
                var claims = f.domain.workloadClaims(f.run.cacheScope());
                var original = claims.read(f.run.originalClaim().key()).orElseThrow().claim();
                if (change.equals("expired")) {
                    assertThat(claims.renew(original, Duration.ofMillis(100))).isPresent();
                    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
                    while (claims.read(original.key()).orElseThrow().leased() && System.nanoTime() < deadline) Thread.sleep(10);
                    assertThat(claims.read(original.key()).orElseThrow().leased()).isFalse();
                } else {
                    assertThat(claims.release(original)).isTrue();
                    assertThat(claims.acquirePipeline(f.run.scope(), new WorkloadOwner("replacement-node", "replacement-boot"),
                            original.topologyRevision(), Duration.ofMinutes(2)).acquired()).isTrue();
                }
            }
            var port = f.port().withSnapshotPreparation((request, seam, actual) -> {
                f.publish(actual, false);
                owner.prepare(request, seam, actual);
                f.flag("pinned").set(true);
            });
            assertThatThrownBy(() -> SnapshotPhase.openPrepared(port, f.config(), owner)).isInstanceOf(TapstateException.class);
            assertThat(f.count("reads")).isZero();
            assertThat(f.count("earlyReads")).isZero();
        });
    }

    private static long commands(io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope scope) {
        return ((Number) ((Map<?, ?>) scope.snapshot().get("mongo")).get("started")).longValue();
    }

    private static SrsSnapshotPreparation sampledOwner(Fixture f, SrsConsumerProgress observed, SrsStoreViews views) throws Exception {
        var constructor = SrsSnapshotPreparation.class.getDeclaredConstructor(SrsStoreViews.class, SrsConsumerRun.class,
                Map.class, long.class, Runnable.class, SrsFreshFullPreparation.class, Instant.class, SrsConsumerProgress.class);
        constructor.setAccessible(true);
        try { return constructor.newInstance(views, f.run, Map.of("t1", "ring-t1", "t2", "ring-t2"),
                7, (Runnable) () -> {}, null, Instant.EPOCH, observed); }
        catch (java.lang.reflect.InvocationTargetException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw failure;
        }
    }

    @Test void exactSessionModelsAndConsumerPinCommitBeforeTheConnectorReadsEitherTable() throws Exception {
        withFixture(f -> {
            var owner = f.owner(); var calls = new AtomicInteger(); var sampled = new AtomicReference<String>(); var port = f.port().withSnapshotPreparation((request,seam,actual) -> {
                calls.incrementAndGet(); sampled.set(seam.token()); assertThat(f.count("reads")).isZero(); f.publish(actual,false);
                owner.prepare(request,seam,actual);
                var pin = f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot();
                assertThat(pin).isEqualTo(owner.accepted());
                f.flag("pinned").set(true);
            });
            var loaded = new ArrayList<String>();
            try (var load = SnapshotPhase.openPrepared(port,f.config(),owner)) {
                assertThat(load.tailSeam()).isEqualTo(sampled.get()); assertThat(load.read(row -> { throw new AssertionError("fixture is empty"); },loaded::add)).isZero();
            }
            assertThat(calls).hasValue(1); assertThat(loaded).containsExactly("t1","t2");
            assertThat(f.count("reads")).isEqualTo(2); assertThat(f.count("earlyReads")).isZero();
            assertThat(f.count("inits")).isOne(); assertThat(f.count("discoveries")).isOne(); assertThat(f.count("stops")).isOne();
            var progress = f.stores.consumers().progress(f.run.context()).orElseThrow();
            assertThat(progress.snapshot().models()).hasSize(2); assertThat(progress.cursor().snapshotCompletedTables()).isEmpty();
            for (var key : progress.snapshot().models().values()) {
                var model = f.stores.models().require(key); assertThat(key.modelVersion()).isZero();
                assertThat(model.table().primaryKey()).containsExactly("session_id");
                assertThat(model.table().indexes()).extracting(SourceIndex::name).containsExactly("idx_session");
            }
        });
    }
    @ParameterizedTest @ValueSource(strings={"schema","revision"})
    void aModelMismatchOrOriginalProgressConflictStopsTheConnectorBeforeItsFirstRow(String refusal) throws Exception {
        withFixture(f -> {
            var owner = f.owner();
            if (refusal.equals("revision")) assertThat(f.stores.consumers().advanceReadSequence(f.run.context(),f.run.membershipRevision(),"t1",1,f.run.originalClaim())).isTrue();
            var port = f.port().withSnapshotPreparation((request,seam,actual) -> {
                f.publish(actual,refusal.equals("schema")); owner.prepare(request,seam,actual); f.flag("pinned").set(true);
            });
            assertThatThrownBy(() -> SnapshotPhase.openPrepared(port,f.config(),owner)).isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
            assertThat(f.count("reads")).isZero(); assertThat(f.count("stops")).isOne();
            assertThat(f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot()).isNull();
        });
    }
    @Test void nativeProducerPublishesActualModelsBeforeWriteThroughAndKeepsQuietTableCheckpoint() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var writer = writer(f,member,1); var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = writer.start(f.port().withStreamPreparation(writer::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.present(),health)) {
                    streamEnded(f,health);
                    var checkpoint = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                    assertThat(checkpoint.position().token()).isNotBlank();
                    assertThat(checkpoint.tables().get("t1").sequence()).isZero();
                    assertThat(checkpoint.tables().get("t2").sequence()).isEqualTo(-1);
                    var recorded = f.stores.log().load(io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),0).orElseThrow();
                    var key = checkpoint.tables().get("t1").model();
                    var actual = f.stores.models().requireEvent(key,io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),0,recorded.captureFence());
                    assertThat(actual.table().fields()).extracting(SourceField::name).containsExactly("session_id");
                    assertThat(recorded.epoch()).isEqualTo(1); assertThat(recorded.schemaVer()).isZero();
                }
                assertThat(f.count("streams")).isOne(); assertThat(f.count("stops")).isOne();
            } finally { member.shutdown(); }
        });
    }
    @Test void nativeSnapshotPublishesAndPinsItsActualModelsBeforeCdcUsesItsOwnSessionReceipt() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var writer = writer(f,member,1);
                var pin = new SrsSnapshotPreparation(f.domain,f.run,Map.of("t1",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),
                        "t2",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t2")),1,() -> {});
                var port = f.port().withSnapshotPreparation((request,seam,actual) -> {
                    writer.prepareSnapshotTables(actual); pin.prepare(request,seam,actual); f.flag("pinned").set(true);
                }).withStreamPreparation(writer::prepare);
                String seam;
                try (var load = SnapshotPhase.openPrepared(port,f.config(),pin)) {
                    seam = load.tailSeam();
                    assertThat(f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot().sourcePosition()).isEqualTo(seam);
                    assertThat(load.read(row -> {throw new AssertionError("empty fixture");},table -> {})).isZero();
                }
                var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = writer.start(port,f.config(),io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(seam)),health)) {
                    streamEnded(f,health);
                    assertThat(((AtomicReference<?>)f.state.get("streamOffset")).get()).isEqualTo("actual-session-seam");
                    assertThat(f.stores.chains().load(f.chain()).orElseThrow().checkpoint().tables().get("t1").sequence()).isZero();
                }
                assertThat(f.count("reads")).isEqualTo(2); assertThat(f.count("earlyReads")).isZero();
                assertThat(f.count("streams")).isOne(); assertThat(f.count("stops")).isEqualTo(2);
            } finally { member.shutdown(); }
        });
    }
    @Test void nativeProducerReopensAtOriginalSourceTokenAndKeepsOldEventModelBindings() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var first = writer(f,member,1); var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = first.start(f.port().withStreamPreparation(first::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.present(),health)) { streamEnded(f,health); }
                var before = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                assertThat(f.stores.chains().openEpoch(f.chain(),1,f.capture).orElseThrow()).isEqualTo(2);
                f.state.put("streamEnded",new java.util.concurrent.CountDownLatch(1));
                var second = writer(f,member,2); var nextHealth = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = second.start(f.port().withStreamPreparation(second::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(before.position().token())),nextHealth)) {
                    streamEnded(f,nextHealth);
                    assertThat(((AtomicReference<?>) f.state.get("streamOffset")).get()).isEqualTo("stream-offset");
                    var after = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                    assertThat(after.tables().get("t1").sequence()).isEqualTo(1);
                    assertThat(after.tables().get("t2").sequence()).isEqualTo(-1);
                    String ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1");
                    var oldEvent = f.stores.log().load(ring,0).orElseThrow(); var newEvent = f.stores.log().load(ring,1).orElseThrow();
                    assertThat(oldEvent.epoch()).isEqualTo(1); assertThat(newEvent.epoch()).isEqualTo(2);
                    assertThat(f.stores.models().requireEvent(before.tables().get("t1").model(),ring,0,oldEvent.captureFence()).key().captureEpoch()).isEqualTo(1);
                    assertThat(f.stores.models().requireEvent(after.tables().get("t1").model(),ring,1,newEvent.captureFence()).ddlSequence()).isEqualTo(1);
                }
            } finally { member.shutdown(); }
        });
    }
    @Test void nativeTailReplaysFromTheLastSavedPositionThenFlushesTheNewPrefix() throws Exception {
        withFixture(f -> {
            String chain = f.chain();
            String ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(chain, "t1");
            var scope = new CacheBusinessScope(f.run.scope().clusterId(), f.run.scope().bindingVersion(), f.run.scope().cacheIncarnation());
            var firstMember = member(f.stores.log());
            String resumeAt;
            try (var unit = new io.tapstate.runtime.srs.NativeSrsCaptureRunUnit(scope, f.stores, firstMember)) {
                f.stores.chains().requestTables(chain, Set.of("t1", "t2"), f.capture);
                assertThat(f.stores.chains().publishServingTables(chain, 1, Set.of("t1", "t2"), f.capture)).isTrue();
                var opened = f.stores.chains().load(chain).orElseThrow();
                var port = f.port();
                var tail = unit.startTail(scope, opened, f.capture, f.config(), io.tapstate.spi.capture.CaptureStart.present(),
                        writer -> port.withStreamPreparation(writer::prepare), () -> {});
                streamEnded(f, tail.health());
                assertThat(f.stores.log().load(ring, 0)).isPresent();
                var saved = f.stores.chains().load(chain).orElseThrow().checkpoint();
                assertThat(saved.tables().get("t1").sequence()).isEqualTo(-1);
                resumeAt = saved.position().token();
                // Abort the original tail before its timer saves the pending source token.
                tail.close();
            } finally { firstMember.shutdown(); }

            var nextMember = member(f.stores.log());
            try (var unit = new io.tapstate.runtime.srs.NativeSrsCaptureRunUnit(scope, f.stores, nextMember)) {
                assertThat(f.stores.chains().openEpoch(chain, 1, f.capture)).hasValue(2);
                assertThat(f.stores.chains().publishServingTables(chain, 2, Set.of("t1", "t2"), f.capture)).isTrue();
                f.state.put("streamEnded", new java.util.concurrent.CountDownLatch(1));
                var opened = f.stores.chains().load(chain).orElseThrow();
                assertThat(opened.resumeToken()).isEqualTo(resumeAt);
                var start = io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(resumeAt));
                var port = f.port();
                try (var tail = unit.startTail(scope, opened, f.capture, f.config(), start,
                        writer -> port.withStreamPreparation(writer::prepare), () -> {})) {
                    streamEnded(f, tail.health());
                    assertThat(((AtomicReference<?>) f.state.get("streamOffset")).get()).isEqualTo("actual-session-seam");
                    var first = f.stores.log().load(ring, 0).orElseThrow();
                    var replayed = f.stores.log().load(ring, 1).orElseThrow();
                    assertThat(replayed.after()).isEqualTo(first.after());
                    assertThat(replayed.epoch()).isEqualTo(2);
                    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                    SrsCaptureCheckpoint saved;
                    do {
                        assertThat(tail.health().failure()).isEmpty();
                        saved = f.stores.chains().load(chain).orElseThrow().checkpoint();
                        if (saved.tables().get("t1").sequence() == 1) break;
                        Thread.sleep(100);
                    } while (System.nanoTime() - deadline < 0);
                    assertThat(saved.tables().get("t1").sequence()).isEqualTo(1);
                    assertThat(saved.position().token()).isEqualTo(replayed.srcToken()).isNotEqualTo(resumeAt);
                }
            } finally { nextMember.shutdown(); }
        });
    }

    @Test void expiryAfterAnotherConsumerAdvancesRefusesTheOriginalWindowWithoutRetiringEvidence() throws Exception {
        withFixture(f -> {
            var run = f.run;
            var cache = run.cacheScope();
            f.domain.prepareSrsLogManagement(cache, () -> {});
            var stores = f.domain.runtimeSrs(cache, () -> {});
            var consumers = stores.consumers();
            var table = "t2";
            var ring = SrsRingbuffer.ringName(f.chain(), table);
            var tables = Set.of("t1", table);
            var models = new LinkedHashMap<String, SrsModelKey>();
            stores.chains().requestTables(f.chain(), tables, f.capture);
            for (var name : tables) {
                var model = new SrsModelKey(f.chain(), name, cache.cacheIncarnation(), 1, 0);
                var shape = new SourceTable(name, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
                stores.models().publish(new SrsModel(model, SrsRingbuffer.ringName(f.chain(), name), shape, 0), f.capture);
                models.put(name, model);
            }
            assertThat(stores.chains().publishServingTables(f.chain(), 1, tables, f.capture)).isTrue();
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(),
                    consumers.progress(run.context()).orElseThrow().revision(),
                    new SrsSnapshotPin(1, "seam", models), run.originalClaim())).isTrue();
            var original = consumers.progress(run.context()).orElseThrow();
            var holder = f.domain.nestFullLoad(run, "step", "t1", () -> {});
            holder.pin("capture", original, Map.of(table, new io.tapstate.adapters.mongostore.MongoNestFullLoadStore.Replica(1, 1)));
            var keys = List.of("A");
            var ordinal = holder.register("view", "id", keys);
            holder.dispatch("view", "id", keys);
            holder.targetConfirmed("view", "id", keys);
            var inventory = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(f.database);
            var batches = SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY.on(f.database);
            var evidence = new Document("_id.ordinal", ordinal);
            var pending = batches.find(evidence).first();
            var before = inventory.find().first();
            assertThat(before).containsEntry("settled", 0L);
            assertThat(pending).containsEntry("state", false).containsEntry("confirmed", keys);
            var peer = f.peer();
            var now = Instant.parse("2026-12-13T08:00:00Z");
            var log = stores.log();
            log.storeAll(ring, 0, List.of(
                    new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                            null, Map.of("id", 42), 0, f.capture, 1),
                    new SrsLogRecord("current", Op.INSERT, now.toEpochMilli(),
                            null, Map.of("id", 43), 0, f.capture, 1)));
            assertThat(consumers.beginWriterRun(peer.context(), peer.membershipRevision(), "peer-run",
                    Map.of(table, List.of("target-b")), peer.originalClaim())).isTrue();
            var ack = new io.tapstate.core.event.ChainPosition(new SourceOrder(1, 1), "current");
            assertThat(consumers.advanceWriter(peer.context(), peer.membershipRevision(), "peer-run", table, "target-b",
                    new WriterProgress(ack.order(), ack), peer.originalClaim())).isTrue();
            var peerPosition = consumers.progress(peer.context()).orElseThrow();
            assertThat(peerPosition.ringDoneThrough()).containsEntry(table, 1L);
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, Map.of("t1", 1, table, 1), false, f.capture).orElseThrow();
            log.trim(ring, 1, f.capture);
            assertThat(log.bounds(ring).trimmedThrough()).isEqualTo(-1);
            ScopedPipelineCaptureCoordinator.requireLoadWindow(log, ring, -1);
            log.trimExpired(f.chain(), ring, table, policy.revision(), now, f.capture);
            try (var cold = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "cold-nest-window")) {
                var reopened = cold.runtimeSrs(cache, () -> {});
                assertThat(reopened.log().bounds(ring).trimmedThrough()).isZero();
                assertThat(reopened.log().load(ring, 1)).isPresent();
                var through = reopened.consumers().progress(run.context()).orElseThrow().ringDoneThrough().get(table);
                assertThatThrownBy(() -> ScopedPipelineCaptureCoordinator.requireLoadWindow(reopened.log(), ring, through))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(io.tapstate.runtime.srs.CaptureError.SRS_RESUME_WINDOW_EXPIRED);
                            assertThat(error.args()).containsEntry("sequence", 0L).containsEntry("trimmedThrough", 0L);
                        });
                assertThat(reopened.consumers().progress(run.context())).contains(original);
                assertThat(reopened.consumers().progress(peer.context())).contains(peerPosition);
                assertThat(inventory.find().first()).isEqualTo(before);
                assertThat(batches.find(evidence).first()).isEqualTo(pending);
            }
        });
    }

    @Test void aReadyChildAtNinetyCannotSupplyTheRootPinnedAtOneHundred() throws Exception {
        withFixture(100L, false, f -> {
            var run = f.run;
            var cache = run.cacheScope();
            var consumers = f.stores.consumers();
            var table = "t2";
            String ring = SrsRingbuffer.ringName(f.chain(), table);
            var models = new LinkedHashMap<String, SrsModelKey>();
            for (String name : List.of("t1", table)) {
                var key = new SrsModelKey(f.chain(), name, cache.cacheIncarnation(), 1, 0);
                var shape = new SourceTable(name, List.of(new SourceField("_id", "integer")), List.of("_id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), name), shape, 0), f.capture);
                models.put(name, key);
            }
            var initial = consumers.progress(run.context()).orElseThrow();
            assertThat(initial.ringDoneThrough()).containsEntry(table, 100L);
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(), initial.revision(),
                    new SrsSnapshotPin(1, "seam", models), run.originalClaim())).isTrue();
            var controls = f.domain.srsReplicaControls(cache, () -> {});
            var input = new ScopedNestReplicaLookups.Input(run, "source", f.chain(), "sales", "", table,
                    initial.ringDoneThrough().get(table), 1, List.of("_id"), "_original_id");
            var id = input.id();
            var anchor = new SrsTableCheckpoint(models.get(table), 90);
            var reserved = controls.reserveFirst(id, 1);
            var build = reserved.startBuild("job", 1, anchor);
            assertThat(controls.replace(reserved, build)).isTrue();
            var rows = f.database.getCollection(reserved.collection());
            rows.createIndex(new Document("order_id", 1));
            rows.insertOne(new Document("_id", 42).append("order_id", 101).append("qty", 1));
            var chasing = build.finishScan("job", anchor);
            assertThat(controls.replace(build, chasing)).isTrue();
            var ready = chasing.publishReady("job");
            assertThat(controls.replace(chasing, ready)).isTrue();
            var log = f.stores.log();
            var updated = Map.<String, Object>of("_id", 42, "order_id", 101, "qty", 2);
            log.storeAll(ring, 91, java.util.stream.IntStream.rangeClosed(91, 100).mapToObj(seq ->
                    new SrsLogRecord("event-" + seq, seq == 95 ? Op.UPDATE : Op.INSERT, seq,
                            seq == 95 ? Map.<String, Object>of("_id", 42, "order_id", 101, "qty", 1) : null,
                            seq == 95 ? updated : Map.<String, Object>of("_id", seq, "order_id", 102, "qty", 1),
                            0, f.capture, 1)).toList());
            ScopedPipelineCaptureCoordinator.requireLoadWindow(log, ring, 100);
            var child = new Embed("t2", Map.of("order_id", "_id"), EmbedAs.ARRAY, "items", List.of("_id"), null, null, null);
            var spec = new TransformBody.Nest(null, null, new NestRoot("t1", List.of("_id"), null, null, List.of(child)));
            var tree = NestTopology.compile("pipeline", "step", spec, name -> new NestTable(name, List.of("_id")));
            String owner = tree.assembler().name();
            var selection = new ScopedNestReplicaLookups.SnapshotInput(input, 1, table, ready.generation(), 1, 16, 8192);
            var lookups = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(selection)), null,
                    Map.of(owner, tree.snapshotBranches()), Map.of(owner, 1));
            var attempts = new java.util.concurrent.CountDownLatch(2);
            var observed = org.mockito.Mockito.mock(SrsReplicaControlStore.class);
            org.mockito.Mockito.when(observed.load(id)).thenAnswer(invocation -> {
                var current = controls.load(id);
                if (current.orElseThrow().acknowledgedThrough() == 90) attempts.countDown();
                return current;
            });
            var hz = member(log);
            try (var authorization = ExecutionAuthorization.scoped(cache, f.domain.workloadClaims(cache), Duration.ofSeconds(2),
                    System::nanoTime, () -> true)) {
                hz.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                hz.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, f.domain);
                var afterBlockedLookup = new AtomicReference<Runnable>();
                var actualRows = f.domain.srsReplicaLookup(cache, () -> {});
                var healthChecks = new java.util.concurrent.atomic.AtomicInteger();
                var pages = new java.util.concurrent.atomic.AtomicInteger();
                var failAfterPage = new AtomicReference<Runnable>();
                var lookup = org.mockito.Mockito.mock(io.tapstate.spi.store.SrsReplicaLookup.Bounded.class,
                        org.mockito.AdditionalAnswers.delegatesTo(actualRows));
                org.mockito.Mockito.doAnswer(invocation -> {
                    List<Map<String, Object>> predicates = invocation.getArgument(5);
                    assertThat(predicates).hasSizeLessThanOrEqualTo(16);
                    var result = actualRows.matching(id, ready.generation(), 1, 100, List.of("_id"), predicates);
                    if (result.isEmpty()) afterBlockedLookup.getAndSet(null).run();
                    if (pages.incrementAndGet() == 4) {
                        var fail = failAfterPage.getAndSet(null);
                        if (fail != null) fail.run();
                    }
                    return result;
                }).when(lookup).matching(org.mockito.ArgumentMatchers.eq(id), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyList(), org.mockito.ArgumentMatchers.anyList());
                var snapshotQueries = new java.util.concurrent.atomic.AtomicInteger();
                org.mockito.Mockito.doAnswer(invocation -> {
                    snapshotQueries.incrementAndGet();
                    var result = ((io.tapstate.spi.store.SrsReplicaLookup.Bounded) actualRows).matchingWithin(
                            invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2),
                            invocation.getArgument(3), invocation.getArgument(4), invocation.getArgument(5),
                            invocation.getArgument(6), invocation.getArgument(7));
                    if (result.isEmpty()) {
                        var settle = afterBlockedLookup.getAndSet(null);
                        if (settle != null) settle.run();
                    }
                    return result;
                }).when(lookup).matchingWithin(org.mockito.ArgumentMatchers.eq(id), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyList(), org.mockito.ArgumentMatchers.anyList(),
                        org.mockito.ArgumentMatchers.anyInt(), org.mockito.ArgumentMatchers.anyLong());
                var terminalFailure = new AtomicReference<TapstateException>();
                hz.getUserContext().put(ScopedNestReplicaLookups.STORES, (ScopedNestReplicaLookups.OpenStores)
                        (scope, active) -> new ScopedNestReplicaLookups.Stores(observed, lookup, (replica, chain) -> {
                            assertThat(replica).isEqualTo(id);
                            assertThat(chain).isEqualTo(f.chain());
                            healthChecks.incrementAndGet();
                            var failure = terminalFailure.get();
                            if (failure != null) throw failure;
                        }));
                var reader = lookups.bindSnapshot(hz, tree.assembler());
                var root = Envelope.read(1, "t1", Map.of("_id", 101), null).withOrder(SourceOrder.snapshotRow(1));
                var read = new java.util.concurrent.FutureTask<>(() -> reader.read(List.of(root)).orElseThrow());
                Thread.ofVirtual().start(read);
                try {
                    assertThat(attempts.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    assertThat(read.isDone()).isFalse();
                    var write = new SrsReplicaControl.Write("apply-through-100", 100);
                    var pending = ready.beginWrite("job", write);
                    assertThat(controls.replace(ready, pending)).isTrue();
                    for (long seq = 91; seq <= 100; seq++) {
                        var image = new Document(log.load(ring, seq).orElseThrow().after());
                        if (seq == 95) assertThat(rows.replaceOne(new Document("_id", 42), image).getModifiedCount()).isOne();
                        else rows.insertOne(image);
                    }
                    assertThat(read.isDone()).isFalse();
                    assertThat(controls.replace(pending, pending.confirmWrite("job", write))).isTrue();
                    var batch = read.get(10, java.util.concurrent.TimeUnit.SECONDS);
                    assertThat(batch).singleElement().satisfies(item -> assertThat(item.row().after()).isEqualTo(updated));
                    var assembly = new RootAssembly();
                    assembly.applyRoot(root.after(), SourceOrder.snapshotRow(1));
                    assembly.applyElement(new ElementRef(List.of("items"), null, List.of(42), null),
                            batch.getFirst().row().after(), SourceOrder.snapshotRow(1), batch.getFirst().row().positions());
                    assertThat(assembly.render(tree.slots())).contains(Map.of("_id", 101, "items", List.of(updated)));

                    var current = controls.load(id).orElseThrow();
                    var nextWrite = new SrsReplicaControl.Write("apply-through-101", 101);
                    var pendingLookup = current.beginWrite("job", nextWrite);
                    assertThat(controls.replace(current, pendingLookup)).isTrue();
                    var latest = Map.<String, Object>of("_id", 42, "order_id", 101, "qty", 3);
                    afterBlockedLookup.set(() -> {
                        assertThat(rows.replaceOne(new Document("_id", 42), new Document(latest)).getModifiedCount()).isOne();
                        assertThat(controls.replace(pendingLookup, pendingLookup.confirmWrite("job", nextWrite))).isTrue();
                    });
                    assertThat(reader.selected(1, Map.of(42, Map.of("_id", 42)))).containsEntry(42, latest);
                    assertThat(afterBlockedLookup.get()).isNull();

                    var beforeMatch = controls.load(id).orElseThrow();
                    var matchWrite = new SrsReplicaControl.Write("apply-through-102", 102);
                    var pendingMatch = beforeMatch.beginWrite("job", matchWrite);
                    assertThat(controls.replace(beforeMatch, pendingMatch)).isTrue();
                    afterBlockedLookup.set(() -> assertThat(controls.replace(
                            pendingMatch, pendingMatch.confirmWrite("job", matchWrite))).isTrue());
                    assertThat(reader.read(List.of(root)).orElseThrow()).singleElement()
                            .satisfies(item -> assertThat(item.row().after()).isEqualTo(latest));
                    assertThat(afterBlockedLookup.get()).isNull();

                    var unchanged = consumers.progress(run.context()).orElseThrow();
                    var otherKey = new ScopedNestReplicaLookups.Input(run, "source", f.chain(), "sales", "", table,
                            input.floor(), input.keyVersion() + 1, input.rowKey(), input.preservedIdField());
                    for (var wrong : List.of(
                            new ScopedNestReplicaLookups.SnapshotInput(input, 1, table, ready.generation() + 1, 1, 16, 8192),
                            new ScopedNestReplicaLookups.SnapshotInput(otherKey, 1, table, ready.generation(), 1, 16, 8192))) {
                        var stale = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(wrong)), null,
                                Map.of(owner, tree.snapshotBranches()), Map.of(owner, 1));
                        assertThatThrownBy(() -> stale.bindSnapshot(hz, tree.assembler()).read(List.of(root)))
                                .isInstanceOfSatisfying(TapstateException.class,
                                        failure -> assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
                        assertThat(consumers.progress(run.context())).contains(unchanged);
                    }
                    // The current table has _id=42, qty=3. Each lookup must reapply its own path.
                    var reference = new io.tapstate.runtime.engine.nest.NestLookup(List.of("product"), "item",
                            "item", "selections", List.of("line_id"), "orders", List.of("selected"),
                            List.of("id"), List.of(), 1);
                    var from = io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal(table));
                    var rename = io.tapstate.core.model.Step.inline("rename", from, new TransformBody.MapProjection(
                            Map.of("line_id", new io.tapstate.core.model.FieldRule.Rename("_id"),
                                    "quantity", new io.tapstate.core.model.FieldRule.Rename("qty"),
                                    "parent", new io.tapstate.core.model.FieldRule.Rename("order_id"))), null);
                    for (boolean visible : List.of(true, false)) {
                        var filter = io.tapstate.core.model.Step.inline("visible", from,
                                new TransformBody.Filter("after.qty " + (visible ? "==" : "!=") + " 3"), null);
                        var stages = List.of(filter, rename).stream().map(step ->
                                new io.tapstate.runtime.engine.nest.NestBinding.OutputStage(step.id(),
                                        StoreBackedDagSource.transformPort(step, List.of()))).toList();
                        var path = new ScopedNestReplicaLookups.Projection(input, table, List.of("line_id"), stages, false);
                        var projected = new ScopedNestReplicaLookups(Map.of("selections", input), Map.of(), null, Map.of(),
                                Map.of(), Map.of(), Map.of("selections", path)).bind(hz, reference);
                        var selected = projected.selection(Map.of("line_id", 42, "quantity", 2));
                        assertThat(selected).containsOnlyKeys("line_id");
                        var result = projected.read(Map.of(List.of(42), selected)).get(List.of(42));
                        if (visible) assertThat(result).containsEntry("line_id", 42).containsEntry("quantity", 3)
                                .doesNotContainKeys("_id", "qty");
                        else assertThat(result).isEmpty();

                        var byParent = new io.tapstate.runtime.engine.nest.NestLookup(List.of("product"), "item",
                                "item", "selections", List.of("parent"), "orders", List.of("selected"),
                                List.of("id"), List.of(), 1);
                        var parentLookup = new ScopedNestReplicaLookups(Map.of("selections", input), Map.of(), null, Map.of(),
                                Map.of(), Map.of(), Map.of("selections", path)).bind(hz, byParent);
                        var link = List.of(101L);
                        var proof = parentLookup.selection(Map.of("line_id", 42,
                                "parent", io.tapstate.spi.sink.internal.SourceNumbers.carry(101)));
                        var bare = parentLookup.selection(Map.of("line_id", 42, "parent", 101L));
                        assertThat(parentLookup.read(Map.of(link, bare))).containsEntry(link, Map.of());
                        var previous = parentLookup.selection(Map.of("line_id", 42,
                                "parent", io.tapstate.spi.sink.internal.SourceNumbers.carry(102)));
                        assertThat(parentLookup.read(Map.of(link, previous))).containsEntry(link, Map.of());
                        var selectedChild = parentLookup.read(Map.of(link, proof)).get(link);
                        if (visible) assertThat(selectedChild).containsEntry("parent", 101L).containsEntry("quantity", 3);
                        else assertThat(selectedChild).isEmpty();
                    }

                    var failedJob = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", f.chain()), null);
                    var keys = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                    for (int n = 1; n <= 64; n++) keys.put(n, Map.of("_id", n));
                    var projection = new ScopedNestReplicaLookups.Projection(input, table, List.of("_id"), List.of(), false);
                    var bound = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(selection)), null, Map.of(),
                            Map.of(), Map.of(owner, Map.of(table, projection)), Map.of());
                    var source = bound.bindRows(hz, tree.assembler()).get(table);
                    source.check();
                    healthChecks.set(0);
                    assertThat(source.tryReadGroup(keys).orElseThrow()).containsOnlyKeys(42).containsEntry(42, latest);
                    assertThat(healthChecks.get()).isOne();
                    // The replica retains Int32, but a carried reference addresses its logical Long key.
                    var carried = Envelope.read(1, "t1", Map.of("_id",
                            io.tapstate.spi.sink.internal.SourceNumbers.carry(101)), null).withOrder(SourceOrder.snapshotRow(1));
                    var selectedKeys = Map.<Object, Map<String, Object>>of("item",
                            Map.of("_id", io.tapstate.spi.sink.internal.SourceNumbers.carry(42)));
                    var selectedRow = Map.<String, Object>of("_id", 42L, "order_id", 101, "qty", 3);
                    var itemLookup = new io.tapstate.runtime.engine.nest.NestLookup(List.of("product"), "item",
                            "item", "selections", List.of("_id"), "orders", List.of("selected"),
                            List.of("id"), List.of(), 1);
                    var replica = new ScopedNestReplicaLookups(Map.of("selections", input), Map.of(owner, List.of(selection)),
                            null, Map.of(), Map.of()).bind(hz, itemLookup);
                    assertThat(replica.discover(Set.of(List.of(42)))).containsEntry(List.of(42), Map.of("_id", 42));
                    assertThat(replica.discover(Set.of(List.of(42L)))).containsEntry(List.of(42L), Map.of());
                    var plain = Envelope.read(1, "t1", Map.of("_id", 101L), null).withOrder(SourceOrder.snapshotRow(1));
                    assertThat(reader.read(List.of(plain)).orElseThrow()).isEmpty();

                    var int32 = new io.tapstate.core.common.NumericType(32, null, false, null, null, null, 10, 0);
                    var declared = new SourceTable(table, List.of(
                            new SourceField("_id", "int", TapstateType.INT64, null, int32),
                            new SourceField("order_id", "int", TapstateType.INT64, null, int32),
                            new SourceField("qty", "int")), List.of("_id"), List.of());
                    var int32Fields = NativeSrsReplicaCoordinator.declaredInt32Fields(declared);
                    assertThat(int32Fields).containsExactlyInAnyOrder("_id", "order_id");
                    var typed = new ScopedNestReplicaLookups.SnapshotInput(input, 1, table, ready.generation(),
                            1, 16, 8192, int32Fields);
                    var typedReader = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(typed)), null,
                            Map.of(owner, tree.snapshotBranches()), Map.of(owner, 1)).bindSnapshot(hz, tree.assembler());
                    snapshotQueries.set(0);
                    var typedRows = typedReader.read(List.of(plain)).orElseThrow();
                    assertThat(snapshotQueries.get()).isOne();
                    assertThat(typedRows).singleElement().satisfies(found -> assertThat(found.row().after())
                            .containsEntry("order_id", io.tapstate.spi.sink.internal.SourceNumbers.carry(101))
                            .containsEntry("_id", 42).containsEntry("qty", 3));
                    assertThat(typedReader.descendants(List.of(), plain)).singleElement().satisfies(found ->
                            assertThat(found.row().after())
                                    .containsEntry("_id", io.tapstate.spi.sink.internal.SourceNumbers.carry(42))
                                    .containsEntry("order_id", io.tapstate.spi.sink.internal.SourceNumbers.carry(101))
                                    .containsEntry("qty", 3));
                    var absent = Envelope.read(1, "t1", Map.of("_id", (1L << 32) + 101L), null).withOrder(SourceOrder.snapshotRow(1));
                    assertThat(typedReader.read(List.of(absent)).orElseThrow()).isEmpty();
                    assertThat(reader.selected(1, Map.of("item", Map.of("_id", 42L)))).containsEntry("item", latest);
                    healthChecks.set(0);
                    var matches = reader.read(List.of(plain, carried)).orElseThrow();
                    assertThat(matches).hasSize(1);
                    var match = matches.getFirst().row().after();
                    var logical = Map.<String, Object>of("_id", 42, "order_id", 101L, "qty", 3);
                    assertThat(ConvertedValue.unwrap(match)).isEqualTo(logical);
                    assertThat(ConvertedValue.unwrap(reader.selected(1, selectedKeys).get("item"))).isEqualTo(selectedRow);
                    assertThat(ConvertedValue.unwrap(source.tryReadGroup(selectedKeys).orElseThrow().get("item")))
                            .isEqualTo(selectedRow);
                    assertThat(healthChecks.get()).isEqualTo(3);

                    // Registration must preserve the proof for a second read. A stale relation must not match.
                    var byOrder = new io.tapstate.runtime.engine.nest.NestLookup(List.of("product"), "item",
                            "item", "byOrder", List.of("order_id", "qty"), "orders", List.of("_id", "amount"),
                            List.of("_id"), List.of(), 1);
                    var registered = new ScopedNestReplicaLookups(Map.of("byOrder", input)).bind(hz, byOrder);
                    var referenceKey = List.of(101L, 3);
                    var stored = registered.selection(match);
                    assertThat(registered.read(Map.of(referenceKey, stored))).containsEntry(referenceKey, logical);
                    var wrongWidth = List.of(101L, 3L);
                    assertThat(registered.read(Map.of(wrongWidth, stored))).containsEntry(wrongWidth, Map.of());
                    var moved = new LinkedHashMap<>(stored);
                    moved.put("order_id", io.tapstate.spi.sink.internal.SourceNumbers.carry(102));
                    var stale = List.of(102L, 3);
                    assertThat(registered.read(Map.of(stale, moved))).containsEntry(stale, Map.of());

                    var compact = Map.<String, Object>of("_id", 42,
                            "order_id", io.tapstate.spi.sink.internal.SourceNumbers.carry(101));
                    var physical = Map.<Object, Map<String, Object>>of("item", source.physical(compact));
                    var grouped = source.tryReadGroup(physical).orElseThrow().get("item");
                    assertThat(ConvertedValue.unwrap(source.project(grouped))).isEqualTo(logical);
                    var paged = source.readPhysical(physical).get("item");
                    assertThat(ConvertedValue.unwrap(source.project(paged))).isEqualTo(logical);
                    assertThat(source.project(paged)).containsAllEntriesOf(compact);
                    assertThat(source.project(grouped)).containsAllEntriesOf(compact);

                    terminalFailure.set(failedJob);
                    assertThatThrownBy(() -> source.tryReadGroup(keys)).isSameAs(failedJob);
                    assertThatThrownBy(source::check).isSameAs(failedJob);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    terminalFailure.set(null);
                    pages.set(0);
                    healthChecks.set(0);
                    assertThat(reader.selected(1, keys)).containsEntry(42, latest);
                    assertThat(pages.get()).isEqualTo(4);
                    assertThat(healthChecks.get()).isEqualTo(2);
                    pages.set(0);
                    failAfterPage.set(() -> terminalFailure.set(failedJob));
                    assertThatThrownBy(() -> reader.selected(1, keys)).isSameAs(failedJob);
                    assertThat(pages.get()).isEqualTo(4);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    assertThatThrownBy(() -> reader.read(List.of(root))).isSameAs(failedJob);
                    assertThatThrownBy(() -> reader.selected(1, Map.of(42, Map.of("_id", 42)))).isSameAs(failedJob);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    terminalFailure.set(null);
                    // Even when every lookup succeeds, detect a dead job before page 17.
                    for (int n = 65; n <= 257; n++) keys.put(n, Map.of("_id", n));
                    pages.set(0);
                    failAfterPage.set(() -> terminalFailure.set(failedJob));
                    assertThatThrownBy(() -> reader.selected(1, keys)).isSameAs(failedJob);
                    assertThat(pages.get()).isEqualTo(16);
                    terminalFailure.set(null);

                    // A blocked page must consult job health before retrying within the group.
                    var beforeFailure = controls.load(id).orElseThrow();
                    var orphaned = beforeFailure.beginWrite("job", new SrsReplicaControl.Write("orphaned", 103));
                    var blocked = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", f.chain()), null);
                    pages.set(0);
                    failAfterPage.set(() -> assertThat(controls.replace(beforeFailure, orphaned)).isTrue());
                    afterBlockedLookup.set(() -> terminalFailure.set(blocked));
                    assertThatThrownBy(() -> reader.selected(1, keys)).isSameAs(blocked);
                    assertThat(pages.get()).isEqualTo(5);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    assertThatThrownBy(() -> reader.read(List.of(root))).isSameAs(blocked);
                    assertThat(controls.load(id)).contains(orphaned);
                } finally {
                    read.cancel(true);
                }
            } finally {
                hz.shutdown();
            }
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), "writer",
                    Map.of("t1", List.of("target"), table, List.of("target")), run.originalClaim())).isTrue();
            for (String name : List.of("t1", table)) assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(),
                    "writer", name, "target", new WriterProgress(SourceOrder.snapshotRow(1), null), run.originalClaim())).isTrue();
            assertThat(consumers.progress(run.context()).orElseThrow().cursor().snapshotCompletedTables())
                    .containsExactlyInAnyOrder("t1", table);
            assertThat(nextSequenceAfterRestart(f, table)).isEqualTo(101);
        });
    }

    @Test void fanOutResumesAtTheOriginalEventUntilEveryTargetWriterLands() throws Exception {
        withFixture(99L, false, f -> {
            var run = f.run;
            var table = "t2";
            var ring = SrsRingbuffer.ringName(f.chain(), table);
            var log = f.stores.log();
            var models = new LinkedHashMap<String, SrsModelKey>();
            for (var name : List.of("t1", table)) {
                var key = new SrsModelKey(f.chain(), name, run.cacheScope().cacheIncarnation(), 1, 0);
                var shape = new SourceTable(name, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), name), shape, 0), f.capture);
                models.put(name, key);
            }
            var store = f.stores.consumers();
            var initial = store.progress(run.context()).orElseThrow();
            assertThat(store.pinSnapshot(run.context(), run.membershipRevision(), initial.revision(),
                    new SrsSnapshotPin(1, "seam", models), run.originalClaim())).isTrue();
            var old = Map.<String, Object>of("id", 5, "amount", 20);
            var changed = Map.<String, Object>of("id", 5, "amount", 30);
            log.storeAll(ring, 100, List.of(new SrsLogRecord("opaque-z", Op.INSERT, 100, null, old, 0, f.capture, 1),
                    new SrsLogRecord("opaque-a", Op.UPDATE, 101, old, changed, 0, f.capture, 1)));
            var previous = new ChainPosition(new SourceOrder(1, 100), "opaque-z");
            var tail = new ChainPosition(new SourceOrder(1, 101), "opaque-a");
            var roster = List.of("one.A", "one.B", "one.C", "one.D", "two.A");
            var factory = new ScopedSrsSinkAckFactory(Map.of(table, new ScopedSrsSinkAckFactory.Source(run, table),
                    "t1", new ScopedSrsSinkAckFactory.Source(run, "t1")), "fanout");
            var hz = member(log);
            try (var authorization = ExecutionAuthorization.scoped(run.cacheScope(), f.domain.workloadClaims(run.cacheScope()),
                    Duration.ofSeconds(2), System::nanoTime, () -> true)) {
                hz.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                hz.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, f.domain);
                var claim = run.originalClaim();
                factory.beginRun(hz, Map.of(table, roster, "t1", List.of("two.A")), claim);
                var ack = factory.resolve(hz);
                for (var writer : roster) ack.forWriter(writer).advance(table, previous, claim);
                assertCut(store, run, table, previous);
                ack.forWriter("one.C").advance(table, tail, claim);
                for (var writer : List.of("one.A", "one.D", "two.A"))
                    ack.forWriter(writer).bounded(table, tail.order(), claim);
                var reports = store.progress(run.context()).orElseThrow().writerRun().progress().get(table);
                assertThat(reports).containsOnlyKeys(roster);
                assertThat(reports.get("one.C").lastTokened()).isEqualTo(tail);
                for (var writer : roster) assertThat(reports.get(writer).durableThrough())
                        .isEqualTo(writer.equals("one.B") ? previous.order() : tail.order());
                assertCut(store, run, table, previous);
            } finally {
                hz.shutdown();
            }
            var claims = f.domain.workloadClaims(run.cacheScope());
            var current = claims.read(run.originalClaim().key()).orElseThrow().claim();
            var claim = WorkloadClaimFence.from(claims.advanceExecution(current, 1, Set.of(run.ownerNodeId())).orElseThrow());
            var replacement = SrsConsumerRun.of(run.scope(), store.attach(run.context(), run.membershipRevision(),
                    Set.of("t1", table), claim).orElseThrow());
            assertThat(claim.executionGeneration()).isGreaterThan(run.executionGeneration());
            try (var reopened = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "replay-it")) {
                var durable = reopened.srs(run.cacheScope(), () -> {});
                var restarted = member(durable.log());
                try (var authorization = ExecutionAuthorization.scoped(run.cacheScope(), reopened.workloadClaims(run.cacheScope()),
                        Duration.ofSeconds(2), System::nanoTime, () -> true)) {
                    restarted.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                    restarted.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, reopened);
                    assertCut(durable.consumers(), run, table, previous);
                    var recovery = new ScopedSrsReadCursorPublisherFactory(replacement, table).recoveryProgress(restarted);
                    var reader = SrsRingReader.resumingAfter(new SrsRingbuffer(restarted.getRingbuffer(ring)),
                            recovery.sequence().orElseThrow(), recovery.confirmed().orElseThrow(), ignored -> {}, ring, durable.log());
                    assertThat(reader.fill((item, seq) -> {
                        assertThat(seq).isEqualTo(101);
                        assertThat(item.srcPos().token()).isEqualTo(tail.token());
                        assertThat(item.before()).isEqualTo(old);
                        assertThat(item.after()).isEqualTo(changed);
                    }, 2)).isOne();
                    var resumed = new ScopedSrsSinkAckFactory(Map.of(table, new ScopedSrsSinkAckFactory.Source(replacement, table),
                            "t1", new ScopedSrsSinkAckFactory.Source(replacement, "t1")), "replayed");
                    resumed.beginRun(restarted, Map.of(table, roster, "t1", List.of("two.A")), claim);
                    assertThatThrownBy(() -> factory.resolve(restarted).forWriter("one.B")
                            .bounded(table, tail.order(), run.originalClaim())).isInstanceOf(TapstateException.class);
                    assertCut(durable.consumers(), replacement, table, previous);
                    var ack = resumed.resolve(restarted);
                    ack.forWriter("one.C").advance(table, tail, claim);
                    for (var writer : List.of("one.A", "one.B", "one.D")) {
                        ack.forWriter(writer).bounded(table, tail.order(), claim);
                        assertCut(durable.consumers(), run, table, previous);
                    }
                    ack.forWriter("two.A").advance(table, tail, claim);
                    assertCut(durable.consumers(), run, table, tail);
                } finally {
                    restarted.shutdown();
                }
            }
            assertThat(nextSequenceAfterRestart(f, table, replacement)).isEqualTo(102);
        });
    }

    private static void assertCut(SrsConsumerStore store, SrsConsumerRun run, String table, ChainPosition expected) {
        var progress = store.progress(run.context()).orElseThrow();
        assertThat(progress.cursor().sinkAckedByTable()).containsEntry(table, expected);
        assertThat(progress.ringDoneThrough()).containsEntry(table, expected.order().seq());
    }

    @Test void aNestWatermarkDoesNotPreventRecoveryOfAnEmptyTableLog() throws Exception {
        withFixture(f -> {
            String chain = f.chain();
            String quietTable = "t2";
            String ringName = SrsRingbuffer.ringName(chain, quietTable);
            var consumers = f.stores.consumers();
            var run = f.run;
            var models = new LinkedHashMap<String, SrsModelKey>();
            for (String table : List.of("t1", quietTable)) {
                var key = new SrsModelKey(chain, table, run.cacheScope().cacheIncarnation(), 1, 0);
                var shape = new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(chain, table), shape, 0), f.capture);
                models.put(table, key);
            }
            var initial = consumers.progress(run.context()).orElseThrow();
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(), initial.revision(),
                    new SrsSnapshotPin(1, "snapshot-seam", models), run.originalClaim())).isTrue();
            var roster = Map.of("t1", List.of("sink"), quietTable, List.of("sink"));
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), "before-restart", roster,
                    run.originalClaim())).isTrue();
            for (String table : roster.keySet()) {
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), "before-restart", table,
                        "sink", new WriterProgress(SourceOrder.snapshotRow(1), null), run.originalClaim())).isTrue();
            }
            var loaded = consumers.progress(run.context()).orElseThrow();
            assertThat(loaded.cursor().snapshotCompletedTables()).containsExactlyInAnyOrder("t1", quietTable);
            assertThat(loaded.ringDoneThrough()).containsEntry(quietTable, -1L);

            assertThat(f.stores.chains().openEpoch(chain, 1, f.capture)).hasValue(2);
            // NEST can hold a snapshot row while forwarding a bound at the end of the preceding epoch.
            var held = SourceOrder.snapshotRow(2);
            var axes = ChainAxes.assign(List.of(ringName));
            var level = new LevelBounds(Map.of(0, List.of(ringName)), axes, ignored -> held);
            var promise = level.observe(0, axes.axisOf(ringName), FrontierOrders.pack(ringName, held)).orElseThrow();
            var boundary = FrontierOrders.unpack(promise);
            assertThat(boundary).isEqualTo(new SourceOrder(1, 140737488355326L));
            assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), "before-restart", quietTable,
                    "sink", new WriterProgress(boundary, null), run.originalClaim())).isTrue();
            assertThat(f.stores.log().bounds(ringName)).isEqualTo(new SrsLogBounds(-1, -1));

            assertThat(nextSequenceAfterRestart(f, quietTable)).isZero();
        });
    }

    @Test void recoveryStartsPastCeilingAfterTheCeilingReportArrivesFirst() throws Exception {
        assertRecoveryStartsPastCeiling(true);
    }

    @Test void recoveryStartsPastCeilingAfterTheEpochEndReportArrivesFirst() throws Exception {
        assertRecoveryStartsPastCeiling(false);
    }

    private void assertRecoveryStartsPastCeiling(boolean ceilingFirst) throws Exception {
        withFixture(f -> {
            var run = f.run;
            String table = "t1";
            String ringName = SrsRingbuffer.ringName(run.miningChainId(), table);
            var model = new SrsModelKey(run.miningChainId(), table, run.cacheScope().cacheIncarnation(), 1, 0);
            var shape = new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            f.stores.models().publish(new SrsModel(model, ringName, shape, 0), f.capture);

            long ceiling = SourceOrder.MAX_FRONTIER_SEQUENCE;
            var log = f.stores.log();
            log.storeAll(ringName, 12, List.of(new SrsLogRecord(null, Op.INSERT, 1, null,
                    Map.of("id", 12), 0, f.capture, 1), new SrsLogRecord(null, Op.INSERT, 1, null,
                    Map.of("id", 13), 0, f.capture, 1)));
            log.storeAll(ringName, ceiling, List.of(new SrsLogRecord(null, Op.INSERT, 1, null,
                    Map.of("id", 14), 0, f.capture, 1)));

            var consumers = f.stores.consumers();
            String writerRun = "before-restart";
            var writers = Map.of(table, List.of("ceiling", "epoch-end"), "t2", List.of("sink"));
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), writerRun, writers,
                    run.originalClaim())).isTrue();
            var settled = new WriterProgress(new SourceOrder(1, 12), null);
            for (String writer : writers.get(table)) {
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), writerRun, table,
                        writer, settled, run.originalClaim())).isTrue();
            }

            var atCeiling = new WriterProgressUpdate(table, "ceiling", new WriterProgress(new SourceOrder(1, ceiling), null));
            var atEpochEnd = new WriterProgressUpdate(table, "epoch-end", new WriterProgress(new SourceOrder(1, Long.MAX_VALUE), null));
            var reports = ceilingFirst ? List.of(atCeiling, atEpochEnd) : List.of(atEpochEnd, atCeiling);
            for (var report : reports) {
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), writerRun, report.table(),
                        report.writerId(), report.progress(), run.originalClaim())).isTrue();
                if (report == reports.getFirst()) {
                    assertThat(consumers.progress(run.context()).orElseThrow().ringDoneThrough()).containsEntry(table, 12L);
                }
            }
            assertThat(nextSequenceAfterRestart(f, table)).isEqualTo(ceiling + 1);
        });
    }

    private static long nextSequenceAfterRestart(Fixture f, String table) {
        return nextSequenceAfterRestart(f, table, f.run);
    }

    private static long nextSequenceAfterRestart(Fixture f, String table, SrsConsumerRun run) {
        var log = f.stores.log();
        String ringName = SrsRingbuffer.ringName(run.miningChainId(), table);
        var restarted = member(log);
        var claims = f.domain.workloadClaims(run.cacheScope());
        try (var authorization = ExecutionAuthorization.scoped(run.cacheScope(), claims, Duration.ofSeconds(2),
                System::nanoTime, () -> true)) {
            restarted.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
            restarted.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, f.domain);
            var recovery = new ScopedSrsReadCursorPublisherFactory(run, table).recoveryProgress(restarted);
            var ring = new SrsRingbuffer(restarted.getRingbuffer(ringName));
            return SrsRingReader.resumingAfter(ring, recovery.sequence().orElseThrow(),
                    recovery.confirmed().orElse(null), ignored -> {}, ringName, log).nextReadSequence();
        } finally {
            restarted.shutdown();
        }
    }

    @Test void nativeProducerRejectsChangedDiscoveryBeforeReopeningTheSourceStream() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var first = writer(f,member,1); var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = first.start(f.port().withStreamPreparation(first::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.present(),health)) { streamEnded(f,health); }
                var before = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                f.stores.chains().openEpoch(f.chain(),1,f.capture).orElseThrow(); f.flag("changedModel").set(true);
                var second = writer(f,member,2);
                assertThatThrownBy(() -> second.start(f.port().withStreamPreparation(second::prepare),f.config(),
                        io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(before.position().token())),new io.tapstate.runtime.srs.CaptureHealth()))
                        .isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.SRS_MODEL_UNAVAILABLE));
                assertThat(f.count("streams")).isOne();
                assertThat(f.stores.chains().load(f.chain()).orElseThrow().checkpoint()).isEqualTo(before);
                var retained = f.stores.models().publishedForNewSnapshot(f.chain(),Map.of("t1",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),
                        "t2",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t2"))).orElseThrow();
                assertThat(retained).hasSize(2).allSatisfy((table,model) -> assertThat(model.key().captureEpoch()).isEqualTo(1));
            } finally { member.shutdown(); }
        });
    }
    private static io.tapstate.runtime.srs.SrsCaptureWriter writer(Fixture f,com.hazelcast.core.HazelcastInstance member,long epoch) {
        f.stores.chains().requestTables(f.chain(),Set.of("t1","t2"),f.capture);
        assertThat(f.stores.chains().publishServingTables(f.chain(),epoch,Set.of("t1","t2"),f.capture)).isTrue();
        var scope = new CacheBusinessScope(f.run.scope().clusterId(),f.run.scope().bindingVersion(),f.run.scope().cacheIncarnation());
        return new io.tapstate.runtime.srs.SrsCaptureWriter(scope,f.stores.chains().load(f.chain()).orElseThrow(),f.capture,f.stores,member,() -> {});
    }
    private static void streamEnded(Fixture f,io.tapstate.runtime.srs.CaptureHealth health) throws InterruptedException {
        boolean ended = ((java.util.concurrent.CountDownLatch) f.state.get("streamEnded")).await(10,java.util.concurrent.TimeUnit.SECONDS);
        assertThat(health.failure()).isEmpty(); assertThat(ended).as("the owned source callback completed").isTrue();
    }
    private static com.hazelcast.core.HazelcastInstance member(SrsLogStore log) {
        var config = new com.hazelcast.config.Config().setClusterName("native-pdk-producer-"+UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled","false"); config.setProperty("hazelcast.shutdownhook.enabled","false");
        config.setProperty("hazelcast.operation.thread.count","2"); config.setProperty("hazelcast.operation.generic.thread.count","2");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false); config.getJetConfig().setEnabled(false);
        config.addRingBufferConfig(new com.hazelcast.config.RingbufferConfig("srs.*").setCapacity(8).setBackupCount(0)
                .setInMemoryFormat(com.hazelcast.config.InMemoryFormat.OBJECT).setRingbufferStoreConfig(new com.hazelcast.config.RingbufferStoreConfig()
                        .setEnabled(true).setFactoryImplementation(new io.tapstate.runtime.srs.SrsLogRingbufferStoreFactory(log))));
        config.getSerializationConfig().addSerializerConfig(new com.hazelcast.config.SerializerConfig()
                .setTypeClass(io.tapstate.runtime.srs.SrsItem.class).setImplementation(new io.tapstate.runtime.srs.SrsItemSerializer()));
        return com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
    }
    private static void withFixture(Scenario scenario) throws Exception {
        withFixture(-1L, false, scenario);
    }
    private static void withFixture(long childThrough, boolean transferOwner, Scenario scenario) throws Exception {
        withFixture(childThrough, transferOwner, "t2", "retention", scenario);
    }

    private static void withFixture(long childThrough, boolean transferOwner, String dimensionTable,
            String retention, Scenario scenario) throws Exception {
        var state = new ConcurrentHashMap<String,Object>();
        for (String key : List.of("reads","earlyReads","inits","discoveries","stops","streams")) state.put(key,new AtomicInteger());
        state.put("streamEnded",new java.util.concurrent.CountDownLatch(1)); state.put("streamOffset",new AtomicReference<>());
        state.put("changedModel",new AtomicBoolean()); state.put("pinned",new AtomicBoolean()); System.getProperties().put(PreparedPinnedSnapshotSource.STATE,state);
        String suffix = UUID.randomUUID().toString().replace("-",""); String config = "prepared_config_"+suffix, cache = "prepared_cache_"+suffix;
        var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,MONGO.getReplicaSetUrl(),cache,null);
        var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(config),null,Duration.ofSeconds(5));
        try (var observer = MongoClients.create(MONGO.getReplicaSetUrl())) {
            try (var configuration = MongoConfigurationBootstrap.prepare(settings,"cluster","installation","setup",1);
                 var domain = MongoCacheDomain.connect(endpoint,Duration.ofSeconds(5),"pdk-prepared-it")) {
                var target = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP),null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                var setup = new StorageSetupScope("cluster","installation","setup",1);
                var binding = configuration.bindings().commitWithFirstCache(setup,StorageBinding.Mode.OP,endpoint,target);
                domain.prepareFirstAuth(binding.firstCreation().orElseThrow()); var scope = domain.prepareInitialBusiness(binding.preparation(),() -> {});
                if (transferOwner) {
                    // Releasing an executed claim records its final authorization in the prepared capacity ledger.
                    configuration.bindings().complete(binding.binding().setup());
                    configuration.firstAdmin().create(configuration.firstAdmin().load().orElseThrow().scope(),
                            new User("admin", "fixture-hash", "admin"));
                    configuration.prepareClusterRecoveryStorage(binding.preparation(), domain, () -> {});
                }
                var claims = domain.workloadClaims(scope); var owner = new WorkloadOwner("node","boot");
                var node = WorkloadClaimFence.from(claims.acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),owner,1,Duration.ofMinutes(2)).claim());
                var source = new SourceResource("source",null,"fixture",Map.of(),io.tapstate.core.model.SourceMode.CDC,
                        Set.of("t1", dimensionTable).stream().sorted().<TableRef>map(TableRef::literal).toList(),
                        new Srs("chain", retention, null, null, true), null);
                configuration.artifacts().create(source);
                var pipeline = new PipelineResource("pipeline",null,List.of(io.tapstate.core.model.SourceRef.spec("source",true)),null,null,null,null,null);
                configuration.artifacts().create(pipeline);
                var physical = new PipelineIntentScope("cluster",scope.bindingVersion(),scope.cacheIncarnation(),"pipeline",1);
                configuration.intents().compareAndSet(physical,0,new DesiredState("pipeline",PipelineState.RUNNING,CanonicalHash.of(pipeline),false));
                var inputs=PipelinePreparationInputs.of(physical,pipeline,Map.of("source",source),Map.of("source",Set.of("t1",dimensionTable)));
                var grant = ((FirstPipelineCreationResult.Issued)configuration.preparations().issueFirstCreate(physical,node,inputs)).creation();
                var preparations = domain.pipelinePreparations(scope,() -> {});
                var receipt = preparations.seed(preparations.reserveFirst(grant,Duration.ofMinutes(2)),configuration.preparations(),Instant.parse("2026-10-19T00:00:00Z"));
                configuration.preparations().complete(receipt);
                var held = claims.acquirePipeline(physical,owner,1,Duration.ofMinutes(2)).claim();
                var pipelineFence = WorkloadClaimFence.from(claims.advanceExecution(held,1,Set.of(owner.nodeId())).orElseThrow());
                var captureGrant=((CaptureCreationResult.Issued)configuration.capturePreparations().issueFirstCreate(
                        new CapturePreparationRequest(physical,pipelineFence,node,"source",inputs))).creation();
                var firstCapture=domain.capturePreparations(scope,() -> {}).createFirst(captureGrant);
                var capture=WorkloadClaimFence.from(claims.acquire(firstCapture.claim().key(),owner,1,Duration.ofMinutes(2)).claim());
                String chain = firstCapture.preparation().chainId();
                var stores = domain.srs(scope,() -> {});
                stores.chains().prepare(chain,"retention",capture);
                stores.chains().openEpoch(chain,0,capture).orElseThrow();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain,"pipeline","source"),1);
                var member = stores.consumers().attach(context,0,Set.of("t1",dimensionTable),pipelineFence).orElseThrow();
                stores.consumers().startReadingAfter(context,member.revision(),0,"t1",-1,pipelineFence);
                stores.consumers().startReadingAfter(context,member.revision(),1,dimensionTable,childThrough,pipelineFence);
                scenario.run(new Fixture(domain,stores,SrsConsumerRun.of(physical,member),capture,state,observer.getDatabase(cache), configuration, node, source, endpoint));
                assertThat(observer.getDatabase(config).listCollectionNames()).doesNotContain("srs_models","srs_consumer_offsets");
            } finally { observer.getDatabase(cache).drop(); observer.getDatabase(config).drop(); }
        } finally { System.getProperties().remove(PreparedPinnedSnapshotSource.STATE); }
    }
    private record Fixture(MongoCacheDomain domain,SrsStores stores,SrsConsumerRun run,WorkloadClaimFence capture,Map<String,Object> state,com.mongodb.client.MongoDatabase database,
            MongoConfigurationDomain configuration, WorkloadClaimFence node, SourceResource source, StorageBinding.Connection endpoint) {
        SrsConsumerRun peer() { return peer(source); }

        SrsConsumerRun peer(SourceResource definition) {
            var cache = run.cacheScope();
            var peer = new PipelineResource("peer", null, List.of(io.tapstate.core.model.SourceRef.spec(definition.id(), true)),
                    null, null, null, null, null);
            configuration.artifacts().create(peer);
            var scope = new PipelineIntentScope("cluster", cache.bindingVersion(), cache.cacheIncarnation(), "peer", 1);
            configuration.intents().compareAndSet(scope, 0, new DesiredState("peer", PipelineState.RUNNING, CanonicalHash.of(peer), false));
            var inputs = PipelinePreparationInputs.of(scope, peer, Map.of(definition.id(), definition), Map.of(definition.id(), Set.of("t2")));
            var grant = ((FirstPipelineCreationResult.Issued) configuration.preparations().issueFirstCreate(scope, node, inputs)).creation();
            var preparations = domain.pipelinePreparations(cache, () -> {});
            var receipt = preparations.seed(preparations.reserveFirst(grant, Duration.ofMinutes(2)),
                    configuration.preparations(), Instant.parse("2026-10-19T00:00:00Z"));
            configuration.preparations().complete(receipt);
            var claims = domain.workloadClaims(cache);
            var held = claims.acquirePipeline(scope, node.owner(), 1, Duration.ofMinutes(2)).claim();
            var fence = WorkloadClaimFence.from(claims.advanceExecution(held, 1, Set.of(node.owner().nodeId())).orElseThrow());
            var context = new SrsConsumerContext(new SrsConsumerKey(chain(), "peer", definition.id()), 1);
            return SrsConsumerRun.of(scope, stores.consumers().attach(context, 0, Set.of("t2"), fence).orElseThrow());
        }

        String chain() { return run.miningChainId(); }
        SrsSnapshotPreparation owner() { return new SrsSnapshotPreparation(domain,run,Map.of("t1","ring-t1","t2","ring-t2"),7,() -> {}); }
        CaptureConfig config() { return new CaptureConfig("prepared-native",Map.of(),List.of("t1","t2")).at(new PipelineNode("pipeline","source")); }
        int count(String key) { return ((AtomicInteger)state.get(key)).get(); }
        AtomicBoolean flag(String key) { return (AtomicBoolean)state.get(key); }
        PdkCapturePort port() throws Exception {
            Path classes = Path.of(PreparedPinnedSnapshotSource.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            return new PdkCapturePort(id -> new ConnectorRef(List.of(classes),PreparedPinnedSnapshotSource.class.getName(),"2.0.8",null));
        }
        void publish(Map<String,SourceTable> actual,boolean wrong) {
            actual.forEach((table,model) -> {
                var shape = wrong && table.equals("t1") ? new SourceTable(table,List.of(new SourceField("wrong","string")),List.of(),List.of()) : model;
                stores.models().publish(new SrsModel(new SrsModelKey(chain(),table,run.scope().cacheIncarnation(),1,0),"ring-"+table,shape,0),capture);
            });
        }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
}
