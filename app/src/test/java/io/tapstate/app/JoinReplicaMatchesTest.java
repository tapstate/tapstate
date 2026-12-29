package io.tapstate.app;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapstate.adapters.pdk.PdkJoinWriter;
import io.tapstate.adapters.pdk.TapEventCodec;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.RowDelta;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.runtime.engine.join.JoinStateEncoding;
import io.tapstate.runtime.engine.join.MapJoinStores;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsConsumerRun;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsModelStore;
import io.tapstate.spi.store.SrsStores;
import static org.mockito.Mockito.*;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.SourceColumn;
import io.tapstate.core.sql.SourceTable;
import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsReplicaScan;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.security.MessageDigest;
import java.util.*;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

class JoinReplicaMatchesTest {
    private static final List<SourceColumn> COLUMNS = List.of(
            new SourceColumn("id", TapstateType.INT64, false),
            new SourceColumn("code", TapstateType.STRING, true),
            new SourceColumn("hub", TapstateType.DECIMAL, true),
            new SourceColumn("label", TapstateType.STRING, true));
    private static final List<SourceTable> TABLES = List.of(new SourceTable("orders", COLUMNS),
            new SourceTable("customers", COLUMNS), new SourceTable("states", COLUMNS));

    private static JoinReplicaMatches preparedCustomers(JoinPlan plan) {
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        return matches;
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void selectedOutputChecksItsInputBeforeProjectionOrRecovery(boolean recovery, boolean nested) {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("amount", nested ? TapstateType.JSON : TapstateType.DECIMAL, false));
        var plan = SqlFrontEnd.derive("SELECT o.amount AS projected, o.label FROM orders o JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", COLUMNS)));
        var matches = preparedCustomers(plan);
        var old = new ConvertedValue(9_007_199_254_740_992d, null, "TapNumberValue", null, null);
        var fact = Map.<String, Object>of("id", 41L, "code", "C8", "label", "stable",
                "amount", nested ? Map.of("qty", List.of(old)) : old);
        var store = mock(MongoJoinResultStore.class);
        var writer = mock(PdkJoinWriter.class);
        var state = new MapJoinStores();
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of("projected"), writer, Runnable::run, state);
        when(store.checkpoint()).thenReturn(new MongoJoinResultStore.Checkpoint(1, 1, "41", false));
        when(store.startScan()).thenReturn(new MongoJoinResultStore.Checkpoint(1, 2, null, false));
        when(store.recoveryInput("41")).thenReturn(JoinStateEncoding.encodeRow(fact));
        var failure = Assertions.catchThrowable(() -> {
            if (recovery) load.beginScan(List.of("id"), row -> row.get("id").toString());
            else load.fact("41", fact);
        });
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code().code()).isEqualTo("TS0480070");
            assertThat(error.args()).containsExactly(Map.entry("pipeline", "shop"));
        });
        verifyNoInteractions(writer);
        verify(store, never()).beginFact(any(), any(), any());
        verify(store, never()).restartFact(any());
        verify(store, never()).stage(any());
        verify(store, never()).confirmPrivate(any(), anyBoolean());
        assertThat(state.fact("41")).isNull();

        var other = new JoinReplicaFullLoad("shop", matches, store, List.of("label"), writer, Runnable::run, state);
        assertThat(other.fact("41", fact)).isTrue();
        verify(store).stage(any());
        verify(store).confirmPrivate("41", true);
    }

    @Test void aDirectIntegerRenameSeparatesDeliveryImagesWithoutChangingSelectedKeys() {
        var plan = SqlFrontEnd.derive("SELECT o.id AS renamed FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = preparedCustomers(plan);
        for (var keys : List.of(List.<String>of(), List.of("renamed"))) {
            var store = mock(MongoJoinResultStore.class);
            var load = new JoinReplicaFullLoad("shop", matches, store, keys,
                    mock(PdkJoinWriter.class), Runnable::run,
                    new MapJoinStores());
            var codecs = new TapCodecsRegistry();
            var min = BigInteger.ONE.shiftLeft(63);
            var max = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
            var values = List.of(25L, 25, TapNumberValue.ofNumber(25L), min, max,
                    new BigDecimal(min), new BigDecimal(max).setScale(2), Long.MIN_VALUE);
            for (Object id : values) {
                var input = TapInsertRecordEvent.create().table("orders")
                        .after(Map.of("code", "C8", "id", id));
                var row = TapEventCodec.decodeChange(input, codecs, Map.of()).after();
                assertThat(load.fact("42", row)).isTrue();
            }
            var changes = ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
            verify(store, times(values.size())).stage(changes.capture());
            var staged = changes.getAllValues();
            if (keys.isEmpty()) {
                assertThat(staged.subList(0, 3)).extracting(MongoJoinResultStore.Change::identity)
                        .doesNotHaveDuplicates();
                assertThat(staged.subList(0, 3)).extracting(change -> change.identity().split(":")[0])
                        .containsOnly(staged.getFirst().identity().split(":")[0]);
            } else {
                assertThat(staged.subList(0, 3)).extracting(MongoJoinResultStore.Change::identity)
                        .containsOnly(staged.getFirst().identity());
            }
            for (int i = 3; i <= 4; i++) {
                String original = staged.get(i).identity();
                String decimal = staged.get(i + 2).identity();
                if (keys.isEmpty()) assertThat(decimal.split(":")[0]).isEqualTo(original.split(":")[0]);
                else assertThat(decimal).isEqualTo(original);
                assertThat(original).isNotEqualTo(staged.getLast().identity());
            }
            assertThat(staged.subList(2, 5)).extracting(MongoJoinResultStore.Change::identity)
                    .doesNotHaveDuplicates();
            var target = new TapCodecsRegistry()
                    .registerFromTapValue(TapNumberValue.class, n -> "exact:" + n.numberValue());
            assertThat(changes.getAllValues()).extracting(change -> {
                var projection = JoinStateEncoding.decodeRow(change.row());
                var event = Envelope.insert(1, "wide", projection, null);
                return ((TapInsertRecordEvent)
                        TapEventCodec.encode(event, target)).getAfter().get("renamed");
            }).containsExactly(25L, 25, "exact:25", new BigDecimal(min), new BigDecimal(max),
                    new BigDecimal(min), new BigDecimal(max).setScale(2), Long.MIN_VALUE);
        }
    }

    @Test void numericWrappersProjectTheirLogicalValueAsTextOrDecimal() {
        var plan = SqlFrontEnd.derive("SELECT o.hub, o.label FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = preparedCustomers(plan);
        for (String kind : List.of("RawNumber", "ExactNumber")) {
            for (var inner : List.of(new ConvertedValue(25L, null, "Int16", null, null),
                    new ConvertedValue(BigInteger.ONE.shiftLeft(65), null, "WideInteger", null, null))) {
                var column = new ConvertedValue(inner, null, kind, null, null);
                var rows = new ArrayList<JoinReplicaMatches.Result>();
                assertThat(matches.enumerate(Map.of("code", "C8", "hub", column, "label", column), rows::add)).isTrue();
                var text = inner.value().toString();
                assertThat(rows).singleElement().satisfies(row -> assertThat(row.projection())
                        .containsEntry("hub", new BigDecimal(text)).containsEntry("label", text));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"DELETE,false", "UPDATE,false", "DELETE,true", "UPDATE,true"})
    void selectedBeforeImageIsCheckedBeforeLiveDispatchAndOnTakeover(Op op, boolean replay) {
        var plan = SqlFrontEnd.derive("SELECT o.id, o.hub AS projected FROM orders o LEFT JOIN customers c ON o.code=c.code", TABLES);
        var matches = preparedCustomers(plan);
        var store = mock(MongoJoinResultStore.class);
        var prepared = shopPreparation(store, matches);
        var event = new MongoJoinResultStore.Event("orders", 2, 0);
        when(store.beginEvent(event, -1)).thenReturn(true);
        when(store.openEvent()).thenReturn(Optional.of(event));
        when(store.checkpoint()).thenReturn(new MongoJoinResultStore.Checkpoint(1, 1, "1", true));
        var run = shopRun();
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L));
        when(prepared.inputs()).thenReturn(Map.of("o", new JoinReplicaPreparation.Input(binding, "src", "", "", "orders", "orders")));
        var log = replayLog(prepared);
        var old = new ConvertedValue(25d, null, "TapNumberValue", null, null);
        var before = Map.<String, Object>of("id", 1L, "code", "C8", "hub", old);
        var clean = Map.<String, Object>of("id", 1L, "code", "C8", "hub", 25L);
        var change = (op == Op.DELETE ? Envelope.delete(9, "orders", before, null)
                : Envelope.update(9, "orders", before, clean, null)).withOrder(new SourceOrder(2, 0));
        var logged = new SrsLogRecord(null, op, 9, before, change.after(), 1, run.originalClaim(), 2, null);
        when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new SrsLogBatch(
                new SrsLogBounds(0, -1), Map.of(0L, logged)));
        var state = new MapJoinStores();
        matches.persist(state, "1", clean);
        var writer = mock(PdkJoinWriter.class);
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of("projected"), writer, Runnable::run, state);
        var changes = new JoinReplicaChanges(prepared, load, state, "o", List.of("id"),
                row -> row.get("id").toString(), () -> {});
        Assertions.assertThatThrownBy(() -> {
            if (replay) changes.interrupted(null);
            else changes.accept(change);
        }).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code().code()).isEqualTo("TS0480070");
            assertThat(failure.args()).containsExactly(Map.entry("pipeline", "shop"));
        });
        assertThat(state.fact("1")).isEqualTo(clean);
        verifyNoInteractions(writer);
        verify(store, never()).beginFact(any(), any(), any());
        verify(store, never()).confirmPrivate(any(), anyBoolean());
        verify(store, never()).finishEvent(any());
    }

    @Test void aNestedOffsetTimeCannotEnterADimensionReferenceDuringReplay() {
        var fields = List.of(new SourceColumn("id", TapstateType.INT64, false),
                new SourceColumn("code", TapstateType.JSON, true));
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o LEFT JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", fields)));
        var controls = mock(io.tapstate.spi.store.SrsReplicaControlStore.class);
        var dimension = dimension("customers", controls);
        var id = dimension.table().id();
        var anchor = new io.tapstate.spi.store.SrsTableCheckpoint(
                new io.tapstate.spi.store.SrsModelKey("chain", "customers", "cache", 1, 1), 0);
        var ready = io.tapstate.spi.store.SrsReplicaControl.reserved(id, id.shortName(0), 1)
                .startBuild("writer", 1, anchor).finishScan("writer", anchor).publishReady("writer");
        when(controls.load(id)).thenReturn(Optional.of(ready));
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension), new Pages(), new SrsReplicaScan.Budget(1, 4096));
        var store = mock(MongoJoinResultStore.class);
        var prepared = shopPreparation(store, matches);
        when(store.beginEvent(any(), anyLong())).thenReturn(true);
        var run = shopRun();
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("customers", -1L));
        when(prepared.inputs()).thenReturn(Map.of("c", new JoinReplicaPreparation.Input(
                binding, "src", "", "", "customers", "customers")));
        var load = mock(JoinReplicaFullLoad.class);
        var changes = new JoinReplicaChanges(prepared, load, new MapJoinStores(),
                "o", List.of("id"), Object::toString, () -> {});
        var clock = new ConvertedValue(java.time.OffsetTime.parse("07:45:12+05:45"), null, "OffsetTime", null, null);
        var event = Envelope.delete(9, "customers", Map.of("id", 1L, "code", List.of(Map.of("t", clock))), null)
                .withOrder(new SourceOrder(2, 0));
        Assertions.assertThatThrownBy(() -> changes.accept(event))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code().code()).isEqualTo("TS0480006");
                    assertThat(failure.args()).containsOnly(Map.entry("id", "shop"), Map.entry("field", "join-association-key"));
                });
        var row = Map.<String, Object>of("id", 1L, "code.t", clock);
        var evidence = new RowDelta("id", List.of("code.t"), List.of());
        var sparse = Envelope.update(9, "customers", Map.of(), row, null).withOrder(new SourceOrder(2, 0));
        var logged = new SrsLogRecord(null, Op.UPDATE, 9, Map.of(), row, 1,
                run.originalClaim(), 2, evidence);
        var log = replayLog(prepared);
        when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new SrsLogBatch(
                new SrsLogBounds(0, -1), Map.of(0L, logged)));
        when(store.openEvent()).thenReturn(Optional.of(new MongoJoinResultStore.Event("customers", 2, 0)));
        for (Runnable attempt : List.<Runnable>of(() -> changes.interrupted(null), () -> changes.accept(sparse.withRowDelta(evidence)),
                () -> changes.accept(sparse))) {
            Assertions.assertThatThrownBy(attempt::run)
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code().code()).isEqualTo("TS0480006");
                        assertThat(failure.args()).containsOnly(Map.entry("id", "shop"), Map.entry("field", "join-association-key"));
                    });
        }
        verifyNoInteractions(load);
        verify(store, never()).nextCoveredFact(any());
        verify(store, never()).finishEvent(any());
    }

    @Test void interruptedEventsCheckBothImagesAndAllAliasesBeforeResumingTheOpenFact() {
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o JOIN customers c ON o.code=c.code "
                + "JOIN customers c2 ON o.hub=c2.hub", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers"), "c2", dimension("customers")),
                new Pages(), new SrsReplicaScan.Budget(1, 4096));
        var store = mock(MongoJoinResultStore.class);
        var prepared = shopPreparation(store, matches);
        var run = shopRun();
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L, "customers", -1L));
        var customers = new JoinReplicaPreparation.Input(binding, "src", "", "", "customers", "customers");
        var orders = new JoinReplicaPreparation.Input(binding, "src", "", "", "orders", "orders");
        when(prepared.inputs()).thenReturn(Map.of("o", orders, "c", customers, "c2", customers));
        var log = replayLog(prepared);
        var load = mock(JoinReplicaFullLoad.class);
        var changes = new JoinReplicaChanges(prepared, load, new MapJoinStores(),
                "o", List.of("id"), Object::toString, () -> {});
        var old = new ConvertedValue(25d, null, "TapNumberValue", null, null);
        for (String field : List.of("id", "code", "hub", "note")) {
            var stream = field.equals("hub") ? "customers" : "orders";
            when(store.openEvent()).thenReturn(Optional.of(new MongoJoinResultStore.Event(stream, 2, 0)));
            var image = Map.<String, Object>of(field, old);
            var logged = new SrsLogRecord(null, Op.UPDATE, 9,
                    field.equals("id") ? image : Map.of(), field.equals("id") ? Map.of() : image, 1,
                    run.originalClaim(), 2, null);
            when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new SrsLogBatch(
                    new SrsLogBounds(0, -1), Map.of(0L, logged)));
            if (field.equals("note")) {
                assertThat(changes.interrupted(null)).isPresent();
            } else {
                Assertions.assertThatThrownBy(() -> changes.interrupted(null))
                        .isInstanceOfSatisfying(TapstateException.class, failure ->
                                assertThat(failure.code()).isEqualTo(IoError.JOIN_STATE_REBUILD_REQUIRED));
            }
        }
        verify(load).requireSelectedFact(Map.of("note", old));
        verifyNoMoreInteractions(load);
        verify(store, never()).finishEvent(any());
    }

    @Test void recoveryAcceptsBothSidesOfAMoveAndFactsAffectedThroughAnAlias() {
        var store = mock(MongoJoinResultStore.class);
        var prepared = shopPreparation(store, mock(JoinReplicaMatches.class));
        var run = shopRun();
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L));
        var orders = new JoinReplicaPreparation.Input(binding, "src", "", "", "orders", "orders");
        when(prepared.inputs()).thenReturn(Map.of("o", orders));
        var log = replayLog(prepared);
        var load = mock(JoinReplicaFullLoad.class);
        var changes = new JoinReplicaChanges(prepared, load, new MapJoinStores(), "o", List.of("id"),
                row -> row.get("id").toString(), () -> {});
        var trigger = new MongoJoinResultStore.Event("orders", 2, 0);
        when(store.openEvent()).thenReturn(Optional.of(trigger));
        var old = Map.<String, Object>of("id", 41L);
        var next = Map.<String, Object>of("id", 42L);
        var bounds = new SrsLogBounds(0, -1);
        var move = new SrsLogRecord(null, Op.UPDATE, 9, old, next, 1, run.originalClaim(), 2);
        when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new SrsLogBatch(bounds, Map.of(0L, move)));
        when(store.recoveryInput("41")).thenReturn(new byte[0]);
        when(store.recoveryInput("42")).thenReturn(JoinStateEncoding.encodeRow(next));
        when(store.recoveryInput("43")).thenReturn(JoinStateEncoding.encodeRow(Map.of("id", 43L)));
        when(store.recoveryOrigin("42")).thenReturn(Optional.of(trigger));
        assertThat(changes.interrupted("41")).isPresent();
        assertThat(changes.interrupted("42")).isPresent();
        Assertions.assertThatThrownBy(() -> changes.interrupted("43"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", "shop"), Map.entry("field", "join-recovery-input"));
                });
        var sparse = new SrsLogRecord(null, Op.UPDATE, 9, old, Map.of(), 1, run.originalClaim(), 2);
        var delete = new SrsLogRecord(null, Op.DELETE, 9, old, null, 1, run.originalClaim(), 2);
        var same = new SrsLogRecord(null, Op.UPDATE, 9, old, old, 1, run.originalClaim(), 2);
        for (var record : List.of(sparse, same, delete)) {
            when(store.recoveryInput("41")).thenReturn(record == delete ? new byte[0] : JoinStateEncoding.encodeRow(old));
            when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new SrsLogBatch(bounds, Map.of(0L, record)));
            assertThat(changes.interrupted("41")).isPresent();
        }
        var inserted = new SrsLogRecord(null, Op.INSERT, 10, null, old, 1, run.originalClaim(), 2);
        when(log.readBatch(anyString(), eq(1L), eq(1))).thenReturn(new SrsLogBatch(new SrsLogBounds(1, -1), Map.of(1L, inserted)));
        when(store.recoveryOrigin("41")).thenReturn(Optional.of(new MongoJoinResultStore.Event("orders", 2, 1)));
        when(store.recoveryInput("41")).thenReturn(JoinStateEncoding.encodeRow(old));
        assertThat(changes.interrupted("41")).isPresent();
        when(prepared.inputs()).thenReturn(Map.of("o", orders, "manager", orders));
        assertThat(changes.interrupted("43")).isPresent();
        verify(store, never()).finishEvent(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"aliasInsert", "aliasWithdrawal", "legacy", "changed", "unchanged", "reordered", "insert"})
    void anInterruptedInsertionNeedsItsOriginalImage(String edit) {
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        var store = mock(MongoJoinResultStore.class);
        var prepared = shopPreparation(store, matches);
        var run = shopRun();
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L));
        var orders = new JoinReplicaPreparation.Input(binding, "src", "", "", "orders", "orders");
        boolean alias = edit.startsWith("alias");
        when(prepared.inputs()).thenReturn(alias ? Map.of("o", orders, "c", orders) : Map.of("o", orders));
        var log = replayLog(prepared);
        var load = mock(JoinReplicaFullLoad.class);
        var changes = new JoinReplicaChanges(prepared, load, new MapJoinStores(), "o", List.of("id"),
                row -> row.get("id").toString(), () -> {});
        var trigger = new MongoJoinResultStore.Event("orders", 2, 0);
        when(store.openEvent()).thenReturn(Optional.of(trigger));
        var row = new LinkedHashMap<String, Object>();
        row.put("id", 41L);
        row.put("code", "C7");
        row.put("data", edit.equals("reordered") ? "text" : new byte[]{1, 2});
        boolean withdrawal = edit.equals("aliasWithdrawal");
        boolean inserted = edit.equals("insert");
        var original = withdrawal || inserted ? new SrsLogRecord(null, Op.INSERT, 9, null, row, 1, run.originalClaim(), 2)
                : new SrsLogRecord(null, Op.DELETE, 9, row, null, 1, run.originalClaim(), 2);
        when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new SrsLogBatch(new SrsLogBounds(1, -1), Map.of(0L, original)));
        when(store.recoveryInput("41")).thenReturn(withdrawal ? new byte[0] : JoinStateEncoding.encodeRow(row));
        if (!withdrawal) when(store.recoveryOrigin("41")).thenReturn(Optional.of(
                alias || inserted ? trigger : new MongoJoinResultStore.Event("orders", 2, 1)));
        if (!alias && !inserted) {
            Object code = switch (edit) {
                case "legacy" -> new ConvertedValue(7d, null, "TapNumberValue", null, null);
                case "changed" -> "C8";
                default -> "C7";
            };
            var after = new LinkedHashMap<>(edit.equals("reordered") ? row.reversed() : row);
            after.put("code", code);
            if (!edit.equals("reordered")) after.put("data", new byte[]{1, 2});
            var later = new SrsLogRecord(null, Op.INSERT, 10, null, after, 1, run.originalClaim(), 2);
            when(log.readBatch(anyString(), eq(1L), eq(1))).thenReturn(new SrsLogBatch(new SrsLogBounds(1, -1), Map.of(1L, later)));
        }
        if (inserted || edit.equals("unchanged") || edit.equals("reordered")) assertThat(changes.interrupted("41")).isPresent();
        else Assertions.assertThatThrownBy(() -> changes.interrupted("41")).isInstanceOfSatisfying(
                TapstateException.class, failure -> {
                    if (edit.equals("legacy")) {
                        assertThat(failure.code()).isEqualTo(IoError.JOIN_STATE_REBUILD_REQUIRED);
                        assertThat(failure.args()).containsEntry("pipeline", "shop");
                    } else {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", "shop"), Map.entry("field", "join-recovery-input"));
                    }
                });
        verify(store, never()).finishEvent(any());
        verify(load, never()).beginScan();
    }

    private static JoinReplicaPreparation shopPreparation(MongoJoinResultStore store, JoinReplicaMatches matches) {
        var prepared = mock(JoinReplicaPreparation.class);
        when(prepared.results()).thenReturn(store);
        when(prepared.matches()).thenReturn(matches);
        when(prepared.pipeline()).thenReturn("shop");
        return prepared;
    }

    private static SrsConsumerRun shopRun() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "shop", 1);
        return new SrsConsumerRun(scope, "chain", "src", 1, "member", "boot", 1, 1, 1);
    }

    private static SrsLogStore replayLog(JoinReplicaPreparation prepared) {
        var stores = mock(SrsStores.class);
        var log = mock(SrsLogStore.class);
        when(prepared.stores()).thenReturn(stores);
        when(stores.log()).thenReturn(log);
        when(stores.models()).thenReturn(mock(SrsModelStore.class));
        return log;
    }

    @Test void ambiguousOpenFactCannotReconcileEvenAnAlreadyPendingEffect() {
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        var store = mock(MongoJoinResultStore.class);
        var writer = mock(PdkJoinWriter.class);
        var state = new MapJoinStores();
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of("target_only"), writer, Runnable::run, state);
        var row = JoinStateEncoding.encodeRow(Map.of("target_only", 41L));
        var old = new ConvertedValue(25d, null, "TapNumberValue", null, null);
        when(store.checkpoint()).thenReturn(new MongoJoinResultStore.Checkpoint(1, 1, "41", false));
        when(store.pending()).thenReturn(Optional.of(new MongoJoinResultStore.Effect("op", "41", "key", row, 1, true)));
        for (var saved : List.of(Map.<String, Object>of("id", 41L, "code", old),
                Map.<String, Object>of("id", old, "code", "C8"))) {
            when(store.recoveryInput("41")).thenReturn(JoinStateEncoding.encodeRow(saved));
            var failure = Assertions.catchThrowable(() -> load.beginScan(List.of("id"), image -> image.get("id").toString()));
            verifyNoInteractions(writer);
            assertThat(failure).isInstanceOfSatisfying(TapstateException.class, problem -> {
                assertThat(problem.code()).isEqualTo(IoError.JOIN_STATE_REBUILD_REQUIRED);
                assertThat(problem.args()).containsEntry("pipeline", "shop");
            });
        }
        verify(store, never()).restartFact(any());
        verify(store, never()).confirmPrivate(any(), anyBoolean());
        verify(store, never()).startScan();
        assertThat(state.fact("41")).isNull();
    }

    @Test void directAlternativeColumnsReachTheCallbackWithTheirSourceWidths() {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("qty", TapstateType.INT64, false));
        var plan = SqlFrontEnd.derive("SELECT c.qty AS units, c.qty+1 AS increased FROM orders o LEFT JOIN customers c "
                + "ON o.code=c.code OR o.hub=c.hub",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", fields)));
        var matches = preparedCustomers(plan);
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        assertThat(matches.enumerate(Map.of("code", "C7", "hub", 7), rows::add)).isTrue();
        assertThat(rows).hasSize(3);
        for (var row : rows) {
            var encoded = (TapInsertRecordEvent) TapEventCodec.encode(
                    Envelope.insert(1, "orders", row.projection(), null), new TapCodecsRegistry());
            assertThat(encoded.getAfter()).containsEntry("units", 25).containsEntry("increased", 26L);
        }
    }

    @Test void branchesUnionRetainedIdentitiesAndPreserveEqualProjections() {
        var store = new Pages();
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label FROM orders o LEFT JOIN customers c "
                + "ON o.code=c.code OR o.hub=c.hub", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), store,
                new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        assertThat(store.indexes).extracting(SrsReplicaScan.Index::fields)
                .contains(List.of("code"), List.of("hub"));
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        assertThat(matches.enumerate(Map.of("id", 101, "code", new ConvertedValue("C7", "varchar"),
                "hub", 7.0d), rows::add)).isTrue();
        assertThat(rows).hasSize(3);
        assertThat(rows).extracting(JoinReplicaMatches.Result::matches).doesNotHaveDuplicates();
        assertThat(rows).extracting(r -> r.projection().get("label")).containsExactly("same", "both", "same");
        rows.clear();
        assertThat(matches.enumerate(Map.of("id", 102), rows::add)).isTrue();
        assertThat(rows).singleElement().satisfies(r -> {
            assertThat(r.projection()).containsEntry("label", null);
            assertThat(r.matches().getFirst().identity()).isNull();
        });
    }

    @Test void compositeNullAndMultipleAliasesUseTheSameSnapshot() {
        var store = new Pages();
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label, s.label AS state_name FROM orders o "
                + "JOIN customers c ON o.code=c.code JOIN states s ON o.code=s.code AND o.hub=s.hub", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers"), "s", dimension("states")),
                store, new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        assertThat(matches.enumerate(Map.of("id", 101, "code", "C7"), rows::add)).isTrue();
        assertThat(rows).isEmpty();
        assertThat(matches.enumerate(Map.of("id", 101, "code", "C7", "hub", 7), rows::add)).isTrue();
        assertThat(rows).hasSize(2).extracting(r -> r.projection().get("state_name")).containsOnly("both");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void directJsonRetainsTheOuterRawCodecOnBoxedMapsAndLists(boolean nested) {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("payload", TapstateType.JSON, true));
        var plan = SqlFrontEnd.derive("SELECT o.payload FROM orders o JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", COLUMNS)));
        var matches = preparedCustomers(plan);
        for (Object payload : List.of(Map.of("qty", 25), List.of(25))) {
            var outer = new TapRawValue(
                    nested ? new TapRawValue(payload) : payload);
            var type = new io.tapdata.entity.schema.type.TapRaw();
            type.setCannotWrite(true);
            outer.setTapType(type);
            outer.setOriginType("source");
            var event = TapInsertRecordEvent.create().table("orders")
                    .after(Map.of("code", "C8", "payload", outer));
            var source = TapEventCodec.decodeChange(event,
                    new TapCodecsRegistry(), Map.of()).after();
            var rows = new ArrayList<JoinReplicaMatches.Result>();
            assertThat(matches.enumerate(source, rows::add)).isTrue();
            var observed = new ArrayList<Object>();
            var target = new TapCodecsRegistry()
                    .registerFromTapValue(TapRawValue.class, raw -> {
                        assertThat(raw.getOriginType()).isEqualTo("source");
                        assertThat(raw.getTapType().getCannotWrite()).isTrue();
                        observed.add(raw.getValue());
                        return raw.getValue();
                    });
            var write = (TapInsertRecordEvent) TapEventCodec.encode(
                    Envelope.insert(1, "orders", rows.getFirst().projection(), null), target);
            assertThat(write.getAfter()).containsEntry("payload", payload);
            assertThat(observed).containsExactly(payload);
            var carried = source.get("payload");
            assertGroupedPayloads(matches, List.of(carried, ConvertedValue.unwrap(carried)));
        }
    }

    @Test void aDirectDocumentKeepsNestedOriginsWhileExpressionsUseLogicalValues() {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("payload", TapstateType.MAP, true));
        var plan = SqlFrontEnd.derive("SELECT o.payload AS detail, UPPER(o.label) AS display_label "
                + "FROM orders o JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", COLUMNS)));
        var matches = preparedCustomers(plan);
        var identity = new ConvertedValue("0123456789abcdef01234567", "OBJECT_ID");
        var document = Map.of("nested", List.of(identity, identity.value()));
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        assertThat(matches.enumerate(Map.of("code", "C8", "label", new ConvertedValue("alice", "varchar"),
                "payload", new ConvertedValue(document, "OBJECT")), rows::add)).isTrue();
        assertThat(rows).singleElement().satisfies(row -> assertThat(row.projection())
                .containsEntry("detail", document).containsEntry("display_label", "ALICE"));
    }

    @Test void nestedNumbersShareACountedGroupWithoutLosingTheirDeliveryImages() {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("payload", TapstateType.MAP, true));
        var plan = SqlFrontEnd.derive("SELECT o.payload FROM orders o JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", COLUMNS)));
        var matches = preparedCustomers(plan);
        var exact = new ConvertedValue(25L, null, "ExactNumber", null, null);
        var boxed = new ConvertedValue(List.of(exact), null, "TapArrayValue", null, null);
        var narrow = new ConvertedValue(25L, null, "Int32", null, null);
        assertOneCountedGroup(matches, List.of(List.of(25L), boxed, List.of(narrow), List.of(25),
                List.of(new BigDecimal("25.00")), List.of(25d),
                List.of(new ConvertedValue(25L, null, "BigInteger", null, null))));
        var decimal = assertOneCountedGroup(matches, List.of(List.of(0.1d), List.of(new BigDecimal("0.10"))));
        var carried = new ConvertedValue((double) 0.1f, null, "Float32", null, null);
        var widened = assertOneCountedGroup(matches, List.of(List.of((double) 0.1f), List.of(carried),
                List.of(new ConvertedValue((double) 0.1f, null, "TapFloatValue", null, null))));
        assertThat(widened).isNotEqualTo(decimal);

        // A selected key must have one owner under exact widening, including nested leaves.
        var store = mock(MongoJoinResultStore.class);
        var keyed = new JoinReplicaFullLoad("shop", matches, store, List.of("payload"),
                mock(PdkJoinWriter.class), Runnable::run,
                new MapJoinStores());
        for (var number : List.of(carried, 0.1d, (double) 0.1f))
            assertThat(keyed.fact("order", Map.of("code", "C8", "payload", Map.of("qty", List.of(number))))).isTrue();
        var changes = ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(store, times(3)).stage(changes.capture());
        var keys = changes.getAllValues().stream().map(MongoJoinResultStore.Change::identity).toList();
        assertThat(keys.getFirst()).isEqualTo(keys.getLast()).isNotEqualTo(keys.get(1));
        var stamp = java.time.Instant.parse("2026-11-01T05:30:12.123Z");
        assertOneCountedGroup(matches, List.of(List.of(stamp),
                List.of(new ConvertedValue(stamp, null, "ZonedDateTime", "America/New_York", null)),
                List.of(new ConvertedValue(stamp, null, "RawOffsetDateTime", "-04:00", null))));
    }

    private static String assertOneCountedGroup(JoinReplicaMatches matches, List<?> values) {
        return assertGroupedPayloads(matches, values.stream().map(value -> Map.of("qty", value)).toList());
    }

    private static String assertGroupedPayloads(JoinReplicaMatches matches, List<?> values) {
        var store = mock(MongoJoinResultStore.class);
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of(),
                mock(PdkJoinWriter.class), Runnable::run,
                new MapJoinStores());
        for (int i = 0; i < values.size(); i++) {
            assertThat(load.fact("order" + i, Map.of("code", "C8", "payload", values.get(i)))).isTrue();
        }
        var changes = ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(store, times(values.size())).stage(changes.capture());
        var staged = changes.getAllValues();
        assertThat(staged).extracting(change -> change.identity().split(":")[0])
                .containsOnly(staged.getFirst().identity().split(":")[0]);
        assertThat(staged).extracting(MongoJoinResultStore.Change::identity).doesNotHaveDuplicates();
        for (int i = 0; i < staged.size(); i++) {
            assertThat(JoinStateEncoding.decodeRow(staged.get(i).row()))
                    .containsEntry("payload", values.get(i));
        }
        return staged.getFirst().identity().split(":")[0];
    }

    @Test void compositeJsonKeysCompareAllNumericPositionsWithoutChangingDeliveryImages() {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("x", TapstateType.JSON, false));
        fields.add(new SourceColumn("y", TapstateType.JSON, false));
        var plan = SqlFrontEnd.derive("SELECT o.x, o.y FROM orders o JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", COLUMNS)));
        var matches = preparedCustomers(plan);
        var store = mock(MongoJoinResultStore.class);
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of("x", "y"),
                mock(PdkJoinWriter.class), Runnable::run,
                new MapJoinStores());
        var integer = BigInteger.ONE.shiftLeft(63);
        var carried = new ConvertedValue(integer, null, "WideInteger", null, null);
        var decimal = new BigDecimal(integer);
        for (var x : List.of(carried, decimal)) {
            for (var y : List.of(carried, decimal, decimal.add(BigDecimal.ONE))) {
                var inner = new LinkedHashMap<String, Object>();
                inner.put("qty", y);
                inner.put("same", List.of(x, 1L));
                var ordered = x == carried ? inner : new LinkedHashMap<>(inner.reversed());
                assertThat(load.fact("41", Map.of("code", "C8", "x", x, "y", List.of(ordered)))).isTrue();
            }
        }
        var changes = ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(store, times(6)).stage(changes.capture());
        var rows = changes.getAllValues();
        assertThat(rows).extracting(MongoJoinResultStore.Change::identity).containsExactly(
                rows.getFirst().identity(), rows.getFirst().identity(), rows.getLast().identity(),
                rows.getFirst().identity(), rows.getFirst().identity(), rows.getLast().identity());
        assertThat(rows.getFirst().identity()).isNotEqualTo(rows.getLast().identity());
        assertThat(rows).extracting(c -> JoinStateEncoding.decodeRow(c.row()))
                .doesNotHaveDuplicates();
    }

    @Test void directScalarProjectionRetainsTheNativeIdInBothTargetModes() {
        var plan = SqlFrontEnd.derive("SELECT o.label AS native_id FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var id = new ConvertedValue("0123456789abcdef01234567", "OBJECT_ID", "TapStringValue", null, null);
        for (var keys : List.of(List.<String>of(), List.of("native_id"))) {
            var store = mock(MongoJoinResultStore.class);
            var load = new JoinReplicaFullLoad("shop", matches, store, keys,
                    mock(io.tapstate.adapters.pdk.PdkJoinWriter.class), Runnable::run,
                    new io.tapstate.runtime.engine.join.MapJoinStores());
            assertThat(load.fact("42", Map.of("label", id, "code", "C8"))).isTrue();
            var change = org.mockito.ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
            verify(store).stage(change.capture());
            assertThat(io.tapstate.runtime.engine.join.JoinStateEncoding.decodeRow(change.getValue().row()))
                    .containsEntry("native_id", id);
        }
    }

    @Test void carriedDecimalsWithDifferentScaleShareALogicalGroupButKeepBothImages() {
        var plan = SqlFrontEnd.derive("SELECT o.hub FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var store = mock(MongoJoinResultStore.class);
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of(),
                mock(io.tapstate.adapters.pdk.PdkJoinWriter.class), Runnable::run,
                new io.tapstate.runtime.engine.join.MapJoinStores());
        for (String amount : List.of("45.0", "45.00")) {
            var decimal = new ConvertedValue(new java.math.BigDecimal(amount), "decimal", "TapNumberValue", null, null);
            assertThat(load.fact(amount, Map.of("hub", decimal, "code", "C8"))).isTrue();
        }
        var changes = org.mockito.ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(store, times(2)).stage(changes.capture());
        assertThat(changes.getAllValues()).extracting(MongoJoinResultStore.Change::identity).doesNotHaveDuplicates();
        assertThat(changes.getAllValues()).extracting(change -> change.identity().split(":")[0])
                .containsOnly(changes.getValue().identity().split(":")[0]);
    }

    @Test void keyedDecimalProjectionKeepsScaleOutsideTheLogicalKey() {
        var plan = SqlFrontEnd.derive("SELECT o.hub, o.hub AS amount FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = preparedCustomers(plan);
        var store = mock(MongoJoinResultStore.class);
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of("hub"),
                mock(PdkJoinWriter.class), Runnable::run,
                new MapJoinStores());
        var values = List.of(new BigDecimal("7.0"), new BigDecimal("7.00"));
        for (var value : values) assertThat(load.fact("41", Map.of("hub", value, "code", "C8"))).isTrue();
        var changes = ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(store, times(2)).stage(changes.capture());
        assertThat(changes.getAllValues()).extracting(MongoJoinResultStore.Change::identity)
                .containsOnly(changes.getValue().identity());
        for (int i = 0; i < values.size(); i++) {
            var projected = JoinStateEncoding.decodeRow(changes.getAllValues().get(i).row());
            var event = (TapInsertRecordEvent) TapEventCodec.encode(
                    Envelope.insert(1, "physical", projected, null), new TapCodecsRegistry());
            assertThat(event.getAfter()).containsEntry("hub", values.get(i)).containsEntry("amount", values.get(i));
        }
    }

    @Test void nonFiniteKeysUseTheSameEqualityForMatchingAndReverseReferences() {
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o JOIN customers c ON o.hub=c.hub", TABLES);
        var scan = mock(SrsReplicaScan.class);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), scan,
                new SrsReplicaScan.Budget(1, 4096));
        when(scan.snapshot(anySet(), any())).thenAnswer(call -> {
            Consumer<SrsReplicaScan.View> read = call.getArgument(1);
            read.accept((index, equality, budget, emit) -> emit.accept(new SrsReplicaScan.Page(List.of(
                    Map.of("_id", 1, "hub", Double.NaN), Map.of("_id", 2, "hub", Double.POSITIVE_INFINITY),
                    Map.of("_id", 3, "hub", Double.NEGATIVE_INFINITY)), 90)));
            return true;
        });
        var state = new io.tapstate.runtime.engine.join.MapJoinStores();
        for (float key : new float[] {Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY}) {
            var fact = Map.<String, Object>of("id", 1, "hub", key);
            matches.persist(state, Float.toString(key), fact);
            var rows = new ArrayList<JoinReplicaMatches.Result>();
            assertThat(matches.enumerate(fact, rows::add)).isTrue();
            assertThat(rows).hasSize(1);
            var visited = new ArrayList<String>();
            matches.affected(Set.of("c"), Map.of("hub", (double) key), null, state, (id, row) -> visited.add(id));
            assertThat(visited).containsExactly(Float.toString(key));
        }
    }

    @Test void targetPeerUsesTheProjectedNumericCarrierOnlyWhenLossless() {
        var plan = SqlFrontEnd.derive("SELECT o.id, c.hub FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        var exact = matches.peerImage(Map.of("id", 7, "hub", 45));
        assertThat(exact).containsEntry("id", 7L).containsEntry("hub", java.math.BigDecimal.valueOf(45));
        assertThat(matches.peerImage(Map.of("hub", Float.NaN))).containsEntry("hub", Float.NaN);
        var fraction = new java.math.BigDecimal("7.5");
        assertThat(matches.peerImage(Map.of("id", fraction))).containsEntry("id", fraction);
    }

    @Test void targetPeersRetainNonFiniteDoubles() {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("reading", TapstateType.DOUBLE, true));
        var plan = SqlFrontEnd.derive("SELECT o.reading FROM orders o JOIN customers c ON o.code=c.code",
                List.of(new SourceTable("orders", fields), new SourceTable("customers", COLUMNS)));
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        for (double value : new double[] {42.5, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            assertThat(matches.peerImage(Map.of("reading", value))).containsEntry("reading", value);
        }
    }

    @Test void keyedReplayVerifiesTheFrozenProjectionBeforeReplacingItsWidth() throws Exception {
        var plan = SqlFrontEnd.derive("SELECT o.id, o.label FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        var writer = mock(PdkJoinWriter.class);
        var store = mock(MongoJoinResultStore.class);
        var load = new JoinReplicaFullLoad("pipeline", matches, store, List.of("id"), writer, Runnable::run,
                new MapJoinStores());
        var selected = JoinStateEncoding.encodeRow(Map.of("id", 41L));
        var key = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(selected));
        var before = Map.<String, Object>of("id", 41L, "label", "old");
        var after = Map.<String, Object>of("id", new ConvertedValue(41L, null, "Int32", null, null), "label", "new");
        var encoded = JoinStateEncoding.encodeRow(after);
        when(store.pending()).thenReturn(Optional.of(new MongoJoinResultStore.Effect("op", "41", key, encoded, 1, true)));
        var nullKey = new LinkedHashMap<>(before);
        nullKey.put("id", null);
        for (var invalid : List.of(selected, new byte[]{-1},
                JoinStateEncoding.encodeRow(Map.of("id", 42L, "label", "old")),
                JoinStateEncoding.encodeRow(nullKey))) {
            when(store.keyedBeforeImage("op")).thenReturn(Optional.of(new MongoJoinResultStore.KeyedBefore(invalid, false)));
            Assertions.assertThatThrownBy(() -> load.resume("41", null))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", "pipeline"), Map.entry("field", "join-results"));
                    });
        }
        verifyNoInteractions(writer);
        verify(store, never()).committed(any());
        verify(store, never()).settle(any());
        when(store.keyedBeforeImage("op")).thenReturn(Optional.of(new MongoJoinResultStore.KeyedBefore(
                JoinStateEncoding.encodeRow(before), false)));
        assertThat(load.resume("41", null)).isTrue();
        var order = inOrder(writer, store);
        order.verify(writer).requireSameKey(before, after);
        order.verify(writer).reconcile(eq(after), eq(1L), any(), any(),
                eq(new PdkJoinWriter.Replacement(before, false)));
        order.verify(store).committed("op");
        order.verify(store).settle("op");
    }

    @Test void countedReplayKeepsTheSharedFloorAcrossAnUnacknowledgedWithdrawal() throws Exception {
        var store = mock(MongoJoinResultStore.class);
        var writer = mock(PdkJoinWriter.class);
        var row = JoinStateEncoding.encodeRow(Map.of("id", 41L));
        var digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(row));
        var pending = new MongoJoinResultStore.Effect("op", "41", digest + ":" + digest, row, 1, false);
        when(store.pending()).thenReturn(Optional.of(pending));
        when(store.requirePendingAndCheckShared("op")).thenReturn(true);
        when(store.confirmedCount("op")).thenReturn(new MongoJoinResultStore.ConfirmedCount(2, true));
        doAnswer(call -> {
            call.getArgument(3, Runnable.class).run();
            var owners = call.getArgument(2, PdkJoinWriter.CountedPeers.class);
            assertThat(owners.owns(0, ignored -> false)).isFalse();
            verify(store, never()).confirmedCount(any());
            // Two rows precede the commit, one follows it. An interval covering both proves neither.
            assertThat(owners.owns(2, ignored -> false)).isTrue();
            assertThat(owners.owns(1, ignored -> false)).isTrue();
            assertThat(owners.owns(3, ignored -> false)).isFalse();
            assertThat(owners.confirmedCount(1, 2)).isEmpty();
            assertThat(owners.confirmedCount(1, 1)).hasValue(1);
            assertThat(owners.confirmedCount(2, 2)).hasValue(2);
            return null;
        }).when(writer).reconcile(any(), eq(1L), any(), any(), isNull());
        var load = new JoinReplicaFullLoad("pipeline", mock(JoinReplicaMatches.class), store,
                List.of(), writer, Runnable::run, null);
        assertThat(load.resume("41", null)).isTrue();
        verify(store).confirmedCount("op");
        verify(store, never()).countedImages(any(), any());
        verify(store).settle("op");
    }

    @Test void interruptedUpsertReplaysBeforeTheCurrentResultCanSettle() throws Exception {
        var store = mock(MongoJoinResultStore.class);
        var writer = mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
        var row = io.tapstate.runtime.engine.join.JoinStateEncoding.encodeRow(Map.of("id", 41));
        var selected = JoinStateEncoding.encodeRow(Map.of("id", 41L));
        var key = java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(selected));
        var pending = new MongoJoinResultStore.Effect("op", "41", key, row, 1, true);
        when(store.pending()).thenReturn(Optional.of(pending));
        var interrupted = new IllegalStateException("lost commit");
        doThrow(interrupted).doNothing().when(store).committed("op");
        var load = new JoinReplicaFullLoad("pipeline", mock(JoinReplicaMatches.class), store,
                List.of("id"), writer, Runnable::run, null);
        load.coordinate(List.of());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> load.resume("41", null)).isSameAs(interrupted);
        verify(store, never()).settle(any());
        verify(store, never()).confirmPrivate(any(), anyBoolean());
        assertThat(load.resume("41", null)).isTrue();
        verify(writer, times(2)).reconcile(any(), eq(1L), any(), any(), org.mockito.ArgumentMatchers.isNull());
        verify(store).settle("op");
        verify(store).confirmPrivate("41", false);
    }

    @Test void onlyAnUnconfirmedReplayChecksOtherOwnersAcrossPages() throws Exception {
        var store = mock(MongoJoinResultStore.class);
        var writer = mock(PdkJoinWriter.class);
        var row = JoinStateEncoding.encodeRow(Map.of("id", 41L));
        var key = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(row));
        when(store.pending()).thenReturn(Optional.of(new MongoJoinResultStore.Effect("op", "41", key, row, 1, true)));
        when(store.confirmedCount("op")).thenReturn(
                new MongoJoinResultStore.ConfirmedCount(1, false), new MongoJoinResultStore.ConfirmedCount(0, false));
        var other = JoinStateEncoding.encodeRow(Map.of("id", "other"));
        var alias = JoinStateEncoding.encodeRow(Map.of("id", "alias"));
        var otherKey = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(other));
        var aliasKey = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(alias));
        when(store.countedImages("op", null)).thenReturn(List.of(new MongoJoinResultStore.Peer(otherKey, other, 1)));
        when(store.countedImages("op", otherKey)).thenReturn(List.of(new MongoJoinResultStore.Peer(aliasKey, alias, 1)));
        var refused = new IllegalStateException("alias");
        doAnswer(call -> {
            var owners = call.getArgument(2, PdkJoinWriter.CountedPeers.class);
            var prior = owners.confirmedCount(1, 1);
            assertThat(prior).hasValue(1);
            if (!owners.owns(1, candidate -> candidate.get("id").equals("alias"))) throw refused;
            return null;
        }).when(writer).reconcile(any(), eq(1L), any(), any(), isNull());
        var load = new JoinReplicaFullLoad("pipeline", mock(JoinReplicaMatches.class), store,
                List.of("id"), writer, Runnable::run, null);
        assertThat(load.resume("41", null)).isTrue();
        verify(store).confirmedCount("op");
        verify(store, never()).countedImages(any(), any());
        Assertions.assertThatThrownBy(() -> load.resume("41", null)).isSameAs(refused);
        verify(store, times(2)).confirmedCount("op");
        verify(store).countedImages("op", otherKey);
        verify(store).settle("op");
    }

    @Test void equalResultsAcrossPagesUseOneCountButStillCheckEveryConfiguredKey() {
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        for (var keys : List.of(List.<String>of(), List.of("id"))) {
            var store = org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoJoinResultStore.class);
            var load = new JoinReplicaFullLoad("pipeline", matches, store, keys,
                    org.mockito.Mockito.mock(io.tapstate.adapters.pdk.PdkJoinWriter.class), Runnable::run,
                    new io.tapstate.runtime.engine.join.MapJoinStores());
            assertThat(load.fact("41", Map.of("id", 41, "code", "C7"))).isTrue();
            var changes = org.mockito.ArgumentCaptor.forClass(io.tapstate.adapters.mongostore.MongoJoinResultStore.Change.class);
            org.mockito.Mockito.verify(store, org.mockito.Mockito.atLeastOnce()).stage(changes.capture());
            assertThat(changes.getAllValues()).extracting(change -> change.count())
                    .isEqualTo(keys.isEmpty() ? List.of(2L) : List.of(1L, 1L));
        }
    }

    @Test void dimensionKeyMoveVisitsBothBucketsOnceAndIgnoresUnrelatedFacts() {
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label FROM orders o LEFT JOIN customers c "
                + "ON o.code=c.code OR o.hub=c.hub", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        var state = new io.tapstate.runtime.engine.join.MapJoinStores(1);
        matches.persist(state, "old", Map.of("code", "C7", "hub", 10));
        matches.persist(state, "overlap", Map.of("code", "C7", "hub", 7L));
        matches.persist(state, "new", Map.of("code", "C8", "hub", 7.0d));
        matches.persist(state, "other", Map.of("code", "C9", "hub", 9));
        var visited = new ArrayList<String>();
        assertThat(matches.affected(Set.of("c"), Map.of("code", "C7", "hub", 7),
                Map.of("code", "C8", "hub", 8), state, (id, row) -> visited.add(id))).isTrue();
        assertThat(visited).containsExactlyInAnyOrder("old", "overlap", "new");
        visited.clear();
        assertThat(matches.affected(Set.of("c"), Map.of("id", 7), null, state,
                (id, row) -> visited.add(id))).isFalse();
        assertThat(visited).isEmpty();
    }

    @Test void aRejectedPageIsDiscardedForEveryTargetBeforeTheFactIsRetried() {
        var controls = mock(io.tapstate.spi.store.SrsReplicaControlStore.class);
        var dimension = dimension("customers", controls);
        var id = dimension.table().id();
        var anchor = new io.tapstate.spi.store.SrsTableCheckpoint(
                new io.tapstate.spi.store.SrsModelKey("chain", "customers", "cache", 1, 1), -1);
        var ready = io.tapstate.spi.store.SrsReplicaControl.reserved(id, id.shortName(0), 1)
                .startBuild("writer", 1, anchor).finishScan("writer", anchor).publishReady("writer");
        when(controls.load(id)).thenReturn(Optional.of(ready));
        var scan = mock(SrsReplicaScan.class);
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        when(scan.snapshot(anySet(), any())).thenAnswer(invocation -> {
            int attempt = attempts.incrementAndGet();
            Consumer<SrsReplicaScan.View> read = invocation.getArgument(1);
            read.accept((index, equality, budget, emit) -> emit.accept(new SrsReplicaScan.Page(List.of(
                    Map.of("_id", 1, "code", "C7", "label", attempt == 1 ? "old" : "new")), 70)));
            return attempt == 2;
        });
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension), scan, new SrsReplicaScan.Budget(1, 4096));
        var counted = mock(MongoJoinResultStore.class);
        var keyed = mock(MongoJoinResultStore.class);
        var state = new io.tapstate.runtime.engine.join.MapJoinStores();
        var writer = mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
        var load = new JoinReplicaFullLoad("shop", matches, counted, List.of(), writer, Runnable::run, state);
        var peer = new JoinReplicaFullLoad("shop", matches, keyed, List.of("id"), writer, Runnable::run, state);
        load.coordinate(List.of(peer));
        var fact = Map.<String, Object>of("id", 41, "code", "C7");

        matches.withSharedLookup(() -> assertThat(load.fact("41", fact)).isTrue());

        var ordered = inOrder(keyed, counted);
        ordered.verify(keyed).stage(any());
        ordered.verify(keyed).restartFact("41");
        ordered.verify(counted).restartFact("41");
        ordered.verify(keyed).stage(any());
        var accepted = org.mockito.ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(counted).stage(accepted.capture());
        assertThat(accepted.getValue().count()).isOne();
        assertThat(io.tapstate.runtime.engine.join.JoinStateEncoding.decodeRow(accepted.getValue().row()))
                .containsEntry("label", "new");
        verify(counted).confirmPrivate("41", true);
        assertThat(attempts.get()).isEqualTo(2);
    }

    @Test void aRejectedSnapshotAfterPageSettlementRecomputesBeforeRetractingStaleRows() {
        var matches = mock(JoinReplicaMatches.class);
        var store = mock(MongoJoinResultStore.class);
        var writer = mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
        var state = new io.tapstate.runtime.engine.join.MapJoinStores();
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of("id"), writer, Runnable::run, state);
        var page = new java.util.ArrayDeque<MongoJoinResultStore.Change>();
        var visible = new java.util.HashMap<Object, Long>();
        var stale = new java.util.ArrayDeque<MongoJoinResultStore.Change>();
        var original = new java.util.concurrent.atomic.AtomicReference<MongoJoinResultStore.Change>();
        var attempt = new java.util.concurrent.atomic.AtomicInteger();
        when(store.stage(any())).thenAnswer(call -> {
            if (page.size() == 256) return MongoJoinResultStore.Stage.FULL;
            original.compareAndSet(null, call.getArgument(0));
            page.add(call.getArgument(0));
            return MongoJoinResultStore.Stage.ACCEPTED;
        });
        when(store.staged()).thenAnswer(call -> java.util.Optional.ofNullable(page.poll()));
        when(store.stale()).thenAnswer(call -> java.util.Optional.ofNullable(stale.poll()));
        doAnswer(call -> { page.clear(); return null; }).when(store).restartFact("order");
        when(store.dispatch(any())).thenAnswer(call -> {
            MongoJoinResultStore.Change change = call.getArgument(0);
            return new MongoJoinResultStore.Effect(change.identity(), change.fact(), change.identity(),
                    change.row(), change.count(), true);
        });
        doAnswer(call -> {
            Map<String, Object> row = call.getArgument(0);
            long count = call.getArgument(1);
            if (count == 0) visible.remove(row.get("id"));
            else visible.put(row.get("id"), count);
            return null;
        }).when(writer).reconcile(anyMap(), anyLong(), any(), any(), any());
        when(matches.enumerate(any(), any())).thenAnswer(call -> {
            Consumer<JoinReplicaMatches.Result> emit = call.getArgument(1);
            boolean accepted = attempt.incrementAndGet() == 2;
            for (int i = 0; i < 257; i++) {
                int key = accepted ? i + 1 : i;
                emit.accept(new JoinReplicaMatches.Result(List.of(), Map.of("id", key)));
            }
            verify(store, never()).confirmPrivate(any(), anyBoolean());
            verify(store, never()).stale();
            if (!accepted) {
                assertThat(visible).hasSize(256);
                var first = original.get();
                stale.add(new MongoJoinResultStore.Change("order", first.identity(), first.row(), 0, true));
            }
            return accepted;
        });
        assertThat(load.fact("order", Map.of("id", 1))).isTrue();
        assertThat(visible).hasSize(257).doesNotContainKey(0).containsKeys(1, 256, 257);
        verify(store).restartFact("order");
        verify(store).confirmPrivate("order", true);
    }

    @Test void aPersistentlyUnavailableSnapshotStopsWithoutPublishingOrAdvancingTheFact() {
        var controls = mock(io.tapstate.spi.store.SrsReplicaControlStore.class);
        var dimension = dimension("customers", controls);
        var id = dimension.table().id();
        var anchor = new io.tapstate.spi.store.SrsTableCheckpoint(
                new io.tapstate.spi.store.SrsModelKey("chain", "customers", "cache", 1, 1), -1);
        var ready = io.tapstate.spi.store.SrsReplicaControl.reserved(id, id.shortName(0), 1)
                .startBuild("writer", 1, anchor).finishScan("writer", anchor).publishReady("writer");
        when(controls.load(id)).thenReturn(Optional.of(ready));
        var scan = mock(SrsReplicaScan.class);
        when(scan.snapshot(anySet(), any())).thenReturn(false, false, true);
        var plan = SqlFrontEnd.derive("SELECT o.id FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension), scan, new SrsReplicaScan.Budget(1, 4096));
        var store = mock(MongoJoinResultStore.class);
        var state = new io.tapstate.runtime.engine.join.MapJoinStores();
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of(),
                mock(io.tapstate.adapters.pdk.PdkJoinWriter.class), Runnable::run, state);

        assertThat(load.fact("41", Map.of("id", 41, "code", "C7"))).isFalse();
        verify(store, times(2)).restartFact("41");
        verify(store, never()).dispatch(any());
        verify(store, never()).confirmPrivate(anyString(), anyBoolean());
        assertThat(state.fact("41")).isNull();
    }

    @Test void onlyCompletePagesAtTheSameReplicaRevisionCanBeSharedForOneChange() {
        var pages = new Pages();
        var controls = mock(io.tapstate.spi.store.SrsReplicaControlStore.class);
        var dimension = dimension("customers", controls);
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension), pages, new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var id = dimension.table().id();
        var anchor = new io.tapstate.spi.store.SrsTableCheckpoint(
                new io.tapstate.spi.store.SrsModelKey("chain", "customers", "cache", 1, 1), -1);
        var ready = io.tapstate.spi.store.SrsReplicaControl.reserved(id, id.shortName(0), 1)
                .startBuild("writer", 1, anchor).finishScan("writer", anchor).publishReady("writer");
        org.mockito.Mockito.when(controls.load(id)).thenReturn(Optional.of(ready));
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        matches.withSharedLookup(() -> {
            for (int n = 0; n < 3; n++) assertThat(matches.enumerate(Map.of("id", n, "code", "C8"), rows::add)).isTrue();
            assertThat(rows).extracting(row -> row.projection().get("id")).containsExactly(0L, 1L, 2L);
            assertThat(pages.scans).isOne();
            var next = new io.tapstate.spi.store.SrsReplicaControl.Write("update", 0);
            var changed = ready.beginWrite("writer", next).confirmWrite("writer", next);
            org.mockito.Mockito.when(controls.load(id)).thenReturn(Optional.of(changed));
            matches.enumerate(Map.of("id", 4, "code", "C8"), rows::add);
            assertThat(pages.scans).isEqualTo(2);
            matches.enumerate(Map.of("id", 5, "code", "C7"), rows::add);
            matches.enumerate(Map.of("id", 6, "code", "C7"), rows::add);
            assertThat(pages.scans).isEqualTo(4);
            assertThat(rows).hasSize(8);
        });
        matches.enumerate(Map.of("id", 7, "code", "C7"), rows::add);
        assertThat(pages.scans).isEqualTo(5);
    }

    @Test void knownEmptyPagesAreReusableOnlyWhileTheReplicaRemainsReadable() {
        var pages = new Pages();
        var controls = mock(io.tapstate.spi.store.SrsReplicaControlStore.class);
        var dimension = dimension("customers", controls);
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension), pages, new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var id = dimension.table().id();
        var anchor = new io.tapstate.spi.store.SrsTableCheckpoint(
                new io.tapstate.spi.store.SrsModelKey("chain", "customers", "cache", 1, 1), -1);
        var ready = io.tapstate.spi.store.SrsReplicaControl.reserved(id, id.shortName(0), 1)
                .startBuild("writer", 1, anchor).finishScan("writer", anchor).publishReady("writer");
        var unavailable = ready.beginWrite("writer", new io.tapstate.spi.store.SrsReplicaControl.Write("move", 0));
        when(controls.load(id)).thenReturn(Optional.of(ready), Optional.of(ready), Optional.of(unavailable), Optional.empty());
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        var fact = Map.<String, Object>of("id", 7, "code", "missing");
        matches.withSharedLookup(() -> {
            assertThat(matches.enumerate(fact, rows::add)).isTrue();
            assertThat(matches.enumerate(fact, rows::add)).isTrue();
            assertThat(pages.scans).isOne();
            assertThat(matches.enumerate(fact, rows::add)).isTrue();
            assertThat(matches.enumerate(fact, rows::add)).isTrue();
            assertThat(pages.scans).isEqualTo(3);
        });
        assertThat(rows).isEmpty();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> matches.awaitApplied(Set.of("c"), 1, () -> {}))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_CONSUMER_UNAVAILABLE));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sparseUpdatesCannotInstallAnAmbiguousNestedKey(boolean interrupted) {
        applyFactUpdate(interrupted, true, false, true);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "false,false,false", "true,false,false", "false,true,false", "true,true,false",
            "false,false,true", "true,false,true"
    })
    void factCdcUsesOnlyVerifiedOriginalAssignmentsBeforeAck(boolean interrupted, boolean widerKey, boolean invalid) {
        applyFactUpdate(interrupted, widerKey, invalid, false);
    }

    private void applyFactUpdate(boolean interrupted, boolean widerKey, boolean invalid, boolean legacy) {
        var fields = new ArrayList<>(COLUMNS);
        fields.add(new SourceColumn("profile", TapstateType.JSON, true));
        var plan = SqlFrontEnd.derive("SELECT o.id, o.hub FROM orders o JOIN customers c ON "
                        + (legacy ? "o.profile=c.profile" : "o.code=c.code"),
                List.of(new SourceTable("orders", fields), new SourceTable("customers", fields)));
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var state = new io.tapstate.runtime.engine.join.MapJoinStores();
        java.util.function.Function<Map<String, Object>, String> identity = row ->
                java.util.Base64.getEncoder().encodeToString(io.tapstate.runtime.srs.RowKeyV1.encode(
                        Map.of("key", List.of(row.get("id")))));
        String one = identity.apply(Map.of("id", 1));
        var address = new ConvertedValue(Map.of("city", "London", "postal", 12), "address", "TapMapValue", null, null);
        var originalProfile = Map.of("retired", true, "keep", "unchanged", "address", address);
        var profile = new ConvertedValue(originalProfile, "document", "TapMapValue", null, null);
        matches.persist(state, one, Map.of("id", 1, "code", "C7", "hub", 10,
                "profile", interrupted ? profile : originalProfile));
        var prepared = mock(JoinReplicaPreparation.class);
        var store = mock(MongoJoinResultStore.class);
        when(prepared.results()).thenReturn(store);
        when(prepared.matches()).thenReturn(matches);
        when(prepared.pipeline()).thenReturn("shop");
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "shop", 1);
        var run = new io.tapstate.spi.store.SrsConsumerRun(scope, "chain", "src", 1, "member", "boot", 1, 1, 1);
        var source = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L));
        var input = new JoinReplicaPreparation.Input(source, "src", "", "", "orders", "orders");
        when(prepared.inputs()).thenReturn(Map.of("o", input));
        var event = new MongoJoinResultStore.Event("orders", 2, 0);
        when(store.beginEvent(event, -1)).thenReturn(true);
        Object incomingId = widerKey ? (Object) 1L : 1;
        var row = Map.<String, Object>of("id", incomingId, "code", "C9", "profile.address.city",
                legacy ? new ConvertedValue(25d, null, "TapNumberValue", null, null) : "Paris");
        assertThat(identity.apply(row)).isEqualTo(one);
        var delta = invalid ? new RowDelta("id", List.of("payload.nested"), List.of("hub"))
                : new RowDelta("id", widerKey ? List.of("profile.address.city") : List.of(),
                        List.of("hub", "profile.retired"));
        var logged = new SrsLogRecord(null, io.tapstate.core.event.Op.UPDATE, 9, Map.of(), row, 1,
                run.originalClaim(), 2, delta);
        var log = mock(SrsLogStore.class);
        when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new io.tapstate.spi.store.SrsLogBatch(
                new io.tapstate.spi.store.SrsLogBounds(0, -1), Map.of(0L, logged)));
        var stores = mock(SrsStores.class);
        when(prepared.stores()).thenReturn(stores);
        when(stores.log()).thenReturn(log);
        when(stores.models()).thenReturn(mock(io.tapstate.spi.store.SrsModelStore.class));
        when(store.openEvent()).thenReturn(Optional.of(event));
        var load = new JoinReplicaFullLoad("shop", matches, store, List.of(),
                mock(io.tapstate.adapters.pdk.PdkJoinWriter.class), Runnable::run, state);
        var changes = new JoinReplicaChanges(prepared, load, state, "o", List.of("id"), identity, () -> {});
        if (legacy) {
            var prior = state.fact(one);
            var failure = Assertions.catchThrowable(() -> {
                if (interrupted) changes.interrupted(null);
                else changes.accept(Envelope.update(9, "orders", Map.of(), row, null).withOrder(new SourceOrder(2, 0)));
            });
            assertThat(failure).isInstanceOfSatisfying(TapstateException.class, problem -> {
                assertThat(problem.code().code()).isEqualTo("TS0480070");
                assertThat(problem.args()).containsExactly(Map.entry("pipeline", "shop"));
            });
            assertThat(state.fact(one)).isEqualTo(prior);
            verify(store, never()).stage(any());
            verify(store, never()).confirmPrivate(any(), anyBoolean());
            verify(store, never()).finishEvent(any());
            return;
        }
        var incoming = interrupted ? changes.interrupted(null).orElseThrow()
                : Envelope.update(9, "orders", Map.of(), row, null).withOrder(new SourceOrder(2, 0));
        if (invalid) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> changes.accept(incoming))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_CONSUMER_UNAVAILABLE));
            assertThat(state.fact(one)).containsEntry("hub", 10).containsEntry("code", "C7");
            verify(store, never()).stage(any());
            verify(store, never()).finishEvent(any());
            return;
        }
        changes.accept(incoming);
        verify(store).finishEvent(event);
        assertThat(state.fact(one)).doesNotContainKey("hub").containsEntry("code", "C7");
        var expected = Map.of("keep", "unchanged", "address", widerKey
                ? new ConvertedValue(Map.of("city", "Paris", "postal", 12), "address", "TapMapValue", null, null)
                : address);
        assertThat(state.fact(one)).doesNotContainKeys("profile.retired", "profile.address.city")
                .containsEntry("profile", interrupted
                        ? new ConvertedValue(expected, "document", "TapMapValue", null, null) : expected);
        assertThat(originalProfile).containsEntry("retired", true).containsEntry("address", address);
        assertThat(address.value()).isEqualTo(Map.of("city", "London", "postal", 12));
        var change = org.mockito.ArgumentCaptor.forClass(MongoJoinResultStore.Change.class);
        verify(store).stage(change.capture());
        assertThat(change.getValue().count()).isEqualTo(2);
        assertThat(io.tapstate.runtime.engine.join.JoinStateEncoding.decodeRow(change.getValue().row()))
                .containsEntry("hub", null);
    }

    @Test void retainedReplacementReadsBoundedPagesAndChecksEachModelRange() {
        var prepared = mock(JoinReplicaPreparation.class);
        var store = mock(MongoJoinResultStore.class);
        var stores = mock(SrsStores.class);
        var log = mock(SrsLogStore.class);
        var models = mock(io.tapstate.spi.store.SrsModelStore.class);
        when(prepared.results()).thenReturn(store);
        when(prepared.stores()).thenReturn(stores);
        when(prepared.matches()).thenReturn(mock(JoinReplicaMatches.class));
        when(stores.log()).thenReturn(log);
        when(stores.models()).thenReturn(models);
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "shop", 1);
        var run = new io.tapstate.spi.store.SrsConsumerRun(scope, "chain", "src", 1, "member", "boot", 1, 1, 1);
        var source = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L));
        var input = new JoinReplicaPreparation.Input(source, "src", "", "", "orders", "orders");
        when(prepared.inputs()).thenReturn(Map.of("o", input));
        var event = new MongoJoinResultStore.Event("orders", 2, 0);
        when(store.beginEvent(event, -1)).thenReturn(true);
        when(store.checkpoint()).thenReturn(new MongoJoinResultStore.Checkpoint(4, 2, null, true));
        var state = new io.tapstate.runtime.engine.join.MapJoinStores();
        var current = Map.<String, Object>of("id", 42, "label", "replacement");
        state.putFact("42", current);
        var bounds = new io.tapstate.spi.store.SrsLogBounds(300, -1);
        when(log.bounds(anyString())).thenReturn(bounds);
        var reads = new ArrayList<Integer>();
        when(log.readBatch(anyString(), anyLong(), anyInt())).thenAnswer(call -> {
            long start = call.getArgument(1);
            int size = call.getArgument(2);
            reads.add(size);
            var records = new LinkedHashMap<Long, SrsLogRecord>();
            for (long seq = start; seq < start + size && seq <= 300; seq++) {
                records.put(seq, new SrsLogRecord(null, io.tapstate.core.event.Op.INSERT, 9, null,
                        seq == 257 ? current : Map.of("id", 7), seq < 80 ? 1 : 2, run.originalClaim(), 2));
            }
            return new io.tapstate.spi.store.SrsLogBatch(bounds, records);
        });
        var load = mock(JoinReplicaFullLoad.class);
        when(load.fact(any(), any(), any())).thenReturn(true);
        var changes = new JoinReplicaChanges(prepared, load, state, "o", List.of("id"),
                row -> row.get("id").toString(), () -> {});
        changes.accept(Envelope.delete(1, "orders", Map.of("id", 42), null).withOrder(new SourceOrder(2, 0)));
        verify(load).fact("42", current, new MongoJoinResultStore.Event("orders", 2, 257));
        verify(store).finishEvent(event);
        assertThat(reads).hasSizeBetween(2, 5).allMatch(size -> size <= 256);
        verify(models, atMost(10)).requireEvent(any(), anyString(), anyLong(), any());
        String ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName("chain", "orders");
        var first = new io.tapstate.spi.store.SrsModelKey("chain", "orders", "cache", 2, 1);
        var second = new io.tapstate.spi.store.SrsModelKey("chain", "orders", "cache", 2, 2);
        verify(models).requireEvent(first, ring, 79L, run.originalClaim());
        verify(models).requireEvent(second, ring, 80L, run.originalClaim());
        verify(models).requireEvent(second, ring, 257L, run.originalClaim());

        clearInvocations(load, store);
        var deletion = Envelope.delete(1, "orders", Map.of("id", 42), null).withOrder(new SourceOrder(2, 0));
        var refused = ThreeLayerStorePort.refused();
        doThrow(refused).when(models).requireEvent(second, ring, 80L, run.originalClaim());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> changes.accept(deletion)).isSameAs(refused);
        verify(load).requireSelectedFact(deletion.before());
        verify(load, times(80)).requireSelectedFact(Map.of("id", 7));
        verifyNoMoreInteractions(load);
        verify(store, never()).finishEvent(any());

        clearInvocations(load);
        when(prepared.pipeline()).thenReturn("orders-copy");
        var legacy = Map.<String, Object>of("id", 42, "label", new ConvertedValue(25d, null, "TapNumberValue", null, null));
        var candidate = new SrsLogRecord(null, Op.INSERT, 9, null, legacy, 1, run.originalClaim(), 2);
        doReturn(new SrsLogBatch(bounds, Map.of(1L, candidate)))
                .when(log).readBatch(anyString(), eq(1L), anyInt());
        when(log.bounds(anyString())).thenReturn(new SrsLogBounds(1, -1));
        doAnswer(call -> {
            JoinStateEncoding.requireCompatibleKeys("orders-copy", List.of("label"), legacy);
            return null;
        }).when(load).requireSelectedFact(legacy);
        Assertions.assertThatThrownBy(() -> changes.accept(deletion))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code().code()).isEqualTo("TS0480070");
                    assertThat(failure.args()).containsOnly(Map.entry("pipeline", "orders-copy"));
                });
        verify(load, never()).fact(any(), any(), any());
        verify(store, never()).beginEvent(any(), anyLong());
        verify(store, never()).finishEvent(any());
        assertThat(state.fact("42")).isEqualTo(current);

        clearInvocations(load);
        var incomplete = new SrsLogRecord(null, Op.INSERT, 9, null,
                null, 1, run.originalClaim(), 2);
        doReturn(new SrsLogBatch(bounds, Map.of(1L, incomplete)))
                .when(log).readBatch(anyString(), eq(1L), anyInt());
        Assertions.assertThatThrownBy(() -> changes.accept(deletion))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", "orders-copy"),
                            Map.entry("field", "join-recovery-input"));
                });
        verify(load).requireSelectedFact(deletion.before());
        verifyNoMoreInteractions(load);
        verify(store, never()).finishEvent(any());
        assertThat(state.fact("42")).isEqualTo(current);

        clearInvocations(load);
        doReturn(new io.tapstate.spi.store.SrsLogBatch(bounds, Map.of()))
                .when(log).readBatch(anyString(), eq(1L), anyInt());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> changes.accept(deletion))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_CONSUMER_UNAVAILABLE));
        verify(load).requireSelectedFact(deletion.before());
        verifyNoMoreInteractions(load);
        verify(store, never()).finishEvent(any());

        // A duplicate may arrive after the original source evidence has expired.
        when(store.alreadySettled(event, -1)).thenReturn(true);
        changes.accept(deletion);
        verify(store, never()).beginEvent(any(), anyLong());
        verify(store, never()).finishEvent(any());
        verify(load, never()).fact(any(), any(), any());
    }

    private static JoinReplicaMatches.Dimension dimension(String table) {
        return dimension(table, mock(io.tapstate.spi.store.SrsReplicaControlStore.class));
    }

    private static JoinReplicaMatches.Dimension dimension(String table, io.tapstate.spi.store.SrsReplicaControlStore controls) {
        var id = new SrsReplicaId(new CacheBusinessScope("cluster", 1, "cache"), "source", "chain", "db", "", table);
        return new JoinReplicaMatches.Dimension(new SrsReplicaScan.Table(id, 1, 1, -1),
                new SrsReplicaRows(table, List.of("id"), "_id", "_original"), "chain", controls, () -> {});
    }

    private static final class Pages implements SrsReplicaScan {
        private int scans;
        private final Set<Index> indexes = new HashSet<>();
        @Override public boolean prepare(Index index) { indexes.add(index); return true; }
        @Override public boolean snapshot(Set<Index> requested, Consumer<View> read) {
            assertThat(requested).isEqualTo(indexes);
            read.accept((index, equality, budget, pages) -> {
                scans++;
                for (var row : List.<Map<String, Object>>of(
                        Map.of("_id", 1, "code", "C7", "label", "same", "qty", 25),
                        Map.of("_id", 2, "code", "C8", "hub", 7, "label", "same", "qty", 25),
                        Map.of("_id", 3, "code", "C7", "hub", 7, "label", "both", "qty", 25))) {
                    if (row.entrySet().containsAll(equality.entrySet())) pages.accept(new Page(List.of(row), 70));
                }
            });
            return true;
        }

        @Override public Optional<List<Map<String, Object>>> matching(SrsReplicaId id, long generation,
                long version, long floor, List<String> index, List<Map<String, Object>> keys) {
            throw new AssertionError("unbounded lookup");
        }
    }
}
