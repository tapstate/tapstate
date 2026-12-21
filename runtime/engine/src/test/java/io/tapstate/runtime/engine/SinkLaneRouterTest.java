package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.config.Config;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.common.NestDeleteReceiptKey;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.nest.HeapKeyedStateStore;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.sink.internal.NestDeleteWriter;
import io.tapstate.spi.store.PipelineIntentScope;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class SinkLaneRouterTest {
    private static final ChainAxes AXES = ChainAxes.assign(List.of("orders"));
    private static final SinkTarget TARGET = new SinkTarget("orders", List.of("id"));
    private static HazelcastInstance first;
    private static HazelcastInstance second;

    @BeforeAll
    static void startMembers() {
        String cluster = "sink-lane-router-" + UUID.randomUUID();
        first = Hazelcast.newHazelcastInstance(config(cluster));
        second = Hazelcast.newHazelcastInstance(config(cluster));
        assertThat(first.getCluster().getMembers()).hasSize(2);
    }

    @AfterAll
    static void stopMembers() {
        if (second != null) second.shutdown();
        if (first != null) first.shutdown();
    }

    @Test
    void keyOnlyUpdatesRequireThePhysicalTargetToHaveNoSecondaryUniqueKeys() {
        var primary = new TargetKeyConstraints(List.of(List.of("id")), true, false, Map.of());
        var secondary = new TargetKeyConstraints(List.of(List.of("id"), List.of("externalCode")),
                true, false, Map.of());
        assertThat(new SinkLaneClaims("sync", "orders", TARGET, primary).routesByKeyOnly("id")).isTrue();
        assertThat(new SinkLaneClaims("sync", "orders", TARGET, primary).routesByKeyOnly("externalCode")).isFalse();
        assertThat(new SinkLaneClaims("sync", "orders", TARGET, secondary).routesByKeyOnly("id")).isFalse();
        assertThat(new SinkLaneClaims("sync", "orders", TARGET, TargetKeyConstraints.unknown()).routesByKeyOnly("id")).isFalse();
    }

    @Test
    void selectedMatchFieldsRequireOneCompletePhysicalUniqueKeyAtPreparation() {
        var key = List.of("tenant", "order_no");
        var target = new SinkTarget("archive_orders", key, true);
        var types = Map.of("tenant", TapstateType.STRING, "order_no", TapstateType.INT64);
        var reversed = List.of("order_no", "tenant");
        for (var constraints : List.of(
                TargetKeyConstraints.unknown(),
                new TargetKeyConstraints(List.of(List.of("_id")), true, true, types, true),
                new TargetKeyConstraints(List.of(List.of("tenant"), List.of("order_no")), true, false, types, true),
                new TargetKeyConstraints(List.of(List.of("tenant", "order_no", "region")), true, false, types, true),
                new TargetKeyConstraints(List.of(reversed), false, false, types, true),
                new TargetKeyConstraints(List.of(reversed), true, false, types),
                new TargetKeyConstraints(List.of(reversed), true, false, Map.of("tenant", TapstateType.STRING), true))) {
            assertThatThrownBy(() -> new SinkLaneRouter("copy", Map.of("src", target),
                    Map.of("src", constraints), null, Map.of()))
                    .isInstanceOfSatisfying(TapstateException.class, e -> {
                        assertThat(e.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN);
                        assertThat(e.args()).containsEntry("stream", "src").containsEntry("node", "copy");
                    });
        }
    }

    @Test
    void reversedPhysicalIndexSupportsTheSelectedTupleWithoutReservingOrdinaryInserts() throws Exception {
        var target = new SinkTarget("archive_orders", List.of("tenant", "order_no"), true);
        var constraints = new TargetKeyConstraints(List.of(List.of("order_no", "tenant")), true, false,
                Map.of("tenant", TapstateType.STRING, "order_no", TapstateType.INT64), true);
        try (var f = fixture(Map.of("orders", target), Map.of("orders", constraints), 16)) {
            var row = Envelope.insert(1, "orders", Map.of("tenant", "A", "order_no", 1), null);
            f.router.process(0, new TestInbox(List.of(row)));
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(row);
        }
    }

    @Test
    void nonUniqueMatchFieldStreamsBypassLaneClaimsWhileUniquePeersStayCoordinated() throws Exception {
        var uniqueTarget = new SinkTarget("orders", List.of("order_no"), SinkTarget.MatchMode.COORDINATED_UNIQUE);
        var nonUniqueTarget = new SinkTarget("events", List.of("tag"), SinkTarget.MatchMode.NON_UNIQUE);
        var uniqueConstraints = new TargetKeyConstraints(List.of(List.of("order_no")), true, false,
                Map.of("order_no", TapstateType.INT64), true);
        var mixedTargets = Map.of("orders", uniqueTarget, "events", nonUniqueTarget);
        var evidence = Map.of("orders", uniqueConstraints, "events", TargetKeyConstraints.unknown());
        var claims = SinkLaneClaims.prepare("copy", mixedTargets, evidence);
        assertThat(claims).containsOnlyKeys("orders");

        // Sharing the exact same physical table between a unique stream and a non-unique stream is rejected.
        var conflicting = Map.of(
                "orders", new SinkTarget("shared_tbl", List.of("order_no"), SinkTarget.MatchMode.COORDINATED_UNIQUE),
                "events", new SinkTarget("shared_tbl", List.of("tag"), SinkTarget.MatchMode.NON_UNIQUE));
        assertThatThrownBy(() -> SinkLaneClaims.prepare("copy", conflicting, evidence))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));

        try (var f = fixture(mixedTargets, evidence, 16)) {
            var nonUniqueMissingOldTag = Envelope.update(1, "events",
                    Map.of("id", 7), Map.of("id", 7, "tag", "new"), null);
            var uniqueMove = Envelope.update(2, "orders",
                    Map.of("order_no", 1L), Map.of("order_no", 2L), null);
            f.router.process(0, new TestInbox(List.of(nonUniqueMissingOldTag, uniqueMove)));
            var emitted = f.drain(SinkRouter.BY_KEY);
            assertThat(emitted).hasSize(3);
            assertThat(emitted.get(0)).isSameAs(nonUniqueMissingOldTag);
            f.ack((SinkLaneCommand.Fence) emitted.get(1));
            f.ack((SinkLaneCommand.Fence) emitted.get(2));
            var applied = f.onlyMove();
            assertThat(applied.row()).isSameAs(uniqueMove);
            f.ack(applied);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void uncoordinatedUniqueStreamsBypassLaneClaimsWhileInferredPeersStayCoordinated() throws Exception {
        var uncoordinatedTarget = new SinkTarget("orders", List.of("order_no"),
                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        var inferredTarget = new SinkTarget("customers", List.of("id"), SinkTarget.MatchMode.INFERRED);
        var inferredConstraints = new TargetKeyConstraints(List.of(List.of("id")), true, false,
                Map.of("id", TapstateType.INT64), true);
        var mixedTargets = Map.of("orders", uncoordinatedTarget, "customers", inferredTarget);
        var evidence = Map.of("orders", TargetKeyConstraints.unknown(), "customers", inferredConstraints);
        var claims = SinkLaneClaims.prepare("copy", mixedTargets, evidence);
        assertThat(claims).containsOnlyKeys("customers");

        // Sharing a physical table between an uncoordinated unique stream and an inferred stream is rejected.
        var conflicting = Map.of(
                "orders", new SinkTarget("shared_tbl", List.of("order_no"), SinkTarget.MatchMode.UNCOORDINATED_UNIQUE),
                "customers", new SinkTarget("shared_tbl", List.of("id"), SinkTarget.MatchMode.INFERRED));
        assertThatThrownBy(() -> SinkLaneClaims.prepare("copy", conflicting, evidence))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));

        // requireSelectedKey accepts COORDINATED_UNIQUE and UNCOORDINATED_UNIQUE when unique index exists,
        // while rejecting NON_UNIQUE/INFERRED even with a unique index and rejecting missing indexes.
        var orderConstraints = new TargetKeyConstraints(List.of(List.of("order_no")), true, false,
                Map.of("order_no", TapstateType.STRING), true);
        for (var uniqueMode : List.of(SinkTarget.MatchMode.COORDINATED_UNIQUE,
                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE)) {
            var unique = new SinkTarget("orders", List.of("order_no"), uniqueMode);
            unique.requireSelectedKey("copy", "orders", orderConstraints);
            assertThatThrownBy(() -> unique.requireSelectedKey("copy", "orders", TargetKeyConstraints.unknown()))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
        }
        for (var mode : List.of(SinkTarget.MatchMode.NON_UNIQUE, SinkTarget.MatchMode.INFERRED)) {
            var rejectedTarget = new SinkTarget("orders", List.of("order_no"), mode);
            assertThatThrownBy(() -> rejectedTarget.requireSelectedKey("copy", "orders", orderConstraints))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
        }

        try (var f = fixture(mixedTargets, evidence, 16)) {
            var uncoordinatedMove = Envelope.update(1, "orders",
                    Map.of("order_no", "A"), Map.of("order_no", "B"), null);
            var inferredMove = Envelope.update(2, "customers",
                    Map.of("id", 1L), Map.of("id", 2L), null);
            f.router.process(0, new TestInbox(List.of(uncoordinatedMove, inferredMove)));
            var emitted = f.drain(SinkRouter.BY_KEY);
            assertThat(emitted).hasSize(3);
            assertThat(emitted.get(0)).isSameAs(uncoordinatedMove);
            f.ack((SinkLaneCommand.Fence) emitted.get(1));
            f.ack((SinkLaneCommand.Fence) emitted.get(2));
            var applied = f.onlyMove();
            assertThat(applied.row()).isSameAs(inferredMove);
            f.ack(applied);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aCompositeKeyMoveWaitsForBothSecondaryOwnersWhileTheOtherTenantContinues(boolean emailFirst) throws Exception {
        var match = List.of("tenant", "order_no");
        var target = new SinkTarget("archive_orders", match, true);
        var constraints = new TargetKeyConstraints(List.of(match, List.of("email"), List.of("ref")), true, false,
                Map.of("tenant", TapstateType.STRING, "order_no", TapstateType.INT64,
                        "email", TapstateType.STRING, "ref", TapstateType.STRING), true);
        var emailOwner = Map.<String, Object>of("tenant", "A", "order_no", 1, "email", "needed", "ref", "free1");
        var refOwner = Map.<String, Object>of("tenant", "A", "order_no", 2, "email", "free2", "ref", "needed");
        var releaseEmail = Envelope.delete(1, "orders", emailOwner, null);
        var releaseRef = Envelope.delete(2, "orders", refOwner, null);
        var before = Map.<String, Object>of("tenant", "A", "order_no", 3, "email", "old", "ref", "old");
        var after = Map.<String, Object>of("tenant", "A", "order_no", 4, "email", "needed", "ref", "needed");
        var move = Envelope.update(3, "orders", before, after, null);
        var other = Map.<String, Object>of("tenant", "B", "order_no", 3, "email", "other", "ref", "other");
        var ordinary = Envelope.update(4, "orders", other,
                Map.of("tenant", "B", "order_no", 3, "email", "other", "ref", "other", "value", 9), null);
        try (var f = fixture(Map.of("orders", target), Map.of("orders", constraints), 24)) {
            f.router.process(0, new TestInbox(List.of(releaseEmail, releaseRef, move, ordinary)));
            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(initial).hasSize(3);
            assertThat(initial.getLast()).isSameAs(ordinary);
            f.ack((SinkLaneCommand.Fence) initial.get(0));
            var firstRelease = f.onlyMove();
            f.ack((SinkLaneCommand.Fence) initial.get(1));
            var secondRelease = f.onlyMove();
            assertThat(List.of(firstRelease.row(), secondRelease.row())).containsExactly(releaseEmail, releaseRef);
            f.ack(emailFirst ? firstRelease : secondRelease);
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
            f.ack(emailFirst ? secondRelease : firstRelease);
            var fences = f.drain(SinkRouter.BY_KEY);
            assertThat(fences).hasSize(2);
            fences.forEach(fence -> f.ack((SinkLaneCommand.Fence) fence));
            var applied = f.onlyMove();
            assertThat(applied.row()).isSameAs(move);
            f.ack(applied);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void unchangedKeysStayPlainAndSnapshotRowsTakeTheSpreadEdge() throws Exception {
        try (var f = fixture(false, 32)) {
            var snapshot = Envelope.read(1, "orders", image(1, "one"), null).withOrder(SourceOrder.snapshotRow(1));
            var ordinary = update(2, 1, "one", 1, "one");
            f.router.process(0, new TestInbox(List.of(snapshot, ordinary)));

            assertThat(f.drain(SinkRouter.SPREAD)).containsExactly(snapshot);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(ordinary);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void anUncertifiedTargetKeepsStableDataFlowingAndRejectsAnActualMove() throws Exception {
        try (var f = fixture(TargetKeyConstraints.unknown(), 8)) {
            var inserted = insert(1, 7, "first");
            var stable = update(2, 7, "first", 7, "second");
            var removed = Envelope.delete(3, "orders", image(7, "second"), null);
            var ordinary = List.of(inserted, stable, removed);
            f.router.process(0, new TestInbox(ordinary));
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactlyElementsOf(ordinary);
            var move = update(4, 7, "second", 8, "second");
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.router.process(0, new TestInbox(List.of(move))))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
        }
    }

    @Test
    void anExplicitNullUniqueValueStaysOnTheOrdinaryWriter() throws Exception {
        try (var f = fixture(true, 32)) {
            var before = new HashMap<String, Object>();
            before.put("id", 1);
            before.put("email", null);
            var after = new HashMap<>(before);
            after.put("value", 21);
            var snapshot = Envelope.read(1, "orders", before, null);
            var update = Envelope.update(2, "orders", before, after, null);
            f.router.process(0, new TestInbox(List.of(snapshot, update)));
            assertThat(f.drain(SinkRouter.SPREAD)).containsExactly(snapshot);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(update);

            var unrelated = update(3, 2, "old", 2, "new");
            f.router.process(0, new TestInbox(List.of(unrelated, update)));
            assertThat(f.drain(SinkRouter.BY_KEY)).satisfiesExactly(
                    command -> assertThat(command).isInstanceOf(SinkLaneCommand.Fence.class),
                    plain -> assertThat(plain).isSameAs(update));

            // A missing after value is not evidence of an explicit null.
            var incomplete = Envelope.update(4, "orders", before, Map.of("id", 1), null);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.router.process(0, new TestInbox(List.of(incomplete))))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
        }
    }

    @ParameterizedTest
    @EnumSource(value = Op.class, names = {"UPDATE", "DELETE"})
    void an_omitted_old_unique_value_orders_only_its_own_table(Op op) throws Exception {
        var keys = List.of(List.of("id"), List.of("email"), List.of("_id"));
        var constraints = new TargetKeyConstraints(keys, true, true,
                Map.of("id", TapstateType.INT64, "email", TapstateType.STRING), true);
        var targets = Map.of("orders", TARGET, "lines", new SinkTarget("lines", List.of("id")));
        try (var f = fixture(targets, Map.of("orders", constraints, "lines", constraints), 32)) {
            var earlier = update(10, 1, "old", 1, "released");
            var partial = op == Op.DELETE ? Envelope.delete(11, "orders", Map.of("id", 2), null)
                    : Envelope.update(11, "orders", Map.of("id", 2), image(2, "new"), null);
            var later = insert(12, 3, "unknown-previous-owner");
            var otherTable = Envelope.update(13, "lines", image(4, "other"), image(4, "other"), null);
            f.router.process(0, new TestInbox(List.of(earlier, partial, later, otherTable)));

            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(initial).satisfiesExactly(
                    item -> assertThat(item).isInstanceOf(SinkLaneCommand.Fence.class),
                    item -> assertThat(item).isSameAs(otherTable));
            f.ack((SinkLaneCommand.Fence) initial.getFirst());
            var priorWrite = f.onlyMove();
            assertThat(priorWrite.row()).isSameAs(earlier);
            f.ack(priorWrite);

            var partialFence = f.drain(SinkRouter.BY_KEY);
            assertThat(partialFence).hasSize(1);
            f.ack((SinkLaneCommand.Fence) partialFence.getFirst());
            var partialWrite = f.onlyMove();
            assertThat(partialWrite.row()).isSameAs(partial);
            f.ack(partialWrite);

            var laterFence = f.drain(SinkRouter.BY_KEY);
            assertThat(laterFence).hasSize(1);
            f.ack((SinkLaneCommand.Fence) laterFence.getFirst());
            var laterWrite = f.onlyMove();
            assertThat(laterWrite.row()).isSameAs(later);
            f.ack(laterWrite);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void aDeleteWithAnIncompleteCompositePrimaryKeyCannotUseTableOrdering() throws Exception {
        var primary = List.of("id", "region");
        var target = new SinkTarget("orders", primary);
        var constraints = new TargetKeyConstraints(List.of(primary, List.of("email")), true, false,
                Map.of("id", TapstateType.INT64, "region", TapstateType.STRING, "email", TapstateType.STRING), true);
        try (var f = fixture(Map.of("orders", target), Map.of("orders", constraints), 8)) {
            var partial = Envelope.delete(11, "orders", Map.of("id", 2), null);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.router.process(0, new TestInbox(List.of(partial))))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
        }
    }

    @Test
    void a_changed_primary_key_still_requires_known_old_secondary_values() throws Exception {
        try (var f = fixture(true, 8)) {
            var move = Envelope.update(10, "orders", Map.of("id", 1), image(2, "new"), null);
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    f.router.process(0, new TestInbox(List.of(move))))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
        }
    }

    @Test
    void assembledExplicitMatchMoveWithOmittedTargetOnlySecondaryKeyUsesTableOrdering() throws Exception {
        var match = List.of("tenant", "order_no");
        var target = new SinkTarget("orders", match, true);
        var constraints = new TargetKeyConstraints(
                List.of(match, List.of("invoice_code"), List.of("_id")), true, true,
                Map.of("tenant", TapstateType.STRING, "order_no", TapstateType.INT64, "invoice_code", TapstateType.STRING),
                true);
        var move = Envelope.update(10, "order_doc",
                Map.of("tenant", "t1", "order_no", 10L),
                Map.of("tenant", "t1", "order_no", 11L, "invoice_code", "INV-2"), null)
                .withOrder(new SourceOrder(1, 10));
        var later = Envelope.update(11, "order_doc",
                Map.of("tenant", "t1", "order_no", 99L, "invoice_code", "INV-9"),
                Map.of("tenant", "t1", "order_no", 99L, "invoice_code", "INV-9"), null)
                .withOrder(new SourceOrder(1, 11));

        // Non-assembled stream still refuses omitted old secondary values on a key move.
        try (var plain = fixture(Map.of("order_doc", target), Map.of("order_doc", constraints),
                AXES, Map.of(0, List.of("orders")), 8, Set.of())) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    plain.router.process(0, new TestInbox(List.of(move))))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
        }

        // Assembled explicit-match stream serializes the move via table-ordered fencing.
        try (var f = fixture(Map.of("order_doc", target), Map.of("order_doc", constraints),
                AXES, Map.of(0, List.of("orders")), 8, Set.of("order_doc"))) {
            f.router.process(0, new TestInbox(List.of(move, later)));
            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(initial).isNotEmpty().allSatisfy(item -> assertThat(item).isInstanceOf(SinkLaneCommand.Fence.class));
            for (var fence : initial) f.ack((SinkLaneCommand.Fence) fence);
            var moveCmd = f.onlyMove();
            assertThat(moveCmd.row()).isSameAs(move);
            f.ack(moveCmd);
            var afterMove = f.drain(SinkRouter.BY_KEY);
            assertThat(afterMove).containsExactly(later);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void reusingANullUniqueValueWaitsForItsPreviousOwnerToCommit() throws Exception {
        try (var f = fixture(true, 32)) {
            var release = update(10, 1, null, 1, "released");
            var acquire = insert(11, 2, null);
            var unrelated = update(12, 3, "other", 3, "other");
            f.router.process(0, new TestInbox(List.of(release, acquire, unrelated)));

            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(initial).hasSize(2);
            assertThat(initial.getLast()).isSameAs(unrelated);
            f.ack((SinkLaneCommand.Fence) initial.getFirst());
            var releasing = f.onlyMove();
            assertThat(releasing.row()).isSameAs(release);
            f.ack(releasing);

            var fences = f.drain(SinkRouter.BY_KEY);
            assertThat(fences).hasSize(1);
            f.ack((SinkLaneCommand.Fence) fences.getFirst());
            var acquiring = f.onlyMove();
            assertThat(acquiring.row()).isSameAs(acquire);
            f.ack(acquiring);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void aPartialOrDifferentlyTypedKeyStopsBeforeAnyTargetCommand() throws Exception {
        try (var f = fixture(false, 1)) {
            for (var oldRow : List.<Map<String, Object>>of(Map.of("label", "unknown"), Map.of("id", "01"))) {
                var change = Envelope.update(10, "orders", oldRow, image(1, "one"), null);
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        f.router.process(0, new TestInbox(List.of(change))))
                        .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
                assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
            }
        }
    }

    @Test
    void aLateFenceReceiptCannotForgetOrdinaryWritesAfterTheOldPrefixWasCleared() {
        var prior = new PriorSinkWrites(first.getPartitionService());
        var claims = new SinkLaneClaims("copy", "orders", TARGET, new TargetKeyConstraints(
                List.of(List.of("id"), List.of("email")), true, true, Map.of("id", TapstateType.INT64, "email", TapstateType.STRING), true));
        var ordinary = update(1, 10, "claimed", 10, "claimed");
        var lane = RoutingKeys.writerLane("copy", TARGET, ordinary, ordinary.after());
        var firstAck = new SinkLaneAcks.Ticket(UUID.randomUUID(), UUID.randomUUID(), 1);
        var late = new SinkLaneAcks.Ticket(firstAck.member(), firstAck.mailbox(), 2);
        claims.rememberOrdinary(ordinary, prior);
        prior.sent(lane, firstAck);
        prior.sent(lane, late);
        prior.confirmed(firstAck);
        var move = claims.describe(update(3, 22, "old", 22, "claimed"), true);
        assertThat(prior.fences(move)).doesNotContain(lane);
        claims.rememberOrdinary(ordinary, prior);
        prior.confirmed(late);
        assertThat(prior.fences(move)).contains(lane);
    }

    @Test
    void aLaterMoveCannotClaimTheSecondaryValueOfAnEarlierOrdinaryWriter() throws Exception {
        var prior = update(1, 10, "claimed", 10, "claimed");
        var move = update(2, 22, "old", 22, "claimed");
        String ordinaryLane = RoutingKeys.writerLane("copy", TARGET, prior, prior.after());
        String movingLane = RoutingKeys.writerLane("copy", TARGET, move, move.after());
        assertThat(first.getPartitionService().getPartition(ordinaryLane).getPartitionId())
                .isNotEqualTo(first.getPartitionService().getPartition(movingLane).getPartitionId());
        try (var f = fixture(true, 32)) {
            f.router.process(0, new TestInbox(List.of(prior, move)));
            var sent = f.drain(SinkRouter.BY_KEY);
            assertThat(sent.getFirst()).isSameAs(prior);
            var fences = sent.stream().filter(SinkLaneCommand.Fence.class::isInstance)
                    .map(SinkLaneCommand.Fence.class::cast).toList();
            assertThat(fences).extracting(SinkLaneCommand.Fence::lane).containsExactlyInAnyOrder(ordinaryLane, movingLane);
            f.ack(fences.stream().filter(fence -> movingLane.equals(fence.lane())).findFirst().orElseThrow());
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
            f.ack(fences.stream().filter(fence -> ordinaryLane.equals(fence.lane())).findFirst().orElseThrow());
            assertThat(f.onlyMove().row()).isSameAs(move);
        }
    }

    @Test
    void aReverseMoveReusesConfirmedOwnersWhileIndependentUpdatesKeepBatching() throws Exception {
        try (var f = fixture(true, 32)) {
            var forward = update(1, 1, "one", 2, "one");
            var reverse = update(3, 2, "one", 1, "one");
            confirmFirstMove(f, forward);
            var ordinary = update(2, 9, "nine", 9, "nine");
            f.router.process(0, new TestInbox(List.of(ordinary, reverse)));
            assertThat(f.drain(SinkRouter.BY_KEY)).satisfiesExactly(
                    row -> assertThat(row).isSameAs(ordinary),
                    row -> assertThat(((SinkLaneCommand.Move) row).row()).isSameAs(reverse));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"primary", "secondary", "snapshot"})
    void aReverseMoveMustFenceAgainAfterAnyInterveningClaimOrSnapshot(String conflict) throws Exception {
        try (var f = fixture(true, 32)) {
            confirmFirstMove(f, update(1, 1, "old", 2, "new"));
            var earlier = switch (conflict) {
                case "primary" -> update(2, 1, "free", 1, "free");
                case "secondary" -> update(2, 9, "old", 9, "old");
                default -> Envelope.read(2, "orders", image(8, "eight"), null);
            };
            var reverse = update(3, 2, "new", 1, "old");
            f.router.process(0, new TestInbox(List.of(earlier, reverse)));
            var emitted = f.drain(SinkRouter.BY_KEY);
            var fences = emitted.stream().filter(SinkLaneCommand.Fence.class::isInstance)
                    .map(SinkLaneCommand.Fence.class::cast).toList();
            assertThat(emitted).noneMatch(SinkLaneCommand.Move.class::isInstance);
            assertThat(fences).hasSizeGreaterThanOrEqualTo(2);
            fences.forEach(f::ack);
            assertThat(f.onlyMove().row()).isSameAs(reverse);
        }
    }

    private static void confirmFirstMove(Fixture f, Envelope move) {
        f.router.process(0, new TestInbox(List.of(move)));
        var fences = f.drain(SinkRouter.BY_KEY);
        assertThat(fences).hasSize(2);
        fences.forEach(fence -> f.ack((SinkLaneCommand.Fence) fence));
        f.ack(f.onlyMove());
    }

    @Test
    void aQueuedMoveHoldsItsDestinationUntilBothMovesCommit() throws Exception {
        try (var f = fixture(false, 32)) {
            var firstMove = update(1, 1, "one", 2, "one");
            var secondMove = update(2, 2, "one", 3, "one");
            var follower = update(3, 3, "one", 3, "one");
            var independent = insert(4, 9, "nine");
            f.router.process(0, new TestInbox(List.of(firstMove, secondMove, follower, independent)));
            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(initial).hasSize(3);
            assertThat(initial.getLast()).isSameAs(independent);
            f.ack((SinkLaneCommand.Fence) initial.getFirst());
            f.ack((SinkLaneCommand.Fence) initial.get(1));
            var firstCommand = f.onlyMove();
            assertThat(firstCommand.row()).isSameAs(firstMove);
            f.ack(firstCommand);

            var fences = f.drain(SinkRouter.BY_KEY);
            assertThat(fences).hasSize(2);
            fences.forEach(fence -> f.ack((SinkLaneCommand.Fence) fence));
            var secondCommand = f.onlyMove();
            assertThat(secondCommand.row()).isSameAs(secondMove);
            var released = insert(5, 1, "replacement");
            f.router.process(0, new TestInbox(List.of(released)));
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(released);
            f.ack(secondCommand);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(follower);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void bothKeyOwnersMustConfirmBeforeAMoveAndItsFollowersCanWrite() throws Exception {
        try (var f = fixture(false, 32)) {
            var move = update(10, 1, "one", 2, "one");
            var oldKey = insert(11, 1, "replacement");
            var newKey = update(12, 2, "one", 2, "one");
            var unrelated = update(13, 9, "nine", 9, "nine");
            var input = new TestInbox(List.of(move, oldKey, newKey, unrelated));
            f.router.process(0, input);
            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(input.size()).isZero();
            assertThat(initial).hasSize(3);
            var oldFence = (SinkLaneCommand.Fence) initial.get(0);
            var newFence = (SinkLaneCommand.Fence) initial.get(1);
            assertThat(oldFence.lane()).isNotEqualTo(newFence.lane());
            assertThat(initial.get(2)).isSameAs(unrelated);

            f.ack(oldFence);
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
            f.ack(newFence);
            var applied = f.onlyMove();
            assertThat(applied.row()).isSameAs(move);
            assertThat(f.router.complete()).isFalse();
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();

            f.ack(applied);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(oldKey, newKey);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void aReleasedUniqueValueWaitsForItsWriterBeforeTheMoveAndOldKeyReuse() throws Exception {
        try (var f = fixture(true, 32)) {
            var release = update(10, 3, "claimed", 3, "free");
            var move = update(11, 1, "mine", 2, "claimed");
            var reuse = insert(12, 1, "replacement");
            var unrelated = update(13, 9, "nine", 9, "nine");
            f.router.process(0, new TestInbox(List.of(release, move, reuse, unrelated)));
            var initial = f.drain(SinkRouter.BY_KEY);
            assertThat(initial).hasSize(2);
            assertThat(initial.get(1)).isSameAs(unrelated);
            f.ack((SinkLaneCommand.Fence) initial.getFirst());
            var releasing = f.onlyMove();
            assertThat(releasing.row()).isSameAs(release);
            f.router.tryProcess();
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();

            f.ack(releasing);
            var owners = f.drain(SinkRouter.BY_KEY);
            assertThat(owners).hasSize(2).allMatch(SinkLaneCommand.Fence.class::isInstance);
            f.ack((SinkLaneCommand.Fence) owners.getFirst());
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();
            f.ack((SinkLaneCommand.Fence) owners.getLast());
            var migrating = f.onlyMove();
            assertThat(migrating.row()).isSameAs(move);
            f.router.tryProcess();
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();

            f.ack(migrating);
            var reusingFence = (SinkLaneCommand.Fence) f.drain(SinkRouter.BY_KEY).getFirst();
            f.ack(reusingFence);
            var reusing = f.onlyMove();
            assertThat(reusing.row()).isSameAs(reuse);
            f.ack(reusing);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void aNarrowOutboxRetriesCommandsAndKeepsBoundsBelowTheUnconfirmedMove() throws Exception {
        try (var f = fixture(false, 1)) {
            var move = update(10, 1, "one", 2, "one");
            var unrelated = update(11, 9, "nine", 9, "nine");
            var input = new TestInbox(List.of(move, unrelated));
            var emitted = new ArrayList<Object>();
            for (int attempt = 0; attempt < 8 && (!input.isEmpty() || emitted.size() < 3); attempt++) {
                f.router.process(0, input);
                f.router.tryProcess();
                emitted.addAll(f.drain(SinkRouter.BY_KEY));
            }
            assertThat(input.size()).isZero();
            assertThat(emitted).hasSize(3);
            assertThat(emitted.get(2)).isSameAs(unrelated);
            var fences = emitted.subList(0, 2).stream().map(SinkLaneCommand.Fence.class::cast).toList();
            long far = FrontierOrders.pack("orders", new SourceOrder(1, 90));
            var mark = new Watermark(far, AXES.axisOf("orders"));
            assertThat(f.out.offer("occupied")).isTrue();
            assertThat(f.router.tryProcessWatermark(0, mark)).isFalse();
            assertThat(f.drain(SinkRouter.SPREAD)).containsExactly("occupied");
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly("occupied");
            assertThat(f.router.tryProcessWatermark(0, mark)).isTrue();
            var before = f.drain(SinkRouter.BY_KEY);
            assertThat(before).containsExactly(new Watermark(FrontierOrders.pack("orders", new SourceOrder(1, 10)) - 1,
                    AXES.axisOf("orders")));
            f.drain(SinkRouter.SPREAD);
            fences.forEach(f::ack);
            var applying = f.onlyMove();
            f.ack(applying);
            var after = f.drain(SinkRouter.BY_KEY);
            assertThat(after).containsExactly(mark);
        }
    }

    @Test
    void aFilteredPositionLetsUnrelatedWritesThroughWithoutAdvancingPastThePendingMove() throws Exception {
        try (var f = fixture(false, 16)) {
            var move = update(10, 1, "one", 2, "one");
            var filtered = new SettledPositions(Map.of("orders", new ChainPosition(new SourceOrder(1, 11), "p11")));
            var independent = update(12, 9, "nine", 9, "nine");
            var reuse = insert(13, 1, "replacement");
            var input = new TestInbox(List.of(move, filtered, independent, reuse));
            f.router.process(0, input);

            assertThat(input).as("the position-only message must not block following rows").isEmpty();
            var dispatched = f.drain(SinkRouter.BY_KEY);
            assertThat(dispatched).hasSize(4);
            assertThat(dispatched.subList(2, 4)).containsExactly(filtered, independent);
            var fences = dispatched.subList(0, 2).stream().map(SinkLaneCommand.Fence.class::cast).toList();
            byte axis = AXES.axisOf("orders");
            var bound = new Watermark(FrontierOrders.pack("orders", new SourceOrder(1, 13)), axis);
            assertThat(f.router.tryProcessWatermark(0, bound)).isTrue();
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(new Watermark(
                    FrontierOrders.pack("orders", new SourceOrder(1, 10)) - 1, axis));
            f.drain(SinkRouter.SPREAD);

            fences.forEach(f::ack);
            var applying = f.onlyMove();
            assertThat(applying.row()).isSameAs(move);
            assertThat(f.router.complete()).isFalse();
            assertThat(f.drain(SinkRouter.BY_KEY)).isEmpty();

            f.ack(applying);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(reuse, bound);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void aMoveFencesItsOldKeyOnAnotherInputToTheSamePhysicalTable() throws Exception {
        var target = new SinkTarget("merged", List.of("id"), true);
        var columns = Map.of("id", TapstateType.INT64, "email", TapstateType.STRING);
        var evidence = new TargetKeyConstraints(List.of(List.of("id"), List.of("email")), true, false, columns, true);
        var axes = ChainAxes.assign(List.of("orders", "archive"));
        var chains = Map.of(0, List.of("orders"), 1, List.of("archive"));
        try (var f = fixture(Map.of("orders", target, "archive", target), Map.of("orders", evidence, "archive", evidence),
                axes, chains, 16)) {
            var move = update(10, 1, "old", 2, "new");
            var conflict = Envelope.update(4, "archive", image(1, "old"), image(1, "old"), null)
                    .withOrder(new SourceOrder(1, 4));
            var independent = Envelope.update(5, "archive", image(9, "other"), image(9, "other"), null)
                    .withOrder(new SourceOrder(1, 5));
            f.router.process(0, new TestInbox(List.of(move)));
            f.router.process(1, new TestInbox(List.of(conflict, independent)));

            var dispatched = f.drain(SinkRouter.BY_KEY);
            assertThat(dispatched).hasSize(3);
            assertThat(dispatched.getLast()).isSameAs(independent);
            var fences = dispatched.subList(0, 2).stream().map(SinkLaneCommand.Fence.class::cast).toList();
            var ordersBound = new Watermark(FrontierOrders.pack("orders", new SourceOrder(1, 10)), axes.axisOf("orders"));
            var archiveBound = new Watermark(FrontierOrders.pack("archive", new SourceOrder(1, 5)), axes.axisOf("archive"));
            f.router.tryProcessWatermark(0, ordersBound);
            f.router.tryProcessWatermark(1, archiveBound);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(
                    new Watermark(ordersBound.timestamp() - 1, ordersBound.key()),
                    new Watermark(FrontierOrders.pack("archive", new SourceOrder(1, 4)) - 1, archiveBound.key()));
            f.drain(SinkRouter.SPREAD);

            fences.forEach(f::ack);
            var applying = f.onlyMove();
            assertThat(applying.row()).isSameAs(move);
            assertThat(f.router.complete()).isFalse();
            f.ack(applying);
            var released = f.drain(SinkRouter.BY_KEY);
            assertThat(released.getFirst()).isSameAs(conflict);
            assertThat(released.subList(1, released.size())).containsExactlyInAnyOrder(ordersBound, archiveBound);
            assertThat(f.router.complete()).isTrue();
        }
    }

    @Test
    void anUnknownOldUniqueValueOrdersOtherInputsToTheSameTable() throws Exception {
        var target = new SinkTarget("merged", List.of("id"), true);
        var columns = Map.of("id", TapstateType.INT64, "email", TapstateType.STRING);
        var evidence = new TargetKeyConstraints(List.of(List.of("id"), List.of("email")), true, false, columns, true);
        var separate = new SinkTarget("other", List.of("id"));
        try (var f = fixture(Map.of("orders", target, "archive", target, "elsewhere", separate),
                Map.of("orders", evidence, "archive", evidence, "elsewhere", evidence), 16)) {
            var partial = Envelope.update(10, "orders", Map.of("id", 1), image(1, "new"), null);
            var sameTable = Envelope.update(4, "archive", image(9, "other"), image(9, "other"), null);
            var otherTable = Envelope.update(5, "elsewhere", image(9, "other"), image(9, "other"), null);
            f.router.process(0, new TestInbox(List.of(partial, sameTable, otherTable)));

            var dispatched = f.drain(SinkRouter.BY_KEY);
            assertThat(dispatched).hasSize(2);
            assertThat(dispatched.getLast()).isSameAs(otherTable);
            f.ack((SinkLaneCommand.Fence) dispatched.getFirst());
            var applying = f.onlyMove();
            assertThat(applying.row()).isSameAs(partial);
            assertThat(f.router.complete()).isFalse();
            f.ack(applying);
            assertThat(f.drain(SinkRouter.BY_KEY)).containsExactly(sameTable);
        }
    }

    @Test
    void inputsWithDifferentUniqueConstraintsCannotCoordinateOnePhysicalTable() {
        var target = new SinkTarget("merged", List.of("id"), true);
        var columns = Map.of("id", TapstateType.INT64, "email", TapstateType.STRING);
        var full = new TargetKeyConstraints(List.of(List.of("id"), List.of("email")), true, false, columns, true);
        var incomplete = new TargetKeyConstraints(List.of(List.of("id")), true, false, columns, true);
        assertThatThrownBy(() -> fixture(Map.of("orders", target, "archive", target),
                Map.of("orders", full, "archive", incomplete), 16))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void oneRemoteWriteOrFenceGroupReturnsItsTicketsInOneMemberCall(boolean fences) throws Exception {
        var executor = first.getExecutorService("tapstate-sink-lanes");
        long started = executor.getLocalExecutorStats().getStartedTaskCount();
        try (var replies = new SinkLaneAcks(first)) {
            var tickets = List.of(replies.reserve(), replies.reserve(), replies.reserve());
            var input = new TestInbox();
            for (int i = 0; i < tickets.size(); i++) {
                var row = Envelope.insert(i + 1L, "orders", image(i + 1, "email" + i), null);
                input.add(fences ? new SinkLaneCommand.Fence("lane" + i, tickets.get(i))
                        : new SinkLaneCommand.Move("lane" + i, row, tickets.get(i)));
            }
            var writer = new SinkWriter() {
                @Override public CompletableFuture<WriteResult> write(List<Envelope> rows) {
                    assertThat(fences).isFalse();
                    assertThat(rows).hasSize(tickets.size());
                    return CompletableFuture.completedFuture(new WriteResult(rows.size()));
                }
                @Override public void close() {}
            };
            var sink = new SinkProcessor(writer, 1, 32).withLaneCoordination()
                    .withNativeTargets(Map.of("orders", new SinkTarget("orders", List.of("id"), true)));
            sink.withLaneAcknowledgments(batch -> SinkLaneAcks.acknowledge(second, batch));
            sink.init(new TestOutbox(16), new TestProcessorContext());
            sink.process(0, input);
            assertThat(input.isEmpty()).isTrue();
            assertThat(sink.complete()).isTrue();
            var pending = new ArrayList<>(tickets);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!pending.isEmpty() && System.nanoTime() < deadline) {
                pending.removeIf(replies::take);
                if (!pending.isEmpty()) TimeUnit.MILLISECONDS.sleep(5);
            }
            assertThat(pending).isEmpty();
            assertThat(executor.getLocalExecutorStats().getStartedTaskCount() - started).isEqualTo(1);
        }
    }

    @Test
    void aGuardedDeleteReusesItsReceiptWhenReplayRoutesThroughAReservedLane() throws Exception {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var placement = OperatorMapCoordinates.nest(scope, "cache", "nest", List.of(),
                OperatorMapCoordinates.NestMap.STATE, null);
        var binding = new OperatorMapBinding(placement, "attempt", "1".repeat(64));
        var state = new HeapKeyedStateStore();
        var row = Envelope.delete(1, "orders", Map.of("id", 2), null);
        var original = new NestDeleteWrite(row, binding.mapName(), "root-2", false, List.of("id"));
        var replay = new NestDeleteWrite(row, binding.mapName(), "root-2", true, List.of("id"));
        var key = NestDeleteReceiptKey.of("root-2", "sink");
        byte[] identity = {1, 2, 3};
        var calls = new ArrayList<Boolean>();
        class GuardedWriter implements SinkWriter, NestDeleteWriter {
            @Override public CompletableFuture<WriteResult> write(List<Envelope> rows) {
                throw new AssertionError("A guarded delete must reach the guarded writer");
            }
            @Override public CompletableFuture<WriteResult> deleteNestRoot(
                    Envelope received, boolean retry, List<String> ownerFields, Receipt receipt) {
                assertThat(received).isEqualTo(row);
                assertThat(ownerFields).containsExactly("id");
                calls.add(retry);
                if (retry) {
                    assertThat(receipt.load("sink").orElseThrow()).containsExactly(identity);
                    return CompletableFuture.completedFuture(new WriteResult(0, 1));
                }
                assertThat(receipt.load("sink")).isEmpty();
                receipt.save("sink", identity);
                return CompletableFuture.completedFuture(new WriteResult(1, 1));
            }
            @Override public void close() {}
        }
        try (var bindings = OperatorMapBindings.bindTo(first, (ignored, active) -> state);
                var router = fixture(false, 16)) {
            bindings.install(List.of(binding));
            var sink = new SinkProcessor(new GuardedWriter(), 1, 16).withLaneCoordination()
                    .withLaneAcknowledgments(tickets -> SinkLaneAcks.acknowledge(first, tickets));
            sink.init(new TestOutbox(new int[] {}, 16), new TestProcessorContext().setHazelcastInstance(first));
            // The hand-driven processor uses the member's store outside a Jet metrics thread.
            var timer = SinkProcessor.class.getDeclaredField("timer");
            timer.setAccessible(true);
            timer.set(sink, StageTimer.none(sink.stage()));
            try {
                sink.process(0, new TestInbox(List.of(original)));
                assertThat(sink.tryProcess()).isTrue();
                assertThat(state.load(placement.mapName(), key).orElseThrow()).containsExactly(identity);
                var byKey = RoutingKeys.forSink("copy", Map.of("orders", TARGET), false);
                assertThat(byKey.apply(replay)).isEqualTo(byKey.apply(row));
                router.router.process(0, new TestInbox(List.of(replay)));
                var fences = router.drain(SinkRouter.BY_KEY);
                assertThat(fences).isNotEmpty().allMatch(SinkLaneCommand.Fence.class::isInstance);
                sink.process(0, new TestInbox(fences));
                assertThat(sink.tryProcess()).isTrue();
                var move = router.awaitMove();
                assertThat(move.deletion()).isSameAs(replay);
                sink.process(0, new TestInbox(List.of(move)));
                assertThat(sink.tryProcess()).isTrue();
                assertThat(calls).containsExactly(false, true);
            } finally {
                sink.close();
            }
        }
    }

    @Test
    void aCommandAndItsAcknowledgmentCrossActualMemberBoundaries() throws Exception {
        try (var f = fixture(false, 32)) {
            var move = update(10, 1, "one", 2, "one");
            f.router.process(0, new TestInbox(List.of(move)));
            var wire = second.<SinkLaneCommand>getQueue("sink-lane-wire-" + UUID.randomUUID());
            try {
                for (Object item : f.drain(SinkRouter.BY_KEY)) {
                    wire.put((SinkLaneCommand) item);
                    SinkLaneAcks.acknowledge(second, List.of(wire.take().reply()));
                }
                var applying = f.awaitMove();
                wire.put(applying);
                var read = (SinkLaneCommand.Move) wire.take();
                assertThat(read.row()).isEqualTo(move);
                assertThat(read.lane()).isEqualTo(applying.lane());
                SinkLaneAcks.acknowledge(second, List.of(read.reply()));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!f.router.complete() && System.nanoTime() < deadline) TimeUnit.MILLISECONDS.sleep(5);
                assertThat(f.router.complete()).isTrue();
            } finally {
                wire.destroy();
            }
        }
    }

    private static Fixture fixture(boolean secondary, int capacity) throws Exception {
        var keys = secondary ? List.of(List.of("id"), List.of("email"), List.of("_id"))
                : List.of(List.of("id"), List.of("_id"));
        return fixture(new TargetKeyConstraints(keys, true, true,
                Map.of("id", TapstateType.INT64, "email", TapstateType.STRING), true), capacity);
    }

    private static Fixture fixture(TargetKeyConstraints constraints, int capacity) throws Exception {
        return fixture(Map.of("orders", TARGET), Map.of("orders", constraints), capacity);
    }

    private static Fixture fixture(Map<String, SinkTarget> targets, Map<String, TargetKeyConstraints> constraints,
            int capacity) throws Exception {
        return fixture(targets, constraints, AXES, Map.of(0, List.of("orders")), capacity);
    }

    private static Fixture fixture(Map<String, SinkTarget> targets, Map<String, TargetKeyConstraints> constraints,
            ChainAxes axes, Map<Integer, List<String>> chains, int capacity) throws Exception {
        return fixture(targets, constraints, axes, chains, capacity, Set.of());
    }

    private static Fixture fixture(Map<String, SinkTarget> targets, Map<String, TargetKeyConstraints> constraints,
            ChainAxes axes, Map<Integer, List<String>> chains, int capacity, Set<String> assembledStreams) throws Exception {
        var router = new SinkLaneRouter("copy", targets, constraints, axes, chains, assembledStreams);
        var out = new TestOutbox(new int[] {capacity, capacity}, capacity);
        router.openReplies(first);
        router.init(out, new TestProcessorContext());
        return new Fixture(router, out);
    }

    private record Fixture(SinkLaneRouter router, TestOutbox out) implements AutoCloseable {
        List<Object> drain(int ordinal) {
            var rows = new ArrayList<Object>();
            out.drainQueueAndReset(ordinal, rows, false);
            return rows;
        }

        void ack(SinkLaneCommand command) {
            SinkLaneAcks.acknowledge(first, List.of(command.reply()));
            router.tryProcess();
        }

        SinkLaneCommand.Move onlyMove() {
            var emitted = drain(SinkRouter.BY_KEY);
            assertThat(emitted).hasSize(1);
            return (SinkLaneCommand.Move) emitted.getFirst();
        }

        SinkLaneCommand.Move awaitMove() throws InterruptedException {
            var emitted = new ArrayList<Object>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (emitted.isEmpty() && System.nanoTime() < deadline) {
                router.tryProcess();
                emitted.addAll(drain(SinkRouter.BY_KEY));
                if (emitted.isEmpty()) TimeUnit.MILLISECONDS.sleep(5);
            }
            assertThat(emitted).hasSize(1);
            return (SinkLaneCommand.Move) emitted.getFirst();
        }

        @Override public void close() { router.close(); }
    }

    private static Envelope update(long seq, int before, String oldEmail, int after, String newEmail) {
        return Envelope.update(seq, "orders", image(before, oldEmail), image(after, newEmail), null)
                .withOrder(new SourceOrder(1, seq));
    }

    private static Envelope insert(long seq, int id, String email) {
        return Envelope.insert(seq, "orders", image(id, email), null).withOrder(new SourceOrder(1, seq));
    }

    private static Map<String, Object> image(int id, String email) {
        var image = new HashMap<String, Object>();
        image.put("id", id);
        image.put("email", email);
        return image;
    }

    private static Config config(String cluster) {
        var config = new Config().setClusterName(cluster);
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.logging.type", "none");
        config.getNetworkConfig().setPort(15891).setPortAutoIncrement(true).setPortCount(2);
        var join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(List.of("127.0.0.1:15891", "127.0.0.1:15892"));
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getSerializationConfig().addSerializerConfig(new SerializerConfig().setTypeClass(Envelope.class)
                .setImplementation(new EnvelopeSerializer()));
        return config;
    }
}
