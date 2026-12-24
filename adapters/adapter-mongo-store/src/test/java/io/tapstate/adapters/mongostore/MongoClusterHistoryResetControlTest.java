package io.tapstate.adapters.mongostore;

import io.tapstate.adapters.mongostore.MongoClusterHistoryResetControl.Step;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterHistoryResetInventory;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageRecoveryCommands;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoClusterHistoryResetControlTest {
    private static final String RESET = "14c1d991-7a14-42b4-a6b0-1e17413f12a4";
    private static final String OLD = "d65693ba-c072-4f72-b542-7f36b7dd585b";
    private static final String REPLACEMENT = "ec60bd3e-a087-44b9-a77e-1ed0511ccbad";
    private static final String LATER = "51c59d86-c9d4-4cb3-8f42-e56e697e1399";
    private static final CachePreparation ORIGINAL = new CachePreparation("initial", scope(OLD, 1));
    private static final CachePreparation TARGET = new CachePreparation(RESET, scope(REPLACEMENT, 2));

    @Test void onlyAnUpgradeForTheSameCacheCanDeferStartupChecks() {
        var scope = ORIGINAL.businessScope();
        var schema = new Document("installedVersion", 3).append("phase", "READY");
        assertThat(MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(null, scope)).isFalse();
        assertThat(MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, scope)).isFalse();
        var marker = MongoCacheClusterRecoveryPreparation.resetMarker(scope, RESET, 1L);
        schema.append(MongoCacheClusterRecoveryPreparation.MARKER, marker);
        assertThat(MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, scope)).isFalse();

        marker.remove("origin");
        marker.append("sourceVersion", 2);
        assertThat(MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, scope)).isTrue();
        schema.append("installedVersion", 2).append("phase", "PREPARING");
        marker.append("phase", "PREPARING");
        assertThat(MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, scope)).isTrue();
        assertThat(MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, TARGET.businessScope())).isFalse();
        marker.remove("operationId");
        assertThatThrownBy(() -> MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, TARGET.businessScope()))
                .isInstanceOf(TapstateException.class);
        marker.append("operationId", RESET).append("scope", new Document());
        assertThatThrownBy(() -> MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, scope))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("id", "cluster-recovery-preparation");
                });
        schema.append(MongoCacheClusterRecoveryPreparation.MARKER, "invalid");
        assertThatThrownBy(() -> MongoCacheClusterRecoveryPreparation.hasUpgradeJournal(schema, scope))
                .isInstanceOf(TapstateException.class);
    }

    @Test void allocationAndCompletionRequireTheirOwnAuthenticationPhase() {
        var allocated = state(Step.AUTH_ALLOCATED, 0L, 3L, TARGET);
        var complete = state(Step.COMPLETE, 0L, 3L, TARGET);
        var preparing = new Document("phase", MongoStorageRecoveryStore.AUTH_PREPARING);
        var ready = new Document("phase", MongoStorageRecoveryStore.AUTH_READY);

        assertThatCode(() -> MongoClusterHistoryResetControl.requireScope(preparing, allocated, TARGET))
                .doesNotThrowAnyException();
        assertThatCode(() -> MongoClusterHistoryResetControl.requireScope(ready, complete, TARGET))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> MongoClusterHistoryResetControl.requireScope(ready, allocated, TARGET))
                .satisfies(MongoClusterHistoryResetControlTest::unreadable);
        assertThatThrownBy(() -> MongoClusterHistoryResetControl.requireScope(preparing, complete, TARGET))
                .satisfies(MongoClusterHistoryResetControlTest::unreadable);
    }

    @Test void completedReceiptAllowsALaterDistinctIncarnationInTheSameInstallation() {
        var completed = state(Step.COMPLETE, 0L, 3L, TARGET);
        var later = new CachePreparation("later-recovery", scope(LATER, 3));
        var ready = new Document("phase", MongoStorageRecoveryStore.AUTH_READY);

        assertThatCode(() -> MongoClusterHistoryResetControl.requireScope(ready, completed, later))
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"original", "another-operation", "reused-incarnation", "another-cluster", "another-binding", "another-mode"})
    void completedReceiptRejectsTheOriginalOrAnUnrelatedAuthenticationScope(String scenario) {
        var current = switch (scenario) {
            case "original" -> ORIGINAL;
            case "another-operation" -> new CachePreparation("another-operation", TARGET.authScope());
            case "reused-incarnation" -> new CachePreparation("later-recovery", scope(REPLACEMENT, 3));
            case "another-cluster" -> new CachePreparation("later-recovery",
                    new CacheAuthScope("another-cluster", 1, StorageBinding.Mode.OP, LATER, 3));
            case "another-binding" -> new CachePreparation("later-recovery",
                    new CacheAuthScope("cluster", 2, StorageBinding.Mode.OP, LATER, 3));
            case "another-mode" -> new CachePreparation("later-recovery",
                    new CacheAuthScope("cluster", 1, StorageBinding.Mode.CLOUD, LATER, 3));
            default -> throw new AssertionError(scenario);
        };
        var completed = state(Step.COMPLETE, 0L, 3L, TARGET);
        var ready = new Document("phase", MongoStorageRecoveryStore.AUTH_READY);

        assertThatThrownBy(() -> MongoClusterHistoryResetControl.requireScope(ready, completed, current))
                .satisfies(MongoClusterHistoryResetControlTest::unreadable);
    }

    @Test void allocationRefusesToReuseTheOldCacheIncarnation() {
        var reused = new CachePreparation(RESET, scope(OLD, 2));
        assertThatThrownBy(() -> state(Step.AUTH_ALLOCATED, 0L, 3L, reused))
                .satisfies(MongoClusterHistoryResetControlTest::unreadable);
    }

    @Test void noTargetCanBeAllocatedBeforeTheOriginalPayloadIsSealed() {
        assertThatThrownBy(() -> state(Step.AUTH_ALLOCATED, 0L, null, TARGET))
                .satisfies(MongoClusterHistoryResetControlTest::unreadable);
        assertThatThrownBy(() -> state(Step.RETIRED, 0L, null, TARGET))
                .satisfies(MongoClusterHistoryResetControlTest::unreadable);
    }

    private static MongoClusterHistoryResetControl.State state(Step step, Long retired, Long sealed, CachePreparation target) {
        var inventory = new ClusterHistoryResetInventory(Map.of("cache", List.of("cache_identity")),
                Set.of("cluster_recovery_queue"), "a".repeat(64));
        var manifest = new StorageRecoveryCommands.Manifest(
                new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER_HISTORY_RESET, Set.of()),
                Set.of(), Map.of(), "b".repeat(64), 1, null, inventory);
        var plan = new StorageRecoveryCommands.Plan(RESET, null, ORIGINAL.authScope(), manifest, "c".repeat(64), 2, step.phase());
        return new MongoClusterHistoryResetControl.State(plan, step, ORIGINAL, retired, sealed, target, 3);
    }

    private static CacheAuthScope scope(String incarnation, long generation) {
        return new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, incarnation, generation);
    }

    private static void unreadable(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
                coded -> assertThat(coded.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }
}
