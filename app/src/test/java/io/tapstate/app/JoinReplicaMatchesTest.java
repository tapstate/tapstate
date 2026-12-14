package io.tapstate.app;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.sql.SourceColumn;
import io.tapstate.core.sql.SourceTable;
import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsReplicaScan;
import org.junit.jupiter.api.Test;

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

    @Test void targetPeerUsesTheProjectedNumericCarrierOnlyWhenLossless() {
        var plan = SqlFrontEnd.derive("SELECT o.id, c.hub FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension("customers")), new Pages(),
                new SrsReplicaScan.Budget(1, 4096));
        var exact = matches.peerImage(Map.of("id", 7, "hub", 45));
        assertThat(exact).containsEntry("id", 7L).containsEntry("hub", java.math.BigDecimal.valueOf(45));
        var fraction = new java.math.BigDecimal("7.5");
        assertThat(matches.peerImage(Map.of("id", fraction))).containsEntry("id", fraction);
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

    @Test void onlyCompletePagesAtTheSameReplicaRevisionCanBeSharedForOneChange() {
        var pages = new Pages();
        var dimension = dimension("customers");
        var plan = SqlFrontEnd.derive("SELECT o.id, c.label FROM orders o JOIN customers c ON o.code=c.code", TABLES);
        var matches = new JoinReplicaMatches(plan, Map.of("c", dimension), pages, new SrsReplicaScan.Budget(1, 4096));
        assertThat(matches.prepare()).isTrue();
        var controls = org.mockito.Mockito.mock(io.tapstate.spi.store.SrsReplicaControlStore.class);
        var id = dimension.table().id();
        var anchor = new io.tapstate.spi.store.SrsTableCheckpoint(
                new io.tapstate.spi.store.SrsModelKey("chain", "customers", "cache", 1, 1), -1);
        var ready = io.tapstate.spi.store.SrsReplicaControl.reserved(id, id.shortName(0), 1)
                .startBuild("writer", 1, anchor).finishScan("writer", anchor).publishReady("writer");
        org.mockito.Mockito.when(controls.load(id)).thenReturn(Optional.of(ready));
        var rows = new ArrayList<JoinReplicaMatches.Result>();
        matches.withSharedLookup(controls, () -> {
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

    private static JoinReplicaMatches.Dimension dimension(String table) {
        var id = new SrsReplicaId(new CacheBusinessScope("cluster", 1, "cache"), "source", "chain", "db", "", table);
        return new JoinReplicaMatches.Dimension(new SrsReplicaScan.Table(id, 1, 1, -1),
                new SrsReplicaRows(table, List.of("id"), "_id", "_original"));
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
                        Map.of("_id", 1, "code", "C7", "label", "same"),
                        Map.of("_id", 2, "code", "C8", "hub", 7, "label", "same"),
                        Map.of("_id", 3, "code", "C7", "hub", 7, "label", "both"))) {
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
