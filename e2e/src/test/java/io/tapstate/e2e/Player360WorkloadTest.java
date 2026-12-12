package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class Player360WorkloadTest {

    @Test
    void theSameSeedYieldsTheSameSeedRowsAndMutations() {
        var first = new Player360Workload(50, 360);
        var second = new Player360Workload(50, 360);
        assertThat(first.seededContacts()).isEqualTo(second.seededContacts());
        assertThat(first.seededBets()).isEqualTo(second.seededBets());
        for (int i = 0; i < 2_000; i++) assertThat(first.next()).isEqualTo(second.next());
    }

    @Test
    void theMixFollowsTheDeclaredWeightsAndEachMutationAddressesOneRow() {
        var workload = new Player360Workload(200, 360);
        assertThat(workload.seededContacts()).hasSize(600);
        assertThat(workload.seededBets()).hasSize(2_000);
        assertThat(workload.seededContacts().stream().filter(Player360Workload.Contact::deleted).count())
                .isBetween(30L, 90L);
        var counts = new TreeMap<String, Integer>();
        int total = 100_000;
        for (int i = 0; i < total; i++) {
            var mutation = workload.next();
            counts.merge(mutation.kind(), 1, Integer::sum);
            assertThat(mutation.mysql()).isEqualTo(mutation.table().equals("bets"));
            assertThat(mutation.sql()).satisfiesAnyOf(
                    sql -> assertThat(sql).startsWith("INSERT INTO"),
                    sql -> assertThat(sql).containsPattern(" WHERE id=\\d+$"));
        }
        for (var weight : Player360Workload.WEIGHTS) {
            double share = counts.getOrDefault(weight.getKey(), 0) * 100.0 / total;
            assertThat(share).as(weight.getKey()).isCloseTo(weight.getValue(), within(0.6));
        }
        assertThat(workload.liveBets()).isGreaterThan(2_000);
        assertThat(workload.liveContacts()).isEqualTo(600 + counts.get("contact_insert"));
    }

    @Test
    void anUnobservedProbeRanksAboveEveryObservedOne() {
        var values = new ArrayList<Long>(LongStream.rangeClosed(1, 99).boxed().toList());
        values.add(-1L);
        var oneMissing = Player360Benchmark.Probes.percentiles(values);
        assertThat(oneMissing).containsEntry("unobserved", 1).containsEntry("p99_nanos", 99L);
        values.set(0, -1L);
        var twoMissing = Player360Benchmark.Probes.percentiles(values);
        assertThat(twoMissing).containsEntry("p99_nanos", "unbounded").containsEntry("p50_nanos", 51L);
    }

    @Test
    void aStepIsWithinTheLatencyBoundOnlyWhenItsCombinedP99Is() {
        List<Long> fast = LongStream.rangeClosed(1, 100).map(v -> v * 10).boxed().toList();
        List<Long> slow = new ArrayList<>(fast);
        slow.set(0, 5_000L);
        slow.set(1, 5_000L);
        slow.set(2, 5_000L);
        assertThat(Player360Benchmark.Probes.summary(Map.of("name", fast, "bet", fast), 1_000))
                .containsEntry("within_bound", true);
        assertThat(Player360Benchmark.Probes.summary(Map.of("name", fast, "bet", slow), 1_000))
                .containsEntry("within_bound", false);
    }
}
