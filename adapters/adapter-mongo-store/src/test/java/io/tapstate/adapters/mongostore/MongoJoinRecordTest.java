package io.tapstate.adapters.mongostore;

import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MongoJoinRecordTest {
    @Test void copiesOfTheSameRetainedBytesHaveEqualValueWithoutPrintingTheirContents() {
        List<Function<byte[], Object>> factories = List.of(
                signature -> new JoinTargetAllocation.Receipt("allocation", 4, signature),
                row -> new MongoJoinResultStore.Change("fact", "identity", row, 1, true),
                row -> new MongoJoinResultStore.Effect("operation", "fact", "identity", row, 1, true),
                row -> new MongoJoinResultStore.Peer("identity", row, 2),
                row -> new MongoJoinResultStore.KeyedBefore(row, false),
                row -> new MongoJoinResultStore.History(row, 3));
        for (var create : factories) {
            Object original = create.apply(new byte[]{98, 17});
            Object restored = create.apply(new byte[]{98, 17});
            assertThat(original).isEqualTo(restored)
                    .hasSameHashCodeAs(restored)
                    .isNotEqualTo(create.apply(new byte[]{98, 18}));
            assertThat(original.toString()).contains("Bytes=2").doesNotContain("98", "17");
        }
    }

    @Test void matchingBytesDoNotHideDifferentJoinCoordinatesOrCounts() {
        byte[] bytes = {98, 17};
        var receipt = new JoinTargetAllocation.Receipt("allocation", 4, bytes);
        assertThat(receipt).isNotEqualTo(new JoinTargetAllocation.Receipt("other", 4, bytes))
                .isNotEqualTo(new JoinTargetAllocation.Receipt("allocation", 5, bytes));
        var change = new MongoJoinResultStore.Change("fact", "row", bytes, 1, true);
        assertThat(change).isNotEqualTo(new MongoJoinResultStore.Change("other", "row", bytes, 1, true))
                .isNotEqualTo(new MongoJoinResultStore.Change("fact", "other", bytes, 1, true))
                .isNotEqualTo(new MongoJoinResultStore.Change("fact", "row", bytes, 0, true))
                .isNotEqualTo(new MongoJoinResultStore.Change("fact", "row", bytes, 1, false));
        var effect = new MongoJoinResultStore.Effect("op", "fact", "row", bytes, 1, true);
        assertThat(effect).isNotEqualTo(new MongoJoinResultStore.Effect("retry", "fact", "row", bytes, 1, true))
                .isNotEqualTo(new MongoJoinResultStore.Effect("op", "other", "row", bytes, 1, true))
                .isNotEqualTo(new MongoJoinResultStore.Effect("op", "fact", "other", bytes, 1, true))
                .isNotEqualTo(new MongoJoinResultStore.Effect("op", "fact", "row", bytes, 0, true))
                .isNotEqualTo(new MongoJoinResultStore.Effect("op", "fact", "row", bytes, 1, false));
        var peer = new MongoJoinResultStore.Peer("row", bytes, 2);
        assertThat(peer).isNotEqualTo(new MongoJoinResultStore.Peer("other", bytes, 2))
                .isNotEqualTo(new MongoJoinResultStore.Peer("row", bytes, 1));
        assertThat(new MongoJoinResultStore.KeyedBefore(bytes, false))
                .isNotEqualTo(new MongoJoinResultStore.KeyedBefore(bytes, true));
        assertThat(new MongoJoinResultStore.History(bytes, 3))
                .isNotEqualTo(new MongoJoinResultStore.History(bytes, 2));
    }
}
