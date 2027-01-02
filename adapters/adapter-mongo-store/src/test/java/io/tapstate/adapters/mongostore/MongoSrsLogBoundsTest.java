package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoSrsLogBoundsTest {
    private static final String RING = "srs.chain-a.orders";
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), new WorkloadOwner("node", "boot"), 1, 1, 1);

    @Test void aPairDecodesFromItsHeadAndTailAndAnAbsentPairIsNoBounds() {
        var head = MongoSrsLogBounds.headKey(RING).append("largestSequence", 5L)
                .append(MongoSrsAppendFences.FIELD, MongoSrsAppendFences.stamp(FENCE));
        var tail = MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 2L).append("maxTrimmedEventTime", 9L)
                .append("trimmedTimeComplete", true).append("lastRetiredTime", 9L);
        assertThat(MongoSrsLogBounds.decode(head, tail)).isEqualTo(new SrsLogBounds(5, 2, 9, true));
        assertThat(MongoSrsLogBounds.trimmedThrough(tail)).isEqualTo(2);
        assertThat(MongoSrsLogBounds.decode(null, null)).isNull();
        assertThat(MongoSrsLogBounds.initial(RING, null)).containsExactly(
                MongoSrsLogBounds.headKey(RING).append("largestSequence", -1L), MongoSrsLogBounds.emptyTail(RING));
        var initial = MongoSrsLogBounds.initial(RING, null);
        assertThat(MongoSrsLogBounds.decode(initial.get(0), initial.get(1))).isEqualTo(new SrsLogBounds(-1, -1));
    }

    @Test void aHalfPairOrAFieldOnTheWrongDocumentIsUnreadable() {
        var head = MongoSrsLogBounds.headKey(RING).append("largestSequence", 5L);
        var tail = MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 2L);
        unreadable(() -> MongoSrsLogBounds.decode(head, null));
        unreadable(() -> MongoSrsLogBounds.decode(null, tail));
        unreadable(() -> MongoSrsLogBounds.decode(new Document(head).append("trimmedThrough", 2L), tail));
        unreadable(() -> MongoSrsLogBounds.decode(head, new Document(tail).append("largestSequence", 5L)));
        unreadable(() -> MongoSrsLogBounds.decode(head, new Document(tail).append(MongoSrsAppendFences.FIELD, MongoSrsAppendFences.stamp(FENCE))));
        unreadable(() -> MongoSrsLogBounds.decode(head, MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 6L)));
        unreadable(() -> MongoSrsLogBounds.trimmedThrough(new Document(tail).append("largestSequence", 5L)));
    }

    @Test void aTailReadWithoutItsHeadStillRefusesInvalidRetiredTimeEvidence() {
        var tail = MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 2L);
        assertThat(MongoSrsLogBounds.trimmedThrough(MongoSrsLogBounds.emptyTail(RING))).isEqualTo(-1);
        assertThat(MongoSrsLogBounds.trimmedThrough(new Document(tail).append("maxTrimmedEventTime", 0L)
                .append("trimmedTimeComplete", false))).isEqualTo(2);
        unreadable(() -> MongoSrsLogBounds.trimmedThrough(MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", -2L)));
        unreadable(() -> MongoSrsLogBounds.trimmedThrough(new Document(tail).append("maxTrimmedEventTime", 0L)
                .append("trimmedTimeComplete", true)));
        unreadable(() -> MongoSrsLogBounds.trimmedThrough(MongoSrsLogBounds.emptyTail(RING).append("maxTrimmedEventTime", 5L)
                .append("trimmedTimeComplete", true)));
    }

    @Test void aPointReadRefusesADocumentOfAnotherRingReturnedForItsId() {
        String alias = RING.toUpperCase(Locale.ROOT);
        var head = MongoSrsLogBounds.headKey(RING).append("largestSequence", 5L);
        var tail = MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 2L);
        // A case-insensitive collation answers the alias's ids with the stored ring's documents.
        Function<Document, Document> collating = filter ->
                filter.getString("_id").toLowerCase(Locale.ROOT).equals(MongoSrsLogBounds.headId(RING)) ? head : tail;
        assertThat(MongoSrsLogBounds.read(collating, RING)).isEqualTo(new SrsLogBounds(5, 2));
        unreadable(() -> MongoSrsLogBounds.read(collating, alias));
    }

    @Test void pairsRefuseForeignAndRepeatedDocumentsAndReportIncompleteRings() {
        String other = "srs.chain-a.items";
        var pairs = new MongoSrsLogBounds.Pairs(List.of(RING, other));
        assertThat(pairs.ids()).containsExactlyInAnyOrderElementsOf(MongoSrsLogBounds.ids(List.of(RING, other)));
        assertThat(pairs.add(MongoSrsLogBounds.headKey(RING).append("largestSequence", 5L))).isTrue();
        assertThat(pairs.add(MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 2L))).isTrue();
        assertThat(pairs.add(MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 2L))).isFalse();
        assertThat(pairs.add(MongoSrsLogBounds.headKey(RING.toUpperCase(Locale.ROOT)).append("largestSequence", 5L))).isFalse();
        assertThat(pairs.complete()).isFalse();
        assertThat(pairs.bounds()).containsOnlyKeys(RING);
        assertThat(pairs.add(MongoSrsLogBounds.headKey(other).append("largestSequence", 1L))).isTrue();
        unreadable(pairs::bounds);
    }

    @Test void aChainsHeadPrefixNeverSelectsATail() {
        var heads = Pattern.compile("^" + Pattern.quote(MongoSrsLogBounds.headId("srs.chain-a.")));
        assertThat(heads.matcher(MongoSrsLogBounds.headId(RING)).find()).isTrue();
        assertThat(heads.matcher(MongoSrsLogBounds.tailId(RING)).find()).isFalse();
    }

    private static void unreadable(Runnable read) {
        assertThatThrownBy(read::run).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }
}
