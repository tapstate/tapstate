package io.tapstate.control.core;

import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.RateSample;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static io.tapstate.control.core.HistoryTestSupport.COUNTING_SINCE;
import static io.tapstate.control.core.HistoryTestSupport.NOW;
import static io.tapstate.control.core.HistoryTestSupport.points;
import static io.tapstate.control.core.HistoryTestSupport.query;
import static io.tapstate.control.core.HistoryTestSupport.sample;
import static io.tapstate.control.core.HistoryTestSupport.service;
import static org.assertj.core.api.Assertions.assertThat;

/** Resolution choice and aggregation keep stable UTC buckets without crossing reset or gap boundaries. */
class HistoryResolutionAggregationTest {

    @Test
    void autoAndEveryExplicitResolutionHaveOneStableEffectiveValue() {
        HistoryTestSupport.MutableHistory empty = new HistoryTestSupport.MutableHistory();
        Map<Duration, EffectiveHistoryResolution> auto = new LinkedHashMap<>();
        auto.put(Duration.ofHours(1), EffectiveHistoryResolution.PT1M);
        auto.put(Duration.ofHours(6), EffectiveHistoryResolution.PT5M);
        auto.put(Duration.ofDays(1), EffectiveHistoryResolution.PT30M);
        auto.put(Duration.ofDays(3), EffectiveHistoryResolution.PT1H);
        auto.put(Duration.ofDays(7), EffectiveHistoryResolution.PT3H);
        auto.put(Duration.ofDays(15), EffectiveHistoryResolution.PT6H);

        auto.forEach((span, expected) -> assertThat(service(empty, 1024, 25_000).query(
                new PipelineHistoryQuery("orders", NOW.minus(span), NOW, HistoryResolution.AUTO,
                        PipelineHistoryQuery.DEFAULT_LIMIT, List.of(), null)).effectiveResolution())
                .as("auto resolution for %s", span)
                .isEqualTo(expected));

        Map<HistoryResolution, EffectiveHistoryResolution> explicit = Map.of(
                HistoryResolution.RAW, EffectiveHistoryResolution.PT1M,
                HistoryResolution.PT5M, EffectiveHistoryResolution.PT5M,
                HistoryResolution.PT30M, EffectiveHistoryResolution.PT30M,
                HistoryResolution.PT1H, EffectiveHistoryResolution.PT1H,
                HistoryResolution.PT3H, EffectiveHistoryResolution.PT3H,
                HistoryResolution.PT6H, EffectiveHistoryResolution.PT6H);
        explicit.forEach((requested, expected) -> assertThat(service(empty, 1024, 25_000).query(
                new PipelineHistoryQuery("orders", NOW.minus(Duration.ofHours(1)), NOW, requested,
                        PipelineHistoryQuery.DEFAULT_LIMIT, List.of(), null)).effectiveResolution())
                .as("explicit resolution %s", requested)
                .isEqualTo(expected));
    }

    @Test
    void oneUtcBucketRetainsDeltaRateAndLagPeaksThenSplitsAtResetAndGap() {
        HistoryTestSupport.MutableHistory store = new HistoryTestSupport.MutableHistory();
        store.add(sample("2026-09-21T09:59:00Z", 0, 0, 0, Map.of(), COUNTING_SINCE));
        store.add(sample("2026-09-21T10:00:00Z", 60, 600, 0,
                Map.of("orders", 9L), COUNTING_SINCE));
        store.add(sample("2026-09-21T10:01:00Z", 120, 1_200, 0,
                Map.of("orders", 2L), COUNTING_SINCE));
        store.add(sample("2026-09-21T10:02:00Z", 240, 2_400, 0,
                Map.of("orders", 4L), COUNTING_SINCE));
        store.add(sample("2026-09-21T10:03:00Z", 5, 50, 0,
                Map.of("orders", 1L), COUNTING_SINCE.plusSeconds(1)));
        store.add(sample("2026-09-21T10:04:00Z", 65, 650, 0,
                Map.of("orders", 3L), COUNTING_SINCE.plusSeconds(1)));
        store.add(sample("2026-09-21T10:10:00Z", 425, 4_250, 0,
                Map.of("orders", 7L), COUNTING_SINCE.plusSeconds(1)));

        PipelineMetricsHistory answer = service(store, 2, 25_000).query(
                query("2026-09-21T10:00:00Z", "2026-09-21T10:11:00Z",
                        HistoryResolution.PT30M, 20, List.of("orders"), null));

        assertThat(answer.effectiveResolution()).isEqualTo(EffectiveHistoryResolution.PT30M);
        assertThat(answer.segments()).extracting(PipelineMetricsHistory.Segment::startReason)
                .containsExactly(
                        PipelineMetricsHistory.StartReason.WINDOW_START,
                        PipelineMetricsHistory.StartReason.COUNTER_RESET,
                        PipelineMetricsHistory.StartReason.GAP);
        assertThat(answer.gaps()).singleElement().satisfies(gap -> {
            assertThat(gap.intervalStart().toString()).isEqualTo("2026-09-21T10:04:00Z");
            assertThat(gap.intervalEnd().toString()).isEqualTo("2026-09-21T10:10:00Z");
        });

        List<PipelineMetricsHistory.Point> points = points(answer);
        assertThat(points.get(0).recordsOut().delta()).isEqualByComparingTo("180");
        assertThat(points.get(0).recordsOut().averageRate()).isEqualByComparingTo("1.5");
        assertThat(points.get(0).recordsOut().maxRate()).isEqualByComparingTo("2");
        assertThat(points.get(0).lag()).singleElement().satisfies(lag -> {
            assertThat(lag.last()).isEqualTo(4L);
            assertThat(lag.max()).isEqualTo(9L);
        });
        assertThat(points.get(1).recordsOut().delta()).isEqualByComparingTo("60");
        assertThat(points.get(2).recordsOut()).isNull();
    }
    @Test
    void cdcBucketsWeightEachRecordOnceAndOmitIdleIntervals() {
        var store = new HistoryTestSupport.MutableHistory();
        store.add(cdcSample("2026-09-21T10:00:00Z", 0, 0));
        store.add(cdcSample("2026-09-21T10:01:00Z", 2, 600));
        store.add(cdcSample("2026-09-21T10:02:00Z", 6, 3_600));
        store.add(cdcSample("2026-09-21T10:03:00Z", 6, 3_600));
        store.add(cdcSample("2026-09-21T10:08:00Z", 10, 30_000));
        store.add(cdcSample("2026-09-21T10:09:00Z", 10, 30_000));
        store.add(cdcSample("2026-09-21T10:10:00Z", 11, 30_000));

        var answer = service(store, 2, 25_000).query(
                query("2026-09-21T10:00:00Z", "2026-09-21T10:11:00Z",
                        HistoryResolution.PT5M, 20, List.of(), null));
        var readings = points(answer).stream().map(PipelineMetricsHistory.Point::cdcDelivery).toList();

        assertThat(readings.getFirst().sampleCount()).isEqualTo(6);
        assertThat(readings.getFirst().averageMillis()).isEqualByComparingTo("600");
        assertThat(readings.get(1)).isNull();
        assertThat(readings.getLast().sampleCount()).isEqualTo(1);
        assertThat(readings.getLast().averageMillis()).isZero();
    }

    @Test
    void orderedSamplesWithTheSameTimestampStillCountEachCdcDelivery() {
        var store = new HistoryTestSupport.MutableHistory();
        store.add(cdcSample("2026-09-21T10:00:00Z", 0, 0));
        store.add(cdcSample("2026-09-21T10:01:00Z", 1, 100));
        store.add(cdcSample("2026-09-21T10:01:00Z", 2, 300));
        store.add(cdcSample("2026-09-21T10:02:00Z", 3, 600));

        var history = service(store, 2, 25_000);
        var raw = points(history.query(query("2026-09-21T10:00:00Z", "2026-09-21T10:05:00Z",
                HistoryResolution.RAW, 20, List.of(), null)));
        assertThat(raw).hasSize(4);
        var sameTime = raw.get(2);
        assertThat(sameTime.intervalEnd()).isEqualTo(raw.get(1).intervalEnd());
        assertThat(sameTime.recordsOut()).isNull();
        assertThat(sameTime.cdcDelivery().sampleCount()).isEqualTo(1);
        assertThat(sameTime.cdcDelivery().averageMillis()).isEqualByComparingTo("200");

        var buckets = points(history.query(query("2026-09-21T10:00:00Z", "2026-09-21T10:05:00Z",
                HistoryResolution.PT5M, 20, List.of(), null)));
        assertThat(buckets).singleElement().satisfies(point -> {
            assertThat(point.cdcDelivery().sampleCount()).isEqualTo(3);
            assertThat(point.cdcDelivery().averageMillis()).isEqualByComparingTo("200");
        });
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void firstConfirmedSnapshotBatchAppearsInOutboundHistory(HistoryResolution resolution) {
        String from = "2026-09-21T10:00:00Z";
        Instant firstObservedAt = Instant.parse(from);
        Instant countingSince = firstObservedAt.plusMillis(4_016);
        var store = new HistoryTestSupport.MutableHistory();
        store.add(new RateSample("orders", firstObservedAt, Map.of("recordCount", 0L), Map.of(), null,
                new RateSample.StartupEvidence(1, 2, null)));
        Map<String, Long> confirmed = Map.of("records.out", 10_125L, "bytes.out", 1_237_470L,
                CdcDeliveryTotals.COUNT_METRIC, 0L, CdcDeliveryTotals.TOTAL_MILLIS_METRIC, 0L);
        store.add(new RateSample("orders", firstObservedAt.plusMillis(60_863), confirmed,
                Map.of(), countingSince, new RateSample.StartupEvidence(1, 2, countingSince)));
        store.add(new RateSample("orders", firstObservedAt.plusMillis(120_863), confirmed,
                Map.of(), countingSince, new RateSample.StartupEvidence(1, 2, countingSince)));

        var answer = service(store, 2, 25_000).query(query(from, "2026-09-21T10:03:00Z",
                resolution, 20, List.of(), null));
        assertThat(answer.gaps()).isEmpty();
        assertThat(cdcCount(answer)).isZero();

        var readings = points(answer);
        var records = readings.stream().map(PipelineMetricsHistory.Point::recordsOut)
                .filter(Objects::nonNull).map(PipelineMetricsHistory.Rate::delta)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        var bytes = readings.stream().map(PipelineMetricsHistory.Point::bytesOut)
                .filter(Objects::nonNull).map(PipelineMetricsHistory.Rate::delta)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        assertThat(List.of(records, bytes))
                .as("%s outbound records and bytes with segment starts %s", resolution,
                        answer.segments().stream().map(PipelineMetricsHistory.Segment::startReason).toList())
                .usingElementComparator(BigDecimal::compareTo)
                .containsExactly(BigDecimal.valueOf(10_125), BigDecimal.valueOf(1_237_470));
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void aProvenStartupIntervalSurvivesIdentityOnlySamplesAndPagination(HistoryResolution resolution) {
        Instant zeroAt = Instant.parse("2026-09-21T10:04:40Z");
        Instant confirmedAt = zeroAt.plusSeconds(110);
        Instant to = confirmedAt.plusSeconds(31);
        var pending = new RateSample.StartupEvidence(1, 2, null);
        var verified = new RateSample.StartupEvidence(1, 2, zeroAt);
        var store = new HistoryTestSupport.MutableHistory();
        store.add(new RateSample("orders", zeroAt, Map.of("records.out", 0L, "bytes.out", 0L,
                CdcDeliveryTotals.COUNT_METRIC, 0L, CdcDeliveryTotals.TOTAL_MILLIS_METRIC, 0L),
                Map.of(), null, verified));
        for (int seconds = 10; seconds <= 80; seconds += 10) {
            store.add(new RateSample("orders", zeroAt.plusSeconds(seconds), Map.of("recordCount", 0L),
                    Map.of(), null, pending));
        }
        store.add(new RateSample("orders", confirmedAt, Map.of("records.out", 4L, "bytes.out", 120L,
                CdcDeliveryTotals.COUNT_METRIC, 1L, CdcDeliveryTotals.TOTAL_MILLIS_METRIC, 25L),
                Map.of(), zeroAt, verified));
        store.add(new RateSample("orders", confirmedAt.plusSeconds(10), Map.of("recordCount", 0L),
                Map.of(), null, pending));
        store.add(new RateSample("orders", confirmedAt.plusSeconds(20), Map.of("records.out", 6L, "bytes.out", 180L),
                Map.of(), zeroAt, verified));
        var history = service(store, 2, 25_000);

        var whole = history.query(new PipelineHistoryQuery("orders", zeroAt, to, resolution, 20, List.of(), null));
        assertThat(whole.gaps()).isEmpty();
        assertThat(cdcCount(whole)).isEqualTo(1);
        var measured = points(whole).stream().filter(point -> point.recordsOut() != null).toList();
        assertThat(measured).isNotEmpty();
        assertThat(measured.getFirst().intervalStart()).isEqualTo(zeroAt);
        assertThat(measured.stream().map(point -> point.recordsOut().delta()).reduce(BigDecimal.ZERO, BigDecimal::add))
                .isEqualByComparingTo("4");
        assertThat(measured.stream().map(point -> point.bytesOut().delta()).reduce(BigDecimal.ZERO, BigDecimal::add))
                .isEqualByComparingTo("120");
        if (resolution == HistoryResolution.RAW) {
            assertThat(points(whole).subList(1, 9)).allSatisfy(point -> assertThat(point.recordsOut()).isNull());
            assertThat(points(whole).getLast().recordsOut()).isNull();
        }
        List<PipelineMetricsHistory.Point> paged = new ArrayList<>();
        String cursor = null;
        for (int page = 0; page < points(whole).size(); page++) {
            var next = history.query(new PipelineHistoryQuery("orders", zeroAt, to, resolution, 1, List.of(), cursor));
            paged.addAll(points(next));
            cursor = next.nextCursor();
            if (cursor == null) break;
        }
        assertThat(cursor).isNull();
        assertThat(paged).containsExactlyElementsOf(points(whole));
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void longIdentityOnlyHistoryKeepsItsOrdinaryQueryBudget(HistoryResolution resolution) {
        Instant at = HistoryTestSupport.NOW.minus(Duration.ofHours(3));
        var store = new HistoryTestSupport.MutableHistory();
        var verified = new RateSample.StartupEvidence(1, 2, at);
        var marker = new RateSample.StartupEvidence(1, 2, null);
        store.add(new RateSample("orders", at, Map.of("records.out", 0L, "bytes.out", 0L),
                Map.of(), null, verified));
        int markerCount = resolution == HistoryResolution.RAW ? 122 : 82;
        for (int minute = 1; minute <= markerCount; minute++) {
            store.add(new RateSample("orders", at.plus(Duration.ofMinutes(minute)), Map.of("recordCount", 0L),
                    Map.of(), null, marker));
        }
        Instant confirmedAt = at.plus(Duration.ofMinutes(markerCount + 1));
        store.add(new RateSample("orders", confirmedAt, Map.of("records.out", 4L, "bytes.out", 120L),
                Map.of(), at, verified));
        var history = service(store, 16, 100);
        int limit = resolution == HistoryResolution.RAW ? 1 : 400;
        Instant to = confirmedAt.plusSeconds(1);
        var response = history.query(new PipelineHistoryQuery("orders", at, to, resolution, limit, List.of(), null));
        if (resolution == HistoryResolution.RAW) {
            assertThat(response.nextCursor()).isNotNull();
            response = history.query(new PipelineHistoryQuery("orders", at, to, resolution, limit, List.of(),
                    response.nextCursor()));
        }
        assertThat(response.status()).isEqualTo(PipelineMetricsHistory.Status.OK);
        assertThat(points(response)).isNotEmpty().allSatisfy(point -> {
            assertThat(point.recordsOut() == null || point.recordsOut().delta().signum() == 0).isTrue();
        });
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void anIdentityOnlySampleCannotRestoreAStartupIntervalAfterAGapOrExecutionChange(HistoryResolution resolution) {
        Instant origin = Instant.parse("2026-09-21T10:00:00Z");
        var verified = new RateSample.StartupEvidence(1, 2, origin);
        for (var gap : List.of(false, true)) {
            var history = new HistoryTestSupport.MutableHistory();
            history.add(new RateSample("orders", origin, Map.of("records.out", 0L, "bytes.out", 0L),
                    Map.of(), null, verified));
            Instant incompleteAt = origin.plusSeconds(gap ? 120 : 10);
            history.add(new RateSample("orders", incompleteAt, Map.of("recordCount", 0L), Map.of(), null,
                    new RateSample.StartupEvidence(1, gap ? 2 : 3, null)));
            Instant confirmedAt = incompleteAt.plusSeconds(10);
            history.add(new RateSample("orders", confirmedAt, Map.of("records.out", 4L, "bytes.out", 120L),
                    Map.of(), origin, verified));

            var answer = service(history, 2, 25_000).query(new PipelineHistoryQuery("orders", origin,
                    confirmedAt.plusSeconds(1), resolution, 20, List.of(), null));
            assertThat(answer.gaps()).hasSize(gap ? 1 : 0);
            assertThat(points(answer)).isNotEmpty().allSatisfy(point -> {
                assertThat(point.recordsOut()).isNull();
                assertThat(point.bytesOut()).isNull();
            });
        }
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void aRetainedStartupBaselineRequiresBothObservedZeros(HistoryResolution resolution) {
        Instant first = Instant.parse("2026-09-21T10:00:00Z");
        Instant origin = first.minusSeconds(40);
        var evidence = new RateSample.StartupEvidence(1, 2, origin);
        var right = new RateSample("orders", first.plusSeconds(10), Map.of("records.out", 4L, "bytes.out", 100L),
                Map.of(), first.minusSeconds(30), evidence);
        for (Map<String, Long> counters : List.of(
                Map.of("recordCount", 0L), Map.of("records.out", 0L, "bytes.out", 0L))) {
            var store = new HistoryTestSupport.MutableHistory();
            store.add(new RateSample("orders", first, counters, Map.of(), null, evidence));
            store.add(right);
            var answer = service(store, 2, 25_000).query(new PipelineHistoryQuery("orders", first,
                    first.plusSeconds(20), resolution, 20, List.of(), null));
            var measured = points(answer).stream()
                    .filter(point -> point.recordsOut() != null || point.bytesOut() != null).toList();
            if (counters.containsKey("records.out")) {
                assertThat(measured).singleElement().satisfies(point -> {
                    assertThat(point.intervalStart()).isEqualTo(first);
                    assertThat(point.recordsOut().delta()).isEqualByComparingTo("4");
                    assertThat(point.bytesOut().delta()).isEqualByComparingTo("100");
                });
            } else {
                assertThat(measured).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void theSameStartupSamplesWithoutEvidenceOnlyMeasureTheLaterIdleInterval(HistoryResolution resolution) {
        String from = "2026-09-21T10:00:00Z";
        Instant firstObservedAt = Instant.parse(from);
        Instant countingSince = firstObservedAt.plusMillis(4_016);
        Instant firstConfirmedAt = firstObservedAt.plusMillis(60_863);
        var store = new HistoryTestSupport.MutableHistory();
        store.add(new RateSample("orders", firstObservedAt, Map.of("recordCount", 0L), Map.of(), null));
        Map<String, Long> confirmed = Map.of("records.out", 10_125L, "bytes.out", 1_237_470L,
                CdcDeliveryTotals.COUNT_METRIC, 0L, CdcDeliveryTotals.TOTAL_MILLIS_METRIC, 0L);
        store.add(new RateSample("orders", firstConfirmedAt, confirmed, Map.of(), countingSince));
        store.add(new RateSample("orders", firstObservedAt.plusMillis(120_863), confirmed, Map.of(), countingSince));

        var answer = service(store, 2, 25_000).query(query(from, "2026-09-21T10:03:00Z",
                resolution, 20, List.of(), null));
        var measured = points(answer).stream()
                .filter(point -> point.recordsOut() != null || point.bytesOut() != null).toList();
        assertThat(measured).singleElement().satisfies(point -> {
            assertThat(point.intervalStart()).isEqualTo(firstConfirmedAt);
            assertThat(point.recordsOut().delta()).isZero();
            assertThat(point.bytesOut().delta()).isZero();
        });
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void temporarilyUnavailableOutboundStartDoesNotResetHistory(HistoryResolution resolution) {
        Instant first = Instant.parse("2026-09-21T10:03:00Z");
        Instant resumed = first.plusSeconds(120);
        Instant advanced = resumed.plusSeconds(60);
        var store = new HistoryTestSupport.MutableHistory();
        var retained = Map.of("records.out", 100L, "bytes.out", 1_000L);
        store.add(new RateSample("orders", first, retained, Map.of(), COUNTING_SINCE));
        store.add(new RateSample("orders", first.plusSeconds(60), Map.of("recordCount", 0L), Map.of(), null));
        store.add(new RateSample("orders", resumed, retained, Map.of(), COUNTING_SINCE));
        store.add(new RateSample("orders", advanced, Map.of("records.out", 160L, "bytes.out", 1_600L),
                Map.of(), COUNTING_SINCE));

        var answer = service(store, 2, 25_000).query(new PipelineHistoryQuery("orders", first,
                advanced.plusSeconds(1), resolution, 20, List.of(), null));

        assertThat(answer.gaps()).isEmpty();
        var measured = points(answer).stream()
                .filter(point -> point.recordsOut() != null || point.bytesOut() != null).toList();
        assertThat(measured).singleElement().satisfies(point -> {
            assertThat(point.intervalStart()).isEqualTo(resumed);
            assertThat(point.intervalEnd()).isEqualTo(advanced);
            assertThat(point.recordsOut().delta()).isEqualByComparingTo("60");
            assertThat(point.recordsOut().averageRate()).isEqualByComparingTo("1");
            assertThat(point.bytesOut().delta()).isEqualByComparingTo("600");
            assertThat(point.bytesOut().averageRate()).isEqualByComparingTo("10");
        });
        assertThat(answer.segments()).as("%s segment start reasons", resolution)
                .extracting(PipelineMetricsHistory.Segment::startReason)
                .containsExactly(PipelineMetricsHistory.StartReason.WINDOW_START);
    }

    @Test
    void verifiedStartupIntervalKeepsEarlierUnmeasuredFramesOutsideItsBounds() {
        Instant first = Instant.parse("2026-09-21T10:00:00Z");
        Instant origin = first.plusSeconds(60);
        Instant confirmed = origin.plusSeconds(60);
        Instant to = confirmed.plusSeconds(1);
        var store = new HistoryTestSupport.MutableHistory();
        store.add(new RateSample("orders", first, Map.of("recordCount", 0L), Map.of(), null));
        store.add(new RateSample("orders", origin, Map.of("recordCount", 0L), Map.of(), null,
                new RateSample.StartupEvidence(1, 2, null)));
        store.add(new RateSample("orders", confirmed, Map.of("records.out", 60L, "bytes.out", 600L),
                Map.of(), origin, new RateSample.StartupEvidence(1, 2, origin)));
        var history = service(store, 2, 25_000);

        var raw = points(history.query(new PipelineHistoryQuery("orders", first, to, HistoryResolution.RAW,
                20, List.of(), null)));
        assertThat(raw.getLast().intervalStart()).isEqualTo(origin);
        assertThat(raw.getLast().intervalEnd()).isEqualTo(confirmed);

        var whole = points(history.query(new PipelineHistoryQuery("orders", first, to, HistoryResolution.PT5M,
                20, List.of(), null)));
        assertThat(whole.getLast().intervalStart()).isEqualTo(origin);
        assertThat(whole.getLast().intervalEnd()).isEqualTo(confirmed);
        assertThat(whole.getLast().recordsOut().averageRate()).isEqualByComparingTo("1");
        assertThat(whole.getLast().bytesOut().averageRate()).isEqualByComparingTo("10");
        assertThat(whole).hasSize(2);
        assertThat(whole.getFirst().intervalStart()).isEqualTo(first);
        assertThat(whole.getFirst().intervalEnd()).isEqualTo(origin);
        assertThat(whole.getFirst().recordsOut()).isNull();
        assertThat(whole.getFirst().bytesOut()).isNull();

        var firstPage = history.query(new PipelineHistoryQuery("orders", first, to, HistoryResolution.PT5M,
                1, List.of(), null));
        assertThat(firstPage.nextCursor()).isNotBlank();
        assertThat(points(firstPage)).containsExactly(whole.getFirst());
        var lastPage = history.query(new PipelineHistoryQuery("orders", first, to, HistoryResolution.PT5M,
                1, List.of(), firstPage.nextCursor()));
        assertThat(points(lastPage)).containsExactly(whole.getLast());
        assertThat(lastPage.nextCursor()).isNull();
    }

    @Test
    void aggregatePaginationKeepsMissingIntervalsAndMeasuredBounds() {
        Instant first = Instant.parse("2026-09-21T10:00:00Z");
        var store = new HistoryTestSupport.MutableHistory();
        store.add(sample(first.toString(), 100, 1_000, 0, Map.of(), COUNTING_SINCE));
        store.add(sample(first.plusSeconds(60).toString(), 160, 1_600, 0, Map.of(), COUNTING_SINCE));
        store.add(new RateSample("orders", first.plusSeconds(120), Map.of("recordCount", 0L), Map.of(), null));
        store.add(new RateSample("orders", first.plusSeconds(150), Map.of("recordCount", 0L), Map.of(), null));
        store.add(sample(first.plusSeconds(180).toString(), 160, 1_600, 0, Map.of(), COUNTING_SINCE));
        store.add(sample(first.plusSeconds(240).toString(), 220, 2_200, 0, Map.of(), COUNTING_SINCE));
        var service = service(store, 2, 25_000);
        Instant to = first.plusSeconds(241);

        var whole = service.query(new PipelineHistoryQuery("orders", first, to, HistoryResolution.PT5M,
                20, List.of(), null));
        List<PipelineMetricsHistory.Point> paged = new ArrayList<>();
        String cursor = null;
        for (int page = 0; page < 3; page++) {
            var next = service.query(new PipelineHistoryQuery("orders", first, to, HistoryResolution.PT5M,
                    1, List.of(), cursor));
            var expected = page == 0 ? PipelineMetricsHistory.StartReason.WINDOW_START
                    : PipelineMetricsHistory.StartReason.CONTINUATION;
            assertThat(next.segments()).extracting(PipelineMetricsHistory.Segment::startReason)
                    .containsExactly(expected);
            paged.addAll(points(next));
            cursor = next.nextCursor();
            if (cursor == null) break;
        }
        assertThat(cursor).isNull();
        assertThat(paged).containsExactlyElementsOf(points(whole)).hasSize(3);
        assertThat(paged.get(1).recordsOut()).isNull();
        assertThat(paged.get(1).bytesOut()).isNull();
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void aKnownOutboundDecreaseIsAResetEvenWithoutBothStarts(HistoryResolution resolution) {
        Instant first = Instant.parse("2026-09-21T10:00:00Z");
        var store = new HistoryTestSupport.MutableHistory();
        store.add(new RateSample("orders", first, Map.of("records.out", 100L, "bytes.out", 1_000L),
                Map.of(), COUNTING_SINCE));
        store.add(new RateSample("orders", first.plusSeconds(60), Map.of("records.out", 120L, "bytes.out", 100L),
                Map.of(), null));

        var answer = service(store, 2, 25_000).query(new PipelineHistoryQuery("orders", first,
                first.plusSeconds(120), resolution, 20, List.of(), null));

        assertThat(answer.segments()).extracting(PipelineMetricsHistory.Segment::startReason)
                .containsExactly(PipelineMetricsHistory.StartReason.WINDOW_START,
                        PipelineMetricsHistory.StartReason.COUNTER_RESET);
        assertThat(points(answer)).allSatisfy(point -> {
            assertThat(point.recordsOut()).isNull();
            assertThat(point.bytesOut()).isNull();
        });
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void startupEvidenceDoesNotBridgeAnExecutionChangeAGapOrAnOutsideBaseline(HistoryResolution resolution) {
        Instant first = Instant.parse("2026-09-21T10:00:00Z");
        Instant origin = first.plusSeconds(4);
        var left = new RateSample("orders", first, Map.of("recordCount", 0L), Map.of(), null,
                new RateSample.StartupEvidence(1, 2, null));
        Map<String, Long> counters = Map.of("records.out", 4L, "bytes.out", 120L);
        var same = new RateSample("orders", first.plusSeconds(60), counters, Map.of(), origin,
                new RateSample.StartupEvidence(1, 2, origin));
        var replaced = new RateSample("orders", same.observedAt(), counters, Map.of(), origin,
                new RateSample.StartupEvidence(1, 3, origin));
        var late = new RateSample("orders", first.plusSeconds(120), counters, Map.of(), origin, same.startupEvidence());

        for (var right : List.of(same, replaced, late)) {
            var store = new HistoryTestSupport.MutableHistory();
            store.add(left);
            store.add(right);
            Instant from = right == same ? origin.plusMillis(1) : first;
            var answer = service(store, 2, 25_000).query(new PipelineHistoryQuery("orders", from,
                    first.plusSeconds(180), resolution, 20, List.of(), null));
            assertThat(points(answer)).isNotEmpty().allSatisfy(point -> {
                assertThat(point.recordsOut()).isNull();
                assertThat(point.bytesOut()).isNull();
            });
            assertThat(answer.gaps()).hasSize(right == late ? 1 : 0);
        }
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void firstAcknowledgementsUseTheObservedZeroBaselineEvenWhenTheJobStartedEarlier(HistoryResolution resolution) {
        var store = new HistoryTestSupport.MutableHistory();
        Instant runStart = Instant.parse("2026-09-21T09:59:00Z");
        Instant restart = Instant.parse("2026-09-21T10:02:30Z");
        store.add(awaitingDelivery("2026-09-21T10:00:00Z"));
        store.add(cdcSample("2026-09-21T10:01:00Z", 2, 600, runStart));
        store.add(cdcSample("2026-09-21T10:02:00Z", 3, 900, runStart));
        store.add(awaitingDelivery("2026-09-21T10:03:00Z"));
        store.add(cdcSample("2026-09-21T10:04:00Z", 4, 800, restart));

        var answer = service(store, 2, 25_000).query(query("2026-09-21T10:00:00Z",
                "2026-09-21T10:05:00Z", resolution, 20, List.of(), null));
        var readings = points(answer).stream().map(PipelineMetricsHistory.Point::cdcDelivery)
                .filter(Objects::nonNull).toList();
        assertThat(readings.stream().mapToLong(PipelineMetricsHistory.CdcDelivery::sampleCount).sum()).isEqualTo(7);
        assertThat(readings.getFirst().averageMillis()).isEqualByComparingTo("300");
        assertThat(readings.getLast().sampleCount()).isEqualTo(4);
        assertThat(readings.getLast().averageMillis()).isEqualByComparingTo("200");

        var clipped = service(store, 2, 25_000).query(query("2026-09-21T10:00:30Z",
                "2026-09-21T10:05:00Z", resolution, 20, List.of(), null));
        assertThat(cdcCount(clipped)).isEqualTo(5);
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void continuationWithAPurgedCursorSampleDoesNotCountItsDeliveriesAgain(HistoryResolution resolution) {
        var store = new HistoryTestSupport.MutableHistory();
        String from = "2026-09-21T10:00:00Z";
        String to = "2026-09-21T10:06:00Z";
        Instant start = Instant.parse(from);
        var older = store.add(cdcSample("2026-09-21T10:04:00Z", 1, 100, start));
        var cursorSample = store.add(cdcSample("2026-09-21T10:04:30Z", 2, 200, start));
        store.add(cdcSample("2026-09-21T10:05:00Z", 3, 300, start));
        store.add(cdcSample("2026-09-21T10:05:30Z", 4, 400, start));
        var history = service(store, 2, 25_000);
        int limit = resolution == HistoryResolution.RAW ? 2 : 1;
        var first = history.query(query(from, to, resolution, limit, List.of(), null));
        assertThat(first.nextCursor()).isNotBlank();
        assertThat(cdcCount(first)).isEqualTo(2);
        var continuation = query(from, to, resolution, limit, List.of(), first.nextCursor());
        assertThat(cdcCount(history.query(continuation))).isEqualTo(2);

        store.removeAt(cursorSample.sample().observedAt());
        assertThat(cdcCount(history.query(continuation))).as("only an older fallback remains").isEqualTo(1);

        store.removeAt(older.sample().observedAt());
        assertThat(cdcCount(history.query(continuation))).as("no predecessor remains").isEqualTo(1);
    }

    @ParameterizedTest
    @EnumSource(value = HistoryResolution.class, names = {"RAW", "PT5M"})
    void unavailableDeliveryMetricsDoNotResetExistingCdcTotalsToZero(HistoryResolution resolution) {
        var store = new HistoryTestSupport.MutableHistory();
        Instant start = Instant.parse("2026-09-21T09:50:00Z");
        store.add(cdcSample("2026-09-21T09:59:00Z", 6, 600, start));
        store.add(new RateSample("orders", Instant.parse("2026-09-21T10:00:00Z"),
                Map.of("records.in", 10L), Map.of(), null));
        store.add(cdcSample("2026-09-21T10:01:00Z", 7, 700, start));
        store.add(cdcSample("2026-09-21T10:02:00Z", 8, 800, start));

        var answer = service(store, 2, 25_000).query(query("2026-09-21T10:00:00Z",
                "2026-09-21T10:05:00Z", resolution, 20, List.of(), null));
        assertThat(cdcCount(answer)).isEqualTo(1);
    }

    private static long cdcCount(PipelineMetricsHistory history) {
        return points(history).stream().map(PipelineMetricsHistory.Point::cdcDelivery)
                .filter(Objects::nonNull).mapToLong(PipelineMetricsHistory.CdcDelivery::sampleCount).sum();
    }

    private static RateSample awaitingDelivery(String at) {
        return new RateSample("orders", Instant.parse(at), Map.of("records.in", 1L,
                CdcDeliveryTotals.COUNT_METRIC, 0L, CdcDeliveryTotals.TOTAL_MILLIS_METRIC, 0L), Map.of(), null);
    }

    private static RateSample cdcSample(String at, long count, long totalMillis) {
        return cdcSample(at, count, totalMillis, COUNTING_SINCE);
    }

    private static RateSample cdcSample(String at, long count, long totalMillis, Instant start) {
        return new RateSample("orders", Instant.parse(at), Map.of("records.out", count,
                CdcDeliveryTotals.COUNT_METRIC, count, CdcDeliveryTotals.TOTAL_MILLIS_METRIC, totalMillis),
                Map.of(), start);
    }
}
