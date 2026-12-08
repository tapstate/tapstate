package io.tapstate.control.core;

import io.tapstate.control.core.HistoryCursorCodec.RawCounterStart;
import io.tapstate.control.core.PipelineMetricsHistory.CdcDelivery;
import io.tapstate.control.core.PipelineMetricsHistory.Gap;
import io.tapstate.control.core.PipelineMetricsHistory.GapReason;
import io.tapstate.control.core.PipelineMetricsHistory.Lag;
import io.tapstate.control.core.PipelineMetricsHistory.Point;
import io.tapstate.control.core.PipelineMetricsHistory.Rate;
import io.tapstate.control.core.PipelineMetricsHistory.StartReason;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.spi.store.RateHistoryStore.Entry;
import io.tapstate.spi.store.RateHistoryStore.Key;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * The one query-time rate and bucket implementation. It accepts stable-ordered raw entries a batch at a
 * time and retains only one predecessor, one bucket accumulator and the caller's bounded output prefix.
 */
public final class HistoryAggregator {

    public static final String RECORDS_OUT = "records.out";
    public static final String BYTES_OUT = "bytes.out";

    private static final int INTERNAL_SCALE = 30;
    private static final int MAX_STARTUP_MARKERS = 8;
    private static final BigDecimal NANOS_PER_SECOND = BigDecimal.valueOf(1_000_000_000L);

    /** One completed point and the stateless position from which a later page recomputes. */
    public record Emitted(Point point, int segment, StartReason startReason, Key resumeAfter,
            Instant resumeAt, RawCounterStart counterStart) {
        public Emitted(Point point, int segment, StartReason startReason, Key resumeAfter, Instant resumeAt) {
            this(point, segment, startReason, resumeAfter, resumeAt, null);
        }

        public Emitted {
            Objects.requireNonNull(point, "point");
            Objects.requireNonNull(startReason, "startReason");
            Objects.requireNonNull(resumeAfter, "resumeAfter");
            Objects.requireNonNull(resumeAt, "resumeAt");
        }
    }

    /** A gap belongs to the segment that starts after it. */
    public record EmittedGap(int segment, Gap gap) {
        public EmittedGap {
            Objects.requireNonNull(gap, "gap");
        }
    }

    public record Projection(List<Emitted> points, List<EmittedGap> gaps, int peakRawEntriesHeld) {
        public Projection {
            points = List.copyOf(points);
            gaps = List.copyOf(gaps);
        }
    }

    private final Instant from;
    private final Instant to;
    private final Instant resumeFrom;
    private final Duration resolution;
    private final CounterBoundary counterBoundary;
    private final List<String> tables;
    private final int outputCeiling;
    private final List<Emitted> emitted = new ArrayList<>();
    private final List<EmittedGap> gaps = new ArrayList<>();

    private Entry previous;
    private final List<Entry> startupMarkers = new ArrayList<>();
    private RawCounterStart previousCounterStart;
    private boolean skipFirstCdc;
    private Bucket active;
    private int segment;
    private StartReason segmentReason;

    public HistoryAggregator(Instant from, Instant to, Instant resumeFrom, Duration resolution,
            Duration sampleInterval, List<String> tables, StartReason initialReason, int outputCeiling) {
        this.from = Objects.requireNonNull(from, "from");
        this.to = Objects.requireNonNull(to, "to");
        this.resumeFrom = Objects.requireNonNull(resumeFrom, "resumeFrom");
        this.resolution = Objects.requireNonNull(resolution, "resolution");
        Objects.requireNonNull(sampleInterval, "sampleInterval");
        this.tables = List.copyOf(Objects.requireNonNull(tables, "tables"));
        this.segmentReason = Objects.requireNonNull(initialReason, "initialReason");
        this.outputCeiling = outputCeiling;
        if (!from.isBefore(to) || resumeFrom.isBefore(from) || resumeFrom.isAfter(to)) {
            throw new IllegalArgumentException("aggregate bounds are ordered inside the effective window");
        }
        if (resolution.isZero() || resolution.isNegative() || resolution.toNanosPart() != 0) {
            throw new IllegalArgumentException("an aggregate resolution is a positive whole number of seconds");
        }
        if (sampleInterval.isZero() || sampleInterval.isNegative()) {
            throw new IllegalArgumentException("a sample interval is positive");
        }
        if (outputCeiling < 1) {
            throw new IllegalArgumentException("an output ceiling is positive");
        }
        this.counterBoundary = new CounterBoundary(sampleInterval);
    }

    /** Supplies the predecessor without outputting it. */
    public void begin(Entry predecessor) {
        begin(predecessor, false, null, null);
    }

    void begin(Entry predecessor, boolean skipFirstCdc, RawCounterStart cursorStart, Supplier<Instant> earlierStart) {
        if (previous != null) {
            throw new IllegalStateException("a history aggregation predecessor is supplied once");
        }
        previous = predecessor;
        this.skipFirstCdc = skipFirstCdc;
        counterBoundary.begin(predecessor, earlierStart);
        if (cursorStart != null) {
            counterBoundary.resume(cursorStart);
        }
        previousCounterStart = counterBoundary.cursorStart();
    }

    /** Adds one in-window sample. Calls may span any number of store pages. */
    public void add(Entry current) {
        Objects.requireNonNull(current, "current");
        Entry last = startupMarkers.isEmpty() ? previous : startupMarkers.getLast();
        if (last != null && compare(last.key(), current.key()) >= 0) {
            throw new IllegalStateException("rate-history entries are not in stable ascending order");
        }
        if (canDefer(current.sample())) {
            startupMarkers.add(current);
            return;
        }
        settleStartup(current);
        if (!full()) addMeasured(current);
    }

    private boolean canDefer(RateSample sample) {
        return previous != null && startupMarkers.size() < MAX_STARTUP_MARKERS
                && verifiedZero(previous.sample()) && startupIdentityOnly(sample, previous.sample().startupEvidence())
                && !previous.sample().observedAt().isBefore(from)
                && !counterBoundary.isGap(previous.sample().observedAt(), sample.observedAt());
    }

    private void settleStartup(Entry next) {
        if (startupMarkers.isEmpty()) return;
        // Identity markers contain no plotted readings. Keep the confirmed interval in bucket order.
        if (next == null || counterBoundary.isGap(previous.sample().observedAt(), next.sample().observedAt())
                || startupBaseline(previous.sample(), next.sample(), from, null) == null) {
            for (Entry marker : startupMarkers) {
                if (full()) break;
                addMeasured(marker);
            }
        }
        startupMarkers.clear();
    }

    private void addMeasured(Entry current) {
        if (previous == null) {
            counterBoundary.advance(null, current.sample());
            addFrame(current, cdcForFrame(null, current.sample(), null));
        } else {
            processPair(previous, current, true);
        }
        previous = current;
        previousCounterStart = counterBoundary.cursorStart();
        skipFirstCdc = false;
    }

    /**
     * Completes the projection. A right-boundary successor contributes only the clipped counter interval;
     * its readings and key are never output or treated as consumed.
     */
    public Projection finish(Entry successor) {
        settleStartup(successor);
        if (!full() && successor != null && previous != null) {
            if (compare(previous.key(), successor.key()) >= 0) {
                throw new IllegalStateException("a history successor does not follow the last sample");
            }
            processPair(previous, successor, false);
        }
        if (!full() && active != null && previous != null) {
            flush(previous.key(), min(to, max(resumeFrom, active.end)));
        }
        return new Projection(emitted, gaps, 2);
    }

    /** True once the retained prefix contains the caller's page plus one proof of a following point. */
    public boolean full() {
        return emitted.size() >= outputCeiling;
    }

    int bufferedStartupSamples() {
        return startupMarkers.size();
    }

    private void processPair(Entry left, Entry right, boolean includeRightFrame) {
        RateSample a = left.sample();
        RateSample b = right.sample();
        Duration elapsed = Duration.between(a.observedAt(), b.observedAt());
        if (elapsed.isNegative()) {
            throw new IllegalStateException("rate-history time moved backwards");
        }

        StartReason boundary = counterBoundary.advance(a, b);
        Instant startup = startupBaseline(a, b, from, boundary);
        if (boundary != null) {
            // A cursor past the verified interval start has already emitted the reset on an earlier slice.
            StartReason reason = boundary == StartReason.COUNTER_RESET && startup != null && resumeFrom.isAfter(startup)
                    ? StartReason.CONTINUATION : boundary;
            startSegment(left.key(), a.observedAt(), b.observedAt(), reason);
        }
        if (boundary == null || startup != null) {
            if (startup == null && (a.countingSince() == null) != (b.countingSince() == null)) {
                // Keep measured bucket bounds on their own side of the unavailable interval.
                flushAtBoundary(left.key());
            } else {
                addCounterInterval(left.key(), a, b, startup);
            }
        }
        if (includeRightFrame && !full()) {
            addFrame(right, cdcForFrame(a, b, boundary));
        }
    }

    private CdcDeliveryTotals cdcForFrame(RateSample left, RateSample right, StartReason boundary) {
        return skipFirstCdc ? CdcDeliveryTotals.ZERO : cdcDelta(left, right, from, boundary);
    }

    private void startSegment(Key left, Instant leftAt, Instant rightAt, StartReason reason) {
        flushAtBoundary(left);
        segment++;
        segmentReason = reason;
        if (reason == StartReason.GAP) {
            Instant gapStart = max(resumeFrom, leftAt);
            Instant gapEnd = min(to, rightAt);
            if (gapStart.isBefore(gapEnd)) {
                gaps.add(new EmittedGap(segment, new Gap(gapStart, gapEnd, GapReason.SAMPLE_GAP)));
            }
        }
    }

    private void flushAtBoundary(Key left) {
        if (active != null) {
            flush(left, min(to, max(resumeFrom, active.end)));
        }
    }

    private void addCounterInterval(Key leftKey, RateSample left, RateSample right, Instant startup) {
        Instant baseline = startup == null ? left.observedAt() : startup;
        Instant intervalStart = max(resumeFrom, max(from, baseline));
        Instant intervalEnd = min(to, right.observedAt());
        if (intervalStart.isBefore(intervalEnd)) {
            Duration elapsed = Duration.between(baseline, right.observedAt());
            CounterInterval records = counter(outboundGrowth(left, right, RECORDS_OUT, startup), elapsed);
            CounterInterval bytes = counter(outboundGrowth(left, right, BYTES_OUT, startup), elapsed);
            boolean measured = records != null || bytes != null;
            boolean bothStartsUnavailable = left.countingSince() == null && right.countingSince() == null;
            if (active != null && (bothStartsUnavailable || startup != null)) {
                boolean measuredBucket = active.hasOutboundRates();
                if (measuredBucket != measured && (measuredBucket || active.start.isBefore(intervalStart))) {
                    flushAtBoundary(leftKey);
                }
            }
            if (measured) {
                addInterval(leftKey, intervalStart, intervalEnd, records, bytes);
            }
        }
    }

    /** Shares reset classification across resolutions without making missing intervals measurable. */
    static final class CounterBoundary {
        private final Duration gapThreshold;
        private Instant lastKnownStart;
        private Supplier<Instant> earlierStart;

        CounterBoundary(Duration sampleInterval) {
            gapThreshold = sampleInterval.multipliedBy(2);
        }

        void begin(Entry predecessor, Supplier<Instant> earlierStart) {
            lastKnownStart = predecessor == null ? null : predecessor.sample().countingSince();
            this.earlierStart = earlierStart;
        }

        void resume(RawCounterStart context) {
            lastKnownStart = context.value();
            earlierStart = null;
        }

        RawCounterStart cursorStart() {
            // A legacy cursor can still have a pending lookback until a known start or boundary arrives.
            return earlierStart == null ? new RawCounterStart(lastKnownStart) : null;
        }

        StartReason advance(RateSample left, RateSample right) {
            Instant start = right.countingSince();
            if (left != null && isGap(left.observedAt(), right.observedAt())) {
                lastKnownStart = start;
                earlierStart = null;
                return StartReason.GAP;
            }
            if (left != null && (decreased(left, right, RECORDS_OUT) || decreased(left, right, BYTES_OUT))) {
                lastKnownStart = start;
                earlierStart = null;
                return StartReason.COUNTER_RESET;
            }
            if (start != null) {
                Instant before = earlierStart == null ? lastKnownStart : earlierStart.get();
                earlierStart = null;
                lastKnownStart = start;
                if (before != null && !before.equals(start)) {
                    return StartReason.COUNTER_RESET;
                }
            }
            return null;
        }

        Instant lastKnownStart() {
            return lastKnownStart;
        }

        boolean isGap(Instant left, Instant right) {
            return Duration.between(left, right).compareTo(gapThreshold) >= 0;
        }
    }

    private static boolean decreased(RateSample left, RateSample right, String name) {
        Long before = left.counters().get(name);
        Long after = right.counters().get(name);
        return before != null && after != null && after < before;
    }

    /** A verified counter origin or a retained zero from the same counter series. */
    static Instant startupBaseline(RateSample left, RateSample right, Instant from, StartReason boundary) {
        if (left == null || boundary == StartReason.GAP || left.countingSince() != null
                || right.countingSince() == null || left.startupEvidence() == null
                || !left.startupEvidence().sameExecution(right.startupEvidence())
                || left.counters().getOrDefault(RECORDS_OUT, 0L) != 0
                || left.counters().getOrDefault(BYTES_OUT, 0L) != 0
                || right.counters().getOrDefault(RECORDS_OUT, -1L) <= 0
                || right.counters().getOrDefault(BYTES_OUT, -1L) < 0) {
            return null;
        }
        Instant origin = right.startupEvidence().zeroAt();
        Instant previousOrigin = left.startupEvidence().zeroAt();
        if (origin == null || origin.isAfter(right.countingSince())
                || right.countingSince().isAfter(right.observedAt())
                || previousOrigin != null && !previousOrigin.equals(origin)) {
            return null;
        }
        Instant baseline = origin;
        if (origin.isBefore(left.observedAt())) {
            // Use the later observation only when it verifies both counters were still zero.
            if (previousOrigin == null || left.counters().getOrDefault(RECORDS_OUT, -1L) != 0
                    || left.counters().getOrDefault(BYTES_OUT, -1L) != 0) return null;
            baseline = left.observedAt();
        }
        return !baseline.isBefore(from) && baseline.isBefore(right.observedAt()) ? baseline : null;
    }

    static Long outboundGrowth(RateSample left, RateSample right, String name, Instant startup) {
        return startup == null ? growth(left, right, name) : right.counters().get(name);
    }

    static boolean verifiedZero(RateSample sample) {
        return sample != null && sample.countingSince() == null && sample.startupEvidence() != null
                && sample.startupEvidence().zeroAt() != null
                && !sample.startupEvidence().zeroAt().isAfter(sample.observedAt())
                && Long.valueOf(0L).equals(sample.counters().get(RECORDS_OUT))
                && Long.valueOf(0L).equals(sample.counters().get(BYTES_OUT));
    }

    static boolean startupIdentityOnly(RateSample sample, RateSample.StartupEvidence evidence) {
        return evidence != null && evidence.sameExecution(sample.startupEvidence())
                && sample.startupEvidence().zeroAt() == null && sample.countingSince() == null
                && sample.counters().size() == 1 && sample.counters().containsKey("recordCount")
                && sample.lag().isEmpty();
    }

    /**
     * How much {@code name} grew from {@code left} to {@code right}, or {@code null} when the pair gives no
     * rate: a total missing on one side, totals counted from different starts, or a total that fell.
     *
     * <p>Before a counting start is available, a verified startup zero can support an interval
     * with an adjacent legacy sample. Missing startup evidence leaves the interval unmeasured.
     */
    static Long growth(RateSample left, RateSample right, String name) {
        Long before = left.counters().get(name);
        Long after = right.counters().get(name);
        if (left.countingSince() == null && right.countingSince() == null
                && (before == null || before == 0) && (after == null || after == 0)
                && (observedStartupZero(left, before, right) || observedStartupZero(right, after, left))) {
            return 0L;
        }
        if (before == null || after == null
                || left.countingSince() == null || !left.countingSince().equals(right.countingSince())
                || after < before) {
            return null;
        }
        return after - before;
    }

    private static boolean observedStartupZero(RateSample sample, Long value, RateSample neighbor) {
        var evidence = sample.startupEvidence();
        return value != null && value == 0 && evidence != null && evidence.zeroAt() != null
                && !evidence.zeroAt().isAfter(sample.observedAt()) && !evidence.zeroAt().isAfter(neighbor.observedAt())
                && (neighbor.startupEvidence() == null || evidence.sameExecution(neighbor.startupEvidence()));
    }

    /**
     * CDC totals describe discrete deliveries. Attribute an intact sample pair to its right
     * observation and never prorate records across a window, a gap, or a reset.
     */
    static CdcDeliveryTotals cdcDelta(RateSample left, RateSample right, Instant from, StartReason boundary) {
        Instant start = right.countingSince();
        Long count = right.counters().get(CdcDeliveryTotals.COUNT_METRIC);
        Long millis = right.counters().get(CdcDeliveryTotals.TOTAL_MILLIS_METRIC);
        if (start == null || start.isAfter(right.observedAt()) || count == null || millis == null) {
            return CdcDeliveryTotals.ZERO;
        }

        if (left == null || !start.equals(left.countingSince())) {
            boolean startsInWindow = !start.isBefore(from) && (left == null || start.isAfter(left.observedAt()));
            return startsInWindow || observedZeroBaseline(left, from, boundary)
                    ? measurableCdcTotals(count, millis) : CdcDeliveryTotals.ZERO;
        }

        if (boundary != null || left.observedAt().isAfter(right.observedAt()) || left.observedAt().isBefore(from)) {
            return CdcDeliveryTotals.ZERO;
        }
        Long beforeCount = left.counters().get(CdcDeliveryTotals.COUNT_METRIC);
        Long beforeMillis = left.counters().get(CdcDeliveryTotals.TOTAL_MILLIS_METRIC);
        if (beforeCount == null || beforeMillis == null) {
            return CdcDeliveryTotals.ZERO;
        }
        return measurableCdcTotals(count - beforeCount, millis - beforeMillis);
    }

    private static boolean observedZeroBaseline(RateSample left, Instant from, StartReason boundary) {
        // The job start can precede the window, but this observation places every first
        // acknowledgement after an in-window baseline.
        return left != null && left.countingSince() == null && !left.observedAt().isBefore(from)
                && boundary != StartReason.GAP
                && Long.valueOf(0L).equals(left.counters().get(CdcDeliveryTotals.COUNT_METRIC));
    }

    private static CdcDeliveryTotals measurableCdcTotals(long count, long millis) {
        return count > 0 && millis >= 0 ? new CdcDeliveryTotals(count, millis) : CdcDeliveryTotals.ZERO;
    }

    static CdcDelivery cdcReading(long count, long totalMillis) {
        return count == 0 ? null : new CdcDelivery(count, BigDecimal.valueOf(totalMillis)
                .divide(BigDecimal.valueOf(count), INTERNAL_SCALE, RoundingMode.HALF_EVEN));
    }

    private static CounterInterval counter(Long growth, Duration elapsed) {
        if (elapsed.isZero() || growth == null) {
            return null;
        }
        long nanos = nanos(elapsed);
        BigDecimal delta = BigDecimal.valueOf(growth);
        BigDecimal rate = delta.multiply(NANOS_PER_SECOND)
                .divide(BigDecimal.valueOf(nanos), INTERNAL_SCALE, RoundingMode.HALF_EVEN);
        return new CounterInterval(delta, nanos, rate);
    }

    private void addInterval(Key leftKey, Instant intervalStart, Instant intervalEnd,
            CounterInterval records, CounterInterval bytes) {
        Instant cursor = intervalStart;
        long fullNanos = nanos(Duration.between(intervalStart, intervalEnd));
        while (cursor.isBefore(intervalEnd) && !full()) {
            Instant bucketStart = bucketStart(cursor);
            Instant bucketEnd = bucketStart.plus(resolution);
            Instant sliceEnd = min(intervalEnd, bucketEnd);
            if (active != null && (active.segment != segment || !active.bucketStart.equals(bucketStart))) {
                flush(leftKey, cursor);
                if (full()) {
                    return;
                }
            }
            if (active == null) {
                active = new Bucket(segment, segmentReason, bucketStart);
            }
            long sliceNanos = nanos(Duration.between(cursor, sliceEnd));
            active.addRates(cursor, sliceEnd, records, bytes, sliceNanos, fullNanos);
            cursor = sliceEnd;
            if (cursor.equals(bucketEnd)) {
                flush(leftKey, cursor);
            }
        }
    }

    private void addFrame(Entry entry, CdcDeliveryTotals cdc) {
        Instant at = entry.sample().observedAt();
        if (at.isBefore(resumeFrom) || at.isBefore(from) || !at.isBefore(to) || full()) {
            return;
        }
        Instant bucketStart = bucketStart(at);
        if (active != null && (active.segment != segment || !active.bucketStart.equals(bucketStart))) {
            Key marker = previous == null ? entry.key() : previous.key();
            flush(marker, at);
            if (full()) {
                return;
            }
        }
        if (active == null) {
            active = new Bucket(segment, segmentReason, bucketStart);
        }
        active.addFrame(at, cdc);
        active.addLag(at, entry.sample().lag(), tables);
    }

    private void flush(Key resumeAfter, Instant resumeAt) {
        if (active == null || !active.hasData()) {
            active = null;
            return;
        }
        if (emitted.size() < outputCeiling) {
            // The right-hand sample may have changed the counter start, but the cursor will replay it.
            emitted.add(new Emitted(active.point(), active.segment, active.reason, resumeAfter, resumeAt,
                    previousCounterStart));
        }
        active = null;
    }

    private Instant bucketStart(Instant value) {
        long seconds = resolution.toSeconds();
        long aligned = Math.floorDiv(value.getEpochSecond(), seconds) * seconds;
        return Instant.ofEpochSecond(aligned);
    }

    static int compare(Key left, Key right) {
        int byTime = left.observedAt().compareTo(right.observedAt());
        return byTime != 0 ? byTime : left.internalKey().compareTo(right.internalKey());
    }

    private static long nanos(Duration duration) {
        return Math.addExact(Math.multiplyExact(duration.getSeconds(), 1_000_000_000L), duration.getNano());
    }

    private static Instant min(Instant left, Instant right) {
        return left.isBefore(right) ? left : right;
    }

    private static Instant max(Instant left, Instant right) {
        return left.isAfter(right) ? left : right;
    }

    private record CounterInterval(BigDecimal delta, long nanos, BigDecimal rate) {
    }

    private static final class CounterBucket {
        private BigDecimal delta = BigDecimal.ZERO;
        private long nanos;
        private BigDecimal maxRate;

        void add(CounterInterval interval, long sliceNanos, long clippedIntervalNanos) {
            BigDecimal clippedDelta = interval.delta()
                    .multiply(BigDecimal.valueOf(clippedIntervalNanos))
                    .divide(BigDecimal.valueOf(interval.nanos()), INTERNAL_SCALE, RoundingMode.HALF_EVEN);
            BigDecimal sliceDelta = clippedDelta
                    .multiply(BigDecimal.valueOf(sliceNanos))
                    .divide(BigDecimal.valueOf(clippedIntervalNanos), INTERNAL_SCALE, RoundingMode.HALF_EVEN);
            delta = delta.add(sliceDelta);
            nanos = Math.addExact(nanos, sliceNanos);
            maxRate = maxRate == null || interval.rate().compareTo(maxRate) > 0 ? interval.rate() : maxRate;
        }

        Rate rate() {
            if (nanos == 0) {
                return null;
            }
            BigDecimal average = delta.multiply(NANOS_PER_SECOND)
                    .divide(BigDecimal.valueOf(nanos), INTERNAL_SCALE, RoundingMode.HALF_EVEN);
            return new Rate(delta, average, maxRate);
        }
    }

    private static final class LagBucket {
        private Instant observedAt;
        private long last;
        private long max = Long.MIN_VALUE;

        void add(Instant at, long value) {
            observedAt = at;
            last = value;
            max = Math.max(max, value);
        }

        Lag finish(String table) {
            return new Lag(table, observedAt, last, max);
        }
    }

    private static final class Bucket {
        private final int segment;
        private final StartReason reason;
        private final Instant bucketStart;
        private final CounterBucket records = new CounterBucket();
        private final CounterBucket bytes = new CounterBucket();
        private final Map<String, LagBucket> lag = new LinkedHashMap<>();
        private Instant start;
        private Instant end;
        private boolean frame;
        private long cdcCount;
        private long cdcMillis;

        Bucket(int segment, StartReason reason, Instant bucketStart) {
            this.segment = segment;
            this.reason = reason;
            this.bucketStart = bucketStart;
        }

        void addRates(Instant from, Instant to, CounterInterval recordsInterval,
                CounterInterval bytesInterval, long sliceNanos, long clippedIntervalNanos) {
            touch(from, to);
            if (recordsInterval != null) {
                records.add(recordsInterval, sliceNanos, clippedIntervalNanos);
            }
            if (bytesInterval != null) {
                bytes.add(bytesInterval, sliceNanos, clippedIntervalNanos);
            }
        }

        void addLag(Instant at, Map<String, Long> readings, List<String> selectedTables) {
            for (String table : selectedTables) {
                Long value = readings.get(table);
                if (value != null) {
                    lag.computeIfAbsent(table, ignored -> new LagBucket()).add(at, value);
                    touch(at, at);
                }
            }
        }

        void addFrame(Instant at, CdcDeliveryTotals cdc) {
            frame = true;
            cdcCount += cdc.count();
            cdcMillis += cdc.totalMillis();
            touch(at, at);
        }

        boolean hasData() {
            return frame || hasOutboundRates() || !lag.isEmpty();
        }

        boolean hasOutboundRates() {
            return records.nanos != 0 || bytes.nanos != 0;
        }

        Point point() {
            List<Lag> readings = lag.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .map(entry -> entry.getValue().finish(entry.getKey()))
                    .toList();
            return new Point(start, end, records.rate(), bytes.rate(), readings, cdcReading(cdcCount, cdcMillis));
        }

        private void touch(Instant from, Instant to) {
            start = start == null || from.isBefore(start) ? from : start;
            end = end == null || to.isAfter(end) ? to : end;
        }
    }
}
