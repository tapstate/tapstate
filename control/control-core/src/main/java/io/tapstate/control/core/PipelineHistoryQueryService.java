package io.tapstate.control.core;

import io.tapstate.control.core.HistoryAggregator.CounterBoundary;
import io.tapstate.control.core.HistoryAggregator.Emitted;
import io.tapstate.control.core.HistoryAggregator.EmittedGap;
import io.tapstate.control.core.HistoryCursorCodec.QueryBinding;
import io.tapstate.control.core.HistoryCursorCodec.RawCounterStart;
import io.tapstate.control.core.HistoryCursorCodec.State;
import io.tapstate.control.core.PipelineMetricsHistory.Consistency;
import io.tapstate.control.core.PipelineMetricsHistory.Gap;
import io.tapstate.control.core.PipelineMetricsHistory.GapReason;
import io.tapstate.control.core.PipelineMetricsHistory.Lag;
import io.tapstate.control.core.PipelineMetricsHistory.Point;
import io.tapstate.control.core.PipelineMetricsHistory.Rate;
import io.tapstate.control.core.PipelineMetricsHistory.Segment;
import io.tapstate.control.core.PipelineMetricsHistory.StartReason;
import io.tapstate.control.core.PipelineMetricsHistory.Status;
import io.tapstate.control.core.PipelineMetricsHistory.Unavailable;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.spi.store.RateHistoryStore;
import io.tapstate.spi.store.RateHistoryStore.Entry;
import io.tapstate.spi.store.RateHistoryStore.Key;
import io.tapstate.spi.store.RateHistoryStore.Page;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/** The bounded, store-backed query service behind {@code pipeline.metrics.history}. */
public final class PipelineHistoryQueryService {

    public static final int DEFAULT_RAW_BATCH_SIZE = RateHistoryStore.MAX_PAGE_SIZE;
    public static final int DEFAULT_RAW_SCAN_BUDGET = 25_000;
    public static final int MAX_SERIES = 22;
    public static final Duration MAX_RANGE = Duration.ofDays(15);

    private static final String PIPELINE_KIND = "pipeline";
    private static final BigDecimal NANOS_PER_SECOND = BigDecimal.valueOf(1_000_000_000L);
    private static final int COUNTER_START_LOOKBACK_INTERVALS = 32;
    private static final int RAW_STARTUP_CONTEXT_LIMIT = 16;

    private final ArtifactQueryService artifacts;
    private final RateHistoryStore history;
    private final Duration sampleInterval;
    private final Clock clock;
    private final HistoryCursorCodec cursors;
    private final int rawBatchSize;
    private final int rawScanBudget;

    public PipelineHistoryQueryService(ArtifactQueryService artifacts, RateHistoryStore history,
            Duration sampleInterval, Clock clock, HistoryCursorCodec cursors) {
        this(artifacts, history, sampleInterval, clock, cursors,
                DEFAULT_RAW_BATCH_SIZE, DEFAULT_RAW_SCAN_BUDGET);
    }

    PipelineHistoryQueryService(ArtifactQueryService artifacts, RateHistoryStore history,
            Duration sampleInterval, Clock clock, HistoryCursorCodec cursors,
            int rawBatchSize, int rawScanBudget) {
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.history = Objects.requireNonNull(history, "history");
        this.sampleInterval = Objects.requireNonNull(sampleInterval, "sampleInterval");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.cursors = Objects.requireNonNull(cursors, "cursors");
        if (sampleInterval.isZero() || sampleInterval.isNegative()) {
            throw new IllegalArgumentException("the history sample interval is positive");
        }
        if (rawBatchSize < 1 || rawBatchSize > RateHistoryStore.MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("the history raw batch is between 1 and "
                    + RateHistoryStore.MAX_PAGE_SIZE);
        }
        if (rawScanBudget < rawBatchSize) {
            throw new IllegalArgumentException("the history scan budget covers at least one raw batch");
        }
        this.rawBatchSize = rawBatchSize;
        this.rawScanBudget = rawScanBudget;
    }

    public PipelineMetricsHistory query(PipelineHistoryQuery query) {
        return execute(query).history();
    }

    /** Cost evidence retained for store-backed contract tests, never serialized on the public face. */
    record QueryCost(int storeReads, int rawDocumentsScanned, int outputPoints, int peakRawEntriesHeld) {
    }

    record QueryRun(PipelineMetricsHistory history, QueryCost cost) {
    }

    QueryRun execute(PipelineHistoryQuery request) {
        Normalized normalized = validate(request);
        requirePipeline(normalized.binding().pipelineId());

        Frozen frozen = freeze(normalized);
        EffectiveHistoryResolution effective = effectiveResolution(normalized.binding());
        if (!frozen.from().isBefore(frozen.to())) {
            PipelineMetricsHistory empty = response(normalized, frozen, effective,
                    Status.NO_RETAINED_SAMPLES, List.of(), List.of(), List.of(), null);
            return new QueryRun(empty, new QueryCost(0, 0, 0, 0));
        }

        Cost cost = new Cost();
        Entry predecessor = boundaryBefore(normalized, frozen, cost);
        QueryRun run = effective.raw()
                ? raw(normalized, frozen, effective, predecessor, cost)
                : aggregate(normalized, frozen, effective, predecessor, cost);
        return run;
    }

    private QueryRun raw(Normalized normalized, Frozen frozen, EffectiveHistoryResolution effective,
            Entry predecessor, Cost cost) {
        QueryBinding binding = normalized.binding();
        Page page = history.readPage(binding.pipelineId(), frozen.from(), frozen.to(), frozen.afterKey(),
                binding.limit());
        cost.page(page, predecessor == null ? 0 : 1);
        requireScanBudget(cost);

        if (page.entries().isEmpty() && frozen.afterKey() == null) {
            PipelineMetricsHistory empty = response(normalized, frozen, effective,
                    Status.NO_RETAINED_SAMPLES, List.of(), List.of(), List.of(), null);
            return measured(empty, cost);
        }

        CounterBoundary counterBoundary = new CounterBoundary(sampleInterval);
        if (frozen.rawCounterStart() != null && predecessor != null) {
            counterBoundary.resume(frozen.rawCounterStart());
        } else {
            counterBoundary.begin(predecessor, earlierCounterStart(frozen, binding.pipelineId(), predecessor, cost));
        }
        Projection projection = rawProjection(page.entries(), predecessor,
                frozen.afterKey() == null ? StartReason.WINDOW_START : StartReason.CONTINUATION,
                frozen.from(), frozen.to(), normalized.tables(), missingCdcBaseline(frozen, predecessor),
                counterBoundary, new StartupHistory(binding.pipelineId(), frozen, cost));
        String next = null;
        if (page.hasMore() && !page.entries().isEmpty()) {
            Entry last = page.entries().getLast();
            next = cursors.issue(binding, frozen.from(), frozen.to(), frozen.cutoff(),
                    last.key(), last.sample().observedAt(), counterBoundary.cursorStart());
        }
        List<Segment> segments = segments(projection.points());
        List<Gap> gaps = relatedGaps(projection.points(), projection.gaps());
        List<Unavailable> unavailable = unavailable(segments, normalized.tables());
        PipelineMetricsHistory response = response(normalized, frozen, effective, Status.OK,
                segments, gaps, unavailable, next);
        return measured(response, cost);
    }

    private QueryRun aggregate(Normalized normalized, Frozen frozen, EffectiveHistoryResolution effective,
            Entry predecessor, Cost cost) {
        QueryBinding binding = normalized.binding();
        HistoryAggregator aggregator = new HistoryAggregator(frozen.from(), frozen.to(), frozen.resumeAt(),
                effective.duration(), sampleInterval, normalized.tables(),
                frozen.afterKey() == null ? StartReason.WINDOW_START : StartReason.CONTINUATION,
                binding.limit() + 1);
        boolean missingBaseline = missingCdcBaseline(frozen, predecessor);
        RawCounterStart cursorStart = missingBaseline ? null : frozen.rawCounterStart();
        aggregator.begin(predecessor, missingBaseline, cursorStart,
                cursorStart == null ? earlierCounterStart(frozen, binding.pipelineId(), predecessor, cost) : null);

        AggregateScan scan = readAggregate(binding.pipelineId(), frozen, predecessor, aggregator, cost);
        if (!scan.foundSamples() && frozen.afterKey() == null) {
            PipelineMetricsHistory empty = response(normalized, frozen, effective,
                    Status.NO_RETAINED_SAMPLES, List.of(), List.of(), List.of(), null);
            return measured(empty, cost);
        }

        Entry successor = aggregator.full() || scan.storeHasMore() ? null : successor(binding.pipelineId(), frozen.to(), cost);
        HistoryAggregator.Projection all = aggregator.finish(successor);
        boolean hasMore = all.points().size() > binding.limit();
        List<Emitted> emitted = hasMore ? all.points().subList(0, binding.limit()) : all.points();
        String next = null;
        if (hasMore && !emitted.isEmpty()) {
            Emitted last = emitted.getLast();
            next = cursors.issue(binding, frozen.from(), frozen.to(), frozen.cutoff(),
                    last.resumeAfter(), last.resumeAt(), last.counterStart());
        }
        List<Segment> segments = segments(emitted);
        List<Gap> gaps = relatedGaps(emitted, all.gaps());
        List<Unavailable> unavailable = unavailable(segments, normalized.tables());
        PipelineMetricsHistory response = response(normalized, frozen, effective, Status.OK,
                segments, gaps, unavailable, next);
        cost.peakRawEntriesHeld = Math.max(cost.peakRawEntriesHeld, all.peakRawEntriesHeld());
        return measured(response, cost);
    }

    private record AggregateScan(boolean foundSamples, boolean storeHasMore) {}

    private AggregateScan readAggregate(String pipeline, Frozen frozen, Entry predecessor,
            HistoryAggregator aggregator, Cost cost) {
        Key after = frozen.afterKey();
        boolean storeHasMore = true;
        boolean foundSamples = false;
        int predecessorSlots = predecessor == null ? 0 : 1;
        while (storeHasMore && !aggregator.full()) {
            Page page = history.readPage(pipeline, frozen.from(), frozen.to(), after, rawBatchSize);
            cost.page(page, predecessorSlots + aggregator.bufferedStartupSamples());
            predecessorSlots = 0;
            requireScanBudget(cost);
            storeHasMore = page.hasMore();
            if (page.entries().isEmpty()) break;
            foundSamples = true;
            for (Entry entry : page.entries()) {
                aggregator.add(entry);
                after = entry.key();
                if (aggregator.full()) break;
            }
        }
        return new AggregateScan(foundSamples, storeHasMore);
    }

    private static boolean missingCdcBaseline(Frozen frozen, Entry predecessor) {
        Key afterKey = frozen.afterKey();
        // An older fallback can support clipped throughput, but a discrete CDC delta
        // from that fallback could include deliveries already attributed to the previous page.
        return afterKey != null && (predecessor == null || !afterKey.equals(predecessor.key()));
    }

    private Supplier<Instant> earlierCounterStart(Frozen frozen, String pipelineId, Entry predecessor, Cost cost) {
        if (frozen.afterKey() == null || predecessor == null || predecessor.sample().countingSince() != null
                || predecessor.sample().observedAt().isBefore(frozen.from())) {
            return null;
        }
        // A continuation only needs this context if a known start arrives before the next gap.
        return () -> counterStartBeforeCursor(frozen, pipelineId, predecessor, cost);
    }

    private Instant counterStartBeforeCursor(Frozen frozen, String pipelineId, Entry cursor, Cost cost) {
        Duration step = sampleInterval.multipliedBy(COUNTER_START_LOOKBACK_INTERVALS);
        int pageSize = Math.min(rawBatchSize, COUNTER_START_LOOKBACK_INTERVALS);
        RateSample next = cursor.sample();
        // Include earlier keys at the cursor timestamp, including in millisecond-precision stores.
        Instant upper = min(frozen.to(), next.observedAt().plusMillis(1));
        // Look backward in bounded time ranges while retaining the store's ascending order within each range.
        while (upper.isAfter(frozen.from())) {
            Instant lower = max(frozen.from(), upper.minus(step));
            CounterBoundary boundary = new CounterBoundary(sampleInterval);
            RateSample first = null;
            RateSample last = null;
            boolean foundContext = false;
            Key after = null;
            Page page;
            scan: do {
                page = history.readPage(pipelineId, lower, upper, after, pageSize);
                cost.lookbackPage(page);
                requireScanBudget(cost);
                for (Entry entry : page.entries()) {
                    if (HistoryAggregator.compare(entry.key(), cursor.key()) >= 0) break scan;
                    RateSample sample = entry.sample();
                    if (first == null) first = sample;
                    StartReason reason = boundary.advance(last, sample);
                    foundContext |= reason != null || sample.countingSince() != null;
                    last = sample;
                }
                after = page.lastKey().orElse(null);
            } while (page.hasMore());
            if (last != null) {
                if (boundary.advance(last, next) != null) return null;
                if (foundContext) return boundary.lastKnownStart();
                next = first;
            } else if (boundary.isGap(lower, next.observedAt())) {
                return null;
            }
            upper = lower;
        }
        cost.storeReads++;
        Optional<Entry> beforeWindow = history.predecessor(pipelineId, frozen.from());
        beforeWindow.ifPresent(ignored -> cost.rawDocumentsScanned++);
        requireScanBudget(cost);
        RateSample before = retained(beforeWindow, frozen).map(Entry::sample).orElse(null);
        if (before == null) return null;
        CounterBoundary boundary = new CounterBoundary(sampleInterval);
        boundary.advance(null, before);
        boundary.advance(before, next);
        return boundary.lastKnownStart();
    }

    private Entry boundaryBefore(Normalized normalized, Frozen frozen, Cost cost) {
        QueryBinding binding = normalized.binding();
        if (frozen.afterKey() != null) {
            cost.storeReads++;
            Optional<Entry> exact = history.read(binding.pipelineId(), frozen.afterKey());
            if (exact.isPresent()) {
                cost.rawDocumentsScanned++;
                cost.peakRawEntriesHeld = 1;
                requireScanBudget(cost);
                return exact.orElseThrow();
            }
            cost.storeReads++;
            Optional<Entry> read = history.predecessor(binding.pipelineId(), frozen.resumeAt());
            read.ifPresent(ignored -> cost.rawDocumentsScanned++);
            Optional<Entry> fallback = retained(read, frozen);
            cost.peakRawEntriesHeld = read.isPresent() ? 1 : 0;
            requireScanBudget(cost);
            return fallback.orElse(null);
        }
        cost.storeReads++;
        Optional<Entry> read = history.predecessor(binding.pipelineId(), frozen.from());
        read.ifPresent(ignored -> cost.rawDocumentsScanned++);
        Optional<Entry> predecessor = retained(read, frozen);
        cost.peakRawEntriesHeld = read.isPresent() ? 1 : 0;
        requireScanBudget(cost);
        return predecessor.orElse(null);
    }

    private static Optional<Entry> retained(Optional<Entry> boundary, Frozen frozen) {
        return boundary.filter(entry -> !entry.sample().observedAt().isBefore(frozen.cutoff()));
    }

    private Normalized validate(PipelineHistoryQuery query) {
        Objects.requireNonNull(query, "query");
        if (query.pipelineId().isBlank()) {
            throw malformed("pipelineId is required");
        }
        if (!query.from().isBefore(query.to())) {
            throw malformed("from must be before to");
        }
        Duration span = Duration.between(query.from(), query.to());
        if (span.compareTo(MAX_RANGE) > 0) {
            throw malformed("the history range is at most 15 days");
        }
        if (query.limit() < 1 || query.limit() > PipelineHistoryQuery.MAX_LIMIT) {
            throw malformed("limit is between 1 and " + PipelineHistoryQuery.MAX_LIMIT);
        }
        TreeSet<String> tables = new TreeSet<>();
        for (String table : query.tables()) {
            if (table == null || table.isBlank()) {
                throw malformed("table selectors are not blank");
            }
            tables.add(table);
        }
        if (2 + tables.size() > MAX_SERIES) {
            throw budget("SERIES", MAX_SERIES);
        }
        List<String> selected = List.copyOf(tables);
        QueryBinding binding = new QueryBinding(query.pipelineId(), query.from(), query.to(),
                query.resolution(), query.limit(), selected);
        return new Normalized(binding, selected, query.cursor());
    }

    private Frozen freeze(Normalized normalized) {
        if (normalized.cursor() != null) {
            State state = cursors.read(normalized.cursor(), normalized.binding());
            return new Frozen(state.effectiveFrom(), state.effectiveTo(), state.retentionCutoff(),
                    state.afterKey(), state.resumeAt(), state.rawCounterStart());
        }
        Instant now = clock.instant();
        Instant cutoff = now.minus(history.retention());
        Instant effectiveTo = min(normalized.binding().to(), now);
        Instant effectiveFrom = max(normalized.binding().from(), cutoff);
        if (effectiveFrom.isAfter(effectiveTo)) {
            effectiveFrom = effectiveTo;
        }
        return new Frozen(effectiveFrom, effectiveTo, cutoff, null, effectiveFrom, null);
    }

    private void requirePipeline(String pipelineId) {
        boolean exists = artifacts.get(pipelineId)
                .map(artifact -> PIPELINE_KIND.equals(artifact.kind()))
                .orElse(false);
        if (!exists) {
            throw new TapstateException(LifecycleError.UNKNOWN_PIPELINE, Map.of("pipeline", pipelineId), null);
        }
    }

    private static EffectiveHistoryResolution effectiveResolution(QueryBinding binding) {
        return switch (binding.resolution()) {
            case RAW -> EffectiveHistoryResolution.PT1M;
            case PT5M -> EffectiveHistoryResolution.PT5M;
            case PT30M -> EffectiveHistoryResolution.PT30M;
            case PT1H -> EffectiveHistoryResolution.PT1H;
            case PT3H -> EffectiveHistoryResolution.PT3H;
            case PT6H -> EffectiveHistoryResolution.PT6H;
            case AUTO -> auto(Duration.between(binding.from(), binding.to()));
        };
    }

    private static EffectiveHistoryResolution auto(Duration span) {
        if (span.compareTo(Duration.ofHours(1)) <= 0) {
            return EffectiveHistoryResolution.PT1M;
        }
        if (span.compareTo(Duration.ofHours(6)) <= 0) {
            return EffectiveHistoryResolution.PT5M;
        }
        if (span.compareTo(Duration.ofDays(1)) <= 0) {
            return EffectiveHistoryResolution.PT30M;
        }
        if (span.compareTo(Duration.ofDays(3)) <= 0) {
            return EffectiveHistoryResolution.PT1H;
        }
        if (span.compareTo(Duration.ofDays(7)) <= 0) {
            return EffectiveHistoryResolution.PT3H;
        }
        return EffectiveHistoryResolution.PT6H;
    }

    private static Projection rawProjection(List<Entry> entries, Entry predecessor, StartReason initialReason,
            Instant from, Instant to, List<String> tables, boolean skipFirstCdc, CounterBoundary counterBoundary,
            StartupHistory startupHistory) {
        List<Emitted> points = new ArrayList<>();
        List<EmittedGap> gaps = new ArrayList<>();
        int segment = 0;
        StartReason reason = initialReason;
        // Resolve required history context before spending the remaining scan budget on startup recovery.
        for (RawFrame frame : rawFrames(entries, predecessor, counterBoundary)) {
            if (frame.boundary() != null) {
                segment++;
                reason = frame.boundary();
            }
            if (frame.boundary() == StartReason.GAP) addRawGap(frame, segment, from, to, gaps);
            Point point = startupHistory.point(frame, tables, skipFirstCdc);
            points.add(new Emitted(point, segment, reason, frame.current().key(), frame.current().sample().observedAt()));
            skipFirstCdc = false;
        }
        return new Projection(points, gaps);
    }

    private record RawFrame(Entry previous, Entry current, Instant priorStart, StartReason boundary) {
        RateSample left() { return previous == null ? null : previous.sample(); }
        RateSample right() { return current.sample(); }
    }

    private record StartupProof(Key positiveKey, RateSample zero) {}

    private static List<RawFrame> rawFrames(List<Entry> entries, Entry predecessor, CounterBoundary boundary) {
        var frames = new ArrayList<RawFrame>(entries.size());
        Entry previous = predecessor;
        for (Entry entry : entries) {
            var priorStart = boundary.lastKnownStart();
            var change = boundary.advance(previous == null ? null : previous.sample(), entry.sample());
            frames.add(new RawFrame(previous, entry, priorStart, change));
            previous = entry;
        }
        return frames;
    }

    private static void addRawGap(RawFrame frame, int segment, Instant from, Instant to, List<EmittedGap> gaps) {
        RateSample previous = Objects.requireNonNull(frame.left(), "a history gap requires a preceding sample");
        Instant start = max(from, previous.observedAt());
        Instant end = min(to, frame.right().observedAt());
        if (start.isBefore(end)) gaps.add(new EmittedGap(segment, new Gap(start, end, GapReason.SAMPLE_GAP)));
    }

    private Entry successor(String pipeline, Instant to, Cost cost) {
        cost.storeReads++;
        var found = history.successor(pipeline, to);
        if (found.isEmpty()) return null;
        cost.rawDocumentsScanned++;
        cost.peakRawEntriesHeld = Math.max(cost.peakRawEntriesHeld, 2);
        requireScanBudget(cost);
        return found.orElseThrow();
    }

    /** RAW pages can recover a short startup interval without scanning the rest of the history. */
    private final class StartupHistory {
        private final String pipeline;
        private final Instant from;
        private final Instant to;
        private final Cost cost;
        private final Duration maxElapsed = sampleInterval.multipliedBy(2);
        private int allowance = RAW_STARTUP_CONTEXT_LIMIT;
        private StartupProof proof;

        private StartupHistory(String pipeline, Frozen frozen, Cost cost) {
            this.pipeline = pipeline;
            this.from = frozen.from();
            this.to = frozen.to();
            this.cost = cost;
        }

        Point point(RawFrame frame, List<String> tables, boolean skipCdc) {
            RateSample left = frame.left();
            RateSample right = frame.right();
            var startup = HistoryAggregator.startupBaseline(left, right, from, frame.boundary());
            if (startup == null && !skipCdc && canFindZero(frame)) {
                RateSample zero = zeroFor(frame);
                if (zero != null) {
                    left = zero;
                    startup = zero.observedAt();
                }
            }
            // A recovered startup interval already covers the time from zero to this marker.
            if (hasPositiveAfter(frame)) left = null;
            return rawPoint(left, right, frame.boundary(), from, tables, skipCdc, startup);
        }

        private boolean canFindZero(RawFrame frame) {
            var right = frame.right();
            return frame.previous() != null && frame.boundary() != StartReason.GAP
                    && HistoryAggregator.startupIdentityOnly(frame.left(), right.startupEvidence())
                    && right.countingSince() != null && !right.countingSince().equals(frame.priorStart())
                    && right.startupEvidence().zeroAt() != null;
        }

        private boolean hasPositiveAfter(RawFrame frame) {
            RateSample anchor = frame.left();
            if (anchor == null || !HistoryAggregator.verifiedZero(anchor)
                    || !HistoryAggregator.startupIdentityOnly(frame.right(), anchor.startupEvidence())) return false;
            Instant end = min(to, anchor.observedAt().plus(maxElapsed));
            if (anchor.observedAt().isBefore(from) || !frame.right().observedAt().isBefore(end)) return false;
            Key after = frame.current().key();
            while (true) {
                Page page = readContext(frame.right().observedAt(), end, after);
                if (page == null) return false;
                for (Entry entry : page.entries()) {
                    if (!HistoryAggregator.startupIdentityOnly(entry.sample(), anchor.startupEvidence())) {
                        return rememberPositive(entry, anchor);
                    }
                }
                if (!page.hasMore()) return false;
                after = page.lastKey().orElseThrow();
            }
        }

        private boolean rememberPositive(Entry positive, RateSample zero) {
            if (HistoryAggregator.startupBaseline(zero, positive.sample(), from, null) == null) return false;
            proof = new StartupProof(positive.key(), zero);
            return true;
        }

        private RateSample zeroFor(RawFrame frame) {
            if (proof != null && proof.positiveKey().equals(frame.current().key())) return proof.zero();
            return findZero(frame.previous(), frame.right(), frame.boundary());
        }

        private RateSample findZero(Entry incomplete, RateSample positive, StartReason boundary) {
            Instant cutoff = positive.observedAt().minus(maxElapsed);
            Instant lower = max(max(from, positive.startupEvidence().zeroAt()), cutoff.plusNanos(1));
            Instant end = incomplete.sample().observedAt().plusMillis(1);
            if (!lower.isBefore(end)) return null;
            RateSample zero = null;
            Key after = null;
            while (true) {
                Page page = readContext(lower, end, after);
                if (page == null) return null;
                for (Entry entry : page.entries()) {
                    if (HistoryAggregator.compare(entry.key(), incomplete.key()) >= 0) return zero;
                    if (!HistoryAggregator.startupIdentityOnly(entry.sample(), positive.startupEvidence())) {
                        zero = matchingZero(entry.sample(), positive, boundary);
                    }
                }
                if (!page.hasMore()) return zero;
                after = page.lastKey().orElseThrow();
            }
        }

        private RateSample matchingZero(RateSample candidate, RateSample positive, StartReason boundary) {
            return HistoryAggregator.verifiedZero(candidate)
                    && HistoryAggregator.startupBaseline(candidate, positive, from, boundary) != null ? candidate : null;
        }

        private Page readContext(Instant lower, Instant end, Key after) {
            int remaining = Math.min(allowance, rawScanBudget - cost.rawDocumentsScanned);
            if (remaining < 2) return null;
            Page page = history.readPage(pipeline, lower, end, after, Math.min(rawBatchSize, remaining - 1));
            cost.lookbackPage(page);
            allowance -= Math.max(1, page.entries().size() + (page.hasMore() ? 1 : 0));
            return page;
        }
    }

    private static Point rawPoint(RateSample left, RateSample right, StartReason boundary,
            Instant from, List<String> tables, boolean skipCdc, Instant startup) {
        var cdc = skipCdc ? CdcDeliveryTotals.ZERO : HistoryAggregator.cdcDelta(left, right, from, boundary);
        var cdcReading = HistoryAggregator.cdcReading(cdc.count(), cdc.totalMillis());
        Instant end = right.observedAt();
        List<Lag> lag = lag(right, tables);
        if (left == null || (boundary != null && startup == null)) {
            return new Point(end, end, null, null, lag, cdcReading);
        }

        Instant baseline = startup == null ? left.observedAt() : startup;
        Duration elapsed = Duration.between(baseline, end);
        Rate records = rawRate(HistoryAggregator.outboundGrowth(left, right, HistoryAggregator.RECORDS_OUT, startup), elapsed);
        Rate bytes = rawRate(HistoryAggregator.outboundGrowth(left, right, HistoryAggregator.BYTES_OUT, startup), elapsed);
        Instant start = records == null && bytes == null ? end : baseline;
        return new Point(start, end, records, bytes, lag, cdcReading);
    }

    private static Rate rawRate(Long growth, Duration elapsed) {
        if (elapsed.isZero() || elapsed.isNegative() || growth == null) {
            return null;
        }
        BigDecimal delta = BigDecimal.valueOf(growth);
        long nanos = Math.addExact(Math.multiplyExact(elapsed.getSeconds(), 1_000_000_000L), elapsed.getNano());
        BigDecimal rate = delta.multiply(NANOS_PER_SECOND)
                .divide(BigDecimal.valueOf(nanos), 9, RoundingMode.HALF_EVEN);
        return new Rate(delta, rate, rate);
    }

    private static List<Lag> lag(RateSample sample, List<String> tables) {
        List<Lag> out = new ArrayList<>();
        for (String table : tables) {
            Long value = sample.lag().get(table);
            if (value != null) {
                out.add(new Lag(table, sample.observedAt(), value, value));
            }
        }
        return List.copyOf(out);
    }

    private static List<Segment> segments(List<Emitted> emitted) {
        List<Segment> out = new ArrayList<>();
        int offset = 0;
        while (offset < emitted.size()) {
            int segment = emitted.get(offset).segment();
            int end = offset + 1;
            while (end < emitted.size() && emitted.get(end).segment() == segment) {
                end++;
            }
            List<Point> points = emitted.subList(offset, end).stream().map(Emitted::point).toList();
            out.add(new Segment(points.getFirst().intervalStart(), points.getLast().intervalEnd(),
                    emitted.get(offset).startReason(), points));
            offset = end;
        }
        return List.copyOf(out);
    }

    private static List<Gap> relatedGaps(List<Emitted> points, List<EmittedGap> gaps) {
        Set<Integer> segments = new LinkedHashSet<>();
        points.forEach(point -> segments.add(point.segment()));
        return gaps.stream().filter(gap -> segments.contains(gap.segment())).map(EmittedGap::gap).toList();
    }

    private static List<Unavailable> unavailable(List<Segment> segments, List<String> tables) {
        List<Point> points = segments.stream().flatMap(segment -> segment.points().stream()).toList();
        if (points.isEmpty()) {
            return List.of();
        }
        List<Unavailable> unavailable = new ArrayList<>();
        if (points.stream().noneMatch(point -> point.recordsOut() != null)) {
            unavailable.add(new Unavailable(HistoryAggregator.RECORDS_OUT, null));
        }
        if (points.stream().noneMatch(point -> point.bytesOut() != null)) {
            unavailable.add(new Unavailable(HistoryAggregator.BYTES_OUT, null));
        }
        for (String table : tables) {
            boolean present = points.stream().flatMap(point -> point.lag().stream())
                    .anyMatch(lag -> table.equals(lag.table()));
            if (!present) {
                unavailable.add(new Unavailable("lag", table));
            }
        }
        return List.copyOf(unavailable);
    }

    private PipelineMetricsHistory response(Normalized normalized, Frozen frozen,
            EffectiveHistoryResolution resolution, Status status, List<Segment> segments,
            List<Gap> gaps, List<Unavailable> unavailable, String nextCursor) {
        QueryBinding binding = normalized.binding();
        return new PipelineMetricsHistory(binding.pipelineId(), binding.from(), binding.to(),
                frozen.from(), frozen.to(), frozen.cutoff(), resolution, status, Consistency.EVENTUAL,
                segments, gaps, unavailable, nextCursor);
    }

    private static QueryRun measured(PipelineMetricsHistory history, Cost cost) {
        int outputPoints = history.segments().stream().mapToInt(segment -> segment.points().size()).sum();
        return new QueryRun(history, new QueryCost(cost.storeReads, cost.rawDocumentsScanned,
                outputPoints, cost.peakRawEntriesHeld));
    }

    private void requireScanBudget(Cost cost) {
        if (cost.rawDocumentsScanned > rawScanBudget) {
            throw budget("RAW_SCAN", rawScanBudget);
        }
    }

    private static TapstateException malformed(String reason) {
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", reason), null);
    }

    private static TapstateException budget(String name, int limit) {
        return new TapstateException(MonitorError.QUERY_BUDGET_EXCEEDED,
                Map.of("operation", "pipeline.metrics.history", "budget", name, "limit", limit), null);
    }

    private static Instant min(Instant left, Instant right) {
        return left.isBefore(right) ? left : right;
    }

    private static Instant max(Instant left, Instant right) {
        return left.isAfter(right) ? left : right;
    }

    private record Normalized(QueryBinding binding, List<String> tables, String cursor) {
    }

    private record Frozen(Instant from, Instant to, Instant cutoff, Key afterKey, Instant resumeAt,
            RawCounterStart rawCounterStart) {
    }

    private record Projection(List<Emitted> points, List<EmittedGap> gaps) {
    }

    private static final class Cost {
        private int storeReads;
        private int rawDocumentsScanned;
        private int peakRawEntriesHeld;
        private int pageEntries;

        void page(Page page, int boundaryHeld) {
            pageEntries = page.entries().size();
            countPage(page, boundaryHeld);
        }

        void lookbackPage(Page page) {
            // The active predecessor, the cursor sample and the range edges may still be held.
            countPage(page, pageEntries + 5);
        }

        private void countPage(Page page, int boundaryHeld) {
            storeReads++;
            rawDocumentsScanned += page.entries().size() + (page.hasMore() ? 1 : 0);
            peakRawEntriesHeld = Math.max(peakRawEntriesHeld, page.entries().size() + boundaryHeld);
        }
    }
}
