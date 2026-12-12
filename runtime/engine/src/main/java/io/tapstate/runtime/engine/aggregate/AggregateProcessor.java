package io.tapstate.runtime.engine.aggregate;

import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.metrics.Metrics;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.ReservedField;
import io.tapstate.core.dsl.AggregateRow;
import io.tapstate.core.dsl.aggregate.AggregateDefinition;
import io.tapstate.core.dsl.aggregate.AggregateError;
import io.tapstate.core.dsl.aggregate.AggregateGroupKey;
import io.tapstate.core.dsl.aggregate.AggregateStepSpec;
import io.tapstate.core.dsl.aggregate.Contribution;
import io.tapstate.core.dsl.aggregate.OrderedBytes;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.engine.OperatorMapCoordinates.AggregateStore;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.ReplayFloorFactory;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.runtime.engine.aggregate.GroupChange.FieldInput;
import io.tapstate.runtime.engine.aggregate.GroupStage.GroupOutcome;
import io.tapstate.runtime.engine.aggregate.MembershipStage.RowEvent;
import io.tapstate.spi.store.OrderedStateStore;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;

/**
 * One aggregate step as one vertex: the rows of its input in, one row per changed group out.
 *
 * <p><b>Store, then send.</b> Everything taken from the inbox in one go is applied to the membership
 * side and then to the group side, each committing before it answers, and only then is anything
 * emitted. A stop anywhere before the last emit leaves the events untaken as far as the source is
 * concerned; they arrive again with the orders they had, the stages recognise them, and the groups
 * they touched are sent again. Nothing is sent that is not stored.
 *
 * <p><b>One processor for the whole cluster.</b> Both sides run here, one after the other, so a row's
 * leaving one group and arriving in another are applied by the same thread in the order the
 * membership side tells them. The stores block, so the processor is not cooperative.
 *
 * <p>An input row is told apart by the step's key and ordered by the position it carries on the chain
 * it came through. A row without an order cannot be placed against what is stored and is refused as a
 * defect of whatever wired the step, never guessed at.
 *
 * <p>A group that cannot be given exactly is never sent as if it could: it goes out with the values it
 * last had and a marker saying so, and every other group carries on.
 */
public final class AggregateProcessor extends AbstractProcessor implements Staged {

    /**
     * How often stored rows are swept for what a second delivery can no longer need.
     *
     * @param rows        rows looked at in one page
     * @param pageMillis  the least time between two pages, which bounds what the sweep adds to the load
     * @param passMillis  the least time between the end of one pass over the rows and the start of the next
     */
    public record Sweep(int rows, long pageMillis, long passMillis) implements java.io.Serializable {

        /** The most entries a state store hands over in one page; a larger page is refused by the store. */
        public static final int MOST_ROWS = 256;

        /**
         * About four thousand rows a second in the largest pages a store gives, and a pass a minute after
         * the last. A pass also counts what the step holds, and at two hundred rows a second a state of a
         * few million entries was never counted once: a pass took hours and starts over whenever the
         * step does.
         */
        public static final Sweep DEFAULT = new Sweep(MOST_ROWS, 64, 60_000);

        public Sweep {
            if (rows < 1 || rows > MOST_ROWS || pageMillis < 0 || passMillis < 0) {
                throw new IllegalArgumentException(
                        "a sweep reads 1 to " + MOST_ROWS + " rows in a page and waits no negative time");
            }
        }
    }

    /** No group entry has this key: an entry's key is its group's bytes and then a kind, never zero. */
    private static final byte[] DEFINITION_KEY = {0x00};

    private final String step;
    private final AggregateStepSpec spec;
    private final AggregateDefinition definition;
    private final AggregateStores stores;
    private final LevelBounds bounds;
    private final ReplayFloorFactory replayFloor;
    private final Sweep sweep;
    /** The pipeline the step belongs to, under which it can be asked to check or repair; null when it cannot. */
    private final String pipeline;
    private AggregateRequests.Inbox requests;
    private com.hazelcast.core.HazelcastInstance member;
    private final List<String> groupNames;

    private ReplayFloor floor = ReplayFloor.NONE;
    /** Where the sweep's next page starts; null at the start of a pass. */
    private byte[] sweptThrough;
    /** Where the count of the group side continues; meaningful while {@link #countingGroups}. */
    private byte[] countedThrough;
    /** Whether the pass has finished the stored rows and is counting the group side. */
    private boolean countingGroups;
    /** What the pass under way has counted so far: rows, waiting records, entries, groups, failed, largest. */
    private final long[] counting = new long[6];
    private long nextSweepAt;
    private long inputs;
    private final long[] stateWrites = new long[1];
    private long forgottenRows;
    private long forgottenLeavings;

    private MembershipStage membership;
    private GroupStage groups;
    private StageTimer timer = StageTimer.none(Stage.TRANSFORM);

    /** What the events taken from the inbox came to and has not been emitted yet. */
    private final Deque<Object> pending = new ArrayDeque<>();
    private int taken;

    private long withheldGroups;
    private long conflicts;
    private long dropped;

    /**
     * @param definition what the step is defined as now; state built by another definition refuses the run
     */
    public AggregateProcessor(String step, AggregateStepSpec spec, AggregateDefinition definition,
            AggregateStores stores, LevelBounds bounds) {
        this(step, spec, definition, stores, bounds, ReplayFloorFactory.NONE, Sweep.DEFAULT);
    }

    /**
     * @param definition  what the step is defined as now; state built by another definition refuses the run
     * @param replayFloor where a restart would resume each chain; what lies below it is never delivered
     *                    again, which is what lets the step forget the rows and leavings kept for it
     */
    public AggregateProcessor(String step, AggregateStepSpec spec, AggregateDefinition definition,
            AggregateStores stores, LevelBounds bounds, ReplayFloorFactory replayFloor, Sweep sweep) {
        this(null, step, spec, definition, stores, bounds, replayFloor, sweep);
    }

    /**
     * @param pipeline the pipeline the step belongs to; with one, the step answers checks and repairs
     *                 addressed to it on the member it runs on
     */
    public AggregateProcessor(String pipeline, String step, AggregateStepSpec spec, AggregateDefinition definition,
            AggregateStores stores, LevelBounds bounds, ReplayFloorFactory replayFloor, Sweep sweep) {
        this.pipeline = pipeline;
        this.replayFloor = Objects.requireNonNull(replayFloor, "replayFloor");
        this.sweep = Objects.requireNonNull(sweep, "sweep");
        this.step = Objects.requireNonNull(step, "step");
        this.spec = Objects.requireNonNull(spec, "spec");
        this.definition = Objects.requireNonNull(definition, "definition");
        this.stores = Objects.requireNonNull(stores, "stores");
        this.bounds = bounds;
        this.groupNames = spec.groupNames();
    }

    @Override
    public Stage stage() {
        return Stage.TRANSFORM;
    }

    @Override
    public boolean isCooperative() {
        return false;
    }

    @Override
    protected void init(Processor.Context context) {
        this.timer = StageTimer.of(stage(), context);
        OrderedStateStore byGroup = counted(stores.open(context.hazelcastInstance(), step, AggregateStore.GROUPS));
        admit(byGroup);
        this.membership = new MembershipStage(
                counted(stores.open(context.hazelcastInstance(), step, AggregateStore.MEMBERS)));
        this.groups = new GroupStage(spec, byGroup);
        this.floor = replayFloor.resolve(context.hazelcastInstance());
        if (pipeline != null) {
            this.member = context.hazelcastInstance();
            this.requests = AggregateRequests.register(member, pipeline, step);
        }
        this.nextSweepAt = System.currentTimeMillis() + sweep.pageMillis();
        if (spec.global() && !groups.holds(List.of())) {
            // The total exists before any row does. Nothing would send it otherwise: an empty input
            // changes no group, and the target would hold no row where SQL answers with a count of zero.
            Map<String, Object> row = keyed(List.of());
            row.putAll(groups.emptyValues());
            pending.add(Envelope.insert(System.currentTimeMillis(), step, row, null));
        }
    }

    /** {@code store}, with every commit to it counted. */
    private OrderedStateStore counted(OrderedStateStore store) {
        return new OrderedStateStore() {
            @Override
            public List<byte[]> loadAll(List<byte[]> keys) {
                return store.loadAll(keys);
            }

            @Override
            public void commit(List<Entry> saves, List<byte[]> deletes) {
                store.commit(saves, deletes);
                stateWrites[0]++;
            }

            @Override
            public Limit commitLimit() {
                return store.commitLimit();
            }

            @Override
            public Optional<Entry> first(byte[] from, byte[] to, End end) {
                return store.first(from, to, end);
            }

            @Override
            public List<Entry> scan(byte[] from, byte[] to, byte[] after, int limit) {
                return store.scan(from, to, after, limit);
            }
        };
    }

    private void report(String kind, long value) {
        Metrics.metric(AggregateMetricNames.nameOf(kind, step)).set(value);
    }

    /** How many entries of one group a check or a repair holds in memory; a larger group is inconclusive. */
    static final int AUDIT_ENTRIES = 50_000;

    public static io.tapstate.runtime.engine.VertexBufferBound bufferBound() {
        // Repair holds one capped group's audit at a time, one capped findings/result page, and
        // a batch's before/after membership changes plus their group outcomes and queued rows.
        return new io.tapstate.runtime.engine.VertexBufferBound(4L * AUDIT_ENTRIES + 4L * AggregateRequests.MAX_GROUPS + 2, 16, true);
    }

    /**
     * Answers one waiting check or repair. It runs where events are applied and between two drains, so
     * the groups it reads are not being written, and what a repair sends on is queued behind everything
     * already owed downstream.
     */
    private void answerOneRequest() {
        AggregateRequests.Waiting waiting = requests == null ? null : requests.poll();
        if (waiting == null) {
            return;
        }
        try {
            AggregateRequests.Request request = waiting.request();
            List<List<Object>> asked;
            byte[] next = null;
            if (request.group() != null) {
                try {
                    // The reading the step holds is the group meant; with none held the most literal one
                    // is answered for, and comes back as absent.
                    List<List<Object>> readings = AggregateGroupKey.readings(spec, request.group());
                    asked = List.of(readings.stream().filter(groups::holds).findFirst().orElse(readings.getFirst()));
                } catch (TapstateException notAGroup) {
                    Map<String, String> args = new LinkedHashMap<>();
                    notAGroup.args().forEach((name, value) -> args.put(name, String.valueOf(value)));
                    waiting.answer().complete(AggregateRequests.Report.refused(notAGroup.code().code(), args));
                    return;
                }
            } else {
                GroupStage.Groups page = groups.groups(request.after(), request.groups());
                asked = page.groups();
                next = page.next();
            }
            List<AggregateRequests.Finding> findings = new ArrayList<>();
            long ts = System.currentTimeMillis();
            for (List<Object> group : asked) {
                GroupStage.Audit audit = request.action() == AggregateRequests.Action.REPAIR
                        ? groups.repair(group, AUDIT_ENTRIES)
                        : groups.check(group, AUDIT_ENTRIES);
                GroupOutcome outcome = audit.outcome();
                if (outcome != null) {
                    // Sent on with no source position: it is the group as stored, not the effect of an event.
                    if (outcome.failure() != null && outcome.members() > 0) {
                        withheldGroups++;
                        pending.add(held(outcome, ts));
                    } else {
                        pending.add(row(outcome, ts));
                    }
                }
                if (audit.verdict() != GroupStage.Verdict.CLEAN || audit.failure() != null) {
                    findings.add(new AggregateRequests.Finding(AggregateGroupKey.shown(spec, group), audit.verdict().name().toLowerCase(java.util.Locale.ROOT),
                            audit.fields(), audit.failure() == null ? null : AggregateError.of(audit.failure()).code(),
                            audit.failedField()));
                }
            }
            waiting.answer().complete(new AggregateRequests.Report(asked.size(), findings, next, conflicts, withheldGroups));
        } catch (RuntimeException failed) {
            waiting.answer().completeExceptionally(failed);
            throw failed;
        }
    }

    @Override
    public void close() {
        if (requests != null) {
            AggregateRequests.unregister(member, pipeline, step, requests);
        }
    }

    /**
     * Looks at one page of the step's state when it is time to. It runs between drains on the thread that
     * applies events, so it never meets a row half applied, and a page is small enough not to hold a
     * drain back.
     *
     * <p>A pass goes over the stored rows, forgetting what no delivery can reach any more, and then over
     * the group side, and counts as it goes. The sizes it reports are those of the pass that last
     * finished: a number assembled from half of one pass and half of the one before would be the size of
     * no state the step ever had. With no floor to read nothing is forgotten, and the pass still counts.
     */
    private void sweepWhenDue() {
        if (System.currentTimeMillis() < nextSweepAt) {
            return;
        }
        boolean finished;
        if (!countingGroups) {
            MembershipStage.Reclaimed page = membership.reclaim(floor, groups, sweptThrough, sweep.rows());
            forgottenRows += page.rows();
            forgottenLeavings += page.leavings();
            counting[0] += page.members();
            counting[1] += page.waiting();
            counting[2] += page.kept();
            sweptThrough = page.next();
            countingGroups = sweptThrough == null;
            countedThrough = null;
            finished = false;
        } else {
            GroupStage.Counted page = groups.count(countedThrough, sweep.rows());
            counting[2] += page.entries();
            counting[3] += page.groups();
            counting[4] += page.failed();
            counting[5] = Math.max(counting[5], page.largest());
            countedThrough = page.next();
            finished = countedThrough == null;
        }
        if (finished) {
            report(AggregateMetricNames.ROWS, counting[0]);
            report(AggregateMetricNames.WAITING, counting[1]);
            report(AggregateMetricNames.STATE_ENTRIES, counting[2]);
            report(AggregateMetricNames.GROUPS, counting[3]);
            report(AggregateMetricNames.FAILED_GROUPS, counting[4]);
            report(AggregateMetricNames.LARGEST_GROUP, counting[5]);
            java.util.Arrays.fill(counting, 0);
            countingGroups = false;
        }
        nextSweepAt = System.currentTimeMillis() + (finished ? sweep.passMillis() : sweep.pageMillis());
    }

    /**
     * Refuses state built by another definition, and marks empty state as built by this one. The mark is
     * written before the first row is, under the same claim, so state never exists without it.
     */
    private void admit(OrderedStateStore byGroup) {
        byte[] stored = byGroup.loadAll(List.of(DEFINITION_KEY)).getFirst();
        if (stored == null) {
            byGroup.commit(List.of(new OrderedStateStore.Entry(DEFINITION_KEY, definition.stored())), List.of());
            return;
        }
        List<String> changed = definition.changedSince(AggregateDefinition.read(stored));
        if (!changed.isEmpty()) {
            throw new TapstateException(AggregateError.DEFINITION_CHANGED,
                    Map.of("step", step, "changed", String.join(", ", changed)), null);
        }
    }

    @Override
    public void process(int ordinal, Inbox inbox) {
        long started = timer.begin();
        try {
            while (!inbox.isEmpty()) {
                if (inbox.peek() instanceof SettledPositions settled) {
                    if (!tryEmit(settled)) {
                        return;
                    }
                    inbox.poll();
                    continue;
                }
                if (taken == 0) {
                    take(inbox);
                }
                if (!drain()) {
                    return;
                }
                for (int i = 0; i < taken; i++) {
                    inbox.poll();
                }
                taken = 0;
            }
            // Under steady input the idle call may not come for a long time; the sweep paces itself.
            sweepWhenDue();
            answerOneRequest();
        } finally {
            timer.end(started);
        }
    }

    /** Applies every event up to the next settled marker and queues what the groups they touched now are. */
    private void take(Inbox inbox) {
        List<RowEvent> events = new ArrayList<>(inbox.size());
        Map<String, ChainPosition> positions = new LinkedHashMap<>();
        long ts = 0;
        int count = 0;
        for (Object item : inbox) {
            if (item instanceof SettledPositions) {
                break;
            }
            Envelope event = (Envelope) item;
            count++;
            ts = Math.max(ts, event.ts());
            SettledPositions.fold(positions, event.positions());
            rowEvents(event, events);
        }
        MembershipStage.Outcome told = membership.apply(events);
        inputs += events.size();
        dropped += told.dropped();
        conflicts += told.conflicts() + told.spansInputs();
        for (GroupOutcome outcome : groups.apply(told.changes())) {
            dropped += outcome.dropped();
            conflicts += outcome.conflicts();
            if (!outcome.send()) {
                continue;
            }
            if (outcome.failure() != null && outcome.members() > 0) {
                withheldGroups++;
                pending.add(held(outcome, ts).withPositions(positions));
                continue;
            }
            pending.add(row(outcome, ts).withPositions(positions));
        }
        if (!positions.isEmpty()) {
            pending.add(new SettledPositions(positions));
        }
        report(AggregateMetricNames.INPUTS, inputs);
        report(AggregateMetricNames.STATE_WRITES, stateWrites[0]);
        // Reported only once there is one: an input that was not applied leaves no other trace, and a
        // zero on every pass is what a count nobody wired would look like too.
        if (conflicts > 0) {
            report(AggregateMetricNames.CONFLICTS, conflicts);
        }
        taken = count;
    }

    private boolean drain() {
        while (!pending.isEmpty()) {
            if (!tryEmit(pending.peek())) {
                return false;
            }
            pending.poll();
        }
        return true;
    }

    /** The events one envelope is: its row as a member or as gone, and the row it replaced when the key moved. */
    private void rowEvents(Envelope event, List<RowEvent> out) {
        if (event.op() == Op.DDL) {
            return;
        }
        ChainPosition at = event.position();
        if (at == null || at.order() == null) {
            throw new IllegalStateException("aggregate step '" + step + "' was handed a row of '" + event.src()
                    + "' that carries no order on its own chain");
        }
        String chain = event.src();
        // The step uses every row value as a value: it keys, compares and stores them. A value the
        // connector converted travels in a carrier that equals nothing but another carrier and that state
        // cannot hold, so the row is read through to the values inside before anything looks at it.
        Map<String, Object> beforeRow = ConvertedValue.unwrapRow(event.before());
        Map<String, Object> afterRow = ConvertedValue.unwrapRow(event.after());
        byte[] before = beforeRow == null ? null : OrderedBytes.ofKey(AggregateRow.key(spec, beforeRow));
        if (event.op() == Op.DELETE) {
            if (before == null) {
                throw new IllegalStateException("aggregate step '" + step + "' was handed a delete of '"
                        + event.src() + "' without the row it deletes");
            }
            out.add(RowEvent.gone(before, chain, at.order()));
            return;
        }
        byte[] key = OrderedBytes.ofKey(AggregateRow.key(spec, afterRow));
        if (before != null && !Arrays.equals(before, key)) {
            out.add(RowEvent.gone(before, chain, at.order()));
        }
        var evaluated = AggregateRow.of(spec, afterRow);
        if (evaluated.isEmpty()) {
            out.add(RowEvent.gone(key, chain, at.order()));
            return;
        }
        List<FieldInput> inputs = new ArrayList<>(spec.fields().size());
        for (Contribution given : evaluated.get().inputs()) {
            inputs.add(given == null ? FieldInput.OUT : FieldInput.of(given.value(), given.by()));
        }
        out.add(RowEvent.member(key, chain, at.order(), evaluated.get().group(), inputs));
    }

    /**
     * The key columns of a group's row: its names with their values, or the step's id under the one key
     * column of a step with no group, without which its row could not be found again to be replaced.
     */
    private Map<String, Object> keyed(List<Object> group) {
        Map<String, Object> row = new LinkedHashMap<>();
        if (spec.global()) {
            row.put(AggregateStepSpec.GLOBAL_KEY, step);
        }
        for (int i = 0; i < groupNames.size(); i++) {
            row.put(groupNames.get(i), group.get(i));
        }
        return row;
    }

    /** A group as the row it is sent as: an upsert of its names and fields, or a delete once it holds no row. */
    private Envelope row(GroupOutcome outcome, long ts) {
        Map<String, Object> row = keyed(outcome.group());
        if (outcome.members() == 0) {
            if (spec.global()) {
                // The total over no rows is still a row, as it is in SQL: a count of zero, never a delete.
                row.putAll(groups.emptyValues());
                return Envelope.insert(ts, step, row, null);
            }
            return Envelope.delete(ts, step, row, null);
        }
        row.putAll(outcome.values());
        return Envelope.insert(ts, step, row, null);
    }

    /**
     * A group that cannot be given exactly, as the row it is sent as: its names, the values it last had
     * when every field could be given, or nulls when it never had any, and a marker saying the row is
     * not current. A healthy row never carries the marker, and the next healthy row replaces this one
     * whole, so a reader's rule is one line: a row without it is current.
     */
    private Envelope held(GroupOutcome outcome, long ts) {
        Map<String, Object> row = keyed(outcome.group());
        for (var field : spec.fields()) {
            row.put(field.field(), outcome.lastGood() == null ? null : outcome.lastGood().get(field.field()));
        }
        Map<String, Object> marker = new LinkedHashMap<>();
        marker.put("status", "failed");
        marker.put("code", AggregateError.of(outcome.failure()).code());
        marker.put("failed_since", java.time.Instant.ofEpochMilli(outcome.failedSince()).toString());
        marker.put("last_good_at", outcome.lastGood() == null ? null
                : java.time.Instant.ofEpochMilli(outcome.lastGoodAt()).toString());
        // Filed under the step's id, because two steps can mark one row once both are embedded in a document.
        Map<String, Object> marked = ReservedField.with(row, ReservedField.Owner.AGGREGATE,
                Map.of(step, java.util.Collections.unmodifiableMap(marker)));
        return Envelope.insert(ts, step, marked, null);
    }

    @Override
    public boolean tryProcess() {
        if (!drain()) {
            return false;
        }
        if (taken == 0) {
            sweepWhenDue();
            answerOneRequest();
        }
        return true;
    }

    @Override
    public boolean complete() {
        return drain();
    }

    @Override
    public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
        return bounds == null || (drain() && bounds.advance(ordinal, watermark, this::tryEmit));
    }

    @Override
    public boolean tryProcessWatermark(Watermark watermark) {
        return bounds != null || super.tryProcessWatermark(watermark);
    }

    /** Times a group was sent held at its last good values because a field of it could not be given exactly. */
    public long withheldGroups() {
        return withheldGroups;
    }

    /** Events not applied because what is stored under their order or their row disagrees with them. */
    public long conflicts() {
        return conflicts;
    }

    /** Events older than what is stored for their row. */
    public long dropped() {
        return dropped;
    }

    /** Rows that were gone and have been forgotten, because nothing can deliver their removal again. */
    public long forgottenRows() {
        return forgottenRows;
    }

    /** Records of a row leaving a group that have been dropped for the same reason. */
    public long forgottenLeavings() {
        return forgottenLeavings;
    }
}
