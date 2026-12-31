package io.tapstate.runtime.engine.join;

import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Op;
import io.tapstate.core.sql.Expr;
import io.tapstate.core.sql.Expressions;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.core.sql.OutputField;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * The incremental half of a join: what one change to one source means for the flat rows already
 * published, including the changes that arrive on the side nothing is driven from.
 *
 * <p><b>Why this is written rather than taken off the shelf.</b> The substrate's own enrichment
 * operators cover the easy half - a fact row arrives, its dimension is looked up, a row goes out - and
 * do nothing at all for the other half: a dimension row that changes affects every fact row pointing
 * at it, and none of them is arriving. Measured on the substrate's two: a dimension row edited while a
 * job ran produced zero re-emissions, with the job running and nothing reported. Reverse propagation
 * needs an index from dimension key to fact rows and something that drives the re-emission itself,
 * which is what this is.
 *
 * <p><b>Two rules here are correctness and read like tuning.</b>
 *
 * <ul>
 *   <li><b>A recompute re-reads the fact row when it emits it, never the copy it had when the work was
 *       queued.</b> Queuing the row is the more natural implementation - it is in hand at that moment -
 *       and it is wrong in a way nothing reports: a fact row updated while its own recompute is part
 *       way through has the new value emitted first and the queued old one after it, so the target
 *       table settles on the older value and stays there. Re-reading makes both interleavings settle
 *       on the current one; the worst case is the same row sent twice with the same value.
 *   <li><b>Fact rows are read many pages at a time.</b> A recompute reads one fact row per row it
 *       re-emits, and asking for a million of them one at a time is a million round trips - three
 *       orders of magnitude, invisible except as slowness, with the store looking like the culprit.
 *       One page at a time is barely better, and that is the trap: a read is answered by every
 *       partition its keys fall across, each asking the layer beneath separately, so a read smaller
 *       than the partition count is a call per key wearing the batch's name. Measured: eight keys
 *       reached the layer as eight calls. So pages are gathered until a read is far larger than the
 *       partition count, and how large a stored page may be stays a separate question.
 * </ul>
 *
 * <p><b>A batch is asked of the mirror once, before any of it is taken in.</b> Every row of a first
 * load arrives with no before image and asks what its key used to hold, which on a first load is a
 * round trip per row of the table for an answer that is always nothing. The read ahead is a read, not
 * a skip: it answers exactly what asking one key at a time would, including for a snapshot delivered
 * a second time, where the mirror is not empty and the old key on a moved row is the whole point. A
 * key stops being answered from it the moment the batch itself writes or forgets that key.
 *
 * <p><b>What the index says is checked against what the fact row says.</b> The index is derived; the
 * truth about which dimension row a fact row points at is the foreign key on the fact row. A bucket
 * may name rows that have since been deleted or re-pointed, so each one is read and asked, and one
 * that no longer belongs is dropped from the bucket rather than emitted. Without that check a stale
 * entry re-publishes a row against a dimension row it has nothing to do with, and the row looks
 * entirely ordinary.
 *
 * <p><b>What the mirror holds is not evidence of what the index holds.</b> A fact row is written to the
 * mirror before the index, so a member that dies between the two leaves a row no bucket names, and
 * whatever arrives for that row next - the load read again, the same change delivered again - finds the
 * mirror already agreeing with it. So a mirrored row carries the batch that wrote it, and a batch
 * records that it was taken in whole once its last index write has landed. A row arriving again whose
 * batch never recorded that has its index entries confirmed rather than assumed, whatever kind of
 * change it arrives as; see {@link #indexedWith} and {@link #confirmIndexed}. The index is read ahead
 * for those rows a batch at a time, as the mirror is; see {@link #primeIndex}.
 *
 * <p><b>What this does not keep is the queue itself.</b> Work outstanding when a member dies is not
 * written down; what is written down is the reverse index, from which the work is derivable. Nothing
 * here rebuilds it on the way back up, so a member lost mid-recompute leaves the rows it had not
 * reached unsent until the next change to that dimension row.
 */
public final class JoinDriver {

    private final JoinPlan plan;
    private final JoinStores stores;
    private final String outputStream;
    private final String factSource;
    private final List<String> factKeyColumns;
    /**
     * Every column the driver reads off a fact row. A before image carrying all of them is as good as
     * the mirror and is used instead of it; one carrying fewer is not, and the difference is not
     * visible in the image itself - it looks like a row whose other columns happen to be null.
     */
    private final List<String> factReadColumns;
    private final List<Dimension> dimensions;
    private final Deque<Work> pending = new ArrayDeque<>();

    /**
     * What the fact mirror held, for the keys the batch being taken in is about to ask it for. Empty
     * outside a batch. A key is dropped from it the moment its answer stops being the mirror's - when
     * it is used, and when this batch writes or forgets that key - so nothing here is ever read twice
     * or read after it went stale. Values may be null: "the mirror holds nothing for this key" is an
     * answer, and it is the answer a first load gets for every row it carries.
     */
    private final Map<String, Map<String, Object>> primed = new HashMap<>();

    /**
     * Where the read ahead of the reverse index found the rows of the batch being taken in that are
     * arriving again: for each bucket, the page each of those fact keys is named on. Empty outside a
     * batch. A key is dropped from it the moment this driver removes that key from that bucket, so it
     * never names a row this driver has since taken out.
     */
    private final Map<Bucket, Map<String, Integer>> named = new HashMap<>();

    /**
     * The rows of the batch being taken in that every page of their bucket was asked about and none
     * named: the rows a member died part way through. Empty outside a batch. Only the driver a fact key
     * is routed to ever adds that key to a bucket, and that is this one, so a row no page named when it
     * was asked about is still named by none when it is reached, and it is added without being looked
     * for again. A key is dropped from it as it is from {@link #named}.
     */
    private final Map<Bucket, Set<String>> unnamed = new HashMap<>();

    /**
     * For each bucket longer than one page, the page the rows last confirmed in it were found on in the
     * order they arrived - where the next rows of that bucket arriving again are almost always found.
     * Bounded at {@link #BUCKETS_REMEMBERED} by forgetting the bucket least recently confirmed, not all
     * of them: a load whose fact keys interleave more long buckets than that would otherwise send every
     * bucket back to its first page each time the bound is reached. What is forgotten costs a question
     * about the whole bucket, never an answer.
     */
    private final Map<Bucket, Integer> confirmedOn = new LinkedHashMap<>(16, 0.75f, true) {
        private static final long serialVersionUID = 1L;

        @Override
        protected boolean removeEldestEntry(Map.Entry<Bucket, Integer> eldest) {
            return size() > BUCKETS_REMEMBERED;
        }
    };

    /**
     * Who is writing, as the rows this driver mirrors name it: one run of one join processor. Random
     * rather than derived from anything a run has, because the one thing it must never do is name a run
     * that came before - what that run recorded decides whether the rows it left can be trusted.
     */
    private final String writer = newWriter();

    /** The batch being taken in, counted from one. */
    private long batch;

    /** The last batch this driver took in whole. */
    private long tookIn;

    /** Whether the batch being taken in has mirrored a fact row, and so has something to record. */
    private boolean mirroredThisBatch;

    /**
     * The last batch each earlier writer recorded as taken in whole, as far as this driver has asked.
     * One read per writer, however many of its rows arrive: a record only ever rises, so an answer read
     * earlier is at worst lower than the record now is, which costs a row a confirmation and never
     * trusts one it should not. Bounded by how many runs have written the rows this driver is handed.
     */
    private final Map<String, Long> takenIn = new HashMap<>();

    private final int keysPerRead;
    private final JoinGauge gauge;
    private final DimensionRowDisplacedAlert displaced;

    /**
     * @param plan           what to match on and what to publish
     * @param factKeyColumns the fact row's own identity, which is what a mirror entry and an index
     *                       entry are filed under. It comes from whoever knows the source's key rather
     *                       than from the SQL: the SQL need not select it, and a join that mirrored
     *                       rows under something the SQL happened to name would file two different
     *                       rows under one entry
     * @param outputStream   the name the published changelog carries
     */
    public JoinDriver(JoinPlan plan, List<String> factKeyColumns, String outputStream,
            JoinStores stores) {
        this(plan, factKeyColumns, outputStream, stores, DEFAULT_KEYS_PER_READ, JoinGauge.NONE,
                Map.of(), DimensionRowDisplacedAlert.NONE);
    }

    /** As above, with the stable row key of each dimension source used to classify replacements. */
    public JoinDriver(JoinPlan plan, List<String> factKeyColumns, String outputStream,
            JoinStores stores, Map<String, List<String>> dimensionRowKeyColumns,
            DimensionRowDisplacedAlert displaced) {
        this(plan, factKeyColumns, outputStream, stores, DEFAULT_KEYS_PER_READ, JoinGauge.NONE,
                dimensionRowKeyColumns, displaced);
    }

    /** As above, with the size of one read named - which is what a case needs to be small. */
    public JoinDriver(JoinPlan plan, List<String> factKeyColumns, String outputStream,
            JoinStores stores, int keysPerRead) {
        this(plan, factKeyColumns, outputStream, stores, keysPerRead, JoinGauge.NONE,
                Map.of(), DimensionRowDisplacedAlert.NONE);
    }

    /** As above, reporting the widest bucket it walks to {@code gauge}. */
    public JoinDriver(JoinPlan plan, List<String> factKeyColumns, String outputStream,
            JoinStores stores, int keysPerRead, JoinGauge gauge) {
        this(plan, factKeyColumns, outputStream, stores, keysPerRead, gauge, Map.of(),
                DimensionRowDisplacedAlert.NONE);
    }

    /** As above, with both reporting places and every dimension source's stable row key named. */
    public JoinDriver(JoinPlan plan, List<String> factKeyColumns, String outputStream,
            JoinStores stores, int keysPerRead, JoinGauge gauge,
            Map<String, List<String>> dimensionRowKeyColumns,
            DimensionRowDisplacedAlert displaced) {
        this.gauge = Objects.requireNonNull(gauge, "gauge");
        this.displaced = Objects.requireNonNull(displaced, "displaced");
        if (keysPerRead < 1) {
            throw new IllegalArgumentException("a read carries at least one key");
        }
        this.keysPerRead = keysPerRead;
        this.plan = Objects.requireNonNull(plan, "plan");
        this.stores = Objects.requireNonNull(stores, "stores");
        this.outputStream = Objects.requireNonNull(outputStream, "outputStream");
        this.factKeyColumns = List.copyOf(Objects.requireNonNull(factKeyColumns, "factKeyColumns"));
        if (this.factKeyColumns.isEmpty()) {
            throw new IllegalArgumentException("a join needs the fact row's own key to file it under");
        }
        this.factSource = plan.factSource().name();
        this.factReadColumns = List.copyOf(plan.readColumns().getOrDefault(this.factSource, List.of()));
        this.dimensions = compile(plan,
                Objects.requireNonNull(dimensionRowKeyColumns, "dimensionRowKeyColumns"));
    }

    /** Which source the rows are driven from: the one a change to any other source reaches through. */
    public String factSource() {
        return factSource;
    }

    /** The sources joined onto the fact source, in the order the from clause names them. */
    public List<String> dimensionSources() {
        return dimensions.stream().map(Dimension::source).toList();
    }

    /**
     * Absorbs {@code changes} into the state and pushes as much of the changelog as {@code sink} takes.
     *
     * <p>Absorbing and emitting are separate on purpose. A sink may refuse, and a change whose own row
     * was refused half way through would otherwise have to be either dropped or applied twice; queuing
     * the emission makes a refusal mean "later" for every kind of work in the same way.
     *
     * @return whether nothing is left to send. False means this must be called again - with no changes
     *         at all if none are arriving, which is the only way a large recompute ever finishes
     */
    public boolean apply(List<SourceChange> changes, JoinSink sink) {
        absorb(changes);
        return drain(sink);
    }

    /**
     * Takes {@code changes} into the state and queues what they mean, sending nothing.
     *
     * <p>Separate from {@link #drain} because a caller that is refused part way must be able to offer
     * the rest without taking the same change in a second time - and the two are indistinguishable from
     * inside {@link #apply}, which is why the caller that needs to tell them apart is given both.
     */
    public void absorb(List<SourceChange> changes) {
        batch++;
        mirroredThisBatch = false;
        prime(changes);
        if (stores instanceof ImapJoinStores maps && maps.snapshotBatches() && changes.size() > 1) {
            absorbSnapshot(changes, maps);
        } else {
            for (SourceChange change : changes) absorb(change);
        }
        primed.clear();
        named.clear();
        unnamed.clear();
        if (mirroredThisBatch) {
            // After the batch's last index write and never before it: this is what says they all
            // landed, and a batch that dies part way never gets here.
            stores.putBatchesTakenIn(writer, batch);
        }
        tookIn = batch;
    }

    private void absorbSnapshot(List<SourceChange> changes, ImapJoinStores maps) {
        int next = 0;
        while (next < changes.size()) {
            int start = next;
            var facts = new LinkedHashMap<String, Map<String, Object>>();
            while (next < changes.size() && facts.size() < SnapshotJoinWrites.MAX_KEYS) {
                SourceChange change = changes.get(next);
                Envelope event = change.event();
                if (!factSource.equals(change.source()) || change.ownerKey() != null || event.op() != Op.READ
                        || event.before() != null || event.after() == null) break;
                String key = keyOf(event.after(), factKeyColumns);
                if (key == null || !primed.containsKey(key) || primed.get(key) != null) break;
                // Removing the negative lookup also keeps repeated keys on the ordinary path.
                dropPrimed(key);
                facts.put(key, stamped(event.after()));
                next++;
            }
            if (facts.isEmpty()) {
                absorb(changes.get(next++));
                continue;
            }
            maps.putNewFacts(facts);
            mirroredThisBatch = true;
            for (Dimension dimension : dimensions) {
                var additions = new LinkedHashMap<String, List<String>>();
                facts.forEach((key, row) -> {
                    String bucket = dimensionKeyIn(row, dimension);
                    if (bucket != null) additions.computeIfAbsent(bucket, ignored -> new ArrayList<>()).add(key);
                });
                maps.appendNewFacts(dimension.source(), additions);
            }
            // A dimension arriving before the index was visible may have found no referrers.
            for (int i = start; i < next; i++) {
                Envelope event = changes.get(i).event();
                queueRow(event.after(), event.ts(), false, event.positions());
            }
        }
    }

    /**
     * Asks the mirror, once, for every key this batch is going to ask it for.
     *
     * <p><b>This is the read a first load makes most of.</b> Every row of a snapshot arrives carrying
     * no before image, so each one asks the mirror what that key held - and on a first load the answer
     * is always nothing. Asked a key at a time against a store on the other side of a network that is
     * a round trip per row of the table; asked as the batch it arrived in it is one, and both answer
     * identically, so nothing but the clock says which one is happening.
     *
     * <p><b>It is a read ahead, never a skip.</b> The answer for every key is still the mirror's own,
     * because nothing has been taken in yet when this runs. A snapshot delivered a second time - a
     * restart with no durable point to resume from - therefore reads exactly what it read before:
     * rows that are already there, with the key a row used to point at still on them. Skipping the
     * read on the grounds that a snapshot is new is the thing this is not doing, and it would lose the
     * old bucket entry and the old published row, silently, on every re-sent row whose key had moved.
     *
     * <p>A batch of one is left alone: asking for one key as a batch of one is the same trip, and
     * every case and every caller that hands changes over singly then behaves exactly as before.
     */
    private void prime(List<SourceChange> changes) {
        primed.clear();
        named.clear();
        unnamed.clear();
        if (changes.size() < 2) {
            return;
        }
        Set<String> asked = new LinkedHashSet<>();
        for (SourceChange change : changes) {
            if (!change.source().equals(factSource)) {
                continue;
            }
            Envelope event = change.event();
            // Not factKeyOf: a row with a null in its own key is refused where it is absorbed, and
            // refusing it here instead would move the failure to before anything in the batch ran.
            // The before image names the row wherever it carries the key columns - which is the whole
            // of what some connectors publish - and the after image names it otherwise. A change
            // carrying both images is asked for too: it carries its own key but not necessarily the
            // rest of itself, so the mirror is still read for it, and being read here is what keeps
            // that one trip rather than one per row.
            Map<String, Object> before = previousFactImage(change);
            if (event.after() != null && carriesTheWholeRow(before)) {
                // Both images and the first one whole: the change carries its own previous, so nothing
                // is asked for it. The predicate is the one absorbFact decides by, and it has to be:
                // a key skipped here that is then wanted there is read on its own, which is the one
                // shape this read ahead exists to prevent.
                continue;
            }
            String key = before == null ? null : keyOf(before, factKeyColumns);
            if (key == null && event.after() != null) {
                key = keyOf(event.after(), factKeyColumns);
            }
            if (key != null) {
                asked.add(key);
            }
        }
        if (asked.isEmpty()) {
            return;
        }
        Map<String, Map<String, Object>> rows = stores.factsUnder(asked);
        for (String key : asked) {
            primed.put(key, rows.get(key));
        }
        primeIndex(changes);
    }

    /**
     * Asks the reverse index, a batch at a time, whether it names the rows of this batch that
     * {@link #confirmIndexed} is about to confirm - which is what it answers from before it asks the
     * store.
     *
     * <p><b>This is the read a restart makes most of.</b> The rows confirmed are every row a batch that
     * never finished had mirrored, because nothing says which of its index writes landed - and, once,
     * every row of a load read again over rows mirrored before rows carried their batch. Confirmed a
     * page read at a time, that is a trip per row per dimension; looked up here it is a few questions
     * for the whole batch, each of them one store call for every bucket the batch reaches - see
     * {@link #lookUp}. What comes back is the keys found, never the pages, so what this holds is
     * bounded by the batch and not by how long its buckets are.
     *
     * <p>It is a read ahead in the same sense as {@link #prime}: it answers what looking each row up as
     * it is reached would. The rows picked are the ones {@link #absorbFact} confirms; one picked wrongly
     * costs a key in a read, and one missed is looked up on its own when it is reached.
     */
    private void primeIndex(List<SourceChange> changes) {
        Map<Bucket, Set<String>> wanted = new LinkedHashMap<>();
        for (SourceChange change : changes) {
            Envelope event = change.event();
            // The rows absorbFact confirms: mirrored under the key they arrive with, read from the
            // mirror rather than from a whole before image, and mirrored by a batch not known to have
            // finished.
            if (!change.source().equals(factSource) || event.after() == null) continue;
            Map<String, Object> before = previousFactImage(change);
            if (carriesTheWholeRow(before)) {
                continue;
            }
            String key = keyOf(event.after(), factKeyColumns);
            String previousKey = before == null ? null : keyOf(before, factKeyColumns);
            if (key == null || (previousKey != null && !previousKey.equals(key))) {
                continue;
            }
            Map<String, Object> mirroredRow = primed.get(key);
            if (mirroredRow == null || indexedWith(mirroredRow, factOperation(change, before))) {
                continue;
            }
            for (Dimension dimension : dimensions) {
                String now = dimensionKeyIn(event.after(), dimension);
                if (now != null && now.equals(dimensionKeyIn(mirroredRow, dimension))) {
                    wanted.computeIfAbsent(new Bucket(dimension.source(), now),
                            ignored -> new LinkedHashSet<>()).add(key);
                }
            }
        }
        lookUp(wanted);
    }

    /**
     * Finds the page each bucket of {@code wanted} names each of its fact keys on - the keys of a bucket
     * in the order their rows arrived - and writes the answer down: the page in {@link #named}, and in
     * {@link #unnamed} each key no page of its bucket names. Each question asked is one store call per
     * dimension, about every bucket still being looked in.
     *
     * <p><b>First in the order the rows arrived.</b> A load read again mostly arrives in the order it was
     * first taken in, which is the order its buckets were written in. So each bucket is asked about the
     * page its last rows were found on and then the pages after it, a question a page, for as long as
     * each page goes on naming its rows in the order they arrived. The first page may name none of them,
     * since a batch may start where the one before it ended a page; after it, a page naming none ends
     * the walk. A batch arriving in that order reaches no further into a bucket than its own length;
     * walked from the first page instead, every batch whose rows lie further in would come to ask about
     * the whole bucket.
     *
     * <p><b>Then the rest of each bucket, at once, for what that did not find.</b> Rows arriving again
     * need not arrive in that order: a row an update moved into a bucket was written at its end, and a
     * table read in no particular order - postgres without ORDER BY, or in chunks or in parallel - brings
     * a bucket's rows back in any order. Looked for a page at a time outwards from where the row before
     * it was found, each such row cost up to two page reads for every page between the two and moved
     * where the next row was looked for, so the row after it paid the same distance back: a long bucket
     * read again out of order came close to a read of the bucket per row. Here every page the walk did
     * not reach is asked about in one question, after one read of how long the bucket is. So a batch
     * asks about each page of a bucket at most once whatever order its rows arrive in, and beyond a
     * question for each page it finds rows on in order it asks at most three. For the same reason the
     * walk ends at a page naming its rows out of the order they arrived: past it, going on a page at a
     * time would ask in many questions what the one about the rest of the bucket asks at once.
     *
     * <p><b>The next batch starts where this one found rows in order</b>: on the last page the walk found
     * one on or, where it found none, the page the last of its rows to arrive was found on. A row found
     * out of order says nothing about where the next ones are, so it does not move that page.
     */
    private void lookUp(Map<Bucket, Set<String>> wanted) {
        Map<Bucket, Search> searches = new LinkedHashMap<>();
        for (Map.Entry<Bucket, Set<String>> bucket : wanted.entrySet()) {
            searches.put(bucket.getKey(),
                    new Search(bucket.getValue(), confirmedOn.getOrDefault(bucket.getKey(), 0)));
        }
        for (int ahead = 0; ; ahead++) {
            Map<String, Map<ReverseBucket.At, Set<String>>> question = new LinkedHashMap<>();
            for (Map.Entry<Bucket, Search> bucket : searches.entrySet()) {
                Search search = bucket.getValue();
                if (search.walking) {
                    search.reached = search.from + ahead;
                    include(question, bucket.getKey(), search.reached, Set.copyOf(search.left));
                }
            }
            if (question.isEmpty()) {
                break;
            }
            Map<Bucket, Set<String>> found = ask(question);
            for (Map.Entry<Bucket, Search> bucket : searches.entrySet()) {
                if (bucket.getValue().walking) {
                    bucket.getValue().walked(found.getOrDefault(bucket.getKey(), Set.of()), ahead > 0);
                }
            }
        }
        Map<String, Map<ReverseBucket.At, Set<String>>> rest = new LinkedHashMap<>();
        for (Map.Entry<Bucket, Search> bucket : searches.entrySet()) {
            Search search = bucket.getValue();
            if (search.left.isEmpty()) {
                continue;
            }
            int pages = stores.indexPageCount(bucket.getKey().source(), bucket.getKey().dimensionKey());
            // With the walk before it this asks about every page of the bucket: the widest read
            // confirming a row makes, and one a restart makes whether or not a dimension row under the
            // bucket ever changes. So the length just read is reported, as a rebuild's walk reports it,
            // or a bucket read whole only here never shows in the widest bucket.
            gauge.bucketWalked(bucket.getKey().source(), bucket.getKey().dimensionKey(), pages);
            // One set for every page of the bucket, so that a question can carry it once.
            Set<String> left = Set.copyOf(search.left);
            for (int page = 0; page < pages; page++) {
                if (page < search.from || page > search.reached) {
                    include(rest, bucket.getKey(), page, left);
                }
            }
        }
        Map<Bucket, Set<String>> found = ask(rest);
        for (Map.Entry<Bucket, Search> bucket : searches.entrySet()) {
            Search search = bucket.getValue();
            search.left.removeAll(found.getOrDefault(bucket.getKey(), Set.of()));
            if (!search.left.isEmpty()) {
                unnamed.computeIfAbsent(bucket.getKey(), ignored -> new HashSet<>()).addAll(search.left);
            }
            int next = search.inOrder;
            if (next < 0) {
                Map<String, Integer> pages = named.getOrDefault(bucket.getKey(), Map.of());
                for (String factKey : search.arrived.keySet()) {
                    next = pages.getOrDefault(factKey, next);
                }
            }
            if (next >= 0 && next != search.from) {
                confirmedOn.put(bucket.getKey(), next);
            }
        }
    }

    /** Adds asking page {@code page} of {@code bucket} which of {@code factKeys} it names. */
    private static void include(Map<String, Map<ReverseBucket.At, Set<String>>> question,
            Bucket bucket, int page, Set<String> factKeys) {
        question.computeIfAbsent(bucket.source(), ignored -> new LinkedHashMap<>())
                .put(new ReverseBucket.At(bucket.dimensionKey(), page), factKeys);
    }

    /**
     * Asks {@code question}, one store call for each source it is about, writes down in {@link #named}
     * the page each key was found on, and answers with the keys found in each bucket.
     */
    private Map<Bucket, Set<String>> ask(Map<String, Map<ReverseBucket.At, Set<String>>> question) {
        Map<Bucket, Set<String>> found = new HashMap<>();
        for (Map.Entry<String, Map<ReverseBucket.At, Set<String>>> source : question.entrySet()) {
            stores.indexNames(source.getKey(), source.getValue()).forEach((at, factKeys) -> {
                Bucket bucket = new Bucket(source.getKey(), at.dimensionKey());
                Map<String, Integer> pages = named.computeIfAbsent(bucket, ignored -> new HashMap<>());
                for (String factKey : factKeys) {
                    pages.put(factKey, at.page());
                }
                found.computeIfAbsent(bucket, ignored -> new HashSet<>()).addAll(factKeys);
            });
        }
        return found;
    }

    /**
     * What the mirror holds for {@code factKey} - from this batch's read ahead, or from the store.
     *
     * <p>Taking the entry rather than reading it is a guard and not the mechanism: every path that
     * reaches here goes on to write or forget that same key, and {@link #dropPrimed} at those two
     * places is what actually keeps a second change to the key in one batch from being answered with
     * what the mirror held before the first. Removing the {@code remove} here changes no case, which
     * was measured rather than assumed. It stays because the argument that makes it redundant is a
     * claim about the shape of {@link #absorbFact} - one early return added between a read and its
     * write would end it, silently, on a path whose failure is a row indexed under a key it left.
     */
    private Map<String, Object> mirrored(String factKey) {
        return primed.containsKey(factKey) ? primed.remove(factKey) : stores.fact(factKey);
    }

    /**
     * Whether {@code before} carries everything that would otherwise be read from the mirror.
     *
     * <p><b>A before image is not required to carry the whole row.</b> Postgres publishes the key
     * columns alone under its default REPLICA IDENTITY and a change stream with no pre-image
     * configured publishes an empty map, while a binlog in row format publishes all of it. The two
     * are indistinguishable from the image: a column that was omitted and a column that held null
     * read the same, so this asks whether the columns are present rather than whether their values
     * look plausible.
     *
     * <p>Asked of the read columns rather than the published ones, because what is taken from the
     * previous row is its join keys - which are routinely not projected - as well as whatever a
     * removal has to republish.
     */
    private boolean carriesTheWholeRow(Map<String, Object> before) {
        return before != null && before.keySet().containsAll(factReadColumns);
    }

    /**
     * Drops what the read ahead holds for {@code factKey}, because the mirror is about to stop agreeing
     * with it. A later change to that key in the same batch then reads the store, which is what it
     * would have done had the batch never been read ahead at all.
     *
     * <p>It is called from both places the fact mirror is written, and that is the rule rather than the
     * reachability: in {@link #forget} the key being dropped is one this change has usually just read,
     * so the entry is already gone. Keeping the rule without an exception is what makes it possible to
     * say the read ahead can never be stale, instead of saying it is not stale as long as one argument
     * about which keys can reach {@code forget} keeps holding.
     */
    private void dropPrimed(String factKey) {
        primed.remove(factKey);
    }

    /** Whether anything is still waiting to be sent. */
    public boolean hasPending() {
        return !pending.isEmpty();
    }

    /** An arriving fact is new at this owner even though its input carries the old owner's image. */
    private Map<String, Object> previousFactImage(SourceChange change) {
        if (change.ownerKey() != null && change.ownerKey().equals(keyOf(change.event().after(), factKeyColumns))) {
            return null;
        }
        return change.event().before();
    }

    /** The arrival must confirm its index if an earlier attempt stopped after writing its mirror. */
    private static Op factOperation(SourceChange change, Map<String, Object> before) {
        return change.ownerKey() != null && before == null ? Op.INSERT : change.event().op();
    }

    private void absorb(SourceChange change) {
        if (change.source().equals(factSource)) {
            absorbFact(change);
            return;
        }
        Dimension dimension = dimensionNamed(change.source());
        if (dimension == null) {
            throw new IllegalArgumentException("this join reads no source called " + change.source());
        }
        absorbDimension(dimension, change.event(), change.ownerKey());
    }

    /**
     * A change to the driving source: one row in, one row out - plus, when the row's join key moved,
     * an explicit removal of what it used to be.
     *
     * <p>The removal is not tidiness. Where the published row's identity includes the dimension key -
     * which is what a fan-out target table has to key on - the row under the old key and the row under
     * the new one are two different rows, and writing the new one leaves the old one behind: one order
     * showing under two customers at once, with nothing reporting anything.
     */
    private void absorbFact(SourceChange change) {
        Envelope event = change.event();
        Map<String, Object> after = event.after();
        Map<String, Object> before = previousFactImage(change);
        if (after == null) {
            if (before == null) {
                // A change carrying neither image says nothing about which row it is about.
                return;
            }
            String key = factKeyOf(before);
            Map<String, Object> mirrored = mirrored(key);
            // The mirror where there is one: a connector's before image may hold the key columns
            // alone, and the published row is built from the whole row.
            Map<String, Object> row = mirrored != null ? mirrored : before;
            queueRow(row, event.ts(), true, event.positions());
            forget(key, row);
            return;
        }
        String key = factKeyOf(after);
        // Which row this was comes from the before image; what that row held comes from the mirror.
        // The two are separate because a before image is not required to carry the whole row: postgres
        // publishes the key columns alone under its default REPLICA IDENTITY, and a change stream with
        // no pre-image configured publishes an empty map. Reading the rest of the row out of one of
        // those reads every column it omits as null - so the dimension key it used to point at reads
        // as "none", no old index entry is ever removed, and a new one is appended on every edit for
        // ever. The delete path above draws the same line for the same reason.
        String previousKey = before == null ? key : keyOf(before, factKeyColumns);
        if (previousKey == null) {
            // A before image with nothing in its key names no row of its own, so this change is about
            // the row the after image names and the mirror under that key is what it used to be.
            previousKey = key;
        }
        // The mirror only where the image does not already hold the row: a source that publishes all
        // of it costs nothing here, which is what keeps this off the reads a full image never needed.
        boolean whole = carriesTheWholeRow(before);
        Map<String, Object> mirroredRow = whole ? null : mirrored(previousKey);
        Map<String, Object> previous = whole ? before : mirroredRow;
        if (previous == null) {
            // Nothing mirrored: either this key has not been seen or the mirror lost it, and the
            // before image is then the only account of the row there is.
            previous = before;
        }
        // The mirror already agreeing with the row is no evidence that the index does: the batch that
        // wrote the mirror's copy may have died before the index writes that went with it. Its stamp
        // says whether that batch finished, whatever kind of change this is - a load read again, an
        // insert or an update delivered again, or an ordinary edit.
        boolean unconfirmed = mirroredRow != null && previousKey.equals(key)
                && !indexedWith(mirroredRow, factOperation(change, before));
        if (previous != null && !previousKey.equals(key)) {
            // The row's own identity moved, so what was published under the old one is a different
            // row and nothing else will ever remove it.
            queueRow(previous, event.ts(), true, event.positions());
            forget(previousKey, previous);
            if (change.ownerKey() != null) return;
            previous = null;
        }
        // Publish the row before its index entries. A dimension processor can walk a new entry
        // immediately; if the mirror still looks empty, it removes that entry as stale and later
        // dimension changes never reach the fact again.
        dropPrimed(key);
        stores.putFact(key, stamped(after));
        mirroredThisBatch = true;
        for (Dimension dimension : dimensions) {
            String was = previous == null ? null : dimensionKeyIn(previous, dimension);
            String now = dimensionKeyIn(after, dimension);
            if (Objects.equals(was, now)) {
                if (unconfirmed && now != null) {
                    confirmIndexed(dimension, now, key);
                }
                continue;
            }
            if (was != null) {
                indexRemove(dimension.source(), was, key);
                // The old bucket's row is a different published row wherever the identity carries the
                // dimension key, so it is removed rather than overwritten.
                queueRow(previous, event.ts(), true, event.positions());
            }
            if (now != null) {
                stores.indexAdd(dimension.source(), now, key);
            }
        }
        queueRow(after, event.ts(), false, event.positions());
    }

    /**
     * Makes sure the bucket under {@code dimensionKey} names {@code factKey}, adding it only where no
     * page of that bucket does.
     *
     * <p><b>Why a row the mirror already holds is confirmed at all.</b> Taking a fact row in writes the
     * mirror and then the index - the order that keeps a rebuild running beside it from dropping the new
     * entry as stale - and those are two writes to two maps. A member that dies between them leaves a
     * row the mirror holds and no bucket names, and a run that dies keeps its state, so what comes back
     * is that same row again: the load read from the start, or the same change delivered again. Taken
     * as an unchanged key, it adds nothing and is published unmatched while its dimension row is still
     * on its way; that dimension row finds its fact rows through the bucket that does not name it, so
     * the row stays unmatched for good, beside rows that all matched, with nothing reporting it.
     *
     * <p><b>Why it looks before it adds.</b> Almost every row of a batch that never finished is named
     * already - only the one a member was part way through when it died is not - and appending
     * regardless would add a copy of each of them. The index tolerates a copy; it does not tolerate
     * growing by one for every row of every batch a member died in.
     *
     * <p><b>Where it looks is {@link #lookUp}'s to say.</b> The read ahead has almost always looked
     * already, for the whole batch at once. A row it did not look for - one arriving in a batch of its
     * own - is looked up alone in the same way, which asks about each page of its bucket at most once,
     * in at most three questions and a read of how long the bucket is. Every page is asked about before
     * a row is taken to be missing, which is paid once for each row a member died part way through.
     */
    private void confirmIndexed(Dimension dimension, String dimensionKey, String factKey) {
        Bucket bucket = new Bucket(dimension.source(), dimensionKey);
        if (!lookedUp(bucket, factKey)) {
            lookUp(Map.of(bucket, Set.of(factKey)));
        }
        Set<String> nowhere = unnamed.get(bucket);
        if (nowhere != null && nowhere.remove(factKey)) {
            stores.indexAdd(dimension.source(), dimensionKey, factKey);
        }
    }

    /**
     * Whether this batch has already found the page {@code bucket} names {@code factKey} on, or found
     * that none does.
     */
    private boolean lookedUp(Bucket bucket, String factKey) {
        Map<String, Integer> pages = named.get(bucket);
        Set<String> nowhere = unnamed.get(bucket);
        return pages != null && pages.containsKey(factKey)
                || nowhere != null && nowhere.contains(factKey);
    }

    /**
     * Whether the index writes that went with the mirror's copy of a fact row are known to have landed:
     * whether the batch that wrote the copy recorded that it was taken in whole.
     *
     * <p><b>The copy decides, not the change arriving for it.</b> A batch records that it was taken in
     * whole after its last index write, so a copy whose batch did is indexed, and one whose batch never
     * did may be missing its entries - the row a member was part way through when it died. The change
     * says nothing either way: a load read again, an insert or an update delivered again, and an
     * ordinary edit all find the mirror agreeing with them, and only the edit is not arriving twice.
     * So every row of a batch that never finished is confirmed, however it arrives, and a row of a batch
     * that did is left as it is, however it arrives - a load read again over a run that finished
     * searches no bucket at all.
     *
     * <p><b>A copy carrying no batch was mirrored before copies carried one</b>, so there is no record
     * to ask. A snapshot read or an insert of it is confirmed, as a row arriving a second time; an
     * update of it is taken as it stands, since confirming every such edit would put a bucket search on
     * each first edit of every row. Rewriting the copy stamps it, so this is paid once per row.
     */
    private boolean indexedWith(Map<String, Object> mirroredRow, Op op) {
        if (!(mirroredRow.get(WRITTEN_IN) instanceof String written)) {
            return op != Op.READ && op != Op.INSERT;
        }
        int colon = written.lastIndexOf(':');
        String by = written.substring(0, colon);
        long in = Long.parseLong(written, colon + 1, written.length(), 10);
        if (by.equals(writer)) {
            // Earlier in this batch, whose changes finish one at a time, or in a batch this run took in
            // whole. A batch of this run that failed part way is neither.
            return in == batch || in <= tookIn;
        }
        return in <= takenIn.computeIfAbsent(by, stores::batchesTakenIn);
    }

    /** {@code row} as the mirror keeps it: carrying the batch that wrote it, which is this one. */
    private Map<String, Object> stamped(Map<String, Object> row) {
        Map<String, Object> stamped = new LinkedHashMap<>(row);
        stamped.put(WRITTEN_IN, writer + ':' + batch);
        return stamped;
    }

    /**
     * A name no other run is going to take: sixty-four bits of a random UUID. Short on purpose, because
     * every mirrored row carries it.
     */
    private static String newWriter() {
        UUID random = UUID.randomUUID();
        return Long.toUnsignedString(random.getMostSignificantBits() ^ random.getLeastSignificantBits(),
                Character.MAX_RADIX);
    }

    /**
     * A change on a side nothing is driven from. Nothing about it can be published on its own: what it
     * means is that some set of already-published rows is now wrong, and that set is what the reverse
     * index names.
     *
     * <p>An insert queues work too, and that is the case a matching-only index cannot serve. A fact row
     * that found no dimension row was published with nulls; when the dimension row finally arrives
     * those rows are supposed to become matches, and they can only be found again because they were
     * written into the bucket when they missed.
     */
    private void absorbDimension(Dimension dimension, Envelope event, String owner) {
        Map<String, Object> after = event.after();
        Map<String, Object> before = event.before();
        String was = before == null ? null : keyOfDimensionRow(before, dimension);
        String now = after == null ? null : keyOfDimensionRow(after, dimension);
        boolean keyMoved = !Objects.equals(was, now);

        if (was != null && keyMoved && (owner == null || owner.equals(was))) {
            String previousIdentity = identityOfDimensionRow(before, dimension);
            if (stores.removeDimensionRow(dimension.source(), was, dimension.rowKeyColumns(), previousIdentity)) {
                queueRecompute(dimension, was, event.ts(), event.positions());
            }
        }
        if (after == null || now == null || (owner != null && !owner.equals(now))) {
            // A dimension row whose join key holds a null matches nothing, by the same rule that makes
            // a null key on the other side match nothing. Keeping it would give it a bucket no fact row
            // can ever name.
            return;
        }
        Map<String, Object> replaced = stores.putDimensionRow(dimension.source(), now, after);
        String arrivedIdentity = identityOfDimensionRow(after, dimension);
        String replacedIdentity = replaced == null ? null : identityOfDimensionRow(replaced, dimension);
        if (arrivedIdentity != null && replacedIdentity != null
                && !arrivedIdentity.equals(replacedIdentity)) {
            // A second row under one key: the row just replaced is unreachable from here on, and every
            // fact row under the key now joins to this one. Said rather than repaired - holding both
            // would move dimension state, output cardinality and row identity together - so what this
            // removes is only the silence, which is the half that makes a short target look correct.
            //
            // Identity comes from the source's declared row key rather than the envelope's shape or the
            // rest of the row. A changed replay and an update with no before image are still the same
            // row; an update of a previously displaced row and a key-moving update can still replace a
            // different one. Whole-row equality gets both directions wrong, and where no source key is
            // declared there is no sound way to distinguish them, so no claim is made.
            displaced.displaced(dimension.source(), now);
        }
        if (keyMoved || publishedValuesDiffer(dimension, before, after)) {
            queueRecompute(dimension, now, event.ts(), event.positions());
        }
    }

    /**
     * Whether this edit can alter a single byte of what is published for the rows under this key.
     *
     * <p><b>This is the filter that decides how often the expensive thing happens at all</b>, and it is
     * worth more than making the expensive thing faster. A dimension key with a million fact rows under
     * it means a million rows rebuilt and written - a minute or more, during which the target holds half
     * the old value and half the new one while the job reports itself healthy. Real workloads edit
     * customers constantly and most of those edits touch an address, a phone number or a timestamp this
     * join never publishes; without this, every one of them buys that minute.
     *
     * <p>Two of the tests it was specified as are one comparison here, because they are the same
     * question asked twice: whether the columns intersect at all, and whether the values under the
     * intersection actually differ. Comparing the published columns alone answers both, and costs one
     * pass over a handful of names rather than a set intersection followed by a second pass.
     *
     * <p>An absent before image reads as a difference. A connector that reports only key columns leaves
     * every other one looking null, so this errs towards rebuilding - which costs time, where the other
     * direction costs a target row that stays wrong with nothing reporting it.
     */
    private boolean publishedValuesDiffer(Dimension dimension, Map<String, Object> before,
            Map<String, Object> after) {
        if (before == null) {
            return true;
        }
        for (String column : dimension.outputColumns()) {
            if (!Objects.equals(before.get(column), after.get(column))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Queues the rebuild of one bucket, unless nothing points at it.
     *
     * <p>Loading a dimension table before any fact rows arrive is the ordinary way a pipeline starts,
     * and every one of those rows would otherwise queue a walk of a bucket that does not exist. The
     * check is one look at the index, against a walk that is skipped.
     */
    private void queueRecompute(Dimension dimension, String dimensionKey, long ts,
            Map<String, ChainPosition> positions) {
        int pages = stores.indexPageCount(dimension.source(), dimensionKey);
        if (pages == 0) {
            return;
        }
        pending.add(new Recompute(dimension, dimensionKey, 0, 0, ts,
                estimateRows(dimension.source(), dimensionKey, pages), positions));
    }

    /**
     * About how many fact rows one dimension key holds, read off the index rather than counted.
     *
     * <p>Counting exactly would mean walking every page before walking them again to rebuild, which
     * doubles the cost of the thing being reported on. The first page's size is the page size wherever
     * there is more than one page, so the product is an upper bound; where there is only one page it is
     * the exact count, which is the small fan-out - the case where being wrong would show most.
     */
    private long estimateRows(String source, String dimensionKey, int pages) {
        int first = stores.indexPage(source, dimensionKey, 0).size();
        return pages == 1 ? first : (long) pages * first;
    }

    /**
     * Pushes queued work until the sink refuses or there is none left.
     *
     * @return whether nothing is left to send
     */
    public boolean drain(JoinSink sink) {
        return drainUpdates(update -> sink.offer(update.event()));
    }

    /** Carries the fact identity to final projection without adding a column to the user's row. */
    public boolean drainUpdates(Predicate<JoinUpdate> sink) {
        while (!pending.isEmpty()) {
            Work work = pending.peek();
            if (work instanceof Row row) {
                if (!sink.test(row.update())) {
                    return false;
                }
                pending.poll();
                continue;
            }
            Recompute recompute = (Recompute) work;
            if (!advance(recompute, sink)) {
                return false;
            }
            pending.poll();
        }
        return true;
    }

    /**
     * Walks what is left of one bucket, a page at a time, re-reading each fact row as it emits it.
     * Returns false when the sink refused, having written down where to carry on from - the page and
     * the position within it, so nothing is sent twice and nothing is skipped.
     */
    private boolean advance(Recompute recompute, Predicate<JoinUpdate> sink) {
        Dimension dimension = recompute.dimension();
        String source = dimension.source();
        String dimensionKey = recompute.dimensionKey();
        // Reported from the walk because the walk is what has the number: measuring it anywhere else
        // would mean reading a bucket to find out how large it is, which is the cost it warns about.
        gauge.bucketWalked(source, dimensionKey, stores.indexPageCount(source, dimensionKey));
        // Before a single row of this pass goes out, so that a rebuild is visible from its start rather
        // than from whenever the first page happens to finish.
        gauge.recomputing(source, dimensionKey, recompute.done(), recompute.expected());
        while (true) {
            // Read once and used by both the test and the gather below. These sat back to back with
            // nothing between them, so the second could only ever answer what the first just had -
            // while costing another walk of the bucket, which on the cold layer ends in a trip that is
            // certain to find nothing. Still read per pass rather than once: a bucket may grow while
            // it is being walked, and the pass after has to see the pages that arrived.
            int pages = stores.indexPageCount(source, dimensionKey);
            if (recompute.page() >= pages) {
                break;
            }
            // Several pages at a time, not one. A page is sized by what one stored entry may hold; a
            // read is answered by every partition the keys fall across, each asking the layer beneath
            // for its own share. A read the size of a page is therefore a handful of keys per partition
            // - measured, one key per call on a small enough page - which is the key-at-a-time read
            // wearing the batch's name. Reading far more keys than there are partitions is what turns
            // it back into a batch.
            int through = recompute.page();
            // The keys this read is about to ask for, kept so that what it answers can be told apart
            // from what it was never asked. A page walked below may have grown since it was read here.
            Set<String> gathered = new LinkedHashSet<>();
            while (through < pages && gathered.size() < keysPerRead) {
                gathered.addAll(stores.indexPage(source, dimensionKey, through));
                through++;
            }
            Map<String, Map<String, Object>> rows = stores.factsUnder(gathered);
            while (recompute.page() < through) {
                if (!emit(recompute, dimension, rows, gathered, sink)) {
                    return false;
                }
            }
        }
        // The walk is over, so what it reached takes the place of the estimate it set out with.
        // That estimate is an upper bound - the last page is partial in every case but the exactly
        // divisible one, and entries dropped as stale are never sent - so leaving it standing reports
        // a rebuild that has finished as one stopped a page short, for ever, which is the single
        // reading this pair exists to rule out. Where the reporting threshold is applied, this last
        // call is filtered out for a rebuild whose true count falls below a threshold its estimate
        // cleared; the estimate is at most one page high, so that is a band one page wide just under
        // the threshold, and those rebuilds keep the short pair.
        gauge.recomputing(source, dimensionKey, recompute.done(), recompute.done());
        return true;
    }

    /**
     * Walks what is left of one page, emitting from {@code rows} - which was read for this page and
     * several after it. Returns false when the sink refused, leaving the bookmark where it stopped.
     *
     * <p><b>{@code asked} is what {@code rows} was read for, and the two are separate arguments because
     * a batch read answers only about what it was given.</b> The page is read again here rather than
     * carried from the gather, so it may name keys that read never carried; absent from {@code rows}
     * then means "nobody asked", not "the row is gone", and the two need opposite handling. The same
     * distinction is what {@link #mirrored} draws between a primed key holding null and a key that was
     * never primed.
     */
    private boolean emit(Recompute recompute, Dimension dimension,
            Map<String, Map<String, Object>> rows, Set<String> asked, Predicate<JoinUpdate> sink) {
        List<String> factKeys =
                stores.indexPage(dimension.source(), recompute.dimensionKey(), recompute.page());
        List<String> stale = new ArrayList<>();
        while (recompute.at() < factKeys.size()) {
            String factKey = factKeys.get(recompute.at());
            Map<String, Object> factRow = rows.get(factKey);
            if (factRow == null && !asked.contains(factKey)) {
                // This key joined the page after the batch read was taken. It is the ordinary shape of
                // a run rather than an oddity: the fact edge and the dimension edge are partitioned by
                // different keys, so the instance taking a fact row in is never the one rebuilding its
                // dimension row, and a first load reaches a dimension row with its fact rows still
                // arriving. A read that was never asked for a key says nothing about whether the row is
                // there, while the branch below reads absence as gone - and that costs the row its
                // index entry for good, because nothing ever adds one back: a fact row already in the
                // mirror re-arriving finds its dimension key unchanged and appends nothing. The row
                // then keeps whatever it was last published with, and every later change to this
                // dimension row walks past it, with the job running and nothing reported.
                factRow = stores.fact(factKey);
            }
            // The index is derived; the fact row's own foreign key is the truth. A bucket may name a
            // row that has gone or that now points elsewhere - emitting either would publish it
            // against a dimension row it has nothing to do with, and the row would look ordinary.
            if (factRow == null
                    || !recompute.dimensionKey().equals(dimensionKeyIn(factRow, dimension))) {
                stale.add(factKey);
                recompute.at(recompute.at() + 1);
                continue;
            }
            Envelope event = rowEvent(factRow, recompute.ts(), false);
            if (event == null) {
                // This row does not qualify any more - an inner join whose dimension row has gone.
                // Having no row to send is not the same as having nothing to do: it was published
                // while it did qualify, so leaving it alone means the target keeps a row the join no
                // longer produces, and that row looks exactly like the join's own output because a
                // moment ago it was. A removal goes out whether or not this particular row was ever
                // published, which is the trade the removal path already makes: a no-op at an
                // idempotent sink, against a row that otherwise stays for ever.
                event = rowEvent(factRow, recompute.ts(), true);
            }
            if (!sink.test(new JoinUpdate(factKey, event.withPositions(recompute.positions)))) {
                // Nothing has been removed yet, so the entries found stale on this pass are simply
                // found again on the next one. Removing them mid-walk would move the positions the
                // bookmark below is written in.
                return false;
            }
            recompute.at(recompute.at() + 1);
            recompute.done(recompute.done() + 1);
        }
        gauge.recomputing(dimension.source(), recompute.dimensionKey(), recompute.done(),
                recompute.expected());
        // Dropped once the page is done rather than as they are found: a removal compacts the page,
        // and compacting the list being walked is how a walk skips entries. Dropping them at all is
        // what keeps a bucket from growing for ever under a key nobody ever changes.
        for (String gone : stale) {
            indexRemove(dimension.source(), recompute.dimensionKey(), gone);
        }
        recompute.page(recompute.page() + 1);
        recompute.at(0);
        return true;
    }

    /**
     * How many fact keys one read gathers before it goes out. Far more than the substrate's partition
     * count, because a read is split across the partitions its keys fall in and each of those asks the
     * layer beneath separately: a read smaller than the partition count is a call per key by another
     * name. Pages are gathered until this is reached, so a page's size and a read's size stay two
     * numbers rather than one.
     */
    static final int DEFAULT_KEYS_PER_READ = 8_000;

    /**
     * How many long buckets a driver remembers a page for. Only a bucket of more than one page - more
     * than a thousand fact rows under one dimension key, at the default page size - is remembered at
     * all, so this covers a load with a thousand such keys in well under a megabyte.
     */
    static final int BUCKETS_REMEMBERED = 1_024;

    /**
     * The column a mirrored fact row carries the batch that wrote it under, as the writer and the
     * batch's number. No source column can be called this: it begins with the null character, which no
     * database takes in a column name, so it never meets a column of the row and no published value is
     * ever computed from it.
     */
    static final String WRITTEN_IN = "\u0000writtenIn";

    /** Queues the published row for {@code factRow}, or its removal. */
    private void queueRow(Map<String, Object> factRow, long ts, boolean removed,
            Map<String, ChainPosition> positions) {
        if (factRow == null) {
            return;
        }
        Envelope event = rowEvent(factRow, ts, removed);
        if (event != null) {
            pending.add(new Row(new JoinUpdate(factKeyOf(factRow), event.withPositions(positions))));
        }
    }

    /**
     * The published event for one fact row, or null where this join publishes no row for it - an inner
     * join whose dimension row is missing. A removal is published whatever the match, because a row
     * that never existed being removed is a no-op at an idempotent sink, while a row that did exist and
     * is not removed stays for ever.
     */
    Envelope rowEvent(Map<String, Object> factRow, long ts, boolean removed) {
        Map<String, Map<String, Object>> sources = new HashMap<>();
        sources.put(factSource, factRow);
        for (Dimension dimension : dimensions) {
            String key = dimensionKeyIn(factRow, dimension);
            Map<String, Object> dimensionRow =
                    key == null ? null : stores.dimensionRow(dimension.source(), key);
            if (dimensionRow == null && dimension.kind() == JoinKind.INNER && !removed) {
                return null;
            }
            sources.put(dimension.source(), dimensionRow);
        }
        Map<String, Object> row = new LinkedHashMap<>();
        Map<String, Map<String, Object>> logical = null;
        for (OutputField field : plan.outputFields()) {
            // Share one logical view across computed expressions.
            var column = JoinProjection.directColumn(plan, field.from());
            boolean computed = column == null && field.from() instanceof Expr.Call;
            if (computed && logical == null) {
                logical = new HashMap<>();
                for (var source : sources.entrySet()) {
                    logical.put(source.getKey(), ConvertedValue.unwrapRow(source.getValue()));
                }
            }
            var value = Expressions.evaluate(field.from(), computed ? logical : sources);
            // A direct column keeps its source metadata only while coercion leaves its value intact.
            if (column != null && !Expressions.preservesColumnCarrier(field.type(), field.type())) {
                var raw = ConvertedValue.unwrap(value);
                // An unsigned source column can exceed the signed range of its INT64 declaration.
                var projected = field.type() == io.tapstate.core.common.TapstateType.INT64
                        && io.tapstate.spi.sink.internal.SourceNumbers.preserveInteger(raw)
                        ? raw : Expressions.coerce(raw, field.type());
                row.put(field.name(), Objects.equals(raw, projected) ? value : projected);
            } else {
                row.put(field.name(), Expressions.coerce(value, field.type()));
            }
        }
        return removed ? Envelope.delete(ts, outputStream, row, null)
                : Envelope.insert(ts, outputStream, row, null);
    }

    /** Drops a fact row from the mirror and from every bucket it was named in. */
    private void forget(String factKey, Map<String, Object> factRow) {
        for (Dimension dimension : dimensions) {
            String key = dimensionKeyIn(factRow, dimension);
            if (key != null) {
                indexRemove(dimension.source(), key, factKey);
            }
        }
        dropPrimed(factKey);
        stores.removeFact(factKey);
    }

    /**
     * Removes one record of {@code factKey} from a bucket, and what the read ahead says about it there,
     * so a later change to that key in the same batch asks the store again. Every removal this driver
     * makes comes through here, for the reason {@link #dropPrimed} is called wherever the mirror is
     * written: the read ahead then never holds a row this driver has dropped.
     */
    private void indexRemove(String source, String dimensionKey, String factKey) {
        Bucket bucket = new Bucket(source, dimensionKey);
        Map<String, Integer> readAhead = named.get(bucket);
        if (readAhead != null) {
            readAhead.remove(factKey);
        }
        Set<String> nowhere = unnamed.get(bucket);
        if (nowhere != null) {
            nowhere.remove(factKey);
        }
        stores.indexRemove(source, dimensionKey, factKey);
    }

    private Dimension dimensionNamed(String source) {
        for (Dimension dimension : dimensions) {
            if (dimension.source().equals(source)) {
                return dimension;
            }
        }
        return null;
    }

    /** Which dimension key this fact row points at, or null where its key holds a null. */
    private String dimensionKeyIn(Map<String, Object> factRow, Dimension dimension) {
        return keyOf(factRow, dimension.factColumns());
    }

    /** Which key this dimension row is filed under, or null where its key holds a null. */
    private String keyOfDimensionRow(Map<String, Object> row, Dimension dimension) {
        return keyOf(row, dimension.dimensionColumns());
    }

    /** The stable identity declared by this dimension source, or null where none can be established. */
    private String identityOfDimensionRow(Map<String, Object> row, Dimension dimension) {
        return dimension.rowKeyColumns().isEmpty() ? null : keyOf(row, dimension.rowKeyColumns());
    }

    private String factKeyOf(Map<String, Object> row) {
        String key = keyOf(row, factKeyColumns);
        if (key == null) {
            throw new IllegalArgumentException(
                    "a fact row arrived with a null in its own key, so it cannot be filed at all");
        }
        return key;
    }

    /**
     * The one name a set of column values is matched by, or null where any of them is null. Null being
     * a refusal rather than a value is SQL's rule and it is load-bearing here: a hash table treats null
     * as an ordinary key and cheerfully matches every such row with every other, which is a fan-out
     * made of rows that should not have matched at all.
     */
    private static String keyOf(Map<String, Object> row, List<String> columns) {
        return JoinKeys.nameOf(row, columns);
    }

    /**
     * The dimensions this plan joins on, outermost last.
     *
     * <p>Two shapes are refused rather than half-handled, and both would otherwise publish rows that
     * look ordinary: a join whose right side is itself a join (a chain of dimensions, where a change to
     * the far one has to travel through the near one to find its fact rows), and a join keyed on
     * anything but the driving source (the same problem written differently).
     */
    /** Old bucket and row identity columns required to withdraw a dimension row. */
    public static Map<String, List<String>> oldDimensionKeys(JoinPlan plan, Map<String, List<String>> rowKeys) {
        var result = new LinkedHashMap<String, List<String>>();
        for (var dimension : compile(plan, rowKeys)) {
            var columns = new LinkedHashSet<>(dimension.dimensionColumns());
            columns.addAll(dimension.rowKeyColumns());
            result.put(dimension.source(), List.copyOf(columns));
        }
        return Map.copyOf(result);
    }

    private static List<Dimension> compile(JoinPlan plan,
            Map<String, List<String>> dimensionRowKeyColumns) {
        List<Dimension> collected = new ArrayList<>();
        collect(plan, plan.from(), dimensionRowKeyColumns, collected);
        return List.copyOf(collected.reversed());
    }

    private static void collect(JoinPlan plan, JoinTree node, Map<String, List<String>> dimensionRowKeyColumns,
            List<Dimension> into) {
        if (node instanceof JoinTree.Source) {
            return;
        }
        JoinTree.Join join = (JoinTree.Join) node;
        if (!(join.right() instanceof JoinTree.Source right)) {
            throw new IllegalArgumentException(
                    "this join carrier reads one dimension per join, and this one joins onto a join");
        }
        if (join.hasUncapturedCondition()) {
            throw new IllegalArgumentException("this join's condition holds more than the equalities "
                    + "it was compiled to, so matching on those alone would publish rows that should "
                    + "not exist");
        }
        List<String> factColumns = new ArrayList<>();
        List<String> dimensionColumns = new ArrayList<>();
        for (JoinTree.KeyPair pair : join.on()) {
            if (!pair.left().source().equals(plan.factSource().name())) {
                throw new IllegalArgumentException("this join carrier matches every dimension against "
                        + "the driving source, and '" + right.name() + "' is matched against '"
                        + pair.left().source() + "'");
            }
            factColumns.add(pair.left().column());
            dimensionColumns.add(pair.right().column());
        }
        if (factColumns.isEmpty()) {
            throw new IllegalArgumentException(
                    "'" + right.name() + "' is joined on nothing, which is every row against every row");
        }
        into.add(new Dimension(right.name(), join.kind(), List.copyOf(factColumns),
                List.copyOf(dimensionColumns),
                List.copyOf(dimensionRowKeyColumns.getOrDefault(right.name(), List.of())),
                plan.outputColumns(right.name())));
        collect(plan, join.left(), dimensionRowKeyColumns, into);
    }

    /**
     * One source joined onto the driving one: the columns either side is matched by, and the columns
     * of it any published value is computed from.
     *
     * <p>The last of those is not the same as the columns it is read for, and the difference is what
     * makes the admission filter able to discard anything: a join key is read and routinely never
     * published, so a filter asking about read columns would find every edit relevant.
     */
    private record Dimension(String source, JoinKind kind, List<String> factColumns,
            List<String> dimensionColumns, List<String> rowKeyColumns,
            java.util.Set<String> outputColumns) {
    }

    /** One bucket of the reverse index: a dimension source and one of its keys. */
    private record Bucket(String source, String dimensionKey) {
    }

    /**
     * How far looking up rows in one bucket has got: which of them no page has named yet, and how far
     * the walk in the order they arrived has gone.
     */
    private static final class Search {

        /** Each fact key looked up, in the order its row arrived, with its place in that order. */
        private final Map<String, Integer> arrived = new LinkedHashMap<>();

        /** The keys no page has been found naming yet. */
        private final Set<String> left;

        /** The page the walk starts on: the one the bucket's last rows were found on. */
        private final int from;

        /** The last page the walk asked about. */
        private int reached;

        /** Whether the walk goes on to the page after the one it reached. */
        private boolean walking = true;

        /** The last page the walk found rows on in the order they arrived, or -1 where it found none. */
        private int inOrder = -1;

        /** The latest place in the order of arrival among the rows the walk found in order. */
        private int latest = -1;

        private Search(Set<String> factKeys, int from) {
            for (String factKey : factKeys) {
                arrived.put(factKey, arrived.size());
            }
            this.left = new LinkedHashSet<>(factKeys);
            this.from = from;
            this.reached = from;
        }

        /**
         * Takes in what the page the walk just asked about named, and settles whether the walk goes on:
         * while rows are left and the page named some of them, each arriving after every row a page
         * before it named. The first page may name none, because a batch may start where the one before
         * it ended a page.
         */
        private void walked(Set<String> found, boolean pastTheFirst) {
            left.removeAll(found);
            if (found.isEmpty()) {
                walking = !pastTheFirst;
                return;
            }
            int earliest = Integer.MAX_VALUE;
            int last = -1;
            for (String factKey : found) {
                int place = arrived.get(factKey);
                earliest = Math.min(earliest, place);
                last = Math.max(last, place);
            }
            if (earliest < latest) {
                // A row this page names arrived before one a page before it named: the rows are not
                // arriving in the order they were written, so this page says nothing about where the
                // rest are, or where the next batch's rows will be.
                walking = false;
                return;
            }
            latest = last;
            inOrder = reached;
            walking = !left.isEmpty();
        }
    }

    private sealed interface Work permits Row, Recompute {
    }

    /** One published row waiting for the sink to take it. */
    private record Row(JoinUpdate update) implements Work {
    }

    /**
     * A bucket that has to be walked, and how far the walk has got. Mutable because it is exactly the
     * bookmark a refusal leaves behind: a sink that stops taking rows part way through a million-row
     * fan-out must be able to be offered the rest, in order, without the ones already sent.
     */
    private static final class Recompute implements Work {

        private final Dimension dimension;
        private final String dimensionKey;
        private final long ts;
        private final long expected;
        private final Map<String, ChainPosition> positions;
        private int page;
        private int at;
        private long done;

        private Recompute(Dimension dimension, String dimensionKey, int page, int at, long ts,
                long expected, Map<String, ChainPosition> positions) {
            this.dimension = dimension;
            this.dimensionKey = dimensionKey;
            this.page = page;
            this.at = at;
            this.ts = ts;
            this.expected = expected;
            this.positions = positions;
        }

        /** About how many rows this rebuild has to send - an estimate, never a count. */
        private long expected() {
            return expected;
        }

        /** How many it has sent. Rows dropped as stale are not sent, so they are not counted. */
        private long done() {
            return done;
        }

        private void done(long done) {
            this.done = done;
        }

        private Dimension dimension() {
            return dimension;
        }

        private String dimensionKey() {
            return dimensionKey;
        }

        private long ts() {
            return ts;
        }

        private int page() {
            return page;
        }

        private void page(int page) {
            this.page = page;
        }

        private int at() {
            return at;
        }

        private void at(int at) {
            this.at = at;
        }
    }
}
