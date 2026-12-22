package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * A bucket is a contiguous run of numbered pages. The single writer freezes registration
 * while a cursor is open. An empty interior page keeps its successors reachable on replay.
 */
final class NestReferencePages {
    static final int ROWS = 128;
    static final int BYTES = 256 * 1024;
    static final int READ_WIDTH = 16;
    private final NestStore<Set<Object>> store;

    /** A split bucket must check its tail for duplicates, even after removals free head space. */
    static final class Split extends LinkedHashSet<Object> {
        private static final long serialVersionUID = 1L;
        Split(Collection<?> values) { super(values); }
    }

    static boolean fits(Set<?> page) {
        return page.size() <= ROWS && page.stream().mapToLong(NestReferencePages::weight).sum() <= BYTES;
    }

    NestReferencePages(NestStore<Set<Object>> store) {
        this.store = store;
    }

    private static NestLookup.At next(NestLookup.At at) {
        return NestLookup.bucketKey(at.referenced(), Math.addExact(at.bucket(), NestLookup.BUCKETS));
    }

    void addAll(Map<Object, Set<Object>> additions) {
        if (additions.size() == 1 && store instanceof MapNestStore<?> map) {
            var only = additions.entrySet().iterator().next();
            if (map.addToHead(only.getKey(), only.getValue())) return;
        }
        var writes = new LinkedHashMap<Object, Set<Object>>();
        var keys = List.copyOf(additions.keySet());
        for (int i = 0; i < keys.size(); i += READ_WIDTH) {
            var batch = keys.subList(i, Math.min(i + READ_WIDTH, keys.size()));
            var heads = store.loadAll(batch);
            for (var key : batch) {
                var at = (NestLookup.At) key;
                var held = heads.get(key);
                var pending = new LinkedHashSet<>(additions.get(key));
                if (held != null) {
                    pending.removeAll(held);
                    if (pending.isEmpty()) continue;
                    var tail = next(at);
                    for (var page = held instanceof Split ? store.load(tail) : null; page != null; page = store.load(tail)) {
                        pending.removeAll(page);
                        tail = next(tail);
                    }
                }
                while (!pending.isEmpty()) {
                    var page = held == null ? new LinkedHashSet<>() : new LinkedHashSet<>(held);
                    int bytes = page.stream().mapToInt(NestReferencePages::weight).sum();
                    var delta = new LinkedHashSet<>();
                    for (var it = pending.iterator(); it.hasNext() && page.size() + delta.size() < ROWS;) {
                        Object member = it.next();
                        int size = weight(member);
                        if (size > BYTES) throw new TapstateException(IoError.DOCUMENT_TOO_LARGE,
                                Map.of("id", "Nest membership"), null);
                        if (size > BYTES - bytes) break;
                        bytes += size;
                        delta.add(member);
                        it.remove();
                    }
                    if (at.bucket() < NestLookup.BUCKETS && (!pending.isEmpty() || held instanceof Split)) {
                        if (!delta.isEmpty() || !(held instanceof Split)) {
                            page.addAll(delta);
                            store.save(at, new Split(page));
                        }
                    } else if (!delta.isEmpty()) writes.put(at, delta);
                    if (!pending.isEmpty()) {
                        // Publish the predecessor first. A partial write can be replayed by set union.
                        flush(writes);
                        at = next(at);
                        held = store.load(at);
                    }
                }
            }
        }
        flush(writes);
    }

    private void flush(Map<Object, Set<Object>> writes) {
        if (!writes.isEmpty()) {
            store.addAll(writes);
            writes.clear();
        }
    }

    private static int weight(Object member) {
        return 1 + NestStateEncoding.encodeRoute(member).length;
    }

    void remove(NestLookup.At at, Object member) {
        NestLookup.At lastLive = null;
        for (var page = store.load(at); page != null; page = store.load(at)) {
            if (page.contains(member)) {
                if (page instanceof Split && store.load(next(at)) != null) {
                    var remaining = new Split(page);
                    remaining.remove(member);
                    store.save(at, remaining);
                } else if (page.size() > 1) store.remove(at, member);
                else if (store.load(next(at)) != null) store.save(at, Set.of());
                else {
                    store.remove(at);
                    while (at.bucket() >= NestLookup.BUCKETS) {
                        at = NestLookup.bucketKey(at.referenced(), at.bucket() - NestLookup.BUCKETS);
                        if (at.equals(lastLive)) break;
                        store.remove(at);
                    }
                }
                return;
            }
            if (!page.isEmpty()) lastLive = at;
            at = next(at);
        }
    }

    /** Keep just a count and a page range per bucket, even if every member hashes to one bucket. */
    Map<List<Object>, Range> count(Collection<List<Object>> keys) {
        var result = new LinkedHashMap<List<Object>, Range>();
        var pending = new ArrayList<Object>();
        for (var key : keys) result.put(key, new Range());
        for (int i = 0; i < NestLookup.BUCKETS; i++) {
            for (var key : keys) pending.add(NestLookup.bucketKey(key, i));
        }
        while (!pending.isEmpty()) {
            var more = new ArrayList<Object>();
            for (int i = 0; i < pending.size(); i += READ_WIDTH) {
                var batch = pending.subList(i, Math.min(i + READ_WIDTH, pending.size()));
                store.loadAll(batch).forEach((key, page) -> {
                    var at = (NestLookup.At) key;
                    var range = result.get(at.referenced());
                    range.count += page.size();
                    range.pages[at.bucket() % NestLookup.BUCKETS]++;
                    if (page instanceof Split || at.bucket() >= NestLookup.BUCKETS) more.add(next(at));
                });
            }
            pending = more;
        }
        return result;
    }

    static final class Range {
        private final int[] pages = new int[NestLookup.BUCKETS];
        private long count;
        long count() { return count; }
    }

    Iterator<Object> members(List<Object> key, Range range) {
        return new Iterator<>() {
            private int bucket;
            private int page;
            private Iterator<Object> members = Collections.emptyIterator();

            @Override public boolean hasNext() {
                while (!members.hasNext() && bucket < NestLookup.BUCKETS) {
                    if (page == range.pages[bucket]) {
                        bucket++;
                        page = 0;
                    } else {
                        var at = NestLookup.bucketKey(key, bucket + page++ * NestLookup.BUCKETS);
                        var held = store.load(at);
                        if (held == null) throw NestStateEncoding.unreadable("Nest", "membership-page");
                        members = held.iterator();
                    }
                }
                return members.hasNext();
            }

            @Override public Object next() {
                if (!hasNext()) throw new NoSuchElementException();
                return members.next();
            }
        };
    }
}
