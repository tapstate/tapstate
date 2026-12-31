package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.ChainPosition;
import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A word to one document that a row it points at has changed, and nothing more.
 *
 * <p>It carries no fields, because it is not a change to the document: what the document should now show
 * is read where it is rendered, out of the namespace the edited row was just filed in. Sending the row
 * itself would put a second copy of it in flight and, where the same row is pointed at from a thousand
 * documents, a thousand of them.
 *
 * <p>{@code key} is the identity of the level doing the pointing, not of the row that changed - it is what
 * the edge is partitioned by, so the word lands on the instance already holding that level, and from there
 * climbs to the document exactly as that level's own rows do. {@code ts} is the edited row's time, so a
 * document redrawn because of it is stamped from the change that caused it rather than from the epoch.
 *
 * <p>{@code positions} is where the edit sat on its own chains. It ordinarily reaches a sink inside the
 * documents this wakes: allowing a frontier past before those documents have gone would leave a change
 * that is neither delivered nor replayable, and every document pointing at that row silently stale after
 * a restart. The first filing already present in a completed document is the exception; its position
 * travels on alone because sending that same document again is exactly what its mark prevents.
 *
 * <p><b>{@code onlyIfWaiting} separates two words that would otherwise be one.</b> An edit to a row is
 * news to every document naming it, and every one of them is drawn again whatever state it was in. The
 * other word says only that a row is already filed, sent when something registers as pointing at a row
 * that arrived before it - and a document that resolved that row on its own has nothing to learn from it.
 * Sent as an edit, it draws and sends every one of those documents a second time: measured over two
 * hundred, that is twice the records downstream and two and a half times the reach into this vertex's own
 * state, on the ordinary path where nothing was ever waiting. So it is marked: a document already emitted
 * complete needs no further copy, while a persisted missing object can still need completion after restart.
 *
 * <p><b>{@code firstFiling} identifies the one edit a document can already have rendered before its word
 * arrives.</b> The row is written before this word is queued, while the root and this word travel on
 * separate edges. A root crossing between those two moments reads the new row and sends the complete
 * document; drawing it again when the queued word arrives produces the same document twice. Later edits
 * cannot take that path: the previously sent document contains the earlier filed value, so each of them
 * still redraws it. The mark follows the word through every level so the assembler can tell the two apart.
 */
public record NestTouch(Object key, long ts, Map<String, ChainPosition> positions,
        boolean onlyIfWaiting, boolean firstFiling, boolean last)
        implements Serializable {

    /** A registration is a copy of a parent input whose own assembly carries the checkpoint. */
    public NestTouch(Object key, long ts, Map<String, ChainPosition> positions,
            boolean onlyIfWaiting, boolean firstFiling) {
        this(key, ts, positions, onlyIfWaiting, firstFiling, !onlyIfWaiting);
    }

    public NestTouch {
        Objects.requireNonNull(key, "key");
        positions = Collections.unmodifiableMap(new LinkedHashMap<>(positions));
    }

    /** The same word, addressed to the level above. */
    public NestTouch routedBy(Object key) {
        return new NestTouch(key, ts, positions, onlyIfWaiting, firstFiling, last);
    }
}
