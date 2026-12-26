package io.tapstate.runtime.engine.join;

import io.tapstate.core.event.Envelope;
import io.tapstate.core.sql.Expr;
import io.tapstate.core.sql.JoinPlan;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Refreshes a join's output after changes from different source partitions meet at the fact key.
 * A projected row can wait in one processor's outbox while another publishes a newer match. The
 * arrival is therefore a request to publish the current row, not an image that may overwrite it.
 */
public final class JoinProjection {
    private final JoinStores stores;
    private final JoinDriver projector;

    public JoinProjection(JoinPlan plan, List<String> factKeys, String stream, JoinStores stores) {
        this.stores = stores;
        this.projector = new JoinDriver(plan, factKeys, stream, stores);
    }

    /** A direct selection from an OR join is lowered to a choice between the
     * same column on the declared source and its synthetic alternatives. */
    public static Expr.Column directColumn(JoinPlan plan, Expr expression) {
        if (expression instanceof Expr.Column column) return column;
        if (!(expression instanceof Expr.Call call) || !"CASE".equals(call.operator())) return null;
        var args = call.arguments();
        int branches = (args.size() - 1) / 2;
        if (branches < 1 || !(args.get(branches) instanceof Expr.Column first)
                || !(args.getLast() instanceof Expr.Column last)) return null;
        for (int i = branches + 1; i < args.size(); i++) {
            if (!(args.get(i) instanceof Expr.Column next) || !next.ref().column().equals(first.ref().column()))
                return null;
        }
        for (var source : plan.from().sources()) {
            if (source.name().equals(last.ref().source()) && first.ref().source().equals(source.alternativeOf()))
                return first;
        }
        return null;
    }

    /** One mirror read per delivery, including missing facts that must now be deleted. */
    public List<Envelope> refresh(List<JoinUpdate> arrivals) {
        List<String> keys = arrivals.stream().map(JoinUpdate::factKey).toList();
        Map<String, Map<String, Object>> facts = stores.factsUnder(new LinkedHashSet<>(keys));
        List<Envelope> result = new ArrayList<>(arrivals.size());
        for (int i = 0; i < arrivals.size(); i++) {
            Envelope arrival = arrivals.get(i).event();
            Map<String, Object> fact = facts.get(keys.get(i));
            if (fact == null) {
                Map<String, Object> old = arrival.after() != null ? arrival.after() : arrival.before();
                result.add(Envelope.delete(arrival.ts(), arrival.src(), old, null)
                        .withPositions(arrival.positions()));
                continue;
            }
            Envelope current = projector.rowEvent(fact, arrival.ts(), false);
            Envelope refreshed = current != null ? current : projector.rowEvent(fact, arrival.ts(), true);
            // Refreshing the image does not change which source changes this delivery must confirm.
            result.add(refreshed.withPositions(arrival.positions()));
        }
        return result;
    }

}
