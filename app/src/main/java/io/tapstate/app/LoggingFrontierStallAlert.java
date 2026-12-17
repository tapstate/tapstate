package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.FrontierStall;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.scheduler.FrontierStallAlert;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Says that a chain's durable position has stopped moving for too long, and later that it is moving again.
 *
 * <p>This is the whole of the signal. A pipeline with a pinned chain goes on running with a zero error
 * count, short queues and its usual throughput — it may be busily processing every other chain it has —
 * while the source keeps its log from the pinned position onwards. Nothing fails when the log finally
 * rotates past it either: the pipeline simply cannot resume any more, and neither can anything else
 * mining the same chain. Nobody is going to notice this by watching, so it is said.
 *
 * <p>A measured distance identifies which end of the pipeline needs attention. Zero means the frontier
 * reached its bound. When the distance is unmeasured, both the gap and the cause are reported as unknown.
 *
 * <p>The crossing is coded and the recovery is not, because there is no severity that means "this is
 * fine" and dressing an all-clear as a warning would be worse than not coding it. The recovery names the
 * code anyway: whoever went looking did so by the code, and a withdrawal their search does not return is a
 * withdrawal they never read.
 *
 * <p>Numbers are formatted in a fixed locale rather than the process default. Which locale a server boots
 * under is nobody's deliberate choice, and a decimal comma is not cosmetic in a line that gets grepped.
 */
final class LoggingFrontierStallAlert implements FrontierStallAlert {

    private static final Logger LOG = LoggerFactory.getLogger(LoggingFrontierStallAlert.class);

    /** The marker for an unmeasured gap or an undetermined cause. */
    private static final String UNKNOWN = "unknown";

    @Override
    public void crossed(String pipelineId, FrontierStall stall) {
        // Built rather than thrown: the code names what is happening and the pipeline goes on running,
        // which is what this severity means. Throwing it would stop a job over a position that is merely
        // stuck, which is the one thing guaranteed to make the retention window matter.
        TapstateException coded = new TapstateException(EngineError.FRONTIER_PINNED, argsOf(stall), null);
        LOG.warn("{} (pipeline {})", coded.getMessage(), pipelineId);
    }

    @Override
    public void cleared(String pipelineId, FrontierStall stall) {
        LOG.info("{} no longer applies to chain {} of pipeline {}: its durable position advanced {} ago",
                EngineError.FRONTIER_PINNED.code(), stall.chain(), pipelineId, minutes(stall));
    }

    private static Map<String, Object> argsOf(FrontierStall stall) {
        Map<String, Object> args = new LinkedHashMap<>();
        args.put("chain", stall.chain());
        args.put("minutes", minutes(stall));
        args.put("gap", gap(stall));
        args.put("cause", cause(stall));
        return args;
    }

    /**
     * The cause indicated by a measured gap, in the words an operator acts on.
     */
    private static String cause(FrontierStall stall) {
        if (stall.gap().isEmpty()) {
            return UNKNOWN;
        }
        return stall.starvedOfPositions()
                ? "starved of positions to advance to"
                : "held back by changes still pending upstream";
    }

    /** How far the bound has run on, or that there is no such reading rather than a zero one. */
    private static String gap(FrontierStall stall) {
        OptionalLong gap = stall.gap();
        return gap.isEmpty() ? UNKNOWN : Long.toString(gap.getAsLong());
    }

    /** How long the position has been pinned, in whole minutes - the scale the threshold is set on. */
    private static String minutes(FrontierStall stall) {
        return String.format(Locale.ROOT, "%.0f", stall.pinnedMillis() / 60_000d);
    }
}
