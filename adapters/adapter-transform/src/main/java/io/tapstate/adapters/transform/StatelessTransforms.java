package io.tapstate.adapters.transform;

import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.transform.TransformPort;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The factory for the stateless row-transform ports. Each entry point takes only the serializable
 * shape of a transform (an expression string, a projection spec) and returns the port that runs it,
 * so the app assembly root can capture that shape in the Jet supplier and build the port member-side.
 */
public final class StatelessTransforms {
    public static final int CLUSTER_EXPANSION_LIMIT = io.tapstate.core.model.BatchSpec.MAX_RECORDS_LIMIT;

    private static final Logger LOG = LoggerFactory.getLogger(UnwindPort.class);

    private StatelessTransforms() {
    }

    /** The {@code filter} port for a CEL predicate over the event envelope. */
    public static TransformPort filter(String expr) {
        return new FilterPort(expr);
    }

    /** The {@code map} port for a field projection captured as a {@link MapSpec}. */
    public static TransformPort map(MapSpec spec) {
        return new MapPort(spec);
    }

    /**
     * The {@code unwind} port for a row expansion captured as an {@link UnwindSpec}.
     *
     * <p>The one thing an expansion has to say and cannot refuse - two elements of a row landing on
     * the same key - goes to the log, which is the whole observation face for this severity. A case
     * builds the port with its own alert instead.
     */
    public static TransformPort unwind(UnwindSpec spec) {
        return new UnwindPort(spec, coded -> LOG.warn(coded.getMessage()));
    }

    public static TransformPort boundedUnwind(UnwindSpec spec) {
        return new UnwindPort(spec, coded -> LOG.warn(coded.getMessage()), CLUSTER_EXPANSION_LIMIT);
    }

    /** Checks the source image before an upstream projection can add fields to it. */
    public static TransformPort requireCompleteBeforeImage(
            TransformPort delegate, String path, List<String> parentKey) {
        List<String> key = List.copyOf(parentKey);
        return new TransformPort() {
            @Override
            public List<Envelope> transform(Envelope event) {
                if (event.op() == Op.DELETE || event.op() == Op.UPDATE) {
                    UnwindBeforeImage.require(event, path, key);
                }
                return delegate.transform(event);
            }

            @Override
            public void close() {
                delegate.close();
            }
        };
    }

    /** The {@code js} port for a GraalVM script captured as its source text. */
    public static TransformPort js(String script) {
        return new JsPort(script);
    }

    public static TransformPort boundedJs(String script) { return new JsPort(script, CLUSTER_EXPANSION_LIMIT); }

    /** The {@code js} port scoped to one cancellable, short-lived preview execution. */
    public static TransformPort previewJs(String script, String executionId) {
        return new JsPort(script, executionId);
    }

    /** Interrupts guest JavaScript contexts created for the named preview execution. */
    public static void cancelPreviewJs(String executionId) {
        PreviewJsExecutionRegistry.cancel(executionId);
    }

    /** Closes and forgets guest JavaScript contexts after the preview job has stopped. */
    public static void finishPreviewJs(String executionId) {
        PreviewJsExecutionRegistry.finish(executionId);
    }
}
