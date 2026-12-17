package io.tapstate.runtime.engine;

import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import java.util.ArrayList;
import java.util.Arrays;

/** Candidate bounds for the controlled node-duration calibration. The last bin has no upper bound. */
final class NodeDurationBuckets {
    static final int VERSION = 1;
    private static final long FIRST_BOUND = 128;
    private static final long[] BOUNDS = bounds();
    static final int COUNT = BOUNDS.length + 1;
    static final boolean CALIBRATING = Boolean.getBoolean("tapstate.node-metrics.calibration-histogram");

    private NodeDurationBuckets() {}

    private static long[] bounds() {
        var bounds = new long[62];
        for (int octave = 0; octave < bounds.length / 2; octave++) {
            long base = FIRST_BOUND << octave;
            bounds[2 * octave] = base;
            bounds[2 * octave + 1] = base + base / 2;
        }
        return bounds;
    }

    static int bucket(long nanos) {
        int index = Arrays.binarySearch(BOUNDS, nanos);
        return index < 0 ? -index - 1 : index;
    }

    static PipelineNodeMetrics.Distribution distribution(long count, long[] values) {
        if (count <= 0 || values == null || values.length != COUNT) return null;
        var bins = new ArrayList<Long>(COUNT);
        long remaining = count;
        for (long value : values) {
            if (value < 0 || value > remaining) return null;
            remaining -= value;
            bins.add(value);
        }
        return remaining == 0 ? new PipelineNodeMetrics.Distribution(VERSION, bins) : null;
    }
}
