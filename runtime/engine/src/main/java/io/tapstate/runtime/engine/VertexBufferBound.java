package io.tapstate.runtime.engine;

/** Transient row staging owned by one concrete processor, apart from its transport inbox and durable state. */
public record VertexBufferBound(long fixedRows, long rowsPerInput, boolean blocking) {
    public VertexBufferBound {
        if (fixedRows < 0 || rowsPerInput < 0) throw new IllegalArgumentException("negative processor buffer bound");
    }

    public long rows(long inbox) {
        return Math.addExact(fixedRows, Math.multiplyExact(rowsPerInput, inbox));
    }
}
