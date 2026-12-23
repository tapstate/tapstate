package io.tapstate.runtime.engine.nest;

/** Gives integration witnesses access to the same private payload decoder as the runtime. */
public final class NestColdStateReader {
    private NestColdStateReader() {}

    public static Object decode(String stateId, byte[] payload) {
        return NestStateEncoding.decode(stateId, payload);
    }
}
