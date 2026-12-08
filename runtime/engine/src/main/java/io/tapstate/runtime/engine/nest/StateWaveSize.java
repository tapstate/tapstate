package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;

import java.io.IOException;
import java.io.ByteArrayOutputStream;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

/** Counts or encodes the Java serialization used by the state store. */
final class StateWaveSize {
    private StateWaveSize() { }

    static long of(Serializable value) {
        Counter counter = new Counter();
        write(value, counter);
        return counter.bytes;
    }

    static byte[] encode(Serializable value) {
        // Even an empty root carries roughly 1 KiB of state. Avoid growing and copying
        // the buffer repeatedly on each write, without retaining it across processor calls.
        var bytes = new ByteArrayOutputStream(value instanceof RootAssembly ? 3072 : 32);
        write(value, bytes);
        return bytes.toByteArray();
    }

    private static void write(Serializable value, OutputStream target) {
        try (var output = new ObjectOutputStream(target)) {
            output.writeObject(value);
        } catch (NotSerializableException failure) {
            throw unsupportedValue(failure);
        } catch (IOException failure) {
            throw new IllegalStateException("cannot encode persistent state", failure);
        }
    }

    private static TapstateException unsupportedValue(NotSerializableException failure) {
        return new TapstateException(NestError.STATE_VALUE_NOT_SERIALIZABLE,
                Map.of("type", Objects.toString(failure.getMessage(), "unknown")), failure);
    }

    private static final class Counter extends OutputStream {
        private long bytes;
        @Override public void write(int value) { bytes++; }
        @Override public void write(byte[] values, int offset, int length) { bytes += length; }
    }
}
