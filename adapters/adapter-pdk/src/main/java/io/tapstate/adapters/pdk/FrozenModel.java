package io.tapstate.adapters.pdk;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.function.Supplier;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

/** Compact fallback for a pinned observation that cannot be rediscovered from a newer catalog. */
final class FrozenModel implements Supplier<byte[]> {
    private final Supplier<byte[]> compressed;
    private final int length;

    FrozenModel(byte[] bytes) {
        this(bytes, value -> () -> value);
    }

    FrozenModel(byte[] bytes, java.util.function.Function<byte[], Supplier<byte[]>> store) {
        length = bytes.length;
        var buffer = new ByteArrayOutputStream();
        try (var out = new DeflaterOutputStream(buffer)) {
            out.write(bytes);
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
        compressed = store.apply(buffer.toByteArray());
    }

    @Override public byte[] get() {
        try (var in = new InflaterInputStream(new java.io.ByteArrayInputStream(compressed.get()))) {
            var bytes = in.readNBytes(length);
            if (bytes.length != length || in.read() != -1) throw new IllegalStateException("invalid frozen observation");
            return bytes;
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
