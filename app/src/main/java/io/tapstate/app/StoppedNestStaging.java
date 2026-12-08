package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;

/** Private to one stopped comparison. Never recover a candidate from a pathname or a prior attempt. */
final class StoppedNestStaging implements AutoCloseable {
    private final FileChannel file;
    private final MessageDigest digest;
    private final DataOutputStream output;
    private long count;
    private boolean sealed;
    private byte[] expected;

    static StoppedNestStaging open() {
        var path = Path.of(System.getProperty("java.io.tmpdir"), "tapstate-nest-" + UUID.randomUUID() + ".candidates");
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            var options = Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.DELETE_ON_CLOSE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            var mode = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
            return new StoppedNestStaging(FileChannel.open(path, options, mode), digest);
        } catch (IOException failure) {
            throw ioFailure(failure);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    private StoppedNestStaging(FileChannel file, MessageDigest digest) {
        this.file = file;
        this.digest = digest;
        output = new DataOutputStream(new BufferedOutputStream(new DigestOutputStream(Channels.newOutputStream(file), digest)));
    }

    void append(String key, byte[] state) {
        if (sealed) throw ThreeLayerStorePort.refused();
        try {
            // Store opaque UTF-16 code units, including unpaired surrogates and keys longer than writeUTF permits.
            output.writeInt(key.length());
            output.writeChars(key);
            output.writeInt(state.length);
            output.write(state);
            count++;
        } catch (IOException failure) {
            sealed = true;
            throw ioFailure(failure);
        }
    }

    void deliver(Runnable guard, BiConsumer<String, byte[]> receiver) {
        seal();
        replay(guard, receiver);
    }

    void seal() {
        if (sealed) throw ThreeLayerStorePort.refused();
        sealed = true;
        try {
            output.flush();
            expected = digest.digest();
        } catch (IOException failure) {
            throw ioFailure(failure);
        }
    }

    // The Mongo driver may replay a transaction. Always validate and rewind the same sealed image.
    void replay(Runnable guard, BiConsumer<String, byte[]> receiver) {
        if (expected == null) throw ThreeLayerStorePort.refused();
        try {
            guard.run();
            digest.reset();
            file.position(0);
            var buffer = java.nio.ByteBuffer.allocate(64 * 1024);
            while (file.read(buffer) != -1) {
                guard.run();
                digest.update(buffer.flip());
                buffer.clear();
            }
            if (!MessageDigest.isEqual(expected, digest.digest())) throw ThreeLayerStorePort.refused();
            file.position(0);
            // A retry needs the same channel at position zero, but a fresh read buffer.
            var borrowed = new FilterInputStream(Channels.newInputStream(file)) {
                @Override public void close() {
                    // The staging owner closes the shared channel after the last transaction attempt.
                }
            };
            try (var input = new DataInputStream(new BufferedInputStream(borrowed))) {
                for (long i = 0; i < count; i++) {
                    guard.run();
                    var address = new char[input.readInt()];
                    for (int j = 0; j < address.length; j++) address[j] = input.readChar();
                    byte[] state = new byte[input.readInt()];
                    input.readFully(state);
                    receiver.accept(new String(address), state);
                }
                if (input.read() != -1) throw ThreeLayerStorePort.refused();
            }
            guard.run();
        } catch (IOException failure) {
            throw ioFailure(failure);
        }
    }

    @Override public void close() {
        sealed = true;
        try {
            file.close();
        } catch (IOException failure) {
            throw ioFailure(failure);
        }
    }

    private static TapstateException ioFailure(IOException failure) {
        return new TapstateException(ValidationError.READ_FAILED, Map.of("table", "nest-key-candidates"), failure);
    }
}
