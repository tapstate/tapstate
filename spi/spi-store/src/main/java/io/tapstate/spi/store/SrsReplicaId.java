package io.tapstate.spi.store;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/** A replica's full identity, independent of its current generation and the shared log's physical name. */
public record SrsReplicaId(CacheBusinessScope scope, String sourceId, String captureBinding,
        String database, String schema, String table) {
    private static final char[] BASE32 = "abcdefghijklmnopqrstuvwxyz234567".toCharArray();
    private static final Pattern SHORT_NAME = Pattern.compile("sr_[a-z2-7]{26}");

    public SrsReplicaId {
        Objects.requireNonNull(scope, "scope");
        if (sourceId == null || sourceId.isBlank() || captureBinding == null || captureBinding.isBlank()
                || table == null || table.isBlank()) {
            throw new IllegalArgumentException("replica identity requires a source, capture binding and table");
        }
        database = Objects.requireNonNullElse(database, "");
        schema = Objects.requireNonNullElse(schema, "");
    }

    /**
     * Initial name, or the next same-length candidate during first reservation only.
     * Persist the winning name, since a rebuild must never repeat allocation.
     */
    public String shortName(int attempt) {
        if (attempt < 0) throw new IllegalArgumentException("negative replica allocation attempt");
        byte[] hash = hash(attempt);
        var name = new StringBuilder("sr_");
        int buffer = 0;
        int bits = 0;
        for (int i = 0; i < 16; i++) {
            buffer = (buffer << 8) | (hash[i] & 0xff);
            bits += 8;
            while (bits >= 5) {
                bits -= 5;
                name.append(BASE32[(buffer >>> bits) & 31]);
            }
        }
        name.append(BASE32[(buffer << (5 - bits)) & 31]);
        return name.toString();
    }

    public static boolean isShortName(String name) {
        return name != null && SHORT_NAME.matcher(name).matches();
    }

    private byte[] hash(int attempt) {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeByte(1);
            for (String field : List.of(scope.clusterId(), scope.cacheIncarnation(), sourceId,
                    captureBinding, database, schema, table)) {
                byte[] encoded = field.getBytes(StandardCharsets.UTF_8);
                out.writeInt(encoded.length);
                out.write(encoded);
            }
            if (attempt != 0) out.writeInt(attempt);
        } catch (IOException impossible) {
            throw new IllegalStateException("could not encode in-memory replica identity", impossible);
        }
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }
}
