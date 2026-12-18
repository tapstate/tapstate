package io.tapstate.core.common;

import java.util.List;

/** Reserved companion keys in a scoped Nest root placement. */
public final class NestDeleteReceiptKey {
    // The UTF-16 byte length is divisible by three for a complete Base64 prefix.
    public static final String PREFIX = "nest-delete:";

    private NestDeleteReceiptKey() {}

    public static String hash(String value) {
        try {
            return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    public static String of(String root, String node) {
        return PREFIX + hash(JsonWriter.write(List.of(root, node)));
    }
}
