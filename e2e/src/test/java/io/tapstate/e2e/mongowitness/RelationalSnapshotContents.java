package io.tapstate.e2e.mongowitness;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.types.Decimal128;

/** Identifies the business content of a relational snapshot root across the connector and readback. */
public final class RelationalSnapshotContents {
    private RelationalSnapshotContents() {
    }

    public static long id(Map<?, ?> row) {
        return ((Number) row.get("row_id")).longValue();
    }

    public static String fingerprint(Map<?, ?> row) {
        try {
            byte[] bytes = canonical(row).toJson().getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Document canonical(Map<?, ?> row) {
        Object value = row.get("amount");
        BigDecimal amount = value instanceof Decimal128 decimal ? decimal.bigDecimalValue()
                : new BigDecimal(value.toString());
        var doc = new Document("row_id", id(row)).append("link_id", ((Number) row.get("link_id")).longValue())
                .append("payload", row.get("payload")).append("amount", amount.stripTrailingZeros().toPlainString());
        row.keySet().stream().map(String.class::cast).sorted().forEach(field -> {
            Object child = row.get(field);
            if (child instanceof Map<?, ?> object && object.containsKey("row_id")) {
                doc.put(field, canonical(object));
            } else if (child instanceof List<?> members && members.stream().allMatch(RelationalSnapshotContents::nestedRow)) {
                if (!members.isEmpty()) {
                    doc.put(field, members.stream().map(member -> (Map<?, ?>) member)
                            .sorted(Comparator.comparingLong(RelationalSnapshotContents::id))
                            .map(RelationalSnapshotContents::canonical).toList());
                }
            }
        });
        return doc;
    }

    private static boolean nestedRow(Object value) {
        return value instanceof Map<?, ?> nested && nested.containsKey("row_id");
    }
}
