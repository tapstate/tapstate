package io.tapstate.adapters.pdk;

import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.NestDeleteReceiptKey;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.sink.internal.NestDeleteWriter.Receipt;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/** Captures the native document identity before the first delete and pins it for every retry. */
final class PdkNestDelete {
    private static final String DOCUMENT_ID = "_id";
    private static final String VERSION = "1/";

    private final PdkConnector connector;
    private final TargetTable target;
    private final String node;

    PdkNestDelete(PdkConnector connector, TargetTable target, String node) {
        this.connector = connector;
        this.target = target;
        this.node = node;
    }

    static boolean supported(PdkConnector connector, TargetTable target, List<String> ownerFields) {
        return target != null && target.matchFields() != null && target.uniqueMatchKey()
                && !ownerFields.isEmpty() && PdkTargetIdentityPlanner.hasFlexibleColumns(connector.connectorId())
                && connector.functions().getExecuteCommandFunction() != null;
    }

    static boolean readsPrimary(Map<String, Object> settings) {
        if (settings.get("readPreference") instanceof String preference && !preference.equalsIgnoreCase("primary")) {
            return false;
        }
        if (settings.get("additionalString") instanceof String options
                && !primaryOptions(options.trim().replaceFirst("^\\?", ""))) return false;
        if (Boolean.FALSE.equals(settings.get("isUri"))) return true;
        if (!(settings.get("uri") instanceof String uri) || uri.isBlank()) return true;
        // MongoDB allows comma-separated hosts, including bracketed IPv6 addresses.
        int query = uri.indexOf('?');
        return query < 0 || primaryOptions(uri.substring(query + 1));
    }

    private static boolean primaryOptions(String query) {
        for (String pair : query.split("[&;]")) {
            var option = pair.trim().split("=", 2);
            if (java.net.URLDecoder.decode(option[0], StandardCharsets.UTF_8).equalsIgnoreCase("readPreference")
                    && (option.length != 2
                    || !java.net.URLDecoder.decode(option[1], StandardCharsets.UTF_8).equalsIgnoreCase("primary"))) {
                return false;
            }
        }
        return true;
    }

    WriteResult execute(Envelope row, Map<String, Object> nativeBefore, boolean replay,
            List<String> ownerFields, Receipt receipts) throws Throwable {
        var fields = new LinkedHashSet<>(target.matchFields());
        fields.addAll(ownerFields);
        var predicates = new ArrayList<Map<String, Object>>();
        for (String field : fields) {
            if (!MongoIdentityKeys.validFieldName(field)) throw unproven("the original owner field cannot be addressed");
            predicates.add(ownershipPredicate(field, nativeBefore.get(field)));
        }
        Map<String, Object> originalFilter = Map.of("$expr", Map.of("$and", predicates));
        var positions = new java.util.TreeMap<String, Object>();
        row.positions().forEach((chain, point) -> positions.put(chain,
                java.util.Arrays.asList(point.order().epoch(), point.order().seq(), point.token())));
        if (positions.isEmpty()) throw unproven("the deletion has no original source position");
        String operation = VERSION + NestDeleteReceiptKey.hash(JsonWriter.write(java.util.Arrays.asList(
                node, target.name(), target.matchOriginHash(), row.src(), positions, originalFilter))) + "/";
        var encoded = receipts.load(node).map(bytes -> new String(bytes, StandardCharsets.US_ASCII)).orElse("");
        String original;
        if (encoded.startsWith(operation) && validId(encoded.substring(operation.length()))) {
            original = encoded.substring(operation.length());
        } else {
            if (replay || encoded.startsWith(operation)) throw unproven("the original delete receipt is unavailable");
            // This is the ordered original writer. The lookup includes the structural owner.
            // Persist the selected native identity before issuing any mutation.
            original = locate(originalFilter);
            if (original == null) throw unproven("the original visible document could not be identified");
            receipts.save(node, (operation + original).getBytes(StandardCharsets.US_ASCII));
        }

        var idFilter = Map.<String, Object>of(DOCUMENT_ID, Map.of("$oid", original));
        var filter = Map.<String, Object>of("$and", List.of(idFilter, originalFilter));
        long deleted = delete(filter);
        if (deleted == 0 && locate(idFilter) != null) {
            throw unproven("the original document still exists with different ownership fields");
        }
        return new WriteResult(deleted, 1);
    }

    private static Map<String, Object> ownershipPredicate(String field, Object value) {
        // Use the same converted values the regular writer received. Expression equality
        // also avoids treating a scalar key as a match for an element of an array.
        Object literal = switch (value) {
            case Byte b -> (int) b;
            case Short s -> (int) s;
            case Integer i -> i;
            case Long l -> Map.of("$numberLong", l.toString());
            case java.math.BigInteger n when n.bitLength() < Long.SIZE -> Map.of("$numberLong", n.toString());
            case String s -> s;
            case Boolean b -> b;
            case null, default -> throw unproven("the native ownership value cannot be compared exactly");
        };
        return Map.of("$eq", List.of("$" + field, Map.of("$literal", literal)));
    }

    private String locate(Map<String, Object> filter) throws Throwable {
        var hit = List.of(Map.of("$project", Map.of(DOCUMENT_ID, 0, "nativeType", Map.of("$type", "$_id"),
                "identity", Map.of("$convert", Map.of("input", "$_id", "to", "string", "onError", "", "onNull", "")))));
        var result = PdkIdentityIndexes.execute(connector, "aggregate", Map.of("collection", target.name(), "pipeline",
                List.of(Map.of("$match", filter), Map.of("$limit", 2), Map.of("$facet", Map.of("hits", hit))),
                "batchSize", 1));
        if (result.size() != 1 || !(result.getFirst().get("hits") instanceof List<?> matches)) {
            throw unproven("target document inspection returned no complete result");
        }
        if (matches.isEmpty()) return null;
        if (matches.size() != 1 || !(matches.getFirst() instanceof Map<?, ?> doc)
                || !"objectId".equals(doc.get("nativeType"))
                || !(doc.get("identity") instanceof String id) || !validId(id)) {
            throw unproven("target document has no single native ObjectId");
        }
        return id;
    }

    private static boolean validId(String id) { return id.matches("[0-9a-f]{24}"); }

    private long delete(Map<String, Object> filter) throws Throwable {
        var params = new LinkedHashMap<String, Object>();
        params.put("op", "delete");
        params.put("collection", target.name());
        params.put("filter", filter);
        var report = new AtomicReference<Long>();
        var failure = new AtomicReference<Throwable>();
        connector.requireActive();
        connector.functions().getExecuteCommandFunction().execute(connector.context(),
                TapExecuteCommand.create().command("execute").params(params), result -> {
                    if (result == null) return;
                    if (result.getError() != null) failure.set(result.getError());
                    else if (result.getResult() instanceof Number count && count.longValue() >= 0
                            && count.longValue() <= 1) report.set(count.longValue());
                });
        if (failure.get() != null) throw failure.get();
        if (report.get() == null) throw unproven("the conditional delete was not confirmed");
        return report.get();
    }

    static final class Unproven extends RuntimeException {
        private Unproven(String reason) { super(reason); }
    }

    private static Unproven unproven(String reason) { return new Unproven(reason); }
}
