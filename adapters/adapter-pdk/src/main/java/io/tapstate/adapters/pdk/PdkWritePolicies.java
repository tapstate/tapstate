package io.tapstate.adapters.pdk;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.sink.WriteMode;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Selects keyed insert/update behavior only from alternatives declared by the exact connector artifact. */
final class PdkWritePolicies {
    private static final Map<String,String> UPSERT=Map.of(
            "dml_insert_policy","update_on_exists","dml_update_policy","insert_on_nonexists");
    private PdkWritePolicies() { }

    static Map<String,String> select(String connector,String spec,WriteMode mode) {
        return mode == WriteMode.UPSERT ? select(connector, spec, UPSERT) : Map.of();
    }

    static Map<String, String> replica(String connector, String spec) {
        var policy = select(connector, spec, Map.of("dml_insert_policy", "update_on_exists",
                "dml_update_policy", "ignore_on_nonexists"));
        if (!policy.containsKey("dml_update_policy")) {
            throw new TapstateException(ConnectorError.WRITE_FAILED, Map.of("connector", connector,
                    "detail", "Replica updates require dml_update_policy ignore_on_nonexists"), null);
        }
        return policy;
    }

    private static Map<String, String> select(String connector, String spec, Map<String, String> requested) {
        if (spec == null) return Map.of();
        if(!(JsonReader.parse(spec) instanceof Map<?,?> root)
                || !(root.get("configOptions") instanceof Map<?,?> options)
                || !(options.get("capabilities") instanceof List<?> capabilities)) return Map.of();
        var selected=new LinkedHashMap<String,String>();
        for(var value:capabilities) {
            if(!(value instanceof Map<?,?> capability) || !(capability.get("id") instanceof String id)) continue;
            var required=requested.get(id);
            if(required==null) continue;
            if(selected.containsKey(id) || !(capability.get("alternatives") instanceof List<?> alternatives)
                    || !alternatives.contains(required)) {
                throw new TapstateException(ConnectorError.WRITE_FAILED,Map.of("connector",connector,
                        "detail","UPSERT requires an unambiguous "+id+" alternative: "+required),null);
            }
            selected.put(id,required);
        }
        return Map.copyOf(selected);
    }
}
