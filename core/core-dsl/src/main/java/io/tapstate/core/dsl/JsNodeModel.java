package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Value contract for analyzing one possible input event without collecting rows. Null images are absent. */
public final class JsNodeModel {
    public enum Presence { REQUIRED, CONDITIONAL }
    public enum Nulls { NON_NULL, NULL_ONLY, MAY_BE_NULL }
    public enum Diagnostic { SYNTAX, LIMIT, UNSUPPORTED }

    /** retainedInput names an untouched input slot; reading and reassigning through JS can change its carrier. */
    public record Field(TapstateType type, Presence presence, Nulls nulls, String retainedInput) {
        public Field {
            Objects.requireNonNull(type);
            Objects.requireNonNull(presence);
            Objects.requireNonNull(nulls);
        }
    }

    public record Event(String op, Map<String, Field> before, Map<String, Field> after) {
        public Event {
            Objects.requireNonNull(op);
            before = immutable(before);
            after = immutable(after);
        }
    }

    /** A missing image on some outputs is distinct from a missing property within an existing image. */
    public record Image(Map<String, Field> fields, boolean sometimesAbsent, boolean additionalFieldsUnknown) {
        public Image { fields = immutable(Objects.requireNonNull(fields)); }
    }

    public record Output(int minEmissions, int maxEmissions, Image before, Image after) {}
    public record Analysis(Output output, Diagnostic diagnostic, String detail) {
        public Analysis {
            if ((output == null) == (diagnostic == null)) throw new IllegalArgumentException("expected an output or diagnostic");
        }
    }

    private static <T> Map<String, T> immutable(Map<String, T> fields) {
        return fields == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(fields));
    }

    private JsNodeModel() {}
}
