package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.sql.OutputField;

/** The canonical rendering used by every static model producer and reader. */
public final class DeclaredColumnType {
    private DeclaredColumnType() { }

    public static String declaredType(OutputField field) {
        return declaredType(field.type(), field.nullable());
    }

    public static String declaredType(TapstateType type, boolean nullable) {
        return type + (nullable ? " NULL" : " NOT NULL");
    }

    public static TapstateType typeOf(String declaredType) {
        int space = declaredType.indexOf(' ');
        return TapstateType.valueOf(space < 0 ? declaredType : declaredType.substring(0, space));
    }

    public static boolean nullableOf(String declaredType) {
        int space = declaredType.indexOf(' ');
        String rest = space < 0 ? "" : declaredType.substring(space + 1);
        return switch (rest) {
            case "NULL" -> true;
            case "NOT NULL" -> false;
            default -> throw new IllegalArgumentException(
                    "not a declared type this renders: '" + declaredType + "'");
        };
    }
}
