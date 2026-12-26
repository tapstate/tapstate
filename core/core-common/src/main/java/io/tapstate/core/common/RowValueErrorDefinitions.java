package io.tapstate.core.common;

import java.util.List;
import java.util.Set;

/** Shared diagnostic identities retain their owners' existing behavioral contracts. */
public final class RowValueErrorDefinitions {
    private static final ProductErrorDefinitionSet DEFINITIONS = new ProductErrorDefinitionSet(ProductErrorModule.ROW_VALUE);

    public static final ProductErrorDefinition NON_STRING_MAP_KEY =
            DEFINITIONS.define(1, Severity.ERROR, Set.of("path", "keyType"));

    public static final ProductErrorDefinition INTEGER_NOT_EXACT =
            DEFINITIONS.define(2, Severity.ERROR, Set.of("targetType"));

    public static final ProductErrorDefinition DECIMAL_NOT_EXACT =
            DEFINITIONS.define(3, Severity.ERROR, Set.of("targetType"));

    public static final ProductErrorDefinition LOCAL_DATE_OUT_OF_RANGE =
            DEFINITIONS.define(4, Severity.ERROR, Set.of("targetType"));

    private RowValueErrorDefinitions() {}

    public static List<ProductErrorDefinition> registered() {
        return DEFINITIONS.registered();
    }
}
