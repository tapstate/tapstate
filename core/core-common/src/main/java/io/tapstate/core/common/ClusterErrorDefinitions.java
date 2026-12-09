package io.tapstate.core.common;

import java.util.List;
import java.util.Set;

/** Shared diagnostic identities retain their owners' existing behavioral contracts. */
public final class ClusterErrorDefinitions {
    private static final ProductErrorDefinitionSet DEFINITIONS = new ProductErrorDefinitionSet(ProductErrorModule.CLUSTER);

    public static final ProductErrorDefinition MEMBERSHIP_UNREADABLE =
            DEFINITIONS.define(1, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition RECOVERY_CAPACITY_REFUSED =
            DEFINITIONS.define(2, Severity.ERROR, Set.of("dimension"));

    private ClusterErrorDefinitions() {}

    public static List<ProductErrorDefinition> registered() {
        return DEFINITIONS.registered();
    }
}
