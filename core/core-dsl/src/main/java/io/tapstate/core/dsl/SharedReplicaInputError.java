package io.tapstate.core.dsl;

import io.tapstate.core.common.CaptureErrorDefinitions;
import io.tapstate.core.common.ProductErrorDefinition;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;

import java.util.Set;

enum SharedReplicaInputError implements TapstateErrorCode {
    PIPELINE_SHARED_SRS_REQUIRED(CaptureErrorDefinitions.PIPELINE_SHARED_SRS_REQUIRED),
    PIPELINE_SOURCE_SRS_DISABLED(CaptureErrorDefinitions.PIPELINE_SOURCE_SRS_DISABLED);

    private final ProductErrorDefinition definition;
    SharedReplicaInputError(ProductErrorDefinition definition) { this.definition = definition; }
    @Override public String code() { return definition.code(); }
    @Override public Severity severity() { return definition.severity(); }
    @Override public Set<String> placeholders() { return definition.parameters(); }
}
