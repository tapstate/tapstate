package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** An existing root definition must not silently change its output contract. */
class AnAppendRootMayPointAtARowAndPaysPerDocumentForItTest {

    private static final String PIPELINE = "orders_to_docs";
    private static final String NODE = "assemble";

    /** An append-only root whose documents point at a customer row. */
    private static TransformBody.Nest appendRootPointingAtACustomer(Boolean trackKeyChanges) {
        Embed customer = new Embed("customer", Map.of("customer_id", "cust_ref"), EmbedAs.OBJECT,
                "customer", null, null, trackKeyChanges, null);
        return new TransformBody.Nest(null, null,
                new NestRoot("order", List.of("order_id"), "append", null, List.of(customer)));
    }

    @Test
    void anAppendRootCannotRunWithOrWithoutTracking() {
        for (Boolean tracking : java.util.Arrays.asList(null, false, true)) {
            assertThatThrownBy(() -> NestTopology.compile(
                    PIPELINE, NODE, appendRootPointingAtACustomer(tracking), tables()))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.code()).isEqualTo(NestError.APPEND_MODE_REMOVED));
        }
    }

    @Test
    @DisplayName("an upsert root with the same shape is allowed to fold")
    void anUpsertRootWithTheSameShapeMayFold() {
        TransformBody.Nest upsert = new TransformBody.Nest(null, null,
                new NestRoot("order", List.of("order_id"), null, null,
                        List.of(new Embed("customer", Map.of("customer_id", "cust_ref"), EmbedAs.OBJECT,
                                "customer", null, null, null, null))));

        assertThat(NestTopology.compile(PIPELINE, NODE, upsert, tables()).foldingAllowed())
                .isTrue();
    }
}
