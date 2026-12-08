package io.tapstate.runtime.engine.nest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.nest.NestBinding.OutputTarget;
import io.tapstate.runtime.engine.nest.NestOutputHistory.Last;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NestOutputEncodingTest {
    private static final OutputTarget BUSINESS = new OutputTarget("business", "live_ORDERS", "b".repeat(64),
            List.of("TENANT", "NUMBER"), List.of("ID"));
    private static final OutputTarget PEER = new OutputTarget("primary_copy", "by_id_ORDERS", "c".repeat(64),
            List.of("ID"), List.of("ID"));

    @Test
    void earlierObjectHistoryKeepsItsExactTargetsAndTokensAfterRewrite() throws Exception {
        // Produced by the object-valued UID 2 writer, with two targets and two different source tokens.
        byte[] original;
        try (var input = getClass().getResourceAsStream("/nest/root-uid2-object-history.base64")) {
            original = Base64.getMimeDecoder().decode(input.readAllBytes());
        }
        var root = decode(original);
        var positions = Map.of("ORDERS", new ChainPosition(new SourceOrder(1, 2), "a".repeat(128)),
                "ITEMS", new ChainPosition(new SourceOrder(1, 3), "d".repeat(128)));
        var expected = new NestOutputHistory(1, Map.of(
                BUSINESS, new Last(true, Map.of("TENANT", 1024L, "NUMBER", 5234L, "ID", 1234L), positions),
                PEER, new Last(true, Map.of("ID", 1234L), positions)));
        assertThat(root.outputHistory()).isEqualTo(expected);
        byte[] compact = StateWaveSize.encode(root);
        assertThat(compact.length).isLessThan(original.length - 600);
        var restored = decode(compact);
        assertThat(restored.outputHistory()).isEqualTo(expected);
        assertThat(restored.outputHistory().outputs().get(BUSINESS).values().keySet())
                .containsExactly("TENANT", "NUMBER", "ID");
        assertThat(restored.render(List.of())).isEqualTo(root.render(List.of()));
    }

    @Test
    void differentVisibilityAndPositionVectorsSurviveMultipleRootsInOneStream() throws Exception {
        var normal = new RootAssembly();
        var selected = new RootAssembly();
        selected.outputHistory(new NestOutputHistory(1, Map.of(
                BUSINESS, new Last(true, Map.of("TENANT", 5L, "NUMBER", new ConvertedValue("007", "char")),
                        Map.of("orders", new ChainPosition(SourceOrder.snapshotRow(7), null))),
                PEER, new Last(false, Map.of(), Map.of("items", new ChainPosition(new SourceOrder(8, 1), "x".repeat(70000)))))));
        var buffer = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(buffer)) {
            out.writeObject(normal);
            out.writeObject(selected);
            out.writeObject(new RootAssembly());
        }
        try (var in = new ObjectInputStream(new ByteArrayInputStream(buffer.toByteArray()))) {
            assertThat(((RootAssembly) in.readObject()).outputHistory()).isNull();
            assertThat(((RootAssembly) in.readObject()).outputHistory()).isEqualTo(selected.outputHistory());
            assertThat(((RootAssembly) in.readObject()).outputHistory()).isNull();
        }
    }

    @Test
    void incompletePositionReferencesAndUnknownVersionsAreRejected() throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(bytes)) {
            out.writeInt(1);
            out.writeObject("node");
            out.writeObject("orders");
            out.writeObject("plan");
            out.writeInt(1);
            out.writeObject("ID");
            out.writeInt(0);
            out.writeInt(0);
            out.writeInt(-1);
        }
        try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            assertThatThrownBy(() -> NestOutputHistory.readFrom(in, 2)).isInstanceOf(InvalidObjectException.class);
            assertThatThrownBy(() -> NestOutputHistory.readFrom(in, 1)).isInstanceOf(InvalidObjectException.class);
        }
    }

    private static RootAssembly decode(byte[] bytes) throws Exception {
        try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return (RootAssembly) in.readObject();
        }
    }
}
