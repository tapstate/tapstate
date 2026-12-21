package io.tapstate.runtime.engine.nest;

import com.hazelcast.config.Config;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.processor.SourceProcessors;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.app.RecoveredNestDocuments;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.EnvelopeSerializer;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsItemSerializer;
import io.tapstate.runtime.srs.SrsRingReader;
import io.tapstate.runtime.srs.SrsRingbuffer;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import org.bson.RawBsonDocument;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A recovery release can cross Inbox boundaries without changing the final keyed documents. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ColdNestRecoveryOutputTest {
    private static final NestTopology TOPOLOGY = topology();
    private HazelcastInstance member;

    @BeforeAll void startMember() {
        var config = new Config();
        config.setClusterName("cold-output-" + UUID.randomUUID());
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.operation.thread.count", "2");
        config.setProperty("hazelcast.operation.generic.thread.count", "2");
        var join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        config.getSerializationConfig().addSerializerConfig(new SerializerConfig()
                .setTypeClass(Envelope.class).setImplementation(new EnvelopeSerializer()));
        config.getSerializationConfig().addSerializerConfig(new SerializerConfig()
                .setTypeClass(SrsItem.class).setImplementation(new SrsItemSerializer()));
        member = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll void stopMember() {
        if (member != null) member.shutdown();
    }

    @ParameterizedTest @ValueSource(ints = {0, 1, 2})
    void allInboxGroupingsRecoverTheSameTwoCompleteDocuments(int splitPairs) throws Exception {
        var emissions = recoveredEmissions(splitPairs);
        assertThat(emissions).hasSize(2 + splitPairs);
        assertThat(recoveredEmissions(splitPairs, true)).containsExactlyElementsOf(emissions);
        RecoveredNestDocuments.assertRecovered(member, materialize(emissions));
    }

    @Test void appendPreservesEveryVersionInTheOrderItsTwoInputsArrive() throws Exception {
        var line = new Embed("items", Map.of("order_id", "id"), EmbedAs.ARRAY, "items", List.of("id"), null, null, null);
        var tree = new TransformBody.Nest(null, null, new NestRoot("orders", List.of("id"), "append", null, List.of(line)));
        var topology = NestTopology.compile("flow", "step", tree, name -> new NestTable(name, List.of("id")));
        var order = Map.<String, Object>of("id", 101, "note", "original");
        var edited = Map.<String, Object>of("id", 101, "note", "edited");
        var one = Map.<String, Object>of("id", 42, "order_id", 101, "qty", 1);
        var two = Map.<String, Object>of("id", 42, "order_id", 101, "qty", 2);
        var roots = new SrsRingbuffer(member.getRingbuffer("append.orders"));
        var children = new SrsRingbuffer(member.getRingbuffer("append.items"));
        assertThat(roots.append(new SrsItem(null, Op.UPDATE, 1, order, edited, 0, null, 1))).isZero();
        assertThat(children.append(new SrsItem(null, Op.UPDATE, 1, one, two, 0, null, 1))).isZero();

        for (boolean childFirst : List.of(false, true)) {
            for (boolean bson : List.of(false, true)) {
                var store = new Bytes<RootAssembly>(bson);
                var initial = new RootAssembly();
                initial.applyRoot(order, SourceOrder.snapshotRow(1));
                initial.applyElement(new ElementRef(List.of("items"), null, List.of(42), null), one,
                        SourceOrder.snapshotRow(1), Map.of());
                store.save(List.of(101), initial);
                var out = new TestOutbox(4);
                var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "out");
                assembler.init(out, new TestProcessorContext());
                for (boolean isChild : List.of(childFirst, !childFirst)) {
                    var reader = new SrsRingReader(isChild ? children : roots, 0);
                    var rows = new ArrayList<Envelope>();
                    assertThat(reader.fill((event, seq) -> rows.add(Envelope.update(event.ts(), isChild ? "items" : "orders",
                            event.before(), event.after(), null).withOrder(new SourceOrder(event.epoch(), seq))), 1)).isOne();
                    feed(assembler, isChild ? 1 : 0, rows.getFirst());
                }
                var documents = out.queue(0).stream().map(Envelope.class::cast).map(Envelope::after).toList();
                var first = childFirst
                        ? Map.of("id", 101, "note", "original", "items", List.of(two))
                        : Map.of("id", 101, "note", "edited", "items", List.of(one));
                assertThat(documents).as("child first %s, BSON %s", childFirst, bson)
                        .containsExactly(first, Map.of("id", 101, "note", "edited", "items", List.of(two)));
            }
        }
    }

    @Test void coldResolverRetainsWaitingOrderAndTheExactUnconfirmedRelease() {
        var state = new ResolverState();
        var childOrder = new SourceOrder(7, 95);
        var childPosition = new io.tapstate.core.event.ChainPosition(childOrder, "child-95");
        var path = new ElementRef(List.of("items", "discounts"), 42L, List.of(9L), null);
        var child = new NestElement(path, Map.of("amount", 7L), childOrder, Map.of("discounts", childPosition));
        var removal = new NestElement(path, null, new SourceOrder(7, 96), Map.of("discounts",
                new io.tapstate.core.event.ChainPosition(new SourceOrder(7, 96), "child-96")));
        state.resolve(child, 10);
        state.resolve(removal, 11);
        state.deleteMapping(new SourceOrder(7, 3));

        var waiting = (ResolverState) NestStateEncoding.decode("resolver", persisted(state));
        assertThat(waiting.deleted()).isTrue();
        assertThat(waiting.lowestHeldByChain()).containsOnlyKeys("discounts").containsEntry("discounts", childPosition);
        waiting.resolve(child, 12);
        assertThat(waiting.declare(101L, new SourceOrder(7, 2))).isEmpty();
        var parent = new SourceOrder(7, 4);
        var positions = Map.of("items", new io.tapstate.core.event.ChainPosition(parent, "parent-4"));
        assertThat(waiting.declare(101L, parent, positions)).containsExactly(child, removal);
        var deliveries = List.of(new KeyedElement(101L, child, 20), new KeyedElement(101L, removal, 21));
        waiting.retainRelease(parent, Map.of("items", parent), deliveries, 2);

        var cold = (ResolverState) NestStateEncoding.decode("resolver", persisted(waiting));
        assertThat(cold.declaredAt()).isEqualTo(positions);
        assertThat(cold.repeats(101L, parent, false)).isTrue();
        assertThat(cold.pending()).isEqualTo(2);
        assertThat(cold.releases()).containsExactly(new ResolverState.Release(parent, Map.of("items", parent), deliveries, 2));
        cold.forgetRelease(cold.releases().getFirst());
        assertThat(cold.holdsChildren()).isFalse();
    }

    @Test void reverseMembershipSurvivesColdReadWithDistinctTypedCompositeKeys() {
        var members = new java.util.LinkedHashSet<>(List.of(List.of(41L, "42"), List.of(41, "42"), List.of("42", 41L)));
        var restored = (java.util.Set<?>) NestStateEncoding.decode("references", persisted(members));
        assertThat(List.copyOf(restored)).isEqualTo(List.copyOf(members));
        assertThat(restored.remove(List.of(41L, "42"))).isTrue();
        assertThat(restored).isEqualTo(java.util.Set.of(List.of(41, "42"), List.of("42", 41L)));
    }

    @Test void everyPersistedShapeRejectsAnUnknownVersionOrMissingPayload() {
        var element = new NestElement(new ElementRef(List.of("items"), null, List.of(42), null),
                Map.of("sku", "item"), new SourceOrder(1, 2), Map.of());
        var row = new LinkedHashMap<String, Object>();
        row.put("price", null);
        row.put("id", 42L);
        var parked = new ParkedSubtree(List.of(element), 1);
        for (var state : List.of(new RootAssembly(), new ResolverState(), parked, row, java.util.Set.of(List.of(41L)))) {
            var encoded = org.bson.BsonDocument.parse(new String(persisted(state), StandardCharsets.UTF_8));
            var kind = encoded.getString("kind").getValue();
            assertThat(encoded.getInt32("payloadVersion").getValue()).isOne();
            if (state == row || state == parked) assertThat(NestStateEncoding.decode(kind, persisted(state))).isEqualTo(state);
            var future = encoded.clone().append("payloadVersion", new org.bson.BsonInt32(2));
            encoded.remove("payload");
            for (var broken : List.of(future, encoded)) {
                var bytes = broken.toJson(JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build())
                        .getBytes(StandardCharsets.UTF_8);
                assertThatThrownBy(() -> NestStateEncoding.decode(kind, bytes))
                        .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE);
                            assertThat(error.args()).containsEntry("field",
                                    broken == future ? "operator-state-payload-version-2" : "operator-state");
                        });
            }
        }
    }

    private static byte[] persisted(Object state) {
        var encoded = NestStateEncoding.encode(state);
        var bson = RawBsonDocument.parse(new String(encoded, StandardCharsets.UTF_8));
        return bson.toJson(JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build()).getBytes(StandardCharsets.UTF_8);
    }

    @Test void aMissingRecoveredChildStillFailsTheDocumentAssertion() throws Exception {
        var emissions = recoveredEmissions(1).stream()
                .filter(event -> !RecoveredNestDocuments.key(event).equals("C2") || childCount(event) == 0).toList();
        var target = materialize(emissions);
        assertThatThrownBy(() -> RecoveredNestDocuments.assertRecovered(member, target))
                .isInstanceOf(AssertionError.class).hasMessageContaining("child of C2");
    }

    @Test void aMissingRecoveredRootStillFailsTheDocumentAssertion() throws Exception {
        var emissions = recoveredEmissions(1).stream()
                .filter(event -> !RecoveredNestDocuments.key(event).equals("C2")).toList();
        var target = materialize(emissions);
        assertThatThrownBy(() -> RecoveredNestDocuments.assertRecovered(member, target))
                .isInstanceOf(AssertionError.class);
    }

    private String materialize(List<Envelope> emissions) throws Exception {
        String sourceName = "changelog-" + UUID.randomUUID();
        String targetName = "documents-" + UUID.randomUUID();
        member.<Envelope>getList(sourceName).addAll(emissions);
        var dag = new DAG();
        var source = dag.newVertex("recovered", SourceProcessors.readListP(sourceName)).localParallelism(1);
        var target = dag.newVertex("materialized", RecoveredNestDocuments.sink(targetName));
        dag.edge(Edge.between(source, target).partitioned((Envelope event) -> RecoveredNestDocuments.key(event)));
        member.getJet().newJob(dag).getFuture().toCompletableFuture().get(20, TimeUnit.SECONDS);
        member.getList(sourceName).destroy();
        return targetName;
    }

    private static List<Envelope> recoveredEmissions(int splitPairs) throws Exception {
        return recoveredEmissions(splitPairs, false);
    }

    private static List<Envelope> recoveredEmissions(int splitPairs, boolean bson) throws Exception {
        var roots = new Bytes<RootAssembly>(bson);
        var states = new Bytes<ResolverState>(bson);
        var vertex = TOPOLOGY.vertexAt(List.of("$root"));
        for (int index = 1; index <= 2; index++) {
            var parent = Map.<String, Object>of("policy_id", "P" + index,
                    "customer_id", "C" + index, "policy_no", "PN" + index);
            var root = new RootAssembly();
            root.applyRoot(Map.of("customer_id", "C" + index), new SourceOrder(1, SourceOrder.SNAPSHOT_SEQ));
            root.applyElement(new ElementRef(List.of("$root"), null, List.of("PN" + index), List.of("P" + index)),
                    parent, new SourceOrder(1, 2), Map.of());
            roots.save(List.of("C" + index), root);
            var out = new TestOutbox(1);
            var resolver = new ResolverProcessor(vertex, states, (from, child) -> { });
            resolver.init(out, new TestProcessorContext());
            feed(resolver, 0, Envelope.delete(1, "policy", parent, null).withOrder(new SourceOrder(1, 1)));
            out.drainQueueAndReset(0, new ArrayList<>(), false);
            feed(resolver, 1, Envelope.insert(3, "claim", Map.of("claim_id", "K" + index,
                    "policy_id", "P" + index, "value", 1), null).withOrder(new SourceOrder(1, 3))
                    .withSrcPos("original-child-" + index));
            feed(resolver, 0, Envelope.insert(2, "policy", parent, null).withOrder(new SourceOrder(1, 2)));
            var accepted = new ArrayList<Object>();
            out.drainQueueAndReset(0, accepted, false);
            assertThat(accepted).hasSize(1);
            var retained = states.load(List.of("P" + index));
            assertThat(retained.pending()).isEqualTo(1);
            assertThat(retained.releases().getFirst().deliveries()).hasSize(2);
        }
        var recoveredOut = new TestOutbox(16);
        var restarted = new ResolverProcessor(vertex, states, (from, child) -> { });
        restarted.init(recoveredOut, new TestProcessorContext());
        for (int index = 1; index <= 2; index++) {
            feed(restarted, vertex.inbound().size(), new NestReleaseRecovery.Wake(List.of("P" + index)));
        }
        var recovered = new ArrayList<Object>();
        recoveredOut.drainQueueAndReset(0, recovered, false);
        assertThat(recovered).hasSize(4);
        var parents = new LinkedHashMap<String, Object>();
        var children = new LinkedHashMap<String, Object>();
        for (Object value : recovered) {
            var item = (KeyedElement) value;
            String key = (String) ((List<?>) item.key()).getFirst();
            (item.element().ref().pathId().size() == 1 ? parents : children).put(key, item);
        }
        var out = new TestOutbox(16);
        var assembler = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), roots, "out", null, null,
                ReplayFloor.NONE, NestSettings.defaults(), () -> 0L, NestSendPolicy.within(50));
        assembler.init(out, new TestProcessorContext());
        int cascade = TOPOLOGY.assembler().inboundFor(List.of("$root")).ordinal();
        if (splitPairs == 0) {
            feed(assembler, cascade, parents.get("C1"), children.get("C1"), parents.get("C2"), children.get("C2"));
        } else if (splitPairs == 1) {
            feed(assembler, cascade, parents.get("C2"));
            feed(assembler, cascade, parents.get("C1"), children.get("C1"));
            feed(assembler, cascade, children.get("C2"));
        } else {
            feed(assembler, cascade, parents.get("C1"));
            feed(assembler, cascade, parents.get("C2"));
            feed(assembler, cascade, children.get("C1"));
            feed(assembler, cascade, children.get("C2"));
        }
        assertThat(assembler.complete()).isTrue();
        var emitted = new ArrayList<Object>();
        out.drainQueueAndReset(0, emitted, false);
        return emitted.stream().map(Envelope.class::cast).toList();
    }

    private static int childCount(Envelope event) {
        return ((List<?>) ((Map<?, ?>) ((List<?>) event.after().get("$root")).getFirst()).get("child")).size();
    }

    private static void feed(Processor processor, int ordinal, Object... items) throws Exception {
        var inbox = new TestInbox();
        inbox.queue().addAll(List.of(items));
        processor.process(ordinal, inbox);
        assertThat(inbox.isEmpty()).isTrue();
    }

    private static NestTopology topology() {
        var child = new Embed("claim", Map.of("policy_id", "policy_id"), EmbedAs.ARRAY,
                "child", List.of("claim_id"), null, null, null);
        var parent = new Embed("policy", Map.of("customer_id", "customer_id"), EmbedAs.ARRAY,
                "$root", List.of("policy_no"), null, null, List.of(child));
        var tree = new TransformBody.Nest(null, null,
                new NestRoot("customer", List.of("customer_id"), null, null, List.of(parent)));
        var tables = Map.of("customer", new NestTable("customers", List.of("customer_id")),
                "policy", new NestTable("policies", List.of("policy_id")),
                "claim", new NestTable("claims", List.of("claim_id")));
        return NestTopology.compile("flow", "step", tree, tables::get);
    }

    private static final class Bytes<T extends Serializable> implements NestStore<T> {
        private final boolean bson;
        private Bytes(boolean bson) { this.bson = bson; }

        private final Map<Object, byte[]> values = new LinkedHashMap<>();
        @SuppressWarnings("unchecked") public T load(Object key) {
            byte[] value = values.get(key);
            if (value == null) return null;
            if (bson) return (T) NestStateEncoding.decode("state", value);
            try (var input = new ObjectInputStream(new ByteArrayInputStream(value))) {
                return (T) input.readObject();
            } catch (Exception failure) { throw new AssertionError(failure); }
        }
        public void save(Object key, T value) {
            if (bson) {
                values.put(key, persisted(value));
                return;
            }
            try (var bytes = new ByteArrayOutputStream(); var output = new ObjectOutputStream(bytes)) {
                output.writeObject(value); output.flush(); values.put(key, bytes.toByteArray());
            } catch (Exception failure) { throw new AssertionError(failure); }
        }
        public void remove(Object key) { values.remove(key); }
        public long count() { return values.size(); }
    }
}
