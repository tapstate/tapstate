package io.tapstate.adapters.mongostore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ValidationTaskStore;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class MongoValidationDeclarationsTest {
    @Test
    void collectorPinsSiblingWholeBindingDottedPhysicalNames() {
        var parser = new DslParser();
        var resources = new LinkedHashMap<String, Resource>();
        for (String id : List.of("src", "other", "target")) resources.put(id, parser.parse(
                "version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: fixture\ntables: [" + (id.equals("other") ? "src.orders" : "orders") + "]\n"));
        resources.put("flow", parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [src, other]
                view: {id: sibling, from: other, primary_key: id}
                serve: {from: src.orders, sync: [{id: out, source: target,
                  rename: {map: {src.orders: archive}, prefix: live_}}]}
                """));
        var collected = collect(resources, true);
        assertThat(collected.dependencyHashes()).containsOnlyKeys("flow", "src", "other", "target");
        var snapshot = new LinkedHashMap<String, Resource>();
        collected.canonicalResources().forEach((id, body) -> snapshot.put(id, parser.parse(body)));
        var output = ValidationDeclarations.inspect((PipelineResource) snapshot.get("flow"), snapshot,
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "out"), ValidationDeclarations.Limits.defaults());
        assertThat(output.destination(output.routes().getFirst(), "orders")).isEqualTo("live_orders");
        assertThat(output.upstreamSourceIds()).containsExactly("src");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "map: {orders: archive}",
            "map: {other.orders: archive}",
            "map: {src.items: archive}",
            "map: {orders: archive, src.orders: alternate}",
            "map: {src.orders: archive}, literalTables: [src.orders]"})
    void physicalMappingsDoNotPinAnIndependentViewSource(String mapping) {
        var parser = new DslParser();
        var resources = new LinkedHashMap<String, Resource>();
        for (String id : List.of("src", "other", "target")) resources.put(id, parser.parse(
                "version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: fixture\ntables: [orders]\n"));
        resources.put("flow", parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [src, other]
                view: {id: sibling, from: other, primary_key: id}
                serve: {from: src.orders, sync: [{id: out, source: target, rename: {%s}}]}
                """.formatted(mapping)));
        var collected = collect(resources, false);
        assertThat(collected.dependencyHashes()).containsOnlyKeys("flow", "src", "target");
        assertThat(collected.canonicalResources()).containsOnlyKeys("flow", "src", "target");
    }

    @Test
    @SuppressWarnings("unchecked")
    void collectorRetainsTheSourceDeclarationThatQualifiesAJoinThroughAnotherView() {
        var parser = new DslParser();
        var resources = new LinkedHashMap<String, Resource>();
        for (String id : List.of("right", "left", "target")) resources.put(id, parser.parse(
                "version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: fixture\nmode: cdc\ntables: [orders]\n"));
        resources.put("flow", parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [right, left]
                transforms: [{id: joined, type: join, from: {o: right.orders, c: right.orders}, engine: builtin,
                  sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: unrelated, from: left, primary_key: id}
                serve: {from: joined, sync: [{id: out, source: target,
                  rename: {replace: {from: right.orders, to: summary}}}]}
                """));
        var collected = collect(resources, true);
        assertThat(collected.dependencyHashes()).containsOnlyKeys("flow", "right", "left", "target");
        assertThat(collected.canonicalResources()).containsOnlyKeys("flow", "right", "left", "target");
        var snapshot = new LinkedHashMap<String, Resource>();
        collected.canonicalResources().forEach((id, body) -> snapshot.put(id, parser.parse(body)));
        var pipeline = (PipelineResource) snapshot.get("flow");
        var inspection = ValidationDeclarations.inspect(pipeline, snapshot,
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "out"), ValidationDeclarations.Limits.defaults());
        assertThat(inspection.qualifiedJoinInput(FromRef.literal("right.orders"))).isTrue();

    }
    @SuppressWarnings("unchecked")
    private static ValidationTaskStore.DeclarationInputs collect(Map<String, Resource> resources, boolean pinSibling) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.withReadConcern(any())).thenReturn(collection);
        when(collection.withWriteConcern(any())).thenReturn(collection);
        var database = mock(MongoDatabase.class);
        when(database.getCollection(anyString(), eq(Document.class))).thenReturn(collection);
        when(database.getCollection(anyString())).thenReturn(collection);
        var session = mock(ClientSession.class);
        AggregateIterable<Document> sizes = mock(AggregateIterable.class);
        when(collection.aggregate(eq(session), anyList())).thenReturn(sizes);
        var artifacts = spy(new MongoConfigurationArtifactStore(mock(MongoClient.class), database, mock(SourceConfigCipher.class)));
        doAnswer(call -> {
            Collection<String> ids = call.getArgument(1);
            var versions = new LinkedHashMap<String, MongoConfigurationArtifactStore.Version>();
            for (String id : ids) {
                var resource = resources.get(id);
                if (resource != null) versions.put(id, new MongoConfigurationArtifactStore.Version(resource.kind(), CanonicalHash.of(resource)));
            }
            return versions;
        }).when(artifacts).versionsInTransaction(eq(session), anyCollection());
        doAnswer(call -> {
            Map<String, String> expected = call.getArgument(1);
            var bodies = new LinkedHashMap<String, String>();
            expected.forEach((id, hash) -> {
                assertThat(CanonicalHash.of(resources.get(id))).isEqualTo(hash);
                bodies.put(id, new CanonicalWriter().write(resources.get(id)));
            });
            return Optional.of(bodies);
        }).when(artifacts).validationInputsInTransaction(eq(session), anyMap());
        var collected = artifacts.validationDeclarationsInTransaction(session,
                new ValidationTaskStore.Selection("flow", List.of("out")), 7, UUID.randomUUID());
        for (String sibling : List.of("left", "other")) if (resources.containsKey(sibling))
            verify(artifacts, pinSibling ? times(1) : never()).versionsInTransaction(session, List.of(sibling));
        return collected;
    }
}
