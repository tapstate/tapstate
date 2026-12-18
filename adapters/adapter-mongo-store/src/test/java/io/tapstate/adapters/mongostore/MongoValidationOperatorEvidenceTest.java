package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOperatorBinding;
import io.tapstate.core.validation.ValidationRunSpec;
import io.tapstate.core.validation.ValidationRoot;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationTaskStore;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.DocumentCodec;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoValidationOperatorEvidenceTest {
    private static final String HASH = "a".repeat(64);

    @Test
    void optionalUnionInputsPinPhysicalTableArtifactAndKeysWithoutChangingSingleSourceBytes() throws IOException {
        var direct=MongoValidationTaskCodec.snapshot(legacyTask(),"cluster").comparison();
        var task=comparison(direct,ValidationOperatorBinding.Origin.DECLARATION);
        var mapping=task.mappings().getFirst();
        var binding=mapping.operator();
        var source=mapping.source();
        var branch=new ValidationTaskSpec.Table("other",source.sourceId(),source.database(),source.schema(),"extra","model","codec");
        var operator=new ValidationOperatorBinding(binding.source(),binding.target(),binding.comparisonKey(),binding.relations(),
                binding.rules(),List.of(new ValidationOperatorBinding.Branch(branch,binding.source())));
        var combined=new ValidationTaskSpec(task.pipelineId(),task.dependencyHashes(),task.mappingRevision(),task.comparisonRulesVersion(),
                List.of(new ValidationTaskSpec.Mapping(mapping.mappingId(),mapping.outputKind(),mapping.outputId(),source,mapping.target(),null,operator)));
        var row=MongoValidationTaskCodec.comparison(combined);
        assertThat(MongoValidationTaskCodec.comparison(copy(row))).isEqualTo(combined);
        assertThat(task.fingerprint()).isNotEqualTo(combined.fingerprint());
        assertThat(MongoValidationTaskCodec.comparison(task).toJson()).doesNotContain("branches");
        row.getList("mappings",Document.class).getFirst().get("operator",Document.class)
                .getList("branches",Document.class).getFirst().get("read",Document.class).put("artifactHash","b".repeat(64));
        unreadable(()->MongoValidationTaskCodec.comparison(row));
    }

    @Test
    void aBatchCountIsReadableBeforeItsFirstWriteIsEnabled() throws IOException {
        var original = MongoValidationTaskCodec.snapshot(legacyTask(), "cluster");
        var direct = original.comparison();
        var mapping = direct.mappings().getFirst();
        var source = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.NATIVE_COUNT, List.of(), HASH, HASH);
        var target = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.BATCH_SCAN, List.of(), HASH, HASH);
        var binding = new ValidationOperatorBinding(source, target, List.of(), List.of(), List.of());
        var comparison = new ValidationTaskSpec(direct.pipelineId(), direct.dependencyHashes(), direct.mappingRevision(),
                direct.comparisonRulesVersion(), List.of(new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(),
                        mapping.outputId(), mapping.source(), mapping.target(), null, binding)));
        var run = new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.COUNT);
        var encoded = MongoValidationTaskCodec.run(run);
        assertThat(encoded.get("comparison", Document.class).getInteger("formatVersion")).isEqualTo(3);
        assertThat(MongoValidationTaskCodec.run(copy(encoded))).isEqualTo(run);
        var settings = ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 10);
        var task = legacyTask();
        task.put("definition", MongoValidationTaskCodec.definition(comparison, settings));
        assertThat(MongoValidationTaskCodec.snapshot(copy(task), "cluster").comparison()).isEqualTo(comparison);
        var create = new ValidationTaskStore.Create(original.task(), comparison, settings, UUID.randomUUID());
        assertThatThrownBy(() -> MongoValidationTaskCodec.initial(create)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.UNIQUE_KEY))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void readsV3ConfigurationAndRunSnapshotsButTaskBirthCannotWriteV3() throws IOException {
        var witness = legacyTask();
        var original = MongoValidationTaskCodec.snapshot(witness, "cluster");
        var comparison = comparison(original.comparison(), ValidationOperatorBinding.Origin.ORDINAL);
        var snapshot = new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.FULL_COLUMN);
        var row = MongoValidationTaskCodec.run(snapshot);
        assertThat(row.get("comparison", Document.class).getInteger("formatVersion")).isEqualTo(3);
        assertThat(MongoValidationTaskCodec.run(copy(row))).isEqualTo(snapshot);
        assertThat(snapshot.task().mappings().getFirst().operator().source().physicalKey()).hasSize(1);
        assertThat(snapshot.task().mappings().getFirst().operator().comparisonKey()).hasSize(2);
        assertThat(snapshot.task().fingerprint()).isNotEqualTo(original.comparison().fingerprint());

        witness.put("definition", MongoValidationTaskCodec.definition(comparison, original.settings()));
        assertThat(MongoValidationTaskCodec.snapshot(copy(witness), "cluster").comparison()).isEqualTo(comparison);

        var target = row.get("comparison", Document.class).getList("mappings", Document.class).getFirst()
                .get("operator", Document.class).get("target", Document.class);
        target.put("artifactHash", "b".repeat(64));
        unreadable(() -> MongoValidationTaskCodec.run(copy(row)));

        var create = new ValidationTaskStore.Create(new ValidationReportAdmission.Task("cluster", "flow", "test", UUID.randomUUID()),
                comparison, original.settings(), UUID.randomUUID());
        assertThatThrownBy(() -> MongoValidationTaskCodec.initial(create)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
        var update = new ValidationTaskStore.Update(original.task(), original.revision(), comparison, original.settings(), UUID.randomUUID());
        assertThatThrownBy(() -> MongoValidationTaskCodec.update(witness, original, update))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
    }

    @Test
    void preservesDerivedRootWithNoPhysicalSourceAndDistinctUnavailableSample() throws IOException {
        var source = MongoValidationTaskCodec.snapshot(legacyTask(), "cluster").comparison();
        var spec = new ValidationRunSpec(comparison(source, ValidationOperatorBinding.Origin.DECLARATION),
                ValidationMode.FULL, ValidationMethod.FULL_COLUMN);
        var rootRow = legacy("validation_differences");
        var root = rootRow.get("root", Document.class);
        var payload = rootRow.get("payload", Document.class);
        payload.put("samples", List.of());
        var finding = new Document(payload.getList("findings", Document.class).getFirst());
        finding.remove("count");
        var sourceEvidence = unavailable("NO_PHYSICAL_ROW");
        var operand = new Document("finding", finding).append("ruleStepId", "transform")
                .append("source", sourceEvidence).append("target", unavailable("SAMPLE_NOT_RETAINED"));
        payload.append("evidenceVersion", 2).append("noSourceRow", true).append("sourceExhausted", true)
                .append("operands", List.of(operand)).append("unboundMembers", List.of());
        assertThat(MongoValidationStoredObservation.validate(root, payload, spec).mappingId()).isEqualTo("mapping");

        payload.put("sourceExhausted", false);
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
        payload.put("sourceExhausted", true);
        operand.put("target", unavailable("NO_PHYSICAL_ROW"));
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
        operand.put("target", unavailable("SAMPLE_NOT_RETAINED"));
        payload.put("evidenceVersion", 3);
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
    }

    @Test
    void objectSegmentsMustMatchWithinTheOwningArray() throws IOException {
        var direct = MongoValidationTaskCodec.snapshot(legacyTask(), "cluster").comparison();
        var table = direct.mappings().getFirst().source();
        var key = direct.mappings().getFirst().keys().source();
        var operator = comparison(direct, ValidationOperatorBinding.Origin.DECLARATION).mappings().getFirst().operator();
        var parent = new ValidationOperatorBinding.Relation("orders", null, List.of("orders"),
                ValidationOperatorBinding.Shape.ARRAY, table, key, key, key, key, HASH, HASH);
        var detail = new ValidationOperatorBinding.Relation("detail", "orders", List.of("detail"),
                ValidationOperatorBinding.Shape.OBJECT, table, key, key, List.of(), List.of(), HASH, HASH);
        var items = new ValidationOperatorBinding.Relation("items", "detail", List.of("items"),
                ValidationOperatorBinding.Shape.ARRAY, table, key, key, key, key, HASH, HASH);
        var binding = new ValidationOperatorBinding(operator.source(), operator.target(), operator.comparisonKey(),
                List.of(parent, detail, items), operator.rules());
        var path = List.of("detail", "items");
        assertThat(MongoValidationObservationCodec.outputRelation(binding, "orders", path)).isEqualTo(items);
        assertThat(MongoValidationObservationCodec.outputRelation(binding, "orders", List.of("items"))).isNull();
        assertThat(MongoValidationObservationCodec.outputRelation(binding, null, path)).isNull();
        assertThat(MongoValidationObservationCodec.outputRelation(binding, null, List.of("orders", "detail", "items"))).isNull();
        var duplicate = new ValidationOperatorBinding.Relation("other", "detail", List.of("items"),
                ValidationOperatorBinding.Shape.ARRAY, table, key, key, key, key, HASH, HASH);
        var ambiguous = new ValidationOperatorBinding(operator.source(), operator.target(), operator.comparisonKey(),
                List.of(parent, detail, items, duplicate), operator.rules());
        assertThat(MongoValidationObservationCodec.outputRelation(ambiguous, "orders", path)).isNull();
    }

    @Test
    void objectSampleRequiresItsDeclaredPathTableAndPhysicalKey() throws IOException {
        var direct = MongoValidationTaskCodec.snapshot(legacyTask(), "cluster").comparison();
        var example = comparison(direct, ValidationOperatorBinding.Origin.FIELD);
        var mapping = example.mappings().getFirst();
        var operator = mapping.operator();
        var key = operator.source().physicalKey();
        var child = new ValidationTaskSpec.Table("detail", "input", "source", null, "details", "model", "codec");
        var relation = new ValidationOperatorBinding.Relation("detail", null, List.of("profile.detail"),
                ValidationOperatorBinding.Shape.OBJECT, child, key, key, List.of(), List.of(), HASH, HASH, key);
        var binding = new ValidationOperatorBinding(operator.source(), operator.target(), operator.comparisonKey(),
                List.of(relation), operator.rules());
        var spec = new ValidationRunSpec(new ValidationTaskSpec(example.pipelineId(), example.dependencyHashes(),
                example.mappingRevision(), example.comparisonRulesVersion(),
                List.of(new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                        mapping.source(), mapping.target(), null, binding))), ValidationMode.FULL, ValidationMethod.FULL_COLUMN);
        var row = legacy("validation_differences");
        var root = row.get("root", Document.class);
        var payload = row.get("payload", Document.class);
        var finding = payload.getList("findings", Document.class).getFirst();
        var location = finding.get("location", Document.class);
        location.put("fieldPath", List.of("profile", "detail", "amount"));
        var reference = new Document(finding);
        reference.remove("count");
        var sample = payload.getList("samples", Document.class).getFirst();
        sample.put("finding", reference);
        var source = sample.get("source", Document.class);
        var physical = source.get("identity", Document.class);
        physical.put("table", "details");
        var actual = new ValidationKey(List.of(ValidationKey.Part.number(111)));
        physical.put("actualKey", MongoValidationObservationCodec.root(new ValidationRoot("mapping", "out", actual, List.of())).get("key"));
        source.put("row", MongoValidationObservationCodec.value(Map.of("id", 111L), 0));
        var operand = new Document("finding", reference).append("ruleStepId", "transform")
                .append("source", unavailable("SAMPLE_NOT_RETAINED")).append("target", unavailable("SAMPLE_NOT_RETAINED"));
        payload.append("evidenceVersion", 2).append("noSourceRow", false).append("sourceExhausted", false)
                .append("operands", List.of(operand)).append("unboundMembers", List.of());
        assertThat(MongoValidationStoredObservation.validate(root, copy(payload), spec).mappingId()).isEqualTo("mapping");

        physical.put("table", mapping.source().table());
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
        physical.put("table", "details");
        location.put("fieldPath", List.of("profile", "other", "amount"));
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
        location.put("fieldPath", List.of("profile", "detail", "amount"));
        source.put("row", MongoValidationObservationCodec.value(Map.of("id", 112L), 0));
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
    }

    @Test
    void memberSamplesCannotUseAnotherMembersPhysicalKey() throws IOException {
        verifyMemberEvidence(false);
    }

    @Test
    void memberEvidenceKeepsPhysicalRowIdentitySeparateFromTheEmbeddedKey() throws IOException {
        verifyMemberEvidence(true);
    }

    private static void verifyMemberEvidence(boolean distinct) throws IOException {
        var direct = MongoValidationTaskCodec.snapshot(legacyTask(), "cluster").comparison();
        var legacy = direct.mappings().getFirst();
        var field = legacy.keys().source().getFirst();
        var grouping = distinct ? new ValidationKeyBinding.Component(List.of("local_id"),field.domain(),field.logicalTypes()) : field;
        var table = new ValidationTaskSpec.Table("input", "input", "source", null, "items", "model", "codec");
        var relation = new ValidationOperatorBinding.Relation("items", null, List.of("items"), ValidationOperatorBinding.Shape.ARRAY,
                table, List.of(field), List.of(field), List.of(grouping), List.of(grouping), HASH, HASH, List.of(field));
        var example = comparison(direct, ValidationOperatorBinding.Origin.DECLARATION);
        var mapping = example.mappings().getFirst();
        var operator = mapping.operator();
        var bound = new ValidationOperatorBinding(operator.source(), operator.target(), operator.comparisonKey(), List.of(relation), operator.rules());
        var spec = new ValidationRunSpec(new ValidationTaskSpec(example.pipelineId(), example.dependencyHashes(),
                example.mappingRevision(), example.comparisonRulesVersion(),
                List.of(new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                        mapping.source(), mapping.target(), null, bound))), ValidationMode.FULL, ValidationMethod.FULL_COLUMN);

        var encoded = MongoValidationTaskCodec.run(spec);
        assertThat(MongoValidationTaskCodec.run(copy(encoded))).isEqualTo(spec);
        var relationship = encoded.get("comparison", Document.class).getList("mappings", Document.class).getFirst()
                .get("operator", Document.class).getList("relations", Document.class).getFirst();
        assertThat(relationship.containsKey("sourcePhysicalKey")).isEqualTo(distinct);
        if (distinct) {
            relationship.remove("sourcePhysicalKey");
            unreadable(() -> MongoValidationTaskCodec.run(copy(encoded)));
        } else {
            assertThat(spec.task().fingerprint()).isEqualTo("a94d1c8209c6c21bfb357f6cc4ff4e621c484df8e509bba89f5ef322eb25e81f");
            assertThat(spec.fingerprint()).isEqualTo("d12e63a60b7083673c2f8ccf5d86d4e7334005bbd2d6bb01a93ac813227c0886");
        }
        var row = legacy("validation_differences");
        var root = row.get("root", Document.class);
        var payload = row.get("payload", Document.class);
        var finding = payload.getList("findings", Document.class).getFirst();
        var member = new ValidationKey(List.of(ValidationKey.Part.number(501)));
        var scope = new ValidationRoot("mapping", "out", new ValidationKey(List.of(ValidationKey.Part.number(7))),
                List.of(new ValidationRoot.Ancestor(List.of("items"), member)));
        finding.get("location", Document.class).put("scope", MongoValidationObservationCodec.root(scope));
        var reference = new Document(finding);
        reference.remove("count");
        var sample = payload.getList("samples", Document.class).getFirst();
        sample.put("finding", reference);
        var physical = sample.get("source", Document.class).get("identity", Document.class);
        physical.put("table", "items");
        var actualRowKey = distinct ? new ValidationKey(List.of(ValidationKey.Part.number(801))) : member;
        physical.put("actualKey", MongoValidationObservationCodec.root(new ValidationRoot("mapping", "out", actualRowKey, List.of())).get("key"));
        if(distinct){
            sample.get("source",Document.class).put("row",MongoValidationObservationCodec.value(Map.of("id",801L,"local_id",501L),0));
        }
        var operand = new Document("finding", reference).append("ruleStepId", "transform")
                .append("source", unavailable("SAMPLE_NOT_RETAINED")).append("target", unavailable("SAMPLE_NOT_RETAINED"));
        payload.append("evidenceVersion", 2).append("noSourceRow", false).append("sourceExhausted", false)
                .append("operands", List.of(operand)).append("unboundMembers", List.of());
        assertThat(MongoValidationStoredObservation.validate(root, payload, spec).mappingId()).isEqualTo("mapping");

        if (distinct) {
            var captured = sample.get("source", Document.class);
            var original = captured.put("row", MongoValidationObservationCodec.value(Map.of("id",801L,"local_id",502L),0));
            unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
            captured.put("row", original);
        }
        physical.put("actualKey", MongoValidationObservationCodec.root(new ValidationRoot("mapping", "out",
                new ValidationKey(List.of(ValidationKey.Part.number(999))), List.of())).get("key"));
        unreadable(() -> MongoValidationStoredObservation.validate(root, payload, spec));
    }

    @Test
    void distinctPhysicalKeysShareTheOriginalComparisonMetadataBudget() throws IOException {
        var direct = MongoValidationTaskCodec.snapshot(legacyTask(), "cluster").comparison();
        var example = comparison(direct, ValidationOperatorBinding.Origin.DECLARATION);
        var mapping = example.mappings().getFirst();
        var operator = mapping.operator();
        var field = direct.mappings().getFirst().keys().source().getFirst();
        var components = new java.util.ArrayList<ValidationKeyBinding.Component>();
        for (int i = 0; i < ValidationKey.MAX_COMPONENTS; i++) {
            var segment = "x".repeat(510) + i;
            components.add(new ValidationKeyBinding.Component(java.util.Collections.nCopies(32, segment),
                    field.domain(), field.logicalTypes()));
        }
        var relations = List.of("one", "two").stream().map(id -> new ValidationOperatorBinding.Relation(id, null,
                List.of(id), ValidationOperatorBinding.Shape.ARRAY, mapping.source(), List.of(field), List.of(field),
                List.of(field), List.of(field), HASH, HASH, components)).toList();
        var large = new ValidationOperatorBinding(operator.source(), operator.target(), operator.comparisonKey(),
                relations, operator.rules());
        var selected = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                mapping.source(), mapping.target(), null, large);
        assertThatThrownBy(() -> new ValidationTaskSpec(example.pipelineId(), example.dependencyHashes(),
                example.mappingRevision(), example.comparisonRulesVersion(), List.of(selected)))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED);
                    assertThat(failure.args()).containsEntry("limit", "validation.specMetadata");
                });
    }

    @Test
    void taggedMemberRequiresItsOriginalPhysicalTableAndRawMemberKey() throws IOException {
        var direct = MongoValidationTaskCodec.snapshot(legacyTask(),"cluster").comparison();
        var example = comparison(direct,ValidationOperatorBinding.Origin.DECLARATION);
        var mapping = example.mappings().getFirst();
        var operator = mapping.operator();
        var id = direct.mappings().getFirst().keys().source().getFirst();
        var member = List.of(new ValidationKeyBinding.Component(List.of("kind"),ValidationKey.Kind.TEXT,Set.of("text")),id);
        var relations = List.of("points","awards").stream().map(tag ->
                new ValidationOperatorBinding.Relation("tag-"+io.tapstate.core.model.canonical.CanonicalHash.ofText("items/"+tag),
                        null,List.of("items"),ValidationOperatorBinding.Shape.ARRAY,
                        new ValidationTaskSpec.Table(tag,"input","source",null,tag,"model","codec"),
                        List.of(id),List.of(id),member,member,HASH,HASH,List.of(id))).toList();
        var rules = List.of(new ValidationOperatorBinding.Rule("transform","nest","nest-branches-v1",HASH));
        var bound = new ValidationOperatorBinding(operator.source(),operator.target(),operator.comparisonKey(),relations,rules);
        var spec = new ValidationRunSpec(new ValidationTaskSpec(example.pipelineId(),example.dependencyHashes(),
                example.mappingRevision(),example.comparisonRulesVersion(),List.of(new ValidationTaskSpec.Mapping(
                mapping.mappingId(),mapping.outputKind(),mapping.outputId(),mapping.source(),mapping.target(),null,bound))),
                ValidationMode.FULL,ValidationMethod.FULL_COLUMN);
        assertThat(MongoValidationTaskCodec.run(copy(MongoValidationTaskCodec.run(spec)))).isEqualTo(spec);
        var row = legacy("validation_differences");
        var root = row.get("root",Document.class);
        var payload = row.get("payload",Document.class);
        var finding = payload.getList("findings",Document.class).getFirst();
        var key = new ValidationKey(List.of(ValidationKey.Part.text("awards"),ValidationKey.Part.number(501)));
        var scope = new ValidationRoot("mapping","out",new ValidationKey(List.of(ValidationKey.Part.number(7))),
                List.of(new ValidationRoot.Ancestor(List.of("items"),key)));
        finding.get("location",Document.class).put("scope",MongoValidationObservationCodec.root(scope));
        var reference = new Document(finding);
        reference.remove("count");
        var sample = payload.getList("samples",Document.class).getFirst();
        sample.put("finding",reference);
        var source = sample.get("source",Document.class);
        var physical = source.get("identity",Document.class);
        physical.put("table","awards");
        physical.put("actualKey",MongoValidationObservationCodec.root(new ValidationRoot("mapping","out",
                new ValidationKey(List.of(ValidationKey.Part.number(501))),List.of())).get("key"));
        source.put("row",MongoValidationObservationCodec.value(Map.of("id",501L),0));
        var operand = new Document("finding",reference).append("ruleStepId","transform")
                .append("source",unavailable("SAMPLE_NOT_RETAINED")).append("target",unavailable("SAMPLE_NOT_RETAINED"));
        payload.append("evidenceVersion",2).append("noSourceRow",false).append("sourceExhausted",false)
                .append("operands",List.of(operand)).append("unboundMembers",List.of());
        assertThat(MongoValidationStoredObservation.validate(root,payload,spec).mappingId()).isEqualTo("mapping");
        physical.put("table","points");
        unreadable(() -> MongoValidationStoredObservation.validate(root,payload,spec));
    }

    private static Document unavailable(String state) {
        return new Document("state", state).append("logicalType", null).append("value", null);
    }

    static ValidationTaskSpec comparison(ValidationTaskSpec source, ValidationOperatorBinding.Origin origin) {
        var original = source.mappings().getFirst();
        var field = original.keys().source().getFirst();
        var ordinal = new ValidationKeyBinding.Component(List.of("childIndex"), ValidationKey.Kind.EXACT_NUMBER, Set.of("integer"));
        var components = origin == ValidationOperatorBinding.Origin.ORDINAL
                ? List.of(new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.FIELD, null, field),
                        new ValidationOperatorBinding.Component(origin, "transform", ordinal))
                : List.of(new ValidationOperatorBinding.Component(origin, "transform", field));
        var binding = new ValidationOperatorBinding(
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN, List.of(field), HASH, HASH),
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,
                        components.stream().map(ValidationOperatorBinding.Component::binding).toList(), HASH, HASH),
                components, List.of(), List.of(new ValidationOperatorBinding.Rule("transform", "transform", "v1", HASH)));
        var mapping = new ValidationTaskSpec.Mapping(original.mappingId(), original.outputKind(), original.outputId(),
                original.source(), original.target(), null, binding);
        return new ValidationTaskSpec(source.pipelineId(), source.dependencyHashes(), source.mappingRevision(),
                source.comparisonRulesVersion(), List.of(mapping));
    }

    private static Document legacyTask() throws IOException {
        return legacy("validation_tasks");
    }

    private static Document legacy(String collection) throws IOException {
        return new RawBsonDocument(MongoValidationLegacyBsonTest.fixtureBytes("v1", collection)).decode(new DocumentCodec());
    }

    private static Document copy(Document row) {
        return new RawBsonDocument(row, new DocumentCodec()).decode(new DocumentCodec());
    }

    private static void unreadable(Runnable action) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }
}
