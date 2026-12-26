package io.tapstate.core.schema;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaGeneratorTest {

    private final SchemaGenerator generator = new SchemaGenerator();

    @Test
    void declaresDraft2020DialectAndTapstateV1Id() {
        String schema = generator.generate();
        assertThat(schema)
                .contains("\"$schema\": \"https://json-schema.org/draft/2020-12/schema\"")
                .contains("\"$id\": \"https://tapstate.io/schema/tapstate/v1.json\"");
    }

    @Test
    void topLevelConstrainsADocumentToTheResourceUnion() {
        Json.Obj tree = generator.generateTree();
        assertThat(tree.get("$ref")).isEqualTo(new Json.Str("#/$defs/Resource"));

        Json.Obj defs = (Json.Obj) tree.get("$defs");
        Json.Obj resource = (Json.Obj) defs.get("Resource");
        Json.Arr oneOf = (Json.Arr) resource.get("oneOf");
        assertThat(oneOf.items()).containsExactly(
                Json.ref("SourceResource"), Json.ref("PipelineResource"),
                Json.ref("TransformResource"), Json.ref("ViewResource"), Json.ref("ServeResource"));
    }

    @Test
    void recordPropertiesCarryTypeAndDocDescription() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj metadata = (Json.Obj) defs.get("Metadata");
        assertThat(metadata.get("type")).isEqualTo(new Json.Str("object"));

        Json.Obj props = (Json.Obj) metadata.get("properties");
        Json.Obj description = (Json.Obj) props.get("description");
        assertThat(description.get("type")).isEqualTo(new Json.Str("string"));
        assertThat(description.get("description"))
                .isEqualTo(new Json.Str("Free-text description of the resource; never identity."));
    }

    @Test
    void scalarFormTypesAreInlinedNotEmittedAsObjects() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");

        // FromRef: both subtypes are the string form, so the union collapses to a single string.
        Json.Obj fromRef = (Json.Obj) defs.get("FromRef");
        assertThat(fromRef.get("type")).isEqualTo(new Json.Str("string"));
        assertThat(fromRef.get("oneOf")).isNull();

        // Scalar subtypes are inlined — they get no $def of their own.
        assertThat(defs.get("FromRef.Literal")).isNull();
        assertThat(defs.get("TableRef.Literal")).isNull();
        assertThat(defs.get("TableRef.Regex")).isNull();

        // TableRef: a bare string (literal or regex) OR the Spec object.
        Json.Obj tableRef = (Json.Obj) defs.get("TableRef");
        Json.Arr oneOf = (Json.Arr) tableRef.get("oneOf");
        assertThat(oneOf.items()).containsExactly(
                new Json.Obj(List.of(new Json.Entry("type", new Json.Str("string")))),
                Json.ref("TableRef.Spec"));
        assertThat(defs.get("TableRef.Spec")).isNotNull();
    }

    @Test
    void fieldRuleCollapsesToPermissiveAndPushFormatIsStringOrObject() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");

        // FieldRule has an "any literal" form, so the value is unconstrained (its forms live in
        // the description, not in a oneOf that nothing could satisfy uniquely).
        Json.Obj fieldRule = (Json.Obj) defs.get("FieldRule");
        assertThat(fieldRule.get("type")).isNull();
        assertThat(fieldRule.get("oneOf")).isNull();
        assertThat(defs.get("FieldRule.Rename")).isNull();
        assertThat(defs.get("FieldRule.Drop")).isNull();
        assertThat(defs.get("FieldRule.Literal")).isNull();

        // PushFormat: a "=CEL" string OR a bare field-rule map (Fields unwraps to its map).
        Json.Obj pushFormat = (Json.Obj) defs.get("PushFormat");
        Json.Arr oneOf = (Json.Arr) pushFormat.get("oneOf");
        assertThat(oneOf.items()).containsExactly(
                new Json.Obj(List.of(new Json.Entry("type", new Json.Str("string")))),
                new Json.Obj(List.of(
                        new Json.Entry("type", new Json.Str("object")),
                        new Json.Entry("additionalProperties", Json.ref("FieldRule")))));
        assertThat(defs.get("PushFormat.Fields")).isNull();
    }

    @Test
    void resourceObjectsCarryVersionAndKindConstants() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj props = (Json.Obj) ((Json.Obj) defs.get("SourceResource")).get("properties");
        assertThat(((Json.Obj) props.get("version")).get("const")).isEqualTo(new Json.Str("tapstate/v1"));
        assertThat(((Json.Obj) props.get("kind")).get("const")).isEqualTo(new Json.Str("source"));
    }

    @Test
    void objectsAreClosedAndListRequiredProperties() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj source = (Json.Obj) defs.get("SourceResource");
        assertThat(source.get("additionalProperties")).isEqualTo(new Json.Bool(false));
        Json.Arr required = (Json.Arr) source.get("required");
        assertThat(required.items()).containsExactly(
                new Json.Str("version"), new Json.Str("kind"),
                new Json.Str("id"), new Json.Str("connector"));
    }

    @Test
    void aNodesExecutionTakesATargetForTheClusterAndNothingPerMember() {
        // An author writes the target for the whole cluster and nothing else: how many run on each member is
        // worked out when a run is planned, so a per-member count is a field the schema does not have, and the
        // target is a whole number - "auto" and other words are not targets.
        Json.Obj execution = (Json.Obj) ((Json.Obj) generator.generateTree().get("$defs")).get("ExecutionSpec");
        assertThat(execution.get("additionalProperties")).isEqualTo(new Json.Bool(false));
        Json.Obj properties = (Json.Obj) execution.get("properties");
        assertThat(properties.entries()).extracting(Json.Entry::key).containsExactly("parallelism", "batch");
        assertThat(((Json.Obj) properties.get("parallelism")).get("type")).isEqualTo(new Json.Str("integer"));
    }

    @Test
    void enumsCarryTypeAndPerValueDescriptions() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj mode = (Json.Obj) defs.get("SourceMode");
        assertThat(mode.get("type")).isEqualTo(new Json.Str("string"));
        assertThat(mode.get("description")).isInstanceOf(Json.Str.class);

        Json.Arr oneOf = (Json.Arr) mode.get("oneOf");
        assertThat(oneOf.items().getFirst()).isEqualTo(new Json.Obj(List.of(
                new Json.Entry("const", new Json.Str("cdc")),
                new Json.Entry("description",
                        new Json.Str("Change data capture — an unbounded stream of inserts, updates and deletes.")))));
    }

    @Test
    void inlineAndReusableServeAcceptTheCanonicalSingleReferenceAndMultipleInputs() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        for (String name : List.of("ServeBlock.Inline", "ServeBlock.Use")) {
            Json.Obj properties = (Json.Obj) ((Json.Obj) defs.get(name)).get("properties");
            Json.Obj from = (Json.Obj) properties.get("from");
            assertThat(((Json.Arr) from.get("oneOf")).items()).as(name).containsExactly(
                    Json.ref("FromRef"),
                    new Json.Obj(List.of(
                            new Json.Entry("type", new Json.Str("array")),
                            new Json.Entry("items", Json.ref("FromRef")))));
        }
    }

    @Test
    void transformInputsAcceptTheSameFlowFormsAsServeAndAlsoAliasMaps() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");

        Json.Obj fromClause = (Json.Obj) defs.get("FromClause");
        Json.Arr oneOf = (Json.Arr) fromClause.get("oneOf");
        Json.Obj serveProperties = (Json.Obj) ((Json.Obj) defs.get("ServeBlock.Inline")).get("properties");
        Json.Obj serveFrom = (Json.Obj) serveProperties.get("from");
        assertThat(oneOf.items()).containsExactly(
                new Json.Obj(List.of(new Json.Entry("oneOf", serveFrom.get("oneOf")))),
                new Json.Obj(List.of(
                        new Json.Entry("type", new Json.Str("object")),
                        new Json.Entry("additionalProperties", Json.ref("FromRef")))));
        assertThat(defs.get("FromClause.Flow")).isNull();
        assertThat(defs.get("FromClause.Aliases")).isNull();

        // FromRef itself collapses to a bare string.
        assertThat(((Json.Obj) defs.get("FromRef")).get("type")).isEqualTo(new Json.Str("string"));
    }

    @Test
    void transformBodyIsFlattenedWithATypeDiscriminator() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");

        // Step.Inline composes the body variants in via allOf, staying open to their fields.
        Json.Obj inline = (Json.Obj) defs.get("Step.Inline");
        assertThat(inline.get("unevaluatedProperties")).isEqualTo(new Json.Bool(false));
        assertThat(inline.get("additionalProperties")).isNull();
        assertThat(((Json.Arr) inline.get("allOf")).items()).containsExactly(Json.ref("TransformBody"));
        Json.Obj inlineProps = (Json.Obj) inline.get("properties");
        assertThat(inlineProps.get("body")).isNull();   // flattened, not a nested property
        assertThat(inlineProps.get("from")).isNotNull();

        // Each variant is a partial: a required `type` const plus its fields, left open.
        Json.Obj js = (Json.Obj) defs.get("TransformBody.Js");
        Json.Obj jsProps = (Json.Obj) js.get("properties");
        assertThat(((Json.Obj) jsProps.get("type")).get("const")).isEqualTo(new Json.Str("js"));
        assertThat(jsProps.get("script")).isNotNull();
        assertThat(js.get("additionalProperties")).isNull();
        assertThat(((Json.Arr) js.get("required")).items()).contains(new Json.Str("type"));
    }

    @Test
    void documentedDefaultsAreEmittedWithTheRightJsonType() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj settings = (Json.Obj) ((Json.Obj) defs.get("Settings")).get("properties");
        assertThat(((Json.Obj) settings.get("batch_size")).get("default")).isEqualTo(new Json.Num("1000"));
        assertThat(((Json.Obj) settings.get("error_policy")).get("default")).isEqualTo(new Json.Str("fail"));

        Json.Obj sync = (Json.Obj) ((Json.Obj) defs.get("SyncElement")).get("properties");
        assertThat(((Json.Obj) sync.get("write_mode")).get("default")).isEqualTo(new Json.Str("upsert"));
        assertThat(((Json.Obj) sync.get("create_match_index")).get("type")).isEqualTo(new Json.Str("boolean"));
        assertThat(((Json.Obj) sync.get("create_match_index")).get("default")).isEqualTo(new Json.Bool(false));
    }

    @Test
    void syncMatchFieldsAreOrderedStringListsAndFinalTableOverrides() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj sync = (Json.Obj) ((Json.Obj) defs.get("SyncElement")).get("properties");
        Json.Obj fields = (Json.Obj) sync.get("match_fields");
        Json.Obj byTable = (Json.Obj) sync.get("match_fields_by_table");

        assertThat(fields.get("type")).isEqualTo(new Json.Str("array"));
        assertThat(fields.get("minItems")).isEqualTo(new Json.Num("1"));
        assertThat(fields.get("uniqueItems")).isEqualTo(new Json.Bool(true));
        assertNonblankString((Json.Obj) fields.get("items"));
        assertThat(byTable.get("type")).isEqualTo(new Json.Str("object"));
        assertThat(byTable.get("minProperties")).isEqualTo(new Json.Num("1"));
        assertNonblankString((Json.Obj) byTable.get("propertyNames"));
        Json.Obj values = (Json.Obj) byTable.get("additionalProperties");
        assertThat(values.get("type")).isEqualTo(new Json.Str("array"));
        assertThat(values.get("minItems")).isEqualTo(new Json.Num("1"));
        assertThat(values.get("uniqueItems")).isEqualTo(new Json.Bool(true));
        assertNonblankString((Json.Obj) values.get("items"));

        Json.Arr conditions = (Json.Arr) ((Json.Obj) defs.get("SyncElement")).get("allOf");
        Json.Obj condition = (Json.Obj) conditions.items().getFirst();
        Json.Obj conditionSchema = (Json.Obj) condition.get("if");
        Json.Obj createsIndex = new Json.Obj(List.of(
                new Json.Entry("properties", new Json.Obj(List.of(
                        new Json.Entry("create_match_index", new Json.Obj(List.of(
                                new Json.Entry("const", new Json.Bool(true)))))))),
                new Json.Entry("required", new Json.Arr(List.of(new Json.Str("create_match_index"))))));
        assertThat(conditionSchema.get("anyOf")).isEqualTo(new Json.Arr(List.of(
                required("match_fields"), required("match_fields_by_table"), createsIndex)));
        Json.Obj writeMode = (Json.Obj) ((Json.Obj) condition.get("then")).get("properties");
        assertThat(((Json.Obj) writeMode.get("write_mode")).get("const")).isEqualTo(new Json.Str("upsert"));
    }

    @Test
    void yamlKeysMatchTheCanonicalWriterIncludingItsExceptions() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");

        // pipeline `source` (singular) is scalar-or-list — not the Java field name `sources`.
        Json.Obj pipeline = (Json.Obj) ((Json.Obj) defs.get("PipelineResource")).get("properties");
        assertThat(pipeline.get("sources")).isNull();
        Json.Obj source = (Json.Obj) pipeline.get("source");
        assertThat(source).isNotNull();
        // The element is a union now -- a bare id, or an object carrying this pipeline's own srs
        // switch for that source -- so the scalar branch sits one $ref down instead of inline. What
        // has to stay true is that `source: src_a` still validates, not where the branch is written,
        // so the ref is resolved rather than the assertion being weakened to whatever is emitted.
        assertThat(((Json.Arr) source.get("oneOf")).items()).contains(
                new Json.Obj(List.of(new Json.Entry("$ref", new Json.Str("#/$defs/SourceRef")))));
        List<Json> element = ((Json.Arr) ((Json.Obj) defs.get("SourceRef")).get("oneOf")).items();
        assertThat(element).contains(
                new Json.Obj(List.of(new Json.Entry("type", new Json.Str("string")))),
                new Json.Obj(List.of(new Json.Entry("$ref", new Json.Str("#/$defs/SourceRef.Spec")))));
        // Either local setting may be omitted on an authored Source reference.
        Json.Obj spec = (Json.Obj) defs.get("SourceRef.Spec");
        assertThat(((Json.Arr) spec.get("required")).items())
                .containsExactly(new Json.Str("id"));
        Json.Obj refProperties = (Json.Obj) spec.get("properties");
        assertThat(((Json.Obj) refProperties.get("srs")).get("type")).isEqualTo(new Json.Str("boolean"));
        assertThat(((Json.Obj) refProperties.get("nodeConfig")).get("type")).isEqualTo(new Json.Str("object"));

        // embed keeps camelCase keys (the canonical writer's exception to snake_case).
        Json.Obj embed = (Json.Obj) ((Json.Obj) defs.get("Embed")).get("properties");
        assertThat(((Json.Obj) embed.get("arrayKey")).get("deprecated")).isEqualTo(new Json.Bool(true));
        assertThat(((Json.Obj) embed.get("key")).get("deprecated")).isNull();
        assertThat(embed.get("array_key")).isNull();
        assertThat(embed.get("ignoreUpdates")).isNotNull();
        assertThat(embed.get("trackKeyChanges")).isNotNull();

        // the root carries its own key-tracking switch, in camelCase like the embed's
        Json.Obj nestRoot = (Json.Obj) ((Json.Obj) defs.get("NestRoot")).get("properties");
        assertThat(nestRoot.get("trackKeyChanges")).isNotNull();
        assertThat(nestRoot.get("track_key_changes")).isNull();

        Json.Obj nest = (Json.Obj) ((Json.Obj) defs.get("TransformBody.Nest")).get("properties");
        Json.Obj state = (Json.Obj) nest.get("state");
        assertThat(state.get("$ref")).isEqualTo(new Json.Str("#/$defs/NestStateStorage"));
        assertThat(state.get("description")).isNotNull();
        Json.Obj stateProperties =
                (Json.Obj) ((Json.Obj) defs.get("NestStateStorage")).get("properties");
        assertThat(stateProperties.get("database")).isNotNull();
    }

    @Test
    void flatAndRollupEmbedsOmitPathWhileOtherShapesStillRequireIt() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj embed = (Json.Obj) defs.get("Embed");

        assertThat(((Json.Arr) embed.get("required")).items())
                .containsExactlyInAnyOrder(new Json.Str("from"), new Json.Str("on"), new Json.Str("as"));
        Json.Obj conditional = (Json.Obj) ((Json.Arr) embed.get("allOf")).items().getFirst();
        assertThat(shapeOf(conditional)).isEqualTo(new Json.Str("flat"));
        Json.Arr flatRules = (Json.Arr) ((Json.Obj) conditional.get("then")).get("allOf");
        assertThat(flatRules.items()).containsExactly(not(required("path")), not(required("arrayKey")),
                not(required("rollup")));

        Json.Obj rollup = (Json.Obj) conditional.get("else");
        assertThat(shapeOf(rollup)).isEqualTo(new Json.Str("rollup"));
        Json.Arr rollupRules = (Json.Arr) ((Json.Obj) rollup.get("then")).get("allOf");
        assertThat(rollupRules.items()).containsExactly(not(required("path")), required("rollup"));
        assertThat(rollup.get("else")).isEqualTo(required("path"));

        Json.Obj properties = (Json.Obj) embed.get("properties");
        assertThat(properties.get("rollup")).isNotNull();
        Json.Obj field = (Json.Obj) ((Json.Obj) defs.get("RollupField")).get("properties");
        assertThat(field.get("count_distinct")).isNotNull();
        assertThat(field.get("default")).isNotNull();
        assertThat(field.get("last")).isNotNull();
    }

    private static Json shapeOf(Json.Obj conditional) {
        Json.Obj when = (Json.Obj) conditional.get("if");
        return ((Json.Obj) ((Json.Obj) when.get("properties")).get("as")).get("const");
    }

    private static void assertNonblankString(Json.Obj schema) {
        assertThat(schema.get("type")).isEqualTo(new Json.Str("string"));
        assertThat(schema.get("minLength")).isEqualTo(new Json.Num("1"));
        assertThat(schema.get("pattern")).isEqualTo(new Json.Str("\\S"));
    }

    private static Json.Obj required(String field) {
        return new Json.Obj(List.of(new Json.Entry("required", new Json.Arr(List.of(new Json.Str(field))))));
    }

    private static Json.Obj not(Json.Obj schema) {
        return new Json.Obj(List.of(new Json.Entry("not", schema)));
    }

    @Test
    void everyGrammarElementIsDocumented() {
        assertThat(generator.undocumented())
                .as("every grammar type, field and enum constant needs an @Doc — an undocumented "
                        + "element would reach the schema without a description")
                .isEmpty();
    }

    @Test
    void sourceRefSpecDeclaresStartFromPropertyAndMatchesBundledSchema() {
        Json.Obj defs = (Json.Obj) generator.generateTree().get("$defs");
        Json.Obj spec = (Json.Obj) defs.get("SourceRef.Spec");
        Json.Obj properties = (Json.Obj) spec.get("properties");
        assertThat(properties.entries()).extracting(Json.Entry::key)
                .containsExactlyInAnyOrder("id", "as", "srs", "start_from", "nodeConfig");
        Json.Obj startFrom = (Json.Obj) properties.get("start_from");
        assertThat(startFrom.get("type")).isEqualTo(new Json.Str("string"));
        assertThat(TapstateSchema.json()).isEqualTo(generator.generate());
    }
}
