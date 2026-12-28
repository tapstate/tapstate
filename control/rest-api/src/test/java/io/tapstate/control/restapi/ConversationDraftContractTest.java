package io.tapstate.control.restapi;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConversationDraftContractTest {
    private final JsonMapper json = JsonMapper.builder().build();

    @Test void reviewedWebMutationIncludesSettingsDestinationAndEveryRelationship() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json").readAllBytes(), Map.class));
        var view = AssistantWizardJson.object(fixture.get("candidateWizard"));
        var body = AssistantWizardJson.object(fixture.get("draft"));
        var original = new LinkedHashMap<>(body);
        var wizard = new LinkedHashMap<>(AssistantWizardJson.object(body.get("wizard")));
        wizard.put("related", List.of());
        original.put("wizard", wizard);
        var base = PipelineDraftJson.read(json, original, "orders-sync", 1, "author");
        var review = new ConversationJson(json);
        review.checkMutation(base, view, body, "author");
        for (var changed : List.of("name", "description", "baseArtifactHash", "settings", "wizard")) {
            var tampered = new LinkedHashMap<>(body);
            tampered.put(changed, switch (changed) {
                case "settings" -> Map.of("readMode", "snapshot_only");
                case "wizard" -> wizard;
                default -> "substitution";
            });
            assertThatThrownBy(() -> review.checkMutation(base, view, tampered, "author")).isInstanceOf(TapstateException.class);
        }
    }

    @Test void modelEvidenceRefusesAmbiguousNamesUnprovenObjectKeysAndIncompatibleJoins() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json").readAllBytes(), Map.class));
        var draft = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")), "orders-sync", 1, "author");
        var orders = table("orders", List.of("id"), "int", "customer_id");
        var items = table("order_items", List.of("id"), "int", "order_id");
        var customers = table("customers", List.of("id"), "int", "name");
        var input = Map.of("sourceId","orders_mysql","tables",List.of(orders,items,customers));
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",List.of(input)))).isTrue();
        var raw = AssistantWizardJson.object(fixture.get("draft"));
        var related = AssistantWizardJson.list(AssistantWizardJson.object(raw.get("wizard")).get("related"));
        var itemsRelation = AssistantWizardJson.object(AssistantWizardJson.object(related.get(1)).get("relation"));
        itemsRelation.put("arrayKey", List.of("order_id"));
        var collapsed = PipelineDraftJson.read(json, raw, "orders-sync", 1, "author");
        assertThat(collapsed.wizard().related().get(1).relation().arrayKey()).containsExactly("order_id");
        assertThat(AssistantModelEvidence.supports(collapsed.wizard(), Map.of("sources", List.of(input)))).isFalse();
        for (var unproven : List.of(table("customers",List.of("name"),"int","name"),
                table("customers",List.of("id"),"varchar","name"),table("customers",List.of(),"int","name"))) {
            assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources", List.of(
                    Map.of("sourceId","orders_mysql","tables",List.of(orders,items,unproven)))))).isFalse();
        }
        var two = List.of(input, Map.of("sourceId","other","tables",List.of(orders, customers)));
        Map<String,Set<String>> proposed = Map.of("orders_mysql",
                new LinkedHashSet<>(List.of("orders", "customers", "order_items")));
        var first = AssistantModelEvidence.ambiguity(proposed, Map.of(), Map.of("sources", two));
        assertThat((List<?>)first.get("unresolvedTables")).hasSize(2);
        var order = Map.of("sourceId", "orders_mysql", "table", "orders");
        var next = AssistantModelEvidence.ambiguity(proposed, Map.of(),
                Map.of("sources", two, "references", List.of(order)));
        assertThat(next.get("choices")).isEqualTo(List.of(
                Map.of("sourceId","orders_mysql","table","customers"), Map.of("sourceId","other","table","customers")));
        assertThat((List<?>)next.get("companionTables")).hasSize(2);
        var sources = List.of(input, Map.of("sourceId","other","tables",List.of(customers)));
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",sources))).isFalse();
        var selected = Map.of("sourceId","orders_mysql","table","customers");
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",sources,"references",List.of(selected))))
                .isTrue();
    }

    @Test void fieldDifferencesRequireAuthorizedColumnsAndAnExactProjection() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json")
                .readAllBytes(), Map.class));
        var wizard = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")),
                "orders-sync", 1, "author").wizard();
        Map<String,Object> context = Map.of("sources", List.of(Map.of("sourceId", "orders_mysql",
                "tables", List.of(table("customers", List.of("id"), "int", "name")))));
        java.util.function.Function<String, PipelineDraft.Wizard> mapped = expr -> new PipelineDraft.Wizard(
                wizard.root(), wizard.related(), List.of(new PipelineDraft.Transform("project", "map",
                Map.of("customer", expr))), wizard.output());
        var unguarded = mapped.apply("={'name': after.customer.name}");
        assertThat(AssistantModelEvidence.outputFields(wizard, unguarded, context)).isEmpty();
        var guarded = mapped.apply("=has(after.customer) ? {'name': after.customer.name} : dyn(null)");
        assertThat(AssistantModelEvidence.outputFields(wizard, guarded, Map.of())).isEmpty();
        assertThat(AssistantModelEvidence.outputFields(wizard, guarded, context))
                .containsExactly(Map.of("path", "customer", "before", List.of("id", "name"), "after", List.of("name")));
        var refinement = new PipelineDraft.Transform("refine", "map",
                Map.of("customer", "=has(after.customer) ? {'name': after.customer.name} : dyn(null)"));
        var repeated = new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(guarded.transforms().getFirst(), refinement), wizard.output());
        assertThat(AssistantModelEvidence.outputFields(guarded, repeated, context)).isEmpty();
        var narrow = new PipelineDraft.Transform("refine", "map", Map.of("customer",
                "=has(after.customer) && after.customer != null ? {'name': after.customer.name} : dyn(null)"));
        var safe = new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(guarded.transforms().getFirst(), narrow), wizard.output());
        assertThat(AssistantModelEvidence.outputFields(guarded, safe, context))
                .containsExactly(Map.of("path", "customer", "before", List.of("name"), "after", List.of("name")));
        for (String uncertain : List.of("={'name': after.customer.id}", "={'phone': after.customer.phone}",
                "={'name': before.customer.name}", "={'name': after.other.name}", "=after.customer", "={'name': 1}",
                "=has(after.other) ? {'name': after.customer.name} : dyn(null)")) {
            assertThat(AssistantModelEvidence.outputFields(wizard, mapped.apply(uncertain), context)).isEmpty();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"after.items.product", "after.items['product']"})
    void arrayElementsCannotProveADirectObjectProjection(String member) throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json")
                .readAllBytes(), Map.class));
        var wizard = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")),
                "orders-sync", 1, "author").wizard();
        Map<String,Object> context = Map.of("sources", List.of(Map.of("sourceId", "orders_mysql",
                "tables", List.of(table("order_items", List.of("id"), "int", "product")))));
        var rows = List.of(Map.of("id", 1L, "product", "keyboard"), Map.of("id", 2L, "product", "mouse"));
        var runtime = dev.cel.runtime.CelRuntimeFactory.standardCelRuntimeBuilder().build();
        String objectProjection = "{'product': " + member + "}";
        var invalid = runtime.createProgram(io.tapstate.core.dsl.RowExpressions.valueAst(objectProjection));
        assertThatThrownBy(() -> invalid.eval(Map.of("after", Map.of("items", rows))))
                .isInstanceOf(dev.cel.runtime.CelEvaluationException.class);
        var candidate = new PipelineDraft.Wizard(wizard.root(), wizard.related(), List.of(
                new PipelineDraft.Transform("project-items", "map", Map.of("items", "=" + objectProjection))), wizard.output());
        assertThat(AssistantModelEvidence.outputFields(wizard, candidate, context)).isEmpty();

        String arrayProjection = "after.items.map(item, {'product': item.product})";
        var valid = runtime.createProgram(io.tapstate.core.dsl.RowExpressions.valueAst(arrayProjection));
        assertThat(valid.eval(Map.of("after", Map.of("items", rows))))
                .isEqualTo(List.of(Map.of("product", "keyboard"), Map.of("product", "mouse")));
        var mapped = new PipelineDraft.Wizard(wizard.root(), wizard.related(), List.of(
                new PipelineDraft.Transform("project-items", "map", Map.of("items", "=" + arrayProjection))), wizard.output());
        var inputs = Map.<String,Object>of("sources", List.of(Map.of("sourceId", "orders_mysql", "tables", List.of(
                table("orders", List.of("id"), "int", "customer_id"),
                table("order_items", List.of("id"), "int", "order_id"),
                table("customers", List.of("id"), "int", "name")))));
        assertThat(AssistantModelEvidence.supports(mapped, inputs)).isTrue();
        assertThat(AssistantModelEvidence.supports(candidate, inputs)).isFalse();
        for (var steps : List.of(
                List.of(new PipelineDraft.Transform("guarded", "map",
                        Map.of("items", "=has(after.items) ? " + objectProjection + " : dyn(null)"))),
                List.of(new PipelineDraft.Transform("paid", "filter", Map.of("expr", "after.id > 0")),
                        candidate.transforms().getFirst()))) {
            var unsafe = new PipelineDraft.Wizard(wizard.root(), wizard.related(), steps, wizard.output());
            assertThat(AssistantModelEvidence.supports(unsafe, inputs)).as(steps.toString()).isFalse();
        }
        String predicate = member + " == 'keyboard'";
        var badFilter = runtime.createProgram(io.tapstate.core.dsl.RowExpressions.predicateAst(predicate));
        assertThatThrownBy(() -> badFilter.eval(Map.of("after", Map.of("items", rows))))
                .isInstanceOf(dev.cel.runtime.CelEvaluationException.class);
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(new PipelineDraft.Transform("first", "map", Map.of("product", "=after.items[0].product"))),
                wizard.output()), inputs)).isTrue();
        var matches = new PipelineDraft.Transform("matches", "filter",
                Map.of("expr", "after.items.exists(item, item.product == 'keyboard')"));
        var move = new PipelineDraft.Transform("move", "map", Map.of("products", "$items"));
        var read = new PipelineDraft.Transform("read", "map", Map.of("first", "=after.products.product"));
        var overwrite = new PipelineDraft.Transform("replace", "map", Map.of("products", "={'product': 'fixed'}"));
        for (var steps : List.of(List.of(matches), List.of(move, overwrite, read))) {
            var safe = new PipelineDraft.Wizard(wizard.root(), wizard.related(), steps, wizard.output());
            assertThat(AssistantModelEvidence.supports(safe, inputs)).as(steps.toString()).isTrue();
        }
        org.assertj.core.api.SoftAssertions.assertSoftly(check -> {
            for (var steps : List.of(List.of(new PipelineDraft.Transform("bad", "filter", Map.of("expr", predicate))),
                    List.of(move, read))) {
                var unsafe = new PipelineDraft.Wizard(wizard.root(), wizard.related(), steps, wizard.output());
                check.assertThat(AssistantModelEvidence.supports(unsafe, inputs)).as(steps.toString()).isFalse();
            }
        });
        // Array mapping remains valid, but its element projection is outside this evidence recognizer.
        assertThat(AssistantModelEvidence.outputFields(wizard, mapped, context)).isEmpty();
        assertThat(AssistantModelEvidence.outputFields(wizard, wizard, context))
                .containsExactly(Map.of("path", "items", "before", List.of("id", "product"), "after", List.of("id", "product")));
    }

    @Test void computedObjectProjectionKeepsItsNullableShapeAcrossMaps() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json")
                .readAllBytes(), Map.class));
        var wizard = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")),
                "orders-sync", 1, "author").wizard();
        var context = Map.<String,Object>of("sources", List.of(Map.of("sourceId", "orders_mysql", "tables", List.of(
                table("orders", List.of("id"), "int", "customer_id"),
                table("customers", List.of("id"), "int", "name"),
                table("order_items", List.of("id"), "int", "order_id")))));
        var project = new PipelineDraft.Transform("project", "map", Map.of("customer",
                "=has(after.customer) ? {'name': after.customer.name} : dyn(null)"));
        for (String expression : List.of("after.customer.name", "has(after.customer) ? after.customer.name : ''",
                "after.id > 0 ? after.customer.name : ''")) {
            var next = new PipelineDraft.Transform("next", "map", Map.of("customerName", "=" + expression));
            assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                    List.of(project, next), wizard.output()), context)).as(expression).isFalse();
        }
        var safe = new PipelineDraft.Transform("next", "map", Map.of("customerName",
                "=has(after.customer) && after.customer != null ? after.customer.name : ''"));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(project, safe), wizard.output()), context)).isTrue();
        var rename = new PipelineDraft.Transform("rename", "map", Map.of("client", "$customer"));
        var renamedRead = new PipelineDraft.Transform("next", "map", Map.of("customerName", "=after.client.name"));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(project, rename, renamedRead), wizard.output()), context)).isFalse();
        var refine = new PipelineDraft.Transform("refine", "map", Map.of("customer",
                "=after.customer != null ? {'name': after.customer.name} : dyn(null)"));
        var refinedRead = new PipelineDraft.Transform("next", "map", Map.of("customerName", "=after.customer.name"));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(project, refine, refinedRead), wizard.output()), context)).isFalse();
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(project, refine, safe), wizard.output()), context)).isTrue();
        var snapshot = new PipelineDraft.Transform("matched", "filter", Map.of("expr", "op == 'r' && has(after.customer)"));
        var read = new PipelineDraft.Transform("next", "map", Map.of("customerName", "=after.customer.name"));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(project, snapshot, read), wizard.output()), context)).isFalse();
        var nonnull = new PipelineDraft.Transform("matched", "filter",
                Map.of("expr", "op == 'i' && has(after.customer) && after.customer != null"));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(), wizard.related(),
                List.of(project, nonnull, read), wizard.output()), context)).isTrue();
    }

    @Test void inheritedJoinsBindAliasesToTheirSavedColumns() {
        var columns = List.of("id", "account_id", "billing_id", "other_id").stream()
                .map(field -> Map.of("name", field, "type", "int")).toList();
        var tables = List.of("orders", "customers").stream()
                .map(name -> Map.of("name", name, "primaryKey", List.of("id"), "fields", columns)).toList();
        var context = Map.<String,Object>of("sources", List.of(Map.of("sourceId", "src", "tables", tables)));
        var saved = aliasedJoin("account_id", "billing_id", "account_id");
        assertThat(AssistantModelEvidence.supports(saved, context, saved)).isTrue();
        for (var redirected : List.of(aliasedJoin("other_id", "billing_id", "account_id"),
                aliasedJoin("account_id", "other_id", "account_id"),
                aliasedJoin("account_id", "billing_id", "other_id"))) {
            assertThat(AssistantModelEvidence.supports(redirected, context, saved)).isFalse();
        }
    }

    private static PipelineDraft.Wizard aliasedJoin(String primary, String fallback, String child) {
        var root = new PipelineDraft.Root("root", "src", "orders", List.of("id"),
                List.of(new PipelineDraft.Transform("parent-alias", "map",
                        Map.of("customer_ref", "$" + primary, "fallback_ref", "$" + fallback))));
        var relation = new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("id", "customer_ref")),
                PipelineDraft.Shape.OBJECT, "customer", List.of("id"), List.of(), null, null,
                List.of(Map.of("alternate_ref", "fallback_ref")));
        var customer = new PipelineDraft.Related("customer", "root", "src", "customers", relation,
                List.of(new PipelineDraft.Transform("child-alias", "map", Map.of("alternate_ref", "$" + child))));
        return new PipelineDraft.Wizard(root, List.of(customer), List.of(),
                new PipelineDraft.Output("atlas", Map.of("sourceId", "dst", "table", "orders", "writeMode", "upsert")));
    }

    @Test void preprocessingMustPreserveItemIdentityAndBothJoinSides() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json").readAllBytes(), Map.class));
        var wizard = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")), "orders-sync", 1, "author").wizard();
        var context = Map.<String,Object>of("sources", List.of(Map.of("sourceId", "orders_mysql", "tables", List.of(
                table("orders", List.of("id"), "int", "customer_id"),
                table("customers", List.of("id"), "int", "name"),
                table("order_items", List.of("id"), "int", "order_id")))));
        var program = dev.cel.runtime.CelRuntimeFactory.standardCelRuntimeBuilder().build()
                .createProgram(io.tapstate.core.dsl.RowExpressions.valueAst("after.order_id"));
        var rows = List.of(Map.of("id", 1L, "order_id", 10086L), Map.of("id", 2L, "order_id", 10086L));
        assertThat(rows).extracting(row -> row.get("id")).containsExactly(1L, 2L);
        assertThat(List.of(program.eval(Map.of("after", rows.getFirst())), program.eval(Map.of("after", rows.getLast()))))
                .containsExactly(10086L, 10086L);
        for (String field : List.of("id", "order_id")) {
            var items = wizard.related().get(1);
            var changed = new PipelineDraft.Related(items.id(), items.parentId(), items.sourceId(), items.table(), items.relation(),
                    List.of(new PipelineDraft.Transform("colliding-items", "map", Map.of(field, "=after.order_id"))));
            var candidate = new PipelineDraft.Wizard(wizard.root(), List.of(wizard.related().getFirst(), changed), List.of(), wizard.output());
            // Distinct original item IDs 1 and 2 now both become their common order ID 10086.
            assertThat(AssistantModelEvidence.supports(candidate, context)).as("changed item %s", field).isFalse();
            assertThat(AssistantModelEvidence.supports(candidate, context, candidate)).as("saved transforms still need evidence").isFalse();
        }
        var extraItems = Map.of("name", "order_items", "primaryKey", List.of("id"), "fields", List.of(
                Map.of("name", "id", "type", "int"), Map.of("name", "order_id", "type", "int"),
                Map.of("name", "other_order", "type", "int")));
        var overwritten = wizard.related().get(1);
        var overwrittenJoin = new PipelineDraft.Related(overwritten.id(), overwritten.parentId(), overwritten.sourceId(),
                overwritten.table(), overwritten.relation(), List.of(new PipelineDraft.Transform("replace-join", "map",
                        Map.of("order_id", "$other_order"))));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(),
                List.of(wizard.related().getFirst(), overwrittenJoin), List.of(), wizard.output()),
                Map.of("sources", List.of(Map.of("sourceId", "orders_mysql", "tables", List.of(
                        table("orders", List.of("id"), "int", "customer_id"),
                        table("customers", List.of("id"), "int", "name"), extraItems)))))).isFalse();
        var relation = overwritten.relation();
        var customArray = new PipelineDraft.Related(overwritten.id(), overwritten.parentId(), overwritten.sourceId(),
                overwritten.table(), new PipelineDraft.Relation(relation.on(), relation.shape(), relation.path(),
                        relation.key(), List.of("other_order")), List.of(new PipelineDraft.Transform("collapse-array", "map",
                        Map.of("other_order", "=after.order_id"))));
        var authoredArray = new PipelineDraft.Wizard(wizard.root(), List.of(wizard.related().getFirst(), customArray), List.of(), wizard.output());
        assertThat(AssistantModelEvidence.supports(authoredArray,
                Map.of("sources", List.of(Map.of("sourceId", "orders_mysql", "tables", List.of(
                        table("orders", List.of("id"), "int", "customer_id"),
                        table("customers", List.of("id"), "int", "name"), extraItems)))), authoredArray)).isFalse();
        var originalItems = wizard.related().get(1);
        var originalRelation = originalItems.relation();
        var renamedKey = new PipelineDraft.Related(originalItems.id(), originalItems.parentId(), originalItems.sourceId(),
                originalItems.table(), new PipelineDraft.Relation(originalRelation.on(), originalRelation.shape(), originalRelation.path(),
                        List.of("item_key"), List.of()), List.of(new PipelineDraft.Transform("rename-key", "map", Map.of("item_key", "$id"))));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(wizard.root(),
                List.of(wizard.related().getFirst(), renamedKey), List.of(), wizard.output()), context)).isTrue();
        var root = wizard.root();
        var changedRoot = new PipelineDraft.Root(root.id(), root.sourceId(), root.table(), root.key(),
                List.of(new PipelineDraft.Transform("change-join", "map", Map.of("customer_id", 42))));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(changedRoot, wizard.related(), List.of(), wizard.output()), context)).isFalse();
        var safeRoot = new PipelineDraft.Root(root.id(), root.sourceId(), root.table(), root.key(),
                List.of(new PipelineDraft.Transform("filter", "filter", Map.of("expr", "id > 0")),
                        new PipelineDraft.Transform("copy", "map", Map.of("id", "$id", "label", "safe"))));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(safeRoot, wizard.related(), List.of(), wizard.output()), context)).isTrue();
    }

    @Test void consumedNestedRenameCannotLeaveEvidenceAtTheOldPath() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json").readAllBytes(), Map.class));
        var wizard = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")), "orders-sync", 1, "author").wizard();
        var renamed = new PipelineDraft.Wizard(wizard.root(), wizard.related(), List.of(
                new PipelineDraft.Transform("rename", "map", Map.of("buyer", "$customer"))), wizard.output());
        var context = Map.<String,Object>of("sources", List.of(Map.of("sourceId", "orders_mysql", "tables", List.of(
                table("customers", List.of("id"), "int", "name")))));
        assertThat(AssistantModelEvidence.outputFields(wizard, renamed, context)).isEmpty();
    }

    private static Map<String,Object> table(String name, List<String> primary, String type, String other) {
        return Map.of("name",name,"primaryKey",primary,"fields",List.of(
                Map.of("name","id","type",type),Map.of("name",other,"type",type)));
    }

}
