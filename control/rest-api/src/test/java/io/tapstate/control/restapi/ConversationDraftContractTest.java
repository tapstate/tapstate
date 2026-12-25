package io.tapstate.control.restapi;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
        var first = AssistantModelEvidence.ambiguity(draft.wizard(), Map.of("sources", two));
        assertThat((List<?>)first.get("unresolvedTables")).hasSize(2);
        var order = Map.of("sourceId", "orders_mysql", "table", "orders");
        var next = AssistantModelEvidence.ambiguity(draft.wizard(), Map.of("sources", two, "references", List.of(order)));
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
        var valid = mapped.apply("={'name': after.customer.name}");
        assertThat(AssistantModelEvidence.outputFields(wizard, valid, context))
                .containsExactly(Map.of("path", "customer", "before", List.of("id", "name"), "after", List.of("name")));
        assertThat(AssistantModelEvidence.outputFields(wizard, valid, Map.of())).isEmpty();
        for (String uncertain : List.of("={'name': after.customer.id}", "={'phone': after.customer.phone}",
                "={'name': before.customer.name}", "={'name': after.other.name}", "=after.customer", "={'name': 1}")) {
            assertThat(AssistantModelEvidence.outputFields(wizard, mapped.apply(uncertain), context)).isEmpty();
        }
    }

    private static Map<String,Object> table(String name, List<String> primary, String type, String other) {
        return Map.of("name",name,"primaryKey",primary,"fields",List.of(
                Map.of("name","id","type",type),Map.of("name",other,"type",type)));
    }

}
