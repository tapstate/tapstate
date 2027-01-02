package io.tapstate.control.restapi;

import java.util.LinkedHashMap;
import java.util.Map;

/** Uses the product translator for an integration fixture's normalized assistant view. */
public final class BuilderFixtureWizard {
    private BuilderFixtureWizard() { }
    public static Map<String, Object> candidate(Map<String, Object> original, Map<String, Object> view) {
        var result = new LinkedHashMap<>(original);
        result.put("wizard", AssistantWizardJson.wire(view, AssistantWizardJson.object(original.get("wizard"))));
        return result;
    }
}
