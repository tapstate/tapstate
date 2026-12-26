package io.tapstate.control.restapi;

import io.tapstate.control.core.AiProviderService;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.SchemaReport;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** Renders already authorized metadata within the request budget. Performs no discovery or sampling. */
record AssistantSchemaContext(Map<String, Object> currentWizard, boolean inputSelectionPending,
                              List<Map<String, Object>> diagnostics, Map<String, Object> focus,
                              Predicate<Map<String, Object>> fitsRequest) {
    record SourceSchemaInventory(String sourceId, SchemaReport schema) { }

    static final int MAX_AUTO_TABLES = 40;
    static final int MAX_AVAILABLE_SOURCES = 30;
    private static final int MAX_AVAILABLE_TABLES = 20;
    private static final int MAX_CONTEXT_LENGTH = 120000;

    static final String SOURCE_ID = "sourceId";
    static final String TABLES = "tables";
    static final String SOURCES = "sources";
    static final String AVAILABLE_SOURCES = "availableSources";
    static final String SCOPE_SELECTION_REQUIRED = "scopeSelectionRequired";
    static final String PROPOSAL_ENABLED = "proposalEnabled";
    static final String WORKING_WIZARD = "workingWizard";
    static final String LAST_VALIDATION_DIAGNOSTICS = "lastValidationDiagnostics";

    Map<String, Object> chooseSources(Set<String> sourceIds) {
        var choices = sourceIds.stream().limit(MAX_AVAILABLE_SOURCES).map(id -> Map.of(SOURCE_ID, id)).toList();
        return selection(choices);
    }

    Map<String, Object> chooseTables(List<SourceSchemaInventory> discovered) {
        return selection(tableChoices(discovered));
    }

    private Map<String, Object> selection(List<?> choices) {
        var result = assemble(choices, List.of(), Map.of(), false);
        return fits(result) ? result : omitted(choices);
    }

    Map<String, Object> withSchema(List<SourceSchemaInventory> discovered, Map<String, Set<String>> active,
                                   boolean selectedOnly, Map<String, Object> workingWizard, boolean required) {
        var inventory = sourceInventory(discovered, active, selectedOnly);
        var result = assemble(null, inventory, workingWizard, false);
        if (fits(result)) return result;
        if (!selectedOnly && !active.isEmpty() && countSelectedTables(active) <= MAX_AUTO_TABLES) {
            var selected = sourceInventory(discovered, active, true);
            var narrower = assemble(null, selected, workingWizard, false);
            if (fits(narrower)) return narrower;
        }
        if (!required) return omitted(tableChoices(discovered));
        // An unscoped catalog is optional. Ask for tables before treating its columns as required.
        if (inputSelectionPending && active.isEmpty() && !inventory.isEmpty()) {
            var selection = assemble(tableChoices(discovered), List.of(), workingWizard, false);
            if (fits(selection)) return selection;
        }
        throw AiProviderService.error(ControlError.AI_CONTEXT_TOO_LARGE);
    }

    private boolean fits(Map<String, Object> context) {
        return JsonWriter.write(context).length() <= MAX_CONTEXT_LENGTH && fitsRequest.test(context);
    }

    private Map<String, Object> omitted(List<?> choices) {
        var result = assemble(choices, List.of(), Map.of(), true);
        if (JsonWriter.write(result).length() > MAX_CONTEXT_LENGTH) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "pipeline context is too large for the assistant"), null);
        }
        if (!fitsRequest.test(result)) throw AiProviderService.error(ControlError.AI_MANAGED_PROVIDER_INPUT_LIMIT);
        return result;
    }

    /** Stable schema and draft fields precede per-turn edits in the provider request. */
    private Map<String, Object> assemble(List<?> choices, List<Map<String, Object>> inventory,
                                         Map<String, Object> workingWizard, boolean omitted) {
        var ordered = new LinkedHashMap<String, Object>();
        if (choices != null) ordered.put(AVAILABLE_SOURCES, choices);
        ordered.put(SOURCES, inventory);
        ordered.put(PROPOSAL_ENABLED, !inventory.isEmpty());
        if (choices != null) ordered.put(SCOPE_SELECTION_REQUIRED, true);
        if (omitted) ordered.put("schemaUnavailable", "selected schema is too large to include");
        ordered.put("currentWizard", currentWizard);
        ordered.put("inputSelectionPending", inputSelectionPending);
        if (!workingWizard.isEmpty()) ordered.put(WORKING_WIZARD, workingWizard);
        if (!diagnostics.isEmpty()) ordered.put(LAST_VALIDATION_DIAGNOSTICS, diagnostics);
        if (!focus.isEmpty()) ordered.put("focus", focus);
        return ordered;
    }

    static long countSelectedTables(Map<String, Set<String>> tables) {
        return tables.values().stream().mapToLong(Set::size).sum();
    }

    private static List<?> tableChoices(List<SourceSchemaInventory> discovered) {
        return discovered.stream().limit(MAX_AVAILABLE_SOURCES).map(source -> Map.of(
                SOURCE_ID, source.sourceId(), "tableCount", source.schema().tables().size(),
                TABLES, source.schema().tables().stream().limit(MAX_AVAILABLE_TABLES)
                        .map(SchemaReport.Table::name).toList())).toList();
    }

    static List<Map<String, Object>> sourceInventory(List<SourceSchemaInventory> discovered,
            Map<String, Set<String>> selectedTables, boolean selectedOnly) {
        List<Map<String, Object>> inventory = new ArrayList<>();
        for (SourceSchemaInventory source : discovered) {
            List<SchemaReport.Table> tables = source.schema().tables();
            if (selectedOnly) {
                Set<String> selected = selectedTables.getOrDefault(source.sourceId(), Set.of());
                tables = tables.stream().filter(table -> selected.contains(table.name())).toList();
            }
            if (tables.isEmpty()) continue;
            List<Map<String, Object>> tableInventory = tables.stream().map(table -> Map.<String, Object>of(
                    "name", table.name(), "primaryKey", table.primaryKey(), "fields", table.fields().stream()
                            .map(field -> Map.of("name", field.name(), "type", field.type() == null ? "unknown" : field.type())).toList())).toList();
            inventory.add(Map.of(SOURCE_ID, source.sourceId(), "connector", source.schema().connectorId(), TABLES, tableInventory));
        }
        return inventory;
    }
}
