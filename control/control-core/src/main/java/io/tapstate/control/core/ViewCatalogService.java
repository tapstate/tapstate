package io.tapstate.control.core;

import io.tapstate.core.dsl.PipelineInputs;
import java.util.Set;
import io.tapstate.core.lifecycle.MetricAttributes;
import io.tapstate.core.lifecycle.MetricPoint;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Builds the Views read from stored definitions and one observation per maintaining pipeline. */
public final class ViewCatalogService {

    private static final long FRESH_LIMIT_SECONDS = 60;
    private static final String LAG_METRIC = "tapstate.pipeline.lag";
    private static final String INPUT_AGE_AGGREGATION = "max-input-table-event-age";

    private final ArtifactQueryService artifacts;
    private final PipelineObservationQueryService observations;
    private final DataBrowserService browser;
    private final PipelineOutputNames outputs;
    private final Clock clock;
    private final java.util.function.Function<ViewDeliveryHistory.Selection, List<ViewHealth.Delivery>> deliveries;

    public ViewCatalogService(ArtifactQueryService artifacts, PipelineObservationQueryService observations,
            DataBrowserService browser, PipelineOutputNames outputs) {
        this(artifacts, observations, browser, outputs, Clock.systemUTC());
    }

    public ViewCatalogService(ArtifactQueryService artifacts, PipelineObservationQueryService observations,
            DataBrowserService browser, PipelineOutputNames outputs, Clock clock) {
        this(artifacts, observations, browser, outputs, clock, id -> List.of());
    }

    public ViewCatalogService(ArtifactQueryService artifacts, PipelineObservationQueryService observations,
            DataBrowserService browser, PipelineOutputNames outputs, Clock clock,
            java.util.function.Function<ViewDeliveryHistory.Selection, List<ViewHealth.Delivery>> deliveries) {
        this.deliveries = Objects.requireNonNull(deliveries);
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.observations = Objects.requireNonNull(observations, "observations");
        this.browser = Objects.requireNonNull(browser, "browser");
        this.outputs = Objects.requireNonNull(outputs, "outputs");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public List<ViewCatalogItem> list() {
        return catalog().items();
    }

    public record Catalog(List<ViewCatalogItem> items, List<PipelineOutputNames.Unresolved> unresolved) {
        public Catalog {
            items = List.copyOf(items);
            unresolved = List.copyOf(unresolved);
        }
    }

    public record HealthTarget(ViewCatalogItem view, String element, List<ViewHealth.Delivery> delivery, Instant evaluatedAt) {
        public HealthTarget(ViewCatalogItem view, String element) { this(view, element, List.of(), Instant.now()); }
    }

    /** Resolve the opaque catalog id from stored names. Never fetch collection stats or sample rows. */
    public Optional<HealthTarget> healthTarget(String pipelineId, String viewId) {
        var cache = new HashMap<String, Optional<Resource>>();
        java.util.function.Function<String, Optional<Resource>> lookup = id -> cache.computeIfAbsent(id,
                key -> artifacts.getResource(key).map(StoredResource::resource));
        if (!(lookup.apply(pipelineId).orElse(null) instanceof PipelineResource pipeline)) return Optional.empty();
        var description = outputs.forCatalog(Map.of(pipelineId, pipeline), lookup).apply(pipeline);
        var names = description.names();
        var matches = names.outputs().stream()
                .filter(output -> (pipeline.id() + ":" + output.identity()).equals(viewId)).toList();
        if (matches.size() != 1) return Optional.empty();
        var output = matches.getFirst();
        var store = lookup.apply(output.connection()).orElse(null);
        var location = new ViewCatalogItem.Location(output.connection(),
                store instanceof SourceResource source ? database(source) : null, output.table());
        boolean direct = names.outputs().size() == 1 && names.unresolved().isEmpty()
                && pipeline.sources().size() == 1 && pipeline.view() == null
                && (pipeline.transforms() == null || pipeline.transforms().isEmpty())
                && pipeline.serve() instanceof io.tapstate.core.model.ServeBlock.Inline serve
                && serve.sync() != null && serve.sync().size() == 1 && (serve.push() == null || serve.push().isEmpty())
                && store instanceof SourceResource sink && Set.of("mongodb", "mongodb-atlas").contains(sink.connector())
                && lookup.apply(pipeline.sources().getFirst().id()).orElse(null) instanceof SourceResource input
                && Set.of("mysql", "postgres", "postgresql").contains(input.connector())
                && description.inputs().getOrDefault(output.identity(), Set.of()).size() == 1;
        return Optional.of(new HealthTarget(new ViewCatalogItem(viewId, output.kind(), location,
                pipeline.id(), null, null, null, null), output.element(), direct ? deliveries.apply(
                        ViewDeliveryHistory.Selection.of(pipeline, lookup.apply(pipeline.sources().getFirst().id()).orElseThrow(), store))
                        : List.of(), clock.instant()));
    }

    public Catalog catalog() {
        var inventory = artifacts.resourceInventory();
        Map<String, Resource> resources = new LinkedHashMap<>();
        for (StoredResource stored : inventory.resources()) {
            resources.put(stored.resource().id(), stored.resource());
        }
        var resolved = new HashMap<String, Optional<Resource>>();
        java.util.function.Function<String, Optional<Resource>> lookup = id -> resolved.computeIfAbsent(id, key ->
                inventory.exactLookupIds().contains(key) ? Optional.of(resources.get(key))
                        : artifacts.getResource(key).map(StoredResource::resource));
        var describe = outputs.forCatalog(resources, lookup);
        var targetStats = browser.catalogStats(lookup);
        List<PipelineOutputNames.Unresolved> unresolved = new ArrayList<>();
        Map<String, PipelineOutputNames.Description> descriptions = new LinkedHashMap<>();
        for (Resource resource : resources.values()) {
            if (!(resource instanceof PipelineResource pipeline)) continue;
            var description = describe.apply(pipeline);
            unresolved.addAll(description.names().unresolved());
            if (!description.names().outputs().isEmpty()) descriptions.put(pipeline.id(), description);
        }
        var publications = observations.findReads(List.copyOf(descriptions.keySet()));
        List<ViewCatalogItem> result = new ArrayList<>();
        for (var entry : descriptions.entrySet()) {
            String pipelineId = entry.getKey();
            var description = entry.getValue();
            var publication = publications.get(pipelineId);
            PipelineStatus status = publication == null ? null : publication.status();
            PipelineMetrics metrics = publication == null ? null : publication.metrics();
            PipelineSnapshot snapshot = publication == null ? null : publication.snapshot();
            var measurements = MeasurementKeys.of((PipelineResource) resources.get(pipelineId), description);
            for (PipelineOutputNames.Output output : description.names().outputs()) {
                var stats = resources.get(output.connection()) instanceof SourceResource
                        ? targetStats.apply(output.connection(), output.table()).orElse(null) : null;
                result.add(item(output.kind(), pipelineId, pipelineId + ":" + output.identity(),
                        output.connection(), output.table(), status, metrics, snapshot, resources,
                        description.inputs().getOrDefault(output.identity(), Set.of()), measurements,
                        description.nestMeasurements().get(output.identity()), stats));
            }
        }
        result.sort(Comparator.comparing(ViewCatalogItem::pipelineId).thenComparing(ViewCatalogItem::id));
        return new Catalog(result, unresolved);
    }

    private ViewCatalogItem item(String kind, String pipelineId, String id, String sourceId,
            String collection, PipelineStatus pipelineStatus, PipelineMetrics metrics,
            PipelineSnapshot snapshot, Map<String, Resource> resources, Set<PipelineInputs.Input> inputs,
            MeasurementKeys measurements, PipelineOutputNames.NestMeasurement nest, DataBrowserStatsReport stats) {
        Resource resource = resources.get(sourceId);
        String database = resource instanceof SourceResource source ? database(source) : null;
        return new ViewCatalogItem(id, kind,
                new ViewCatalogItem.Location(sourceId, database, collection), pipelineId,
                freshness(pipelineStatus, metrics, snapshot, inputs, measurements, nest),
                stats == null ? null : stats.numOfRows(), stats == null ? null : stats.storageSize(), null);
    }

    private ViewCatalogItem.Freshness freshness(PipelineStatus status, PipelineMetrics metrics,
            PipelineSnapshot snapshot, Set<PipelineInputs.Input> inputs, MeasurementKeys measurements,
            PipelineOutputNames.NestMeasurement nest) {
        Instant now = clock.instant();
        // An assembled event carries one source timestamp. It does not measure the age of every input.
        String aggregation = nest == null ? INPUT_AGE_AGGREGATION : null;
        if (status == null || status.state() == PipelineState.NEW)
            return freshness("not-loaded", null, null, null, now, null, aggregation, "not-loaded");
        var tables = measurements.forInputs(inputs);
        var measurement = eventAge(metrics, inputs, measurements, tables, nest, now);
        Instant observed = status.observedAt();
        Long eventAge = measurement == null ? null : measurement.seconds();
        if (measurement != null && measurement.clockInvalid())
            return freshness("stale", null, null, measurement.observedAt(), now, null, aggregation, "clock-or-time-unavailable");
        if (observed == null || observed.isAfter(now))
            return freshness("stale", eventAge, null, observed, now, null, aggregation, "clock-or-time-unavailable");
        if (measurement != null && measurement.observedAt().isBefore(observed)) observed = measurement.observedAt();
        long age = Duration.between(observed, now).toSeconds();
        if (status.state() != PipelineState.RUNNING)
            return freshness("stale", eventAge, age, observed, now, null, aggregation, "pipeline-inactive");
        if (age > FRESH_LIMIT_SECONDS)
            return freshness("stale", eventAge, age, observed, now, null, aggregation, "observation-stale");
        List<TableSnapshot> progressByTable = snapshot == null ? List.of() : snapshot.snapshot().entrySet().stream()
                .filter(entry -> tables.contains(entry.getKey())).map(Map.Entry::getValue).toList();
        boolean awaitingDelivery = progressByTable.stream().anyMatch(table -> !table.landed());
        boolean unknown = progressByTable.stream().anyMatch(table -> !table.landed() && table.donePct() == null);
        Integer progress = unknown ? null : progressByTable.stream().map(TableSnapshot::donePct)
                .filter(Objects::nonNull).min(Integer::compareTo).orElse(null);
        if (awaitingDelivery || progress != null && progress < 100)
            return freshness("loading", null, age, observed, now, progress, aggregation, "snapshot-loading");
        if (measurement == null)
            return freshness("stale", null, age, observed, now, null, aggregation, "measurement-unavailable");
        return freshness("fresh", eventAge, age, observed, now, null, aggregation, "observed");
    }

    private static ViewCatalogItem.Freshness freshness(String state, Long eventAge, Long age, Instant observed,
            Instant now, Integer progress, String aggregation, String reason) {
        return new ViewCatalogItem.Freshness(state, state.equals("fresh") ? eventAge : null,
                state.equals("stale") ? age : null, progress, eventAge, observed, now, age, "s", aggregation, reason);
    }
    private record EventAge(Long seconds,Instant observedAt,boolean clockInvalid) { }
    /** A physical table named src.orders owns that measurement even when src also has an orders table. */
    private record MeasurementKeys(Set<String> qualified, Set<String> literal, Map<String, String> bindings) {
        static MeasurementKeys of(PipelineResource pipeline, PipelineOutputNames.Description description) {
            var physical = description.inputs().values().stream().flatMap(Set::stream)
                    .map(PipelineInputs.Input::table).filter(Objects::nonNull)
                    .filter(table -> !description.qualifiedTables().contains(table))
                    .collect(java.util.stream.Collectors.toCollection(java.util.HashSet::new));
            physical.addAll(description.physicalTables());
            // Only actual duplicate inputs always have qualified streams. Incomplete
            // discovery can require qualification provisionally without freeing a raw key.
            physical.removeAll(description.duplicateTables());
            var bySource = new HashMap<String, Set<String>>();
            var byBinding = new HashMap<String, Set<String>>();
            for (var source : pipeline.sources()) {
                bySource.computeIfAbsent(source.id(), ignored -> new java.util.HashSet<>()).add(source.binding());
                byBinding.computeIfAbsent(source.binding(), ignored -> new java.util.HashSet<>()).add(source.id());
            }
            var bindings = new HashMap<String, String>();
            bySource.forEach((source, candidates) -> {
                if (candidates.size() == 1) {
                    String binding = candidates.iterator().next();
                    if (byBinding.get(binding).size() == 1) bindings.put(source, binding);
                }
            });
            return new MeasurementKeys(description.qualifiedTables(), physical, Map.copyOf(bindings));
        }

        String alias(PipelineInputs.Input input) {
            String binding = bindings.get(input.source());
            if (binding == null) return null;
            String key = binding + "." + input.table();
            return literal.contains(key) ? null : key;
        }

        Set<String> forInputs(Set<PipelineInputs.Input> inputs) {
            var tables = new java.util.HashSet<String>();
            for (var input : inputs) {
                if (input.table() == null) continue;
                if (!qualified.contains(input.table())) tables.add(input.table());
                String key = alias(input);
                if (key != null) tables.add(key);
            }
            return tables;
        }
    }

    private static EventAge eventAge(PipelineMetrics metrics, Set<PipelineInputs.Input> inputs,
            MeasurementKeys measurements, Set<String> inputTables, PipelineOutputNames.NestMeasurement nest, Instant now) {
        if(metrics==null || inputs.isEmpty() || inputs.stream().anyMatch(input->input.table()==null))return null;
        if (nest != null && nest.key() == null) return null;
        var points=new LinkedHashMap<String,MetricPoint>();
        var tables = nest == null ? inputTables : Set.of(nest.key());
        for(var fact:metrics.facts())if(LAG_METRIC.equals(fact.name()) && fact.type()==io.tapstate.core.lifecycle.MetricType.GAUGE && fact.unit().equals("s"))
            for(var point:fact.points()) {
                String table=point.attributes().get(MetricAttributes.TABLE_ID);
                if(table!=null && tables.contains(table) && point.value()!=null && point.value()>=0) {
                    if(points.putIfAbsent(table,point)!=null)return null;
                }
            }
        if (nest != null) return ageOf(points.get(nest.key()), now);
        long maximum=0;Instant measured=null;
        for(var input:inputs) {
            var alias = measurements.alias(input);
            var point = alias == null ? null : points.get(alias);
            if(point==null) {
                if(measurements.qualified().contains(input.table()) || inputs.stream().filter(other->input.table().equals(other.table())).count()>1)return null;
                point=points.get(input.table());
            }
            var reading = ageOf(point, now);
            if (reading == null || reading.clockInvalid()) return reading;
            maximum = Math.max(maximum, reading.seconds());
            if (measured == null || reading.observedAt().isBefore(measured)) measured = reading.observedAt();
        }
        return new EventAge(maximum,measured,false);
    }

    private static EventAge ageOf(MetricPoint point, Instant now) {
        if (point == null) return null;
        var observed = point.observedAt();
        if (observed == null || observed.isAfter(now)) return new EventAge(null, observed, true);
        long elapsed = Duration.between(observed, now).toSeconds();
        long seconds = point.value() > Long.MAX_VALUE - elapsed ? Long.MAX_VALUE : point.value() + elapsed;
        return new EventAge(seconds, observed, false);
    }

    private static String database(SourceResource source) {
        Object configured = source.config().get("database");
        if (configured instanceof String database) return database;
        Object uri = source.config().get("uri");
        if (!(uri instanceof String text)) return null;
        int scheme = text.indexOf("://");
        int path = text.indexOf('/', scheme < 0 ? 0 : scheme + 3);
        if (path < 0) return null;
        int query = text.indexOf('?', path);
        String name = text.substring(path + 1, query < 0 ? text.length() : query);
        return name.isBlank() ? null : name;
    }

}
