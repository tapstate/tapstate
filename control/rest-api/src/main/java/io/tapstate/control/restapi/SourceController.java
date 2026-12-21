package io.tapstate.control.restapi;

import io.tapstate.control.core.AuditContext;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.SchemaDiscoveryService;
import io.tapstate.control.core.SchemaReport;
import io.tapstate.control.core.SourceSchemaQueryService;
import io.tapstate.control.core.SourceLogQueryService;
import io.tapstate.control.core.SourceLogViews;
import io.tapstate.control.core.SourceInput;
import io.tapstate.control.core.SourceError;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceView;
import io.tapstate.core.common.TapstateException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

import java.util.Map;
import java.util.Objects;

/** Structured JSON projection of Source CRUD onto the control service. */
@RestController
class SourceController {

    private static final String QUOTED_HASH = "\"[0-9a-f]{64}\"";

    private final AuditGate audit;
    private final SourceProjectionService sources;
    private final SourceSchemaQueryService schemas;
    private final ObjectProvider<SourceLogQueryService> sharedLogs;
    private final ObjectProvider<SchemaDiscoveryService> discovery;

    SourceController(
            AuditGate audit,
            SourceProjectionService sources,
            SourceSchemaQueryService schemas,
            ObjectProvider<SourceLogQueryService> sharedLogs,
            ObjectProvider<SchemaDiscoveryService> discovery) {
        this.audit = Objects.requireNonNull(audit, "audit");
        this.sources = Objects.requireNonNull(sources, "sources");
        this.schemas = Objects.requireNonNull(schemas, "schemas");
        this.sharedLogs = Objects.requireNonNull(sharedLogs, "sharedLogs");
        this.discovery = Objects.requireNonNull(discovery, "discovery");
    }

    @Verb("source.create")
    @PostMapping("/sources")
    ResponseEntity<SourceView> create(@RequestBody SourceInput input) {
        SourceView created = sources.create(AuthenticatedCaller.subject(), input);
        return ConditionalHttpHeaders.created(
                UriComponentsBuilder.fromPath("/api/sources/{id}")
                        .buildAndExpand(created.id()).encode().toUri(),
                created.contentHash(),
                created);
    }

    @Verb("source.list")
    @GetMapping("/sources")
    SourceList list(
            @RequestParam(name = "limit", required = false) Integer limit,
            @RequestParam(name = "offset", required = false) Integer offset) {
        return new SourceList(ListWindow.page(sources.list(), limit, offset));
    }

    @Verb("source.get")
    @GetMapping("/sources/{id}")
    ResponseEntity<SourceView> get(@PathVariable("id") String id) {
        SourceView view = sources.get(id);
        return ConditionalHttpHeaders.ok(view.contentHash(), view);
    }

    @Verb("source.schema")
    @GetMapping("/sources/{id}/schema")
    ResponseEntity<SchemaReport> schema(@PathVariable("id") String id) {
        return ResponseEntity.of(schemas.find(id));
    }

    @Verb("source.discover-schema")
    @PostMapping("/sources/{id}:discover-schema")
    SchemaReport discoverSchema(@PathVariable("id") String id) {
        return discovery.getObject().discoverSource(id, AuthenticatedCaller.subject());
    }

    @Verb("source.schema")
    @GetMapping("/sources/{id}/srs/logs/{table}/gaps")
    ResponseEntity<SourceLogViews.GapPage> logGaps(@PathVariable("id") String id,
            @PathVariable("table") String table, @RequestParam("capture") String capture,
            @RequestParam(name = "before", required = false) Long before,
            @RequestParam(name = "limit", defaultValue = "20") int limit) {
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? ResponseEntity.notFound().build()
                : ResponseEntity.of(queries.gaps(id, capture, table, before, limit));
    }

    @Verb("source.schema")
    @GetMapping("/sources/{id}/srs/logs/{table}")
    ResponseEntity<SourceLogViews.Details> logDetails(@PathVariable("id") String id,
            @PathVariable("table") String table, @RequestParam("capture") String capture,
            @RequestParam(name = "days", defaultValue = "7") int days) {
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? ResponseEntity.notFound().build() : ResponseEntity.of(queries.detail(id, capture, table, days));
    }

    @Verb("source.list")
    @GetMapping("/srs/sources")
    java.util.List<SourceLogViews.Source> sharedSources(
            @RequestParam(name = "limit", required = false) Integer limit,
            @RequestParam(name = "offset", required = false) Integer offset) {
        var page = ListWindow.window(limit, offset);
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? java.util.List.of() : queries.sources(page.offset(), page.limit());
    }

    @Verb("source.get")
    @GetMapping("/sources/{id}/srs")
    ResponseEntity<SourceLogViews.Source> sharedSource(@PathVariable("id") String id) {
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? ResponseEntity.notFound().build() : ResponseEntity.of(queries.source(id));
    }

    @Verb("source.schema")
    @GetMapping("/sources/{id}/srs/tables")
    java.util.List<SourceLogViews.Table> sharedTables(@PathVariable("id") String id,
            @RequestParam("capture") String capture, @RequestParam(name = "limit", required = false) Integer limit,
            @RequestParam(name = "offset", required = false) Integer offset) {
        var page = ListWindow.window(limit, offset);
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? java.util.List.of() : queries.tables(id, capture, page.offset(), page.limit());
    }

    @Verb("source.schema")
    @GetMapping("/sources/{id}/srs/replicas/{table}")
    ResponseEntity<SourceLogViews.Replica> replica(@PathVariable("id") String id,
            @PathVariable("table") String table, @RequestParam("capture") String capture) {
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? ResponseEntity.notFound().build() : ResponseEntity.of(queries.replica(id, capture, table));
    }

    record ReplicaEdit(boolean enabled, SourceLogViews.RowKey rowKey, Long expectedKeyVersion) {}

    @Verb("source.update")
    @PutMapping("/sources/{id}/srs/replicas/{table}")
    ResponseEntity<SourceLogViews.Replica> updateReplica(@PathVariable("id") String id,
            @PathVariable("table") String table, @RequestParam("capture") String capture, @RequestBody ReplicaEdit edit) {
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? ResponseEntity.notFound().build()
                : audit.dispatch(ControlOperations.SOURCE_UPDATE, new AuditContext(AuthenticatedCaller.subject(), id),
                        () -> ResponseEntity.of(queries.updateReplica(id, capture, table,
                                edit.enabled(), edit.rowKey(), edit.expectedKeyVersion())));
    }

    record ReplicaRebuild(long expectedKeyVersion, long expectedGeneration, long configurationRevision) {}

    @Verb("source.update")
    @PostMapping("/sources/{id}/srs/replicas/{table}/rebuild")
    ResponseEntity<SourceLogViews.Replica> rebuildReplica(@PathVariable("id") String id,
            @PathVariable("table") String table, @RequestParam("capture") String capture, @RequestBody ReplicaRebuild request) {
        var queries = sharedLogs.getIfAvailable();
        return queries == null ? ResponseEntity.notFound().build()
                : audit.dispatch(ControlOperations.SOURCE_UPDATE, new AuditContext(AuthenticatedCaller.subject(), id),
                        () -> ResponseEntity.of(queries.rebuildReplica(id, capture, table,
                                request.expectedKeyVersion(), request.expectedGeneration(), request.configurationRevision())));
    }

    @Verb("source.update")
    @PutMapping("/sources/{id}")
    ResponseEntity<SourceView> replace(
            @PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_MATCH, required = false) String ifMatch,
            @RequestBody SourceInput input) {
        SourceView replaced = sources.replace(
                AuthenticatedCaller.subject(), id, expectedHash(id, ifMatch), input);
        return ConditionalHttpHeaders.ok(replaced.contentHash(), replaced);
    }

    @Verb("source.delete")
    @DeleteMapping("/sources/{id}")
    ResponseEntity<Void> delete(
            @PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_MATCH, required = false) String ifMatch) {
        sources.delete(AuthenticatedCaller.subject(), id, expectedHash(id, ifMatch));
        return ResponseEntity.status(HttpStatus.NO_CONTENT).build();
    }

    private static String expectedHash(String id, String ifMatch) {
        if (ifMatch == null || !ifMatch.matches(QUOTED_HASH)) {
            throw new TapstateException(SourceError.PRECONDITION_REQUIRED, Map.of("id", id), null);
        }
        return ifMatch.substring(1, ifMatch.length() - 1);
    }
}
