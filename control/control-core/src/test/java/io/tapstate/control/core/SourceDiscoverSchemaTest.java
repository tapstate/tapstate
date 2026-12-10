package io.tapstate.control.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.AuditRecord;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class SourceDiscoverSchemaTest {

    private static final long NOW = 1_700_000_000_000L;

    @Test
    void discoversStoredSourceWithoutCallerCredentialsFiltersByTableScopeAndAudits() {
        SourceResource stored = new SourceResource(
                "crm_orders",
                null,
                "mysql",
                Map.of("host", "db.internal", "password", "stored-secret-value"),
                SourceMode.SNAPSHOT,
                List.of(TableRef.literal("orders")),
                null,
                null);
        SourceModel discoveredModel = new SourceModel(List.of(
                new SourceTable("orders", List.of(new SourceField("id", "bigint")), List.of("id"), List.of()),
                new SourceTable("internal_audit", List.of(new SourceField("id", "bigint")), List.of("id"), List.of())));
        AtomicReference<ConnectionConfig> probed = new AtomicReference<>();
        AtomicReference<DiscoveredSourceModel> saved = new AtomicReference<>();
        List<AuditRecord> audits = new ArrayList<>();

        ArtifactStore artifacts = (ArtifactStore) Proxy.newProxyInstance(
                ArtifactStore.class.getClassLoader(),
                new Class<?>[]{ArtifactStore.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "get" -> "crm_orders".equals(args[0]) ? Optional.of((Resource) stored) : Optional.empty();
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        SchemaStore schemas = new SchemaStore() {
            @Override
            public void save(DiscoveredSourceModel model) {
                saved.set(model);
            }

            @Override
            public Optional<DiscoveredSourceModel> get(String connectionId) {
                return Optional.ofNullable(saved.get()).filter(m -> m.connectionId().equals(connectionId));
            }
        };
        SchemaDiscoveryService service = new SchemaDiscoveryService(
                config -> {
                    probed.set(config);
                    return discoveredModel;
                },
                schemas,
                new AuditGate(audits::add, fixedClock()),
                fixedClock(),
                null,
                new SourceConnectionResolver(artifacts));

        SchemaReport report = service.discoverSource("crm_orders", "token:mcp-write");

        assertThat(probed.get()).isEqualTo(new ConnectionConfig("crm_orders", "mysql", stored.config()));
        assertThat(saved.get()).isEqualTo(new DiscoveredSourceModel("crm_orders", "mysql", NOW, discoveredModel));
        assertThat(report.connectionId()).isEqualTo("crm_orders");
        assertThat(report.connectorId()).isEqualTo("mysql");
        assertThat(report.tables()).extracting(SchemaReport.Table::name).containsExactly("orders");
        assertThat(audits).singleElement().satisfies(record -> {
            assertThat(record.operationId()).isEqualTo("source.discover-schema");
            assertThat(record.principal()).isEqualTo("token:mcp-write");
            assertThat(record.resourceId()).isEqualTo("crm_orders");
        });

        assertThatThrownBy(() -> service.discoverSource("missing_source", "token:mcp-write"))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(SourceError.NOT_FOUND));
    }

    private static Clock fixedClock() {
        return Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);
    }
}
