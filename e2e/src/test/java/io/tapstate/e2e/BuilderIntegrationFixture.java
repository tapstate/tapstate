package io.tapstate.e2e;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClients;
import io.tapstate.control.core.BuilderFixtureProvider;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.ContainerLabels;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import java.sql.DriverManager;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Authenticated local installation with real source metadata and a controlled model transport. */
final class BuilderIntegrationFixture implements AutoCloseable {
    static final String PIPELINE = "builder_orders";
    static final String OUTPUT = "builder_orders_output";
    private final AtomicBoolean closed = new AtomicBoolean();
    private MySQLContainer<?> mysql;
    private PreparedNativeStore storage;
    private InProcessServer server;
    private BuilderFixtureProvider provider;
    private ControlPlane control;
    private String targetUri;
    private Map<String, Object> original;
    private Map<String, Object> installation;

    BuilderIntegrationFixture() throws Exception {
        this(false);
    }

    BuilderIntegrationFixture(boolean measure) throws Exception {
        try {
            mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("builder_fixture").withUsername("builder")
                    .withPassword(java.util.UUID.randomUUID().toString());
            ContainerLabels.configure(mysql);
            mysql.withLabel("io.tapstate.e2e.resource-owner", System.getProperty("tapstate.e2e.resource-owner", "builder-integration-fixture"));
            mysql.start();
            SharedMySql.grantReplication(mysql);
            seed();
            storage = PreparedNativeStore.create();
            io.tapstate.adapters.mongostore.MongoConfigurationDomain.enableBuilderConversations(
                    new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null,
                            java.time.Duration.ofSeconds(5)), storage.clusterId());
            targetUri = SharedMongo.replicaSetUrl("builder_target_" + UUID.randomUUID().toString().replace("-", ""));
            provider = new BuilderFixtureProvider(call -> candidateView(call > 0));
            var arguments = new java.util.ArrayList<>(List.of("--server.address=127.0.0.1",
                    "--tapstate.browser-auth.allow-insecure-loopback=true"));
            if (measure) arguments.add(BuilderCommandMeasurements.SOURCE);
            server = InProcessServer.startPrepared(storage, arguments, provider);
            control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            try (var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(
                    new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null,
                            java.time.Duration.ofSeconds(5)), storage.clusterId())) {
                var admin = configuration.firstAdmin().load().orElseThrow();
                if (!"e2e".equals(admin.username()) || admin.phase() != io.tapstate.spi.store.FirstAdminStore.Phase.COMPLETE) {
                    throw new AssertionError("fixture login must match the installed first administrator");
                }
                installation = Map.of("clusterId", storage.clusterId(), "installationId", admin.scope().installationId(),
                        "operationId", admin.scope().operationId(), "generation", admin.scope().generation());
            }
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var mysqlConfig = ordersConfig(mysql.getDatabaseName());
            control.apply(Map.of("orders_src.tap.yml", ordersSource(mysqlConfig), "destination.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: destination
                    connector: mongodb
                    config: { uri: "%s" }
                    """.formatted(targetUri)));
            control.discoverSchema("orders_src", "mysql", mysqlConfig);
            original = control.createPipelineDraft(PIPELINE, blankDraft(PIPELINE, OUTPUT));
            var existing = io.tapstate.control.restapi.BuilderFixtureWizard.candidate(
                    blankDraft("builder_existing", "builder_existing_output"), candidateView(false));
            control.createPipelineDraft("builder_existing", existing);
            control.sourceRequest("PUT", "/api/ai-provider-settings", Map.of("providerId", "openai-compatible",
                    "baseUrl", "https://api.openai.com/v1", "model", BuilderFixtureProvider.MODEL,
                    "apiKey", BuilderFixtureProvider.KEY), null, 204);
        } catch (Exception | Error failure) {
            try { close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    ControlPlane control() { return control; }
    String sourcePassword() { return mysql.getPassword(); }
    InProcessServer server() { return server; }
    BuilderFixtureProvider provider() { return provider; }
    Map<String, Object> original() { return original; }
    String targetUri() { return targetUri; }

    Map<String, Object> installation() { return installation; }

    /** Temporarily saturate only the test account. All other fixture traffic is idle here. */
    void withUsage(String conversation, String counter, Number value, Runnable verify) {
        try (var client = MongoClients.create(storage.configurationUri())) {
            var config = client.getDatabase(storage.configurationDatabase());
            var chat = io.tapstate.adapters.mongostore.SystemCollections.AI_CONVERSATIONS.on(config)
                    .find(new org.bson.Document("_id", conversation)).first();
            var key = new org.bson.Document("_id", chat.getString("account"));
            var usage = io.tapstate.adapters.mongostore.SystemCollections.AI_USAGE_LIMITS.on(config);
            var originalUsage = usage.find(key).first();
            usage.updateOne(key, new org.bson.Document("$set", new org.bson.Document(counter, value)));
            try {
                verify.run();
            } finally {
                usage.replaceOne(key, originalUsage);
            }
        }
    }

    private Map<String, Object> ordersConfig(String database) {
        return Map.of("host", mysql.getHost(), "port", mysql.getMappedPort(3306),
                "database", database, "username", mysql.getUsername(), "password", mysql.getPassword());
    }

    private static String ordersSource(Map<String, Object> settings) {
        return ordersSource(settings, List.of("orders", "customers", "order_items"));
    }

    private static String ordersSource(Map<String, Object> settings, List<String> tables) {
        return """
                version: tapstate/v1
                kind: source
                id: orders_src
                connector: mysql
                mode: cdc
                tables: %s
                config: %s
                """.formatted(JsonWriter.write(tables), JsonWriter.write(settings));
    }

    void includeAuditTable(String table) {
        var settings = ordersConfig(mysql.getDatabaseName());
        control.apply(Map.of("orders_src.tap.yml", ordersSource(settings,
                List.of("orders", "customers", "order_items", table))));
    }

    void rediscoverOrders() {
        control.discoverSchema("orders_src", "mysql", ordersConfig(mysql.getDatabaseName()));
    }

    void pointOrdersAt(String database) {
        control.apply(Map.of("orders_src.tap.yml", ordersSource(ordersConfig(database))));
    }

    void addSecondCustomerSource() throws Exception {
        try (var connection = DriverManager.getConnection(mysql.getJdbcUrl(), "root", mysql.getPassword());
             var sql = connection.createStatement()) {
            sql.execute("CREATE DATABASE alternate");
            sql.execute("CREATE TABLE alternate.customers LIKE builder_fixture.customers");
            sql.execute("CREATE TABLE alternate.orders LIKE builder_fixture.orders");
            sql.execute("CREATE TABLE alternate.events (event_type VARCHAR(32), payload VARCHAR(80))");
        }
        var settings = Map.<String,Object>of("host", mysql.getHost(), "port", mysql.getMappedPort(3306),
                "database", "alternate", "username", mysql.getUsername(), "password", mysql.getPassword());
        control.apply(Map.of("alternate.tap.yml", """
                version: tapstate/v1
                kind: source
                id: alternate
                connector: mysql
                mode: cdc
                tables: [ orders, customers, events ]
                config: %s
                """.formatted(JsonWriter.write(settings))));
        control.discoverSchema("alternate", "mysql", settings);
    }

    List<String> addUndiscoveredInputTables() {
        var tables = java.util.stream.IntStream.range(0, 40).mapToObj(i -> "unused_" + i).toList();
        var config = Map.of("host", mysql.getHost(), "port", mysql.getMappedPort(3306),
                "database", "alternate", "username", mysql.getUsername(), "password", mysql.getPassword());
        control.apply(Map.of("undiscovered.tap.yml", """
                version: tapstate/v1
                kind: source
                id: undiscovered
                connector: mysql
                mode: cdc
                tables: %s
                config: %s
                """.formatted(JsonWriter.write(tables), JsonWriter.write(config))));
        return tables;
    }

    void addOtherInputs() throws Exception {
        var config = Map.of("host", mysql.getHost(), "port", mysql.getMappedPort(3306),
                "database", "alternate", "username", mysql.getUsername(), "password", mysql.getPassword());
        for (String source : List.of("warehouse_a", "warehouse_b")) {
            control.apply(Map.of(source + ".tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: %s
                    connector: mysql
                    mode: cdc
                    tables: [ customers ]
                    config: %s
                    """.formatted(source, JsonWriter.write(config))));
        }
    }

    private void seed() throws Exception {
        try (var connection = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE audit_log (id INT PRIMARY KEY)");
            sql.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, status VARCHAR(32), total DECIMAL(12,2))");
            sql.execute("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64), phone VARCHAR(32), city VARCHAR(64), level VARCHAR(32), future_field VARCHAR(64))");
            sql.execute("CREATE TABLE order_items (id INT PRIMARY KEY, order_id INT NOT NULL, product VARCHAR(64), quantity INT, price DECIMAL(12,2))");
            sql.execute("INSERT INTO orders VALUES (10086,2048,'paid',727),(20000,4096,'paid',50),(30000,8192,'paid',0)");
            sql.execute("INSERT INTO customers VALUES (2048,'Ada','555-0100','London','gold','future-private-value'),(4096,'Grace','555-0200','Boston','silver','other-private-value')");
            sql.execute("INSERT INTO order_items VALUES (1,10086,'keyboard',2,299),(2,10086,'mouse',1,129),(3,20000,'notebook',1,50)");
        }
    }

    static Map<String, Object> blankDraft(String id, String output) {
        var wizard = new LinkedHashMap<String, Object>();
        wizard.put("root", null);
        wizard.put("related", List.of());
        wizard.put("transforms", List.of());
        wizard.put("output", Map.of("kind", "source", "config", Map.of("sourceId", "destination",
                "table", "order_documents", "writeMode", "upsert", "syncId", output)));
        return Map.of("pipelineId", id, "mode", "wizard", "name", id, "wizard", wizard);
    }

    static Map<String, Object> candidateView(boolean projected) {
        var value = new LinkedHashMap<String, Object>();
        value.put("root", Map.of("nodeId", "root", "source", "orders_src", "table", "orders",
                "keys", List.of("id"), "primaryKey", "id", "columns", List.of(), "transforms", List.of()));
        value.put("relations", List.of(relation("customer", "customers", "sub_doc", "id", "customer_id"),
                relation("items", "order_items", "sub_array", "order_id", "id")));
        value.put("transforms", projected ? List.of(Map.of("id", "customer-only", "type", "map", "enabled", true,
                "config", Map.of("map", Map.of("passthroughUnlisted", true, "fields", List.of(Map.of("id", "customer-rule",
                        "outputField", "customer", "ruleType", "compute", "value",
                        "=has(after.customer) && after.customer != null ? {'name': after.customer.name, 'phone': after.customer.phone} : dyn(null)")))))) : List.of());
        value.put("destinationSourceId", "destination");
        value.put("destinationTable", "order_documents");
        value.put("destinationWriteMode", "upsert");
        return value;
    }
    private static Map<String, Object> relation(String id, String table, String type, String child, String parent) {
        return Map.of("id", id, "source", "orders_src", "table", table, "type", type, "targetField", id,
                "primaryKey", List.of("id"), "conditions", List.of(Map.of("childKey", child, "parentKey", parent)),
                "transforms", List.of(), "children", List.of());
    }

    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try {
            if (server != null) server.close();
        } finally {
            try {
                if (provider != null) provider.close();
                if (targetUri != null) try (var client = MongoClients.create(targetUri)) {
                    client.getDatabase(new ConnectionString(targetUri).getDatabase()).drop();
                }
                if (storage != null) storage.close();
            } finally { if (mysql != null) mysql.stop(); }
        }
    }
}
