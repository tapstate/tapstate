package io.tapstate.control.core;

import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.SrsSchemaEvolution;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SourceRepresentationTest {

    private static final String SECRET = "sentinel-secret-value";

    private final SourceRepresentation representation =
            new SourceRepresentation(TapstateCatalog.load());

    @Test void aManagedMongoSourceNeverReturnsItsPersistedTrustBundle() {
        for (String connector : List.of("mongodb", "mongodb-atlas")) {
            var source = new SourceResource("views", null, connector, Map.of("uri", "mongodb://user:password@host/views", "tlsCaPem", "sentinel-trust-bundle"), null, null, null, null);
            var view = representation.toView(source, CanonicalHash.of(source));
            assertThat(view.config()).doesNotContainKey("tlsCaPem");
            assertThat(source.config()).containsEntry("tlsCaPem", "sentinel-trust-bundle");
        }
    }

    @Test
    void refusesADraftCarryingOptions() {
        // Options are the engine's own configuration and its vocabulary is empty today, so the model
        // has nowhere to put one. Refusing beats dropping: a draft that keeps its options through the
        // API and loses them on the way into the model reads as accepted and configures nothing.
        SourceDraft draft = new SourceDraft(
                "orders", null, "mysql", linkedMap("host", "mysql.internal"), "cdc", null,
                Map.of("readPreference", "secondary"), null, null, List.of());

        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(error.args()).containsOnlyKeys("reason");
                });
    }

    @Test
    void carriesHowTheSourceIsReadBothWays() {
        // A source's execution block reaches the model and comes back out unchanged. Dropped on the way
        // in, a saved source would lose the batch its author set; dropped on the way out, an editor would
        // show the defaults for a source that is read otherwise.
        SourceDraft draft = new SourceDraft(
                "orders", null, "mysql", linkedMap("host", "mysql.internal"), "cdc", null, null, null,
                Map.of("parallelism", 2, "batch", Map.of("maxRecords", 512)), null, List.of());

        SourceResource model = representation.toModel(draft, null);

        assertThat(model.execution()).isEqualTo(
                new io.tapstate.core.model.ExecutionSpec(2, new io.tapstate.core.model.BatchSpec(512, null)));
        SourceView view = representation.toView(model, "e".repeat(64));
        assertThat(view.execution()).isEqualTo(linkedMap(
                "parallelism", 2, "batch", linkedMap("maxRecords", 512, "maxWait", null)));
    }

    @Test
    void refusesAPerMemberCountOnASourceByName() {
        SourceDraft draft = new SourceDraft(
                "orders", null, "mysql", linkedMap("host", "mysql.internal"), "cdc", null, null, null,
                Map.of("local_parallelism", 2), null, List.of());

        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(String.valueOf(error.args().get("reason")))
                            .contains("local_parallelism is not a field of execution");
                });
    }

    @Test
    void refusesATableDraftCarryingOptions() {
        SourceDraft draft = new SourceDraft(
                "orders", null, "mysql", linkedMap("host", "mysql.internal"), "cdc",
                List.of(new SourceTableDraft("spec", "customers", null, null, List.of("id"),
                        Map.of("batch", 100))),
                null, null, null, List.of());

        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
    }

    @Test
    void mapsEverySourceFieldAndNormalizesTableAndEnumSpellings() {
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("enabled", true);
        nested.put("threshold", new BigDecimal("1.25"));
        List<Object> values = new ArrayList<>(List.of("raw", 7L, false, nested));

        SourceDraft draft = new SourceDraft(
                "orders",
                new Metadata(Map.of("team", "finance"), "Orders CDC source"),
                "mysql",
                linkedMap(
                        "host", "mysql.internal",
                        "port", 3306,
                        "json", values),
                "cdc",
                List.of(
                        new SourceTableDraft("literal", "orders", null, null, null, null),
                        new SourceTableDraft("regex", null, "audit_.*", null, null, null),
                        new SourceTableDraft(
                                "spec",
                                "customers",
                                null,
                                "active == true",
                                List.of("id"),
                                null)),
                null,
                new SourceDraft.SourceSrs(
                        "mysql-primary", "24h", "track", false, true),
                Map.of("preview", List.of(1, 2, 3)),
                List.of());

        SourceResource model = representation.toModel(draft, null);
        SourceView view = representation.toView(
                model, CanonicalHash.of(model));

        assertThat(model.id()).isEqualTo("orders");
        assertThat(model.metadata()).isEqualTo(draft.metadata());
        assertThat(model.connector()).isEqualTo("mysql");
        assertThat(model.mode()).isEqualTo(SourceMode.CDC);
        assertThat(model.tables()).containsExactly(
                TableRef.literal("orders"),
                TableRef.regex("audit_.*"),
                TableRef.spec(
                        "customers",
                        "active == true",
                        List.of("id")));
        assertThat(model.srs()).isEqualTo(
                new Srs("mysql-primary", "24h", SrsSchemaEvolution.TRACK, false, true));
        assertThat(model.experimental()).isEqualTo(draft.experimental());
        assertThat(model.config().get("json")).isEqualTo(values);
        assertThat(((List<?>) model.config().get("json")).get(1)).isInstanceOf(Long.class);
        assertThat(((Map<?, ?>) ((List<?>) model.config().get("json")).get(3)).get("threshold"))
                .isEqualTo(new BigDecimal("1.25"));

        assertThat(view.mode()).isEqualTo("cdc");
        assertThat(view.tables()).extracting(SourceTableView::type)
                .containsExactly("literal", "regex", "spec");
        assertThat(view.srs().schemaEvolution()).isEqualTo("track");
        assertThat(view.options()).isEmpty();
        assertThat(view.experimental()).isEqualTo(draft.experimental());
        assertThat(view.contentHash()).matches("[0-9a-f]{64}");
    }

    @Test
    void defensivelyCopiesJsonValues() {
        List<Object> inner = new ArrayList<>(List.of("original"));
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("nested", inner);
        List<String> pk = new ArrayList<>(List.of("id"));
        List<Object> optionValues = new ArrayList<>(List.of("first"));
        Map<String, Object> tableOptions = new LinkedHashMap<>();
        tableOptions.put("values", optionValues);
        List<SourceTableDraft> tables = new ArrayList<>();
        tables.add(new SourceTableDraft(
                "spec", "orders", null, null, pk, tableOptions));

        SourceDraft draft = new SourceDraft(
                "orders", null, "mysql", config, "snapshot", tables,
                null, null, null, null);
        inner.add("changed");
        config.put("late", true);
        pk.add("late");
        optionValues.add("changed");
        tableOptions.put("late", true);
        tables.clear();

        assertThat(draft.config()).containsOnlyKeys("nested");
        assertThat(draft.config().get("nested")).isEqualTo(List.of("original"));
        assertThat(draft.tables()).hasSize(1);
        assertThat(draft.tables().getFirst().pk()).containsExactly("id");
        assertThat(draft.tables().getFirst().options()).containsOnlyKeys("values");
        assertThat(draft.tables().getFirst().options().get("values"))
                .isEqualTo(List.of("first"));
        assertThatThrownBy(() -> ((List<Object>) draft.config().get("nested")).add("x"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> draft.tables().getFirst().pk().add("x"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> draft.tables().getFirst().options().put("x", true))
                .isInstanceOf(UnsupportedOperationException.class);

        List<String> configuredSecrets = new ArrayList<>(List.of("password"));
        SourceView view = new SourceView(
                "orders", null, "mysql", config, configuredSecrets, "snapshot",
                null, null, null, null, "a".repeat(64));
        configuredSecrets.clear();
        config.put("afterView", true);
        assertThat(view.config()).doesNotContainKey("afterView");
        assertThat(view.configuredSecrets()).containsExactly("password");
        assertThatThrownBy(() -> view.configuredSecrets().add("x"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void redactsSecretsAndReportsConfiguredNamesDeterministically() {
        SourceResource model = source(
                "mysql",
                linkedMap("password", SECRET, "host", "localhost"));

        SourceView view = representation.toView(model, hash(model));

        assertThat(view.config()).containsOnly(Map.entry("host", "localhost"));
        assertThat(view.configuredSecrets()).containsExactly("password");
        assertThat(view.toString()).doesNotContain(SECRET);
    }

    @Test
    void redactsTransportSecretsAndReportsTheirPathsWithoutMutatingTheSource() {
        SourceResource model = source("mysql", linkedMap(
                "password", SECRET, "sslKey", "private-key", "sslKeyPassword", "key-password",
                "sslCa", "public-ca", "sslCert", "public-cert",
                "__TAPDATA", linkedMap("useSSH", true, "sshHost", "bastion", "sshPassword", "ssh-password")));

        SourceView view = representation.toView(model, hash(model));

        assertThat(view.config()).doesNotContainKeys("password", "sslKey", "sslKeyPassword");
        assertThat(view.config()).containsEntry("sslCa", "public-ca").containsEntry("sslCert", "public-cert");
        assertThat(view.config().get("__TAPDATA"))
                .isEqualTo(Map.of("useSSH", true, "sshHost", "bastion"));
        assertThat(view.configuredSecrets())
                .containsExactly("__TAPDATA.sshPassword", "password", "sslKey", "sslKeyPassword");
        assertThat(model.config().get("__TAPDATA"))
                .isEqualTo(Map.of("useSSH", true, "sshHost", "bastion", "sshPassword", "ssh-password"));
    }

    @Test
    void redactsKerberosKeytabFromSourceResponses() {
        for (String connector : List.of("kafka", "kafka_enhanced", "kafka_avro")) {
            SourceResource model = source(connector, linkedMap(
                    "krb5Keytab", "base64-keytab-secret", "krb5KeytabFile", "client.keytab",
                    "krb5Conf", "base64-config"));

            SourceView view = representation.toView(model, hash(model));

            assertThat(view.config()).doesNotContainKey("krb5Keytab");
            assertThat(view.config()).containsEntry("krb5KeytabFile", "client.keytab")
                    .containsEntry("krb5Conf", "base64-config");
            assertThat(view.configuredSecrets()).contains("krb5Keytab");
            assertThat(view.config().toString()).doesNotContain("base64-keytab-secret");
        }
    }

    @Test
    void preservesOmittedTransportSecretsWhileReplacingOtherSettings() {
        SourceResource existing = source("mysql", linkedMap(
                "sslKey", "private-key", "sslKeyPassword", "key-password",
                "__TAPDATA", linkedMap("sshHost", "old-host", "sshPassword", "ssh-password")));
        SourceDraft draft = draft("mysql", Map.of("__TAPDATA", Map.of("sshHost", "new-host")), List.of());

        SourceResource replacement = representation.toModel(draft, existing);

        assertThat(replacement.config()).containsEntry("sslKey", "private-key")
                .containsEntry("sslKeyPassword", "key-password");
        assertThat(replacement.config().get("__TAPDATA"))
                .isEqualTo(Map.of("sshHost", "new-host", "sshPassword", "ssh-password"));
        assertThat(draft.config().get("__TAPDATA")).isEqualTo(Map.of("sshHost", "new-host"));
        SourceResource omittedGroup = representation.toModel(draft("mysql", Map.of(), List.of()), existing);
        assertThat(omittedGroup.config().get("__TAPDATA")).isEqualTo(Map.of("sshPassword", "ssh-password"));
    }

    @Test
    void replacesSuppliedTransportSecretsAndDoesNotCarryThemToAnotherConnector() {
        SourceResource existing = source("mysql", linkedMap(
                "sslKey", "old-key", "sslKeyPassword", "old-password",
                "__TAPDATA", Map.of("sshPassword", "old-ssh-password")));
        Map<String, Object> config = linkedMap(
                "sslKey", "new-key", "sslKeyPassword", "new-password",
                "__TAPDATA", Map.of("sshPassword", "new-ssh-password"));

        assertThat(representation.toModel(draft("mysql", config, List.of()), existing).config())
                .isEqualTo(config);
        assertThat(representation.toModel(draft("postgres", Map.of(), List.of()), existing).config())
                .isEmpty();
    }

    @Test
    void clearsTransportSecretsByPathAndKeepsOtherSshSettings() {
        SourceResource existing = source("mysql", linkedMap(
                "sslKey", "private-key", "sslKeyPassword", "key-password",
                "__TAPDATA", Map.of("sshPassword", "ssh-password")));
        SourceDraft draft = draft("mysql", Map.of("__TAPDATA", Map.of("sshHost", "bastion")),
                List.of("sslKey", "sslKeyPassword", "__TAPDATA.sshPassword"));

        SourceResource replacement = representation.toModel(draft, existing);

        assertThat(replacement.config()).containsOnlyKeys("__TAPDATA");
        assertThat(replacement.config().get("__TAPDATA")).isEqualTo(Map.of("sshHost", "bastion"));
        assertThat(representation.toView(replacement, hash(replacement)).configuredSecrets()).isEmpty();
    }

    @Test
    void appliesDottedSecretRemovalToDraftProbes() {
        SourceDraft draft = draft("mysql", linkedMap(
                "sslKey", "private-key", "__TAPDATA", Map.of("sshHost", "bastion", "sshPassword", SECRET)),
                List.of("sslKey", "__TAPDATA.sshPassword"));

        SourceResource model = representation.toDraftModel(draft);

        assertThat(model.config()).containsOnlyKeys("__TAPDATA");
        assertThat(model.config().get("__TAPDATA")).isEqualTo(Map.of("sshHost", "bastion"));
        assertThat(draft.config()).containsKey("sslKey");
        assertThat(draft.config().get("__TAPDATA")).isEqualTo(Map.of("sshHost", "bastion", "sshPassword", SECRET));
    }

    @Test
    void doesNotPreserveOrReportNullLegacyTransportSecrets() {
        SourceResource existing = source("mysql", linkedMap(
                "sslKey", null, "sslKeyPassword", null, "__TAPDATA", linkedMap("sshPassword", null)));

        SourceView view = representation.toView(existing, hash(existing));
        SourceResource replacement = representation.toModel(draft("mysql", Map.of(), List.of()), existing);

        assertThat(view.configuredSecrets()).isEmpty();
        assertThat(view.config()).doesNotContainKeys("sslKey", "sslKeyPassword");
        assertThat(view.config().get("__TAPDATA")).isEqualTo(Map.of());
        assertThat(replacement.config()).isEmpty();
    }

    @Test
    void rejectsTransportSecretsSuppliedAndClearedTogether() {
        for (String secret : List.of("sslKey", "sslKeyPassword", "__TAPDATA.sshPassword")) {
            Map<String, Object> config = secret.startsWith("__TAPDATA.")
                    ? Map.of("__TAPDATA", Map.of("sshPassword", SECRET)) : Map.of(secret, SECRET);
            assertMalformed(draft("mysql", config, List.of(secret)));
        }
    }

    @Test
    void rejectsNullTransportSecretsAndDuplicateClearPaths() {
        for (String secret : List.of("sslKey", "sslKeyPassword", "__TAPDATA.sshPassword")) {
            Map<String, Object> config = secret.startsWith("__TAPDATA.")
                    ? Map.of("__TAPDATA", linkedMap("sshPassword", null)) : linkedMap(secret, null);
            assertMalformed(draft("mysql", config, List.of()));
            assertMalformed(draft("mysql", Map.of(), List.of(secret, secret)));
        }
    }

    @Test
    void redactsAtlasUriUserInfoButRetainsConnectionLocation() {
        String uri = "mongodb+srv://alice:pa%40ss@cluster.example/test?retryWrites=true";
        SourceResource model = source("mongodb-atlas", Map.of("isUri", true, "uri", uri));

        SourceView view = representation.toView(model, hash(model));

        assertThat(view.config().get("uri"))
                .isEqualTo("mongodb+srv://<redacted>@cluster.example/test?retryWrites=true");
        assertThat(view.config().toString()).doesNotContain("alice", "pa%40ss");
    }

    @Test
    void redactsOrdinaryMongoUriUserInfoAndPreservesItOnlyForTheSameLocation() {
        String original = "mongodb://state:pa%40ss@db.example/metadata?replicaSet=rs0";
        SourceResource existing = source("mongodb", Map.of("isUri", true, "uri", original));
        String display = "mongodb://<redacted>@db.example/metadata?replicaSet=rs0";

        SourceView view = representation.toView(existing, hash(existing));
        assertThat(view.config()).containsEntry("uri", display);
        assertThat(view.config().toString()).doesNotContain("state", "pa%40ss");

        SourceResource kept = representation.toModel(
                draft("mongodb", Map.of("isUri", true, "uri", display), List.of()), existing);
        assertThat(kept.config()).containsEntry("uri", original);
        assertThatThrownBy(() -> representation.toModel(
                draft("mongodb", Map.of("isUri", true,
                        "uri", "mongodb://<redacted>@other.example/metadata"), List.of()), existing))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThatThrownBy(() -> representation.toModel(
                draft("mongodb", Map.of("isUri", true, "uri", display), List.of()), null))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
    }

    @Test
    void preservesAnUnchangedRedactedAtlasUriButRequiresFullCredentialsForAChangedLocation() {
        String original = "mongodb+srv://alice:pa%40ss@cluster.example/test";
        SourceResource existing = source("mongodb-atlas", Map.of("isUri", true, "uri", original));
        String display = "mongodb+srv://<redacted>@cluster.example/test";

        SourceResource kept = representation.toModel(
                draft("mongodb-atlas", Map.of("isUri", true, "uri", display), List.of()), existing);
        assertThat(kept.config()).containsEntry("uri", original);

        assertThatThrownBy(() -> representation.toModel(
                draft("mongodb-atlas", Map.of("isUri", true,
                        "uri", "mongodb+srv://<redacted>@other.example/test"), List.of()), existing))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(error).hasMessageNotContaining("pa%40ss");
                });
    }

    @Test
    void neverPersistsAUriDisplayMarkerAsANewConnection() {
        SourceDraft draft = draft("mongodb-atlas",
                Map.of("isUri", true, "uri", "mongodb+srv://<redacted>@cluster.example/test"), List.of());

        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
    }

    @Test
    void preservesRedactedUriForSupportedMongoConnectorAliases() {
        for (String connector : List.of("aliyun-db-mongodb", "mongodb3", "tencent-db-mongodb")) {
            String original = "mongodb://state:pa%40ss@db.example/metadata?replicaSet=rs0";
            SourceResource existing = source(connector, Map.of("isUri", true, "uri", original));
            String display = "mongodb://<redacted>@db.example/metadata?replicaSet=rs0";

            SourceView view = representation.toView(existing, hash(existing));
            assertThat(view.config()).containsEntry("uri", display);

            SourceResource kept = representation.toModel(
                    draft(connector, Map.of("isUri", true, "uri", display), List.of()), existing);
            assertThat(kept.config()).containsEntry("uri", original);

            assertThatThrownBy(() -> representation.toModel(
                    draft(connector, Map.of("isUri", true,
                            "uri", "mongodb://<redacted>@other.example/metadata"), List.of()), existing))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        }
    }

    @Test
    void preservesAnOmittedConfiguredSecretOnReplace() {
        SourceResource existing = source(
                "mysql",
                linkedMap("host", "before", "password", SECRET));
        SourceDraft draft = draft("mysql", Map.of("host", "after"), List.of());

        SourceResource model = representation.toModel(draft, existing);

        assertThat(model.config()).containsEntry("host", "after");
        assertThat(model.config()).containsEntry("password", SECRET);
    }

    @Test
    void replacesASuppliedSecret() {
        SourceResource existing = source(
                "mysql",
                linkedMap("host", "before", "password", SECRET));
        SourceDraft draft = draft(
                "mysql", linkedMap("host", "after", "password", "replacement"), List.of());

        SourceResource model = representation.toModel(draft, existing);

        assertThat(model.config()).containsEntry("password", "replacement");
    }

    @Test
    void clearsAnOptionalSecretExplicitly() {
        SourceResource existing = source(
                "mysql",
                linkedMap("host", "before", "password", SECRET));
        SourceDraft draft = draft("mysql", Map.of("host", "after"), List.of("password"));

        SourceResource model = representation.toModel(draft, existing);

        assertThat(model.config()).doesNotContainKey("password");
        assertThat(representation.toView(model, hash(model)).configuredSecrets()).isEmpty();
    }

    @Test
    void rejectsSecretPresentInBothConfigAndClearSecretsWithoutLeakingItsValue() {
        SourceDraft draft = draft(
                "mysql", Map.of("password", SECRET), List.of("password"));

        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(error).hasMessageNotContaining(SECRET);
                });
        assertThat(draft.toString()).doesNotContain(SECRET);
    }

    @Test
    void rejectsUnknownClearSecretField() {
        SourceDraft draft = draft("mysql", Map.of(), List.of("notASecret"));

        assertMalformed(draft);
    }

    @Test
    void rejectsClearingARequiredSecret() {
        SourceDraft draft = draft("hazelcast", Map.of(), List.of("password"));

        assertMalformed(draft);
    }

    @Test
    void rejectsNullInputListEntriesAsCodedMalformedRequests() {
        List<SourceTableDraft> tables = new ArrayList<>();
        tables.add(null);
        SourceDraft nullTable = new SourceDraft(
                "orders", null, "mysql", Map.of(), "snapshot", tables,
                null, null, null, null);

        List<String> clearSecrets = new ArrayList<>();
        clearSecrets.add(null);
        SourceDraft nullClearSecret = draft("mysql", Map.of(), clearSecrets);

        List<String> pk = new ArrayList<>();
        pk.add(null);
        SourceDraft nullPk = new SourceDraft(
                "orders", null, "mysql", Map.of(), "snapshot",
                List.of(new SourceTableDraft("spec", "orders", null, null, pk, null)),
                null, null, null, null);

        assertMalformed(nullTable);
        assertMalformed(nullClearSecret);
        assertMalformed(nullPk);
    }

    @Test
    void rejectsANullSuppliedSecretInsteadOfTreatingItAsConfigured() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("host", null);
        config.put("password", null);
        SourceDraft draft = draft("mysql", config, List.of());

        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(error.args()).containsOnlyKeys("reason");
                });
    }

    @Test
    void doesNotPreserveOrReportANullLegacySecretValue() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("host", "before");
        config.put("password", null);
        SourceResource existing = source("mysql", config);

        SourceResource replacement = representation.toModel(
                draft("mysql", Map.of("host", "after"), List.of()), existing);
        SourceView existingView = representation.toView(existing, "a".repeat(64));

        assertThat(replacement.config()).doesNotContainKey("password");
        assertThat(existingView.configuredSecrets()).isEmpty();
        assertThat(existingView.config()).containsEntry("host", "before");
    }

    @Test
    void rejectsUnknownEnumSpellings() {
        SourceDraft badMode = new SourceDraft(
                "orders", null, "mysql", Map.of(), "CDC", null, null, null, null, null);
        SourceDraft badSrs = new SourceDraft(
                "orders", null, "mysql", Map.of(), "cdc", null, null,
                new SourceDraft.SourceSrs(null, null, "TRACK", null, null), null, null);

        assertMalformed(badMode);
        assertMalformed(badSrs);
    }

    @Test
    void rejectsImpossibleTableDiscriminatorAndFieldCombinations() {
        List<SourceTableDraft> invalid = List.of(
                new SourceTableDraft("literal", "orders", "also-pattern", null, null, null),
                new SourceTableDraft("regex", "also-name", "orders.*", null, null, null),
                new SourceTableDraft("spec", "orders", "also-pattern", null, null, null),
                new SourceTableDraft("other", "orders", null, null, null, null));

        for (SourceTableDraft table : invalid) {
            SourceDraft draft = new SourceDraft(
                    "orders", null, "mysql", Map.of(), "snapshot", List.of(table),
                    null, null, null, null);
            assertMalformed(draft);
        }
    }

    private void assertMalformed(SourceDraft draft) {
        assertThatThrownBy(() -> representation.toModel(draft, null))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
    }

    private static SourceDraft draft(
            String connector, Map<String, Object> config, List<String> clearSecrets) {
        return new SourceDraft(
                "orders", null, connector, config, "snapshot", null,
                null, null, null, clearSecrets);
    }

    private static SourceResource source(String connector, Map<String, Object> config) {
        return new SourceResource(
                "orders", null, connector, config, SourceMode.SNAPSHOT,
                null, null, null);
    }

    private static String hash(SourceResource source) {
        return CanonicalHash.of(source);
    }

    private static Map<String, Object> linkedMap(Object... keyValues) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            result.put((String) keyValues[i], keyValues[i + 1]);
        }
        return result;
    }
}
