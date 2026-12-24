package io.tapstate.e2e;

import org.bson.Document;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** SQL evaluates each sibling against its own parent column, preserving duplicate contributions. */
class NestSiblingRelationsIT {
    @ParameterizedTest
    @EnumSource(Tiers.class)
    void rootMovesSelectChildrenByTheirCurrentForeignKey(Tiers tier, @TempDir Path directory) throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.sql("CREATE TABLE customers (customer_id VARCHAR(16) PRIMARY KEY)");
            test.sql("CREATE TABLE policies (policy_id VARCHAR(16) PRIMARY KEY, customer_id VARCHAR(16), amount INT)");
            test.sql("INSERT INTO customers VALUES ('C1')");
            test.sql("INSERT INTO policies VALUES ('P1','C1',37),('P2','C2',91)");
            test.prepare("customers, policies");
            test.publish("policy_documents", "customers", """
                    version: tapstate/v1
                    kind: pipeline
                    id: policy_documents
                    source: relations
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: policy_tree
                        type: nest
                        from: { customer: customers, policy: policies }
                        root:
                          from: customer
                          key: [customer_id]
                          trackKeyChanges: true
                          embed:
                            - { from: policy, key: [policy_id], on: { customer_id: customer_id }, as: array, path: policies }
                    serve:
                      from: policy_tree
                      sync:
                        - source: documents
                          write_mode: upsert
                          match_fields: [customer_id]
                    """, false);
            test.landed(2);
            var oldRoot = policyDocument("C1", "P1", 37);
            var newRoot = policyDocument("C2", "P2", 91);
            assertThat(test.rows()).containsExactly(oldRoot);
            test.restart();
            var prior = test.cut("customers");
            test.sql("UPDATE customers SET customer_id='C2' WHERE customer_id='C1'");
            Await.until("the renamed customer to settle", () -> {
                var cut = test.cut("customers");
                return cut.head() > prior.head() && cut.ack() == cut.head() && cut.durable() == cut.head();
            }, () -> test.cut("customers") + " " + test.control.failure("policy_documents") + " " + test.rows());
            assertThat(test.rows()).containsExactly(newRoot);
            test.sql("INSERT INTO customers VALUES ('C1')");
            Await.until("the original key to match the original policy again", () -> test.rows().size() == 2,
                    () -> test.rows().toString());
            assertThat(test.rows()).containsExactlyInAnyOrder(oldRoot, newRoot);
        }
    }

    private static Document policyDocument(String customer, String policy, long amount) {
        return new Document("customer_id", customer).append("policies", List.of(new Document("policy_id", policy)
                .append("customer_id", customer).append("amount", amount)));
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void siblingsKeepIndependentMembershipsAcrossRestart(Tiers tier, @TempDir Path directory) throws Exception {
        checkSiblings(tier, directory, false);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void explicitLocalKeysSurvivePublicationAndRestart(Tiers tier, @TempDir Path directory) throws Exception {
        checkSiblings(tier, directory, true);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void removingThePhysicalKeyBeforeNestIsRefusedAtChecksAndStart(Tiers tier, @TempDir Path directory)
            throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.seed();
            test.sql("ALTER TABLE transactions ADD local_key VARCHAR(16)");
            test.sql("UPDATE transactions SET local_key=reference_id");
            test.prepare("customers, accounts, transactions, cards");
            var definition = NestRelationFixture.example("customer_documents")
                    .replace("transforms:", "transforms:\n  - {id: hide_id, from: transactions, type: map, fields: {reference_id: false}}")
                    .replace("txn: transactions", "txn: hide_id")
                    .replace("key: [reference_id]", "key: [local_key]")
                    .replace("      match_fields: [customer_id]", "");
            var applied = test.control.sourceResponse("POST", "/api/artifacts:apply",
                    Map.of("resolveStored", true, "drafts", List.of(Map.of("source", "customer_documents.tap.yml",
                            "content", definition))), null);
            assertThat(applied.statusCode()).as(applied.body()).isEqualTo(200);
            var response = test.control.sourceResponse("GET", "/api/pipelines/customer_documents/start-checks", null, null);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
            assertKeyRemedy(Document.parse(response.body()));
            var start = test.control.start("customer_documents", List.of(), null);
            assertThat(start.status()).isEqualTo(400);
            assertKeyRemedy(start.body());
            assertThat(test.control.state("customer_documents").orElse(null))
                    .isNotEqualTo(io.tapstate.core.lifecycle.PipelineState.RUNNING);
        }
    }

    private static void assertKeyRemedy(Map<String, ?> failure) {
        assertThat(failure.get("code")).isEqualTo("TS0490046");
        assertThat(failure.get("message")).asString().contains("txn", "hide_id");
        assertThat(failure.get("solution")).asString().contains(
                "Keep every replica key field through Filter and Map", "after Nest", "preserve the destination key");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void filteredTransactionsAndUnreferencedCardsStayIndependent(Tiers tier, @TempDir Path directory)
            throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.seed();
            test.sql("INSERT INTO transactions VALUES ('hidden','A001')");
            test.sql("INSERT INTO cards VALUES ('K3',10003),('K4',10003)");
            test.prepare("customers, accounts, transactions, cards");
            var mixed = NestRelationFixture.example("customer_documents")
                    .replace("transforms:", "transforms:\n  - {id: visible, from: transactions, type: filter, "
                            + "expr: \"after.reference_id != 'hidden'\"}")
                    .replace("  - id: assemble_customers", """
                              - {id: copy_ref, type: map, from: visible, fields: {copy_id: "=after.reference_id"}}
                              - {id: drop_copy, type: map, from: copy_ref, fields: {copy_id: false}}
                              - id: assemble_customers
                            """.stripTrailing())
                    .replace("txn: transactions", "txn: drop_copy")
                    // The selected-key write plan only accepts Nest as the first transform.
                    // Keep the same upsert key through the customer table's primary key.
                    .replace("      match_fields: [customer_id]", "");
            test.publish("customer_documents", "customers", mixed, false);
            test.landed(4);
            test.restart();
            test.change("accounts", "UPDATE accounts SET account_key=10003 WHERE account_id='A001'", "U1");
            var accounts = test.rows().getFirst().getList("accounts", Document.class);
            var account = unique(accounts, "account_id", "A001");
            checkIds(account, "transactions", "reference_id",
                    test.query("SELECT reference_id FROM transactions WHERE account_id='A001' AND reference_id<>'hidden'"));
            checkIds(account, "cards", "card_id", test.query("SELECT card_id FROM cards WHERE account_key=10003"));
            test.change("cards", "DELETE FROM cards WHERE card_id='K3'", "U1");
            var after = test.rows().getFirst().getList("accounts", Document.class);
            checkIds(unique(after, "account_id", "A001"), "cards", "card_id",
                    test.query("SELECT card_id FROM cards WHERE account_key=10003"));
        }
    }

    private void checkSiblings(Tiers tier, Path directory, boolean legacy) throws Exception {
        try (var test = new NestRelationFixture(tier, directory)) {
            test.seed();
            test.sql("INSERT INTO customers VALUES ('U2')");
            test.sql("INSERT INTO accounts VALUES ('10001','U2',NULL),('001','U2',10002)");
            test.sql("INSERT INTO transactions VALUES ('T3','10001'),('T4','1'),('T5','001'),('T6',NULL)");
            test.sql("INSERT INTO cards VALUES ('K3',10003),('K4',10003),('K5',NULL)");
            test.prepare("customers, accounts, transactions, cards");
            String definition = NestRelationFixture.example("customer_documents");
            if (legacy) {
                for (String field : List.of("account_id", "reference_id", "card_id")) {
                    definition = definition.replace("key: [" + field + "]", "arrayKey: [" + field + "]");
                }
            }
            var preview = test.publish("customer_documents", "customers", definition, true);
            String published = test.control.artifact("customer_documents").orElseThrow().canonicalForm();
            if (legacy) assertThat(published).contains("arrayKey");
            else assertThat(published).doesNotContain("arrayKey");
            test.landed(4);
            check(test, preview);
            check(test, test.rows());
            test.change("accounts", "UPDATE accounts SET account_key=10002 WHERE account_id='A001'", "U1");
            check(test, test.rows());
            test.change("accounts", "INSERT INTO accounts VALUES ('A003','U2',10001)", "U2");
            check(test, test.rows());
            test.restart();
            assertThat(test.control.artifact("customer_documents").orElseThrow().canonicalForm()).isEqualTo(published);
            test.change("accounts", "UPDATE accounts SET account_key=10003 WHERE account_id='A001'", "U1");
            check(test, test.rows());
            test.change("cards", "UPDATE cards SET account_key=10001 WHERE card_id='K3'", "U1", "U2");
            check(test, test.rows());
        }
    }

    private static void check(NestRelationFixture test, List<?> rows) throws SQLException {
        assertThat(rows).hasSize(2);
        for (var customer : test.query("SELECT customer_id FROM customers")) {
            var id = customer.getString("customer_id");
            var doc = unique(rows, "customer_id", id);
            var accounts = test.query("SELECT * FROM accounts WHERE customer_id=?", id);
            var actual = (List<?>) doc.get("accounts");
            assertThat(actual).hasSize(accounts.size());
            for (var account : accounts) {
                var key = account.getString("account_id");
                var item = unique(actual, "account_id", key);
                checkIds(item, "transactions", "reference_id",
                        test.query("SELECT reference_id FROM transactions WHERE account_id=?", key));
                checkIds(item, "cards", "card_id",
                        test.query("SELECT card_id FROM cards WHERE account_key=?", account.get("account_key")));
            }
        }
    }

    static Map<?, ?> unique(List<?> rows, String field, String id) {
        var matches = rows.stream().map(row -> (Map<?, ?>) row).filter(row -> id.equals(row.get(field))).toList();
        assertThat(matches).as("%s=%s in %s", field, id, rows).hasSize(1);
        return matches.getFirst();
    }

    static void checkIds(Map<?, ?> row, String path, String key, List<Document> expected) {
        assertThat((List<?>) row.get(path)).as("%s in %s", path, row).isNotNull();
        var ids = ((List<?>) row.get(path)).stream().map(item -> (String) ((Map<?, ?>) item).get(key)).toList();
        assertThat(ids).as("%s in %s", path, row)
                .containsExactlyInAnyOrderElementsOf(expected.stream().map(doc -> doc.getString(key)).toList());
    }
}
