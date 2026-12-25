package io.tapstate.e2e;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoAuthStores;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.adapters.mongostore.MongoRateHistoryStore;
import io.tapstate.adapters.mongostore.MongoStorePort;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * A reader of the store's own documents, opened alongside the product rather than through it.
 *
 * <p>It exists because the bookkeeping a removal reclaims has no read face. A pipeline's intent, its
 * checkpoint and a mining chain's consumer cursors are internal to the product; nothing over the wire
 * says whether they are still there, and "still there" is exactly what the reclaim rules are about. The
 * one that does surface - the published observation - is asserted over the wire by the cases that can,
 * and the point of reading it here as well is that residue and reclaim must agree on every document, not
 * only the visible one.
 *
 * <p>Reading the store directly is the same choice the file and Mongo endpoint drivers make: a reading
 * taken through the product's own code would agree with the product by construction. The collection
 * names come from the adapter's published constants rather than being spelled again here, so a rename
 * breaks the compile instead of quietly turning every assertion below into "no document, therefore
 * reclaimed".
 */
final class StoreDocuments implements AutoCloseable {

    private final ConnectionString connection;
    private final MongoClient client;
    private final MongoDatabase database;
    private final boolean nativeSrs;

    private StoreDocuments(ConnectionString connection, MongoClient client, MongoDatabase database, boolean nativeSrs) {
        this.connection = connection;
        this.client = client;
        this.database = database;
        this.nativeSrs = nativeSrs;
    }

    /** Opens a reader on the same database the product was launched against. */
    static StoreDocuments at(String storeUri) {
        return at(storeUri, false);
    }

    /** Reads native SRS records from the installation's declared cache database. */
    static StoreDocuments nativeSrsAt(String cacheUri) {
        return at(cacheUri, true);
    }

    private static StoreDocuments at(String storeUri, boolean nativeSrs) {
        ConnectionString connection = new ConnectionString(storeUri);
        String name = connection.getDatabase();
        if (name == null) {
            throw new AssertionError("the store url names no database, so there is nothing to read: " + storeUri);
        }
        MongoClient client = MongoClients.create(connection);
        return new StoreDocuments(connection, client, client.getDatabase(name), nativeSrs);
    }

    /** Whether {@code collection} holds a document under {@code id}. */
    boolean holds(String collection, String id) {
        return database.getCollection(collection).find(new Document("_id", id)).first() != null;
    }

    /**
     * How many samples of {@code pipelineId} the rate history holds. A history is one document per sample
     * under the pipeline's id rather than one document per pipeline, so "still there" is a count, and the
     * count is taken off the collection because the history has no read face of its own.
     */
    long rateSamplesOf(String pipelineId) {
        return database.getCollection(MongoStorePort.PIPELINE_RATE_HISTORY)
                .countDocuments(new Document(MongoRateHistoryStore.PIPELINE_ID, pipelineId));
    }

    /**
     * The audit records of {@code operationId} on {@code resourceId}, oldest first. The audit has no read face
     * either, and what a start recorded about its checks and the answers it was given is read where it was
     * written.
     */
    List<Document> auditOf(String operationId, String resourceId) {
        return database.getCollection(MongoAuthStores.AUDIT)
                .find(new Document("operationId", operationId).append("resourceId", resourceId))
                .sort(new Document("ts", 1))
                .into(new ArrayList<>());
    }

    /** Every {@code _id} in {@code collection} - the reconciliation set a converger would work from. */
    Set<String> ids(String collection) {
        return StreamSupport.stream(
                        database.getCollection(collection).find().projection(new Document("_id", 1)).spliterator(),
                        false)
                .map(document -> document.getString("_id"))
                .collect(Collectors.toSet());
    }

    /**
     * The pipeline ids carrying a cursor on {@code miningChainId}, or none when the chain is gone. A chain
     * that is absent and a chain that is present with no consumers are told apart by {@link #holds}; the
     * difference matters because removing the shared root while another pipeline remains is forbidden.
     */
    Set<String> consumersOf(String miningChainId) {
        if (chain(miningChainId) == null) {
            return Set.of();
        }
        Document filter = new Document(nativeSrs ? "_id.chain" : "miningChainId", miningChainId);
        if (nativeSrs) filter.append("detached", false);
        return StreamSupport.stream(database.getCollection(nativeSrs ? SystemCollections.SRS_CONSUMERS.collectionName()
                                : MongoStorePort.SRS_CONSUMER_OFFSETS)
                        .find(filter)
                        .projection(new Document(nativeSrs ? "_id.consumer" : "pipelineId", 1))
                        .spliterator(), false)
                .map(document -> nativeSrs ? document.get("_id", Document.class).getString("consumer")
                        : document.getString("pipelineId"))
                .collect(Collectors.toSet());
    }

    /** The whole consumer cursor of one pipeline on one chain, for comparing it byte for byte across a removal. */
    Document consumerOffset(String miningChainId, String pipelineId) {
        if (chain(miningChainId) == null) {
            return null;
        }
        return database.getCollection(nativeSrs ? SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.collectionName()
                        : MongoStorePort.SRS_CONSUMER_OFFSETS)
                .find(nativeSrs ? new Document("_id.chain", miningChainId).append("_id.consumer", pipelineId)
                        : new Document("miningChainId", miningChainId).append("pipelineId", pipelineId))
                .first();
    }

    /** Native membership records retain the pipeline and source that own each consumer cursor. */
    Document consumerMembership(String miningChainId, String consumerId) {
        if (!nativeSrs) throw new IllegalStateException("native membership requires the cache reader");
        return SystemCollections.SRS_CONSUMERS.on(database)
                .find(new Document("_id.chain", miningChainId).append("_id.consumer", consumerId)).first();
    }

    /** Every mining chain id the store holds. */
    Set<String> miningChainIds() {
        return ids(nativeSrs ? SystemCollections.SRS_CHAINS.collectionName() : MongoStorePort.SRS_META);
    }

    /** The retained log's bounds document holding its largest written sequence, which survives removal of its confirmed records. */
    Document logBounds(String ringName) {
        return database.getCollection(nativeSrs ? SystemCollections.SRS_LOG_BOUNDS.collectionName() : MongoStorePort.SRS_LOG)
                .find(new Document("_id", "srs-log-bounds:" + ringName)).first();
    }

    /** The whole chain record, for reporting what a chain actually held when an assertion about it fails. */
    Document chain(String miningChainId) {
        return database.getCollection(nativeSrs ? SystemCollections.SRS_CHAINS.collectionName() : MongoStorePort.SRS_META)
                .find(new Document("_id", miningChainId))
                .first();
    }

    /**
     * The chain's durable read offset - how far the capture may forget, held back to the slowest consumer.
     *
     * <p>Absent until the first change is mined: it is derived from the consumers' acknowledged sink
     * positions, and before any cdc has flowed there are none to take a minimum over. A case reading it has
     * to allow for that rather than treat absent as stalled.
     */
    String sourceReadOffset(String miningChainId) {
        Document chain = chain(miningChainId);
        if (nativeSrs) {
            Document checkpoint = chain == null ? null : chain.get("checkpoint", Document.class);
            return checkpoint == null ? null : checkpoint.getString("token");
        }
        return chain == null ? null : chain.getString("sourceReadOffset");
    }

    /**
     * How far one consumer has read a table on the chain, or {@code -1} when it holds no such cursor.
     *
     * <p>This is the reading the cdc write gate takes its headroom from: the capture may not run further
     * ahead of the slowest consumer than the ring can hold. So a departed consumer whose cursor was left
     * attached freezes this minimum, the gate closes, and every surviving pipeline stops receiving changes
     * with nothing logged anywhere - which is why a case watches this rather than the pipeline's own state.
     */
    long consumerReadSeq(String miningChainId, String pipelineId, String table) {
        Document offset = consumerOffset(miningChainId, pipelineId);
        if (nativeSrs) {
            if (offset == null) return -1L;
            return offset.get("progress", Document.class).getList("perTableSeq", Document.class).stream()
                    .filter(entry -> table.equals(entry.getString("table")))
                    .mapToLong(entry -> entry.get("sequence", Number.class).longValue()).findFirst().orElse(-1L);
        }
        if (offset == null || !(offset.get("perTableSeq") instanceof Document perTable)
                || !(perTable.get(table) instanceof Number seq)) {
            return -1L;
        }
        return seq.longValue();
    }

    /**
     * When the claim over one capture runs out as the store holds it, or null when nobody has claimed it.
     *
     * <p>Read here because a renewal has no read face: the cluster says whether a claim is leased, not
     * when its lease was last carried forward, and "has it been renewed since" is the question a case
     * about a renewal has to ask. Matched field by field rather than on the whole id, whose field order is
     * the store's own business.
     */
    Instant captureLeaseUntil(String clusterId, String captureId) {
        Document claim = database.getCollection(MongoStorePort.WORKLOAD_CLAIMS)
                .find(new Document("_id.clusterId", clusterId)
                        .append("_id.resourceType", WorkloadClaimType.CAPTURE.name())
                        .append("_id.resourceId", captureId))
                .first();
        return claim == null ? null : claim.getDate("leaseUntil").toInstant();
    }

    /** Hands one fixture pipeline to another live member without stopping the original holder's process. */
    void handPipelineTo(String clusterId, String pipelineId, String oldNodeId, String newNodeId) {
        var claims = database.getCollection(MongoStorePort.WORKLOAD_CLAIMS);
        Document session = claims.find(new Document("_id.clusterId", clusterId)
                .append("_id.resourceType", WorkloadClaimType.NODE_SESSION.name())
                .append("_id.resourceId", newNodeId)).first();
        if (session == null) {
            throw new AssertionError("the successor has no node session: " + newNodeId);
        }
        Document expected = new Document("_id.clusterId", clusterId)
                .append("_id.resourceType", WorkloadClaimType.PIPELINE_ACTUATION.name())
                .append("_id.resourceId", pipelineId).append("ownerNodeId", oldNodeId);
        Document next = new Document("ownerNodeId", newNodeId)
                .append("ownerBootId", session.getString("ownerBootId"))
                .append("claimGeneration", new Document("$add", List.of("$claimGeneration", 1L)))
                .append("leaseUntil", new Document("$dateAdd", new Document("startDate", "$$NOW")
                        .append("unit", "second").append("amount", 120L)));
        if (claims.updateOne(expected, List.of(new Document("$set", next))).getModifiedCount() != 1) {
            throw new AssertionError("the fixture did not hand pipeline " + pipelineId + " to " + newNodeId);
        }
    }

    /**
     * Opens a transaction on a client connected as {@code applicationName}, writes one chain's record in it, and
     * leaves it open until what this returns is closed: what a process whose store client connected under that
     * name leaves at the store when it is killed halfway through a write to the record.
     *
     * <p>The store holds what an open transaction wrote for as long as it stays open, so every other write to the
     * record waits for it meanwhile. Nothing it writes ever lands: closing it aborts it, if nobody has ended it
     * already.
     */
    HeldOpen holdChainOpenAs(String miningChainId, String applicationName) {
        MongoClient named = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(connection)
                .applicationName(applicationName)
                .build());
        ClientSession session;
        try {
            session = named.startSession();
            session.startTransaction();
            writeInside(named, session, miningChainId);
        } catch (RuntimeException | Error failure) {
            named.close();
            throw failure;
        }
        return new HeldOpen() {
            @Override
            public boolean stillHeld() {
                try {
                    writeInside(named, session, miningChainId);
                    return true;
                } catch (MongoException ended) {
                    return false;
                }
            }

            @Override
            public void close() {
                try {
                    if (session.hasActiveTransaction()) {
                        session.abortTransaction();
                    }
                } catch (RuntimeException endedAlready) {
                    // Somebody ended it first, which is what a case holding one open is usually about.
                } finally {
                    session.close();
                    named.close();
                }
            }
        };
    }

    private void writeInside(MongoClient named, ClientSession session, String miningChainId) {
        UpdateResult written = named.getDatabase(database.getName()).getCollection(MongoStorePort.SRS_META)
                .updateOne(session, new Document("_id", miningChainId),
                        new Document("$inc", new Document("heldOpenByACase", 1L)));
        if (written.getMatchedCount() != 1) {
            throw new AssertionError("there is no record of chain '" + miningChainId + "' to hold open");
        }
    }

    /** A write left open at the store; see {@link #holdChainOpenAs}. */
    interface HeldOpen extends AutoCloseable {

        /**
         * Whether the store is still holding it - asked by writing inside it again, which the store refuses once
         * the transaction has been ended.
         */
        boolean stillHeld();

        @Override
        void close();
    }

    @Override
    public void close() {
        client.close();
    }
}
