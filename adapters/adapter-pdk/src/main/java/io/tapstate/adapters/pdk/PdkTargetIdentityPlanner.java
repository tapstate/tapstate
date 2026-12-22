package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.TargetTable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads actual target constraints; the resolver and projection are shared by checks, previews and writes. */
public final class PdkTargetIdentityPlanner {
    private static final Set<String> DOCUMENT_IDENTITIES = Set.of(
            "mongodb", "mongodb-atlas", "aliyun-db-mongodb", "tencent-db-mongodb");
    static boolean hasFlexibleColumns(String connectorId) {
        return DOCUMENT_IDENTITIES.contains(connectorId);
    }

    private final ConnectorProvisioner provisioner;

    public PdkTargetIdentityPlanner(ConnectorProvisioner provisioner) {
        this.provisioner = provisioner;
    }

    public Map<String, TargetIdentityPlan> assess(SinkConfig config, Map<String, TargetTable> targets) {
        if (targets.values().stream().noneMatch(table -> table.unwindIdentity() != null)) {
            Map<String, TargetIdentityPlan> unchanged = new LinkedHashMap<>();
            targets.forEach((stream, table) -> unchanged.put(stream, unchanged(table)));
            return unchanged;
        }
        PdkConnector connector = PdkConnector.open(config.connectorId(),
                provisioner.resolve(config.connectorId()), config.settings());
        try {
            return connector.underLoader(() -> {
                connector.connector().init(connector.context());
                return assess(connector, config, targets);
            });
        } catch (TapstateException coded) {
            throw coded;
        } catch (Throwable failure) {
            throw failed(config.connectorId(), "", failure);
        } finally {
            connector.stopQuietly();
            connector.close();
        }
    }

    static Map<String, TargetIdentityPlan> assess(PdkConnector connector, SinkConfig config,
            Map<String, TargetTable> targets) {
        return assess(connector,config,targets,io.tapstate.spi.capture.SourceOperationObserver.NONE);
    }
    static Map<String,TargetIdentityPlan> assess(PdkConnector connector,SinkConfig config,Map<String,TargetTable> targets,
            io.tapstate.spi.capture.SourceOperationObserver observer) {
        Map<String, TargetIdentityPlan> plans = new LinkedHashMap<>();
        targets.forEach((stream,target)->{
            try {
                var plan=assess(connector,config,target,true);
                if(target.unwindIdentity()!=null)report(observer,target.name(),null);
                plans.put(stream,plan);
            }catch(RuntimeException | Error failure){if(target.unwindIdentity()!=null)report(observer,target.name(),failure);throw failure;}
        });
        return TargetIdentityResolver.reconcile(plans);
    }
    private static void report(io.tapstate.spi.capture.SourceOperationObserver observer,String table,Throwable failure) {
        try {observer.completed(table,io.tapstate.spi.capture.SourceOperationObserver.Capability.TARGET_READ,failure);}
        catch(RuntimeException unavailable){org.slf4j.LoggerFactory.getLogger(PdkTargetIdentityPlanner.class).warn("Target identity observation is degraded");}
    }

    private static TargetIdentityPlan assess(PdkConnector connector, SinkConfig config, TargetTable target, boolean allowPreparation) {
        if (target.unwindIdentity() == null) return unchanged(target);
        try {
            return connector.underLoader(() -> resolveTarget(connector, config, target, allowPreparation));
        } catch (TapstateException coded) {
            throw coded;
        } catch (Throwable failure) {
            throw failed(connector.connectorId(), target.name(), failure);
        }
    }

    private record TargetShape(List<String> primary, Set<String> generated,
            Set<String> columns, Set<String> nullable) { }

    private static TargetIdentityPlan resolveTarget(PdkConnector connector, SinkConfig config,
            TargetTable target, boolean allowPreparation) throws Throwable {
        boolean documentIdentity = hasFlexibleColumns(connector.connectorId());
        TapTable existing = existingTable(connector, target.name(), documentIdentity);
        TargetShape shape = targetShape(existing, documentIdentity);
        var evidence = indexEvidence(connector, target.name(), existing, documentIdentity, shape.primary());
        boolean exactRelational = PdkIdentityIndexes.supports(connector.connectorId());
        boolean mayPrepare = mayPrepareIndex(connector, config, existing, documentIdentity, allowPreparation);
        return TargetIdentityResolver.resolve(target, new TargetIdentityFacts(existing != null,
                documentIdentity, shape.primary(), shape.generated(), shape.columns(), evidence.keys(),
                shape.nullable(), documentIdentity, connector.functions().getWriteRecordFunction() != null
                        && (documentIdentity || exactRelational), mayPrepare, evidence.opaqueUniqueConstraints(),
                evidence.signedInt64Columns()));
    }

    /** A generated key omitted from the row stays independent for every appended record. */
    static void requireAppendable(PdkConnector connector, TargetTable target) {
        String name = target.name();
        try {
            boolean document = hasFlexibleColumns(connector.connectorId());
            var existing = existingTable(connector, name, document);
            var shape = targetShape(existing, document);
            // Any declared unique index can reject an append, even if it cannot prove an exact upsert identity.
            List<List<String>> constraints = new ArrayList<>();
            if (!shape.primary().isEmpty()) constraints.add(shape.primary());
            if (existing != null) {
                constraints.addAll(document ? PdkIdentityIndexes.mongo(connector, name).keys()
                        : genericUniqueKeys(connector, existing, true));
            }
            var supplied = target.fields().stream().map(field -> field.name()).collect(java.util.stream.Collectors.toSet());
            for (var key : constraints) {
                if (key.stream().anyMatch(field -> shape.generated().contains(field) && !supplied.contains(field))) continue;
                throw new TapstateException(ConnectorError.UNION_APPEND_CONFLICT,
                        Map.of("table", name, "fields", String.join(", ", key)), null);
            }
            connector.requireActive();
        } catch (TapstateException coded) {
            throw coded;
        } catch (Error fatal) {
            throw fatal;
        } catch (Throwable failure) {
            throw failed(connector.connectorId(), name, failure);
        }
    }

    private static TapTable existingTable(PdkConnector connector, String table, boolean documentIdentity)
            throws Throwable {
        if (documentIdentity) {
            var names = connector.functions().getGetTableNamesFunction();
            if (names == null) throw new IllegalStateException("target collection metadata is unavailable");
            List<String> tables = new ArrayList<>();
            connector.requireActive();
            names.tableNames(connector.context(), 1000, tables::addAll);
            // Flexible target columns do not require sampling user documents to infer a schema.
            return tables.contains(table) ? new TapTable(table) : null;
        }
        List<TapTable> discovered = new ArrayList<>();
        connector.requireActive();
        connector.connector().discoverSchema(connector.context(), List.of(table), 1, discovered::addAll);
        return discovered.stream().filter(candidate -> table.equals(candidate.getId())).findFirst().orElse(null);
    }

    private static TargetShape targetShape(TapTable existing, boolean documentIdentity) {
        List<String> primary = List.of();
        if (documentIdentity) primary = List.of("_id");
        else if (existing != null) primary = new ArrayList<>(existing.primaryKeys());
        Set<String> generated = new LinkedHashSet<>();
        Set<String> columns = new LinkedHashSet<>();
        Set<String> nullable = new LinkedHashSet<>();
        if (documentIdentity) generated.add("_id");
        if (existing != null && existing.getNameFieldMap() != null) {
            for (var entry : existing.getNameFieldMap().entrySet()) {
                String name = entry.getKey();
                var field = entry.getValue();
                columns.add(name);
                if (Boolean.TRUE.equals(field.getAutoInc())) generated.add(name);
                if (!Boolean.FALSE.equals(field.getNullable()) && !primary.contains(name)) nullable.add(name);
            }
        }
        return new TargetShape(primary, generated, columns, nullable);
    }

    private static PdkIdentityIndexes.Evidence indexEvidence(PdkConnector connector, String table,
            TapTable existing, boolean documentIdentity, List<String> primary) throws Throwable {
        List<List<String>> unique = new ArrayList<>();
        if (!primary.isEmpty()) unique.add(primary);
        if (existing == null) return new PdkIdentityIndexes.Evidence(unique, false, Set.of());
        if (documentIdentity) return PdkIdentityIndexes.mongo(connector, table);
        unique.addAll(genericUniqueKeys(connector, existing, false));
        if (PdkIdentityIndexes.supports(connector.connectorId())) {
            // Partial, expression and prefix indexes are not proof of full-key uniqueness.
            return PdkIdentityIndexes.read(connector, table);
        }
        return new PdkIdentityIndexes.Evidence(unique, true, Set.of());
    }

    private static List<List<String>> genericUniqueKeys(PdkConnector connector, TapTable table, boolean requireAnswer)
            throws Throwable {
        List<TapIndex> indexes = new ArrayList<>();
        if (connector.functions().getQueryIndexesFunction() != null) {
            var answered = new java.util.concurrent.atomic.AtomicBoolean();
            connector.requireActive();
            connector.functions().getQueryIndexesFunction().query(connector.context(), table, batch -> {
                answered.set(true);
                indexes.addAll(batch);
            });
            if (requireAnswer && !answered.get()) throw new IllegalStateException("target index query did not answer");
        } else if (table.getIndexList() != null) {
            indexes.addAll(table.getIndexList());
        } else {
            throw new IllegalStateException("target index metadata is unavailable");
        }
        List<List<String>> unique = new ArrayList<>();
        for (TapIndex index : indexes) {
            if (!Boolean.TRUE.equals(index.getUnique()) && !Boolean.TRUE.equals(index.getPrimary())) continue;
            if (index.getIndexFields() == null || index.getIndexFields().isEmpty()
                    || index.getIndexFields().stream().anyMatch(field -> field.getName() == null)) {
                throw new IllegalStateException("a target unique index cannot be represented by field names");
            }
            unique.add(index.getIndexFields().stream().map(io.tapdata.entity.schema.TapIndexField::getName).toList());
        }
        return unique;
    }

    private static boolean mayPrepareIndex(PdkConnector connector, SinkConfig config, TapTable existing,
            boolean documentIdentity, boolean allowPreparation) throws Throwable {
        boolean mayPrepare = existing == null;
        if (documentIdentity && existing != null) {
            boolean clearing = config.fullLoad() && config.onFullLoad() == OnFullLoad.CLEAR;
            if (clearing) {
                mayPrepare = true;
            } else if (connector.functions().getCountByPartitionFilterFunction() != null) {
                connector.requireActive();
                long count = connector.functions().getCountByPartitionFilterFunction()
                        .countByPartitionFilter(connector.context(), existing, TapAdvanceFilter.create());
                mayPrepare = count == 0;
            }
        }
        return mayPrepare && allowPreparation && connector.functions().getCreateIndexFunction() != null;
    }

    static void verifyPrepared(PdkConnector connector, SinkConfig config, Map<String, TargetTable> targets,
            Map<String, TargetIdentityPlan> expected) {verifyPrepared(connector,config,targets,expected,io.tapstate.spi.capture.SourceOperationObserver.NONE);}
    static void verifyPrepared(PdkConnector connector,SinkConfig config,Map<String,TargetTable> targets,
            Map<String,TargetIdentityPlan> expected,io.tapstate.spi.capture.SourceOperationObserver observer) {
        targets.forEach((stream, target) -> verifyPrepared(connector, config, target, expected.get(stream), observer));
    }

    static void verifyEagerTargets(PdkConnector connector, SinkConfig config, Map<String, TargetTable> targets,
            Map<String, TargetIdentityPlan> expected, io.tapstate.spi.capture.SourceOperationObserver observer) {
        targets.forEach((stream, target) -> {
            if (!target.hasDeferredDecimal()) verifyPrepared(connector, config, target, expected.get(stream), observer);
        });
    }

    static void verifyPrepared(PdkConnector connector, SinkConfig config, TargetTable target,
            TargetIdentityPlan expected, io.tapstate.spi.capture.SourceOperationObserver observer) {
        if (!expected.isAutomatic()) return;
        TargetIdentityPlan checked;
        try {
            checked = assess(connector, config, target, false);
            report(observer, target.name(), null);
        } catch (RuntimeException | Error failure) {
            report(observer, target.name(), failure);
            throw failure;
        }
        TargetIdentityProjection.requireUsable(checked);
        if (!checked.isAutomatic() || !checked.writeKey().equals(expected.writeKey())) {
            throw failed(config.connectorId(), target.name(),
                    new IllegalStateException("target identity changed during preparation"));
        }
    }

    static TargetIdentityPlan unchanged(TargetTable target) {
        return new TargetIdentityPlan(TargetIdentityPlan.NOT_REQUIRED, "compatible-key", target, null, null,
                target.writeKey());
    }

    static void requireSame(SinkConfig config, Map<String, TargetIdentityPlan> expected,
            Map<String, TargetIdentityPlan> actual) {
        if (expected != null && !expected.equals(actual)) {
            throw failed(config.connectorId(), "",
                    new IllegalStateException("target identity differs from the frozen preparation model"));
        }
    }

    private static TapstateException failed(String connector, String table, Throwable failure) {
        return new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                Map.of("connector", connector, "table", table,
                        "detail", failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage()), failure);
    }
}
