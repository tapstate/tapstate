package io.tapstate.e2e.mongowitness;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadFunction;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.bson.Document;

/** Captures only identities and times from the unchanged connector's CDC and confirmation callbacks. */
public final class LatencyWitness {
    private LatencyWitness() {}

    static StreamReadFunction source(Path file, StreamReadFunction delegate, boolean recordPositions) {
        return source(file, delegate, recordPositions, LatencyWitness::identity);
    }

    static StreamReadFunction joinDimensionSource(Path file, StreamReadFunction delegate) {
        return source(file, delegate, true, event -> {
            var row = switch (event) {
                case TapInsertRecordEvent insert -> insert.getAfter();
                case TapUpdateRecordEvent update -> update.getAfter();
                default -> null;
            };
            var score = row == null ? null : row.get("score");
            return identity(event) + "\t" + optionalNumber(score);
        });
    }

    static WriteRecordFunction joinDimensionTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            Map<String, Object> row = switch (event) {
                case TapInsertRecordEvent insert -> insert.getAfter();
                case TapUpdateRecordEvent update -> update.getAfter();
                case TapDeleteRecordEvent delete -> delete.getBefore();
                default -> null;
            };
            String dimension = row == null ? "-" : optionalNumber(row.get("dimension_id"));
            String score = row == null || event instanceof TapDeleteRecordEvent
                    ? "-" : optionalNumber(row.get("dimension_value"));
            return identity(event) + "\t" + dimension + "\t" + score;
        }, true);
    }

    private static String optionalNumber(Object value) {
        return value instanceof Number number ? Long.toString(number.longValue()) : "-";
    }

    static StreamReadFunction aggregateLiveSource(Path file, StreamReadFunction delegate) {
        return source(file, delegate, true, LatencyWitness::aggregateLiveEvent);
    }

    static StreamReadFunction nestLiveSource(Path file, StreamReadFunction delegate) {
        return source(file, delegate, true, LatencyWitness::nestLiveEvent);
    }

    private static StreamReadFunction source(Path file, StreamReadFunction delegate, boolean recordPositions,
            Function<TapRecordEvent, String> describe) {
        return (context, tables, offset, size, downstream) -> delegate.streamRead(context, tables, offset, size,
                new StreamReadConsumer() {
                    @Override
                    public void accept(List<TapEvent> events, Object latest) {
                        if (active(file)) {
                            var lines = new StringBuilder();
                            long readMillis = recordPositions ? System.currentTimeMillis() : 0;
                            for (var event : events) {
                                if (event instanceof TapRecordEvent record) {
                                    lines.append(describe.apply(record));
                                    if (recordPositions) {
                                        lines.append('\t').append(record.getTableId())
                                                .append('\t').append(record.getExactlyOnceId())
                                                .append('\t').append(readMillis);
                                    }
                                    lines.append('\n');
                                }
                            }
                            append(file, lines);
                        }
                        downstream.accept(events, latest);
                    }

                    @Override
                    public void streamReadStarted() {
                        downstream.streamReadStarted();
                    }

                    @Override
                    public void streamReadEnded() {
                        downstream.streamReadEnded();
                    }

                    @Override
                    public void asyncMethodAndNoRetry() {
                        downstream.asyncMethodAndNoRetry();
                    }

                    @Override
                    public int getState() {
                        return downstream.getState();
                    }

                    @Override
                    public boolean isAsyncMethodAndNoRetry() {
                        return downstream.isAsyncMethodAndNoRetry();
                    }
                });
    }

    static BatchReadFunction snapshotSource(Path file, BatchReadFunction delegate) {
        return snapshotSource(file, delegate, LatencyWitness::snapshotKey);
    }

    static BatchReadFunction aggregateSnapshotSource(Path file, BatchReadFunction delegate) {
        return snapshotSource(file, delegate, event -> {
            if (event instanceof TapInsertRecordEvent insert && insert.getAfter() != null
                    && insert.getAfter().get("_id") instanceof Number key
                    && insert.getAfter().get("value") instanceof Number value) {
                return key.longValue() + "/" + value.longValue();
            }
            return "invalid";
        });
    }

    private static BatchReadFunction snapshotSource(Path file, BatchReadFunction delegate,
            Function<TapRecordEvent, String> describe) {
        return (context, table, offset, size, downstream) -> delegate.batchRead(context, table, offset, size,
                (events, next) -> {
                    if (active(file)) {
                        long read = System.currentTimeMillis();
                        var lines = new StringBuilder();
                        for (var event : events) {
                            if (event instanceof TapRecordEvent record) {
                                lines.append(describe.apply(record)).append('\t').append(read).append('\n');
                            }
                        }
                        append(file, lines);
                    }
                    downstream.accept(events, next);
                });
    }

    public static WriteRecordFunction target(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, LatencyWitness::identity);
    }

    static WriteRecordFunction unwindMemberTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> identity(event, true));
    }

    static WriteRecordFunction snapshotTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, LatencyWitness::snapshotKey);
    }

    static WriteRecordFunction unwindSnapshotTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            if (event instanceof TapInsertRecordEvent insert && insert.getAfter() != null
                    && insert.getAfter().get("parent_identity") instanceof Number parent
                    && insert.getAfter().get("k") instanceof Number element) {
                return parent.longValue() + "/" + element.longValue();
            }
            return "invalid";
        });
    }

    static WriteRecordFunction aggregateSnapshotTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, LatencyWitness::aggregateVersion);
    }

    static WriteRecordFunction aggregateBacklogTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            if (event instanceof TapDeleteRecordEvent delete && delete.getBefore() != null
                    && delete.getBefore().get("_id") instanceof Number group) {
                return group.longValue() + "/-/-";
            }
            return aggregateVersion(event);
        }, true);
    }

    static WriteRecordFunction aggregateLiveTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            String version = event instanceof TapDeleteRecordEvent delete && delete.getBefore() != null
                    && delete.getBefore().get("_id") instanceof Number group
                    ? group.longValue() + "/0/0" : aggregateVersion(event);
            return version + "\t" + event.getReferenceTime();
        }, true);
    }

    private static String aggregateLiveEvent(TapRecordEvent event) {
        var before = switch (event) {
            case TapUpdateRecordEvent update -> update.getBefore();
            case TapDeleteRecordEvent delete -> delete.getBefore();
            default -> null;
        };
        var after = switch (event) {
            case TapInsertRecordEvent insert -> insert.getAfter();
            case TapUpdateRecordEvent update -> update.getAfter();
            default -> null;
        };
        return identity(event) + "\t" + aggregateValue(before) + "\t" + aggregateValue(after);
    }

    private static String aggregateValue(Map<String, Object> row) {
        return row != null && row.get("value") instanceof Number value ? Long.toString(value.longValue()) : "-";
    }

    private static String aggregateVersion(TapRecordEvent event) {
        var row = switch (event) {
            case TapInsertRecordEvent insert -> insert.getAfter();
            case TapUpdateRecordEvent update -> update.getAfter();
            default -> null;
        };
        if (row != null && row.get("_id") instanceof Number group && row.get("row_count") instanceof Number count
                && row.get("total_value") instanceof Number total) {
            return group.longValue() + "/" + count.longValue() + "/" + total.longValue();
        }
        return "invalid";
    }

    private static String nestLiveEvent(TapRecordEvent event) {
        var before = switch (event) {
            case TapUpdateRecordEvent update -> update.getBefore();
            case TapDeleteRecordEvent delete -> delete.getBefore();
            default -> null;
        };
        var after = switch (event) {
            case TapInsertRecordEvent insert -> insert.getAfter();
            case TapUpdateRecordEvent update -> update.getAfter();
            default -> null;
        };
        return identity(event) + "\t" + (before == null ? "-" : new Document(before).toJson())
                + "\t" + (after == null ? "-" : new Document(after).toJson());
    }

    static WriteRecordFunction nestBacklogTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            var row = switch (event) {
                case TapInsertRecordEvent insert -> insert.getAfter();
                case TapUpdateRecordEvent update -> update.getAfter();
                default -> null;
            };
            return row == null ? "invalid" : new Document(row).toJson();
        }, true);
    }

    static WriteRecordFunction relationalSnapshotTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            var row = switch (event) {
                case TapInsertRecordEvent insert -> insert.getAfter();
                case TapUpdateRecordEvent update -> update.getAfter();
                default -> null;
            };
            return row == null ? "invalid"
                    : RelationalSnapshotContents.id(row) + "\t" + RelationalSnapshotContents.fingerprint(row);
        }, true, true);
    }

    static WriteRecordFunction nestSnapshotTarget(Path file, WriteRecordFunction delegate) {
        return target(file, delegate, event -> {
            var row = switch (event) {
                case TapInsertRecordEvent insert -> insert.getAfter();
                case TapUpdateRecordEvent update -> update.getAfter();
                default -> null;
            };
            if (row == null || !(row.get("_id") instanceof Number root)) {
                return "invalid";
            }
            Object nested = row.get("children");
            if (nested == null) return root.longValue() + "/";
            if (!(nested instanceof List<?> children)) return "invalid";
            var members = new java.util.StringJoiner(",");
            for (Object child : children) {
                if (!(child instanceof Map<?, ?> values) || !(values.get("_id") instanceof Number key)) {
                    return "invalid";
                }
                members.add(Long.toString(key.longValue()));
            }
            return root.longValue() + "/" + members;
        }, true);
    }

    private static WriteRecordFunction target(Path file, WriteRecordFunction delegate,
            Function<TapRecordEvent, String> describe) {
        return target(file, delegate, describe, false);
    }

    private static WriteRecordFunction target(Path file, WriteRecordFunction delegate,
            Function<TapRecordEvent, String> describe, boolean requireCompleteTrace) {
        return target(file, delegate, describe, requireCompleteTrace, false);
    }

    private static WriteRecordFunction target(Path file, WriteRecordFunction delegate,
            Function<TapRecordEvent, String> describe, boolean requireCompleteTrace, boolean verifyClock) {
        return (context, events, table, consumer) -> {
            if (!active(file)) {
                delegate.writeRecord(context, events, table, consumer);
                return;
            }
            List<String> batch = events.stream().map(describe).toList();
            var confirmation = new Confirmation();
            delegate.writeRecord(context, events, table, result -> {
                confirmation.callbacks++;
                confirmation.confirmed = result.getInsertedCount() + result.getModifiedCount() + result.getRemovedCount();
                confirmation.error = result.getErrorMap() != null && !result.getErrorMap().isEmpty();
                if (verifyClock) confirmation.beforeNanos = System.nanoTime();
                confirmation.epochMillis = System.currentTimeMillis();
                if (verifyClock) confirmation.afterNanos = System.nanoTime();
                consumer.accept(result);
            });
            // A result that covers the entire successful call proves every member was acknowledged
            // at this callback. Split results have no reliable per-event membership.
            if (confirmation.callbacks == 1 && !confirmation.error && confirmation.confirmed == batch.size()) {
                var lines = new StringBuilder();
                for (String event : batch) {
                    lines.append(event).append('\t').append(confirmation.epochMillis);
                    if (verifyClock) {
                        lines.append('\t').append(confirmation.beforeNanos).append('\t').append(confirmation.afterNanos);
                    }
                    lines.append('\n');
                }
                append(file.resolveSibling(file.getFileName() + ".ack"), lines);
            } else if (requireCompleteTrace && !batch.isEmpty()) {
                append(file.resolveSibling(file.getFileName() + ".ack"), new StringBuilder("unverified batch\n"));
            }
        };
    }

    private static boolean active(Path file) {
        return Files.isRegularFile(file.resolveSibling(file.getFileName() + ".active"));
    }

    private static String identity(TapRecordEvent event) {
        return identity(event, false);
    }

    private static String identity(TapRecordEvent event, boolean expanded) {
        Map<String, Object> row;
        int operation;
        switch (event) {
            case TapInsertRecordEvent insert -> { operation = 0; row = insert.getAfter(); }
            case TapUpdateRecordEvent update -> { operation = 1; row = update.getAfter(); }
            case TapDeleteRecordEvent delete -> { operation = 2; row = delete.getBefore(); }
            default -> { return "invalid"; }
        }
        if (row == null || !(row.get(expanded ? "parent_identity" : "_id") instanceof Number key)
                || event.getReferenceTime() == null) {
            return "invalid";
        }
        String identity = operation + "\t" + key.longValue() + "\t" + event.getReferenceTime();
        if (expanded) {
            return row.get("k") instanceof Number element ? identity + "\t" + element.longValue() : "invalid";
        }
        return identity;
    }

    private static String snapshotKey(TapRecordEvent event) {
        if (event instanceof TapInsertRecordEvent insert && insert.getAfter() != null
                && insert.getAfter().get("_id") instanceof Number key) {
            return Long.toString(key.longValue());
        }
        return "invalid";
    }

    private static synchronized void append(Path file, StringBuilder lines) {
        if (lines.isEmpty()) return;
        try {
            Files.writeString(file, lines, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException failure) {
            // The missing ledger evidence disqualifies latency without changing the pipeline outcome.
        }
    }

    private static final class Confirmation {
        int callbacks;
        long confirmed;
        long epochMillis;
        long beforeNanos;
        long afterNanos;
        boolean error;
    }
}
