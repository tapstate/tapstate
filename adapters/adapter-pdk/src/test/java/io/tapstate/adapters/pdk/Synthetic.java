package io.tapstate.adapters.pdk;

import java.nio.file.Path;
import java.util.Map;

/**
 * Compiles full synthetic {@code TapConnector}s at test time (via {@link SyntheticJar}), so the PDK
 * bridge's drive and coded-error paths can be proven without any real connector jar or the PDK
 * runtime. Each connector implements the frozen contract directly and registers exactly the read /
 * write behaviour a test needs; the lifecycle and discovery methods are inert unless the test drives
 * them.
 */
public final class Synthetic {

    private Synthetic() {
    }

    /** The shared source scaffold: a connector whose ctor and registered functions the caller fills in. */
    private static String source(String simpleName, String ctorBody, String registerBody) {
        return source(simpleName, ctorBody, registerBody, "");
    }

    /**
     * The same, plus {@code members} spliced into the class body — for a connector that has to own a
     * type of its own. A driver's box is a class the driver ships, so a connector standing in for one
     * has to ship a class too; a JDK type would be one this side of the boundary already knows.
     */
    private static String source(
            String simpleName, String ctorBody, String registerBody, String members) {
        return source(simpleName, ctorBody, registerBody, members,
                "TapTable table = new TapTable(\"t1\");"
                        + "table.add(new TapField(\"id\", \"int\"));"
                        + "List<TapTable> tables = new ArrayList<>();"
                        + "tables.add(table);"
                        + "s.accept(tables);");
    }

    /** The shared source scaffold with a caller-supplied discovery body. */
    private static String source(
            String simpleName, String ctorBody, String registerBody, String members, String discoveryBody) {
        return source(simpleName, ctorBody, registerBody, members, discoveryBody, "");
    }

    /** The shared source scaffold with caller-supplied discovery and stop bodies. */
    private static String source(
            String simpleName, String ctorBody, String registerBody, String members,
            String discoveryBody, String stopBody) {
        return ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import io.tapdata.entity.event.TapEvent;"
                + "import io.tapdata.entity.event.dml.TapInsertRecordEvent;"
                + "import io.tapdata.entity.event.dml.TapUpdateRecordEvent;"
                + "import io.tapdata.entity.event.dml.TapDeleteRecordEvent;"
                + "import io.tapdata.entity.event.ddl.TapDDLUnknownEvent;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.function.Consumer;"
                + "public class " + simpleName + " implements TapConnector {"
                + "  public " + simpleName + "() {" + ctorBody + "}"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + registerBody
                + "  }"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {" + stopBody + "}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {"
                + discoveryBody
                + "  }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) {"
                + "    s.accept(new TestItem(\"ping\", TestItem.RESULT_SUCCESSFULLY));"
                + "    return ConnectionOptions.create();"
                + "  }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + members
                + "}";
    }

    /** A stream source whose schema discovery does not return until the host stops the connector. */
    static Path blockingDiscoverySource(Path dir) {
        String register = "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  throw new IllegalStateException(\"stream read must not start\");"
                + "});";
        String members = "private volatile boolean stopped;";
        String discovery = "while (!stopped) { java.util.concurrent.locks.LockSupport.parkNanos(1000000L); }";
        return SyntheticJar.compileToJar(dir, "synthetic.BlockingDiscoverySource",
                source("BlockingDiscoverySource", "", register, members, discovery, "stopped = true;"));
    }

    /** The real plugin stop waits on a host-owned gate, independently of its completed metadata worker. */
    static Path gatedStopSource(Path dir, String channel) {
        String register = "functions.supportBatchRead((context,table,offset,size,consumer) -> {});"
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  throw new AssertionError(\"stream read must not start after a host refusal\"); });";
        String discovery = "TapTable table = new TapTable(\"t1\");table.add(new TapField(\"id\", \"int\"));s.accept(List.of(table));";
        String stop = "((java.util.concurrent.CountDownLatch)System.getProperties().get(\"" + channel + ".entered\")).countDown();"
                + "boolean interrupted=false;for(;;)try{((java.util.concurrent.CountDownLatch)System.getProperties().get(\"" + channel + ".release\")).await();break;}"
                + "catch(InterruptedException ignored){interrupted=true;}"
                + "((java.util.concurrent.CountDownLatch)System.getProperties().get(\"" + channel + ".ended\")).countDown();"
                + "if(interrupted)Thread.currentThread().interrupt();";
        return SyntheticJar.compileToJar(dir, "synthetic.GatedStopSource", source("GatedStopSource", "", register, "", discovery, stop));
    }

    /** A transient failure belongs to the original plugin instance; a second stop on it succeeds. */
    static Path retryingStopSource(Path dir, String channel) {
        String register = "functions.supportStreamRead((context,tables,offset,size,consumer) -> {throw new AssertionError();});";
        String discovery = "TapTable table=new TapTable(\"t1\");table.add(new TapField(\"id\",\"int\"));s.accept(List.of(table));";
        String stop = "if(((java.util.concurrent.atomic.AtomicInteger)System.getProperties().get(\""+channel+"\")).incrementAndGet()==1)"
                + "throw new IllegalStateException(\"synthetic transient stop failure\");";
        return SyntheticJar.compileToJar(dir,"synthetic.RetryingStopSource",source("RetryingStopSource","",register,"",discovery,stop));
    }

    /** A stream source whose discovered table and column names are supplied by the caller. */
    static Path namedStreamSource(Path dir, String table, String column) {
        String register = "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  throw new IllegalStateException(\"stream read must not start\");"
                + "});";
        String discovery = "TapTable table = new TapTable(\"" + table + "\");"
                + "table.add(new TapField(\"" + column + "\", \"int\"));"
                + "List<TapTable> tables = new ArrayList<>();"
                + "tables.add(table);"
                + "s.accept(tables);";
        return SyntheticJar.compileToJar(dir, "synthetic.NamedStreamSource",
                source("NamedStreamSource", "", register, "", discovery));
    }

    /**
     * A source that states where it has read to, the way a real one does: it answers
     * {@code timestampToStreamOffset} with an offset object of its own class, and closes each stream
     * batch by naming one.
     *
     * <p>That class exists only inside the jar, so nothing on the host can name it. This is what makes it
     * a witness rather than a fixture: a position that round-trips through it has been through the
     * connector's own loader, which is the one thing a host-side round-trip of a host-visible class
     * cannot show.
     *
     * <p>Its stream read also reports the offset it was <em>started</em> from, as the {@code id} of the
     * row it emits — so a resume is observable from outside as "the connector was handed back the object
     * it issued", rather than only as "the call did not throw".
     */
    static Path positionedSource(Path dir) {
        return positionedSource(dir, 1, 2);
    }

    static Path positionedSource(Path dir, int snapshotRows, int cdcRows) {
        String source = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import io.tapdata.entity.event.TapEvent;"
                + "import io.tapdata.entity.event.dml.TapInsertRecordEvent;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.function.Consumer;"
                + "public class PositionedSource implements TapConnector {"
                + "  private boolean readStarted;"
                + "  public static class Offset implements java.io.Serializable {"
                + "    public String mark;"
                + "    public Offset() {}"
                + "    public Offset(String mark) { this.mark = mark; }"
                + "  }"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + "    functions.supportTimestampToStreamOffset((context, timestamp) -> {"
                + "      if (readStarted) throw new IllegalStateException(\"seam sampled after snapshot started\");"
                + "      TapTable discovered = context.getTableMap().get(\"t1\");"
                + "      if (!discovered.getNameFieldMap().containsKey(\"id\"))"
                + "        throw new IllegalStateException(\"seam needs discovered table metadata\");"
                + "      return new Offset(\"seam-1\");"
                + "    });"
                + "    functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "      readStarted = true;"
                + "      List<TapEvent> evs = new ArrayList<>();"
                + row("r1", 1)
                + "      evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r1));"
                + "      if (size != 1000) throw new AssertionError(size);"
                + "      while (evs.size() < " + snapshotRows + ") evs.add(evs.get(0));"
                + "      consumer.accept(evs, null);"
                + "    });"
                + "    functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "      consumer.streamReadStarted();"
                + "      String startedAt = (offset instanceof Offset) ? ((Offset) offset).mark : \"none\";"
                + "      List<TapEvent> batch = new ArrayList<>();"
                + "      Map<String,Object> a = new LinkedHashMap<>(); a.put(\"id\", startedAt);"
                + "      batch.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(a));"
                + "      Map<String,Object> b = new LinkedHashMap<>(); b.put(\"id\", \"second\");"
                + "      batch.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(2L).after(b));"
                + "      if (size != 1000) throw new AssertionError(size);"
                + "      while (batch.size() < " + cdcRows + ") batch.add(batch.get(1));"
                + "      consumer.accept(batch, new Offset(\"batch-9\"));"
                + "      consumer.streamReadEnded();"
                + "    });"
                + "  }"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {"
                + "    TapTable table = new TapTable(\"t1\");"
                + "    table.add(new TapField(\"id\", \"int\"));"
                + "    List<TapTable> tables = new ArrayList<>();"
                + "    tables.add(table);"
                + "    s.accept(tables);"
                + "  }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) {"
                + "    s.accept(new TestItem(\"ping\", TestItem.RESULT_SUCCESSFULLY));"
                + "    return ConnectionOptions.create();"
                + "  }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.PositionedSource", source);
    }

    /**
     * A source that reports back which instant it was asked to resolve, rather than only which offset it
     * ended up handing out.
     *
     * <p>Its {@code timestampToStreamOffset} encodes its argument into the offset it returns, and its
     * stream read emits that offset's mark as the {@code id} of its first row. So the instant a caller
     * asked to start at is observable from outside the connector, which is the only way to tell a start
     * that was carried through from one that was dropped on the way: a dropped instant still produces a
     * running stream reading from the present, and every assertion about rows arriving is green either
     * way.
     */
    static Path timestampEchoingSource(Path dir) {
        String source = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import io.tapdata.entity.event.TapEvent;"
                + "import io.tapdata.entity.event.dml.TapInsertRecordEvent;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.function.Consumer;"
                + "public class TimestampEchoingSource implements TapConnector {"
                + "  public static class Offset implements java.io.Serializable {"
                + "    public String mark;"
                + "    public Offset() {}"
                + "    public Offset(String mark) { this.mark = mark; }"
                + "  }"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + "    functions.supportTimestampToStreamOffset((context, timestamp) ->"
                + "        new Offset(timestamp == null ? \"present\" : (\"at:\" + timestamp)));"
                + "    functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "      consumer.streamReadStarted();"
                + "      String startedAt = (offset instanceof Offset) ? ((Offset) offset).mark : \"none\";"
                + "      List<TapEvent> batch = new ArrayList<>();"
                + "      Map<String,Object> a = new LinkedHashMap<>(); a.put(\"id\", startedAt);"
                + "      long eventTime = startedAt.startsWith(\"at:\") ? Long.parseLong(startedAt.substring(3)) : 1L;"
                + "      batch.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(eventTime).after(a));"
                + "      consumer.accept(batch, new Offset(\"batch-9\"));"
                + "      consumer.streamReadEnded();"
                + "    });"
                + "  }"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {"
                + "    TapTable table = new TapTable(\"t1\");"
                + "    table.add(new TapField(\"id\", \"int\"));"
                + "    List<TapTable> tables = new ArrayList<>();"
                + "    tables.add(table);"
                + "    s.accept(tables);"
                + "  }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) {"
                + "    s.accept(new TestItem(\"ping\", TestItem.RESULT_SUCCESSFULLY));"
                + "    return ConnectionOptions.create();"
                + "  }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.TimestampEchoingSource", source);
    }

    static Path cdcCapabilityParitySource(Path dir, String channel) {
        return SyntheticJar.compileToJar(dir, "synthetic.CapabilityParitySource", """
                package synthetic;
                import io.tapdata.pdk.apis.TapConnector;
                import io.tapdata.pdk.apis.context.TapConnectionContext;
                import io.tapdata.pdk.apis.entity.ConnectionOptions;
                import io.tapdata.pdk.apis.entity.TestItem;
                import io.tapdata.pdk.apis.entity.cdc.*;
                import io.tapdata.pdk.apis.functions.ConnectorFunctions;
                import io.tapdata.entity.codec.TapCodecsRegistry;
                import io.tapdata.entity.schema.TapTable;
                import io.tapdata.entity.schema.TapField;
                import io.tapdata.entity.event.TapEvent;
                import io.tapdata.entity.event.dml.TapInsertRecordEvent;
                import io.tapdata.entity.utils.DataMap;
                import java.util.List;
                import java.util.Map;
                import java.util.function.Consumer;

                public class CapabilityParitySource implements TapConnector {
                    private boolean initialized;
                    public static class Offset implements java.io.Serializable {
                        public String mark;
                        public Offset() {}
                        public Offset(String mark) { this.mark = mark; }
                    }

                    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
                        functions.supportTimestampToStreamOffset((context, timestamp) -> {
                            if (!initialized) throw new AssertionError("the real reader must initialize");
                            System.setProperty("%1$s.resolved", "once");
                            return new Offset(timestamp == null ? "present" : "at:" + timestamp);
                        });
                        functions.supportCdcEventCapabilities((context, request) -> {
                            if (initialized) throw new AssertionError("the probe shares a live reader");
                            var start = request.getStartPosition();
                            var offset = (Offset) start.getReaderOffset();
                            if (offset == null || context.getTableMap().get("t1") == null
                                    || !"effective".equals(context.getConnectionConfig().get("readerValue"))
                                    || !"effective".equals(context.getNodeConfig().get("readerValue"))
                                    || !(context.getConnectionConfig().get("smallLong") instanceof Long)
                                    || !(context.getNodeConfig().get("decimal") instanceof java.math.BigDecimal)
                                    || !Boolean.FALSE.equals(context.getTableNodeConfig().get("t1").get("enabled"))) {
                                throw new AssertionError("the probe lacks effective reader configuration");
                            }
                            System.setProperty("%1$s.probe", start.getKind() + ":" + start.getTimestampEpochMillis()
                                    + ":" + offset.mark + ":" + request.getReadOptions().get("cutoffEpochMillis")
                                    + ":" + request.getReadOptions().get("batchSize") + ":" + request.getTableIds());
                            offset.mark = "probe-mutated-copy";
                            var full = new CdcEventCapability(CdcEventEmission.SUPPORTED, CdcBeforeImage.FULL);
                            return new CdcEventCapabilitiesResult(1, Map.of("UPDATE", full, "DELETE", full), Map.of());
                        });
                        functions.supportStreamRead((context, tables, offset, size, consumer) -> {
                            var actual = (Offset) offset;
                            System.setProperty("%1$s.read", actual.mark + ":" + size + ":" + tables);
                            consumer.streamReadStarted();
                            List<TapEvent> events = List.of(TapInsertRecordEvent.create().table("t1")
                                    .referenceTime(1000L).after(Map.of("id", actual.mark)));
                            consumer.accept(events, new Offset("after-batch"));
                            consumer.streamReadEnded();
                        });
                    }
                    public void init(TapConnectionContext context) {
                        initialized = true;
                        context.getConnectionConfig().put("readerValue", "effective");
                        context.getConnectionConfig().put("smallLong", Long.valueOf(1));
                        context.getNodeConfig().put("readerValue", "effective");
                        context.getNodeConfig().put("decimal", new java.math.BigDecimal("1.00"));
                        context.setTableNodeConfig(Map.of("t1", DataMap.create(Map.of("enabled", false))));
                    }
                    public void stop(TapConnectionContext context) {}
                    public void discoverSchema(TapConnectionContext context, List<String> tables, int size,
                            Consumer<List<TapTable>> consumer) {
                        consumer.accept(tables.stream().map(name -> new TapTable(name).add(new TapField("id", "string"))).toList());
                    }
                    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) {
                        throw new AssertionError("the probe must not test the connection");
                    }
                    public int tableCount(TapConnectionContext context) { return 2; }
                }
                """.formatted(channel));
    }

    public static Path cdcCapabilityProbeSource(Path dir, String channel) {
        return SyntheticJar.compileToJar(dir, "synthetic.CapabilityProbe", """
                package synthetic;
                import io.tapdata.pdk.apis.TapConnector;
                import io.tapdata.pdk.apis.context.TapConnectionContext;
                import io.tapdata.pdk.apis.entity.ConnectionOptions;
                import io.tapdata.pdk.apis.entity.TestItem;
                import io.tapdata.pdk.apis.entity.cdc.*;
                import io.tapdata.pdk.apis.functions.ConnectorFunctions;
                import io.tapdata.entity.codec.TapCodecsRegistry;
                import io.tapdata.entity.schema.TapTable;
                import java.util.HashMap;
                import java.util.List;
                import java.util.Map;
                import java.util.function.Consumer;

                public class CapabilityProbe implements TapConnector {
                    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
                        functions.supportTimestampToStreamOffset((context, timestamp) -> { throw noEffects(); });
                        functions.supportStreamRead((context, tables, offset, size, consumer) -> { throw noEffects(); });
                        functions.supportCdcEventCapabilities((context, request) -> {
                            if (!CdcEventCapabilitiesRequest.STREAM_READ.equals(request.getReadVariant())) {
                                throw new AssertionError("Unexpected reader variant");
                            }
                            var start = request.getStartPosition();
                            var options = request.getReadOptions();
                            System.setProperty("%s", start.getKind() + ":" + start.getTimestampEpochMillis()
                                    + ":" + start.getReaderOffset() + ":" + options.get("cutoffEpochMillis")
                                    + ":" + options.get("batchSize") + ":" + request.getTableIds());
                            if (request.getTableIds().contains("with-write")) context.getStateMap().put("test", 1);
                            var full = new CdcEventCapability(CdcEventEmission.SUPPORTED, CdcBeforeImage.FULL);
                            var malformed = new CdcEventCapability(CdcEventEmission.UNSUPPORTED, CdcBeforeImage.FULL);
                            var overrides = new HashMap<String, Map<String, CdcEventCapability>>();
                            overrides.put("t2", Map.of("UPDATE", malformed, "DELETE", full));
                            overrides.put("t3", null);
                            int version = request.getTableIds().contains("future-schema") ? 2 : 1;
                            return new CdcEventCapabilitiesResult(version,
                                    Map.of("UPDATE", full, "DELETE", full, "FUTURE_EVENT", full), overrides);
                        });
                    }

                    private static AssertionError noEffects() {
                        return new AssertionError("A capability probe started a source operation");
                    }

                    public void init(TapConnectionContext context) { throw noEffects(); }
                    public void stop(TapConnectionContext context) { throw noEffects(); }
                    public void discoverSchema(TapConnectionContext context, List<String> tables,
                            int size, Consumer<List<TapTable>> consumer) { throw noEffects(); }
                    public ConnectionOptions connectionTest(TapConnectionContext context,
                            Consumer<TestItem> consumer) { throw noEffects(); }
                    public int tableCount(TapConnectionContext context) { throw noEffects(); }
                }
                """.formatted(channel));
    }

    /**
     * A source with no {@code timestampToStreamOffset} at all, but a working stream read: the shape a
     * connector has when it can follow changes yet cannot say which position an instant corresponds to.
     * Asking such a source to start at an instant has no answer, and the only alternatives to refusing
     * are to start at the present or at the beginning — both of which run, report healthy, and read a
     * different span than the caller asked for.
     */
    static Path offsetlessStreamSource(Path dir) {
        String source = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import io.tapdata.entity.event.TapEvent;"
                + "import io.tapdata.entity.event.dml.TapInsertRecordEvent;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.function.Consumer;"
                + "public class OffsetlessStream implements TapConnector {"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + "    functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "      consumer.streamReadStarted();"
                + "      List<TapEvent> batch = new ArrayList<>();"
                + "      Map<String,Object> a = new LinkedHashMap<>(); a.put(\"id\", \"only\");"
                + "      batch.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(a));"
                + "      consumer.accept(batch, null);"
                + "      consumer.streamReadEnded();"
                + "    });"
                + "  }"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {"
                + "    TapTable table = new TapTable(\"t1\");"
                + "    table.add(new TapField(\"id\", \"int\"));"
                + "    List<TapTable> tables = new ArrayList<>();"
                + "    tables.add(table);"
                + "    s.accept(tables);"
                + "  }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) {"
                + "    s.accept(new TestItem(\"ping\", TestItem.RESULT_SUCCESSFULLY));"
                + "    return ConnectionOptions.create();"
                + "  }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.OffsetlessStream", source);
    }

    /** A row map {@code {id: value}} as a Java expression string. */
    private static String row(String var, int id) {
        return "Map<String,Object> " + var + " = new LinkedHashMap<>(); " + var + ".put(\"id\", " + id + ");";
    }

    /**
     * Streams an insert, then a schema change, then another insert. A source really does interleave the
     * two, and the schema change is the one a view of rows has nowhere to put — so a follow driven by
     * this connector is what tells "left out" apart from "passed along as nothing".
     */
    static Path ddlEmittingSource(Path dir) {
        String register = ""
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + row("first", 1)
                + "  List<TapEvent> one = new ArrayList<>();"
                + "  one.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(first));"
                + "  consumer.accept(one, null);"
                + "  List<TapEvent> ddl = new ArrayList<>();"
                + "  TapDDLUnknownEvent schemaChange = new TapDDLUnknownEvent();"
                + "  schemaChange.setTableId(\"t1\"); schemaChange.setReferenceTime(2L);"
                + "  ddl.add(schemaChange);"
                + "  consumer.accept(ddl, null);"
                + row("second", 2)
                + "  List<TapEvent> two = new ArrayList<>();"
                + "  two.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(3L).after(second));"
                + "  consumer.accept(two, null);"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.DdlEmittingSource",
                source("DdlEmittingSource", "", register));
    }

    static Path mongoUpdateSource(Path dir) {
        String register = """
                functions.supportStreamRead((context, tables, offset, size, consumer) -> {
                    consumer.streamReadStarted();
                    var change = TapUpdateRecordEvent.create().table("items").referenceTime(1L)
                            .after(Map.of("_id", 1L, "sku", "changed", "untouched", "later"));
                    change.setInfo(Map.of("updatedFields", List.of("sku")));
                    change.setIsReplaceEvent(false);
                    change.removedFields(List.of("obsolete"));
                    consumer.accept(List.of(change), null);
                    consumer.streamReadEnded();
                });
                """;
        return SyntheticJar.compileToJar(dir, PdkBsonDecimal.MONGODB,
                source("MongodbConnector", "", register).replace("package synthetic;", "package io.tapdata.mongodb;"));
    }

    /** Batch-reads two snapshot rows and streams an insert / update / delete; a full source connector. */
    static Path retryingSnapshotSource(Path dir, String counter, boolean withOffset) {
        String offset = withOffset ? "1L" : "null";
        String firstRow = "evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(100L).after(r1));";
        String register = "functions.supportErrorHandleFunction((context, method, failure) -> {"
                + "  if (method != io.tapdata.pdk.apis.functions.PDKMethod.SOURCE_BATCH_READ) throw new AssertionError(method);"
                + "  return io.tapdata.pdk.apis.functions.connection.RetryOptions.create().needRetry(false).beforeRetryMethod(() -> "
                + "{ ((java.util.concurrent.atomic.AtomicInteger) System.getProperties().get(\"" + counter + ".prepare\")).incrementAndGet();"
                + "  if (System.getProperties().containsKey(\"" + counter + ".prepareFailure\")) throw new java.io.UncheckedIOException(new java.io.IOException(\"re-open temporarily failed\"));"
                + "});"
                + "});"
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  int call = ((java.util.concurrent.atomic.AtomicInteger) System.getProperties().get(\"" + counter + "\")).incrementAndGet();"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + row("r1", 1)
                + row("r2", 2)
                + "  if (call % 2 == 1) {" + firstRow
                + "    consumer.accept(evs, " + offset + "); throw new java.io.IOException(\"transient snapshot fault\");"
                + "  }"
                + "  if (!java.util.Objects.equals(" + offset + ", offset)) throw new IllegalStateException(\"wrong retry offset\");"
                + (withOffset ? "" : firstRow)
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(100L).after(r2));"
                + "  consumer.accept(evs, " + (withOffset ? "2L" : "null") + ");"
                + "});"
                + "functions.supportTimestampToStreamOffset((context, time) -> 0L);";
        return SyntheticJar.compileToJar(dir, "synthetic.RetryingSnapshotSource", source("RetryingSnapshotSource", "", register));
    }

    static Path resumeVerificationSource(Path dir, String channel) {
        String register = """
                functions.supportExecuteCommandFunction((c, command, consumer) -> {
                    var query = (java.util.function.Function<String, List<Map<Object, Object>>>)
                            System.getProperties().get("%s");
                    var result = query.apply((String) command.getParams().get("sql"));
                    consumer.accept(new io.tapdata.pdk.apis.entity.ExecuteResult<>().result(result));
                });
                functions.supportStreamRead((c, tables, offset, count, consumer) -> {
                    consumer.accept(List.of(TapInsertRecordEvent.create().table("t1").referenceTime(1L)
                            .after(Map.of("id", 1))), offset);
                });
                """.formatted(channel);
        return SyntheticJar.compileToJar(dir, "synthetic.ResumeVerificationSource",
                source("ResumeVerificationSource", "", register));
    }

    static Path asyncFailingStreamSource(Path dir, String channel, boolean interruptDuringDelivery) {
        String register = "functions.supportTimestampToStreamOffset((context, time) -> 0L);"
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + row("a", 1)
                + "  var events = List.<TapEvent>of(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(a));"
                + "  Thread.ofVirtual().start(() -> { try { consumer.accept(events, 1L); } finally {"
                + "    ((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".delivered\")).countDown(); } });"
                + "  if (!((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".entered\")).await(5, java.util.concurrent.TimeUnit.SECONDS))"
                + "    throw new AssertionError(\"delivery was not admitted\");"
                + (interruptDuringDelivery ? "" : "  if (!((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel
                        + ".delivered\")).await(5, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError(\"delivery did not finish\");")
                + "  throw new java.io.IOException(\"new source interruption\");"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.AsyncFailingStreamSource",
                source("AsyncFailingStreamSource", "", register));
    }

    static Path recoverySignalStreamSource(Path dir, String channel) {
        String register = "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  String mode = (String) System.getProperties().get(\"" + channel + ".mode\");"
                + "  ((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".entered\")).countDown();"
                + "  if (mode.equals(\"started\") || mode.equals(\"started-heartbeat\")) {"
                + "    consumer.streamReadStarted();"
                + "    ((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".started\")).countDown();"
                + "  }"
                + "  if (mode.equals(\"started-heartbeat\")) {"
                + "    consumer.accept(List.of(new io.tapdata.entity.event.control.HeartbeatEvent().init()), null);"
                + "    ((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".heartbeat\")).countDown();"
                + "  }"
                + "  if (mode.equals(\"return\")) {"
                + "    ((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".ended\")).countDown(); return; }"
                + "  String command = ((java.util.concurrent.BlockingQueue<String>) System.getProperties().get(\"" + channel + ".commands\")).take();"
                + "  if (command.equals(\"fail\")) throw new java.io.IOException(\"controlled source interruption\");"
                + "  if (command.equals(\"return\")) { consumer.streamReadEnded();"
                + "    ((java.util.concurrent.CountDownLatch) System.getProperties().get(\"" + channel + ".ended\")).countDown(); }"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.RecoverySignalStreamSource",
                source("RecoverySignalStreamSource", "", register));
    }

    static Path emittingSource(Path dir) {
        return emittingSource(dir, null);
    }

    static Path emittingSource(Path dir, String streamEntryProperty) {
        String register = ""
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + row("r1", 1)
                + row("r2", 2)
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(100L).after(r1));"
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(100L).after(r2));"
                + "  consumer.accept(evs, null);"
                + "});"
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + (streamEntryProperty == null ? "" : "System.setProperty(\"" + streamEntryProperty + "\", \"entered\");")
                + "  consumer.streamReadStarted();"
                + row("a", 1)
                + "  List<TapEvent> ins = new ArrayList<>();"
                + "  ins.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(a));"
                + "  consumer.accept(ins, null);"
                + row("before", 1)
                + "  Map<String,Object> after = new LinkedHashMap<>(); after.put(\"id\", 1); after.put(\"v\", 2);"
                + "  List<TapEvent> upd = new ArrayList<>();"
                + "  upd.add(TapUpdateRecordEvent.create().table(\"t1\").referenceTime(2L).before(before).after(after));"
                + "  consumer.accept(upd, null);"
                + "  List<TapEvent> del = new ArrayList<>();"
                + "  del.add(TapDeleteRecordEvent.create().table(\"t1\").referenceTime(3L).before(before));"
                + "  consumer.accept(del, null);"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.EmittingSource", source("EmittingSource", "", register));
    }

    /**
     * Reads its own state map, writes to it, and reports on every row it emits what it read there.
     *
     * <p>A connector's notes to itself are invisible from outside it - nothing above the connector can
     * look into the map it was handed. So the connector is made to say what it found: each row carries a
     * {@code seen} column holding the value the map answered before this drive overwrote it, or the
     * string {@code null} when the map was empty. A drive that finds what an earlier drive wrote reads
     * {@code written}; one handed a fresh map reads {@code null}, and the two are not confusable.
     *
     * <p>Both read functions do the same thing, so the same connector answers two different questions:
     * a snapshot followed by a stream asks whether the two phases of one run share a map, and a snapshot
     * followed by another snapshot asks whether one run's map is still there for the next.
     */
    static Path stateRecordingSource(Path dir) {
        String recallAndRecord = ""
                + "Object seen = context.getStateMap().get(\"mark\");"
                + "context.getStateMap().put(\"mark\", \"written\");"
                + "Map<String,Object> r = new LinkedHashMap<>();"
                + "r.put(\"id\", 1); r.put(\"seen\", String.valueOf(seen));"
                + "List<TapEvent> evs = new ArrayList<>();";
        String register = ""
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + recallAndRecord
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(100L).after(r));"
                + "  consumer.accept(evs, null);"
                + "});"
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + recallAndRecord
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  consumer.accept(evs, null);"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.StateRecordingSource",
                source("StateRecordingSource", "", register));
    }

    /**
     * A source whose batchRead emits one row per column of the table it is handed, so a read through a
     * bare, fieldless table yields nothing. The scaffold's discovery reports one-column {@code t1}, so a
     * drive that passes the discovered table reads one row and a drive that passes a bare name reads zero.
     */
    static Path tableAwareSource(Path dir) {
        String register = ""
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  int n = (table.getNameFieldMap() == null) ? 0 : table.getNameFieldMap().size();"
                + "  for (int i = 0; i < n; i++) {"
                + "    Map<String,Object> r = new LinkedHashMap<>(); r.put(\"id\", i);"
                + "    evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  }"
                + "  consumer.accept(evs, null);"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.TableAware", source("TableAware", "", register));
    }

    /**
     * A source whose batchRead reads each field's PDK type and refuses to read when one is unset, the
     * way a connector that decodes by type does. Discovery supplies the database's own type name and
     * leaves the PDK type null; only the connector's own mapping can fill it in. So a descriptor that
     * never went through that step reaches the connector with every type missing, and a connector that
     * needs one throws from inside itself.
     */
    static Path typeAwareSource(Path dir) {
        String register = ""
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  for (TapField f : table.getNameFieldMap().values()) {"
                + "    if (f.getTapType() == null) {"
                + "      throw new IllegalStateException(\"field \" + f.getName() + \" has no PDK type\");"
                + "    }"
                + "  }"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  Map<String,Object> r = new LinkedHashMap<>(); r.put(\"id\", 1);"
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  consumer.accept(evs, null);"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.TypeAware", source("TypeAware", "", register));
    }

    /**
     * A source whose streamRead reads what it was asked to watch by walking the context's table map
     * rather than asking for one name at a time, emitting one row per entry carrying that entry's name
     * and column count. A connector expands a partitioned table into its children this way, at the start
     * of the stream and before any change is decoded. A table map that answers only lookup cannot be
     * walked at all, so a drive through one fails outright rather than yielding fewer rows.
     */
    static Path tableMapIteratingStreamSource(Path dir) {
        String register = ""
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + "  io.tapdata.entity.utils.cache.Iterator<io.tapdata.entity.utils.cache.Entry<TapTable>>"
                + "      entries = context.getTableMap().iterator();"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  while (entries.hasNext()) {"
                + "    io.tapdata.entity.utils.cache.Entry<TapTable> entry = entries.next();"
                + "    Map<String,Object> r = new LinkedHashMap<>();"
                + "    r.put(\"name\", entry.getKey());"
                + "    r.put(\"columns\", entry.getValue().getNameFieldMap().size());"
                + "    evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  }"
                + "  consumer.accept(evs, null);"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.TableMapIteratingStream",
                source("TableMapIteratingStream", "", register));
    }

    /** A connector whose constructor throws — instantiation fails, a load failure. */
    static Path ctorThrowsSource(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.CtorThrows",
                source("CtorThrows", "throw new RuntimeException(\"ctor boom\");", ""));
    }

    /**
     * A source whose batch read hands over {@code rows} rows of table {@code t1}, a batch of the size it is
     * asked for at a time, and stops when the host stops it. Each batch is added to the count held under
     * {@code counter} in the system properties once its hand-over returns: the connector runs in a loader of
     * its own, and the system properties are one thing both sides of that boundary reach, so it is how a case
     * sees how far the read has got.
     */
    static Path largeSource(Path dir, int rows, String counter) {
        String register = ""
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  java.util.concurrent.atomic.AtomicLong handed ="
                + "      (java.util.concurrent.atomic.AtomicLong) System.getProperties().get(\"" + counter + "\");"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  for (int i = 1; i <= " + rows + " && !stopped; i++) {"
                + "    Map<String,Object> row = new LinkedHashMap<>(); row.put(\"id\", i);"
                + "    evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(row));"
                + "    if (evs.size() == size) {"
                + "      consumer.accept(evs, null); handed.addAndGet(evs.size()); evs = new ArrayList<>();"
                + "    }"
                + "  }"
                + "  if (!evs.isEmpty() && !stopped) { consumer.accept(evs, null); handed.addAndGet(evs.size()); }"
                + "});";
        String discovery = "TapTable table = new TapTable(\"t1\");"
                + "table.add(new TapField(\"id\", \"int\"));"
                + "List<TapTable> tables = new ArrayList<>();"
                + "tables.add(table);"
                + "s.accept(tables);";
        return SyntheticJar.compileToJar(dir, "synthetic.LargeSource", source(
                "LargeSource", "", register, "  private volatile boolean stopped;", discovery, "stopped = true;"));
    }

    /** A connector whose batchRead throws — a connector-side read failure. */
    static Path throwingReadSource(Path dir) {
        String register = "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  throw new RuntimeException(\"read boom\");"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingRead", source("ThrowingRead", "", register));
    }

    /** A source whose streamRead starts then throws — a cdc tail that dies mid-stream. */
    static Path throwingStreamSource(Path dir) {
        String register = "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + "  throw new RuntimeException(\"stream boom\");"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingStream", source("ThrowingStream", "", register));
    }

    /**
     * Streams one insert from a reader that wraps whatever its hand-over throws in an exception of its own,
     * the way a binlog reader reports why it stopped.
     */
    static Path wrappingStreamSource(Path dir) {
        String register = "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + row("a", 1)
                + "  List<TapEvent> ins = new ArrayList<>();"
                + "  ins.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(a));"
                + "  try { consumer.accept(ins, null); }"
                + "  catch (Throwable t) { throw new RuntimeException(\"the reader stopped\", t); }"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.WrappingStream", source("WrappingStream", "", register));
    }

    /**
     * A source that reads on a thread of its own and delivers from it, the way a polling connector does, but
     * only when it is told to; its flush function records every call it gets.
     *
     * <p>It takes its orders from, and reports through, the channel kept in the system properties under
     * {@code channel}: the connector runs in a loader of its own, and those are one thing both sides of that
     * boundary reach. An order of {@code rows} delivers one change closed by a fresh offset of the connector's
     * own class; any other order delivers a heartbeat alone, naming no offset. It reports each offset it names
     * under {@code named}, the thread of each delivery under {@code deliveredOn} as it begins and again under
     * {@code handedOver} once its hand-over returns, and, for every flush call,
     * the object it was handed, that object's loader, the connector's own loader and the calling thread under
     * {@code flushes}.
     *
     * <p>Stopped, it makes one last heartbeat-only delivery on its way out, as a source may while it winds
     * down, so a case can see what a delivery made after close does.
     */
    static Path acknowledgingSource(Path dir, String channel) {
        return pollingSource(dir, "AcknowledgingSource", channel, flushFunction(""));
    }

    /** The same source, whose flush function records the call and then throws. */
    static Path refusingAcknowledgementSource(Path dir, String channel) {
        return pollingSource(dir, "RefusingAcknowledgementSource", channel,
                flushFunction("throw new IllegalStateException(\"flush boom\");"));
    }

    /** The same source with no flush function at all. */
    static Path unacknowledgingSource(Path dir, String channel) {
        return pollingSource(dir, "UnacknowledgingSource", channel, "");
    }

    /** Opt-in finite acknowledgement fixture; existing factories retain their close-time delivery. */
    static Path naturallyCompletingAcknowledgingSource(Path dir, String channel) {
        return naturallyCompletingPollingSource(dir, "AcknowledgingSource", channel, flushFunction(""));
    }

    /** The finite fixture whose acknowledgement function still throws after recording the call. */
    static Path naturallyCompletingRefusingAcknowledgementSource(Path dir, String channel) {
        return naturallyCompletingPollingSource(dir, "RefusingAcknowledgementSource", channel,
                flushFunction("throw new IllegalStateException(\"flush boom\");"));
    }

    /** The finite fixture with the original absence of an acknowledgement function. */
    static Path naturallyCompletingUnacknowledgingSource(Path dir, String channel) {
        return naturallyCompletingPollingSource(dir, "UnacknowledgingSource", channel, "");
    }

    /**
     * A source that, as the postgres connector does, creates a slot the first time a drive reads it and keeps
     * the slot's name in its notes under {@code tapdata_pg_slot}; each read answers one row naming the slot it
     * read through. Its release function reports the slot its notes name under {@code released} in the
     * {@code channel} map. With {@code unreachable} in the map it then throws, as a source that cannot be
     * reached does; with {@code hang} it waits until interrupted, and reports that under {@code interrupted} --
     * having first, with {@code writeAfterInterrupt}, tried to write a note, reporting under {@code lateWrite}
     * whether the write was taken.
     */
    static Path originMutatingConnector(Path dir, String channel) {
        return SyntheticJar.compileToJar(dir, "synthetic.OriginMutating",
                source("OriginMutating", "((Runnable) System.getProperties().get(\"" + channel + "\")).run();", ""));
    }

    static Path slotKeepingSource(Path dir, String channel) {
        String register = ""
                + "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  Object slot = context.getStateMap().get(\"tapdata_pg_slot\");"
                + "  if (slot == null) {"
                + "    slot = \"slot-\" + java.util.UUID.randomUUID();"
                + "    context.getStateMap().put(\"tapdata_pg_slot\", slot);"
                + "  }"
                + "  Map<String,Object> r = new LinkedHashMap<>();"
                + "  r.put(\"id\", 1); r.put(\"slot\", String.valueOf(slot));"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(100L).after(r));"
                + "  consumer.accept(evs, null);"
                + "});"
                + "functions.supportReleaseExternalFunction(context -> {"
                + "  channel().put(\"releaseSettings\", new LinkedHashMap<>(context.getConnectionConfig()));"
                + "  @SuppressWarnings(\"unchecked\") List<Object> released = (List<Object>) channel().get(\"released\");"
                + "  released.add(String.valueOf(context.getStateMap().get(\"tapdata_pg_slot\")));"
                + "  if (channel().containsKey(\"changeSlotOnRelease\")) channel().put(\"currentSlot\", \"changed-slot\");"
                + "  if (channel().containsKey(\"hang\")) {"
                + "    try {"
                + "      Thread.sleep(Long.MAX_VALUE);"
                + "    } catch (InterruptedException e) {"
                + "      channel().put(\"interrupted\", true);"
                + "      if (channel().containsKey(\"writeAfterInterrupt\")) {"
                + "        try {"
                + "          context.getStateMap().put(\"late\", \"written after the release was given up on\");"
                + "          channel().put(\"lateWrite\", \"written\");"
                + "        } catch (RuntimeException refused) {"
                + "          channel().put(\"lateWrite\", \"refused\");"
                + "        }"
                + "      }"
                + "      throw e;"
                + "    }"
                + "  }"
                + "  if (channel().containsKey(\"unreachable\")) {"
                + "    throw new IllegalStateException(\"connection refused\");"
                + "  }"
                + "});";
        register += "functions.supportRunRawCommandFunction((context, sql, table, size, consumer) -> {"
                + "  @SuppressWarnings(\"unchecked\") List<String> queries=(List<String>)channel().computeIfAbsent(\"queries\", key -> new java.util.concurrent.CopyOnWriteArrayList<String>());"
                + "  queries.add(sql);"
                + "  Map<String,Object> row=new LinkedHashMap<>();row.put(\"slot_count\",channel().getOrDefault(\"slotCount\",Long.valueOf(0)));"
                + "  List<TapEvent> result=new ArrayList<>();result.add(TapInsertRecordEvent.create().table(table.getId()).after(row));"
                + "  consumer.accept(result);"
                + "});";
        String members = ""
                + "@SuppressWarnings(\"unchecked\")"
                + "private static Map<String,Object> channel() {"
                + "  return (Map<String,Object>) System.getProperties().get(\"" + channel + "\");"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.SlotKeepingSource",
                source("SlotKeepingSource", "", register, members));
    }

    /** A flush function that records each call under {@code flushes}, then runs {@code after}. */
    private static String flushFunction(String after) {
        return ""
                + "functions.supportFlushOffsetFunction((context, offset) -> {"
                + "  Map<String,Object> call = new java.util.HashMap<>();"
                + "  call.put(\"offset\", offset);"
                + "  call.put(\"offsetLoader\", offset == null ? null : offset.getClass().getClassLoader());"
                + "  call.put(\"connectorLoader\", Offset.class.getClassLoader());"
                + "  call.put(\"thread\", Thread.currentThread());"
                + "  @SuppressWarnings(\"unchecked\") List<Object> flushes = (List<Object>) channel().get(\"flushes\");"
                + "  flushes.add(call);"
                + after
                + "});";
    }

    private static Path pollingSource(Path dir, String simpleName, String channel, String flushFunction) {
        String members = ""
                + "public static class Offset implements java.io.Serializable {"
                + "  public String mark;"
                + "  public Offset() {}"
                + "  public Offset(String mark) { this.mark = mark; }"
                + "  public boolean equals(Object o) {"
                + "    return o instanceof Offset && java.util.Objects.equals(mark, ((Offset) o).mark);"
                + "  }"
                + "  public int hashCode() { return java.util.Objects.hashCode(mark); }"
                + "  public String toString() { return \"Offset(\" + mark + \")\"; }"
                + "}"
                + "private volatile boolean stopped;"
                + "@SuppressWarnings(\"unchecked\")"
                + "private static Map<String,Object> channel() {"
                + "  return (Map<String,Object>) System.getProperties().get(\"" + channel + "\");"
                + "}";
        String register = ""
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  @SuppressWarnings(\"unchecked\") java.util.concurrent.BlockingQueue<String> orders ="
                + "      (java.util.concurrent.BlockingQueue<String>) channel().get(\"orders\");"
                + "  @SuppressWarnings(\"unchecked\") List<Object> named = (List<Object>) channel().get(\"named\");"
                + "  @SuppressWarnings(\"unchecked\") List<Object> deliveredOn ="
                + "      (List<Object>) channel().get(\"deliveredOn\");"
                + "  @SuppressWarnings(\"unchecked\") List<Object> handedOver ="
                + "      (List<Object>) channel().get(\"handedOver\");"
                + "  consumer.streamReadStarted();"
                + "  Thread poll = new Thread(() -> {"
                + "    int rows = 0;"
                + "    while (!stopped) {"
                + "      String order;"
                + "      try {"
                + "        order = orders.poll(10, java.util.concurrent.TimeUnit.MILLISECONDS);"
                + "      } catch (InterruptedException e) {"
                + "        return;"
                + "      }"
                + "      if (order == null) continue;"
                + "      List<TapEvent> batch = new ArrayList<>();"
                + "      Offset at = null;"
                + "      if (order.equals(\"rows\")) {"
                + "        rows++;"
                + "        Map<String,Object> row = new LinkedHashMap<>(); row.put(\"id\", rows);"
                + "        batch.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime((long) rows).after(row));"
                + "        at = new Offset(\"batch-\" + rows);"
                + "        named.add(at);"
                + "      } else {"
                + "        batch.add(new io.tapdata.entity.event.control.HeartbeatEvent().init());"
                + "      }"
                + "      deliveredOn.add(Thread.currentThread());"
                + "      consumer.accept(batch, at);"
                + "      handedOver.add(Thread.currentThread());"
                + "    }"
                + "    List<TapEvent> last = new ArrayList<>();"
                + "    last.add(new io.tapdata.entity.event.control.HeartbeatEvent().init());"
                + "    deliveredOn.add(Thread.currentThread());"
                + "    consumer.accept(last, null);"
                + "  }, \"synthetic-poll\");"
                + "  poll.start();"
                + "  while (poll.isAlive()) {"
                + "    try { poll.join(); } catch (InterruptedException stopping) { }"
                + "  }"
                + "  consumer.streamReadEnded();"
                + "});"
                + flushFunction;
        String discovery = "TapTable table = new TapTable(\"t1\");"
                + "table.add(new TapField(\"id\", \"int\"));"
                + "List<TapTable> tables = new ArrayList<>();"
                + "tables.add(table);"
                + "s.accept(tables);";
        return SyntheticJar.compileToJar(dir, "synthetic." + simpleName,
                source(simpleName, "", register, members, discovery, "stopped = true;"));
    }

    /** A test-owned EOF is consumed only after all ordered deliveries and explicit case permission. */
    private static Path naturallyCompletingPollingSource(Path dir, String simpleName, String channel, String flushFunction) {
        String members = ""
                + "public static class Offset implements java.io.Serializable {"
                + "  public String mark;"
                + "  public Offset() {}"
                + "  public Offset(String mark) { this.mark = mark; }"
                + "  public boolean equals(Object o) {"
                + "    return o instanceof Offset && java.util.Objects.equals(mark, ((Offset) o).mark);"
                + "  }"
                + "  public int hashCode() { return java.util.Objects.hashCode(mark); }"
                + "  public String toString() { return \"Offset(\" + mark + \")\"; }"
                + "}"
                + "private volatile boolean stopped;"
                + "@SuppressWarnings(\"unchecked\")"
                + "private static Map<String,Object> channel() {"
                + "  return (Map<String,Object>) System.getProperties().get(\"" + channel + "\");"
                + "}";
        String register = ""
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  @SuppressWarnings(\"unchecked\") java.util.concurrent.BlockingQueue<String> orders ="
                + "      (java.util.concurrent.BlockingQueue<String>) channel().get(\"orders\");"
                + "  @SuppressWarnings(\"unchecked\") List<Object> named = (List<Object>) channel().get(\"named\");"
                + "  @SuppressWarnings(\"unchecked\") List<Object> deliveredOn ="
                + "      (List<Object>) channel().get(\"deliveredOn\");"
                + "  @SuppressWarnings(\"unchecked\") List<Object> handedOver ="
                + "      (List<Object>) channel().get(\"handedOver\");"
                + "  @SuppressWarnings(\"unchecked\") java.util.concurrent.atomic.AtomicReference<Thread> worker ="
                + "      (java.util.concurrent.atomic.AtomicReference<Thread>) channel().get(\"worker\");"
                + "  @SuppressWarnings(\"unchecked\") java.util.concurrent.atomic.AtomicReference<Thread> polling ="
                + "      (java.util.concurrent.atomic.AtomicReference<Thread>) channel().get(\"polling\");"
                + "  @SuppressWarnings(\"unchecked\") java.util.concurrent.atomic.AtomicReference<ClassLoader> loader ="
                + "      (java.util.concurrent.atomic.AtomicReference<ClassLoader>) channel().get(\"loader\");"
                + "  @SuppressWarnings(\"unchecked\") java.util.concurrent.atomic.AtomicReference<Throwable> failure ="
                + "      (java.util.concurrent.atomic.AtomicReference<Throwable>) channel().get(\"failure\");"
                + "  java.util.concurrent.atomic.AtomicBoolean allowed ="
                + "      (java.util.concurrent.atomic.AtomicBoolean) channel().get(\"completionAllowed\");"
                + "  worker.set(Thread.currentThread());"
                + "  loader.set(Thread.currentThread().getContextClassLoader());"
                + "  consumer.streamReadStarted();"
                + "  Thread poll = new Thread(() -> {"
                + "    try {"
                + "    boolean completed = false;"
                + "    int rows = 0;"
                + "    while (!stopped) {"
                + "      String order;"
                + "      try {"
                + "        order = orders.poll(10, java.util.concurrent.TimeUnit.MILLISECONDS);"
                + "      } catch (InterruptedException e) {"
                + "        Thread.currentThread().interrupt();"
                + "        failure.set(e);"
                + "        return;"
                + "      }"
                + "      if (order == null) continue;"
                + "      if (order.equals(\"complete\")) {"
                + "        if (!allowed.get()) throw new IllegalStateException(\"completion preceded the case assertions\");"
                + "        completed = true;"
                + "        break;"
                + "      }"
                + "      if (order.equals(\"fail\")) throw new IllegalStateException(\"poll boom\");"
                + "      List<TapEvent> batch = new ArrayList<>();"
                + "      Offset at = null;"
                + "      if (order.equals(\"rows\")) {"
                + "        rows++;"
                + "        Map<String,Object> row = new LinkedHashMap<>(); row.put(\"id\", rows);"
                + "        batch.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime((long) rows).after(row));"
                + "        at = new Offset(\"batch-\" + rows);"
                + "        named.add(at);"
                + "      } else {"
                + "        batch.add(new io.tapdata.entity.event.control.HeartbeatEvent().init());"
                + "      }"
                + "      deliveredOn.add(Thread.currentThread());"
                + "      consumer.accept(batch, at);"
                + "      handedOver.add(Thread.currentThread());"
                + "    }"
                + "    if (!completed) {"
                + "      List<TapEvent> last = new ArrayList<>();"
                + "      last.add(new io.tapdata.entity.event.control.HeartbeatEvent().init());"
                + "      deliveredOn.add(Thread.currentThread());"
                + "      consumer.accept(last, null);"
                + "    }"
                + "    } catch (Throwable failed) { failure.set(failed); }"
                + "  }, \"synthetic-poll\");"
                + "  polling.set(poll);"
                + "  poll.start();"
                + "  boolean interrupted = false;"
                + "  while (poll.isAlive()) {"
                + "    try { poll.join(); } catch (InterruptedException stopping) { interrupted = true; }"
                + "  }"
                + "  if (interrupted) Thread.currentThread().interrupt();"
                + "  Throwable failed = failure.get();"
                + "  if (failed instanceof RuntimeException) throw (RuntimeException) failed;"
                + "  if (failed instanceof Error) throw (Error) failed;"
                + "  if (failed != null) throw new IllegalStateException(\"synthetic polling failed\", failed);"
                + "  consumer.streamReadEnded();"
                + "});"
                + flushFunction;
        String discovery = "TapTable table = new TapTable(\"t1\");"
                + "table.add(new TapField(\"id\", \"int\"));"
                + "List<TapTable> tables = new ArrayList<>();"
                + "tables.add(table);"
                + "s.accept(tables);";
        return SyntheticJar.compileToJar(dir, "synthetic." + simpleName,
                source(simpleName, "", register, members, discovery, "stopped = true;"));
    }

    /**
     * Streams one insert whose row holds values no JSON writer knows, at three depths. A connector
     * hands on whatever its driver produced, and a document store's own key arrives as a driver object
     * rather than as a string or a number; {@code UUID} stands in for one here, because what matters is
     * a value outside the map/list/string/number/boolean set and not which class it is.
     *
     * <p>The plain values beside them are the half that discriminates: a projection that renders every
     * value as text would satisfy "the driver object became a string" while quietly turning a number
     * into one.
     */
    static Path opaqueValueSource(Path dir) {
        String opaque = "java.util.UUID.fromString(\"00000000-0000-0000-0000-00000000002a\")";
        String register = ""
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + "  Map<String,Object> r = new LinkedHashMap<>();"
                + "  r.put(\"id\", 7);"
                + "  r.put(\"flag\", Boolean.TRUE);"
                + "  r.put(\"name\", \"row-7\");"
                + "  r.put(\"key\", " + opaque + ");"
                + "  Map<String,Object> nested = new LinkedHashMap<>();"
                + "  nested.put(\"ref\", " + opaque + ");"
                + "  r.put(\"meta\", nested);"
                + "  List<Object> refs = new ArrayList<>();"
                + "  refs.add(" + opaque + ");"
                + "  r.put(\"refs\", refs);"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  consumer.accept(evs, null);"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.OpaqueValue",
                source("OpaqueValue", "", register));
    }

    /**
     * Streams one insert holding a driver type the connector <em>registered its own conversion for</em>,
     * alongside the plain boxes it registers nothing for. The conversion deliberately produces a string
     * no other path could produce, so three outcomes stay apart: the conversion ran and its result was
     * handed on; it never ran, and the value was rendered as its own text; it ran and the carrier around
     * the result was handed on instead of the result.
     */
    static Path codecValueSource(Path dir) {
        String opaque = "java.util.UUID.fromString(\"00000000-0000-0000-0000-00000000002a\")";
        String register = ""
                + "codecs.registerToTapValue(java.util.UUID.class, (v, t) ->"
                + "  new io.tapdata.entity.schema.value.TapStringValue(\"converted:\" + v));"
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + "  Map<String,Object> r = new LinkedHashMap<>();"
                + "  r.put(\"id\", 7);"
                + "  r.put(\"name\", \"row-7\");"
                + "  r.put(\"key\", " + opaque + ");"
                + "  Map<String,Object> nested = new LinkedHashMap<>();"
                + "  nested.put(\"ref\", " + opaque + ");"
                + "  r.put(\"meta\", nested);"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  consumer.accept(evs, null);"
                + "  consumer.streamReadEnded();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.CodecValue", source("CodecValue", "", register));
    }

    /**
     * A connector that serves the same row on both read faces, holding a binary column. Shaped after a
     * real one: the driver hands its bytes over in its own box, and the conversion the connector
     * registers turns that into the portable binary value. Both halves matter — the box is what the
     * query face used to be handed raw, and the portable value is what the follow face was handed —
     * and neither is text, so a renderer with nothing to say about them says the same identity hash
     * about both.
     */
    static Path binaryValueSource(Path dir) {
        // The driver's own box, not a byte[]: a byte[] is a type this side of the boundary can name, so
        // a face that never ran the conversion could still render one and the test could not tell the
        // two apart. A real driver's box cannot be named here, and that is the whole point of it.
        String blob = "public static class Blob { public final byte[] b;"
                + " public Blob(byte[] b) { this.b = b; } }";
        String bytes = "new Blob(new byte[]{(byte)222,(byte)173,(byte)190,(byte)239})";
        String register = ""
                + "codecs.registerToTapValue(Blob.class, (v, t) ->"
                + "  new io.tapdata.entity.schema.value.TapBinaryValue("
                + "    new io.tapdata.entity.schema.value.ByteData(((Blob) v).b)));"
                + "functions.supportStreamRead((context, tables, offset, size, consumer) -> {"
                + "  consumer.streamReadStarted();"
                + "  Map<String,Object> r = new LinkedHashMap<>();"
                + "  r.put(\"id\", 7);"
                + "  r.put(\"blob\", " + bytes + ");"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + "  evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "  consumer.accept(evs, null);"
                + "  consumer.streamReadEnded();"
                + "});"
                + "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  Map<String,Object> r = new LinkedHashMap<>();"
                + "  r.put(\"id\", 7);"
                + "  r.put(\"blob\", " + bytes + ");"
                + "  List<Map<String,Object>> batch = new ArrayList<>(); batch.add(r);"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.ExecuteResult"
                + "    <List<Map<String,Object>>>().result(batch));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.BinaryValue",
                source("BinaryValue", "", register, blob));
    }

    /** A connector whose batchRead emits a delete-shaped event — unprojectable as a snapshot row. */
    static Path badRowSource(Path dir) {
        String register = "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + row("b", 1)
                + "  evs.add(TapDeleteRecordEvent.create().table(\"t1\").referenceTime(1L).before(b));"
                + "  consumer.accept(evs, null);"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.BadRow", source("BadRow", "", register));
    }

    /**
     * The same unprojectable row, handed over the way a JDBC connector hands over its rows: from inside the
     * callback its query runs the result set through, with whatever that callback throws wrapped in an
     * exception of the connector's own.
     */
    static Path wrappingBadRowSource(Path dir) {
        String register = "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + row("b", 1)
                + "  evs.add(TapDeleteRecordEvent.create().table(\"t1\").referenceTime(1L).before(b));"
                + "  try { consumer.accept(evs, null); }"
                + "  catch (Throwable t) { throw new RuntimeException(\"the query failed\", t); }"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.WrappingBadRow", source("WrappingBadRow", "", register));
    }

    /**
     * The same unprojectable row, handed over by a connector that catches whatever its hand-over throws and
     * reads on -- as one reading on a thread of its own does, keeping the failure for later or dropping it.
     */
    static Path swallowingBadRowSource(Path dir) {
        String register = "functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "  List<TapEvent> evs = new ArrayList<>();"
                + row("b", 1)
                + "  evs.add(TapDeleteRecordEvent.create().table(\"t1\").referenceTime(1L).before(b));"
                + "  try { consumer.accept(evs, null); } catch (Throwable ignored) { }"
                + "});";
        return SyntheticJar.compileToJar(
                dir, "synthetic.SwallowingBadRow", source("SwallowingBadRow", "", register));
    }

    /** Records target preparation independently of record delivery. */
    static Path preparationSink(Path dir, Path trace, boolean exists) {
        String register = "functions.supportWriteRecord((c, e, t, r) -> { mark(\"write\"); });"
                + "functions.supportCreateTableV2((c, e) -> { mark(\"create:\" + e.getTableId());"
                + "return io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions.create().tableExists("
                + exists + "); });"
                + "functions.supportClearTable((c, e) -> mark(\"clear:\" + e.getTableId()));"
                + "functions.supportCountByPartitionFilterFunction((c, t, f) -> { mark(\"count:\" + t.getId()); return 1L; });";
        String members = "private void mark(String value) throws Exception {"
                + "java.nio.file.Files.writeString(java.nio.file.Path.of(\"" + trace + "\"), value + \"\\n\","
                + "java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND); }";
        String code = source("PreparationSink", "", register, members)
                .replace("public void stop(TapConnectionContext c) {}",
                        "public void stop(TapConnectionContext c) throws Throwable { mark(\"stop\"); }");
        return SyntheticJar.compileToJar(dir, "synthetic.PreparationSink", code);
    }

    /**
     * A sink connector that writes one line to {@code trace} as it starts ({@code init}), as each write call
     * reaches it ({@code write}) and as it stops ({@code stop}) - which is what tells one instance serving several
     * writers apart from one instance each.
     */
    static Path lifecycleSink(Path dir, Path trace) {
        return lifecycleSink(dir, trace, "LifecycleSink", LIFECYCLE_WRITES, "mark(\"init\");");
    }

    /** As {@link #lifecycleSink}, but a sink that offers no write at all, so no writer of it can open. */
    static Path lifecycleSinkThatCannotWrite(Path dir, Path trace) {
        return lifecycleSink(dir, trace, "SilentLifecycleSink", "", "mark(\"init\");");
    }

    /** As {@link #lifecycleSink}, but one that fails as it starts, having written {@code init}. */
    static Path lifecycleSinkThatFailsToStart(Path dir, Path trace) {
        return lifecycleSink(dir, trace, "FailingLifecycleSink", LIFECYCLE_WRITES,
                "mark(\"init\"); throw new IllegalStateException(\"the target refused the connection\");");
    }

    private static final String LIFECYCLE_WRITES = "functions.supportWriteRecord((c, e, t, r) -> { mark(\"write\");"
            + "  r.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) e.size(), 0L, 0L)); });";

    static Path lifecycleSinkThatLosesAuthorityOnActivation(Path dir, Path trace, String channel) {
        return lifecycleSink(dir, trace, "ActivationLosingSink", LIFECYCLE_WRITES, "mark(\"init\");",
                "((java.util.concurrent.atomic.AtomicBoolean) System.getProperties().get(\"" + channel + "\")).set(false);");
    }

    private static Path lifecycleSink(Path dir, Path trace, String simpleName, String register, String init) {
        return lifecycleSink(dir, trace, simpleName, register, init, "");
    }

    private static Path lifecycleSink(Path dir, Path trace, String simpleName, String register, String init, String ctor) {
        String members = "private void mark(String value) throws Exception {"
                + "java.nio.file.Files.writeString(java.nio.file.Path.of(\"" + trace + "\"), value + \"\\n\","
                + "java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND); }";
        String code = source(simpleName, ctor, register, members)
                .replace("public void init(TapConnectionContext c) {}",
                        "public void init(TapConnectionContext c) throws Throwable { " + init + " }")
                .replace("public void stop(TapConnectionContext c) {}",
                        "public void stop(TapConnectionContext c) throws Throwable { mark(\"stop\"); }");
        return SyntheticJar.compileToJar(dir, "synthetic." + simpleName, code);
    }

    /** A sink connector whose writeRecord counts events and reports them all inserted. */
    static Path countingSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) events.size(), 0L, 0L));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.CountingSink", source("CountingSink", "", register));
    }

    /**
     * A sink connector that recalls its own state map on every write: it reports one accepted row when the
     * map already held a mark and none when it did not, then leaves the mark behind. Driving it twice for
     * the same node is how a caller sees whether what the first open wrote reached anywhere a later open
     * can read it - the count is the connector's own answer, not an inspection of the host's object.
     */
    static Path stateRecordingSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  Object seen = context.getStateMap().get(\"mark\");"
                + "  context.getStateMap().put(\"mark\", \"written\");"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>("
                + "      seen == null ? 0L : 1L, 0L, 0L));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.StateRecordingSink",
                source("StateRecordingSink", "", register));
    }

    /** A sink connector whose writeRecord rejects any event that is not an insert — proves append reforge. */
    static Path insertsOnlySink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  for (Object e : events) {"
                + "    if (!(e instanceof io.tapdata.entity.event.dml.TapInsertRecordEvent)) {"
                + "      throw new RuntimeException(\"non-insert event: \" + e.getClass().getName());"
                + "    }"
                + "  }"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) events.size(), 0L, 0L));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.InsertsOnly", source("InsertsOnly", "", register));
    }

    /** A sink whose writeRecord reports the target table's primary-key count — proves the key reached it. */
    static Path keyCountingSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  int pk = table.primaryKeys() == null ? 0 : table.primaryKeys().size();"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) pk, 0L, 0L));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.KeyCounting", source("KeyCounting", "", register));
    }

    /** A sink whose writeRecord reports the target table's column count — proves the schema reached it. */
    static Path fieldCountingSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  int cols = table.getNameFieldMap() == null ? 0 : table.getNameFieldMap().size();"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) cols, 0L, 0L));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.FieldCounting", source("FieldCounting", "", register));
    }

    /** A sink connector whose writeRecord throws — a connector-side write failure. */
    static Path throwingWriteSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  throw new RuntimeException(\"write boom\");"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingWrite", source("ThrowingWrite", "", register));
    }

    /**
     * A sink connector that refuses the write and says which identifier it refused, the way a real
     * store does when a name breaks its rules (MongoDB answers an illegal collection name with
     * "Invalid collection name: &lt;name&gt;"). What matters for the test is that the name is only in
     * the connector's own message: nothing else in the chain knows it.
     */
    static Path identifierRejectingSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  throw new RuntimeException(\"Invalid collection name: ord$ers\");"
                + "});";
        return SyntheticJar.compileToJar(
                dir, "synthetic.IdentifierRejecting", source("IdentifierRejecting", "", register));
    }

    /** Reports a rejected row through the callback, then successfully flushes the remaining rows. */
    static Path partiallyRejectedSink(Path dir) {
        String register = """
                functions.supportWriteRecord((context, events, table, consumer) -> {
                    var failed = new io.tapdata.pdk.apis.entity.WriteListResult<io.tapdata.entity.event.dml.TapRecordEvent>();
                    failed.addError(events.get(0), new IllegalArgumentException("target rejected the row"));
                    consumer.accept(failed);
                    consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(events.size() - 1, 0, 0));
                });
                """;
        return SyntheticJar.compileToJar(dir, "synthetic.PartiallyRejected",
                source("PartiallyRejected", "", register));
    }

    /** A sink connector whose writeRecord reports each batch in two flushes — proves count accumulation. */
    static Path multiFlushSink(Path dir) {
        String register = "functions.supportWriteRecord((context, events, table, consumer) -> {"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L, 0L, 0L));"
                + "  consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) (events.size() - 1), 0L, 0L));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.MultiFlush", source("MultiFlush", "", register));
    }

    /** A source that refuses a second init on the same instance — proves the drive inits exactly once. */
    static Path singleInitSource(Path dir) {
        String src = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import io.tapdata.entity.event.TapEvent;"
                + "import io.tapdata.entity.event.dml.TapInsertRecordEvent;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.function.Consumer;"
                + "public class SingleInit implements TapConnector {"
                + "  private int inits = 0;"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + "    functions.supportBatchRead((context, table, offset, size, consumer) -> {"
                + "      List<TapEvent> evs = new ArrayList<>();"
                + "      Map<String,Object> r = new LinkedHashMap<>(); r.put(\"id\", 1);"
                + "      evs.add(TapInsertRecordEvent.create().table(\"t1\").referenceTime(1L).after(r));"
                + "      consumer.accept(evs, null);"
                + "    });"
                + "  }"
                + "  public void init(TapConnectionContext c) { if (++inits > 1) throw new RuntimeException(\"init called twice\"); }"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {"
                + "    TapTable table = new TapTable(\"t1\"); table.add(new TapField(\"id\", \"int\"));"
                + "    List<TapTable> tables = new ArrayList<>(); tables.add(table); s.accept(tables);"
                + "  }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { return ConnectionOptions.create(); }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.SingleInit", src);
    }

    /** A connector whose static initializer throws — construction fails with a link/init Error, not a RuntimeException. */
    static Path staticThrowsSource(Path dir) {
        String src = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import java.util.List;"
                + "import java.util.function.Consumer;"
                + "public class StaticThrows implements TapConnector {"
                + "  static { if (Boolean.parseBoolean(\"true\")) throw new RuntimeException(\"static boom\"); }"
                + "  public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry c) {}"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {}"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { return ConnectionOptions.create(); }"
                + "  public int tableCount(TapConnectionContext c) { return 0; }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.StaticThrows", src);
    }

    static Path refusedInitSource(Path dir, String channel) {
        String code = source("RefusedInitSource", "",
                "functions.supportBatchRead((a,b,c,d,e) -> {});functions.supportStreamRead((a,b,c,d,e) -> {});")
                .replace("public void init(TapConnectionContext c) {}",
                        "public void init(TapConnectionContext c) { throw (RuntimeException) System.getProperties().get(\""
                                + channel + "\"); }");
        return SyntheticJar.compileToJar(dir, "synthetic.RefusedInitSource", code);
    }

    static Path fatalInitSource(Path dir, String channel) {
        String code = source("FatalInitSource", "", "functions.supportBatchRead((a,b,c,d,e) -> {});")
                .replace("public void init(TapConnectionContext c) {}",
                        "public void init(TapConnectionContext c) { throw (Error) System.getProperties().get(\""
                                + channel + "\"); }");
        return SyntheticJar.compileToJar(dir, "synthetic.FatalInitSource", code);
    }

    /**
     * A source that registers batch read but throws from every lifecycle method (init / stop /
     * discover / connectionTest / tableCount). A capability derive reads only the registered ids, so a
     * successful derive proves it inited nothing and opened no connection.
     */
    static Path initHostileSource(Path dir) {
        String src = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import java.util.List;"
                + "import java.util.function.Consumer;"
                + "public class InitHostile implements TapConnector {"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + "    functions.supportBatchRead((a, b, c, d, e) -> {});"
                + "  }"
                + "  public void init(TapConnectionContext c) { throw new AssertionError(\"init called during capability derive\"); }"
                + "  public void stop(TapConnectionContext c) { throw new AssertionError(\"stop called during capability derive\"); }"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) { throw new AssertionError(\"discoverSchema called during capability derive\"); }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { throw new AssertionError(\"connectionTest called during capability derive\"); }"
                + "  public int tableCount(TapConnectionContext c) { throw new AssertionError(\"tableCount called during capability derive\"); }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.InitHostile", src);
    }

    // ---- connection-test connectors (drive TapConnectorNode.connectionTest) -----------------------

    /**
     * A minimal connector whose connectionTest body the caller fills in — no read/write functions, inert
     * lifecycle and discovery. The body streams TestItems to the consumer and returns ConnectionOptions,
     * or throws to exercise the coded drive-failure path. connectionTest creates and releases its own
     * connection, so the drive never inits or stops the node around it.
     */
    private static String connectionTestSource(String simpleName, String testBody) {
        return ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.pdk.apis.exception.TapTestItemException;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import java.util.List;"
                + "import java.util.function.Consumer;"
                + "public class " + simpleName + " implements TapConnector {"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {}"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {}"
                + "  public int tableCount(TapConnectionContext c) { return 0; }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) {" + testBody + "}"
                + "}";
    }

    /** A connector whose connectionTest reports a single passing check. */
    static Path passingTest(Path dir) {
        String body = ""
                + "s.accept(new TestItem(\"Connection\", TestItem.RESULT_SUCCESSFULLY));"
                + "return ConnectionOptions.create();";
        return SyntheticJar.compileToJar(dir, "synthetic.PassingTest", connectionTestSource("PassingTest", body));
    }

    /** A connector whose connectionTest passes but attaches a warning item carrying free-text information. */
    static Path warningTest(Path dir) {
        String body = ""
                + "s.accept(new TestItem(\"Connection\", TestItem.RESULT_SUCCESSFULLY));"
                + "s.accept(new TestItem(\"Time detection\", TestItem.RESULT_SUCCESSFULLY_WITH_WARN, \"clock skew 3s\"));"
                + "return ConnectionOptions.create();";
        return SyntheticJar.compileToJar(dir, "synthetic.WarningTest", connectionTestSource("WarningTest", body));
    }

    /** A connector whose connectionTest reports a failed check with a full structured diagnostic. */
    static Path failingTest(Path dir) {
        String body = ""
                + "s.accept(new TestItem(\"Connection\", TestItem.RESULT_SUCCESSFULLY));"
                + "TapTestItemException ex = new TapTestItemException();"
                + "ex.setMessage(\"Login denied\");"
                + "ex.setReason(\"bad credentials\");"
                + "ex.setSolution(\"check username/password\");"
                + "ex.setErrorCode(\"28000\");"
                + "s.accept(new TestItem(\"Login\", ex, TestItem.RESULT_FAILED));"
                + "return ConnectionOptions.create();";
        return SyntheticJar.compileToJar(dir, "synthetic.FailingTest", connectionTestSource("FailingTest", body));
    }

    /**
     * A connector reporting a check the way the postgres connector reports a failed replication-slot
     * probe: a coded exception carrying a bare numeric code and the statements it tried, and no
     * message, reason or solution at all. Everything a reader could use is in those statements.
     */
    static Path codeOnlyTest(Path dir) {
        String body = ""
                + "TapTestItemException ex = new TapTestItemException();"
                + "ex.setErrorCode(\"410003\");"
                + "ex.setDynamicDescriptionParameters(new String[]{"
                + "  \"SELECT pg_create_logical_replication_slot('test_tapdata_x','pgoutput')\"});"
                + "s.accept(new TestItem(\"read log\", ex, TestItem.RESULT_SUCCESSFULLY_WITH_WARN));"
                + "return ConnectionOptions.create();";
        return SyntheticJar.compileToJar(dir, "synthetic.CodeOnlyTest", connectionTestSource("CodeOnlyTest", body));
    }

    static Path testSettingsEcho(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.TestSettingsEcho", connectionTestSource("TestSettingsEcho",
                "s.accept(new TestItem(\"URI\", TestItem.RESULT_SUCCESSFULLY, (String)c.getConnectionConfig().get(\"uri\"))); return ConnectionOptions.create();"));
    }

    static Path excessiveDiagnosticTest(Path dir, String kind) {
        String body = switch (kind) {
            case "items" -> "for(int i=0;i<1025;i++) s.accept(new TestItem(\"Check\", TestItem.RESULT_SUCCESSFULLY));";
            case "sum" -> "for(int i=0;i<3;i++) s.accept(new TestItem(\"Check\", TestItem.RESULT_SUCCESSFULLY, \"x\".repeat(50000)));";
            case "parameters" -> "TapTestItemException e=new TapTestItemException(); String[] values=new String[1025]; java.util.Arrays.fill(values, \"x\"); e.setDynamicDescriptionParameters(values); s.accept(new TestItem(\"Check\",e,TestItem.RESULT_FAILED));";
            default -> throw new IllegalArgumentException("unsupported diagnostic fixture");
        };
        return SyntheticJar.compileToJar(dir, "synthetic.ExcessiveDiagnostic", connectionTestSource("ExcessiveDiagnostic", body + "return ConnectionOptions.create();"));
    }

    static Path oversizedTestReport(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.OversizedReport", connectionTestSource("OversizedReport",
                "s.accept(new TestItem(\"Connection\", TestItem.RESULT_SUCCESSFULLY, \"x\".repeat(200000))); return ConnectionOptions.create();"));
    }

    static Path thrownTypedTestDiagnostic(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.TypedTestDiagnostic", connectionTestSource("TypedTestDiagnostic",
                "TapTestItemException failure = new TapTestItemException(); failure.setMessage(\"Login denied\");"
                + "failure.setReason(\"bad credentials\"); failure.setSolution(\"check credentials\"); failure.setErrorCode(\"28000\"); throw failure;"));
    }

    static Path emptyTestReport(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.EmptyTestReport", connectionTestSource("EmptyTestReport", "return ConnectionOptions.create();"));
    }

    static Path defectTest(Path dir, String simpleName, String exception) {
        return SyntheticJar.compileToJar(dir, "synthetic." + simpleName,
                connectionTestSource(simpleName, "throw new " + exception + "(\"defect\");"));
    }

    /** A connector whose connectionTest throws — the test could not be completed, a coded drive failure. */
    static Path throwingTest(Path dir) {
        String body = "throw new RuntimeException(\"test boom\");";
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingTest", connectionTestSource("ThrowingTest", body));
    }

    // ---- discover-schema connectors (drive TapConnector.discoverSchema) ---------------------------

    /**
     * A minimal connector whose discoverSchema body the caller fills in — no read/write functions, inert
     * lifecycle and connection test. The body streams TapTables to the consumer, or throws to exercise
     * the coded discover-failure path.
     */
    private static String discoverSource(String simpleName, String discoverBody) {
        return discoverSource(simpleName, discoverBody, "");
    }

    /** As above, with a registerCapabilities body — used to give a discoverable connector a count function. */
    private static String discoverSource(String simpleName, String discoverBody, String registerBody) {
        return ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import io.tapdata.entity.schema.TapIndex;"
                + "import io.tapdata.entity.schema.TapIndexField;"
                + "import java.util.ArrayList;"
                + "import java.util.List;"
                + "import java.util.function.Consumer;"
                + "public class " + simpleName + " implements TapConnector {"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {" + registerBody + "}"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { return ConnectionOptions.create(); }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {" + discoverBody + "}"
                + "}";
    }

    /**
     * A connector reporting an index one of whose parts names no column, the way a real database
     * describes a functional index: the part is an expression over the row rather than a column, so
     * there is no column name to give and the driver reports none. A composite index mixing the two is
     * the ordinary shape - {@code UNIQUE KEY (user_id, scene, (ifnull(circle_type,'')))}.
     */
    static Path functionalIndexSource(Path dir) {
        String body = ""
                + "TapTable table = new TapTable(\"orders\");"
                + "table.add(new TapField(\"id\", \"int\").isPrimaryKey(true).primaryKeyPos(1));"
                + "table.add(new TapField(\"amount\", \"decimal\"));"
                + "table.add(new TapIndex().name(\"uq_mixed\").unique(true)"
                + "    .indexField(new TapIndexField().name(\"amount\").fieldAsc(true))"
                + "    .indexField(new TapIndexField().fieldAsc(true)));"
                + "List<TapTable> tables = new ArrayList<>();"
                + "tables.add(table);"
                + "s.accept(tables);";
        return SyntheticJar.compileToJar(dir, "synthetic.FunctionalIndex",
                discoverSource("FunctionalIndex", body));
    }

    /** The one-table discoverSchema body the discovery fixtures share. */
    private static final String ORDERS_TABLE = ""
            + "TapTable table = new TapTable(\"orders\");"
            + "table.add(new TapField(\"id\", \"int\").isPrimaryKey(true).primaryKeyPos(1));"
            + "table.add(new TapField(\"amount\", \"decimal\"));"
            + "table.add(new TapIndex().name(\"idx_amount\").unique(false)"
            + "    .indexField(new TapIndexField().name(\"amount\").fieldAsc(true)));"
            + "List<TapTable> tables = new ArrayList<>();"
            + "tables.add(table);"
            + "s.accept(tables);";

    /**
     * A connector whose discoverSchema reports one table with a primary-key field, a plain field and a
     * non-unique secondary index — enough to prove field, primary-key and index normalization. It
     * registers no count function, so its tables are the uncounted shape.
     */
    static Path discoverableSource(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.Discoverable",
                discoverSource("Discoverable", ORDERS_TABLE));
    }

    /** As above, plus a count function reporting a fixed row count for whatever table it is handed. */
    static Path countingDiscoverableSource(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.CountingDiscoverable",
                discoverSource("CountingDiscoverable", ORDERS_TABLE,
                        "functions.supportBatchCount((context, table) -> 4200000L);"));
    }

    /** Structural recovery probes must never invoke this count callback. */
    static Path countTracingDiscoverableSource(Path dir) {
        return SyntheticJar.compileToJar(dir,"synthetic.TracingCount",
                discoverSource("TracingCount",ORDERS_TABLE,"functions.supportBatchCount((context, table) -> {"
                        + "java.nio.file.Files.writeString(java.nio.file.Path.of((String)context.getConnectionConfig().get(\"countTrace\")),\"counted\");return 7L;});"));
    }

    /** The two-table discoverSchema body the multi-table counting fixtures share. */
    private static final String ORDERS_AND_ITEMS = ""
            + "TapTable orders = new TapTable(\"orders\");"
            + "orders.add(new TapField(\"id\", \"int\").isPrimaryKey(true).primaryKeyPos(1));"
            + "TapTable items = new TapTable(\"items\");"
            + "items.add(new TapField(\"id\", \"int\").isPrimaryKey(true).primaryKeyPos(1));"
            + "List<TapTable> tables = new ArrayList<>();"
            + "tables.add(orders);"
            + "tables.add(items);"
            + "s.accept(tables);";

    /**
     * Two tables whose count function throws for the first and answers for the second — the shape that
     * tells "this table could not be counted" apart from "counting stopped at the first refusal".
     */
    static Path partiallyCountableSource(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.PartiallyCountable",
                discoverSource("PartiallyCountable", ORDERS_AND_ITEMS,
                        "functions.supportBatchCount((context, table) -> {"
                                + "if (\"orders\".equals(table.getId())) { throw new RuntimeException(\"count boom\"); }"
                                + "return 7L; });"));
    }

    /** How long one count of the slow fixture takes. Any budget under test is set well either side of it. */
    static final long SLOW_COUNT_MILLIS = 150L;

    /**
     * Two tables the connector answers for with counts of its own, each count taking real time to come
     * back. Both halves matter: because neither table is one the connector refuses, a table that ends up
     * uncounted can only have been left so by the caller giving up, and because a count is slow, a budget
     * far shorter than one count is spent by the time the second table comes round.
     */
    static Path slowCountableTwoTableSource(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.SlowCountableTwoTable",
                discoverSource("SlowCountableTwoTable", ORDERS_AND_ITEMS,
                        "functions.supportBatchCount((context, table) -> {"
                                + "try { Thread.sleep(" + SLOW_COUNT_MILLIS + "L); }"
                                + "catch (InterruptedException e) { Thread.currentThread().interrupt(); }"
                                + "return \"orders\".equals(table.getId()) ? 11L : 7L; });"));
    }

    /** As above, but the count throws — the table is still discovered, just not counted. */
    static Path throwingCountSource(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingCount",
                discoverSource("ThrowingCount", ORDERS_TABLE,
                        "functions.supportBatchCount((context, table) -> { throw new RuntimeException(\"count boom\"); });"));
    }

    /** A connector whose discoverSchema throws — discovery could not complete, a coded drive failure. */
    static Path declaredAuthenticationRejectedDiscoverSource(Path dir) {
        String body = "throw new RuntimeException(new io.tapdata.exception.TapPdkUserPwdInvalidEx(\"demo\", \"fixture\", new java.sql.SQLException(\"password rejected marker\", \"72000\")));";
        return SyntheticJar.compileToJar(dir, "synthetic.DeclaredAuthenticationDiscover", discoverSource("DeclaredAuthenticationDiscover", body));
    }

    static Path authenticationRejectedDiscoverSource(Path dir, String sqlState) {
        String body = "throw new RuntimeException(new java.sql.SQLException(\"password rejected marker\", \"" + sqlState + "\"));";
        return SyntheticJar.compileToJar(dir, "synthetic.AuthenticationDiscover", discoverSource("AuthenticationDiscover", body));
    }

    static Path throwingDiscoverSource(Path dir) {
        String body = "throw new RuntimeException(\"discover boom\");";
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingDiscover", discoverSource("ThrowingDiscover", body));
    }

    // ---- self-scan connectors (drive ConnectorIntrospector) ---------------------------------------

    /** The imports every self-scan fixture's source needs. */
    private static final String SELF_SCAN_IMPORTS = ""
            + "package synthetic;"
            + "import io.tapdata.pdk.apis.TapConnector;"
            + "import io.tapdata.pdk.apis.annotations.TapConnectorClass;"
            + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
            + "import io.tapdata.entity.codec.TapCodecsRegistry;"
            + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
            + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
            + "import io.tapdata.pdk.apis.entity.TestItem;"
            + "import io.tapdata.entity.schema.TapTable;"
            + "import java.util.List;"
            + "import java.util.function.Consumer;";

    /** The frozen TapConnector methods, all inert: introspection reads a class's annotation, spec and
     *  manifest and never drives it, so a successful introspect proves none of these ran. */
    private static final String INERT_CONNECTOR_BODY = ""
            + "  public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry c) {}"
            + "  public void init(TapConnectionContext c) {}"
            + "  public void stop(TapConnectionContext c) {}"
            + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {}"
            + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { return ConnectionOptions.create(); }"
            + "  public int tableCount(TapConnectionContext c) { return 0; }";

    /**
     * A single-connector jar: one {@code @TapConnectorClass} entry class, the {@code orders-spec.json}
     * resource its annotation names, and a {@code PDK-API-Version} manifest attribute — the exact shape
     * a real connector dist jar has, and what self-scan introspects.
     */
    static Path annotatedConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"orders-spec.json\")"
                + "public class OrdersConnector implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.OrdersConnector", src,
                Map.of("orders-spec.json", "{\"id\":\"orders\"}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    static Path connectorMissingItsSuperclass(Path dir) {
        String source = SELF_SCAN_IMPORTS + "class MissingBase {} "
                + "@TapConnectorClass(\"orders-spec.json\") public class BrokenConnector extends MissingBase implements TapConnector {"
                + INERT_CONNECTOR_BODY + "}";
        var complete = SyntheticJar.compileToJar(dir.resolve("complete"), "synthetic.BrokenConnector", source,
                Map.of("orders-spec.json", "{\"id\":\"orders\"}"), Map.of("PDK-API-Version", "1.3.5"));
        var entries = new java.util.LinkedHashMap<String,byte[]>();
        try (var jar = new java.util.jar.JarFile(complete.toFile())) {
            for (var entry : jar.stream().filter(e -> !e.isDirectory() && !e.getName().equals("synthetic/MissingBase.class")
                    && !e.getName().equals("META-INF/MANIFEST.MF")).toList())
                try (var input = jar.getInputStream(entry)) { entries.put(entry.getName(), input.readAllBytes()); }
        } catch (java.io.IOException failure) { throw new java.io.UncheckedIOException(failure); }
        return SyntheticJar.jarWithEntries(dir.resolve("broken"), entries, Map.of("PDK-API-Version", "1.3.5"));
    }

    /** A jar with a plain class and no {@code @TapConnectorClass} anywhere — not a connector artifact. */
    static Path jarWithoutConnectorClass(Path dir) {
        return SyntheticJar.compileToJar(dir, "synthetic.NotAConnector",
                "package synthetic; public class NotAConnector {}");
    }

    /** An annotated connector whose {@code @TapConnectorClass} names a spec the jar does not contain. */
    static Path annotatedConnectorMissingSpec(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"absent-spec.json\")"
                + "public class GhostConnector implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.GhostConnector", src,
                Map.of(), // the annotation names a spec, but none is packaged
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /** One jar carrying two unrelated annotated connectors — an ambiguous artifact for registration. */
    static Path twoDistinctConnectors(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"a-spec.json\")"
                + "public class ConnectorA implements TapConnector {" + INERT_CONNECTOR_BODY + "}"
                + "@TapConnectorClass(\"b-spec.json\")"
                + "class ConnectorB implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.ConnectorA", src,
                Map.of("a-spec.json", "{\"id\":\"a\"}", "b-spec.json", "{\"id\":\"b\"}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /** An annotated connector that registers a read capability — proves an introspected artifact drives
     *  capability derivation, closing the self-scan to capability-derive seam. */
    static Path annotatedEmittingConnector(Path dir) {
        String body = ""
                + "  public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry c) {"
                + "    f.supportBatchRead((context, table, offset, size, consumer) -> {});"
                + "  }"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {}"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { return ConnectionOptions.create(); }"
                + "  public int tableCount(TapConnectionContext c) { return 0; }";
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"reader-spec.json\")"
                + "public class ReaderConnector implements TapConnector {" + body + "}";
        // A registered PDK API version, so the introspected version passes the deriver's level gate.
        return SyntheticJar.compileToJar(dir, "synthetic.ReaderConnector", src,
                Map.of("reader-spec.json", "{\"id\":\"reader\"}"),
                Map.of("PDK-API-Version", "2.0.8"));
    }

    // ---- registrable connectors (drive ConnectorArtifactRegistrar / SeedConnectorSweep) -----------

    /**
     * A registrable connector artifact: one annotated entry class and a spec shaped the way a real
     * connector spec is — the connector id declared under {@code properties.id} — which is the
     * identity registration files the artifact under.
     */
    static Path seedableOrdersConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"orders-spec.json\")"
                + "public class SeedOrders implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.SeedOrders", src,
                Map.of("orders-spec.json", "{\"properties\":{\"id\":\"orders\"}}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /**
     * A second registrable connector declaring the SAME id as {@link #seedableOrdersConnector} but with
     * different bytes (a distinct entry class) — a different artifact competing for one connector id,
     * the register-time conflict the registrar refuses.
     */
    static Path conflictingOrdersConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"orders-spec.json\")"
                + "public class OtherOrders implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.OtherOrders", src,
                Map.of("orders-spec.json", "{\"properties\":{\"id\":\"orders\"}}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /**
     * A registrable connector declaring whichever id the caller names — for driving the acceptance
     * guard across a set of ids rather than one representative.
     *
     * <p>The entry class name is the id with everything that cannot appear in a Java identifier removed,
     * so that ids carrying dashes still compile. That mangling is invisible to the guard, which reads
     * the id from the spec and never from the class.
     */
    static Path seedableConnector(Path dir, String connectorId) {
        String type = "Seed" + connectorId.replaceAll("[^A-Za-z0-9]", "");
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"" + connectorId + "-spec.json\")"
                + "public class " + type + " implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic." + type, src,
                Map.of(connectorId + "-spec.json", "{\"properties\":{\"id\":\"" + connectorId + "\"}}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /**
     * A registrable connector declaring an officially supported id, so it passes the runtime-register
     * guard. Used wherever a test drives the register path itself rather than the guard — post-guard
     * those paths only ever run for an official connector, so an unofficial fixture would exercise a
     * combination production no longer reaches.
     */
    static Path seedableMysqlConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"mysql-spec.json\")"
                + "public class SeedMysql implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.SeedMysql", src,
                Map.of("mysql-spec.json", "{\"properties\":{\"id\":\"mysql\"}}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /**
     * A second artifact declaring the SAME official id as {@link #seedableMysqlConnector} with different
     * bytes — the register-time conflict, reached through the guard rather than short-circuited by it.
     */
    static Path conflictingMysqlConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"mysql-spec.json\")"
                + "public class OtherMysql implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.OtherMysql", src,
                Map.of("mysql-spec.json", "{\"properties\":{\"id\":\"mysql\"}}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /**
     * A second registrable connector declaring an officially supported id, whose manifest declares no
     * PDK API version — the pair to {@link #seedableMysqlConnector} wherever two accepted connectors
     * are needed at once.
     */
    static Path seedableMongodbConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"mongodb-spec.json\")"
                + "public class SeedMongodb implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.SeedMongodb", src,
                Map.of("mongodb-spec.json", "{\"properties\":{\"id\":\"mongodb\"}}"),
                Map.of());
    }

    /** A MongoDB target connector that restores portable string keys through its registered codec. */
    static Path mongoPreviewTarget(Path dir) {
        String register = "codecs.registerFromTapValue(io.tapdata.entity.schema.value.TapStringValue.class, "
                + "value -> new org.bson.types.ObjectId(value.getValue()));"
                + "codecs.registerFromTapValue(io.tapdata.entity.schema.value.TapDateTimeValue.class, "
                + "value -> java.util.Date.from(value.getValue().toInstant()));";
        return SyntheticJar.compileToJar(dir, "synthetic.MongoPreviewTarget",
                source("MongoPreviewTarget", "", register));
    }

    /** A second registrable connector under a distinct id, whose manifest declares no PDK API version. */
    static Path seedablePaymentsConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"payments-spec.json\")"
                + "public class SeedPayments implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.SeedPayments", src,
                Map.of("payments-spec.json", "{\"properties\":{\"id\":\"payments\"}}"),
                Map.of());
    }

    /**
     * A connector whose class scans and links but whose annotation attribute bytes are corrupt: the
     * {@code RuntimeVisibleAnnotations} count is bumped past the bytes the attribute actually holds,
     * so a reflective annotation read fails with an {@code AnnotationFormatError}.
     */
    static Path corruptAnnotationConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"corrupt-spec.json\")"
                + "public class CorruptAnnotation implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        byte[] doctored = bumpAnnotationCount(SyntheticJar.classBytes(dir, "synthetic.CorruptAnnotation", src));
        return SyntheticJar.jarWithEntries(dir,
                Map.of("synthetic/CorruptAnnotation.class", doctored,
                        "corrupt-spec.json", "{\"properties\":{\"id\":\"corrupt\"}}"
                                .getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /**
     * Bumps the count of a one-annotation {@code RuntimeVisibleAnnotations} attribute (attribute
     * length 11, count 1 — the trailing {@code 00 00 00 0B 00 01} pattern) to two, leaving the
     * attribute one whole annotation short. The constant pool and class structure stay valid; only
     * reflective annotation parsing runs off the end. The last match is taken because class-level
     * annotation attributes trail the class file.
     */
    private static byte[] bumpAnnotationCount(byte[] classBytes) {
        byte[] pattern = {0x00, 0x00, 0x00, 0x0B, 0x00, 0x01};
        for (int i = classBytes.length - pattern.length; i >= 0; i--) {
            boolean match = true;
            for (int j = 0; j < pattern.length; j++) {
                if (classBytes[i + j] != pattern[j]) {
                    match = false;
                    break;
                }
            }
            if (match) {
                byte[] doctored = classBytes.clone();
                doctored[i + 5] = 0x02;
                return doctored;
            }
        }
        throw new IllegalStateException("no one-annotation RuntimeVisibleAnnotations attribute found to corrupt");
    }

    /** An annotated connector whose spec resource is not JSON at all — no identity can come off it. */
    static Path unparsableSpecConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"broken-spec.json\")"
                + "public class BrokenSpec implements TapConnector {" + INERT_CONNECTOR_BODY + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.BrokenSpec", src,
                Map.of("broken-spec.json", "{not json"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /** An annotated connector that subclasses an also-annotated base — the variant is the real entry. */
    static Path baseAndVariantConnector(Path dir) {
        String src = SELF_SCAN_IMPORTS
                + "@TapConnectorClass(\"base-spec.json\")"
                + "class BaseConnector implements TapConnector {" + INERT_CONNECTOR_BODY + "}"
                + "@TapConnectorClass(\"variant-spec.json\")"
                + "public class VariantConnector extends BaseConnector {}";
        return SyntheticJar.compileToJar(dir, "synthetic.VariantConnector", src,
                Map.of("base-spec.json", "{\"id\":\"base\"}", "variant-spec.json", "{\"id\":\"variant\"}"),
                Map.of("PDK-API-Version", "1.3.5"));
    }

    /** The shared scaffold for a data-browser connector: the three read-face functions the caller fills in. */
    private static String readFace(String simpleName, String registerBody) {
        return readFace(simpleName, registerBody,
                "  public void init(TapConnectionContext c) {}"
                        + "  public void stop(TapConnectionContext c) {}");
    }

    /**
     * A data-browser connector that appends every {@code init} and {@code stop} it is driven through to
     * the file named by the {@code synthetic.marker} system property. Counting these from the outside
     * needs a channel that outlives one connector's isolated class loader — a static counter inside the
     * connector is reset by every fresh load, which is exactly the thing under test — and a file read
     * back by the test is that channel.
     */
    static Path lifecycleRecordingSource(Path dir) {
        String register = "functions.supportGetTableNamesFunction((c, batchSize, consumer) -> {"
                + "  List<String> names = new ArrayList<>(); names.add(\"orders\"); consumer.accept(names);"
                + "});";
        String lifecycle = ""
                + "  public void init(TapConnectionContext c) { mark(\"init\"); }"
                + "  public void stop(TapConnectionContext c) { mark(\"stop\"); }"
                + "  private static void mark(String what) {"
                + "    try {"
                + "      java.nio.file.Files.writeString("
                + "        java.nio.file.Path.of(System.getProperty(\"synthetic.marker\")), what + \"\\n\","
                + "        java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);"
                + "    } catch (java.io.IOException e) { throw new RuntimeException(e); }"
                + "  }";
        return SyntheticJar.compileToJar(dir, "synthetic.LifecycleRecording",
                readFace("LifecycleRecording", register, lifecycle));
    }

    private static String readFace(String simpleName, String registerBody, String lifecycleBody) {
        return ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.ExecuteResult;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.pdk.apis.functions.connection.TableInfo;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.function.Consumer;"
                + "public class " + simpleName + " implements TapConnector {"
                + "  public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {"
                + registerBody
                + "  }"
                + lifecycleBody
                + "  public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> s) {}"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) { return ConnectionOptions.create(); }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "}";
    }

    /**
     * A data-browser connector registering all three read-face functions, each shaped after the real
     * mongodb connector's own behaviour: table names arrive in more than one consumer batch, query
     * results arrive in more than one {@code ExecuteResult}, and the query fills a missing
     * {@code database} into the caller's own params map — so a caller that passes an immutable map
     * fails here exactly as it would there. The query echoes what it was handed back as rows, so a
     * test can assert on the request the drive assembled.
     *
     * <p>The {@code database} echo is captured <em>before</em> the connector fills its own in, and the
     * fill stays unconditional. Both halves are load-bearing: reading the param after the fill would
     * report the connector's value whatever the caller sent, and making the fill conditional would take
     * the write away from the one test that proves the map is writable.
     */
    static Path readFaceSource(Path dir) {
        String register = ""
                + "functions.supportGetTableNamesFunction((c, batchSize, consumer) -> {"
                + "  List<String> first = new ArrayList<>(); first.add(\"orders\"); consumer.accept(first);"
                + "  List<String> second = new ArrayList<>(); second.add(\"shipments\"); consumer.accept(second);"
                + "});"
                + "functions.supportGetTableInfoFunction((c, table) ->"
                + "  TableInfo.create().numOfRows(512L).storageSize(4096L).avgObjSize(8L));"
                + "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  Map<String,Object> params = command.getParams();"
                // Sentinels rather than null: the echo travels back as a row value, and a null one is
                // indistinguishable from "no such echo" at the far end. Absent and present-but-null are
                // kept apart because they are different mistakes -- the second one also defeats the fill
                // below, so a caller that sends null is worse off than one that sends nothing.
                + "  Object arrivedDatabase = params.get(\"database\") != null ? params.get(\"database\")"
                + "    : (params.containsKey(\"database\") ? \"<sent-but-null>\" : \"<none-was-sent>\");"
                + "  params.put(\"database\", \"filled-in-by-the-connector\");"
                + "  Map<String,Object> first = new LinkedHashMap<>();"
                + "  first.put(\"echoed\", \"command\"); first.put(\"value\", command.getCommand());"
                + "  List<Map<String,Object>> batch1 = new ArrayList<>(); batch1.add(first);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch1));"
                + "  Map<String,Object> second = new LinkedHashMap<>();"
                + "  second.put(\"echoed\", \"collection\"); second.put(\"value\", params.get(\"collection\"));"
                + "  List<Map<String,Object>> batch2 = new ArrayList<>(); batch2.add(second);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch2));"
                + "  Map<String,Object> third = new LinkedHashMap<>();"
                + "  third.put(\"echoed\", \"database-as-it-arrived\"); third.put(\"value\", arrivedDatabase);"
                + "  List<Map<String,Object>> batch3 = new ArrayList<>(); batch3.add(third);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch3));"
                // Same sentinel treatment as the database above, and for the same reason: a request that
                // asks for no order must leave the key out entirely, because a connector reads a present
                // sort and an absent one differently.
                + "  Object arrivedSort = params.containsKey(\"sort\") ? params.get(\"sort\")"
                + "    : \"<none-was-sent>\";"
                + "  Map<String,Object> fourth = new LinkedHashMap<>();"
                + "  fourth.put(\"echoed\", \"sort\"); fourth.put(\"value\", arrivedSort);"
                + "  List<Map<String,Object>> batch4 = new ArrayList<>(); batch4.add(fourth);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch4));"
                // The filter arrives already in this connector's own dialect: the seam above carries a
                // neutral vocabulary, and what a test needs to see is what the translation produced.
                + "  Map<String,Object> fifth = new LinkedHashMap<>();"
                + "  fifth.put(\"echoed\", \"filter\"); fifth.put(\"value\", params.get(\"filter\"));"
                + "  List<Map<String,Object>> batch5 = new ArrayList<>(); batch5.add(fifth);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch5));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.ReadFace", readFace("ReadFace", register));
    }

    /**
     * A query face whose one row holds values no JSON writer knows, at three depths — the same shapes
     * and the same stand-in the follow face uses, so the two faces can be asked the same question and
     * their answers compared. A document store's own key arrives from its driver as an object, and it
     * reaches this face through a different call than the one the follow face uses.
     *
     * <p>The plain values beside them discriminate the same way they do there: rendering every value as
     * text would satisfy "the driver object became a string" while turning a number into one.
     */
    static Path opaqueQuerySource(Path dir) {
        String opaque = "java.util.UUID.fromString(\"00000000-0000-0000-0000-00000000002a\")";
        String register = ""
                + "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  Map<String,Object> r = new LinkedHashMap<>();"
                + "  r.put(\"id\", 7);"
                + "  r.put(\"flag\", Boolean.TRUE);"
                + "  r.put(\"name\", \"row-7\");"
                + "  r.put(\"key\", " + opaque + ");"
                + "  Map<String,Object> nested = new LinkedHashMap<>();"
                + "  nested.put(\"ref\", " + opaque + ");"
                + "  r.put(\"meta\", nested);"
                + "  List<Object> refs = new ArrayList<>();"
                + "  refs.add(" + opaque + ");"
                + "  r.put(\"refs\", refs);"
                + "  List<Map<String,Object>> batch = new ArrayList<>(); batch.add(r);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.OpaqueQuery", readFace("OpaqueQuery", register));
    }

    /**
     * A data-browser connector holding {@code held} rows, whose query honours the limit it is given and
     * whose {@code getTableInfo} reports that same count. Honouring the limit is what makes "is there
     * more" observable at all: a connector that ignored it would answer every read with the whole
     * collection and no bound could be told apart from any other.
     */
    static Path boundedQuerySource(Path dir, int held) {
        String register = "functions.supportGetTableInfoFunction((c, table) ->"
                + "  TableInfo.create().numOfRows(" + held + "L).storageSize(4096L).avgObjSize(8L));"
                + boundedQuery(held);
        return SyntheticJar.compileToJar(dir, "synthetic.BoundedQuery", readFace("BoundedQuery", register));
    }

    /**
     * The same bounded query with no {@code getTableInfo} registered — the shape of a connector that
     * can serve a read but cannot say how much it holds. Reachable: which functions a connector offers
     * is a property of the connector, not of the request.
     */
    static Path unreportedSizeQuerySource(Path dir, int held) {
        return SyntheticJar.compileToJar(dir, "synthetic.UnreportedSizeQuery",
                readFace("UnreportedSizeQuery", boundedQuery(held)));
    }

    private static String boundedQuery(int held) {
        return "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  int limit = ((Number) command.getParams().get(\"limit\")).intValue();"
                + "  int emitted = Math.min(" + held + ", limit);"
                + "  List<Map<String,Object>> batch = new ArrayList<>();"
                + "  for (int i = 0; i < emitted; i++) {"
                + "    Map<String,Object> row = new LinkedHashMap<>(); row.put(\"n\", i); batch.add(row);"
                + "  }"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch));"
                + "});";
    }

    /**
     * A data-browser connector whose query gives up part way through and returns as if it had not.
     * It emits one batch, then interrupts the thread it is running on — which is precisely the state
     * that makes a real connector's read loop stop: the loop asks whether it is still alive between
     * batches, and a connector reads that as "started and not interrupted". Nothing throws, nothing is
     * reported through the result, and the rows already accumulated are dropped. What arrives at the
     * bridge is a short answer that looks exactly like a small collection.
     */
    static Path abandoningQuerySource(Path dir) {
        String register = "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  Map<String,Object> row = new LinkedHashMap<>(); row.put(\"n\", 0);"
                + "  List<Map<String,Object>> batch = new ArrayList<>(); batch.add(row);"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>().result(batch));"
                + "  Thread.currentThread().interrupt();"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.AbandoningQuery",
                readFace("AbandoningQuery", register));
    }

    /** A data-browser connector whose query reports its failure through {@code ExecuteResult.error}. */
    static Path erroringQuerySource(Path dir) {
        String register = "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  consumer.accept(new ExecuteResult<List<Map<String,Object>>>()"
                + "    .error(new RuntimeException(\"query boom\")));"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.ErroringQuery", readFace("ErroringQuery", register));
    }

    /** A data-browser connector whose query throws out of the function itself. */
    static Path throwingQuerySource(Path dir) {
        String register = "functions.supportExecuteCommandFunction((c, command, consumer) -> {"
                + "  throw new RuntimeException(\"execute boom\");"
                + "});";
        return SyntheticJar.compileToJar(dir, "synthetic.ThrowingQuery", readFace("ThrowingQuery", register));
    }

    /** A finite-query source with composite-key matches and a query limit that it honors. */
    static Path exactTupleQuerySource(Path dir) {
        String source = ""
                + "package synthetic;"
                + "import io.tapdata.pdk.apis.TapConnector;"
                + "import io.tapdata.pdk.apis.functions.ConnectorFunctions;"
                + "import io.tapdata.entity.codec.TapCodecsRegistry;"
                + "import io.tapdata.pdk.apis.context.TapConnectionContext;"
                + "import io.tapdata.pdk.apis.entity.ConnectionOptions;"
                + "import io.tapdata.pdk.apis.entity.TestItem;"
                + "import io.tapdata.pdk.apis.entity.FilterResults;"
                + "import io.tapdata.entity.schema.TapTable;"
                + "import io.tapdata.entity.schema.TapField;"
                + "import java.util.ArrayList;"
                + "import java.util.LinkedHashMap;"
                + "import java.util.List;"
                + "import java.util.Map;"
                + "import java.util.Objects;"
                + "import java.util.function.Consumer;"
                + "public class ExactTupleQuery implements TapConnector {"
                + "  public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry codecs) {"
                + "    f.supportQueryByAdvanceFilter((c, filter, table, consumer) -> {"
                + "      List<Map<String,Object>> matches = new ArrayList<>();"
                + "      for (Map<String,Object> row : rows()) {"
                + "        boolean match = filter.getMatch() == null || filter.getMatch().entrySet().stream()"
                + "          .allMatch(entry -> Objects.equals(row.get(entry.getKey()), entry.getValue()));"
                + "        if (match) matches.add(row);"
                + "      }"
                + "      int limit = filter.getLimit() == null ? Integer.MAX_VALUE : filter.getLimit();"
                + "      if (matches.size() > limit) matches = new ArrayList<>(matches.subList(0, limit));"
                + "      FilterResults results = new FilterResults(); results.setResults(matches); consumer.accept(results);"
                + "    });"
                + "  }"
                + "  private List<Map<String,Object>> rows() {"
                + "    List<Map<String,Object>> rows = new ArrayList<>();"
                + "    rows.add(row(1, 1, \"a\")); rows.add(row(1, 2, \"cross-a\"));"
                + "    rows.add(row(2, 1, \"cross-b\")); rows.add(row(2, 2, \"b\"));"
                + "    return rows;"
                + "  }"
                + "  private Map<String,Object> row(int tenant, int order, String value) {"
                + "    Map<String,Object> row = new LinkedHashMap<>(); row.put(\"tenant_id\", tenant);"
                + "    row.put(\"order_id\", order); row.put(\"value\", value); return row;"
                + "  }"
                + "  public void init(TapConnectionContext c) {}"
                + "  public void stop(TapConnectionContext c) {}"
                + "  public void discoverSchema(TapConnectionContext c, List<String> names, int limit, Consumer<List<TapTable>> sink) {"
                + "    TapTable table = new TapTable(\"t1\");"
                + "    table.add(new TapField(\"tenant_id\", \"int\").isPrimaryKey(true));"
                + "    table.add(new TapField(\"order_id\", \"int\").isPrimaryKey(true));"
                + "    table.add(new TapField(\"value\", \"string\"));"
                + "    sink.accept(List.of(table));"
                + "  }"
                + "  public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> sink) {"
                + "    sink.accept(new TestItem(\"ping\", TestItem.RESULT_SUCCESSFULLY)); return ConnectionOptions.create();"
                + "  }"
                + "  public int tableCount(TapConnectionContext c) { return 1; }"
                + "}";
        return SyntheticJar.compileToJar(dir, "synthetic.ExactTupleQuery", source);
    }

    static Path boundedQuerySource(Path dir, String mode) {
        String query = switch (mode) {
            case "throw" -> "throw new IllegalStateException(\"query failed\");";
            case "null-result" -> "consumer.accept(null);";
            case "empty-results" -> "io.tapdata.pdk.apis.entity.FilterResults r = "
                    + "new io.tapdata.pdk.apis.entity.FilterResults(); consumer.accept(r);";
            case "null-row" -> "java.util.List<java.util.Map<String,Object>> rows = new java.util.ArrayList<>(); "
                    + "rows.add(null); io.tapdata.pdk.apis.entity.FilterResults r = "
                    + "new io.tapdata.pdk.apis.entity.FilterResults(); r.setResults(rows); consumer.accept(r);";
            case "null-field" -> "java.util.Map<String,Object> row = new java.util.LinkedHashMap<>(); "
                    + "row.put(null, 1); io.tapdata.pdk.apis.entity.FilterResults r = "
                    + "new io.tapdata.pdk.apis.entity.FilterResults(); r.setResults(java.util.List.of(row)); "
                    + "consumer.accept(r);";
            case "reported-error" -> "io.tapdata.pdk.apis.entity.FilterResults r = "
                    + "new io.tapdata.pdk.apis.entity.FilterResults(); "
                    + "r.setError(new IllegalStateException(\"reported query failure\")); consumer.accept(r);";
            default -> throw new IllegalArgumentException("unsupported bounded query mode: " + mode);
        };
        String register = "functions.supportQueryByAdvanceFilter((context, filter, table, consumer) -> {"
                + query + "});";
        String className = "BoundedQuery" + mode.replace('-', '_');
        return SyntheticJar.compileToJar(dir, "synthetic." + className,
                source(className, "", register));
    }
}
