package io.tapstate.cli;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;

import io.tapstate.core.lifecycle.PipelineStateHolding;
import io.tapstate.core.lifecycle.PipelineStateInventory;
import io.tapstate.core.model.canonical.CanonicalHash;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import picocli.CommandLine;

import java.io.IOException;
import java.io.ByteArrayOutputStream;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The offline REPL's line dispatch: builtins (help / exit / quit), blank-line tolerance, quote-aware
 * tokenization, and routing every other line through the same verb table the one-shot mode uses.
 * The JLine read loop itself is not unit-tested; {@link Repl#dispatch} is the testable seam.
 */
class ReplTest {

    /**
     * A hash the server sent and nothing local could have produced. The precondition the CLI sends must
     * be this exact value: it is taken over the resource's structure, so a client holding only the
     * canonical bytes beside it cannot derive it, and one that tried would send something the server has
     * never stored — refused on every request, with the canonical text sitting right there looking right.
     */
    private static final String STORED_HASH = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    private static final UUID TEST_CONTEXT_ID =
            UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
    private static final UUID TEST_AUTH_REF =
            UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");

    private static byte[] completeConnectorJar() {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (JarOutputStream jar = new JarOutputStream(bytes)) {
                jar.putNextEntry(new JarEntry("connector.txt"));
                jar.write("connector".getBytes());
                jar.closeEntry();
            }
            return bytes.toByteArray();
        } catch (IOException failed) {
            throw new AssertionError("could not create the connector jar fixture", failed);
        }
    }

    private static ResolvedContext.Named namedContext(URI seed) {
        return new ResolvedContext.Named(
                "dev",
                new ContextDefinition(TEST_CONTEXT_ID, List.of(seed), new ContextTls(true), TEST_AUTH_REF),
                ResolvedContext.Source.EXPLICIT);
    }

    private static LoginOutcome.Success persistentLogin(
            Instant now, String issuer, String principal, String sessionToken) {
        return new LoginOutcome.Success(
                "jwt-" + principal,
                now.plusSeconds(900),
                issuer,
                principal,
                List.of("read"),
                sessionToken,
                now.plusSeconds(3600),
                now.plusSeconds(7200));
    }

    private record Harness(Repl repl, StringWriter sink) {
    }

    /** Gives a fake control plane the stop seam a person uses, so it can model a stopped stream. */
    private static Harness wired(Repl repl, StringWriter sink, ControlPlaneClient controlPlane) {
        if (controlPlane instanceof FakeControlPlane fake) {
            fake.stopStreams = repl::cancelStream;
        }
        return new Harness(repl, sink);
    }

    private static Harness harness() {
        return harness(Path.of("tap-work"));
    }

    private static Harness harness(Path workdir) {
        CommandLine cl = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter pw = new PrintWriter(sink);
        cl.setOut(pw);
        cl.setErr(pw);
        return new Harness(new Repl(cl, workdir), sink);
    }

    private static Harness harness(Path workdir, ControlPlaneClient controlPlane) {
        CommandLine cl = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter pw = new PrintWriter(sink);
        cl.setOut(pw);
        cl.setErr(pw);
        return wired(new Repl(cl, workdir, controlPlane), sink, controlPlane);
    }

    private static Harness harness(Path workdir, ControlPlaneClient controlPlane, Prompter prompter) {
        CommandLine cl = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter pw = new PrintWriter(sink);
        cl.setOut(pw);
        cl.setErr(pw);
        return wired(new Repl(cl, workdir, controlPlane, prompter), sink, controlPlane);
    }

    /** A harness whose interpolation environment is the given map rather than the real process's. */
    private static Harness harness(Path workdir, ControlPlaneClient controlPlane, Prompter prompter,
                                   Map<String, String> env) {
        CommandLine cl = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter pw = new PrintWriter(sink);
        cl.setOut(pw);
        cl.setErr(pw);
        return wired(new Repl(cl, workdir, controlPlane, prompter, env::get), sink, controlPlane);
    }

    @Test
    void upHelpIsHandledByTheSessionDispatcher() {
        Harness h = harness();

        assertThat(Repl.isOnlineVerb("up")).isTrue();
        assertThat(h.repl().dispatch(List.of("up", "--help"))).isTrue();
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_OK);
        assertThat(h.sink().toString()).contains("Stages, in order: preflight");
    }

    /**
     * A network-free stand-in that answers healthy only for the given base URLs and records probes. The
     * connected verbs return their canned outcome when the target base is healthy and {@link
     * ApplyOutcome.Unreachable}-style unreachable when it is not — so a test can knock the landing node
     * down and exercise the failover-and-retry path with the same fake.
     */
    private static final class FakeControlPlane implements ControlPlaneClient {
        private final Set<URI> healthy;
        final List<String> events = new ArrayList<>();
        final List<URI> probed = new ArrayList<>();
        final List<URI> discovered = new ArrayList<>();
        final Map<URI, String> clusterIds = new HashMap<>();
        /** What the server answers when asked its version; null is a server that does not say. */
        String serverVersion;
        /** The grammars it accepts and the schema version of its store; null in either is a server
         * that does not say, which is not the same as a server that reports none. */
        List<String> dslVersions;
        Integer dataVersion;
        /** The canned login outcome and a log of the login calls made ({@code user:pass@base}). */
        LoginOutcome loginOutcome = new LoginOutcome.Unreachable();
        final List<String> loginCalls = new ArrayList<>();
        SessionExchangeOutcome exchangeOutcome = new SessionExchangeOutcome.Unreachable();
        SessionLogoutOutcome logoutOutcome = new SessionLogoutOutcome.Unreachable();
        final List<String> sessionCalls = new ArrayList<>();
        Runnable beforeLogoutResult = () -> { };

        TokenCreateOutcome tokenCreateOutcome = new TokenCreateOutcome.Unreachable();
        TokenListOutcome tokenListOutcome = new TokenListOutcome.Unreachable();
        TokenRevokeOutcome tokenRevokeOutcome = new TokenRevokeOutcome.Unreachable();
        final List<String> tokenCalls = new ArrayList<>();

        /** The canned connected-verb outcomes (used when the target base is healthy) and their call logs. */
        ApplyOutcome applyOutcome = new ApplyOutcome.Unreachable();
        GetOutcome getOutcome = new GetOutcome.Unreachable();
        ConnectionSettingsOutcome connectionSettingsOutcome;
        DeleteOutcome deleteOutcome = new DeleteOutcome.Unreachable();
        /** Every removal asked for, as {@code credential@base/id#hash} — the hash is what the tests pin. */
        final List<String> deleteCalls = new ArrayList<>();
        ListOutcome listOutcome = new ListOutcome.Unreachable();
        ConnectionTestOutcome testOutcome = new ConnectionTestOutcome.Unreachable();
        ConnectionTestResultOutcome testResultOutcome = new ConnectionTestResultOutcome.Unreachable();
        ConnectionDiscoverSchemaOutcome discoverSchemaOutcome = new ConnectionDiscoverSchemaOutcome.Unreachable();
        ConnectionSchemaOutcome schemaOutcome = new ConnectionSchemaOutcome.Unreachable();
        Optional<ConnectorRegisterOutcome> downloadOutcome = Optional.empty();
        final List<String> downloadCalls = new ArrayList<>();
        ConnectorRegisterOutcome registerOutcome = new ConnectorRegisterOutcome.Unreachable();
        /** Per-artifact register outcomes keyed by artifact byte length (for batch/directory tests); falls back to {@link #registerOutcome}. */
        final Map<Integer, ConnectorRegisterOutcome> registerOutcomeByLength = new HashMap<>();
        java.util.function.IntConsumer beforeRegisterResult = ignored -> { };
        ConnectorListOutcome connectorListOutcome = new ConnectorListOutcome.Unreachable();
        /** The canned derived-schema answer, and every call as {@code read|accept credential@base/id}. */
        DerivedSchemaOutcome derivedSchemaOutcome = new DerivedSchemaOutcome.Unreachable();
        final List<String> derivedSchemaCalls = new ArrayList<>();
        /** One answer per page asked for, in order; the last one stays. */
        final java.util.ArrayDeque<AggregateCheckOutcome> aggregateOutcomes = new java.util.ArrayDeque<>();
        final List<String> aggregateCalls = new ArrayList<>();
        LifecycleOutcome lifecycleOutcome = new LifecycleOutcome.Unreachable();
        /**
         * Per-verb outcomes, falling back to {@link #lifecycleOutcome}. A composed verb drives
         * several of these in one go, and its interesting cases are the ones where they answer
         * differently -- a pause that goes through and a resume that is refused is the whole of
         * what "the definition changed under the run" looks like from here.
         */
        final Map<String, LifecycleOutcome> lifecycleOutcomeByVerb = new HashMap<>();
        /**
         * What successive starts answer, in order; the last one sticks. Empty, a start is the lifecycle verb
         * it always was, answered from {@link #lifecycleOutcomeByVerb} with no start checks in it -- which is
         * what a server released before start checks answers.
         */
        final Deque<StartAttempt> startAttempts = new ArrayDeque<>();
        /** Every start sent, as {@code <pipeline> [<finding>=<action>, ...]}, plus {@code ifMatch=<hash>} when set. */
        final List<String> startCalls = new ArrayList<>();
        /**
         * Answers each start from the answers it carries, the way a server with start checks does; when set it
         * decides every start a healthy member gets, and {@link #startAttempts} is not read.
         */
        java.util.function.Function<List<StartDecision>, StartAttempt> startResponder;
        /** What a read of the start checks answers, by intent; an intent with none is a server without them. */
        final Map<String, StartChecksOutcome> startChecksByIntent = new HashMap<>();
        /** Every read of the start checks, as {@code <intent> <pipeline>}. */
        final List<String> startCheckReads = new ArrayList<>();
        StatusOutcome statusOutcome = new StatusOutcome.Unreachable();
        /**
         * The states successive status reads answer, in order; the last one sticks. A single value
         * cannot express what a pipeline being paused looks like -- it is running, then it is not --
         * and a verb that waits for that transition is unaskable without it.
         */
        final Deque<StatusOutcome> statusOutcomes = new ArrayDeque<>();
        MetricsOutcome metricsOutcome = new MetricsOutcome.Unreachable();
        HistoryOutcome historyOutcome = new HistoryOutcome.Unreachable();
        ExplainOutcome explainOutcome;
        /** The readings successive metrics reads answer, in order; the last one sticks, as for status. */
        final Deque<MetricsOutcome> metricsOutcomes = new ArrayDeque<>();
        /** How long each metrics read takes to answer -- a slow wire, for a case about whose clock a rate is over. */
        long metricsDelayMillis;
        PositionOutcome positionOutcome = new PositionOutcome.Unreachable();
        SnapshotOutcome snapshotOutcome = new SnapshotOutcome.Unreachable();
        LogsOutcome logsOutcome = new LogsOutcome.Unreachable();
        /** The states a watch stream feeds, and the line batches a follow stream feeds, in order. */
        List<String> watchStates = List.of();
        String streamRefusalCode;
        /** The coded reason carried alongside every emitted watch state, when a test needs one. */
        String watchFailureCode;
        String watchFailureMessage;
        Map<String, Object> watchDiagnostic = Map.of();
        List<List<RemoteLogLine>> followBatches = List.of();
        final List<String> applyCalls = new ArrayList<>();
        /** The drafts each apply carried, kept whole: what reaches the wire is the thing under test. */
        final List<List<LocalDraft>> appliedDrafts = new ArrayList<>();
        final List<String> getCalls = new ArrayList<>();
        final List<String> listCalls = new ArrayList<>();
        final List<String> testCalls = new ArrayList<>();
        final List<String> testResultCalls = new ArrayList<>();
        final List<String> discoverSchemaCalls = new ArrayList<>();
        final List<String> schemaCalls = new ArrayList<>();
        final List<String> registerCalls = new ArrayList<>();
        final List<String> connectorListCalls = new ArrayList<>();
        final List<String> lifecycleCalls = new ArrayList<>();
        final List<String> statusCalls = new ArrayList<>();
        final List<String> metricsCalls = new ArrayList<>();
        final List<String> historyCalls = new ArrayList<>();
        final List<String> explainCalls = new ArrayList<>();
        HistoryRequest lastHistoryRequest;
        final List<String> positionCalls = new ArrayList<>();
        final List<String> positionBodies = new ArrayList<>();
        final List<String> snapshotCalls = new ArrayList<>();
        final List<String> logsCalls = new ArrayList<>();
        final List<String> watchCalls = new ArrayList<>();
        final List<String> followCalls = new ArrayList<>();

        /** The canned read-shell outcomes, the calls made, and the request the last read carried. */
        DataBrowserOutcome.Collections collectionsOutcome = new DataBrowserOutcome.Collections.Unreachable();
        DataBrowserOutcome.Stats statsOutcome = new DataBrowserOutcome.Stats.Unreachable();
        DataBrowserOutcome.Find findOutcome = new DataBrowserOutcome.Find.Unreachable();
        final List<String> dataBrowserCalls = new ArrayList<>();

        /** Changes the fake streams to a follow, delivered in order before the stream ends. */
        final List<TailChange> tailFrames = new ArrayList<>();

        /** A refusal the follow ends with, or null when it ends because the caller stopped it. */
        String tailRefusal;

        @Override
        public String tail(URI baseUrl, String credential, String sourceId, String collection,
                           Object filter, TailStream sink, java.util.function.BooleanSupplier stop) {
            dataBrowserCalls.add("tail " + sourceId + "." + collection + " filter=" + filter);
            tailFrames.forEach(sink::change);
            endOfAttach();
            return tailRefusal;
        }
        Object lastFindFilter;
        DataBrowserCall.Order lastFindSort;
        Integer lastFindLimit;

        FakeControlPlane(URI... healthy) {
            this.healthy = new LinkedHashSet<>(List.of(healthy));
        }

        /**
         * How a stream ends. The two are not the same ending and the CLI has to tell them apart: a
         * user stopping a watch is how it is meant to end, while a connection going away is a member
         * this session has to move off. The double used to answer both by returning, which is what
         * let "the node stopped serving this stream" read as "the user is done watching".
         */
        enum StreamEnding {
            STOPPED,
            DROPPED
        }

        /** How each attach ends, in order; the last entry repeats. Default: the user stopped it. */
        final List<StreamEnding> streamEndings = new ArrayList<>(List.of(StreamEnding.STOPPED));

        /** Wired to the repl's Ctrl-C seam, so a stop is modelled the way a person performs one. */
        Runnable stopStreams = () -> { };

        private int attaches;

        /** Ends one attach the way this case asked for; each stream then answers with its own refusal. */
        private void endOfAttach() {
            StreamEnding ending = streamEndings.get(Math.min(attaches, streamEndings.size() - 1));
            attaches++;
            if (ending == StreamEnding.STOPPED) {
                stopStreams.run();
            }
        }

        @Override
        public boolean isHealthy(URI baseUrl) {
            probed.add(baseUrl);
            return healthy.contains(baseUrl);
        }

        @Override
        public DiscoveryOutcome discover(URI baseUrl) {
            events.add("discover " + baseUrl);
            discovered.add(baseUrl);
            String clusterId = clusterIds.getOrDefault(baseUrl, "test-cluster");
            return healthy.contains(baseUrl)
                    ? new DiscoveryOutcome.Discovered("urn:tapstate:cluster:" + clusterId, clusterId,
                            "tapstate/v1", List.of("password", "machine_token"))
                    : new DiscoveryOutcome.Unreachable();
        }

        /** Replaces the reachable set, so a test can knock a landing node down mid-session. */
        void setHealthy(URI... urls) {
            healthy.clear();
            healthy.addAll(List.of(urls));
        }

        @Override
        public String serverVersion(URI baseUrl) {
            return healthy.contains(baseUrl) ? serverVersion : null;
        }

        @Override
        public ServerVersion serverVersionDetail(URI baseUrl) {
            return healthy.contains(baseUrl) && serverVersion != null
                    ? new ServerVersion(serverVersion, dslVersions, dataVersion)
                    : null;
        }

        @Override
        public LoginOutcome login(URI baseUrl, String username, String password) {
            events.add("login " + baseUrl);
            loginCalls.add(username + ":" + password + "@" + baseUrl);
            return loginOutcome;
        }

        @Override
        public LoginOutcome login(URI baseUrl, String username, String password, boolean createSession) {
            events.add("login " + baseUrl);
            loginCalls.add(username + ":" + password + "@" + baseUrl + " persistent=" + createSession);
            return loginOutcome;
        }

        @Override
        public SessionExchangeOutcome exchangeSession(URI baseUrl, String sessionToken) {
            events.add("exchange " + baseUrl);
            sessionCalls.add("exchange " + sessionToken + "@" + baseUrl);
            return exchangeOutcome;
        }

        @Override
        public SessionLogoutOutcome logoutSession(URI baseUrl, String sessionToken) {
            events.add("logout " + baseUrl);
            sessionCalls.add("logout " + sessionToken + "@" + baseUrl);
            beforeLogoutResult.run();
            return logoutOutcome;
        }

        @Override
        public DataBrowserOutcome.Collections collections(URI baseUrl, String credential, String sourceId) {
            dataBrowserCalls.add("collections " + sourceId);
            return healthy.contains(baseUrl)
                    ? collectionsOutcome : new DataBrowserOutcome.Collections.Unreachable();
        }

        @Override
        public DataBrowserOutcome.Stats stats(
                URI baseUrl, String credential, String sourceId, String collection) {
            dataBrowserCalls.add("stats " + sourceId + "." + collection);
            return healthy.contains(baseUrl) ? statsOutcome : new DataBrowserOutcome.Stats.Unreachable();
        }

        @Override
        public DataBrowserOutcome.Find find(URI baseUrl, String credential, String sourceId,
                                            String collection, Object filter,
                                            DataBrowserCall.Order sort, Integer limit) {
            dataBrowserCalls.add("find " + sourceId + "." + collection
                    + " filter=" + filter + " sort=" + sort + " limit=" + limit);
            lastFindFilter = filter;
            lastFindSort = sort;
            lastFindLimit = limit;
            return healthy.contains(baseUrl) ? findOutcome : new DataBrowserOutcome.Find.Unreachable();
        }

        @Override
        public TokenCreateOutcome tokenCreate(URI baseUrl, String credential, String scope) {
            tokenCalls.add("create " + scope + " " + credential + "@" + baseUrl);
            return healthy.contains(baseUrl) ? tokenCreateOutcome : new TokenCreateOutcome.Unreachable();
        }

        @Override
        public TokenListOutcome tokenList(URI baseUrl, String credential) {
            tokenCalls.add("list " + credential + "@" + baseUrl);
            return healthy.contains(baseUrl) ? tokenListOutcome : new TokenListOutcome.Unreachable();
        }

        @Override
        public TokenRevokeOutcome tokenRevoke(URI baseUrl, String credential, String tokenId) {
            tokenCalls.add("revoke " + tokenId + " " + credential + "@" + baseUrl);
            return healthy.contains(baseUrl) ? tokenRevokeOutcome : new TokenRevokeOutcome.Unreachable();
        }

        @Override
        public ApplyOutcome apply(URI baseUrl, String credential, List<LocalDraft> drafts) {
            applyCalls.add(credential + "@" + baseUrl + " x" + drafts.size());
            appliedDrafts.add(List.copyOf(drafts));
            return healthy.contains(baseUrl) ? applyOutcome : new ApplyOutcome.Unreachable();
        }

        @Override
        public GetOutcome get(URI baseUrl, String credential, String id) {
            getCalls.add(credential + "@" + baseUrl + "/" + id);
            return healthy.contains(baseUrl) ? getOutcome : new GetOutcome.Unreachable();
        }

        @Override
        public ConnectionSettingsOutcome connectionSettings(URI baseUrl, String credential, String id) {
            if (!healthy.contains(baseUrl)) return new ConnectionSettingsOutcome.Unreachable();
            if (connectionSettingsOutcome != null) return connectionSettingsOutcome;
            // Legacy fixtures already carry the complete Source. The production transport instead
            // obtains the protected config from the dedicated Source endpoint.
            if (getOutcome instanceof GetOutcome.Found found
                    && new io.tapstate.core.dsl.DslParser().parse(found.artifact().canonicalForm())
                    instanceof io.tapstate.core.model.SourceResource source) {
                return new ConnectionSettingsOutcome.Found(source.connector(), source.config());
            }
            return new ConnectionSettingsOutcome.Unreachable();
        }

        @Override
        public DeleteOutcome delete(URI baseUrl, String credential, String id, String expectedContentHash) {
            deleteCalls.add(credential + "@" + baseUrl + "/" + id + "#" + expectedContentHash);
            return healthy.contains(baseUrl) ? deleteOutcome : new DeleteOutcome.Unreachable();
        }

        @Override
        public ListOutcome list(URI baseUrl, String credential, String kind) {
            events.add("list " + baseUrl);
            listCalls.add(credential + "@" + baseUrl + "?" + kind);
            return healthy.contains(baseUrl) ? listOutcome : new ListOutcome.Unreachable();
        }

        @Override
        public ConnectionTestOutcome test(
                URI baseUrl, String credential, String id, String connectorId, Map<String, Object> settings) {
            testCalls.add(credential + "@" + baseUrl + "/" + id + "[" + connectorId + " " + settings + "]");
            return healthy.contains(baseUrl) ? testOutcome : new ConnectionTestOutcome.Unreachable();
        }

        @Override
        public ConnectionTestResultOutcome testResult(URI baseUrl, String credential, String id) {
            testResultCalls.add(credential + "@" + baseUrl + "/" + id);
            return healthy.contains(baseUrl) ? testResultOutcome : new ConnectionTestResultOutcome.Unreachable();
        }

        @Override
        public ConnectionDiscoverSchemaOutcome discoverSchema(
                URI baseUrl, String credential, String id, String connectorId, Map<String, Object> settings) {
            discoverSchemaCalls.add(credential + "@" + baseUrl + "/" + id + "[" + connectorId + " " + settings + "]");
            return healthy.contains(baseUrl) ? discoverSchemaOutcome : new ConnectionDiscoverSchemaOutcome.Unreachable();
        }

        @Override
        public ConnectionSchemaOutcome schema(URI baseUrl, String credential, String id) {
            schemaCalls.add(credential + "@" + baseUrl + "/" + id);
            return healthy.contains(baseUrl) ? schemaOutcome : new ConnectionSchemaOutcome.Unreachable();
        }

        @Override
        public Optional<ConnectorRegisterOutcome> downloadConnector(URI baseUrl, String credential, String id) {
            downloadCalls.add(id);
            return downloadOutcome;
        }

        @Override
        public ConnectorRegisterOutcome register(URI baseUrl, String credential, byte[] artifact) {
            registerCalls.add(credential + "@" + baseUrl + " x" + artifact.length);
            beforeRegisterResult.accept(artifact.length);
            if (!healthy.contains(baseUrl)) {
                return new ConnectorRegisterOutcome.Unreachable();
            }
            return registerOutcomeByLength.getOrDefault(artifact.length, registerOutcome);
        }

        @Override
        public ConnectorListOutcome connectorList(URI baseUrl, String credential) {
            connectorListCalls.add(credential + "@" + baseUrl);
            return healthy.contains(baseUrl) ? connectorListOutcome : new ConnectorListOutcome.Unreachable();
        }

        @Override
        public LifecycleOutcome lifecycle(
                URI baseUrl, String credential, String pipelineId, String verb, Boolean purgeState) {
            lifecycleCalls.add(credential + "@" + baseUrl + " " + verb + " " + pipelineId
                    + (purgeState == null ? "" : " purgeState=" + purgeState));
            LifecycleOutcome answer = lifecycleOutcomeByVerb.getOrDefault(verb, lifecycleOutcome);
            return healthy.contains(baseUrl) ? answer : new LifecycleOutcome.Unreachable();
        }

        @Override
        public StartAttempt start(URI baseUrl, String credential, String pipelineId, List<StartDecision> decisions,
                String ifMatch) {
            startCalls.add(pipelineId + " " + decisions.stream().map(d -> d.finding() + "=" + d.action()).toList()
                    + (ifMatch == null ? "" : " ifMatch=" + ifMatch));
            if (!healthy.contains(baseUrl) || (startResponder == null && startAttempts.isEmpty())) {
                // the lifecycle verb records the call; a member that is down refuses the connection, so
                // nothing reached it and the start may be sent to another
                StartAttempt answer = ControlPlaneClient.super.start(baseUrl, credential, pipelineId, decisions, ifMatch);
                return healthy.contains(baseUrl) ? answer : new StartAttempt.Unreachable(false);
            }
            lifecycleCalls.add(credential + "@" + baseUrl + " start " + pipelineId);
            if (startResponder != null) {
                return startResponder.apply(decisions);
            }
            return startAttempts.size() == 1 ? startAttempts.peek() : startAttempts.poll();
        }

        @Override
        public StartChecksOutcome startChecks(URI baseUrl, String credential, String pipelineId, String intent) {
            startCheckReads.add(intent + " " + pipelineId);
            if (!healthy.contains(baseUrl)) {
                return new StartChecksOutcome.Unreachable();
            }
            return startChecksByIntent.getOrDefault(intent, new StartChecksOutcome.NotSupported());
        }

        @Override
        public StatusOutcome status(URI baseUrl, String credential, String pipelineId) {
            statusCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            if (!healthy.contains(baseUrl)) {
                return new StatusOutcome.Unreachable();
            }
            if (statusOutcomes.isEmpty()) {
                return statusOutcome;
            }
            // The last one sticks rather than draining: a wait polls an unknown number of times, and a
            // queue that empties would answer the next poll with something nobody scripted.
            return statusOutcomes.size() == 1 ? statusOutcomes.peek() : statusOutcomes.poll();
        }

        @Override
        public AggregateCheckOutcome aggregateCheck(URI baseUrl, String credential, String pipelineId,
                String step, boolean repair, Map<String, String> group, String after) {
            aggregateCalls.add((repair ? "repair " : "check ") + pipelineId + "/" + step + " group=" + group
                    + " after=" + after);
            if (!healthy.contains(baseUrl) || aggregateOutcomes.isEmpty()) {
                return new AggregateCheckOutcome.Unreachable();
            }
            return aggregateOutcomes.size() == 1 ? aggregateOutcomes.peek() : aggregateOutcomes.poll();
        }

        @Override
        public DerivedSchemaOutcome derivedSchema(URI baseUrl, String credential, String pipelineId) {
            derivedSchemaCalls.add("read " + credential + "@" + baseUrl + "/" + pipelineId);
            return healthy.contains(baseUrl)
                    ? derivedSchemaOutcome : new DerivedSchemaOutcome.Unreachable();
        }

        @Override
        public DerivedSchemaOutcome acceptDerivedSchema(
                URI baseUrl, String credential, String pipelineId) {
            derivedSchemaCalls.add("accept " + credential + "@" + baseUrl + "/" + pipelineId);
            return healthy.contains(baseUrl)
                    ? derivedSchemaOutcome : new DerivedSchemaOutcome.Unreachable();
        }

        @Override
        public MetricsOutcome metrics(URI baseUrl, String credential, String pipelineId) {
            metricsCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            if (metricsDelayMillis > 0) {
                try {
                    Thread.sleep(metricsDelayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (!healthy.contains(baseUrl)) {
                return new MetricsOutcome.Unreachable();
            }
            if (metricsOutcomes.isEmpty()) {
                return metricsOutcome;
            }
            return metricsOutcomes.size() == 1 ? metricsOutcomes.peek() : metricsOutcomes.poll();
        }

        @Override
        public HistoryOutcome history(
                URI baseUrl, String credential, String pipelineId, HistoryRequest request) {
            historyCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            lastHistoryRequest = request;
            return healthy.contains(baseUrl) ? historyOutcome : new HistoryOutcome.Unreachable();
        }

        @Override
        public ExplainOutcome explain(URI baseUrl, String credential, String pipelineId) {
            explainCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            if (!healthy.contains(baseUrl)) {
                return new ExplainOutcome.Unreachable();
            }
            if (explainOutcome != null) {
                return explainOutcome;
            }
            StatusOutcome status = statusOutcome;
            if (status instanceof StatusOutcome.Found found) {
                return noMatch(found.pipelineId(), found.state(), found.observedAgeMillis());
            }
            if (status instanceof StatusOutcome.Rejected rejected) {
                return new ExplainOutcome.Rejected(rejected.code(), rejected.message());
            }
            return new ExplainOutcome.Unreachable();
        }

        @Override
        public PositionOutcome position(URI baseUrl, String credential, String pipelineId) {
            positionCalls.add("read " + credential + "@" + baseUrl + "/" + pipelineId);
            return healthy.contains(baseUrl) ? positionOutcome : new PositionOutcome.Unreachable();
        }

        @Override
        public PositionOutcome setPosition(
                URI baseUrl, String credential, String pipelineId, String document) {
            positionCalls.add("write " + credential + "@" + baseUrl + "/" + pipelineId);
            positionBodies.add(document);
            return healthy.contains(baseUrl) ? positionOutcome : new PositionOutcome.Unreachable();
        }

        @Override
        public SnapshotOutcome snapshot(URI baseUrl, String credential, String pipelineId) {
            snapshotCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            return healthy.contains(baseUrl) ? snapshotOutcome : new SnapshotOutcome.Unreachable();
        }

        @Override
        public LogsOutcome logs(URI baseUrl, String credential, String pipelineId) {
            logsCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            return healthy.contains(baseUrl) ? logsOutcome : new LogsOutcome.Unreachable();
        }

        /** What every member answers, which is the same answer: the cluster, not the node reached. */
        ClusterMembersOutcome clusterOutcome =
                new ClusterMembersOutcome.Listed(null, null, List.of(), List.of());

        final List<String> clusterCalls = new ArrayList<>();

        @Override
        public ClusterMembersOutcome clusterMembers(URI baseUrl, String credential) {
            clusterCalls.add(credential + "@" + baseUrl);
            return healthy.contains(baseUrl) ? clusterOutcome : new ClusterMembersOutcome.Unreachable();
        }

        @Override
        public String watchStatus(URI baseUrl, String credential, String pipelineId,
                StatusStream sink, java.util.function.BooleanSupplier stop) {
            watchCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            for (String state : watchStates) {
                if (stop.getAsBoolean()) {
                    return null;
                }
                sink.state(new StatusOutcome.Found(pipelineId, state, watchFailureCode, watchFailureMessage, null, Map.of(), watchDiagnostic));
            }
            endOfAttach();
            return streamRefusalCode;
        }

        @Override
        public String followLogs(URI baseUrl, String credential, String pipelineId,
                LogStream sink, java.util.function.BooleanSupplier stop) {
            followCalls.add(credential + "@" + baseUrl + "/" + pipelineId);
            for (List<RemoteLogLine> batch : followBatches) {
                if (stop.getAsBoolean()) {
                    return null;
                }
                sink.lines(pipelineId, batch);
            }
            endOfAttach();
            return streamRefusalCode;
        }
    }

    /** Copies a classpath workspace tree into {@code dest}, preserving the kind-directory layout. */
    private static void copyWorkspace(String resource, Path dest) throws Exception {
        Path src = Path.of(ReplTest.class.getResource(resource).toURI());
        try (var files = Files.walk(src)) {
            for (Path f : files.toList()) {
                Path target = dest.resolve(src.relativize(f).toString());
                if (Files.isDirectory(f)) {
                    Files.createDirectories(target);
                } else {
                    Files.createDirectories(target.getParent());
                    Files.copy(f, target);
                }
            }
        }
    }

    @Test
    void exitStopsTheLoop() {
        assertThat(harness().repl().dispatch("exit")).isFalse();
    }

    @Test
    void quitStopsTheLoop() {
        assertThat(harness().repl().dispatch("quit")).isFalse();
    }

    @Test
    void blankLineContinuesWithoutOutput() {
        Harness h = harness();
        assertThat(h.repl().dispatch("   ")).isTrue();
        assertThat(h.sink().toString()).isEmpty();
    }

    @Test
    void helpPrintsUsageAndContinues() {
        Harness h = harness();
        assertThat(h.repl().dispatch("help")).isTrue();
        assertThat(h.sink().toString()).contains("validate");
    }

    @Test
    void helpTakesTheNameOfAVerbAndDescribesIt() {
        // bare `help` is a builtin handled here, but `help <verb>` falls through to the command table --
        // where it used to be an unmatched argument answered with a spelling guess. Asking about one verb
        // is the more common question of the two, and it was the one that did not work.
        Harness h = harness();
        assertThat(h.repl().dispatch("help status")).isTrue();
        assertThat(h.sink().toString())
                .contains("Usage: tapstate status")
                .contains(Cli.VERB_HELP.get("status").summary());
    }

    @Test
    void verbsDispatchThroughTheSameTable() {
        Harness h = harness();
        assertThat(h.repl().dispatch("explain")).isTrue();
        assertThat(h.sink().toString()).contains("tapstate/v1");
    }

    @Test
    void structuredOutputFlagIsReachableThroughTheRepl() {
        Harness h = harness();
        // the -o flag and its lower-case enum value travel through the REPL's tokeniser and the
        // shared command table (which enables case-insensitive enum matching)
        assertThat(h.repl().dispatch("explain -o json")).isTrue();
        assertThat(h.sink().toString()).contains("\"path\"").contains("source");
    }

    @Test
    void tokenizeSplitsOnWhitespace() {
        assertThat(Repl.tokenize("  validate   /a/b  ")).containsExactly("validate", "/a/b");
    }

    @Test
    void tokenizeKeepsDoubleQuotedSpacesAsOneWord() {
        assertThat(Repl.tokenize("validate \"my workspace\"")).containsExactly("validate", "my workspace");
    }

    @Test
    void tokenizeKeepsSingleQuotedSpacesAsOneWord() {
        assertThat(Repl.tokenize("a 'b c' d")).containsExactly("a", "b c", "d");
    }

    @Test
    void dispatchHandlesAQuotedPathWithSpacesLikeTheOneShotForm(@TempDir Path base) throws Exception {
        Path spaced = Files.createDirectory(base.resolve("my workspace"));
        copyWorkspace("/ws-valid", spaced);
        Harness h = harness();
        boolean cont = h.repl().dispatch("validate \"" + spaced + "\"");
        assertThat(cont).isTrue();
        assertThat(h.sink().toString()).startsWith("valid:").contains("3 resources");
    }

    @Test
    void tokenizeReturnsEmptyForBlank() {
        assertThat(Repl.tokenize("   ")).isEqualTo(List.of());
    }

    // --- F1d: session-state workspace, -w injection, cd / pwd, prompt -----------------------------

    @Test
    void bareValidateUsesTheSessionWorkspaceRootNotTheProcessDefault() throws Exception {
        // a bare `validate` carries no path and no -w: the seeded session workspace must drive it, so
        // the loader sees ws-valid (the session root), not the process-relative tap-work default
        Path wsRoot = Path.of(ReplTest.class.getResource("/ws-valid").toURI());
        Harness h = harness(wsRoot);
        assertThat(h.repl().dispatch("validate")).isTrue();
        assertThat(h.sink().toString())
                .startsWith("valid:").contains("3 resources").contains(wsRoot.toString());
    }

    @Test
    void anExplicitWorkdirFlagWinsOverTheInjectedSession() throws Exception {
        // the session root is bogus; an explicit -w on the line must win, so the run still succeeds —
        // proving the injection does not clobber a user-supplied workspace flag
        Path wsRoot = Path.of(ReplTest.class.getResource("/ws-valid").toURI());
        Harness h = harness(Path.of("/no/such/tapstate/session"));
        assertThat(h.repl().dispatch("validate -w " + wsRoot)).isTrue();
        assertThat(h.sink().toString()).startsWith("valid:").contains("3 resources");
    }

    @Test
    void aVerbWithoutTheWorkspaceOptionGetsNoInjectedWorkdir() {
        // explain declares no --workdir; the REPL must not inject one (it would be an unknown option)
        Harness h = harness(Path.of("tap-work"));
        assertThat(h.repl().dispatch("explain")).isTrue();
        assertThat(h.sink().toString()).contains("tapstate/v1").doesNotContain("Unknown option");
    }

    @Test
    void cdChangesTheSessionWorkspaceToAnExistingSubdirectory(@TempDir Path base) throws Exception {
        Path sub = Files.createDirectory(base.resolve("staging"));
        Harness h = harness(base);
        assertThat(h.repl().dispatch("cd staging")).isTrue();
        assertThat(h.repl().workdir()).isEqualTo(sub);
    }

    @Test
    void cdToTheParentDirectoryResolvesAndNormalizes(@TempDir Path base) throws Exception {
        // `..` must be collapsed (normalize), not left as level1/.. — Path.equals is lexical, so an
        // un-normalized parent would not equal base and would leak into pwd / prompt / the injected -w
        Path sub = Files.createDirectory(base.resolve("level1"));
        Harness h = harness(sub);
        assertThat(h.repl().dispatch("cd ..")).isTrue();
        assertThat(h.repl().workdir()).isEqualTo(base);
    }

    @Test
    void cdToAMissingDirectoryReportsAnErrorAndKeepsTheWorkspace(@TempDir Path base) {
        Harness h = harness(base);
        assertThat(h.repl().dispatch("cd nope")).isTrue();
        assertThat(h.sink().toString()).contains("cd:").contains("nope");
        assertThat(h.repl().workdir()).isEqualTo(base);
    }

    @Test
    void cdWithNoArgumentReportsMissingOperand(@TempDir Path base) {
        Harness h = harness(base);
        assertThat(h.repl().dispatch("cd")).isTrue();
        assertThat(h.sink().toString()).contains("missing operand");
        assertThat(h.repl().workdir()).isEqualTo(base);
    }

    @Test
    void pwdPrintsTheCurrentWorkspace(@TempDir Path base) {
        Harness h = harness(base);
        assertThat(h.repl().dispatch("pwd")).isTrue();
        assertThat(h.sink().toString()).contains(base.toString());
    }

    @Test
    void promptShowsTheWorkspaceName() {
        assertThat(harness(Path.of("tap-work")).repl().prompt()).isEqualTo("tapstate(offline:tap-work)> ");
        assertThat(harness(Path.of("/tmp/projects/demo")).repl().prompt()).isEqualTo("tapstate(offline:demo)> ");
    }

    @Test
    void promptForARootWorkspaceFallsBackToTheFullPath() {
        // a filesystem root has no file name; the prompt must fall back to the path string, not NPE
        assertThat(harness(Path.of("/")).repl().prompt()).isEqualTo("tapstate(offline:/)> ");
    }

    @Test
    void cdUpdatesThePromptAndTheInjectedWorkspace(@TempDir Path base) throws Exception {
        // lay a valid workspace inside a subdirectory; after cd, the prompt names it and a bare
        // validate targets it — cd and -w injection working together end to end
        Path sub = Files.createDirectory(base.resolve("ws"));
        copyWorkspace("/ws-valid", sub);
        Harness h = harness(base);
        h.repl().dispatch("cd ws");
        assertThat(h.repl().prompt()).isEqualTo("tapstate(offline:ws)> ");
        assertThat(h.repl().dispatch("validate")).isTrue();
        assertThat(h.sink().toString()).contains("valid:").contains("3 resources");
    }

    @Test
    void cdMakesLsListTheNewWorkspaceResources(@TempDir Path base) throws Exception {
        // cd must re-point ls at the session workspace: ls over the empty base lists nothing, but after
        // cd into a populated workspace it lists that workspace's resources — the output follows the cd
        Path sub = Files.createDirectory(base.resolve("ws"));
        copyWorkspace("/ws-valid", sub);
        Harness h = harness(base);

        h.repl().dispatch("ls");
        int afterEmptyLs = h.sink().toString().length();
        assertThat(h.sink().toString()).doesNotContain("kfk2my");   // base has no kind dirs

        h.repl().dispatch("cd ws");
        h.repl().dispatch("ls");
        String afterCd = h.sink().toString().substring(afterEmptyLs);
        assertThat(afterCd).contains("source").contains("pipeline").contains("kfk2my");
    }

    @Test
    void cdMakesDescResolveAResourceFromTheNewWorkspace(@TempDir Path base) throws Exception {
        // desc resolves an id against the session workspace: before cd the id is not found in the empty
        // base; after cd into the populated workspace the same id describes its resource
        Path sub = Files.createDirectory(base.resolve("ws"));
        copyWorkspace("/ws-valid", sub);
        Harness h = harness(base);

        h.repl().dispatch("desc kfk2my");
        int afterMiss = h.sink().toString().length();
        assertThat(h.sink().toString()).contains("TS0330017");   // absent from base

        h.repl().dispatch("cd ws");
        h.repl().dispatch("desc kfk2my");
        String afterCd = h.sink().toString().substring(afterMiss);
        assertThat(afterCd).contains("kfk2my").contains("pipeline").doesNotContain("resource-not-found");
    }

    // --- online-session skeleton: connect / disconnect / prompt / seed parsing --------------------

    @Test
    void connectToAReachableSeedFlipsTheSessionAndPrompt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect node1:7900")).isTrue();
        assertThat(h.repl().session().isConnected()).isTrue();
        assertThat(h.repl().session().landingNode()).isEqualTo(URI.create("http://node1:7900"));
        assertThat(h.repl().prompt()).isEqualTo("tapstate(node1:7900)> ");
        assertThat(h.sink().toString()).contains("connected").contains("node1:7900");
    }

    /**
     * C14. A CLI is installed by one path and a server pulled by another, so the two can be different
     * builds; a reader who can only see one number states it with confidence when reporting what the
     * other one did. Connecting is where both are known at once, so it is where both are said.
     */
    @Test
    void connectingReportsBothVersionsAndStaysQuietWhenTheyAgree() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = buildVersion();
        Harness h = harness(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("connect node1:7900")).isTrue();

        String out = h.sink().toString();
        assertThat(out).contains(buildVersion());
        // The control group. Without a matched pair, an implementation that warns unconditionally
        // passes the mismatch test just as well, and the warning would then mean nothing.
        assertThat(out).doesNotContain("TS0330060");
    }

    @Test
    void connectingToAServerOnAnotherVersionWarnsAndNamesBothNumbers() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        Harness h = harness(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("connect node1:7900")).isTrue();
        // A warning, not a refusal: the connection is good and every verb still works. Refusing here
        // would make the CLI unusable against exactly the servers a reader most needs to inspect.
        assertThat(h.repl().session().isConnected()).isTrue();

        String out = h.sink().toString();
        assertThat(out).contains("TS0330060");
        // Both numbers, because "they differ" without saying how is a sentence nobody can act on.
        assertThat(out).contains(buildVersion()).contains("9.9.9");
    }

    /**
     * The boundary of C14: a version belongs on the human surface, never in output something else
     * parses. This is a regression guard rather than a live defect -- today the banner is printed by
     * connect alone, and connect has no {@code -o} -- so it is green the day it is written. What it
     * exists to catch is the easiest future shortcut, printing the pair on every command, which fails
     * nothing and no one notices until a caller's parser meets a line it has no grammar for.
     */
    @Test
    void noVerbsMachineReadableOutputCarriesAVersionNumber() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        client.listOutcome = new ListOutcome.Listed(List.of(
                new RemoteArtifact("src_kfk", "source", "version: tapstate/v1\nkind: source\n")));
        Harness h = onlineSession(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("ls -o json")).isTrue();
        String machineReadable = h.sink().toString().substring(mark);

        assertThat(machineReadable).doesNotContain(buildVersion()).doesNotContain("9.9.9");
    }

    @Test
    void theVersionVerbAnswersWithBothNumbersOnceConnected() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        Harness h = onlineSession(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("version")).isTrue();
        String out = h.sink().toString().substring(mark);

        assertThat(out).contains(buildVersion()).contains("9.9.9").contains("node1:7900");
    }

    @Test
    void theVersionVerbSaysThereIsNoServerRatherThanLeavingTheHalfBlank() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("version")).isTrue();

        String out = h.sink().toString();
        assertThat(out).contains(buildVersion()).contains("not connected");
        // Never a version number it did not get: an unconnected session has no server to report.
        assertThat(out).doesNotContain("9.9.9");
    }

    @Test
    void aReportedProblemCarriesTheServersVersionOnceThereIsOne() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect node1:7900")).isTrue();

        int mark = h.sink().toString().length();
        // any verb that needs a credential this session does not hold -- the diagnostic is the subject,
        // not the verb
        assertThat(h.repl().dispatch("ls")).isTrue();
        String diagnostic = h.sink().toString().substring(mark);

        assertThat(diagnostic).contains("TS0330021");
        // The pair the session is actually running, not the offline default: a stamp that said "not
        // connected" from inside a live session would be worse than none, because it reads as fact.
        assertThat(diagnostic).contains("cli " + buildVersion()).contains("server 9.9.9");
    }

    /**
     * The same stamp on the read shell's own refusal. Its connection checks are a second copy, made
     * before the verb table is reached, so a version reaching the diagnostic above says nothing about
     * this one: the shortcut that breaks it -- stamping where the verbs are dispatched -- leaves every
     * other case exactly as it was.
     */
    @Test
    void theReadShellsRefusalCarriesTheVersionsThisSessionIsRunning() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect node1:7900")).isTrue();

        int mark = h.sink().toString().length();
        h.repl().dispatch(List.of("data-browser", "views.order_state.find()"));
        String diagnostic = h.sink().toString().substring(mark);

        assertThat(diagnostic).contains("TS0330021");
        assertThat(diagnostic).contains("cli " + buildVersion()).contains("server 9.9.9");
    }

    /**
     * A server that answers the connection and says nothing about its version -- an older build, or one
     * behind something that does not forward the endpoint. Not knowing is printed as not knowing. The
     * two shapes it could take instead are both read as agreement: a blank where a number belongs, and
     * the CLI's own number standing in for an answer that never came.
     */
    @Test
    void theVersionVerbSaysNotReportedWhenTheServerAnswersWithoutOne() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = null;
        Harness h = onlineSession(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("version")).isTrue();
        String out = h.sink().toString().substring(mark);

        assertThat(out).contains("not reported").contains("node1:7900");
        // never its own number in the server's half -- that is the failure this shape exists to avoid
        assertThat(out).doesNotContain("server " + buildVersion());
    }

    /**
     * The question an operator has straight after an upgrade is which system-data version they are on
     * now, and the verb named after versions is where they go to ask it. The server sends the grammars
     * and that number in the same body as its own version, so anything short of printing them is the
     * CLI dropping what it already received and sending the reader to a second command for it.
     */
    @Test
    void theVersionVerbAnswersWithTheGrammarsAndTheDataVersionTheServerSent() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        client.dslVersions = List.of("tapstate/v1", "tapstate/v2");
        client.dataVersion = 4;
        Harness h = onlineSession(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("version")).isTrue();
        String out = h.sink().toString().substring(mark);

        assertThat(out.lines().toList())
                .contains("dsl    tapstate/v1, tapstate/v2")
                .contains("data   4");
    }

    /**
     * A server that answers with its own number and nothing else -- a build older than either field, or
     * a run with no store behind it. Not knowing is printed as not knowing, the stance the server half
     * already takes: a blank where a number belongs reads as agreement, and so does saying nothing.
     */
    @Test
    void theVersionVerbSaysNotReportedForTheHalvesAServerLeavesOut() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        client.dslVersions = null;
        client.dataVersion = null;
        Harness h = onlineSession(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("version")).isTrue();
        String out = h.sink().toString().substring(mark);

        assertThat(out.lines().toList())
                .contains("dsl    not reported")
                .contains("data   not reported");
    }

    /**
     * A server that sends an empty grammar list is saying it accepts none, which is a different answer
     * from not sending the field at all -- and printing them alike would hide a server nothing can be
     * authored against behind a word that means "we could not tell".
     */
    @Test
    void aServerThatAcceptsNoGrammarSaysSoRatherThanReadingAsSilence() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.serverVersion = "9.9.9";
        client.dslVersions = List.of();
        Harness h = onlineSession(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("version")).isTrue();
        String out = h.sink().toString().substring(mark);

        assertThat(out.lines().toList()).contains("dsl    none").doesNotContain("dsl    not reported");
    }

    /**
     * Offline the two extra halves are left out entirely rather than reported as unknown. Nothing about
     * a grammar set or a store is knowable without a server, and "not reported" there would describe a
     * server that was never asked -- three lines of not-knowing where one already said it.
     */
    @Test
    void theOfflineVerbLeavesOutTheHalvesOnlyAServerCanAnswer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client);

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("version")).isTrue();
        String out = h.sink().toString().substring(mark);

        assertThat(out).contains("not connected");
        assertThat(out.lines().toList()).noneMatch(line -> line.startsWith("dsl") || line.startsWith("data"));
    }

    /** The version the build was run at -- handed in by surefire, so it is not read back off the code. */
    private static String buildVersion() {
        String projectVersion = System.getProperty("tapstate.project.version");
        assertThat(projectVersion)
                .as("the build must pass -Dtapstate.project.version so these guards can run at all")
                .isNotBlank();
        return projectVersion;
    }

    @Test
    void connectTriesSeedsInOrderAndLandsOnTheFirstReachable() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node2:7900"));
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect node1:7900,node2:7900")).isTrue();
        assertThat(h.repl().session().landingNode()).isEqualTo(URI.create("http://node2:7900"));
        assertThat(client.probed)
                .containsExactly(URI.create("http://node1:7900"), URI.create("http://node2:7900"));
        assertThat(h.repl().prompt()).isEqualTo("tapstate(node2:7900)> ");
    }

    @Test
    void connectWithNoReachableSeedRendersConnectFailedAndStaysOffline() {
        FakeControlPlane client = new FakeControlPlane();   // nothing is healthy
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect node1:7900,node2:7900")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.repl().prompt()).isEqualTo("tapstate(offline:tap-work)> ");
        assertThat(h.sink().toString())
                .contains("TS0330018")
                .contains("http://node1:7900")
                .contains("http://node2:7900");
    }

    @Test
    void connectWithNoArgumentPrintsUsageAndLeavesTheSessionOffline() {
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("connect:");
        assertThat(client.probed).isEmpty();
    }

    @Test
    void connectWithABlankSeedListPrintsUsageAndDoesNotProbe() {
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect \" , \"")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("connect:");
        assertThat(client.probed).isEmpty();
    }

    @Test
    void connectWithAUriIllegalSeedPrintsUsageStaysOfflineAndDoesNotProbe() {
        // `^` is illegal in a URI authority; the token must be treated as a usage-level input error,
        // not bubble an uncaught IllegalArgumentException that would crash the read loop
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect foo^bar")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("connect:").contains("foo^bar");
        assertThat(client.probed).isEmpty();
    }

    @Test
    void connectWithAPipeIllegalSeedPrintsUsageAndDoesNotProbe() {
        // `|` is likewise illegal in a URI; same total-parse requirement
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect a|b")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("connect:").contains("a|b");
        assertThat(client.probed).isEmpty();
    }

    @Test
    void connectWithAHostlessSeedPrintsUsageAndStaysOffline() {
        // `foo:bar` parses (a non-numeric port makes the authority registry-based) but has no host;
        // such a seed is unusable and must be rejected as a usage error, not probed
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect foo:bar")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("connect:").contains("foo:bar");
        assertThat(client.probed).isEmpty();
    }

    @Test
    void connectRejectsTheWholeLineOnABadSeedWithoutProbingTheGoodOne() {
        // the good seed is healthy, but a single invalid seed rejects the whole line before any probe,
        // so a typo can never silently connect to a subset
        FakeControlPlane client = new FakeControlPlane(URI.create("http://goodhost:80"));
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("connect goodhost:80,foo^bar")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("connect:").contains("foo^bar");
        assertThat(client.probed).isEmpty();
    }

    @Test
    void connectingLeavesTheSessionUnauthenticated() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client);
        h.repl().dispatch("connect node1:7900");
        assertThat(h.repl().session().isConnected()).isTrue();
        // connect establishes a transport target only; no credential is obtained until login
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        assertThat(h.repl().session().credential()).isNull();
        assertThat(h.repl().session().principal()).isNull();
    }

    @Test
    void parseSeedsGivesABareHostPortAnHttpScheme() {
        Repl.ParsedSeeds parsed = Repl.parseSeeds("node1:7900");
        assertThat(parsed.valid()).containsExactly(URI.create("http://node1:7900"));
        assertThat(parsed.invalidToken()).isNull();
    }

    @Test
    void parseSeedsKeepsAnExplicitScheme() {
        assertThat(Repl.parseSeeds("http://host:8080").valid())
                .containsExactly(URI.create("http://host:8080"));
        assertThat(Repl.parseSeeds("https://secure:8443").valid())
                .containsExactly(URI.create("https://secure:8443"));
    }

    @Test
    void parseSeedsSplitsCommaSeparatedAndTrimsEach() {
        assertThat(Repl.parseSeeds(" node1:7900 , http://node2:8080 ").valid())
                .containsExactly(URI.create("http://node1:7900"), URI.create("http://node2:8080"));
    }

    @Test
    void parseSeedsDropsBlankElements() {
        assertThat(Repl.parseSeeds("node1:7900,,").valid()).containsExactly(URI.create("http://node1:7900"));
        Repl.ParsedSeeds allBlank = Repl.parseSeeds("  , ");
        assertThat(allBlank.valid()).isEmpty();
        assertThat(allBlank.invalidToken()).isNull();
    }

    @Test
    void parseSeedsReportsTheFirstUriIllegalTokenWithoutThrowing() {
        Repl.ParsedSeeds parsed = Repl.parseSeeds("node1:7900,foo^bar");
        assertThat(parsed.invalidToken()).isEqualTo("foo^bar");
        assertThat(parsed.valid()).isEmpty();
    }

    @Test
    void parseSeedsReportsAHostlessTokenAsInvalid() {
        Repl.ParsedSeeds parsed = Repl.parseSeeds("foo:bar");
        assertThat(parsed.invalidToken()).isEqualTo("foo:bar");
        assertThat(parsed.valid()).isEmpty();
    }

    @Test
    void disconnectReturnsAConnectedSessionToOffline() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client);
        h.repl().dispatch("connect node1:7900");
        assertThat(h.repl().dispatch("disconnect")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.repl().prompt()).isEqualTo("tapstate(offline:tap-work)> ");
        assertThat(h.sink().toString()).contains("disconnected");
    }

    @Test
    void disconnectWhileOfflinePrintsABenignLine() {
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client);
        assertThat(h.repl().dispatch("disconnect")).isTrue();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains("not connected");
    }

    // --- login / logout / authenticated prompt ---------------------------------------------------

    @Test
    void loginBeforeConnectReportsNotConnectedAndDoesNotCallTheClient() {
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        assertThat(h.repl().dispatch("login alice")).isTrue();
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        // the not-connected state is a coded cli.* diagnostic naming the login verb, not a bare string
        assertThat(h.sink().toString()).contains("TS0330020").contains("login");
        assertThat(client.loginCalls).isEmpty();
    }

    @Test
    void loginWithNoUsernameReportsMissingOperandAndDoesNotCallTheClient() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect node1:7900");
        assertThat(h.repl().dispatch("login")).isTrue();
        assertThat(h.sink().toString()).contains("login:").contains("missing operand");
        assertThat(client.loginCalls).isEmpty();
    }

    @Test
    void loginReadsAMaskedPasswordAndAuthenticatesOnSuccess() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        ScriptedPrompter prompter = new ScriptedPrompter("s3cret");
        Harness h = harness(Path.of("tap-work"), client, prompter);
        h.repl().dispatch("connect localhost:7900");
        assertThat(h.repl().dispatch("login alice")).isTrue();
        assertThat(h.repl().session().isAuthenticated()).isTrue();
        assertThat(h.repl().session().principal()).isEqualTo("alice");
        assertThat(h.repl().session().credential()).isEqualTo("jwt-abc");
        assertThat(prompter.secretQuestions).isNotEmpty();   // the password was read masked, never echoed
        assertThat(client.loginCalls).containsExactly("alice:s3cret@http://localhost:7900");
        assertThat(h.sink().toString()).contains("logged in as alice");
    }

    @Test
    void loggingInLearnsWhereElseTheSessionCanGoFromTheClusterItself() {
        // A seed list is what somebody typed once. A cluster that has grown since has members it has
        // never heard of, and until this runs the session can only ever move back to a node in it.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "http://localhost:7900", "ACTIVE"),
                new RemoteClusterMember("node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702",
                        "http://node-b.example:7900", "ACTIVE")), List.of());
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("s3cret"));
        h.repl().dispatch("connect localhost:7900");

        assertThat(h.repl().dispatch("login alice")).isTrue();

        assertThat(h.repl().session().members())
                .as("the member the cluster advertises and the session was never seeded with is now "
                        + "somewhere this session can fail over to")
                .contains(URI.create("http://node-b.example:7900"));
        assertThat(h.repl().session().members())
                .as("and the node it is actually on is still among them: an advertised address can be "
                        + "one this client cannot dial, and trading a candidate that demonstrably works "
                        + "for one that might not has nothing on its side")
                .contains(URI.create("http://localhost:7900"));
    }

    @Test
    void theNodeTheSessionIsOnStaysACandidateEvenWhenTheClusterDoesNotAdvertiseIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702",
                        "http://node-b.internal:7900", "ACTIVE")), List.of());
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("s3cret"));
        h.repl().dispatch("connect localhost:7900");

        assertThat(h.repl().dispatch("login alice")).isTrue();

        assertThat(h.repl().session().members())
                .as("a member can advertise an address only reachable from inside the cluster, so "
                        + "discovery adds places to go and never takes one away -- and the node this "
                        + "session is demonstrably talking to is the one it must not lose")
                .contains(URI.create("http://localhost:7900"))
                .contains(URI.create("http://node-b.internal:7900"));
    }

    @Test
    void theClusterIsAskedWhoItsMembersAreOncePerConnectionAndNotPerCommand() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702",
                        "http://node-b.example:7900", "ACTIVE")), List.of());
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("s3cret", "s3cret"));
        h.repl().dispatch("connect localhost:7900");

        h.repl().dispatch("login alice");
        h.repl().dispatch("login alice");

        assertThat(client.clusterCalls)
                .as("a cached session is re-activated before every API call, so asking each time would "
                        + "put a second round trip in front of every command this CLI runs")
                .hasSize(1);
        assertThat(h.repl().session().members())
                .as("and what it learned survives the re-authentication rather than falling back to "
                        + "the seeds, which would lose the member it went to the trouble of finding")
                .contains(URI.create("http://node-b.example:7900"));
    }

    @Test
    void membersAdvertisedByADifferentClusterAreNotAdopted() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        client.clusterOutcome = new ClusterMembersOutcome.Listed("another-cluster", 7L, List.of(
                new RemoteClusterMember("node-x", "uuid-x", "boot-x", "[127.0.0.1]:5701",
                        "http://node-x.example:7900", "ACTIVE")), List.of());
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("s3cret"));
        h.repl().dispatch("connect localhost:7900");

        assertThat(h.repl().dispatch("login alice")).isTrue();

        assertThat(h.repl().session().members())
                .as("two clusters' members in one candidate set is a session that fails over into the "
                        + "wrong cluster while holding a credential the right one issued -- exactly "
                        + "what the issuer gate refuses at the seed, undone one level further in")
                .containsExactly(URI.create("http://localhost:7900"));
    }

    @Test
    void aClusterThatCannotAnswerLeavesTheSessionWhereItWas() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        client.clusterOutcome = new ClusterMembersOutcome.Unreachable();
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("s3cret"));
        h.repl().dispatch("connect localhost:7900");

        assertThat(h.repl().dispatch("login alice")).isTrue();

        assertThat(h.repl().session().isAuthenticated())
                .as("this makes a session better informed; it is not a step logging in depends on")
                .isTrue();
        assertThat(h.repl().session().members())
                .containsExactly(URI.create("http://localhost:7900"));
    }

    @Test
    void authenticatedPromptShowsThePrincipalAtTheNode() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-abc");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("s3cret"));
        h.repl().dispatch("connect localhost:7900");
        assertThat(h.repl().prompt()).isEqualTo("tapstate(localhost:7900)> ");   // connected, unauthenticated
        h.repl().dispatch("login alice");
        assertThat(h.repl().prompt()).isEqualTo("tapstate(alice@localhost:7900)> ");
    }

    @Test
    void loginRejectedRendersTheServerErrorAndStaysUnauthenticated() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Rejected("control.auth-failed", "Login failed.");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("wrong"));
        h.repl().dispatch("connect localhost:7900");
        assertThat(h.repl().dispatch("login alice")).isTrue();
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        assertThat(h.sink().toString()).contains("control.auth-failed").contains("Login failed.");
        assertThat(h.repl().prompt()).isEqualTo("tapstate(localhost:7900)> ");   // stays connected-unauthenticated
    }

    @Test
    void loginUnreachableReportsAndStaysUnauthenticated() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Unreachable();
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900");
        assertThat(h.repl().dispatch("login alice")).isTrue();
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        assertThat(h.sink().toString()).contains("login:").contains("localhost:7900");
    }

    @Test
    void logoutClearsAuthenticationButKeepsTheConnection() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900");
        h.repl().dispatch("login alice");
        assertThat(h.repl().dispatch("logout")).isTrue();
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        assertThat(h.repl().session().isConnected()).isTrue();
        assertThat(h.sink().toString()).contains("logged out");
        assertThat(h.repl().prompt()).isEqualTo("tapstate(localhost:7900)> ");
    }

    @Test
    void logoutWhileNotAuthenticatedPrintsABenignLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");
        assertThat(h.repl().dispatch("logout")).isTrue();
        assertThat(h.sink().toString()).contains("not logged in");
    }

    // --- failover: re-land across the member set on a lost landing node --------------------------

    @Test
    void failoverRelandsOnAnotherHealthyMemberKeepingTheCredential() {
        FakeControlPlane client = new FakeControlPlane(
                URI.create("http://localhost:7900"), URI.create("http://localhost:7901"));
        client.loginOutcome = new LoginOutcome.Success("jwt");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        client.setHealthy(URI.create("http://localhost:7901"));   // the first seed goes down
        assertThat(h.repl().failover()).isTrue();
        assertThat(h.repl().session().landingNode()).isEqualTo(URI.create("http://localhost:7901"));
        assertThat(h.repl().session().isAuthenticated()).isTrue();   // cluster-wide credential survives
        assertThat(h.repl().session().credential()).isEqualTo("jwt");
        assertThat(h.repl().prompt()).isEqualTo("tapstate(alice@localhost:7901)> ");
    }

    @Test
    void aSeedThatReturnsFromAnotherClusterNeverReceivesTheBoundCredential() {
        URI landing = URI.create("http://localhost:7900");
        URI lateSeed = URI.create("http://localhost:7901");
        FakeControlPlane client = new FakeControlPlane(landing);
        client.loginOutcome = new LoginOutcome.Success("jwt");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        assertThat(h.repl().session().isAuthenticated()).isTrue();
        client.clusterCalls.clear();

        client.clusterIds.put(lateSeed, "other-cluster");
        client.setHealthy(lateSeed);
        h.repl().dispatch("cluster");

        assertThat(client.clusterCalls).containsExactly("jwt@" + landing);
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(h.sink().toString()).contains(CliError.AUTH_ISSUER_MISMATCH.code());
        assertThat(h.repl().session().isConnected()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"fresh", "refresh", "foreign", "write"})
    void aWarmNamedContextUsesAnAdvertisedPeerAfterLosingItsOnlySeed(String mode, @TempDir Path home) {
        URI seed = URI.create("http://127.0.0.1:7900");
        URI peer = URI.create("http://127.0.0.1:7901");
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        String issuer = "urn:tapstate:cluster:test-cluster";
        client.loginOutcome = new LoginOutcome.Success(
                "access-login", now.plusSeconds(Set.of("refresh", "write").contains(mode) ? 30 : 900),
                issuer, "alice", List.of("read"), "tss_alice.session",
                now.plusSeconds(3600), now.plusSeconds(7200));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("peer", "peer-id", "boot", "peer:5701", peer.toString(), "ACTIVE")),
                List.of());
        client.exchangeOutcome = new SessionExchangeOutcome.Success(
                "access-refreshed", now.plusSeconds(900), issuer, "alice", List.of("read"));
        Harness h = namedSession(home, client);
        h.repl().dispatch("auth login alice");
        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(h.repl().session().members()).contains(peer);
        client.clusterCalls.clear();
        client.setHealthy(peer);
        if (mode.equals("foreign")) {
            client.clusterIds.put(peer, "foreign-cluster");
        }

        if (mode.equals("write")) {
            client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
            h.repl().dispatch("start pl1");

            assertThat(client.lifecycleCalls).isEmpty();
            assertThat(client.sessionCalls).isEmpty();
            assertThat(h.repl().session().landingNode()).isEqualTo(seed);
            assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
            return;
        }
        h.repl().dispatch("cluster status");

        if (mode.equals("foreign")) {
            assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
            assertThat(h.sink().toString()).contains(CliError.AUTH_ISSUER_MISMATCH.code());
            assertThat(client.clusterCalls).isEmpty();
            assertThat(client.sessionCalls).isEmpty();
            return;
        }
        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(h.repl().session().landingNode()).isEqualTo(peer);
        assertThat(h.repl().session().seeds()).containsExactly(seed);
        if (mode.equals("refresh")) {
            assertThat(client.sessionCalls).containsExactly("exchange tss_alice.session@" + peer);
            assertThat(client.clusterCalls).containsExactly("access-refreshed@" + peer);
        } else {
            assertThat(client.sessionCalls).isEmpty();
            assertThat(client.clusterCalls).containsExactly("access-login@" + peer);
        }
    }

    @Test
    void failoverReconnectsToTheSameSingleNodeWhenItIsStillReachable() {
        // the failover path is not omitted for a single-node member list (L1 exercises the same mechanism)
        FakeControlPlane client = new FakeControlPlane(URI.create("http://n1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect n1:7900");
        assertThat(h.repl().failover()).isTrue();
        assertThat(h.repl().session().landingNode()).isEqualTo(URI.create("http://n1:7900"));
        assertThat(h.repl().session().isConnected()).isTrue();
    }

    @Test
    void failoverWithNoReachableMemberLosesTheConnection() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900");
        h.repl().dispatch("login alice");
        client.setHealthy();   // nothing reachable
        assertThat(h.repl().failover()).isFalse();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        assertThat(h.repl().prompt()).isEqualTo("tapstate(offline:tap-work)> ");
    }

    @Test
    void failoverWhileOfflineIsANoOpAndProbesNothing() {
        FakeControlPlane client = new FakeControlPlane();
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        assertThat(h.repl().failover()).isFalse();
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(client.probed).isEmpty();
        assertThat(h.sink().toString()).isEmpty();   // a true no-op prints nothing (no "connection lost")
    }

    // --- online verbs: apply / get / ls routed to the server once authenticated -------------------

    /** A harness whose stdout and stderr are kept apart, for asserting which stream a line landed on. */
    private record SplitHarness(Repl repl, StringWriter out, StringWriter err) {
    }

    private static SplitHarness splitStreamHarness(Path workdir, ControlPlaneClient controlPlane) {
        CommandLine cl = Cli.newCommandLine();
        StringWriter out = new StringWriter();
        StringWriter err = new StringWriter();
        cl.setOut(new PrintWriter(out));
        cl.setErr(new PrintWriter(err));
        Repl repl = new Repl(cl, workdir, controlPlane, new ScriptedPrompter("pw"));
        if (controlPlane instanceof FakeControlPlane fake) {
            fake.stopStreams = repl::cancelStream;
        }
        return new SplitHarness(repl, out, err);
    }

    /** An authenticated session with stdout and stderr kept apart. */
    private static SplitHarness onlineSplitStreamSession(Path workdir, FakeControlPlane client) {
        SplitHarness h = splitStreamHarness(workdir, client);
        authenticateOnNode1(h.repl());
        return h;
    }

    /** Connects to a single healthy node and logs in, so a test starts from an authenticated session. */
    private static Harness onlineSession(Path workdir, FakeControlPlane client) {
        Harness h = harness(workdir, client, new ScriptedPrompter("pw"));
        authenticateOnNode1(h.repl());
        return h;
    }

    private static Harness onlineSessionAtSecureNode(Path workdir, FakeControlPlane client) {
        Harness h = harness(workdir, client, new ScriptedPrompter("pw"));
        URI seed = URI.create("https://node1:7900");
        h.repl().session().connect(List.of(seed), seed);
        h.repl().session().authenticate("jwt-tok", "alice", null, List.of(seed), "urn:tapstate:cluster:test-cluster");
        return h;
    }

    /**
     * The same authenticated session over a prompter the test owns, for a case whose answers are its
     * own. Signing in consumes no answer, so the script starts at the first question the case asks.
     */
    private static Harness onlineSession(Path workdir, FakeControlPlane client, ScriptedPrompter prompter) {
        Harness h = harness(workdir, client, prompter);
        authenticateOnNode1(h.repl());
        return h;
    }

    private static void authenticateOnNode1(Repl repl) {
        URI seed = URI.create("http://node1:7900");
        repl.session().connect(List.of(seed), seed);
        repl.session().authenticate("jwt-tok", "alice", null, List.of(seed), "urn:tapstate:cluster:test-cluster");
    }

    // ---- the read shell ----

    @Test
    void showCollectionsNamesEveryDeclaredSourcesCollectionsAsSomethingYouCanType() {
        // The answer to "what can I read" is only useful as the full <source>.<collection> names, because
        // those are exactly what the next line has to say.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of(new RemoteArtifact("views", "source", "")));
        client.collectionsOutcome =
                new DataBrowserOutcome.Collections.Listed(List.of("order_state", "customers"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("show collections")).isTrue();

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("views.order_state").contains("views.customers");
        assertThat(client.dataBrowserCalls).containsExactly("collections views");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void showCollectionsSaysTheListIsWhatTheDatabaseHoldsRatherThanWhatWasDeclared() {
        // The two are different sets and the declared one is the wrong answer, so the list says which it
        // is. A source referenced purely as a connection supplier declares no tables at all.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.collectionsOutcome = new DataBrowserOutcome.Collections.Listed(List.of("order_state"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("show collections views");

        assertThat(h.sink().toString().substring(mark))
                .contains("what each source's database holds, not what the workspace declares");
        assertThat(client.dataBrowserCalls).containsExactly("collections views");
    }

    @Test
    void findSendsTheVocabularyRatherThanTheDocumentThatWasTyped() {
        // The filter is written in the shell's syntax and leaves as Tapstate's vocabulary. Sending the
        // typed document instead would be a passthrough with a friendly parser in front of it, which is
        // the one thing this face is not.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(), null, false);
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch(
                "views.order_state.find({status: 'Paid'}).sort({field:'total', dir:'desc'}).limit(5)");

        assertThat(client.lastFindFilter)
                .isEqualTo(Map.of("field", "status", "op", "eq", "value", "Paid"));
        assertThat(client.lastFindSort).isEqualTo(new DataBrowserCall.Order("total", "desc"));
        assertThat(client.lastFindLimit).isEqualTo(5);
    }

    @Test
    void findSaysHowManyThereAreAndThatMoreRemain() {
        // The read is one-shot, so nothing in the rows separates a preview of ten from a collection of
        // ten. This line is the whole of what does.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(
                List.of(Map.of("order_id", "ord_123")), 512L, true);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.find()");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("\"order_id\": \"ord_123\"");
        assertThat(output).contains("showing 1 of ~512").contains("more rows remain");
    }

    @Test
    void findWritesEachRowFormattedRatherThanFlattenedOntoOneLine() {
        // A row with anything embedded in it is unreadable on one line: the reader is scanning for one
        // leaf and the whole tree is punctuation between them. The rows are complete either way -- what
        // changes is whether a person can find anything in them.
        java.util.Map<String, Object> item = new java.util.LinkedHashMap<>();
        item.put("sku", "A-1");
        item.put("qty", 2);
        java.util.Map<String, Object> order = new java.util.LinkedHashMap<>();
        order.put("id", "ord_1");
        order.put("items", List.of(item));
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(order), 1L, false);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.find()");

        String output = h.sink().toString().substring(mark);
        assertThat(output).as("an embedded field starts its own indented block rather than continuing "
                        + "the same line")
                .contains("\n  \"items\": [");
        assertThat(output).as("formatting is not allowed to cost content -- every leaf still arrives")
                .contains("\"sku\": \"A-1\"").contains("\"qty\": 2").contains("\"id\": \"ord_1\"");
    }

    @Test
    void findSaysAnUnorderedReadIsNotInAStableOrder() {
        // Asking for no order leaves it to the database, which does not promise the same one twice. A
        // reader who is not told reads the first row as "the first row".
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(Map.of("a", 1)), 1L, false);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.find()");

        assertThat(h.sink().toString().substring(mark))
                .contains("natural order — not stable, and not the newest");
    }

    @Test
    void findNamesTheOrderInsteadWhenOneWasAskedFor() {
        // The other half, so a footer that printed the natural-order caveat unconditionally cannot pass:
        // said over an ordered read it is simply false.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(Map.of("a", 1)), 1L, false);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.find().sort({field:'total', dir:'desc'})");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("ordered by `total` desc");
        assertThat(output).doesNotContain("natural order");
    }

    @Test
    void findGivesNoCountForAFilteredReadRatherThanOneItDidNotPayFor() {
        // Counting a filtered collection is a full scan, so the server withholds it. A footer that
        // rendered the absent count as 0 would state as fact the one thing the read declined to work out.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(Map.of("a", 1)), null, true);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.find({status: 'Paid'})");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("showing 1 ").doesNotContain(" of ~").doesNotContain("of ~0");
        assertThat(output).contains("more rows remain");
    }

    @Test
    void statsReportsTheRowCountAndAverageRowSizeAndSaysTheCountIsAnEstimate() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statsOutcome = new DataBrowserOutcome.Stats.Reported(512L, 40960L, 80L);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.stats()");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("~512").contains("80 bytes").contains("not counted");
        assertThat(client.dataBrowserCalls).containsExactly("stats views.order_state");
    }

    @Test
    void statsReportsASizeTheConnectorWithheldAsUnreportedRatherThanZero() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statsOutcome = new DataBrowserOutcome.Stats.Reported(null, null, null);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("views.order_state.stats()");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("not reported").doesNotContain("~0").doesNotContain("0 bytes");
    }

    @Test
    void aReadShellLineOffLineReportsThereIsNoConnectionRatherThanAnUnknownVerb() {
        // It falls to the verb table otherwise, which answers a correctly typed read with a spelling
        // suggestion for a word that was spelt right.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("views.order_state.find()")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("TS0330020");
        assertThat(client.dataBrowserCalls).isEmpty();
    }

    @Test
    void aReadShellLineItCannotParseSaysWhyAndAsksTheServerNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("views.order_state.drop()")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("is not a read");
        assertThat(client.dataBrowserCalls).isEmpty();
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
    }

    @Test
    void theSameReadIsReachableAsAVerbForAOneShotInvocation() {
        // A session takes the bare line, but a script gets one command; without the verb the shell would
        // be unreachable from anything that is not a person at a prompt.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(), null, false);
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch(List.of("data-browser", "views.order_state.find()"));

        assertThat(client.dataBrowserCalls).containsExactly(
                "find views.order_state filter=null sort=null limit=null");
    }

    @Test
    void tokenCreatePrintsTheNewBearerExactlyOnce() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tokenCreateOutcome = new TokenCreateOutcome.Issued(
                new RemoteCreatedToken("tok_01", "WRITE", "ts_live_secret", "2026-07-30T01:02:03Z"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token create --scope write -o json")).isTrue();

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("\"tokenId\": \"tok_01\"").contains("\"token\": \"ts_live_secret\"");
        assertThat(output.split("ts_live_secret", -1)).hasSize(2);
        assertThat(client.tokenCalls).containsExactly("create write jwt-tok@http://node1:7900");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void tokenListRendersSecretFreeMetadata() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tokenListOutcome = new TokenListOutcome.Listed(List.of(
                new RemoteToken("tok_01", "READ", false, "2026-07-30T01:02:03Z")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token list -o yaml")).isTrue();

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("tokenId: tok_01").contains("scope: READ").contains("revoked: false");
        assertThat(output).doesNotContain("secret").doesNotContain("token:");
        assertThat(client.tokenCalls).containsExactly("list jwt-tok@http://node1:7900");
    }

    @Test
    void tokenListReportsWhenNoMachineTokensExist() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tokenListOutcome = new TokenListOutcome.Listed(List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token list")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("no machine tokens");
    }

    @Test
    void tokenRevokeRequiresAnIdAndConfirmsTheRevocation() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tokenRevokeOutcome = new TokenRevokeOutcome.Revoked();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token revoke tok_01")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("revoked").contains("tok_01");
        assertThat(client.tokenCalls).containsExactly("revoke tok_01 jwt-tok@http://node1:7900");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void tokenRequiresARecognizedActionAndValidatesCreateOptions() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("token")).isTrue();
        assertThat(h.sink().toString()).contains("missing action");
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token unknown")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("unknown action");
        mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token create")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("--scope must be read, write, or admin");
        mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token create --scope nope")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("--scope must be read, write, or admin");
        mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token create --scope read --output xml")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("unknown output format");
        assertThat(client.tokenCalls).isEmpty();
    }

    @Test
    void tokenCreateRejectsUnknownOptionsAndRendersServerRejections() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("token create --scope read --unexpected")).isTrue();
        assertThat(h.sink().toString()).contains("unknown or incomplete option");
        assertThat(client.tokenCalls).isEmpty();

        client.tokenCreateOutcome = new TokenCreateOutcome.Rejected(
                "control.forbidden", "Token creation is forbidden.");
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("token create --scope admin")).isTrue();
        assertThat(h.sink().toString().substring(mark))
                .contains("control.forbidden")
                .contains("Token creation is forbidden.");
    }

    @Test
    void tokenListAndRevokeValidateFormatsAndRenderFailures() {
        FakeControlPlane client = new FakeControlPlane(URI.create("https://node1:7900"));
        Harness h = onlineSessionAtSecureNode(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("token list --output")).isTrue();
        assertThat(h.sink().toString()).contains("unknown or incomplete option");
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token list -o xml")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("unknown output format");
        mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token revoke")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("missing token id");
        mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("token revoke tok_01 --output xml")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("unknown output format");
        mark = h.sink().toString().length();

        client.tokenListOutcome = new TokenListOutcome.Unreachable();
        assertThat(h.repl().dispatch("token list")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("TS0330061");
        assertThat(client.tokenCalls).containsExactly(
                "list jwt-tok@https://node1:7900", "list jwt-tok@https://node1:7900");
    }

    /** An authenticated session whose interpolation reads {@code env} instead of the process environment. */
    private static Harness onlineSession(Path workdir, FakeControlPlane client, Map<String, String> env) {
        Harness h = harness(workdir, client, new ScriptedPrompter("pw"), env);
        authenticateOnNode1(h.repl());
        return h;
    }

    @Test
    void getWhileAuthenticatedFetchesTheArtifactFromTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(
                new RemoteArtifact("src_kfk", "source",
                        "version: tapstate/v1\nkind: source\nid: src_kfk\nconnector: kafka\n"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("get src_kfk")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("kind: source").contains("src_kfk");
        assertThat(out).doesNotContain("cannot be applied as-is");
        // the credential travels to the current landing node
        assertThat(client.getCalls).containsExactly("jwt-tok@http://node1:7900/src_kfk");
    }

    @Test
    void getWarnsThatARedactedSourceCannotBeAppliedAsIs() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact(
                "atlas", "source",
                "version: tapstate/v1\nkind: source\nid: atlas\n"
                        + "config: { uri: 'mongodb+srv://<redacted>@cluster.example/test' }\n"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("get atlas")).isTrue();

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("mongodb+srv://<redacted>@cluster.example/test")
                .contains("cannot be applied as-is", "provide complete settings")
                .doesNotContain("sentinel-secret");

        client.getOutcome = new GetOutcome.Found(new RemoteArtifact("atlas", "source", "<redacted-source>"));
        mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("get atlas")).isTrue();
        assertThat(h.sink().toString().substring(mark))
                .contains("<redacted-source>", "cannot be applied as-is");
    }

    /**
     * Every verb that needs a connection must be routed to the server once one exists. The routing list
     * is written out separately from the projection (it also carries {@code ls}, which browses locally
     * when offline), and nothing reconciled the two: a verb added to the projection but not to the
     * routing list is registered, listed, helped, completed — and then answers "run connect first" to a
     * user who is already connected, which reads as a broken server rather than a missing line here.
     * Measured on {@code delete}, which did exactly that until this test was written.
     */
    @Test
    void everyVerbThatNeedsAConnectionIsRoutedOnceThereIsOne() {
        FakeControlPlane client = new FakeControlPlane(URI.create("https://node1:7900"));
        Harness h = onlineSessionAtSecureNode(Path.of("tap-work"), client);

        for (String verb : Cli.CONNECTED_VERBS) {
            int mark = h.sink().toString().length();
            h.repl().dispatch(verb);
            assertThat(h.sink().toString().substring(mark))
                    .as(verb + " is projected as a connected verb, so a connected session must route it")
                    .doesNotContain("TS0330020");
        }
    }

    /**
     * Without {@code --if-match} the verb reads first and removes the version it read. The hash sent is
     * asserted against the one the read handed over: sending anything else — a blank, a literal null, a
     * hash recomputed from the canonical bytes — would make the removal unconditional in effect, which is
     * the one property the precondition exists to provide.
     */
    @Test
    void deleteWithoutAPreconditionReadsTheArtifactAndRemovesThatExactVersion() {
        String canonical = "version: tapstate/v1\nkind: source\nid: src_kfk\n";
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact("src_kfk", "source", canonical, STORED_HASH, true));
        client.deleteOutcome = new DeleteOutcome.Removed("src_kfk");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("deleted").contains("source").contains("src_kfk");
        assertThat(client.deleteCalls).containsExactly(
                "jwt-tok@http://node1:7900/src_kfk#" + STORED_HASH);
    }

    @Test
    void deleteWithAnExplicitPreconditionSkipsTheReadAndSendsTheHashGiven() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Removed("src_kfk");
        Harness h = onlineSession(Path.of("tap-work"), client);
        String hash = "c".repeat(64);

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + hash)).isTrue();

        assertThat(client.deleteCalls).containsExactly("jwt-tok@http://node1:7900/src_kfk#" + hash);
        // The caller already holds a version, so no read is issued on its behalf.
        assertThat(client.getCalls).isEmpty();
    }

    @Test
    void deleteOfAnIdThatIsNotThereReportsNotFoundAndAsksTheServerToRemoveNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Absent();
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("delete nope")).isTrue();

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(client.deleteCalls).isEmpty();
    }

    @Test
    void deleteOnTheMachineFaceEmitsAStructuredResultInsteadOfASentence() {
        // A script removing resources needs to know what it removed, and "deleted source src_kfk" is a
        // sentence, not a result. The precondition actually used is part of it: without --if-match the
        // verb picks the version itself, and the caller has no other way to learn which one went.
        String canonical = "version: tapstate/v1\nkind: source\nid: src_kfk\n";
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact("src_kfk", "source", canonical, STORED_HASH, true));
        client.deleteOutcome = new DeleteOutcome.Removed("src_kfk");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .contains("\"id\": \"src_kfk\"")
                .contains("\"kind\": \"source\"")
                .contains("\"removed\": true")
                .contains("\"expectedContentHash\": \"" + STORED_HASH + "\"");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    /**
     * A read may be replayed on another member; a removal may not. The replay cannot tell its own first
     * attempt's success apart from the id never having been there — both answer {@code
     * artifact.not-found} — so a removal that landed and lost only its reply comes back reported as a
     * failure, taking a scripted teardown down with it on the non-zero exit.
     */
    @Test
    void aRemovalThatGetsNoAnswerIsSentOnceAndNeverReplayedElsewhere() {
        FakeControlPlane client = new FakeControlPlane(
                URI.create("http://localhost:7900"), URI.create("http://localhost:7901"));
        client.loginOutcome = new LoginOutcome.Success("jwt");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        client.setHealthy(URI.create("http://localhost:7901"));    // the first seed takes the removal, then goes quiet
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "a".repeat(64))).isTrue();

        // One call, to the node that went quiet — the second seed is reachable and would have taken a replay.
        assertThat(client.deleteCalls).hasSize(1);
        assertThat(client.deleteCalls.get(0)).contains("http://localhost:7900");
        // And the report says which it is: neither "deleted" nor "not found", both of which would be
        // asserting something nobody here knows.
        assertThat(h.sink().toString().substring(mark)).contains("may or may not have been applied");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    /**
     * {@code -o json} has to hold for every way the verb can fail, not just the refusals. The implicit
     * pre-read is an implementation detail of {@code delete} — the caller never asked for it — so its
     * failures must answer in the shape the caller did ask for. A machine face that covers some failures
     * and not others is one a script cannot parse against at all.
     */
    @Test
    void aPreReadFailureOnTheMachineFaceIsStillADocument() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Absent();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete nope -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"code\": \"TS0240001\"").contains("nope");
        assertThat(client.deleteCalls).isEmpty();
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    @Test
    void deleteOnTheMachineFaceRendersYamlWhenAskedFor() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Removed("src_kfk");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "c".repeat(64) + " -o yaml")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .contains("id: src_kfk")
                .contains("removed: true");
    }

    /**
     * The machine face must not be a worse face. A refusal's parameters are what the text face turns into
     * the next step — who is still referencing it, what state the pipeline is really in — so a machine
     * document carrying only the code and the message would leave a script strictly less able to act than
     * a person reading the same refusal, and the obvious implementation (reuse the shared error document)
     * does exactly that.
     */
    @Test
    void aRefusalOnTheMachineFaceKeepsTheParametersTheTextFaceTurnsIntoNextSteps() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.in-use", "Resource 'src_kfk' is still referenced.",
                Map.of("id", "src_kfk", "referrers", List.of("kfk2my", "kfk2pg")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "d".repeat(64) + " -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"code\": \"artifact.in-use\"");
        assertThat(out).contains("kfk2my").contains("kfk2pg");
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void deleteRefusesAnOutputFormatItDoesNotKnow() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("delete src_kfk -o toml")).isTrue();

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
        // Nothing was read and nothing was removed: an unparseable request stops before it acts.
        assertThat(client.deleteCalls).isEmpty();
        assertThat(client.getCalls).isEmpty();
    }

    /**
     * A refusal has to leave the user with the next move, not just a code. Both grounds name something
     * the caller must decide on — and this verb deliberately does neither of them itself, so saying what
     * to do is the whole of the help it can give.
     */
    @Test
    void aReferencedRefusalNamesTheReferrersAndDoesNotOfferToRemoveThem() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.in-use", "Resource 'src_kfk' is still referenced.",
                Map.of("id", "src_kfk", "referrers", List.of("kfk2my", "kfk2pg")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "d".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("artifact.in-use").contains("kfk2my").contains("kfk2pg");
        assertThat(out).contains("remove those first");
    }

    /**
     * The remedy is rendered with the refusal's own parameters, or it is not printed at all.
     *
     * <p>An unbound name is left verbatim by the catalog, so rendering a solution with no arguments
     * does not suppress it - it prints the template, braces and all. This refusal has its parameters
     * in hand and used them on the very next line, while the remedy above it was rendered from
     * nothing: "then delete `{id}`" reached the reader as those eight characters.
     */
    @Test
    void aReferencedRefusalRendersItsRemedyWithTheIdRatherThanAPlaceholder() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.in-use", "Resource 'src_kfk' is still referenced.",
                Map.of("id", "src_kfk", "referrers", List.of("kfk2my")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "d".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).as("no template escapes to the reader").doesNotContain("{id}");
        assertThat(out).contains("then delete `src_kfk`");
    }

    /**
     * A remedy that cannot be filled in is left out rather than printed raw.
     *
     * <p>The call sites that hold parameters now pass them, but most refusals carry none at all, and
     * every one of those reaches the same renderer. Suppressing a solution that still has an unbound
     * name after substitution is what keeps the next caller from reintroducing the raw template - the
     * reader loses a sentence they could not have used, not one they could.
     */
    @Test
    void aRefusalWithNoParametersPrintsNoRemedyRatherThanTheRawTemplate() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.in-use", "Resource 'src_kfk' is still referenced.", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "d".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("artifact.in-use");
        assertThat(out).doesNotContain("{id}").doesNotContain("Delete or rewrite those resources first");
    }

    @Test
    void aRunningPipelineRefusalShowsBothHalvesOfTheStateAndPointsAtStop() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.pipeline-not-stopped", "Pipeline 'kfk2my' is not stopped.",
                Map.of("id", "kfk2my", "actual", "RUNNING", "desired", "RUNNING"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete kfk2my --if-match " + "e".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        // Both halves are shown: the desired state alone would not explain a pipeline that is still
        // draining after a stop, and the actual alone would not explain one that is about to come back up.
        assertThat(out).contains("actual=RUNNING").contains("desired=RUNNING");
        assertThat(out).contains("stop kfk2my");
    }

    @Test
    void theStopGuidanceNamesTheTypedIdEvenWhenTheRefusalCarriesNone() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        // A refusal that names the state but not the id: the guidance is a command the user is meant
        // to paste, so filling the id slot from an absent parameter prints `stop null` and hands them
        // a line that cannot work. The verb already knows which id was typed.
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.pipeline-not-stopped", "Pipeline 'kfk2my' is not stopped.",
                Map.of("actual", "RUNNING", "desired", "RUNNING"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete kfk2my --if-match " + "e".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("stop kfk2my");
        assertThat(out).doesNotContain("stop null");
    }

    @ParameterizedTest
    @ValueSource(strings = {"TS0240006", "artifact.reclaim-incomplete"})
    void aPartlyExecutedRemovalSaysTheResourceIsGoneAndNamesTheResidueInsteadOfInvitingARetry(String code) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        // The one failure on this verb that is not a refusal: the artifact is destroyed and some of its
        // bookkeeping is not. Rendered like the refusals above, the operator retries — which can only
        // answer artifact.not-found — and the residue that does need clearing is never mentioned.
        client.deleteOutcome = new DeleteOutcome.Rejected(
                code, "Artifact 'kfk2my' was removed, but bookkeeping was left.",
                Map.of("id", "kfk2my", "reason", "step-failed",
                        "residue", List.of("desired", "mining-chain-consumer")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete kfk2my --if-match " + "e".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("'kfk2my' is gone").contains("Do not retry");
        assertThat(out).contains("desired").contains("mining-chain-consumer");
    }

    @ParameterizedTest
    @ValueSource(strings = {"TS0240006", "artifact.reclaim-incomplete"})
    void aRemovalThatStoppedBecauseThePipelineCameBackUpSaysToStopItBeforeClearingAnything(String code) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        // The other way a removal ends incomplete: nothing was cleared, deliberately, because the
        // pipeline was started while the removal ran. "Clear the listed records by hand" is the wrong
        // next step here — deleting the checkpoint of a running job discards its fencing epoch.
        client.deleteOutcome = new DeleteOutcome.Rejected(
                code, "Artifact 'kfk2my' was removed, but bookkeeping was left.",
                Map.of("id", "kfk2my", "reason", "pipeline-live",
                        "residue", List.of("mining-chain-consumer", "desired", "state", "observation")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete kfk2my --if-match " + "e".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("stop kfk2my");
        assertThat(out).contains("started again");
    }

    @Test
    void aVersionConflictTellsTheUserToReadAgainRatherThanToRetryWithoutThePrecondition() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.deleteOutcome = new DeleteOutcome.Rejected(
                "artifact.version-conflict", "Resource 'src_kfk' has changed.", Map.of("id", "src_kfk"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("delete src_kfk --if-match " + "f".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("artifact.version-conflict").contains("read it again");
        // Dropping the precondition and retrying is the one recovery that must never be suggested: it
        // turns a refused removal into one that discards whatever the other writer just put there.
        assertThat(out).doesNotContain("--if-match to skip").doesNotContain("without --if-match");
    }

    @Test
    void deleteRejectsAMalformedInvocationBeforeTouchingTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        for (String line : List.of("delete", "delete a b", "delete a --if-match", "delete a --nope")) {
            assertThat(h.repl().dispatch(line)).as(line).isTrue();
            assertThat(h.repl().lastExitCode()).as(line).isEqualTo(Cli.EXIT_USAGE);
        }
        assertThat(client.deleteCalls).isEmpty();
        assertThat(client.getCalls).isEmpty();
    }

    @Test
    void getForAMissingIdReportsNotFound() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Absent();
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("get nope");
        assertThat(h.sink().toString()).contains("not found").contains("nope");
    }

    @Test
    void getWhileConnectedButNotAuthenticatedReportsAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");   // connected, never logged in
        assertThat(h.repl().dispatch("get x")).isTrue();
        // the not-authenticated state is a coded cli.* diagnostic naming the verb, not a bare string
        assertThat(h.sink().toString()).contains("TS0330021").contains("get");
        assertThat(client.getCalls).isEmpty();
    }

    @Test
    void anUnauthenticatedOnlineVerbRendersThroughTheSharedCatalogRendererNamingTheVerb() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");   // connected, never logged in
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("apply")).isTrue();
        String out = h.sink().toString().substring(mark);
        // rendered like every other coded diagnostic: an `error: <code>` header, the catalog message,
        // and the solution hint — proving it goes through the shared renderer, not a hand-rolled string
        assertThat(out).contains("error:").contains("TS0330021");
        assertThat(out).contains("apply");        // the {verb} placeholder is bound to the verb name
        assertThat(out).containsIgnoringCase("login");   // the solution points at the recovery verb
        assertThat(client.applyCalls).isEmpty();
    }

    @Test
    void getWithNoIdReportsMissingOperandAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("get")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("get:").contains("missing operand");
        assertThat(client.getCalls).isEmpty();
    }

    @Test
    void getRenderingAServerRejectionShowsTheCodeAndMessage() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("get x");
        assertThat(h.sink().toString()).contains("control.forbidden").contains("You lack the grade.");
    }

    @Test
    void lsWhileConnectedListsServerArtifactsNotTheLocalWorkspace() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of(
                new RemoteArtifact("src_kfk", "source", "version: tapstate/v1\nkind: source\n"),
                new RemoteArtifact("kfk2my", "pipeline", "version: tapstate/v1\nkind: pipeline\n")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("ls")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("src_kfk").contains("kfk2my").contains("source").contains("pipeline");
        assertThat(client.listCalls).containsExactly("jwt-tok@http://node1:7900?null");
    }

    @Test
    void lsWhileConnectedShowsUnreadableServerArtifactsWithoutFailingTheListing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of(
                new RemoteArtifact("src_kfk", "source", "version: tapstate/v1\nkind: source\n"),
                new RemoteArtifact("p1", "pipeline", "not: [valid", false)));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("ls")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("src_kfk").contains("p1").contains("unreadable");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void lsWithAKindPassesTheKindFilterToTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("ls source");
        assertThat(client.listCalls).containsExactly("jwt-tok@http://node1:7900?source");
    }

    // --- online verb: `connectors` lists the online catalog view (registered rows included) --------

    @Test
    void connectorsWhileAuthenticatedListsTheOnlineCatalogWithOriginTags() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.connectorListOutcome = new ConnectorListOutcome.Listed(List.of(
                new CatalogConnector("mysql", "MySQL", "database", List.of("snapshot", "cdc"), true, "bundled"),
                new CatalogConnector("acme", "Acme", "database", List.of("snapshot"), false, "registered")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("connectors")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("mysql").contains("acme")
                .contains("bundled").contains("registered").contains("snapshot");
        assertThat(client.connectorListCalls).containsExactly("jwt-tok@http://node1:7900");
    }

    @Test
    void connectorsWithJsonOutputEmitsTheMachineForm() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.connectorListOutcome = new ConnectorListOutcome.Listed(List.of(
                new CatalogConnector("acme", "Acme", "database", List.of("snapshot"), false, "registered")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("connectors -o json")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("connectors").contains("acme").contains("origin").contains("registered");
    }

    @Test
    void connectorsRenderingAServerRejectionShowsTheCodeAndMessage() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.connectorListOutcome = new ConnectorListOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("connectors");
        assertThat(h.sink().toString()).contains("control.forbidden").contains("You lack the grade.");
    }

    @Test
    void connectorsRejectsAStrayOperandWithAUsageLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("connectors nope");
        assertThat(h.sink().toString().substring(mark)).contains("connectors:").contains("takes no operand");
        assertThat(client.connectorListCalls).isEmpty();
    }

    // --- connection test: `test <id>` sources the stored connection, then probes it and renders the report ---

    /** A stored source connection whose canonical form carries the connector id and its connection config. */
    private static GetOutcome.Found storedConnection() {
        return new GetOutcome.Found(new RemoteArtifact("my-mongo", "source",
                "version: tapstate/v1\nkind: source\nid: my-mongo\nconnector: mongodb\nconfig:\n  host: db.internal\n  username: cdc\n"));
    }

    private static ConnectionTestOutcome.Tested passedReport() {
        return new ConnectionTestOutcome.Tested(new ConnectionReport("my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("ping", "PASSED", null, null, null, null),
                        new ConnectionReport.Check("version", "WARNING", "server is old", null, null, null)),
                1752000000000L));
    }

    @Test
    void testFetchesTheStoredConnectionThenProbesItAndRendersTheReport() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = passedReport();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        // the report renders the overall outcome, the connection + connector, and each check
        assertThat(out).contains("PASSED").contains("my-mongo").contains("mongodb");
        assertThat(out).contains("ping").contains("version").contains("WARNING").contains("server is old");
        // server-as-truth: it fetched the stored connection first, then posted the probe with the parsed
        // connector + settings under the session credential
        assertThat(client.getCalls).containsExactly("jwt-tok@http://node1:7900/my-mongo");
        assertThat(client.testCalls).containsExactly(
                "jwt-tok@http://node1:7900/my-mongo[mongodb {host=db.internal, username=cdc}]");
    }

    /**
     * A connector that can say why a check failed and what to do about it says so through reason and
     * solution, and until now the plain-text surface printed neither - they were reachable only by
     * knowing to pass -o json, which is knowledge the person who needs them least likely has. The
     * remedy the connector already wrote is the whole value of the check having run.
     */
    @Test
    void testRendersTheReasonAndSolutionOnThePlainTextSurface() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("read log", "WARNING", "Cdc cannot start",
                        "wal_level is replica, logical decoding needs logical",
                        "Set wal_level=logical and restart the server", "CREATE_SLOT_FAILED")),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("Cdc cannot start");
        assertThat(out).contains("wal_level is replica");
        assertThat(out).contains("Set wal_level=logical");
        assertThat(out).contains("CREATE_SLOT_FAILED");
    }

    /**
     * A diagnostic the catalog does not know is shown as it arrived, not dropped.
     *
     * <p>This used to be decided by shape - dotted lowercase segments were taken for an unresolvable
     * key and suppressed. The shape does not separate the two: {@code 10.10.0.5}, {@code db.internal}
     * and {@code 8.0.13} all match it, and all three are exactly what a host or version check reports.
     * Suppressing them left a failed check with nothing on it at all, which is less than the reader
     * had before the wording feature existed. The keys the connector API defines are a closed set the
     * catalog holds in full, so anything absent from it is treated as a value and printed.
     */
    @Test
    void testPrintsADiagnosticTheCatalogDoesNotKnowRatherThanDroppingIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "FAILED",
                List.of(new ConnectionReport.Check("Check host port is valid", "FAILED",
                        "10.10.0.5", "db.internal", "8.0.13", "CONN_REFUSED")),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .as("a host, a hostname and a version all look like keys and are none of them")
                .contains("10.10.0.5").contains("db.internal").contains("8.0.13");
        assertThat(out).contains("CONN_REFUSED");
    }

    /**
     * A diagnostic far longer than anything a pattern should be run over is carried, not crashed on.
     *
     * <p>Deciding whether a string was a key by matching a repeated group is recursive in this
     * platform's engine - one frame per repetition, so a few thousand dotted segments exhausted the
     * stack, and the failure was a StackOverflowError thrown out of printing a connection report. The
     * string is a connector's own, arriving from a database nobody here configured, and nothing in
     * this repository bounds its length. Nothing matches it now - the catalog is asked instead - and
     * this case is what keeps a matcher from coming back.
     */
    @Test
    void testCarriesADiagnosticFarTooLongToMatchAgainst() {
        String enormous = "a" + ".a".repeat(100_000);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("read log", "WARNING", "Access denied",
                        enormous, null, "CDC_PRIVILEGE")),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("Access denied").contains("CDC_PRIVILEGE");
        assertThat(out).as("the catalog does not know it, so it is shown as it arrived").contains(enormous);
    }

    /**
     * For the keys the connector API actually defines, the catalog supplies the wording the connector
     * never carried, so the checks that decide whether a stranger's own database can be read at all
     * say what to do about it rather than naming a key nobody can resolve.
     */
    @Test
    void testRendersOurOwnWordingForAConnectorApiDiagnosticKey() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("read log", "WARNING", "Access denied",
                        "check.cdc.privilege.reason", "check.cdc.privilege.solution", "CDC_PRIVILEGE")),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("privileges a change stream needs");
        assertThat(out).contains("Grant the replication privileges");
        assertThat(out).doesNotContain("check.cdc.privilege");
    }

    /**
     * The change-stream check is the one whose failure is invisible: connectors report it as a warning,
     * a warning does not fail the overall outcome, and so a database with change capture switched off
     * answers "PASSED". The person then builds a pipeline whose capture half never runs and is told
     * nothing, anywhere. The outcome is left alone - it is a connection verb, and the connection is
     * genuinely usable for a snapshot - but the consequence is spelled out where it cannot be missed.
     */
    @Test
    void testSaysPlainlyWhenChangeCaptureWillNotWorkEvenThoughTheTestPassed() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("ping", "PASSED", null, null, null, null),
                        new ConnectionReport.Check("Read log", "WARNING",
                                "SELECT pg_create_logical_replication_slot('t','pgoutput')",
                                null, null, "410003")),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("PASSED");
        assertThat(out).containsIgnoringCase("change capture");
        assertThat(out).contains("snapshot");
    }

    /**
     * The advisory names the check it is about, because "the check above" need not be the one that
     * failed. Checks are printed in the order the connector reports them, and nothing puts the
     * change-stream check last - so a passing check after it made the advisory point at a result that
     * is fine, and blame the wrong thing to go and fix.
     */
    @Test
    void testNamesTheChangeStreamCheckWhenAPassingCheckIsPrintedAfterIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("Read log", "WARNING", "no replication slot",
                                null, null, "410003"),
                        new ConnectionReport.Check("ping", "PASSED", null, null, null, null)),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("Read log check passes");
        assertThat(out).as("the last check printed is a passing one, so 'above' would misname it")
                .doesNotContain("the check above");
    }

    /** A connection whose change-stream check passed says nothing of the sort. */
    @Test
    void testDoesNotWarnAboutChangeCaptureWhenTheLogCheckPassed() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "PASSED",
                List.of(new ConnectionReport.Check("Read log", "PASSED", null, null, null, null)),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        assertThat(h.sink().toString().substring(mark)).doesNotContainIgnoringCase("change capture");
    }

    /**
     * A refusal that names what is wrong but not what to do leaves the reader stuck. The catalog carries
     * a solution for the code, and the server sends the named parameters that fill it in, so the remedy
     * can be rendered here from the same catalog the message came from - and until it is, the most
     * carefully written half of an error is the half nobody sees.
     */
    @Test
    void aRefusedApplyShowsTheRemedyAndNotOnlyWhatWentWrong(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Rejected("TS0010023",
                "The sync at serve.sync upserts table `events` of source `mydb`, but that table declares "
                        + "no key, so no write can be matched to the row it belongs to.",
                Map.of("table", "events", "source", "mydb", "path", "serve.sync"));
        Harness h = onlineSession(base, client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("apply");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0010023").contains("declares no key");
        assertThat(out)
                .as("the catalog's solution for the code, with its parameters filled in")
                .contains("Give `events` a primary key")
                .contains("write_mode: append");
    }

    /**
     * The connector API's keys reach the message field too, not only reason and solution - a host/port
     * check that fails carries {@code check.host.port.fail} as its message. Suppressing keys in two
     * fields and printing them in the third would put the unreadable one where the eye lands first.
     */
    @Test
    void testRendersOurOwnWordingWhenTheMessageItselfIsADiagnosticKey() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Tested(new ConnectionReport(
                "my-mongo", "mongodb", "FAILED",
                List.of(new ConnectionReport.Check("Check host port is valid", "FAILED",
                        "check.host.port.fail", "check.host.port.reason", "check.host.port.solution",
                        null)),
                1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("did not accept a connection");
        assertThat(out).doesNotContain("check.host.port.fail");
    }

    @Test
    void testRendersTheReportAsJsonWithTheOutputFlag() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = passedReport();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"connectionId\"").contains("\"my-mongo\"")
                .contains("\"outcome\"").contains("\"PASSED\"").contains("\"ping\"");
    }

    @Test
    void testRendersTheReportAsYamlWithTheOutputFlag() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = passedReport();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test my-mongo -o yaml")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("connectionId: my-mongo").contains("outcome: PASSED").contains("name: ping");
    }

    @Test
    void probesUseDedicatedSettingsWhenTheGenericSourceHasNoConfig() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact("my-mongo", "source", """
                version: tapstate/v1
                kind: source
                id: my-mongo
                connector: mongodb
                """));
        client.connectionSettingsOutcome = new ConnectionSettingsOutcome.Found(
                "mongodb", Map.of("uri", "mongodb://<redacted>@db.example/rows", "isUri", true));
        client.testOutcome = passedReport();
        client.discoverSchemaOutcome = new ConnectionDiscoverSchemaOutcome.Discovered(
                new ConnectionSchema("my-mongo", "mongodb", List.of(), 1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("test my-mongo");
        h.repl().dispatch("discover-schema my-mongo");
        assertThat(client.testCalls).hasSize(1);
        assertThat(client.discoverSchemaCalls).hasSize(1);
        assertThat(client.testCalls.getFirst()).contains("db.example/rows");
        assertThat(client.discoverSchemaCalls.getFirst()).contains("db.example/rows");
        assertThat(h.sink().toString()).doesNotContain("db.example/rows");
    }

    @Test
    void aRefusedDedicatedSettingsReadNeverRunsAProbe() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.connectionSettingsOutcome = new ConnectionSettingsOutcome.Rejected(
                "control.forbidden", "Protected Source read refused");
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("test my-mongo");
        h.repl().dispatch("discover-schema my-mongo");
        assertThat(client.testCalls).isEmpty();
        assertThat(client.discoverSchemaCalls).isEmpty();
        assertThat(h.sink().toString()).contains("control.forbidden", "Protected Source read refused");
    }

    @Test
    void testOnANonSourceIdReportsNotATestableConnectionAndDoesNotProbe() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(
                new RemoteArtifact("kfk2my", "pipeline", "version: tapstate/v1\nkind: pipeline\nid: kfk2my\n"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test kfk2my")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("kfk2my").containsIgnoringCase("not a testable connection").contains("pipeline");
        assertThat(client.testCalls).isEmpty();   // a non-connection is never probed
    }

    @Test
    void testForAMissingConnectionReportsNotFoundAndDoesNotProbe() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Absent();
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("test nope");

        assertThat(h.sink().toString()).contains("not found").contains("nope");
        assertThat(client.testCalls).isEmpty();
    }

    @Test
    void testWithNoIdReportsMissingOperandAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("test:").contains("missing operand");
        assertThat(client.getCalls).isEmpty();
        assertThat(client.testCalls).isEmpty();
    }

    @Test
    void testWhileConnectedButNotAuthenticatedReportsAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");   // connected, never logged in

        assertThat(h.repl().dispatch("test x")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330021").contains("test");
        assertThat(client.getCalls).isEmpty();
        assertThat(client.testCalls).isEmpty();
    }

    @Test
    void testRenderingAServerRejectionShowsTheCodeAndMessage() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("test my-mongo");

        assertThat(h.sink().toString()).contains("control.forbidden").contains("You lack the grade.");
    }

    @Test
    void testRenderingATimeoutIsCodedAndDistinctFromUnreachable() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.testOutcome = new ConnectionTestOutcome.TimedOut();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("test my-mongo");

        // A busy server is not a gone server: the timeout carries its own code and names the landing node.
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0330019").contains("node1:7900");
        assertThat(out).doesNotContain("unreachable");
    }

    @Test
    void aRefusedConnectionTestKeepsTheDiagnosticAndLegacyParametersInJson() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        var diagnostic = Map.<String, Object>of("cause", Map.of("message", "Peer reset"));
        var params = Map.<String, Object>of("connector", "mongodb");
        client.testOutcome = new ConnectionTestOutcome.Rejected(
                "TS0060001", "Unable to run the test", params, diagnostic);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("test my-mongo -o json");

        assertThat(io.tapstate.core.common.JsonReader.parse(h.sink().toString().substring(mark)))
                .isEqualTo(Map.of("code", "TS0060001", "message", "Unable to run the test",
                        "params", params, "diagnostic", diagnostic));
    }

    @Test
    void testOfflineReportsThatAConnectionIsRequired() {
        Harness h = harness(Path.of("tap-work"));

        assertThat(h.repl().dispatch("test my-mongo")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330020").contains("test");
    }

    // --- connection test result: `test-result <id>` reads back the connection's latest stored result ---

    /** A stored FAILED result carrying full per-check diagnostics — the read peer returns whatever last ran. */
    private static ConnectionTestResultOutcome.Found storedResult() {
        return new ConnectionTestResultOutcome.Found(new ConnectionReport("my-mongo", "mongodb", "FAILED",
                List.of(new ConnectionReport.Check("Login", "FAILED", "auth failed", "SCRAM rejected",
                        "check the password", "11000")),
                1752000000000L));
    }

    @Test
    void testResultReadsBackTheStoredReportWithoutRunningAProbe() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.testResultOutcome = storedResult();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test-result my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        // the report renders the last outcome, the connection + connector, and each check with its diagnostics
        assertThat(out).contains("FAILED").contains("my-mongo").contains("mongodb")
                .contains("Login").contains("auth failed");
        // it read the result under the session credential from the current landing node — no probe, no fetch
        assertThat(client.testResultCalls).containsExactly("jwt-tok@http://node1:7900/my-mongo");
        assertThat(client.testCalls).isEmpty();
        assertThat(client.getCalls).isEmpty();
    }

    @Test
    void testResultRendersTheStoredReportAsJsonWithTheOutputFlag() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.testResultOutcome = storedResult();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test-result my-mongo -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"connectionId\"").contains("\"my-mongo\"")
                .contains("\"outcome\"").contains("\"FAILED\"").contains("\"Login\"")
                .contains("\"connectorErrorCode\"").contains("\"11000\"");
    }

    @Test
    void testResultShowsSiblingCausesWithoutChangingTheRecordedOutcome() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Map<String, Object> diagnostic = Map.of(
                "code", "TS0060001",
                "causes", List.of(
                        Map.of("code", "PDK43001", "message", "Credentials refused", "references",
                                List.of(Map.of("type", "connection", "id", "my-mongo"))),
                        Map.of("message", "TLS was not accepted",
                                "cause", Map.of("message", "Peer closed the connection"), "truncated", true)));
        client.testResultOutcome = new ConnectionTestResultOutcome.Found(new ConnectionReport(
                "my-mongo", "mongodb", "FAILED",
                List.of(new ConnectionReport.Check("Login", "FAILED", "auth failed", null, null,
                        null, diagnostic)), 1752000000000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("test-result my-mongo");
        String output = h.sink().toString().substring(mark);
        assertThat(output.lines().toList()).containsSubsequence(
                "          TS0060001",
                "            PDK43001 Credentials refused",
                "            connection: my-mongo",
                "            TLS was not accepted",
                "              Peer closed the connection",
                "            [Diagnostic truncated]");
        assertThat(output).contains("FAILED", "auth failed");

        mark = h.sink().toString().length();
        h.repl().dispatch("test-result my-mongo -o json");
        var report = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(h.sink().toString().substring(mark));
        var check = (Map<?, ?>) ((List<?>) report.get("checks")).getFirst();
        assertThat(check.get("diagnostic")).isEqualTo(diagnostic);
        assertThat(client.testCalls).isEmpty();
    }

    @Test
    void testResultForANeverTestedConnectionReportsNotTestedYet() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.testResultOutcome = new ConnectionTestResultOutcome.Absent();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test-result my-mongo")).isTrue();

        // never-tested is a benign line, not a coded error nor a rendered report
        assertThat(h.sink().toString().substring(mark)).contains("my-mongo").containsIgnoringCase("not been tested");
    }

    @Test
    void testResultWithNoIdReportsMissingOperandAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("test-result")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("test-result:").contains("missing operand");
        assertThat(client.testResultCalls).isEmpty();
    }

    @Test
    void testResultWhileConnectedButNotAuthenticatedReportsAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");   // connected, never logged in

        assertThat(h.repl().dispatch("test-result x")).isTrue();

        // the not-authenticated state is a coded cli.* diagnostic naming the verb, not a bare string
        assertThat(h.sink().toString()).contains("TS0330021").contains("test-result");
        assertThat(client.testResultCalls).isEmpty();
    }

    @Test
    void testResultRenderingAServerRejectionShowsTheCodeAndMessage() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.testResultOutcome =
                new ConnectionTestResultOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("test-result my-mongo");

        assertThat(h.sink().toString()).contains("control.forbidden").contains("You lack the grade.");
    }

    @Test
    void testResultOfflineReportsThatAConnectionIsRequired() {
        Harness h = harness(Path.of("tap-work"));

        assertThat(h.repl().dispatch("test-result my-mongo")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330020").contains("test-result");
    }

    // --- schema discovery: `discover-schema <id>` discovers a stored connection's source model ---

    /** A discovered two-table model the schema verbs render — orders (with pk + index) and customers. */
    private static ConnectionSchema discoveredSchema() {
        return new ConnectionSchema("my-mongo", "mongodb",
                List.of(
                        new ConnectionSchema.Table("orders",
                                List.of(new ConnectionSchema.Field("id", "bigint"),
                                        new ConnectionSchema.Field("note", null)),
                                List.of("id"),
                                List.of(new ConnectionSchema.Index("pk_orders", List.of("id"), true))),
                        new ConnectionSchema.Table("customers",
                                List.of(new ConnectionSchema.Field("email", "varchar")),
                                List.of("email"),
                                List.of())),
                1752000000000L);
    }

    @Test
    void discoverSchemaFetchesTheStoredConnectionThenDiscoversAndRendersTheTables() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.discoverSchemaOutcome = new ConnectionDiscoverSchemaOutcome.Discovered(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("discover-schema my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        // the summary renders the connection + connector and one line per discovered table
        assertThat(out).contains("my-mongo").contains("mongodb")
                .contains("orders").contains("customers").contains("2 tables");
        // server-as-truth: it fetched the stored connection first, then posted the discovery with the
        // parsed connector + settings under the session credential
        assertThat(client.getCalls).containsExactly("jwt-tok@http://node1:7900/my-mongo");
        assertThat(client.discoverSchemaCalls).containsExactly(
                "jwt-tok@http://node1:7900/my-mongo[mongodb {host=db.internal, username=cdc}]");
    }

    @Test
    void discoverSchemaRendersTheModelAsJsonWithTheOutputFlag() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.discoverSchemaOutcome = new ConnectionDiscoverSchemaOutcome.Discovered(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("discover-schema my-mongo -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"connectionId\"").contains("\"my-mongo\"")
                .contains("\"tables\"").contains("\"orders\"").contains("\"primaryKey\"")
                .contains("\"discoveredAt\"");
    }

    @Test
    void discoverSchemaOnANonSourceIdReportsNotDiscoverableAndDoesNotDiscover() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(
                new RemoteArtifact("kfk2my", "pipeline", "version: tapstate/v1\nkind: pipeline\nid: kfk2my\n"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("discover-schema kfk2my")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("kfk2my").containsIgnoringCase("not a discoverable connection").contains("pipeline");
        assertThat(client.discoverSchemaCalls).isEmpty();
    }

    @Test
    void discoverSchemaWithNoIdReportsMissingOperandAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("discover-schema")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("discover-schema:").contains("missing operand");
        assertThat(client.getCalls).isEmpty();
        assertThat(client.discoverSchemaCalls).isEmpty();
    }

    @Test
    void discoverSchemaRenderingAServerRejectionShowsTheCodeAndMessage() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.discoverSchemaOutcome =
                new ConnectionDiscoverSchemaOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("discover-schema my-mongo");

        assertThat(h.sink().toString()).contains("control.forbidden").contains("You lack the grade.");
    }

    @Test
    void discoverSchemaRenderingATimeoutIsCodedAndDistinctFromUnreachable() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = storedConnection();
        client.discoverSchemaOutcome = new ConnectionDiscoverSchemaOutcome.TimedOut();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("discover-schema my-mongo");

        // Discovery drives a live round-trip to the remote database; a slow answer must not read as "gone".
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0330019").contains("node1:7900");
        assertThat(out).doesNotContain("unreachable");
    }

    @Test
    void discoverSchemaOfflineReportsThatAConnectionIsRequired() {
        Harness h = harness(Path.of("tap-work"));

        assertThat(h.repl().dispatch("discover-schema my-mongo")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330020").contains("discover-schema");
    }

    // --- register: local paths upload directly; published ids download, then upload ---------------

    @Test
    void registerUploadsALocalArtifactAndRendersTheRegistration(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "hash-abc", "1.3.5", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("registered").contains("orders").contains("hash-abc");
        // the artifact bytes (4) travel to the current landing node under the session credential
        assertThat(client.registerCalls).containsExactly("jwt-tok@http://node1:7900 x4");
    }

    @Test
    void registerDownloadsPublishedAtlasAndEnterpriseConnectorsById(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("enterprise", "hash-abc", "2.0.9", true));
        Harness h = onlineSession(workdir, client);
        List<URI> fetched = new ArrayList<>();
        byte[] jar = completeConnectorJar();
        h.repl().connectorFetcher((from, expected) -> {
            fetched.add(from);
            return PublishedConnectorArtifacts.Fetched.verified(jar);
        });
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register mongodb-atlas")).isTrue();
        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(h.repl().dispatch("register oracle")).isTrue();
        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(h.repl().dispatch("register sqlserver")).isTrue();
        assertThat(h.repl().lastExitCode()).isZero();

        assertThat(fetched).containsExactly(
                URI.create("https://github.com/tapstate/tapstate/releases/download/connectors-preview/mongodb-atlas-connector.jar"),
                URI.create("https://github.com/tapstate/tapstate/releases/download/connectors-preview/oracle-connector.jar"),
                URI.create("https://github.com/tapstate/tapstate/releases/download/connectors-preview/sqlserver-connector.jar"));
        assertThat(client.registerCalls).containsExactly(
                "jwt-tok@http://node1:7900 x" + jar.length,
                "jwt-tok@http://node1:7900 x" + jar.length,
                "jwt-tok@http://node1:7900 x" + jar.length);
        assertThat(h.sink().toString().substring(mark))
                .contains("downloading mongodb-atlas-connector.jar from github.com")
                .contains("downloading oracle-connector.jar from github.com")
                .contains("downloading sqlserver-connector.jar from github.com")
                .contains("uploading mongodb-atlas-connector.jar (" + jar.length + " B)")
                .contains("uploading oracle-connector.jar (" + jar.length + " B)")
                .contains("uploading sqlserver-connector.jar (" + jar.length + " B)");
    }

    @Test
    void registerPublishedAtlasFromPublicReleaseWhenEnabled(@TempDir Path workdir) {
        assumeTrue(Boolean.getBoolean("tapstate.it.published-connectors"),
                "requires the live public connector release");
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("mongodb-atlas", "hash-atlas", "2.0.5-SNAPSHOT", true));
        Harness h = onlineSession(workdir, client);

        assertThat(h.repl().dispatch("register mongodb-atlas")).isTrue();

        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(client.registerCalls).containsExactly("jwt-tok@http://node1:7900 x19764088");
        assertThat(h.sink().toString())
                .contains("downloading mongodb-atlas-connector.jar from github.com")
                .contains("uploading mongodb-atlas-connector.jar")
                .contains("registered  mongodb-atlas  hash-atlas");
    }

    @Test
    void registerPublishedAwsRdsMysqlFromPublicReleaseWhenEnabled(@TempDir Path workdir) {
        assumeTrue(Boolean.getBoolean("tapstate.it.published-connectors"),
                "requires the live public connector release");
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("aws-rds-mysql", "hash-rds", "2.0.5-SNAPSHOT", true));
        Harness h = onlineSession(workdir, client);

        assertThat(h.repl().dispatch("register aws-rds-mysql")).isTrue();

        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(client.registerCalls).containsExactly("jwt-tok@http://node1:7900 x47043627");
        assertThat(h.sink().toString())
                .contains("downloading aws-rds-mysql-connector.jar from github.com")
                .contains("uploading aws-rds-mysql-connector.jar")
                .contains("registered  aws-rds-mysql  hash-rds");
    }

    @Test
    void registerDownloadsFromTheConfiguredMirrorWithoutPollutingJson(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("sqlserver", "hash-sql", "2.0.9", true));
        Harness h = onlineSession(workdir, client,
                Map.of("TAPSTATE_CONNECTORS_URL", "https://mirror.example/connectors"));
        List<URI> fetched = new ArrayList<>();
        byte[] jar = completeConnectorJar();
        h.repl().connectorFetcher((from, expected) -> {
            fetched.add(from);
            return PublishedConnectorArtifacts.Fetched.verified(jar);
        });
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register sqlserver -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(fetched).containsExactly(
                URI.create("https://mirror.example/connectors/sqlserver-connector.jar"));
        assertThat(out).contains("\"connectorId\"").contains("\"sqlserver\"")
                .doesNotContain("downloading", "uploading");
    }

    @Test
    void anExistingFileNamedLikeAConnectorIdWinsOverTheDownload(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("oracle"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("local", "hash-local", "1.0", true));
        Harness h = onlineSession(workdir, client);
        h.repl().connectorFetcher((from, expected) -> {
            throw new AssertionError("a local file must not reach the release downloader");
        });

        assertThat(h.repl().dispatch("register oracle")).isTrue();

        assertThat(client.registerCalls).containsExactly("jwt-tok@http://node1:7900 x4");
        assertThat(h.sink().toString()).contains("uploading oracle (4 B)").doesNotContain("downloading");
    }

    @Test
    void aFailedPublishedDownloadIsCodedAndNeverUploaded(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(workdir, client);
        h.repl().connectorFetcher((from, expected) -> {
            throw new IOException("HTTP 404");
        });
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register oracle -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(out).contains("\"error\"").contains("TS0330015")
                .contains("oracle").contains("HTTP 404")
                .doesNotContain("uploading");
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void aSuccessfulErrorPageCannotBeUploadedAsAConnector(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(workdir, client);
        h.repl().connectorFetcher((from, expected) ->
                PublishedConnectorArtifacts.Fetched.unverified("not a jar".getBytes()));
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register sqlserver")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(out).contains("TS0330015")
                .contains("length does not match the published asset");
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void aTruncatedSuccessfulResponseIsCodedAndNeverUploaded(@TempDir Path workdir) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/connector.jar", exchange -> {
            exchange.sendResponseHeaders(200, 100);
            exchange.getResponseBody().write(new byte[] {(byte) 'P', (byte) 'K', 3, 4, 9});
            exchange.close();
        });
        server.start();
        try {
            URI truncated = URI.create(
                    "http://127.0.0.1:" + server.getAddress().getPort() + "/connector.jar");
            FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
            Harness h = onlineSession(workdir, client);
            PublishedConnectorArtifacts.Fetcher http = PublishedConnectorArtifacts.Fetcher.http();
            h.repl().connectorFetcher((ignored, expected) -> http.fetch(
                    truncated, new PublishedConnectorArtifacts.Artifact(100, "unused-after-truncation")));
            int mark = h.sink().toString().length();

            assertThat(h.repl().dispatch("register oracle")).isTrue();

            String out = h.sink().toString().substring(mark);
            assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
            assertThat(out).contains("TS0330015").contains("truncated")
                    .doesNotContain("uploading");
            assertThat(client.registerCalls).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test

    void registerRendersATimedOutOutcomeAsACodedDiagnosticDistinctFromUnreachable(@TempDir Path workdir)
            throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.TimedOut();
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar")).isTrue();

        // A timeout is a distinct, coded outcome — it must not be reported as the server being unreachable.
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0330019").contains("node1:7900");
        assertThat(out).doesNotContain("unreachable");
    }

    @Test
    void registerRendersAnAlreadyRegisteredArtifactAsANoOp(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "hash-abc", "1.3.5", false));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("already registered").contains("orders");
    }

    @Test
    void registerRendersTheRegistrationAsJsonWithTheOutputFlag(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "hash-abc", "1.3.5", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"connectorId\"").contains("\"orders\"")
                .contains("\"contentHash\"").contains("\"newlyRegistered\"");
    }

    @Test
    void registerRendersTheRegistrationAsYamlWithTheOutputFlag(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "hash-abc", "1.3.5", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar -o yaml")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("connectorId:").contains("orders")
                .contains("contentHash:").contains("hash-abc")
                .contains("newlyRegistered:");
    }

    @ParameterizedTest
    @ValueSource(strings = {"nope.jar", "nope.JAR"})
    void registerForAMissingFileReportsCannotReadAndDoesNotCallTheServer(String name, @TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.downloadOutcome = Optional.of(new ConnectorRegisterOutcome.Rejected("TS0380001", "Catalog refusal"));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register " + name)).isTrue();

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
        assertThat(h.sink().toString().substring(mark)).contains("register: cannot read", name);
        assertThat(client.downloadCalls).isEmpty();
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void registerWithAConnectorIdUsesTheServerCatalog(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.downloadOutcome = Optional.of(new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("mysql", "hash-mysql", "2.11.0", true)));
        Harness h = onlineSession(workdir, client);

        assertThat(h.repl().dispatch("register mysql")).isTrue();

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_OK);
        assertThat(client.downloadCalls).containsExactly("mysql");
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void registerWithNoOperandReportsMissingOperandAndDoesNotCallTheServer(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("register:").contains("missing operand");
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void registerRenderingAServerRejectionShowsTheCodeAndMessage(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Rejected(
                "TS0060006", "A different artifact already holds that id.");
        Harness h = onlineSession(workdir, client);

        h.repl().dispatch("register orders.jar");

        assertThat(h.sink().toString())
                .contains("TS0060006").contains("A different artifact already holds that id.");
    }

    @Test
    void registerRenderingAServerRejectionAsJsonEmitsAStructuredErrorDocument(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Rejected(
                "TS0060006", "A different artifact already holds that id.");
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"error\"")
                .contains("\"code\"").contains("TS0060006")
                .contains("\"message\"").contains("A different artifact already holds that id.");
    }

    @Test
    void registerRenderingAServerRejectionAsYamlEmitsAStructuredErrorDocument(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[] {1, 2, 3, 4});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Rejected(
                "TS0060017", "The artifact spec is not valid JSON.");
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar -o yaml")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("error:").contains("code:").contains("TS0060017")
                .contains("message:").contains("The artifact spec is not valid JSON.");
    }

    @Test
    void registerUploadsEveryJarInADirectoryAndReportsEachOutcome(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("orders.jar"), new byte[] {1});           // registered
        Files.write(dir.resolve("billing.jar"), new byte[] {1, 2});       // already registered (no-op)
        Files.write(dir.resolve("broken.jar"), new byte[] {1, 2, 3});     // rejected
        Files.write(dir.resolve("notes.txt"), new byte[] {1, 2, 3, 4});   // not a jar: skipped
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcomeByLength.put(1, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "h1", "1.0", true)));
        client.registerOutcomeByLength.put(2, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("billing", "h2", "1.0", false)));
        client.registerOutcomeByLength.put(3, new ConnectorRegisterOutcome.Rejected(
                "TS0060017", "The artifact spec is not valid JSON."));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("orders").contains("billing")
                .contains("already registered")
                .contains("TS0060017")
                .contains("3 artifacts");
        // only the three jars were uploaded; the .txt was skipped
        assertThat(client.registerCalls).hasSize(3);
    }

    @Test
    void registerUploadsADirectoryAsJsonWithAnArtifactArrayAndSummary(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("orders.jar"), new byte[] {1});
        Files.write(dir.resolve("broken.jar"), new byte[] {1, 2, 3});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcomeByLength.put(1, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "h1", "1.0", true)));
        client.registerOutcomeByLength.put(3, new ConnectorRegisterOutcome.Rejected(
                "TS0060017", "bad spec"));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("\"artifacts\"").contains("\"summary\"")
                .contains("\"artifact\"").contains("orders.jar").contains("broken.jar")
                .contains("\"connectorId\"").contains("orders")
                .contains("\"error\"").contains("TS0060017")
                .contains("\"total\"");
    }

    @Test
    void registerBatchCountsATimedOutArtifactSeparatelyAndKeepsUploadingTheRest(@TempDir Path workdir)
            throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        // Filename order drives the batch, so the timeout sits between two healthy uploads.
        Files.write(dir.resolve("a-ok.jar"), new byte[] {1});
        Files.write(dir.resolve("b-slow.jar"), new byte[] {1, 2});
        Files.write(dir.resolve("c-ok.jar"), new byte[] {1, 2, 3});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcomeByLength.put(1, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("alpha", "h1", "1.0", true)));
        client.registerOutcomeByLength.put(2, new ConnectorRegisterOutcome.TimedOut());
        client.registerOutcomeByLength.put(3, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("charlie", "h3", "1.0", true)));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors")).isTrue();

        String out = h.sink().toString().substring(mark);
        // The timed-out jar gets its own state and its own tally, kept apart from rejected and unreachable.
        assertThat(out).contains("b-slow.jar").contains("timed out").contains("1 timed out")
                .doesNotContain("unreachable");
        // Unlike an unreachable server, a timeout does not end the batch: the jar after it still uploads.
        assertThat(client.registerCalls).hasSize(3);
    }

    @Test
    void registerBatchAsJsonCarriesTheTimeoutCodeOnTheRowAndCountsItInTheSummary(@TempDir Path workdir)
            throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("a-ok.jar"), new byte[] {1});
        Files.write(dir.resolve("b-slow.jar"), new byte[] {1, 2});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcomeByLength.put(1, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("alpha", "h1", "1.0", true)));
        client.registerOutcomeByLength.put(2, new ConnectorRegisterOutcome.TimedOut());
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors -o json")).isTrue();

        // The machine surface must carry the code, not a prose sentence a caller would have to match on.
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("b-slow.jar")
                .contains("\"error\"").contains("TS0330019").contains("node1:7900")
                .contains("\"timedOut\"");
    }

    @ParameterizedTest
    @ValueSource(strings = {"json", "yaml"})
    void batchTimeoutRetainsItsServerAfterTheNextArtifactDisconnects(String format, @TempDir Path workdir)
            throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("a-slow.jar"), new byte[] {1});
        Files.write(dir.resolve("b-offline.jar"), new byte[] {1, 2});
        Files.write(dir.resolve("c-unattempted.jar"), new byte[] {1, 2, 3});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcomeByLength.put(1, new ConnectorRegisterOutcome.TimedOut());
        Harness h = onlineSession(workdir, client);
        client.beforeRegisterResult = size -> { if (size == 2) client.setHealthy(); };
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors -o " + format)).isTrue();

        assertThat(client.registerCalls).hasSize(2);
        assertThat(h.repl().session().isConnected()).isFalse();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("a-slow.jar", "b-offline.jar", "TS0330019",
                "node1:7900", "timedOut", "unreachable", "notAttempted")
                .doesNotContain("c-unattempted.jar");
    }

    @Test
    void registerUploadsADirectoryAsYamlWithAnArtifactArrayAndSummary(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("orders.jar"), new byte[] {1});
        Files.write(dir.resolve("broken.jar"), new byte[] {1, 2, 3});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcomeByLength.put(1, new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "h1", "1.0", true)));
        client.registerOutcomeByLength.put(3, new ConnectorRegisterOutcome.Rejected(
                "TS0060017", "bad spec"));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors -o yaml")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("artifacts:").contains("summary:")
                .contains("artifact:").contains("orders.jar").contains("broken.jar")
                .contains("connectorId:").contains("orders")
                .contains("error:").contains("TS0060017")
                .contains("total:");
    }

    @Test
    void registerOfADirectoryWithNoJarsReportsThatNoneWereFound(@TempDir Path workdir) throws Exception {
        Files.createDirectory(workdir.resolve("connectors"));
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors")).isTrue();

        assertThat(h.sink().toString().substring(mark)).containsIgnoringCase("no connector jars");
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void registerOfADirectoryStopsAndTakesTheSessionOfflineWhenTheServerIsUnreachable(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("a-first.jar"), new byte[] {1});
        Files.write(dir.resolve("b-second.jar"), new byte[] {1, 2});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(workdir, client);
        client.setHealthy();   // the server is now down: no member is reachable
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors")).isTrue();

        // a-first is attempted, fails over to no healthy member, and the batch stops before b-second
        assertThat(client.registerCalls).hasSize(1);
        assertThat(h.repl().session().isConnected()).isFalse();   // failover took the session offline
        String out = h.sink().toString().substring(mark);
        assertThat(out).containsIgnoringCase("connection lost")
                .containsIgnoringCase("not attempted");           // the un-tried jar is signalled, not dropped silently
    }

    @Test
    void registerContinuesPastAnUnreadableJarInADirectoryAndReportsIt(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("a-open.jar"), new byte[] {1});
        Path locked = dir.resolve("b-locked.jar");
        Files.write(locked, new byte[] {1, 2});
        Files.write(dir.resolve("c-open.jar"), new byte[] {1, 2, 3});
        assumeTrue(Files.getFileAttributeView(locked, PosixFileAttributeView.class) != null,
                "POSIX permissions required");
        Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
        assumeTrue(!Files.isReadable(locked), "permission enforcement required (skips when running as root)");
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("c", "h", "1.0", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();
        try {
            assertThat(h.repl().dispatch("register connectors")).isTrue();

            // a-open and c-open still upload; the unreadable b-locked is recorded, not fatal
            assertThat(client.registerCalls).hasSize(2);
            assertThat(h.sink().toString().substring(mark))
                    .containsIgnoringCase("cannot read").contains("b-locked.jar").contains("3 artifacts");
        } finally {
            Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    void registerADirectoryOnTheMachineSurfaceDoesNotEchoUploadingLines(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("orders.jar"), new byte[] {1});
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "h", "1.0", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors -o json")).isTrue();

        assertThat(h.sink().toString().substring(mark)).doesNotContain("uploading");
    }

    @Test
    void registerEchoesTheArtifactNameAndSizeBeforeUploading(@TempDir Path workdir) throws Exception {
        Files.write(workdir.resolve("orders.jar"), new byte[2048]);   // 2 KB
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("orders", "hash-abc", "1.3.5", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register orders.jar")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .containsIgnoringCase("uploading").contains("orders.jar").contains("KB");
    }

    @Test
    void registerEchoesEachArtifactBeforeUploadingItInADirectoryBatch(@TempDir Path workdir) throws Exception {
        Path dir = Files.createDirectory(workdir.resolve("connectors"));
        Files.write(dir.resolve("orders.jar"), new byte[1024]);
        Files.write(dir.resolve("billing.jar"), new byte[2048]);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.registerOutcome = new ConnectorRegisterOutcome.Registered(
                new RegisteredConnector("c", "h", "1.0", true));
        Harness h = onlineSession(workdir, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("register connectors")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .contains("uploading orders.jar").contains("uploading billing.jar");
    }

    @Test
    void registerWhileConnectedButNotAuthenticatedReportsAndDoesNotCallTheServer() {
        // The not-authenticated guard fires before the file is even read, so no file need exist.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");   // connected, never logged in

        assertThat(h.repl().dispatch("register orders.jar")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330021").contains("register");
        assertThat(client.registerCalls).isEmpty();
    }

    @Test
    void registerOfflineReportsThatAConnectionIsRequired() {
        Harness h = harness(Path.of("tap-work"));

        assertThat(h.repl().dispatch("register orders.jar")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330020").contains("register");
    }

    // --- schema read-back: `schema <id> [table]` reads the stored model without discovering ---

    @Test
    void schemaReadsBackTheStoredModelWithoutDiscovering() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Found(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("my-mongo").contains("mongodb").contains("orders").contains("customers");
        // it read the stored model under the session credential — no discovery, no artifact fetch
        assertThat(client.schemaCalls).containsExactly("jwt-tok@http://node1:7900/my-mongo");
        assertThat(client.discoverSchemaCalls).isEmpty();
        assertThat(client.getCalls).isEmpty();
    }

    @Test
    void schemaWithATableOperandRendersJustThatTable() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Found(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo orders")).isTrue();

        String out = h.sink().toString().substring(mark);
        // the single-table view names the table, its fields with types, the pk marker and the index
        assertThat(out).contains("orders").contains("id").contains("bigint").contains("pk")
                .contains("pk_orders").contains("unique");
        assertThat(out).doesNotContain("customers");
    }

    @Test
    void schemaNarrowedToATableNamesThatTableInTheView() {
        // `customers` shares no substring with its fields or indexes, so this witnesses the table name
        // itself being rendered — not an accident of an index name embedding it.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Found(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo customers")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("customers").contains("email").contains("varchar");
        assertThat(out).doesNotContain("orders");
    }

    @Test
    void schemaForATableNotInTheModelReportsItAndTheAvailableTables() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Found(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo no_such")).isTrue();

        String out = h.sink().toString().substring(mark);
        // an unknown table is a benign line naming the miss, not a crash or a rendered model
        assertThat(out).contains("no_such").containsIgnoringCase("not in the discovered model");
    }

    @Test
    void schemaRendersTheFilteredModelAsJsonWithTheOutputFlag() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Found(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo orders -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        // the machine form keeps the envelope shape with tables filtered to the requested one
        assertThat(out).contains("\"connectionId\"").contains("\"orders\"").doesNotContain("\"customers\"");
    }

    @Test
    void schemaForANeverDiscoveredConnectionReportsNotDiscoveredYet() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Absent();
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .contains("my-mongo").containsIgnoringCase("not been discovered");
    }

    @Test
    void schemaRenderingAServerRejectionShowsTheCodeAndMessage() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("schema my-mongo");

        assertThat(h.sink().toString()).contains("control.forbidden").contains("You lack the grade.");
    }

    @Test
    void schemaRendersTheModelAsYamlWithTheOutputFlag() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.schemaOutcome = new ConnectionSchemaOutcome.Found(discoveredSchema());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo -o yaml")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("connectionId: my-mongo").contains("name: orders").contains("unique: true");
    }

    @Test
    void schemaWithNoIdReportsMissingOperandAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("schema:").contains("missing operand");
        assertThat(client.schemaCalls).isEmpty();
    }

    @Test
    void schemaWithAnUnknownOptionReportsItAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo -x")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("schema:").contains("unknown option");
        assertThat(client.schemaCalls).isEmpty();
    }

    @Test
    void schemaWithAnUnknownOutputFormatReportsItAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo -o xml")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .contains("schema:").contains("unknown output format").contains("xml");
        assertThat(client.schemaCalls).isEmpty();
    }

    @Test
    void schemaWithTooManyOperandsReportsUsageAndDoesNotCallTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("schema my-mongo orders extra")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("schema:").contains("too many operands");
        assertThat(client.schemaCalls).isEmpty();
    }

    @Test
    void schemaOfflineReportsThatAConnectionIsRequired() {
        Harness h = harness(Path.of("tap-work"));

        assertThat(h.repl().dispatch("schema my-mongo")).isTrue();

        assertThat(h.sink().toString()).contains("TS0330020").contains("schema");
    }

    // --- server-as-truth: a connected read verb sources the server store, never the local workspace ---

    @Test
    void onlineLsSourcesTheServerAndNeverTheLocalWorkspace(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);   // a real local workspace: source/src_kfk + pipeline/kfk2my
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of());
        Harness h = harness(base, client, new ScriptedPrompter("pw"));
        // precondition: offline, ls really does read these local artifacts (so the guard below is load-bearing)
        h.repl().dispatch("ls");
        assertThat(h.sink().toString()).contains("src_kfk").contains("kfk2my");
        // once online, the same session's ls sources the (empty) server, not that local workspace
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        h.repl().dispatch("connect localhost:7900");
        h.repl().dispatch("login alice");
        int mark = h.sink().toString().length();
        h.repl().dispatch("ls");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("no resources");                    // the empty server ...
        assertThat(out).doesNotContain("src_kfk").doesNotContain("kfk2my");   // ... not the local files it just listed
    }

    @Test
    void onlineGetSourcesTheServerCanonicalNotTheLocalWorkspaceFileWithTheSameId(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);   // a real local source/src_kfk.tap.yml exists in the workspace
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact(
                "src_kfk", "source", "version: tapstate/v1\nkind: source\nid: src_kfk\nserver_marker: REMOTE\n"));
        Harness h = onlineSession(base, client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("get src_kfk");
        String out = h.sink().toString().substring(mark);
        // the server canonical is returned — carrying a marker the local file does not have — via the server call
        assertThat(out).contains("server_marker: REMOTE");
        assertThat(client.getCalls).containsExactly("jwt-tok@http://node1:7900/src_kfk");
    }

    @Test
    void applyWhileAuthenticatedSendsTheWorkspaceDraftsAndReportsTheOutcomes(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(List.of(
                new ApplyOutcome.Item("src_kfk", "source", "CREATED"),
                new ApplyOutcome.Item("kfk2my", "pipeline", "UNCHANGED")));
        Harness h = onlineSession(base, client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("apply")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("created").contains("src_kfk").contains("unchanged").contains("kfk2my");
        // one apply call carrying the three ws-valid drafts to the landing node with the credential
        assertThat(client.applyCalls).hasSize(1);
        assertThat(client.applyCalls.get(0)).startsWith("jwt-tok@http://node1:7900 x3");
    }

    @Test
    void applyDoesNotRetryAnAmbiguousWriteAfterFailover(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        URI node = URI.create("https://node1:7900");
        FakeControlPlane client = new FakeControlPlane(node);
        client.applyOutcome = new ApplyOutcome.Unreachable();
        Harness h = onlineSessionAtSecureNode(base, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(client.applyCalls).containsExactly("jwt-tok@https://node1:7900 x3");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(h.sink().toString().substring(mark)).contains("reconnected to node1:7900", "TS0330061");
        assertThat(h.repl().session().isConnected()).isTrue();
        assertThat(h.repl().session().landingNode()).isEqualTo(node);
    }

    @Test
    void applyReportsTheOriginalTargetAfterFailoverToAnotherNode(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        URI first = URI.create("https://node1:7900");
        URI second = URI.create("https://node2:7900");
        FakeControlPlane client = new FakeControlPlane(second);
        SplitHarness h = splitStreamHarness(base, client);
        h.repl().session().connect(List.of(first, second), first);
        h.repl().session().authenticate("jwt-tok", "alice", null, List.of(first, second), "urn:tapstate:cluster:test-cluster");

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(client.applyCalls).containsExactly("jwt-tok@https://node1:7900 x3");
        assertThat(client.probed).containsExactly(second);
        assertThat(h.repl().session().landingNode()).isEqualTo(second);
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(h.out().toString()).contains("reconnected to node2:7900");
        assertThat(h.err().toString().strip())
                .contains("TS0330061", "node1:7900", "Check the current resource state")
                .doesNotContain("node2:7900");
    }

    @Test
    void applyRendersTheServerWarningsOnStderrAndStillSucceeds(@TempDir Path base) throws Exception {
        // Any catalogued code serves as the stand-in: what is under test is that the CLI renders a
        // server-sent code from its own bundled catalog, message and solution alike, and that the note
        // lands on stderr so a piped stdout carries only the per-artifact outcome lines.
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(
                List.of(new ApplyOutcome.Item("src_kfk", "source", "CREATED")),
                List.of(new ApplyOutcome.Warning("TS0330001", Map.of("path", "source/src_kfk.tap.yml"))));
        SplitHarness h = onlineSplitStreamSession(base, client);

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(h.out().toString())
                .as("stdout stays the machine-readable outcome lines")
                .contains("created").contains("src_kfk")
                .doesNotContain("warning:");
        assertThat(h.err().toString())
                .contains("warning:")
                .contains("TS0330001")
                .as("the params are substituted into the catalogued message, not printed raw")
                .contains("An artifact already exists at source/src_kfk.tap.yml.")
                .as("the catalogued next-step hint rides along")
                .contains("Choose a different id or --out");
        assertThat(h.repl().lastExitCode())
                .as("a warning is a note about a batch that applied — it never changes the exit status")
                .isEqualTo(Cli.EXIT_OK);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0270001", "schema.column-name-reads-as-a-path"})
    void documentKeyWarningKeepsAppliedArtifactsAndSuccessfulExit(String code, @TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(
                List.of(new ApplyOutcome.Item("src_kfk", "source", "CREATED")),
                List.of(new ApplyOutcome.Warning(code, Map.of("pipeline", "orders", "source", "input",
                        "table", "sales", "column", "price.usd", "target", "output"))));
        SplitHarness h = onlineSplitStreamSession(base, client);
        assertThat(h.repl().dispatch("apply")).isTrue();
        assertThat(h.out().toString()).contains("created", "src_kfk").doesNotContain("warning:");
        assertThat(h.err().toString()).contains("warning:", code, "price.usd", "sales", "output", "escaped", "no index");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_OK);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0210016", "control.schema-derivation-incomplete"})
    void applyRefreshWarningExplainsCommittedArtifactsPartialModelsAndRetry(String code, @TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(
                List.of(new ApplyOutcome.Item("kfk2my", "pipeline", "CREATED")),
                List.of(new ApplyOutcome.Warning(code, Map.of(
                        "pipeline", "kfk2my", "causeCode", "TS0480001",
                        "causeParams", Map.of("detail", "test outage")))));
        SplitHarness h = onlineSplitStreamSession(base, client);

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(h.out().toString()).contains("created").contains("kfk2my").doesNotContain("warning:");
        assertThat(h.err().toString()).contains("warning:").contains("artifacts were applied")
                .contains("kfk2my").contains("TS0480001").contains("test outage")
                .contains("partially refreshed").contains("apply again").contains("Stop the pipeline");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_OK);
    }

    @Test
    void applyRendersAWarningWhoseCodeTheCatalogDoesNotKnowAsItsBareCode(@TempDir Path base) throws Exception {
        // A server one version ahead can send a code this CLI's catalog has never heard of. Rendering it
        // as its bare code keeps the finding visible and machine-greppable; dropping it would turn a
        // version skew into silence, which is the exact failure this channel exists to end.
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(
                List.of(new ApplyOutcome.Item("src_kfk", "source", "CREATED")),
                List.of(new ApplyOutcome.Warning("nest.a-code-from-a-newer-server", Map.of())));
        SplitHarness h = onlineSplitStreamSession(base, client);

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(h.err().toString()).contains("warning:").contains("nest.a-code-from-a-newer-server");
        assertThat(h.out().toString()).contains("created").contains("src_kfk");
    }

    @Test
    void applyWithNoWarningsPrintsNothingOnStderr(@TempDir Path base) throws Exception {
        // The positive control for the two above: the same apply, minus the findings, leaves stderr
        // untouched — so a "warning:" line can only have come from a server that sent one.
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(
                List.of(new ApplyOutcome.Item("src_kfk", "source", "CREATED")), List.of());
        SplitHarness h = onlineSplitStreamSession(base, client);
        int mark = h.err().toString().length();

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(h.err().toString().substring(mark)).isEmpty();
        assertThat(h.out().toString()).contains("created").contains("src_kfk");
    }

    @Test
    void applyOfOneResourceWithAPreconditionCarriesItOnThatDraft(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(
                List.of(new ApplyOutcome.Item("src_kfk", "source", "UPDATED")));
        Harness h = onlineSession(base, client);
        String hash = "e".repeat(64);

        assertThat(h.repl().dispatch("apply source/src_kfk.tap.yml --if-match " + hash)).isTrue();

        assertThat(client.appliedDrafts).hasSize(1);
        assertThat(client.appliedDrafts.get(0))
                .singleElement()
                .extracting(LocalDraft::expectedContentHash)
                .isEqualTo(hash);
    }

    /**
     * A batch precondition would be a lie: one hash cannot describe several resources, and picking one to
     * attach it to would silently leave the rest unguarded. Refusing before the request is the whole point
     * — the alternative is an edit that lands for every resource the caller was not thinking about.
     */
    @Test
    void applyOfAMultiResourceBatchWithAPreconditionIsRefusedBeforeAnythingIsSent(@TempDir Path base)
            throws Exception {
        copyWorkspace("/ws-valid", base);   // three resources
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(base, client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("apply --if-match " + "e".repeat(64))).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("error:").contains("TS0330027");
        assertThat(out).contains("3");
        assertThat(client.applyCalls).isEmpty();
    }

    @Test
    void applyWithoutAPreconditionSendsDraftsThatDeclareNone(@TempDir Path base) throws Exception {
        // The backward-compatibility half, asserted on the wire value rather than on the outcome: a draft
        // that silently acquired a hash would start refusing callers who never asked for the check.
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(List.of());
        Harness h = onlineSession(base, client);

        assertThat(h.repl().dispatch("apply")).isTrue();

        assertThat(client.appliedDrafts).hasSize(1);
        assertThat(client.appliedDrafts.get(0))
                .allSatisfy(d -> assertThat(d.expectedContentHash()).isNull());
    }

    @Test
    void applySubstitutesReferencesFromTheEnvironmentBeforeSendingTheDrafts(@TempDir Path base) throws Exception {
        Files.createDirectory(base.resolve("source"));
        Files.writeString(base.resolve("source").resolve("tgt.tap.yml"),
                "version: tapstate/v1\nkind: source\nid: tgt\nconnector: mongodb\n"
                        + "config: { uri: \"${MONGO_URI}\" }\n");
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Applied(List.of(new ApplyOutcome.Item("tgt", "source", "CREATED")));
        Harness h = onlineSession(base, client, Map.of("MONGO_URI", "mongodb://127.0.0.1:27017/demo"));

        assertThat(h.repl().dispatch("apply")).isTrue();

        // the value reaches the wire, not the reference: the server is handed a config it can dial
        assertThat(client.appliedDrafts).hasSize(1);
        String sent = client.appliedDrafts.get(0).get(0).content();
        assertThat(sent).contains("mongodb://127.0.0.1:27017/demo").doesNotContain("${");
    }

    @Test
    void applyRefusesAnUndefinedVariableAndSendsNothing(@TempDir Path base) throws Exception {
        Files.createDirectory(base.resolve("source"));
        Files.writeString(base.resolve("source").resolve("tgt.tap.yml"),
                "version: tapstate/v1\nkind: source\nid: tgt\nconnector: mongodb\n"
                        + "config: { uri: \"${MONGO_URI}\" }\n");
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(base, client, Map.of());
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("apply")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0010018").contains("MONGO_URI").contains("tgt.tap.yml");
        // nothing left the client: a reference that cannot be resolved is not the server's problem to
        // discover, and a literal ${...} on the wire would surface as a connector failure far from here
        assertThat(client.applyCalls).isEmpty();
    }

    @Test
    void applyReportsBenignlyWhenTheWorkspaceTreeCannotBeReadInsteadOfCrashing(@TempDir Path base) throws Exception {
        // a subdirectory that cannot be listed makes Files.walk raise UncheckedIOException mid-traversal;
        // apply must render a benign "cannot read" line, not let that escape and crash the REPL session
        Path locked = Files.createDirectory(base.resolve("source"));
        Files.writeString(locked.resolve("s.tap.yml"), "version: tapstate/v1\nkind: source\nid: x\n");
        assumeTrue(Files.getFileAttributeView(locked, PosixFileAttributeView.class) != null,
                "POSIX permissions required to make a subdirectory unreadable");
        Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
        assumeTrue(!Files.isReadable(locked), "permission enforcement required (skips when running as root)");
        try {
            FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
            Harness h = onlineSession(base, client);
            int mark = h.sink().toString().length();
            assertThat(h.repl().dispatch("apply")).isTrue();   // must not throw out of dispatch
            assertThat(h.sink().toString().substring(mark)).contains("apply:").contains("cannot read");
            assertThat(client.applyCalls).isEmpty();
        } finally {
            Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    void applyWithNoDraftsInTheWorkspaceReportsBenignlyAndDoesNotCallTheServer(@TempDir Path base) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(base, client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("apply")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("apply:").contains("no");
        assertThat(client.applyCalls).isEmpty();
    }

    @Test
    void applyRenderingAServerRejectionShowsTheCodeAndMessage(@TempDir Path base) throws Exception {
        copyWorkspace("/ws-valid", base);
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.applyOutcome = new ApplyOutcome.Rejected("TS0010009", "Not a known kind.");
        Harness h = onlineSession(base, client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("apply");
        assertThat(h.sink().toString().substring(mark)).contains("TS0010009").contains("Not a known kind.");
    }

    @Test
    void lsRenderingAServerRejectionShowsTheCodeAndMessageAndDoesNotFailOver() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Rejected("control.forbidden", "You lack the grade.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int probesBefore = client.probed.size();
        int mark = h.sink().toString().length();
        h.repl().dispatch("ls");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("control.forbidden").contains("You lack the grade.");
        // a coded refusal is not a transport failure: it must not trigger failover
        assertThat(out).doesNotContain("reconnected").doesNotContain("connection lost");
        assertThat(client.probed.size()).isEqualTo(probesBefore);
    }

    @Test
    void lsWithAnEmptyServerStorePrintsNoResources() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("ls");
        assertThat(h.sink().toString().substring(mark)).contains("no resources");
    }

    @Test
    void applyWhileOfflineFallsThroughToTheConnectionRequiredNotice() {
        Harness h = harness();   // offline: apply is a connected verb, so the offline notice fires
        assertThat(h.repl().dispatch("apply")).isTrue();
        assertThat(h.sink().toString()).contains("TS0330020");
    }

    @Test
    void getWhileOfflineFallsThroughToTheConnectionRequiredNotice() {
        Harness h = harness();   // offline: get is a connected verb, discoverable rather than unknown
        assertThat(h.repl().dispatch("get x")).isTrue();
        assertThat(h.sink().toString()).contains("TS0330020");
    }

    // --- pipeline lifecycle verbs route online to POST /api/pipelines/{id}:{verb} ------------------

    @Test
    void startWhileAuthenticatedRoutesToTheServerAndPrintsTheNewState() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("start pl1")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("pl1").contains("running");
        assertThat(client.lifecycleCalls).containsExactly("jwt-tok@http://node1:7900 start pl1");
    }

    // ---- restart: composed here out of the four verbs, never a fifth ----------------------------

    @Test
    void restartOnARunningPipelineCyclesItAndCarriesOn() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        // Running when asked, paused once the pause has been carried out.
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "RUNNING"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "PAUSED"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        // The order is the assertion. A resume before the pause, or a stop anywhere in here, is a
        // different act on the pipeline's state -- and all three end with it running again.
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 pause pl1",
                "jwt-tok@http://node1:7900 resume pl1");
    }

    @Test
    void restartDoesNotStartOrPauseWhenAggregateStatusHasNoRuntimeObservation() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.NoObservation();
        client.explainOutcome = new ExplainOutcome.Rejected(
                "TS0400001", "No observation is available for pipeline pl1.");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(client.explainCalls).containsExactly("jwt-tok@http://node1:7900/pl1");
        assertThat(h.sink().toString())
                .contains("TS0400001")
                .contains("No observation is available for pipeline pl1.");
    }

    @Test
    void restartDoesNotResumeUntilThePauseHasBeenCarriedOut() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        // Still running for two polls after the pause was accepted, then paused.
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "RUNNING"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "RUNNING"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "RUNNING"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "PAUSED"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        // This is the case. A pipeline has one slot for its intent and the converge side samples it, so
        // a resume written before the pause has been read leaves only itself -- asking for the state the
        // pipeline is already in, which actuates nothing while every face reports success. The pipeline
        // never stops, and nothing anywhere says so. What separates the two verbs is this wait, and the
        // count of status reads is the only place from here that it is observable at all.
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 pause pl1",
                "jwt-tok@http://node1:7900 resume pl1");
        assertThat(client.statusCalls)
                .as("one read to learn it is running, then reads until the pause is what it actually is")
                .hasSizeGreaterThan(2);
    }

    @Test
    void restartThatNeverSeesThePauseCarriedOutResumesNothingAndSaysSo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        // It never reports paused, which is what a converge side that has stopped looks like.
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "PAUSED", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client,
                Map.of("TAPSTATE_RESTART_PAUSE_TIMEOUT_MS", "0"));

        h.repl().dispatch("restart pl1");

        // Giving up without resuming is the answer, not a half-done one: the pipeline is on its way to
        // paused and will stay there, which somebody can act on. A resume sent here would be the very
        // write that erases the pause nobody has read yet.
        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 pause pl1");
        // The state it is in, not the one it is not: a pipeline that failed while pausing never
        // reports paused either, and one message for both sends half of them to wait for nothing.
        assertThat(h.sink().toString()).contains("it is still running");
        assertThat(h.sink().toString()).contains("running restart again picks it up");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0280002", "lifecycle.incompatible-revision"})
    void restartOnAPipelineWhoseDefinitionChangedNamesTheOptionThatWorks(String code) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "RUNNING"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "PAUSED"));
        // The pause goes through; the resume is refused because the definition moved under the run.
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "PAUSED", "rev-old");
        client.lifecycleOutcomeByVerb.put("resume", new LifecycleOutcome.Rejected(
                code, "rev-old is not rev-new."));
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        // The refusal is correct and the obvious advice is wrong: nothing about trying again changes the
        // definition, so a caller told to retry retries forever. What they can actually do is named.
        assertThat(h.sink().toString()).contains("--rerun");
        assertThat(h.sink().toString()).doesNotContain("running restart again picks it up");
    }

    @Test
    void restartLeftPausedByAnOrdinaryRefusalSaysTryingAgainWorks() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "RUNNING"));
        client.statusOutcomes.add(new StatusOutcome.Found("pl1", "PAUSED"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "PAUSED", "rev-old");
        client.lifecycleOutcomeByVerb.put("resume", new LifecycleOutcome.Rejected(
                "lifecycle.illegal-transition", "Not paused."));
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        // Its pair above. Every other refusal leaves the pipeline paused with everything it had, and
        // retrying is a real answer -- so telling both kinds the same thing makes one of them a lie.
        assertThat(h.sink().toString()).contains("running restart again picks it up");
    }

    @Test
    void restartOnAPausedPipelineOnlyResumesIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "PAUSED");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        // Pausing something already paused is refused by the state machine, so a restart that always
        // paused first would fail here -- on a pipeline whose owner asked for the ordinary thing.
        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 resume pl1");
    }

    @Test
    void restartOnACleanPipelineSaysItIsAFullRun() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "STOPPED");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        assertThat(client.lifecycleCalls).containsExactly("jwt-tok@http://node1:7900 start pl1");
        // This assertion is the case. Both outcomes end with the pipeline running, and which one
        // happened shows only in how much of the source gets read -- hours later, if at all. An
        // implementation that degraded quietly passes every other assertion here.
        assertThat(h.sink().toString())
                .contains("no position to carry on from")
                .contains("reads everything from the start");
    }

    @Test
    void restartRerunClearsWhatThePipelineHasAndThenStartsIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1 --rerun -y");

        // The stop carries the clearing answer, and nothing here reads the pipeline's state first: what
        // --rerun asks for is the same whatever the pipeline was doing.
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 stop pl1 purgeState=true",
                "jwt-tok@http://node1:7900 start pl1");
    }

    @Test
    void restartRerunDoesNotStartWhenTheStopWasRefused() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Rejected("lifecycle.illegal-transition", "Not running.");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1 --rerun -y");

        // A start after a refused stop would run a pipeline whose owner asked for it to be re-read from
        // scratch, without the clearing that makes it one -- so it would carry on while reporting the
        // opposite. The refusal ends the sequence.
        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 stop pl1 purgeState=true");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void restartRerunWhoseStartIsRefusedAfterTheStopSaysWhatThatLeftBehind(boolean confirmed) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcomeByVerb.put("stop", new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc"));
        client.lifecycleOutcomeByVerb.put(
                "start", new LifecycleOutcome.Rejected("lifecycle.artifact-missing", "No such pipeline."));
        client.statusOutcome = confirmed
                ? new StatusOutcome.NoObservation(new StatusOutcome.StopDetails("CLEARED", null, null, Map.of()))
                : new StatusOutcome.NoObservation();
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1 --rerun -y");

        // Both verbs really went, in that order: without this the case could pass on a run that was
        // refused before the stop, which is a different situation with nothing to report.
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 stop pl1 purgeState=true",
                "jwt-tok@http://node1:7900 start pl1");

        String out = h.sink().toString();
        if (confirmed) {
            assertThat(out).contains("state is cleared. Start it with: tapstate start pl1");
        } else {
            assertThat(out).contains("clear result is unconfirmed").doesNotContain("state is cleared", "Start it with");
        }
    }

    @Test
    void restartOnAFailedPipelineCarriesOnFromWhereItGotTo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "FAILED", "TS0440008", "its job died");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart pl1");

        // purgeState=false is the whole case. The same two verbs with the clearing answer would also
        // leave the pipeline running -- and would have thrown away the position the failed run reached,
        // so the next run reads the entire source. Both look identical until it is well under way, and
        // only this argument tells them apart.
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 stop pl1 purgeState=false",
                "jwt-tok@http://node1:7900 start pl1");
    }

    // ---- start checks: every verb that ends in a start asks them the same way ---------------------

    /**
     * A server whose start checks ask one question, about the rows already in orders: a start that carries
     * an answer goes ahead, and one that does not is stopped to ask -- which is how the server decides it.
     */
    private static void asksAboutOrders(FakeControlPlane client) {
        Map<String, Object> report = StartCheckReports.report("NEEDS_CONFIRMATION", StartCheckReports.notEmpty("orders"));
        client.startChecksByIntent.put("start", new StartChecksOutcome.Found(StartChecks.parse(report)));
        client.startChecksByIntent.put("rerun", new StartChecksOutcome.Found(StartChecks.parse(StartCheckReports
                .withIntent(StartCheckReports.report("NEEDS_CONFIRMATION", StartCheckReports.notEmpty("orders")),
                        "RERUN"))));
        client.startResponder = decisions -> decisions.isEmpty() ? StartCheckReports.stoppedBy(report)
                : StartCheckReports.started(report, List.of(), List.of());
    }

    /** The commands a refusal printed for answering it, in the order printed. */
    private static List<String> answeringCommands(String output) {
        String marker = "Answer them on the command line: ";
        int at = output.indexOf(marker);
        assertThat(at).as("the line that prints the commands, in:%n%s", output).isNotNegative();
        return List.of(output.substring(at + marker.length()).lines().findFirst().orElseThrow().split(" \\| "));
    }

    @Test
    void everyCommandAStartWithNobodyToAskPrintsStartsThePipelineWhenRunAsPrinted() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("start pl1");

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(h.sink().toString()).contains("TS0330028");
        List<String> commands = answeringCommands(h.sink().toString());
        assertThat(commands).containsExactly("tapstate start pl1 --decide target-not-empty=clear",
                "tapstate start pl1 --decide target-not-empty=keep", "tapstate start pl1 -y");
        // Run as printed: each one starts the pipeline, with the answer it names.
        for (String command : commands) {
            client.startCalls.clear();
            h.repl().dispatch(command.substring("tapstate ".length()));
            assertThat(h.repl().lastExitCode()).as(command).isZero();
            assertThat(client.startCalls).as(command).last().asString().contains(
                    "target-not-empty/warehouse/orders=" + (command.endsWith("=clear") ? "clear" : "keep"));
        }
    }

    @Test
    void aStartThatGotNoAnswerIsNotSentToAnotherMember() {
        FakeControlPlane client = new FakeControlPlane(
                URI.create("http://localhost:7900"), URI.create("http://localhost:7901"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.startAttempts.add(new StartAttempt.Unreachable(true));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        int mark = h.sink().toString().length();

        h.repl().dispatch("start pl1");

        // It may have gone ahead on the member that got it; sent to another, it is a second start.
        assertThat(client.startCalls).hasSize(1);
        assertThat(h.sink().toString().substring(mark))
                .contains("TS0330034").contains("tapstate status pl1")
                .doesNotContain("reconnected");
    }

    @Test
    void aDecideAgainstAServerWithoutStartChecksNeverSendsTheStart() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("start pl1 --decide target-not-empty=clear");

        // Such a server would start it and drop the answer, keeping the rows the answer said to clear.
        assertThat(client.startCheckReads).containsExactly("start pl1");
        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(h.sink().toString()).contains("TS0330029");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-y", "--yes", "--non-interactive"})
    void startTakesEverySpellingOfDoNotAsk(String flag) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> true);

        h.repl().dispatch("start pl1 " + flag);

        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(client.startCalls).containsExactly("pl1 []",
                "pl1 [target-not-empty/warehouse/orders=keep] ifMatch=" + StartCheckReports.HASH);
    }

    @Test
    void aStartPrintingADocumentNeverAsksEvenAtATerminal() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> true);

        h.repl().dispatch("start pl1 -o json");

        assertThat(prompter.offered).isEmpty();
        assertThat(client.startCalls).containsExactly("pl1 []");
        assertThat(h.sink().toString()).contains("\"code\"").contains(StartCheckReports.NEEDS_CONFIRMATION);
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    @Test
    void checksOnlyReadsTheChecksAndStartsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("start pl1 --checks-only");

        assertThat(client.startCheckReads).containsExactly("start pl1");
        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(h.sink().toString()).contains("orders on warehouse already holds 5 rows.");
        // a start would be asked, so this is not a green light for a script
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    @ParameterizedTest
    @ValueSource(strings = {"start pl1 --checks-only -y", "start pl1 --decide target-not-empty",
            "start pl1 --decide =clear", "start pl1 --bogus"})
    void aStartLineThatCannotBeReadIsAUsageErrorAndCallsNothing(String line) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch(line);

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
        assertThat(client.startCheckReads).isEmpty();
        assertThat(client.lifecycleCalls).isEmpty();
    }

    @Test
    void aRerunAsksItsStartChecksBeforeStoppingAndACancelThereStopsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();   // nothing typed: the last option, cancel
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> true);

        h.repl().dispatch("restart pl1 --rerun");

        assertThat(client.startCheckReads).containsExactly("rerun pl1");
        assertThat(prompter.offered).hasSize(1);
        assertThat(prompter.offered.getFirst().getLast()).isEqualTo("cancel");
        // the clearing question is never reached, and nothing was stopped
        assertThat(prompter.questions).isEmpty();
        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void aRerunAnsweredAtATerminalStopsThenStartsWithThoseAnswers() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter("keep  Keep the rows already in orders", "yes");
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> true);

        h.repl().dispatch("restart pl1 --rerun");

        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 stop pl1 purgeState=true", "jwt-tok@http://node1:7900 start pl1");
        assertThat(client.startCalls).containsExactly(
                "pl1 [target-not-empty/warehouse/orders=keep] ifMatch=" + StartCheckReports.HASH);
        assertThat(prompter.questions).containsExactly("Clear pl1? Type yes to go ahead");
    }

    @Test
    void aRerunWithNobodyToAskPrintsTheRerunCommandsAndStopsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 --rerun");

        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(answeringCommands(h.sink().toString())).containsExactly(
                "tapstate restart pl1 --rerun --decide target-not-empty=clear",
                "tapstate restart pl1 --rerun --decide target-not-empty=keep", "tapstate restart pl1 --rerun -y");
    }

    @ParameterizedTest
    @ValueSource(strings = {"409", "412"})
    void aRerunWhoseStartIsRefusedAfterTheStopSaysWhatThatLeftBehind(String status) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.NoObservation(new StatusOutcome.StopDetails("CLEARED", null, null, Map.of()));
        client.startChecksByIntent.put("rerun", new StartChecksOutcome.Found(StartChecks.parse(StartCheckReports
                .withIntent(StartCheckReports.report("NEEDS_CONFIRMATION", StartCheckReports.notEmpty("orders")),
                        "RERUN"))));
        client.lifecycleOutcomeByVerb.put("stop", new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc"));
        // Between the questions and the start something changed: the target now refuses the start, or the
        // definition moved under the answers.
        client.startAttempts.add(status.equals("409")
                ? new StartAttempt.Stopped("lifecycle.start-blocked", Map.of("pipeline", "pl1"), "pl1 cannot start",
                        StartChecks.parse(StartCheckReports.report("BLOCKED", StartCheckReports.blocked("orders"))))
                : new StartAttempt.Rejected("pipeline.version-conflict", Map.of("id", "pl1"), "pl1 changed",
                        List.of()));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 --rerun -y");

        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 stop pl1 purgeState=true", "jwt-tok@http://node1:7900 start pl1");
        assertThat(h.sink().toString())
                .contains(status.equals("409") ? "lifecycle.start-blocked" : "pipeline.version-conflict")
                // a report that changed since the questions were asked is shown: it is why the start refused
                .contains(status.equals("409") ? "and on_full_load is fail." : "pl1 changed")
                .contains("restart: pl1 state is cleared.")
                .contains("Start it with: tapstate start pl1");
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rerunReportsTheClearingFailureBeforeAnyRetryInstructions(boolean supportsChecks) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcomeByVerb.put("stop", new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc"));
        client.lifecycleOutcomeByVerb.put("start", new LifecycleOutcome.Rejected("TS0480015", "Start is fenced"));
        if (supportsChecks) {
            client.startChecksByIntent.put("rerun", new StartChecksOutcome.Found(StartChecks.parse(StartCheckReports
                    .withIntent(StartCheckReports.report("NEEDS_CONFIRMATION", StartCheckReports.notEmpty("orders")),
                            "RERUN"))));
            client.startAttempts.add(new StartAttempt.Rejected("TS0480015", Map.of(), "Start is fenced", List.of()));
        }
        client.statusOutcome = new StatusOutcome.NoObservation(new StatusOutcome.StopDetails(
                "CLEARING", "io.clear-result-test", "Retain the original clearing evidence", Map.of("pipeline", "pl1")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 --rerun -y");

        assertThat(h.sink().toString()).contains("Retain the original clearing evidence")
                .doesNotContain("is still clearing", "state is cleared", "Start it with");
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void aRestartThatLandsOnAStartAsksItsStartChecksToo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        client.statusOutcome = new StatusOutcome.Found("pl1", "STOPPED");
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1");

        assertThat(client.startCalls).containsExactly("pl1 []");
        assertThat(h.sink().toString()).contains("TS0330028");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    @Test
    void aRestartWithoutAggregateObservationKeepsItsAnswersWhenExplanationFindsTheState() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        client.statusOutcome = new StatusOutcome.NoObservation();
        client.explainOutcome = noMatch("pl1", "STOPPED", 0L);
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 --decide target-not-empty=keep");

        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(client.startCalls).last().isEqualTo(
                "pl1 [target-not-empty/warehouse/orders=keep] ifMatch=" + StartCheckReports.HASH);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-y", "--yes", "--non-interactive"})
    void aRestartOfAFailedPipelineAnswersItsStartChecksWhenToldNotToAsk(String flag) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        asksAboutOrders(client);
        client.statusOutcome = new StatusOutcome.Found("pl1", "FAILED", "TS0440008", "its job died");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 " + flag);

        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(client.lifecycleCalls).first().isEqualTo("jwt-tok@http://node1:7900 stop pl1 purgeState=false");
        assertThat(client.startCalls).containsExactly("pl1 []",
                "pl1 [target-not-empty/warehouse/orders=keep] ifMatch=" + StartCheckReports.HASH);
    }

    @Test
    void statusPrintsTheStateLineFirstAndTheAnswerUnderIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 252_000L);
        client.explainOutcome = stale("pl1", "RUNNING", 252_000L);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        // The state line is untouched and still first: anything that reads this output by its first line
        // keeps working, and the answer is added below rather than replacing what was there.
        assertThat(out.lines().findFirst().orElseThrow()).isEqualTo("pl1  running");
        assertThat(out).contains("why:").contains("publisher may have stopped").contains("4m12s");
        assertThat(out).contains("read       status.observedAgeMillis = 252000");
        assertThat(out).contains("next       ");
    }

    @Test
    void statusThatTheSharedExplanationAnsweredDoesNotReadMovementOrSnapshot() {
        // A reading this old makes every other face a re-read of the same old observation, so asking them
        // costs two round trips to learn nothing. Pinned because the cost is invisible in the output.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 252_000L);
        client.explainOutcome = stale("pl1", "RUNNING", 252_000L);
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("status pl1");

        assertThat(client.metricsCalls).isEmpty();
        assertThat(client.snapshotCalls).isEmpty();
    }

    @Test
    void statusRendersTheServerNoMatchAndDoesNotRebuildItFromOtherFaces() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        client.metricsOutcome = new MetricsOutcome.Found(
                "pl1", Map.of("errors.connector.write-failed", 1L, "recordCount", 128L));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        // Its opposite is the failure mode: five rules coming up empty is a statement about five rules,
        // and printing it as a clean bill of health is the product defaulting to healthy on thin signals.
        assertThat(out).contains("No diagnostic rule matched");
        assertThat(out).contains("cannot say Whether the source has changes waiting");
        assertThat(client.explainCalls).hasSize(1);
        assertThat(client.metricsCalls).hasSize(1);
        assertThat(client.snapshotCalls).isEmpty();
    }

    /** A metrics reading whose facts say the run has moved {@code out} rows across two tables, observed at {@code at}. */
    private static MetricsOutcome.Found moved(java.time.Instant at, long out, long lagSeconds) {
        return new MetricsOutcome.Found("pl1", Map.of("recordCount", out), Map.of(), List.of(), List.of(
                new MetricsOutcome.FactPoint("tapstate.pipeline.records",
                        Map.of("direction", "out", "tapstate.table.id", "orders"), at, out - out / 3),
                new MetricsOutcome.FactPoint("tapstate.pipeline.records",
                        Map.of("direction", "out", "tapstate.table.id", "items"), at, out / 3),
                new MetricsOutcome.FactPoint("tapstate.pipeline.lag",
                        Map.of("tapstate.table.id", "orders"), at, lagSeconds)));
    }

    private static ExplainOutcome.Found noMatch(String id, String state, Long ageMillis) {
        return new ExplainOutcome.Found(id, state, "NO_MATCH", "No diagnostic rule matched.",
                ageMillis == null ? null : "2026-09-17T10:00:00Z", ageMillis,
                ageMillis == null ? "UNKNOWN" : "FRESH",
                List.of(new ExplainOutcome.Evidence("status", "observedAgeMillis", ageMillis)),
                List.of("Whether the source has changes waiting is not measured."), null, null);
    }

    /** {@code answer} beside the plan of a run on three members: a source held to one, a sink three per member. */
    private static ExplainOutcome.Found planned(ExplainOutcome.Found answer) {
        return new ExplainOutcome.Found(answer.pipelineId(), answer.state(), answer.kind(), answer.message(),
                answer.observedAt(), answer.observedAgeMillis(), answer.freshness(), answer.evidence(),
                answer.cannotSay(), answer.next(), answer.pending(),
                new ExplainOutcome.Plan(3L, 7L, 11L, List.of("m1", "m2", "m3"), List.of(
                        new ExplainOutcome.PlanNode("orders_src", 1, "node-default", "total-one", 3, null, 1,
                                List.of("requested-one", "source-reads-not-split"), 1024, 0L),
                        new ExplainOutcome.PlanNode("orders_sink", 8, "explicit", "native", 3, 3, 9,
                                List.of("rounded-up"), 512, 50L,
                                new ExplainOutcome.PlanResources(9, "isolated", 9, 9_216L, 175_104L),
                                new ExplainOutcome.PlanChange(8, List.of("members-changed", "capability-changed")))),
                        "2026-09-17T09:58:00Z",
                        new ExplainOutcome.PlanReplaced(6L, List.of("m1", "m2", "m3", "m4"), "2026-09-17T09:40:00Z")),
                List.of("m5"));
    }

    private static ExplainOutcome.Found stale(String id, String state, long ageMillis) {
        return new ExplainOutcome.Found(id, state, "OBSERVATION_STALE",
                "The latest observation is 4m12s old, so the publisher may have stopped.",
                "2026-09-17T10:00:00Z", ageMillis, "STALE",
                List.of(new ExplainOutcome.Evidence("status", "observedAgeMillis", ageMillis)),
                List.of("What the pipeline is doing now is unknown."),
                new ExplainOutcome.Next("CHECK_SERVER", "Check that the server is running and converging."),
                null);
    }

    private static ExplainOutcome.Found noMovement(String id, long rowsDone) {
        return new ExplainOutcome.Found(id, "RUNNING", "NO_MOVEMENT",
                "Nothing has moved: no records driven and no rows loaded.",
                "2026-09-17T10:00:00Z", 2_000L, "FRESH",
                List.of(
                        new ExplainOutcome.Evidence("metrics", "recordCount", 0L),
                        new ExplainOutcome.Evidence("snapshot", "rowsDone", rowsDone)),
                List.of("Whether the source has changes waiting is not measured."),
                new ExplainOutcome.Next("OPEN_PIPELINE_LOGS", "Open the logs for pipeline " + id + "."),
                null);
    }

    private static ExplainOutcome.Found noMatchWithSnapshot(String id, long rowsDone) {
        return new ExplainOutcome.Found(id, "RUNNING", "NO_MATCH", "No diagnostic rule matched.",
                "2026-09-17T10:00:00Z", 2_000L, "FRESH",
                List.of(new ExplainOutcome.Evidence("snapshot", "rowsDone", rowsDone)),
                List.of("Whether an initial load is still running cannot be determined from loaded rows alone."),
                null, null);
    }

    private static ExplainOutcome.Found codedFailure(String id, String message) {
        Map<String, Object> failure = new java.util.LinkedHashMap<>();
        failure.put("code", "TS0440008");
        failure.put("params", Map.of("pipeline", id, "cause", "the sink rejected the batch"));
        failure.put("message", message);
        return new ExplainOutcome.Found(id, "FAILED", "CODED_FAILURE",
                "The run failed, and said why: engine.job-failed.",
                "2026-09-17T10:00:00Z", 2_000L, "FRESH",
                List.of(new ExplainOutcome.Evidence("status", "failure", failure)), List.of(),
                new ExplainOutcome.Next("OPEN_PIPELINE_LOGS", "Open the logs for pipeline " + id + "."),
                null);
    }

    @Test
    void statusShowsHowFastThePipelineMovesOffTwoReadingsOfItsOwnTime() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        java.time.Instant at = java.time.Instant.parse("2026-09-17T10:00:00Z");
        client.metricsOutcomes.add(moved(at, 300, 3));
        client.metricsOutcomes.add(moved(at.plusSeconds(1), 330, 2));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> true);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        // Thirty rows over the one second between the two observations, summed over both tables; the
        // lag is the later reading's, since it is a level and not a difference.
        assertThat(out).contains("moving     out 30.0 rows/s (over 1.0s of the pipeline's own time)");
        assertThat(out).contains("lag        orders 2s");
        assertThat(client.metricsCalls).hasSize(2);
    }

    @Test
    void statusMeasuresTheRateOverThePipelinesOwnTimeNotThisMachinesClock() {
        // The second reading arrives late by the wall -- a slow wire, a busy server -- while the two
        // observations are one second apart by their own stamps. Thirty rows over that one second is the
        // rate; thirty over however long this machine happened to wait is a number about the wire.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        java.time.Instant at = java.time.Instant.parse("2026-09-17T10:00:00Z");
        client.metricsOutcomes.add(moved(at, 300, 3));
        client.metricsOutcomes.add(moved(at.plusSeconds(1), 330, 2));
        client.metricsDelayMillis = 400;
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> true);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        assertThat(h.sink().toString().substring(mark))
                .contains("moving     out 30.0 rows/s (over 1.0s of the pipeline's own time)");
    }

    @Test
    void statusSaysTheRateIsNotKnownWhileThereIsOnlyOneReading() {
        // The publisher has stalled: every read answers the same observation, however long the wall
        // says has passed. That is one reading, and one reading is not a rate of nought -- a pipeline
        // observed once and a pipeline that moved nothing call for different next steps.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        client.metricsOutcome = moved(java.time.Instant.parse("2026-09-17T10:00:00Z"), 300, 3);
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> true);
        h.repl().rateWait(java.time.Duration.ofMillis(300));
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("moving     not known -- the reading did not advance in 0.3s; one reading gives no rate");
        assertThat(out).doesNotContain("rows/s");
        assertThat(out).contains("lag        orders 3s");
        assertThat(client.metricsCalls).hasSizeGreaterThan(1);
    }

    @Test
    void statusWithoutATerminalAnswersAtOnceRatherThanWaitingForASecondReading() {
        // This is the verb people run in a loop over every pipeline they have, and from cron. A rate is
        // two readings apart in the pipeline's own time, so waiting for the second costs about a second
        // per pipeline against a healthy publisher and the whole bound against a stalled one -- seconds
        // nothing in the script asked for, to print a number nothing in the script reads.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        java.time.Instant at = java.time.Instant.parse("2026-09-17T10:00:00Z");
        client.metricsOutcomes.add(moved(at, 300, 3));
        client.metricsOutcomes.add(moved(at.plusSeconds(1), 330, 2));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("moving     not known -- one reading, and not a terminal to wait for a"
                + " second; --rate waits for it, --watch streams them");
        assertThat(out).doesNotContain("rows/s");
        // The distance behind is a level rather than a difference, so the one reading answers it.
        assertThat(out).contains("lag        orders 3s");
        // One read of the metrics face: what this verb cost before a rate was put under it.
        assertThat(client.metricsCalls).hasSize(1);
    }

    @Test
    void statusWaitsForTheSecondReadingWithoutATerminalWhenRateIsAskedFor() {
        // The other half of the default above: a script that does want the number says so. Without this
        // the rate would be unavailable to every non-interactive caller, which includes the end-to-end
        // case that witnesses the CLI computing one at all.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        java.time.Instant at = java.time.Instant.parse("2026-09-17T10:00:00Z");
        client.metricsOutcomes.add(moved(at, 300, 3));
        client.metricsOutcomes.add(moved(at.plusSeconds(1), 330, 2));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1 --rate");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("moving     out 30.0 rows/s (over 1.0s of the pipeline's own time)");
        assertThat(client.metricsCalls).hasSize(2);
    }

    @Test
    void statusSaysTheRateIsNotKnownWhenNoCounterIsPublishedAndDoesNotWaitForOne() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "STOPPED", null, null, 2_000L);
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of());
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("moving     not known -- no records counter is published (no live job)");
        assertThat(out).contains("lag        not published");
        assertThat(client.metricsCalls).hasSize(1);
    }

    @Test
    void statusThatTheStatusFaceAnsweredSaysTheMovementIsNotKnownWithoutMeasuringIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 252_000L);
        client.explainOutcome = stale("pl1", "RUNNING", 252_000L);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        assertThat(h.sink().toString().substring(mark)).contains("moving     not known -- this reading is old");
        assertThat(client.metricsCalls).isEmpty();
    }

    @Test
    void statusRendersNoMovementEvidenceWithoutReadingSnapshotLocally() {
        // Three tables selected, none of which has loaded a row -- a snapshot pipeline stuck at the start,
        // which is the situation the "nothing has moved" rule exists for. The face holds an entry for every
        // selected table from the moment the run starts and keeps it for the life of the run, so counting
        // its entries answers a different question (how many tables were selected) and never reaches zero
        // on a pipeline like this one.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of("recordCount", 0L));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of(
                "orders", new RemoteTableSnapshot(0L, null, null),
                "items", new RemoteTableSnapshot(0L, null, null),
                "shipments", new RemoteTableSnapshot(0L, null, null)));
        client.explainOutcome = noMovement("pl1", 0L);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("Nothing has moved");
        assertThat(out).contains("read       snapshot.rowsDone = 0");
        assertThat(client.snapshotCalls).isEmpty();
    }

    @Test
    void statusRendersSnapshotEvidenceCalculatedByTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of("recordCount", 0L));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of(
                "orders", new RemoteTableSnapshot(900L, null, null),
                "items", new RemoteTableSnapshot(124L, null, null)));
        client.explainOutcome = noMatchWithSnapshot("pl1", 1_024L);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).doesNotContain("Nothing has moved");
        assertThat(out).contains("read       snapshot.rowsDone = 1024");
        assertThat(client.snapshotCalls).isEmpty();
    }

    @Test
    void statusRendersExplicitUnknownEvidenceFromTheServer() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        client.explainOutcome = new ExplainOutcome.Found("pl1", "RUNNING", "NO_MATCH",
                "No diagnostic rule matched.", "2026-09-17T10:00:00Z", 2_000L, "FRESH",
                List.of(
                        new ExplainOutcome.Evidence("metrics", "unavailable", null),
                        new ExplainOutcome.Evidence("snapshot", "unavailable", null)),
                List.of("Metrics and snapshot facts were unavailable."), null, null);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("metrics.unavailable = null").contains("snapshot.unavailable = null");
        assertThat(client.snapshotCalls).isEmpty();
    }

    @Test
    void restartStillNeedsAPipelineToRestart() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("restart --rerun");

        // The option must not be read as the operand, for the reason --keep-state must not be.
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
        assertThat(client.lifecycleCalls).isEmpty();
    }

    @Test
    void stopKeepingStateSendsTheOtherAnswerRatherThanNoneAtAll() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("stop pl1 --keep-state");

        // Paired with the plain stop below, which sends true. The word changes what the stop does, not
        // how it is shown, so the only place the difference exists is the argument on the wire -- and
        // sending nothing at all would be refused by the server rather than meaning "keep".
        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 stop pl1 purgeState=false");
    }

    @Test
    void stopKeepingStateStillNeedsAPipelineToStop() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("stop --keep-state");

        // The option must not be read as the operand. Taken for one, this would have stopped a pipeline
        // named "--keep-state" -- or, worse on a server that has one, some other pipeline entirely.
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
        assertThat(client.lifecycleCalls).isEmpty();
    }

    @Test
    void theFourLifecycleVerbsEachRouteToTheirOwnServerVerb() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("start pl1");
        h.repl().dispatch("pause pl1");
        h.repl().dispatch("resume pl1");
        // -y because this case is about which server verb each word reaches; the gate in front of the
        // clearing one is its own case, and a test process has no terminal to answer at.
        h.repl().dispatch("stop pl1 -y");
        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 start pl1",
                "jwt-tok@http://node1:7900 pause pl1",
                "jwt-tok@http://node1:7900 resume pl1",
                // The terminal's plain stop is the product's stop, and the product's stop clears. The
                // three above carry nothing because there is nothing for them to say.
                "jwt-tok@http://node1:7900 stop pl1 purgeState=true");
    }

    @Test
    void aLifecycleVerbWithoutAPipelineIdIsABenignUsageLineAndCallsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("start")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("start").contains("missing operand");
        assertThat(client.lifecycleCalls).isEmpty();
    }

    @Test
    void aLifecycleVerbRejectionShowsTheCodeAndMessageAndDoesNotFailOver() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Rejected(
                "lifecycle.illegal-transition", "Cannot pause a pipeline that is not running.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int probesBefore = client.probed.size();
        int mark = h.sink().toString().length();
        h.repl().dispatch("pause pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("lifecycle.illegal-transition").contains("Cannot pause");
        // a coded refusal is not a transport failure: it must not trigger failover
        assertThat(out).doesNotContain("reconnected").doesNotContain("connection lost");
        assertThat(client.probed.size()).isEqualTo(probesBefore);
    }

    @Test
    void anUnauthenticatedLifecycleVerbSaysRunLoginAndCallsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect node1:7900");   // connected, not authenticated
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("start pl1")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("login");
        assertThat(client.lifecycleCalls).isEmpty();
    }

    @Test
    void startWhileOfflineFallsThroughToTheConnectionRequiredNotice() {
        Harness h = harness();   // offline: start is a connected verb, discoverable rather than unknown
        assertThat(h.repl().dispatch("start pl1")).isTrue();
        assertThat(h.sink().toString()).contains("TS0330020");
    }

    @Test
    void aLifecycleVerbFailsOverToAHealthyMemberAndRetriesOnceOnTheNewNode() {
        FakeControlPlane client = new FakeControlPlane(
                URI.create("http://localhost:7900"), URI.create("http://localhost:7901"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        client.setHealthy(URI.create("http://localhost:7901"));   // the first seed goes down before the request
        int mark = h.sink().toString().length();
        h.repl().dispatch("start pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("reconnected to localhost:7901");
        assertThat(out).contains("pl1").contains("running");
    }

    // --- observation read verbs route online to GET /api/pipelines/{id}/{face} --------------------

    private static DerivedSchemaOutcome.Found oneStep(RemoteDerivedColumn... columns) {
        return new DerivedSchemaOutcome.Found("pl1",
                List.of(new RemoteDerivedStep("widen", "orders", true, List.of(columns))));
    }

    @Test
    void derivedSchemaRoutesToTheReadAndPrintsAllThreeSides() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.derivedSchemaOutcome = oneStep(
                new RemoteDerivedColumn("o_total", "DECIMAL NOT NULL", "DOUBLE NOT NULL", "decimal(10,2)"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("derived-schema pl1")).isTrue();

        String printed = h.sink().toString().substring(mark);
        // All three, because the two that decide anything are the recorded-versus-derived difference and
        // whether the target can hold the result, and dropping either leaves the reader guessing at it.
        assertThat(printed).contains("o_total").contains("DECIMAL NOT NULL")
                .contains("DOUBLE NOT NULL").contains("decimal(10,2)");
        assertThat(client.derivedSchemaCalls).containsExactly("read jwt-tok@http://node1:7900/pl1");
    }

    @Test
    void derivedSchemaWithAcceptRoutesToTheAcceptAndNotToTheRead() {
        // The one assertion that matters most here. A --accept that reached the read would print exactly
        // the same thing and report success, and the operator would carry on believing the difference had
        // been accepted while the next start refused it again.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.derivedSchemaOutcome = oneStep(
                new RemoteDerivedColumn("o_total", "DOUBLE NOT NULL", "DOUBLE NOT NULL", "double"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("derived-schema pl1 --accept")).isTrue();

        assertThat(client.derivedSchemaCalls).containsExactly("accept jwt-tok@http://node1:7900/pl1");
        assertThat(h.sink().toString().substring(mark)).contains("accepted");
    }

    @Test
    void aColumnMissingFromOneSideIsPrintedAsAbsentRatherThanBlank() {
        // A blank cell reads as a value that failed to render. This is a column that is not there, which
        // is the whole finding for one that appeared or went.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.derivedSchemaOutcome = oneStep(
                new RemoteDerivedColumn("surcharge", null, "DECIMAL NULL", null));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("derived-schema pl1")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("surcharge").contains("-");
    }

    @Test
    void aTargetNobodyHasDiscoveredSaysSoRatherThanReadingAsAgreement() {
        // An unknown printed as an empty cell is indistinguishable from a target that holds none of these
        // columns, and only one of those means "go and look" before starting.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.derivedSchemaOutcome = new DerivedSchemaOutcome.Found("pl1",
                List.of(new RemoteDerivedStep("widen", "orders", false,
                        List.of(new RemoteDerivedColumn("o_id", "INT64 NOT NULL", "INT64 NOT NULL", null)))));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("derived-schema pl1")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("target columns unknown");
    }

    @Test
    void derivedSchemaRefusesAnArgumentItDoesNotKnow() {
        // A misspelt --accept must not be swallowed into a plain read reported as success: that is the
        // same silent no-op the accept routing test guards from the other side.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.derivedSchemaOutcome = oneStep(
                new RemoteDerivedColumn("o_id", "INT64 NOT NULL", "INT64 NOT NULL", "bigint"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("derived-schema pl1 --accpet")).isTrue();

        assertThat(client.derivedSchemaCalls).isEmpty();
    }

    private static AggregateCheckOutcome.Finding differing(String region, String... fields) {
        Map<String, String> group = new java.util.LinkedHashMap<>();
        group.put("region", region);
        return new AggregateCheckOutcome.Finding(group, "mismatch", List.of(fields), null, null);
    }

    @Test
    void aggregateWalksEveryPageAndSaysWhatTheCheckDidNotLookAt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(32, List.of(differing("EU", "revenue")), "c1", 0, 0));
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(5, List.of(), null, 2, 1));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("aggregate pl1 by_region")).isTrue();

        assertThat(client.aggregateCalls).containsExactly(
                "check pl1/by_region group=null after=null", "check pl1/by_region group=null after=c1");
        String printed = h.sink().toString().substring(mark);
        assertThat(printed).contains("37 groups compared").contains("1 differs").contains("region=EU")
                .contains("revenue").contains("2 input events not applied");
        // A clean line read as "the view matches the source" would be believed for something the check
        // never read.
        assertThat(printed).contains("does not read the source or the target");
    }

    @Test
    void aggregateWithRepairRoutesToTheRepairAndNotToTheCheck() {
        // A --repair that reached the check would print the same groups and change nothing.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(1, List.of(differing("EU", "revenue")), null, 0, 0));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("aggregate pl1 by_region --group region=EU --repair")).isTrue();

        assertThat(client.aggregateCalls).containsExactly("repair pl1/by_region group={region=EU} after=null");
        assertThat(h.sink().toString().substring(mark)).contains("written again").contains("rewritten: revenue");
    }

    @Test
    void aGroupNameWithNoValueAsksForTheNullOfThatColumn() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(1, List.of(), null, 0, 0));
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("aggregate pl1 by_region --group region,year=2026")).isTrue();

        assertThat(client.aggregateCalls).containsExactly(
                "check pl1/by_region group={region=null, year=2026} after=null");
    }

    @Test
    void aGroupTooLargeToDecideIsNotPrintedAsMatching() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Map<String, String> group = new java.util.LinkedHashMap<>();
        group.put("region", "EU");
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(1,
                List.of(new AggregateCheckOutcome.Finding(group, "inconclusive", List.of(), null, null)), null, 0, 0));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("aggregate pl1 by_region --group region=EU")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("too large to decide")
                .doesNotContain("matches its rows");
    }

    @Test
    void aGroupTheStepDoesNotHoldIsSaidToBeAbsentAndNotCompared() {
        // Printed as "1 group compared, 0 differ", a name the step does not hold read as a clean group.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Map<String, String> group = new java.util.LinkedHashMap<>();
        group.put("region", "XX");
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(1,
                List.of(new AggregateCheckOutcome.Finding(group, "absent", List.of(), null, null)), null, 0, 0));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("aggregate pl1 by_region --group region=XX --repair")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("holds no group region=XX")
                .contains("nothing was written or sent").doesNotContain("written again").doesNotContain("matches its rows");
    }

    @Test
    void aggregateRefusesAnArgumentItDoesNotKnow() {
        // A misspelt --repair must not become a check reported as done.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.aggregateOutcomes.add(new AggregateCheckOutcome.Found(1, List.of(), null, 0, 0));
        Harness h = onlineSession(Path.of("tap-work"), client);

        assertThat(h.repl().dispatch("aggregate pl1 by_region --repiar")).isTrue();

        assertThat(client.aggregateCalls).isEmpty();
    }

    @Test
    void statusWhileAuthenticatedRoutesToTheServerAndPrintsTheState() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("status pl1")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("pl1").contains("running");
        assertThat(client.explainCalls).containsExactly("jwt-tok@http://node1:7900/pl1");
        assertThat(client.statusCalls).isEmpty();
    }

    @Test
    void statusOfAFailedPipelinePrintsWhyItDied() {
        // A bare "failed" sends the user hunting through logs. The reason arrives coded with its arguments,
        // so the CLI renders it from the bundled catalog the same way it renders every other coded message.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "FAILED", "TS0440008",
                "Pipeline pl1 stopped because its job failed: the sink rejected the batch.");
        client.explainOutcome = codedFailure(
                "pl1", "Pipeline pl1 stopped because its job failed: the sink rejected the batch.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("status pl1")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("failed");
        // Assert the code, not the prose: the code is the stable identity, and only this path can emit it.
        assertThat(out).contains("TS0440008");
        assertThat(out).contains("the sink rejected the batch");
    }

    @Test
    void statusOfAFailedPipelinePrintsTheReasonToStdoutNotStderr() {
        // The read succeeded -- it is not a refusal -- so the reason must land on the same stream as the
        // state line above it. A caller separating the streams (status pl1 > out.txt 2> err.txt) must see
        // both in out.txt; the merged single-sink harness the other status tests use cannot tell this apart.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "FAILED", "TS0440008",
                "Pipeline pl1 stopped because its job failed: the sink rejected the batch.");
        client.explainOutcome = codedFailure(
                "pl1", "Pipeline pl1 stopped because its job failed: the sink rejected the batch.");
        SplitHarness h = onlineSplitStreamSession(Path.of("tap-work"), client);
        int outMark = h.out().toString().length();
        int errMark = h.err().toString().length();

        assertThat(h.repl().dispatch("status pl1")).isTrue();

        String stdout = h.out().toString().substring(outMark);
        String stderr = h.err().toString().substring(errMark);
        assertThat(stdout).contains("failed").contains("TS0440008").contains("the sink rejected the batch");
        assertThat(stderr).isEmpty();
    }

    @Test
    void statusOfAHealthyPipelinePrintsNoFailureLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("status pl1")).isTrue();

        assertThat(h.sink().toString().substring(mark)).doesNotContain("engine.");
    }

    /**
     * The read prints the server's document as it arrived, unchanged. It is the thing that gets saved,
     * edited and sent back, and the write-back is refused for every difference from what the server
     * holds — so a rendering of our own here would be refused edits nobody made.
     */
    @Test
    void positionPrintsTheServersDocumentByteForByte() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        String document = "{\"pipelineId\":\"pl1\",\"chains\":[{\"chainId\":\"shop@mysql-1\","
                + "\"resumeFrom\":{\"token\":\"mysql-bin.000004:154\"}}]}";
        client.positionOutcome = new PositionOutcome.Found(document,
                List.of(new PositionOutcome.Chain("shop@mysql-1", "mysql-bin.000004:154", List.of())));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("position pl1")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains(document);
        assertThat(client.positionCalls).containsExactly("read jwt-tok@http://node1:7900/pl1");
    }

    @Test
    void positionWithAFileSendsItsBytesUnchangedAndReportsWhereEachChainStands() throws Exception {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.positionOutcome = new PositionOutcome.Found("{}",
                List.of(new PositionOutcome.Chain(
                        "shop@mysql-1", "mysql-bin.000001:4", List.of("orders_audit"))));
        Harness h = onlineSession(Path.of("tap-work"), client);
        Path edited = Files.createTempFile("position", ".json");
        String document = "{\"chains\":[{\"chainId\":\"shop@mysql-1\","
                + "\"resumeFrom\":{\"token\":\"mysql-bin.000001:4\"}}]}";
        Files.writeString(edited, document);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("position pl1 -f " + edited)).isTrue();

        assertThat(client.positionBodies).containsExactly(document);
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("position written back for pl1").contains("mysql-bin.000001:4");
        // The other pipeline on the chain moved too, and this is the last moment anybody is told.
        assertThat(out).contains("also read by: orders_audit");
    }

    @Test
    void positionWriteBackKeepsSerializedTokenOnTheWireButNotInConfirmation(@TempDir Path dir)
            throws IOException {
        String serializedPosition = "rO0ABXNyADdpby50YXBkYXRhLmNvbm5lY3Rvci5wb3N0Z3Jlcy5jZGMub2Zmc2V0"
                + "LlBvc3RncmVzT2Zmc2V0KScGvwPaw5wCAANMAAtvZmZzZXRWYWx1ZXQAEExqYXZhL2xhbmcvTG9uZztM"
                + "AApzb3J0U3RyaW5ndAASTGphdmEvbGFuZy9TdHJpbmc7TAAMc291cmNlT2Zmc2V0cQB+AAJ4cHBwcA==";
        String document = "{\"chains\":[{\"chainId\":\"shop@postgres-1\",\"resumeFrom\":{\"token\":\""
                + serializedPosition + "\"}}]}";
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.positionOutcome = new PositionOutcome.Found("{}",
                List.of(new PositionOutcome.Chain("shop@postgres-1", serializedPosition, List.of())));
        Harness h = onlineSession(Path.of("tap-work"), client);
        Path edited = dir.resolve("position.json");
        Files.writeString(edited, document);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("position pl1 -f " + edited)).isTrue();

        assertThat(client.positionBodies).containsExactly(document);
        assertThat(h.sink().toString().substring(mark))
                .contains("opaque position recorded (source coordinate unavailable)")
                .doesNotContain(serializedPosition);
    }

    @Test
    void positionRefusesAFileItCannotRead() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("position pl1 -f no/such/file.json")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("cannot read");
        // Nothing was sent: a write-back the caller could not have meant is not attempted.
        assertThat(client.positionCalls).isEmpty();
    }

    @Test
    void positionRendersACodedRefusalRatherThanReportingSuccess() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.positionOutcome = new PositionOutcome.Rejected(
                "TS0410001", "Chain shop@mysql-1 is still being read by: orders_sync.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("position pl1")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .contains("TS0410001")
                .contains("still being read by");
    }

    @Test
    void anAggregateStepsLineSaysWhatIsNotKnownRatherThanLeavingItOut() {
        // A line with no estimate and no count on it would read as a step that costs nothing.
        assertThat(Repl.aggregateLine(new ExplainOutcome.Aggregate("by_region", 3, List.of("most"), 1_000L, 3_000L, 2_400L)))
                .isEqualTo("  aggregate  by_region: up to 3 state entries per input row (2, and 1 each for most);"
                        + " about 3000 for 1000 input rows; 2400 stored at the last count");
        assertThat(Repl.aggregateLine(new ExplainOutcome.Aggregate("by_region", 2, List.of(), null, null, null)))
                .isEqualTo("  aggregate  by_region: up to 2 state entries per input row;"
                        + " input size unknown, so no estimate; not counted yet");
    }

    @Test
    void explainRendersTheServerOwnedConclusionAndEvidence() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.explainOutcome = noMovement("pl1", 0L);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("explain pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("pl1  running")
                .contains("kind       NO_MOVEMENT")
                .contains("read       metrics.recordCount = 0")
                .contains("cannot say Whether the source has changes waiting")
                .contains("[OPEN_PIPELINE_LOGS]");
        assertThat(client.explainCalls).containsExactly("jwt-tok@http://node1:7900/pl1");
        assertThat(client.statusCalls).isEmpty();
        assertThat(client.metricsCalls).isEmpty();
        assertThat(client.snapshotCalls).isEmpty();
    }

    @Test
    void statusAndExplainRenderCapturedRuntimeBranchesWithoutReinterpretingThePrimary() {
        for (String command : List.of("status pl1", "explain pl1")) {
            FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
            Map<String, Object> diagnostic = Map.of("message", "captured owner", "truncated", true,
                    "causes", List.of(Map.of("code", "28000", "message", "first cause"),
                            Map.of("code", "08006", "message", "second cause")),
                    "references", List.of(Map.of("type", "pipeline-node", "pipelineId", "pl1", "id", "sink")));
            client.explainOutcome = new ExplainOutcome.Found("pl1", "FAILED", "CODED_FAILURE",
                    "safe primary", null, 0L, "FRESH", List.of(new ExplainOutcome.Evidence("status", "failure",
                            Map.of("code", "historic.failure", "params", Map.of(), "diagnostic", diagnostic))),
                    List.of(), null, null);
            SplitHarness h = onlineSplitStreamSession(Path.of("tap-work"), client);
            int mark = h.out().toString().length();
            int errMark = h.err().toString().length();
            assertThat(h.repl().dispatch(command)).isTrue();
            assertThat(h.out().toString().substring(mark)).contains("safe primary", "historic.failure",
                    "28000 first cause", "08006 second cause", "pipeline-node: pl1/sink", "[Diagnostic truncated]");
            assertThat(h.err().toString().substring(errMark)).isEmpty();
        }
    }

    @Test
    void explainShowsHowWideEachNodeOfTheRunWasPlannedAndWhy() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.explainOutcome = planned(noMatch("pl1", "RUNNING", 2_000L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("explain pl1");

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .contains("  planned    2026-09-17T09:58:00Z on m1, m2, m3 (execution 7, claim 3, topology 11)\n")
                .contains("  width      orders_src  1 in all (one processor for the cluster), requested 1"
                        + " (node-default) -- requested-one, source-reads-not-split; batch 1024 records, 0ms wait\n")
                .contains("  replaced   execution 6 planned 2026-09-17T09:40:00Z on m1, m2, m3, m4\n")
                .contains("  width      orders_sink  9 in all (3 per member on 3 members), requested 8 (explicit)"
                        + " -- rounded-up; batch 512 records, 50ms wait; was 8 (members-changed, capability-changed)\n")
                .contains("  awaiting   m5 -- joined after this run was planned; given no part of it until a rebalance\n")
                .contains("  resources  orders_sink  9 writers, 9 isolated connectors;"
                        + " at most 9216 records buffered and 175104 queued\n");
        // Only a sink holds connectors and batches that are worked out; a source says nothing of them.
        assertThat(out).doesNotContain("resources  orders_src");
    }

    @Test
    void statusShowsTheRunsPlanUnderTheAnswerAndLeavesOutGenerationsTheRunDoesNotHave() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING", null, null, 2_000L);
        ExplainOutcome.Found answer = noMatch("pl1", "RUNNING", 2_000L);
        client.explainOutcome = new ExplainOutcome.Found(answer.pipelineId(), answer.state(), answer.kind(),
                answer.message(), answer.observedAt(), answer.observedAgeMillis(), answer.freshness(),
                answer.evidence(), answer.cannotSay(), answer.next(), answer.pending(),
                new ExplainOutcome.Plan(null, null, null, List.of("local"), List.of(new ExplainOutcome.PlanNode(
                        "orders_sink", 4, "node-default", "native", 1, 4, 4, List.of(), 1024, 0L)),
                        "2026-09-17T09:58:00Z"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("status pl1");

        String out = h.sink().toString().substring(mark);
        // A run on one member is fenced by nothing: no generation is printed rather than a made-up zero.
        assertThat(out).contains("  planned    2026-09-17T09:58:00Z on local\n")
                .contains("  width      orders_sink  4 in all (4 per member on 1 member), requested 4"
                        + " (node-default); batch 1024 records, 0ms wait\n");
    }

    @Test
    void metricsHistoryPassesEveryBoundAndAliasAndPrintsTheContinuation() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.historyOutcome = new HistoryOutcome.Found(
                "pl1", "2026-09-20T10:00:00Z", "2026-09-20T11:00:00Z",
                "2026-09-20T10:00:00Z", "2026-09-20T11:00:00Z",
                "2026-09-05T11:00:00Z", "PT30M", "OK", "EVENTUAL",
                List.of(new HistoryOutcome.Segment(
                        "2026-09-20T10:00:00Z", "2026-09-20T10:30:00Z", "WINDOW_START",
                        List.of(new HistoryOutcome.Point(
                                "2026-09-20T10:00:00Z", "2026-09-20T10:30:00Z",
                                new HistoryOutcome.Rate(1_800, 1, 3), null,
                                List.of(new HistoryOutcome.Lag(
                                        "orders", "2026-09-20T10:29:00Z", 2, 9)),
                                new HistoryOutcome.CdcDelivery(8, 91.125))))),
                List.of(), List.of(new HistoryOutcome.Unavailable("bytes.out", null)), "opaque-next");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("metrics pl1 --from 2026-09-20T10:00:00Z --to 2026-09-20T11:00:00Z "
                + "--resolution 30m --limit 1 --table orders --table items --cursor opaque-current");

        assertThat(client.lastHistoryRequest).isEqualTo(new HistoryRequest(
                "2026-09-20T10:00:00Z", "2026-09-20T11:00:00Z", "PT30M", 1,
                List.of("orders", "items"), "opaque-current"));
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("PT30M")
                .contains("records.out=1/s")
                .contains("lag.orders=2s max=9s")
                .contains("cdc.delivery.avg=91.125ms samples=8")
                .contains("unavailable bytes.out")
                .contains("nextCursor opaque-next");
    }

    @Test
    void metricsHistoryRequiresFromAndToAsOneCodedPair() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("metrics pl1 --from 2026-09-20T10:00:00Z");

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        assertThat(h.sink().toString().substring(mark))
                .contains("TS0210001")
                .contains("history requires both --from and --to");
        assertThat(client.historyCalls).isEmpty();
    }

    @Test
    void metricsWhileAuthenticatedPrintsEachStat() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found(
                "pl1", Map.of("recordCount", 42L, "errors.TS0440008", 2L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("metrics pl1")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("recordCount").contains("42")
                .contains("errors.TS0440008");
        assertThat(client.metricsCalls).containsExactly("jwt-tok@http://node1:7900/pl1");
    }

    @Test
    void metricsSaysItsNamesAreUnstableSoNobodyBuildsAlertsOnThemUnwarned() {
        // The metric names are not a compatibility promise in this preview. That has to be visible where
        // the names are, not only in a document nobody reads before wiring up a dashboard.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of("recordCount", 42L));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("metrics pl1")).isTrue();

        assertThat(h.sink().toString().substring(mark)).contains("unstable");
    }

    @Test
    void theUnstableNoticeIsAbsentWhenThereAreNoMetricsToMislabel() {
        // Nothing was named, so there is no naming promise to disclaim; the benign "no metrics" line
        // should not be dressed up as a warning.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("metrics pl1")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("no metrics");
        assertThat(out).doesNotContain("unstable");
    }

    @Test
    void metricsPrintsTheTargetAckedPositionAlongsideTheStats() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found(
                "pl1", Map.of("recordCount", 6L), Map.of("orders", "w7"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("metrics pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("recordCount").contains("targetAckedPosition.orders").contains("w7");
    }

    @Test
    void metricsTextDoesNotPrintSerializedPostgresOffsetsForEachTable() {
        // An observed Postgres CDC position: Java serialization of PostgresOffset with null fields.
        String serializedPosition = "rO0ABXNyADdpby50YXBkYXRhLmNvbm5lY3Rvci5wb3N0Z3Jlcy5jZGMub2Zmc2V0"
                + "LlBvc3RncmVzT2Zmc2V0KScGvwPaw5wCAANMAAtvZmZzZXRWYWx1ZXQAEExqYXZhL2xhbmcvTG9uZztM"
                + "AApzb3J0U3RyaW5ndAASTGphdmEvbGFuZy9TdHJpbmc7TAAMc291cmNlT2Zmc2V0cQB+AAJ4cHBwcA==";
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of("recordCount", 6L),
                Map.of("orders", serializedPosition, "accounts", serializedPosition, "archive", "rO0ABA=="),
                List.of("sourceHeadPosition"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("metrics pl1")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("recordCount  6", "sourceHeadPosition  not collected",
                "targetAckedPosition.archive  rO0ABA==");
        assertThat(out).containsPattern("targetAckedPosition.orders  opaque position fingerprint [0-9a-f]{16}")
                .containsPattern("targetAckedPosition.accounts  opaque position fingerprint [0-9a-f]{16}");
        assertThat(out).as("text metrics must not expose an opaque serialized connector object")
                .doesNotContain(serializedPosition);
    }

    @Test
    void metricsShowsWhenOneOpaquePositionAdvances() {
        String firstPosition = "rO0ABXQAA29uZQ==";
        String nextPosition = "rO0ABXQAA3R3bw==";
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of(), Map.of("orders", firstPosition));
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("metrics pl1")).isTrue();
        String first = h.sink().toString().substring(mark);

        String projectedPosition = "opaque-v1:" + CanonicalHash.ofText(firstPosition);
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of(), Map.of("orders", projectedPosition));
        mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("metrics pl1")).isTrue();
        assertThat(h.sink().toString().substring(mark)).isEqualTo(first);

        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of(), Map.of("orders", nextPosition));
        mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("metrics pl1")).isTrue();
        String next = h.sink().toString().substring(mark);

        assertThat(first).containsPattern("targetAckedPosition.orders  opaque position fingerprint [0-9a-f]{16}")
                .doesNotContain(firstPosition, nextPosition);
        assertThat(next).containsPattern("targetAckedPosition.orders  opaque position fingerprint [0-9a-f]{16}")
                .doesNotContain(firstPosition, nextPosition);
        assertThat(next).isNotEqualTo(first);
    }

    @Test
    void metricsWithOnlyAPositionPrintsItRatherThanNoMetrics() {
        // Positions-only: numeric stats empty but a per-table position is wired, so the position prints and
        // "no metrics" must not — it fires only when both sources are empty.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of(), Map.of("orders", "w7"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("metrics pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("targetAckedPosition.orders").contains("w7").doesNotContain("no metrics");
        // And the disclaimer covers it. A position is not a metric, so a note about metric names printed
        // under a face whose only name is a position would be a promise nobody made about the one line
        // on screen.
        assertThat(out)
                .as("the only name printed here is the position's, and it is the one the note is about")
                .contains("unstable");
    }

    @Test
    void metricsNamesThePositionsNobodyRecordsInsteadOfLeavingThemOut() {
        // The line that is printed says how far the target has confirmed writes. A reader who wanted to
        // know whether the source had gone quiet supplies the other two from expectation unless the output
        // says they are not measured — and then reads a stalled target as an idle source.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of("recordCount", 6L),
                Map.of("orders", "w7"), List.of("sourceHeadPosition", "processedPosition"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("metrics pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("sourceHeadPosition  not collected");
        assertThat(out).contains("processedPosition  not collected");
        assertThat(out).contains("targetAckedPosition.orders  w7");
    }

    @Test
    void metricsSaysARecordedPositionHasNothingYetRatherThanLeavingItOut() {
        // "Recorded and still empty" and "not recorded at all" are one blank line apart on screen and a
        // different problem apart in the world: the first is a run that has not landed anything yet, the
        // second is a measurement this product does not take. Printing neither makes them the same answer.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of("recordCount", 6L),
                Map.of(), List.of("sourceHeadPosition", "processedPosition"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("metrics pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("targetAckedPosition  nothing acked yet");
        assertThat(out).contains("sourceHeadPosition  not collected");
    }

    @Test
    void metricsWithNothingWiredAtAllNamesNoPositionAtAll() {
        // Nothing is on screen for a name to be read as, so naming the absent positions here would be an
        // answer about positions given to somebody the face just told it knows nothing about.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of(), Map.of(),
                List.of("sourceHeadPosition", "processedPosition"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("metrics pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("no metrics");
        assertThat(out).doesNotContain("not collected").doesNotContain("targetAckedPosition");
    }

    @Test
    void metricsWithNoMetricsPrintsABenignNoMetricsLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.metricsOutcome = new MetricsOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("metrics pl1");
        assertThat(h.sink().toString().substring(mark)).contains("no metrics");
    }

    @Test
    void snapshotWhileAuthenticatedPrintsPerTableProgressAndAnUnavailableTotal() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of(
                "orders", new RemoteTableSnapshot(10, 100L, 10),
                "events", new RemoteTableSnapshot(5, null, null)));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("snapshot pl1");
        String out = h.sink().toString().substring(mark);
        // a table with a total shows its percentage; a table with no total is honest partial data, not 0/100
        assertThat(out).contains("orders").contains("10/100").contains("10%");
        assertThat(out).contains("events").contains("5/?");
    }

    @Test
    void snapshotSaysOfEachTableWhetherItsLoadLandedOrIsStillLanding() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of(
                "orders", new RemoteTableSnapshot(10, 10L, 100, true),
                "items", new RemoteTableSnapshot(4, 9L, 44, false),
                "events", new RemoteTableSnapshot(5, null, null, null)));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("snapshot pl1");
        List<String> lines = h.sink().toString().substring(mark).lines().toList();
        assertThat(lines).contains("orders  10/10 (100%)  landed", "items  4/9 (44%)  landing");
        // A server that does not say is not read as either.
        assertThat(lines).contains("events  5/?");
    }

    @Test
    void snapshotWithNoTablesPrintsABenignNoSnapshotLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.snapshotOutcome = new SnapshotOutcome.Found("pl1", Map.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("snapshot pl1");
        assertThat(h.sink().toString().substring(mark)).contains("no snapshot");
    }

    @Test
    void logsWhileAuthenticatedPrintsTheTailOldestToNewest() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.logsOutcome = new LogsOutcome.Found("pl1", List.of(
                new RemoteLogLine(1_700_000_000_000L, "INFO", "submitted job"),
                new RemoteLogLine(1_700_000_000_100L, "WARN", "slow tick")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("logs pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("submitted job").contains("INFO").contains("slow tick").contains("WARN");
        // oldest to newest
        assertThat(out.indexOf("submitted job")).isLessThan(out.indexOf("slow tick"));
    }

    @Test
    void logsShowsTheCapturedCauseAndItsSafeOriginalDetail() {
        var client = new FakeControlPlane(URI.create("http://node1:7900"));
        var diagnostic = Map.<String, Object>of("code", "28000", "codeSource", "jdbc-sqlstate", "rawMessage", "access denied");
        client.logsOutcome = new LogsOutcome.Found("pl1", List.of(new RemoteLogLine(1L, "WARN", "safe failure", diagnostic)));
        var h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("logs pl1");
        assertThat(h.sink().toString().substring(mark)).contains("safe failure", "28000", "access denied");
    }

    @Test
    void logsWithNoLinesPrintsABenignNoLogsLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.logsOutcome = new LogsOutcome.Found("pl1", List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        h.repl().dispatch("logs pl1");
        assertThat(h.sink().toString().substring(mark)).contains("no logs");
    }

    // --- cluster: the topology read -------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"rebalance", "drain", "cordon", "uncordon", "restart", "rejoin"})
    void clusterManagementHasNoMutationSubcommand(String verb) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch(List.of("cluster", verb));

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_USAGE);
        assertThat(client.clusterCalls).isEmpty();
    }

    @Test
    void clusterListsEachMemberWithWhatItIsAndWhereToReachIt() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE"),
                new RemoteClusterMember("node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702",
                        "https://b.example:8443", "JOINING")), List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .as("who it is, what it is to the cluster, and an address a reader can actually use")
                .contains("node-a").contains("ACTIVE").contains("https://a.example:8443")
                .contains("node-b").contains("JOINING").contains("https://b.example:8443");
    }

    @Test
    void aClusterWithNothingCommittedSaysNothingRatherThanRevisionZero() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", null, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE")), List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster -o json")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .as("nothing committed is not a cluster at revision zero, and a machine reader given a "
                        + "zero has been told something untrue rather than nothing")
                .doesNotContain("topologyRevision");
    }

    @Test
    void clusterMovesToAnotherMemberWhenTheLandingNodeCannotAnswer() {
        URI node1 = URI.create("https://node1:7900");
        URI node2 = URI.create("https://node2:7900");
        FakeControlPlane client = new FakeControlPlane(node1, node2);
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE")), List.of());
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().session().connect(List.of(node1, node2), node1);
        h.repl().session().authenticate("jwt-tok", "alice", null, List.of(node1, node2), "urn:tapstate:cluster:test-cluster");
        client.setHealthy(node2);

        assertThat(h.repl().dispatch("cluster")).isTrue();

        assertThat(client.clusterCalls)
                .as("the topology is the cluster's answer, so a node that cannot give it is a node to "
                        + "move off, not an answer")
                .containsExactly("jwt-tok@https://node1:7900", "jwt-tok@https://node2:7900");
    }

    @Test
    void clusterSaysWhoOwnsEachPipelineAndWhereItsVerticesAreRunning() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE"),
                new RemoteClusterMember("node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702",
                        "https://b.example:8443", "ACTIVE")),
                List.of(running("orders", "node-b", 3L, 7L)));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .as("who owns it and under which generations -- the pair is what tells one run of a "
                        + "pipeline from the next, and an operator comparing two readings needs both")
                .contains("orders").contains("claim 3").contains("execution 7");
        assertThat(out)
                .as("and where each vertex's work is, by the node names a reader can act on: a vertex "
                        + "pinned to one member on one, an ordinary one on both")
                .contains("source").contains("serve-orders").contains("node-a, node-b");
    }

    @Test
    void aPipelineTheClusterIsNotRunningIsListedAndSaysSo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE")),
                List.of(new RemotePipeline("orders",
                        new RemoteClaim("orders", "node-b", "boot-b", 3L, 7L, false),
                        List.of(), null, List.of(), List.of(), List.of())));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .as("the pipeline that is supposed to be running and is not is the first one anybody "
                        + "looks for, and its last owner plus a lapsed lease is the whole of why")
                .contains("orders").contains("not running").contains("lease expired");
    }

    @Test
    void aPlacementStillArrivingFromSomeMembersSaysSoRatherThanReadingAsNarrow() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE"),
                new RemoteClusterMember("node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702",
                        "https://b.example:8443", "ACTIVE")),
                List.of(new RemotePipeline("orders",
                        new RemoteClaim("orders", "node-b", "boot-b", 3L, 7L, true),
                        List.of(), "2026-09-19T08:30:00Z", List.of("uuid-b"), List.of(),
                        List.of(new RemoteVertex("serve-orders", null, 1, null, "exec-1",
                                List.of(new RemoteProcessor(0, "uuid-b", "node-b")))))));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .as("for the first seconds of a run the readings have arrived from some members and not "
                        + "others; without this the half-assembled picture reads as a pipeline that is "
                        + "genuinely running in one place")
                .contains("measured from 1 of 2 members");
    }

    @Test
    void theMachineSurfacesOmitAVertexParallelismNobodyAskedFor() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE")),
                List.of(running("orders", "node-b", 3L, 7L)));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .as("a vertex its run's plan names no target for asked for nothing; a reader given a "
                        + "number here would read it as what was asked for")
                .doesNotContain("requested").doesNotContain("computedLocal");
        assertThat(out)
                .as("what is measured is published, so the two can be compared once there is something "
                        + "to compare")
                .contains("effective").contains("executionId");
    }

    @Test
    void clusterSaysHowManyRowsAreQueuedIntoAVertexAndWhichWriterIsBehind() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE")),
                List.of(new RemotePipeline("orders",
                        new RemoteClaim("orders", "node-a", "boot-a", 3L, 7L, true),
                        List.of(), "2026-09-19T08:30:00Z", List.of("uuid-a"), List.of(),
                        List.of(new RemoteVertex("serve-orders", 4, 2, 2, "exec-1", List.of(
                                new RemoteProcessor(0, 0, "uuid-a", "node-a", 3L, Map.of(), Map.of()),
                                new RemoteProcessor(1, 1, "uuid-a", "node-a", 4L, Map.of("shop", 40L),
                                        Map.of("shop", 1200L), Map.of("shop.orders", 30L),
                                        Map.of("orders", 512L))))))));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster")).isTrue();
        assertThat(h.repl().dispatch("cluster -o json")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).as("the rows queued into the vertex's processors between them")
                .contains("serve-orders  node-a  backlog 7");
        assertThat(out).as("and per processor, on the machine surface, which of them is behind and on what")
                .contains("\"localIndex\": 1").contains("\"backlog\": 4")
                .contains("\"frontierGaps\": {").contains("\"shop\": 40")
                .contains("\"frontierStalledMillis\": {").contains("\"shop\": 1200")
                .contains("\"queuedByStream\": {").contains("\"shop.orders\": 30")
                .contains("\"inFlightByTable\": {").contains("\"orders\": 512");
    }

    @Test
    void clusterNamesTheMembersARunningPipelineIsGivingNoWorkTo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.clusterOutcome = new ClusterMembersOutcome.Listed("test-cluster", 7L, List.of(
                new RemoteClusterMember("node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701",
                        "https://a.example:8443", "ACTIVE"),
                new RemoteClusterMember("node-c", "uuid-c", "boot-c", "[127.0.0.1]:5703",
                        "https://c.example:8443", "ACTIVE")),
                List.of(new RemotePipeline("orders",
                        new RemoteClaim("orders", "node-a", "boot-a", 3L, 7L, true),
                        List.of(), "2026-09-19T08:30:00Z", List.of("uuid-a"), List.of("node-c"),
                        List.of(new RemoteVertex("serve-orders", null, 1, null, "exec-1",
                                List.of(new RemoteProcessor(0, "uuid-a", "node-a")))))));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("cluster")).isTrue();

        assertThat(h.sink().toString().substring(mark))
                .as("'I added a machine and nothing happened' is answered here rather than by the "
                        + "operator diffing a member list against a placement")
                .contains("awaiting rebalance: node-c");
    }

    /** One pipeline with a pinned vertex on one member and an ordinary one on both. */
    private static RemotePipeline running(
            String pipelineId, String owner, long claimGeneration, long executionGeneration) {
        return new RemotePipeline(
                pipelineId,
                new RemoteClaim(pipelineId, owner, "boot-b", claimGeneration, executionGeneration, true),
                List.of(new RemoteClaim("capture-f00d", "node-a", "boot-a", 1L, 1L, true)),
                "2026-09-19T08:30:00Z",
                List.of("uuid-a", "uuid-b"),
                List.of(),
                List.of(
                        new RemoteVertex("source", null, 1, null, "exec-1",
                                List.of(new RemoteProcessor(0, "uuid-b", "node-b"))),
                        new RemoteVertex("serve-orders", null, 2, null, "exec-1", List.of(
                                new RemoteProcessor(0, "uuid-a", "node-a"),
                                new RemoteProcessor(1, "uuid-b", "node-b")))));
    }

    // --- status --watch / logs --follow stream over the websocket channel ------------------------

    @Test
    void statusWatchStreamsEachStateToTheOutputInOrder() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("RUNNING", "PAUSED");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("running").contains("paused");
        assertThat(out.indexOf("running")).isLessThan(out.indexOf("paused"));
        assertThat(client.watchCalls).containsExactly("jwt-tok@http://node1:7900/pl1");
    }

    @Test
    void aWatchWhoseMemberGoesAwayCarriesOnFromAnotherMember() {
        URI node1 = URI.create("https://node1:7900");
        URI node2 = URI.create("https://node2:7900");
        FakeControlPlane client = new FakeControlPlane(node1, node2);
        client.watchStates = List.of("RUNNING");
        client.streamEndings.clear();
        client.streamEndings.addAll(List.of(
                FakeControlPlane.StreamEnding.DROPPED, FakeControlPlane.StreamEnding.STOPPED));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().session().connect(List.of(node1, node2), node1);
        h.repl().session().authenticate("jwt-tok", "alice", null, List.of(node1, node2), "urn:tapstate:cluster:test-cluster");
        client.setHealthy(node2);

        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();

        assertThat(client.watchCalls)
                .as("the member being watched from went away; the watch re-attaches to one that is "
                        + "still there rather than retrying the node that is gone until somebody notices")
                .containsExactly("jwt-tok@https://node1:7900/pl1", "jwt-tok@https://node2:7900/pl1");
        assertThat(h.repl().session().landingNode())
                .as("and the session moved with it, so the next verb does not start by failing over again")
                .isEqualTo(node2);
    }

    @Test
    void aFollowThatAttachesAgainCarriesOnInsteadOfReprintingTheWindow() {
        // A fresh attach opens with the whole window the node holds, because the server's "already sent"
        // bookkeeping lives in the connection that just went. Reprinting it is what makes a reconnect
        // look like the pipeline logged everything twice.
        FakeControlPlane client = new FakeControlPlane(URI.create("https://node1:7900"));
        client.followBatches = List.of(List.of(
                new RemoteLogLine(1_700_000_000_000L, "INFO", "submitted job"),
                new RemoteLogLine(1_700_000_000_100L, "WARN", "slow tick")));
        client.streamEndings.clear();
        client.streamEndings.addAll(List.of(
                FakeControlPlane.StreamEnding.DROPPED, FakeControlPlane.StreamEnding.STOPPED));
        Harness h = onlineSessionAtSecureNode(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("logs pl1 --follow")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(client.followCalls).as("it did attach a second time").hasSize(2);
        assertThat(occurrences(out, "submitted job")).isEqualTo(1);
        assertThat(occurrences(out, "slow tick")).isEqualTo(1);
    }

    @Test
    void aStreamNoMemberWillServeStopsRatherThanAttachingForever() {
        // The member answers its health probe, so failover keeps re-landing on it, but it serves the
        // stream to nobody. Without a budget this is a loop with no output and no end.
        FakeControlPlane client = new FakeControlPlane(URI.create("https://node1:7900"));
        client.watchStates = List.of();
        client.streamEndings.clear();
        client.streamEndings.add(FakeControlPlane.StreamEnding.DROPPED);
        Harness h = onlineSessionAtSecureNode(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();

        assertThat(client.watchCalls).hasSize(3);
        assertThat(h.sink().toString().substring(mark))
                .contains("TS0330063");
    }

    @Test
    void aQuietFollowWhoseConnectionKeepsDroppingKeepsFollowingUntilStopped() {
        // Nothing new is being logged, and something between here and the member closes idle
        // connections. Every attach opens with the window the member holds -- lines already printed --
        // and then drops. That is a member serving the follow with nothing new to say, which is what a
        // quiet pipeline sounds like; what tells it apart from a stream nobody serves is that a frame
        // arrived, not that anything in it was worth printing.
        FakeControlPlane client = new FakeControlPlane(URI.create("https://node1:7900"));
        client.followBatches = List.of(List.of(
                new RemoteLogLine(1_700_000_000_000L, "INFO", "submitted job"),
                new RemoteLogLine(1_700_000_000_100L, "WARN", "slow tick")));
        client.streamEndings.clear();
        // Twice as many idle drops in a row as a stream nobody serves is allowed, then the user stops it.
        client.streamEndings.addAll(Collections.nCopies(6, FakeControlPlane.StreamEnding.DROPPED));
        client.streamEndings.add(FakeControlPlane.StreamEnding.STOPPED);
        Harness h = onlineSessionAtSecureNode(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("logs pl1 --follow")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out)
                .as("every attach was answered with the member's window, so a member is serving this "
                        + "follow; it only had nothing new to say")
                .doesNotContain("TS0330063");
        assertThat(client.followCalls)
                .as("it carried on across every drop until the user stopped it")
                .hasSize(7);
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_OK);
        assertThat(occurrences(out, "submitted job")).isEqualTo(1);
        assertThat(occurrences(out, "slow tick")).isEqualTo(1);
    }

    @Test
    void aFollowNoMemberWillServeStillStopsRatherThanAttachingForever() {
        // The budget still holds for a follow: a member that takes the connection and then sends nothing
        // at all, attach after attach, has given no sign that it is serving the stream. The user stops it
        // on the attach after the budget, so a follow that never gave up would end there, not hang.
        FakeControlPlane client = new FakeControlPlane(URI.create("https://node1:7900"));
        client.followBatches = List.of();
        client.streamEndings.clear();
        client.streamEndings.addAll(Collections.nCopies(3, FakeControlPlane.StreamEnding.DROPPED));
        client.streamEndings.add(FakeControlPlane.StreamEnding.STOPPED);
        Harness h = onlineSessionAtSecureNode(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("logs pl1 --follow")).isTrue();

        assertThat(client.followCalls).hasSize(3);
        assertThat(h.sink().toString().substring(mark))
                .contains("TS0330063");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
    }

    /** How many times {@code needle} appears in {@code text}; a reprint is the thing under test. */
    private static int occurrences(String text, String needle) {
        return text.split(java.util.regex.Pattern.quote(needle), -1).length - 1;
    }

    @Test
    void statusWatchOpensWithOneReadingAndSaysARateFollows() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("RUNNING");
        client.metricsOutcome = moved(java.time.Instant.parse("2026-09-17T10:00:00Z"), 300, 3);
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();

        String out = h.sink().toString().substring(mark);
        // One reading is what a watch has when it opens, and it says so rather than printing nought.
        assertThat(out).contains("pl1  moving  not known yet -- one reading; a rate follows in 5s");
        assertThat(out).contains("pl1  running");
        assertThat(out).doesNotContain("rows/s");
    }

    @Test
    void statusWatchPrintsWhyAStreamedFailedStateDied() {
        // Mirrors statusOfAFailedPipelinePrintsWhyItDied for the watch path: the frame reporting a death
        // is the only frame that will ever carry the reason (state does not change again on its own), so
        // the watcher must render it right there rather than needing a separate poll.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("FAILED");
        client.watchFailureCode = "TS0440008";
        client.watchFailureMessage = "Pipeline pl1 stopped because its job failed: the sink rejected the batch.";
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();

        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("failed");
        assertThat(out).contains("TS0440008");
        assertThat(out).contains("the sink rejected the batch");
    }

    @Test
    void statusWatchPreservesCapturedCausesReferencesAndTruncation() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("FAILED");
        client.watchFailureCode = "TS0060027";
        client.watchFailureMessage = "The sink refused the write.";
        client.watchDiagnostic = Map.of("cause", Map.of("code", "28000", "message", "captured authentication refusal"),
                "references", List.of(Map.of("type", "pipeline-node", "id", "sink", "pipelineId", "pl1")), "truncated", true);
        SplitHarness h = onlineSplitStreamSession(Path.of("tap-work"), client);
        int mark = h.out().toString().length();
        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();
        assertThat(h.out().toString().substring(mark)).contains("28000", "captured authentication refusal", "pl1/sink", "[Diagnostic truncated]");
        assertThat(h.err().toString()).isEmpty();
    }

    @Test
    void statusWatchPrintsTheFailureReasonToStdoutNotStderr() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("FAILED");
        client.watchFailureCode = "TS0440008";
        client.watchFailureMessage = "Pipeline pl1 stopped because its job failed: the sink rejected the batch.";
        SplitHarness h = onlineSplitStreamSession(Path.of("tap-work"), client);
        int outMark = h.out().toString().length();
        int errMark = h.err().toString().length();

        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();

        String stdout = h.out().toString().substring(outMark);
        String stderr = h.err().toString().substring(errMark);
        assertThat(stdout).contains("failed").contains("TS0440008").contains("the sink rejected the batch");
        assertThat(stderr).isEmpty();
    }

    @Test
    void statusWatchOfAHealthyStreamedStatePrintsNoFailureLine() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("RUNNING");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("status pl1 --watch")).isTrue();

        assertThat(h.sink().toString().substring(mark)).doesNotContain("engine.");
    }

    @Test
    void statusWatchOfAnUnknownPipelineRendersTheCodedRefusalInsteadOfWatchingForever() {
        // The one-shot `status ghost` is refused at once; its --watch twin must not silently outlive it.
        // The server ends the stream deliberately with the coded reason, the client hands that code back,
        // and the watch renders it as the refusal it is -- on stderr, like every other refused command.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.streamRefusalCode = "lifecycle.unknown-pipeline";
        SplitHarness h = onlineSplitStreamSession(Path.of("tap-work"), client);
        int errMark = h.err().toString().length();

        assertThat(h.repl().dispatch("status ghost --watch")).isTrue();

        String stderr = h.err().toString().substring(errMark);
        assertThat(stderr).contains("error:").contains("lifecycle.unknown-pipeline");
        // The catalog's message renders locally with the id the watch was for, not a bare code.
        assertThat(stderr).contains("ghost");
    }

    @Test
    void logsFollowOfAnUnknownPipelineRendersTheCodedRefusalInsteadOfFollowingForever() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.streamRefusalCode = "lifecycle.unknown-pipeline";
        SplitHarness h = onlineSplitStreamSession(Path.of("tap-work"), client);
        int errMark = h.err().toString().length();

        assertThat(h.repl().dispatch("logs ghost --follow")).isTrue();

        String stderr = h.err().toString().substring(errMark);
        assertThat(stderr).contains("error:").contains("lifecycle.unknown-pipeline");
    }

    @Test
    void logsFollowStreamsEachAppendedLineBatchToTheOutputInOrder() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.followBatches = List.of(
                List.of(new RemoteLogLine(1_700_000_000_000L, "INFO", "submitted job")),
                List.of(new RemoteLogLine(1_700_000_000_100L, "WARN", "slow tick")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("logs pl1 --follow")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("submitted job").contains("slow tick");
        assertThat(out.indexOf("submitted job")).isLessThan(out.indexOf("slow tick"));
        assertThat(client.followCalls).containsExactly("jwt-tok@http://node1:7900/pl1");
    }

    @Test
    void statusWatchWithoutAPipelineIdIsABenignUsageLineAndStreamsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.watchStates = List.of("RUNNING");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("status --watch")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("missing operand");
        assertThat(client.watchCalls).isEmpty();
    }

    @Test
    void aReadVerbRejectionShowsTheCodeAndMessageAndDoesNotFailOver() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Rejected(
                "TS0400001", "No observation is available for pipeline pl1.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        int probesBefore = client.probed.size();
        int mark = h.sink().toString().length();
        h.repl().dispatch("status pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0400001").contains("No observation is available");
        // a coded refusal is not a transport failure: it must not trigger failover
        assertThat(out).doesNotContain("reconnected").doesNotContain("connection lost");
        assertThat(client.probed.size()).isEqualTo(probesBefore);
    }

    @Test
    void aReadVerbWithoutAPipelineIdIsABenignUsageLineAndCallsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("status")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("status").contains("missing operand");
        assertThat(client.statusCalls).isEmpty();
    }

    @Test
    void anUnauthenticatedReadVerbSaysRunLoginAndCallsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect node1:7900");   // connected, not authenticated
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("status pl1")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("login");
        assertThat(client.statusCalls).isEmpty();
    }

    @Test
    void readVerbsWhileOfflineFallThroughToTheConnectionRequiredNotice() {
        // status is a connected verb offline; metrics, snapshot and logs are too, so all four are
        // discoverable rather than reported as unknown.
        for (String verb : List.of("status pl1", "metrics pl1", "snapshot pl1", "logs pl1")) {
            Harness h = harness();
            assertThat(h.repl().dispatch(verb)).isTrue();
            assertThat(h.sink().toString()).contains("TS0330020");
        }
    }

    @Test
    void aReadVerbFailsOverToAHealthyMemberAndRetriesOnceOnTheNewNode() {
        FakeControlPlane client = new FakeControlPlane(
                URI.create("http://localhost:7900"), URI.create("http://localhost:7901"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.statusOutcome = new StatusOutcome.Found("pl1", "RUNNING");
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        client.setHealthy(URI.create("http://localhost:7901"));   // the first seed goes down before the request
        int mark = h.sink().toString().length();
        h.repl().dispatch("status pl1");
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("reconnected to localhost:7901");
        assertThat(out).contains("pl1").contains("running");
    }

    // --- online verbs fail over on a request the landing node cannot answer ------------------------

    @Test
    void anOnlineVerbRejectsDashOptionsRatherThanMisreadingThemAsOperands() {
        // `-o json` must not be silently read as a kind filter (which would list nothing); connected verbs
        // take positional operands only until structured output lands for them
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.listOutcome = new ListOutcome.Listed(List.of());
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("ls -o json")).isTrue();
        assertThat(h.sink().toString().substring(mark)).contains("options are not supported");
        assertThat(client.listCalls).isEmpty();
    }

    @Test
    void anOnlineVerbFailsOverToAHealthyMemberAndRetriesOnceOnTheNewNode() {
        FakeControlPlane client = new FakeControlPlane(
                URI.create("http://localhost:7900"), URI.create("http://localhost:7901"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact("src_kfk", "source", "version: tapstate/v1\nkind: source\n"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900,localhost:7901");
        h.repl().dispatch("login alice");
        client.setHealthy(URI.create("http://localhost:7901"));   // the first seed goes down before the request

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("get src_kfk")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("reconnected to localhost:7901").contains("kind: source");
        assertThat(h.repl().session().landingNode()).isEqualTo(URI.create("http://localhost:7901"));
        // the verb was attempted on the first seed (unreachable) then retried after failover, credential intact
        assertThat(client.getCalls).containsExactly(
                "jwt-tok@http://localhost:7900/src_kfk", "jwt-tok@http://localhost:7901/src_kfk");
    }

    @Test
    void anOnlineVerbWithNoReachableMemberLosesTheConnectionAndReportsItOnce() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.getOutcome = new GetOutcome.Found(new RemoteArtifact("x", "source", "version: tapstate/v1\nkind: source\n"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter("pw"));
        h.repl().dispatch("connect localhost:7900");
        h.repl().dispatch("login alice");
        client.setHealthy();   // every member is down

        int mark = h.sink().toString().length();
        assertThat(h.repl().dispatch("get x")).isTrue();
        String out = h.sink().toString().substring(mark);
        assertThat(out).contains("TS0330062");              // failover reported the loss
        assertThat(out).doesNotContain("TS0330061");         // and it is not double-reported
        assertThat(h.repl().session().isConnected()).isFalse();
    }

    // --- exit codes: a dispatched line yields the code a one-shot invocation would exit with -------

    @Test
    void aSuccessfulOnlineVerbYieldsSuccess() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.getOutcome = new GetOutcome.Found(
                new RemoteArtifact("src_kfk", "source", "version: tapstate/v1\nkind: source\nid: src_kfk\n"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("get src_kfk");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void aRefusedOnlineVerbYieldsTheDiagnosticCode() {
        // a coded refusal from the server is the same class of outcome as a coded local diagnostic, so it
        // exits the same way -- a script that reads only the exit status must not read a refusal as success
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Rejected(
                "pipeline.illegal-transition", "The pipeline cannot start from this state.");
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("start sync_orders");
        assertThat(h.repl().lastExitCode()).isEqualTo(1);
    }

    @Test
    void anOnlineVerbMissingItsOperandYieldsTheUsageCode() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().dispatch("start");
        assertThat(h.repl().lastExitCode()).isEqualTo(2);
    }

    @Test
    void anUnauthenticatedOnlineVerbYieldsTheUnavailableCode() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = harness(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().dispatch("connect node1:7900");   // connected, never logged in
        h.repl().dispatch("get x");
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_VERB_UNAVAILABLE);
    }

    @Test
    void anOfflineVerbKeepsTheCodeItsCommandReturned() {
        // the offline path already had an exit code -- picocli returns one from execute -- and the REPL
        // discarded it. It has to survive too, or a one-shot `validate` would report success on a
        // workspace it had just called invalid
        Harness h = harness();
        h.repl().dispatch("validate does-not-exist");
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void aBuiltinThatSucceedsYieldsSuccess() {
        Harness h = harness();
        h.repl().dispatch("pwd");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void aBuiltinGivenNoOperandYieldsTheUsageCode() {
        Harness h = harness();
        h.repl().dispatch("cd");
        assertThat(h.repl().lastExitCode()).isEqualTo(2);
    }

    // --- one-line launch: -c / -u establish the session before anything runs ------------------------

    @Test
    void aOneLineLaunchConnectsSignsInAndRunsTheCommand() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.listOutcome = new ListOutcome.Listed(List.of(
                new RemoteArtifact("src_kfk", "source", "")));
        LaunchOptions launch = LaunchOptions.parse("-c", "localhost:7900", "-u", "admin", "ls")
                .withEnv(name -> "TAPSTATE_PASSWORD".equals(name) ? "pw" : null);
        int code = Cli.runSession(launch, client, () -> new ScriptedPrompter());
        assertThat(code).isZero();
        // the whole chain ran off one line: probe, credential exchange, then the verb against the server
        assertThat(client.discovered).containsExactly(URI.create("http://localhost:7900"));
        assertThat(client.loginCalls).containsExactly("admin:pw@http://localhost:7900");
        assertThat(client.listCalls).hasSize(1);
    }

    @Test
    void aRemotePlaintextLaunchStopsBeforeReadingOrSendingThePassword() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        ScriptedPrompter prompter = new ScriptedPrompter("should-not-be-read");
        LaunchOptions launch = LaunchOptions.parse("-c", "node1:7900", "-u", "admin", "ls")
                .withEnv(name -> null);

        int code = Cli.runSession(launch, client, () -> prompter);

        assertThat(code).isNotZero();
        assertThat(prompter.secretQuestions).isEmpty();
        assertThat(client.discovered).isEmpty();
        assertThat(client.loginCalls).isEmpty();
        assertThat(client.listCalls).isEmpty();
    }

    @Test
    void aRemotePlaintextReplLoginStopsBeforePromptingOrSendingThePassword() {
        URI seed = URI.create("http://node1:7900");
        FakeControlPlane client = new FakeControlPlane(seed);
        ScriptedPrompter prompter = new ScriptedPrompter("should-not-be-read");
        Harness harness = harness(Path.of("tap-work"), client, prompter);

        harness.repl().dispatch("connect node1:7900");
        harness.repl().dispatch("login admin");

        assertThat(prompter.secretQuestions).isEmpty();
        assertThat(client.discovered).isEmpty();
        assertThat(client.loginCalls).isEmpty();
        assertThat(harness.sink().toString()).contains("TS0330055");
    }

    @Test
    void onlineDispatcherLazilyConnectsTheExactWorkspaceContext(@TempDir Path home) throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://dev:7900");
        ContextDefinition definition = new ContextDefinition(
                java.util.UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2"), List.of(seed),
                new ContextTls(true),
                java.util.UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed"));
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        ContextResolver resolver = new ContextResolver(() -> config, name -> null);
        FakeControlPlane client = new FakeControlPlane(seed);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter writer = new PrintWriter(sink);
        commandLine.setOut(writer);
        commandLine.setErr(writer);
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                resolver, null);

        repl.dispatch(List.of("ls"));

        assertThat(client.probed).containsExactly(seed);
        assertThat(repl.session().isConnected()).isTrue();
        assertThat(sink.toString()).contains("TS0330021");
    }

    @Test
    void authCommandsPersistResumeReportAndRemotelyRevokeTheNamedContext(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(
                contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        ContextResolver resolver = new ContextResolver(() -> config, name -> null);
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        client.loginOutcome = new LoginOutcome.Success(
                "jwt-login", now.plusSeconds(900), "urn:tapstate:cluster:test-cluster", "alice",
                List.of("read", "write"), "tss_s01.session-secret", now.plusSeconds(2_592_000),
                now.plusSeconds(7_776_000));
        client.exchangeOutcome = new SessionExchangeOutcome.Success(
                "jwt-resumed", now.plusSeconds(900), "urn:tapstate:cluster:test-cluster", "alice",
                List.of("read", "write"));
        client.logoutOutcome = new SessionLogoutOutcome.Success();
        client.listOutcome = new ListOutcome.Listed(List.of());
        AuthFileStore store = AuthFileStore.underHome(home);
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);

        CommandLine loginLine = Cli.newCommandLine();
        StringWriter loginOut = new StringWriter();
        StringWriter loginErr = new StringWriter();
        loginLine.setOut(new PrintWriter(loginOut));
        loginLine.setErr(new PrintWriter(loginErr));
        Repl login = new Repl(loginLine, workspace, client, new ScriptedPrompter("pw"),
                name -> null, resolver, null, new AuthService(client, store, clock));
        login.terminalCheck(() -> true);
        login.dispatch(List.of("auth", "login", "alice"), true);

        assertThat(login.lastExitCode()).isZero();
        assertThat(loginOut.toString()).isEmpty();
        assertThat(loginErr.toString()).contains("signed in as alice").doesNotContain("pw");
        assertThat(login.session().credential()).isEqualTo("jwt-login");
        assertThat(client.loginCalls).containsExactly("alice:pw@http://127.0.0.1:7900 persistent=true");
        assertThat(store.load(authRef, contextId)).get()
                .extracting(AuthSessionRecord::sessionToken).isEqualTo("tss_s01.session-secret");
        login.dispatch(List.of("disconnect"), true);
        assertThat(login.session().isConnected()).isFalse();
        assertThat(store.load(authRef, contextId)).isPresent();

        CommandLine resumedLine = Cli.newCommandLine();
        StringWriter resumedOutput = new StringWriter();
        resumedLine.setOut(new PrintWriter(resumedOutput));
        resumedLine.setErr(new PrintWriter(resumedOutput));
        Repl resumed = new Repl(resumedLine, workspace, client, new ScriptedPrompter(), name -> null,
                resolver, null, new AuthService(client, store, clock));
        resumed.dispatch(List.of("ls"), true);
        resumed.dispatch(List.of("auth", "status"), true);
        resumed.dispatch(List.of("auth", "logout"), true);

        assertThat(client.sessionCalls).contains(
                "exchange tss_s01.session-secret@http://127.0.0.1:7900",
                "logout tss_s01.session-secret@http://127.0.0.1:7900");
        assertThat(resumedOutput.toString()).contains("signed in as alice").contains("session revoked");
        assertThat(store.load(authRef, contextId)).isEmpty();
    }

    @Test
    void authServiceRendersRejectedAndUnreachableLoginOutcomes(@TempDir Path home) {
        URI seed = URI.create("http://127.0.0.1:7900");
        ResolvedContext.Named context = namedContext(seed);
        FakeControlPlane client = new FakeControlPlane(seed);
        AuthService service = new AuthService(client, AuthFileStore.underHome(home),
                Clock.fixed(Instant.parse("2026-08-17T10:00:00Z"), ZoneOffset.UTC));

        client.loginOutcome = new LoginOutcome.Rejected("control.auth-failed", "bad credential");
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Rejected("control.auth-failed", "alice"));

        client.loginOutcome = new LoginOutcome.Rejected("TS0210002", "bad credential");
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Rejected("TS0210002", "alice"));

        client.loginOutcome = new LoginOutcome.Rejected("control.rate-limited", "try later");
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Rejected("unknown", "alice"));

        client.loginOutcome = new LoginOutcome.Unreachable();
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Unreachable());
    }

    @Test
    void authServiceFailsClosedForNonPersistentOrInvalidLoginSuccess(@TempDir Path home) {
        URI seed = URI.create("http://127.0.0.1:7900");
        ResolvedContext.Named context = namedContext(seed);
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthService service = new AuthService(client, AuthFileStore.underHome(home),
                Clock.fixed(now, ZoneOffset.UTC));

        client.loginOutcome = new LoginOutcome.Success("jwt");
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Unreachable());

        client.loginOutcome = persistentLogin(now, "urn:tapstate:cluster:other", "alice",
                "tss_alice.other");
        assertThatThrownBy(() -> service.login(context, "alice", "pw", false))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code().code()).isEqualTo("TS0330059"));

        client.loginOutcome = new LoginOutcome.Success("jwt-alice", now.minusSeconds(1),
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_alice.expired", now.plusSeconds(3600), now.plusSeconds(7200));
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Unreachable());

        client.loginOutcome = new LoginOutcome.Success("jwt-alice", now.plusSeconds(900),
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_alice.idle", now.minusSeconds(1), now.plusSeconds(7200));
        assertThat(service.login(context, "alice", "pw", false))
                .isEqualTo(new AuthService.LoginResult.Unreachable());
    }

    @Test
    void authServiceUsesProcessMemoryWhenInteractiveCachePersistenceIsUnsafe(@TempDir Path home)
            throws IOException {
        assumeTrue(Files.getFileStore(home).supportsFileAttributeView("posix"));
        Path root = Files.createDirectory(home.resolve(".tapstate"));
        Files.setPosixFilePermissions(root, Set.of(PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE,
                PosixFilePermission.GROUP_READ));

        URI seed = URI.create("http://127.0.0.1:7900");
        ResolvedContext.Named context = namedContext(seed);
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        client.loginOutcome = persistentLogin(now,"urn:tapstate:cluster:test-cluster", "alice",
                "tss_alice.memory");
        AuthService service = new AuthService(client, AuthFileStore.underHome(home),
                Clock.fixed(now, ZoneOffset.UTC));

        AuthService.LoginResult result = service.login(context, "alice", "pw", true);

        assertThat(result).isInstanceOfSatisfying(AuthService.LoginResult.Success.class,
                success -> assertThat(success.storage()).isEqualTo(AuthFileStore.SaveResult.MEMORY_ONLY));
        assertThat(service.resume(context)).isPresent();
        assertThat(service.status(context)).isInstanceOf(AuthService.Status.SignedIn.class);
        assertThat(service.logout(context, true)).isEqualTo(new AuthService.LogoutResult.Removed(true));
        assertThat(service.status(context)).isEqualTo(new AuthService.Status.SignedOut());
    }

    @Test
    void authServiceKeepsCachesForRejectedOrUnreachableRemoteLogoutAndDetectsMemoryReplacement(
            @TempDir Path home) throws IOException {
        assumeTrue(Files.getFileStore(home).supportsFileAttributeView("posix"));
        URI seed = URI.create("http://127.0.0.1:7900");
        ResolvedContext.Named context = namedContext(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");

        AuthFileStore store = AuthFileStore.underHome(home);
        AuthSessionRecord cached = new AuthSessionRecord(1, context.definition().authRef(),
                context.definition().id(), "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_alice.persisted", now, now.plusSeconds(3600), now.plusSeconds(7200));
        store.save(cached, false);

        FakeControlPlane client = new FakeControlPlane(seed);
        AuthService service = new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC));
        client.logoutOutcome = new SessionLogoutOutcome.Rejected("control.auth-failed", "bad session");
        assertThat(service.logout(context, false))
                .isEqualTo(new AuthService.LogoutResult.Rejected("unknown", "alice"));
        assertThat(store.load(context.definition().authRef(), context.definition().id())).contains(cached);

        client.logoutOutcome = new SessionLogoutOutcome.Unreachable();
        assertThat(service.logout(context, false)).isEqualTo(new AuthService.LogoutResult.Unreachable());
        assertThat(store.load(context.definition().authRef(), context.definition().id())).contains(cached);

        Path root = home.resolve(".tapstate");
        Files.setPosixFilePermissions(root, Set.of(PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE,
                PosixFilePermission.GROUP_READ));
        AuthService memoryService = new AuthService(client, AuthFileStore.underHome(home),
                Clock.fixed(now, ZoneOffset.UTC));
        client.loginOutcome = persistentLogin(now, "urn:tapstate:cluster:test-cluster", "alice",
                "tss_alice.old");
        memoryService.login(context, "alice", "pw", true);
        client.logoutOutcome = new SessionLogoutOutcome.Success();
        client.beforeLogoutResult = () -> {
            client.loginOutcome = persistentLogin(now, "urn:tapstate:cluster:test-cluster", "bob",
                    "tss_bob.new");
            memoryService.login(context, "bob", "pw", true);
        };
        assertThat(memoryService.logout(context, false))
                .isEqualTo(new AuthService.LogoutResult.CacheChanged());
    }

    @Test
    void temporaryConnectAndLegacyLoginNeverCreateAnAuthCache(@TempDir Path home) {
        URI seed = URI.create("http://127.0.0.1:7900");
        FakeControlPlane client = new FakeControlPlane(seed);
        client.loginOutcome = new LoginOutcome.Success("jwt-temporary");
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, home, client, new ScriptedPrompter("pw"), name -> null,
                new ContextResolver(ContextConfig::empty, name -> null), null,
                new AuthService(client, AuthFileStore.underHome(home), Clock.systemUTC()));

        repl.dispatch(List.of("connect", seed.toString()));
        repl.dispatch(List.of("login", "alice"));

        assertThat(repl.lastExitCode()).isZero();
        assertThat(repl.session().credential()).isEqualTo("jwt-temporary");
        assertThat(client.loginCalls).containsExactly("alice:pw@http://127.0.0.1:7900");
        assertThat(home.resolve(".tapstate/auth")).doesNotExist();
    }

    @Test
    void authHelpDoesNotResolveAContextOrTouchTheNetwork(@TempDir Path workspace) {
        AtomicInteger configReads = new AtomicInteger();
        ContextResolver resolver = new ContextResolver(() -> {
            configReads.incrementAndGet();
            return ContextConfig.empty();
        }, name -> null);
        FakeControlPlane client = new FakeControlPlane();
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                resolver, null, null);

        repl.dispatch(List.of("auth", "--help"), true);

        assertThat(repl.lastExitCode()).isZero();
        assertThat(output.toString()).contains("tapstate auth <login|status|logout>")
                .contains("--local-only");
        assertThat(configReads).hasValue(0);
        assertThat(client.probed).isEmpty();
    }

    @Test
    void contextCommandCreatesAndBindsThroughTheSharedManager(@TempDir Path home) throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        ContextConfigStore store = ContextConfigStore.underHome(home);
        ScriptedPrompter prompter = new ScriptedPrompter(
                "Create a context", "dev", "http://127.0.0.1:7900", "", "y");
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, new FakeControlPlane(), prompter, name -> null,
                new ContextResolver(store, name -> null), null, null, new ContextManager(store));

        repl.dispatch(List.of("context"), true);

        ContextConfig saved = store.load();
        assertThat(repl.lastExitCode()).isZero();
        assertThat(saved.contexts()).containsOnlyKeys("dev");
        assertThat(saved.contexts().get("dev").seeds()).containsExactly(URI.create("http://127.0.0.1:7900"));
        assertThat(saved.workspaceBindings()).containsEntry(workspace.toRealPath().toString(), "dev");
        assertThat(output.toString()).contains("created context dev").contains("bound dev");
    }

    @Test
    void workbenchGatewaySelectsAContextAndUsesTheSharedPersistentLogin(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        ContextConfigStore configStore = ContextConfigStore.underHome(home);
        ContextManager manager = new ContextManager(configStore);
        manager.create("dev", List.of(seed), true);
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        client.loginOutcome = persistentLogin(
                now, "urn:tapstate:cluster:test-cluster", "alice", "tss_workbench.session");
        AuthFileStore authStore = AuthFileStore.underHome(home);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(
                commandLine,
                workspace,
                client,
                new ScriptedPrompter(),
                name -> null,
                new ContextResolver(configStore, name -> null),
                null,
                new AuthService(client, authStore, Clock.fixed(now, ZoneOffset.UTC)),
                manager);
        WorkbenchActionGateway gateway = repl.workbenchActionGateway();

        assertThat(gateway.contexts()).containsExactly(new WorkbenchActionGateway.ContextOption("dev", false));
        assertThat(gateway.selectContext("dev"))
                .isEqualTo(new WorkbenchActionGateway.ContextResult.Ready("dev", false));
        SecretBuffer password = new SecretBuffer();
        password.append("pw");

        assertThat(gateway.login(
                new WorkbenchActionGateway.LoginRequest(Optional.empty(), "alice"), password))
                .isEqualTo(new WorkbenchActionGateway.LoginResult.SignedIn("alice"));
        assertThat(password.cleared()).isTrue();
        assertThat(repl.session().credential()).isEqualTo("jwt-alice");
        assertThat(client.loginCalls)
                .containsExactly("alice:pw@http://127.0.0.1:7900 persistent=true");
        assertThat(authStore.load(
                        manager.suggestions().getFirst().definition().authRef(),
                        manager.suggestions().getFirst().definition().id()))
                .isPresent();
        assertThat(output.toString()).doesNotContain("pw");
    }

    @Test
    void workbenchGatewayCreatesAContextThroughTheSharedManager(@TempDir Path home)
            throws Exception {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        ContextConfigStore store = ContextConfigStore.underHome(home);
        ContextManager manager = new ContextManager(store);
        FakeControlPlane client = new FakeControlPlane(seed);
        CommandLine commandLine = Cli.newCommandLine();
        commandLine.setOut(new PrintWriter(new StringWriter()));
        commandLine.setErr(new PrintWriter(new StringWriter()));
        Repl repl = new Repl(
                commandLine,
                workspace,
                client,
                new ScriptedPrompter(),
                name -> null,
                new ContextResolver(store, name -> null),
                null,
                null,
                manager);

        assertThat(repl.workbenchActionGateway().createContext("dev", seed, true))
                .isEqualTo(new WorkbenchActionGateway.ContextResult.Ready("dev", false));

        assertThat(store.load().contexts()).containsOnlyKeys("dev");
        assertThat(store.load().contexts().get("dev").seeds()).containsExactly(seed);
        assertThat(store.load().lastContext()).isEqualTo("dev");
        assertThat(store.load().workspaceBindings())
                .containsEntry(workspace.toRealPath().toString(), "dev");
        assertThat(client.discovered)
                .as("creating a context must not perform remote issuer discovery")
                .isEmpty();
        assertThat(repl.session().isConnected()).isFalse();
        assertThat(repl.session().isAuthenticated()).isFalse();

        Repl reopened = new Repl(
                commandLine,
                workspace,
                client,
                new ScriptedPrompter(),
                name -> null,
                new ContextResolver(store, name -> null),
                null,
                null,
                new ContextManager(store));
        WorkbenchSnapshot reopenedSnapshot = reopened.workbenchDataSource()
                .load(1, 1, new RefreshRequest.CancellationToken());
        assertThat(reopenedSnapshot.session().contextName()).contains("dev");
        assertThat(reopenedSnapshot.session().connection()).isEqualTo(WorkbenchConnection.CONNECTED);
        assertThat(reopenedSnapshot.session().authentication()).isEqualTo(WorkbenchAuthentication.SIGNED_OUT);
    }

    @Test
    void workbenchShowsClearingWhileTheRetainedObservationIsHidden() {
        var client = new FakeControlPlane(URI.create("http://node1:7900"));
        var gateway = onlineSession(Path.of("tap-work"), client).repl().workbenchActionGateway();
        var request = new WorkbenchActionGateway.PipelineStatusRequest("pl1");
        client.statusOutcome = new StatusOutcome.NoObservation(
                new StatusOutcome.StopDetails("CLEARING", "STOPPING", null, null, Map.of()));

        assertThat(gateway.readPipelineStatus(request)).isEqualTo(new WorkbenchActionGateway.PipelineStatusResult.Available(
                "pl1", "STOPPING", Optional.empty(), Optional.empty()));

        client.statusOutcome = new StatusOutcome.NoObservation();
        assertThat(gateway.readPipelineStatus(request)).isEqualTo(new WorkbenchActionGateway.PipelineStatusResult.Unavailable());
    }

    @Test
    void workbenchShowsUnprovenClearAsFailedWithOrWithoutAnObservation() {
        var client = new FakeControlPlane(URI.create("http://node1:7900"));
        var gateway = onlineSession(Path.of("tap-work"), client).repl().workbenchActionGateway();
        var request = new WorkbenchActionGateway.PipelineStatusRequest("pl1");
        String code = "io.clear-result-test";
        String message = "Check the original scope";
        var failed = new WorkbenchActionGateway.PipelineStatusResult.Available(
                "pl1", "FAILED", Optional.of(code), Optional.of(message));

        client.statusOutcome = new StatusOutcome.NoObservation(
                new StatusOutcome.StopDetails("CLEARING", "FAILED", code, message, Map.of()));
        var withoutObservation = gateway.readPipelineStatus(request);
        client.statusOutcome = new StatusOutcome.Found(
                "pl1", "STOPPED", code, message, null, Map.of(), Map.of(), "CLEARING", "FAILED");
        var withObservation = gateway.readPipelineStatus(request);

        assertThat(List.of(withoutObservation, withObservation)).containsExactly(failed, failed);
    }

    @Test
    void workbenchUsesClearingDisplayStateWhileTheEngineStillReportsRunning() {
        var client = new FakeControlPlane(URI.create("http://node1:7900"));
        var gateway = onlineSession(Path.of("tap-work"), client).repl().workbenchActionGateway();
        var request = new WorkbenchActionGateway.PipelineStatusRequest("pl1");
        client.statusOutcome = new StatusOutcome.Found(
                "pl1", "RUNNING", null, null, null, Map.of(), Map.of(), "CLEARING", "STOPPING");

        assertThat(gateway.readPipelineStatus(request)).isEqualTo(new WorkbenchActionGateway.PipelineStatusResult.Available(
                "pl1", "STOPPING", Optional.empty(), Optional.empty()));
    }

    @Test
    void workbenchFileGatewayStaysInsideTheWorkspace(@TempDir Path home) throws IOException {
        Path workspace = Files.createDirectories(home.resolve("orders/source"));
        Path root = workspace.getParent();
        Path artifact = workspace.resolve("orders.tap.yml");
        Files.writeString(artifact, "kind: Source\n");
        Path outside = home.resolve("outside.tap.yml");
        Files.writeString(outside, "do-not-change\n");
        Harness harness = harness(root, new FakeControlPlane(URI.create("http://127.0.0.1:7900")));
        WorkbenchActionGateway gateway = harness.repl().workbenchActionGateway();

        assertThat(gateway.readWorkspaceFile(Path.of("source/orders.tap.yml")))
                .isEqualTo(new WorkbenchActionGateway.FileReadResult.Loaded(
                        Path.of("source/orders.tap.yml"), "kind: Source\n"));
        assertThat(gateway.writeWorkspaceFile(
                Path.of("source/orders.tap.yml"), "kind: Source\nmetadata: {}\n"))
                .isEqualTo(new WorkbenchActionGateway.FileWriteResult.Saved());
        assertThat(Files.readString(artifact)).contains("metadata: {}");

        assertThat(gateway.readWorkspaceFile(Path.of("../outside.tap.yml")))
                .isEqualTo(new WorkbenchActionGateway.FileReadResult.Unavailable());
        assertThat(gateway.writeWorkspaceFile(Path.of("../outside.tap.yml"), "overwritten"))
                .isEqualTo(new WorkbenchActionGateway.FileWriteResult.Unavailable());
        assertThat(Files.readString(outside)).isEqualTo("do-not-change\n");
    }

    @Test
    void workbenchGatewayLogsIntoATemporaryConnectionWithoutCreatingAContext() {
        URI seed = URI.create("http://127.0.0.1:7900");
        FakeControlPlane client = new FakeControlPlane(seed);
        client.loginOutcome = new LoginOutcome.Success("jwt-alice");
        Harness harness = harness(Path.of("tap-work"), client);
        assertThat(harness.repl().connectForLaunch(seed.toString(), true)).isZero();
        SecretBuffer password = new SecretBuffer();
        password.append("pw");

        assertThat(harness.repl().workbenchActionGateway().login(
                new WorkbenchActionGateway.LoginRequest(Optional.empty(), "alice"), password))
                .isEqualTo(new WorkbenchActionGateway.LoginResult.SignedIn("alice"));

        assertThat(password.cleared()).isTrue();
        assertThat(harness.repl().session().credential()).isEqualTo("jwt-alice");
        assertThat(client.loginCalls)
                .containsExactly("alice:pw@http://127.0.0.1:7900");
        assertThat(harness.sink().toString()).doesNotContain("pw");
    }

    @Test
    void workbenchGatewayConnectsAndLogsIntoATemporaryServerInOneTypedAction() {
        URI seed = URI.create("http://127.0.0.1:7900");
        FakeControlPlane client = new FakeControlPlane(seed);
        client.loginOutcome = new LoginOutcome.Success("jwt-alice");
        Harness harness = harness(Path.of("tap-work"), client);
        SecretBuffer password = new SecretBuffer();
        password.append("pw");

        assertThat(harness.repl().workbenchActionGateway().login(
                new WorkbenchActionGateway.LoginRequest(Optional.of(seed), "alice"), password))
                .isEqualTo(new WorkbenchActionGateway.LoginResult.SignedIn("alice"));

        assertThat(password.cleared()).isTrue();
        assertThat(harness.repl().session().landingNode()).isEqualTo(seed);
        assertThat(harness.repl().session().credential()).isEqualTo("jwt-alice");
        assertThat(client.loginCalls)
                .containsExactly("alice:pw@http://127.0.0.1:7900");
        assertThat(harness.sink().toString()).doesNotContain("pw", "connected to");
    }

    @Test
    void ctxBuiltinCanChooseEditUnbindAndDeleteThroughTheSharedManager(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        ContextConfigStore store = ContextConfigStore.underHome(home);
        ContextManager manager = new ContextManager(store);
        manager.create("dev", List.of(URI.create("http://127.0.0.1:7900")), true);
        manager.create("prod", List.of(URI.create("https://prod.example.com")), true);
        manager.bind(workspace, "dev");
        ScriptedPrompter prompter = new ScriptedPrompter(
                "Choose a context", "prod",
                "Edit a context", "prod", "https://prod2.example.com", "n",
                "Unbind this workspace",
                "Delete a context", "prod", "yes", "yes");
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, new FakeControlPlane(), prompter, name -> null,
                new ContextResolver(store, name -> null), null, null, manager);

        repl.dispatch(":ctx");
        repl.dispatch(":ctx");
        repl.dispatch(":ctx");
        repl.dispatch(":ctx");

        ContextConfig saved = store.load();
        assertThat(repl.lastExitCode()).isZero();
        assertThat(saved.lastContext()).isNull();
        assertThat(saved.contexts()).containsOnlyKeys("dev");
        assertThat(saved.workspaceBindings()).isEmpty();
        assertThat(output.toString()).contains("chose context prod")
                .contains("updated context prod")
                .contains("unbound dev")
                .contains("authRef")
                .contains("deleted context prod");
    }

    @Test
    void failedRemoteLogoutKeepsTheCacheWhileLocalOnlyRemovesItWithAWarning(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        ContextResolver resolver = new ContextResolver(() -> config, name -> null);
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthSessionRecord record = new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_s01.session-secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000));
        AuthFileStore store = AuthFileStore.underHome(home);
        store.save(record, false);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                resolver, null, new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC)));

        repl.dispatch(List.of("auth", "logout"), true);
        assertThat(repl.lastExitCode()).isNotZero();
        assertThat(store.load(authRef, contextId)).contains(record);
        assertThat(output.toString()).contains("local cache was kept");

        repl.dispatch(List.of("auth", "logout", "--local-only"), true);
        assertThat(repl.lastExitCode()).isZero();
        assertThat(store.load(authRef, contextId)).isEmpty();
        assertThat(output.toString()).contains("remote session remains valid until expiry");
    }

    @Test
    void freshProcessLocalOnlyLogoutResolvesNamedContextWithoutAnyNetwork(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(
                contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        FakeControlPlane unreachable = new FakeControlPlane();
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthFileStore store = AuthFileStore.underHome(home);
        store.save(new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_s01.session-secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000)),
                false);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, unreachable, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> config, name -> null), null,
                new AuthService(unreachable, store, Clock.fixed(now, ZoneOffset.UTC)));

        repl.dispatch(List.of("auth", "logout", "--local-only"), true);

        assertThat(repl.lastExitCode()).isZero();
        assertThat(store.load(authRef, contextId)).isEmpty();
        assertThat(unreachable.probed).isEmpty();
        assertThat(unreachable.discovered).isEmpty();
        assertThat(unreachable.sessionCalls).isEmpty();
        assertThat(output.toString()).contains("remote session remains valid until expiry");
    }

    @Test
    void remoteLogoutOfOldSessionNeverDeletesConcurrentReplacement(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(
                contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        FakeControlPlane client = new FakeControlPlane(seed);
        client.logoutOutcome = new SessionLogoutOutcome.Success();
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthSessionRecord oldRecord = new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_s01.old-secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000));
        AuthSessionRecord replacement = new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "bob", List.of("read"),
                "tss_s02.new-secret", now.plusSeconds(1), now.plusSeconds(2_592_001),
                now.plusSeconds(7_776_001));
        AuthFileStore store = AuthFileStore.underHome(home);
        store.save(oldRecord, false);
        client.beforeLogoutResult = () -> AuthFileStore.underHome(home).save(replacement, false);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> config, name -> null), null,
                new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC)));

        repl.dispatch(List.of("auth", "logout"), true);

        assertThat(repl.lastExitCode()).isNotZero();
        assertThat(store.load(authRef, contextId)).contains(replacement);
        assertThat(client.sessionCalls).containsExactly("logout tss_s01.old-secret@" + seed);
        assertThat(output.toString()).contains("TS0330046")
                .doesNotContain("tss_s01.old-secret", "tss_s02.new-secret");
    }

    @Test
    void cachedNamedSessionResumesForDataBrowserAliasesAndLiveViews(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(
                contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthFileStore store = AuthFileStore.underHome(home);
        store.save(new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_s01.session-secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000)),
                false);
        List<String> commands = List.of(
                "data-browser show collections views",
                "show collections views",
                "views.orders.find()",
                "tail views.orders");

        for (String command : commands) {
            FakeControlPlane client = new FakeControlPlane(seed);
            client.exchangeOutcome = new SessionExchangeOutcome.Success(
                    "jwt-resumed", now.plusSeconds(900), "urn:tapstate:cluster:test-cluster", "alice",
                    List.of("read"));
            client.collectionsOutcome = new DataBrowserOutcome.Collections.Listed(List.of("orders"));
            client.findOutcome = new DataBrowserOutcome.Find.Read(List.of(), null, false);
            client.tailRefusal = "TS0390007";
            CommandLine commandLine = Cli.newCommandLine();
            StringWriter output = new StringWriter();
            commandLine.setOut(new PrintWriter(output));
            commandLine.setErr(new PrintWriter(output));
            Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                    new ContextResolver(() -> config, name -> null), null,
                    new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC)));

            repl.dispatch(command);

            assertThat(client.discovered).as(command).containsExactly(seed);
            assertThat(client.sessionCalls).as(command)
                    .containsExactly("exchange tss_s01.session-secret@" + seed);
            assertThat(client.dataBrowserCalls).as(command).isNotEmpty();
        }
    }

    @Test
    void machineTokenWinsOverACachedHumanSessionWithoutPersistingOrExchangingIt(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(
                contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthFileStore store = AuthFileStore.underHome(home);
        AuthSessionRecord cached = new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_s01.cached-secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000));
        store.save(cached, false);
        Path cachePath = home.resolve(".tapstate/auth").resolve(authRef + ".json");
        String cacheBefore = Files.readString(cachePath);
        FakeControlPlane client = new FakeControlPlane(seed);
        client.listOutcome = new ListOutcome.Listed(List.of());
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> config, name -> null), null,
                new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC)));

        repl.installMachineToken("machine-token-secret");
        repl.dispatch(List.of("ls"), true);

        assertThat(repl.lastExitCode()).isZero();
        assertThat(client.discovered).containsExactly(seed);
        assertThat(client.sessionCalls).isEmpty();
        assertThat(client.loginCalls).isEmpty();
        assertThat(client.listCalls).containsExactly("machine-token-secret@http://127.0.0.1:7900?null");
        assertThat(Files.readString(cachePath)).isEqualTo(cacheBefore);
        assertThat(output.toString()).doesNotContain("machine-token-secret", "tss_s01.cached-secret");
    }

    @Test
    void launchMachineTokenDiscoversIssuerBeforeSendingBearerAndNeverUsesHumanAuth() {
        URI seed = URI.create("http://127.0.0.1:7900");
        FakeControlPlane client = new FakeControlPlane(seed);
        client.listOutcome = new ListOutcome.Listed(List.of());
        LaunchOptions launch = LaunchOptions.parse(
                "--connect", seed.toString(), "--token", "machine-token-secret", "ls")
                .withEnv(name -> null);

        int code = Cli.runSession(launch, client, () -> new ScriptedPrompter());

        assertThat(code).isZero();
        assertThat(client.events).containsExactly(
                "discover http://127.0.0.1:7900",
                "list http://127.0.0.1:7900");
        assertThat(client.sessionCalls).isEmpty();
        assertThat(client.loginCalls).isEmpty();
        assertThat(client.listCalls).containsExactly("machine-token-secret@http://127.0.0.1:7900?null");
    }

    @Test
    void machineTokenAuthCommandsAndBareLogoutDoNotTouchCachedHumanAuth(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(
                contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthFileStore store = AuthFileStore.underHome(home);
        AuthSessionRecord cached = new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:test-cluster", "alice", List.of("read"),
                "tss_s01.cached-secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000));
        store.save(cached, false);
        Path cachePath = home.resolve(".tapstate/auth").resolve(authRef + ".json");
        byte[] cacheBefore = Files.readAllBytes(cachePath);

        for (List<String> command : List.of(
                List.of("auth", "status"),
                List.of("auth", "logout"),
                List.of("logout"))) {
            FakeControlPlane client = new FakeControlPlane(seed);
            CommandLine commandLine = Cli.newCommandLine();
            StringWriter output = new StringWriter();
            commandLine.setOut(new PrintWriter(output));
            commandLine.setErr(new PrintWriter(output));
            Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                    new ContextResolver(() -> config, name -> null), null,
                    new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC)));

            repl.installMachineToken("machine-token-secret");
            repl.dispatch(command, true);

            assertThat(repl.lastExitCode()).as(command.toString()).isZero();
            assertThat(client.sessionCalls).as(command.toString()).isEmpty();
            assertThat(client.loginCalls).as(command.toString()).isEmpty();
            assertThat(Files.readAllBytes(cachePath)).as(command.toString()).isEqualTo(cacheBefore);
            assertThat(output.toString()).as(command.toString())
                    .doesNotContain("machine-token-secret", "tss_s01.cached-secret");
        }
    }

    @Test
    void machineTokenLocalAuthCommandsDoNotNeedAContextOrNetwork(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));

        FakeControlPlane statusClient = new FakeControlPlane();
        CommandLine statusLine = Cli.newCommandLine();
        StringWriter statusOutput = new StringWriter();
        statusLine.setOut(new PrintWriter(statusOutput));
        statusLine.setErr(new PrintWriter(statusOutput));
        Repl statusRepl = new Repl(statusLine, workspace, statusClient, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> new ContextConfig(1, null, Map.of(), Map.of()), name -> null), null,
                new AuthService(statusClient, AuthFileStore.underHome(home), Clock.systemUTC()));

        statusRepl.installMachineToken("machine-token-secret");
        statusRepl.dispatch(List.of("auth", "status"), true);

        assertThat(statusRepl.lastExitCode()).isZero();
        assertThat(statusClient.probed).isEmpty();
        assertThat(statusClient.discovered).isEmpty();
        assertThat(statusClient.sessionCalls).isEmpty();
        assertThat(statusClient.loginCalls).isEmpty();
        assertThat(statusOutput.toString())
                .contains("machine token selected")
                .doesNotContain("machine-token-secret");

        FakeControlPlane logoutClient = new FakeControlPlane();
        CommandLine logoutLine = Cli.newCommandLine();
        StringWriter logoutOutput = new StringWriter();
        logoutLine.setOut(new PrintWriter(logoutOutput));
        logoutLine.setErr(new PrintWriter(logoutOutput));
        Repl logoutRepl = new Repl(logoutLine, workspace, logoutClient, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> new ContextConfig(1, null, Map.of(), Map.of()), name -> null), null,
                new AuthService(logoutClient, AuthFileStore.underHome(home), Clock.systemUTC()));

        logoutRepl.installMachineToken("machine-token-secret");
        logoutRepl.dispatch(List.of("auth", "logout"), true);

        assertThat(logoutRepl.lastExitCode()).isZero();
        assertThat(logoutClient.probed).isEmpty();
        assertThat(logoutClient.discovered).isEmpty();
        assertThat(logoutClient.sessionCalls).isEmpty();
        assertThat(logoutClient.loginCalls).isEmpty();
        assertThat(logoutOutput.toString())
                .contains("machine token cleared")
                .doesNotContain("machine-token-secret");

        FakeControlPlane localOnlyLogoutClient = new FakeControlPlane();
        CommandLine localOnlyLogoutLine = Cli.newCommandLine();
        StringWriter localOnlyLogoutOutput = new StringWriter();
        localOnlyLogoutLine.setOut(new PrintWriter(localOnlyLogoutOutput));
        localOnlyLogoutLine.setErr(new PrintWriter(localOnlyLogoutOutput));
        Repl localOnlyLogoutRepl = new Repl(
                localOnlyLogoutLine, workspace, localOnlyLogoutClient, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> new ContextConfig(1, null, Map.of(), Map.of()), name -> null), null,
                new AuthService(localOnlyLogoutClient, AuthFileStore.underHome(home), Clock.systemUTC()));

        localOnlyLogoutRepl.installMachineToken("machine-token-secret");
        localOnlyLogoutRepl.dispatch(List.of("auth", "logout", "--local-only"), true);

        assertThat(localOnlyLogoutRepl.lastExitCode()).isZero();
        assertThat(localOnlyLogoutClient.probed).isEmpty();
        assertThat(localOnlyLogoutClient.discovered).isEmpty();
        assertThat(localOnlyLogoutClient.sessionCalls).isEmpty();
        assertThat(localOnlyLogoutClient.loginCalls).isEmpty();
        assertThat(localOnlyLogoutOutput.toString())
                .contains("machine token cleared")
                .doesNotContain("machine-token-secret");
    }

    @Test
    void machineTokenRefusesRemotePlaintextBeforeDiscoveryOrBearerUse(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://node1:7900");
        ContextDefinition definition = new ContextDefinition(
                UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2"), List.of(seed),
                new ContextTls(true), UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed"));
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        FakeControlPlane client = new FakeControlPlane(seed);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                new ContextResolver(() -> config, name -> null), null,
                new AuthService(client, AuthFileStore.underHome(home), Clock.systemUTC()));

        repl.installMachineToken("machine-token-secret");
        repl.dispatch(List.of("ls"), true);

        assertThat(repl.lastExitCode()).isNotZero();
        assertThat(client.discovered).isEmpty();
        assertThat(client.sessionCalls).isEmpty();
        assertThat(client.loginCalls).isEmpty();
        assertThat(client.listCalls).isEmpty();
        assertThat(output.toString()).contains("TS0330055")
                .doesNotContain("machine-token-secret");
    }

    @Test
    void cachedSessionIsNeverExchangedWhenAnonymousDiscoveryFindsAnotherIssuer(@TempDir Path home)
            throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://127.0.0.1:7900");
        UUID contextId = UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2");
        UUID authRef = UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed");
        ContextDefinition definition = new ContextDefinition(contextId, List.of(seed), new ContextTls(true), authRef);
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        ContextResolver resolver = new ContextResolver(() -> config, name -> null);
        FakeControlPlane client = new FakeControlPlane(seed);
        Instant now = Instant.parse("2026-08-17T10:00:00Z");
        AuthFileStore store = AuthFileStore.underHome(home);
        store.save(new AuthSessionRecord(1, authRef, contextId,
                "urn:tapstate:cluster:replaced", "alice", List.of("read"),
                "tss_must-not-be-sent.secret", now, now.plusSeconds(2_592_000), now.plusSeconds(7_776_000)),
                false);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter output = new StringWriter();
        commandLine.setOut(new PrintWriter(output));
        commandLine.setErr(new PrintWriter(output));
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                resolver, null, new AuthService(client, store, Clock.fixed(now, ZoneOffset.UTC)));

        repl.dispatch("show collections views");

        assertThat(repl.lastExitCode()).isNotZero();
        assertThat(client.discovered).containsExactly(seed);
        assertThat(client.sessionCalls).isEmpty();
        assertThat(output.toString()).contains("TS0330059")
                .doesNotContain("tss_must-not-be-sent.secret");
    }

    @Test
    void liveViewDispatcherLazilyConnectsTheExactWorkspaceContext(@TempDir Path home) throws IOException {
        Path workspace = Files.createDirectory(home.resolve("orders"));
        URI seed = URI.create("http://dev:7900");
        ContextDefinition definition = new ContextDefinition(
                java.util.UUID.fromString("018f0d7a-7b2e-7e30-a8dd-6f78fc0d8ff2"), List.of(seed),
                new ContextTls(true),
                java.util.UUID.fromString("5c199643-04da-4f72-9831-3a77e3590eed"));
        ContextConfig config = new ContextConfig(1, null, Map.of("dev", definition),
                Map.of(workspace.toRealPath().toString(), "dev"));
        ContextResolver resolver = new ContextResolver(() -> config, name -> null);
        FakeControlPlane client = new FakeControlPlane(seed);
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter writer = new PrintWriter(sink);
        commandLine.setOut(writer);
        commandLine.setErr(writer);
        Repl repl = new Repl(commandLine, workspace, client, new ScriptedPrompter(), name -> null,
                resolver, null);

        repl.dispatch(List.of("tail", "src.orders"));

        assertThat(client.probed).containsExactly(seed);
        assertThat(repl.session().isConnected()).isTrue();
        assertThat(sink.toString()).contains("TS0330021").doesNotContain("TS0330020");
    }

    @Test
    void onlineDispatcherReportsContextRequiredWithoutGuessingATarget(@TempDir Path home) {
        ContextResolver resolver = new ContextResolver(ContextConfig::empty, name -> null);
        FakeControlPlane client = new FakeControlPlane();
        CommandLine commandLine = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        PrintWriter writer = new PrintWriter(sink);
        commandLine.setOut(writer);
        commandLine.setErr(writer);
        Repl repl = new Repl(commandLine, home, client, new ScriptedPrompter(), name -> null,
                resolver, null);

        repl.dispatch(List.of("get", "missing"));

        assertThat(client.probed).isEmpty();
        assertThat(repl.session().isConnected()).isFalse();
        assertThat(sink.toString()).contains("TS0330054").doesNotContain("TS0330020");
    }

    @Test
    void aOneShotLaunchKeepsItsConnectionNoiseOffTheCommandsOutput() {
        // the point of the one-line form is piping the command's output somewhere; two lines about
        // having connected, ahead of it, land in whatever is reading the result
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.listOutcome = new ListOutcome.Listed(List.of(new RemoteArtifact("src", "source", "")));
        StringWriter sink = new StringWriter();
        Repl repl = replWritingTo(sink, client);
        repl.signIn("localhost:7900", "admin", () -> "pw", true);
        assertThat(sink.toString()).doesNotContain("connected to").doesNotContain("logged in as");
    }

    @Test
    void aSessionLaunchStillConfirmsThatItConnected() {
        // in a session those lines are the answer to what was just typed, so they stay
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        StringWriter sink = new StringWriter();
        Repl repl = replWritingTo(sink, client);
        repl.signIn("localhost:7900", "admin", () -> "pw", false);
        assertThat(sink.toString()).contains("connected to").contains("logged in as");
    }

    private static Repl replWritingTo(StringWriter sink, FakeControlPlane client) {
        CommandLine cl = Cli.newCommandLine();
        PrintWriter pw = new PrintWriter(sink);
        cl.setOut(pw);
        cl.setErr(pw);
        return new Repl(cl, Path.of("tap-work"), client, new ScriptedPrompter());
    }

    @Test
    void aOneLineLaunchYieldsTheCommandsOwnStatus() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.getOutcome = new GetOutcome.Absent();
        LaunchOptions launch = LaunchOptions.parse("-c", "localhost:7900", "-u", "admin", "get", "nope")
                .withEnv(name -> "TAPSTATE_PASSWORD".equals(name) ? "pw" : null);
        assertThat(Cli.runSession(launch, client, () -> new ScriptedPrompter())).isNotZero();
    }

    @Test
    void aLaunchThatCannotConnectStopsBeforeRunningTheCommand() {
        FakeControlPlane client = new FakeControlPlane();   // nothing is healthy
        LaunchOptions launch = LaunchOptions.parse("-c", "node1:7900", "-u", "admin", "ls")
                .withEnv(name -> "TAPSTATE_PASSWORD".equals(name) ? "pw" : null);
        int code = Cli.runSession(launch, client, () -> new ScriptedPrompter());
        // running the verb anyway would report a missing connection rather than why there is none
        assertThat(code).isNotZero();
        assertThat(client.loginCalls).isEmpty();
        assertThat(client.listCalls).isEmpty();
    }

    @Test
    void aLaunchThatCannotSignInStopsBeforeRunningTheCommand() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Rejected("auth.bad-credentials", "Wrong password.");
        LaunchOptions launch = LaunchOptions.parse("-c", "localhost:7900", "-u", "admin", "ls")
                .withEnv(name -> "TAPSTATE_PASSWORD".equals(name) ? "nope" : null);
        assertThat(Cli.runSession(launch, client, () -> new ScriptedPrompter())).isNotZero();
        assertThat(client.listCalls).isEmpty();
    }

    @Test
    void connectingWithoutAUserLandsConnectedButNotSignedIn() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        LaunchOptions launch = LaunchOptions.parse("-c", "node1:7900", "ls");
        Cli.runSession(launch, client, () -> new ScriptedPrompter());
        // connecting alone is a usable state, so it is not an error -- but nothing was signed in with
        assertThat(client.loginCalls).isEmpty();
    }

    @Test
    void thePasswordIsOnlyAskedForOnceTheConnectionIsMade() {
        // asking for a password to a server that is not there wastes the one interaction the user has
        FakeControlPlane client = new FakeControlPlane();   // nothing is healthy
        ScriptedPrompter prompter = new ScriptedPrompter("secret");
        LaunchOptions launch = LaunchOptions.parse("-c", "node1:7900", "-u", "admin")
                .withEnv(name -> null);
        Cli.runSession(launch, client, () -> prompter);
        assertThat(client.loginCalls).isEmpty();
    }

    @Test
    void anOmittedPasswordIsAskedForWhenTheEnvironmentHasNone() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        LaunchOptions launch = LaunchOptions.parse("-c", "localhost:7900", "-u", "admin", "ls")
                .withEnv(name -> null);
        Cli.runSession(launch, client, () -> new ScriptedPrompter("asked"));
        assertThat(client.loginCalls).containsExactly("admin:asked@http://localhost:7900");
    }

    @Test
    void anOmittedPasswordFallsBackToTheEnvironmentBeforeAsking() {
        // the point of the fallback is that a script need not put the password in argv, where the
        // process list and the shell history can both read it
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        LaunchOptions launch = LaunchOptions.parse("-c", "localhost:7900", "-u", "admin", "ls")
                .withEnv(name -> "TAPSTATE_PASSWORD".equals(name) ? "from-env" : null);
        Cli.runSession(launch, client, () -> new ScriptedPrompter("asked"));
        assertThat(client.loginCalls).containsExactly("admin:from-env@http://localhost:7900");
    }

    // ---- the in-place view ----

    @Test
    void watchRefusesWhereItsOutputIsNotATerminalAndNamesBothAlternatives() {
        // The refusal is the whole point: down a pipe, an in-place redraw is not a worse view, it is
        // cursor-control bytes in the middle of whatever the reader piped it into. And a reader who
        // reached for this verb wants one of the two things it names, so a refusal that named neither
        // would leave them with nothing to type next.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("watch views.order_state");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("TS0330025");
        assertThat(output).contains("tail").contains("find");
        assertThat(client.dataBrowserCalls)
                .as("it refuses before asking, so a piped watch never opens a read it cannot render")
                .isEmpty();
    }

    @Test
    void watchSaysWhatANamespaceLooksLikeRatherThanReportingAnUnknownVerb() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> true);
        int mark = h.sink().toString().length();

        h.repl().dispatch("watch views");

        String output = h.sink().toString().substring(mark);
        assertThat(output)
                .as("the verb was matched, so a line it cannot read is that verb written wrongly; "
                        + "falling through would answer it by complaining about an unknown command")
                .contains("<source>.<collection>")
                .doesNotContain("Unknown");
    }

    @Test
    void watchNeedsASessionBeforeItNeedsATerminal() {
        // Offline the view has nothing to watch at all, and saying "this needs a terminal" to somebody
        // who has not connected sends them to fix the wrong thing.
        Harness h = harness();
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("watch views.order_state");

        assertThat(h.sink().toString().substring(mark)).contains("TS0330020");
    }

    // ---- the appended view ----

    @Test
    void tailStreamsEveryChangeAndSaysWhatItCannotPromise() {
        // The note is load-bearing. An appended stream reads as "everything that happened", and what
        // reaches the store is the settled version of a row -- rapid changes are folded before they are
        // written, upstream of the store, so no better transport would recover them.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tailFrames.add(new TailChange(TailChange.Kind.INSERT, "14:22:11", null,
                Map.of("status", "Paid")));
        client.tailFrames.add(new TailChange(TailChange.Kind.UPDATE, "14:22:15",
                Map.of("status", "Paid"), Map.of("status", "Shipped")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("tail views.order_state");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("not every intermediate version");
        assertThat(output).contains("insert").contains("update");
        assertThat(output)
                .as("both sides of the alteration are shown because this change carried both; nothing "
                        + "is worked out from an earlier event")
                .contains("Paid").contains("Shipped");
    }

    @Test
    void tailSaysWhyItStoppedRatherThanNamingACodeAndNothingElse() {
        // A follow that ends by itself - its stream failed, or it was reclaimed after showing nothing
        // for long enough - arrives as a code and nothing else, because a close frame carries one
        // field. The reader is somebody watching a screen that just stopped updating, so the code has
        // to be turned back into a sentence here; there is nowhere else it could be done.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tailRefusal = "TS0390007";
        Harness h = onlineSession(Path.of("tap-work"), client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("tail views.order_state");

        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("TS0390007");
        assertThat(output)
                .as("the catalog sentence, not the literal text of a missing one")
                .contains("no changes")
                .doesNotContain("null");
    }

    @Test
    void tailNeedsNoTerminalBecauseItOnlyEverAppends() {
        // The opposite of the in-place view, and the reason both exist: this one is the pipeable half.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.tailFrames.add(new TailChange(TailChange.Kind.INSERT, "14:22:11", null,
                Map.of("status", "Paid")));
        Harness h = onlineSession(Path.of("tap-work"), client);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("tail views.order_state");

        String output = h.sink().toString().substring(mark);
        assertThat(output).doesNotContain("TS0330025");
        assertThat(output).contains("insert");
    }

    @Test
    void tailSendsItsFilterToTheServerRatherThanNarrowingLocally() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        Harness h = onlineSession(Path.of("tap-work"), client);

        h.repl().dispatch("tail views.order_state {status: \"Paid\"}");

        assertThat(client.dataBrowserCalls)
                .as("narrowing on the client would still carry every change of the whole collection "
                        + "over the wire, which is the cost the filter exists to cut")
                .anySatisfy(call -> assertThat(call).contains("tail views.order_state")
                        .contains("status").contains("Paid"));
    }

    // --- a stop that clears asks first, and says in the same breath what "clear" takes ------------

    /**
     * Every kind of state the product declares, as the labels a surface speaks from. Read rather than
     * written out, so a component that starts holding state widens this assertion by being declared --
     * which is the property the list has to have to be worth printing at all.
     */
    private static String[] everyKindOfStateAPipelineHolds() {
        return PipelineStateInventory.vocabulary().stream()
                .map(PipelineStateHolding::label)
                .toArray(String[]::new);
    }

    @Test
    void stopAtATerminalListsWhatItWouldTakeAndTakesNothingWhenTheAnswerIsNo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter("no");
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> true);
        int mark = h.sink().toString().length();

        h.repl().dispatch("stop pl1");

        // Nothing reached the server: a stop that was declined has to be a stop that did not happen,
        // and the pipeline is still running.
        assertThat(client.lifecycleCalls).isEmpty();
        String output = h.sink().toString().substring(mark);
        // The confirmation is only worth asking if it says what is at stake, item by item. A prompt that
        // says "are you sure?" and nothing else trains its reader to answer yes without reading.
        assertThat(output).contains(everyKindOfStateAPipelineHolds());
        assertThat(output).contains(PipelineStateInventory.NEXT_RUN_HAS_NO_POSITION);
        // What clearing means for the rows already written, which is the part a person reading this
        // does not think of: the next run loads afresh and cannot see what the source deleted meanwhile.
        assertThat(output).contains(PipelineStateInventory.KEPT_ROWS_OUTLIVE_THEIR_SOURCE);
        assertThat(output).contains(PipelineStateInventory.TARGET_UNTOUCHED);
        // Reporting success for a thing that did not happen is how a script concludes the opposite.
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void stopAtATerminalClearsOnceTheAnswerIsYes() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter("yes"));
        h.repl().terminalCheck(() -> true);

        h.repl().dispatch("stop pl1");

        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 stop pl1 purgeState=true");
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void stopWithNoTerminalRefusesAndSaysWhichWayOutIsWhich() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("stop pl1");

        assertThat(client.lifecycleCalls).isEmpty();
        // The half that matters most and shows least: a script, a CI job or a container step has nothing
        // on its input, so a question here waits until something times it out -- and a hung run and a
        // slow one are the same thing from outside.
        assertThat(prompter.questions).isEmpty();
        String output = h.sink().toString().substring(mark);
        assertThat(output).contains("TS0330026");
        // Refusing is only useful if it names both ways on: go ahead unasked, or stop without clearing.
        assertThat(output).contains("-y").contains("--keep-state");
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void stopWithoutATerminalReportsTheConnectedServersVersion(@TempDir Path workdir) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://127.0.0.1:8080"));
        client.serverVersion = "9.9.9";
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        Harness h = harness(workdir, client, new ScriptedPrompter("pw"));
        assertThat(h.repl().dispatch("connect 127.0.0.1:8080")).isTrue();
        assertThat(h.repl().lastExitCode()).isZero();
        assertThat(h.repl().dispatch("login alice")).isTrue();
        assertThat(h.repl().lastExitCode())
                .as("the connected test session must authenticate: %s", h.sink())
                .isZero();
        assertThat(h.repl().session().isAuthenticated()).isTrue();
        String versions = "cli " + buildVersion() + ", server 9.9.9";
        assertThat(h.repl().session().versions()).isEqualTo(versions);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        assertThat(h.repl().dispatch("stop pl1")).isTrue();

        assertThat(h.repl().session().isConnected()).isTrue();
        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_DIAGNOSTIC);
        String diagnostic = h.sink().toString().substring(mark);
        assertThat(diagnostic).contains("TS0330026")
                .endsWith("  (" + versions + ")" + System.lineSeparator());
    }

    private static Harness contextSession(Path home, FakeControlPlane client,
                                          ContextResolver resolver, String explicitContext) {
        CommandLine line = Cli.newCommandLine();
        StringWriter sink = new StringWriter();
        line.setOut(new PrintWriter(sink));
        line.setErr(new PrintWriter(sink));
        Repl repl = new Repl(line, home, client, new ScriptedPrompter("pw"), name -> null,
                resolver, explicitContext, new AuthService(client, AuthFileStore.underHome(home),
                Clock.fixed(Instant.parse("2026-08-17T10:00:00Z"), ZoneOffset.UTC)));
        repl.terminalCheck(() -> true);
        return new Harness(repl, sink);
    }

    private static Harness namedSession(Path home, FakeControlPlane client) {
        ContextConfig config = new ContextConfig(1, null,
                Map.of("dev", namedContext(URI.create("http://127.0.0.1:7900")).definition()), Map.of());
        client.serverVersion = "9.9.9";
        Harness h = contextSession(home, client, new ContextResolver(() -> config, name -> null), "dev");
        h.repl().dispatch("auth status");
        assertThat(h.repl().lastExitCode()).as("the named context must connect: %s", h.sink()).isZero();
        return h;
    }

    private static void assertConnectedDiagnostic(Harness h, int mark, CliError code, int exitCode) {
        assertThat(h.repl().session().isConnected()).isTrue();
        assertThat(h.repl().lastExitCode()).isEqualTo(exitCode);
        assertThat(h.sink().toString().substring(mark)).contains(code.code())
                .endsWith("  (cli " + buildVersion() + ", server 9.9.9)" + System.lineSeparator());
    }

    @ParameterizedTest
    @ValueSource(strings = {"rejected", "unreachable", "issuer-mismatch"})
    void persistentLoginRefusalsReportTheConnectedServersVersion(String outcome, @TempDir Path home) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://127.0.0.1:7900"));
        client.loginOutcome = switch (outcome) {
            case "rejected" -> new LoginOutcome.Rejected("control.auth-failed", "bad credential");
            case "unreachable" -> new LoginOutcome.Unreachable();
            default -> persistentLogin(Instant.parse("2026-08-17T10:00:00Z"),
                    "urn:tapstate:cluster:other", "alice", "tss_s01.session-secret");
        };
        CliError code = switch (outcome) {
            case "rejected" -> CliError.AUTH_LOGIN_REJECTED;
            case "unreachable" -> CliError.AUTH_LOGIN_UNREACHABLE;
            default -> CliError.AUTH_ISSUER_MISMATCH;
        };
        Harness h = namedSession(home, client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("auth login alice");

        assertConnectedDiagnostic(h, mark, code, Cli.EXIT_DIAGNOSTIC);
        assertThat(h.repl().session().isAuthenticated()).isFalse();
        assertThat(client.loginCalls).containsExactly("alice:pw@http://127.0.0.1:7900 persistent=true");
    }

    @Test
    void rejectedPersistentLogoutReportsTheConnectedServersVersionAndKeepsTheSession(@TempDir Path home) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://127.0.0.1:7900"));
        client.loginOutcome = persistentLogin(Instant.parse("2026-08-17T10:00:00Z"),
                "urn:tapstate:cluster:test-cluster", "alice", "tss_s01.session-secret");
        Harness h = namedSession(home, client);
        h.repl().dispatch("auth login alice");
        assertThat(h.repl().lastExitCode()).isZero();
        client.logoutOutcome = new SessionLogoutOutcome.Rejected("control.auth-failed", "bad session");
        int mark = h.sink().toString().length();

        h.repl().dispatch("auth logout");

        assertConnectedDiagnostic(h, mark, CliError.AUTH_SESSION_REJECTED, Cli.EXIT_DIAGNOSTIC);
        assertThat(h.repl().session().isAuthenticated()).isTrue();
        assertThat(AuthFileStore.underHome(home).load(TEST_AUTH_REF, TEST_CONTEXT_ID)).isPresent();
        assertThat(client.sessionCalls).containsExactly("logout tss_s01.session-secret@http://127.0.0.1:7900");
    }

    @ParameterizedTest
    @ValueSource(strings = {"auth status", "auth logout"})
    void invalidCachedAuthReportsTheConnectedServersVersion(String command, @TempDir Path home)
            throws IOException {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://127.0.0.1:7900"));
        client.loginOutcome = persistentLogin(Instant.parse("2026-08-17T10:00:00Z"),
                "urn:tapstate:cluster:test-cluster", "alice", "tss_s01.session-secret");
        Harness h = namedSession(home, client);
        h.repl().dispatch("auth login alice");
        assertThat(h.repl().lastExitCode()).isZero();
        Path cache = home.resolve(".tapstate/auth/" + TEST_AUTH_REF + ".json");
        Files.writeString(cache, "invalid session record");
        int mark = h.sink().toString().length();

        h.repl().dispatch(command);

        assertConnectedDiagnostic(h, mark, CliError.AUTH_CACHE_INVALID, Cli.EXIT_DIAGNOSTIC);
        assertThat(Files.readString(cache)).isEqualTo("invalid session record");
        assertThat(client.sessionCalls).isEmpty();
    }

    @Test
    void namedAuthUsageReportsTheConnectedServersVersion(@TempDir Path home) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://127.0.0.1:7900"));
        Harness h = namedSession(home, client);
        int mark = h.sink().toString().length();

        h.repl().dispatch("auth status extra");

        assertConnectedDiagnostic(h, mark, CliError.AUTH_USAGE, Cli.EXIT_USAGE);
        assertThat(client.sessionCalls).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"context", "auth status", "up"})
    void connectedUsageRefusalsReportTheServersVersion(String command, @TempDir Path home) {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://127.0.0.1:7900"));
        client.serverVersion = "9.9.9";
        Harness h = harness(home, client);
        h.repl().dispatch("connect 127.0.0.1:7900");
        assertThat(h.repl().lastExitCode()).isZero();
        int mark = h.sink().toString().length();
        CliError code = switch (command) {
            case "context" -> CliError.CONTEXT_USAGE;
            case "up" -> CliError.NOT_AUTHENTICATED;
            default -> CliError.CONTEXT_REQUIRED;
        };

        h.repl().dispatch(command);

        assertConnectedDiagnostic(h, mark, code,
                command.equals("context") ? Cli.EXIT_USAGE : Cli.EXIT_VERB_UNAVAILABLE);
        assertThat(client.loginCalls).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"auth logout --local-only,false", "auth logout --local-only,true", "get pl1,true"})
    void contextResolutionRefusalsKeepTheOfflineVersionStamp(
            String command, boolean missingContext, @TempDir Path home) {
        FakeControlPlane client = new FakeControlPlane();
        Harness h = contextSession(home, client, new ContextResolver(ContextConfig::empty, name -> null),
                missingContext ? "missing" : null);

        h.repl().dispatch(command);

        assertThat(h.repl().lastExitCode()).isEqualTo(
                missingContext ? Cli.EXIT_DIAGNOSTIC : Cli.EXIT_VERB_UNAVAILABLE);
        assertThat(h.repl().session().isConnected()).isFalse();
        assertThat(h.sink().toString()).contains(
                missingContext ? CliError.CONTEXT_NOT_FOUND.code() : CliError.CONTEXT_REQUIRED.code())
                .endsWith("  (cli " + buildVersion() + ", server not connected)" + System.lineSeparator());
        assertThat(client.probed).isEmpty();
    }

    @Test
    void upWithoutATargetKeepsTheOfflineVersionStamp(@TempDir Path home) {
        Harness h = harness(home, new FakeControlPlane());

        h.repl().dispatch("up");

        assertThat(h.repl().lastExitCode()).isEqualTo(Cli.EXIT_VERB_UNAVAILABLE);
        assertThat(h.sink().toString()).contains(CliError.NOT_CONNECTED.code())
                .endsWith("  (cli " + buildVersion() + ", server not connected)" + System.lineSeparator());
    }

    @Test
    void stopWithTheNonInteractiveFlagClearsWithoutAsking() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("stop pl1 -y");

        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 stop pl1 purgeState=true");
        assertThat(prompter.questions).isEmpty();
    }

    @Test
    void restartRerunAtATerminalAsksFirstAndAnsweringNoStartsNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter("no");
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> true);
        int mark = h.sink().toString().length();

        h.repl().dispatch("restart pl1 --rerun");

        // Neither half of the sequence ran. A declined re-run that stopped the pipeline anyway would be
        // the worst of the three outcomes: down, and not re-reading either.
        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(h.sink().toString().substring(mark)).contains(everyKindOfStateAPipelineHolds());
        assertThat(h.repl().lastExitCode()).isNotZero();
    }

    @Test
    void restartRerunWithNoTerminalRefusesAndNeitherStopsNorStarts() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 --rerun");

        assertThat(client.lifecycleCalls).isEmpty();
        assertThat(prompter.questions).isEmpty();
    }

    @Test
    void restartRerunWithTheNonInteractiveFlagRunsTheWholeSequence() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("restart pl1 --rerun -y");

        assertThat(client.lifecycleCalls).containsExactly(
                "jwt-tok@http://node1:7900 stop pl1 purgeState=true",
                "jwt-tok@http://node1:7900 start pl1");
        assertThat(prompter.questions).isEmpty();
    }

    @Test
    void stopKeepingStateNeitherAsksNorNeedsATerminalAndStillListsWhatItHoldsOnTo() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> false);
        int mark = h.sink().toString().length();

        h.repl().dispatch("stop pl1 --keep-state");

        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 stop pl1 purgeState=false");
        // Nothing destructive happens, so there is nothing to confirm -- which is what makes this the
        // spelling a script reaches for.
        assertThat(prompter.questions).isEmpty();
        String output = h.sink().toString().substring(mark);
        // The list is the case. Not printing it leaves a command that succeeds, exits zero and stops the
        // pipeline exactly as it does now -- indistinguishable from this one unless somebody is watching
        // the terminal, which is the reader this line exists for.
        assertThat(output).contains(everyKindOfStateAPipelineHolds());
        assertThat(output).contains(PipelineStateInventory.TARGET_UNTOUCHED);
        // The one sentence that turns on the answer: saying it here would promise a re-read that is not
        // going to happen, and this is the path whose whole point is that it does not.
        assertThat(output).doesNotContain(PipelineStateInventory.NEXT_RUN_HAS_NO_POSITION);
        assertThat(output).doesNotContain(PipelineStateInventory.KEPT_ROWS_OUTLIVE_THEIR_SOURCE);
        assertThat(h.repl().lastExitCode()).isZero();
    }

    @Test
    void stopKeepingStateStillKeepsWhenTheNonInteractiveFlagIsGivenAsWell() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        Harness h = onlineSession(Path.of("tap-work"), client, new ScriptedPrompter());
        h.repl().terminalCheck(() -> false);

        h.repl().dispatch("stop pl1 --keep-state -y");

        // The two flags say orthogonal things -- one "do not ask me", the other "do not clear" -- and a
        // reading that let the first widen the second would give the pair a meaning opposite to each.
        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://node1:7900 stop pl1 purgeState=false");
    }

    @Test
    void theVerbsThatClearNothingAskNothing() {
        FakeControlPlane client = new FakeControlPlane(URI.create("http://node1:7900"));
        client.statusOutcome = new StatusOutcome.Found("pl1", "FAILED", "TS0440008", "its job died");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc");
        ScriptedPrompter prompter = new ScriptedPrompter();
        Harness h = onlineSession(Path.of("tap-work"), client, prompter);
        h.repl().terminalCheck(() -> true);

        h.repl().dispatch("start pl1");
        h.repl().dispatch("pause pl1");
        h.repl().dispatch("resume pl1");
        // A plain restart of a failed run stops it keeping everything, then starts it: a stop on the
        // wire, and nothing a confirmation is for. Confirming here is how a reader learns to answer
        // yes without reading, which costs exactly the one prompt that mattered.
        h.repl().dispatch("restart pl1");

        assertThat(prompter.questions).isEmpty();
        assertThat(client.lifecycleCalls).contains("jwt-tok@http://node1:7900 stop pl1 purgeState=false");
    }

    @Test
    void aOneShotStopKeepingStateAlsoListsWhatItHoldsOnTo() {
        // The keeping spelling on the second face, and the list with it. Half a gate is the failure
        // this pair is written against: the two faces are the same words to whoever types them, and a
        // list that only one of them prints is one a reader cannot rely on having seen.
        FakeControlPlane client = new FakeControlPlane(URI.create("http://localhost:7900"));
        client.loginOutcome = new LoginOutcome.Success("jwt-tok");
        client.lifecycleOutcome = new LifecycleOutcome.Accepted("pl1", "STOPPED", "rev-abc");
        StringWriter sink = new StringWriter();
        Repl repl = replWritingTo(sink, client);
        repl.terminalCheck(() -> false);
        repl.signIn("localhost:7900", "admin", () -> "pw", true);
        int mark = sink.toString().length();

        repl.dispatch("stop pl1 --keep-state");

        assertThat(client.lifecycleCalls)
                .containsExactly("jwt-tok@http://localhost:7900 stop pl1 purgeState=false");
        String output = sink.toString().substring(mark);
        assertThat(output).contains(everyKindOfStateAPipelineHolds());
        assertThat(output).contains(PipelineStateInventory.TARGET_UNTOUCHED);
        assertThat(output).doesNotContain(PipelineStateInventory.NEXT_RUN_HAS_NO_POSITION);
        assertThat(output).doesNotContain(PipelineStateInventory.KEPT_ROWS_OUTLIVE_THEIR_SOURCE);
    }

}
