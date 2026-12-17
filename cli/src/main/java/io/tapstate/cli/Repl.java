package io.tapstate.cli;

import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.catalog.ConfigField;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.canonical.CanonicalWriter;
import org.jline.builtins.InteractiveCommandGroup;
import org.jline.builtins.PosixCommandGroup;
import org.jline.shell.Command;
import org.jline.shell.Shell;
import org.jline.shell.ShellBuilder;
import org.jline.shell.impl.DefaultCommandDispatcher;
import org.jline.shell.impl.SimpleCommandGroup;
import org.jline.utils.AttributedStringBuilder;
import org.jline.utils.AttributedStyle;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.LinkedHashSet;
import java.util.HexFormat;

import io.tapstate.core.dsl.DslException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.Interpolator;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.lifecycle.LegacyPositionEncoding;
import io.tapstate.core.lifecycle.PipelineStateInventory;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.schema.SchemaNavigator;
import io.tapstate.messages.MessageCatalog;
import org.jline.reader.EndOfFileException;
import org.jline.reader.Completer;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.UserInterruptException;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import picocli.CommandLine;
import picocli.CommandLine.Help.Ansi;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The offline REPL: a JLine read loop over the same command table the one-shot mode uses, so a verb
 * behaves identically whether typed at the prompt or passed as arguments. Builtins are {@code help}
 * (usage), {@code exit} / {@code quit}, and the workspace builtins {@code cd} / {@code pwd}; everything
 * else is dispatched as a verb. {@link #dispatch} is the testable seam; {@link #run} wraps it with the
 * JLine terminal.
 *
 * <p>The REPL carries a session workspace (the current {@code cd} directory). A dispatched verb that
 * declares {@code --workdir} but does not set it on the line inherits this session workspace — so a bare
 * {@code validate} targets where the session sits, not the process-relative {@code tap-work} default.
 */
final class Repl {

    private static final String LOGIN_VERB = "login";
    private static final String REASON_PARAM = "reason";
    private static final String SEEDS_PARAM = "seeds";
    private static final String SERVER_PARAM = "server";

    /**
     * Printed under a non-empty metrics read. The metric names are not a compatibility promise in this
     * preview: they may be renamed as the metric model settles, and the read face is where a user decides
     * whether to build on them, so the disclaimer belongs there rather than only in the documentation.
     *
     * <p>Written as "the names above" rather than "metric names": a position is not a metric, and the
     * narrower wording left the one field on this face that is not a number outside a disclaimer printed
     * directly underneath it.
     */
    private static final String METRIC_NAMES_UNSTABLE =
            "(the names above are unstable in this preview and may change)";

    /** The one position this product records, named on every face so no reader has to guess which it is. */
    private static final String TARGET_ACKED_POSITION = "targetAckedPosition";

    /** What a position that is recorded but has no value yet reads as, as against one nobody records. */
    private static final String NOTHING_ACKED_YET = "nothing acked yet";

    /** What a position nobody records reads as, printed beside its name rather than left out entirely. */
    private static final String NOT_COLLECTED = "not collected";

    /** An opaque connector position can be confirmed without pretending its bytes are a coordinate. */
    private static final String OPAQUE_POSITION = "opaque position recorded (source coordinate unavailable)";

    /** REPL-only words handled here rather than by the command table; completed alongside the verbs. */
    static final List<String> BUILTINS =
            List.of("help", "exit", "quit", "cd", "pwd", "connect", "disconnect", LOGIN_VERB, "logout", ":ctx");

    /**
     * Registry verbs a connected session routes to the server instead of the offline command table. The
     * artifact verbs ({@code apply} = {@code artifact.apply}, {@code get} = {@code artifact.get},
     * {@code ls} = {@code artifact.list}), the four pipeline lifecycle verbs ({@code start} / {@code stop}
     * / {@code pause} / {@code resume} = {@code pipeline.*}), the three observation read faces
     * ({@code status} / {@code metrics} / {@code snapshot} = {@code pipeline.status} / {@code pipeline.metrics}
     * / {@code pipeline.snapshot}) and the log tail ({@code logs} = {@code pipeline.logs}), the connection
     * verbs ({@code test} = {@code connection.test}, {@code test-result} = {@code connection.test-result},
     * {@code discover-schema} = {@code connection.discover-schema}, {@code schema} = {@code connection.schema}),
     * and the connector verbs ({@code register} = {@code connector.register}, {@code connectors} =
     * {@code connector.list}). Offline they fall through to the table, where the connected verbs report a
     * coded {@code cli.not-connected} and {@code ls} browses the local workspace. {@code validate} is not here — it
     * runs the full local stack in either state until a server validate endpoint exists.
     */
    /** The screen width assumed when there is no terminal to ask, or it answers nothing useful. */
    private static final int DEFAULT_SCREEN_WIDTH = 100;

    /** How often the in-place view asks again. Stated in its own header, because it is a poll. */
    private static final Duration WATCH_INTERVAL = Duration.ofSeconds(1);

    /** How often a wait wakes to notice the user interrupted it. */
    private static final Duration CANCEL_POLL = Duration.ofMillis(200);

    /**
     * How long a one-shot {@code status} waits for the observation to move on before giving up on a
     * rate. A rate is two readings apart in the pipeline's own time; the second reading is taken when
     * the server has published a newer observation, which it does about once a second while it is
     * converging. Three seconds is three of those -- past any pause a healthy server takes, and short
     * enough that a stalled publisher costs the reader a moment rather than a wait. It bounds the wait
     * and nothing else: the rate's denominator is never this span.
     */
    static final Duration RATE_WAIT = Duration.ofSeconds(3);

    /** How often the wait above looks again. */
    private static final Duration RATE_POLL = Duration.ofMillis(250);

    /** How often {@code status --watch} reads the movement, between the state frames the stream pushes. */
    static final Duration WATCH_MOVEMENT_INTERVAL = Duration.ofSeconds(5);

    /** How often a composed restart asks whether the pause it sent has been carried out. */
    private static final Duration PAUSE_SETTLE_POLL = Duration.ofMillis(500);

    /** How long it waits for that before it stops and says the pipeline is on its way to paused. */
    private static final Duration PAUSE_SETTLE_BOUND = Duration.ofSeconds(30);

    /**
     * Overrides that bound, in milliseconds. A cluster whose converge interval has been widened needs a
     * longer one, and a case exercising the giving-up path needs it not to take half a minute.
     */
    private static final String PAUSE_SETTLE_BOUND_ENV = "TAPSTATE_RESTART_PAUSE_TIMEOUT_MS";

    /**
     * The refusals a repeating background read rides out rather than dying on. Both mean the connector
     * was busy serving somebody else this second, which is the arrangement working: the interactive
     * reads that took its turn are the ones a person is waiting on.
     */
    /**
     * The refusal a resume gets when the pipeline's definition was edited while it ran. Matched by code
     * rather than by message: the message is prose for a person, and this is a branch.
     */
    private static final String INCOMPATIBLE_REVISION =
            io.tapstate.core.common.LifecycleErrorDefinitions.INCOMPATIBLE_REVISION.code();
    private static final String LEGACY_INCOMPATIBLE_REVISION = "lifecycle.incompatible-revision";

    private static final Set<String> BUSY_CODES =
            Set.of("connector.instances-busy", "connector.instance-limit-reached",
                    io.tapstate.core.common.ConnectorErrorDefinitions.INSTANCES_BUSY.code(),
                    io.tapstate.core.common.ConnectorErrorDefinitions.INSTANCE_LIMIT_REACHED.code());

    /** The word that keeps everything, and the words that only say "do not ask me". */
    private static final String WORKBENCH_REMOTE_REJECTED_CODE = "workbench.remote-rejected";
    private static final String WORKBENCH_REMOTE_REJECTED_MESSAGE = "Request rejected";

    private static final String KEEP_STATE = "--keep-state";
    private static final Set<String> STOP_OPTIONS = Set.of(KEEP_STATE, "-y", "--non-interactive");
    private static final Set<String> RESTART_OPTIONS = Set.of("--rerun", "-y", "--yes", "--non-interactive");
    private static final String STOP_USAGE = "stop <pipeline-id> [--keep-state] [-y]";
    private static final String RESTART_USAGE =
            "restart <pipeline-id> [--rerun] [-y] [--decide <check>[/<subject>]=<answer>]...";
    private static final String START_USAGE = "start <pipeline-id> [-y] [--decide <check>[/<subject>]=<answer>]... "
            + "[--checks-only] [-o text|json|yaml]";
    /** The spellings of "do not ask me" a start takes: every one of them answers questions as configured. */
    private static final Set<String> UNATTENDED = Set.of("-y", "--yes", "--non-interactive");
    private static final String POSITION_USAGE = "position <pipeline-id> [-f <file>]";

    private static final List<String> ONLINE_VERBS = List.of(
            "apply", "get", "delete", "ls", "start", "stop", "pause", "resume", "restart", "status", "metrics",
            "snapshot", "logs", "position", "test", "test-result", "discover-schema", "schema", "register",
            "connectors", "cluster", "token", "derived-schema", "aggregate", "explain", "storage", "configuration");

    private final CommandLine commandLine;

    /** The transport seam to a server; a network-free fake is injected in tests. */
    private final ControlPlaneClient controlPlane;

    /** The release download seam used when {@code register} is given a published connector id. */
    private PublishedConnectorArtifacts.Fetcher connectorFetcher;

    /** The one shared lazy target resolver; absent only in legacy unit seams that exercise no contexts. */
    private final ContextResolver contextResolver;

    /** The durable target selected at process launch, or null when resolution may use lower sources. */
    private final String explicitContext;

    /** Shared persistent human-auth service; absent only from legacy network-free unit seams. */
    private final AuthService authService;

    /** Shared interactive context manager; absent only from legacy seams that exercise no contexts. */
    private final ContextManager contextManager;

    /** The named context that established the current transport, if this is not a temporary connect. */
    private ResolvedContext.Named namedContext;

    /** Reads the login password masked; a scripted fake is injected in tests, a JLine one bound in {@link #run}. */
    private Prompter prompter;

    /**
     * Where a prompter comes from when one is needed and none was injected. A supplier rather than a
     * prompter because opening one opens a terminal: a verb that never asks anything must not pay for
     * the ability to ask. The one-shot face sets this; the read loop binds the field directly.
     */
    private Supplier<Prompter> prompterSource;

    /**
     * Whether this process's output goes to a terminal, which is what the in-place view needs and the
     * only thing it refuses for. A seam rather than a direct call so both answers can be exercised: a
     * test process has no terminal, so the refusal would be the only branch ever reached.
     */
    private BooleanSupplier terminal = () -> System.console() != null;

    /**
     * How wide the screen is. Asked again on every frame rather than captured once, so a window
     * resized while the in-place view is running is picked up by the next redraw. Falls back to a
     * conventional width when there is no terminal to ask -- a dumb terminal answers zero.
     */
    private IntSupplier screenWidth = () -> DEFAULT_SCREEN_WIDTH;

    /** The connection state, carried across read-loop iterations (offline until {@code connect}). */
    private final Session session = new Session();

    /** The launch-scoped machine bearer, retained only in this process until logout or exit. */
    private String machineToken;

    /** The session workspace: the current {@code cd} directory, injected into workspace-aware verbs. */
    private Path workdir;

    /** The status of the last dispatched line; see {@link #lastExitCode()}. */
    private int lastExitCode;

    /** The status the whole session will leave behind; see {@link #sessionExitCode()}. */
    private int sessionExitCode = Cli.EXIT_OK;

    /** Whether to drop the connect / sign-in confirmations; see {@link #confirm}. */
    private boolean quiet;

    /**
     * The environment {@code ${...}} references are substituted from — the author's own, since this side
     * loads the files. A scripted stand-in is injected in tests; the real one is the process environment.
     */
    private final UnaryOperator<String> env;

    /** Where the context store, the saved sessions and the local development stack live. */
    Path homeDir = Path.of(System.getProperty("user.home"));

    /** Test seam: the local development stack {@code up} may start; built under {@link #homeDir} when null. */
    LocalStack localStack;

    /**
     * Set by the terminal's interrupt handler to stop an in-flight {@code --watch} / {@code --follow}
     * stream; reset at the start of each stream. Volatile because the interrupt handler runs on another
     * thread than the stream loop that polls it.
     */
    private volatile boolean streamCancelled;

    /** Guarded by this REPL's monitor so cancellation cannot interrupt the next command. */
    private Thread connectionRequestThread;
    private boolean connectionRequestCancelled;

    /** The bound a one-shot status waits for a second reading; shortened by tests that script a publisher that never moves on. */
    private Duration rateWait = RATE_WAIT;

    Repl(CommandLine commandLine) {
        this(commandLine, WorkspaceOption.resolve());
    }

    Repl(CommandLine commandLine, Path workdir) {
        this(commandLine, workdir, new HttpControlPlaneClient());
    }

    Repl(CommandLine commandLine, Path workdir, ControlPlaneClient controlPlane) {
        this(commandLine, workdir, controlPlane, null);
    }

    Repl(CommandLine commandLine, Path workdir, ControlPlaneClient controlPlane, Prompter prompter) {
        this(commandLine, workdir, controlPlane, prompter, System::getenv);
    }

    Repl(CommandLine commandLine, Path workdir, ControlPlaneClient controlPlane, Prompter prompter,
         UnaryOperator<String> env) {
        this(commandLine, workdir, controlPlane, prompter, env, null, null);
    }

    Repl(CommandLine commandLine, Path workdir, ControlPlaneClient controlPlane, Prompter prompter,
         UnaryOperator<String> env, ContextResolver contextResolver, String explicitContext) {
        this(commandLine, workdir, controlPlane, prompter, env, contextResolver, explicitContext, null);
    }

    Repl(CommandLine commandLine, Path workdir, ControlPlaneClient controlPlane, Prompter prompter,
         UnaryOperator<String> env, ContextResolver contextResolver, String explicitContext,
         AuthService authService) {
        this(commandLine, workdir, controlPlane, prompter, env, contextResolver, explicitContext,
                authService, null);
    }

    Repl(CommandLine commandLine, Path workdir, ControlPlaneClient controlPlane, Prompter prompter,
         UnaryOperator<String> env, ContextResolver contextResolver, String explicitContext,
         AuthService authService, ContextManager contextManager) {
        this.commandLine = commandLine;
        this.workdir = workdir;
        this.controlPlane = controlPlane;
        this.prompter = prompter;
        this.env = env;
        this.connectorFetcher = PublishedConnectorArtifacts.Fetcher.http(env);
        this.contextResolver = contextResolver;
        this.explicitContext = explicitContext;
        this.authService = authService;
        this.contextManager = contextManager;
    }

    /** Whether this verb can be routed to the control plane when a context resolves. */
    static boolean isOnlineVerb(String verb) {
        return ONLINE_VERBS.contains(verb) || Cli.LIVE_VIEW_VERBS.contains(verb)
                || Cli.COMPOSITE_VERBS.contains(verb) || verb.equals(Cli.DATA_BROWSER_VERB)
                || verb.equals("auth") || verb.equals("context");
    }

    /** The live-view verb this line opens with, or null when it opens with something else. */
    private static String liveVerbOf(String line) {
        for (String verb : Cli.LIVE_VIEW_VERBS) {
            if (line.equals(verb) || line.startsWith(verb + " ")) {
                return verb;
            }
        }
        return null;
    }

    /** Answers how wide the screen is; overridden so the narrow layout can be exercised. */
    /** How long a one-shot status waits for the observation to advance; overridden so a stalled publisher can be exercised. */
    void rateWait(Duration bound) {
        this.rateWait = bound;
    }

    void screenWidth(IntSupplier width) {
        this.screenWidth = width;
    }

    /** Replaces release downloads without changing registration transport; used by network-free tests. */
    void connectorFetcher(PublishedConnectorArtifacts.Fetcher fetcher) {
        this.connectorFetcher = fetcher;
    }

    /** Where to get a prompter from if one is asked for and none was injected. */
    void prompterSource(Supplier<Prompter> source) {
        this.prompterSource = source;
    }

    /** The prompter to ask with, opened on first use; null when there is no way to ask at all. */
    private Prompter prompter() {
        if (prompter == null && prompterSource != null) {
            prompter = prompterSource.get();
        }
        return prompter;
    }

    /** Answers whether this process has a terminal; overridden so both branches can be exercised. */
    void terminalCheck(BooleanSupplier check) {
        this.terminal = check;
    }

    /** The current session workspace. */
    Path workdir() {
        return workdir;
    }

    /** Registers one connector jar or the direct jar children of a connector directory for the workbench. */
    private synchronized WorkbenchActionGateway.ConnectorRegisterResult registerConnectorFromWorkbench(Path input) {
        if (!session.isConnected() || !session.isAuthenticated()) {
            return new WorkbenchActionGateway.ConnectorRegisterResult.Unavailable();
        }
        Path artifactPath = (input.isAbsolute() ? input : workdir.resolve(input)).normalize();
        if (!Files.exists(artifactPath)) {
            return new WorkbenchActionGateway.ConnectorRegisterResult.Rejected(
                    "Connector path does not exist: " + input);
        }
        List<Path> artifacts;
        if (Files.isDirectory(artifactPath)) {
            try (Stream<Path> entries = Files.list(artifactPath)) {
                artifacts = entries.filter(Files::isRegularFile)
                        .filter(path -> path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".jar"))
                        .sorted()
                        .toList();
            } catch (IOException unavailable) {
                return new WorkbenchActionGateway.ConnectorRegisterResult.Rejected(
                        "Cannot read connector directory: " + unavailable.getMessage());
            }
            if (artifacts.isEmpty()) {
                return new WorkbenchActionGateway.ConnectorRegisterResult.Rejected(
                        "No connector jars found in " + input);
            }
        } else {
            artifacts = List.of(artifactPath);
        }

        int registered = 0;
        int alreadyRegistered = 0;
        List<String> failures = new ArrayList<>();
        for (Path artifactPathEntry : artifacts) {
            byte[] artifact;
            try {
                artifact = Files.readAllBytes(artifactPathEntry);
            } catch (IOException unreadable) {
                failures.add(artifactPathEntry.getFileName() + ": " + unreadable.getMessage());
                continue;
            }
            byte[] upload = artifact;
            ConnectorRegisterOutcome outcome = withFailover(
                    () -> controlPlane.register(session.landingNode(), session.credential(), upload),
                    candidate -> candidate instanceof ConnectorRegisterOutcome.Unreachable);
            switch (outcome) {
                case ConnectorRegisterOutcome.Registered result -> {
                    if (result.connector().newlyRegistered()) {
                        registered++;
                    } else {
                        alreadyRegistered++;
                    }
                }
                case ConnectorRegisterOutcome.Rejected result ->
                        failures.add(artifactPathEntry.getFileName() + ": " + result.message());
                case ConnectorRegisterOutcome.TimedOut ignored ->
                        failures.add(artifactPathEntry.getFileName() + ": request timed out");
                case ConnectorRegisterOutcome.Unreachable ignored -> {
                    return new WorkbenchActionGateway.ConnectorRegisterResult.Unreachable();
                }
            }
        }
        return new WorkbenchActionGateway.ConnectorRegisterResult.Registered(
                registered, alreadyRegistered, failures);
    }

    /** The structured, silent read boundary used by the full-screen workbench. */
    WorkbenchDataSource workbenchDataSource() {
        return this::loadWorkbenchSnapshot;
    }

    /** The typed context and authentication boundary used by the full-screen workbench. */
    WorkbenchActionGateway workbenchActionGateway() {
        return new WorkbenchActionGateway() {
            @Override
            public List<ContextOption> contexts() {
                return workbenchContextOptions();
            }

            @Override
            public ContextResult selectContext(String name) {
                return selectWorkbenchContext(name);
            }

            @Override
            public ContextResult createContext(String name, URI server, boolean verifyTls) {
                return createWorkbenchContext(name, server, verifyTls);
            }

            @Override
            public ContextDeleteResult deleteContext(String name) {
                return deleteWorkbenchContext(name);
            }

            @Override
            public LoginResult login(LoginRequest request, SecretBuffer password) {
                return loginFromWorkbench(request, password);
            }

            @Override
            public FileReadResult readWorkspaceFile(Path relativePath) {
                try {
                    Path file = resolveWorkbenchFile(relativePath);
                    return new FileReadResult.Loaded(relativePath.normalize(), Files.readString(file));
                } catch (IOException | RuntimeException unavailable) {
                    return new FileReadResult.Unavailable();
                }
            }

            @Override
            public FileWriteResult writeWorkspaceFile(Path relativePath, String content) {
                try {
                    Path file = resolveWorkbenchFile(relativePath);
                    Files.writeString(file, content);
                    return new FileWriteResult.Saved();
                } catch (IOException | RuntimeException unavailable) {
                    return new FileWriteResult.Unavailable();
                }
            }

            @Override
            public SourceCatalogResult sourceCatalog() {
                try {
                    TapstateCatalog catalog = TapstateCatalog.load();
                    List<SourceConnector> connectors = catalog.ids().stream()
                            .map(id -> new SourceConnector(id, SourceScaffold.modes(catalog.byId(id)),
                                    catalog.byId(id).config().stream().map(Repl::sourceConfigField).toList()))
                            .toList();
                    return new SourceCatalogResult.Ready(new SourceCatalog(connectors));
                } catch (RuntimeException unavailable) {
                    return new SourceCatalogResult.Unavailable();
                }
            }

            @Override
            public ConnectorRegisterResult registerConnector(Path path) {
                return registerConnectorFromWorkbench(path);
            }

            @Override
            public SourcePreviewResult previewSource(SourceDraft draft) {
                try {
                    return new SourcePreviewResult.Ready(canonicalSource(draft));
                } catch (RuntimeException rejected) {
                    return new SourcePreviewResult.Rejected("Source draft is not valid");
                }
            }

            @Override
            public SourceCreateResult createSource(SourceCreateRequest request) {
                try {
                    Path relativePath = Path.of("source", request.id() + ".tap.yml");
                    Path target = resolveWorkbenchNewFile(relativePath);
                    try {
                        Files.writeString(target, request.canonicalYaml(), java.nio.file.StandardOpenOption.CREATE_NEW);
                    } catch (java.nio.file.FileAlreadyExistsException exists) {
                        return new SourceCreateResult.Exists(relativePath);
                    }
                    return new SourceCreateResult.Created(relativePath, request.canonicalYaml());
                } catch (IllegalArgumentException rejected) {
                    return new SourceCreateResult.Rejected("Source draft is not valid");
                } catch (IOException unavailable) {
                    return new SourceCreateResult.Unavailable();
                }
            }

            @Override
            public PipelinePreviewResult previewPipeline(PipelineDraft draft) {
                try {
                    return new PipelinePreviewResult.Ready(canonicalPipeline(draft));
                } catch (RuntimeException rejected) {
                    return new PipelinePreviewResult.Rejected("Pipeline draft is not valid");
                }
            }

            @Override
            public PipelineCreateResult createPipeline(PipelineCreateRequest request) {
                try {
                    Path relativePath = Path.of("pipeline", request.id() + ".tap.yml");
                    Path target = resolveWorkbenchNewFile(relativePath);
                    try {
                        Files.writeString(target, request.canonicalYaml(), java.nio.file.StandardOpenOption.CREATE_NEW);
                    } catch (java.nio.file.FileAlreadyExistsException exists) {
                        return new PipelineCreateResult.Exists(relativePath);
                    }
                    return new PipelineCreateResult.Created(relativePath, request.canonicalYaml());
                } catch (IllegalArgumentException rejected) {
                    return new PipelineCreateResult.Rejected("Pipeline draft is not valid");
                } catch (IOException unavailable) {
                    return new PipelineCreateResult.Unavailable();
                }
            }

            @Override
            public PipelineApplyResult applyPipelines(PipelineApplyRequest request) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new PipelineApplyResult.Unavailable();
                }
                try {
                    Map<String, LocalDraft> draftsById = new LinkedHashMap<>();
                    for (Path relativePath : request.relativePaths()) {
                        if (relativePath.getNameCount() < 2 || !"pipeline".equals(relativePath.getName(0).toString())) {
                            return new PipelineApplyResult.Rejected(
                                    "cli.pipeline-apply-path", "Only Pipeline workspace files can be applied here");
                        }
                        LocalDraft draft = draft(relativePath.normalize().toString(), resolveWorkbenchFile(relativePath), env);
                        Resource resource = new DslParser().parse(draft.content());
                        if (!(resource instanceof PipelineResource)) {
                            return new PipelineApplyResult.Rejected(
                                    "cli.pipeline-apply-kind", "The selected file is not a valid Pipeline artifact");
                        }
                        if (draftsById.putIfAbsent(resource.id(), draft) != null) {
                            return new PipelineApplyResult.Rejected(
                                    "cli.pipeline-apply-duplicate", "More than one local Pipeline has the same id");
                        }
                    }
                    ListOutcome listed = withFailover(() -> controlPlane.list(
                            session.landingNode(), session.credential(), "pipeline"),
                            outcome -> outcome instanceof ListOutcome.Unreachable);
                    if (listed instanceof ListOutcome.Rejected rejected) {
                        return new PipelineApplyResult.Rejected(rejected.code(), rejected.message());
                    }
                    if (listed instanceof ListOutcome.Unreachable) {
                        return new PipelineApplyResult.Unreachable();
                    }
                    Map<String, RemoteArtifact> remoteById = ((ListOutcome.Listed) listed).artifacts().stream()
                            .collect(java.util.stream.Collectors.toMap(RemoteArtifact::id, artifact -> artifact,
                                    (left, right) -> left, LinkedHashMap::new));
                    List<LocalDraft> guarded = new ArrayList<>(draftsById.size());
                    for (Map.Entry<String, LocalDraft> entry : draftsById.entrySet()) {
                        RemoteArtifact remote = remoteById.get(entry.getKey());
                        if (remote == null) {
                            guarded.add(entry.getValue());
                        } else if (!remote.readable() || remote.canonicalForm() == null) {
                            return new PipelineApplyResult.Rejected(
                                    "cli.pipeline-apply-unreadable", "A remote Pipeline cannot be read for safe update");
                        } else {
                            guarded.add(new LocalDraft(entry.getValue().source(), entry.getValue().content(),
                                    remote.contentHash()));
                        }
                    }
                    ApplyOutcome outcome = withFailover(() -> controlPlane.apply(
                            session.landingNode(), session.credential(), guarded),
                            value -> value instanceof ApplyOutcome.Unreachable);
                    return switch (outcome) {
                        case ApplyOutcome.Applied applied -> new PipelineApplyResult.Applied(applied.items().stream()
                                .filter(item -> "pipeline".equals(item.kind()))
                                .map(item -> new SourceApplyItem(item.id(), item.change())).toList());
                        case ApplyOutcome.Rejected rejected -> new PipelineApplyResult.Rejected(
                                rejected.code(), rejected.message());
                        case ApplyOutcome.Unreachable ignored -> new PipelineApplyResult.Unreachable();
                    };
                } catch (DslException rejected) {
                    return new PipelineApplyResult.Rejected(rejected.code().code(), "A local Pipeline is not valid");
                } catch (IOException | RuntimeException unavailable) {
                    return new PipelineApplyResult.Unavailable();
                }
            }

            @Override
            public PipelineLifecycleResult changePipelineLifecycle(PipelineLifecycleRequest request) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new PipelineLifecycleResult.Unavailable();
                }
                LifecycleOutcome outcome = withFailover(() -> controlPlane.lifecycle(
                        session.landingNode(), session.credential(), request.pipelineId(), request.verb(), null),
                        value -> value instanceof LifecycleOutcome.Unreachable);
                return switch (outcome) {
                    case LifecycleOutcome.Accepted accepted -> new PipelineLifecycleResult.Changed(accepted.targetState());
                    case LifecycleOutcome.Rejected rejected -> new PipelineLifecycleResult.Rejected(
                            rejected.code(), rejected.message());
                    case LifecycleOutcome.Unreachable ignored -> new PipelineLifecycleResult.Unreachable();
                };
            }

            @Override
            public PipelineStatusResult readPipelineStatus(PipelineStatusRequest request) {
                return readWorkbenchPipelineStatus(request.pipelineId());
            }

            @Override
            public PipelineMetricsResult readPipelineMetrics(PipelineMetricsRequest request) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new PipelineMetricsResult.Unavailable();
                }
                MetricsOutcome outcome = withFailover(() -> controlPlane.metrics(
                        session.landingNode(), session.credential(), request.pipelineId()),
                        value -> value instanceof MetricsOutcome.Unreachable);
                return switch (outcome) {
                    case MetricsOutcome.Found found -> new PipelineMetricsResult.Available(
                            found.pipelineId(), found.metrics(), found.targetAckedPosition(),
                            found.positionsNotCollected(), found.facts());
                    case MetricsOutcome.Rejected rejected -> new PipelineMetricsResult.Rejected(
                            request.pipelineId(), rejected.code(), rejected.message());
                    case MetricsOutcome.Unreachable ignored -> new PipelineMetricsResult.Unreachable();
                };
            }

            @Override
            public LogsOutcome readPipelineLogs(String pipelineId, RemoteLogCursor after) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new LogsOutcome.Unreachable();
                }
                return withFailover(() -> controlPlane.logs(
                        session.landingNode(), session.credential(), pipelineId, after),
                        value -> value instanceof LogsOutcome.Unreachable);
            }

            @Override
            public PipelineLogLevelOutcome setPipelineLogLevel(String pipelineId, String level) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new PipelineLogLevelOutcome.Unreachable();
                }
                return withFailover(() -> controlPlane.logLevel(
                        session.landingNode(), session.credential(), pipelineId, level),
                        value -> value instanceof PipelineLogLevelOutcome.Unreachable);
            }

            @Override
            public PipelineLogLevelOutcome readPipelineLogLevel(String pipelineId) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new PipelineLogLevelOutcome.Unreachable();
                }
                return withFailover(() -> controlPlane.logLevel(
                        session.landingNode(), session.credential(), pipelineId),
                        value -> value instanceof PipelineLogLevelOutcome.Unreachable);
            }

            @Override
            public String followPipelineLogs(String pipelineId, RemoteLogCursor after, LogStream sink,
                    java.util.function.BooleanSupplier stop) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return "unavailable";
                }
                return controlPlane.followLogs(session.landingNode(), session.credential(), pipelineId, after, sink, stop);
            }

            @Override
            public SourceApplyResult applySources(SourceApplyRequest request) {
                if (!session.isConnected() || !session.isAuthenticated()) {
                    return new SourceApplyResult.Unavailable();
                }
                try {
                    List<LocalDraft> drafts = new ArrayList<>();
                    Map<String, LocalDraft> draftsById = new LinkedHashMap<>();
                    for (Path relativePath : request.relativePaths()) {
                        Path file = resolveWorkbenchFile(relativePath);
                        if (relativePath.getNameCount() < 2 || !"source".equals(relativePath.getName(0).toString())) {
                            return new SourceApplyResult.Rejected(
                                    "cli.source-apply-path", "Only Source workspace files can be applied here");
                        }
                        LocalDraft draft = draft(relativePath.normalize().toString(), file, env);
                        Resource resource = new DslParser().parse(draft.content());
                        if (!(resource instanceof SourceResource)) {
                            return new SourceApplyResult.Rejected(
                                    "cli.source-apply-kind", "The selected file is not a valid Source artifact");
                        }
                        if (draftsById.putIfAbsent(resource.id(), draft) != null) {
                            return new SourceApplyResult.Rejected(
                                    "cli.source-apply-duplicate", "More than one local Source has the same id");
                        }
                        drafts.add(draft);
                    }
                    ListOutcome listed = withFailover(() -> controlPlane.list(
                            session.landingNode(), session.credential(), "source"),
                            outcome -> outcome instanceof ListOutcome.Unreachable);
                    if (listed instanceof ListOutcome.Rejected rejected) {
                        return new SourceApplyResult.Rejected(rejected.code(), rejected.message());
                    }
                    if (listed instanceof ListOutcome.Unreachable) {
                        return new SourceApplyResult.Unreachable();
                    }
                    Map<String, RemoteArtifact> remoteById = ((ListOutcome.Listed) listed).artifacts().stream()
                            .collect(java.util.stream.Collectors.toMap(RemoteArtifact::id, artifact -> artifact,
                                    (left, right) -> left, LinkedHashMap::new));
                    List<LocalDraft> guarded = new ArrayList<>(drafts.size());
                    for (Map.Entry<String, LocalDraft> entry : draftsById.entrySet()) {
                        RemoteArtifact remote = remoteById.get(entry.getKey());
                        if (remote == null) {
                            guarded.add(entry.getValue());
                        } else if (!remote.readable() || remote.canonicalForm() == null) {
                            return new SourceApplyResult.Rejected(
                                    "cli.source-apply-unreadable", "A remote Source cannot be read for safe update");
                        } else {
                            guarded.add(new LocalDraft(entry.getValue().source(), entry.getValue().content(),
                                    remote.contentHash()));
                        }
                    }
                    ApplyOutcome outcome = withFailover(() -> controlPlane.apply(
                            session.landingNode(), session.credential(), guarded),
                            value -> value instanceof ApplyOutcome.Unreachable);
                    return switch (outcome) {
                        case ApplyOutcome.Applied applied -> new SourceApplyResult.Applied(applied.items().stream()
                                .filter(item -> "source".equals(item.kind()))
                                .map(item -> new SourceApplyItem(item.id(), item.change())).toList());
                        case ApplyOutcome.Rejected rejected -> new SourceApplyResult.Rejected(
                                rejected.code(), rejected.message());
                        case ApplyOutcome.Unreachable ignored -> new SourceApplyResult.Unreachable();
                    };
                } catch (DslException rejected) {
                    return new SourceApplyResult.Rejected(rejected.code().code(), "A local Source is not valid");
                } catch (IOException | RuntimeException unavailable) {
                    return new SourceApplyResult.Unavailable();
                }
            }
        };
    }

    private String canonicalSource(WorkbenchActionGateway.SourceDraft draft) {
        TapstateCatalog catalog = TapstateCatalog.load();
        var mode = SourceScaffold.resolveMode(catalog, draft.connector(), draft.mode());
        SourceResource source = SourceScaffold.build(catalog, draft.connector(), draft.mode(),
                SourceScaffold.tableRefs(draft.tables(), mode), draft.id(), draft.config());
        return new CanonicalWriter().write(source);
    }

    private WorkbenchActionGateway.PipelineStatusResult readWorkbenchPipelineStatus(String pipelineId) {
        if (!session.isConnected() || !session.isAuthenticated()) {
            return new WorkbenchActionGateway.PipelineStatusResult.Unavailable();
        }
        StatusOutcome outcome = withFailover(() -> controlPlane.status(
                session.landingNode(), session.credential(), pipelineId),
                value -> value instanceof StatusOutcome.Unreachable);
        var stop = outcome.stopDetails();
        String displayState = stop.clearingDisplay();
        if (displayState != null) {
            return new WorkbenchActionGateway.PipelineStatusResult.Available(pipelineId, displayState,
                    Optional.ofNullable(stop.failureCode()), Optional.ofNullable(stop.failureMessage()));
        }
        return switch (outcome) {
            case StatusOutcome.Found found -> new WorkbenchActionGateway.PipelineStatusResult.Available(
                    found.pipelineId(), found.state(),
                    Optional.ofNullable(found.failureCode()), Optional.ofNullable(found.failureMessage()));
            case StatusOutcome.Rejected rejected -> new WorkbenchActionGateway.PipelineStatusResult.Rejected(
                    pipelineId, rejected.code(), rejected.message());
            case StatusOutcome.Unreachable ignored -> new WorkbenchActionGateway.PipelineStatusResult.Unreachable();
            case StatusOutcome.NoObservation ignored -> new WorkbenchActionGateway.PipelineStatusResult.Unavailable();
        };
    }

    private String canonicalPipeline(WorkbenchActionGateway.PipelineDraft draft) {
        PipelineResource pipeline = new PipelineResource(draft.id(), null, List.of(SourceRef.bare(draft.sourceId())), null,
                new ViewBlock.Inline("view", FromRef.regex(".*"), null, null), null, null, null);
        return new CanonicalWriter().write(pipeline);
    }

    private static WorkbenchActionGateway.SourceConfigField sourceConfigField(ConfigField field) {
        String label = field.label().getOrDefault("en_US", field.name());
        Optional<WorkbenchActionGateway.SourceConfigVisibility> visibleWhen = field.visibleWhen() == null
                ? Optional.empty()
                : Optional.of(new WorkbenchActionGateway.SourceConfigVisibility(
                        field.visibleWhen().controllingField(), field.visibleWhen().equalsAnyOf()));
        return new WorkbenchActionGateway.SourceConfigField(
                field.name(), field.type(), label, field.defaultValue(), field.secret(),
                field.options().stream().map(option -> new WorkbenchActionGateway.SourceConfigOption(
                        option.value(), option.label().getOrDefault("en_US", option.value()))).toList(), visibleWhen);
    }

    private Path resolveWorkbenchFile(Path relativePath) throws IOException {
        Objects.requireNonNull(relativePath, "relativePath");
        Path normalized = relativePath.normalize();
        if (normalized.isAbsolute() || normalized.startsWith("..")) {
            throw new IOException("Workspace file path is outside the workspace");
        }
        Path root = workdir.toRealPath();
        Path file = root.resolve(normalized).toRealPath();
        if (!file.startsWith(root) || !Files.isRegularFile(file)) {
            throw new IOException("Workspace file path is outside the workspace");
        }
        return file;
    }

    private Path resolveWorkbenchNewFile(Path relativePath) throws IOException {
        Objects.requireNonNull(relativePath, "relativePath");
        Path normalized = relativePath.normalize();
        if (normalized.isAbsolute() || normalized.startsWith("..") || normalized.getNameCount() != 2) {
            throw new IOException("Workspace file path is outside the workspace");
        }
        Path root = workdir.toRealPath();
        Path parent = root.resolve(normalized.getParent());
        Files.createDirectories(parent);
        Path realParent = parent.toRealPath();
        if (!realParent.startsWith(root)) {
            throw new IOException("Workspace file path is outside the workspace");
        }
        return realParent.resolve(normalized.getFileName());
    }

    private synchronized List<WorkbenchActionGateway.ContextOption> workbenchContextOptions() {
        if (contextManager == null) {
            return List.of();
        }
        try {
            return contextManager.suggestions().stream()
                    .map(choice -> new WorkbenchActionGateway.ContextOption(
                            choice.name(), choice.suggested()))
                    .toList();
        } catch (RuntimeException unavailable) {
            return List.of();
        }
    }

    private synchronized WorkbenchActionGateway.ContextResult selectWorkbenchContext(String name) {
        if (contextManager == null) {
            return new WorkbenchActionGateway.ContextResult.Unavailable();
        }
        try {
            ContextManager.ContextChoice choice = contextManager.suggestions().stream()
                    .filter(candidate -> candidate.name().equals(name))
                    .findFirst()
                    .orElse(null);
            if (choice == null) {
                return new WorkbenchActionGateway.ContextResult.Unavailable();
            }
            ResolvedContext.Named selected = new ResolvedContext.Named(
                    choice.name(), choice.definition(), ResolvedContext.Source.EXPLICIT);
            contextManager.choose(name);
            session.disconnect();
            namedContext = selected;
            WorkbenchRemoteState failure = prepareWorkbenchContext(
                    selected, new RefreshRequest.CancellationToken());
            if (failure instanceof WorkbenchRemoteState.Offline) {
                return new WorkbenchActionGateway.ContextResult.Offline(name);
            }
            if (failure != null) {
                return new WorkbenchActionGateway.ContextResult.Unavailable();
            }
            return new WorkbenchActionGateway.ContextResult.Ready(name, session.isAuthenticated());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new WorkbenchActionGateway.ContextResult.Unavailable();
        } catch (RuntimeException unavailable) {
            return new WorkbenchActionGateway.ContextResult.Unavailable();
        }
    }

    private synchronized WorkbenchActionGateway.ContextResult createWorkbenchContext(
            String name, URI server, boolean verifyTls) {
        if (contextManager == null) {
            return new WorkbenchActionGateway.ContextResult.Unavailable();
        }
        try {
            ContextDefinition definition = contextManager.create(name, List.of(server), verifyTls);
            contextManager.bind(workdir, name);
            contextManager.choose(name);
            session.disconnect();
            namedContext = new ResolvedContext.Named(
                    name, definition, ResolvedContext.Source.EXPLICIT);
            return new WorkbenchActionGateway.ContextResult.Ready(name, false);
        } catch (RuntimeException unavailable) {
            return new WorkbenchActionGateway.ContextResult.Unavailable();
        }
    }

    private synchronized WorkbenchActionGateway.ContextDeleteResult deleteWorkbenchContext(String name) {
        if (contextManager == null) {
            return new WorkbenchActionGateway.ContextDeleteResult.Unavailable();
        }
        try {
            contextManager.delete(name);
            if (namedContext != null && namedContext.name().equals(name)) {
                session.disconnect();
                namedContext = null;
            }
            return new WorkbenchActionGateway.ContextDeleteResult.Deleted(name);
        } catch (RuntimeException unavailable) {
            return new WorkbenchActionGateway.ContextDeleteResult.Unavailable();
        }
    }

    private synchronized WorkbenchActionGateway.LoginResult loginFromWorkbench(
            WorkbenchActionGateway.LoginRequest request, SecretBuffer password) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(password, "password");
        if (machineToken != null) {
            password.close();
            return new WorkbenchActionGateway.LoginResult.Unavailable();
        }
        try {
            if (request.server().isPresent()) {
                URI server = request.server().orElseThrow();
                if (!controlPlane.isHealthy(server)) {
                    return new WorkbenchActionGateway.LoginResult.Unreachable();
                }
                namedContext = null;
                session.disconnect();
                session.connect(List.of(server), server, controlPlane.serverVersion(server));
            }
            if (!session.isConnected() && (namedContext == null || authService == null)) {
                return new WorkbenchActionGateway.LoginResult.Unavailable();
            }
            if (namedContext == null || authService == null) {
                IssuerBinding.Verified verified = new IssuerBinding(controlPlane).verify(session.seeds(), null);
                return password.consume(secret -> switch (verified.withCredential(
                        secret, (node, credential) -> controlPlane.login(
                                node, request.username(), credential))) {
                    case LoginOutcome.Success success -> {
                        session.reland(verified.seed());
                        session.authenticate(
                                success.token(), request.username(), null, session.seeds(), verified.issuer());
                        yield new WorkbenchActionGateway.LoginResult.SignedIn(request.username());
                    }
                    case LoginOutcome.Rejected rejected ->
                            new WorkbenchActionGateway.LoginResult.Rejected(rejected.code());
                    case LoginOutcome.Unreachable ignored ->
                            new WorkbenchActionGateway.LoginResult.Unreachable();
                });
            }
            return password.consume(secret -> switch (authService.login(
                    namedContext, request.username(), secret, true)) {
                case AuthService.LoginResult.Success success -> {
                    AuthService.ActiveSession active = success.session();
                    session.connect(namedContext.definition().seeds(), active.seed(), null);
                    session.authenticate(
                            active.accessToken(),
                            active.record().principal(),
                            null,
                            namedContext.definition().seeds(), active.record().issuer());
                    yield new WorkbenchActionGateway.LoginResult.SignedIn(
                            active.record().principal());
                }
                case AuthService.LoginResult.Rejected rejected ->
                        new WorkbenchActionGateway.LoginResult.Rejected(rejected.code());
                case AuthService.LoginResult.Unreachable ignored ->
                        new WorkbenchActionGateway.LoginResult.Unreachable();
            });
        } catch (RuntimeException unavailable) {
            return new WorkbenchActionGateway.LoginResult.Unavailable();
        } finally {
            password.close();
        }
    }

    private WorkbenchSnapshot loadWorkbenchSnapshot(
            long contextGeneration,
            long requestSequence,
            RefreshRequest.CancellationToken cancellationToken) throws InterruptedException {
        cancellationToken.throwIfCancelled();
        Path workspaceRoot = workdir;
        List<WorkspaceScan.Artifact> localArtifacts = WorkspaceScan.of(workspaceRoot);
        cancellationToken.throwIfCancelled();

        WorkbenchContextSelection selection = resolveWorkbenchContext(workspaceRoot);
        WorkbenchRemoteListing remote = loadWorkbenchRemote(selection, cancellationToken);
        cancellationToken.throwIfCancelled();

        return WorkbenchProjection.project(
                contextGeneration,
                requestSequence,
                workbenchSession(workspaceRoot, selection.context()),
                localArtifacts,
                remote.state(),
                remote.artifacts());
    }

    private WorkbenchContextSelection resolveWorkbenchContext(Path workspaceRoot) {
        if (namedContext != null) {
            return new WorkbenchContextSelection(Optional.of(namedContext), null);
        }
        if (session.isConnected() || contextResolver == null) {
            return new WorkbenchContextSelection(Optional.empty(), null);
        }
        try {
            Optional<ResolvedContext> resolved = contextResolver.resolve(null, explicitContext, workspaceRoot);
            Optional<ResolvedContext.Named> named = resolved
                    .filter(ResolvedContext.Named.class::isInstance)
                    .map(ResolvedContext.Named.class::cast);
            return new WorkbenchContextSelection(named, null);
        } catch (io.tapstate.core.common.TapstateException failure) {
            return new WorkbenchContextSelection(
                    Optional.empty(),
                    new WorkbenchRemoteState.Diagnostic(failure.code(), Map.of()));
        }
    }

    private WorkbenchRemoteListing loadWorkbenchRemote(
            WorkbenchContextSelection selection,
            RefreshRequest.CancellationToken cancellationToken) throws InterruptedException {
        if (selection.diagnostic() != null) {
            return new WorkbenchRemoteListing(selection.diagnostic(), List.of());
        }
        if (!session.isConnected() && selection.context().isPresent()) {
            WorkbenchRemoteState preparationFailure = prepareWorkbenchContext(
                    selection.context().orElseThrow(), cancellationToken);
            if (preparationFailure != null) {
                return new WorkbenchRemoteListing(preparationFailure, List.of());
            }
        }
        if (!session.isConnected()) {
            WorkbenchRemoteState state = selection.context().isPresent()
                    ? new WorkbenchRemoteState.Offline()
                    : new WorkbenchRemoteState.NotConfigured();
            return new WorkbenchRemoteListing(state, List.of());
        }
        if (!session.isAuthenticated()) {
            return new WorkbenchRemoteListing(new WorkbenchRemoteState.SignedOut(), List.of());
        }

        cancellationToken.throwIfCancelled();
        URI failedLanding = session.landingNode();
        ListOutcome outcome = controlPlane.list(failedLanding, session.credential(), null);
        if (outcome instanceof ListOutcome.Unreachable) {
            cancellationToken.throwIfCancelled();
            if (silentWorkbenchFailover(failedLanding, cancellationToken)) {
                cancellationToken.throwIfCancelled();
                outcome = controlPlane.list(session.landingNode(), session.credential(), null);
            }
        }
        cancellationToken.throwIfCancelled();
        return switch (outcome) {
            case ListOutcome.Listed listed -> new WorkbenchRemoteListing(
                    new WorkbenchRemoteState.Available(listed.artifacts().size()), listed.artifacts());
            case ListOutcome.Rejected ignored -> new WorkbenchRemoteListing(
                    new WorkbenchRemoteState.Rejected(
                            WORKBENCH_REMOTE_REJECTED_CODE,
                            WORKBENCH_REMOTE_REJECTED_MESSAGE),
                    List.of());
            case ListOutcome.Unreachable ignored -> new WorkbenchRemoteListing(
                    new WorkbenchRemoteState.Offline(), List.of());
        };
    }

    private WorkbenchRemoteState prepareWorkbenchContext(
            ResolvedContext.Named context,
            RefreshRequest.CancellationToken cancellationToken) throws InterruptedException {
        cancellationToken.throwIfCancelled();
        try {
            if (machineToken != null) {
                IssuerBinding.Verified verified = new IssuerBinding(controlPlane).verify(context.definition(), null);
                mutateWorkbenchSession(cancellationToken, () -> {
                    session.connect(context.definition().seeds(), verified.seed(), null);
                    session.authenticateMachine(machineToken, context.definition().seeds(), verified.issuer());
                    namedContext = context;
                });
                return null;
            }

            if (authService != null) {
                Optional<AuthService.ActiveSession> resumed = authService.resume(context);
                cancellationToken.throwIfCancelled();
                if (resumed.isPresent()) {
                    AuthService.ActiveSession active = resumed.orElseThrow();
                    mutateWorkbenchSession(cancellationToken, () -> {
                        session.connect(context.definition().seeds(), active.seed(), null);
                        session.authenticate(
                                active.accessToken(),
                                active.record().principal(),
                                null,
                                context.definition().seeds(), active.record().issuer());
                        namedContext = context;
                    });
                    return null;
                }
            }

            IssuerBinding.Verified verified = new IssuerBinding(controlPlane).verify(context.definition(), null);
            mutateWorkbenchSession(cancellationToken, () -> {
                session.connect(context.definition().seeds(), verified.seed(), null);
                namedContext = context;
            });
            return null;
        } catch (io.tapstate.core.common.TapstateException failure) {
            cancellationToken.throwIfCancelled();
            if (isSessionUnreachable(failure)) {
                return new WorkbenchRemoteState.Offline();
            }
            return new WorkbenchRemoteState.Diagnostic(failure.code(), Map.of());
        }
    }

    private static boolean isSessionUnreachable(io.tapstate.core.common.TapstateException failure) {
        return failure.code() == CliError.ISSUER_DISCOVERY_FAILED
                || failure.code() == CliError.AUTH_SESSION_UNREACHABLE;
    }

    private boolean silentWorkbenchFailover(
            URI failedLanding,
            RefreshRequest.CancellationToken cancellationToken) throws InterruptedException {
        if (!session.isConnected()) {
            return false;
        }
        for (URI member : session.members()) {
            cancellationToken.throwIfCancelled();
            if (failedLanding.equals(member)) {
                continue;
            }
            if (eligibleFailoverEndpoint(member, false)) {
                mutateWorkbenchSession(cancellationToken, () -> session.reland(member));
                return true;
            }
        }
        mutateWorkbenchSession(cancellationToken, session::disconnect);
        return false;
    }

    private static void mutateWorkbenchSession(
            RefreshRequest.CancellationToken cancellationToken,
            Runnable mutation) throws InterruptedException {
        if (!cancellationToken.mutateIfActive(mutation)) {
            cancellationToken.throwIfCancelled();
        }
    }

    private WorkbenchSessionSnapshot workbenchSession(
            Path workspaceRoot,
            Optional<ResolvedContext.Named> selected) {
        WorkbenchConnection connection = session.isConnected()
                ? WorkbenchConnection.CONNECTED
                : selected.isPresent() ? WorkbenchConnection.OFFLINE : WorkbenchConnection.NO_CONTEXT;
        WorkbenchAuthentication authentication;
        if (!session.isConnected()) {
            authentication = WorkbenchAuthentication.NOT_APPLICABLE;
        } else if (session.hasMachineCredential()) {
            authentication = WorkbenchAuthentication.MACHINE;
        } else if (session.isAuthenticated()) {
            authentication = WorkbenchAuthentication.SIGNED_IN;
        } else {
            authentication = WorkbenchAuthentication.SIGNED_OUT;
        }
        return new WorkbenchSessionSnapshot(
                workspaceRoot,
                selected.map(ResolvedContext.Named::name),
                selected.map(ResolvedContext.Named::source),
                connection,
                authentication,
                Optional.ofNullable(session.principal()),
                safeLandingNode(session.landingNode()),
                session.versions());
    }

    private static Optional<URI> safeLandingNode(URI endpoint) {
        if (endpoint == null || endpoint.getHost() == null) {
            return Optional.empty();
        }
        String scheme = endpoint.getScheme();
        if (!("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))) {
            return Optional.empty();
        }
        try {
            return Optional.of(new URI(
                    scheme.toLowerCase(Locale.ROOT),
                    null,
                    endpoint.getHost().toLowerCase(Locale.ROOT),
                    endpoint.getPort(),
                    null,
                    null,
                    null));
        } catch (URISyntaxException invalid) {
            return Optional.empty();
        }
    }

    private record WorkbenchContextSelection(
            Optional<ResolvedContext.Named> context,
            WorkbenchRemoteState.Diagnostic diagnostic) {
    }

    private record WorkbenchRemoteListing(
            WorkbenchRemoteState state,
            List<RemoteArtifact> artifacts) {
        private WorkbenchRemoteListing {
            artifacts = List.copyOf(artifacts);
        }
    }

    /** The current connection state. */
    Session session() {
        return session;
    }

    /** Installs a process-only machine token; issuer discovery runs before the bearer is attached or sent. */
    void installMachineToken(String token) {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("machine token must not be blank");
        }
        machineToken = token;
    }

    /**
     * The status the last dispatched line produced, in the same scheme one-shot mode exits with. A line
     * that failed does not end a session, so the read loop reads on past it; what the session leaves
     * behind is {@link #sessionExitCode()}, which this one is folded into as each line is dispatched.
     */
    int lastExitCode() {
        return lastExitCode;
    }

    /**
     * The status the session as a whole earned: the first line that was refused, or success if none was.
     * A session outlives the line that failed in it, so the last line's status cannot speak for it -- a
     * script ends with {@code exit}, which succeeds, and reading the status off the end would call every
     * such run successful. The first refusal is kept rather than the last because the lines after it
     * mostly fail because of it, and the first one is the one that explains the run.
     */
    int sessionExitCode() {
        return sessionExitCode;
    }

    /** Stops a stream or connection request; wired to Ctrl-C in the interactive loop. */
    synchronized void cancelStream() {
        streamCancelled = true;
        if (connectionRequestThread != null) {
            connectionRequestCancelled = true;
            connectionRequestThread.interrupt();
        }
    }

    private boolean isStreamCancelled() {
        return streamCancelled;
    }

    /**
     * The prompt: {@code tapstate(offline:<workspace>)> } while offline, {@code tapstate(<host:port>)> }
     * naming the landing node once connected, and {@code tapstate(<principal>@<host:port>)> } once
     * authenticated (the cluster name is not shown while membership is undiscovered in L1).
     */
    String prompt() {
        if (session.isAuthenticated()) {
            return "tapstate(" + session.principal() + "@" + hostPort(session.landingNode()) + ")> ";
        }
        if (session.isConnected()) {
            return "tapstate(" + hostPort(session.landingNode()) + ")> ";
        }
        Path name = workdir.getFileName();
        String label = name != null ? name.toString() : workdir.toString();
        return "tapstate(offline:" + label + ")> ";
    }

    /**
     * Establishes the session a one-line launch asked for: reach the server, then sign in if a user was
     * named. Returns the status of the first step that failed, or success. Nothing is persisted — the
     * credential lives in this session's memory and goes when the process does — so every invocation
     * that wants a connected session establishes its own.
     *
     * <p>Signing in is optional: being connected is a usable state on its own (the prompt reflects it
     * and {@code login} can follow), so a launch that names no user simply lands connected. The password
     * arrives as a supplier so that one that has to be asked for is only asked for once the connection
     * has been made — there is no point prompting for a password to a server that is not there.
     */
    int signIn(String seeds, String username, Supplier<String> password, boolean quiet) {
        this.quiet = quiet;
        try {
            int connected = connect(List.of("connect", seeds));
            if (connected != Cli.EXIT_OK || username == null || username.isBlank()) {
                return connected;
            }
            return login(username, password);
        } finally {
            this.quiet = false;
        }
    }

    /** Establishes a quiet launch connection without invoking the human-password flow. */
    int connectForLaunch(String seeds, boolean quiet) {
        this.quiet = quiet;
        try {
            return connect(List.of("connect", seeds));
        } finally {
            this.quiet = false;
        }
    }

    /**
     * Where a confirmation of having connected or signed in goes. In a session it is the answer to what
     * was just typed, so it goes to stdout with everything else. Running one command from a script it is
     * not: the command's own output is, and two lines about the connection ahead of it would land in
     * whatever is reading the result. Quiet drops them; the failures are unaffected, since those go to
     * stderr and are the reason the run stopped.
     */
    private void confirm(String line) {
        if (quiet) {
            return;
        }
        PrintWriter out = commandLine.getOut();
        out.println(line);
        out.flush();
    }

    /**
     * Handles one input line. Returns {@code false} when the loop should stop (exit / quit); the status
     * the line produced is left in {@link #lastExitCode()}, which is what a one-shot invocation exits
     * with, and folded into {@link #sessionExitCode()}, which is what a whole session exits with. A
     * failed line does not end a session either way.
     */
    boolean dispatch(String line) {
        return keepSessionStatus(dispatchLine(line == null ? "" : line.trim()));
    }

    /**
     * Runs one already-split command, as a one-shot launch hands it over. Re-joining the words into a
     * line only to split them again would put the quoting rules between the shell and the verb twice,
     * and the shell has already done that job.
     */
    boolean dispatch(List<String> words) {
        return keepSessionStatus(dispatchWords(words));
    }

    /** Dispatches a scripted command without letting lazy target setup contaminate its stdout. */
    boolean dispatch(List<String> words, boolean quiet) {
        boolean previous = this.quiet;
        this.quiet = quiet;
        try {
            return keepSessionStatus(dispatchWords(words));
        } finally {
            this.quiet = previous;
        }
    }

    /**
     * Folds the status the dispatched line just produced into the session's own, and passes the line's
     * own answer about whether to keep reading through untouched. Every dispatched line returns through
     * here, so no caller has to remember to collect a failure it did not stop for.
     */
    private boolean keepSessionStatus(boolean keepReading) {
        if (sessionExitCode == Cli.EXIT_OK) {
            sessionExitCode = lastExitCode;
        }
        return keepReading;
    }

    private boolean dispatchLine(String trimmed) {
        if (trimmed.isEmpty()) {
            lastExitCode = Cli.EXIT_OK;
            return true;
        }
        if (trimmed.equals("exit") || trimmed.equals("quit")) {
            lastExitCode = Cli.EXIT_OK;
            return false;
        }
        if (trimmed.equals("help")) {
            commandLine.usage(commandLine.getOut());
            commandLine.getOut().flush();
            lastExitCode = Cli.EXIT_OK;
            return true;
        }
        if (trimmed.equals("pwd")) {
            commandLine.getOut().println(workdir.toString());
            commandLine.getOut().flush();
            lastExitCode = Cli.EXIT_OK;
            return true;
        }
        if (trimmed.equals(":ctx")) {
            lastExitCode = context();
            return true;
        }
        // The read shell is matched on the whole line rather than on its first word, because what it names
        // is a place in the data — `views.orders.find({...})` — and a filter written across several words
        // does not survive being split into them.
        DataBrowserCall call = DataBrowserCall.parse(trimmed);
        if (call != null) {
            lastExitCode = dataBrowser(call, trimmed.startsWith("show ") ? "show" : "find");
            return true;
        }
        // A live view is matched on the whole line for the same reason the read shell is: its filter is
        // written the way a read's is, and splitting it into words takes it apart.
        String live = liveVerbOf(trimmed);
        if (live != null) {
            lastExitCode = dataBrowser(
                    DataBrowserCall.parseLive(live, trimmed.substring(live.length())), live);
            return true;
        }
        return dispatchWords(tokenize(trimmed));
    }

    /** The shared tail of both entry points: everything decided by the words rather than the raw line. */
    private boolean dispatchWords(List<String> words) {
        if (words.isEmpty()) {
            lastExitCode = Cli.EXIT_OK;
            return true;
        }
        // the line-shaped builtins are matched here too, so a one-shot `exit` behaves the same way
        if (words.size() == 1 && (words.get(0).equals("exit") || words.get(0).equals("quit"))) {
            lastExitCode = Cli.EXIT_OK;
            return false;
        }
        if (words.size() == 1 && words.get(0).equals("pwd")) {
            commandLine.getOut().println(workdir.toString());
            commandLine.getOut().flush();
            lastExitCode = Cli.EXIT_OK;
            return true;
        }
        if (words.get(0).equals("cd")) {
            lastExitCode = changeDir(words);
            return true;
        }
        if (words.get(0).equals("version")) {
            lastExitCode = version();
            return true;
        }
        if (words.get(0).equals("connect")) {
            namedContext = null;
            lastExitCode = connect(words);
            return true;
        }
        if (words.get(0).equals("disconnect")) {
            lastExitCode = disconnect();
            return true;
        }
        if (words.get(0).equals(LOGIN_VERB)) {
            lastExitCode = login(words);
            return true;
        }
        if (words.get(0).equals("logout")) {
            lastExitCode = logout();
            return true;
        }
        if (words.get(0).equals("context")
                && words.stream().anyMatch(word -> word.equals("-h") || word.equals("--help")
                        || word.equals("-V") || word.equals("--version"))) {
            lastExitCode = commandLine.execute(words.toArray(new String[0]));
            return true;
        }
        if (words.get(0).equals("context")) {
            lastExitCode = context();
            return true;
        }
        if (words.get(0).equals("auth")
                && words.stream().anyMatch(word -> word.equals("-h") || word.equals("--help")
                        || word.equals("-V") || word.equals("--version"))) {
            lastExitCode = commandLine.execute(words.toArray(new String[0]));
            return true;
        }
        if (words.get(0).equals("auth")) {
            if (machineToken != null && isMachineTokenLocalAuth(words)) {
                lastExitCode = auth(words);
                return true;
            }
            if (!session.isConnected()) {
                int resolved = isLocalOnlyLogout(words)
                        ? resolveNamedContextWithoutConnect(words)
                        : resolveTarget(words);
                if (resolved != Cli.EXIT_OK) {
                    lastExitCode = resolved;
                    return true;
                }
            }
            lastExitCode = auth(words);
            return true;
        }
        // `data-browser <call>` is the same shell reached as a verb, which is how a one-shot invocation
        // gets at it: the words arrive already split by the caller's own shell, so they are rejoined and
        // read as the one line they were typed as.
        if (words.get(0).equals(Cli.DATA_BROWSER_VERB)) {
            lastExitCode = dataBrowserVerb(words);
            return true;
        }
        // A live view reached as a one-shot: the words arrive already split by the caller's own shell,
        // so they are rejoined into the line they were typed as, exactly as the read shell does it.
        if (Cli.LIVE_VIEW_VERBS.contains(words.get(0))) {
            String verb = words.get(0);
            lastExitCode = dataBrowser(
                    DataBrowserCall.parseLive(verb, String.join(" ", words.subList(1, words.size()))), verb);
            return true;
        }
        // The composite verb establishes its own target: it takes --server as an override for the run,
        // which the shared resolution below cannot see, and the help is the one thing it answers offline.
        if (words.get(0).equals("up")) {
            boolean help = words.stream().anyMatch(word -> word.equals("-h") || word.equals("--help")
                    || word.equals("-V") || word.equals("--version"));
            lastExitCode = help ? commandLine.execute(words.toArray(new String[0])) : up(words);
            return true;
        }
        // `explain` is deliberately dual-use. With a server target it is pipeline.explain; without one
        // it remains the offline grammar field manual that predates that operation. A bare invocation or
        // help is unambiguously the field manual even inside a connected session.
        if (explainRunsOffline(words)) {
            lastExitCode = commandLine.execute(withWorkspace(words));
            return true;
        }
        if (ONLINE_VERBS.contains(words.get(0))) {
            lastExitCode = dispatchOnline(words);
            return true;
        }
        // the offline path already had a status -- picocli returns one -- and it was being discarded
        lastExitCode = commandLine.execute(withWorkspace(words));
        return true;
    }

    private int dispatchOnline(List<String> words) {
        boolean previous = quiet;
        quiet = quiet || machineProjectionOutput(words);
        try {
            if (!session.isConnected() && contextResolver != null) {
                int resolved = resolveTarget(words);
                if (resolved != Cli.EXIT_OK) {
                    return resolved;
                }
            }
            return session.isConnected() ? onlineVerb(words) : commandLine.execute(withWorkspace(words));
        } finally {
            quiet = previous;
        }
    }

    /** Machine output starts before target resolution or credential refresh can print a confirmation. */
    private static boolean machineProjectionOutput(List<String> words) {
        switch (words.getFirst()) {
            case "cluster", "status", "explain" -> {
                OutputFormat format = OutputFormat.TEXT;
                for (int i = 1; i + 1 < words.size(); i++) {
                    if (words.get(i).equals("-o") || words.get(i).equals("--output")) {
                        format = outputFormat(words.get(++i));
                    }
                }
                return format == OutputFormat.JSON || format == OutputFormat.YAML;
            }
            default -> { return false; }
        }
    }

    private boolean explainRunsOffline(List<String> words) {
        if (!words.get(0).equals("explain")) {
            return false;
        }
        if (words.size() == 1 || words.stream().anyMatch(
                word -> word.equals("-h") || word.equals("--help")
                        || word.equals("-V") || word.equals("--version"))) {
            return true;
        }
        if (session.isConnected()) {
            return false;
        }
        // A workspace binding must not silently change the long-standing offline field manual into a
        // network call. In one-shot mode the caller chooses the remote meaning explicitly with -c or
        // --context; an interactive session chooses it by already being connected.
        return explicitContext == null;
    }

    private static boolean isMachineTokenLocalAuth(List<String> words) {
        return words.size() >= 2 && (words.get(1).equals("status") || words.get(1).equals("logout"));
    }

    private static boolean isLocalOnlyLogout(List<String> words) {
        return words.equals(List.of("auth", "logout", "--local-only"));
    }

    /** Resolves durable local state for local-only logout without probing or discovering a server. */
    private int resolveNamedContextWithoutConnect(List<String> words) {
        try {
            Optional<ResolvedContext> resolution = contextResolver.resolve(
                    null, explicitContext, workspaceFor(words));
            if (resolution.orElse(null) instanceof ResolvedContext.Named named) {
                namedContext = named;
                return Cli.EXIT_OK;
            }
            printDiagnostic(commandLine.getErr(), CliError.CONTEXT_REQUIRED,
                    Map.of("verb", "auth"));
            return Cli.EXIT_VERB_UNAVAILABLE;
        } catch (io.tapstate.core.common.TapstateException error) {
            printDiagnostic(commandLine.getErr(), error.code(), error.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    /** Resolves and reaches a target only after dispatch has established that the verb is online. */
    private int resolveTarget(List<String> words) {
        return resolveTarget(words.get(0), null, workspaceFor(words));
    }

    /**
     * The same, with the pieces named: the verb the diagnostic names, an explicit seed list to reach
     * instead of any saved target (a temporary target, resolved the way {@code --connect} is and never
     * written anywhere), and the workspace whose binding is consulted when there is none.
     */
    private int resolveTarget(String verb, String connect, Path workspace) {
        try {
            Optional<ResolvedContext> resolution = contextResolver.resolve(connect, explicitContext, workspace);
            if (resolution.isEmpty()) {
                printDiagnostic(commandLine.getErr(), CliError.CONTEXT_REQUIRED, Map.of("verb", verb));
                return Cli.EXIT_VERB_UNAVAILABLE;
            }
            ResolvedContext target = resolution.orElseThrow();
            String seeds = switch (target) {
                case ResolvedContext.Temporary temporary -> temporary.seedExpression();
                case ResolvedContext.Named named -> named.definition().seeds().stream()
                        .map(URI::toString)
                        .collect(Collectors.joining(","));
            };
            int connected = connect(List.of("connect", seeds));
            if (connected == Cli.EXIT_OK) {
                namedContext = target instanceof ResolvedContext.Named named ? named : null;
            }
            return connected;
        } catch (io.tapstate.core.common.TapstateException error) {
            printDiagnostic(commandLine.getErr(), error.code(), error.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    /** The exact workspace root named on this line, otherwise the session's current root. */
    private Path workspaceFor(List<String> words) {
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if ((word.equals("-w") || word.equals("--workdir")) && i + 1 < words.size()) {
                return Path.of(words.get(i + 1));
            }
            if (word.startsWith("-w=") || word.startsWith("--workdir=")) {
                return Path.of(word.substring(word.indexOf('=') + 1));
            }
        }
        return workdir;
    }

    /**
     * Routes a connected-session verb (apply / get / ls) to the server. Every {@code /api} verb requires a
     * credential, so an unauthenticated session short-circuits with a benign "run login" line rather than
     * provoking a server 401. On a request the landing node cannot answer, {@link #failover} re-lands on
     * another member and the verb is retried once against the new node.
     */
    private int onlineVerb(List<String> words) {
        int prepared = prepareCredential(canRelandBeforeRead(words));
        if (prepared != Cli.EXIT_OK) {
            return prepared;
        }
        PrintWriter err = commandLine.getErr();
        if (!session.isAuthenticated()) {
            printDiagnostic(err, CliError.NOT_AUTHENTICATED, Map.of("verb", words.get(0)));
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        // `test` and its read-back `test-result` return a structured report that is worth machine-reading, so
        // they accept an `-o` output flag and parse their own options — routed before the positional-only
        // guard the other verbs share.
        if (words.get(0).equals("storage") || words.get(0).equals("configuration")) {
            return storageOnline(words);
        }
        if (words.get(0).equals("test")) {
            return testOnline(words);
        }
        if (words.get(0).equals("test-result")) {
            return testResultOnline(words);
        }
        if (words.get(0).equals("discover-schema")) {
            return discoverSchemaOnline(words);
        }
        if (words.get(0).equals("schema")) {
            return schemaOnline(words);
        }
        // `register` uploads a local artifact and returns a structured report worth machine-reading, so it
        // accepts an `-o` output flag and parses its own operand (a local path) — routed before the
        // positional-only guard the other verbs share.
        if (words.get(0).equals("register")) {
            return registerOnline(words);
        }
        // `connectors` lists the online catalog and returns a structured list worth machine-reading, so it
        // accepts an `-o` output flag and takes no operand — routed before the positional-only guard.
        if (words.get(0).equals("connectors")) {
            return connectorsOnline(words);
        }
        if (words.get(0).equals("cluster")) {
            return clusterOnline(words);
        }
        if (words.get(0).equals("token")) {
            return tokenOnline(words);
        }
        // `delete` and `apply` each carry a precondition of their own (`--if-match <hash>`), so they parse
        // their own words rather than falling into the positional-only guard below, which would refuse it.
        if (words.get(0).equals("delete")) {
            return deleteOnline(words);
        }
        if (words.get(0).equals("apply")) {
            return applyOnline(words);
        }
        // The two streaming sugars ride the read verbs over the websocket channel: `status --watch` and
        // `logs --follow`. They are the only dash-options a connected verb accepts, and only on their verb.
        if (words.get(0).equals("status") && words.contains("--watch")) {
            return statusWatch(words);
        }
        if (words.get(0).equals("logs") && words.contains("--follow")) {
            return logsFollow(words);
        }
        // Composed here out of the verbs the product has, so it parses its own words: the four it
        // composes are all positional, and the guard below would refuse the one option this takes.
        if (words.get(0).equals("restart")) {
            return restartOnline(words);
        }
        // A start answers its start checks, so it carries the options that answer them and parses its
        // own line for the reason the verbs around it do.
        if (words.get(0).equals("start")) {
            return startOnline(words);
        }
        // A stop is the verb that clears, so it is the verb that asks first -- and it carries the two
        // words that say otherwise. It parses its own line for the same reason the two above do.
        if (words.get(0).equals("stop")) {
            return stopOnline(words);
        }
        // The write-back names the file it sends, so it parses its own line too. Its option carries a
        // value rather than standing alone, which is the one shape the positional guard below cannot
        // read: it would refuse the option, and left to the guard's fall-through the filename after it
        // would be taken for the pipeline id.
        if (words.get(0).equals("position")) {
            return positionOnline(words);
        }
        // `derived-schema` carries `--accept`, the one act that moves what a start is held to, so it parses
        // its own words rather than falling into the positional-only guard below, which would refuse the
        // flag and leave the verb doing a plain read while reporting success.
        if (words.get(0).equals("derived-schema")) {
            return derivedSchemaOnline(words);
        }
        // `aggregate` takes a second operand and its own flags, for the same reason.
        if (words.get(0).equals("aggregate")) {
            return aggregateOnline(words);
        }
        if (words.get(0).equals("status") || words.get(0).equals("explain")) {
            return pipelineReadOnline(words);
        }
        // Current metrics is positional, while the history form carries a bounded range and selectors.
        // Parse both here so the generic connected-verb guard does not reject the history options.
        if (words.get(0).equals("metrics")) {
            return metricsOnline(words);
        }
        // The other connected verbs take positional operands only; a dash-option (e.g. `-o json`) is not yet
        // supported and must not be silently misread as an id / kind / path.
        for (int i = 1; i < words.size(); i++) {
            if (words.get(i).startsWith("-")) {
                err.println(words.get(0) + ": options are not supported on a connected verb yet");
                err.flush();
                return Cli.EXIT_USAGE;
            }
        }
        return switch (words.get(0)) {
            case "apply" -> applyOnline(words);
            case "get" -> getOnline(words);
            case "ls" -> lsOnline(words);
            case "start", "pause", "resume" -> lifecycleOnline(words);
            case "metrics" -> metricsOnline(words);
            case "snapshot" -> snapshotOnline(words);
            case "logs" -> logsOnline(words);
            case "position" -> positionOnline(words);
            default -> throw new IllegalStateException("not an online verb: " + words.get(0));
        };
    }

    private static boolean canRelandBeforeRead(List<String> words) {
        return switch (words.getFirst()) {
            case "cluster", "connectors", "explain", "get", "logs", "ls", "metrics", "schema",
                    "snapshot", "status", "test-result" -> true;
            case "aggregate" -> !words.contains("--repair");
            case "derived-schema" -> !words.contains("--accept");
            case "position" -> !words.contains("-f");
            case "storage" -> words.size() > 1 && words.get(1).equals("status");
            case "token" -> words.size() > 1 && words.get(1).equals("list");
            default -> false;
        };
    }

    /** Restores a named context's cached session after issuer verification and before an API call. */
    private int resumeNamedSession(boolean allowReland) {
        if (namedContext == null || authService == null) {
            return Cli.EXIT_OK;
        }
        try {
            boolean wasAuthenticated = session.isAuthenticated();
            resumeAtLanding(wasAuthenticated, allowReland).ifPresent(active -> {
                activate(active);
                if (!wasAuthenticated) {
                    confirm("resumed " + active.record().principal() + "@" + namedContext.name());
                }
            });
            if (wasAuthenticated && !session.isConnected()) {
                return Cli.EXIT_DIAGNOSTIC;
            }
            return Cli.EXIT_OK;
        } catch (io.tapstate.core.common.TapstateException failure) {
            printDiagnostic(commandLine.getErr(), failure.code(), failure.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    private Optional<AuthService.ActiveSession> resumeAtLanding(boolean wasAuthenticated, boolean allowReland) {
        if (!wasAuthenticated) {
            return authService.resume(namedContext);
        }
        try {
            return authService.resume(namedContext, session.landingNode());
        } catch (io.tapstate.core.common.TapstateException failure) {
            if (!allowReland) throw failure;
            boolean wrongCluster = failure.code() == CliError.AUTH_ISSUER_MISMATCH;
            if (wrongCluster) {
                printDiagnostic(commandLine.getErr(), failure.code(), failure.args());
            } else if (!isSessionUnreachable(failure)) {
                throw failure;
            }
            return failover(!wrongCluster) ? authService.resume(namedContext, session.landingNode()) : Optional.empty();
        }
    }

    /** Prepares the only credential source allowed for this process before an API request. */
    private int prepareCredential(boolean allowReland) {
        return machineToken == null ? resumeNamedSession(allowReland) : activateMachineToken();
    }

    /**
     * Runs anonymous issuer discovery before putting a machine token into the transport session. This
     * deliberately does not involve the human-session cache or session-exchange endpoint.
     */
    private int activateMachineToken() {
        if (session.hasMachineCredential()) {
            return Cli.EXIT_OK;
        }
        try {
            List<URI> seeds = namedContext == null ? session.seeds() : namedContext.definition().seeds();
            IssuerBinding.Verified verified = new IssuerBinding(controlPlane).verify(seeds, null);
            session.reland(verified.seed());
            session.authenticateMachine(machineToken, session.members(), verified.issuer());
            adoptAdvertisedMembers(verified.issuer());
            return Cli.EXIT_OK;
        } catch (io.tapstate.core.common.TapstateException failure) {
            printDiagnostic(commandLine.getErr(), failure.code(), failure.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    /** Dispatches machine-token administration while keeping bearer creation a one-time output. */
    private int storageOnline(List<String> words) {
        int fileIndex = words.indexOf("--file");
        int commandEnd = fileIndex < 0 ? words.size() : fileIndex;
        String operation = String.join(".", words.subList(0, commandEnd));
        if (!io.tapstate.control.client.StorageControlClient.OPERATIONS.contains(operation)
                || (fileIndex >= 0 && words.size() != fileIndex + 2)
                || (fileIndex < 0 && !operation.equals("storage.status"))) return storageUsage();
        Map<String,Object> request = Map.of();
        if (fileIndex >= 0) {
            try (var input = Files.newInputStream(workdir.resolve(words.get(fileIndex+1)).normalize())) {
                byte[] bytes = input.readNBytes(9 * 1024 * 1024 + 1);
                if (bytes.length > 9 * 1024 * 1024) return storageUsage();
                Object value = io.tapstate.core.common.JsonReader.parse(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
                if (!(value instanceof Map<?,?> map) || map.keySet().stream().anyMatch(key -> !(key instanceof String))) return storageUsage();
                @SuppressWarnings("unchecked") var body = (Map<String,Object>) map; request = body;
            } catch (IOException | IllegalArgumentException invalid) { return storageUsage(); }
        }
        var result = controlPlane.storageOperation(session.landingNode(), session.credential(), operation, request);
        return switch (result) {
            case io.tapstate.control.client.ControlResponse.Success success -> {
                commandLine.getOut().println(io.tapstate.core.common.JsonWriter.write(success.body())); commandLine.getOut().flush(); yield Cli.EXIT_OK;
            }
            case io.tapstate.control.client.ControlResponse.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case io.tapstate.control.client.ControlResponse.Unreachable ignored -> reportRequestFailed();
        };
    }
    private int storageUsage() {
        printDiagnostic(commandLine.getErr(), CliError.STORAGE_USAGE, Map.of("reason", "use storage <status|test|setup ACTION|recovery ACTION> or configuration <export|import preflight|import commit|import status>; supply one readable bounded JSON object with --file"));
        return Cli.EXIT_USAGE;
    }

    private int tokenOnline(List<String> words) {
        if (words.size() < 2) {
            return tokenUsage("missing action (usage: token <create|list|revoke> [ARGS...] [-o text|json|yaml])");
        }
        return switch (words.get(1)) {
            case "create" -> tokenCreate(words);
            case "list" -> tokenList(words);
            case "revoke" -> tokenRevoke(words);
            default -> tokenUsage("unknown action '" + words.get(1)
                    + "' (usage: token <create|list|revoke> [ARGS...] [-o text|json|yaml])");
        };
    }

    private int tokenCreate(List<String> words) {
        String scope = null;
        OutputFormat format = OutputFormat.TEXT;
        for (int i = 2; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("--scope") && i + 1 < words.size()) {
                scope = words.get(++i).toLowerCase(Locale.ROOT);
            } else if ((word.equals("-o") || word.equals("--output")) && i + 1 < words.size()) {
                format = outputFormat(words.get(++i));
                if (format == null) {
                    return tokenUsage("unknown output format '" + words.get(i)
                            + "' (expected text|json|yaml)");
                }
            } else {
                return tokenUsage("unknown or incomplete option '" + word + "'");
            }
        }
        if (scope == null || !List.of("read", "write", "admin").contains(scope)) {
            return tokenUsage("--scope must be read, write, or admin");
        }
        final String requestedScope = scope;
        TokenCreateOutcome outcome = withFailover(() -> controlPlane.tokenCreate(
                session.landingNode(), session.credential(), requestedScope),
                o -> o instanceof TokenCreateOutcome.Unreachable);
        return switch (outcome) {
            case TokenCreateOutcome.Issued issued -> {
                renderCreatedToken(issued.token(), format);
                yield Cli.EXIT_OK;
            }
            case TokenCreateOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case TokenCreateOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private int tokenList(List<String> words) {
        OutputFormat format = parseTokenFormat(words, 2);
        if (format == null) {
            return Cli.EXIT_USAGE;
        }
        TokenListOutcome outcome = withFailover(() -> controlPlane.tokenList(
                session.landingNode(), session.credential()),
                o -> o instanceof TokenListOutcome.Unreachable);
        return switch (outcome) {
            case TokenListOutcome.Listed listed -> {
                renderTokens(listed.tokens(), format);
                yield Cli.EXIT_OK;
            }
            case TokenListOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case TokenListOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private int tokenRevoke(List<String> words) {
        if (words.size() < 3 || words.get(2).isBlank() || words.get(2).startsWith("-")) {
            return tokenUsage("missing token id (usage: token revoke <id> [-o text|json|yaml])");
        }
        String tokenId = words.get(2);
        OutputFormat format = parseTokenFormat(words, 3);
        if (format == null) {
            return Cli.EXIT_USAGE;
        }
        TokenRevokeOutcome outcome = withFailover(() -> controlPlane.tokenRevoke(
                session.landingNode(), session.credential(), tokenId),
                o -> o instanceof TokenRevokeOutcome.Unreachable);
        return switch (outcome) {
            case TokenRevokeOutcome.Revoked ignored -> {
                renderRevokedToken(tokenId, format);
                yield Cli.EXIT_OK;
            }
            case TokenRevokeOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case TokenRevokeOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private OutputFormat parseTokenFormat(List<String> words, int start) {
        OutputFormat format = OutputFormat.TEXT;
        for (int i = start; i < words.size(); i++) {
            String word = words.get(i);
            if ((word.equals("-o") || word.equals("--output")) && i + 1 < words.size()) {
                format = outputFormat(words.get(++i));
                if (format == null) {
                    tokenUsage("unknown output format '" + words.get(i)
                            + "' (expected text|json|yaml)");
                    return null;
                }
            } else {
                tokenUsage("unknown or incomplete option '" + word + "'");
                return null;
            }
        }
        return format;
    }

    private int tokenUsage(String message) {
        PrintWriter err = commandLine.getErr();
        err.println("token: " + message);
        err.flush();
        return Cli.EXIT_USAGE;
    }

    private void renderCreatedToken(RemoteCreatedToken token, OutputFormat format) {
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("tokenId", token.tokenId());
        document.put("scope", token.scope());
        document.put("token", token.token());
        document.put("createdAt", token.createdAt());
        renderTokenDocument(document, format, "created " + token.tokenId() + " " + token.scope()
                + System.lineSeparator() + "token " + token.token());
    }

    private void renderTokens(List<RemoteToken> tokens, OutputFormat format) {
        List<Object> rows = tokens.stream().map(Repl::tokenDocument).map(value -> (Object) value).toList();
        if (format == OutputFormat.TEXT) {
            PrintWriter out = commandLine.getOut();
            if (tokens.isEmpty()) {
                out.println("no machine tokens");
            }
            for (RemoteToken token : tokens) {
                out.println(token.tokenId() + "  " + token.scope() + "  "
                        + (token.revoked() ? "revoked" : "active") + "  " + token.createdAt());
            }
            out.flush();
            return;
        }
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("tokens", rows);
        renderTokenDocument(document, format, "");
    }

    private static Map<String, Object> tokenDocument(RemoteToken token) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("tokenId", token.tokenId());
        row.put("scope", token.scope());
        row.put("revoked", token.revoked());
        row.put("createdAt", token.createdAt());
        return row;
    }

    private void renderRevokedToken(String tokenId, OutputFormat format) {
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("tokenId", tokenId);
        document.put("revoked", true);
        renderTokenDocument(document, format, "revoked " + tokenId);
    }

    private void renderTokenDocument(Map<String, Object> document, OutputFormat format, String text) {
        PrintWriter out = commandLine.getOut();
        out.println(switch (format) {
            case TEXT -> text;
            case JSON -> JsonOut.write(document);
            case YAML -> YamlOut.write(document);
        });
        out.flush();
    }

    /**
     * {@code <verb> <pipeline-id>} — issues a pipeline lifecycle verb (start / stop / pause / resume) on the
     * server and prints the pipeline's new desired state ({@code <id>  <state>}). A missing id is a benign
     * usage line; a coded refusal — an unknown pipeline, a transition the state machine forbids, or a
     * start/resume at a stale revision — renders its code and message. On a request the landing node cannot
     * answer, {@link #withFailover} re-lands and retries once. There is no {@code rewind} verb: a re-dig is
     * the explicit two-step {@code stop} then {@code start}.
     */
    // ---- the read shell ------------------------------------------------------------------------------

    /**
     * {@code data-browser <call>} — the read shell reached as a verb, for a one-shot invocation. The words
     * arrive already split by the caller's own shell, so they are rejoined into the line they were typed
     * as; inside a session the same calls are typed bare at the prompt.
     */
    private int dataBrowserVerb(List<String> words) {
        String line = String.join(" ", words.subList(1, words.size())).trim();
        if (line.isEmpty()) {
            return dataBrowserUsage("missing call");
        }
        DataBrowserCall call = DataBrowserCall.parse(line);
        if (call == null) {
            return dataBrowserUsage("`" + line + "` is not a read");
        }
        return dataBrowser(call, Cli.DATA_BROWSER_VERB);
    }

    private int dataBrowserUsage(String problem) {
        PrintWriter err = commandLine.getErr();
        err.println(Cli.DATA_BROWSER_VERB + ": " + problem + " (usage: " + Cli.DATA_BROWSER_VERB
                + " \"show collections [<source>]\" | \"<source>.<collection>.find(...)\""
                + " | \"<source>.<collection>.stats()\")");
        err.flush();
        return Cli.EXIT_USAGE;
    }

    /**
     * Runs one parsed read. The connection checks come first and in this order because they are different
     * answers: offline, the shell has nothing to read from; connected but signed out, it has somewhere to
     * ask and no right to.
     */
    private int dataBrowser(DataBrowserCall call, String verb) {
        PrintWriter err = commandLine.getErr();
        if (call instanceof DataBrowserCall.Malformed malformed) {
            err.println(verb + ": " + malformed.reason());
            err.flush();
            return Cli.EXIT_USAGE;
        }
        if (!session.isConnected() && contextResolver != null) {
            int resolved = resolveTarget(List.of(verb));
            if (resolved != Cli.EXIT_OK) {
                return resolved;
            }
        }
        if (!session.isConnected()) {
            printDiagnostic(err, CliError.NOT_CONNECTED, Map.of("verb", verb));
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        int prepared = prepareCredential(true);
        if (prepared != Cli.EXIT_OK) {
            return prepared;
        }
        if (!session.isAuthenticated()) {
            printDiagnostic(err, CliError.NOT_AUTHENTICATED, Map.of("verb", verb));
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        return switch (call) {
            case DataBrowserCall.Collections listing -> browseCollections(listing);
            case DataBrowserCall.Stats stats -> browseStats(stats);
            case DataBrowserCall.Find find -> browseFind(find);
            case DataBrowserCall.Live live -> live.verb().equals("tail")
                    ? tailLive(live) : watchLive(live);
            case DataBrowserCall.Malformed ignored -> Cli.EXIT_USAGE;    // handled above
        };
    }

    /**
     * {@code watch <source>.<collection> [<filter>]} — one row, redrawn where it stands, until Ctrl-C.
     *
     * <p>It refuses outright when its output is not a terminal, rather than degrading. Redrawing in
     * place is cursor movement, and cursor movement down a pipe is not a worse view — it is control
     * bytes in the middle of what the reader piped it into. The refusal names both alternatives,
     * because a reader who reached for this verb wants one of them: a stream that pipes, or a look that
     * ends.
     */
    private int watchLive(DataBrowserCall.Live live) {
        PrintWriter out = commandLine.getOut();
        if (!terminal.getAsBoolean()) {
            printDiagnostic(commandLine.getErr(), CliError.WATCH_NEEDS_A_TERMINAL, Map.of());
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        String namespace = live.sourceId() + "." + live.collection();
        WatchView view = new WatchView(namespace, screenWidth);
        streamCancelled = false;
        int drawn = 0;
        while (!isStreamCancelled()) {
            WatchPoll poll = pollOnce(live);
            if (poll == null) {
                return Cli.EXIT_VERB_UNAVAILABLE;   // a refusal that will not change; already reported
            }
            List<String> lines = view.onPoll(poll, Instant.now());
            if (!lines.isEmpty()) {
                out.print(WatchRenderer.redrawOver(drawn));
                lines.forEach(out::println);
                out.flush();
                drawn = lines.size();
            }
            if (!sleepUnlessCancelled(WATCH_INTERVAL)) {
                break;
            }
        }
        return Cli.EXIT_OK;
    }

    /**
     * {@code tail <source>.<collection> [<filter>]} — every change to the collection, appended, until
     * Ctrl-C. Unlike the in-place view it needs no terminal: it only ever appends, so it pipes.
     *
     * <p>The note under the header is not politeness. Read as a list of everything that happened, an
     * appended stream over-promises: what reaches the store is the settled version of a row, and rapid
     * changes are folded together before they are ever written. That folding happens upstream of the
     * store, so this is not the transport being lossy and a better transport would not change it — the
     * only honest fix is to say so.
     *
     * <p>What each event shows is whatever the connector supplied for it and nothing more. Working out
     * more — which field moved, what it held before — would mean keeping a history here and showing it
     * as the store's, which the reader could not tell apart from the store's own.
     */
    private int tailLive(DataBrowserCall.Live live) {
        PrintWriter out = commandLine.getOut();
        String namespace = live.sourceId() + "." + live.collection();
        out.println("following " + namespace + " · whole collection · streaming changes");
        out.println("note: shows changes as written to the store — not every intermediate version");
        out.flush();
        AtomicInteger frames = new AtomicInteger();
        // Across members like the other two. What a change stream shows after a move is whatever the
        // connector supplies from there, which the header above has already said this view cannot
        // promise to be gapless -- but a view that stops updating with no line saying so promises less.
        return streamAcrossMembers(frames, () -> controlPlane.tail(
                session.landingNode(), session.credential(),
                live.sourceId(), live.collection(), live.filter(),
                change -> {
                    frames.incrementAndGet();
                    TailRenderer.lines(change, screenWidth.getAsInt()).forEach(out::println);
                    out.flush();
                },
                this::isStreamCancelled),
                // A follow that ended by itself arrives as a code and nothing else - the close frame has
                // room for one. Rendering it from the bundled catalog is what turns "the screen stopped
                // updating" into a sentence; handed on as a bare code with no message, the reader is told
                // that something has a name and not what happened.
                code -> renderRejection(code, MessageCatalog.bundled().render(code, Map.of()).message()));
    }

    /**
     * One poll of the watched row: the first row a bounded read of one returns. Null when the read was
     * refused in a way repeating cannot fix — that has already been rendered and the view stops.
     *
     * <p>A busy connector is not such a refusal. This is a background read that runs again in a second,
     * and its turn was taken by an interactive one somebody is waiting on; skipping the frame costs
     * nothing, while dying because a frame was missed costs the whole view.
     */
    private WatchPoll pollOnce(DataBrowserCall.Live live) {
        DataBrowserOutcome.Find outcome = withFailover(() ->
                controlPlane.find(session.landingNode(), session.credential(), live.sourceId(),
                        live.collection(), live.filter(), null, 1),
                o -> o instanceof DataBrowserOutcome.Find.Unreachable);
        return switch (outcome) {
            case DataBrowserOutcome.Find.Read read -> read.rows().isEmpty()
                    ? new WatchPoll.NoRow()
                    : new WatchPoll.Row(read.rows().get(0), read.approximateTotal());
            case DataBrowserOutcome.Find.Rejected rejected -> {
                if (BUSY_CODES.contains(rejected.code())) {
                    yield new WatchPoll.Skipped("busy");
                }
                renderRejection(rejected.code(), rejected.message());
                yield null;
            }
            case DataBrowserOutcome.Find.Unreachable ignored -> new WatchPoll.Skipped("unreachable");
        };
    }

    /** Sleeps the poll interval in short steps; false the moment the user interrupts. */
    private boolean sleepUnlessCancelled(Duration interval) {
        long remaining = interval.toMillis();
        try {
            while (remaining > 0) {
                if (isStreamCancelled()) {
                    return false;
                }
                long step = Math.min(remaining, CANCEL_POLL.toMillis());
                Thread.sleep(step);
                remaining -= step;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        return !isStreamCancelled();
    }

    /**
     * {@code show collections [<source>]}. With no source it lists every declared one, because that is the
     * question a reader actually opens with — not "what is in this source" but "what can I read at all",
     * and the answer is only useful as the full {@code <source>.<collection>} names they will type next.
     *
     * <p>A source that cannot be listed is reported in place and the rest are still listed. One
     * unreachable database is not a reason to answer nothing about the others.
     */
    private int browseCollections(DataBrowserCall.Collections listing) {
        List<String> sources;
        if (listing.sourceId() != null) {
            sources = List.of(listing.sourceId());
        } else {
            ListOutcome declared = withFailover(() ->
                    controlPlane.list(session.landingNode(), session.credential(), "source"),
                    o -> o instanceof ListOutcome.Unreachable);
            switch (declared) {
                case ListOutcome.Listed listed ->
                        sources = listed.artifacts().stream().map(RemoteArtifact::id).toList();
                case ListOutcome.Rejected rejected -> {
                    return renderRejection(rejected.code(), rejected.message());
                }
                case ListOutcome.Unreachable ignored -> {
                    return reportRequestFailed();
                }
            }
        }
        PrintWriter out = commandLine.getOut();
        if (sources.isEmpty()) {
            out.println("no sources declared");
            out.flush();
            return Cli.EXIT_OK;
        }
        int listed = 0;
        int failed = 0;
        for (String sourceId : sources) {
            DataBrowserOutcome.Collections outcome = withFailover(() ->
                    controlPlane.collections(session.landingNode(), session.credential(), sourceId),
                    o -> o instanceof DataBrowserOutcome.Collections.Unreachable);
            switch (outcome) {
                case DataBrowserOutcome.Collections.Listed found -> {
                    for (String collection : found.collections()) {
                        out.println(sourceId + "." + collection);
                    }
                    listed += found.collections().size();
                }
                case DataBrowserOutcome.Collections.Rejected rejected -> {
                    failed++;
                    renderRejection(rejected.code(), rejected.message());
                }
                case DataBrowserOutcome.Collections.Unreachable ignored -> {
                    failed++;
                    reportRequestFailed();
                }
            }
        }
        // What the list is, said once. It is the collections the connected database actually holds, not
        // the ones the workspace declared — those are different sets, and a source referenced purely as a
        // connection supplier declares none at all.
        out.println();
        out.println(listed + (listed == 1 ? " collection" : " collections")
                + " — what each source's database holds, not what the workspace declares");
        out.flush();
        return failed > 0 ? Cli.EXIT_DIAGNOSTIC : Cli.EXIT_OK;
    }

    /**
     * {@code <source>.<collection>.stats()} — the row count and average row size the connector reports.
     * Both are read off the store's own metadata rather than counted, so the count is a point-in-time
     * estimate that drifts; the rendering says so rather than presenting it as a total.
     */
    private int browseStats(DataBrowserCall.Stats stats) {
        DataBrowserOutcome.Stats outcome = withFailover(() ->
                controlPlane.stats(session.landingNode(), session.credential(),
                        stats.sourceId(), stats.collection()),
                o -> o instanceof DataBrowserOutcome.Stats.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case DataBrowserOutcome.Stats.Reported reported -> {
                out.println(stats.sourceId() + "." + stats.collection());
                out.println("  rows      " + (reported.numOfRows() == null
                        ? "not reported"
                        : "~" + reported.numOfRows() + "  (estimated from store metadata, not counted)"));
                out.println("  avg row   " + (reported.avgObjSize() == null
                        ? "not reported"
                        : reported.avgObjSize() + " bytes"));
                out.flush();
                yield Cli.EXIT_OK;
            }
            case DataBrowserOutcome.Stats.Rejected rejected ->
                    renderRejection(rejected.code(), rejected.message());
            case DataBrowserOutcome.Stats.Unreachable ignored -> reportRequestFailed();
        };
    }

    /** {@code <source>.<collection>.find(...)} — a preview of the rows, and a footer saying what it is. */
    private int browseFind(DataBrowserCall.Find find) {
        DataBrowserOutcome.Find outcome = withFailover(() ->
                controlPlane.find(session.landingNode(), session.credential(), find.sourceId(),
                        find.collection(), find.filter(), find.sort(), find.limit()),
                o -> o instanceof DataBrowserOutcome.Find.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case DataBrowserOutcome.Find.Read read -> {
                // Formatted rather than flattened: a row with anything embedded in it is complete on
                // one line and unreadable on it, because every leaf the reader is looking for sits
                // between two others with nothing but punctuation to separate them.
                read.rows().forEach(row -> out.println(JsonOut.write(row)));
                if (read.rows().isEmpty()) {
                    out.println("no rows matched");
                }
                out.println(previewFooter(find, read));
                out.flush();
                yield Cli.EXIT_OK;
            }
            case DataBrowserOutcome.Find.Rejected rejected ->
                    renderRejection(rejected.code(), rejected.message());
            case DataBrowserOutcome.Find.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * The line under a preview, and the only thing that keeps it from being read as the whole collection.
     * A read is one-shot, so the rows carry nothing else that separates a preview of ten from a
     * collection of ten — no continuation token whose presence would hint at it.
     *
     * <p>It states three things the reader cannot see from the rows, each of which is false if left
     * unsaid: how many the collection holds and that the number is approximate — offered only for an
     * unfiltered read, since counting a filtered one is a full scan; that an unordered read is in the
     * database's own order, which is <em>not</em> stable between two identical reads and is not the
     * newest; and that more rows remain.
     */
    private static String previewFooter(DataBrowserCall.Find find, DataBrowserOutcome.Find.Read read) {
        StringBuilder footer = new StringBuilder("showing ").append(read.rows().size());
        if (read.approximateTotal() != null) {
            footer.append(" of ~").append(read.approximateTotal());
        }
        footer.append(find.sort() == null
                ? " · natural order — not stable, and not the newest"
                : " · ordered by `" + find.sort().field() + "` " + find.sort().dir());
        if (read.moreAvailable()) {
            footer.append(" · more rows remain");
        }
        return footer.toString();
    }

    private int lifecycleOnline(List<String> words) {
        String verb = words.get(0);
        PrintWriter err = commandLine.getErr();
        if (words.size() < 2 || words.get(1).isBlank()) {
            err.println(verb + ": missing operand (usage: " + verb + " <pipeline-id>)");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = words.get(1);
        // A stop says what it means to do about the pipeline's state; the other three have nothing to
        // say and send nothing. Stop clears -- that is what the verb is -- and the terminal asking
        // first is a separate concern from the wire carrying the answer.
        Boolean purgeState = verb.equals("stop") ? Boolean.TRUE : null;
        return lifecycleOnline(verb, id, purgeState);
    }

    /**
     * Waits for a pause to become the pipeline's actual state, and answers whether it did.
     *
     * <p>This is what makes the resume that follows a second instruction rather than one that erases the
     * first. A pipeline has one slot for its intent and the converge side samples that slot rather than
     * consuming a queue of them, so two verbs written inside one of its intervals leave only the second
     * -- and the second here asks for the state the pipeline is already in, so the pass that finally
     * looks actuates nothing and every face reports success. Nothing about that is visible from outside:
     * the pipeline really is running, because it never stopped. Waiting until the pause is what the
     * pipeline actually <em>is</em> separates the two verbs by more than the slot can lose.
     *
     * <p>The state read here is the actual one -- a read face serves what the converge side recorded,
     * never the intent -- which is the whole reason this can be waited on at all.
     *
     * <p>A refusal ends the wait rather than being retried: it is an answer, and asking again produces
     * the same one. An unreachable node is not, so it is polled through.
     *
     * @return the last state actually read, which the caller compares against paused; null when no read
     *     ever produced one. Answering the state rather than a yes/no is what lets the caller say which
     *     state the pipeline is in instead of only which one it is not.
     */
    private String awaitPaused(String id) {
        // This wait owns its own interruption window, the way every streaming command owns one. The flag
        // is sticky: a Ctrl-C that stopped a watch three commands ago is still set, and without this a
        // restart would read somebody else's interruption as its own and give up before it had waited.
        streamCancelled = false;
        long deadline = System.nanoTime() + pauseSettleBound().toNanos();
        String seen = null;
        while (true) {
            StatusOutcome outcome = withFailover(() ->
                    controlPlane.status(session.landingNode(), session.credential(), id),
                    o -> o instanceof StatusOutcome.Unreachable);
            if (outcome instanceof StatusOutcome.Found found) {
                seen = found.state();
                if ("PAUSED".equalsIgnoreCase(seen)) {
                    return seen;
                }
            }
            if (outcome instanceof StatusOutcome.Rejected
                    || outcome instanceof StatusOutcome.NoObservation
                    || System.nanoTime() - deadline >= 0
                    || !sleepUnlessCancelled(PAUSE_SETTLE_POLL)) {
                return seen;
            }
        }
    }

    /** How long {@link #awaitPaused} waits, the environment's answer if it gave a usable one. */
    private Duration pauseSettleBound() {
        String configured = env == null ? null : env.apply(PAUSE_SETTLE_BOUND_ENV);
        if (configured == null || configured.isBlank()) {
            return PAUSE_SETTLE_BOUND;
        }
        try {
            return Duration.ofMillis(Long.parseLong(configured.trim()));
        } catch (NumberFormatException notANumber) {
            return PAUSE_SETTLE_BOUND;
        }
    }

    /**
     * {@code stop <pipeline-id> [--keep-state] [-y]} -- the verb that clears, and the two words that
     * change how it is asked for.
     *
     * <p>Plain, it clears what the pipeline accumulated, and asks first. {@code --keep-state} leaves
     * every one of those items where it is, so the run that follows carries on rather than reading its
     * whole source again. Which of the two a caller wants is not something the terminal can work out
     * for them: the difference does not show until that next run is well under way.
     *
     * <p>Both spellings print the same list. The keeping one names what it is holding on to rather than
     * what it is dropping, which is how somebody reads what a clear would take without running one.
     */
    private int stopOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        boolean keepState = words.contains(KEEP_STATE);
        List<String> operands = words.stream().filter(word -> !STOP_OPTIONS.contains(word)).toList();
        for (int i = 1; i < operands.size(); i++) {
            if (operands.get(i).startsWith("-")) {
                err.println("stop: unknown option " + operands.get(i) + " (usage: " + STOP_USAGE + ")");
                err.flush();
                return Cli.EXIT_USAGE;
            }
        }
        if (operands.size() < 2 || operands.get(1).isBlank()) {
            err.println("stop: missing operand (usage: " + STOP_USAGE + ")");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = operands.get(1);
        if (keepState) {
            // Nothing is going, so there is nothing to confirm: this is the spelling that belongs in a
            // script. The list is still printed -- it is the whole of what the reader gets to check.
            sayWhatBecomesOfTheState(false);
            return lifecycleOnline("stop", id, Boolean.FALSE);
        }
        OptionalInt refused = clearanceToClear("stop", id, unattended(words));
        return refused.isPresent() ? refused.getAsInt() : lifecycleOnline("stop", id, Boolean.TRUE);
    }

    /** Prints what a stop is about to do about the state, item by item, from the declarations. */
    private void sayWhatBecomesOfTheState(boolean purgeState) {
        PrintWriter out = commandLine.getOut();
        PipelineStateInventory.lines(purgeState, PipelineStateInventory.vocabulary())
                .forEach(out::println);
        out.flush();
    }

    /** Whether the caller said not to ask; it says only that, and never that anything may be cleared. */
    private boolean unattended(List<String> words) {
        return words.contains("-y") || words.contains("--non-interactive");
    }

    /**
     * The gate in front of both spellings that clear: say what goes, then get an answer, or refuse.
     *
     * <p>Three outcomes and no fourth. Told not to ask, it goes ahead -- the flag says "do not ask me",
     * and what may be cleared is carried by the verb, never by this. Asked where there is no terminal,
     * it refuses: waiting would hang on an input that never arrives, and a hung run reads as a slow one,
     * while going ahead would make an irreversible clearing the default of exactly the situation where
     * nobody is watching. Otherwise it asks, and anything but yes leaves the pipeline alone.
     *
     * @return the exit code to stop at, or empty when the caller may go ahead
     */
    private OptionalInt clearanceToClear(String verb, String id, boolean unattended) {
        sayWhatBecomesOfTheState(true);
        return askToClear(verb, id, unattended);
    }

    /** The question of the gate above, asked after the list of what goes has been printed. */
    private OptionalInt askToClear(String verb, String id, boolean unattended) {
        if (unattended) {
            return OptionalInt.empty();
        }
        Prompter asking = terminal.getAsBoolean() ? prompter() : null;
        if (asking == null) {
            PrintWriter err = commandLine.getErr();
            printDiagnostic(err, CliError.CONFIRMATION_NEEDS_A_TERMINAL, Map.of("verb", verb));
            err.flush();
            return OptionalInt.of(Cli.EXIT_DIAGNOSTIC);
        }
        String answer = asking.ask("Clear " + id + "? Type yes to go ahead", "no");
        String said = answer == null ? "" : answer.trim();
        if (!said.equalsIgnoreCase("yes") && !said.equalsIgnoreCase("y")) {
            PrintWriter out = commandLine.getOut();
            out.println(verb + ": cancelled; " + id + " was left as it is");
            out.flush();
            // Not zero. A caller that reads the status of a verb which did not do what it was asked, and
            // is told it went fine, concludes the pipeline is stopped.
            return OptionalInt.of(Cli.EXIT_DIAGNOSTIC);
        }
        return OptionalInt.empty();
    }

    /**
     * {@code restart <pipeline-id> [--rerun] [-y]} -- the terminal's own composition of the four verbs
     * the product has. There is no fifth verb behind this and no operation of its own: what a restart means
     * is a sequence, and a sequence is what a front end is for.
     *
     * <p>Plain, it cycles the pipeline and lets it carry on from where it stopped -- a pause, waited for,
     * and then a resume over a running one; a resume over a paused one. The wait is not politeness: two
     * lifecycle verbs written inside one converge interval leave only the second, and the second here
     * asks for the state the pipeline is already in, so neither half happens and the terminal says it
     * went fine. With {@code --rerun} it asks for the whole source
     * to be read again, which is a stop that clears followed by a start.
     *
     * <p>A pipeline with nothing to carry on from is started, and <em>told so</em>. The two outcomes are
     * indistinguishable from the outside until the run is well under way -- one continues, the other
     * re-reads everything -- so a restart that quietly did the second would be reporting the first.
     */
    private int restartOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        boolean rerun = words.contains("--rerun");
        List<String> decides = new ArrayList<>();
        List<String> remaining = new ArrayList<>();
        for (int i = 0; i < words.size(); i++) {
            if (words.get(i).equals("--decide")) {
                if (i + 1 >= words.size() || !StartFlow.wellFormedDecide(words.get(i + 1))) {
                    return decideMalformed(i + 1 < words.size() ? words.get(i + 1) : "");
                }
                decides.add(words.get(++i));
            } else {
                remaining.add(words.get(i));
            }
        }
        StartFlow.Answering answering = new StartFlow.Answering(
                remaining.stream().anyMatch(UNATTENDED::contains), decides, OutputFormat.TEXT);
        List<String> operands = remaining.stream().filter(word -> !RESTART_OPTIONS.contains(word)).toList();
        for (int i = 1; i < operands.size(); i++) {
            if (operands.get(i).startsWith("-")) {
                err.println("restart: unknown option " + operands.get(i)
                        + " (usage: " + RESTART_USAGE + ")");
                err.flush();
                return Cli.EXIT_USAGE;
            }
        }
        if (operands.size() < 2 || operands.get(1).isBlank()) {
            err.println("restart: missing operand (usage: " + RESTART_USAGE + ")");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = operands.get(1);
        if (rerun) {
            return rerunFromTheStart(id, answering);
        }
        StatusOutcome outcome = withFailover(() ->
                controlPlane.status(session.landingNode(), session.credential(), id),
                o -> o instanceof StatusOutcome.Unreachable);
        return switch (outcome) {
            case StatusOutcome.Found found -> carryOnFrom(id, found.state(), answering);
            case StatusOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case StatusOutcome.NoObservation ignored -> handleNoObservationForRestart(id, answering);
            case StatusOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private int handleNoObservationForRestart(String id, StartFlow.Answering answering) {
        return switch (readExplanation(id)) {
            case ExplainOutcome.Found found -> carryOnFrom(id, found.state(), answering);
            case ExplainOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case ExplainOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /** The plain restart, once the pipeline's state says which sequence carrying on actually is. */
    private int carryOnFrom(String id, String state, StartFlow.Answering answering) {
        PrintWriter out = commandLine.getOut();
        PrintWriter err = commandLine.getErr();
        switch (state.toUpperCase(Locale.ROOT)) {
            case "RUNNING": {
                int paused = lifecycleOnline("pause", id, null);
                if (paused != Cli.EXIT_OK) {
                    return paused;
                }
                String settled = awaitPaused(id);
                if (!"PAUSED".equalsIgnoreCase(settled)) {
                    // Nothing was resumed, and that is the point: the pipeline is on its way to paused
                    // and will stay there, which is a state somebody can act on. Resuming from here
                    // would write the second half of a pair whose first half nothing has read yet.
                    //
                    // The state it is actually in is named rather than the one it is not. A pipeline
                    // that failed while pausing never reports paused either, and "it has not paused
                    // yet" would send its owner to wait for something that is not coming.
                    err.println("restart: " + id + " was asked to pause, but it is still "
                            + (settled == null ? "not reporting a state" : settled.toLowerCase(Locale.ROOT))
                            + ", so it has not been resumed; running restart again picks it up once it "
                            + "has paused");
                    err.flush();
                    return Cli.EXIT_VERB_UNAVAILABLE;
                }
                LifecycleOutcome resumed = drive("resume", id, null);
                if (resumed instanceof LifecycleOutcome.Rejected rejected
                        && (INCOMPATIBLE_REVISION.equals(rejected.code())
                        || LEGACY_INCOMPATIBLE_REVISION.equals(rejected.code()))) {
                    // The one refusal worth more than its own text. Carrying on runs the pipeline as it
                    // was when it paused, and the definition has been edited since -- so the refusal is
                    // right, and "try again" is the one thing that will never work. What the caller
                    // actually wants is named instead.
                    renderRejection(rejected.code(), rejected.message());
                    err.println("restart: " + id + " is now paused, and its definition changed while it "
                            + "ran, so it cannot carry on as it was; 'restart " + id + " --rerun' runs "
                            + "the new definition and reads the whole source again");
                    err.flush();
                    return Cli.EXIT_VERB_UNAVAILABLE;
                }
                if (resumed instanceof LifecycleOutcome.Rejected rejected) {
                    // Any other refusal leaves it paused with everything it had, and trying again is
                    // an answer -- which the one above is not.
                    renderRejection(rejected.code(), rejected.message());
                    err.println("restart: " + id + " is now paused and nothing was lost; running restart "
                            + "again picks it up");
                    err.flush();
                    return Cli.EXIT_VERB_UNAVAILABLE;
                }
                return render(resumed);
            }
            case "PAUSED":
                return lifecycleOnline("resume", id, null);
            case "NEW":
            case "STOPPED":
            case "COMPLETED": {
                // The half that is not the state change. Both outcomes end with the pipeline running, and
                // which one happened shows only in how much of the source the run reads.
                out.println("restart: " + id + " has no position to carry on from; this run reads "
                        + "everything from the start");
                out.flush();
                return startFlow("restart").start(id, answering).exitCode();
            }
            case "FAILED": {
                // A failed run is carried on the same way anything else is, once the sequence is written
                // out: a stop that keeps what the pipeline has, then a start. The state machine is built
                // for it -- stopping is legal from failed and starting is not, precisely so recovery is a
                // deliberate two steps -- and keeping is what makes it a recovery rather than a re-read:
                // the position the run stopped at is still on record, and a start reads it back.
                out.println("restart: " + id + " failed; carrying on from the position it reached");
                out.flush();
                int stopped = lifecycleOnline("stop", id, Boolean.FALSE);
                if (stopped != Cli.EXIT_OK) {
                    return stopped;
                }
                return startFlow("restart").start(id, answering).exitCode();
            }
            default:
                err.println("restart: " + id + " is " + state.toLowerCase(Locale.ROOT)
                        + ", which restart does not know how to carry on from");
                err.flush();
                return Cli.EXIT_VERB_UNAVAILABLE;
        }
    }

    /**
     * {@code restart --rerun} -- clear what the pipeline has, then start it, so the whole source is read
     * again.
     *
     * <p>The ordering that matters is already the product's: a stop that names a pipeline the server does
     * not have, or one the state machine forbids stopping, is refused before the intent is written -- and
     * nothing is cleared until the intent is written. So there is no window in which this asks for the
     * clearing and then discovers the start was never going to be allowed.
     *
     * <p>What is left is the window nobody can close: the start being refused after the stop was accepted,
     * because the pipeline was removed in between. That is reported as what it is rather than as a failed
     * command, because the pipeline is now stopped with nothing to resume from and the next step is not
     * "try again".
     */
    private int rerunFromTheStart(String id, StartFlow.Answering answering) {
        // Everything is asked before anything is stopped: what clearing takes, what the start that follows
        // will be asked, and whether to clear at all. A cancel anywhere leaves the pipeline running as it was.
        sayWhatBecomesOfTheState(true);
        StartFlow flow = startFlow("restart");
        StartFlow.RerunPlan plan = flow.planRerun(id, answering);
        if (plan instanceof StartFlow.RerunPlan.Stop stop) {
            return stop.exitCode();
        }
        OptionalInt refused = askToClear("restart", id, answering.unattended());
        if (refused.isPresent()) {
            return refused.getAsInt();
        }
        int stopped = lifecycleOnline("stop", id, Boolean.TRUE);
        if (stopped != Cli.EXIT_OK) {
            return stopped;
        }
        if (plan instanceof StartFlow.RerunPlan.Ready ready) {
            return flow.startAfterRerunStop(id, ready, answering).exitCode();
        }
        // A server with no start checks: the rerun is the stop and the start it always was.
        int started = lifecycleOnline("start", id, null);
        if (started != Cli.EXIT_OK) {
            flow.reportRerunStartFailure(id, null);
        }
        return started;
    }

    /**
     * {@code start <pipeline-id> [-y] [--decide <check>[/<subject>]=<answer>]... [--checks-only] [-o FORMAT]}:
     * a start through its start checks. {@code --checks-only} reads what the start would be asked and starts
     * nothing.
     */
    private int startOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        List<String> decides = new ArrayList<>();
        boolean unattended = false;
        boolean checksOnly = false;
        OutputFormat format = OutputFormat.TEXT;
        String id = null;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (UNATTENDED.contains(word)) {
                unattended = true;
            } else if (word.equals("--checks-only")) {
                checksOnly = true;
            } else if (word.equals("--decide")) {
                if (i + 1 >= words.size() || !StartFlow.wellFormedDecide(words.get(i + 1))) {
                    return decideMalformed(i + 1 < words.size() ? words.get(i + 1) : "");
                }
                decides.add(words.get(++i));
            } else if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    return startUsage(word + " needs text, json or yaml");
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    return startUsage("unknown output format '" + words.get(i) + "'");
                }
                format = chosen;
            } else if (word.startsWith("-")) {
                return startUsage("unknown option " + word);
            } else if (id == null) {
                id = word;
            } else {
                return startUsage("unexpected operand '" + word + "'");
            }
        }
        if (id == null || id.isBlank()) {
            err.println("start: missing operand (usage: " + START_USAGE + ")");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        if (checksOnly && (unattended || !decides.isEmpty())) {
            return startUsage("--checks-only starts nothing, so it takes no answers");
        }
        StartFlow flow = startFlow("start");
        return checksOnly ? flow.checksOnly(id, format).exitCode()
                : flow.start(id, new StartFlow.Answering(unattended, decides, format)).exitCode();
    }

    private int startUsage(String why) {
        PrintWriter err = commandLine.getErr();
        err.println("start: " + why + " (usage: " + START_USAGE + ")");
        err.flush();
        return Cli.EXIT_USAGE;
    }

    private int decideMalformed(String decide) {
        PrintWriter err = commandLine.getErr();
        Diagnostics.printText(err, CliError.DECIDE_MALFORMED, Map.of("decide", decide));
        err.flush();
        return Cli.EXIT_USAGE;
    }

    /**
     * The start, through its start checks, for every verb that ends in one. Reading the checks may be sent
     * to another member if the landing one cannot be reached; the start itself only when no connection was
     * made at all, because a start that timed out may already have gone ahead.
     */
    private StartFlow startFlow(String verb) {
        StartFlow.Server server = new StartFlow.Server() {
            @Override
            public StartAttempt start(String pipelineId, List<StartDecision> decisions, String ifMatch) {
                return withFailover(() -> controlPlane.start(
                                session.landingNode(), session.credential(), pipelineId, decisions, ifMatch),
                        outcome -> outcome instanceof StartAttempt.Unreachable unreachable && !unreachable.sent());
            }

            @Override
            public StartChecksOutcome checks(String pipelineId, String intent) {
                return withFailover(() -> controlPlane.startChecks(
                                session.landingNode(), session.credential(), pipelineId, intent),
                        outcome -> outcome instanceof StartChecksOutcome.Unreachable);
            }

            @Override
            public StatusOutcome status(String pipelineId) {
                return readStatus(pipelineId);
            }
        };
        StartFlow.Reporting reporting = new StartFlow.Reporting() {
            @Override
            public int rejection(String code, String message, Map<String, Object> params) {
                return renderRejection(code, message, params);
            }

            @Override
            public int unreachable() {
                return reportRequestFailed();
            }

            @Override
            public int unanswered(String pipelineId) {
                if (!session.isConnected()) {
                    return Cli.EXIT_DIAGNOSTIC;
                }
                Diagnostics.printText(commandLine.getErr(), CliError.START_MAY_HAVE_GONE_AHEAD,
                        Map.of("pipeline", pipelineId, "server", hostPort(session.landingNode())), session.versions());
                return Cli.EXIT_DIAGNOSTIC;
            }
        };
        return new StartFlow(verb, server, commandLine.getOut(), commandLine.getErr(), this::prompter, terminal,
                reporting, this::workspaceFileOf);
    }

    /**
     * The workspace file that declares pipeline {@code id}, relative to the workspace, or null when no file
     * there declares it -- what a person is told still holds the old value after a start changed it.
     */
    private String workspaceFileOf(String id) {
        try {
            for (LocalDraft draft : collectDrafts(workdir, env)) {
                try {
                    if (new io.tapstate.core.dsl.DslParser().parse(draft.content())
                            instanceof io.tapstate.core.model.PipelineResource pipeline && pipeline.id().equals(id)) {
                        return draft.source();
                    }
                } catch (RuntimeException unreadable) {
                    // A file that does not parse names nothing here; apply is where it is reported.
                }
            }
        } catch (IOException | RuntimeException unreadable) {
            return null;
        }
        return null;
    }

    private int lifecycleOnline(String verb, String id, Boolean purgeState) {
        return render(drive(verb, id, purgeState));
    }

    /** The verb over the wire, unrendered, for a caller that has to read the refusal before showing it. */
    private LifecycleOutcome drive(String verb, String id, Boolean purgeState) {
        return withFailover(() ->
                controlPlane.lifecycle(session.landingNode(), session.credential(), id, verb, purgeState),
                o -> o instanceof LifecycleOutcome.Unreachable);
    }

    private int render(LifecycleOutcome outcome) {
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case LifecycleOutcome.Accepted accepted -> {
                out.println(accepted.pipelineId() + "  " + accepted.targetState().toLowerCase(Locale.ROOT));
                out.flush();
                yield Cli.EXIT_OK;
            }
            case LifecycleOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case LifecycleOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * {@code apply [path]} — reads every {@code *.tap.yml} under the path (default: the session workspace)
     * as raw drafts and applies them as one batch via the server, which re-parses and re-validates. Prints
     * one line per artifact naming how it changed (created / updated / unchanged). An empty or unreadable
     * path is a benign usage line; a coded server refusal (a validation failure is a {@code dsl.*} code)
     * renders its code and message.
     */
    private int applyOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String ifMatch = null;
        String operand = null;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("--if-match")) {
                if (i + 1 >= words.size()) {
                    return applyUsage("--if-match needs a hash");
                }
                ifMatch = words.get(++i);
            } else if (word.startsWith("-")) {
                return applyUsage("unknown option '" + word + "'");
            } else if (operand == null) {
                operand = word;
            } else {
                return applyUsage("unexpected operand '" + word + "'");
            }
        }
        Path target = operand != null ? workdir.resolve(operand).normalize() : workdir;
        List<LocalDraft> drafts;
        try {
            drafts = collectDrafts(target, env);
        } catch (IOException e) {
            err.println("apply: cannot read " + target + ": " + e.getMessage());
            err.flush();
            return Cli.EXIT_USAGE;
        } catch (DslException e) {
            // an unresolved reference is refused here, before anything is sent: the server would only see
            // a literal ${...} and take it for a real value
            return renderLocalRefusal(e);
        }
        if (drafts.isEmpty()) {
            err.println("apply: no *.tap.yml artifacts found in " + target);
            err.flush();
            return Cli.EXIT_USAGE;
        }
        if (ifMatch != null) {
            // One hash names one version. Over a batch there is no resource it could be describing, and
            // attaching it to one of them would leave the rest applied with no check at all — an edit
            // landing on resources the caller was not thinking about. Refused before anything is sent.
            if (drafts.size() != 1) {
                MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(
                        CliError.IF_MATCH_NEEDS_ONE_RESOURCE, Map.of("count", drafts.size()));
                err.println(Ansi.AUTO.string("@|bold,red error:|@") + " "
                        + CliError.IF_MATCH_NEEDS_ONE_RESOURCE.code());
                err.println("  " + rendered.message());
                if (rendered.solution() != null) {
                    err.println("  " + rendered.solution());
                }
                err.flush();
                return Cli.EXIT_DIAGNOSTIC;
            }
            LocalDraft only = drafts.get(0);
            drafts = List.of(new LocalDraft(only.source(), only.content(), ifMatch));
        }
        URI requestTarget = session.landingNode();
        ApplyOutcome outcome = applyDrafts(requestTarget, drafts);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case ApplyOutcome.Applied applied -> {
                for (ApplyOutcome.Item item : applied.items()) {
                    out.println(item.change().toLowerCase(Locale.ROOT) + "  " + item.kind() + "  " + item.id());
                }
                out.flush();
                renderApplyWarnings(applied.warnings());
                yield Cli.EXIT_OK;
            }
            case ApplyOutcome.Rejected rejected ->
                    renderRejection(rejected.code(), rejected.message(), rejected.params());
            case ApplyOutcome.Unreachable ignored -> reportRequestFailed(requestTarget);
        };
    }

    /**
     * {@code get <id>} — reads one artifact from the server (server-as-truth) and prints its canonical
     * form. A missing operand is a benign usage line; an id that resolves to nothing is a benign
     * "not found" line; a coded refusal renders its code and message.
     */
    private int getOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        if (words.size() < 2 || words.get(1).isBlank()) {
            err.println("get: missing operand (usage: get <id>)");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = words.get(1);
        GetOutcome outcome = withFailover(() ->
                controlPlane.get(session.landingNode(), session.credential(), id),
                o -> o instanceof GetOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case GetOutcome.Found found -> {
                String canonical = found.artifact().canonicalForm();
                out.println(canonical.stripTrailing());
                out.flush();
                if ("source".equals(found.artifact().kind())
                        && (canonical.contains("<redacted>") || canonical.equals("<redacted-source>"))) {
                    err.println("get: Source credentials were redacted; this output cannot be applied as-is. "
                            + "Use the Source API to retain saved credentials or provide complete settings.");
                    err.flush();
                }
                yield Cli.EXIT_OK;
            }
            case GetOutcome.Absent ignored -> {
                err.println("not found: " + id);
                err.flush();
                // asking for an artifact that is not there did not do what was asked, so it is not a
                // success -- a script reading only the status must not take an empty result for one
                yield Cli.EXIT_DIAGNOSTIC;
            }
            case GetOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case GetOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * {@code delete <id> [--if-match <hash>]} — removes one stored artifact of any kind, for good.
     *
     * <p>Without {@code --if-match} the verb reads the artifact first and removes the version it just
     * read. That is not the same as removing unconditionally: if the resource changes in between, the
     * server refuses rather than discarding an edit nobody here has seen. Supplying the flag pins a
     * version the caller already holds and skips the read.
     *
     * <p>{@code -o json|yaml} reports the removal as a document rather than a sentence, including the
     * precondition that was actually used — which the caller has no other way to learn when the verb
     * chose it. A refusal on those surfaces keeps the refusal's parameters, so a script can act on the
     * same facts the text surface turns into a next step. Every other way the verb can fail answers as
     * a document too, the implicit read's failures included: a machine surface that covers only some of
     * them is one nothing can parse against.
     *
     * <p>The removal itself is sent once, to the landing node, and is never re-sent elsewhere. Reads
     * here may be retried; this one may not, because a replay cannot tell its own first attempt's
     * success apart from the resource never having been there.
     */
    private int deleteOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String id = null;
        String ifMatch = null;
        OutputFormat format = OutputFormat.TEXT;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("--if-match")) {
                if (i + 1 >= words.size()) {
                    return deleteUsage("--if-match needs a hash");
                }
                ifMatch = words.get(++i);
            } else if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    return deleteUsage("-o needs a format");
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    return deleteUsage("unknown output format '" + words.get(i) + "'");
                }
                format = chosen;
            } else if (word.startsWith("-")) {
                return deleteUsage("unknown option '" + word + "'");
            } else if (id == null) {
                id = word;
            } else {
                return deleteUsage("unexpected operand '" + word + "'");
            }
        }
        if (id == null || id.isBlank()) {
            return deleteUsage("missing operand");
        }
        final String target = id;

        String kind = null;
        if (ifMatch == null) {
            GetOutcome read = withFailover(() ->
                    controlPlane.get(session.landingNode(), session.credential(), target),
                    o -> o instanceof GetOutcome.Unreachable);
            switch (read) {
                case GetOutcome.Found found -> {
                    // Taken from the response, not recomputed from the canonical form beside it: the
                    // hash is over the resource's structure, so these bytes cannot produce it.
                    ifMatch = found.artifact().contentHash();
                    kind = found.artifact().kind();
                }
                case GetOutcome.Absent ignored -> {
                    if (format != OutputFormat.TEXT) {
                        return renderDeleteErrorDocument(format, io.tapstate.core.common.ArtifactErrorDefinitions.NOT_FOUND.code(),
                                "no artifact with id '" + target + "' is stored");
                    }
                    err.println("not found: " + target);
                    err.flush();
                    return Cli.EXIT_DIAGNOSTIC;
                }
                case GetOutcome.Rejected rejected -> {
                    if (format != OutputFormat.TEXT) {
                        return renderDeleteErrorDocument(format, rejected.code(), rejected.message());
                    }
                    return renderRejection(rejected.code(), rejected.message());
                }
                case GetOutcome.Unreachable ignored -> {
                    if (format != OutputFormat.TEXT) {
                        return renderDeleteErrorDocument(format, null, "the server is unreachable");
                    }
                    return reportRequestFailed();
                }
            }
        }

        String hash = ifMatch;
        String removedKind = kind;
        OutputFormat chosenFormat = format;
        // The removal is sent once and never re-sent. Failing over replays it on another member, and a
        // replay that follows a first attempt which landed but whose answer was lost comes back
        // `artifact.not-found` — reporting the removal as failed at the exact moment it succeeded, and
        // taking a scripted teardown down with it on the non-zero exit. A read may be retried freely;
        // this is not one.
        DeleteOutcome outcome =
                controlPlane.delete(session.landingNode(), session.credential(), target, hash);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case DeleteOutcome.Removed removed -> {
                if (chosenFormat == OutputFormat.TEXT) {
                    out.println("deleted " + (removedKind == null ? "" : removedKind + "  ") + removed.id());
                } else {
                    Map<String, Object> document = new LinkedHashMap<>();
                    document.put("id", removed.id());
                    putIfPresent(document, "kind", removedKind);
                    document.put("removed", true);
                    document.put("expectedContentHash", hash);
                    out.println(chosenFormat == OutputFormat.JSON
                            ? JsonOut.write(document) : YamlOut.write(document));
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case DeleteOutcome.Rejected rejected -> renderDeleteRefusal(rejected, chosenFormat, target);
            case DeleteOutcome.Unreachable ignored -> reportUnresolvedRemoval(target, chosenFormat);
        };
    }

    /**
     * Reports a removal that got no answer. Nothing was retried, so whether it was applied is genuinely
     * unknown, and the report says so rather than picking one of the two and sounding certain: a reply
     * that never arrived is not evidence the request never landed. Reading the artifact settles it,
     * which is why the next step is named here.
     */
    private int reportUnresolvedRemoval(String target, OutputFormat format) {
        String message = "no answer from " + hostPort(session.landingNode())
                + "; the removal of '" + target + "' may or may not have been applied";
        if (format != OutputFormat.TEXT) {
            return renderDeleteErrorDocument(format, null, message);
        }
        PrintWriter err = commandLine.getErr();
        err.println("request failed: " + message);
        err.println("  run `get " + target + "` to find out whether it is gone.");
        err.flush();
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * Writes one delete failure as a machine document on the surface the caller asked for. Every way
     * this verb can fail answers in the same shape — the implicit pre-read's failures included, since
     * that read is an implementation detail of the verb rather than a separate command the caller
     * chose. A {@code -o json} contract that holds for the refusals and not for the rest is one a
     * script cannot rely on at all.
     */
    private int renderDeleteErrorDocument(OutputFormat format, String code, String message) {
        PrintWriter out = commandLine.getOut();
        Map<String, Object> document = errorDocument(code, message);
        out.println(format == OutputFormat.JSON ? JsonOut.write(document) : YamlOut.write(document));
        out.flush();
        return Cli.EXIT_DIAGNOSTIC;
    }

    private int applyUsage(String reason) {
        PrintWriter err = commandLine.getErr();
        err.println("apply: " + reason + " (usage: apply [<path>] [--if-match <hash>])");
        err.flush();
        return Cli.EXIT_USAGE;
    }

    private int deleteUsage(String reason) {
        PrintWriter err = commandLine.getErr();
        err.println("delete: " + reason
                + " (usage: delete <id> [--if-match <hash>] [-o text|json|yaml])");
        err.flush();
        return Cli.EXIT_USAGE;
    }

    /**
     * Renders a refused removal, following the coded message with the next step the refusal's own
     * parameters name. Both grounds are acted on, not merely reported: what is still referencing the
     * resource, and what state the pipeline is really in — neither of which the caller can be expected
     * to work out from the code alone, and neither of which this verb does anything about on its own.
     */
    private int renderDeleteRefusal(DeleteOutcome.Rejected rejected, OutputFormat format, String target) {
        if (format != OutputFormat.TEXT) {
            // The machine surfaces carry the parameters too, not just the code and message. They are what
            // the text surface below turns into the next step, so dropping them would leave a script with
            // strictly less to act on than a person reading the same refusal.
            Map<String, Object> error = errorObject(rejected.code(), rejected.message());
            if (!rejected.params().isEmpty()) {
                error.put("params", new LinkedHashMap<>(rejected.params()));
            }
            Map<String, Object> document = new LinkedHashMap<>();
            document.put("error", error);
            PrintWriter out = commandLine.getOut();
            out.println(format == OutputFormat.JSON ? JsonOut.write(document) : YamlOut.write(document));
            out.flush();
            return Cli.EXIT_DIAGNOSTIC;
        }
        int status = renderRejection(rejected.code(), rejected.message(), rejected.params());
        PrintWriter err = commandLine.getErr();
        switch (rejected.code()) {
            case "TS0240004", "artifact.in-use" -> {
                Object referrers = rejected.params().get("referrers");
                if (referrers != null) {
                    err.println("  still referenced by: " + renderReferrers(referrers));
                    err.println("  remove those first, or keep this resource.");
                }
            }
            case "TS0240005", "artifact.pipeline-not-stopped" -> {
                Object actual = rejected.params().get("actual");
                Object desired = rejected.params().get("desired");
                if (actual != null || desired != null) {
                    err.println("  pipeline state: actual=" + actual + ", desired=" + desired);
                    // The id comes from what was typed, not from the refusal: this line is a command
                    // meant to be pasted, and a refusal that names no id would otherwise render one
                    // that cannot run.
                    err.println("  run `stop " + rejected.params().getOrDefault("id", target)
                            + "` and wait for it to settle.");
                }
            }
            case "TS0240003", "artifact.version-conflict" ->
                    err.println("  it changed since you read it; read it again and redo the removal.");
            case "TS0240006", "artifact.reclaim-incomplete" -> {
                // Not a refusal: the resource is gone. Saying "retry" here — the next step every other
                // branch implies — sends the operator at a removal that can now only answer not-found,
                // and the residue that does need clearing goes unmentioned.
                err.println("  the removal stands: '" + target + "' is gone. Do not retry it.");
                Object residue = rejected.params().get("residue");
                if (residue != null) {
                    err.println("  left behind, clear by hand: " + renderReferrers(residue));
                }
                if ("pipeline-live".equals(String.valueOf(rejected.params().get(REASON_PARAM)))) {
                    // Nothing was cleared here on purpose, and clearing it by hand while the job runs
                    // would discard the fencing epoch that keeps it from colliding with a later
                    // pipeline under the same id. Stopping comes first.
                    err.println("  it was started again while the removal ran: `stop " + target
                            + "` first, or its job keeps running with no artifact.");
                }
            }
            default -> {
                // Every other refusal is fully said by its own rendered message.
            }
        }
        err.flush();
        return status;
    }

    private static String renderReferrers(Object referrers) {
        if (referrers instanceof List<?> rows) {
            return rows.stream().map(String::valueOf).collect(Collectors.joining(", "));
        }
        return String.valueOf(referrers);
    }

    /**
     * {@code ls [kind]} — lists the artifacts the server holds, optionally filtered by kind (the connected
     * counterpart of the offline workspace browser). Prints {@code kind  id} per artifact, or a benign
     * "no resources" line when the store is empty; a coded refusal renders its code and message.
     */
    private int lsOnline(List<String> words) {
        String kind = words.size() > 1 ? words.get(1) : null;
        ListOutcome outcome = withFailover(() ->
                controlPlane.list(session.landingNode(), session.credential(), kind),
                o -> o instanceof ListOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case ListOutcome.Listed listed -> {
                if (listed.artifacts().isEmpty()) {
                    out.println("no resources");
                } else {
                    for (RemoteArtifact artifact : listed.artifacts()) {
                        out.println(artifact.kind() + "  " + artifact.id()
                                + (artifact.readable() ? "" : "  (unreadable)"));
                    }
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case ListOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case ListOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * {@code test <id> [-o text|json|yaml]} — tests a stored connection. It reads the connection from the
     * server first (server-as-truth), parses the connector and connection config it holds, then posts the
     * connection test and renders the report the connector returned. A missing operand or an unknown option
     * is a benign usage line; an id that resolves to nothing is a benign "not found"; an id that is not a
     * source connection is a benign "not a testable connection"; a coded refusal renders its code and
     * message. A failed connection is still a rendered report (the test ran), not an error.
     */
    private int testOnline(List<String> words) {
        IdAndFormat parsed = parseIdAndFormat("test", words);
        if (parsed == null) {
            return Cli.EXIT_USAGE;
        }
        SourceResource source = fetchSourceConnection("test", parsed.id(), "testable");
        if (source == null) {
            return Cli.EXIT_DIAGNOSTIC;
        }

        OutputFormat chosen = parsed.format();
        ConnectionTestOutcome outcome = testConnectionFor(parsed.id(), source.connector(), source.config());
        return switch (outcome) {
            case ConnectionTestOutcome.Tested tested -> {
                renderReport(tested.report(), chosen);
                yield reportStatus(tested.report());
            }
            case ConnectionTestOutcome.Rejected rejected -> renderConnectionRejection(
                    rejected.code(), rejected.message(), rejected.params(), rejected.diagnostic(), chosen);
            case ConnectionTestOutcome.TimedOut ignored -> reportRequestTimedOut();
            case ConnectionTestOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * Reads the stored connection a probing verb targets and obtains its redacted probe settings from
     * the dedicated Source API. The server restores saved credentials internally; generic artifact
     * reads do not contain any config. Reports why it cannot be probed
     * and returns {@code null}: a benign "not found" for a missing id, a benign "not a {adjective}
     * connection" for a non-source kind (using the reliable stored kind, without parsing a body that is
     * not a connection at all), and a benign "cannot read" for a stored body that no longer parses to a
     * source — a diagnosable state, not a crash.
     */
    private SourceResource fetchSourceConnection(String verb, String connectionId, String adjective) {
        PrintWriter err = commandLine.getErr();
        GetOutcome got = withFailover(() ->
                controlPlane.get(session.landingNode(), session.credential(), connectionId),
                o -> o instanceof GetOutcome.Unreachable);
        if (!(got instanceof GetOutcome.Found found)) {
            switch (got) {
                case GetOutcome.Absent ignored -> {
                    err.println("not found: " + connectionId);
                    err.flush();
                }
                case GetOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
                case GetOutcome.Unreachable ignored -> reportRequestFailed();
                case GetOutcome.Found ignored -> { }   // handled by the outer guard; unreachable here
            }
            return null;
        }
        if (!found.artifact().kind().equals("source")) {
            err.println(verb + ": '" + connectionId + "' is a " + found.artifact().kind()
                    + ", not a " + adjective + " connection");
            err.flush();
            return null;
        }
        Resource resource;
        try {
            resource = new DslParser().parse(found.artifact().canonicalForm());
        } catch (RuntimeException malformed) {
            err.println(verb + ": cannot read connection '" + connectionId + "'");
            err.flush();
            return null;
        }
        if (!(resource instanceof SourceResource source)) {
            // the stored kind claimed source but the body did not parse to one — treat as unreadable
            err.println(verb + ": cannot read connection '" + connectionId + "'");
            err.flush();
            return null;
        }
        ConnectionSettingsOutcome settings = withFailover(() ->
                controlPlane.connectionSettings(session.landingNode(), session.credential(), connectionId),
                value -> value instanceof ConnectionSettingsOutcome.Unreachable);
        return switch (settings) {
            case ConnectionSettingsOutcome.Found current -> new SourceResource(
                    source.id(), source.metadata(), current.connector(), current.settings(),
                    source.mode(), source.tables(), source.srs(), source.experimental());
            case ConnectionSettingsOutcome.Absent ignored -> {
                err.println("not found: " + connectionId);
                err.flush();
                yield null;
            }
            case ConnectionSettingsOutcome.Rejected rejected -> {
                renderRejection(rejected.code(), rejected.message());
                yield null;
            }
            case ConnectionSettingsOutcome.Unreachable ignored -> {
                reportRequestFailed();
                yield null;
            }
        };
    }

    /**
     * {@code discover-schema <id> [-o text|json|yaml]} — discovers a stored connection's source model. It
     * reads the connection from the server first, obtains redacted settings from the dedicated Source
     * API, then posts the discovery and renders the discovered tables. A missing operand or an
     * unknown option is a benign usage line; an id that resolves to nothing is a benign "not found"; an id
     * that is not a source connection is a benign "not a discoverable connection"; a coded refusal renders
     * its code and message.
     */
    private int discoverSchemaOnline(List<String> words) {
        IdAndFormat parsed = parseIdAndFormat("discover-schema", words);
        if (parsed == null) {
            return Cli.EXIT_USAGE;
        }
        SourceResource source = fetchSourceConnection("discover-schema", parsed.id(), "discoverable");
        if (source == null) {
            return Cli.EXIT_DIAGNOSTIC;
        }

        ConnectionDiscoverSchemaOutcome outcome = discoverSchemaFor(parsed.id(), source.connector(), source.config());
        return switch (outcome) {
            case ConnectionDiscoverSchemaOutcome.Discovered discovered -> {
                renderSchema(discovered.schema(), parsed.format());
                yield Cli.EXIT_OK;
            }
            case ConnectionDiscoverSchemaOutcome.Rejected rejected ->
                    renderRejection(rejected.code(), rejected.message());
            case ConnectionDiscoverSchemaOutcome.TimedOut ignored -> reportRequestTimedOut();
            case ConnectionDiscoverSchemaOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * {@code schema <id> [table] [-o text|json|yaml]} — reads a connection's latest discovered source model
     * and renders it (the read peer of {@code discover-schema}, no discovery run). With a table operand the
     * view narrows to that table — a presentation-side projection of the full stored model, not a separate
     * server call; a table not in the model is a benign line naming the miss. A connection that has never
     * been discovered is a benign "not discovered yet" line; a coded refusal renders its code and message.
     */
    private int schemaOnline(List<String> words) {
        IdTableAndFormat parsed = parseIdTableAndFormat(words);
        if (parsed == null) {
            return Cli.EXIT_USAGE;
        }
        final String connectionId = parsed.id();
        ConnectionSchemaOutcome outcome = readSchema(connectionId);
        return switch (outcome) {
            case ConnectionSchemaOutcome.Found found -> {
                ConnectionSchema schema = found.schema();
                if (parsed.table() != null) {
                    ConnectionSchema narrowed = filterToTable(schema, parsed.table());
                    if (narrowed == null) {
                        PrintWriter err = commandLine.getErr();
                        err.println("schema: '" + parsed.table() + "' is not in the discovered model of '"
                                + connectionId + "' (tables: " + tableNames(schema) + ")");
                        err.flush();
                        yield Cli.EXIT_DIAGNOSTIC;
                    }
                    schema = narrowed;
                }
                renderSchema(schema, parsed.format());
                yield Cli.EXIT_OK;
            }
            case ConnectionSchemaOutcome.Absent ignored -> {
                PrintWriter err = commandLine.getErr();
                err.println("schema: '" + connectionId + "' has not been discovered yet");
                err.flush();
                yield Cli.EXIT_DIAGNOSTIC;
            }
            case ConnectionSchemaOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case ConnectionSchemaOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /** The model narrowed to one table by exact name, or {@code null} when the model has no such table. */
    private static ConnectionSchema filterToTable(ConnectionSchema schema, String table) {
        List<ConnectionSchema.Table> match = schema.tables().stream()
                .filter(t -> t.name().equals(table))
                .toList();
        return match.isEmpty()
                ? null
                : new ConnectionSchema(schema.connectionId(), schema.connectorId(), match, schema.discoveredAt());
    }

    /** The model's table names joined for a diagnostic line. */
    private static String tableNames(ConnectionSchema schema) {
        return schema.tables().stream().map(ConnectionSchema.Table::name)
                .reduce((a, b) -> a + ", " + b).orElse("none");
    }

    /**
     * {@code test-result <id> [-o text|json|yaml]} — reads a connection's latest stored test result and
     * renders it (the read peer of {@code test}, no probe run). A missing operand or an unknown option is a
     * benign usage line; a connection that has never been tested is a benign "not tested yet" line; a coded
     * refusal renders its code and message. The rendered report is the last test's — its outcome may itself
     * be a failure, which is a valid result to read back, not an error.
     */
    private int testResultOnline(List<String> words) {
        IdAndFormat parsed = parseIdAndFormat("test-result", words);
        if (parsed == null) {
            return Cli.EXIT_USAGE;
        }
        final String connectionId = parsed.id();
        ConnectionTestResultOutcome outcome = withFailover(() ->
                controlPlane.testResult(session.landingNode(), session.credential(), connectionId),
                o -> o instanceof ConnectionTestResultOutcome.Unreachable);
        return switch (outcome) {
            case ConnectionTestResultOutcome.Found found -> {
                renderReport(found.report(), parsed.format());
                yield reportStatus(found.report());
            }
            case ConnectionTestResultOutcome.Absent ignored -> {
                PrintWriter err = commandLine.getErr();
                err.println("test-result: '" + connectionId + "' has not been tested yet");
                err.flush();
                yield Cli.EXIT_DIAGNOSTIC;
            }
            case ConnectionTestResultOutcome.Rejected rejected -> renderConnectionRejection(
                    rejected.code(), rejected.message(), rejected.params(), rejected.diagnostic(), parsed.format());
            case ConnectionTestResultOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * {@code register <path|connector-id> [-o text|json|yaml]} — registers a connector artifact with the
     * server. An existing file uploads that one jar; an existing directory uploads every {@code *.jar}
     * directly under it as a batch. An exact published connector id downloads its release asset and uploads
     * those bytes. Local paths win over ids so a file named {@code oracle} keeps its ordinary meaning. The
     * server introspects each artifact and stores it content-hash idempotently, then reports what was
     * registered (newly, or an already-registered no-op). A missing operand or unknown option is a benign
     * usage line; an unreadable path is a benign "cannot read" line; a download failure or coded server
     * refusal renders its code and message, and on the machine surfaces an {@code {"error":{...}}} document.
     */
    private int registerOnline(List<String> words) {
        PathAndFormat parsed = parsePathAndFormat(words);
        if (parsed == null) {
            return Cli.EXIT_USAGE;
        }
        Path artifactPath = workdir.resolve(parsed.path()).normalize();
        if (Files.isDirectory(artifactPath)) {
            return registerDirectory(artifactPath, parsed.format());
        }
        PrintWriter err = commandLine.getErr();
        boolean catalogCandidate = !Files.exists(artifactPath)
                && !parsed.path().toLowerCase(Locale.ROOT).endsWith(".jar");
        if (catalogCandidate) {
            var installed = controlPlane.downloadConnector(session.landingNode(), session.credential(), parsed.path());
            if (installed.isPresent()) return renderRegistrationOutcome(installed.get(), parsed.format());
        }
        boolean publishedId = catalogCandidate && PublishedConnectorArtifacts.contains(parsed.path());
        byte[] artifact;
        String artifactName;
        if (publishedId) {
            URI source;
            try {
                source = PublishedConnectorArtifacts.artifact(parsed.path(), env);
                artifactName = PublishedConnectorArtifacts.jarName(parsed.path());
                echoDownloading(artifactName, source, parsed.format());
                artifact = PublishedConnectorArtifacts.download(parsed.path(), source, connectorFetcher);
            } catch (IOException | IllegalArgumentException failed) {
                return renderDownloadFailure(parsed.path(), failed, parsed.format());
            }
        } else {
            try {
                artifact = Files.readAllBytes(artifactPath);
            } catch (IOException e) {
                err.println("register: cannot read " + artifactPath + ": " + e.getMessage());
                err.flush();
                return Cli.EXIT_USAGE;
            }
            artifactName = artifactPath.getFileName().toString();
        }
        echoUploading(artifactName, artifact.length, parsed.format());
        ConnectorRegisterOutcome outcome = withFailover(() -> controlPlane.register(
                session.landingNode(), session.credential(), artifact),
                o -> o instanceof ConnectorRegisterOutcome.Unreachable);
        return renderRegistrationOutcome(outcome, parsed.format());
    }

    private int renderRegistrationOutcome(ConnectorRegisterOutcome outcome, OutputFormat format) {
        return switch (outcome) {
            case ConnectorRegisterOutcome.Registered registered -> {
                renderRegistered(registered.connector(), format);
                yield Cli.EXIT_OK;
            }
            case ConnectorRegisterOutcome.Rejected rejected -> {
                renderRegisterRejection(rejected.code(), rejected.message(), format);
                yield Cli.EXIT_DIAGNOSTIC;
            }
            case ConnectorRegisterOutcome.TimedOut ignored -> reportRequestTimedOut();
            case ConnectorRegisterOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * Parses {@code <path|connector-id> [-o text|json|yaml]} for the register verb, printing its usage line
     * to err and returning {@code null} on any error. The single positional operand is a local artifact path
     * or an exact id with an asset on the connector release.
     */
    private PathAndFormat parsePathAndFormat(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String path = null;
        OutputFormat format = OutputFormat.TEXT;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    err.println("register: " + word + " needs a format (text|json|yaml)");
                    err.flush();
                    return null;
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    err.println("register: unknown output format '" + words.get(i) + "' (expected text|json|yaml)");
                    err.flush();
                    return null;
                }
                format = chosen;
            } else if (word.startsWith("-")) {
                err.println("register: unknown option " + word);
                err.flush();
                return null;
            } else if (path == null) {
                path = word;
            } else {
                err.println("register: too many operands (usage: register <path|connector-id> [-o text|json|yaml])");
                err.flush();
                return null;
            }
        }
        if (path == null || path.isBlank()) {
            err.println("register: missing operand (usage: register <path|connector-id> [-o text|json|yaml])");
            err.flush();
            return null;
        }
        return new PathAndFormat(path, format);
    }

    /** The parsed operands of the register verb: the local artifact path and the chosen output format. */
    private record PathAndFormat(String path, OutputFormat format) {
    }

    /** Renders a connector registration on the chosen surface: a human line, or the structured machine form. */
    private void renderRegistered(RegisteredConnector connector, OutputFormat format) {
        PrintWriter out = commandLine.getOut();
        switch (format) {
            case TEXT -> out.println(registeredHeadline(connector));
            case JSON -> out.println(JsonOut.write(registeredMap(connector)));
            case YAML -> out.println(YamlOut.write(registeredMap(connector)));
        }
        out.flush();
    }

    /** The human line: whether the artifact was newly registered or already present, then its id and hash. */
    private static String registeredHeadline(RegisteredConnector connector) {
        String state = connector.newlyRegistered() ? "registered" : "already registered";
        return state + "  " + connector.connectorId() + "  " + connector.contentHash();
    }

    /** The registration as an ordered tree for the machine surfaces, omitting a null PDK API version. */
    private static Map<String, Object> registeredMap(RegisteredConnector connector) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("connectorId", connector.connectorId());
        map.put("contentHash", connector.contentHash());
        putIfPresent(map, "pdkApiVersion", connector.pdkApiVersion());
        map.put("newlyRegistered", connector.newlyRegistered());
        return map;
    }

    /**
     * Renders a coded server refusal of a registration on the chosen surface. Text keeps the shared human
     * diagnostic (the {@code code} then the message, to err); the machine surfaces emit a structured
     * {@code {"error":{"code","message"}}} document to out, so {@code register -o json|yaml} stays
     * parseable even when the server refuses the artifact.
     */
    private void renderRegisterRejection(String code, String message, OutputFormat format) {
        if (format == OutputFormat.TEXT) {
            renderRejection(code, message);
            return;
        }
        PrintWriter out = commandLine.getOut();
        Map<String, Object> document = errorDocument(code, message);
        out.println(format == OutputFormat.JSON ? JsonOut.write(document) : YamlOut.write(document));
        out.flush();
    }

    /** A coded refusal wrapped as a machine document: {@code {"error":{code?,message}}}. */
    private static Map<String, Object> errorDocument(String code, String message) {
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("error", errorObject(code, message));
        return document;
    }

    /** The inner error object for the machine surfaces: the code (when present) then the message. */
    private static Map<String, Object> errorObject(String code, String message) {
        Map<String, Object> error = new LinkedHashMap<>();
        putIfPresent(error, "code", code == null || code.isBlank() ? null : code);
        error.put("message", message);
        return error;
    }

    /**
     * Registers every {@code *.jar} directly under a directory: a case-insensitive, non-recursive scan in
     * filename order, uploading each artifact and collecting a per-artifact outcome. The batch stops early
     * once the server is unreachable (there is no point uploading the rest). The collected outcomes render
     * as a human report, or on the machine surfaces as an {@code {"artifacts":[...],"summary":{...}}} document.
     */
    private int registerDirectory(Path directory, OutputFormat format) {
        List<Path> jars;
        try (var entries = Files.list(directory)) {
            jars = entries.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".jar"))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            PrintWriter err = commandLine.getErr();
            err.println("register: cannot read " + directory + ": " + e.getMessage());
            err.flush();
            return Cli.EXIT_USAGE;
        }
        List<BatchEntry> outcomes = new ArrayList<>();
        for (Path jar : jars) {
            String name = jar.getFileName().toString();
            byte[] read;
            try {
                read = Files.readAllBytes(jar);
            } catch (IOException e) {
                outcomes.add(new BatchEntry.Unreadable(name, e.getMessage()));
                continue;   // one unreadable jar does not abort the rest of the batch
            }
            byte[] artifact = read;
            echoUploading(name, artifact.length, format);
            ConnectorRegisterOutcome outcome = withFailover(
                    () -> controlPlane.register(session.landingNode(), session.credential(), artifact),
                    o -> o instanceof ConnectorRegisterOutcome.Unreachable);
            outcomes.add(new BatchEntry.Attempted(name, outcome,
                    outcome instanceof ConnectorRegisterOutcome.TimedOut ? hostPort(session.landingNode()) : null));
            if (outcome instanceof ConnectorRegisterOutcome.Unreachable) {
                break;   // failover found no healthy member; the server is gone, so stop uploading the rest
            }
        }
        renderBatch(directory, outcomes, jars.size(), format);
        // A batch is only a success if nothing in it failed. Reporting the failures and still exiting 0
        // would let a script register a directory, have half of it refused, and read that as done.
        BatchCounts counts = BatchCounts.of(outcomes);
        boolean anyFailed = counts.rejected() + counts.timedOut() + counts.unreachable()
                + counts.unreadable() > 0;
        return anyFailed ? Cli.EXIT_DIAGNOSTIC : Cli.EXIT_OK;
    }

    /** One artifact's place in a directory batch: uploaded (with the server's outcome) or unreadable locally. */
    private sealed interface BatchEntry {
        String artifact();

        record Attempted(String artifact, ConnectorRegisterOutcome outcome, String timeoutServer) implements BatchEntry {
        }

        record Unreadable(String artifact, String message) implements BatchEntry {
        }
    }

    /** The counts closing a batch report: newly registered, no-ops, coded refusals, unreachable, unreadable. */
    private record BatchCounts(int registered, int alreadyRegistered, int rejected, int timedOut, int unreachable, int unreadable) {
        static BatchCounts of(List<BatchEntry> outcomes) {
            int registered = 0;
            int alreadyRegistered = 0;
            int rejected = 0;
            int timedOut = 0;
            int unreachable = 0;
            int unreadable = 0;
            for (BatchEntry entry : outcomes) {
                switch (entry) {
                    case BatchEntry.Unreadable ignored -> unreadable++;
                    case BatchEntry.Attempted attempted -> {
                        switch (attempted.outcome()) {
                            case ConnectorRegisterOutcome.Registered r -> {
                                if (r.connector().newlyRegistered()) {
                                    registered++;
                                } else {
                                    alreadyRegistered++;
                                }
                            }
                            case ConnectorRegisterOutcome.Rejected ignored -> rejected++;
                            case ConnectorRegisterOutcome.TimedOut ignored -> timedOut++;
                            case ConnectorRegisterOutcome.Unreachable ignored -> unreachable++;
                        }
                    }
                }
            }
            return new BatchCounts(registered, alreadyRegistered, rejected, timedOut, unreachable, unreadable);
        }
    }

    /** Renders a directory batch on the chosen surface: a human report, or a machine artifacts/summary document. */
    private void renderBatch(Path directory, List<BatchEntry> outcomes, int scanned, OutputFormat format) {
        if (format == OutputFormat.TEXT) {
            renderBatchText(directory, outcomes, scanned);
            return;
        }
        PrintWriter out = commandLine.getOut();
        Map<String, Object> document = batchDocument(outcomes, scanned);
        out.println(format == OutputFormat.JSON ? JsonOut.write(document) : YamlOut.write(document));
        out.flush();
    }

    /** The human batch report: one line per artifact then a counts summary; an empty scan says so plainly. */
    private void renderBatchText(Path directory, List<BatchEntry> outcomes, int scanned) {
        PrintWriter out = commandLine.getOut();
        if (scanned == 0) {
            out.println("no connector jars found in " + directory);
            out.flush();
            return;
        }
        for (BatchEntry entry : outcomes) {
            out.println(batchLine(entry));
        }
        out.println(batchSummary(outcomes, scanned));
        out.flush();
    }

    /** One human report line for an artifact: its state and identity, its coded refusal, unreachable, or unreadable. */
    private static String batchLine(BatchEntry entry) {
        return switch (entry) {
            case BatchEntry.Unreadable unreadable -> unreadable.artifact() + "  error: cannot read  " + unreadable.message();
            case BatchEntry.Attempted attempted -> attempted.artifact() + "  " + attemptedLine(attempted.outcome());
        };
    }

    /** The state portion of a human batch line for an uploaded artifact. */
    private static String attemptedLine(ConnectorRegisterOutcome outcome) {
        return switch (outcome) {
            case ConnectorRegisterOutcome.Registered registered -> (registered.connector().newlyRegistered() ? "registered" : "already registered")
                    + "  " + registered.connector().connectorId() + "  " + registered.connector().contentHash();
            case ConnectorRegisterOutcome.Rejected rejected -> "error: " + rejected.code() + "  " + rejected.message();
            case ConnectorRegisterOutcome.TimedOut ignored -> "timed out";
            case ConnectorRegisterOutcome.Unreachable ignored -> "unreachable";
        };
    }

    /** The counts line closing a batch report: how many jars were attempted of those scanned, then a breakdown. */
    private static String batchSummary(List<BatchEntry> outcomes, int scanned) {
        BatchCounts counts = BatchCounts.of(outcomes);
        int notAttempted = scanned - outcomes.size();
        StringBuilder summary = new StringBuilder();
        if (notAttempted > 0) {
            summary.append(outcomes.size()).append(" of ").append(scanned).append(" artifacts attempted: ");
        } else {
            summary.append(scanned).append(" artifacts: ");
        }
        summary.append(counts.registered()).append(" registered, ")
                .append(counts.alreadyRegistered()).append(" no-op, ")
                .append(counts.rejected()).append(" rejected");
        if (counts.unreadable() > 0) {
            summary.append(", ").append(counts.unreadable()).append(" unreadable");
        }
        if (counts.timedOut() > 0) {
            summary.append(", ").append(counts.timedOut()).append(" timed out");
        }
        if (counts.unreachable() > 0) {
            summary.append(", ").append(counts.unreachable()).append(" unreachable");
        }
        if (notAttempted > 0) {
            summary.append("; ").append(notAttempted).append(" not attempted");
        }
        return summary.toString();
    }

    /** A directory batch as a machine document: an ordered {@code artifacts} array and a counts {@code summary}. */
    private static Map<String, Object> batchDocument(List<BatchEntry> outcomes, int scanned) {
        List<Object> artifacts = new ArrayList<>();
        for (BatchEntry entry : outcomes) {
            artifacts.add(batchRow(entry));
        }
        BatchCounts counts = BatchCounts.of(outcomes);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("total", scanned);
        summary.put("attempted", outcomes.size());
        summary.put("registered", counts.registered());
        summary.put("alreadyRegistered", counts.alreadyRegistered());
        summary.put("rejected", counts.rejected());
        if (counts.unreadable() > 0) {
            summary.put("unreadable", counts.unreadable());
        }
        if (counts.timedOut() > 0) {
            summary.put("timedOut", counts.timedOut());
        }
        if (counts.unreachable() > 0) {
            summary.put("unreachable", counts.unreachable());
        }
        int notAttempted = scanned - outcomes.size();
        if (notAttempted > 0) {
            summary.put("notAttempted", notAttempted);
        }
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("artifacts", artifacts);
        document.put("summary", summary);
        return document;
    }

    /** One artifact row for the machine batch document: the registration fields, or an {@code error} object. */
    private static Map<String, Object> batchRow(BatchEntry entry) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("artifact", entry.artifact());
        switch (entry) {
            case BatchEntry.Unreadable unreadable -> row.put("error", errorObject(null, "cannot read: " + unreadable.message()));
            case BatchEntry.Attempted attempted -> {
                switch (attempted.outcome()) {
                    case ConnectorRegisterOutcome.Registered registered -> {
                        RegisteredConnector connector = registered.connector();
                        row.put("connectorId", connector.connectorId());
                        row.put("contentHash", connector.contentHash());
                        putIfPresent(row, "pdkApiVersion", connector.pdkApiVersion());
                        row.put("newlyRegistered", connector.newlyRegistered());
                    }
                    case ConnectorRegisterOutcome.Rejected rejected -> row.put("error", errorObject(rejected.code(), rejected.message()));
                    case ConnectorRegisterOutcome.TimedOut ignored -> row.put("error", errorObject(CliError.REQUEST_TIMED_OUT.code(), MessageCatalog.bundled().render(
                            CliError.REQUEST_TIMED_OUT, Map.of(SERVER_PARAM, attempted.timeoutServer())).message()));
                    case ConnectorRegisterOutcome.Unreachable ignored -> row.put("error", errorObject(null, "the server is unreachable"));
                }
            }
        }
        return row;
    }

    /** In the human surface, announces an upload before it starts (name and size), so a large or bulk upload shows progress; the machine surfaces stay silent so their document is not polluted. */
    private void echoUploading(String artifact, long bytes, OutputFormat format) {
        if (format != OutputFormat.TEXT) {
            return;
        }
        PrintWriter err = commandLine.getErr();
        err.println("uploading " + artifact + " (" + humanSize(bytes) + ")");
        err.flush();
    }

    /** Announces the network read on the human surface; machine output remains one parseable document. */
    private void echoDownloading(String artifact, URI source, OutputFormat format) {
        if (format != OutputFormat.TEXT) {
            return;
        }
        PrintWriter err = commandLine.getErr();
        err.println("downloading " + artifact + " from " + source.getHost());
        err.flush();
    }

    /** Renders a local release-fetch failure with the same structured contract as a server refusal. */
    private int renderDownloadFailure(String connector, Exception failure, OutputFormat format) {
        String reason = failure.getMessage() == null || failure.getMessage().isBlank()
                ? failure.getClass().getSimpleName() : failure.getMessage();
        Map<String, Object> params = Map.of("connector", connector, REASON_PARAM, reason);
        MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(CliError.CONNECTOR_DOWNLOAD_FAILED, params);
        if (format == OutputFormat.TEXT) {
            return renderRejection(CliError.CONNECTOR_DOWNLOAD_FAILED.code(), rendered.message(), params);
        }
        renderRegisterRejection(CliError.CONNECTOR_DOWNLOAD_FAILED.code(), rendered.message(), format);
        return Cli.EXIT_DIAGNOSTIC;
    }

    /** A short human byte size: {@code B} under a kibibyte, else one decimal in {@code KB}/{@code MB}/{@code GB}/{@code TB}. */
    private static String humanSize(long bytes) {
        if (bytes < 1024) {
            return bytes + " B";
        }
        String[] units = {"KB", "MB", "GB", "TB"};
        double size = bytes;
        int unit = -1;
        do {
            size /= 1024;
            unit++;
        } while (size >= 1024 && unit < units.length - 1);
        return String.format(Locale.ROOT, "%.1f %s", size, units[unit]);
    }

    /** Both cluster views use the same versioned topology response. */
    private int clusterOnline(List<String> words) {
        String view = words.size() > 1 && !words.get(1).startsWith("-") ? words.get(1) : null;
        List<String> options = words;
        if (view != null) {
            if (!view.equals("members") && !view.equals("status")) {
                commandLine.getErr().println("usage: cluster [members|status] [-o text|json|yaml]");
                commandLine.getErr().flush();
                return Cli.EXIT_USAGE;
            }
            options = new ArrayList<>();
            options.add("cluster " + view);
            options.addAll(words.subList(2, words.size()));
        }
        OutputFormat format = parseFormatOnly(options.getFirst(), options);
        if (format == null) {
            return Cli.EXIT_USAGE;
        }
        return switch (readCluster()) {
            case ClusterMembersOutcome.Listed listed -> {
                renderCluster(listed, format, view);
                yield Cli.EXIT_OK;
            }
            case ClusterMembersOutcome.Rejected rejected ->
                    renderRejection(rejected.code(), rejected.message());
            case ClusterMembersOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private ClusterMembersOutcome readCluster() {
        ClusterMembersOutcome outcome = withFailover(
                () -> controlPlane.clusterMembers(session.landingNode(), session.credential()),
                o -> o instanceof ClusterMembersOutcome.Unreachable);
        if (outcome instanceof ClusterMembersOutcome.Listed listed) {
            try {
                IssuerBinding.verifyProjection(session.issuer(), listed.clusterId(), session.landingNode());
            } catch (io.tapstate.core.common.TapstateException failure) {
                return new ClusterMembersOutcome.Rejected(failure.code().code(),
                        MessageCatalog.bundled().render(failure.code(), failure.args()).message());
            }
            if (listed.clusterId() != null) {
                adoptAdvertisedMembers(listed);
            }
        }
        return outcome;
    }

    private void renderCluster(ClusterMembersOutcome.Listed listed, OutputFormat format, String view) {
        PrintWriter out = commandLine.getOut();
        switch (format) {
            case TEXT -> {
                if ("status".equals(view)) {
                    renderClusterStatus(out, listed);
                }
                if (listed.members().isEmpty()) {
                    out.println("no members");
                } else {
                    for (RemoteClusterMember member : listed.members()) {
                        out.println(memberHeadline(member));
                    }
                }
                if (!"members".equals(view)) {
                    for (RemotePipeline pipeline : listed.pipelines()) {
                        out.println();
                        renderPipelinePlacement(out, pipeline, listed.members().size());
                    }
                }
            }
            case JSON -> out.println(JsonOut.write(clusterMap(listed)));
            case YAML -> out.println(YamlOut.write(clusterMap(listed)));
        }
        out.flush();
    }

    private static void renderClusterStatus(PrintWriter out, ClusterMembersOutcome.Listed listed) {
        printFacts(out, "cluster", "id", listed.clusterId(), "topologyRevision", listed.topologyRevision());
        RemoteClusterDetails details = listed.details();
        if (details == null) {
            return;
        }
        printFacts(out, "profile", "generation", details.profileGeneration(), "hash", details.profileHash());
        if (details.observation() != null) {
            var observed = details.observation();
            printFacts(out, "observation", "revision", observed.revision(), "measuredAt", observed.measuredAt(),
                    "quorumPresent", observed.quorumPresent(), "qualified", observed.qualified(),
                    "source", observed.source());
        }
        if (details.recovery() != null) {
            var recovery = details.recovery();
            printFacts(out, "recovery", "status", recovery.status(), "cause", recovery.cause());
        }
        if (details.capacity() != null) {
            var capacity = details.capacity();
            printFacts(out, "capacity", "limits", JsonOut.compact(capacity.limits()));
            capacity.used().forEach((member, used) ->
                    printFacts(out, "  capacity used", "member", member, "used", JsonOut.compact(used)));
            if (capacity.lastRefusal() != null) {
                var refusal = capacity.lastRefusal();
                printFacts(out, "capacity refusal", "pipeline", refusal.pipeline(), "member", refusal.member(),
                        "dimension", refusal.dimension());
            }
        }
        if (details.lastProfileRejection() != null) {
            var rejected = details.lastProfileRejection();
            printFacts(out, "profile rejection", "node", rejected.nodeId(), "boot", rejected.bootId(),
                    "state", rejected.state(), "code", rejected.code(), "observedAt", rejected.observedAt());
        }
    }

    /** The human line: who it is, what it is to the cluster, and the address a reader can use. */
    private static String memberHeadline(RemoteClusterMember member) {
        return cell(member.nodeId()) + "  " + cell(member.state()) + "  " + cell(member.controlUrl())
                + facts("boot", member.bootId(), "memberUuid", member.memberUuid(), "hzAddress", member.hzAddress(),
                        "sessionLeased", member.sessionLeased(), "heartbeatDeadline", member.heartbeatDeadline());
    }

    private static void renderPipelinePlacement(PrintWriter out, RemotePipeline pipeline, int members) {
        out.println(pipelineHeadline(pipeline, members));
        if (pipeline.recovery() != null) {
            var recovery = pipeline.recovery();
            var reason = recovery.reason();
            printFacts(out, "  recovery", "status", recovery.status(), "cause", recovery.cause(),
                    "queuePosition", recovery.queuePosition(), "attempt", recovery.attempt(),
                    "oldExecution", recovery.oldExecutionGeneration(), "newExecution", recovery.newExecutionGeneration(),
                    "retryEligibleAt", recovery.retryEligibleAt(), "reason", reason == null ? null : reason.kind(),
                    "code", reason == null ? null : reason.code(),
                    "params", reason == null || reason.params().isEmpty() ? null : JsonOut.compact(reason.params()));
        }
        printFacts(out, "  placement", "participating", pipeline.participating(), "source", pipeline.participationSource(),
                "observedExecution", pipeline.executionGeneration(), "measuredAt", pipeline.measuredAt());
        if (pipeline.controllerClaim() != null) {
            printFacts(out, "  controller lease", "until", pipeline.controllerClaim().leaseUntil());
        }
        for (RemoteClaim capture : pipeline.captureClaims()) {
            printFacts(out, "  capture", "resource", capture.resourceId(), "owner", capture.ownerNodeId(),
                    "claim", capture.claimGeneration(), "leaseUntil", capture.leaseUntil());
        }
        for (RemoteVertex vertex : pipeline.vertices()) {
            out.println("  " + cell(vertex.name()) + "  " + where(vertex) + backlogOf(vertex)
                    + facts("requested", vertex.requested(), "local", vertex.computedLocal(), "effective", vertex.effective()));
        }
    }

    private static void printFacts(PrintWriter out, String label, Object... fields) {
        String values = facts(fields);
        if (!values.isEmpty()) {
            out.println(label + values);
        }
    }

    /** Shows reported facts even when their value is false or zero. */
    private static String facts(Object... fields) {
        StringBuilder line = new StringBuilder();
        for (int i = 0; i < fields.length; i += 2) {
            if (fields[i + 1] != null) {
                line.append("  ").append(fields[i]).append('=').append(fields[i + 1]);
            }
        }
        return line.toString();
    }

    /** The topology as an ordered tree for the machine surfaces, omitting what the server did not say. */
    private static Map<String, Object> clusterMap(ClusterMembersOutcome.Listed listed) {
        List<Object> rows = new ArrayList<>();
        for (RemoteClusterMember member : listed.members()) {
            Map<String, Object> row = new LinkedHashMap<>();
            putIfPresent(row, "nodeId", member.nodeId());
            putIfPresent(row, "memberUuid", member.memberUuid());
            putIfPresent(row, "bootId", member.bootId());
            putIfPresent(row, "hzAddress", member.hzAddress());
            putIfPresent(row, "controlUrl", member.controlUrl());
            putIfPresent(row, "state", member.state());
            putIfPresent(row, "heartbeatDeadline", member.heartbeatDeadline());
            putIfPresent(row, "sessionLeased", member.sessionLeased());
            putIfPresent(row, "source", member.source());
            rows.add(row);
        }
        List<Object> pipelines = new ArrayList<>();
        for (RemotePipeline pipeline : listed.pipelines()) {
            pipelines.add(pipelineMap(pipeline));
        }
        Map<String, Object> map = clusterIdentityMap(listed);
        map.put("members", rows);
        map.put("pipelines", pipelines);
        if (listed.details() != null) clusterDetailsMap(map, listed.details());
        return map;
    }

    private static Map<String, Object> clusterIdentityMap(ClusterMembersOutcome.Listed listed) {
        Map<String, Object> map = new LinkedHashMap<>();
        putIfPresent(map, "clusterId", listed.clusterId());
        putIfPresent(map, "topologyRevision", listed.topologyRevision());
        return map;
    }

    private static void clusterDetailsMap(Map<String, Object> map, RemoteClusterDetails details) {
        putIfPresent(map, "profileGeneration", details.profileGeneration());
        putIfPresent(map, "profileHash", details.profileHash());
        if (details.capacity() != null) {
            var capacity = details.capacity();
            Map<String, Object> fields = new LinkedHashMap<>();
            putIfPresent(fields, "profileGeneration", capacity.profileGeneration());
            putIfPresent(fields, "profileHash", capacity.profileHash());
            fields.put("inputs", capacity.inputs());
            fields.put("limits", capacity.limits());
            fields.put("used", capacity.used());
            if (capacity.lastRefusal() != null) {
                Map<String, Object> refusal = new LinkedHashMap<>();
                putIfPresent(refusal, "pipeline", capacity.lastRefusal().pipeline());
                putIfPresent(refusal, "member", capacity.lastRefusal().member());
                putIfPresent(refusal, "dimension", capacity.lastRefusal().dimension());
                fields.put("lastRefusal", refusal);
            }
            map.put("capacity", fields);
        }
        if (details.observation() != null) {
            var observation = details.observation();
            Map<String, Object> fields = new LinkedHashMap<>();
            putIfPresent(fields, "revision", observation.revision());
            putIfPresent(fields, "measuredAt", observation.measuredAt());
            putIfPresent(fields, "quorumPresent", observation.quorumPresent());
            putIfPresent(fields, "qualified", observation.qualified());
            putIfPresent(fields, "source", observation.source());
            map.put("observation", fields);
        }
        if (details.recovery() != null) {
            Map<String, Object> fields = new LinkedHashMap<>();
            putIfPresent(fields, "status", details.recovery().status());
            putIfPresent(fields, "cause", details.recovery().cause());
            map.put("recovery", fields);
        }
        if (details.lastProfileRejection() != null) {
            var rejected = details.lastProfileRejection();
            Map<String, Object> fields = new LinkedHashMap<>();
            putIfPresent(fields, "nodeId", rejected.nodeId());
            putIfPresent(fields, "bootId", rejected.bootId());
            putIfPresent(fields, "candidateProfileHash", rejected.candidateProfileHash());
            putIfPresent(fields, "observedAt", rejected.observedAt());
            putIfPresent(fields, "state", rejected.state());
            putIfPresent(fields, "code", rejected.code());
            map.put("lastProfileRejection", fields);
        }
    }

    /**
     * The human line for one pipeline: who owns it, at which generations, and whether the placement
     * below it is the whole picture.
     *
     * <p>The count of members the readings came from is printed only when it is short of the cluster,
     * because that is the one case where the vertex lines below mean less than they appear to: for the
     * first seconds of a run the engine has reported from some members and not others, and a narrower
     * answer then is being assembled rather than being true.
     */
    private static String pipelineHeadline(RemotePipeline pipeline, int members) {
        StringBuilder line = new StringBuilder(cell(pipeline.pipelineId()));
        RemoteClaim claim = pipeline.controllerClaim();
        if (claim == null) {
            line.append("  unowned");
        } else {
            line.append("  ").append(cell(claim.ownerNodeId()));
            if (claim.claimGeneration() != null) {
                line.append("  claim ").append(claim.claimGeneration());
            }
            if (claim.executionGeneration() != null) {
                line.append("  execution ").append(claim.executionGeneration());
            }
            if (Boolean.FALSE.equals(claim.leased())) {
                line.append("  lease expired");
            }
        }
        if (!pipeline.awaitingRebalance().isEmpty()) {
            line.append("  awaiting rebalance: ").append(String.join(", ", pipeline.awaitingRebalance()));
        }
        if (pipeline.vertices().isEmpty() && pipeline.recovery() == null) {
            line.append("  (not running)");
        } else if (!pipeline.vertices().isEmpty() && pipeline.measuredFrom().size() < members) {
            line.append("  (measured from ").append(pipeline.measuredFrom().size())
                    .append(" of ").append(members).append(" members)");
        }
        return line.toString();
    }

    /**
     * The rows queued into one vertex's processors between them, where any are: what a vertex that has fallen
     * behind shows first. Nothing is printed where none are queued or nothing was read, so a line that says
     * nothing about a backlog is a vertex keeping up or one not yet measured, as the headline's measured-from
     * count says.
     */
    private static String backlogOf(RemoteVertex vertex) {
        long queued = vertex.processors().stream()
                .map(RemoteProcessor::backlog).filter(java.util.Objects::nonNull).mapToLong(Long::longValue).sum();
        return queued > 0 ? "  backlog " + queued : "";
    }

    /** Where one vertex's work is, by the node names a reader can act on; the count when it has none. */
    private static String where(RemoteVertex vertex) {
        List<String> nodes = new ArrayList<>();
        for (RemoteProcessor processor : vertex.processors()) {
            String node = processor.nodeId() == null ? processor.memberUuid() : processor.nodeId();
            if (node != null && !nodes.contains(node)) {
                nodes.add(node);
            }
        }
        return nodes.isEmpty()
                ? String.valueOf(vertex.effective() == null ? "-" : vertex.effective())
                : String.join(", ", nodes);
    }

    /** One pipeline as an ordered tree, omitting what the server did not say. */
    private static Map<String, Object> pipelineMap(RemotePipeline pipeline) {
        Map<String, Object> row = new LinkedHashMap<>();
        putIfPresent(row, "pipelineId", pipeline.pipelineId());
        if (pipeline.controllerClaim() != null) {
            row.put("controllerClaim", claimMap(pipeline.controllerClaim()));
        }
        List<Object> captures = new ArrayList<>();
        for (RemoteClaim claim : pipeline.captureClaims()) {
            captures.add(claimMap(claim));
        }
        row.put("captureClaims", captures);
        putIfPresent(row, "measuredAt", pipeline.measuredAt());
        row.put("measuredFrom", pipeline.measuredFrom());
        row.put("awaitingRebalance", pipeline.awaitingRebalance());
        putIfPresent(row, "participating", pipeline.participating());
        putIfPresent(row, "participationSource", pipeline.participationSource());
        putIfPresent(row, "executionGeneration", pipeline.executionGeneration());
        if (pipeline.recovery() != null) row.put("recovery", queueItemMap(pipeline.recovery()));
        List<Object> vertices = new ArrayList<>();
        for (RemoteVertex vertex : pipeline.vertices()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            putIfPresent(entry, "name", vertex.name());
            putIfPresent(entry, "requested", vertex.requested());
            putIfPresent(entry, "effective", vertex.effective());
            putIfPresent(entry, "computedLocal", vertex.computedLocal());
            putIfPresent(entry, "executionId", vertex.executionId());
            List<Object> processors = new ArrayList<>();
            for (RemoteProcessor processor : vertex.processors()) {
                Map<String, Object> one = new LinkedHashMap<>();
                putIfPresent(one, "index", processor.index());
                putIfPresent(one, "localIndex", processor.localIndex());
                putIfPresent(one, "memberUuid", processor.memberUuid());
                putIfPresent(one, "nodeId", processor.nodeId());
                putIfPresent(one, "backlog", processor.backlog());
                if (!processor.frontierGaps().isEmpty()) {
                    one.put("frontierGaps", new java.util.TreeMap<>(processor.frontierGaps()));
                }
                if (!processor.frontierStalledMillis().isEmpty()) {
                    one.put("frontierStalledMillis", new java.util.TreeMap<>(processor.frontierStalledMillis()));
                }
                if (!processor.queuedByStream().isEmpty()) {
                    one.put("queuedByStream", new java.util.TreeMap<>(processor.queuedByStream()));
                }
                if (!processor.inFlightByTable().isEmpty()) {
                    one.put("inFlightByTable", new java.util.TreeMap<>(processor.inFlightByTable()));
                }
                if (processor.context() != null) {
                    var context = processor.context();
                    Map<String, Object> reading = new LinkedHashMap<>();
                    putIfPresent(reading, "source", context.source());
                    putIfPresent(reading, "measuredAt", context.measuredAt());
                    putIfPresent(reading, "measuredFrom", context.measuredFrom());
                    putIfPresent(reading, "localIndexSource", context.localIndexSource());
                    one.put("context", reading);
                }
                processors.add(one);
            }
            entry.put("processors", processors);
            vertices.add(entry);
        }
        row.put("vertices", vertices);
        return row;
    }

    private static Map<String, Object> claimMap(RemoteClaim claim) {
        Map<String, Object> row = new LinkedHashMap<>();
        putIfPresent(row, "resourceId", claim.resourceId());
        putIfPresent(row, "ownerNodeId", claim.ownerNodeId());
        putIfPresent(row, "ownerBootId", claim.ownerBootId());
        putIfPresent(row, "claimGeneration", claim.claimGeneration());
        putIfPresent(row, "executionGeneration", claim.executionGeneration());
        putIfPresent(row, "leased", claim.leased());
        putIfPresent(row, "topologyRevision", claim.topologyRevision());
        putIfPresent(row, "leaseUntil", claim.leaseUntil());
        return row;
    }

    private static Map<String, Object> queueItemMap(RemoteClusterDetails.QueueItem item) {
        Map<String, Object> row = new LinkedHashMap<>();
        putIfPresent(row, "cause", item.cause());
        putIfPresent(row, "status", item.status());
        putIfPresent(row, "phase", item.phase());
        putIfPresent(row, "sequence", item.sequence());
        putIfPresent(row, "queuePosition", item.queuePosition());
        putIfPresent(row, "attempt", item.attempt());
        putIfPresent(row, "intentRevision", item.intentRevision());
        putIfPresent(row, "profileGeneration", item.profileGeneration());
        putIfPresent(row, "oldExecutionGeneration", item.oldExecutionGeneration());
        putIfPresent(row, "newExecutionGeneration", item.newExecutionGeneration());
        putIfPresent(row, "retryEligibleAt", item.retryEligibleAt());
        putIfPresent(row, "source", item.source());
        if (item.reason() != null) {
            Map<String, Object> reason = new LinkedHashMap<>();
            putIfPresent(reason, "kind", item.reason().kind());
            putIfPresent(reason, "code", item.reason().code());
            putIfPresent(reason, "params", item.reason().params());
            row.put("reason", reason);
        }
        return row;
    }

    /**
     * {@code connectors [-o text|json|yaml]} — lists the connectors the online catalog exposes (the bundled
     * snapshot union the connectors registered at runtime), each tagged bundled or registered. Takes no
     * operand; an unknown option is a benign usage line; a coded refusal renders its code and message.
     */
    private int connectorsOnline(List<String> words) {
        OutputFormat format = parseFormatOnly("connectors", words);
        if (format == null) {
            return Cli.EXIT_USAGE;
        }
        ConnectorListOutcome outcome = listConnectors();
        return switch (outcome) {
            case ConnectorListOutcome.Listed listed -> {
                renderConnectors(listed.connectors(), format);
                yield Cli.EXIT_OK;
            }
            case ConnectorListOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case ConnectorListOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * Parses {@code [-o text|json|yaml]} for a verb that takes no operand, printing its usage line to err
     * and returning {@code null} on any error (an unknown option or a stray operand). Defaults to TEXT.
     */
    private OutputFormat parseFormatOnly(String verb, List<String> words) {
        PrintWriter err = commandLine.getErr();
        OutputFormat format = OutputFormat.TEXT;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    err.println(verb + ": " + word + " needs a format (text|json|yaml)");
                    err.flush();
                    return null;
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    err.println(verb + ": unknown output format '" + words.get(i) + "' (expected text|json|yaml)");
                    err.flush();
                    return null;
                }
                format = chosen;
            } else {
                err.println(verb + ": takes no operand (usage: " + verb + " [-o text|json|yaml])");
                err.flush();
                return null;
            }
        }
        return format;
    }

    /** Renders the connector catalog on the chosen surface: one human line per connector, or the machine tree. */
    private void renderConnectors(List<CatalogConnector> connectors, OutputFormat format) {
        PrintWriter out = commandLine.getOut();
        switch (format) {
            case TEXT -> {
                if (connectors.isEmpty()) {
                    out.println("no connectors");
                } else {
                    for (CatalogConnector connector : connectors) {
                        out.println(connectorHeadline(connector));
                    }
                }
            }
            case JSON -> out.println(JsonOut.write(connectorsMap(connectors)));
            case YAML -> out.println(YamlOut.write(connectorsMap(connectors)));
        }
        out.flush();
    }

    /** The human line: origin, group, id, the modes it may be paired with, and whether it can sink. */
    private static String connectorHeadline(CatalogConnector connector) {
        String modes = connector.modes().isEmpty() ? "-" : String.join(",", connector.modes());
        String sink = connector.sink() ? "sink" : "no-sink";
        return connector.origin() + "  " + connector.group() + "  " + connector.id() + "  [" + modes + "]  " + sink;
    }

    /** The connector list as an ordered tree for the machine surfaces, omitting null name / group / origin. */
    private static Map<String, Object> connectorsMap(List<CatalogConnector> connectors) {
        List<Object> rows = new ArrayList<>();
        for (CatalogConnector connector : connectors) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", connector.id());
            putIfPresent(row, "name", connector.name());
            putIfPresent(row, "group", connector.group());
            row.put("modes", connector.modes());
            row.put("sink", connector.sink());
            putIfPresent(row, "origin", connector.origin());
            rows.add(row);
        }
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("connectors", rows);
        return map;
    }

    /**
     * Parses {@code <id> [-o text|json|yaml]} for the report verbs that self-parse the output flag, printing
     * the matching usage line to err and returning {@code null} on any error. The verb name is threaded
     * through so each verb's messages name it (routed before the positional-only guard the other verbs share).
     */
    private IdAndFormat parseIdAndFormat(String verb, List<String> words) {
        PrintWriter err = commandLine.getErr();
        String id = null;
        OutputFormat format = OutputFormat.TEXT;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    err.println(verb + ": " + word + " needs a format (text|json|yaml)");
                    err.flush();
                    return null;
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    err.println(verb + ": unknown output format '" + words.get(i) + "' (expected text|json|yaml)");
                    err.flush();
                    return null;
                }
                format = chosen;
            } else if (word.startsWith("-")) {
                err.println(verb + ": unknown option " + word);
                err.flush();
                return null;
            } else if (id == null) {
                id = word;
            } else {
                err.println(verb + ": too many operands (usage: " + verb + " <id> [-o text|json|yaml])");
                err.flush();
                return null;
            }
        }
        if (id == null || id.isBlank()) {
            err.println(verb + ": missing operand (usage: " + verb + " <id> [-o text|json|yaml])");
            err.flush();
            return null;
        }
        return new IdAndFormat(id, format);
    }

    /** The parsed operands of a report verb: the connection id and the chosen output format. */
    private record IdAndFormat(String id, OutputFormat format) {
    }

    /**
     * Parses {@code <id> [table] [-o text|json|yaml]} for the schema read verb, printing its usage line to
     * err and returning {@code null} on any error. The second positional operand is the optional table to
     * narrow the view to.
     */
    private IdTableAndFormat parseIdTableAndFormat(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String id = null;
        String table = null;
        OutputFormat format = OutputFormat.TEXT;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    err.println("schema: " + word + " needs a format (text|json|yaml)");
                    err.flush();
                    return null;
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    err.println("schema: unknown output format '" + words.get(i) + "' (expected text|json|yaml)");
                    err.flush();
                    return null;
                }
                format = chosen;
            } else if (word.startsWith("-")) {
                err.println("schema: unknown option " + word);
                err.flush();
                return null;
            } else if (id == null) {
                id = word;
            } else if (table == null) {
                table = word;
            } else {
                err.println("schema: too many operands (usage: schema <id> [table] [-o text|json|yaml])");
                err.flush();
                return null;
            }
        }
        if (id == null || id.isBlank()) {
            err.println("schema: missing operand (usage: schema <id> [table] [-o text|json|yaml])");
            err.flush();
            return null;
        }
        return new IdTableAndFormat(id, table, format);
    }

    /** The parsed operands of the schema verb: the connection id, the optional table, and the format. */
    private record IdTableAndFormat(String id, String table, OutputFormat format) {
    }

    /** The {@code -o} format spelled text / json / yaml (case-insensitive), or {@code null} if unrecognised. */
    private static OutputFormat outputFormat(String raw) {
        return switch (raw.toLowerCase(Locale.ROOT)) {
            case "text" -> OutputFormat.TEXT;
            case "json" -> OutputFormat.JSON;
            case "yaml" -> OutputFormat.YAML;
            default -> null;
        };
    }

    /** Renders a connection report on the chosen surface: a human summary, or the structured machine form. */
    private void renderReport(ConnectionReport report, OutputFormat format) {
        PrintWriter out = commandLine.getOut();
        switch (format) {
            case TEXT -> renderReportText(out, report);
            case JSON -> out.println(JsonOut.write(reportMap(report)));
            case YAML -> out.println(YamlOut.write(reportMap(report)));
        }
        out.flush();
    }

    /**
     * The human summary: an outcome header naming the connection + connector, then one line per check,
     * and under a check that carried them, the connector's own reason and remedy.
     *
     * <p>Those two are printed here rather than left to the machine surfaces because they are the
     * reason a check is worth running. A connector that can say "wal_level is replica" and "set it to
     * logical" has answered the question the person is about to ask, and reaching that answer only by
     * knowing to re-run with {@code -o json} asks them to already know what they are looking for. The
     * connector's own code is printed alongside, since it is what an operator quotes when they go
     * looking for the connector's documentation.
     */
    private static void renderReportText(PrintWriter out, ConnectionReport report) {
        out.println(report.outcome() + "  " + report.connectionId() + " (" + report.connectorId() + ")");
        for (ConnectionReport.Check check : report.checks()) {
            StringBuilder line = new StringBuilder(String.format("  %-7s %s", check.status(), check.name()));
            // The message is resolved the same way as the reason and the solution: the connector API
            // puts its keys in this field too, and a key printed where the eye lands first is the worst
            // place of the three to leave one.
            String headline = readable(check.message());
            if (headline != null) {
                line.append("  ").append(headline);
            }
            if (present(check.connectorErrorCode())) {
                line.append("  [").append(check.connectorErrorCode()).append(']');
            }
            out.println(line);
            String reason = readable(check.reason());
            if (reason != null) {
                out.println("          " + reason);
            }
            String solution = readable(check.solution());
            if (solution != null) {
                out.println("          " + solution);
            }
            if (!check.diagnostic().isEmpty()) {
                renderConnectionDiagnostic(out, check.diagnostic(), "          ");
            }
        }
        if (changeCaptureUnavailable(report)) {
            out.println();
            out.println("  Change capture will not work on this connection until the "
                    + CHANGE_STREAM_CHECK + " check passes.");
            out.println("  A snapshot will; a pipeline reading changes will start and never see any.");
        }
    }

    private static void renderConnectionDiagnostic(PrintWriter out, Map<?, ?> node, String indent) {
        String code = node.get("code") instanceof String text ? text : "";
        String message = node.get("message") instanceof String text ? text : "";
        if (!code.isEmpty() || !message.isEmpty()) {
            out.println(indent + (code + " " + message).strip());
        }
        if (node.get("rawMessage") instanceof String raw && !raw.equals(message)) {
            out.println(indent + raw);
        }
        if (node.get("solution") instanceof String solution) {
            out.println(indent + solution);
        }
        if (node.get("references") instanceof List<?> references) {
            for (Object value : references) {
                if (value instanceof Map<?, ?> reference) {
                    String parent = reference.get("pipelineId") instanceof String id ? id + "/" : "";
                    out.println(indent + reference.get("type") + ": " + parent + reference.get("id"));
                }
            }
        }
        if (node.get("cause") instanceof Map<?, ?> cause) {
            renderConnectionDiagnostic(out, cause, indent + "  ");
        }
        if (node.get("causes") instanceof List<?> causes) {
            for (Object value : causes) {
                if (value instanceof Map<?, ?> cause) {
                    renderConnectionDiagnostic(out, cause, indent + "  ");
                }
            }
        }
        if (Boolean.TRUE.equals(node.get("truncated"))) {
            out.println(indent + "[Diagnostic truncated]");
        }
    }

    private int renderConnectionRejection(
            String code, String message, Map<String, Object> params, Map<String, Object> diagnostic,
            OutputFormat format) {
        if (diagnostic.isEmpty()) {
            return renderRejection(code, message);
        }
        PrintWriter err = commandLine.getErr();
        if (format == OutputFormat.TEXT) {
            renderRejection(code, message, params);
            renderConnectionDiagnostic(err, diagnostic, "  ");
        } else {
            var body = Map.of("code", code, "message", message, "params", params, "diagnostic", diagnostic);
            err.println(format == OutputFormat.JSON ? JsonOut.write(body) : YamlOut.write(body));
        }
        err.flush();
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * Whether this connection cannot carry change capture, despite the test as a whole passing.
     *
     * <p>Connectors report the change-stream check as a warning rather than a failure, and a warning
     * does not fail the overall outcome — so a database with change capture switched off answers
     * PASSED. That is not wrong: the connection is genuinely usable, and a snapshot over it works. It
     * is only wrong as the whole answer, because the person reads PASSED, builds a pipeline that
     * reads changes, and is told nothing when its capture half never produces a row.
     *
     * <p>The outcome is left as the connector reported it — {@code test} asks about a connection, not
     * about a pipeline, and failing it would refuse connections that snapshot-only work needs. What
     * changes is that the consequence is stated instead of left to be discovered later.
     */
    private static boolean changeCaptureUnavailable(ConnectionReport report) {
        for (ConnectionReport.Check check : report.checks()) {
            if (CHANGE_STREAM_CHECK.equalsIgnoreCase(check.name())
                    && !"PASSED".equalsIgnoreCase(check.status())) {
                return true;
            }
        }
        return false;
    }

    /**
     * The connector API's own name for the change-stream check. It is a fixed constant of that API,
     * which is what makes it usable as an identifier: every connector reporting this check reports it
     * under this name, so recognising it does not depend on any one connector's wording.
     */
    private static final String CHANGE_STREAM_CHECK = "Read log";

    private static boolean present(String value) {
        return value != null && !value.isBlank();
    }

    /**
     * The diagnostic to show a person, or null when there is none at all.
     *
     * <p>The connector API's typed test exceptions are constructed with translation keys rather than
     * sentences - a privilege check carries {@code check.cdc.privilege.reason} - and nothing resolves
     * them on the way here: they are plain string fields, no connector sets them to text, and the
     * bundle that would translate them belongs to the platform those connectors were written for. So
     * this repository supplies the wording, under a reserved prefix that cannot collide with a
     * first-party code.
     *
     * <p><b>The catalog decides, not the shape.</b> Judging by shape - dotted lowercase segments -
     * cannot tell a key from the many ordinary values that look exactly like one: {@code 10.10.0.5},
     * {@code db.internal}, {@code 8.0.13}. Those are precisely what a host or version check reports,
     * and dropping them left the reader a check with no message, no reason and no solution, which is
     * less than they had before any of this. The set of keys the connector API defines is closed and
     * held closed by a gate, so membership of the catalog answers the question exactly. Anything the
     * catalog does not know is shown as it arrived.
     */
    private static String readable(String value) {
        if (!present(value)) {
            return null;
        }
        return MessageCatalog.bundled().renderConnectorTestText(value.trim());
    }

    /** The report as an ordered tree for the machine surfaces, omitting the optional check fields left null. */
    private static Map<String, Object> reportMap(ConnectionReport report) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("connectionId", report.connectionId());
        map.put("connectorId", report.connectorId());
        map.put("outcome", report.outcome());
        List<Object> checks = new ArrayList<>();
        for (ConnectionReport.Check check : report.checks()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("name", check.name());
            entry.put("status", check.status());
            putIfPresent(entry, "message", check.message());
            putIfPresent(entry, REASON_PARAM, check.reason());
            putIfPresent(entry, "solution", check.solution());
            putIfPresent(entry, "connectorErrorCode", check.connectorErrorCode());
            if (!check.diagnostic().isEmpty()) {
                entry.put("diagnostic", check.diagnostic());
            }
            checks.add(entry);
        }
        map.put("checks", checks);
        map.put("testedAt", report.testedAt());
        return map;
    }

    /** Puts a string value under {@code key} only when it is present (non-null, non-blank). */
    private static void putIfPresent(Map<String, Object> map, String key, String value) {
        if (value != null && !value.isBlank()) {
            map.put(key, value);
        }
    }

    /**
     * The same for a value that is not text. There is no blank to skip here, so the only thing omitted
     * is what the server did not say -- and a number the server withheld must stay withheld rather than
     * be rendered as the zero a reader would act on.
     */
    private static void putIfPresent(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    /** Renders a discovered model on the chosen surface: a human summary, or the structured machine form. */
    private void renderSchema(ConnectionSchema schema, OutputFormat format) {
        PrintWriter out = commandLine.getOut();
        switch (format) {
            case TEXT -> renderSchemaText(out, schema);
            case JSON -> out.println(JsonOut.write(schemaMap(schema)));
            case YAML -> out.println(YamlOut.write(schemaMap(schema)));
        }
        out.flush();
    }

    /**
     * The human summary: a header naming the connection + connector and the table count, then each table.
     * A single-table view (the narrowed {@code schema <id> <table>} form) expands the fields, primary-key
     * markers and indexes; the multi-table view keeps to one summary line per table.
     */
    private static void renderSchemaText(PrintWriter out, ConnectionSchema schema) {
        List<ConnectionSchema.Table> tables = schema.tables();
        out.println(schema.connectionId() + " (" + schema.connectorId() + ")  "
                + tables.size() + (tables.size() == 1 ? " table" : " tables"));
        if (tables.size() == 1) {
            renderTableDetail(out, tables.get(0));
            return;
        }
        for (ConnectionSchema.Table table : tables) {
            StringBuilder line = new StringBuilder(String.format("  %-20s %d %s", table.name(),
                    table.fields().size(), table.fields().size() == 1 ? "field" : "fields"));
            if (!table.primaryKey().isEmpty()) {
                line.append("  pk(").append(String.join(", ", table.primaryKey())).append(')');
            }
            out.println(line);
        }
    }

    /** One table expanded under its name: each field with its type and pk marker, then each index. */
    private static void renderTableDetail(PrintWriter out, ConnectionSchema.Table table) {
        out.println("  " + table.name());
        for (ConnectionSchema.Field field : table.fields()) {
            StringBuilder line = new StringBuilder(String.format("    %-20s %s",
                    field.name(), field.type() == null ? "?" : field.type()));
            if (table.primaryKey().contains(field.name())) {
                line.append("  pk");
            }
            out.println(line);
        }
        for (ConnectionSchema.Index index : table.indexes()) {
            StringBuilder line = new StringBuilder(
                    "    index " + index.name() + " (" + String.join(", ", index.fields()) + ")");
            if (index.unique()) {
                line.append("  unique");
            }
            out.println(line);
        }
    }

    /** The model as an ordered tree for the machine surfaces, omitting a field type left unresolved. */
    private static Map<String, Object> schemaMap(ConnectionSchema schema) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("connectionId", schema.connectionId());
        map.put("connectorId", schema.connectorId());
        List<Object> tables = new ArrayList<>();
        for (ConnectionSchema.Table table : schema.tables()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("name", table.name());
            List<Object> fields = new ArrayList<>();
            for (ConnectionSchema.Field field : table.fields()) {
                Map<String, Object> f = new LinkedHashMap<>();
                f.put("name", field.name());
                putIfPresent(f, "type", field.type());
                fields.add(f);
            }
            entry.put("fields", fields);
            entry.put("primaryKey", table.primaryKey());
            List<Object> indexes = new ArrayList<>();
            for (ConnectionSchema.Index index : table.indexes()) {
                Map<String, Object> i = new LinkedHashMap<>();
                i.put("name", index.name());
                i.put("fields", index.fields());
                i.put("unique", index.unique());
                indexes.add(i);
            }
            entry.put("indexes", indexes);
            tables.add(entry);
        }
        map.put("tables", tables);
        map.put("discoveredAt", schema.discoveredAt());
        return map;
    }

    /**
     * {@code status <pipeline-id>} — reads the pipeline's lifecycle state from the server, prints
     * {@code <id>  <state>}, and then answers the one question somebody typing this actually has: if it is
     * not working, what is wrong. A missing id is a benign usage line; a pipeline that has published no
     * observation is a coded refusal ({@code monitor.no-observation}) rendering its code and message.
     *
     * <p>The answer comes from {@code pipeline.explain}, the server-owned projection over one observation.
     * This command renders its conclusion and typed evidence; it does not carry or re-run the five rules.
     * The state line above it is unchanged and still the first thing printed, so anything reading it keeps
     * working.
     */
    private int pipelineReadOnline(List<String> words) {
        String verb = words.getFirst();
        boolean status = "status".equals(verb);
        List<String> options = new ArrayList<>(List.of(verb));
        String id = null;
        boolean waitForRate = false;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("-o") || word.equals("--output")) {
                options.add(word);
                if (i + 1 < words.size()) {
                    options.add(words.get(++i));
                }
            } else if (status && word.equals("--rate")) {
                waitForRate = true;
            } else if (id == null && !word.startsWith("-")) {
                id = word;
            } else {
                commandLine.getErr().println(verb + ": unexpected argument " + word);
                commandLine.getErr().flush();
                return Cli.EXIT_USAGE;
            }
        }
        if (id == null) {
            readTargetId(List.of(verb));
            return Cli.EXIT_USAGE;
        }
        OutputFormat format = parseFormatOnly(verb, options);
        if (format == null) {
            return Cli.EXIT_USAGE;
        }
        if (waitForRate && format != OutputFormat.TEXT) {
            commandLine.getErr().println("status: --rate requires text output");
            commandLine.getErr().flush();
            return Cli.EXIT_USAGE;
        }
        return pipelineRead(id, status, waitForRate, format);
    }

    private int pipelineRead(String id, boolean status, boolean waitForRate, OutputFormat format) {
        ExplainOutcome explanation = readExplanation(id);
        switch (explanation) {
            case ExplainOutcome.Unreachable ignored -> { return reportRequestFailed(); }
            case ExplainOutcome.Rejected rejected -> {
                if (!io.tapstate.core.common.MonitorErrorDefinitions.NO_OBSERVATION.code().equals(rejected.code())) {
                    return renderRejection(rejected.code(), rejected.message());
                }
            }
            case ExplainOutcome.Found ignored -> { }
        }
        return switch (readCluster()) {
            case ClusterMembersOutcome.Listed listed -> renderPipelineRead(
                    id, explanation, listed, status, waitForRate, format);
            case ClusterMembersOutcome.Rejected refused -> renderRejection(refused.code(), refused.message());
            case ClusterMembersOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private int renderPipelineRead(String id, ExplainOutcome explanation, ClusterMembersOutcome.Listed cluster,
            boolean status, boolean waitForRate, OutputFormat format) {
        RemotePipeline placement = cluster.pipelines().stream()
                .filter(pipeline -> id.equals(pipeline.pipelineId())).findFirst().orElse(null);
        ExplainOutcome.Found found = explanation instanceof ExplainOutcome.Found answer ? answer : null;
        if (explanation instanceof ExplainOutcome.Rejected refused
                && (placement == null || placement.recovery() == null)) {
            return renderRejection(refused.code(), refused.message());
        }
        PrintWriter out = commandLine.getOut();
        if (format == OutputFormat.TEXT) {
            if (found != null) {
                out.println(found.pipelineId() + "  " + found.state().toLowerCase(Locale.ROOT));
                renderExplanation(out, found);
            }
            if (placement != null) {
                renderPipelinePlacement(out, placement, cluster.members().size());
            }
            if (status && found != null) {
                renderMovement(out, id, found, waitForRate);
            }
        } else {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("pipelineId", id);
            if (found != null) {
                result.put("explanation", PipelineExplanationOutput.fields(found));
            }
            Map<String, Object> facts = clusterIdentityMap(cluster);
            if (cluster.details() != null) clusterDetailsMap(facts, cluster.details());
            if (placement != null) {
                facts.put("pipeline", pipelineMap(placement));
            }
            result.put("cluster", facts);
            out.println(format == OutputFormat.JSON ? JsonOut.write(result) : YamlOut.write(result));
        }
        out.flush();
        return Cli.EXIT_OK;
    }

    /**
     * {@code metrics <pipeline-id>} — reads the pipeline's open map of run statistics and the one source
     * position it records, and prints one {@code <name>  <value>} line each in name order. Readable
     * positions appear under {@code targetAckedPosition.<table>}; opaque positions get a stable
     * fingerprint when no source coordinate is available. A benign
     * {@code no metrics} line appears when nothing is wired yet (unavailable, never faked). A coded
     * refusal renders its code and message.
     *
     * <p>Once there is anything to print, the positions the server says it does not record are printed too,
     * by name, reading {@code not collected}. Leaving them out is what makes a stalled run unreadable: with
     * one unnamed position on screen a reader supplies the missing ones from expectation and concludes the
     * source is idle, when what the line actually says is only how far the target has confirmed writes. A
     * recorded position with nothing in it yet is distinguished from an unrecorded one for the same reason
     * — the two are one blank line apart on screen and a different problem apart in the world.
     */
    private int metricsOnline(List<String> words) {
        if (words.size() < 2 || words.get(1).isBlank()) {
            PrintWriter err = commandLine.getErr();
            err.println("metrics: missing operand (usage: metrics <pipeline-id> [HISTORY OPTIONS])");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = words.get(1);
        if (words.size() > 2) {
            return historyOnline(id, words.subList(2, words.size()));
        }
        MetricsOutcome outcome = withFailover(() ->
                controlPlane.metrics(session.landingNode(), session.credential(), id),
                o -> o instanceof MetricsOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case MetricsOutcome.Found found -> {
                Map<String, String> lines = new TreeMap<>();
                found.metrics().forEach((name, value) -> lines.put(name, String.valueOf(value)));
                List<String> opaquePositions = new ArrayList<>();
                found.targetAckedPosition().forEach((table, position) -> {
                    String fingerprint = metricsPositionFingerprint(position);
                    if (fingerprint != null) {
                        opaquePositions.add(fingerprint);
                        lines.put(TARGET_ACKED_POSITION + "." + table,
                                "opaque position fingerprint " + fingerprint.substring(0, 16)
                                        + " (source coordinate unavailable)");
                    } else {
                        lines.put(TARGET_ACKED_POSITION + "." + table, position);
                    }
                });
                if (!opaquePositions.isEmpty()) {
                    long distinct = opaquePositions.stream().distinct().count();
                    int tables = opaquePositions.size();
                    lines.put(TARGET_ACKED_POSITION, "recorded on " + tables
                            + (tables == 1 ? " table; " : " tables; ") + distinct
                            + (distinct == 1 ? " distinct opaque position" : " distinct opaque positions")
                            + " (source coordinate unavailable)");
                }
                if (lines.isEmpty()) {
                    out.println("no metrics");
                } else {
                    // Nothing is wired at all in the branch above, so no position is on screen to be read as
                    // the wrong one; here one is, and that is where naming the rest starts earning its line.
                    if (found.targetAckedPosition().isEmpty()) {
                        lines.put(TARGET_ACKED_POSITION, NOTHING_ACKED_YET);
                    }
                    found.positionsNotCollected().forEach(name -> lines.put(name, NOT_COLLECTED));
                    lines.forEach((name, value) -> out.println(name + "  " + value));
                    // The names above are not a compatibility promise yet. Saying so here, next to them, is
                    // the difference between a user who knowingly accepts the churn and one who wires a
                    // dashboard to them and is surprised later; a note buried in a document reaches neither.
                    // Absent when nothing was named -- there is no naming promise to disclaim.
                    out.println(METRIC_NAMES_UNSTABLE);
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case MetricsOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case MetricsOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private static String metricsPositionFingerprint(String position) {
        if (position.matches("opaque-v1:[0-9a-f]{64}")) {
            return position.substring("opaque-v1:".length());
        }
        // Older servers sent the serialized token itself. Keep the same displayed fingerprint.
        return LegacyPositionEncoding.hasJavaStreamHeader(position) ? CanonicalHash.ofText(position) : null;
    }

    private static String positionForText(String position) {
        return LegacyPositionEncoding.hasJavaStreamHeader(position) ? OPAQUE_POSITION : position;
    }

    private int historyOnline(String id, List<String> options) {
        HistoryRequest request;
        try {
            request = historyRequest(options);
        } catch (IllegalArgumentException invalid) {
            return renderMalformedRequest(invalid.getMessage());
        }
        HistoryOutcome outcome = withFailover(() ->
                controlPlane.history(session.landingNode(), session.credential(), id, request),
                answer -> answer instanceof HistoryOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case HistoryOutcome.Found found -> {
                renderHistory(out, found);
                out.flush();
                yield Cli.EXIT_OK;
            }
            case HistoryOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case HistoryOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private static HistoryRequest historyRequest(List<String> options) {
        String from = null;
        String to = null;
        String resolution = null;
        Integer limit = null;
        String cursor = null;
        List<String> tables = new ArrayList<>();
        for (int i = 0; i < options.size(); i++) {
            String option = options.get(i);
            if (!List.of("--from", "--to", "--resolution", "--limit", "--cursor", "--table")
                    .contains(option)) {
                throw new IllegalArgumentException("unknown history option " + option);
            }
            if (i + 1 >= options.size()) {
                throw new IllegalArgumentException(option + " requires a value");
            }
            String value = options.get(++i);
            switch (option) {
                case "--from" -> from = once(from, value, option);
                case "--to" -> to = once(to, value, option);
                case "--resolution" -> resolution = once(resolution, resolution(value), option);
                case "--limit" -> {
                    if (limit != null) {
                        throw new IllegalArgumentException(option + " may be supplied once");
                    }
                    try {
                        limit = Integer.valueOf(value);
                    } catch (NumberFormatException invalid) {
                        throw new IllegalArgumentException("--limit must be an integer", invalid);
                    }
                }
                case "--cursor" -> cursor = once(cursor, value, option);
                case "--table" -> tables.add(value);
                default -> throw new IllegalStateException("unhandled history option " + option);
            }
        }
        if (from == null || to == null) {
            throw new IllegalArgumentException("history requires both --from and --to");
        }
        return new HistoryRequest(from, to, resolution, limit, tables, cursor);
    }

    private static String once(String current, String value, String option) {
        if (current != null) {
            throw new IllegalArgumentException(option + " may be supplied once");
        }
        if (value.isBlank()) {
            throw new IllegalArgumentException(option + " requires a non-blank value");
        }
        return value;
    }

    private static String resolution(String value) {
        return switch (value) {
            case "auto", "raw" -> value;
            case "5m" -> "PT5M";
            case "30m" -> "PT30M";
            case "1h" -> "PT1H";
            case "3h" -> "PT3H";
            case "6h" -> "PT6H";
            default -> throw new IllegalArgumentException(
                    "--resolution must be auto, raw, 5m, 30m, 1h, 3h, or 6h");
        };
    }

    private int renderMalformedRequest(String reason) {
        Map<String, Object> args = Map.of(REASON_PARAM, reason);
        String code = io.tapstate.core.common.RequestErrorDefinitions.MALFORMED_REQUEST.code();
        String message = MessageCatalog.bundled().render(code, args).message();
        return renderRejection(code, message, args);
    }

    private static void renderHistory(PrintWriter out, HistoryOutcome.Found history) {
        out.println(history.pipelineId() + "  " + history.status().toLowerCase(Locale.ROOT)
                + "  " + history.effectiveResolution() + "  "
                + history.effectiveFrom() + " .. " + history.effectiveTo());
        for (HistoryOutcome.Segment segment : history.segments()) {
            out.println("segment    " + segment.startReason().toLowerCase(Locale.ROOT)
                    + "  " + segment.intervalStart() + " .. " + segment.intervalEnd());
            for (HistoryOutcome.Point point : segment.points()) {
                out.println(renderHistoryPoint(point));
            }
        }
        history.gaps().forEach(gap -> out.println(
                "gap        " + gap.intervalStart() + " .. " + gap.intervalEnd()));
        history.unavailable().forEach(missing -> out.println("unavailable " + missing.metric()
                + (missing.table() == null ? "" : "." + missing.table())));
        out.println("cutoff     " + history.retentionCutoff());
        out.println("consistency " + history.consistency().toLowerCase(Locale.ROOT));
        out.println("nextCursor " + (history.nextCursor() == null ? "none" : history.nextCursor()));
    }

    private static String renderHistoryPoint(HistoryOutcome.Point point) {
        StringBuilder line = new StringBuilder("  ").append(point.intervalEnd());
        if (point.recordsOut() != null) {
            line.append("  records.out=").append(point.recordsOut().averageRate()).append("/s")
                    .append(" delta=").append(point.recordsOut().delta())
                    .append(" max=").append(point.recordsOut().maxRate()).append("/s");
        }
        if (point.bytesOut() != null) {
            line.append("  bytes.out=").append(point.bytesOut().averageRate()).append("/s")
                    .append(" delta=").append(point.bytesOut().delta())
                    .append(" max=").append(point.bytesOut().maxRate()).append("/s");
        }
        HistoryOutcome.CdcDelivery cdc = point.cdcDelivery();
        if (cdc != null) {
            line.append("  cdc.delivery.avg=").append(cdc.averageMillis()).append("ms")
                    .append(" samples=").append(cdc.sampleCount());
        }
        for (HistoryOutcome.Lag lag : point.lag()) {
            line.append("  lag.").append(lag.table()).append('=').append(lag.last()).append('s')
                    .append(" max=").append(lag.max()).append('s');
        }
        return line.toString();
    }

    /**
     * {@code position <pipeline-id> [-f <file>]} — prints where the pipeline resumes from, one entry per
     * mining chain, as the document the server holds; with {@code -f} it sends that document back, edited,
     * and reports where each chain then stands.
     *
     * <p>The read prints json and nothing else, because what it prints is meant to be saved, edited and
     * handed back — {@code position p > p.json}, change {@code resumeFrom.token}, {@code position p -f
     * p.json}. A table would be a second rendering of the same thing that nothing could send back, and
     * the values that must survive the trip unchanged are the ones a table would leave out.
     *
     * <p>The file is sent as its own bytes, unparsed. What the server compares against is what the server
     * printed, so anything a reader and writer here changed on the way through would be a difference the
     * author never made — and the server refuses each of those by name.
     */
    private int positionOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String file = null;
        List<String> operands = new ArrayList<>();
        for (int i = 0; i < words.size(); i++) {
            String word = words.get(i);
            if (i > 0 && word.equals("-f")) {
                if (i + 1 >= words.size()) {
                    err.println("position: -f needs a file (usage: " + POSITION_USAGE + ")");
                    err.flush();
                    return Cli.EXIT_USAGE;
                }
                file = words.get(++i);
            } else if (i > 0 && word.startsWith("-")) {
                err.println("position: unknown option " + word + " (usage: " + POSITION_USAGE + ")");
                err.flush();
                return Cli.EXIT_USAGE;
            } else {
                operands.add(word);
            }
        }
        if (operands.size() < 2 || operands.get(1).isBlank()) {
            err.println("position: missing operand (usage: " + POSITION_USAGE + ")");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = operands.get(1);
        String document = null;
        if (file != null) {
            try {
                document = Files.readString(Path.of(file));
            } catch (IOException | RuntimeException unreadable) {
                err.println("position: cannot read " + file + " (" + unreadable.getMessage() + ")");
                err.flush();
                return Cli.EXIT_USAGE;
            }
        }
        String body = document;
        PositionOutcome outcome = withFailover(() -> body == null
                        ? controlPlane.position(session.landingNode(), session.credential(), id)
                        : controlPlane.setPosition(session.landingNode(), session.credential(), id, body),
                o -> o instanceof PositionOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case PositionOutcome.Found found -> {
                if (body == null) {
                    out.println(found.document());
                } else {
                    out.println("position written back for " + id);
                    // Where every chain now stands, and -- the part worth printing after the fact --
                    // whose else those chains are. A write-back moves a chain for every pipeline on it,
                    // and this is the last moment anybody is told which ones those were.
                    found.chains().forEach(chain -> out.println("  " + chain.chainId() + "  ->  "
                            + (chain.token() == null ? "(nothing recorded)" : positionForText(chain.token()))
                            + (chain.sharedWith().isEmpty()
                                    ? "" : "   also read by: " + String.join(", ", chain.sharedWith()))));
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case PositionOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case PositionOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * {@code snapshot <pipeline-id>} — reads the pipeline's per-table initial-load progress and prints one
     * {@code <table>  <rowsDone>/<rowsTotal> (<pct>%)  landed|landing} line per table in name order (a table with
     * no total shows {@code <rowsDone>/?} — honest partial data), or a benign {@code no snapshot} line when there
     * is none. A coded refusal renders its code and message.
     */
    private int snapshotOnline(List<String> words) {
        String id = readTargetId(words);
        if (id == null) {
            return Cli.EXIT_USAGE;
        }
        SnapshotOutcome outcome = withFailover(() ->
                controlPlane.snapshot(session.landingNode(), session.credential(), id),
                o -> o instanceof SnapshotOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case SnapshotOutcome.Found found -> {
                if (found.tables().isEmpty()) {
                    out.println("no snapshot");
                } else {
                    new TreeMap<>(found.tables()).forEach((table, progress) ->
                            out.println(table + "  " + renderProgress(progress)));
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case SnapshotOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case SnapshotOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    private int logsOnline(List<String> words) {
        String id = readTargetId(words);
        if (id == null) {
            return Cli.EXIT_USAGE;
        }
        LogsOutcome outcome = withFailover(() ->
                controlPlane.logs(session.landingNode(), session.credential(), id),
                o -> o instanceof LogsOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case LogsOutcome.Found found -> {
                if (found.lines().isEmpty()) {
                    out.println("no logs");
                } else {
                    found.lines().forEach(line -> out.println(renderLogLine(line)));
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case LogsOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case LogsOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /** One tailed line as {@code <iso-timestamp> <level> <message>}. */
    private static String renderLogLine(RemoteLogLine line) {
        String heading = Instant.ofEpochMilli(line.timestampMillis()) + "  " + line.level() + "  " + line.message();
        if (line.diagnostic().isEmpty()) return heading;
        var text = new java.io.StringWriter();
        var out = new PrintWriter(text);
        out.println(heading);
        renderConnectionDiagnostic(out, line.diagnostic(), "  ");
        out.flush();
        return text.toString().stripTrailing();
    }

    /**
     * {@code status <pipeline-id> --watch} — streams the pipeline's lifecycle state and each subsequent
     * change over the websocket, printing {@code <id>  <state>} per frame, until the connection ends or the
     * user interrupts (Ctrl-C). A missing id is a benign usage line. The state stream re-attaches across a
     * dropped connection; nothing is printed until the pipeline has published an observation.
     */
    private int statusWatch(List<String> words) {
        String id = streamTargetId(words, "--watch");
        if (id == null) {
            return Cli.EXIT_USAGE;
        }
        PrintWriter out = commandLine.getOut();
        streamCancelled = false;
        // The movement rides beside the stream rather than in it: the stream carries state and pushes
        // only a change of it, so a watcher of a healthy run would otherwise see one line and then
        // nothing. The first reading is taken here, before the stream opens, and says what one reading
        // can say -- which is not a rate. The rest are taken on a cadence of their own, each against the
        // one before, until the stream ends.
        MovementReading first = movementOf(readMetrics(id));
        out.println(id + "  moving  " + (first == null
                ? "not known -- no records counter is published"
                : "not known yet -- one reading; a rate follows in " + MovementReading.human(WATCH_MOVEMENT_INTERVAL.toSeconds())));
        out.flush();
        AtomicBoolean streamOver = new AtomicBoolean();
        Thread movement = new Thread(() -> followMovement(out, id, first, streamOver), "status-movement");
        movement.setDaemon(true);
        movement.start();
        // The movement outlives a move between members, because it is read from whichever member the
        // session is landed on rather than from the connection the state arrives over. One thread for the
        // whole watch, not one per attach.
        AtomicInteger frames = new AtomicInteger();
        try {
            // Re-attaching re-reads the state rather than resuming a position, which is what the state is:
            // a value in the store that any member answers, not a log this member happens to hold. Saying it
            // again after a move is a re-poll, and a watcher who just saw the connection move is owed it.
            return streamAcrossMembers(frames, () -> controlPlane.watchStatus(
                    session.landingNode(), session.credential(), id,
                    new StatusStream() {
                        @Override public void state(String pipelineId, String state, String failureCode, String failureMessage) {
                            state(new StatusOutcome.Found(pipelineId, state, failureCode, failureMessage));
                        }
                        @Override public void state(StatusOutcome.Found found) {
                            frames.incrementAndGet();
                            out.println(found.pipelineId() + "  " + found.state().toLowerCase(Locale.ROOT));
                            if (found.failureCode() != null) {
                                renderStatusFailure(found.failureCode(), found.failureMessage());
                                renderConnectionDiagnostic(out, found.diagnostic(), "  ");
                            }
                            out.flush();
                        }
                    },
                    this::isStreamCancelled), code -> renderStreamRefusal(code, id));
        } finally {
            streamOver.set(true);
            movement.interrupt();
            try {
                movement.join(CANCEL_POLL.toMillis() * 5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** How many attaches in a row may receive no frame at all before a stream stops looking for a member. */
    private static final int MAX_BARREN_ATTACHES = 3;

    /**
     * Keeps a streamed read attached for as long as the user wants it, moving to another member when the
     * one it was attached to stops serving. A stream ends in exactly three ways: the user stops it, the
     * server refuses it with a code -- which no other member would answer differently, so moving would
     * only ask the same question again -- or there is no member left to attach to.
     *
     * <p>An attach on which no frame arrived counts against a small budget, so that a member answering its
     * health probe while refusing the stream -- or taking the connection and never sending on it -- cannot
     * hold a watch in a loop nobody can see. Any frame gives the budget back, whether or not it held
     * anything new, so the caller's sink counts into {@code frames} every frame it is handed, before it
     * decides what is worth printing. Counting what was printed instead mistakes a quiet follow for an
     * unserved one: a follow's every attach opens by re-sending the window the member holds, and after an
     * idle drop -- a proxy closing a quiet connection is enough -- all of that window was shown before. A
     * healthy follow budgeted on what it printed ends after a few such drops, saying no member serves it;
     * a quiet stream is not the same as a stream that cannot attach.
     */
    private int streamAcrossMembers(
            AtomicInteger frames, Supplier<String> attach, ToIntFunction<String> renderRefusal) {
        streamCancelled = false;
        int barren = 0;
        while (true) {
            int before = frames.get();
            String refusal = attach.get();
            if (refusal != null) {
                return renderRefusal.applyAsInt(refusal);
            }
            if (isStreamCancelled() || Thread.currentThread().isInterrupted()) {
                // a stream ends because the user stopped it, which is the way it is meant to end
                return Cli.EXIT_OK;
            }
            barren = frames.get() > before ? 0 : barren + 1;
            if (barren >= MAX_BARREN_ATTACHES) {
                printDiagnostic(commandLine.getErr(), CliError.STREAM_NO_FRAMES,
                        Map.of("attempts", MAX_BARREN_ATTACHES));
                return Cli.EXIT_DIAGNOSTIC;
            }
            if (!failover()) {
                // failover already said the connection is lost, and took the session offline saying it
                return Cli.EXIT_DIAGNOSTIC;
            }
        }
    }

    /**
     * Reads the movement every interval for as long as the stream is open, and prints each reading's rate
     * against the one before it. A reading the face could not give resets the pair: the next one is a
     * first reading again, and says so, rather than a rate across a gap nobody measured.
     */
    private void followMovement(PrintWriter out, String id, MovementReading first, AtomicBoolean streamOver) {
        MovementReading previous = first;
        while (!streamOver.get() && !isStreamCancelled()) {
            try {
                Thread.sleep(WATCH_MOVEMENT_INTERVAL.toMillis());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
            if (streamOver.get() || isStreamCancelled()) {
                return;
            }
            MovementReading now = movementOf(readMetrics(id));
            String line;
            if (now == null) {
                line = "not known -- no records counter is published";
            } else if (previous == null) {
                line = "not known yet -- one reading; a rate follows in "
                        + MovementReading.human(WATCH_MOVEMENT_INTERVAL.toSeconds());
            } else {
                line = MovementReading.describe(now.since(previous)) + " \u00b7 lag " + now.describeLag();
            }
            out.println(id + "  moving  " + line);
            out.flush();
            previous = now;
        }
    }

    /**
     * {@code logs <pipeline-id> --follow} — streams the pipeline's node-local log tail and each newly
     * appended line over the websocket ({@code tail -f}), until the connection ends or the user interrupts
     * (Ctrl-C). A missing id is a benign usage line.
     */
    private int logsFollow(List<String> words) {
        String id = streamTargetId(words, "--follow");
        if (id == null) {
            return Cli.EXIT_USAGE;
        }
        PrintWriter out = commandLine.getOut();
        AtomicInteger frames = new AtomicInteger();
        PrintedLogTail printed = new PrintedLogTail();
        return streamAcrossMembers(frames, () -> {
            printed.attaching();
            return controlPlane.followLogs(session.landingNode(), session.credential(), id,
                    (pipelineId, lines) -> {
                        // Counted before the window is measured against what was printed: an opening
                        // frame that only repeats lines already shown is still this member serving it.
                        frames.incrementAndGet();
                        List<RemoteLogLine> fresh = printed.notYetPrinted(lines);
                        if (fresh.isEmpty()) {
                            return;
                        }
                        fresh.forEach(line -> out.println(renderLogLine(line)));
                        out.flush();
                    },
                    this::isStreamCancelled);
        }, code -> renderStreamRefusal(code, id));
    }

    /**
     * Renders the coded refusal a stream was deliberately closed with — the server ended the watch or
     * follow because it can never be served (e.g. the id was never applied), not because the connection
     * dropped. The close frame carries only the code, so the message is rendered locally from the bundled
     * catalog with the id this stream was for; it prints as a refusal, on stderr, exactly like its
     * one-shot twin would have been.
     */
    private int renderStreamRefusal(String code, String pipelineId) {
        Map<String, Object> params = Map.of("pipeline", pipelineId);
        MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(code, params);
        renderRejection(code, rendered.message(), params);
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * The pipeline id operand for a streaming verb ({@code <verb> <pipeline-id> <flag>}), the {@code flag}
     * ignored wherever it appears; or {@code null} after a benign line when the id is missing or an
     * unsupported option is present.
     */
    private String streamTargetId(List<String> words, String flag) {
        PrintWriter err = commandLine.getErr();
        String id = null;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals(flag)) {
                continue;
            }
            if (word.startsWith("-")) {
                err.println(words.get(0) + ": options are not supported on a connected verb yet");
                err.flush();
                return null;
            }
            if (id == null) {
                id = word;
            }
        }
        if (id == null || id.isBlank()) {
            err.println(words.get(0) + ": missing operand (usage: " + words.get(0) + " <pipeline-id> " + flag + ")");
            err.flush();
            return null;
        }
        return id;
    }

    /**
     * The pipeline id operand shared by the observation read verbs ({@code <verb> <pipeline-id>}), or
     * {@code null} after a benign usage line when it is missing — a read names exactly one pipeline.
     */
    private String readTargetId(List<String> words) {
        if (words.size() < 2 || words.get(1).isBlank()) {
            PrintWriter err = commandLine.getErr();
            err.println(words.get(0) + ": missing operand (usage: " + words.get(0) + " <pipeline-id>)");
            err.flush();
            return null;
        }
        return words.get(1);
    }

    /**
     * What a pipeline's join steps derive their output columns to be, three sides at a time, and — with
     * {@code --accept} — the one act that re-reads the sources and takes today's answer as the shape to
     * hold them to from here.
     *
     * <p><b>{@code --accept} is the whole of "the database is the truth".</b> A pipeline holds its own
     * copy of what its sources were discovered to be, so that the shape of a run's input cannot move
     * under a run already using it; this is the act that re-takes that copy and works every step below
     * it out again. Refused while a job is carrying the pipeline: the run is safe either way, but a
     * record that no longer describes the job going on is not.
     *
     * <p>The accept is a flag on this verb rather than one on {@code start} deliberately. What makes the
     * check worth having is the one moment a person looks at the difference and decides; a flag on the
     * start is typed once and then lives in a script, which is the same as not checking.
     */
    private static final String AGGREGATE_USAGE =
            "aggregate <pipeline-id> <step> [--group <name=value,...>] [--repair]";

    /**
     * Checks a running aggregate step's groups against the rows the step holds for them, and with
     * {@code --repair} writes them again from those rows.
     *
     * <p><b>What a clean answer means is printed with every answer.</b> The check compares each group's
     * totals with the step's own stored rows. It reads neither the source nor the target, so it cannot
     * say the view matches the source, and a line that let it be read that way would be believed for
     * something nobody looked at.
     *
     * <p>Without {@code --group} it walks every group, a page at a time; the step answers each page
     * between two of its own updates, so the walk does not stop the pipeline. With {@code --group} it
     * looks at that one group, named by every name under the step's {@code groupBy:}; a name with no
     * value is the null of that column.
     */
    private int aggregateOnline(List<String> words) {
        PrintWriter err = commandLine.getErr();
        if (words.size() < 3 || words.get(1).isBlank() || words.get(2).isBlank() || words.get(2).startsWith("--")) {
            err.println("aggregate: usage: " + AGGREGATE_USAGE);
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String id = words.get(1);
        String step = words.get(2);
        boolean repair = false;
        Map<String, String> group = null;
        for (int i = 3; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("--repair") && !repair) {
                repair = true;
            } else if (word.equals("--group") && group == null && i + 1 < words.size()) {
                group = groupNamed(words.get(++i));
            } else if (word.startsWith("--group=") && group == null) {
                group = groupNamed(word.substring("--group=".length()));
            } else {
                err.println("aggregate: usage: " + AGGREGATE_USAGE);
                err.flush();
                return Cli.EXIT_USAGE;
            }
        }
        int groups = 0;
        long conflicts = 0;
        long withheld = 0;
        List<AggregateCheckOutcome.Finding> findings = new ArrayList<>();
        String after = null;
        while (true) {
            boolean repairing = repair;
            Map<String, String> named = group;
            String from = after;
            AggregateCheckOutcome outcome = withFailover(() -> controlPlane.aggregateCheck(
                    session.landingNode(), session.credential(), id, step, repairing, named, from),
                    o -> o instanceof AggregateCheckOutcome.Unreachable);
            switch (outcome) {
                case AggregateCheckOutcome.Found found -> {
                    groups += found.groups();
                    findings.addAll(found.findings());
                    conflicts = found.conflicts();
                    withheld = found.withheld();
                    after = found.next();
                }
                case AggregateCheckOutcome.Rejected rejected -> {
                    return renderRejection(rejected.code(), rejected.message());
                }
                case AggregateCheckOutcome.Unreachable ignored -> {
                    return reportRequestFailed();
                }
            }
            if (after == null || group != null) {
                break;
            }
        }
        renderAggregateCheck(commandLine.getOut(), step, repair, groups, findings, conflicts, withheld);
        return Cli.EXIT_OK;
    }

    /** {@code name=value,...} as a group: a name with no {@code =} is the null of that column. */
    private static Map<String, String> groupNamed(String text) {
        Map<String, String> group = new LinkedHashMap<>();
        if (text.isEmpty()) {
            return group;
        }
        for (String pair : text.split(",", -1)) {
            int at = pair.indexOf('=');
            group.put(at < 0 ? pair : pair.substring(0, at), at < 0 ? null : pair.substring(at + 1));
        }
        return group;
    }

    private static String groupShown(Map<String, String> group) {
        if (group.isEmpty()) {
            return "(the one group)";
        }
        StringBuilder shown = new StringBuilder();
        group.forEach((name, value) -> shown.append(shown.isEmpty() ? "" : ",").append(name)
                .append(value == null ? "" : "=" + value));
        return shown.toString();
    }

    private static void renderAggregateCheck(PrintWriter out, String step, boolean repair, int groups,
            List<AggregateCheckOutcome.Finding> findings, long conflicts, long withheld) {
        long differing = findings.stream().filter(finding -> finding.verdict().equals("mismatch")).count();
        long undecided = findings.stream().filter(finding -> finding.verdict().equals("inconclusive")).count();
        if (groups == 1 && findings.size() == 1 && findings.getFirst().verdict().equals("absent")) {
            out.println(step + ": the step holds no group " + groupShown(findings.getFirst().group())
                    + "; nothing was " + (repair ? "written or sent" : "compared"));
            out.println("A group is named by the values its rows were grouped by. List the groups with a check of every group.");
            out.flush();
            return;
        }
        out.println(step + ": " + groups + (groups == 1 ? " group " : " groups ") + (repair ? "written again from " : "compared with ")
                + (groups == 1 ? "its" : "their") + " rows, " + differing + (repair ? " had differed" : (differing == 1 ? " differs" : " differ"))
                + (undecided == 0 ? "" : ", " + undecided + " too large to decide"));
        for (AggregateCheckOutcome.Finding finding : findings) {
            StringBuilder line = new StringBuilder("  ").append(groupShown(finding.group())).append("  ");
            switch (finding.verdict()) {
                case "mismatch" -> line.append(repair ? "rewritten: " : "differs: ").append(String.join(", ", finding.fields()));
                case "inconclusive" -> line.append("too large to decide; nothing was ").append(repair ? "changed" : "claimed");
                default -> line.append("matches its rows");
            }
            if (finding.code() != null) {
                line.append("  [cannot be given exactly: ").append(finding.code())
                        .append(finding.field() == null ? "" : " on " + finding.field()).append(']');
            }
            out.println(line);
        }
        if (conflicts > 0 || withheld > 0) {
            out.println("since the step started: " + conflicts + " input events not applied, " + withheld
                    + " times a group was sent at its last good values");
        }
        out.println("This compares the step's totals with the rows the step holds. It does not read the source or the target.");
        out.flush();
    }

    private int derivedSchemaOnline(List<String> words) {
        String id = readTargetId(words);
        if (id == null) {
            return Cli.EXIT_USAGE;
        }
        boolean accept = words.size() > 2 && "--accept".equals(words.get(2));
        if (words.size() > 3 || (words.size() == 3 && !accept)) {
            PrintWriter err = commandLine.getErr();
            err.println("derived-schema: usage: derived-schema <pipeline-id> [--accept]");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        DerivedSchemaOutcome outcome = accept
                ? withFailover(() -> controlPlane.acceptDerivedSchema(
                        session.landingNode(), session.credential(), id),
                        o -> o instanceof DerivedSchemaOutcome.Unreachable)
                : withFailover(() -> controlPlane.derivedSchema(
                        session.landingNode(), session.credential(), id),
                        o -> o instanceof DerivedSchemaOutcome.Unreachable);
        PrintWriter out = commandLine.getOut();
        return switch (outcome) {
            case DerivedSchemaOutcome.Found found -> {
                if (found.steps().isEmpty()) {
                    out.println("no derived columns");
                } else {
                    found.steps().forEach(step -> renderDerivedStep(out, step));
                }
                if (accept) {
                    out.println("accepted: the sources were re-read, and the columns above are what the next start is held to");
                }
                out.flush();
                yield Cli.EXIT_OK;
            }
            case DerivedSchemaOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case DerivedSchemaOutcome.Unreachable ignored -> reportRequestFailed();
        };
    }

    /**
     * One step's columns, three sides across: what was recorded, what is derived now, and what the
     * target declares. An absent side prints as {@code -} rather than blank, so a column that is missing
     * on one side cannot be misread as one whose value failed to render.
     */
    private static void renderDerivedStep(PrintWriter out, RemoteDerivedStep step) {
        out.println(step.step() + "  ->  " + step.targetTable()
                + (step.targetKnown() ? "" : "  (target columns unknown: nothing has discovered it)"));
        out.println("  column                          recorded              derived               target");
        step.columns().forEach(column -> out.println("  "
                + pad(column.column(), 32) + pad(column.recorded(), 22)
                + pad(column.derived(), 22) + cell(column.target())));
    }

    private static String pad(String value, int width) {
        String cell = cell(value);
        return cell.length() >= width ? cell + " " : cell + " ".repeat(width - cell.length());
    }

    /** An absent side, printed so that it reads as absent rather than as an empty value. */
    private static String cell(String value) {
        return value == null ? "-" : value;
    }

    /**
     * One table's snapshot progress: {@code rowsDone/rowsTotal (donePct%)} when the total is known, or
     * {@code rowsDone/?} when it is unavailable — honest partial data, never faked as a percentage. Then
     * {@code landed} once the target has durably confirmed the whole load, or {@code landing} while it has not;
     * neither from a server that does not say.
     */
    private static String renderProgress(RemoteTableSnapshot progress) {
        String counted = progress.rowsTotal() != null && progress.donePct() != null
                ? progress.rowsDone() + "/" + progress.rowsTotal() + " (" + progress.donePct() + "%)"
                : progress.rowsDone() + "/?";
        if (progress.landed() == null) {
            return counted;
        }
        return counted + (progress.landed() ? "  landed" : "  landing");
    }

    /**
     * Runs an online call, and if the landing node could not answer it, fails over to another member and
     * retries the call once against the new landing node. When {@link #failover} cannot re-land, the
     * original unreachable outcome is returned (and the session is now offline). The unreachable predicate
     * lets one wrapper serve every verb's distinct sealed outcome type.
     */
    private <T> T withFailover(Supplier<T> call, Predicate<T> unreachable) {
        T outcome = call.get();
        if (unreachable.test(outcome) && failover()) {
            return call.get();
        }
        return outcome;
    }

    /**
     * Reads every {@code *.tap.yml} under a path (recursively for a directory) as drafts, in name order,
     * with each file's {@code ${...}} references substituted from this session's environment.
     *
     * <p>Substituting here, rather than letting the server do it, is what keeps the variables read the
     * author's own: this side loads the files, so this side resolves them, and only values cross the
     * wire. The drafts stay raw text otherwise — the server remains the only parser.
     */
    private List<LocalDraft> collectDrafts(Path target, UnaryOperator<String> lookup) throws IOException {
        List<LocalDraft> drafts = new ArrayList<>();
        if (Files.isDirectory(target)) {
            try (var files = Files.walk(target)) {
                List<Path> yamls = files.filter(Files::isRegularFile)
                        .filter(f -> f.getFileName().toString().endsWith(".tap.yml"))
                        .sorted()
                        .toList();
                for (Path f : yamls) {
                    drafts.add(draft(target.relativize(f).toString(), f, lookup));
                }
            } catch (UncheckedIOException e) {
                // Files.walk surfaces a mid-traversal access error (an unreadable or concurrently-removed
                // subdirectory) as an unchecked wrapper thrown from the terminal operation; normalize it to
                // the checked IOException the caller renders as a benign "cannot read" line rather than
                // letting it escape and crash the read loop.
                throw e.getCause() != null ? e.getCause() : new IOException(e.getMessage(), e);
            }
        } else if (Files.isRegularFile(target)) {
            drafts.add(draft(target.getFileName().toString(), target, lookup));
        }
        return drafts;
    }

    /** Reads one artifact and resolves its references, naming the file on whatever it refuses. */
    private LocalDraft draft(String source, Path file, UnaryOperator<String> lookup) throws IOException {
        String text = Files.readString(file);
        try {
            return new LocalDraft(source, Interpolator.interpolate(text, lookup));
        } catch (DslException e) {
            throw e.withSource(source);
        }
    }

    // ---- up: the composite that brings a workspace to running -----------------------------------------

    /**
     * The server's own code for a connector that is not registered. Checked on this side before anything
     * is applied, because the server would refuse the same way later — after the sources were written.
     * Carried as the canonical code string, the way every server code reaches this ring.
     */
    private static final String CONNECTOR_NOT_REGISTERED = io.tapstate.core.common.ConnectorErrorDefinitions.NOT_REGISTERED.code();
    /**
     * The server's code for a connector that could not complete its connection test, carried as a
     * string for the same reason: it is the server's word, and a preflight that reports a check the
     * connector failed without a code of its own reports it under the code the server would have used.
     */
    private static final String CONNECTOR_TEST_FAILED = io.tapstate.core.common.ConnectorErrorDefinitions.TEST_FAILED.code();

    /** The pipeline state under which there is nothing left to start, as the server spells it. */
    private static final String RUNNING = "RUNNING";

    /** The apply change under which a resource was already what the workspace says. */
    private static final String UNCHANGED = "UNCHANGED";

    /** What {@code up}'s words asked for. */
    private record UpOptions(String server, Path workdir, OutputFormat format, boolean startLocal, String user,
                             boolean yes) {
    }

    /**
     * {@code up [--server <url>] [--yes] [-o text|json|yaml] [-w <dir>]} — brings the bound workspace to
     * running through the same calls the individual verbs make, in a fixed order: reach and check the
     * server, apply the sources, discover each source the pipelines read, apply the workspace,
     * start every pipeline. It stops at the first stage that fails and names the stage, the resource and
     * the code. Run on a workspace that is already up it changes nothing and says so.
     *
     * <p>The target is reached the way every online verb reaches one — the workspace's binding, or the
     * explicit {@code --server} resolved as a temporary target and never written back — and the credential
     * is the saved session, resumed the same way. {@code --yes} is accepted for scripts; there is nothing
     * to ask.
     */
    private int up(List<String> words) {
        PrintWriter err = commandLine.getErr();
        UpOptions options = parseUpOptions(words);
        if (options == null) {
            return Cli.EXIT_USAGE;
        }
        Path workspace = options.workdir() != null ? workdir.resolve(options.workdir()).normalize() : workdir;
        boolean connectedHere = false;
        if (options.server() != null || !session.isConnected()) {
            if (contextResolver == null) {
                printDiagnostic(err, CliError.NOT_CONNECTED, Map.of("verb", "up"));
                return Cli.EXIT_VERB_UNAVAILABLE;
            }
            // The workspace's first up is where the server question is asked - and the only place. All
            // contact with a server belongs to this verb; `new` wrote files and learned nothing. On a
            // workspace that is already bound, --server keeps its old meaning: an override for this run.
            boolean bindHere = contextManager != null && !boundAlready(workspace);
            if (bindHere) {
                int bound = bindWorkspace(workspace, options);
                if (bound != Cli.EXIT_OK) {
                    return bound;
                }
            }
            int resolved = resolveTarget("up", bindHere ? null : options.server(), workspace);
            if (resolved != Cli.EXIT_OK) {
                return resolved;
            }
            connectedHere = true;
        }
        int prepared = prepareCredential(false);
        if (prepared != Cli.EXIT_OK) {
            return prepared;
        }
        if (!session.isAuthenticated()) {
            printDiagnostic(err, CliError.NOT_AUTHENTICATED, Map.of("verb", "up"));
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        return new UpRun(workspace, options.format(), connectedHere, options.yes()).run();
    }

    /**
     * Binds {@code workspace} to the server {@code --server} names, or to the one asked for at a
     * terminal. Reached only while the directory is unbound, so the question is asked once per
     * workspace rather than once per run. A script that named neither a server nor {@code --start-local}
     * is refused rather than bound to whatever happens to be listening on this machine.
     *
     * @return {@link Cli#EXIT_OK} when the workspace is bound, or the code the failure is reported with
     */
    /** Whether the workspace already names a server, which is what makes the question a first-run one. */
    private boolean boundAlready(Path workspace) {
        return java.nio.file.Files.isDirectory(workspace)
                && contextManager.contextBoundExactlyTo(workspace).isPresent();
    }

    private int bindWorkspace(Path workspace, UpOptions options) {
        ControlPlaneClient probe = controlPlane;
        AuthService auth = authService != null ? authService
                : HomeStores.auth(homeDir, probe, java.time.Clock.systemUTC());
        LocalStack stack = localStack != null ? localStack : LocalStack.under(homeDir, probe, env);
        PrintWriter out = commandLine.getOut();
        ServerBinding binding = new ServerBinding(contextManager, probe, auth, stack, env,
                options.yes() ? null : prompter, quiet ? null : out);
        URI named = options.server() == null ? null : ServerBinding.serverUrl(options.server());
        if (options.server() != null && named == null) {
            commandLine.getErr().println("up: --server must be an http(s) URL, e.g. "
                    + ServerBinding.DEFAULT_SERVER_TEXT);
            commandLine.getErr().flush();
            return Cli.EXIT_USAGE;
        }
        try {
            binding.bind(workspace, named, options.startLocal(), options.user());
            return Cli.EXIT_OK;
        } catch (io.tapstate.core.common.TapstateException refused) {
            // Reported as preflight: binding is what "the server is reachable" means before there is a
            // server to reach, and the run has five stages by contract - this is not a sixth.
            return reportBindFailure(options.format(), workspace, refused.code(), refused.args());
        } catch (java.io.IOException unreadable) {
            return reportBindFailure(options.format(), workspace, CliError.WORKSPACE_UNREADABLE,
                    Map.of("path", workspace.toString(), REASON_PARAM, String.valueOf(unreadable.getMessage())));
        }
    }

    /** One binding failure, rendered in whichever form the run asked for, the way a stage failure is. */
    private int reportBindFailure(OutputFormat format, Path workspace, TapstateErrorCode code,
            Map<String, Object> args) {
        MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(code, args);
        String solution = rendered.solution();
        List<String> remedy = present(solution) && !hasUnboundName(solution) ? List.of(solution) : List.of();
        return reportUpFailure(format, UpCmd.STAGE_PREFLIGHT, workspace.toString(), code.code(),
                rendered.message(), args, remedy);
    }

    /** Parses {@code up}'s flags; a usage line and {@code null} on anything else. It takes no operand. */
    private UpOptions parseUpOptions(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String server = null;
        Path target = null;
        OutputFormat format = OutputFormat.TEXT;
        boolean startLocal = false;
        String user = null;
        boolean yes = false;
        for (int i = 1; i < words.size(); i++) {
            String word = words.get(i);
            if (word.equals("--server")) {
                if (i + 1 >= words.size()) {
                    return upUsage("--server needs a URL");
                }
                server = words.get(++i);
            } else if (word.startsWith("--server=")) {
                server = word.substring("--server=".length());
            } else if (word.equals("-w") || word.equals("--workdir")) {
                if (i + 1 >= words.size()) {
                    return upUsage(word + " needs a directory");
                }
                target = Path.of(words.get(++i));
            } else if (word.startsWith("-w=") || word.startsWith("--workdir=")) {
                target = Path.of(word.substring(word.indexOf('=') + 1));
            } else if (word.equals("-o") || word.equals("--output")) {
                if (i + 1 >= words.size()) {
                    return upUsage(word + " needs a format (text|json|yaml)");
                }
                OutputFormat chosen = outputFormat(words.get(++i));
                if (chosen == null) {
                    return upUsage("unknown output format '" + words.get(i) + "' (expected text|json|yaml)");
                }
                format = chosen;
            } else if (word.equals("--start-local")) {
                startLocal = true;
            } else if (word.equals("-u") || word.equals("--user")) {
                if (i + 1 >= words.size()) {
                    return upUsage(word + " needs a name");
                }
                user = words.get(++i);
            } else if (word.startsWith("-u=") || word.startsWith("--user=")) {
                user = word.substring(word.indexOf('=') + 1);
            } else if (UNATTENDED.contains(word)) {
                yes = true;
            } else if (word.startsWith("-")) {
                return upUsage("unknown option '" + word + "'");
            } else {
                return upUsage("unexpected operand '" + word + "'");
            }
        }
        return new UpOptions(server, target, format, startLocal, user, yes);
    }

    private UpOptions upUsage(String reason) {
        PrintWriter err = commandLine.getErr();
        err.println("up: " + reason
                + " (usage: up [--server <url>] [-u <name>] [--start-local] [--yes] [-o text|json|yaml] [-w <dir>])");
        err.flush();
        return null;
    }

    /** One workspace artifact as {@code up} read it: the draft it will send, and what it declares. */
    private record UpDraft(LocalDraft draft, Resource resource) {
        String id() {
            return resource.id();
        }

        String kind() {
            return resource.kind();
        }
    }

    /**
     * One run of {@code up}: the drafts it read, what each stage found, and the summary. The stages run
     * in order and each answers a status; the first that is not success ends the run, already reported.
     *
     * <p>Convergence is decided from what the server answers, never assumed: an apply item that comes
     * back unchanged, a source whose model is already stored, a pipeline whose status is already running
     * — each is noted on its line, and a run in which every stage found its work done says so in the
     * state line. Nothing is re-started, re-discovered or forced.
     */
    private final class UpRun {
        private final Path workspace;
        private final OutputFormat format;
        private final List<URI> originalSeeds;
        /** Whether this run made the connection, in which case the connect's probe was the reachability check. */
        private final boolean connectedHere;
        private List<UpDraft> drafts = List.of();
        /** Each applied resource's change, as the server reported it. */
        private final Map<String, String> changes = new LinkedHashMap<>();
        /** What the stages had to say about each resource they left alone. */
        private final Map<String, List<String>> notes = new LinkedHashMap<>();
        /** Each pipeline's state after the start stage, as the server reports it. */
        private final Map<String, String> states = new LinkedHashMap<>();
        /** What each pipeline's start checks said when it was started, for the structured summary. */
        private final Map<String, Map<String, Object>> startChecks = new LinkedHashMap<>();
        /** Whether {@code --yes} was given: it also answers every start check question as configured. */
        private final boolean yes;
        private boolean nothingToDo = true;

        UpRun(Path workspace, OutputFormat format, boolean connectedHere, boolean yes) {
            this.workspace = workspace;
            this.format = format;
            this.originalSeeds = List.copyOf(session.seeds());
            this.connectedHere = connectedHere;
            this.yes = yes;
        }

        int run() {
            int status = preflight();
            if (status == Cli.EXIT_OK) {
                status = apply(UpCmd.STAGE_APPLY_SOURCES, sources());
            }
            if (status == Cli.EXIT_OK) {
                status = discover();
            }
            if (status == Cli.EXIT_OK) {
                status = apply(UpCmd.STAGE_APPLY_WORKSPACE, workspaceBatch(), rest());
            }
            if (status == Cli.EXIT_OK) {
                status = start();
            }
            if (status != Cli.EXIT_OK) {
                return status;
            }
            summary();
            return Cli.EXIT_OK;
        }

        /**
         * Everything that can be found wrong before anything is written: the workspace reads and holds
         * a pipeline whose sources it also holds, the server answers, every connector those sources need
         * is registered on that server, and every source's own database answers the connector's test.
         *
         * <p>The workspace is read before the server is asked anything: it is local, and a workspace
         * that cannot be read or has nothing to start needs no server to be refused.
         */
        private int preflight() {
            int read = readWorkspace();
            if (read != Cli.EXIT_OK) {
                return read;
            }
            if (!connectedHere && !landingAnswers()) {
                return failure(UpCmd.STAGE_PREFLIGHT, failureTarget(session.landingNode()), CliError.CONNECT_FAILED,
                        Map.of(SEEDS_PARAM, failureTarget(session.landingNode())));
            }
            Set<String> local = sources().stream().map(UpDraft::id).collect(Collectors.toSet());
            for (UpDraft pipeline : pipelines()) {
                for (SourceRef sourceRef : ((PipelineResource) pipeline.resource()).sources()) {
                    String source = sourceRef.id();
                    if (!local.contains(source)) {
                        return failure(UpCmd.STAGE_PREFLIGHT, source, CliError.RESOURCE_NOT_FOUND, Map.of("id", source));
                    }
                }
            }
            Set<String> registered;
            switch (listConnectors()) {
                case ConnectorListOutcome.Listed listed -> registered = listed.connectors().stream()
                        .filter(connector -> "registered".equals(connector.origin()))
                        .map(CatalogConnector::id).collect(Collectors.toSet());
                case ConnectorListOutcome.Rejected rejected -> {
                    return failure(UpCmd.STAGE_PREFLIGHT, failureTarget(session.landingNode()),
                            rejected.code(), rejected.message(), Map.of());
                }
                case ConnectorListOutcome.Unreachable ignored -> {
                    return unreachable(UpCmd.STAGE_PREFLIGHT, failureTarget(session.landingNode()));
                }
            }
            for (UpDraft source : sources()) {
                String connector = ((SourceResource) source.resource()).connector();
                if (!registered.contains(connector)) {
                    Map<String, Object> params = Map.of("connector", connector);
                    return failure(UpCmd.STAGE_PREFLIGHT, source.id(), CONNECTOR_NOT_REGISTERED,
                            MessageCatalog.bundled().render(CONNECTOR_NOT_REGISTERED, params).message(), params);
                }
            }
            for (UpDraft source : sources()) {
                int reachable = reachable(source);
                if (reachable != Cli.EXIT_OK) {
                    return reachable;
                }
            }
            return Cli.EXIT_OK;
        }

        /**
         * Asks the connector, through the same call {@code test} makes, whether one source's database
         * answers with the settings the workspace declares. Every source is tested on every run,
         * converged ones included: the database is the one thing in the workspace that can go away
         * between two runs without any file changing, and the stages after this one all knock on it.
         *
         * <p>A report that did not pass is reported from its first failing check: the connector's own
         * code when it gave one, else the catalog's connector-test code, with the check's message as
         * the message and the check's reason and remedy as the next action. Passing is decided the way
         * {@code test} decides its exit status - any outcome but {@code FAILED} - so the two verbs can
         * never disagree about the same report.
         */
        private int reachable(UpDraft source) {
            SourceResource declared = (SourceResource) source.resource();
            switch (testConnectionFor(source.id(), declared.connector(), declared.config())) {
                case ConnectionTestOutcome.Tested tested -> {
                    ConnectionReport report = tested.report();
                    if (reportStatus(report) == Cli.EXIT_OK) {
                        return Cli.EXIT_OK;
                    }
                    ConnectionReport.Check failed = report.checks().stream()
                            .filter(c -> "FAILED".equalsIgnoreCase(c.status()))
                            .findFirst().orElse(null);
                    if (failed == null) {
                        Map<String, Object> params = Map.of("connector", declared.connector(),
                                "detail", "the report names no failing check");
                        return failure(UpCmd.STAGE_PREFLIGHT, source.id(), CONNECTOR_TEST_FAILED,
                                MessageCatalog.bundled().render(CONNECTOR_TEST_FAILED, params).message(), params);
                    }
                    String headline = readable(failed.message());
                    String message = headline != null ? headline : failed.name();
                    List<String> remedy = Stream.of(readable(failed.reason()), readable(failed.solution()))
                            .filter(Objects::nonNull).toList();
                    if (present(failed.connectorErrorCode())) {
                        return failure(UpCmd.STAGE_PREFLIGHT, source.id(), failed.connectorErrorCode().trim(), message,
                                Map.of("check", failed.name()), remedy);
                    }
                    Map<String, Object> params = Map.of("connector", declared.connector(), "detail", message);
                    return failure(UpCmd.STAGE_PREFLIGHT, source.id(), CONNECTOR_TEST_FAILED, message, params, remedy);
                }
                case ConnectionTestOutcome.Rejected rejected -> {
                    return failure(UpCmd.STAGE_PREFLIGHT, source.id(), rejected.code(), rejected.message(), Map.of());
                }
                case ConnectionTestOutcome.TimedOut ignored -> {
                    return failure(UpCmd.STAGE_PREFLIGHT, source.id(), CliError.REQUEST_TIMED_OUT,
                            Map.of(SERVER_PARAM, failureTarget(session.landingNode())));
                }
                case ConnectionTestOutcome.Unreachable ignored -> {
                    return unreachable(UpCmd.STAGE_PREFLIGHT, source.id());
                }
            }
        }

        /**
         * Reads the workspace into drafts — references resolved from its {@code .env} first, then the
         * environment — and parses each so the stages know what is a source, what is a pipeline, and
         * what each reads. The server stays the parser of record: what it is sent is the draft text.
         */
        private int readWorkspace() {
            List<LocalDraft> read;
            try {
                read = collectDrafts(workspace, DotEnv.layered(workspace, env));
            } catch (IOException e) {
                String reason = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                return failure(UpCmd.STAGE_PREFLIGHT, workspace.toString(), CliError.WORKSPACE_UNREADABLE,
                        Map.of("path", workspace.toString(), REASON_PARAM, reason));
            } catch (DslException e) {
                return failure(UpCmd.STAGE_PREFLIGHT, e.source(), e.code(), e.args());
            }
            List<UpDraft> parsed = new ArrayList<>();
            DslParser parser = new DslParser();
            for (LocalDraft draft : read) {
                try {
                    parsed.add(new UpDraft(draft, parser.parse(draft.content())));
                } catch (DslException e) {
                    return failure(UpCmd.STAGE_PREFLIGHT, draft.source(), e.code(), e.args());
                }
            }
            drafts = parsed;
            if (pipelines().isEmpty()) {
                return failure(UpCmd.STAGE_PREFLIGHT, workspace.toString(), CliError.WORKSPACE_HAS_NO_PIPELINE,
                        Map.of("path", workspace.toString()));
            }
            return Cli.EXIT_OK;
        }

        private List<UpDraft> sources() {
            return drafts.stream().filter(d -> d.kind().equals("source")).toList();
        }

        private List<UpDraft> pipelines() {
            return drafts.stream().filter(d -> d.kind().equals("pipeline")).toList();
        }

        /** What the workspace apply stage answers for: everything the apply-sources stage did not. */
        private List<UpDraft> rest() {
            return drafts.stream().filter(d -> !d.kind().equals("source")).toList();
        }

        /**
         * What that stage sends, which is the whole workspace. An apply batch is one closure - every
         * reference in it resolves inside it - so a batch of pipelines alone is refused: their
         * {@code source:} references name resources that are stored but are not in the batch. The sources
         * were applied a stage earlier so discovery could run, and they ride along here unchanged.
         */
        private List<UpDraft> workspaceBatch() {
            return drafts;
        }

        /** Applies one batch as {@code apply} would, recording each item's change; an empty batch is skipped. */
        private int apply(String stage, List<UpDraft> batch) {
            return apply(stage, batch, batch);
        }

        /**
         * The same, for a stage whose batch is wider than what the stage is about: {@code subjects} are
         * the resources the stage answers for, and a refusal that names none of its own is reported
         * against them rather than against everything the batch had to carry.
         */
        private int apply(String stage, List<UpDraft> batch, List<UpDraft> subjects) {
            if (batch.isEmpty()) {
                return Cli.EXIT_OK;
            }
            List<String> ids = subjects.stream().map(UpDraft::id).toList();
            switch (applyDrafts(session.landingNode(), batch.stream().map(UpDraft::draft).toList())) {
                case ApplyOutcome.Applied applied -> {
                    for (ApplyOutcome.Item item : applied.items()) {
                        // A resource an earlier stage already applied keeps that stage's verdict: it is
                        // carried again only to close this batch's references, and the echo would report
                        // the source that was just created as unchanged.
                        if (changes.containsKey(item.id())) {
                            continue;
                        }
                        changes.put(item.id(), item.change());
                        if (item.change().equalsIgnoreCase(UNCHANGED)) {
                            note(item.id(), "apply: unchanged");
                        } else {
                            nothingToDo = false;
                        }
                    }
                    renderApplyWarnings(applied.warnings());
                    return Cli.EXIT_OK;
                }
                case ApplyOutcome.Rejected rejected -> {
                    return failure(stage, refusedId(rejected.params(), ids), rejected.code(), rejected.message(),
                            rejected.params());
                }
                case ApplyOutcome.Unreachable ignored -> {
                    return unreachable(stage, String.join(", ", ids));
                }
            }
        }

        /**
         * Discovers each source the pipelines read, once each, in the order they are first read. A
         * source the apply left unchanged is discovered only when the server holds no model for it yet:
         * discovery runs against the source's database, and a converged workspace must not keep
         * knocking on it.
         */
        private int discover() {
            Map<String, UpDraft> byId = new LinkedHashMap<>();
            for (UpDraft source : sources()) {
                byId.put(source.id(), source);
            }
            List<String> referenced = new ArrayList<>();
            for (UpDraft pipeline : pipelines()) {
                for (SourceRef sourceRef : ((PipelineResource) pipeline.resource()).sources()) {
                    String source = sourceRef.id();
                    if (!referenced.contains(source)) {
                        referenced.add(source);
                    }
                }
            }
            for (String id : referenced) {
                SourceResource source = (SourceResource) byId.get(id).resource();
                if (UNCHANGED.equalsIgnoreCase(changes.get(id))
                        && readSchema(id) instanceof ConnectionSchemaOutcome.Found) {
                    note(id, "discover: already discovered");
                    continue;
                }
                switch (discoverSchemaFor(id, source.connector(), source.config())) {
                    case ConnectionDiscoverSchemaOutcome.Discovered ignored -> nothingToDo = false;
                    case ConnectionDiscoverSchemaOutcome.Rejected rejected -> {
                        return failure(UpCmd.STAGE_DISCOVER, id, rejected.code(), rejected.message(), Map.of());
                    }
                    case ConnectionDiscoverSchemaOutcome.TimedOut ignored -> {
                        return failure(UpCmd.STAGE_DISCOVER, id, CliError.REQUEST_TIMED_OUT,
                                Map.of(SERVER_PARAM, failureTarget(session.landingNode())));
                    }
                    case ConnectionDiscoverSchemaOutcome.Unreachable ignored -> {
                        return unreachable(UpCmd.STAGE_DISCOVER, id);
                    }
                }
            }
            return Cli.EXIT_OK;
        }

        /**
         * Starts every pipeline that is not already running. One the apply left unchanged is asked its
         * status first and left alone when it is running; one that was created or updated is started
         * without asking, since its running copy is not the one just applied. The state each line
         * reports is read back after, from the server.
         */
        private int start() {
            StartFlow flow = startFlow("up");
            for (UpDraft pipeline : pipelines()) {
                String id = pipeline.id();
                if (UNCHANGED.equalsIgnoreCase(changes.get(id))
                        && readStatus(id) instanceof StatusOutcome.Found found
                        && RUNNING.equalsIgnoreCase(found.state())) {
                    note(id, "start: already running");
                    states.put(id, found.state().toLowerCase(Locale.ROOT));
                    continue;
                }
                String target;
                URI attemptedEndpoint = session.landingNode();
                StartFlow.Result result = flow.start(id, new StartFlow.Answering(yes, List.of(), format, true));
                URI resultingEndpoint = session.landingNode();
                switch (result.attempt()) {
                    case StartAttempt.Started started -> {
                        target = started.targetState();
                        if (started.checks() != null) {
                            startChecks.put(id, started.checks().raw());
                            for (var finding : started.checks().findings()) {
                                if (StartChecks.WARN.equals(finding.behavior())) {
                                    note(id, "start check: " + finding.message());
                                }
                            }
                        }
                    }
                    case StartAttempt.Stopped stopped -> {
                        // Stopped to ask, and nothing here could answer: this run had no terminal to ask at, or
                        // was told to print a document rather than ask. The way on is named, with the report.
                        return failure(UpCmd.STAGE_START, id, stopped.code(), stopped.message(), stopped.params(),
                                List.of("Answer at a terminal, run 'tapstate up --yes' to go ahead as configured, "
                                        + "or start it with 'tapstate start " + id + " --decide <check>=<answer>'."),
                                stopped.checks().raw());
                    }
                    case StartAttempt.Rejected rejected -> {
                        return failure(UpCmd.STAGE_START, id, rejected.code(), rejected.message(), rejected.params());
                    }
                    case StartAttempt.Unreachable unreachable -> {
                        if (unreachable.sent()) {
                            return failure(UpCmd.STAGE_START, id, CliError.START_MAY_HAVE_GONE_AHEAD,
                                    Map.of("pipeline", id, "server", failureTarget(
                                            resultingEndpoint == null ? attemptedEndpoint : resultingEndpoint)));
                        }
                        return unreachable(UpCmd.STAGE_START, id, resultingEndpoint);
                    }
                    case null -> {
                        return Cli.EXIT_DIAGNOSTIC;
                    }
                }
                nothingToDo = false;
                // The state a start was accepted into is what the server will publish; until it has, the
                // desired state is the truest word available.
                String state = readStatus(id) instanceof StatusOutcome.Found found ? found.state() : target;
                states.put(id, state.toLowerCase(Locale.ROOT));
            }
            return Cli.EXIT_OK;
        }

        private void note(String id, String note) {
            notes.computeIfAbsent(id, ignored -> new ArrayList<>()).add(note);
        }

        private void summary() {
            List<FirstRunSummary.UpPipeline> pipelines = pipelines().stream()
                    .map(p -> new FirstRunSummary.UpPipeline(p.id(), states.get(p.id()),
                            notes.getOrDefault(p.id(), List.of()), startChecks.get(p.id())))
                    .toList();
            List<FirstRunSummary.UpSource> sources = sources().stream()
                    .map(s -> new FirstRunSummary.UpSource(s.id(), notes.getOrDefault(s.id(), List.of())))
                    .toList();
            PrintWriter out = commandLine.getOut();
            switch (format) {
                case TEXT -> FirstRunSummary.upText(out, workspace, pipelines, sources, nothingToDo);
                case JSON -> out.println(JsonOut.write(FirstRunSummary.upEnvelope(workspace, pipelines, sources, nothingToDo)));
                case YAML -> out.println(YamlOut.write(FirstRunSummary.upEnvelope(workspace, pipelines, sources, nothingToDo)));
            }
            out.flush();
        }

        /** The resource a refusal is about: the one it names, else the whole batch it was about. */
        private static String refusedId(Map<String, Object> params, List<String> batch) {
            Object named = params.get("id");
            return named instanceof String id && !id.isBlank() ? id : String.join(", ", batch);
        }

        /** A stage that could not reach the server, after failover had its say. */
        private int unreachable(String stage, String on) {
            return unreachable(stage, on, session.landingNode());
        }

        private int unreachable(String stage, String on, URI attemptedEndpoint) {
            return failure(stage, on, CliError.CONNECT_FAILED, Map.of(SEEDS_PARAM, failureTarget(attemptedEndpoint)));
        }

        /** A failed request may have cleared the live session before its diagnostic is rendered. */
        private String failureTarget(URI attemptedEndpoint) {
            return attemptedEndpoint != null ? hostPort(attemptedEndpoint)
                    : originalSeeds.stream().map(Repl::hostPort).collect(Collectors.joining(", "));
        }

        /** A stage failed on a code raised on this side, rendered from the catalog. */
        private int failure(String stage, String on, TapstateErrorCode code, Map<String, Object> args) {
            return failure(stage, on, code.code(), MessageCatalog.bundled().render(code, args).message(), args);
        }

        /**
         * Reports the stage that failed, on what, and why, then stops: the message says what is wrong
         * and the catalog's remedy for that code — when it renders with the parameters in hand — says
         * what to do next. The machine forms carry the same fields as every coded diagnostic, plus the
         * stage and the resource.
         */
        private int failure(String stage, String on, String code, String message, Map<String, Object> params) {
            return failure(stage, on, code, message, params, List.of());
        }

        /**
         * The same report, with the next action supplied by the caller — a connector's own reason and
         * remedy for a check it failed — ahead of the catalog's. The catalog is asked only when the
         * caller had none: the connector was there and the catalog was not.
         */
        private int failure(String stage, String on, String code, String message, Map<String, Object> params,
                List<String> nextAction) {
            return failure(stage, on, code, message, params, nextAction, null);
        }

        /** The same report, carrying the start checks that stopped a start when there are any. */
        private int failure(String stage, String on, String code, String message, Map<String, Object> params,
                List<String> nextAction, Map<String, Object> checks) {
            List<String> remedyLines = nextAction;
            if (remedyLines.isEmpty()) {
                String solution = MessageCatalog.bundled().render(code, params).solution();
                remedyLines = present(solution) && !hasUnboundName(solution) ? List.of(solution) : List.of();
            }
            return reportUpFailure(format, stage, on, code, message, params, remedyLines, checks);
        }
    }

    /**
     * One {@code up} failure, in whichever form the run asked for: the machine forms carry the same
     * fields as every coded diagnostic plus the stage and the resource, and the text form names the
     * stage first because that is what a reader searches the help for. Held outside {@code UpRun}
     * because the stage that binds the workspace runs before there is an {@code UpRun} to report it,
     * and a failure there owes a caller reading {@code -o json} the same envelope as any other.
     */
    private int reportUpFailure(OutputFormat format, String stage, String on, String code, String message,
            Map<String, Object> params, List<String> remedyLines) {
        return reportUpFailure(format, stage, on, code, message, params, remedyLines, null);
    }

    private int reportUpFailure(OutputFormat format, String stage, String on, String code, String message,
            Map<String, Object> params, List<String> remedyLines, Map<String, Object> startChecks) {
        if (format != OutputFormat.TEXT) {
            Map<String, Object> document = new LinkedHashMap<>();
            document.put("code", code);
            document.put("severity", "ERROR");
            document.put("message", message);
            if (!remedyLines.isEmpty()) {
                document.put("solution", String.join(" ", remedyLines));
            }
            if (!params.isEmpty()) {
                document.put("params", new TreeMap<>(params));
            }
            document.put("stage", stage);
            document.put("on", on);
            if (startChecks != null) {
                document.put("startChecks", startChecks);
            }
            PrintWriter out = commandLine.getOut();
            out.println(format == OutputFormat.JSON ? JsonOut.write(document) : YamlOut.write(document));
            out.flush();
            return Cli.EXIT_DIAGNOSTIC;
        }
        PrintWriter err = commandLine.getErr();
        err.println(Ansi.AUTO.string("@|bold,red error:|@") + " up: " + stage + " failed on " + on
                + ": " + code + " — " + message);
        for (String line : remedyLines) {
            err.println("  " + line);
        }
        err.println("  (" + session.versions() + ")");
        err.flush();
        return Cli.EXIT_DIAGNOSTIC;
    }

    // ---- the calls the online verbs share --------------------------------------------------------------
    //
    // Each is one server call behind failover, taking typed arguments and answering the sealed outcome
    // untouched. The individual verb parses its words and renders the outcome around one of these; the
    // composite verb chains them. There is one way to apply, discover, start or read a pipeline from
    // here, whichever verb asked.

    /** Applies one batch without replaying a write whose result is unknown. */
    private ApplyOutcome applyDrafts(URI requestTarget, List<LocalDraft> drafts) {
        ApplyOutcome outcome = controlPlane.apply(requestTarget, session.credential(), drafts);
        if (outcome instanceof ApplyOutcome.Unreachable) {
            // Restore the session for subsequent calls; the server may have committed this write.
            failover();
        }
        return outcome;
    }

    /** Runs a schema discovery for a connection with the connector and settings it declares. */
    private ConnectionDiscoverSchemaOutcome discoverSchemaFor(
            String connectionId, String connector, Map<String, Object> config) {
        return withConnectionCancellation(() -> controlPlane.discoverSchema(
                session.landingNode(), session.credential(), connectionId, connector, config),
                o -> o instanceof ConnectionDiscoverSchemaOutcome.Unreachable);
    }

    /** Runs the connector's connection test for a connection with the connector and settings it declares. */
    private ConnectionTestOutcome testConnectionFor(String connectionId, String connector, Map<String, Object> config) {
        return withConnectionCancellation(() -> controlPlane.test(
                session.landingNode(), session.credential(), connectionId, connector, config),
                o -> o instanceof ConnectionTestOutcome.Unreachable);
    }

    /** Cancels an unbounded connection exchange on Ctrl-C without losing the session or retrying it. */
    private <T> T withConnectionCancellation(Supplier<T> call, Predicate<T> unreachable) {
        synchronized (this) {
            connectionRequestThread = Thread.currentThread();
            connectionRequestCancelled = false;
        }
        try {
            return withFailover(call,
                    outcome -> !Thread.currentThread().isInterrupted() && unreachable.test(outcome));
        } finally {
            synchronized (this) {
                connectionRequestThread = null;
                if (connectionRequestCancelled) {
                    // The transport restores its interrupt; consume only a terminal cancellation here.
                    Thread.interrupted();
                }
            }
        }
    }

    /** Reads a connection's stored discovered model, without running a discovery. */
    private ConnectionSchemaOutcome readSchema(String connectionId) {
        return withFailover(() -> controlPlane.schema(session.landingNode(), session.credential(), connectionId),
                o -> o instanceof ConnectionSchemaOutcome.Unreachable);
    }

    /** Lists the connectors the server's catalog exposes. */
    private ConnectorListOutcome listConnectors() {
        return withFailover(() -> controlPlane.connectorList(session.landingNode(), session.credential()),
                o -> o instanceof ConnectorListOutcome.Unreachable);
    }

    /** Issues one lifecycle verb to one pipeline. */
    private LifecycleOutcome lifecycleFor(String pipelineId, String verb) {
        return withFailover(() -> controlPlane.lifecycle(
                        session.landingNode(), session.credential(), pipelineId, verb, null),
                o -> o instanceof LifecycleOutcome.Unreachable);
    }

    /** Reads one pipeline's lifecycle state. */
    /**
     * Whether the node this session landed on answers its health probe. The one reachability check a
     * composite stage may make, held here with the other shared calls so that no verb dials the
     * control plane on its own.
     */
    private boolean landingAnswers() {
        return controlPlane.isHealthy(session.landingNode());
    }

    private StatusOutcome readStatus(String pipelineId) {
        return withFailover(() -> controlPlane.status(session.landingNode(), session.credential(), pipelineId),
                o -> o instanceof StatusOutcome.Unreachable);
    }

    /** Reads the server-owned explanation; the CLI never re-applies its rules locally. */
    private ExplainOutcome readExplanation(String pipelineId) {
        return withFailover(() -> controlPlane.explain(
                        session.landingNode(), session.credential(), pipelineId),
                o -> o instanceof ExplainOutcome.Unreachable);
    }

    /**
     * Renders a coded refusal raised on this side of the wire, located at the file and line it was found
     * on. Distinct from {@link #renderRejection} only in where the message comes from: a server refusal
     * arrives rendered, while this one is rendered here from the code and its arguments.
     */
    private int renderLocalRefusal(DslException e) {
        MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(e.code(), e.args());
        PrintWriter err = commandLine.getErr();
        String at = e.source() + (e.line() > 0 ? ":" + e.line() + ":" + e.column() : "");
        err.println(Ansi.AUTO.string("@|bold,red error:|@") + " " + at + "  " + e.code().code());
        err.println("  " + rendered.message());
        if (rendered.solution() != null) {
            err.println("  " + rendered.solution());
        }
        err.flush();
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * The exit status a rendered connection report carries. The server's {@code outcome} is otherwise
     * rendered rather than interpreted, and this reads exactly the one value that means the test did not
     * pass — a `test` that reports FAILED and still exits 0 would be no use to a script, which is what
     * the verb's machine-readable output exists for. Any other status, including one added later, is
     * left alone rather than guessed at.
     */
    private static int reportStatus(ConnectionReport report) {
        return "FAILED".equalsIgnoreCase(report.outcome()) ? Cli.EXIT_DIAGNOSTIC : Cli.EXIT_OK;
    }

    /**
     * Renders the server's advisory findings about a batch it applied: each one's code, then its message
     * rendered from this CLI's own bundled catalog, then the catalogued next step when there is one.
     *
     * <p>They print to stderr, apart from the per-artifact outcome lines on stdout, so a caller piping the
     * apply (e.g. {@code apply > applied.txt}) keeps a machine-readable stdout and still sees the notes.
     * A finding is never a refusal: nothing here touches the exit status, which stays the applied batch's.
     *
     * <p>A code this catalog does not know renders as the bare code — a server one version ahead makes a
     * finding less legible, never invisible.
     */
    private void renderApplyWarnings(List<ApplyOutcome.Warning> warnings) {
        if (warnings.isEmpty()) {
            return;
        }
        for (ApplyOutcome.Warning warning : warnings) {
            renderWarning(warning.code(), warning.params());
        }
    }

    /**
     * Renders one coded advisory: a yellow {@code warning:} header, then the catalog message and, where
     * there is one, the remedy. Deliberately the same shape a coded error renders in and deliberately a
     * different colour and word, because the difference a reader has to see at a glance is not which
     * subsystem spoke but whether anything was refused. It goes to err so it survives a redirected
     * stdout, and it is not suppressed by quiet: an advisory nobody asked for is exactly the one worth
     * keeping.
     */
    private void renderWarning(String code, Map<String, Object> params) {
        PrintWriter err = commandLine.getErr();
        MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(code, params);
        err.println(Ansi.AUTO.string("@|bold,yellow warning:|@") + " " + code);
        err.println("  " + rendered.message());
        if (rendered.solution() != null) {
            err.println("  " + rendered.solution());
        }
        err.flush();
    }

    /** Renders a coded server refusal: the {@code code} (when present) then the rendered message, to err. */
    private int renderRejection(String code, String message) {
        return renderRejection(code, message, Map.of());
    }

    /**
     * Reports a refused command: the code, the message the server rendered, and — where the catalog has
     * one for that code — the remedy.
     *
     * <p>The message says what is wrong; the solution says what to do about it, and the second is the
     * half a reader is actually looking for. Both live in the same catalog entry, but only the message
     * arrives rendered, so the remedy is rendered here from the code and the parameters the refusal
     * carried.
     *
     * <p>A remedy that could not be filled in is left out. The catalog leaves an unbound name verbatim,
     * so rendering with parameters a caller does not have prints the template itself - braces and all -
     * where the most useful sentence should be. Most refusals carry no parameters, and every one of
     * them reaches this method, so the check lives here rather than at the call sites: a caller that
     * has parameters passes them, and one that does not costs the reader a sentence they could not
     * have acted on anyway.
     */
    private int renderRejection(String code, String message, Map<String, Object> params) {
        PrintWriter err = commandLine.getErr();
        if (!code.isBlank()) {
            err.println(Ansi.AUTO.string("@|bold,red error:|@") + " " + code);
        }
        err.println("  " + message);
        if (!code.isBlank()) {
            String solution = MessageCatalog.bundled().render(code, params).solution();
            if (present(solution) && !hasUnboundName(solution)) {
                err.println("  " + solution);
            }
        }
        err.flush();
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * Whether a rendered template still carries a name nothing filled in - a brace pair the catalog
     * left as it found it, which is how it reports that no argument was supplied for that name.
     *
     * <p>Read the same way the catalog reads a template, so the two agree on what a name is: an
     * opening brace with a closing one after it. Anything left in that shape reached the end of
     * substitution unbound.
     */
    private static boolean hasUnboundName(String rendered) {
        int open = rendered.indexOf('{');
        return open >= 0 && rendered.indexOf('}', open + 1) > open;
    }

    /** Renders the explanation exactly as the server projected it, without evaluating its evidence. */
    private static void renderExplanation(PrintWriter out, ExplainOutcome.Found answer) {
        out.println(Ansi.AUTO.string("@|bold why:|@") + " " + answer.message());
        out.println("  kind       " + answer.kind());
        out.println("  freshness  " + answer.freshness().toLowerCase(Locale.ROOT));
        answer.evidence().forEach(reading -> {
            Object value = reading.value();
            if ("failure".equals(reading.field()) && value instanceof Map<?, ?> failure
                    && failure.containsKey("diagnostic")) {
                Map<Object, Object> primary = new java.util.LinkedHashMap<>(failure);
                primary.remove("diagnostic");
                value = primary;
            }
            out.println("  read       " + reading.source() + "." + reading.field() + " = "
                    + evidenceValue(value));
            if ("failure".equals(reading.field()) && reading.value() instanceof Map<?, ?> failure) {
                Map<String, Object> diagnostic = io.tapstate.core.common.RuntimeDiagnosticProjection.read(
                        failure.get("diagnostic"));
                if (!diagnostic.isEmpty()) {
                    renderConnectionDiagnostic(out, diagnostic, "    ");
                }
            }
        });
        if (answer.next() != null) {
            out.println("  next       " + answer.next().message() + " [" + answer.next().action() + "]");
        }
        if (answer.pending() != null) {
            out.println("  pending    " + answer.pending().reason());
        }
        answer.cannotSay().forEach(unanswerable -> out.println("  cannot say " + unanswerable));
        if (answer.plan() != null) {
            renderPlan(out, answer.plan());
        }
        if (!answer.awaitingRebalance().isEmpty()) {
            out.println("  awaiting   " + String.join(", ", answer.awaitingRebalance())
                    + " -- joined after this run was planned; given no part of it until a rebalance");
        }
        answer.rollups().forEach(rollup -> out.println(rollupLine(rollup)));
        answer.aggregates().forEach(aggregate -> out.println(aggregateLine(aggregate)));
    }

    /**
     * What one aggregate step keeps: the entries per input row, which the definition decides, the total
     * that comes to where the input's size is known, and what the running step last counted. A number
     * nobody knows is said to be unknown; left out, the line would read as a step that costs nothing.
     */
    static String aggregateLine(ExplainOutcome.Aggregate aggregate) {
        StringBuilder line = new StringBuilder("  aggregate  ").append(aggregate.step()).append(": up to ")
                .append(aggregate.entriesPerRow()).append(" state entries per input row");
        if (!aggregate.keptInputFields().isEmpty()) {
            line.append(" (2, and 1 each for ").append(String.join(", ", aggregate.keptInputFields())).append(')');
        }
        line.append(aggregate.estimatedEntries() == null ? "; input size unknown, so no estimate"
                : "; about " + aggregate.estimatedEntries() + " for " + aggregate.inputRows() + " input rows");
        line.append(aggregate.storedEntries() == null ? "; not counted yet"
                : "; " + aggregate.storedEntries() + " stored at the last count");
        return line.toString();
    }

    /**
     * One declared rollup field: where it lands, what it computes over which embed, its filter, and the
     * references it reads - the ones that make it null, not smaller, while they cannot be resolved.
     */
    static String rollupLine(ExplainOutcome.Rollup rollup) {
        StringBuilder line = new StringBuilder("  rollup     ")
                .append(rollup.step()).append(": ").append(rollup.level()).append('.').append(rollup.field())
                .append(" = ").append(rollup.function()).append('(')
                .append(rollup.argument() == null ? "" : rollup.argument()).append(") over ").append(rollup.embed());
        if (rollup.filter() != null) {
            line.append(" where ").append(rollup.filter());
        }
        if (!rollup.references().isEmpty()) {
            line.append(" -- null while ").append(String.join(", ", rollup.references())).append(" is missing");
        }
        return line.toString();
    }

    /**
     * How wide the pipeline's current run was planned to run, node by node, and why, as the server sent it: the
     * run the plan belongs to, then per node the width it runs at and how that is spread, the target it was given
     * and where that came from, why the width is not the target where it is not, and the batch it takes its
     * input in. Nothing is worked out here; a generation the run does not have is left out rather than shown as 0.
     */
    private static void renderPlan(PrintWriter out, ExplainOutcome.Plan plan) {
        List<String> run = new ArrayList<>();
        if (plan.executionGeneration() != null) {
            run.add("execution " + plan.executionGeneration());
        }
        if (plan.claimGeneration() != null) {
            run.add("claim " + plan.claimGeneration());
        }
        if (plan.topologyRevision() != null) {
            run.add("topology " + plan.topologyRevision());
        }
        out.println("  planned    " + plan.plannedAt() + " on " + String.join(", ", plan.members())
                + (run.isEmpty() ? "" : " (" + String.join(", ", run) + ")"));
        if (plan.replaces() != null) {
            out.println("  replaced   " + (plan.replaces().executionGeneration() == null ? "the run"
                    : "execution " + plan.replaces().executionGeneration()) + " planned " + plan.replaces().plannedAt()
                    + " on " + String.join(", ", plan.replaces().members()));
        }
        plan.nodes().forEach(node -> {
            out.println("  width      " + node.node() + "  " + width(node));
            if (node.resources() != null) {
                out.println("  resources  " + node.node() + "  " + resources(node.resources()));
            }
        });
    }

    private static String resources(ExplainOutcome.PlanResources resources) {
        return resources.writers() + (resources.writers() == 1 ? " writer, " : " writers, ")
                + resources.connectorInstances() + " " + resources.connectorMode()
                + (resources.connectorInstances() == 1 ? " connector" : " connectors")
                + "; at most " + resources.bufferedRecords() + " records buffered and "
                + resources.edgeQueueRecords() + " queued";
    }

    private static String width(ExplainOutcome.PlanNode node) {
        String spread = node.computedLocal() == null
                ? "one processor for the cluster"
                : node.computedLocal() + " per member on " + node.memberCount()
                        + (node.memberCount() == 1 ? " member" : " members");
        return node.effective() + " in all (" + spread + "), requested " + node.requested()
                + " (" + node.requestedOrigin() + ")"
                + (node.reasons().isEmpty() ? "" : " -- " + String.join(", ", node.reasons()))
                + "; batch " + node.maxRecords() + " records, " + node.maxWaitMillis() + "ms wait"
                + (node.change() == null ? "" : "; " + changed(node.change()));
    }

    /** How a node's width moved from the run before, and what moved it where the server could say. */
    private static String changed(ExplainOutcome.PlanChange change) {
        return "was " + change.previousEffective()
                + (change.causes().isEmpty() ? "" : " (" + String.join(", ", change.causes()) + ")");
    }

    private static String evidenceValue(Object value) {
        return value == null ? "null" : String.valueOf(value);
    }

    /**
     * How fast the pipeline is moving and how far behind it stands, under the answer.
     *
     * <p>A rate is two readings apart in the pipeline's own time, so a one-shot status takes the second
     * reading itself: it waits, bounded, for the server to publish a newer observation than the one the
     * answer was read from, and measures across the two observations' own times -- never across this
     * machine's clock, which keeps running while a stalled publisher's reading stands still. When no
     * newer observation comes within the bound there is one reading, and one reading is "not known"
     * rather than nought: a pipeline that has not been observed twice and a pipeline that moved nothing
     * call for different next steps, and only a number that is honestly absent keeps them apart.
     *
     * <p>When explain reports a stale observation or a coded failure, no movement reading is attempted;
     * the movement line says why instead of measuring across an observation the server has already called
     * old or a run it has already reported failed.
     *
     * <p><strong>The second reading is waited for at a terminal, or when {@code --rate} asks for it.</strong>
     * A person who ran this and is looking at it will spend a second on a rate; a script will not, and this
     * verb is the one people run in a loop over every pipeline they have. Waiting there costs about a second
     * per pipeline against a healthy publisher and the whole bound against a stalled one, for a number
     * nothing in the script asked for. So the default follows the terminal, and a script that does want the
     * number says so -- which is also what the line prints when it has to answer without one, since a flag
     * nobody is told about is a flag nobody passes.
     */
    private void renderMovement(PrintWriter out, String id, ExplainOutcome.Found found, boolean waitForRate) {
        String moving = "moving     ";
        String lag = "lag        ";
        boolean explanationStopsMeasurement = "OBSERVATION_STALE".equals(found.kind())
                || "CODED_FAILURE".equals(found.kind());
        if (explanationStopsMeasurement) {
            out.println(moving + "not known -- " + ("CODED_FAILURE".equals(found.kind())
                    ? "the run failed"
                    : "this reading is old, and a rate across an old reading would be a rate of nothing current"));
            return;
        }
        MetricsOutcome first = readMetrics(id);
        MovementReading earlier = movementOf(first);
        if (earlier == null) {
            out.println(moving + "not known -- no records counter is published (no live job)");
            out.println(lag + "not published");
            return;
        }
        boolean waited = waitForRate || terminal.getAsBoolean();
        MovementReading later = waited ? awaitNewerReading(id, earlier) : null;
        if (later == null) {
            out.println(moving + "not known -- " + (waited
                    ? "the reading did not advance in " + MovementReading.seconds(rateWait)
                            + "; one reading gives no rate (the publisher may have stalled)"
                    : "one reading, and not a terminal to wait for a second; --rate waits for it,"
                            + " --watch streams them"));
            out.println(lag + earlier.describeLag());
            return;
        }
        out.println(moving + MovementReading.describe(later.since(earlier)));
        out.println(lag + later.describeLag());
    }

    /**
     * The next reading whose observation time is later than {@code earlier}'s, or null when none came
     * within the bound. The bound is wall time, because a wait has to end; the readings compared are
     * the observations' own times, because that is what the rate is over.
     */
    private MovementReading awaitNewerReading(String id, MovementReading earlier) {
        if (earlier.observedAt() == null) {
            return null;
        }
        long deadline = System.nanoTime() + rateWait.toNanos();
        while (true) {
            try {
                Thread.sleep(Math.min(RATE_POLL.toMillis(), Math.max(1, rateWait.toMillis())));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return null;
            }
            MovementReading later = movementOf(readMetrics(id));
            if (later != null && later.observedAt() != null && later.observedAt().isAfter(earlier.observedAt())) {
                return later;
            }
            if (System.nanoTime() - deadline >= 0) {
                return null;
            }
        }
    }

    /** One read of the metrics face, on the node the status read just picked; no failover, as below. */
    private MetricsOutcome readMetrics(String id) {
        return controlPlane.metrics(session.landingNode(), session.credential(), id);
    }

    /** The movement a metrics read carried, or null when the face did not answer or carried none. */
    private static MovementReading movementOf(MetricsOutcome outcome) {
        return outcome instanceof MetricsOutcome.Found found ? MetricsFacts.movementOf(found.facts()) : null;
    }

    /**
     * Renders why a pipeline died, for a status read that succeeded and simply reports an unhealthy
     * pipeline -- distinct from {@link #renderRejection}, which reports that the command itself was
     * refused. Both arrive as a code plus a rendered message, but this one is not a refusal: it prints to
     * stdout, without the red {@code error:} banner, so a caller separating the streams (piped or
     * redirected input, e.g. {@code status pl1 > out.txt 2> err.txt}) can still tell "your command was
     * refused" from "the pipeline you asked about is dead" by which stream carried it.
     */
    private void renderStatusFailure(String code, String message) {
        PrintWriter out = commandLine.getOut();
        if (!code.isBlank()) {
            out.println(Ansi.AUTO.string("@|bold reason:|@") + " " + code);
        }
        out.println("  " + message);
        out.flush();
    }

    private int reportRequestFailed() {
        return reportRequestFailed(session.landingNode());
    }

    /**
     * Reports that a request could not be completed while a landing node is still held. A total loss of
     * the cluster has already been reported by {@link #failover} (which then took the session offline),
     * so this stays silent in that case.
     */
    private int reportRequestFailed(URI requestTarget) {
        if (!session.isConnected()) {
            return Cli.EXIT_DIAGNOSTIC;   // failover already reported the connection loss and went offline
        }
        printDiagnostic(commandLine.getErr(), CliError.REQUEST_FAILED,
                Map.of(SERVER_PARAM, hostPort(requestTarget)));
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * Reports that no response arrived within the verb's timeout window. The deadline alone does not
     * establish whether the server received or completed the operation.
     */
    private int reportRequestTimedOut() {
        if (!session.isConnected()) {
            return Cli.EXIT_DIAGNOSTIC;   // failover already reported the connection loss and went offline
        }
        printDiagnostic(commandLine.getErr(), CliError.REQUEST_TIMED_OUT,
                Map.of(SERVER_PARAM, hostPort(session.landingNode())));
        return Cli.EXIT_DIAGNOSTIC;
    }

    /** Renders every coded session diagnostic with the versions of its current connection. */
    private void printDiagnostic(PrintWriter err, TapstateErrorCode code, Map<String, Object> args) {
        Diagnostics.printText(err, code, args, session.versions());
    }

    /**
     * Establishes a transport target from a comma-separated seed list, probing each seed in order and
     * landing on the first that answers {@code /healthz}. Connecting does not authenticate — the
     * session carries no credential. A blank argument, or a malformed / hostless seed token, is a
     * usage mistake (a benign message, not a coded error); a single invalid token rejects the whole
     * line before any probe, so a typo never silently connects to a subset. No reachable well-formed
     * seed is the coded {@code cli.connect-failed} diagnostic.
     */
    private int connect(List<String> words) {
        PrintWriter err = commandLine.getErr();
        String arg = words.size() > 1 ? words.get(1) : "";
        ParsedSeeds parsed = parseSeeds(arg);
        if (parsed.invalidToken() != null) {
            err.println("connect: invalid seed '" + parsed.invalidToken()
                    + "' (usage: connect <host:port>[,<host:port>...])");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        List<URI> seeds = parsed.valid();
        if (seeds.isEmpty()) {
            err.println("connect: missing operand (usage: connect <host:port>[,<host:port>...])");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        for (URI seed : seeds) {
            if (controlPlane.isHealthy(seed)) {
                // Both versions, every time. The CLI is installed by one path and the server pulled by
                // another, so the pair is what a reader needs and neither half implies the other. A
                // server that does not answer is reported as not answering rather than as agreeing.
                String serverVersion = controlPlane.serverVersion(seed);
                session.connect(seeds, seed, serverVersion);
                confirm("connected to " + hostPort(seed) + " (" + session.versions() + ")");
                if (serverVersion != null && !serverVersion.equals(Cli.VERSION_NUMBER)) {
                    renderWarning(CliError.VERSION_MISMATCH.code(),
                            Map.of("cli", Cli.VERSION_NUMBER, SERVER_PARAM, serverVersion));
                }
                return Cli.EXIT_OK;
            }
        }
        reportConnectFailed(seeds);
        return Cli.EXIT_DIAGNOSTIC;
    }

    /**
     * Reports both versions in one place, which is the whole point of the verb: a reader pastes this
     * into a report without having to know that the CLI and the server are separate builds. Asked fresh
     * rather than remembered from the connect banner, so a server replaced under a held session answers
     * for what is running now. Not knowing is printed as not knowing, never as agreement.
     */
    private int version() {
        String serverLine;
        String dslLine = null;
        String dataLine = null;
        if (!session.isConnected()) {
            serverLine = "not connected";
        } else {
            ControlPlaneClient.ServerVersion reported =
                    controlPlane.serverVersionDetail(session.landingNode());
            serverLine = (reported == null ? "not reported" : reported.version())
                    + " (" + hostPort(session.landingNode()) + ")";
            dslLine = grammarLine(reported);
            dataLine = reported == null || reported.dataVersion() == null
                    ? "not reported"
                    : String.valueOf(reported.dataVersion());
        }
        VersionCmd.render(commandLine.getOut(), serverLine, dslLine, dataLine);
        return Cli.EXIT_OK;
    }

    /**
     * Three answers, kept apart because two of them would otherwise read as the third: a server that did
     * not send the field, one that sent an empty list -- it accepts no authoring grammar at all, which is
     * a fact and not a silence -- and one that named some. A blank after the label is the shape that
     * reads as agreement, so nothing here ever prints one.
     */
    private static String grammarLine(ControlPlaneClient.ServerVersion reported) {
        if (reported == null || reported.dslVersions() == null) {
            return "not reported";
        }
        return reported.dslVersions().isEmpty() ? "none" : String.join(", ", reported.dslVersions());
    }

    /** Clears the connection back to offline; a benign line either way, never an error. */
    private int disconnect() {
        PrintWriter out = commandLine.getOut();
        if (session.isConnected()) {
            session.disconnect();
            out.println("disconnected");
        } else {
            out.println("not connected");
        }
        out.flush();
        // dropping a connection that was not held is not a failure -- the session ends up where asked
        return Cli.EXIT_OK;
    }

    /**
     * Authenticates the connected session as a human user: reads the password masked, verifies it via
     * {@code POST /auth/login}, and on success stores the returned bearer credential. Login requires an
     * established connection (authenticating is decoupled from connecting) and a username operand — both
     * absences are benign usage lines, not coded errors. A server refusal renders the server's coded
     * message (a bad credential is {@code TS0210002}, revealing nothing about which half was
     * wrong); an unreachable landing node is a benign transient line. The member set for failover is the
     * seeds until membership discovery lands.
     */
    private int login(List<String> words) {
        PrintWriter out = commandLine.getOut();
        PrintWriter err = commandLine.getErr();
        if (machineToken != null) {
            return machineTokenUsage("login cannot be combined with --token");
        }
        if (!session.isConnected()) {
            printDiagnostic(err, CliError.NOT_CONNECTED, Map.of("verb", LOGIN_VERB));
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        if (words.size() < 2 || words.get(1).isBlank()) {
            err.println("login: missing operand (usage: login <username>)");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        return login(words.get(1), () -> prompter.secret("Password"));
    }

    /**
     * Signs in only after the connected seeds pass anonymous issuer discovery. The password supplier
     * keeps an interactive prompt behind that preflight while allowing one-line launches to provide it.
     */
    private int login(String username, Supplier<String> password) {
        if (namedContext != null && authService != null) {
            return persistentLogin(username, password);
        }
        PrintWriter err = commandLine.getErr();
        IssuerBinding.Verified verified;
        try {
            verified = new IssuerBinding(controlPlane).verify(session.seeds(), null);
        } catch (io.tapstate.core.common.TapstateException failure) {
            printDiagnostic(err, failure.code(), failure.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
        return switch (verified.withCredential(password.get(),
                (node, credential) -> controlPlane.login(node, username, credential))) {
            case LoginOutcome.Success success -> {
                session.reland(verified.seed());
                session.authenticate(success.token(), username, null, session.members(), verified.issuer());
                adoptAdvertisedMembers(verified.issuer());
                confirm("logged in as " + username);
                yield Cli.EXIT_OK;
            }
            case LoginOutcome.Rejected rejected -> renderRejection(rejected.code(), rejected.message());
            case LoginOutcome.Unreachable ignored -> {
                err.println("login: cannot reach " + hostPort(verified.seed()));
                err.flush();
                yield Cli.EXIT_DIAGNOSTIC;
            }
        };
    }

    private int persistentLogin(String username, Supplier<String> password) {
        PrintWriter out = commandLine.getOut();
        PrintWriter err = commandLine.getErr();
        try {
            return switch (authService.login(namedContext, username, password.get(), terminal.getAsBoolean())) {
                case AuthService.LoginResult.Success success -> {
                    activate(success.session());
                    if (success.storage() == AuthFileStore.SaveResult.PERSISTED) {
                        PrintWriter confirmation = quiet ? err : out;
                        confirmation.println("signed in as " + success.session().record().principal()
                                + "; session saved");
                        confirmation.flush();
                    } else {
                        err.println("signed in for this process only; owner-only session storage is unavailable");
                        err.flush();
                    }
                    yield Cli.EXIT_OK;
                }
                case AuthService.LoginResult.Rejected rejected -> {
                    printDiagnostic(err, CliError.AUTH_LOGIN_REJECTED,
                            Map.of("code", rejected.code(), "principal", rejected.principal()));
                    yield Cli.EXIT_DIAGNOSTIC;
                }
                case AuthService.LoginResult.Unreachable ignored -> {
                    printDiagnostic(err, CliError.AUTH_LOGIN_UNREACHABLE,
                            Map.of("context", namedContext.name()));
                    yield Cli.EXIT_DIAGNOSTIC;
                }
            };
        } catch (io.tapstate.core.common.TapstateException failure) {
            printDiagnostic(err, failure.code(), failure.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    private void activate(AuthService.ActiveSession active) {
        session.reland(active.seed());
        session.authenticate(active.accessToken(), active.record().principal(), null, session.members(),
                active.record().issuer());
        adoptAdvertisedMembers(active.record().issuer());
    }

    /**
     * Asks the cluster who its members are and makes them this session's candidates for failover.
     *
     * <p>A seed list is what somebody typed once. It is how the first connection is made and it is a
     * poor answer to "where else can this session go": a cluster that has grown since has members the
     * seed list has never heard of, and a cluster whose seeded node has been retired has a seed list
     * that points at nothing. The cluster knows, and having just authenticated is the first moment it
     * can be asked.
     *
     * <p>Only adopted from a cluster with the identity this session just bound to. Two clusters' members
     * in one candidate set would make a session that silently fails over into the wrong cluster while
     * still holding a credential the right one issued -- which is the thing the issuer gate exists to
     * stop, and it would be undone here by accepting whatever the answer happened to say.
     *
     * <p>The seeds are kept, behind what the cluster advertises. A member can advertise an address this
     * client cannot reach -- an internal name, a port published only inside the cluster -- and dropping a
     * candidate that demonstrably worked in favour of one that might not is a trade with nothing on its
     * side. Discovery here adds places to go; it never takes one away, and the node this session is on
     * is among the ones it keeps: at this point that node is always one of the seeds, because the only
     * thing that has moved the landing node so far is the issuer gate picking a seed to verify.
     *
     * <p>A cluster that does not answer leaves the session exactly as it was. This makes a session
     * better informed and is not a step it depends on.
     */
    private void adoptAdvertisedMembers(String issuer) {
        // Once per connection. A cached session is re-activated before every API call, so asking here
        // each time would put a second round trip in front of every command this CLI runs.
        if (session.membersDiscovered()
                || !(controlPlane.clusterMembers(session.landingNode(), session.credential())
                instanceof ClusterMembersOutcome.Listed listed)
                || !IssuerBinding.issuedBy(issuer, listed.clusterId())) {
            return;
        }
        adoptAdvertisedMembers(listed);
    }

    private void adoptAdvertisedMembers(ClusterMembersOutcome.Listed listed) {
        List<URI> candidates = new ArrayList<>();
        for (RemoteClusterMember member : listed.members()) {
            if (!"LOST".equals(member.state()) && !"INCOMPATIBLE".equals(member.state()))
                addCandidate(candidates, member.controlUrl());
        }
        for (URI seed : session.seeds()) {
            if (!candidates.contains(seed)) {
                candidates.add(seed);
            }
        }
        if (!candidates.contains(session.landingNode())) {
            candidates.add(session.landingNode());
        }
        session.useAdvertisedMembers(candidates);
    }

    /** Adds an advertised address, ignoring one that is not an address this client could dial. */
    private static void addCandidate(List<URI> candidates, String advertised) {
        if (advertised == null || advertised.isBlank()) {
            return;
        }
        try {
            URI uri = URI.create(advertised);
            if (uri.getHost() != null && !candidates.contains(uri)) {
                candidates.add(uri);
            }
        } catch (IllegalArgumentException notAnAddress) {
            // A member that advertised something unusable is not a reason to discard the ones that did.
        }
    }

    /**
     * Re-establishes the landing node after the current one is found unreachable: probes the member set
     * in order and re-lands on the first that answers, keeping the (cluster-wide) credential so the
     * session stays authenticated across the move. When no member answers the connection is lost and the
     * session returns to offline; an offline session is a no-op. This is the seam a connected verb
     * invokes on a request failure — L1's single-node member set exercises the same path (it is not
     * omitted for one node). Returns whether a landing node was kept.
     */
    boolean failover() {
        return failover(true);
    }

    private boolean failover(boolean retryLanding) {
        if (!session.isConnected()) {
            return false;
        }
        URI failed = session.landingNode();
        List<URI> candidates = new ArrayList<>(session.members());
        if (candidates.remove(failed) && retryLanding) {
            candidates.add(failed);
        }
        for (URI member : candidates) {
            if (eligibleFailoverEndpoint(member, true)) {
                session.reland(member);
                confirm("reconnected to " + hostPort(member));
                return true;
            }
        }
        printDiagnostic(commandLine.getErr(), CliError.CONNECTION_LOST, Map.of());
        session.disconnect();
        return false;
    }

    /** A healthy endpoint must also prove it belongs to the credential's issuer. */
    private boolean eligibleFailoverEndpoint(URI member, boolean diagnostics) {
        if (!controlPlane.isHealthy(member)) {
            return false;
        }
        if (session.isAuthenticated()) {
            try {
                new IssuerBinding(controlPlane).verify(List.of(member), session.issuer());
            } catch (io.tapstate.core.common.TapstateException failure) {
                if (diagnostics) {
                    printDiagnostic(commandLine.getErr(), failure.code(), failure.args());
                }
                return false;
            }
        }
        return true;
    }

    /** Drops the credential while keeping the transport connection; a benign line either way. */
    private int logout() {
        if (machineToken != null) {
            clearMachineToken();
            commandLine.getOut().println("machine token cleared");
            commandLine.getOut().flush();
            return Cli.EXIT_OK;
        }
        if (namedContext != null && authService != null) {
            return authLogout(false);
        }
        PrintWriter out = commandLine.getOut();
        if (session.isAuthenticated()) {
            session.logout();
            out.println("logged out");
        } else {
            out.println("not logged in");
        }
        out.flush();
        // dropping a credential that was not held leaves the session where asked, so it is not a failure
        return Cli.EXIT_OK;
    }

    /** Dispatches the persistent auth namespace while keeping connect/disconnect transport-only. */
    private int auth(List<String> words) {
        PrintWriter err = commandLine.getErr();
        if (machineToken != null) {
            return machineTokenAuth(words);
        }
        if (namedContext == null || authService == null) {
            printDiagnostic(err, CliError.CONTEXT_REQUIRED, Map.of("verb", "auth"));
            return Cli.EXIT_VERB_UNAVAILABLE;
        }
        if (words.size() < 2) {
            return authUsage("missing action");
        }
        return switch (words.get(1)) {
            case LOGIN_VERB -> authLogin(words);
            case "status" -> words.size() == 2 ? authStatus() : authUsage("status takes no arguments");
            case "logout" -> authLogoutWords(words);
            default -> authUsage("unknown action '" + words.get(1) + "'");
        };
    }

    private int authLogin(List<String> words) {
        if (words.size() > 3) {
            return authUsage("login takes at most one username");
        }
        String username = words.size() == 3 ? words.get(2) : null;
        if (username == null || username.isBlank()) {
            if (!terminal.getAsBoolean()) {
                return authUsage("login needs a username outside a terminal");
            }
            username = prompter.ask("Username", "");
        }
        if (username == null || username.isBlank()) {
            return authUsage("login needs a non-empty username");
        }
        String environmentPassword = env.apply("TAPSTATE_PASSWORD");
        if (!terminal.getAsBoolean() && (environmentPassword == null || environmentPassword.isEmpty())) {
            return authUsage("login needs TAPSTATE_PASSWORD outside a terminal");
        }
        Supplier<String> password = environmentPassword != null && !environmentPassword.isEmpty()
                ? () -> environmentPassword
                : () -> prompter.secret("Password");
        return persistentLogin(username, password);
    }

    /** Keeps persistent human-auth commands from operating on a launch-scoped machine bearer. */
    private int machineTokenAuth(List<String> words) {
        if (words.size() < 2) {
            return authUsage("missing action");
        }
        return switch (words.get(1)) {
            case "status" -> {
                if (words.size() != 2) {
                    yield authUsage("status takes no arguments");
                }
                commandLine.getOut().println("machine token selected for this process");
                commandLine.getOut().flush();
                yield Cli.EXIT_OK;
            }
            case "logout" -> {
                if (words.size() > 3 || (words.size() == 3 && !words.get(2).equals("--local-only"))) {
                    yield authUsage("logout accepts only --local-only");
                }
                clearMachineToken();
                commandLine.getOut().println("machine token cleared");
                commandLine.getOut().flush();
                yield Cli.EXIT_OK;
            }
            case LOGIN_VERB -> machineTokenUsage("auth login cannot be combined with --token");
            default -> authUsage("unknown action '" + words.get(1) + "'");
        };
    }

    /** Removes only the process credential; it never invokes persistent human-session logout. */
    private void clearMachineToken() {
        machineToken = null;
        session.logout();
    }

    private int machineTokenUsage(String reason) {
        commandLine.getErr().println("login: " + reason);
        commandLine.getErr().flush();
        return Cli.EXIT_USAGE;
    }

    private int authStatus() {
        PrintWriter out = commandLine.getOut();
        PrintWriter err = commandLine.getErr();
        try {
            return switch (authService.status(namedContext)) {
                case AuthService.Status.SignedIn signedIn -> {
                    activate(signedIn.session());
                    out.println("signed in as " + signedIn.session().record().principal()
                            + " (" + String.join(", ", signedIn.session().record().scopes()) + ")");
                    out.flush();
                    yield Cli.EXIT_OK;
                }
                case AuthService.Status.SignedOut ignored -> {
                    out.println("not signed in");
                    out.flush();
                    yield Cli.EXIT_OK;
                }
            };
        } catch (io.tapstate.core.common.TapstateException failure) {
            printDiagnostic(err, failure.code(), failure.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    private int authLogoutWords(List<String> words) {
        if (words.size() == 2) {
            return authLogout(false);
        }
        if (words.size() == 3 && words.get(2).equals("--local-only")) {
            return authLogout(true);
        }
        return authUsage("logout accepts only --local-only");
    }

    private int authLogout(boolean localOnly) {
        PrintWriter out = commandLine.getOut();
        PrintWriter err = commandLine.getErr();
        try {
            return switch (authService.logout(namedContext, localOnly)) {
                case AuthService.LogoutResult.Removed removed -> {
                    session.logout();
                    if (removed.localOnly()) {
                        err.println("local session removed; the remote session remains valid until expiry");
                        err.flush();
                    } else {
                        out.println("session revoked and local cache removed");
                        out.flush();
                    }
                    yield Cli.EXIT_OK;
                }
                case AuthService.LogoutResult.SignedOut ignored -> {
                    session.logout();
                    out.println("not signed in");
                    out.flush();
                    yield Cli.EXIT_OK;
                }
                case AuthService.LogoutResult.Rejected rejected -> {
                    printDiagnostic(err, CliError.AUTH_SESSION_REJECTED,
                            Map.of("code", rejected.code(), "principal", rejected.principal()));
                    yield Cli.EXIT_DIAGNOSTIC;
                }
                case AuthService.LogoutResult.Unreachable ignored -> {
                    printDiagnostic(err, CliError.AUTH_LOGOUT_UNREACHABLE,
                            Map.of("context", namedContext.name()));
                    yield Cli.EXIT_DIAGNOSTIC;
                }
                case AuthService.LogoutResult.CacheChanged ignored -> {
                    printDiagnostic(err, CliError.AUTH_LOGOUT_CACHE_CHANGED,
                            Map.of("context", namedContext.name()));
                    yield Cli.EXIT_DIAGNOSTIC;
                }
            };
        } catch (io.tapstate.core.common.TapstateException failure) {
            printDiagnostic(err, failure.code(), failure.args());
            return Cli.EXIT_DIAGNOSTIC;
        }
    }

    private int authUsage(String reason) {
        printDiagnostic(commandLine.getErr(), CliError.AUTH_USAGE, Map.of(REASON_PARAM, reason));
        return Cli.EXIT_USAGE;
    }

    private int context() {
        if (contextManager == null) {
            printDiagnostic(commandLine.getErr(), CliError.CONTEXT_USAGE,
                    Map.of(REASON_PARAM, "context manager is unavailable in this session"));
            return Cli.EXIT_USAGE;
        }
        return new ContextConsole(contextManager, prompter, workdir,
                commandLine.getOut(), commandLine.getErr()).run();
    }

    /** Renders the {@code cli.connect-failed} diagnostic through the shared coded-error renderer. */
    private void reportConnectFailed(List<URI> seeds) {
        String display = seeds.stream().map(URI::toString).collect(Collectors.joining(", "));
        printDiagnostic(commandLine.getErr(), CliError.CONNECT_FAILED, Map.of(SEEDS_PARAM, display));
    }

    /**
     * The outcome of parsing a seed argument: the host-bearing base URLs in order and, when a token
     * could not be turned into one, that first offending token ({@code invalidToken} is {@code null}
     * when every non-blank token parsed). A token is invalid when it is not a legal URI or resolves to
     * one with no host. Blank tokens are dropped, so an all-blank argument yields an empty list and a
     * {@code null} invalid token.
     */
    record ParsedSeeds(List<URI> valid, String invalidToken) {
    }

    /**
     * Parses a comma-separated seed argument into host-bearing base URLs without ever throwing. Each
     * element is trimmed and blanks dropped; one that already carries a scheme ({@code ://}) is kept
     * as-is, and a bare {@code host:port} gets an {@code http://} scheme. Parsing stops at the first
     * token that is not a legal URI or resolves to one with no host, returning it as the invalid token
     * so the caller can reject the whole line instead of crashing on it.
     */
    static ParsedSeeds parseSeeds(String arg) {
        List<URI> seeds = new ArrayList<>();
        for (String raw : arg.split(",")) {
            String s = raw.trim();
            if (s.isEmpty()) {
                continue;
            }
            URI uri;
            try {
                uri = URI.create(s.contains("://") ? s : "http://" + s);
            } catch (IllegalArgumentException e) {
                return new ParsedSeeds(List.of(), s);
            }
            if (uri.getHost() == null) {
                return new ParsedSeeds(List.of(), s);
            }
            seeds.add(uri);
        }
        return new ParsedSeeds(seeds, null);
    }

    /** The {@code host} or {@code host:port} of a base URL, for the prompt and success line. */
    private static String hostPort(URI uri) {
        String host = uri.getHost();
        int port = uri.getPort();
        return port == -1 ? host : host + ":" + port;
    }

    /** Changes the session workspace to an existing directory, resolved against the current one. */
    private int changeDir(List<String> words) {
        PrintWriter err = commandLine.getErr();
        if (words.size() < 2) {
            err.println("cd: missing operand");
            err.flush();
            return Cli.EXIT_USAGE;
        }
        String arg = words.get(1);
        Path target = workdir.resolve(arg).normalize();
        if (!Files.isDirectory(target)) {
            err.println("cd: not a directory: " + arg);
            err.flush();
            return Cli.EXIT_USAGE;
        }
        workdir = target;
        return Cli.EXIT_OK;
    }

    /**
     * Appends the session {@code --workdir} to a verb that declares it but did not set it on the line,
     * so the session workspace governs. Verbs without the option (e.g. {@code explain}) are left alone —
     * injecting there would be an unknown option. An explicit {@code -w} on the line is left to win.
     */
    private String[] withWorkspace(List<String> words) {
        CommandLine sub = commandLine.getSubcommands().get(words.get(0));
        boolean acceptsWorkdir = sub != null && sub.getCommandSpec().findOption("--workdir") != null;
        boolean alreadySet = words.stream().anyMatch(w ->
                w.equals("-w") || w.equals("--workdir") || w.startsWith("-w=") || w.startsWith("--workdir="));
        if (acceptsWorkdir && !alreadySet) {
            List<String> augmented = new ArrayList<>(words);
            augmented.add("--workdir");
            augmented.add(workdir.toString());
            return augmented.toArray(new String[0]);
        }
        return words.toArray(new String[0]);
    }

    /**
     * Splits a REPL line into argument words, honoring single / double quotes so a path with spaces
     * survives as one argument — the one-shot form gets this de-quoting from the OS shell, so the
     * REPL must do it itself to keep the two forms identical. Matched quotes are stripped; an
     * unmatched quote runs to end of line.
     */
    static List<String> tokenize(String line) {
        List<String> words = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char quote = 0;
        boolean inWord = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                } else {
                    current.append(c);
                }
            } else if (c == '"' || c == '\'') {
                quote = c;
                inWord = true;
            } else if (Character.isWhitespace(c)) {
                if (inWord) {
                    words.add(current.toString());
                    current.setLength(0);
                    inWord = false;
                }
            } else {
                current.append(c);
                inWord = true;
            }
        }
        if (inWord) {
            words.add(current.toString());
        }
        return words;
    }

    /**
     * The interactive reader, as a seam the line-reading rules can be exercised against — the rest of
     * the REPL is tested through {@link #dispatch}, which is downstream of everything this decides.
     *
     * <p>History expansion is off. It rewrites the line before anyone parses it: it consumes
     * backslashes as escapes, and takes {@code !} as a reference to an earlier command. Both belong to
     * an interactive shell's own language, and a line here is not in that language -- it carries field
     * names and values that are the user's data. A field whose name holds a dot is addressed by
     * escaping the dot, so the expansion silently turned the one spelling that reaches that column
     * into the spelling that reaches a nested path instead.
     */
    static LineReader readerFor(Terminal terminal, Completer completer) {
        LineReaderBuilder builder = LineReaderBuilder.builder()
                .terminal(terminal)
                .option(LineReader.Option.DISABLE_EVENT_EXPANSION, true);
        if (completer != null) {
            builder.completer(completer);
        }
        return builder.build();
    }

    /** Runs the command session in a caller-owned virtual terminal. */
    void runEmbeddedShell(Terminal terminal) {
        PrintWriter previousOut = commandLine.getOut();
        PrintWriter previousErr = commandLine.getErr();
        Prompter previousPrompter = prompter;
        BooleanSupplier previousTerminal = this.terminal;
        IntSupplier previousScreenWidth = this.screenWidth;
        commandLine.setOut(terminal.writer());
        commandLine.setErr(terminal.writer());
        this.terminal = () -> true;
        this.screenWidth = () -> terminal.getWidth() > 0 ? terminal.getWidth() : DEFAULT_SCREEN_WIDTH;
        this.prompter = new JLinePrompter(terminal, false);
        try (Shell shell = buildEmbeddedShell(terminal)) {
            shell.run();
        } catch (Exception failure) {
            terminal.writer().println("Shell crashed: " + failure.getClass().getSimpleName() + ": " + failure.getMessage());
            terminal.writer().flush();
        } finally {
            commandLine.setOut(previousOut);
            commandLine.setErr(previousErr);
            this.prompter = previousPrompter;
            this.terminal = previousTerminal;
            this.screenWidth = previousScreenWidth;
        }
    }

    private Shell buildEmbeddedShell(Terminal terminal) throws IOException {
        return Shell.builder()
                .terminal(terminal)
                .prompt(Repl::embeddedPrompt)
                .groups(tapstateCommandGroup(), new PosixCommandGroup(), new InteractiveCommandGroup())
                .helpCommands(true)
                .commandHighlighter(false)
                .variable(LineReader.LIST_MAX, 50)
                .onReaderReady((reader, dispatcher) -> {
                    if (dispatcher instanceof DefaultCommandDispatcher commandDispatcher) {
                        commandDispatcher.session().setWorkingDirectory(workdir);
                    }
                    terminal.handle(Terminal.Signal.INT, signal -> cancelStream());
                })
                .build();
    }

    private SimpleCommandGroup tapstateCommandGroup() {
        LinkedHashSet<String> names = new LinkedHashSet<>(commandLine.getSubcommands().keySet());
        names.addAll(List.of("connect", "disconnect", "login", "logout", ":ctx", "version"));
        names.removeAll(Set.of(
                "help", "exit", "quit", "cd", "pwd", "echo", "cat", "ls", "grep", "head", "tail", "wc",
                "sort", "date", "sleep", "clear", "nano", "less", "more", "history"));
        List<Command> commands = names.stream().map(this::tapstateCommand).toList();
        return new SimpleCommandGroup("Tapstate", commands);
    }

    private Command tapstateCommand(String name) {
        return new Command() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public String description() {
                CommandLine child = commandLine.getSubcommands().get(name);
                if (child == null) {
                    return "Tapstate interactive command";
                }
                String[] description = child.getCommandSpec().usageMessage().description();
                return description.length == 0 ? "Tapstate command" : description[0];
            }

            @Override
            public Object execute(org.jline.shell.CommandSession session, String[] arguments) {
                List<String> words = new ArrayList<>(arguments.length + 1);
                words.add(name);
                words.addAll(List.of(arguments));
                dispatch(words);
                session.setLastExitCode(lastExitCode);
                return null;
            }
        };
    }

    private static String embeddedPrompt() {
        return new AttributedStringBuilder()
                .append("tapstate", AttributedStyle.DEFAULT.bold().foregroundRgb(0x4FACBC))
                .append("> ", AttributedStyle.DEFAULT)
                .toAnsi();
    }

    /** The command table's diagnostic stream, shared with the workbench startup boundary. */
    PrintWriter errorOutput() {
        return commandLine.getErr();
    }

    /** Runs the interactive read loop until {@code exit} / {@code quit} or end-of-input. */
    void run() {
        PrintWriter out = commandLine.getOut();
        // not "offline": a session can now start connected, and the prompt is what reports which it is
        out.println("Tapstate CLI. Type 'help' for commands, 'exit' to quit.");
        out.flush();
        // system(true) for a real terminal; dumb(true) degrades silently to a dumb terminal when
        // there is no TTY (piped / redirected input) instead of printing a JLine warning.
        try (Terminal terminal = TerminalBuilder.builder().system(true).dumb(true).build()) {
            run(terminal);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        out.println("bye");
        out.flush();
    }

    /** Runs the same interactive loop on a caller-owned terminal. */
    void run(Terminal terminal) {
        this.terminal = () -> !"dumb".equalsIgnoreCase(terminal.getType());
        if (prompter == null) {
            // Bind the masked-input reader to the REPL's own terminal.
            prompter = new JLinePrompter(terminal, false);
        }
        LineReader reader = readerFor(terminal,
                TapstateCompleter.forRepl(commandLine, SchemaNavigator.bundled()));
        // Ctrl-C stops a stream or an active connection request. The line reader saves and restores the signal
        // handlers around readLine (where Ctrl-C stays "clear the line"), so this handler is active only
        // while a dispatched verb runs.
        terminal.handle(Terminal.Signal.INT, signal -> cancelStream());
        // A dumb terminal answers zero rather than failing, which would render every frame at
        // nothing wide; the conventional width stands in for it.
        screenWidth = () -> terminal.getWidth() > 0 ? terminal.getWidth() : DEFAULT_SCREEN_WIDTH;
        while (true) {
            String line;
            try {
                line = reader.readLine(prompt());
            } catch (UserInterruptException e) {
                continue;   // Ctrl-C clears the current line and keeps the session
            } catch (EndOfFileException e) {
                break;      // Ctrl-D ends the session
            }
            if (!dispatch(line)) {
                break;
            }
        }
    }
}
