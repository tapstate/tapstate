package io.tapstate.control.core;

import io.tapstate.core.lifecycle.PipelineStateInventory;

import java.util.List;
import java.util.Map;

/**
 * The canonical set of control operations, declared as code constants (no classpath or reflection
 * scanning). This is the single source of truth from which every face derives its surface, and the
 * seed an {@link OperationRegistry} is built over.
 *
 * <p>Each face reads its exposed operations from this registry. The MCP surface is the online authoring
 * closure — reading the catalog, drafting and applying a workspace, removing one, and driving a
 * pipeline — plus the data-browser read face; protocol adapters must derive tool names and schemas from
 * these entries rather than maintaining an independent catalog.
 *
 * <p>The audit flag marks the operations that mutate persisted control-plane state (an artifact, a
 * connection's persisted probe or discovery result, a user, a token) and therefore leave a record;
 * read and list operations carry no audit flag.
 */
public final class ControlOperations {

    // Every operation is staged at the one stage this build ships at, on every face it is open on. The
    // stage is not part of these names on purpose: a name that spelled it would go stale the moment the
    // build moved on, and a per-face stage is what lets one face open a surface the rest do not.
    private static final Map<Frontend, Maturity> REST_ONLY = Map.of(Frontend.REST, Maturity.CURRENT);
    private static final Map<Frontend, Maturity> CLI_ONLY = Map.of(Frontend.CLI, Maturity.CURRENT);
    private static final Map<Frontend, Maturity> CLI_AND_MCP =
            Map.of(Frontend.CLI, Maturity.CURRENT, Frontend.MCP, Maturity.CURRENT);
    private static final Map<Frontend, Maturity> CLI_AND_REST =
            Map.of(Frontend.CLI, Maturity.CURRENT, Frontend.REST, Maturity.CURRENT);

    public static final Operation AI_PROVIDER_GET = new Operation("ai-provider.get", Scope.READ, false, null, "Read the current caller provider metadata without a credential.", CLI_AND_REST);
    public static final Operation AI_PROVIDER_REPLACE = new Operation("ai-provider.replace", Scope.WRITE, true, null, "Replace the current caller encrypted provider credential.", CLI_AND_REST);
    public static final Operation AI_PROVIDER_SELECT = new Operation("ai-provider.select", Scope.WRITE, true, null,
            "Select the existing workspace provider or Tapstate-managed AI.", REST_ONLY);
    public static final Operation AI_PROVIDER_DELETE = new Operation("ai-provider.delete", Scope.WRITE, true, null, "Delete the current caller provider credential.", CLI_AND_REST);
    public static final Operation AI_PROVIDER_MODELS = new Operation("ai-provider.models", Scope.WRITE, false, null, "Discover provider model identifiers without persisting credentials.", CLI_AND_REST);
    public static final Operation AI_PROVIDER_CHECK = new Operation("ai-provider.check", Scope.WRITE, false, null, "Test an ephemeral provider credential without persisting it.", CLI_AND_REST);
    public static final Operation AI_CONVERSATION_READ = new Operation("ai-conversation.read", Scope.READ, false, null,
            "Read authorized Pipeline conversations and committed reply events.", REST_ONLY);
    public static final Operation AI_CONVERSATION_CREATE = new Operation("ai-conversation.create", Scope.WRITE, true, null,
            "Create a private conversation for this Wizard.", REST_ONLY);
    public static final Operation AI_CONVERSATION_RENAME = new Operation("ai-conversation.rename", Scope.WRITE, true, null,
            "Rename an existing private conversation.", REST_ONLY);
    public static final Operation AI_CONVERSATION_DELETE = new Operation("ai-conversation.delete", Scope.WRITE, true, null,
            "Delete an existing private conversation.", REST_ONLY);
    public static final Operation AI_CONVERSATION_SUBMIT = new Operation("ai-conversation.submit", Scope.WRITE, true, null,
            "Submit a question or record a confirmed requirement.", REST_ONLY);
    public static final Operation AI_CONVERSATION_RETRY = new Operation("ai-conversation.retry", Scope.WRITE, true, null,
            "Explicitly retry an interrupted or failed reply.", REST_ONLY);
    public static final Operation AI_CONVERSATION_STOP = new Operation("ai-conversation.stop", Scope.WRITE, true, null,
            "Stop the current reply.", REST_ONLY);
    public static final Operation AI_CONVERSATION_REVIEW = new Operation("ai-conversation.review", Scope.WRITE, false, null,
            "Check a proposal against the current Wizard before saving.", REST_ONLY);
    public static final Operation AI_CONVERSATION_REJECT = new Operation("ai-conversation.reject", Scope.WRITE, true, null,
            "Reject an outstanding proposal.", REST_ONLY);
    public static final Operation PIPELINE_DRAFT_ASSISTANT = new Operation("pipeline-draft.assistant", Scope.WRITE, false, null, "Stream a validated Pipeline Builder proposal without saving it.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_ASSISTANT_VALIDATE = new Operation("pipeline-draft.assistant-validate", Scope.READ, false, null, "Validate a Pipeline Builder proposal against the current draft revision.", CLI_AND_REST);

    public static final Operation VALIDATION_EVALUATE = new Operation("validation.evaluate", Scope.WRITE, false, null,
            "Evaluate direct full validation choices through independent connector metadata without saving or starting.", REST_ONLY);
    public static final Operation VALIDATION_SAVE = new Operation("validation.save", Scope.WRITE, true, null,
            "Reevaluate and save a direct full validation definition using the expected fingerprint and task revision.", REST_ONLY);
    public static final Operation VALIDATION_START = new Operation("validation.start", Scope.WRITE, true, null,
            "Start only the fixed full validation command and query uncertain original admission without redispatch.", REST_ONLY);
    public static final Operation VALIDATION_PROGRESS = new Operation("validation.progress", Scope.READ, false, null,
            "Read the original validation run without recreating missing execution handles.", REST_ONLY);
    public static final Operation VALIDATION_STOP = new Operation("validation.stop", Scope.WRITE, true, null,
            "Stop only the original full validation command without changing its schedule or the Pipeline.", REST_ONLY);
    public static final Operation VALIDATION_SCHEDULE_DISABLE = new Operation("validation.schedule-disable", Scope.WRITE, true, null,
            "Disable future scheduled validation through the original configuration CAS without querying connectors or stopping an admitted run.", REST_ONLY);
    public static final Operation VALIDATION_HISTORY = new Operation("validation.history", Scope.READ, false, null,
            "Read bounded full validation history without creating a run or a missing report.", REST_ONLY);
    public static final Operation VALIDATION_REPORT = new Operation("validation.report", Scope.READ, false, null,
            "Read one original full validation report with PDK count results and its observation premise.", REST_ONLY);
    public static final Operation VALIDATION_ROOTS = new Operation("validation.roots", Scope.READ, false, null,
            "Read a bounded page of the original report root observations with explicit value types.", REST_ONLY);
    public static final Operation VALIDATION_ROOT = new Operation("validation.root", Scope.READ, false, null,
            "Read one retained root observation without truncating its exact values or claiming physical drain.", REST_ONLY);
    public static final Operation VALIDATION_GET = new Operation("validation.get", Scope.READ, false, null,
            "Read one saved full validation definition without allocating execution state.", REST_ONLY);
    public static final Operation VALIDATION_LIST = new Operation("validation.list", Scope.READ, false, null,
            "List saved full validation definitions for a pipeline with bounded latest report summaries.", REST_ONLY);
    public static final Operation VALIDATION_CLOSE = new Operation("validation.close", Scope.WRITE, true, null,
            "Close one saved validation task definition after stopping any active run, preserving historical reports read-only.", REST_ONLY);
    public static final Operation VALIDATION_SCHEDULE_PREVIEW = new Operation("validation.schedule-preview", Scope.READ, false, null,
            "Preview five future full validation occurrences in the selected time zone.", REST_ONLY);

    // system domain
    public static final Operation SYSTEM_PDK_VERSION = new Operation(
            "system.pdk-version", Scope.READ, false, null, "Read the packaged host PDK versions and checksums.", REST_ONLY);

    public static final Operation SYSTEM_VERSION = new Operation(
            "system.version", Scope.READ, false, ControlApiSchema.ref("system.version"),
            "Report which version of Tapstate this server is, plus the authoring grammar versions it "
                    + "accepts and the schema version of its system data. Ask before reasoning about "
                    + "what this server can do: a client and a server are installed by different paths "
                    + "and are often different builds.",
            CLI_AND_MCP);

    // artifact domain
    public static final Operation ARTIFACT_APPLY = mcp(
            "artifact.apply", Scope.WRITE, true,
            "Apply tapstate/v1 YAML and return per-resource change results. When a Pipeline uses already saved "
                    + "Sources, set resolveStored to true in both artifact_validate and artifact_apply and submit only "
                    + "the drafts to write. By default, include all referenced resources in this call's drafts.");
    public static final Operation ARTIFACT_VALIDATE = mcp(
            "artifact.validate", Scope.READ, false,
            "Validate tapstate/v1 YAML without writing artifacts or audit records. When a Pipeline uses already "
                    + "saved Sources, set resolveStored to true and submit the Pipeline draft. Use the same option "
                    + "when applying. By default, include all referenced resources in this call's drafts.");
    // The read every precondition-bearing write depends on. It is exposed alongside artifact.delete
    // rather than on the CLI alone because the removal demands a content hash a remote caller cannot
    // compute for itself; without this read on the same face, that verb is callable and unusable.
    public static final Operation ARTIFACT_GET = mcp(
            "artifact.get", Scope.READ, false,
            "Read one applied resource of any kind by id, as canonical tapstate/v1 YAML plus its stored "
                    + "resource content hash. Source config is omitted; its hash belongs to the complete stored "
                    + "resource, not the displayed YAML. Pass the returned hash back as expectedContentHash "
                    + "of a removal, or as a per-resource precondition when applying an edit.");
    public static final Operation ARTIFACT_LIST = new Operation("artifact.list", Scope.READ, false, null, CLI_ONLY);
    // The removal verb, one path for every kind. It destroys a named resource for good, which no other
    // operation on this surface does, so its description says so plainly rather than leaving a caller to
    // infer it: a remote model reads this text and nothing else before deciding to call it.
    public static final Operation ARTIFACT_DELETE = mcp(
            "artifact.delete", Scope.WRITE, true,
            "Permanently remove one applied resource of any kind by id. This is not reversible; restoring "
                    + "means applying the resource again after its private resources are retired. The expectedContentHash "
                    + "must be the hash of the version just read, and the removal is refused if the stored "
                    + "version has moved on, if another resource still references the id, or if the id is a "
                    + "pipeline that is not stopped.");

    // Source authoring and reads use the structured Web-form connection contract; responses always
    // redact secret fields and return configuredSecrets field names only.
    public static final Operation SOURCE_CREATE = new Operation(
            "source.create", Scope.WRITE, true, ControlApiSchema.ref("source.create"),
            "Create and persist one Source using the same connection parameters as the Web form "
                    + "(connector, config including user-supplied credentials, optional mode, metadata, "
                    + "tables, srs, and execution). Returns a secret-redacted Source view with "
                    + "configuredSecrets field names and contentHash; raw secrets are never returned.",
            CLI_AND_MCP);
    public static final Operation SOURCE_DRAFT = mcp(
            "source.draft", Scope.READ, false,
            "Render canonical YAML for a Source with a known connector through the live connector contract."
                    + " This does not create an artifact or audit record. For a Pipeline input, provide a supported "
                    + "mode and the tables to read where applicable. For PostgreSQL CDC, pass mode cdc and the selected tables.");
    public static final Operation SOURCE_LIST = new Operation(
            "source.list", Scope.READ, false, ControlApiSchema.ref("source.list"),
            "List a bounded page of Sources by id, connector, and display metadata. Configuration is "
                    + "intentionally omitted, including secret and non-secret fields. Use limit (1-200) "
                    + "and offset to page.", CLI_AND_MCP);
    public static final Operation SOURCE_GET = new Operation(
            "source.get", Scope.READ, false, ControlApiSchema.ref("source.get"),
            "Get one Source with secret-redacted config, configured-secret field names, and contentHash.",
            CLI_AND_MCP);
    public static final Operation SOURCE_REVEAL_CONFIG = new Operation(
            "source.reveal-config", Scope.ADMIN, true, ControlApiSchema.ref("source.reveal-config"),
            "Reserved single-Source plaintext config flow. This release has no successful production "
                    + "authorizer and exposes it on no CLI, MCP, or Web face.", Map.of());
    public static final Operation SOURCE_SCHEMA = new Operation(
            "source.schema", Scope.READ, false, ControlApiSchema.ref("source.schema"),
            "Read a Source's latest discovered schema, limited to the tables that Source declares.",
            CLI_AND_MCP);
    public static final Operation SOURCE_DISCOVER_SCHEMA = new Operation(
            "source.discover-schema", Scope.WRITE, true, ControlApiSchema.ref("source.discover-schema"),
            "Discover schema for an applied Source using its server-stored configuration and persist the latest result.",
            Map.of(Frontend.REST, Maturity.CURRENT, Frontend.MCP, Maturity.CURRENT));
    public static final Operation SOURCE_UPDATE = new Operation(
            "source.update", Scope.WRITE, true, ControlApiSchema.ref("source.update"),
            "Update an existing Source using expectedContentHash optimistic concurrency control and the "
                    + "same connection parameters as the Web form. Omitted fields keep their current "
                    + "values, omitted secrets stay preserved when the connector is unchanged unless "
                    + "listed in clearSecrets, changing connector requires supplying config, and raw "
                    + "secrets are never returned.",
            CLI_AND_MCP);
    public static final Operation SOURCE_DELETE = new Operation(
            "source.delete", Scope.WRITE, true, ControlApiSchema.ref("source.delete"),
            "Permanently delete one Source by id using its expectedContentHash precondition. Refused if "
                    + "the stored version has moved on, if a Pipeline still references the Source, or if "
                    + "it is a managed default store.",
            CLI_AND_MCP);
    public static final Operation SAMPLE_SOURCE_LIST = new Operation(
            "sample-source.list", Scope.READ, false, null,
            "List sample databases configured by this deployment without disclosing credentials.", CLI_AND_REST);
    public static final Operation SAMPLE_SOURCE_INSTALL = new Operation(
            "sample-source.install", Scope.WRITE, true, null,
            "Install configured sample databases as Sources for the current workspace.", CLI_AND_REST);
    public static final Operation STATE_STORE_CONNECT = new Operation(
            "state-store.connect", Scope.WRITE, true, null,
            "Configure the one Cloud MongoDB Atlas destination for materialized views.", CLI_AND_REST);

    public static final Operation STATE_STORE_CONNECTION_URI = new Operation(
            "state-store.connection-uri", Scope.WRITE, true, null,
            "Retrieve the bound application data store URI for an authorized human session.", REST_ONLY);

    public static final Operation STORAGE_STATUS = storage("storage.status", Scope.READ, false);
    public static final Operation STORAGE_TEST = storage("storage.test", Scope.WRITE, false);
    public static final Operation STORAGE_SETUP_COMMIT = storage("storage.setup.commit", Scope.WRITE, true);
    public static final Operation STORAGE_SETUP_ACTIVATE = storage("storage.setup.activate", Scope.WRITE, true);
    public static final Operation STORAGE_SETUP_STATUS = storage("storage.setup.status", Scope.READ, false);
    public static final Operation STORAGE_RECOVERY_PLAN = storage("storage.recovery.plan", Scope.WRITE, true);
    public static final Operation STORAGE_RECOVERY_CONFIRM = storage("storage.recovery.confirm", Scope.WRITE, true);
    public static final Operation STORAGE_RECOVERY_STATUS = storage("storage.recovery.status", Scope.READ, false);
    public static final Operation CONFIGURATION_EXPORT = storage("configuration.export", Scope.WRITE, true);
    public static final Operation CONFIGURATION_IMPORT_PREFLIGHT = storage("configuration.import.preflight", Scope.WRITE, true);
    public static final Operation CONFIGURATION_IMPORT_COMMIT = storage("configuration.import.commit", Scope.WRITE, true);
    public static final Operation CONFIGURATION_IMPORT_STATUS = storage("configuration.import.status", Scope.READ, false);

    // connection domain: each probing verb runs an external probe and persists its result for later query
    // and display, so it mutates persisted state (a write) and is audited; its read-back peer returns the
    // latest persisted result (or a 404 when the connection was never probed), mutates nothing, and is
    // read and unaudited. connection.test / connection.test-result answer "does it connect"; their pair
    // connection.discover-schema / connection.schema answer "what is inside" (the discovered source model).

    public static final Operation CONNECTION_TEST = mcp(
            "connection.test", Scope.WRITE, true,
            "Test a connector configuration and persist the latest test result for later reads.");
    public static final Operation CONNECTION_TEST_RESULT =
            mcp("connection.test-result", Scope.READ, false,
                    "Read the latest persisted connection test result.");
    public static final Operation CONNECTION_DISCOVER_SCHEMA =
            mcp("connection.discover-schema", Scope.WRITE, true,
                    "Discover source schema through a connector and persist the latest result.");
    public static final Operation CONNECTION_SCHEMA =
            mcp("connection.schema", Scope.READ, false,
                    "Read the latest persisted source schema discovered for a connection.");

    // connector domain: registering a connector artifact ingests executable connector code into the
    // distribution store, so it mutates persisted state (a write) and is audited. A remote caller hands
    // over the artifact bytes; the operation classloads and stores in the control process rather than
    // dispatching to the runtime, so it adds no member to the synchronous control-to-runtime whitelist.
    public static final Operation CONNECTOR_REGISTER =
    new Operation("connector.register", Scope.WRITE, true, null, CLI_ONLY);
    // connector.list reads the online catalog view — the bundled snapshot union the rows derived for
    // registered connectors — so a registered connector becomes visible without a restart. It reads
    // derived catalog state, mutates nothing, and needs no member on the synchronous control-to-runtime
    // whitelist; it is read-scoped and unaudited.
    public static final Operation CONNECTOR_LIST =
            mcp("connector.list", Scope.READ, false,
                    "List connectors currently visible to the online Tapstate Server.");
    public static final Operation CONNECTOR_GET =
            mcp("connector.get", Scope.READ, false,
                    "Get a connector's complete live config spec, content hash, origin, and runtime availability.");
    // Connector icons are authenticated assets. The web picker uses the anonymous projection, while this
    // authenticated peer remains available to any CLI or REST client that needs the protected asset.
    public static final Operation CONNECTOR_ICON = new Operation(
            "connector.icon", Scope.READ, false, null,
            "Read the registered connector icon asset.", CLI_ONLY);

    public static final Operation CONNECTOR_CENTER_LIST = new Operation(
            "connector-center.list", Scope.READ, false, null,
            "Read supported connectors and their download and local installation availability.", REST_ONLY);
    public static final Operation CONNECTOR_CENTER_REFRESH = new Operation(
            "connector-center.refresh", Scope.ADMIN, true, null,
            "Refresh the official connector support and Maven download catalog.", REST_ONLY);
    public static final Operation CONNECTOR_CENTER_DOWNLOAD = new Operation(
            "connector-center.download", Scope.ADMIN, true, null,
            "Install the selected compatible connector release and report its progress.", REST_ONLY);
    public static final Operation CONNECTOR_CENTER_OPERATION = new Operation(
            "connector-center.operation", Scope.READ, false, null,
            "Read the transfer and installation progress of one connector operation.", REST_ONLY);
    public static final Operation CONNECTOR_CENTER_UPLOAD = new Operation(
            "connector-center.upload", Scope.ADMIN, true, null,
            "Upload an on-prem connector JAR for verified local installation.", REST_ONLY);

    /** Cloud sessions use the workload write capability to fetch and install official releases. */
    public static Scope requiredScope(Operation operation, CredentialType credential) {
        if (credential == CredentialType.CLOUD_SESSION
                && (operation.id().equals(CONNECTOR_CENTER_REFRESH.id())
                    || operation.id().equals(CONNECTOR_CENTER_DOWNLOAD.id()))) {
            return Scope.WRITE;
        }
        return operation.scope();
    }

    // data-browser domain: the read face over a declared source's own database — list its collections,
    // read one collection's rows, report one collection's size. All three read through to the connector
    // and persist nothing, not even the result, so they are read-scoped and unaudited. That is what
    // separates them from the two connection probes, which look similar but store what they found.
    //
    // Which database a read reaches follows from the source's own connection; no verb takes one, and the
    // find request has no field for one. The control plane's tables sit on the same server as the data,
    // so that confinement is the point of the shape rather than a simplification of it.
    //
    // All three are open on the MCP face as well, which costs nothing beyond the mark: the tool
    // catalog derives its names and schemas from these entries, so no adapter holds a second list.
    // What that face does need is a listing that says more than the names — a caller with no person
    // behind it decides what to read next from this answer alone.
    public static final Operation DATA_BROWSER_COLLECTIONS = mcp(
            "data-browser.collections", Scope.READ, false,
            "List the collections a declared Source's own database holds, each with what is known "
                    + "about it: the kind of collection, the fields discovery found, and whatever the "
                    + "workspace said about it. These are the collections the database actually holds, "
                    + "not the ones the workspace declared. A field list or a description that nobody "
                    + "answered is left out rather than sent empty.");
    public static final Operation DATA_BROWSER_FIND = mcp(
            "data-browser.find", Scope.READ, false,
            "Read rows from one collection of a declared Source's own database. A preview of the first "
                    + "rows, not a page: the read is one-shot, and there is no way to ask for the next "
                    + "ones. Filtering uses this API's own small vocabulary, not the database's query "
                    + "language.");
    public static final Operation DATA_BROWSER_STATS = mcp(
            "data-browser.stats", Scope.READ, false,
            "Report what the connector knows about the size of one collection of a declared Source's "
                    + "own database.");

    // cluster domain: topology is sensitive, so listing members is a registry operation (authenticated
    // like every other verb) rather than an anonymous endpoint — only the process-liveness probe stays
    // outside the registry. Reading topology mutates nothing, so it is read-scoped and unaudited.
    public static final Operation CLUSTER_MEMBERS = new Operation("cluster.members", Scope.READ, false, null, CLI_ONLY);
    public static final Operation CLUSTER_CONTEXT = new Operation(
            "cluster.context", Scope.READ, false, null,
            "Read the organization and Cluster display context and verified user email bound to the authenticated Cloud session.",
            Map.of(Frontend.REST, Maturity.CURRENT));

    // pipeline domain: static projection reads, conditional definition replacement, and the four lifecycle
    // verbs. Definition replacement is audited as an artifact write; each lifecycle verb writes the
    // pipeline's desired state (an intent the runtime later converges). There is no rewind verb — a re-dig
    // is stop then start composed at the surface.
    public static final Operation PIPELINE_LIST = new Operation(
            "pipeline.list", Scope.READ, false, ControlApiSchema.ref("pipeline.list"),
            "List a bounded page of applied Pipeline artifacts with resolved Source summaries and live status. "
                    + "Use limit (1-200) and offset to page. Use pipeline.get for a full definition.", CLI_AND_MCP);
    public static final Operation PIPELINE_CATALOG = new Operation(
            "pipeline.catalog", Scope.READ, false, null,
            "List a bounded page of Pipelines from the unified artifact-and-draft catalog, including lifecycle status.",
            CLI_AND_REST);
    public static final Operation PIPELINE_DELETE = new Operation(
            "pipeline.delete", Scope.WRITE, true, ControlApiSchema.ref("pipeline.delete"),
            "Permanently delete one applied Pipeline (and its companion authoring draft when "
                    + "expectedDraftRevision is supplied) using expectedContentHash and optional "
                    + "expectedDraftRevision preconditions. Omit expectedDraftRevision (or pass null) only "
                    + "when no authoring draft exists. Refused if the Pipeline is not stopped, is still "
                    + "referenced, or if the stored artifact hash or draft revision has moved on.",
            Map.of(Frontend.REST, Maturity.CURRENT, Frontend.MCP, Maturity.CURRENT));
    public static final Operation VIEW_HEALTH = new Operation(
            "view.health", Scope.READ, false, null,
            "Read validation evidence for one configured output without initiating a check.", REST_ONLY);
    public static final Operation VIEW_LIST = new Operation(
            "view.list", Scope.READ, false, null,
            "List materialized views and replicas with their location, maintaining pipeline, and freshness.",
            CLI_AND_REST);
    public static final Operation PIPELINE_GET = new Operation(
            "pipeline.get", Scope.READ, false, null,
            "Get one static Pipeline artifact with resolved Source summaries.", CLI_ONLY);
    public static final Operation PIPELINE_LAYOUT_GET = new Operation(
            "pipeline.layout.get", Scope.READ, false, null,
            "Read editor-only node positions and viewport state for one Pipeline.", CLI_ONLY);
    public static final Operation PIPELINE_LAYOUT_UPDATE = new Operation(
            "pipeline.layout.update", Scope.WRITE, false, null,
            "Replace editor-only node positions and viewport state for one Pipeline.", CLI_ONLY);
    public static final Operation PIPELINE_REQUEST_JOIN_TARGET = new Operation(
            "pipeline.request-join-target", Scope.WRITE, true, null,
            "Export the pending allocation request for a stopped Pipeline's Join output.", REST_ONLY);
    public static final Operation PIPELINE_SUBMIT_JOIN_RECEIPT = new Operation(
            "pipeline.submit-join-receipt", Scope.WRITE, true, null,
            "Verify and retain an offline Join receipt for admission at start.", REST_ONLY);
    public static final Operation PIPELINE_ID_AVAILABILITY = new Operation(
            "pipeline.id-availability", Scope.WRITE, false, null,
            "Check whether a new Pipeline ID is unoccupied, without reserving it.", REST_ONLY);
    public static final Operation PIPELINE_CREATE = new Operation(
            "pipeline.create", Scope.WRITE, true, null,
            "Create one Pipeline definition after its referenced Sources and composition have been validated.",
            CLI_ONLY);
    public static final Operation PIPELINE_UPDATE = new Operation(
            "pipeline.update", Scope.WRITE, true, null,
            "Replace one Pipeline definition while its content hash precondition still matches.", CLI_ONLY);

    // Draft operations are the web authoring contract. They are also registered on the CLI face so the
    // operation catalog remains complete across the command surface; REST is the currently implemented
    // protocol adapter for these verbs.
    public static final Operation PIPELINE_DRAFT_LIST = new Operation(
            "pipeline-draft.list", Scope.READ, false, null,
            "List editable Pipeline drafts with their revisions and publication state.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_GET = new Operation(
            "pipeline-draft.get", Scope.READ, false, null,
            "Get one editable Pipeline draft and its revision.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_CREATE = new Operation(
            "pipeline-draft.create", Scope.WRITE, true, null,
            "Create one editable Pipeline draft.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_REPLACE = new Operation(
            "pipeline-draft.replace", Scope.WRITE, true, null,
            "Replace one Pipeline draft using its current revision.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_DELETE = new Operation(
            "pipeline-draft.delete", Scope.WRITE, true, ControlApiSchema.ref("pipeline-draft.delete"),
            "Permanently discard one editable Pipeline authoring draft using its expectedRevision "
                    + "precondition. Does not remove an already-published Pipeline artifact. Refused if the "
                    + "draft revision has moved on.",
            Map.of(Frontend.CLI, Maturity.CURRENT, Frontend.REST, Maturity.CURRENT, Frontend.MCP, Maturity.CURRENT));
    public static final Operation PIPELINE_DRAFT_NODE_MODELS = new Operation(
            "pipeline-draft.node-models", Scope.READ, false, null,
            "Read model fields and refresh progress for selected draft nodes and streams.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_PREVIEW = new Operation(
            "pipeline-draft.preview", Scope.READ, false, null,
            "Compile one Pipeline draft without publishing or changing the applied artifact.", CLI_AND_REST);
    public static final Operation PIPELINE_PREVIEW = new Operation(
            "pipeline.preview", Scope.READ, false, ControlApiSchema.ref("pipeline.preview"),
            "Run a bounded, read-only data preview of a Pipeline (applied or uncommitted drafts) without "
                    + "writing to any target or mutating artifacts. Omit drafts to preview an applied "
                    + "Pipeline by pipelineId, or pass drafts to preview unsaved tapstate/v1 YAML.",
            Map.of(Frontend.CLI, Maturity.CURRENT, Frontend.REST, Maturity.CURRENT, Frontend.MCP, Maturity.CURRENT));
    public static final Operation PIPELINE_DRAFT_PUBLISH = new Operation(
            "pipeline-draft.publish", Scope.WRITE, true, null,
            "Compile and atomically publish one Pipeline draft after its revision and artifact checks.", CLI_AND_REST);
    public static final Operation PIPELINE_DRAFT_REBASE = new Operation(
            "pipeline-draft.rebase", Scope.WRITE, true, null,
            "Explicitly rebase one Pipeline draft onto the artifact hash the caller has just read, preserving its content.",
            CLI_AND_REST);
    // The start runs its start checks first. The answer convention is in the description because the
    // caller on that face is a model: it relays the questions and carries back a person's answers, and the
    // precondition proves that somebody answered the report as it stood, never that a person did.
    public static final Operation PIPELINE_START = mcp(
            "pipeline.start", Scope.WRITE, true,
            "Set a Pipeline's desired state to running after its workspace has been applied. Its start "
                    + "checks run first: a start they stop is refused with their report under startChecks, "
                    + "each question listing the answers it offers. Relay the findings to the person starting "
                    + "the Pipeline and send back the answers they choose as decisions, with the report's "
                    + "contentHash as expectedContentHash. Never choose an answer that changes the Pipeline "
                    + "or clears data unless the person said to.");
    // The start checks a start would be asked, read without starting anything: what a client shows
    // before it starts, and what a rerun asks about while the pipeline still runs untouched. Read-scoped,
    // so a caller with no write capability can still see why a start would stop.
    public static final Operation PIPELINE_START_CHECKS = mcp(
            "pipeline.start-checks", Scope.READ, false,
            "Read the start checks a Pipeline start would be asked, without starting it: each finding, "
                    + "whether it lets the start go ahead, asks a question first, or refuses it, and the "
                    + "answers a question offers. Relay the findings to the person starting the Pipeline.");
    // The description is rendered from the same declarations a stop works through, both outcomes of
            // them. Written out by hand it would describe whatever was true when somebody last edited it,
            // and a description that has fallen behind reads exactly like one that is complete.
    public static final Operation PIPELINE_STOP = mcp(
            "pipeline.stop", Scope.WRITE, true,
            "Set a Pipeline's desired state to stopped. purgeState is required and has no default: it "
                    + "says what becomes of what the Pipeline accumulated. "
                    + PipelineStateInventory.describeBothOutcomes());
    // Open on the same face as the stop above, and for its sake. Behind a stop that clears, these are
    // the way to make a Pipeline stop moving without losing anything -- and the caller on that face is a
    // model, which will reach for whatever verb is there. Leaving only the clearing one open turns the
    // answer it demands into a formality that is always yes.
    public static final Operation PIPELINE_PAUSE = mcp(
            "pipeline.pause", Scope.WRITE, true,
            "Hold a Pipeline where it is. Nothing is cleared: its position and everything it assembled "
                    + "stay, and a resume carries on from there. This is how to make a Pipeline stop "
                    + "moving without losing what it has.");
    public static final Operation PIPELINE_RESUME = mcp(
            "pipeline.resume", Scope.WRITE, true,
            "Carry a paused Pipeline on from the position it was holding, reading nothing again.");

    // pipeline observation reads: status/metrics/snapshot are store-backed over the
    // per-pipeline observation doc (status = lifecycle state, metrics = open stat map, snapshot = per-table
    // load progress); history projects bounded retained samples, explain applies the shared diagnostic
    // checklist to one current observation, and logs tails the node-local process log output for the
    // pipeline. Each reads and mutates nothing, so all are read-scoped and unaudited.
    public static final Operation PIPELINE_STATUS = mcp(
            "pipeline.status", Scope.READ, false,
            "Read a Pipeline's current lifecycle status.");
    public static final Operation PIPELINE_RUN_PROGRESS = new Operation(
            "pipeline.run-progress", Scope.READ, false, ControlApiSchema.ref("pipeline.run-progress"),
            "Read the current or latest Pipeline run's observed milestones for Builder and Monitoring.", REST_ONLY);
    public static final Operation PIPELINE_METRICS = mcp(
            "pipeline.metrics", Scope.READ, false,
            "Read the bounded metrics snapshot most recently published for a Pipeline.");
    public static final Operation PIPELINE_SNAPSHOT = mcp(
            "pipeline.snapshot", Scope.READ, false,
            "Read per-table snapshot progress most recently published for a Pipeline.");
    public static final Operation PIPELINE_LOGS = mcp(
            "pipeline.logs", Scope.READ, false,
            "Read the bounded, secret-redacted log tail for a Pipeline.");
    public static final Operation PIPELINE_LOG_LEVEL = new Operation(
            "pipeline.log-level", Scope.WRITE, true, null,
            "Set the minimum severity retained for one Pipeline's future node-local log lines.", CLI_ONLY);
    public static final Operation PIPELINE_METRICS_HISTORY = mcp(
            "pipeline.metrics.history", Scope.READ, false,
            "Read a bounded, reset-aware page of target-acknowledged output rates and selected table lag "
                    + "over a retained time range. The result is eventually consistent; follow nextCursor "
                    + "with every other argument unchanged.");
    public static final Operation PIPELINE_EXPLAIN = mcp(
            "pipeline.explain", Scope.READ, false,
            "Read the shared evidence-backed explanation of one Pipeline's latest observation. A no-match "
                    + "answer is not a health verdict and names what the observation cannot establish.");

    // Where a pipeline resumes from, read and written back. The read mutates nothing; the write moves
    // durable state that outlives every run on the chain -- shared with any other pipeline reading it --
    // so it is write-scoped and audited like the lifecycle verbs.
    //
    // Both stay off the model-facing surface, unlike the lifecycle writes beside them. Choosing where to
    // resume from turns on whether a position is still inside the source's retention window, which
    // nothing on this side can check and the store cannot answer. With the write not there, the read's
    // own reason to be there mostly goes with it: the two things it adds over the metrics face -- who
    // else reads the chain, and when the position was recorded -- are what you look at before editing.
    // Where a pipeline stands is on that face already.
    public static final Operation PIPELINE_POSITION = new Operation(
            "pipeline.position", Scope.READ, false, null, CLI_ONLY);
    public static final Operation PIPELINE_SET_POSITION = new Operation(
            "pipeline.set-position", Scope.WRITE, true, null, CLI_ONLY);

    // The columns a step works out for itself, and the one act that moves what they are held to. A
    // start is refused when a step's derived columns no longer match the ones it was recorded
    // producing; the read is how a person sees what moved and whether the target can hold it, and the
    // accept is how they say to carry on. The accept is write-scoped and audited because it moves what
    // a refusal is measured against, which is the only thing standing between a changed shape and a
    // target that silently truncates - and it is a verb of its own rather than a flag on the start,
    // because a flag on a start lives in a script and stops being anybody looking.
    public static final Operation PIPELINE_DERIVED_SCHEMA = new Operation(
            "pipeline.derived-schema", Scope.READ, false, null, CLI_ONLY);
    public static final Operation PIPELINE_ACCEPT_DERIVED_SCHEMA = new Operation(
            "pipeline.accept-derived-schema", Scope.WRITE, true, null, CLI_ONLY);

    // A running aggregate step compared with its own rows, and written again from them. The check reads
    // only; the repair rewrites stored totals and sends rows to the target, so it is write-scoped and
    // audited. Both stay off the model-facing surface: what a check proves is narrow -- the totals match
    // the rows the step holds, not the source -- and a repair is a decision about a finding, taken by the
    // person looking at it.
    public static final Operation PIPELINE_AGGREGATE_CHECK = new Operation(
            "pipeline.aggregate-check", Scope.READ, false, null, CLI_ONLY);
    public static final Operation PIPELINE_AGGREGATE_REPAIR = new Operation(
            "pipeline.aggregate-repair", Scope.WRITE, true, null, CLI_ONLY);

    // The HTTP face projects the CLI-staged inventory; the current user read stays off MCP.
    public static final Operation AUTH_CURRENT_USER = new Operation(
            "auth.current-user", Scope.READ, false, null,
            "Read the current verified user's identity and granted scopes without credentials or profile data.",
            CLI_ONLY);
    // Administration remains admin-scoped. The mutating operations are audited; list queries are not.
    public static final Operation USER_CREATE = new Operation("user.create", Scope.ADMIN, true, null, CLI_ONLY);
    public static final Operation USER_PASSWD = new Operation("user.passwd", Scope.ADMIN, true, null, CLI_ONLY);
    public static final Operation USER_LIST = new Operation("user.list", Scope.ADMIN, false, null, CLI_ONLY);
    public static final Operation TOKEN_CREATE = new Operation("token.create", Scope.ADMIN, true, null, CLI_ONLY);
    public static final Operation TOKEN_REVOKE = new Operation("token.revoke", Scope.ADMIN, true, null, CLI_ONLY);
    public static final Operation TOKEN_LIST = new Operation("token.list", Scope.ADMIN, false, null, CLI_ONLY);

    public static final Operation ALERT_RESOURCES = new Operation("alert.resources", Scope.WRITE, false, null, "Read a bounded page of current configuration resource identities.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_RULE_PREVIEW = new Operation("alert.rule-preview", Scope.WRITE, false, null, "Evaluate synthetic rule lifecycle examples without publishing or persisting alert state.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_ROUTE_PREVIEW = new Operation("alert.route-preview", Scope.ADMIN, false, null, "Preview matching current alerts without planning or sending notifications.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_CATALOG = new Operation("alert.catalog", Scope.READ, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_CENTER = new Operation("alert.center", Scope.READ, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_DETAIL = new Operation("alert.detail", Scope.READ, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_DELIVERIES = new Operation("alert.deliveries", Scope.READ, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_HEALTH = new Operation("alert.health", Scope.READ, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_CONFIGURATION_LIST = new Operation("alert.configuration.list", Scope.WRITE, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_CONFIGURATION_SAVE = new Operation("alert.configuration.save", Scope.WRITE, true, null, "Manage scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_CONFIGURATION_RETIRE = new Operation("alert.configuration.retire", Scope.WRITE, true, null, "Manage scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_PREVIEW = new Operation("alert.preview", Scope.READ, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_TEST = new Operation("alert.test", Scope.ADMIN, true, null, "Manage scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_TEST_RESULT = new Operation("alert.test-result", Scope.ADMIN, false, null, "Read scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));
    public static final Operation ALERT_RETRY = new Operation("alert.retry", Scope.ADMIN, true, null, "Manage scoped alert state using the original verified identity.", Map.of(Frontend.REST, Maturity.CURRENT));

    public static final Operation RETRY_SETTINGS_GET = new Operation("retry-settings.get", Scope.ADMIN, false, null,
            "Read the cluster retry settings and revision.", REST_ONLY);
    public static final Operation RETRY_SETTINGS_REPLACE = new Operation("retry-settings.replace", Scope.ADMIN, true, null,
            "Replace the cluster retry settings at the supplied revision.", REST_ONLY);

    private static final List<Operation> ALL = List.of(
            RETRY_SETTINGS_GET, RETRY_SETTINGS_REPLACE,
            VALIDATION_EVALUATE, VALIDATION_SAVE, VALIDATION_GET, VALIDATION_LIST, VALIDATION_CLOSE, VALIDATION_SCHEDULE_PREVIEW, VALIDATION_START, VALIDATION_PROGRESS, VALIDATION_STOP, VALIDATION_HISTORY, VALIDATION_REPORT, VALIDATION_ROOTS, VALIDATION_ROOT, VALIDATION_SCHEDULE_DISABLE,
            ALERT_RULE_PREVIEW, ALERT_ROUTE_PREVIEW, ALERT_RESOURCES, ALERT_CATALOG, ALERT_CENTER, ALERT_DETAIL, ALERT_DELIVERIES, ALERT_HEALTH, ALERT_CONFIGURATION_LIST, ALERT_CONFIGURATION_SAVE, ALERT_CONFIGURATION_RETIRE, ALERT_PREVIEW, ALERT_TEST, ALERT_TEST_RESULT, ALERT_RETRY,
            AI_PROVIDER_GET,
            AI_PROVIDER_REPLACE,
            AI_PROVIDER_SELECT,
            AI_PROVIDER_DELETE,
            AI_PROVIDER_CHECK,
            AI_PROVIDER_MODELS,
            AI_CONVERSATION_READ, AI_CONVERSATION_CREATE, AI_CONVERSATION_RENAME, AI_CONVERSATION_DELETE,
            AI_CONVERSATION_SUBMIT, AI_CONVERSATION_RETRY, AI_CONVERSATION_STOP, AI_CONVERSATION_REVIEW,
            AI_CONVERSATION_REJECT,
            PIPELINE_DRAFT_ASSISTANT,
            PIPELINE_DRAFT_ASSISTANT_VALIDATE,
            SYSTEM_VERSION, SYSTEM_PDK_VERSION,
            ARTIFACT_APPLY,
            ARTIFACT_VALIDATE,
            ARTIFACT_GET,
            ARTIFACT_LIST,
            ARTIFACT_DELETE,
            SOURCE_CREATE,
            SOURCE_DRAFT,
            SOURCE_LIST,
            SOURCE_GET,
            SOURCE_REVEAL_CONFIG,
            SOURCE_SCHEMA,
            SOURCE_DISCOVER_SCHEMA,
            SOURCE_UPDATE,
            SOURCE_DELETE,
            SAMPLE_SOURCE_LIST,
            SAMPLE_SOURCE_INSTALL,
            STATE_STORE_CONNECT, STATE_STORE_CONNECTION_URI,
            STORAGE_STATUS, STORAGE_TEST, STORAGE_SETUP_COMMIT, STORAGE_SETUP_STATUS, STORAGE_SETUP_ACTIVATE,
            STORAGE_RECOVERY_PLAN, STORAGE_RECOVERY_CONFIRM, STORAGE_RECOVERY_STATUS,
            CONFIGURATION_EXPORT, CONFIGURATION_IMPORT_PREFLIGHT, CONFIGURATION_IMPORT_COMMIT, CONFIGURATION_IMPORT_STATUS,
            CONNECTION_TEST,
            CONNECTION_TEST_RESULT,
            CONNECTION_DISCOVER_SCHEMA,
            CONNECTION_SCHEMA,
            CONNECTOR_REGISTER,
            CONNECTOR_LIST,
            CONNECTOR_GET,
            CONNECTOR_ICON,
            CONNECTOR_CENTER_LIST, CONNECTOR_CENTER_REFRESH, CONNECTOR_CENTER_DOWNLOAD,
            CONNECTOR_CENTER_OPERATION, CONNECTOR_CENTER_UPLOAD,
            DATA_BROWSER_COLLECTIONS,
            DATA_BROWSER_FIND,
            DATA_BROWSER_STATS,
            CLUSTER_MEMBERS,
            CLUSTER_CONTEXT,
            PIPELINE_LIST,
            PIPELINE_CATALOG,
            PIPELINE_DELETE,
            VIEW_LIST, VIEW_HEALTH,
            PIPELINE_GET,
            PIPELINE_LAYOUT_GET,
            PIPELINE_LAYOUT_UPDATE,
            PIPELINE_ID_AVAILABILITY,
            PIPELINE_REQUEST_JOIN_TARGET,
            PIPELINE_SUBMIT_JOIN_RECEIPT,
            PIPELINE_CREATE,
            PIPELINE_UPDATE,
            PIPELINE_DRAFT_LIST,
            PIPELINE_DRAFT_GET,
            PIPELINE_DRAFT_CREATE,
            PIPELINE_DRAFT_REPLACE,
            PIPELINE_DRAFT_DELETE,
            PIPELINE_DRAFT_PREVIEW,
            PIPELINE_DRAFT_NODE_MODELS,
            PIPELINE_PREVIEW,
            PIPELINE_DRAFT_PUBLISH,
            PIPELINE_DRAFT_REBASE,
            PIPELINE_START,
            PIPELINE_START_CHECKS,
            PIPELINE_STOP,
            PIPELINE_PAUSE,
            PIPELINE_RESUME,
            PIPELINE_STATUS,
            PIPELINE_RUN_PROGRESS,
            PIPELINE_METRICS,
            PIPELINE_SNAPSHOT,
            PIPELINE_LOGS,
            PIPELINE_LOG_LEVEL,
            PIPELINE_METRICS_HISTORY,
            PIPELINE_EXPLAIN,
            PIPELINE_POSITION,
            PIPELINE_SET_POSITION,
            PIPELINE_DERIVED_SCHEMA,
            PIPELINE_ACCEPT_DERIVED_SCHEMA,
            PIPELINE_AGGREGATE_CHECK,
            PIPELINE_AGGREGATE_REPAIR,
            AUTH_CURRENT_USER,
            USER_CREATE,
            USER_PASSWD,
            USER_LIST,
            TOKEN_CREATE,
            TOKEN_REVOKE,
            TOKEN_LIST);

    private ControlOperations() {
    }

    private static Operation storage(String id, Scope scope, boolean audited) {
        return new Operation(id, scope, audited, ControlApiSchema.ref(id),
                "Manage storage using the original authorized operation and current installation phase; query an uncertain result before retrying.",
                Map.of(Frontend.CLI, Maturity.CURRENT, Frontend.REST, Maturity.CURRENT, Frontend.MCP, Maturity.CURRENT));
    }

    private static Operation mcp(String id, Scope scope, boolean audited, String description) {
        return new Operation(id, scope, audited, ControlApiSchema.ref(id), description, CLI_AND_MCP);
    }

    /** All canonical operations, in a stable declaration order. */
    public static List<Operation> all() {
        return ALL;
    }

    /** A registry built over the canonical operation set. */
    public static OperationRegistry registry() {
        return OperationRegistry.of(ALL);
    }
}
