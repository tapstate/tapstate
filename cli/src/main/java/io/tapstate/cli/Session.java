package io.tapstate.cli;

import java.net.URI;
import java.util.List;
import java.util.Objects;

/**
 * The REPL's mutable connection state, carried across read-loop iterations. A session moves through
 * three stages: offline, connected (a reachable transport target, no credential yet), and
 * authenticated. Connecting records the ordered seed list that was tried and the landing node that
 * answered the reachability probe, and seeds the member set with those seeds. Authenticating records
 * an opaque credential — a signed session token today, a machine token later; the shape is
 * mechanism-agnostic on purpose — plus the principal to show and any members discovered from the
 * server, so a later request that loses its landing node can fail over across them.
 *
 * <p>Connecting is decoupled from authenticating: a connected session may still be unauthenticated, and
 * {@code logout} drops the credential while keeping the transport connection.
 */
final class Session {

    enum CredentialKind {
        HUMAN_ACCESS,
        MACHINE
    }

    private List<URI> seeds = List.of();
    private URI landingNode;
    private boolean connected;

    /** Whether {@link #members} came from the cluster rather than from the seeds somebody typed. */
    private boolean membersDiscovered;

    /** The bearer credential presented on authenticated requests (opaque; {@code null} while unauthenticated). */
    private String credential;
    private String issuer;

    /** The provenance of the bearer credential, or {@code null} while unauthenticated. */
    private CredentialKind credentialKind;

    /** The principal to display in the prompt (a username; {@code null} while unauthenticated). */
    private String principal;

    /** The cluster name once known; {@code null} until membership discovery yields one (none in L1). */
    private String clusterName;

    /** What the landing node reported as its version when this connection was made; null if it did not. */
    private String serverVersion;

    /** The member base URLs to fail over across; the seeds until discovery refines them. */
    private List<URI> members = List.of();

    /** Whether the session currently targets a reachable server. */
    boolean isConnected() {
        return connected;
    }

    /** Whether the session currently carries a credential. */
    boolean isAuthenticated() {
        return credential != null;
    }

    /** Whether the process currently carries a machine bearer rather than a human access token. */
    boolean hasMachineCredential() {
        return credentialKind == CredentialKind.MACHINE;
    }

    /** The base URL that answered the probe, or {@code null} while offline. */
    URI landingNode() {
        return landingNode;
    }

    /**
     * How the pair of versions reads right now, for anything that reports a problem. Remembered from
     * the connection rather than asked for again: a diagnostic is already a bad moment to spend a round
     * trip in, and one that hung waiting for a version would be a worse failure than the one it came to
     * report. What the server said when the connection was made is what the session has been talking to
     * since.
     */
    String versions() {
        if (!connected) {
            return "cli " + Cli.VERSION_NUMBER + ", server not connected";
        }
        return "cli " + Cli.VERSION_NUMBER
                + ", server " + (serverVersion == null ? "not reported" : serverVersion);
    }

    /** The ordered seed list used to connect (unmodifiable); empty while offline. */
    List<URI> seeds() {
        return seeds;
    }

    /** The member base URLs to fail over across (unmodifiable); empty while offline. */
    List<URI> members() {
        return members;
    }

    /** The bearer credential, or {@code null} while unauthenticated. */
    String credential() {
        return credential;
    }

    String issuer() {
        return issuer;
    }

    /** The principal to display, or {@code null} while unauthenticated. */
    String principal() {
        return principal;
    }

    /** The cluster name, or {@code null} until known. */
    String clusterName() {
        return clusterName;
    }

    /** Records a successful connection: the seeds tried, the landing node, and the seeds as the member set. */
    void connect(List<URI> seeds, URI landingNode) {
        this.seeds = List.copyOf(seeds);
        this.landingNode = landingNode;
        this.connected = true;
        this.members = this.seeds;   // members = seeds until discovery refines them
        this.membersDiscovered = false;
        // a fresh connect is a new transport target: never carry a credential the previous node issued
        this.credential = null;
        this.issuer = null;
        this.credentialKind = null;
        this.principal = null;
        this.clusterName = null;
        // Reset with the rest: a version carried over from the node this session used to be on would be
        // reported as the new one's, which is worse than not knowing it.
        this.serverVersion = null;
    }

    /** The same, plus what that node answered when asked its version ({@code null} = it did not say). */
    void connect(List<URI> seeds, URI landingNode, String serverVersion) {
        connect(seeds, landingNode);
        this.serverVersion = serverVersion;
    }

    /** Records an authenticated session: the credential, the principal, an optional cluster name, and members. */
    void authenticate(String credential, String principal, String clusterName, List<URI> members, String issuer) {
        this.issuer = Objects.requireNonNull(issuer);
        this.credential = credential;
        this.credentialKind = CredentialKind.HUMAN_ACCESS;
        this.principal = principal;
        this.clusterName = clusterName;
        this.members = List.copyOf(members);
    }

    /** Records a verified machine bearer without associating it with a persisted human principal. */
    void authenticateMachine(String credential, List<URI> members, String issuer) {
        this.issuer = Objects.requireNonNull(issuer);
        this.credential = credential;
        this.credentialKind = CredentialKind.MACHINE;
        this.principal = "machine";
        this.clusterName = null;
        this.members = List.copyOf(members);
    }

    /** Whether the candidate members are still just the seeds, or the cluster has said who it has. */
    boolean membersDiscovered() {
        return membersDiscovered;
    }

    /**
     * Replaces the candidate members with what the cluster itself advertises.
     *
     * <p>Until this runs the candidates are the seeds somebody typed, so a session can only ever move
     * back to a node it was already told about -- which in a cluster that has grown, or whose seed has
     * been retired, is a session with one place to go. The caller decides what goes in here; what this
     * records is that the set is no longer just the seeds.
     */
    void useAdvertisedMembers(List<URI> members) {
        this.members = List.copyOf(members);
        this.membersDiscovered = true;
    }

    /** Moves the landing node to another member (failover), keeping the credential and member set. */
    void reland(URI landingNode) {
        this.landingNode = landingNode;
    }

    /** Drops the credential while keeping the transport connection; members fall back to the seeds. */
    void logout() {
        this.credential = null;
        this.issuer = null;
        this.credentialKind = null;
        this.principal = null;
        this.clusterName = null;
        this.members = this.seeds;
        // What the cluster advertised was told to this credential. Dropping the credential drops it too,
        // rather than leaving the next user of this session moving between members nobody re-confirmed.
        this.membersDiscovered = false;
    }

    /** Clears the session back to offline, dropping any credential. */
    void disconnect() {
        this.seeds = List.of();
        this.landingNode = null;
        this.connected = false;
        this.credential = null;
        this.issuer = null;
        this.credentialKind = null;
        this.principal = null;
        this.clusterName = null;
        this.serverVersion = null;
        this.members = List.of();
    }
}
