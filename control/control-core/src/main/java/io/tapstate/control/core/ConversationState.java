package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Business facts carried by an encrypted conversation header or a turn on its parent chain. */
public final class ConversationState {
    private ConversationState() {}

    private static final Set<String> SECRET_NAMES = Set.of("password", "passwd", "secret", "token",
            "apikey", "authorization", "cookie", "setcookie", "privatekey", "credential", "credentials",
            "connectionstring", "pwd");
    // Consume one boundary before each label and leave its delimiter available for the next one.
    private static final Pattern CREDENTIAL_LABEL = Pattern.compile(
            "(?:^|[^A-Za-z0-9_-])([A-Za-z0-9_-]++(?:\\s++(?i:key|string))?)\\s*+(?:[\"']\\s*+)?(?=[:=])");
    private static final Pattern LABEL_SEPARATOR = Pattern.compile("[\\s_-]");
    private static final Pattern URI_AUTHORITY = Pattern.compile("://([^/\\s]++)");
    private static final Pattern CREDENTIAL = Pattern.compile(
            "(?i)(?:\\bbearer\\s+\\S+|-----BEGIN [A-Z ]*PRIVATE KEY|\\bsk-[\\w-]{16,})");

    public record Basis(String tag, String requirements) {}
    public record Generation(String turnId, String attemptId, String state) {
        public boolean active() { return "accepted".equals(state) || "running".equals(state); }
        public boolean retryable() { return "failed".equals(state) || "interrupted".equals(state); }
    }
    public record Proposal(String id, String turn, String attempt, long part, long baseRevision,
                           Basis basis, Set<String> dependencies, List<Reference> selections, String bindingDigest,
                           Map<String, SourceSchemaQueryService.DiscoveryBinding> discovery) {
        public Proposal {
            discovery = discovery == null ? Map.of() : Map.copyOf(discovery);
            selections = selections == null ? List.of() : List.copyOf(selections);
        }
    }
    public record Requirement(String id, String sourceTurnId, String attemptId) {}
    public record Path(String branch, String tip, long depth, List<Requirement> requirements,
                       Proposal proposal, String clarification, long historyFloor, List<Reference> answer) {
        public Path {
            answer = answer == null ? List.of() : List.copyOf(answer);
        }
        public static Path empty() { return new Path("main", null, 0, List.of(), null, null, 0, List.of()); }

        // An explicit table choice belongs to the completed branch, even for a text-only reply.
        // A prompted choice also retains the clarification for authorization and remaining alternatives.
        public String pendingClarification() { return answer.isEmpty() ? clarification : null; }

        List<Reference> withSelections(List<Reference> added) {
            if (answer.isEmpty()) return added;
            var combined = new java.util.LinkedHashSet<>(answer);
            combined.addAll(added);
            return List.copyOf(combined);
        }

        Path answered(List<Reference> selected) {
            if (selected.isEmpty()) throw changed();
            // A later independent selection must not be constrained by a previously answered prompt.
            return new Path(branch, tip, depth, requirements, proposal, pendingClarification(), historyFloor, withSelections(selected));
        }
        public Path advance(String id, String branchId, String replyTo) {
            if (replyTo != null && !replyTo.equals(pendingClarification())) throw changed();
            // Admission alone cannot satisfy a clarification. Cancellation and retry keep its source turn.
            return new Path(branchId, id, depth + 1, requirements, proposal, clarification, historyFloor, answer);
        }
        public Path result(Proposal candidate, boolean needsInput) {
            boolean resolved = candidate != null && candidate.turn().equals(tip);
            String outstanding = resolved ? null : clarification;
            if (needsInput) outstanding = tip;
            return new Path(branch, tip, depth, requirements, candidate == null ? proposal : candidate,
                    outstanding, historyFloor, needsInput || resolved ? List.of() : answer);
        }
        public Path decide(String action, Requirement updated, long seq) {
            var remaining = new java.util.ArrayList<>(requirements);
            boolean existing = remaining.removeIf(r -> r.id().equals(updated.id()));
            switch (action) {
                case "confirm" -> {
                    if (existing || remaining.size() >= 16) throw conflict();
                    remaining.add(updated);
                }
                case "replace", "withdraw" -> {
                    if (!existing) throw conflict();
                    if ("replace".equals(action)) remaining.add(updated);
                }
                default -> throw invalid();
            }
            // A prompt based on withdrawn or replaced requirements must be regenerated.
            String outstanding = "confirm".equals(action) ? clarification : null;
            return new Path(branch, tip, depth, List.copyOf(remaining), proposal, outstanding, seq, answer);
        }
    }
    public record Head(String title, String titleSource, Set<String> titleDependencies, String creationDigest,
                       long lastSeq, Path path, Generation generation, Set<String> dependencies, long bytes) {
        public static Head empty(String title, String digest) {
            return new Head(title == null ? "Tapstate AI" : checkedTitle(title),
                    title == null ? "default" : "manual", Set.of(), digest, 0, Path.empty(),
                    new Generation(null, null, "idle"), Set.of(), 0);
        }
        public Head rename(String name) {
            return new Head(checkedTitle(name), "manual", Set.of(), creationDigest,
                    lastSeq, path, generation, dependencies, bytes);
        }
        public Head progress(long seq, Path next, Generation run, Set<String> sources, long size) {
            return new Head(title, titleSource, titleDependencies, creationDigest, seq, next, run, sources, size);
        }
        public Head nameIntent(String name) {
            return name == null || !"default".equals(titleSource) ? this :
                    new Head(name, "automatic", dependencies, creationDigest, lastSeq, path, generation, dependencies, bytes);
        }
    }

    public record Reference(String sourceId, String table) {
        public Reference {
            if (sourceId == null || table == null || sourceId.isBlank() || table.isBlank()
                    || sourceId.length() > 256 || table.length() > 256 || sensitive(sourceId) || sensitive(table)
                    || sourceId.chars().anyMatch(Character::isISOControl)
                    || table.chars().anyMatch(Character::isISOControl)) throw invalid();
        }
        public int length() { return sourceId.length() + table.length() + 2; }
    }

    public record Question(String text, String digest, String parent, String selected, Path path,
                           long acceptedVersion, String decision, List<Reference> references, String previousBranchId, String replyToTurnId) {}
    public record Run(Basis basis, String state, long through, Set<String> dependencies,
                      String outcome, String disposition, long bytes) {}

    public static String proposalStatus(Proposal proposal, Basis basis, String disposition) {
        if (proposal == null) return null;
        if (disposition != null) return disposition;
        return proposal.basis().equals(basis) ? "pending" : "stale";
    }

    public static String nextAction(Head head, String status) {
        if (head.generation().active()) return "none";
        if (head.path().pendingClarification() != null) return "provide_input";
        if (!head.path().answer().isEmpty() && "pending".equals(status)) return "regenerate";
        if ("stale".equals(status)) return "regenerate";
        return "pending".equals(status) ? "review" : "none";
    }

    public static String checkedTitle(String value) {
        if (value == null || value.chars().anyMatch(Character::isISOControl)) throw invalid();
        String title = value.strip();
        if (title.isBlank() || title.length() > 64 || sensitive(title)) throw invalid();
        return title;
    }

    public static boolean credentialName(String value) {
        String normalized = LABEL_SEPARATOR.matcher(value.toLowerCase(Locale.ROOT)).replaceAll("");
        return SECRET_NAMES.contains(normalized) || normalized.endsWith("password")
                || normalized.endsWith("secret") || normalized.endsWith("token")
                || normalized.endsWith("apikey") || normalized.endsWith("privatekey");
    }

    public static boolean sensitive(String value) {
        if (CREDENTIAL.matcher(value).find()) return true;
        var authorities = URI_AUTHORITY.matcher(value);
        while (authorities.find()) {
            // Scan each authority once, even when the password contains additional colons.
            String authority = authorities.group(1);
            int separator = authority.indexOf(':');
            if (separator >= 0 && authority.lastIndexOf('@') > separator + 1) return true;
        }
        var labels = CREDENTIAL_LABEL.matcher(value);
        while (labels.find()) if (credentialName(labels.group(1))) return true;
        return false;
    }
    static final Map<String,Object> INVALID_INPUT = Map.of("reason", "invalid conversation input");
    public static TapstateException invalid() {
        return new TapstateException(ControlError.MALFORMED_REQUEST, INVALID_INPUT, null);
    }
    public static TapstateException missing() { return AiProviderService.error(ControlError.AI_CONVERSATION_NOT_FOUND); }
    public static TapstateException changed() { return AiProviderService.error(ControlError.AI_CONVERSATION_CHANGED); }
    public static TapstateException conflict() { return AiProviderService.error(ControlError.AI_CONVERSATION_CONFLICT); }
}
