package io.tapstate.adapters.pdk;

import io.tapdata.exception.TapCodeException;
import io.tapdata.entity.error.CoreException;
import io.tapdata.pdk.apis.exception.TapTestItemException;
import io.tapstate.core.common.DiagnosticProjection;
import io.tapstate.core.common.DiagnosticCodeSource;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/** Captures connector-owned exception facts before the result leaves the PDK adapter. */
final class PdkConnectionDiagnostic {
    private static final int TEXT_LIMIT = 4096;
    private static final int STACK_FRAMES = 32;
    private static final int ARGUMENT_LIMIT = 32;
    private static final int NODE_LIMIT = 64;
    private static final String RAW_MESSAGE = "rawMessage";
    private static final String TRUNCATED = "truncated";
    private static final String UNVERIFIED = "unverified";
    private static final String DEFINITION_STATUS = "definitionStatus";

    record CapturePolicy(Predicate<Throwable> legacyOwner, UnaryOperator<String> suppressedDetail) {}

    private PdkConnectionDiagnostic() {
    }

    static Map<String, Object> capture(Throwable failure, String message, String solution, String code,
            PdkDiagnosticCatalog catalog, Locale locale) {
        return capture(failure, message, solution, code, catalog, locale, new CapturePolicy(ignored -> false, UnaryOperator.identity()));
    }

    static Map<String, Object> capture(Throwable failure, String message, String solution, String code,
            PdkDiagnosticCatalog catalog, Locale locale, CapturePolicy policy) {
        var node = new LinkedHashMap<String, Object>();
        put(node, "code", code);
        put(node, "message", message);
        put(node, "solution", solution);
        if (node.containsKey("code") && !(failure instanceof SQLException)) node.put(DEFINITION_STATUS, UNVERIFIED);
        if (failure == null) return DiagnosticProjection.read(node);
        try {
            Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
            seen.add(failure);
            String reportedStack = null;
            if (failure instanceof TapTestItemException item) {
                arguments(node, item.getDynamicDescriptionParameters());
                reportedStack = item.getStack();
            } else {
                put(node, RAW_MESSAGE, failure.getMessage());
                if (failure instanceof TapCodeException coded) arguments(node, coded.getDynamicDescriptionParameters());
            }
            identifyCode(node, failure, catalog, locale, policy);
            if (failure instanceof TapTestItemException
                    && DiagnosticCodeSource.CONNECTOR.equals(node.get(DiagnosticCodeSource.FIELD))) {
                String original = failure.getMessage();
                if (!java.util.Objects.equals(original, node.get("message"))) put(node, RAW_MESSAGE, original);
            }
            stack(node, failure, reportedStack, policy);
            addCause(node, failure, seen, 1, catalog, locale, policy);
            return DiagnosticProjection.read(node);
        } catch (RuntimeException | LinkageError unavailable) {
            // A secondary projection getter must never replace the check's original result.
            return DiagnosticProjection.read(node);
        }
    }

    private static void addCause(Map<String, Object> node, Throwable failure, Set<Throwable> seen, int depth,
            PdkDiagnosticCatalog catalog, Locale locale, CapturePolicy policy) {
        Throwable cause = failure.getCause();
        List<CoreException> additional = failure instanceof CoreException grouped ? grouped.getMoreExceptions() : null;
        if (additional != null && !additional.isEmpty() && (cause != null || additional.size() > 1)) {
            appendGroup(node, cause, additional, seen, depth, catalog, locale, policy);
            return;
        }
        if (cause == null && additional != null && additional.size() == 1) cause = additional.getFirst();
        if (cause != null) {
            var child = child(node, cause, seen, depth, catalog, locale, policy);
            if (!child.isEmpty()) node.put("cause", child);
        }
    }

    private static void appendGroup(Map<String, Object> node, Throwable cause, List<CoreException> additional,
            Set<Throwable> seen, int depth, PdkDiagnosticCatalog catalog, Locale locale, CapturePolicy policy) {
        List<Map<String, Object>> children = new ArrayList<>();
        if (cause != null) addIfPresent(children, child(node, cause, seen, depth, catalog, locale, policy));
        for (var more : additional) {
            if (seen.size() >= NODE_LIMIT || depth >= DiagnosticProjection.MAX_DEPTH) {
                node.put(TRUNCATED, true);
                break;
            }
            if (more != null) addIfPresent(children, child(node, more, seen, depth, catalog, locale, policy));
        }
        if (children.size() < 2) node.put(TRUNCATED, true);
        node.put("causes", List.copyOf(children));
    }

    private static void addIfPresent(List<Map<String, Object>> children, Map<String, Object> child) {
        if (!child.isEmpty()) children.add(child);
    }

    private static Map<String, Object> child(Map<String, Object> node, Throwable cause, Set<Throwable> seen, int depth,
            PdkDiagnosticCatalog catalog, Locale locale, CapturePolicy policy) {
        if (depth >= DiagnosticProjection.MAX_DEPTH || seen.size() >= NODE_LIMIT || !seen.add(cause)) {
            node.put(TRUNCATED, true);
            return Map.of();
        }
        var child = new LinkedHashMap<String, Object>();
        if (cause instanceof TapCodeException coded) {
            put(child, "code", coded.getCode());
            arguments(child, coded.getDynamicDescriptionParameters());
            if (child.containsKey("code")) child.put(DEFINITION_STATUS, UNVERIFIED);
        } else if (cause instanceof SQLException sql) {
            put(child, "code", sql.getSQLState());
        } else if (cause instanceof CoreException grouped && grouped.getCode() != 0) {
            put(child, "code", Integer.toString(grouped.getCode()));
            child.put(DEFINITION_STATUS, UNVERIFIED);
        }
        identifyCode(child, cause, catalog, locale, policy);
        put(child, RAW_MESSAGE, cause.getMessage());
        stack(child, cause, null, policy);
        addCause(child, cause, seen, depth + 1, catalog, locale, policy);
        return child;
    }

    private static void identifyCode(Map<String, Object> node, Throwable failure,
            PdkDiagnosticCatalog catalog, Locale locale, CapturePolicy policy) {
        if (failure instanceof io.tapstate.core.common.TapstateException coded) {
            put(node, "code", coded.code().code());
            if (coded.code() instanceof ConnectorError || coded.code() instanceof io.tapstate.spi.store.IoError
                    || coded.code() instanceof io.tapstate.core.validation.ValidationError
                    || coded.code() instanceof io.tapstate.core.event.RowValueError) {
                node.put(DiagnosticCodeSource.FIELD, DiagnosticCodeSource.TAPSTATE_STANDARD);
                node.remove(DEFINITION_STATUS);
            } else {
                node.remove(DiagnosticCodeSource.FIELD);
                node.put(DEFINITION_STATUS, UNVERIFIED);
            }
            var params = new LinkedHashMap<String, Object>();
            for (var entry : coded.args().entrySet()) {
                if (params.size() == ARGUMENT_LIMIT) { node.put(TRUNCATED, true); break; }
                String value = String.valueOf(entry.getValue());
                if (value.length() > TEXT_LIMIT) node.put(TRUNCATED, true);
                else params.put(entry.getKey(), value);
            }
            node.put("params", params);
            return;
        }
        if (!(node.get("code") instanceof String code)) return;
        if (failure instanceof SQLException) {
            node.put(DiagnosticCodeSource.FIELD, DiagnosticCodeSource.JDBC_SQLSTATE);
        } else if (isSharedPdkCode(failure)) {
            node.put(DiagnosticCodeSource.FIELD, DiagnosticCodeSource.PDK);
        } else if ((failure instanceof TapCodeException || failure instanceof TapTestItemException)
                && (catalog.artifactSha256() == null || policy.legacyOwner().test(failure))) {
            resolveDefinition(node, code, catalog, locale);
        }
    }

    private static boolean isSharedPdkCode(Throwable failure) {
        if (!(failure instanceof TapCodeException)) return false;
        Class<?> concrete = failure.getClass();
        ClassLoader sharedLoader = TapCodeException.class.getClassLoader();
        if (concrete.getClassLoader() != sharedLoader) return false;
        // The runtime PDK type is outside the adapter's compile-time API. Resolve only
        // the shared type, without initialization, and exclude subclasses from other artifacts.
        try {
            Class<?> base = Class.forName("io.tapdata.exception.TapPdkBaseException", false, sharedLoader);
            return base.isInstance(failure) && concrete.getProtectionDomain() == base.getProtectionDomain();
        } catch (ClassNotFoundException absentRuntimeType) {
            return false;
        }
    }

    private static void resolveDefinition(Map<String, Object> node, String code, PdkDiagnosticCatalog catalog, Locale locale) {
        List<String> args = node.get("arguments") instanceof List<?> values
                ? values.stream().map(String.class::cast).toList() : List.of();
        var definition = catalog.resolve(code, Map.of(), args, locale).orElse(null);
        if (definition == null || definition.code().length() > TEXT_LIMIT) return;
        node.put("code", definition.code());
        if (catalog.artifactSha256() != null) {
            put(node, "originalCode", code);
            node.put("artifactSha256", catalog.artifactSha256());
        }
        node.put(DiagnosticCodeSource.FIELD, DiagnosticCodeSource.CONNECTOR);
        node.remove(DEFINITION_STATUS);
        put(node, "message", definition.message());
        put(node, "solution", definition.solution());
    }

    private static void stack(Map<String, Object> node, Throwable failure, String reported, CapturePolicy policy) {
        if (reported != null && !reported.isBlank()) {
            put(node, "stackTrace", reported);
            return;
        }
        StackTraceElement[] frames = failure.getStackTrace();
        Throwable[] suppressed = failure.getSuppressed();
        if (frames.length == 0 && suppressed.length == 0) return;
        var stack = new StringBuilder(failure.getClass().getName());
        int suppressedLimit = Math.min(suppressed.length, STACK_FRAMES - 1);
        int frameLimit = Math.min(frames.length, STACK_FRAMES - 1 - suppressedLimit);
        for (int index = 0; index < frameLimit; index++) {
            stack.append("\n\tat ").append(frames[index]);
        }
        for (int index = 0; index < suppressedLimit; index++) {
            Throwable extra = suppressed[index];
            stack.append("\nSuppressed: ").append(extra.getClass().getName());
            String detail = extra.getMessage();
            if (detail != null && detail.length() <= TEXT_LIMIT) {
                stack.append(": ").append(policy.suppressedDetail().apply(detail));
            } else if (detail != null) {
                node.put(TRUNCATED, true);
            }
            if (stack.length() >= TEXT_LIMIT) break;
        }
        if (frames.length > frameLimit || suppressed.length > suppressedLimit) node.put(TRUNCATED, true);
        put(node, "stackTrace", stack.toString());
    }

    private static void arguments(Map<String, Object> node, String[] values) {
        if (values == null || values.length == 0) return;
        // A missing positional value must not shift any argument into a different slot.
        if (values.length > ARGUMENT_LIMIT) {
            node.put(TRUNCATED, true);
            return;
        }
        var args = new ArrayList<String>(values.length);
        for (String value : values) {
            if (value == null || value.length() > TEXT_LIMIT) {
                node.put(TRUNCATED, true);
                return;
            }
            args.add(value);
        }
        node.put("arguments", List.copyOf(args));
    }

    private static void put(Map<String, Object> node, String field, String text) {
        if (text == null || text.isBlank()) return;
        // Omitting an oversized field avoids publishing a partial credential before redaction.
        if (text.length() > TEXT_LIMIT) {
            node.put(TRUNCATED, true);
        } else {
            node.put(field, text);
        }
    }
}
