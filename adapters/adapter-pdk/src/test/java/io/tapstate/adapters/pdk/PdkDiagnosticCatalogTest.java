package io.tapstate.adapters.pdk;

import io.tapdata.ErrorCodeEntity;
import io.tapdata.exception.TapExClass;
import io.tapdata.exception.TapExCode;
import io.tapdata.pdk.apis.exception.TapTestItemException;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.ContentHash;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Modifier;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Build-time export and admission checks. Runtime resolution uses only the resulting data. */
class PdkDiagnosticCatalogTest {
    @TapExClass(code = 43, module = "first", prefix = "example")
    public static class First {
        @TapExCode(describe = "The operation was refused.", dynamicDescription = "Ordered {} then {}.")
        public static final String REFUSED = "043001";
    }

    @TapExClass(code = 43, module = "second", prefix = "EXAMPLE")
    public static class Second {
        @TapExCode(describe = "Another operation was refused.")
        public static final String REFUSED = "043001";
    }

    @Test
    void exportChecksCompleteCodesBeforeSerializationAndPreservesTheOriginalWidth() throws Exception {
        var catalog = PdkDiagnosticCatalog.read("fixture", export("fixture", List.of(First.class)));
        assertThat(catalog.definition("043001").code()).isEqualTo("EXAMPLE043001");
        assertThat(catalog.definition("43001")).isNull();
        assertThatThrownBy(() -> export("fixture", List.of(First.class, Second.class)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("repeated full code");

        var failure = new TapTestItemException();
        failure.setMessage("Driver refused 127.0.0.1:5432");
        failure.setDynamicDescriptionParameters(new String[]{"alpha", "beta"});
        var document = PdkConnectionDiagnostic.capture(failure, "Fallback", null, "043001", catalog, Locale.ENGLISH);
        assertThat(document).containsEntry("code", "EXAMPLE043001").containsEntry("arguments", List.of("alpha", "beta"))
                .containsEntry("message", "The operation was refused.\nOrdered alpha then beta.")
                .containsEntry("rawMessage", "Driver refused 127.0.0.1:5432")
                .doesNotContainKey("definitionStatus");
    }

    @Test
    void theCatalogFollowsTheSelectedArtifactAndNeverBorrowsAnotherSourcesEntry(@TempDir Path temp) throws Exception {
        var one = jar(temp.resolve("one.jar"), export("one", List.of(First.class)));
        var two = jar(temp.resolve("two.jar"), export("two", List.of(Second.class)));
        var oneCatalog = PdkDiagnosticCatalog.load("one", one);
        var twoCatalog = PdkDiagnosticCatalog.load("two", two);
        assertThat(oneCatalog.definition("EXAMPLE043001").text(Locale.ENGLISH).get("message")).startsWith("The operation");
        assertThat(twoCatalog.definition("EXAMPLE043001").text(Locale.ENGLISH).get("message")).startsWith("Another");
        assertThat(PdkDiagnosticCatalog.load("two", one).definition("EXAMPLE043001")).isNull();
        var unverified = new ConnectorRef(one.classpath(), one.className(), null, null);
        assertThat(PdkDiagnosticCatalog.load("one", unverified).definition("EXAMPLE043001")).isNull();
    }

    @Test
    void legacyDataBindsToExactBytesAndAcceptsFlagsWithoutText(@TempDir Path temp) throws Exception {
        var first = jar(temp.resolve("first.jar"), export("fixture", List.of(First.class)));
        var other = jar(temp.resolve("other.jar"), export("fixture", List.of(Second.class)));
        var data = """
                {"formatVersion":2,"connectorId":"fixture","artifactSha256":"%s","definitions":[
                  {"rawCode":"043","code":"EXT043","recoverable":"DEFAULT_FALSE","skippable":"EXPLICIT_TRUE"}
                ]}
                """.formatted(first.contentHash()).getBytes(StandardCharsets.UTF_8);
        var associated = PdkDiagnosticCatalog.readLegacy("fixture", first, new ByteArrayInputStream(data));
        assertThat(associated.artifactSha256()).isEqualTo(first.contentHash());
        var definition = associated.definition("043");
        assertThat(definition.rawCode()).isEqualTo("043");
        assertThat(definition.recoverable()).isEqualTo(PdkDiagnosticCatalog.LegacyFlag.DEFAULT_FALSE);
        assertThat(definition.skippable()).isEqualTo(PdkDiagnosticCatalog.LegacyFlag.EXPLICIT_TRUE);
        assertThat(definition.stopReadMethods()).isEmpty();
        var approved = """
                {"formatVersion":2,"connectorId":"fixture","artifactSha256":"%s","definitions":[
                  {"rawCode":"043","code":"EXT043","stopReadMethods":["SOURCE_STREAM_READ"]}
                ]}
                """.formatted(first.contentHash()).getBytes(StandardCharsets.UTF_8);
        var streamOnly = PdkDiagnosticCatalog.readLegacy("fixture", first, new ByteArrayInputStream(approved)).definition("043");
        assertThat(streamOnly.stopReadMethods()).containsExactly(io.tapdata.pdk.apis.functions.PDKMethod.SOURCE_STREAM_READ);
        assertThat(associated.resolve("043", Map.of(), List.of(), Locale.ENGLISH).orElseThrow().message()).isNull();

        assertThatThrownBy(() -> PdkDiagnosticCatalog.readLegacy("other", first, new ByteArrayInputStream(data)))
                .isInstanceOf(IllegalArgumentException.class);
        var wrongArtifact = new ConnectorRef(other.classpath(), other.className(), null, null, null,
                first.contentHash(), false);
        assertThat(PdkDiagnosticCatalog.readLegacy("fixture", wrongArtifact, new ByteArrayInputStream(data))
                .definition("043")).isNull();
    }

    @Test
    void aReadDenialRequiresCodeSourceAndDeclaredOperation(@TempDir Path temp) throws Exception {
        var path = SyntheticJar.compileToJar(temp, "isolated.Refused", """
                package isolated;
                public class Refused extends java.io.IOException {}
                """);
        String hash;
        try (var input = Files.newInputStream(path)) { hash = ContentHash.of(input); }
        var ref = new ConnectorRef(List.of(path), "isolated.Refused", null, null, null, hash, false);
        byte[] metadata = """
                {"formatVersion":2,"connectorId":"fixture","artifactSha256":"%s","definitions":[
                  {"rawCode":"043","code":"EXT043","recoverable":"DEFAULT_FALSE"},
                  {"rawCode":"044","code":"EXT044","recoverable":"EXPLICIT_FALSE","stopReadMethods":["SOURCE_STREAM_READ"]}
                ]}
                """.formatted(hash).getBytes(StandardCharsets.UTF_8);
        var catalog = PdkDiagnosticCatalog.readLegacy("fixture", ref, new ByteArrayInputStream(metadata));
        try (var loader = new URLClassLoader(new java.net.URL[]{path.toUri().toURL()}, null)) {
            var driverType = loader.loadClass("isolated.Refused");
            var actual = (Throwable) driverType.getConstructor().newInstance();
            var qualified = new io.tapdata.exception.TapCodeException("044", "refused", actual);
            var sameNumber = new io.tapdata.exception.TapCodeException("044", "refused", new java.io.IOException());
            var defaultFalse = new io.tapdata.exception.TapCodeException("043", "refused", actual);
            var diagnostic = new PdkRuntimeDiagnostic(catalog, List.of(), null, true, loader);
            var stream = io.tapdata.pdk.apis.functions.PDKMethod.SOURCE_STREAM_READ;
            var snapshot = io.tapdata.pdk.apis.functions.PDKMethod.SOURCE_BATCH_READ;
            assertThat(diagnostic.permanentReadDenial(stream, new RuntimeException(qualified))).isTrue();
            assertThat(diagnostic.permanentReadDenial(snapshot, qualified)).isFalse();
            assertThat(diagnostic.permanentReadDenial(stream, sameNumber)).isFalse();
            assertThat(diagnostic.permanentReadDenial(stream, defaultFalse)).isFalse();
            assertThat(diagnostic.capture(qualified)).containsEntry("originalCode", "044")
                    .containsEntry("code", "EXT044").containsEntry("artifactSha256", hash);
            assertThat(diagnostic.capture(sameNumber)).containsEntry("code", "044")
                    .containsEntry("definitionStatus", "unverified").doesNotContainKey("artifactSha256");
        }
    }

    @Test
    void reusesTheCatalogOnlyForTheSameConnectorAndArtifact(@TempDir Path temp) throws Exception {
        var first = jar(temp.resolve("first.jar"), export("fixture", List.of(First.class)));
        var replacement = jar(temp.resolve("replacement.jar"), export("fixture", List.of(Second.class)));
        var cache = new PdkDiagnosticCatalog.Cache();

        var original = cache.resolve("fixture", first);
        assertThat(cache.resolve("fixture", first)).isSameAs(original);
        assertThat(cache.resolve("other", first).definition("EXAMPLE043001")).isNull();
        var revised = cache.resolve("fixture", replacement);
        assertThat(revised).isNotSameAs(original);
        assertThat(revised.definition("EXAMPLE043001").text(Locale.ENGLISH).get("message")).startsWith("Another");
    }

    @Test
    void rejectsRepeatedKeysAndRepeatedFullCodesInSuppliedCatalogs() {
        String row = "{\"rawCode\":\"0043\",\"code\":\"EXT0043\",\"en\":{\"message\":\"Reason\"}}";
        String repeatedCode = "{\"formatVersion\":1,\"connectorId\":\"fixture\",\"definitions\":[" + row + "," + row + "]}";
        byte[] repeatedCodeBytes = repeatedCode.getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> PdkDiagnosticCatalog.read("fixture", repeatedCodeBytes))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("repeated full");
        String repeatedKey = "{\"formatVersion\":2,\"formatVersion\":1,\"connectorId\":\"fixture\",\"definitions\":[]}";
        byte[] repeatedKeyBytes = repeatedKey.getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> PdkDiagnosticCatalog.read("fixture", repeatedKeyBytes))
                .isInstanceOf(IOException.class);
    }

    @Test
    void capsExpansionWithoutRejectingACompressibleCatalog(@TempDir Path temp) throws Exception {
        String resource = """
                {"formatVersion":1,"connectorId":"fixture","definitions":[
                  {"rawCode":"043","code":"EXT043","en":{"message":"Reason"}}
                ]}
                """;
        var bounded = jar(temp.resolve("bounded.jar"), (resource + " ".repeat(128 * 1024)).getBytes(StandardCharsets.UTF_8));
        var oversized = jar(temp.resolve("oversized.jar"), (resource + " ".repeat(256 * 1024)).getBytes(StandardCharsets.UTF_8));

        assertThat(PdkDiagnosticCatalog.load("fixture", bounded).definition("043")).isNotNull();
        assertThat(PdkDiagnosticCatalog.load("fixture", oversized).definition("043")).isNull();
    }

    @Test
    void resolvesArgumentsAndFallsBackThroughAvailableLocaleMaps() throws Exception {
        byte[] resource = """
                {"formatVersion":1,"connectorId":"fixture","definitions":[
                  {"rawCode":"043","code":"EXT043","en":{"message":"Login failed","dynamic":"Account {} on {}"},
                   "zh-CN":{"message":"Simplified"},"zh-TW":{}},
                  {"rawCode":"044","code":"EXT044","en":{"dynamic":"Account {}"}},
                  {"rawCode":"045","code":"EXT045","en":{"message":"English"},"zh-TW":{"message":"Traditional"}}
                ]}
                """.getBytes(StandardCharsets.UTF_8);
        var catalog = PdkDiagnosticCatalog.read("fixture", resource);

        assertThat(catalog.resolve("043", Map.of(), List.of("user", "server"), Locale.ENGLISH).orElseThrow().message())
                .isEqualTo("Login failed\nAccount user on server");
        assertThat(catalog.resolve("EXT043", Map.of(), List.of("user"), Locale.ENGLISH).orElseThrow().message())
                .isEqualTo("Login failed");
        assertThat(catalog.resolve("043", Map.of(), List.of("user", "server", "extra"), Locale.ENGLISH).orElseThrow().message())
                .isEqualTo("Login failed");
        assertThat(catalog.resolve("043", Map.of("account", "user"), List.of(), Locale.ENGLISH)).isEmpty();
        assertThat(catalog.resolve("043", Map.of(), List.of(), Locale.TAIWAN).orElseThrow().message()).isEqualTo("Simplified");
        assertThat(catalog.resolve("044", Map.of(), List.of("user"), Locale.CHINA).orElseThrow().message()).isEqualTo("Account user");
        assertThat(catalog.resolve("045", Map.of(), List.of(), Locale.forLanguageTag("zh-Hant")).orElseThrow().message())
                .isEqualTo("Traditional");
    }

    @Test
    void anAmbiguousRawCodeDoesNotBorrowAnotherDefinition() throws Exception {
        byte[] resource = """
                {"formatVersion":1,"connectorId":"fixture","definitions":[
                  {"rawCode":"043","code":"EXT043","en":{"message":"First"}},
                  {"rawCode":"043","code":"OTHER043","en":{"message":"Second"}},
                  {"rawCode":"EXT043","code":"OUTEREXT043","en":{"message":"Third"}}
                ]}
                """.getBytes(StandardCharsets.UTF_8);
        var catalog = PdkDiagnosticCatalog.read("fixture", resource);

        assertThat(catalog.definition("043")).isNull();
        assertThat(catalog.definition("EXT043")).isNull();
        assertThat(catalog.definition("OTHER043").text(Locale.ENGLISH)).containsEntry("message", "Second");
        assertThat(catalog.definition("OUTEREXT043").text(Locale.ENGLISH)).containsEntry("message", "Third");
    }

    @Test
    void anAmbiguousRawCodeCannotResolveThroughTheFullCodeIndex() throws Exception {
        var resource = """
                {"formatVersion":1,"connectorId":"fixture","definitions":[
                  {"rawCode":"043","code":"EXT043","en":{"message":"First"}},
                  {"rawCode":"EXT043","code":"ALTEXT043","en":{"message":"Second"}},
                  {"rawCode":"EXT043","code":"OTHEREXT043","en":{"message":"Third"}}
                ]}
                """.getBytes(StandardCharsets.UTF_8);
        var catalog = PdkDiagnosticCatalog.read("fixture", resource);

        assertThat(catalog.definition("EXT043")).isNull();
        assertThat(catalog.resolve("EXT043", Map.of(), List.of(), Locale.ENGLISH)).isEmpty();
        assertThat(catalog.definition("043").text(Locale.ENGLISH)).containsEntry("message", "First");
        assertThat(catalog.definition("ALTEXT043").text(Locale.ENGLISH)).containsEntry("message", "Second");
    }

    @Test
    void capturesExplicitCommonCausesAndKeepsSuppressedFailuresOutOfTheirArray() throws Exception {
        var outer = new TapTestItemException();
        var group = new io.tapdata.entity.error.CoreException("Common failure");
        group.coreException(new io.tapdata.entity.error.CoreException("First failure"));
        group.coreException(new io.tapdata.entity.error.CoreException("Second failure"));
        group.addSuppressed(new IllegalStateException("Cleanup diagnostic"));
        outer.initCause(group);
        var catalog = PdkDiagnosticCatalog.read("fixture", export("fixture", List.of(First.class)));
        var result = PdkConnectionDiagnostic.capture(outer, "Failed", null, null, catalog, Locale.ENGLISH);
        var captured = (Map<?, ?>) result.get("cause");
        assertThat(captured.containsKey("cause")).isFalse();
        assertThat((String) captured.get("stackTrace")).contains("Cleanup diagnostic");
        assertThat((List<?>) captured.get("causes")).hasSize(2);
        assertThat(captured.get("causes").toString()).contains("First failure", "Second failure").doesNotContain("Cleanup diagnostic");
    }

    @Test
    void aBrokenSecondaryGetterKeepsThePrimaryDiagnostic() throws Exception {
        var outer = new TapTestItemException() {
            @Override
            public String getStack() {
                throw new IllegalStateException("secondary getter failure");
            }
        };
        var catalog = PdkDiagnosticCatalog.read("fixture", export("fixture", List.of(First.class)));

        var result = PdkConnectionDiagnostic.capture(outer, "Connection refused", null, "driver-state",
                catalog, Locale.ENGLISH);

        assertThat(result).containsEntry("code", "driver-state").containsEntry("definitionStatus", "unverified")
                .containsEntry("message", "Connection refused").doesNotContainKey("stackTrace");
    }

    @Test
    void exportFromExplicitArtifactWhenRequested() throws Exception {
        String artifact = System.getProperty("tapstate.diagnostics.export.artifact");
        String classes = System.getProperty("tapstate.diagnostics.export.classes");
        String id = System.getProperty("tapstate.diagnostics.export.connector");
        String output = System.getProperty("tapstate.diagnostics.export.output");
        if (artifact == null && classes == null && id == null && output == null) return;
        assertThat(artifact).isNotBlank();
        assertThat(classes).isNotBlank();
        assertThat(id).isNotBlank();
        assertThat(output).isNotBlank();
        Path path = Path.of(artifact).toRealPath();
        var source = path.toUri().toURL();
        try (var loader = new URLClassLoader(new java.net.URL[]{source}, getClass().getClassLoader())) {
            List<Class<?>> types = new ArrayList<>();
            for (String name : classes.split(",")) {
                Class<?> type = Class.forName(name.trim(), false, loader);
                assertThat(type.getProtectionDomain().getCodeSource().getLocation()).isEqualTo(source);
                types.add(type);
            }
            byte[] result;
            if (Boolean.getBoolean("tapstate.diagnostics.export.legacy")) {
                try (var archive = new JarFile(path.toFile()); var input = Files.newInputStream(path)) {
                    String hash = ContentHash.of(input);
                    result = export(id, types, archive, hash);
                    var ref = new ConnectorRef(List.of(path), types.getFirst().getName(), null, null, null, hash, false);
                    assertThat(PdkDiagnosticCatalog.readLegacy(id, ref, new ByteArrayInputStream(result)).artifactSha256())
                            .isEqualTo(hash);
                }
            } else {
                result = export(id, types);
                PdkDiagnosticCatalog.read(id, result);
            }
            Files.write(Path.of(output), result);
        }
    }

    private static byte[] export(String connector, List<Class<?>> types) throws Exception {
        return export(connector, types, null, null);
    }

    private static byte[] export(String connector, List<Class<?>> types, JarFile archive, String hash) throws Exception {
        Map<String, Map<String, Object>> entries = new TreeMap<>();
        for (var type : types) {
            if (type.getDeclaredAnnotation(TapExClass.class) == null) {
                throw new IllegalArgumentException("missing explicit PDK diagnostic module");
            }
            var flags = archive == null ? Optional.<Map<String, Map<String, Boolean>>>empty() : explicitFlags(archive, type);
            for (var field : type.getDeclaredFields()) {
                var annotation = field.getAnnotation(TapExCode.class);
                if (annotation == null) continue;
                if (!Modifier.isStatic(field.getModifiers()) || !Modifier.isFinal(field.getModifiers())
                        || field.getType() != String.class || !field.trySetAccessible()) {
                    throw new IllegalArgumentException("PDK diagnostic code must be a static final string");
                }
                String raw = (String) field.get(null);
                String code = ErrorCodeEntity.create().code(raw).sourceExClass(type).fullErrorCode();
                if (code.isBlank()) throw new IllegalArgumentException("PDK diagnostic code is blank");
                Map<String, Object> entry = new TreeMap<>();
                entry.put("rawCode", raw);
                entry.put("code", code);
                entry.put("en", language(annotation.describe(), annotation.solution(), annotation.dynamicDescription()));
                var simplified = language(annotation.describeCN(), annotation.solutionCN(), annotation.dynamicDescriptionCN());
                if (!simplified.isEmpty()) entry.put("zh-CN", simplified);
                if (archive != null) {
                    entry.put("recoverable", legacyFlag(flags, field.getName(), "recoverable").name());
                    entry.put("skippable", legacyFlag(flags, field.getName(), "skippable").name());
                }
                if (entries.putIfAbsent(code, entry) != null) {
                    throw new IllegalArgumentException("repeated full code " + code);
                }
            }
        }
        Map<String, Object> result = new TreeMap<>();
        result.put("formatVersion", archive == null ? 1 : 2);
        if (archive != null) result.put("artifactSha256", hash);
        result.put("connectorId", connector);
        result.put("definitions", List.copyOf(entries.values()));
        return JsonWriter.write(result).getBytes(StandardCharsets.UTF_8);
    }

    private static Optional<Map<String, Map<String, Boolean>>> explicitFlags(JarFile archive, Class<?> type) {
        var entry = archive.getJarEntry(type.getName().replace('.', '/') + ".class");
        if (entry == null || entry.isDirectory()) return Optional.empty();
        Map<String, Map<String, Boolean>> fields = new HashMap<>();
        try (var input = archive.getInputStream(entry)) {
            new ClassReader(input).accept(new ClassVisitor(Opcodes.ASM9) {
                @Override public FieldVisitor visitField(int access, String name, String descriptor, String signature, Object value) {
                    return new FieldVisitor(Opcodes.ASM9) {
                        @Override public AnnotationVisitor visitAnnotation(String descriptor, boolean visible) {
                            if (!visible || !Type.getDescriptor(TapExCode.class).equals(descriptor)) return null;
                            Map<String, Boolean> explicit = new HashMap<>();
                            fields.put(name, explicit);
                            return new AnnotationVisitor(Opcodes.ASM9) {
                                @Override public void visit(String key, Object value) {
                                    if (value instanceof Boolean flag) explicit.put(key, flag);
                                }
                            };
                        }
                    };
                }
            }, ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
        } catch (IOException | IllegalArgumentException unavailable) {
            return Optional.empty();
        }
        return Optional.of(fields);
    }

    private static PdkDiagnosticCatalog.LegacyFlag legacyFlag(Optional<Map<String, Map<String, Boolean>>> fields,
            String field, String name) {
        if (fields.isEmpty()) return PdkDiagnosticCatalog.LegacyFlag.UNKNOWN;
        var explicit = fields.orElseThrow().get(field);
        if (explicit == null) return PdkDiagnosticCatalog.LegacyFlag.MISSING;
        var flag = explicit.get(name);
        if (flag != null) return flag ? PdkDiagnosticCatalog.LegacyFlag.EXPLICIT_TRUE : PdkDiagnosticCatalog.LegacyFlag.EXPLICIT_FALSE;
        Object fallback;
        try {
            fallback = TapExCode.class.getDeclaredMethod(name).getDefaultValue();
        } catch (ReflectiveOperationException | RuntimeException unavailable) {
            return PdkDiagnosticCatalog.LegacyFlag.UNKNOWN;
        }
        if (!(fallback instanceof Boolean value)) return PdkDiagnosticCatalog.LegacyFlag.UNKNOWN;
        return value ? PdkDiagnosticCatalog.LegacyFlag.DEFAULT_TRUE : PdkDiagnosticCatalog.LegacyFlag.DEFAULT_FALSE;
    }

    private static Map<String, String> language(String message, String solution, String dynamic) {
        Map<String, String> text = new TreeMap<>();
        if (!message.isBlank()) text.put("message", message);
        if (!solution.isBlank()) text.put("solution", solution);
        if (!dynamic.isBlank()) text.put("dynamic", dynamic);
        return text;
    }

    private static ConnectorRef jar(Path path, byte[] data) throws Exception {
        try (var jar = new JarOutputStream(Files.newOutputStream(path))) {
            jar.putNextEntry(new JarEntry(PdkDiagnosticCatalog.RESOURCE));
            jar.write(data);
            jar.closeEntry();
        }
        try (var input = Files.newInputStream(path)) {
            return new ConnectorRef(List.of(path), "fixture.Provider", null, null, null, ContentHash.of(input), false);
        }
    }
}
