import com.sun.source.tree.ClassTree;
import com.sun.source.tree.IdentifierTree;
import com.sun.source.tree.ImportTree;
import com.sun.source.tree.AnnotationTree;
import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.NewArrayTree;
import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.Tree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.TreeScanner;
import com.sun.source.util.Trees;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.ToolProvider;

/** Parses a changed test source without compiling or running it. */
class JavaTestImpact {
    private static final Set<String> TESTS = Set.of(
            "Test", "ParameterizedTest", "RepeatedTest", "TestFactory", "TestTemplate", "ArchTest");
    private static final Set<String> LIFECYCLE = Set.of(
            "Before", "After", "BeforeClass", "AfterClass", "BeforeEach", "AfterEach", "BeforeAll", "AfterAll");
    private static final Set<String> SUITE_STRUCTURE = Set.of("Nested", "Suite", "RunWith", "TestInstance");
    private static final Set<String> METHOD_METADATA = Set.of(
            "Override", "Deprecated", "SuppressWarnings", "SafeVarargs",
            "DisplayName", "Tag", "Tags", "Disabled",
            "MethodSource", "EnumSource", "ValueSource", "CsvSource", "CsvFileSource",
            "ArgumentsSource", "ArgumentsSources", "NullSource", "EmptySource", "NullAndEmptySource");

    record Method(String name, boolean test, boolean shared, Set<String> dependencies) {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1 && args.length != 3) {
            System.out.println("fallback\tProvide a current source alone or both a previous source and its changed lines.");
            return;
        }
        var changed = new TreeSet<Long>();
        try (var reader = new java.io.BufferedReader(new java.io.InputStreamReader(System.in))) {
            for (var line : reader.lines().toList()) changed.add(Long.parseLong(line));
        }
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        var compiler = ToolProvider.getSystemJavaCompiler();
        try (var files = compiler.getStandardFileManager(diagnostics, null, java.nio.charset.StandardCharsets.UTF_8)) {
            var parser = (JavacTask) compiler.getTask(null, files, diagnostics,
                    List.of("-proc:none"), null, files.getJavaFileObjects(args[0]));
            var tree = parser.parse().iterator().next();
            var positions = Trees.instance(parser).getSourcePositions();
            var classes = tree.getTypeDecls().stream().filter(ClassTree.class::isInstance)
                    .map(ClassTree.class::cast).toList();
            if (diagnostics.getDiagnostics().stream().anyMatch(d -> d.getKind() == Diagnostic.Kind.ERROR)
                    || classes.size() != 1) {
                System.out.println("fallback\tUnsupported Java syntax or multiple top-level types.");
                return;
            }
            var owner = classes.get(0);
            if (args.length > 1 && previousClassBindingChanged(args[1], args[2], owner)) {
                System.out.println("fallback\tA previous shared declaration or binding requires the whole class.");
                return;
            }
            var unmatched = new TreeSet<>(changed);
            var seeds = new TreeSet<String>();
            var methods = new ArrayList<Method>();
            var sharedDependencies = new HashSet<String>();
            var dirtyImports = new TreeSet<String>();
            var unresolvedProviders = new ArrayList<String>();
            boolean classFallback = false;
            var declaredMethods = new HashSet<String>();
            owner.getMembers().stream().filter(MethodTree.class::isInstance).map(MethodTree.class::cast)
                    .forEach(method -> declaredMethods.add(method.getName().toString()));
            for (ImportTree imported : tree.getImports()) {
                if (consume(tree, positions, imported, changed, unmatched)) {
                    dirtyImports.add(name(imported.getQualifiedIdentifier().toString()));
                }
            }
            for (Tree member : owner.getMembers()) {
                boolean touched = consume(tree, positions, member, changed, unmatched);
                if (member instanceof MethodTree method) {
                    var annotations = annotationNames(method.getModifiers().getAnnotations());
                    String methodName = method.getName().toString();
                    var dependencies = references(method);
                    var providers = methodSources(method, unresolvedProviders);
                    providers.stream().filter(provider -> !declaredMethods.contains(provider))
                            .forEach(unresolvedProviders::add);
                    dependencies.addAll(providers);
                    boolean shared = needsClassScope(method, annotations);
                    methods.add(new Method(methodName, annotations.stream().anyMatch(TESTS::contains), shared, dependencies));
                    if (touched && shared) {
                        classFallback = true;
                    } else if (touched) {
                        seeds.add(methodName);
                    }
                } else if (member instanceof ClassTree nested) {
                    var annotations = annotationNames(nested.getModifiers().getAnnotations());
                    var dependencies = references(nested);
                    sharedDependencies.addAll(dependencies);
                    if (annotations.stream().anyMatch(SUITE_STRUCTURE::contains)) classFallback = true;
                    if (touched || dependencies.stream().anyMatch(dirtyImports::contains)) {
                        seeds.add(nested.getSimpleName().toString());
                    }
                } else {
                    var dependencies = references(member);
                    sharedDependencies.addAll(dependencies);
                    if (touched || dependencies.stream().anyMatch(dirtyImports::contains)) classFallback = true;
                }
            }
            if (!unresolvedProviders.isEmpty()) {
                System.out.println("fallback\tExternal or unresolved parameter providers require the whole class: "
                        + String.join(",", unresolvedProviders));
                return;
            }
            if (classFallback || !unmatched.isEmpty() || dirtyImports.contains("*")
                    || annotationNames(owner.getModifiers().getAnnotations()).stream().anyMatch(SUITE_STRUCTURE::contains)) {
                System.out.println("fallback\tA shared declaration, lifecycle, or unresolved source line requires the whole class.");
                return;
            }
            for (var method : methods) {
                if (method.dependencies().stream().anyMatch(dirtyImports::contains)) seeds.add(method.name());
            }
            var impacted = new TreeSet<>(seeds);
            int previous;
            do {
                previous = impacted.size();
                for (var method : methods) {
                    if (method.dependencies().stream().anyMatch(impacted::contains)) impacted.add(method.name());
                }
            } while (impacted.size() != previous);
            if (methods.stream().anyMatch(method -> method.shared() && impacted.contains(method.name()))) {
                System.out.println("fallback\tA changed dependency reaches a lifecycle or constructor declaration.");
                return;
            }
            if (sharedDependencies.stream().anyMatch(impacted::contains)) {
                System.out.println("fallback\tA changed dependency reaches a shared initializer or nested helper.");
                return;
            }
            System.out.println("seeds\t" + String.join(",", seeds));
            methods.stream().filter(Method::test).map(Method::name).distinct().sorted()
                    .forEach(method -> System.out.println("test\t" + method + "\t" + impacted.contains(method)));
        }
    }

    private static boolean needsClassScope(MethodTree method, Set<String> annotations) {
        return method.getName().contentEquals("<init>") || annotations.stream().anyMatch(annotation ->
                LIFECYCLE.contains(annotation) || (!TESTS.contains(annotation) && !METHOD_METADATA.contains(annotation)));
    }

    private static String methodBinding(MethodTree method) {
        var parameters = method.getParameters().stream().map(parameter -> parameter.getType().toString()).toList();
        return method.getModifiers().getFlags() + " " + method.getTypeParameters() + " "
                + method.getReturnType() + " " + method.getName() + parameters;
    }

    private static boolean previousClassBindingChanged(String path, String changedLines, ClassTree current) throws Exception {
        var changed = new TreeSet<Long>();
        if (!changedLines.isEmpty()) {
            for (String line : changedLines.split(",")) changed.add(Long.parseLong(line));
        }
        var currentBindings = new HashSet<String>();
        current.getMembers().stream().filter(MethodTree.class::isInstance).map(MethodTree.class::cast)
                .forEach(method -> currentBindings.add(methodBinding(method)));
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        var compiler = ToolProvider.getSystemJavaCompiler();
        try (var files = compiler.getStandardFileManager(diagnostics, null, java.nio.charset.StandardCharsets.UTF_8)) {
            var parser = (JavacTask) compiler.getTask(null, files, diagnostics,
                    List.of("-proc:none"), null, files.getJavaFileObjects(path));
            var tree = parser.parse().iterator().next();
            var positions = Trees.instance(parser).getSourcePositions();
            var classes = tree.getTypeDecls().stream().filter(ClassTree.class::isInstance)
                    .map(ClassTree.class::cast).toList();
            if (diagnostics.getDiagnostics().stream().anyMatch(d -> d.getKind() == Diagnostic.Kind.ERROR)
                    || classes.size() != 1) return true;
            var unmatched = new TreeSet<>(changed);
            // Import removal can rebind unchanged references to another import.
            for (ImportTree imported : tree.getImports()) {
                if (consume(tree, positions, imported, changed, unmatched)) return true;
            }
            for (Tree member : classes.get(0).getMembers()) {
                if (!consume(tree, positions, member, changed, unmatched)) continue;
                if (!(member instanceof MethodTree method)
                        || needsClassScope(method, annotationNames(method.getModifiers().getAnnotations()))
                        || !currentBindings.contains(methodBinding(method))) return true;
            }
            return false;
        }
    }

    private static boolean consume(com.sun.source.tree.CompilationUnitTree tree,
            com.sun.source.util.SourcePositions positions, Tree node, TreeSet<Long> changed, Set<Long> unmatched) {
        long start = positions.getStartPosition(tree, node);
        long end = positions.getEndPosition(tree, node);
        if (start < 0 || end <= start) return false;
        var touched = changed.subSet(tree.getLineMap().getLineNumber(start), true,
                tree.getLineMap().getLineNumber(end - 1), true);
        unmatched.removeAll(touched);
        return !touched.isEmpty();
    }

    private static Set<String> annotationNames(List<? extends com.sun.source.tree.AnnotationTree> annotations) {
        var names = new HashSet<String>();
        annotations.forEach(annotation -> names.add(name(annotation.getAnnotationType().toString())));
        return names;
    }

    private static Set<String> references(Tree node) {
        var names = new HashSet<String>();
        new TreeScanner<Void, Void>() {
            @Override public Void visitIdentifier(IdentifierTree tree, Void unused) {
                names.add(tree.getName().toString());
                return super.visitIdentifier(tree, unused);
            }

            @Override public Void visitMemberSelect(MemberSelectTree tree, Void unused) {
                names.add(tree.getIdentifier().toString());
                return super.visitMemberSelect(tree, unused);
            }

            @Override public Void visitMemberReference(MemberReferenceTree tree, Void unused) {
                names.add(tree.getName().toString());
                return super.visitMemberReference(tree, unused);
            }
        }.scan(node, null);
        return names;
    }

    private static Set<String> methodSources(MethodTree method, List<String> unresolved) {
        var providers = new HashSet<String>();
        for (AnnotationTree annotation : method.getModifiers().getAnnotations()) {
            String type = name(annotation.getAnnotationType().toString());
            if (Set.of("ArgumentsSource", "ArgumentsSources", "FieldSource").contains(type)) {
                unresolved.add(type);
            }
            if (!type.equals("MethodSource")) continue;
            if (annotation.getArguments().isEmpty()) {
                providers.add(method.getName().toString());
                continue;
            }
            for (Tree argument : annotation.getArguments()) {
                Tree value = argument instanceof AssignmentTree assignment ? assignment.getExpression() : argument;
                List<? extends Tree> values = value instanceof NewArrayTree array
                        ? array.getInitializers() : List.of(value);
                if (values == null) {
                    unresolved.add("MethodSource");
                    continue;
                }
                for (Tree provider : values) {
                    if (provider instanceof LiteralTree literal && literal.getValue() instanceof String source
                            && source.matches("[A-Za-z_$][\\w$]*")) {
                        providers.add(source);
                    } else {
                        unresolved.add(provider.toString());
                    }
                }
            }
        }
        return providers;
    }

    private static String name(String qualified) {
        return qualified.substring(qualified.lastIndexOf('.') + 1);
    }
}
