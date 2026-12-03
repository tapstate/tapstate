import com.sun.source.tree.ClassTree;
import com.sun.source.tree.IdentifierTree;
import com.sun.source.tree.ImportTree;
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

    record Method(String name, boolean test, Set<String> dependencies) {}

    public static void main(String[] args) throws Exception {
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
            var unmatched = new TreeSet<>(changed);
            var seeds = new TreeSet<String>();
            var methods = new ArrayList<Method>();
            var dirtyImports = new TreeSet<String>();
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
                    methods.add(new Method(methodName, annotations.stream().anyMatch(TESTS::contains), dependencies));
                    if (touched && (methodName.equals("<init>") || annotations.stream().anyMatch(LIFECYCLE::contains))) {
                        unmatched.addAll(changed);
                    } else if (touched) {
                        seeds.add(methodName);
                    }
                } else if (member instanceof ClassTree nested) {
                    var annotations = annotationNames(nested.getModifiers().getAnnotations());
                    if (annotations.stream().anyMatch(SUITE_STRUCTURE::contains)) unmatched.addAll(changed);
                    if (touched || references(nested).stream().anyMatch(dirtyImports::contains)) {
                        seeds.add(nested.getSimpleName().toString());
                    }
                } else if (touched || references(member).stream().anyMatch(dirtyImports::contains)) {
                    unmatched.addAll(changed);
                }
            }
            if (!unmatched.isEmpty() || dirtyImports.contains("*")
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
            System.out.println("seeds\t" + String.join(",", seeds));
            methods.stream().filter(Method::test).map(Method::name).distinct().sorted()
                    .forEach(method -> System.out.println("test\t" + method + "\t" + impacted.contains(method)));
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

    private static String name(String qualified) {
        return qualified.substring(qualified.lastIndexOf('.') + 1);
    }
}
