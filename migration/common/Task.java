import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;

/** A worker owns a disposable Solr home. Never use the source PVC as a core home. */
final class Task implements AutoCloseable {
    static final ObjectMapper JSON = new ObjectMapper();
    final JsonNode job;
    final String action, key, prefix;
    final int dimensions;
    final boolean nested, primitiveArrays;
    final Path work;
    final String configHash;
    final CoreContainer container;
    final long start = System.nanoTime();
    final Set<String> skip = new HashSet<>(Set.of("_version_", "_root_", "_nest_path_", "_nest_parent_"));

    Task(String file, boolean source, Collection<String> cores) throws Exception {
        job = JSON.readTree(Path.of(file).toFile());
        String actual = SolrCore.class.getPackage().getSpecificationVersion();
        String expected = str(source ? "sourceVersion" : "targetVersion");
        if (!expected.equals(actual))
            throw new IllegalStateException("Expected Solr " + expected + ", worker loaded " + actual);
        nested = switch (str("transform")) {
            case "identity" -> false;
            case "flat_to_nested" -> true;
            default -> throw new IllegalArgumentException("Unknown transform");
        };
        primitiveArrays = supportsArrays(str("sourceVersion")) && supportsArrays(str("targetVersion"));
        action = str("action");
        key = str("key");
        prefix = str("prefix");
        dimensions = num("dimensions");
        work = Path.of(str("work"));
        for (JsonNode field : job.required("derived")) skip.add(field.asText());
        Path home = Path.of(source ? "source" : "target").toAbsolutePath();
        Files.createDirectory(home);
        Files.writeString(home.resolve("solr.xml"), "<solr/>");
        Path config = work.resolve(source ? "source/conf" : "target/conf");
        configHash = hashTree(config);
        for (String name : cores) {
            Path core = Files.createDirectory(home.resolve(name));
            copy(config, core.resolve("conf"));
            Files.writeString(core.resolve("core.properties"), "name=" + name + "\n");
        }
        container = CoreContainer.createAndLoad(home);
        if (!container.getCoreInitFailures().isEmpty())
            throw new IllegalStateException("Cannot load configset " + container.getCoreInitFailures());
    }

    static void copy(Path from, Path to) throws IOException {
        try (var paths = Files.walk(from)) {
            for (Path p : (Iterable<Path>)paths::iterator) {
                Path dest = to.resolve(from.relativize(p));
                if (Files.isDirectory(p)) Files.createDirectories(dest);
                else Files.copy(p, dest);
            }
        }
    }

    SolrCore core(String name) {
        return Objects.requireNonNull(container.getCore(name), "Missing core " + name);
    }
    String str(String key) { return job.required(key).asText(); }
    int num(String key) { return job.required(key).asInt(); }

    private static boolean supportsArrays(String version) {
        return version.startsWith("10.") || Integer.parseInt(version.split("[.]")[1]) >= 9;
    }

    // Primitive float[] support in JavaBin arrived in Solr 9.9.
    Object vector(float[] values) {
        if (primitiveArrays) return values.clone();
        var list = new ArrayList<Float>(values.length);
        for (float value : values) list.add(value);
        return list;
    }

    int slot(String field) {
        if (!nested) return -1;
        if (!field.startsWith(prefix)) return -1;
        String suffix = field.substring(prefix.length());
        if (suffix.isEmpty() || !suffix.chars().allMatch(Character::isDigit)) return -1;
        int n = Integer.parseInt(suffix);
        if (!suffix.equals(Integer.toString(n)) || n >= num("slots"))
            throw new IllegalArgumentException("Unexpected vector field " + field);
        return n;
    }

    void finish(Map<String,Object> result) throws Exception {
        result.put("seconds", (System.nanoTime() - start) / 1e9);
        String json = JSON.writeValueAsString(result);
        System.err.println("MIGRATION_RESULT " + json);
        Files.writeString(Path.of(str("result")), json);
    }

    static String hashTree(Path path) throws Exception {
        var hash = MessageDigest.getInstance("SHA-256");
        try (var files = Files.walk(path)) {
            for (var file : files.filter(Files::isRegularFile).sorted().toList()) {
                hash.update(path.relativize(file).toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                hash.update((byte)0);
                hash.update(HexFormat.of().parseHex(sha256(file)));
            }
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    static String sha256(Path file) throws Exception {
        var hash = MessageDigest.getInstance("SHA-256");
        try (var stream = Files.newInputStream(file)) {
            stream.transferTo(new java.security.DigestOutputStream(OutputStream.nullOutputStream(), hash));
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    public void close() { container.shutdown(); }
}
