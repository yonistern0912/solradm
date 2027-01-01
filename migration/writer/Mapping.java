import java.io.*;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.*;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.*;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.schema.*;

/** A checksum of whole original roots, independent of Lucene's segment/order decisions. */
final class Audit {
    private final long[] sums = new long[4];
    long parents, vectors;
    private final MessageDigest digest;
    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream(16384);

    Audit() throws Exception { digest = MessageDigest.getInstance("SHA-256"); }

    void add(Map<String,Object> fields, int children) throws IOException {
        buffer.reset();
        try (var codec = new JavaBinCodec()) { codec.marshal(new TreeMap<>(fields), buffer); }
        var bytes = ByteBuffer.wrap(digest.digest(buffer.toByteArray()));
        for (int i = 0; i < 4; ++i) sums[i] += bytes.getLong();
        parents++;
        vectors += children;
    }

    Map<String,Object> result() {
        var bytes = ByteBuffer.allocate(32);
        for (long n : sums) bytes.putLong(n);
        return Map.of("parents", parents, "vectors", vectors, "checksum", HexFormat.of().formatHex(bytes.array()));
    }
}

final class Mapping {
    static final String CHILDREN = "vectors", SLOT = "vector_slot", VECTOR = "embedding";
    static final String RESERVED = "#vector#";
    private static final Set<String> NAMES = Set.of(CHILDREN, SLOT, VECTOR);
    private final DocCollection target;
    private final ModifiableSolrParams params = new ModifiableSolrParams();
    final Task task;
    final String routeField;

    Mapping(Task task, IndexSchema schema) {
        this.task = task;
        var layout = Task.JSON.convertValue(task.job.required("layout"),
            new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>() {});
        target = SolrAccess.collection(layout);
        routeField = task.job.path("layout").path("router").path("field").asText(null);
        if (!schema.getUniqueKeyField().getName().equals(task.key) || !schema.getField("_version_").hasDocValues())
            throw new IllegalArgumentException("Incompatible target unique key or _version_ field");
        if (!task.nested) return;
        var sf = schema.getField(VECTOR);
        if (!(sf.getType() instanceof DenseVectorField vector) || !sf.indexed() || !sf.stored()
                || sf.multiValued() || vector.getDimension() != task.dimensions
                || !vector.getSimilarityFunction().name().equalsIgnoreCase(task.str("similarity"))
                || !schema.getField(SLOT).stored() || !schema.getField("_root_").indexed()
                || !schema.getField("_root_").hasDocValues()
                || !schema.getField("_nest_path_").hasDocValues())
            throw new IllegalArgumentException("Incompatible nested target schema");
    }

    String route(SolrInputDocument root) {
        String id = root.getFieldValue(task.key).toString();
        var slice = target.getRouter().getTargetSlice(id, root, null, params, target);
        if (slice == null || !task.job.required("destinations").has(slice.getName()))
            throw new IllegalStateException("Unexpected route for " + id + ": " + slice);
        return slice.getName();
    }

    SolrInputDocument transform(Map<String,Object> row) {
        String id = row.get(task.key).toString();
        if (!task.nested) {
            var flat = new SolrInputDocument();
            row.forEach(flat::setField);
            return flat;
        }
        if (id.contains(RESERVED)) throw new IllegalArgumentException("Reserved ID namespace: " + id);
        var root = new SolrInputDocument();
        var children = new TreeMap<Integer,SolrInputDocument>();
        for (var entry : row.entrySet()) {
            String name = entry.getKey();
            int slot = task.slot(name);
            if (slot < 0) {
                if (NAMES.contains(name))
                    throw new IllegalArgumentException("Reserved destination field " + name);
                root.setField(name, entry.getValue());
                continue;
            }
            var v = floats(entry.getValue());
            if (v.length != task.dimensions)
                throw new IllegalArgumentException("Invalid vector " + id + "/" + name);
            for (float n : v) if (!Float.isFinite(n))
                throw new IllegalArgumentException("Non-finite vector " + id + "/" + name);
            var child = new SolrInputDocument();
            child.setField(task.key, id + RESERVED + slot);
            child.setField(SLOT, slot);
            child.setField(VECTOR, entry.getValue());
            if (routeField != null) child.setField(routeField, row.get(routeField));
            children.put(slot, child);
        }
        if (!children.isEmpty()) root.setField(CHILDREN, new ArrayList<>(children.values()));
        return root;
    }

    void verifyTree(String destination, Map<String,Object> row, List<Map<String,Object>> children, Audit audit)
            throws Exception {
        String id = row.get(task.key).toString();
        var root = new SolrInputDocument();
        root.setField(task.key, id);
        if (routeField != null) root.setField(routeField, row.get(routeField));
        if (!route(root).equals(destination)) throw new IOException("Misrouted root " + id);
        for (var child : children) {
            int slot = ((Number)child.get(SLOT)).intValue();
            if (slot < 0 || slot >= task.num("slots") || !(id + RESERVED + slot).equals(child.get(task.key))
                    || (routeField != null && !Objects.equals(row.get(routeField), child.get(routeField)))
                    || row.put(task.prefix + slot, task.vector(floats(child.get(VECTOR)))) != null)
                throw new IOException("Incorrect child ownership or slot for " + id);
        }
        audit.add(row, children.size());
    }

    static float[] floats(Object value) {
        if (value instanceof float[] v) return v;
        var list = (List<?>)value;
        float[] vector = new float[list.size()];
        for (int i = 0; i < vector.length; i++) vector[i] = ((Number)list.get(i)).floatValue();
        return vector;
    }
}
