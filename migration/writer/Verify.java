import java.io.*;
import java.util.*;
import org.apache.lucene.index.*;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.schema.IndexSchema;

final class Verify {
    static void index(Task task, Mapping mapping, String dest, DirectoryReader index, IndexSchema schema,
                      Audit audit) throws Exception {
        if (index.hasDeletions()) throw new IOException("Unexpected deletes in offline output");
        var terms = MultiTerms.getTerms(index, task.key);
        if (terms != null) {
            var it = terms.iterator();
            while (it.next() != null) if (it.docFreq() != 1) throw new IOException("Duplicate unique key");
        }
        for (var context : index.leaves()) {
            var leaf = context.reader();
            var fields = new Fields(leaf, schema, task, false);
            var versions = DocValues.getNumeric(leaf, "_version_");
            if (!task.nested) {
                for (int i = 0; i < leaf.maxDoc(); i++) {
                    if (!versions.advanceExact(i) || versions.longValue() <= 0)
                        throw new IOException("Missing version metadata");
                    mapping.verifyTree(dest, fields.read(i), List.of(), audit);
                }
                continue;
            }
            var path = DocValues.getSorted(leaf, "_nest_path_");
            var roots = DocValues.getSorted(leaf, "_root_");
            var field = leaf.getFieldInfos().fieldInfo(Mapping.VECTOR);
            var vectors = field == null ? null : VectorCursor.open(leaf, field);
            var it = vectors == null ? null : vectors.docs();
            var children = new ArrayList<Map<String,Object>>();
            String owner = null;
            long version = 0;
            for (int i = 0; i < leaf.maxDoc(); ++i) {
                var row = fields.read(i);
                if (!roots.advanceExact(i) || !versions.advanceExact(i) || versions.longValue() <= 0)
                    throw new IOException("Missing root/version metadata");
                String id = roots.lookupOrd(roots.ordValue()).utf8ToString();
                if (owner != null && (!owner.equals(id) || version != versions.longValue()))
                    throw new IOException("Broken block " + owner);
                if (path.advanceExact(i)) {
                    if (!path.lookupOrd(path.ordValue()).utf8ToString().equals("/vectors#" + children.size()))
                        throw new IOException("Unexpected child path");
                    owner = id;
                    version = versions.longValue();
                    if (it == null || it.nextDoc() != i ||
                        !Arrays.equals(vectors.value(), Mapping.floats(row.get(Mapping.VECTOR))))
                        throw new IOException("Stored/indexed vector mismatch: " + id);
                    children.add(row);
                } else {
                    if (!id.equals(row.get(task.key))) throw new IOException("Root ID mismatch");
                    mapping.verifyTree(dest, row, children, audit);
                    children.clear();
                    owner = null;
                }
            }
            if (!children.isEmpty() || (it != null && it.nextDoc() != Integer.MAX_VALUE))
                throw new IOException("Orphaned children or vectors");
        }
    }

    private static Map<String,Object> original(Task task, IndexSchema schema, SolrDocument doc) {
        var row = new TreeMap<String,Object>();
        doc.forEach((name, value) -> {
            if ((!task.nested || !name.equals(Mapping.CHILDREN)) && !task.skip.contains(name)
                    && !schema.isCopyFieldTarget(schema.getField(name)))
                row.put(name, value instanceof float[] v ? Fields.floats(v) : value);
        });
        return row;
    }

    static void remote(Task task, Mapping mapping, String dest, SolrClient client, String core,
                       IndexSchema schema, Audit audit) throws Exception {
        var params = new ModifiableSolrParams();
        if (task.nested) params.set("fq", "-_nest_path_:*");
        params.set("q", "*:*").set("distrib", false)
            .set("fl", task.str("projection") + (task.nested ? ",[child limit=-1]" : ""))
            .set("sort", task.key + " asc")
            .set("rows", 256);
        String cursor = "*";
        while (true) {
            params.set("cursorMark", cursor);
            var page = client.query(core, params);
            if (page.getNextCursorMark() == null || Boolean.parseBoolean(
                    String.valueOf(page.getResponseHeader().get("partialResults"))))
                throw new IOException("Incomplete verification page");
            for (var doc : page.getResults()) {
                var children = new ArrayList<Map<String,Object>>();
                var values = task.nested ? doc.getFieldValues(Mapping.CHILDREN) : null;
                if (values != null) for (Object child : values)
                    children.add(original(task, schema, (SolrDocument)child));
                mapping.verifyTree(dest, original(task, schema, doc), children, audit);
            }
            if (cursor.equals(page.getNextCursorMark())) break;
            cursor = page.getNextCursorMark();
        }
    }
}
