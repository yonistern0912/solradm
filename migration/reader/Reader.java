import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import org.apache.lucene.index.*;
import org.apache.lucene.store.FSDirectory;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.schema.IndexSchema;

/** Committed Lucene index reader. A missing terminal frame always invalidates the result. */
public final class Reader {
    private record Vector(String field, VectorCursor values) {}
    private final LongAdder parents = new LongAdder(), vectors = new LongAdder();
    private final long[] histogram;
    private final Task task;
    private final IndexSchema schema;
    private final DataOutputStream out;

    private Reader(Task task, IndexSchema schema, DataOutputStream out) {
        this.task = task;
        this.schema = schema;
        this.out = out;
        histogram = new long[task.num("slots") + 1];
    }

    private void scan(LeafReader leaf, int from, int until) throws Exception {
        var fields = new Fields(leaf, schema, task, true);
        var live = leaf.getLiveDocs();
        var heap = new PriorityQueue<Vector>(Comparator.comparingInt(v -> v.values().docs().docID()));
        for (FieldInfo field : leaf.getFieldInfos()) {
            if (task.slot(field.name) < 0) continue;
            var it = VectorCursor.open(leaf, field);
            if (it != null && it.docs().advance(from) < until) heap.add(new Vector(field.name, it));
        }
        var frame = new ByteArrayOutputStream(16384);
        long[] counts = new long[histogram.length];
        for (int doc = from; doc < until; doc++) {
            if (Thread.interrupted()) throw new InterruptedException();
            boolean deleted = live != null && !live.get(doc);
            var row = deleted ? null : fields.read(doc);
            int count = 0;
            while (!heap.isEmpty() && heap.peek().values().docs().docID() == doc) {
                var vector = heap.remove();
                if (!deleted) {
                    row.put(vector.field(), task.vector(vector.values().value()));
                    count++;
                }
                if (vector.values().docs().nextDoc() < until) heap.add(vector);
            }
            if (deleted) continue;
            if (row.get(task.key) == null) throw new IOException("Missing unique key in " + leaf + "/" + doc);
            if (!task.action.equals("scan")) {
                frame.reset();
                try (var codec = new JavaBinCodec()) { codec.marshal(row, frame); }
                synchronized (out) {
                    out.writeInt(frame.size());
                    frame.writeTo(out);
                }
            }
            parents.increment();
            vectors.add(count);
            counts[count]++;
        }
        synchronized (histogram) {
            for (int i = 0; i < counts.length; i++) histogram[i] += counts[i];
        }
    }

    private void run(DirectoryReader index) throws Exception {
        String generation = index.getIndexCommit().getSegmentsFileName();
        if (!generation.equals(task.str("segments")) || index.numDocs() != task.job.required("count").asLong())
            throw new IOException("Source commit changed: " + generation + ", live=" + index.numDocs());
        String digest = Task.sha256(Path.of(task.str("index")).resolve(generation));
        if (task.job.has("commitHash") && !task.str("commitHash").equals(digest))
            throw new IOException("Source commit checksum changed");
        int part = task.num("part"), parts = task.num("parts");
        long start = (long)index.maxDoc() * part / parts, end = (long)index.maxDoc() * (part + 1) / parts;
        try (var workers = Executors.newFixedThreadPool(task.num("readers"))) {
            var futures = new ArrayList<Future<Void>>();
            for (var ctx : index.leaves()) {
                int from = (int)Math.max(0, start - ctx.docBase);
                int until = (int)Math.min(ctx.reader().maxDoc(), end - ctx.docBase);
                // Split very large segments too. Each task opens its own forward-only iterators.
                for (int offset = from; offset < until;) {
                    int begin = offset;
                    offset += Math.min(until - offset, 500_000);
                    int limit = offset;
                    futures.add(workers.submit(() -> { scan(ctx.reader(), begin, limit); return null; }));
                }
            }
            for (var future : futures) future.get();
        }
        var result = new TreeMap<String,Object>();
        result.put("parents", parents.sum());
        result.put("vectors", vectors.sum());
        result.put("histogram", histogram);
        result.put("commitHash", digest);
        result.put("sourceConfig", task.configHash);
        result.put("start", start);
        result.put("end", end);
        if (task.action.equals("scan")) task.finish(result);
        else {
            out.writeInt(-1);
            out.writeUTF(Task.JSON.writeValueAsString(result));
            out.flush();
        }
    }

    public static void main(String[] args) throws Exception {
        System.setOut(System.err); // Never mix Solr log output with the framed pipe.
        Path path = Path.of(Task.JSON.readTree(Path.of(args[0]).toFile()).required("index").asText());
        if (!Files.isDirectory(path)) throw new IOException("No source index at " + path);
        try (var out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(FileDescriptor.out), 1 << 20));
             var task = new Task(args[0], true, List.of("schema"));
             var core = task.core("schema");
             var dir = FSDirectory.open(path);
             var index = DirectoryReader.open(dir)) {
            new Reader(task, core.getLatestSchema(), out).run(index);
        }
    }
}
