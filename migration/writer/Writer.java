import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.*;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.update.*;

public final class Writer {
    private final Task task;
    private final Mapping mapping;
    private final Map<String,SolrCore> cores = new TreeMap<>();
    private final Map<String,SolrClient> clients = new HashMap<>();
    private final Map<String,Audit> audits = new TreeMap<>();
    private final Map<String,Path> publish = new HashMap<>();

    private Writer(Task task, Collection<String> names) throws Exception {
        this.task = task;
        for (String name : names) cores.put(name, task.core(name));
        mapping = new Mapping(task, cores.values().iterator().next().getLatestSchema());
        for (var destinations = task.job.required("destinations").fieldNames(); destinations.hasNext();) {
            String name = destinations.next();
            audits.put(name, new Audit());
            if (task.action.equals("direct") || task.action.equals("verify")) {
                var client = new HttpJdkSolrClient.Builder(task.job.get("destinations").get(name).get("base").asText());
                if (System.getenv("SOLR_TARGET_USER") != null)
                    client.withBasicAuthCredentials(System.getenv("SOLR_TARGET_USER"), System.getenv("SOLR_TARGET_PASSWORD"));
                clients.put(name, client.build());
            }
        }
    }

    private String remote(String dest) {
        return task.job.get("destinations").get(dest).get("core").asText();
    }

    private void write(String dest, List<SolrInputDocument> batch) throws Exception {
        if (task.action.equals("direct")) {
            // Replaying an uncertain batch replaces the complete root block.
            var request = new UpdateRequest();
            request.add(batch);
            if (request.process(clients.get(dest), remote(dest)).getStatus() != 0)
                throw new IOException("Rejected Solr update to " + dest);
            return;
        }
        SolrCore core = cores.get(dest);
        var response = new SolrQueryResponse();
        try (var req = new SolrQueryRequestBase(core, new ModifiableSolrParams()) {};
             var processor = core.getUpdateProcessorChain(req.getParams()).createProcessor(req, response)) {
            for (var root : batch) {
                var cmd = new AddUpdateCommand(req);
                cmd.solrDoc = root;
                cmd.overwrite = false; // disposable, disjoint output only
                processor.processAdd(cmd);
            }
            processor.finish();
            if (response.getException() != null) throw response.getException();
        }
    }

    private final class Batches implements AutoCloseable {
        final Map<String,List<SolrInputDocument>> waiting = new HashMap<>();
        final Map<String,Integer> bytes = new HashMap<>();
        final ExecutorService pool = Executors.newFixedThreadPool(task.num("writers"));
        final Queue<Future<Void>> pending = new ArrayDeque<>();

        void add(String dest, SolrInputDocument root, int size) throws Exception {
            if (bytes.getOrDefault(dest, 0) + (long)size > task.num("batch_bytes")) flush(dest);
            var batch = waiting.computeIfAbsent(dest, k -> new ArrayList<>());
            batch.add(root);
            if (bytes.merge(dest, size, Integer::sum) >= task.num("batch_bytes")
                    || batch.size() >= task.num("batch_parents")) flush(dest);
        }

        void flush(String dest) throws Exception {
            var batch = waiting.remove(dest);
            bytes.remove(dest);
            if (batch == null) return;
            if (pending.size() >= task.num("inflight")) pending.remove().get();
            pending.add(pool.submit(() -> { write(dest, batch); return null; }));
        }
        public void close() throws Exception {
            try {
                for (String dest : audits.keySet()) flush(dest);
                while (!pending.isEmpty()) pending.remove().get();
            } finally { pool.close(); }
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String,Object> consume() throws Exception {
        long parents = 0;
        try (var input = new DataInputStream(new BufferedInputStream(System.in, 1 << 20));
             var batches = new Batches()) {
            while (true) {
                int size = input.readInt();
                if (size == -1) break;
                if (size <= 0) throw new IOException("Invalid frame");
                byte[] bytes = input.readNBytes(size);
                if (bytes.length != size) throw new EOFException("Truncated data");
                Map<String,Object> row;
                try (var codec = new JavaBinCodec()) {
                    row = (Map<String,Object>)codec.unmarshal(bytes);
                }
                var root = mapping.transform(row);
                String dest = mapping.route(root);
                var children = root.getFieldValues(Mapping.CHILDREN);
                audits.get(dest).add(row, children == null ? 0 : children.size());
                if (!task.action.equals("transform")) batches.add(dest, root, size);
                if (++parents % 100000 == 0) System.err.println("migration_parents_total " + parents);
            }
            var summary = Task.JSON.readValue(input.readUTF(), new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>(){});
            if (((Number)summary.get("parents")).longValue() != parents ||
                    ((Number)summary.get("vectors")).longValue() != audits.values().stream().mapToLong(a -> a.vectors).sum())
                throw new IOException("Inconsistent reader totals");
            return summary;
        }
    }

    private void commit(String name) throws Exception {
        var core = cores.get(name);
        try (var req = new SolrQueryRequestBase(core, new ModifiableSolrParams()) {}) {
            var commit = new CommitUpdateCommand(req, false);
            commit.openSearcher = false;
            core.getUpdateHandler().commit(commit);
        }
        publish.put(name, Path.of(core.getIndexDir()));
    }

    private Path assemble(String dest) throws Exception {
        var inputs = task.job.required("inputs");
        if (inputs.size() == 1) return task.work.resolve(inputs.get(0).asText());
        var core = cores.get(dest);
        var ref = core.getSolrCoreState().getIndexWriter(core);
        try {
            // Directory overload copies completed Solr 10 segments, retaining their HNSW graphs.
            for (var input : inputs) {
                try (var dir = FSDirectory.open(task.work.resolve(input.asText()))) {
                    ref.get().addIndexes(dir);
                }
            }
        } finally { ref.decref(); }
        commit(dest);
        return null;
    }

    private Map<String,Object> execute() throws Exception {
        var result = new TreeMap<String,Object>();
        String dest = audits.keySet().iterator().next();
        Path verify = null;
        try {
            switch (task.action) {
                case "assemble" -> verify = assemble(dest);
                case "verify" -> Verify.remote(task, mapping, dest, clients.get(dest), remote(dest),
                    cores.get("schema").getLatestSchema(), audits.get(dest));
                case "build", "direct", "transform" -> {
                    result.putAll(consume());
                    if (task.action.equals("build")) for (String name : cores.keySet()) commit(name);
                }
                default -> throw new IllegalArgumentException(task.action);
            }
            if (task.action.equals("assemble") && verify == null) verify = publish.get(dest);
            if (verify != null) {
                // Snapshot only committed files. Background merges may still be running.
                try (var dir = FSDirectory.open(verify); var index = DirectoryReader.open(dir)) {
                    Verify.index(task, mapping, dest, index, cores.get(dest).getLatestSchema(), audits.get(dest));
                    result.put("segments", index.getIndexCommit().getSegmentsFileName());
                }
            }
        } finally {
            for (var client : clients.values()) client.close();
            for (var core : cores.values()) core.close();
        }
        var outputs = new TreeMap<String,Object>();
        audits.forEach((name, audit) -> outputs.put(name, audit.result()));
        result.put("outputs", outputs);
        result.put("targetConfig", task.configHash);
        return result;
    }

    private void publish() throws Exception {
        for (var item : publish.entrySet()) {
            Path path = task.work.resolve(task.str("output")).resolve(item.getKey());
            Files.createDirectories(path.getParent());
            Files.createDirectory(path);
            try (var dir = FSDirectory.open(item.getValue()); var index = DirectoryReader.open(dir)) {
                var commit = index.getIndexCommit();
                String segments = commit.getSegmentsFileName();
                for (String file : commit.getFileNames()) {
                    if (!file.equals(segments)) Files.copy(item.getValue().resolve(file), path.resolve(file));
                }
                // Publish the commit point last so an interrupted copy never looks complete.
                Files.copy(item.getValue().resolve(segments), path.resolve(segments));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var job = Task.JSON.readTree(Path.of(args[0]).toFile());
        var names = new ArrayList<String>();
        if (Set.of("build","assemble").contains(job.get("action").asText()))
            job.get("destinations").fieldNames().forEachRemaining(names::add);
        else names.add("schema");
        Writer writer;
        Map<String,Object> result;
        try (var task = new Task(args[0], false, names)) {
            writer = new Writer(task, names);
            result = writer.execute();
        }
        writer.publish();
        writer.task.finish(result);
    }
}
