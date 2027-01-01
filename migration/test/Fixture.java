import java.util.*;
import org.apache.solr.client.solrj.embedded.EmbeddedSolrServer;
import org.apache.solr.common.SolrInputDocument;

public class Fixture {
    public static void main(String[] args) throws Exception {
        try (var task = new Task(args[0], true, List.of("fixture"));
             var client = new EmbeddedSolrServer(task.container, "fixture")) {
            for (int i = 0; i < 12; ++i) {
                var doc = new SolrInputDocument();
                doc.setField("id", (i == 1 ? "tenant!" : "") + i);
                doc.setField("title_s", "Document " + i);
                doc.setField("price_d", i + 0.25);
                doc.setField("flags_ss", List.of("second", "first", "first"));
                doc.setField("dv_i", i * 17);
                if (task.job.path("plain").asBoolean()) {
                    doc.setField("vectors", "not a child field");
                    doc.setField("vector_0", "ordinary value " + i);
                } else for (int slot = 0; slot < 50; ++slot) {
                    if (i == 0 || (i != 1 && slot != 0 && slot != 4)) continue;
                    var vector = new ArrayList<Float>();
                    for (int d = 0; d < task.dimensions; ++d) vector.add((d + i + slot + 1) / 1024f);
                    doc.setField("vector_" + slot, vector);
                }
                client.add(doc);
                if (i == 3) client.commit();
            }
            client.deleteById("11");
            client.commit();
        }
    }
}
