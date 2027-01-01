import java.util.Map;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.impl.Http2SolrClient;
import org.apache.solr.common.cloud.*;

// Solr 9.0 through 9.5 predate HttpJdkSolrClient and the current ClusterState factory.
final class SolrAccess {
    @SuppressWarnings("unchecked")
    static DocCollection collection(Map<String,Object> layout) {
        var shards = (Map<String,Object>)layout.remove("shards");
        return new DocCollection("destination", Slice.loadAllFromMap("destination", shards),
            layout, new CompositeIdRouter());
    }

    static SolrClient client(String url, String user, String password) {
        var client = new Http2SolrClient.Builder(url);
        if (user != null) client.withBasicAuthCredentials(user, password);
        return client.build();
    }
}
