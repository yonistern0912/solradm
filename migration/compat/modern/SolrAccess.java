import java.time.Instant;
import java.util.Map;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient;
import org.apache.solr.common.cloud.*;

final class SolrAccess {
    static DocCollection collection(Map<String,Object> layout) {
        return ClusterState.collectionFromObjects("destination", layout, 0, Instant.EPOCH, null);
    }

    static SolrClient client(String url, String user, String password) {
        var client = new HttpJdkSolrClient.Builder(url);
        if (user != null) client.withBasicAuthCredentials(user, password);
        return client.build();
    }
}
