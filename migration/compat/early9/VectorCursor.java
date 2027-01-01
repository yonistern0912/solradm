import java.io.IOException;
import org.apache.lucene.index.*;
import org.apache.lucene.search.DocIdSetIterator;

// Solr 9.0 through 9.2 use Lucene's original float-only VectorValues API.
record VectorCursor(VectorValues values) {
    static VectorCursor open(LeafReader leaf, FieldInfo field) throws IOException {
        var values = leaf.getVectorValues(field.name);
        return values == null ? null : new VectorCursor(values);
    }
    DocIdSetIterator docs() { return values; }
    float[] value() throws IOException { return values.vectorValue(); }
}
