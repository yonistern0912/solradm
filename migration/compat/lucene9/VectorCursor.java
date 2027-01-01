import java.io.IOException;
import org.apache.lucene.index.*;
import org.apache.lucene.search.DocIdSetIterator;

record VectorCursor(FloatVectorValues values) {
    static VectorCursor open(LeafReader leaf, FieldInfo field) throws IOException {
        if (field.getVectorEncoding() != VectorEncoding.FLOAT32)
            throw new IOException("Expected FLOAT32 vector for " + field.name);
        var values = leaf.getFloatVectorValues(field.name);
        return values == null ? null : new VectorCursor(values);
    }
    DocIdSetIterator docs() { return values; }
    float[] value() throws IOException { return values.vectorValue(); }
}
