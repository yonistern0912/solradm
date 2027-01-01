import java.io.IOException;
import org.apache.lucene.index.*;

record VectorCursor(FloatVectorValues values, KnnVectorValues.DocIndexIterator docs) {
    static VectorCursor open(LeafReader leaf, FieldInfo field) throws IOException {
        if (field.getVectorEncoding() != VectorEncoding.FLOAT32)
            throw new IOException("Expected FLOAT32 vector for " + field.name);
        var values = leaf.getFloatVectorValues(field.name);
        return values == null ? null : new VectorCursor(values, values.iterator());
    }
    float[] value() throws IOException { return values.vectorValue(docs.index()); }
}
