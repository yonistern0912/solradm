import java.io.IOException;
import java.util.*;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.*;
import org.apache.solr.schema.SchemaField;

record IndexAccess(LeafReader leaf) {
    Document document(int doc, Set<String> names) throws IOException {
        return leaf.document(doc, names);
    }

    static List<Object> sorted(SortedSetDocValues values, SchemaField field) throws IOException {
        var list = new ArrayList<>();
        for (long ord; (ord = values.nextOrd()) != SortedSetDocValues.NO_MORE_ORDS;)
            list.add(field.getType().toObject(field, values.lookupOrd(ord)));
        return list;
    }
}
