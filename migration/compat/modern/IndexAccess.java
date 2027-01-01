import java.io.IOException;
import java.util.*;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.*;
import org.apache.solr.schema.SchemaField;

record IndexAccess(StoredFields stored) {
    IndexAccess(LeafReader leaf) throws IOException { this(leaf.storedFields()); }
    Document document(int doc, Set<String> names) throws IOException {
        return stored.document(doc, names);
    }

    static List<Object> sorted(SortedSetDocValues values, SchemaField field) throws IOException {
        var list = new ArrayList<>(values.docValueCount());
        for (int i = values.docValueCount(); i > 0; --i)
            list.add(field.getType().toObject(field, values.lookupOrd(values.nextOrd())));
        return list;
    }
}
