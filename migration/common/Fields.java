import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.*;
import org.apache.lucene.index.*;
import org.apache.lucene.util.NumericUtils;
import org.apache.solr.schema.*;

/** One forward-only decoder per segment and thread. Prefer original stored ordering. */
final class Fields {
    private interface Column {
        void read(int doc, Map<String,Object> row) throws IOException;
    }
    final Map<String,SchemaField> stored = new HashMap<>();
    final List<Column> columns = new ArrayList<>();
    final StoredFields documents;

    Fields(LeafReader leaf, IndexSchema schema, Task task, boolean source) throws IOException {
        documents = leaf.storedFields();
        for (FieldInfo info : leaf.getFieldInfos()) {
            String name = info.name;
            if (task.skip.contains(name)) continue;
            SchemaField field = schema.getField(name);
            if (schema.isCopyFieldTarget(field)) continue;
            if (source && task.slot(name) >= 0) {
                if (info.getVectorDimension() != task.dimensions || info.getVectorEncoding() != VectorEncoding.FLOAT32)
                    throw new IllegalArgumentException("Expected indexed FLOAT32 vector: " + name);
                continue;
            }
            if (field.stored()) {
                stored.put(name, field);
                continue;
            }
            var type = field.getType();
            switch (info.getDocValuesType()) {
                case NUMERIC -> {
                    var values = leaf.getNumericDocValues(name);
                    columns.add((doc, row) -> {
                        if (values.advanceExact(doc)) row.put(name, number(type, values.longValue(), false));
                    });
                }
                case SORTED_NUMERIC -> {
                    var values = leaf.getSortedNumericDocValues(name);
                    columns.add((doc, row) -> {
                        if (values.advanceExact(doc)) {
                            var list = new ArrayList<>(values.docValueCount());
                            for (int i = values.docValueCount(); i > 0; --i)
                                list.add(number(type, values.nextValue(), true));
                            row.put(name, list);
                        }
                    });
                }
                case SORTED -> {
                    var values = leaf.getSortedDocValues(name);
                    columns.add((doc, row) -> {
                        if (values.advanceExact(doc))
                            row.put(name, type.toObject(field, values.lookupOrd(values.ordValue())));
                    });
                }
                case SORTED_SET -> {
                    var values = leaf.getSortedSetDocValues(name);
                    columns.add((doc, row) -> {
                        if (values.advanceExact(doc)) {
                            var list = new ArrayList<>(values.docValueCount());
                            for (int i = values.docValueCount(); i > 0; --i)
                                list.add(type.toObject(field, values.lookupOrd(values.nextOrd())));
                            row.put(name, list);
                        }
                    });
                }
                default -> throw new IllegalArgumentException("Cannot recover " + name
                    + ". Restore original values or explicitly classify the field as derived.");
            }
        }
    }

    private static Object number(org.apache.solr.schema.FieldType type, long n, boolean sorted) {
        return switch (type.getNumberType()) {
            case DATE -> new Date(n);
            case INTEGER -> (int)n;
            case LONG -> n;
            case FLOAT -> sorted ? NumericUtils.sortableIntToFloat((int)n) : Float.intBitsToFloat((int)n);
            case DOUBLE -> sorted ? NumericUtils.sortableLongToDouble(n) : Double.longBitsToDouble(n);
        };
    }

    @SuppressWarnings("unchecked")
    Map<String,Object> read(int doc) throws IOException {
        var row = new TreeMap<String,Object>();
        for (var f : documents.document(doc, stored.keySet())) {
            SchemaField sf = stored.get(f.name());
            Object value = sf.getType() instanceof DenseVectorField ? f.numericValue() : sf.getType().toObject(f);
            if (value instanceof ByteBuffer b) {
                byte[] bytes = new byte[b.remaining()];
                b.duplicate().get(bytes);
                value = bytes;
            }
            if (sf.multiValued() || sf.getType() instanceof DenseVectorField)
                ((List<Object>)row.computeIfAbsent(f.name(), k -> new ArrayList<>())).add(value);
            else if (row.put(f.name(), value) != null)
                throw new IllegalArgumentException("Unexpected duplicate field " + f.name());
        }
        for (Column column : columns) column.read(doc, row);
        return row;
    }
}
