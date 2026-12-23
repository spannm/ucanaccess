package net.ucanaccess.jdbc;

import io.github.spannm.jackcess.*;
import io.github.spannm.jackcess.util.OleBlob;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.util.Try;

import java.io.*;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.util.*;

public class BlobKey implements Serializable {
    private static final long   serialVersionUID = -8580858159403159903L;
    public static final int     MAX_SIZE         = 4096;

    /** Classes a serialized key may contain: the key itself, its map and the Java types of primary key values. */
    private static final Set<Class<?>> ALLOWED_CLASSES = Set.of(BlobKey.class, HashMap.class, Map.Entry.class, String.class,
        Number.class, Byte.class, Short.class, Integer.class, Long.class, Float.class, Double.class, BigDecimal.class,
        BigInteger.class, Boolean.class, Character.class, Date.class, java.sql.Date.class, java.sql.Timestamp.class,
        LocalDateTime.class, UUID.class);

    /** Restricts deserialization, the bytes come from the Access database and must not create arbitrary objects. */
    private static final ObjectInputFilter DESERIALIZATION_FILTER = BlobKey::checkClass;

    // declared as Map rather than a concrete Serializable type; callers are expected to pass a serializable Map
    // (this class is only ever populated with a HashMap internally, see the Table/Row constructor below)
    @SuppressWarnings({"serial", "java:S1948"})
    private Map<String, Object> key;
    private final String        tableName;
    private final String        columnName;

    public BlobKey(Map<String, Object> key, String tableName, String columnName) {
        this.key = key;
        this.tableName = tableName;
        this.columnName = columnName;
    }

    public BlobKey(Table table, String columnName, Row row) {
        tableName = table.getName();
        this.columnName = columnName;
        if (hasPrimaryKey(table)) {
            List<? extends Index.Column> cl = table.getPrimaryKeyIndex().getColumns();
            Map<String, Object> keyMap = new HashMap<>();
            for (Index.Column c : cl) {
                keyMap.put(c.getName(), row.get(c.getName()));
            }
            key = keyMap;
        }
    }

    public static boolean hasPrimaryKey(Table table) {
        for (Index idx : table.getIndexes()) {
            if (idx.isPrimaryKey()) {
                return true;
            }
        }
        return false;
    }

    public OleBlob getOleBlob(Database db) throws UcanaccessSQLException {
        return Try.catching(() -> {
            Table t = db.getTable(tableName);
            Cursor c = CursorBuilder.createPrimaryKeyCursor(t);
            return c.findFirstRow(key) ? c.getCurrentRow().getBlob(columnName) : null;
        }).orThrow(UcanaccessSQLException::new);
    }

    public byte[] getBytes() throws UcanaccessSQLException {
        return Try.withResources(ByteArrayOutputStream::new, bais -> {
            ObjectOutputStream oos = new ObjectOutputStream(bais);
            oos.writeObject(this);
            oos.flush();
            return bais.toByteArray();
        }).orThrow(UcanaccessSQLException::new);
    }

    public static BlobKey getBlobKey(byte[] bytes) {
        return Try.withResources(() -> new ByteArrayInputStream(bytes), bais -> {
            ObjectInputStream ois = new ObjectInputStream(bais);
            ois.setObjectInputFilter(DESERIALIZATION_FILTER);
            Object obj = ois.readObject();
            return obj instanceof BlobKey ? (BlobKey) obj : null;
        }).orIgnore();
    }

    public static BlobKey getBlobKey(InputStream is) {
        return Try.catching(() -> {
            byte[] bt = new byte[MAX_SIZE];
            int readBytes = is.read(bt);
            return readBytes > 0 ? getBlobKey(bt) : null;
        }).orIgnore();
    }

    /**
     * Accepts only the classes of a blob key, {@code java.time} values arrive through their serialization proxy.
     *
     * @param info the filter information of the class or array being read
     * @return the filter decision
     */
    private static ObjectInputFilter.Status checkClass(ObjectInputFilter.FilterInfo info) {
        if (info.depth() > 5 || info.references() > 1000 || info.arrayLength() > MAX_SIZE) {
            return ObjectInputFilter.Status.REJECTED;
        }
        Class<?> clazz = info.serialClass();
        if (clazz == null) {
            return ObjectInputFilter.Status.UNDECIDED;
        }
        while (clazz.isArray()) {
            clazz = clazz.getComponentType();
        }
        // java.time.Ser is package-private, so it can only be compared by name
        boolean allowed = clazz.isPrimitive() || ALLOWED_CLASSES.contains(clazz)
            || "java.time.Ser".equals(clazz.getName()); // NOSONAR S1872
        return allowed ? ObjectInputFilter.Status.ALLOWED : ObjectInputFilter.Status.REJECTED;
    }

    public Map<String, Object> getKey() {
        return key;
    }

    public String getColumnName() {
        return columnName;
    }

}
