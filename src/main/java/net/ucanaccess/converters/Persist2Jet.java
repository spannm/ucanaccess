package net.ucanaccess.converters;

import static net.ucanaccess.type.SqlConstants.*;

import io.github.spannm.jackcess.*;
import io.github.spannm.jackcess.impl.DatabaseImpl;
import net.ucanaccess.commands.InsertCommand;
import net.ucanaccess.complex.ComplexBase;
import net.ucanaccess.complex.UnsupportedValue;
import net.ucanaccess.converters.TypesMap.AccessType;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.exception.UnsupportedTypeException;
import net.ucanaccess.jdbc.DBReference;
import net.ucanaccess.jdbc.UcanaccessConnection;
import net.ucanaccess.jdbc.UcanaccessDatabaseMetadata;
import net.ucanaccess.jdbc.UcanaccessStatement;
import net.ucanaccess.type.ObjectType;
import net.ucanaccess.util.HibernateSupport;
import org.hsqldb.SessionInterface;
import org.hsqldb.jdbc.JDBCConnection;
import org.hsqldb.types.BlobData;
import org.hsqldb.types.JavaObjectData;
import org.hsqldb.types.TimestampData;

import java.io.File;
import java.io.IOException;
import java.sql.*;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.stream.Collectors;

public class Persist2Jet {

    /**
     * Cache of columns names per table name and database file.
     */
    private static final Map<File, Map<String, List<String>>> COL_NAMES_CACHE = new LinkedHashMap<>();

    private static final String SYS_RELATIONSHIPS        = "MSysRelationships";
    private static final String COL_OBJECT_ID            = "ObjectId";
    private static final String COL_SZ_OBJECT            = "szObject";
    private static final String COL_SZ_REFERENCED_OBJECT = "szReferencedObject";
    static {
        DBReference.addOnReloadRefListener(COL_NAMES_CACHE::clear);
    }

    public Map<String, Object> getRowPattern(Object[] varr, Table t) throws SQLException {
        String ntn = SQLConverter.basicEscapingIdentifier(t.getName()).toUpperCase(Locale.ROOT);
        Map<String, Object> vl = new LinkedHashMap<>();
        int i = 0;
        for (String s : getCreateColumnNamesCache(ntn)) {
            vl.put(s, varr[i++]);
        }
        if (i == 0) {
            throw new UcanaccessSQLException(String.format("Could not read metadata of table %s", t.getName()));
        }
        return escapeIdentifiers(vl, t);
    }

    public Object[] getValues(Map<String, Object> rowPattern) {
        return rowPattern.values().toArray();
    }

    public List<String> getCreateColumnNamesCache(String tableName) throws SQLException {
        String nname = SQLConverter.basicEscapingIdentifier(tableName).toUpperCase(Locale.ROOT);
        nname = UcanaccessDatabaseMetadata.normalizeName(nname);
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Map<String, List<String>> dbFileObjMap = COL_NAMES_CACHE.computeIfAbsent(conn.getDbIO().getFile(), k -> new LinkedHashMap<>());
        if (!dbFileObjMap.containsKey(nname)) {
            try (ResultSet rs = conn.getHSQLDBConnection().getMetaData().getColumns(null, PUBLIC, nname, null)) {
                Map<Integer, String> colsByPos = new TreeMap<>();
                while (rs.next()) {
                    Integer pos = rs.getInt(ORDINAL_POSITION);
                    String name = rs.getString(COLUMN_NAME);
                    colsByPos.put(pos, name.toUpperCase(Locale.ROOT));
                }
                List<String> colList = colsByPos.values().stream().collect(Collectors.toUnmodifiableList());
                dbFileObjMap.put(nname, colList);
            }
        }
        return dbFileObjMap.get(nname);
    }

    /**
     * Returns the column names of a table as known to HSQLDB.
     *
     * @param  ntn          the table name
     * @return              the column names
     * @throws SQLException if the metadata cannot be read
     */
    private List<String> getColumnNamesCreate(String ntn) throws SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        List<String> ar = new ArrayList<>();
        try (ResultSet rs = conn.getMetaData().getColumns(null, PUBLIC, ntn, null)) {
            while (rs.next()) {
                ar.add(rs.getString(COLUMN_NAME));
            }
        }
        return ar;
    }

    /**
     * Converts HSQLDB-specific data types to types compatible with the Jackcess persistence layer.
     * <p>
     * This method iterates through all columns of a table and transforms values (e.g., {@link TimestampData},
     * {@link BlobData}) into their corresponding Java types (e.g., {@link LocalDateTime}, {@code byte[]}).
     *
     * @param values the array of values to be converted, modified in place
     * @param t the target Access {@link Table}
     * @throws SQLException if a type conversion fails or a value is out of range
     */
    public void convertRowTypes(Object[] values, Table t) throws SQLException {
        try {
            List<? extends Column> columns = t.getColumns();
            Iterator<? extends Column> it = columns.iterator();
            for (int i = 0; i < values.length; ++i) {
                Object value = values[i];
                Column column = it.next();

                if (value == null) {
                    continue;
                }

                if (value instanceof TimestampData && column.getType().equals(DataType.SHORT_DATE_TIME)) {
                    TimestampData ts = (TimestampData) value;

                    // Access supports only millisecond precision for Date/Time.
                    // Truncating to millis ensures that the row pattern match
                    // in UpdateCommand/CompositeCommand does not fail due to nano-precision

                    LocalDateTime val = LocalDateTime.of(1970, 1, 1, 0, 0)
                            .plusSeconds(ts.getSeconds())
                            .plusNanos(ts.getNanos())
                            .truncatedTo(ChronoUnit.MILLIS);
                    values[i] = val;
                } else if (value instanceof BlobData) {
                    BlobData bd = (BlobData) value;
                    JDBCConnection hsqlConn =
                            (JDBCConnection) UcanaccessConnection.requireBoundConnection().getHSQLDBConnection();
                    SessionInterface si = hsqlConn.getSession();
                    long length = bd.length(si);
                    values[i] = ((BlobData) value).getBytes(si, 0, (int) length);
                }  else if (value instanceof JavaObjectData) {
                    JavaObjectData jod = (JavaObjectData) value;
                    Object obj = jod.getObject();
                    if (obj instanceof ComplexBase[] && !(obj instanceof UnsupportedValue[])) {
                        values[i] = obj;
                    } else {
                        throw new UnsupportedTypeException(Optional.ofNullable(obj).map(o -> o.getClass().getName()).orElse("null"));
                    }
                }

                if (column.getType().equals(DataType.BYTE)) {
                    int vl = (Integer) value;
                    if (vl < 0 || vl > 255) {
                        throw new UcanaccessSQLException(String.format("Value %d out of range for BYTE column %s (0 to 255)",
                            vl, column.getName()), SqlState.NUMERIC_VALUE_OUT_OF_RANGE);
                    }
                }
            }
        } catch (SQLException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    private Map<String, Object> escapeIdentifiers(Map<String, Object> map, Table t) {
        List<? extends Column> colums = t.getColumns();
        Map<String, Object> vl = new LinkedHashMap<>();
        for (Column col : colums) {
            String key = col.getName();
            String keyu = key.toUpperCase(Locale.ROOT);
            String ekey = map.containsKey(keyu) ? keyu : SQLConverter.escapeIdentifier(key).toUpperCase(Locale.ROOT);
            if (!map.containsKey(ekey) && map.containsKey(ekey.substring(1, ekey.length() - 1))) {
                ekey = ekey.substring(1, ekey.length() - 1);
            }
            vl.put(key, map.get(ekey));
        }
        return vl;
    }

    private String getNormalizedName(String name, Map<String, String> columnMap) {
        return columnMap == null ? name : columnMap.getOrDefault(name, name);
    }

    private ColumnBuilder getColumn(ResultSet rs, int seq, Map<String, String> columnMap, String[] types) throws SQLException, IOException {
        String name = rs.getString(COLUMN_NAME);
        String nname = getNormalizedName(name, columnMap);
        ColumnBuilder cb = new ColumnBuilder(nname);
        short length = (short) rs.getInt(COLUMN_SIZE);
        byte scale = (byte) rs.getInt(DECIMAL_DIGITS);
        DataType dt = null;
        if (length == 0 && types != null) {
            if (types[seq].equalsIgnoreCase(AccessType.MEMO.name())
                    || types[seq].equalsIgnoreCase(AccessType.HYPERLINK.name())) {
                dt = DataType.MEMO;
                cb.withType(dt);
                if (types[seq].equalsIgnoreCase(AccessType.HYPERLINK.name())) {
                    cb.withHyperlink(true);
                }
            }
            if (types[seq].equalsIgnoreCase(AccessType.TEXT.name())) {
                dt = DataType.TEXT;
                cb.withType(dt);
            }
        }

        if (types != null && seq < types.length && types[seq] != null
                && (types[seq].equalsIgnoreCase(AccessType.LONG.name())
                        || types[seq].equalsIgnoreCase(AccessType.BYTE.name())
                        || types[seq].equalsIgnoreCase(AccessType.CURRENCY.name())
                        || types[seq].equalsIgnoreCase(AccessType.INTEGER.name())
                        || types[seq].equalsIgnoreCase(AccessType.SINGLE.name())
                        || types[seq].equalsIgnoreCase(AccessType.DOUBLE.name())
                        || types[seq].equalsIgnoreCase(AccessType.YESNO.name())
                        || types[seq].equalsIgnoreCase(AccessType.DATETIME.name())
                        || types[seq].equalsIgnoreCase(AccessType.COUNTER.name())
                        || types[seq].equalsIgnoreCase(AccessType.AUTOINCREMENT.name()))) {
            dt = TypesMap.map2Jackcess(AccessType.valueOf(types[seq].toUpperCase(Locale.US)));
            cb.withType(dt)
              .withLengthInUnits((short) dt.getFixedSize());
        }

        if (dt == null) {
            if (types != null && seq < types.length && types[seq] != null
                    && types[seq].equalsIgnoreCase(AccessType.NUMERIC.name())) {
                dt = DataType.NUMERIC;
            } else {
                dt = DataType.fromSQLType(
                        rs.getInt(DATA_TYPE),
                        length,
                        UcanaccessConnection.requireBoundConnection().getDbIO().getFileFormat());
            }
            cb.withType(dt);
            if (length > 0 && dt.equals(DataType.TEXT)) {
                cb.withLengthInUnits(length);
            }
            if (scale > 0) {
                cb.withScale(scale);
                if (length > 0) {
                    cb.withPrecision(length);
                }
            }
        }

        if (types != null && seq < types.length) {
            if (types[seq].equalsIgnoreCase(AccessType.COUNTER.name())
                    || types[seq].equalsIgnoreCase(AccessType.AUTOINCREMENT.name())) {
                cb.withAutoNumber(true)
                  .withProperty(PropertyMap.REQUIRED_PROP, false); // re: Ticket #2
            }
            if (types[seq].equalsIgnoreCase(AccessType.GUID.name())) {
                cb.withType(DataType.GUID)
                  .withAutoNumber(true);
            }
        }
        return cb;
    }

    private ColumnBuilder getColumn(String tableName, Map<String, String> columnMap, String[] types)
            throws SQLException, IOException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        String columnName = columnMap.keySet().iterator().next();
        ResultSet rs = conn.getHSQLDBConnection().getMetaData().getColumns(null, PUBLIC, tableName.toUpperCase(Locale.ROOT),
                SQLConverter.preEscapingIdentifier(columnName));

        if (rs.next()) {
            return getColumn(rs, 0, columnMap, types);

        }
        return null;
    }

    private Collection<ColumnBuilder> getColumns(String tableName, Map<String, String> columnMap, String[] types)
            throws SQLException, IOException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Map<Integer, ColumnBuilder> ordm = new TreeMap<>();
        String tableNamePattern = tableName.toUpperCase(Locale.US).replace("_", "\\_");
        ResultSet rs = conn.getHSQLDBConnection().getMetaData().getColumns(null, PUBLIC, tableNamePattern, null);
        while (rs.next()) {
            int seq = rs.getInt(ORDINAL_POSITION) - 1;
            ordm.put(seq, getColumn(rs, seq, columnMap, types));
        }
        return ordm.values();
    }

    private List<IndexBuilder> getIndexBuilders(String tableName, Map<String, String> columnMap) throws SQLException {
        List<IndexBuilder> arcl = new ArrayList<>();
        addIndexBuildersSimple(tableName, columnMap, arcl);
        return arcl;
    }

    private void checkPK(List<IndexBuilder> arcl, IndexBuilder ibpk) {
        if (ibpk == null) {
            return;
        }
        Iterator<IndexBuilder> itib = arcl.iterator();
        List<IndexBuilder.Column> clspk = ibpk.getColumns();
        List<String> columnNamesPK = new ArrayList<>();
        for (IndexBuilder.Column clpk : clspk) {
            columnNamesPK.add(clpk.getName().toUpperCase(Locale.ROOT));
        }
        while (itib.hasNext()) {
            IndexBuilder ib = itib.next();
            List<IndexBuilder.Column> cls = ib.getColumns();
            if (cls.size() != clspk.size()) {
                continue;
            }
            boolean clsPK = true;
            for (IndexBuilder.Column cl : cls) {
                if (!columnNamesPK.contains(cl.getName().toUpperCase(Locale.ROOT))) {
                    clsPK = false;
                    break;
                }
            }
            if (clsPK) {
                itib.remove();
            }
        }
    }

    private IndexBuilder getIndexBuilderPK(String tableName, Map<String, String> columnMap) throws SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        ResultSet pkrs = conn.getMetaData().getPrimaryKeys(null, PUBLIC, tableName.toUpperCase(Locale.ROOT));
        IndexBuilder indpk = null;
        while (pkrs.next()) {
            if (indpk == null) {
                String indexName = IndexBuilder.PRIMARY_KEY_NAME;
                indpk = new IndexBuilder(indexName)
                    .withPrimaryKey();

            }
            indpk.withColumns(getNormalizedName(pkrs.getString(COLUMN_NAME), columnMap));
        }
        return indpk;
    }

    private void addIndexBuildersSimple(String tableName, Map<String, String> columnMap, List<IndexBuilder> arcl)
            throws SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        ResultSet idxrs = conn.getMetaData().getIndexInfo(null, PUBLIC, tableName, false, false);
        Map<String, IndexBuilder> hi = new HashMap<>();
        for (IndexBuilder ib : arcl) {
            hi.put(ib.getName(), ib);
        }
        while (idxrs.next()) {
            String colName = getNormalizedName(idxrs.getString(COLUMN_NAME), columnMap);
            String indexName = idxrs.getString(INDEX_NAME);
            boolean unique = !idxrs.getBoolean(NON_UNIQUE);
            String ad = idxrs.getString(ASC_OR_DESC);
            boolean asc = ad == null || "A".equals(ad);
            if (!hi.containsKey(indexName)) {
                IndexBuilder ib = new IndexBuilder(indexName);
                if (unique) {
                    ib.withUnique();
                }
                arcl.add(ib);
                hi.put(indexName, ib);
            }
            IndexBuilder toIdx = hi.get(indexName);
            toIdx.withColumns(asc, colName);
        }
    }

    private void saveColumnsDefaults(String[] defaults, Boolean[] required, Column cl, int j) throws IOException {

        PropertyMap map = cl.getProperties();
        if (defaults != null && j < defaults.length && defaults[j] != null) {
            map.put(PropertyMap.DEFAULT_VALUE_PROP, DataType.TEXT, defaults[j]);
        }

        if (required != null && j < required.length && required[j] != null && !cl.isAutoNumber()) {
            map.put(PropertyMap.REQUIRED_PROP, DataType.BOOLEAN, required[j]);
        }

        map.save();
    }

    private void saveColumnsDefaults(String[] defaults, Boolean[] required, Table table) throws IOException {
        List<? extends Column> cols = table.getColumns();
        int j = 0;

        if (defaults != null || required != null) {
            for (Column col : cols) {
                saveColumnsDefaults(defaults, required, col, j);
                j++;
            }
        }

    }

    private String escape4Hsqldb(String tn) {

        if ((tn.startsWith("[") && tn.endsWith("]")) || (tn.startsWith("`") && tn.endsWith("`"))) {
            tn = tn.substring(1, tn.length() - 1);
            return SQLConverter.preEscapingIdentifier(tn);
        }
        return tn;
    }

    private String escape4Access(String tn) {

        if ((tn.startsWith("[") && tn.endsWith("]")) || (tn.startsWith("`") && tn.endsWith("`"))) {
            return tn.substring(1, tn.length() - 1);
        }
        return tn;
    }

    /**
     * Returns the type name stored in the UCanAccess metadata, the same name {@link LoadJet} stores for the column.
     */
    private String getUcaMetadataTypeName(int colIdx, ColumnBuilder cb, String[] types) {
        String ucaMetadataTypeName = cb.isAutoNumber() && DataType.LONG.equals(cb.getType()) ? "COUNTER" : cb.getType().name();
        if (types != null && colIdx < types.length && "HYPERLINK".equalsIgnoreCase(types[colIdx])) {
            ucaMetadataTypeName = types[colIdx].toUpperCase(Locale.US);
        }
        return ucaMetadataTypeName;
    }

    @SuppressWarnings("java:S2077") // table name stems from the CREATE TABLE statement executed by the caller
    public void createTable(String tableName, Map<String, String> columnMap, String[] types, String[] defaults,
            Boolean[] notNulls) throws IOException, SQLException {

        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        final Database db = conn.getDbIO();
        String tn = escape4Access(tableName);
        String ntn = escape4Hsqldb(tableName);
        Metadata mtd = new Metadata(conn.getHSQLDBConnection());
        TableBuilder tb = new TableBuilder(tn);
        int idTable = mtd.newTable(tn, ntn, ObjectType.TABLE);
        Collection<ColumnBuilder> lcb = getColumns(ntn, columnMap, types);
        tb.addColumns(lcb);
        int colIdx = 0;
        for (ColumnBuilder cb : lcb) {
            mtd.newColumn(cb.getName(), SQLConverter.preEscapingIdentifier(cb.getName()),
                    getUcaMetadataTypeName(colIdx, cb, types), idTable);
            colIdx++;
        }

        List<IndexBuilder> arcl = getIndexBuilders(ntn, columnMap);

        IndexBuilder ibpk = getIndexBuilderPK(ntn, columnMap);

        checkPK(arcl, ibpk);
        if (ibpk != null) {
            arcl.add(ibpk);
        }
        for (IndexBuilder ixb : arcl) {
            tb.addIndex(ixb);
        }
        Table table = tb.toTable(db);
        saveColumnsDefaults(defaults, notNulls, table);
        LoadJet lj = new LoadJet(conn.getHSQLDBConnection(), db);
        lj.loadDefaultValues(table);
        createForeignKeys(tableName);
        try (UcanaccessStatement st = conn.createStatement()) {
            ResultSet rs = st.executeQuery(String.format("SELECT * FROM %s", tableName));
            List<String> clns = getColumnNamesCreate(tn);
            while (rs.next()) {
                Object[] rec = new Object[clns.size()];
                int i = 0;
                for (String columnName : clns) {
                    rec[i++] = rs.getObject(columnName);
                }
                new InsertCommand(table, rec, null).persist();
            }
        }
    }

    public void dropTable(String tableName) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Database db = conn.getDbIO();
        tableName = escape4Access(tableName);
        Table t = db.getTable(tableName);

        if (t == null) {
            return;
        }
        Metadata mt = new Metadata(conn.getHSQLDBConnection());
        mt.dropTable(t.getName());
        if (!HibernateSupport.isActive()) {
            Cursor c = t.getDefaultCursor();
            while (c.getNextRow() != null) {
                c.deleteCurrentRow();
            }
        }
        DatabaseImpl dbi = (DatabaseImpl) db;
        Table cat = dbi.getSystemCatalog();
        Map<String, Object> row;
        Cursor catc = cat.getDefaultCursor();
        while ((row = catc.getNextRow()) != null) {
            String name = (String) row.get("Name");
            if (name != null && name.equalsIgnoreCase(tableName)) {
                Integer id = (Integer) row.get("Id");
                Table tsa = db.getSystemTable("MSysACEs");
                Map<String, Object> rowtsa = new HashMap<>();
                rowtsa.put(COL_OBJECT_ID, id);
                Cursor cur = tsa.getDefaultCursor();
                if (cur.findNextRow(rowtsa)) {
                    cur.deleteCurrentRow();
                }
                catc.deleteCurrentRow();
                Table srs = db.getSystemTable(SYS_RELATIONSHIPS);
                Cursor srsc = srs.getDefaultCursor();
                while ((row = srsc.getNextRow()) != null) {
                    String szObject = (String) row.get(COL_SZ_OBJECT);
                    String szReferencedObject = (String) row.get(COL_SZ_REFERENCED_OBJECT);
                    if ((szObject != null && szObject.equalsIgnoreCase(tableName))
                            || (szReferencedObject != null && szReferencedObject.equalsIgnoreCase(tableName))) {
                        srsc.deleteCurrentRow();
                    }
                }
            }
        }

        conn.reloadDbIO();

    }

    public void renameTable(String oldTableName, String newTableName) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Database db = conn.getDbIO();
        oldTableName = escape4Access(oldTableName);
        String tn = escape4Access(newTableName);
        String ntn = escape4Hsqldb(newTableName);
        Table t = db.getTable(oldTableName);

        if (t == null) {
            return;
        }
        Metadata mt = new Metadata(conn.getHSQLDBConnection());
        mt.rename(t.getName(), tn, ntn);
        DatabaseImpl dbi = (DatabaseImpl) db;
        Table cat = dbi.getSystemCatalog();
        Map<String, Object> row;
        Cursor catc = cat.getDefaultCursor();
        while ((row = catc.getNextRow()) != null) {
            String name = (String) row.get("Name");
            if (name != null && name.equalsIgnoreCase(oldTableName)) {
                Row r = catc.getCurrentRow();
                r.put("Name", tn);
                catc.updateCurrentRowFromMap(r);
                Table srs = db.getSystemTable(SYS_RELATIONSHIPS);
                Cursor srsc = srs.getDefaultCursor();

                while ((row = srsc.getNextRow()) != null) {
                    String szObject = (String) row.get(COL_SZ_OBJECT);
                    String szReferencedObject = (String) row.get(COL_SZ_REFERENCED_OBJECT);
                    boolean updated = false;
                    if (szObject != null && szObject.equalsIgnoreCase(oldTableName)) {
                        row.put(COL_SZ_OBJECT, tn);
                        updated = true;
                    }

                    if (szReferencedObject != null && szReferencedObject.equalsIgnoreCase(oldTableName)) {
                        row.put(COL_SZ_REFERENCED_OBJECT, tn);
                        updated = true;
                    }
                    if (updated) {
                        srsc.updateCurrentRowFromMap(row);
                    }
                }
            }
        }

        conn.reloadDbIO();

    }

    public void addColumn(String tableName, String columnName, Map<String, String> columnMap, String[] types,
        String[] defaults, Boolean[] notNulls) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Database db = conn.getDbIO();
        String tn = escape4Access(tableName);
        String ntn = escape4Hsqldb(tableName);
        Metadata mtd = new Metadata(conn.getHSQLDBConnection());
        ColumnBuilder cb = getColumn(ntn, columnMap, types);
        if (cb == null) {
            return;
        }
        Table t = db.getTable(tn);
        Column col = cb.addToTable(t);
        int idTable = mtd.getTableId(ntn.toUpperCase(Locale.ROOT));
        mtd.newColumn(cb.getName(), SQLConverter.preEscapingIdentifier(cb.getName()),
            getUcaMetadataTypeName(0, cb, types), idTable);
        saveColumnsDefaults(defaults, notNulls, col, 0);
        updateNewColumnToDefault(tableName, columnName, t, col);
        setHsqldbNotNull(tableName, columnName, col);
        conn.reloadDbIO();
    }

    private void setHsqldbNotNull(String tableName, String columnName, Column cl) throws SQLException, IOException {
        boolean req = Optional.ofNullable(cl.getProperties().getValue(PropertyMap.REQUIRED_PROP))
            .map(Boolean.class::cast).orElse(false);
        if (req) {
            UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
            try (Statement stNN = conn.getHSQLDBConnection().createStatement()) {
                stNN.execute(SQLConverter.convertSQL(
                    "ALTER TABLE " + tableName + " ALTER COLUMN " + columnName + " SET NOT NULL ").getSql());
            }
        }
    }

    private void updateNewColumnToDefault(String tableName, String columnName, Table t, Column col)
        throws SQLException, IOException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        LoadJet lj = new LoadJet(conn.getHSQLDBConnection(), conn.getDbIO());
        lj.loadDefaultValues(col);
        String default4SQL = lj.defaultValue4SQL(col);

        Object defObj = lj.tryDefault(default4SQL);
        conn.setFeedbackState(true);
        if (default4SQL != null) {
            for (Row row : t) {
                row.put(col.getName(), defObj);
                t.updateRow(row);
            }
            conn.getDbIO().flush();

        }

        if (default4SQL != null || col.getType().equals(DataType.BOOLEAN)) {
            if (default4SQL == null && col.getType().equals(DataType.BOOLEAN)) {
                defObj = false;
            }
            try (PreparedStatement ps = conn.getHSQLDBConnection().prepareStatement(
                SQLConverter.convertSQL("UPDATE " + tableName + " SET " + columnName + "= ?").getSql())) {
                ps.setObject(1, defObj);
                ps.executeUpdate();
            }
        }

        conn.setFeedbackState(false);
    }

    public void createIndex(String tableName, String indexName) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Database db = conn.getDbIO();
        String ntn = escape4Hsqldb(tableName);
        String idn = escape4Hsqldb(indexName);
        String tn = escape4Access(tableName);
        String in = escape4Access(indexName);
        Table t = db.getTable(tn);

        ResultSet idxrs = conn.getHSQLDBConnection().getMetaData().getIndexInfo(null, PUBLIC, ntn.toUpperCase(Locale.ROOT), false, false);
        boolean asc = false;
        List<String> cols = new ArrayList<>();
        IndexBuilder ib = new IndexBuilder(in);
        while (idxrs.next()) {
            String dbIdxName = idxrs.getString(INDEX_NAME);
            if (dbIdxName.equalsIgnoreCase(idn)) {

                boolean unique = !idxrs.getBoolean(NON_UNIQUE);

                if (unique) {
                    ib.withUnique();
                }
                String colName = idxrs.getString(COLUMN_NAME);
                Metadata mt = new Metadata(conn);
                colName = mt.getColumnName(ntn, colName);
                String ad = idxrs.getString(ASC_OR_DESC);
                asc = ad == null || "A".equals(ad);
                cols.add(colName);

            }
        }
        ib.withColumns(asc, cols.toArray(new String[0])).addToTable(t);
    }

    public void createPrimaryKey(String tableName) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        String ntn = escape4Hsqldb(tableName);
        Table t = conn.getDbIO().getTable(escape4Access(tableName));
        Metadata md = new Metadata(conn);

        Map<Short, String> cols = new TreeMap<>();
        try (ResultSet rs = conn.getHSQLDBConnection().getMetaData().getPrimaryKeys(null, null, ntn.toUpperCase(Locale.ROOT))) {
            while (rs.next()) {
                cols.put(rs.getShort(KEY_SEQ), md.getColumnName(ntn, rs.getString(COLUMN_NAME)));
            }
        }

        new IndexBuilder(IndexBuilder.PRIMARY_KEY_NAME)
            .withPrimaryKey()
            .withColumns(cols.values())
            .addToTable(t);
    }

    public void createForeignKey(String tableName, String referencedTable) throws IOException, SQLException {
        createForeignKey(tableName, referencedTable, null);
    }

    public void createForeignKey(String tableName, String referencedTable, String relationshipName)
            throws IOException, SQLException {
        String ntn = escape4Hsqldb(tableName);
        String rntn = escape4Hsqldb(referencedTable);
        String tn = escape4Access(tableName);
        String rtn = escape4Access(referencedTable);
        String relName = null;
        if (relationshipName != null) {
            relName = escape4Access(relationshipName);
        }
        createForeignKey(ntn, rntn, tn, rtn, relName);
    }

    public void createForeignKeys(String tableName) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        String ntn = escape4Hsqldb(tableName);
        String tn = escape4Access(tableName);
        ResultSet fkrs = conn.getHSQLDBConnection().getMetaData().getImportedKeys(null, null, ntn.toUpperCase(Locale.ROOT));
        Set<String> hs = new HashSet<>();
        while (fkrs.next()) {
            hs.add(fkrs.getString(PKTABLE_NAME));
        }
        Metadata mt = new Metadata(conn);
        for (String rntn : hs) {
            createForeignKey(ntn, rntn, tn, mt.getTableName(rntn), null);
        }
    }

    private void createForeignKey(String tn4Hsqldb, String refTn4Hsqldb, String tn4Access, String refTn4Access,
            String relationshipName) throws IOException, SQLException {
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Database db = conn.getDbIO();
        Table t = db.getTable(tn4Access);
        Table rt = db.getTable(refTn4Access);
        RelationshipBuilder rb = new RelationshipBuilder(rt, t)
            .withName(relationshipName)
            .withReferentialIntegrity();
        ResultSet fkrs = conn.getHSQLDBConnection().getMetaData().getCrossReference(null, null,
                refTn4Hsqldb.toUpperCase(Locale.ROOT), null, null, tn4Hsqldb.toUpperCase(Locale.ROOT));
        Metadata mt = new Metadata(conn);
        while (fkrs.next()) {
            /*
             * The following check was added for ticket #16.
             *
             * Limitation: If the user wants to create more than one relationship between the same two tables
             * then all of the relationships must be explicitly named.
             */
            if (relationshipName == null || fkrs.getString(FK_NAME).equalsIgnoreCase(tn4Hsqldb + "_" + relationshipName)) {
                String colName = fkrs.getString(FKCOLUMN_NAME);
                colName = mt.getColumnName(tn4Hsqldb, colName);
                String rcolName = fkrs.getString(PKCOLUMN_NAME);
                rcolName = mt.getColumnName(refTn4Hsqldb, rcolName);
                rb.addColumns(rcolName, colName);
                short dr = fkrs.getShort("DELETE_RULE");
                short ur = fkrs.getShort("UPDATE_RULE");
                switch (dr) {
                case DatabaseMetaData.importedKeyCascade:
                    rb.withCascadeDeletes();
                    break;
                case DatabaseMetaData.importedKeySetNull:
                    rb.withCascadeNullOnDelete();
                    break;
                default:
                    break;
                }
                if (ur == DatabaseMetaData.importedKeyCascade) {
                    rb.withCascadeUpdates();
                }
            }
        }
        rb.toRelationship(db);

    }

    public void dropForeignKey(String relationshipName) throws IOException {
        relationshipName = escape4Access(relationshipName);
        UcanaccessConnection conn = UcanaccessConnection.requireBoundConnection();
        Database db = conn.getDbIO();
        Table tbl = db.getSystemTable(SYS_RELATIONSHIPS);
        IndexCursor crsr = CursorBuilder.createCursor(tbl.getIndex("szRelationship"));
        Row r = crsr.findRowByEntry(relationshipName);
        if (r != null) {
            while (r != null) {
                tbl.deleteRow(r);
                r = crsr.findRowByEntry(relationshipName);
            }
            tbl = db.getSystemTable("MSysObjects");
            crsr = CursorBuilder.createCursor(tbl.getIndex("ParentIdName"));
            Map<String, Object> rowPattern = new HashMap<>();
            rowPattern.put("Name", "Relationships");
            rowPattern.put("Type", 3);
            if (crsr.findFirstRow(rowPattern)) {
                Integer relationshipsId = crsr.getCurrentRow().getInt("Id");
                r = crsr.findRowByEntry(relationshipsId, relationshipName);
                if (r != null) {
                    Integer relationshipId = r.getInt("Id");
                    tbl.deleteRow(r);
                    tbl = db.getSystemTable("MSysACEs");
                    crsr = CursorBuilder.createCursor(tbl.getIndex("ObjectId"));
                    r = crsr.findRowByEntry(relationshipId);
                    while (r != null) {
                        tbl.deleteRow(r);
                        r = crsr.findRowByEntry(relationshipId);
                    }
                }
            }
        }
    }

}
