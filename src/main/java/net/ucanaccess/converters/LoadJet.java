package net.ucanaccess.converters;

import io.github.spannm.jackcess.*;
import io.github.spannm.jackcess.Database.FileFormat;
import io.github.spannm.jackcess.PropertyMap.Property;
import io.github.spannm.jackcess.complex.ComplexValueForeignKey;
import io.github.spannm.jackcess.impl.ColumnImpl;
import io.github.spannm.jackcess.impl.ColumnImpl.AutoNumberGenerator;
import io.github.spannm.jackcess.impl.IndexData;
import io.github.spannm.jackcess.impl.IndexImpl;
import io.github.spannm.jackcess.impl.query.QueryFormat;
import io.github.spannm.jackcess.impl.query.QueryImpl;
import io.github.spannm.jackcess.query.Query;
import net.ucanaccess.complex.ComplexBase;
import net.ucanaccess.converters.TypesMap.AccessType;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.ext.FunctionType;
import net.ucanaccess.jdbc.BlobKey;
import net.ucanaccess.jdbc.DBReference;
import net.ucanaccess.triggers.*;
import net.ucanaccess.type.ObjectType;
import net.ucanaccess.util.Try;
import net.ucanaccess.util.WarningLog;
import org.hsqldb.error.ErrorCode;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.*;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.Date;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

public class LoadJet {
    private static final AtomicInteger NAMING_COUNTER = new AtomicInteger(0);

    /**
     * Order of argument types for overloaded functions. HSQLDB takes the first overload when an argument is a Null
     * literal; with text first, the results come closest to Access, e.g. IsNumeric(Null) and IsDate(Null) are false.
     */
    private static final List<AccessType>                            ARGUMENT_TYPE_ORDER = List.of(
        AccessType.MEMO, AccessType.TEXT,
        AccessType.DOUBLE, AccessType.NUMERIC, AccessType.LONG,
        AccessType.DATETIME, AccessType.YESNO);
    /**
     * Order in which functions are created: getDeclaredMethods returns the methods in no particular order, which made
     * the overload chosen for a Null argument change from run to run.
     */
    private static final Comparator<Map.Entry<Method, FunctionType>> FUNCTION_ORDER      =
        Comparator.<Map.Entry<Method, FunctionType>, String>comparing(e -> e.getValue().functionName().toUpperCase(Locale.ROOT))
            .thenComparingInt(e -> e.getValue().argumentTypes().length)
            .thenComparing(e -> argumentTypeRanks(e.getValue()))
            .thenComparing(e -> e.getKey().toGenericString());

    private final Logger               logger;
    private final WarningLog           warnings;
    private final Connection           conn;
    private final Database             dbIO;
    private boolean                    err;
    private final FunctionsLoader      functionsLoader   = new FunctionsLoader();
    private final List<String>         loadedIndexes     = new ArrayList<>();
    private final List<String>         loadedQueries     = new ArrayList<>();
    private final List<String>         loadedProcedures  = new ArrayList<>();
    private final List<String>         loadedTables      = new ArrayList<>();
    private final TablesLoader         tablesLoader      = new TablesLoader();
    private final TriggersLoader       triggersGenerator = new TriggersLoader();
    private final ViewsLoader          viewsLoader       = new ViewsLoader();
    private boolean                    sysSchema;
    private boolean                    ff1997;
    private boolean                    skipIndexes;
    private final Metadata             metadata;

    public LoadJet(Connection conn, Database dbIO) {
        logger = System.getLogger(getClass().getName());
        warnings = new WarningLog(logger);
        this.conn = conn;
        this.dbIO = dbIO;
        try {
            ff1997 = FileFormat.V1997.equals(dbIO.getFileFormat());
        } catch (Exception ex) {
            warnings.warn(ex, "Cannot determine the file format of {0}: {1}", dbIO, ex.getMessage());
        }
        metadata = new Metadata(conn);
    }

    public void loadDefaultValues(Table t) throws SQLException, IOException {
        try {
            tablesLoader.addTriggersColumnDefault(t);
        } finally {
            warnings.summarize();
        }
    }

    public void loadDefaultValues(Column cl) throws SQLException, IOException {
        try {
            tablesLoader.addTriggerColumnDefault(cl);
        } finally {
            warnings.summarize();
        }
    }

    public String defaultValue4SQL(Column cl) throws IOException {
        Object defVal = cl.getProperties().getValue(PropertyMap.DEFAULT_VALUE_PROP);
        return defVal == null ? null : tablesLoader.defaultValue4SQL(defVal, cl.getType());
    }

    private static boolean hasAutoNumberColumn(Table t) {
        return t.getColumns().stream().anyMatch(col -> col.isAutoNumber() || DataType.BOOLEAN.equals(col.getType()));
    }

    public void addFunctions(Class<?> clazz) {
        try {
            functionsLoader.addFunctions(clazz, false);
        } finally {
            warnings.summarize();
        }
    }

    private void exec(String expression, boolean logging) throws SQLException {
        try (Statement st = conn.createStatement()) {
            if (logging) {
                logger.log(Level.DEBUG, "Executing {0}", expression);
            }
            st.executeUpdate(expression);
        } catch (SQLException ex) {
            if (logging && ex.getErrorCode() != TablesLoader.HSQL_FK_ALREADY_EXISTS) {
                warnings.warn(ex, "Cannot execute {0}: {1}", expression, ex.getMessage());
            }
            throw ex;
        }
    }

    private String escapeIdentifier(String tn) {
        return SQLConverter.escapeIdentifier(tn, conn);
    }

    public SQLWarning getLoadingWarnings() {
        if (viewsLoader.notLoaded.isEmpty() && tablesLoader.unresolvedTables.isEmpty()) {
            return null;
        }
        SQLWarning sqlw = null;
        for (String s : viewsLoader.notLoaded.keySet()) {
            String message = s.isEmpty() ? "Cannot load views" : "Cannot load view " + s + ' ' + viewsLoader.notLoaded.get(s);
            if (sqlw == null) {
                sqlw = new SQLWarning(message, SqlState.WARNING.getCode());
            } else {
                sqlw.setNextWarning(new SQLWarning(message, SqlState.WARNING.getCode()));
            }
        }
        for (String s : viewsLoader.notLoadedProcedure.keySet()) {
            String message = s.isEmpty() ? "Cannot load procedures" : "Cannot load procedure " + s + ' ' + viewsLoader.notLoadedProcedure.get(s);
            if (sqlw == null) {
                sqlw = new SQLWarning(message, SqlState.WARNING.getCode());
            } else {
                sqlw.setNextWarning(new SQLWarning(message, SqlState.WARNING.getCode()));
            }
        }
        for (String s : tablesLoader.unresolvedTables) {
            String message = "Cannot resolve table " + s;
            if (sqlw == null) {
                sqlw = new SQLWarning(message, SqlState.WARNING.getCode());
            } else {
                sqlw.setNextWarning(new SQLWarning(message, SqlState.WARNING.getCode()));
            }
        }
        return sqlw;
    }

    public void resetFunctionsDefault() {
        functionsLoader.resetDefault();
    }

    @SuppressWarnings("PMD.UseTryWithResources")
    public void loadDB() throws SQLException, IOException {
        try {
            functionsLoader.loadMappedFunctions();
            tablesLoader.loadTables();
            viewsLoader.loadViews();
            conn.commit();
            SQLConverter.cleanEscaped();
        } finally {
            logger.log(Level.DEBUG, "Loaded tables: {0}", loadedTables);
            logger.log(Level.DEBUG, "Loaded queries: {0}", loadedQueries);
            logger.log(Level.DEBUG, "Loaded procedures: {0}", loadedProcedures);
            logger.log(Level.DEBUG, "Loaded indexes: {0}", loadedIndexes);
            warnings.summarize();
            conn.close();
        }
    }

    public void synchronisationTriggers(String tableName, boolean hasAutoNumberColumn, boolean hasAppendOnly)
            throws SQLException {
        triggersGenerator.synchronisationTriggers(tableName, hasAutoNumberColumn, hasAppendOnly);
    }

    @SuppressWarnings("java:S2077") // evaluates a column default expression read from the database file by design
    public Object tryDefault(Object def) {
        try (Statement st = conn.createStatement()) {
            ResultSet rs = st.executeQuery(String.format("SELECT %s FROM DUAL", def));
            if (rs.next()) {
                return rs.getObject(1);
            }
            return null;
        } catch (Exception ex) {
            return null;
        }
    }

    public void setSysSchema(boolean sysSchema) {
        this.sysSchema = sysSchema;
    }

    public void setSkipIndexes(boolean skipIndexes) {
        this.skipIndexes = skipIndexes;
    }

    /**
     * Returns the ranks of the argument types of a function as text, two digits per argument. The rank is the position
     * in {@link #ARGUMENT_TYPE_ORDER}, from 00 for MEMO to 06 for YESNO; all other types share the rank 07. As
     * {@link #FUNCTION_ORDER} compares only overloads with the same number of arguments, the texts have the same length
     * and sort like the ranks, argument by argument from the left. For example:
     * <ul>
     * <li>{@code (MEMO)} gives {@code "00"}, {@code (DOUBLE)} gives {@code "02"}, so Len(MEMO) comes before Len(DOUBLE)
     * and Len(Null) calls the text overload,</li>
     * <li>{@code (MEMO, DOUBLE)} gives {@code "0002"} and {@code (DATETIME, MEMO)} gives {@code "0500"}, so the first
     * argument decides,</li>
     * <li>{@code (DOUBLE, COMPLEX)} gives {@code "0207"}, as COMPLEX is not in the list.</li>
     * </ul>
     *
     * @param func function annotation
     * @return two digits per argument
     */
    private static String argumentTypeRanks(FunctionType func) {
        return Stream.of(func.argumentTypes())
            .map(t -> ARGUMENT_TYPE_ORDER.contains(t) ? ARGUMENT_TYPE_ORDER.indexOf(t) : ARGUMENT_TYPE_ORDER.size())
            .map(r -> String.format("%02d", r))
            .collect(Collectors.joining());
    }

    private final class FunctionsLoader {

        private final Set<String> functionDefinitions = new LinkedHashSet<>();

        /**
         * Adds the aggregates First and Last for the column types of Access. Without an exact match, HSQLDB takes the last
         * suitable overload, which made First of a number column return a boolean; SMALLINT is written in SQL, as HSQLDB
         * passes a Short that the Java aggregate cannot take.
         */
        private void addAggregates() {
            functionDefinitions.addAll(List.of(
                getAggregate("last", "LONGVARCHAR"),
                getAggregate("last", "DECIMAL(100,10)"),
                getAggregate("last", "BOOLEAN"),
                getAggregate("last", "DOUBLE"),
                getAggregate("last", "BIGINT"),
                getAggregate("last", "INTEGER"),
                getAggregate("first", "LONGVARCHAR"),
                getAggregate("first", "DECIMAL(100,10)"),
                getAggregate("first", "BOOLEAN"),
                getAggregate("first", "DOUBLE"),
                getAggregate("first", "BIGINT"),
                getAggregate("first", "INTEGER"),
                getLastSql("TIMESTAMP"),
                getLastSql("SMALLINT"),
                getFirstSql("TIMESTAMP"),
                getFirstSql("SMALLINT")));
        }

        /**
         * Returns an aggregate Last in SQL for a type that HSQLDB does not pass to a Java aggregate.
         *
         * @param type SQL type
         * @return statement creating the aggregate
         */
        private String getLastSql(String type) {
            return "CREATE AGGREGATE FUNCTION last(IN val " + type + ", IN flag boolean, INOUT ts " + type + ", INOUT counter INT) "
                 + "RETURNS " + type + " CONTAINS SQL BEGIN ATOMIC IF flag THEN RETURN ts; "
                 + "ELSE IF counter IS NULL THEN SET counter = 0; END IF; SET counter = counter + 1; "
                 + "SET ts = val; RETURN NULL; END IF; END";
        }

        /**
         * Returns an aggregate First in SQL for a type that HSQLDB does not pass to a Java aggregate.
         *
         * @param type SQL type
         * @return statement creating the aggregate
         */
        private String getFirstSql(String type) {
            return "CREATE AGGREGATE FUNCTION First(IN val " + type + ", IN flag boolean, INOUT ts " + type + " , INOUT counter INT) "
                 + "RETURNS " + type + " CONTAINS SQL BEGIN ATOMIC IF flag THEN RETURN ts; "
                 + "ELSE IF counter IS NULL THEN SET counter = 0; END IF; SET counter = counter + 1; "
                 + "IF counter = 1 THEN SET ts = val; END IF; RETURN NULL; END IF; END";
        }

        private void addFunction(String functionName, String javaMethodName, String returnType, String... paramTypes) {
            StringBuilder code = new StringBuilder();
            if (DBReference.is2xx()) {
                String parms = IntStream.rangeClosed(1, paramTypes.length).mapToObj(i -> "par" + i + ' ' + paramTypes[i - 1]).collect(Collectors.joining(", "));
                code.append("CREATE FUNCTION ").append(functionName)
                    .append('(').append(parms).append(')')
                    .append(" RETURNS ").append(returnType)
                    .append(" LANGUAGE JAVA DETERMINISTIC NO SQL EXTERNAL NAME ")
                    .append("'CLASSPATH:").append(javaMethodName).append("'");
            } else {
                code.append("CREATE ALIAS ")
                    .append(functionName)
                    .append(" FOR \"").append(javaMethodName).append("\"");
            }
            functionDefinitions.add(code.toString());
        }

        private void addFunctions(Class<?> clazz, boolean cswitch) {
            Map<String, String> tmap = TypesMap.getAccess2HsqlTypesMap();

            List<Map.Entry<Method, FunctionType>> entries = new ArrayList<>();
            for (Method method : clazz.getDeclaredMethods()) {
                Stream.of(method.getAnnotations())
                    .filter(ant -> ant.annotationType().equals(FunctionType.class))
                    .map(FunctionType.class::cast)
                    .forEach(func -> entries.add(Map.entry(method, func)));
            }
            entries.sort(FUNCTION_ORDER);
            for (Map.Entry<Method, FunctionType> entry : entries) {
                FunctionType func = entry.getValue();
                String methodName = clazz.getName() + '.' + entry.getKey().getName();
                String functionName = Objects.requireNonNullElse(func.functionName(), methodName);
                AccessType[] acts = func.argumentTypes();
                String returnType = functionType(tmap, func.returnType());
                String[] args = new String[acts.length];
                for (int i = 0; i < args.length; i++) {
                    args[i] = functionType(tmap, acts[i]);
                }
                if (func.namingConflict()) {
                    SQLConverter.addWAFunctionName(functionName);
                    functionName += "WA";
                }
                addFunction(functionName, methodName, returnType, args);
            }
            createFunctions();
            if (cswitch) {
                createSwitch();
                createChoose();
            }
        }

        /**
         * Returns the HSQLDB type of a function argument or result. A plain DECIMAL has the scale 0 in HSQLDB, which
         * would cut off the decimal places of every NUMERIC argument, so functions use the largest scale of Access.
         */
        private String functionType(Map<String, String> tmap, AccessType type) {
            if (AccessType.NUMERIC.equals(type)) {
                return "DECIMAL(100, 28)";
            }
            String hsqlType = tmap.getOrDefault(type.name(), type.name());
            return AccessType.TEXT.equals(type) ? hsqlType + "(255)" : hsqlType;
        }

        private void resetDefault() {
            Class<?> clazz = Functions.class;
            Method[] mths = clazz.getDeclaredMethods();
            for (Method mth : mths) {
                Annotation[] ants = mth.getAnnotations();
                for (Annotation ant : ants) {
                    if (ant.annotationType().equals(FunctionType.class)) {
                        FunctionType ft = (FunctionType) ant;
                        String functionName = ft.functionName();

                        if (ft.namingConflict()) {
                            SQLConverter.addWAFunctionName(functionName);
                        }

                    }
                }
            }

        }

        private void createFunctions() {
            for (String functionDef : functionDefinitions) {
                Try.catching(() -> exec(functionDef, true))
                    .orElse(e -> warnings.warn(e, "Failed to create function {0}: {1}", functionDef, e.toString()));
            }

            functionDefinitions.clear();
        }

        private void createSwitch() {
            List<DataType> dtypes = List.of(
                DataType.BINARY, DataType.BOOLEAN, DataType.SHORT_DATE_TIME,
                DataType.INT, DataType.LONG, DataType.DOUBLE, DataType.MONEY, DataType.NUMERIC,
                DataType.COMPLEX_TYPE, DataType.MEMO);

            for (DataType dtype : dtypes) {
                String type = TypesMap.map2hsqldb(dtype);

                for (int i = 1; i < 10; i++) {
                    StringBuilder header = new StringBuilder("CREATE FUNCTION SWITCH(");
                    StringBuilder body = new StringBuilder(" (CASE");
                    String comma = "";
                    for (int j = 0; j < i; j++) {
                        body.append(" WHEN B").append(j).append(" THEN V").append(j);
                        header.append(comma);
                        comma = ", ";
                        header.append('B').append(j).append(" BOOLEAN").append(comma)
                              .append('V').append(j).append(' ').append(type);
                    }
                    body.append(" END)");
                    header.append(") RETURNS ").append(type).append(" RETURN").append(body);

                    Try.catching(() -> exec(header.toString(), true))
                        .orElse(ex -> warnings.warn(ex, "Failed to create function {0}: {1}", header, ex.toString()));
                }
            }

        }

        /**
         * Creates the function Choose for up to nine values of the same type. Like in Access, the index is truncated
         * to a whole number and an index out of range returns {@code null}.
         */
        private void createChoose() {
            List<DataType> dtypes = List.of(
                DataType.BOOLEAN, DataType.SHORT_DATE_TIME,
                DataType.INT, DataType.LONG, DataType.DOUBLE, DataType.MONEY, DataType.NUMERIC, DataType.MEMO);

            for (DataType dtype : dtypes) {
                String type = TypesMap.map2hsqldb(dtype);

                for (int i = 1; i < 10; i++) {
                    StringBuilder header = new StringBuilder("CREATE FUNCTION CHOOSE(I DOUBLE");
                    StringBuilder body = new StringBuilder(" (CASE CAST(FLOOR(I) AS INTEGER)");
                    for (int j = 0; j < i; j++) {
                        header.append(", V").append(j).append(' ').append(type);
                        body.append(" WHEN ").append(j + 1).append(" THEN V").append(j);
                    }
                    body.append(" END)");
                    header.append(") RETURNS ").append(type).append(" RETURN").append(body);

                    Try.catching(() -> exec(header.toString(), true))
                        .orElse(ex -> warnings.warn(ex, "Failed to create function {0}: {1}", header, ex.toString()));
                }
            }
        }

        private String getAggregate(String functionName, String type) {
            return "CREATE AGGREGATE FUNCTION " + functionName + "(IN val " + type + ", IN flag BOOLEAN, INOUT register "
                + type + ", INOUT counter INT) RETURNS " + type + " NO SQL LANGUAGE JAVA "
                + "EXTERNAL NAME 'CLASSPATH:net.ucanaccess.converters.FunctionsAggregate." + functionName + "'";
        }

        private void loadMappedFunctions() {
            addFunctions(Functions.class, true);
            addAggregates();
            createFunctions();
        }
    }

    private final class TablesLoader {
        private static final int    HSQL_FK_ALREADY_EXISTS   = -ErrorCode.X_42528;      // -5528;
        private static final int    HSQL_UK_ALREADY_EXISTS   = -ErrorCode.X_42522;      // -5522
        private static final int    HSQL_NOT_NULL            = -ErrorCode.X_23502;
        private static final int    HSQL_FK_VIOLATION        = -ErrorCode.X_23503;
        private static final int    HSQL_UK_VIOLATION        = -ErrorCode.X_23505;
        private static final String SYSTEM_SCHEMA            = "SYS";
        private static final int    DEFAULT_STEP             = 2000;

        private final List<String>              unresolvedTables         = new ArrayList<>();
        private final Map<String, List<String>> calculatedFieldsTriggers = new LinkedHashMap<>();
        private final List<String>              loadingOrder             = new ArrayList<>();
        private final Set<Column>               alreadyIndexed           = new LinkedHashSet<>();
        private final Set<String>               readOnlyTables           = new LinkedHashSet<>();

        private String commaSeparated(List<? extends Index.Column> columns, boolean escape) {
            String comma = "";
            StringBuilder sb = new StringBuilder(" (");
            for (Index.Column cd : columns) {
                String cl = escape ? escapeIdentifier(cd.getColumn().getName()) : cd.getColumn().getName();
                sb.append(comma).append(cl);
                comma = ",";
            }
            return sb.append(") ").toString();
        }

        private String schema(String name, boolean systemTable) {
            if (systemTable) {
                return SYSTEM_SCHEMA + '.' + name;
            }
            return name;
        }

        private DataType getReturnType(Column col) throws IOException {
            if (col.getProperties().get(PropertyMap.EXPRESSION_PROP) == null
                || col.getProperties().get(PropertyMap.RESULT_TYPE_PROP) == null) {
                return null;
            }
            byte pos = (Byte) col.getProperties().get(PropertyMap.RESULT_TYPE_PROP).getValue();
            return DataType.fromByte(pos);
        }

        private String getHsqldbColumnType(Column col) throws IOException {
            String htype;
            DataType dtyp = col.getType();
            DataType rtyp = getReturnType(col);
            boolean calcType = false;
            if (rtyp != null) {
                dtyp = rtyp;
                calcType = true;
            }

            if (dtyp.equals(DataType.TEXT)) {
                int ln = ff1997 ? col.getLength() : col.getLengthInUnits();
                htype = "VARCHAR(" + ln + ')';
            } else if (dtyp.equals(DataType.NUMERIC) && (col.getScale() > 0 || calcType)) {
                if (calcType) {
                    htype = "NUMERIC(100 ,4)";
                } else {
                    htype = "NUMERIC(" + (col.getPrecision() > 0 ? col.getPrecision() : 100) + ',' + col.getScale() + ')';
                }
            } else if (dtyp.equals(DataType.FLOAT)) {
                if (calcType) {
                    htype = "NUMERIC(" + (col.getPrecision() > 0 ? col.getPrecision() : 100) + ',' + 7 + ')';
                } else {
                    Object dps = null;
                    Object dpso = col.getProperties().get("DecimalPlaces");
                    if (dpso != null) {
                        dps = col.getProperties().get("DecimalPlaces").getValue();
                    }
                    byte dp = dps == null || (Byte) dps < 0 ? 7 : (Byte) dps;

                    htype = "NUMERIC(" + (col.getPrecision() > 0 ? col.getPrecision() : 100) + ',' + dp + ')';
                }
            } else {
                htype = TypesMap.map2hsqldb(dtyp);
            }
            return htype;
        }

        private String getCalculatedFieldTrigger(String ntn, Column col, boolean isCreate) throws IOException {
            DataType dt = getReturnType(col);
            String fun = null;
            if (isNumeric(dt)) {
                fun = "formulaToNumeric";
            } else if (isBoolean(dt)) {
                fun = "formulaToBoolean";
            } else if (isDate(dt)) {
                fun = "formulaToDate";
            } else if (isTextual(dt)) {
                fun = "formulaToText";
            }
            String call = fun == null ? "%s" : fun + "(%s,'" + dt.name() + "')";
            String ecl = procedureEscapingIdentifier(col.getName()).replace("%", "%%");

            return isCreate
                ? "CREATE TRIGGER expr%d BEFORE INSERT ON " + ntn + " REFERENCING NEW AS newrow FOR EACH ROW "
                    + " BEGIN ATOMIC SET newrow." + ecl + " = " + call + "; END "
                : "CREATE TRIGGER expr%d BEFORE UPDATE ON " + ntn
                    + " REFERENCING NEW AS newrow OLD AS OLDROW FOR EACH ROW BEGIN ATOMIC IF %s THEN "
                    + " SET newrow." + ecl + " = " + call + "; ELSEIF newrow." + ecl + " <> oldrow." + ecl
                    + " THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '"
                    + "The following column is not updatable: " + col.getName().replace("%", "%%")
                    + "'; END IF; END ";
        }

        private boolean isNumeric(DataType dt) {
            return typeGroup(dt, DataType.NUMERIC, DataType.MONEY, DataType.DOUBLE, DataType.FLOAT, DataType.LONG,
                DataType.INT, DataType.BYTE);
        }

        private boolean isDate(DataType dt) {
            return typeGroup(dt, DataType.SHORT_DATE_TIME);
        }

        private boolean isBoolean(DataType dt) {
            return typeGroup(dt, DataType.BOOLEAN);
        }

        private boolean isTextual(DataType dt) {
            return typeGroup(dt, DataType.MEMO, DataType.TEXT);
        }

        private boolean typeGroup(DataType dt, DataType... gr) {
            for (DataType el : gr) {
                if (el.equals(dt)) {
                    return true;
                }
            }
            return false;
        }

        private void createSyncrTable(Table t, boolean systemTable) throws SQLException, IOException {
            createSyncrTable(t, systemTable, true);
        }

        private void createSyncrTable(Table t, boolean systemTable, boolean constraints) throws SQLException, IOException {

            String tn = t.getName();
            if ("DUAL".equalsIgnoreCase(tn)) {
                SQLConverter.setDualUsedAsTableName(true);
            }
            StringBuilder check = new StringBuilder();
            String ntn = SQLConverter.preEscapingIdentifier(tn);

            int seq = metadata.newTable(tn, ntn, ObjectType.TABLE);
            ntn = SQLConverter.completeEscaping(ntn);
            ntn = SQLConverter.checkLang(ntn, conn);
            ntn = schema(ntn, systemTable);

            StringBuilder sbC = new StringBuilder("CREATE CACHED TABLE ").append(ntn).append('(');

            String comma = "";
            for (Column col : t.getColumns()) {
                if ("USER".equalsIgnoreCase(col.getName())) {
                    warnings.warn("You should not use the ''user'' reserved word as column name in table {0} "
                        + "(it refers to the database user). "
                        + "Escape it in your SQL e.g. SELECT [user] FROM table WHERE [user] = ''Joe''", t.getName());
                }
                String expr = getExpression(col);
                if (expr != null && constraints) {
                    String tgrI = getCalculatedFieldTrigger(ntn, col, true);
                    String tgrU = getCalculatedFieldTrigger(ntn, col, false);
                    List<String> triggers = calculatedFieldsTriggers.computeIfAbsent(tn, k -> new ArrayList<>());
                    triggers.add(String.format(tgrI, NAMING_COUNTER.getAndIncrement(), SQLConverter.convertFormula(expr)));
                    String uc = getUpdateConditions(col);
                    if (!uc.isEmpty()) {
                        triggers.add(String.format(tgrU, NAMING_COUNTER.getAndIncrement(), uc, SQLConverter.convertFormula(expr)));
                    }

                }

                String cn = SQLConverter.preEscapingIdentifier(col.getName());
                String colType = col.getType().name();
                if (col.isAutoNumber()) {
                    ColumnImpl cli = (ColumnImpl) col;
                    AutoNumberGenerator ang = cli.getAutoNumberGenerator();
                    if (ang.getType().equals(DataType.LONG)) {
                        colType = "COUNTER";
                    }

                } else if (DataType.GUID.equals(col.getType())) {
                    colType = "REPLICATIONID"; // a GUID without autonumber is not auto increment
                } else if (col.isHyperlink()) {
                    colType = "HYPERLINK";
                }
                metadata.newColumn(col.getName(), cn, colType, seq);
                if (expr != null && constraints) {
                    metadata.calculatedField(t.getName(), col.getName());
                }
                cn = SQLConverter.completeEscaping(cn);
                cn = SQLConverter.checkLang(cn, conn);
                sbC.append(comma).append(cn).append(' ').append(getHsqldbColumnType(col));
                if (DataType.FLOAT.equals(col.getType())) {
                    check.append(", check (3.4028235E+38>=").append(cn).append(" AND -3.4028235E+38<=").append(cn)
                            .append(")");
                }

                PropertyMap pm = col.getProperties();
                Object required = pm.getValue(PropertyMap.REQUIRED_PROP);
                if (constraints && required instanceof Boolean && (boolean) required) {
                    sbC.append(" NOT NULL ");
                }
                comma = ",";
            }

            sbC.append(check).append(")");
            exec(sbC.toString(), true);

        }

        private String getExpression(Column column) throws IOException {
            PropertyMap map = column.getProperties();
            Property exprp = map.get(PropertyMap.EXPRESSION_PROP);

            if (exprp != null) {
                Table tl = column.getTable();
                String expr = SQLConverter.convertPowOperator((String) exprp.getValue());
                for (Column col : tl.getColumns()) {
                    expr = expr.replaceAll("\\[(?i)(" + Pattern.quote(col.getName()) + ")\\]", "newrow.$0");
                }
                return expr;
            }
            return null;
        }

        private String getUpdateConditions(Column col) throws IOException {
            PropertyMap map = col.getProperties();
            Property exprp = map.get(PropertyMap.EXPRESSION_PROP);

            if (exprp != null) {
                Set<String> setu = SQLConverter.getFormulaDependencies(exprp.getValue().toString());

                if (!setu.isEmpty()) {
                    String or = "";
                    StringBuilder cw = new StringBuilder();
                    for (String dep : setu) {
                        dep = escapeIdentifier(dep);
                        cw.append(or).append("oldrow.").append(dep).append("<>").append("newrow.").append(dep);
                        or = " OR ";
                    }

                    return cw.toString();
                }

            }
            return " FALSE ";
        }

        private String procedureEscapingIdentifier(String name) {
            return SQLConverter.procedureEscapingIdentifier(escapeIdentifier(name));
        }

        private String defaultValue4SQL(Object defaulT, DataType dt) {
            if (defaulT == null) {
                return null;
            }
            String default4SQL = SQLConverter.convertSQL(" " + defaulT).getSql();
            if (default4SQL.trim().startsWith("=")) {
                default4SQL = default4SQL.trim().substring(1);
            }
            if (dt.equals(DataType.BOOLEAN)
                    && ("=yes".equalsIgnoreCase(default4SQL) || "yes".equalsIgnoreCase(default4SQL))) {
                default4SQL = "true";
            }
            if (dt.equals(DataType.BOOLEAN)
                    && ("=no".equalsIgnoreCase(default4SQL) || "no".equalsIgnoreCase(default4SQL))) {
                default4SQL = "false";
            }
            if ((dt.equals(DataType.MEMO) || dt.equals(DataType.TEXT))
                    && (!defaulT.toString().startsWith("\"") || !defaulT.toString().endsWith("\""))

            ) {
                default4SQL = "'" + default4SQL.replace("'", "''") + "'";
            }
            return default4SQL;
        }

        private String createTriggerColumnDefault(Column col, String ntn) throws IOException, SQLException {
            PropertyMap pm = col.getProperties();
            String ncn = procedureEscapingIdentifier(col.getName());
            Object defVal = pm.getValue(PropertyMap.DEFAULT_VALUE_PROP);

            if (defVal != null && !"GenGUID()".equals(defVal)) {
                String default4SQL = defaultValue4SQL(defVal, col.getType());
                String defStr = defVal.toString().trim();
                // a function call like NOW() or DATE(), not a parenthesized expression like (1+2)
                boolean defIsFunction = defStr.endsWith(")") && defStr.contains("(") && !defStr.startsWith("(");
                if (defIsFunction) {
                    metadata.columnDef(col.getTable().getName(), col.getName(), defVal.toString());
                }
                boolean isNull = "null".equalsIgnoreCase(String.valueOf(default4SQL));
                Object defFound = isNull ? default4SQL : tryDefault(default4SQL);
                if (!isNull && defFound == null) {

                    warnings.warn("Unknown expression: {0} (default value of column {1} table {2})",
                        defVal, col.getName(), col.getTable().getName());
                } else {
                    if (defFound != null && !defIsFunction) {
                        metadata.columnDef(col.getTable().getName(), col.getName(), defFound.toString());
                    }
                    if (col.getType() == DataType.TEXT && defVal.toString().startsWith("'")
                        && defVal.toString().endsWith("'")
                        && defVal.toString().length() > col.getLengthInUnits()) {
                        warnings.warn("Default values should start and end with a double quote, "
                            + "the single quote is considered as part of the default value {0} "
                            + "(column {1}, table {2}). It may result in a data truncation error at run-time due to max column size {3}",
                            defVal, col.getName(), col.getTable().getName(), col.getLengthInUnits());
                    }
                    // a native column default keeps an explicit NULL on insert, a trigger cannot tell it apart
                    if (!defIsFunction && trySetNativeColumnDefault(ntn, col, defFound)) {
                        return null;
                    }
                    String triggerName = escapeIdentifier("tr_" + ntn + "_default" + NAMING_COUNTER.getAndIncrement());
                    return "CREATE TRIGGER " + triggerName + " BEFORE INSERT ON " + ntn
                        + " REFERENCING NEW ROW AS NEW FOR EACH ROW IF NEW." + ncn + " IS NULL THEN"
                        + " SET NEW." + ncn + " = " + default4SQL + "; END IF";
                }
            }
            return null;
        }

        /**
         * Sets a constant default value as HSQLDB column default.
         *
         * @return {@code true} if the default was set, {@code false} if it has to be handled by a trigger
         */
        private boolean trySetNativeColumnDefault(String ntn, Column col, Object value) {
            String literal = toSqlLiteral(value, col.getType());
            if (literal == null) {
                return false;
            }
            try {
                exec("ALTER TABLE " + ntn + " ALTER COLUMN " + escapeIdentifier(col.getName()) + " SET DEFAULT " + literal, false);
                return true;
            } catch (SQLException ex) {
                logger.log(Level.DEBUG, "Cannot set default {0} of column {1}, using a trigger: {2}", literal, col.getName(), ex.getMessage());
                return false;
            }
        }

        private String toSqlLiteral(Object value, DataType dt) {
            if (value == null) {
                return null;
            }
            switch (dt) {
                case BYTE:
                case INT:
                case LONG:
                case BIG_INT:
                case FLOAT:
                case DOUBLE:
                case MONEY:
                case NUMERIC:
                    return Try.catching(() -> new BigDecimal(value.toString().trim()).toPlainString()).orIgnore();
                case BOOLEAN:
                    return value instanceof Boolean ? value.toString().toUpperCase(Locale.US) : null;
                case TEXT:
                case MEMO:
                    return "'" + value.toString().replace("'", "''") + "'";
                default:
                    return null;
            }
        }

        private void addTriggerColumnDefault(Column col) throws SQLException, IOException {
            String tn = escapeIdentifier(col.getTable().getName());
            String trigger = createTriggerColumnDefault(col, tn);
            if (trigger != null) {
                exec(trigger, true);
            }
        }

        private void addTriggersColumnDefault(Table table) throws SQLException, IOException {
            String tn = escapeIdentifier(table.getName());
            for (Column col : table.getColumns()) {
                String trigger = createTriggerColumnDefault(col, tn);
                if (trigger != null) {
                    exec(trigger, true);
                }
            }
        }

        private int countFKs() throws IOException {
            int i = 0;
            for (String tn : loadingOrder) {
                UcanaccessTable table = new UcanaccessTable(dbIO.getTable(tn), tn);
                if (!unresolvedTables.contains(tn)) {
                    for (Index idxi : table.getIndexes()) {
                        // riw
                        IndexImpl idx = (IndexImpl) idxi;
                        if (idx.isForeignKey() && !idx.getReference().isPrimaryTable()) {
                            i++;
                        }
                    }
                }
            }
            return i;
        }

        private boolean reorder() throws IOException {
            int maxIteration = countFKs() + 1;

            for (int i = 0; i < maxIteration; i++) {
                boolean change = false;
                List<String> loadingOrder0 = new ArrayList<>(loadingOrder);
                for (String tn : loadingOrder0) {
                    UcanaccessTable table = new UcanaccessTable(dbIO.getTable(tn), tn);
                    if (!unresolvedTables.contains(tn)) {
                        for (Index idxi : table.getIndexes()) {
                            // riw
                            IndexImpl idx = (IndexImpl) idxi;
                            if (idx.isForeignKey() && !idx.getReference().isPrimaryTable() && !tryReorder(idx)) {
                                change = true;
                            }
                        }
                    }
                }

                if (!change) {
                    return true;
                }
            }

            return false;
        }

        private boolean tryReorder(Index idxi) throws IOException {
            IndexImpl idx = (IndexImpl) idxi;
            String ctn = idx.getTable().getName();
            String rtn = idx.getReferencedIndex().getTable().getName();
            int ict = loadingOrder.indexOf(ctn);
            int irt = loadingOrder.indexOf(rtn);
            if (ict < irt) {
                loadingOrder.remove(ctn);
                loadingOrder.add(irt, ctn);
                return false;
            }
            return true;
        }

        private void loadForeignKey(Index idxi, String ctn) throws IOException, SQLException {
            IndexImpl idx = (IndexImpl) idxi;
            String rtn = idx.getReferencedIndex().getTable().getName();
            List<IndexData.ColumnDescriptor> cls = idx.getColumns();
            if (cls.size() == 1) {
                alreadyIndexed.add(cls.get(0).getColumn());
            }
            String ntn = escapeIdentifier(ctn);
            if (ntn == null) {
                return;
            }
            String nin = escapeIdentifier(ctn + '_' + idx.getName());
            String colsIdx = commaSeparated(cls, true);
            String colsIdxRef = commaSeparated(idx.getReferencedIndex().getColumns(), true);

            StringBuilder ci = new StringBuilder("ALTER TABLE ").append(ntn)
              .append(" ADD CONSTRAINT ").append(nin);
            String nrt = escapeIdentifier(rtn);

            if (nrt == null) {
                return;
            }
            ci.append(" FOREIGN KEY ").append(colsIdx).append(" REFERENCES ").append(nrt).append(colsIdxRef);

            if (idx.getReference().isCascadeDeletes()) {
                ci.append(" ON DELETE CASCADE ");
            }
            if (idx.getReference().isCascadeUpdates()) {
                ci.append(" ON UPDATE CASCADE ");
            }
            try {
                exec(ci.toString(), true);
            } catch (SQLException ex) {
                if (ex.getErrorCode() == HSQL_FK_ALREADY_EXISTS) {
                    warnings.warn(ex, "Cannot create foreign key {0} on table {1}: {2}", nin, ntn, ex.getMessage());
                } else {
                    throw ex;
                }
            }
            loadedIndexes.add("FK on " + ntn + " Columns:" + commaSeparated(cls, false) + " References " + nrt
                    + " Columns:" + commaSeparated(idx.getReferencedIndex().getColumns(), false));
        }

        private void loadIndex(Index idx, String tn) throws SQLException {
            String ntn = escapeIdentifier(tn);
            if (ntn == null) {
                return;
            }
            String nin = idx.getName();
            nin = escapeIdentifier(tn + '_' + nin);
            boolean uk = idx.isUnique();
            boolean pk = idx.isPrimaryKey();
            if (!uk && !pk && idx.getColumns().size() == 1) {
                Column col = idx.getColumns().get(0).getColumn();
                if (alreadyIndexed.contains(col)) {
                    return;
                }
            }
            if (uk && idx.getColumns().size() == 1) {
                Column col = idx.getColumns().get(0).getColumn();
                DataType dt = col.getType();
                if (dt.equals(DataType.COMPLEX_TYPE)) {
                    return;
                }
            }

            StringBuilder ci = new StringBuilder("ALTER TABLE ").append(ntn);
            String colsIdx = commaSeparated(idx.getColumns(), true);
            if (pk) {
                ci.append(" ADD PRIMARY KEY ").append(colsIdx);
            } else if (uk) {
                ci.append(" ADD CONSTRAINT ").append(nin)
                  .append(" UNIQUE ").append(colsIdx);

            } else {
                ci = new StringBuilder("CREATE INDEX ").append(nin).append(" ON ").append(ntn).append(colsIdx);
            }
            try {
                exec(ci.toString(), true);
            } catch (SQLException ex) {
                if (HSQL_UK_ALREADY_EXISTS == ex.getErrorCode()) {
                    return;
                }
                if (idx.isUnique()) {
                    for (Index.Column cd : idx.getColumns()) {
                        if (cd.getColumn().getType().equals(DataType.COMPLEX_TYPE)) {
                            return;
                        }
                    }
                }
                warnings.warn(ex, "Cannot create index {0} on table {1}: {2}", nin, ntn, ex.getMessage());
                return;
            } catch (Exception ex) {
                warnings.warn(ex, "Cannot create index {0} on table {1}: {2}", nin, ntn, ex.getMessage());
                return;
            }
            String pre;
            if (pk) {
                pre = "Primary Key ";
            } else if (uk) {
                pre = "Index Unique ";
            } else {
                pre = "Index";
            }
            loadedIndexes.add(pre + " on " + tn + " Columns:" + commaSeparated(idx.getColumns(), false));

        }

        private void createTable(Table t) throws SQLException, IOException {
            createTable(t, false);
        }

        private void dropTable(Table t, boolean systemTable) throws SQLException {
            String tn = t.getName();

            String ntn = schema(escapeIdentifier(tn), systemTable);
            exec("DROP TABLE " + ntn + " CASCADE", false);
            metadata.dropTable(tn);
        }

        private void makeTableReadOnly(Table t, boolean systemTable) throws SQLException {
            String tn = t.getName();
            readOnlyTables.add(t.getName());
            String ntn = schema(escapeIdentifier(tn), systemTable);
            exec("SET TABLE " + ntn + " READONLY TRUE", false);
            loadedTables.add(tn + " READONLY");
        }

        private void recreate(Table t, boolean systemTable, Row rec, int errorCode) throws SQLException, IOException {
            String type = "";
            switch (errorCode) {
                case HSQL_FK_VIOLATION:
                    type = "Foreign Key";
                    break;
                case HSQL_NOT_NULL:
                    type = "Not Null";
                    break;
                case HSQL_UK_VIOLATION:
                    type = "Unique";
                    break;
                default:
                    break;
            }
            warnings.warn("Detected {0} constraint breach, table {1}, record {2}: making the table {3} read-only",
                type, t.getName(), rec, t.getName());

            dropTable(t, systemTable);
            createSyncrTable(t, systemTable, false);
            if (errorCode != HSQL_FK_VIOLATION) {
                loadTableFKs(t.getName(), false);
            }
            loadTableData(t, systemTable);
            makeTableReadOnly(t, systemTable);

        }

        private void createTable(Table t, boolean systemTable) throws SQLException, IOException {
            String tn = t.getName();
            if (tn.contains(" ")) {
                SQLConverter.addWhiteSpacedTableNames(tn);
            }
            String ntn = SQLConverter.escapeIdentifier(tn); // clean
            if (ntn == null) {
                return;
            }
            createSyncrTable(t, systemTable);
        }

        private boolean hasAppendOnly(Table t) {

            for (Column c : t.getColumns()) {
                if (c.isAppendOnly()) {
                    return true;
                }
            }
            return false;
        }

        private void loadTableData(Table t, boolean systemTable) throws IOException, SQLException {
            loadTableData(t, systemTable, false);
        }

        @SuppressWarnings("PMD.UseTryWithResources")
        private void loadTableData(Table t, boolean systemTable, boolean errorCheck) throws IOException, SQLException {
            TimeZone prevJackcessTimeZone = t.getDatabase().getTimeZone();
            t.getDatabase().setTimeZone(TimeZone.getTimeZone("UTC"));
            int step = errorCheck ? 1 : DEFAULT_STEP;
            int i = 0;
            PreparedStatement ps = null;

            try {
                Iterator<Row> it = t.iterator();

                while (it.hasNext()) {
                    Row row = it.next();
                    if (row == null) {
                        continue;
                    }
                    List<Object> values = new ArrayList<>();
                    if (ps == null) {
                        ps = sqlInsert(t, row, systemTable);
                    }
                    for (Map.Entry<String, Object> entry : row.entrySet()) {
                        values.add(value(entry.getValue(), t, entry.getKey(), row));
                    }
                    tablesLoader.execInsert(ps, values);

                    if (errorCheck || (i > 0 && i % step == 0) || !it.hasNext()) {
                        try {
                            ps.executeBatch();
                        } catch (SQLException ex) {
                            int ec = ex.getErrorCode();
                            if (!errorCheck && ec == HSQL_NOT_NULL) {
                                dropTable(t, systemTable);
                                createSyncrTable(t, systemTable, true);
                                loadTableData(t, systemTable, true);
                            } else {
                                if (ec == HSQL_NOT_NULL || ec == HSQL_FK_VIOLATION || ec == HSQL_UK_VIOLATION) {
                                    if (ec == HSQL_FK_VIOLATION) {
                                        warnings.warn(ex, "Foreign key violation in table {0}: {1}", t.getName(), ex.getMessage());
                                    }
                                    recreate(t, systemTable, row, ex.getErrorCode());
                                } else {
                                    throw ex;
                                }
                            }
                        }
                        if (errorCheck) {
                            conn.rollback();
                        } else {
                            conn.commit();
                        }
                    }
                    i++;

                }
                if (i != t.getRowCount() && step != 1) {
                    warnings.warn("Error in the metadata of the table {0}: the table''s row count in metadata is {1} "
                        + "but {2} records have been found and loaded by UCanAccess. "
                        + "All will work fine, but it''s better to repair your database",
                        t.getName(), t.getRowCount(), i);
                }
            } finally {
                if (ps != null) {
                    ps.close();
                }
                t.getDatabase().setTimeZone(prevJackcessTimeZone);
            }
        }

        private void loadTableFKs(String tn, boolean autoref) throws IOException, SQLException {
            if (readOnlyTables.contains(tn)) {
                return;
            }
            Table t = dbIO.getTable(tn);
            UcanaccessTable table = new UcanaccessTable(t, tn);
            if (t != null) {
                for (Index idxi : table.getIndexes()) {
                    // riw
                    IndexImpl idx = (IndexImpl) idxi;
                    if (idx.isForeignKey() && !idx.getReference().isPrimaryTable()) {
                        boolean isAuto = idx.getTable().getName().equals(idx.getReferencedIndex().getTable().getName());
                        if ((autoref && isAuto) || (!autoref && !isAuto)) {
                            loadForeignKey(idx, tn);
                        }
                    }
                }
            }
        }

        private void createCalculatedFieldsTriggers() {
            calculatedFieldsTriggers.forEach((tn, triggers) -> {
                if (!unresolvedTables.contains(tn)) {
                    triggers.forEach(t -> Try.catching(() -> exec(t, false))
                        .orElse(e -> warnings.warn(e, "Cannot create calculated field trigger on table {0}: {1}", tn, e.getMessage())));
                }
            });
        }

        private void loadTableIndexesUK(String tn) throws IOException, SQLException {
            Table t = dbIO.getTable(tn);
            UcanaccessTable table = new UcanaccessTable(t, tn);
            if (t != null) {
                for (Index idx : table.getIndexes()) {
                    if (!idx.isForeignKey() && (idx.isPrimaryKey() || idx.isUnique())) {
                        loadIndex(idx, tn);
                    }
                }
            }

        }

        private void loadTableIndexesNotUK(String tn) throws IOException, SQLException {
            Table t = dbIO.getTable(tn);
            UcanaccessTable table = new UcanaccessTable(t, tn);
            if (!skipIndexes && t != null) {
                for (Index idx : table.getIndexes()) {
                    if (!idx.isForeignKey() && !idx.isPrimaryKey() && !idx.isUnique()) {
                        loadIndex(idx, tn);
                    }
                }
            }

        }

        private void createTables() throws SQLException, IOException {

            metadata.createMetadata();

            for (String tn : dbIO.getTableNames()) {
                if (tn.startsWith("~")) {
                    logger.log(Level.DEBUG, "Skipping table ''{0}''", tn);
                    continue;
                }

                try {
                    // ask this database: the table of a link belongs to the linked database, where it may be named
                    // differently
                    TableMetaData tmd = dbIO.getTableMetaData(tn);
                    if (tmd != null && TableMetaData.Type.LINKED_ODBC == tmd.getType()) {
                        warnings.warn("Skipping table ''{0}'' (linked to an ODBC table)", tn);
                        unresolvedTables.add(tn);
                        continue;
                    }

                    Table jt = dbIO.getTable(tn);
                    if (jt == null) {
                        warnings.warn("No table ''{0}'' in database ''{1}''", tn, dbIO);
                        continue;
                    }

                    UcanaccessTable ut = new UcanaccessTable(jt, tn);
                    createTable(ut);
                    loadingOrder.add(ut.getName());

                } catch (Exception ex) {
                    warnings.warn(ex, "Failed to create table ''{0}'': {1}", tn, ex.getMessage());
                    unresolvedTables.add(tn);
                }

            }
        }

        private void createIndexesUK() throws SQLException, IOException {
            for (String tn : dbIO.getTableNames()) {
                if (!unresolvedTables.contains(tn)) {
                    loadTableIndexesUK(tn);
                    conn.commit();
                }
            }
        }

        private void createIndexesNotUK() throws SQLException, IOException {
            for (String tn : dbIO.getTableNames()) {
                if (!unresolvedTables.contains(tn)) {
                    loadTableIndexesNotUK(tn);
                    conn.commit();
                }
            }
        }

        private void createFKs() throws SQLException, IOException {
            for (String tn : dbIO.getTableNames()) {
                if (!unresolvedTables.contains(tn)) {
                    loadTableFKs(tn, false);
                    conn.commit();
                }
            }

        }

        private void createAutoFKs() throws SQLException, IOException {
            for (String tn : dbIO.getTableNames()) {
                if (!unresolvedTables.contains(tn)) {
                    try {
                        loadTableFKs(tn, true);
                    } catch (SQLException ex) {
                        UcanaccessTable t = new UcanaccessTable(dbIO.getTable(tn), tn);
                        makeTableReadOnly(t, false);
                    }
                    conn.commit();
                }
            }

        }

        private void loadTablesData() throws SQLException, IOException {
            for (String tn : loadingOrder) {
                if (!unresolvedTables.contains(tn)) {
                    UcanaccessTable t = new UcanaccessTable(dbIO.getTable(tn), tn);
                    try {
                        loadTableData(t, false);
                        conn.commit();
                    } catch (Exception ex) {
                        skipUnreadableTable(t, ex);
                    }
                }
            }
        }

        /**
         * Drops a table whose data cannot be read, so that the remaining tables can still be loaded.
         */
        private void skipUnreadableTable(Table t, Exception ex) throws SQLException {
            String tn = t.getName();
            warnings.warn(ex, "Failed to load data of table ''{0}'', skipping it: {1}", tn, ex.getMessage());
            conn.rollback();
            dropTable(t, false);
            readOnlyTables.remove(tn);
            unresolvedTables.add(tn);
        }

        private void createTriggers() throws IOException, SQLException {

            for (String tn : loadingOrder) {
                if (!unresolvedTables.contains(tn) && !readOnlyTables.contains(tn)) {
                    UcanaccessTable t = new UcanaccessTable(dbIO.getTable(tn), tn);
                    createSyncrTriggers(t);
                }
            }
            createCalculatedFieldsTriggers();
        }

        private void createSystemTables() throws SQLException, IOException {
            if (sysSchema) {
                createSystemSchema();
                for (String tn : dbIO.getSystemTableNames()) {
                    try {
                        UcanaccessTable t = new UcanaccessTable(dbIO.getSystemTable(tn), tn);
                        createTable(t, true);
                        loadTableData(t, true);
                        exec("SET TABLE " + schema(SQLConverter.escapeIdentifier(t.getName()), true)
                                + " READONLY TRUE", false);
                        exec("GRANT SELECT ON " + schema(SQLConverter.escapeIdentifier(t.getName()), true)
                                + " TO PUBLIC", false);
                    } catch (Exception ignored) {
                        // system tables that cannot be loaded are skipped
                    }
                }
            }
        }

        private void loadTables() throws SQLException, IOException {
            createTables();
            createIndexesUK();
            boolean reorder = reorder();
            if (reorder) {
                createFKs();
            }
            createIndexesNotUK();
            loadTablesData();
            createTriggers();
            if (!reorder) {
                createFKs();
            }
            createAutoFKs();
            createSystemTables();
        }

        private void createSystemSchema() throws SQLException {
            exec("CREATE SCHEMA " + SYSTEM_SCHEMA + " AUTHORIZATION DBA", false);
        }

        private void createSyncrTriggers(Table t) throws SQLException, IOException {
            addTriggersColumnDefault(t);
            String ntn = escapeIdentifier(t.getName());
            triggersGenerator.synchronisationTriggers(ntn, hasAutoNumberColumn(t), hasAppendOnly(t));
            loadedTables.add(t.getName());
        }

        private PreparedStatement sqlInsert(Table t, Map<String, Object> row, boolean systemTable)
                throws SQLException {
            String tn = t.getName();
            String ntn = schema(escapeIdentifier(tn), systemTable);
            StringBuilder sbI = new StringBuilder(" INSERT INTO ").append(ntn).append(" (");
            StringBuilder sbE = new StringBuilder(" VALUES( ");
            Set<String> se = row.keySet();
            String comma = "";
            for (String cn : se) {
                sbI.append(comma).append(escapeIdentifier(cn));
                sbE.append(comma).append(" ? ");
                comma = ",";
            }
            sbI.append(") ");
            sbE.append(')');
            sbI.append(sbE);

            return conn.prepareStatement(sbI.toString());
        }

        private Object value(Object value, Table table, String columnName, Row row) throws SQLException {
            if (value == null) {
                return null;
            }
            if (value instanceof Float) {
                if (value.equals(Float.NaN)) {
                    return value;
                }
                return new BigDecimal(value.toString());
            }
            if (value instanceof Date && !(value instanceof Timestamp)) {
                return LocalDateTime.ofInstant(((Date) value).toInstant(), ZoneId.of("UTC"));
            }
            if (value instanceof ComplexValueForeignKey) {
                try {
                    return ComplexBase.convert((ComplexValueForeignKey) value);
                } catch (IOException ex) {
                    throw new UcanaccessSQLException(ex);
                }
            }
            if (value instanceof byte[] && BlobKey.hasPrimaryKey(table)) {
                BlobKey bk = new BlobKey(table, columnName, row);
                return bk.getBytes();
            }

            if (value instanceof Byte) {
                return SQLConverter.asUnsigned((Byte) value);
            }
            return value;
        }

        private void execInsert(PreparedStatement st, List<Object> values) throws SQLException {
            int i = 1;
            for (Object value : values) {
                st.setObject(i++, value);
            }
            // st.execute();
            st.addBatch();
        }

    }

    private final class TriggersLoader {
        void loadTrigger(String tableName, String nameSuffix, String when, Class<? extends TriggerBase> clazz) throws SQLException {
            String triggerName = escapeIdentifier("tr_" + tableName + '_' + nameSuffix);
            String q0 = DBReference.is2xx() ? "" : "QUEUE 0 ";
            exec("CREATE TRIGGER " + triggerName + ' ' + when + " ON " + tableName + " FOR EACH ROW " + q0
                + "CALL \"" + clazz.getName() + "\"", true);
        }

        void synchronisationTriggers(String tableName, boolean hasAutoNumberColumn, boolean hasAutoAppendOnly) throws SQLException {
            loadTrigger(tableName, "generic_insert", "AFTER INSERT", TriggerInsert.class);
            loadTrigger(tableName, "generic_update", "AFTER UPDATE", TriggerUpdate.class);
            loadTrigger(tableName, "generic_delete", "AFTER DELETE", TriggerDelete.class);
            if (hasAutoAppendOnly) {
                loadTrigger(tableName, "append_only", "BEFORE INSERT", TriggerAppendOnly.class);
                loadTrigger(tableName, "append_only_upd", "BEFORE UPDATE", TriggerAppendOnly.class);
            }
            if (hasAutoNumberColumn) {
                loadTrigger(tableName, "autonumber", "BEFORE INSERT", TriggerAutoNumber.class);
                loadTrigger(tableName, "autonumber_validate", "BEFORE UPDATE", TriggerAutoNumber.class);
            }
        }
    }

    private final class ViewsLoader {
        private static final int          OBJECT_ALREADY_EXISTS = -ErrorCode.X_42504;
        private static final int          OBJECT_NOT_FOUND      = -ErrorCode.X_42501;
        private static final int          UNEXPECTED_TOKEN      = -ErrorCode.X_42581;

        private final Map<String, String> notLoaded             = new LinkedHashMap<>();
        private final Map<String, String> notLoadedProcedure    = new LinkedHashMap<>();

        private boolean loadView(Query q) throws SQLException {
            return loadView(q, null);
        }

        private void registerQueryColumns(Query q, int seq) throws SQLException {
            QueryImpl qi = (QueryImpl) q;
            for (QueryImpl.Row row : qi.getRows()) {

                if (QueryFormat.COLUMN_ATTRIBUTE.equals(row.attribute)) {
                    String name = row.name1;

                    if (name == null) {
                        int beginIndex = Math.max(row.expression.lastIndexOf('['), row.expression.lastIndexOf('.'));

                        if (beginIndex < 0 || beginIndex == row.expression.length() - 1
                                || row.expression.endsWith(")")) {
                            continue;
                        }
                        name = row.expression.substring(beginIndex + 1);
                        if (name.endsWith("]")) {
                            name = name.substring(0, name.length() - 1);
                        }
                        if ("*".equals(name)) {
                            String table = row.expression.substring(0, beginIndex);
                            List<String> result = metadata.getColumnNames(table);
                            if (result != null) {
                                for (String column : result) {
                                    metadata.newColumn(column, SQLConverter.preEscapingIdentifier(column), null, seq);
                                }
                                // return;
                            }

                        }
                    }

                    metadata.newColumn(name, SQLConverter.preEscapingIdentifier(name), null, seq);

                }
            }
        }

        private boolean loadView(Query query, String queryWkt) throws SQLException {
            String qnn = SQLConverter.preEscapingIdentifier(query.getName());
            if (qnn == null) {
                return false;
            }
            int seq = metadata.newTable(query.getName(), qnn, ObjectType.VIEW);
            registerQueryColumns(query, seq);
            qnn = SQLConverter.completeEscaping(qnn, false);
            qnn = SQLConverter.checkLang(qnn, conn, false);
            if (qnn.contains(" ")) {
                SQLConverter.addWhiteSpacedTableNames(query.getName());
            }

            String querySql = Optional.ofNullable(queryWkt).orElse(query.toSQLString());
            Pivot pivot = null;
            boolean isPivot = query.getType().equals(Query.Type.CROSS_TAB);
            if (isPivot) {
                pivot = new Pivot(conn);

                String pivotSql = pivot.parsePivot(querySql) ? pivot.toSQL(query.getName()) : null;
                if (pivotSql == null) {
                    notLoaded.put(query.getName(), "cannot load this query");

                    return false;
                }
                querySql = pivotSql;

            }
            querySql = new DFunction(conn, querySql).toSQL();
            String v = null;
            try {
                v = SQLConverter.convertSQL("CREATE VIEW " + qnn + " AS " + querySql, true).getSql();

                if (v.trim().endsWith(";")) {
                    v = v.trim().substring(0, v.length() - 1);
                }
                exec(v, false);
                loadedQueries.add(query.getName());
                notLoaded.remove(query.getName());
                if (pivot != null) {
                    pivot.registerPivot(SQLConverter.preEscapingIdentifier(query.getName()));
                }
                return true;
            } catch (Exception ex) {
                if (ex instanceof SQLSyntaxErrorException) {
                    if (queryWkt == null && OBJECT_ALREADY_EXISTS == ((SQLSyntaxErrorException) ex).getErrorCode()) {
                        return loadView(query, solveAmbiguous(querySql));
                    } else {
                        SQLSyntaxErrorException sqle = (SQLSyntaxErrorException) ex;
                        if (sqle.getErrorCode() == OBJECT_NOT_FOUND || UNEXPECTED_TOKEN == sqle.getErrorCode()) {
                            ParametricQuery pq = new ParametricQuery(conn, (QueryImpl) query);
                            pq.setIssueWithParameterName(sqle.getErrorCode() == UNEXPECTED_TOKEN);
                            pq.createSelect();
                            if (pq.loaded()) {
                                loadedQueries.add(query.getName());
                                notLoaded.remove(query.getName());
                                return true;
                            }

                        }
                    }
                }

                String cause = UcanaccessSQLException.explainCause(ex);

                notLoaded.put(query.getName(), ": " + cause);

                if (!err) {
                    warnings.warn(ex, "Error at first loading attempt of view \''{0}\'', converted view \''{1}\'', error {2}",
                        query.getName(), v, ex.toString());
                    err = true;
                }
                return false;
            }
        }

        private String solveAmbiguous(String sql) {
            try {
                sql = sql.replaceAll("\\s+", " ");
                @SuppressWarnings("java:S8786") // parses a view definition from the database file, greedy groups pick the last SELECT ... FROM by design
                Pattern pat = Pattern.compile("(.*)\\s+SELECT(\\s.*\\s)FROM(\\s)(.*)", Pattern.CASE_INSENSITIVE);
                Matcher mtc = pat.matcher(sql);
                if (mtc.find()) {
                    String select = mtc.group(2);
                    String pre = mtc.group(1) == null ? "" : mtc.group(1);
                    String[] split = select.split(",", -1);
                    StringBuilder sb = new StringBuilder(pre).append(" select ");
                    List<String> lkl = new ArrayList<>();

                    Pattern patAlias = Pattern.compile("\\sAS\\s", Pattern.CASE_INSENSITIVE);
                    for (String s : split) {
                        int i = s.lastIndexOf('.');
                        boolean alias = patAlias.matcher(s).find();
                        if (i < 0 || alias) {
                            lkl.add(s);
                        } else {
                            String k = s.substring(i + 1);
                            if (lkl.contains(k)) {
                                int idx = lkl.indexOf(k);
                                String old = lkl.get(lkl.indexOf(k));
                                lkl.remove(old);
                                lkl.add(idx, split[idx] + " AS [" + split[idx].trim() + ']');
                                lkl.add(s + " AS [" + s.trim() + ']');
                            } else {
                                lkl.add(k);
                            }
                        }
                    }
                    String comma = "";
                    for (String s : lkl) {
                        sb.append(comma).append(s);

                        comma = ",";
                    }
                    sb.append(" FROM ").append(mtc.group(4));

                    return sb.toString();
                } else {
                    return sql;
                }
            } catch (Exception ex) {
                return sql;
            }
        }

        private void loadViews() throws SQLException {
            List<Query> procedures = new ArrayList<>();
            try {
                List<Query> lq = dbIO.getQueries();
                Iterator<Query> it = lq.iterator();
                while (it.hasNext()) {
                    Query q = it.next();
                    if (!q.getType().equals(Query.Type.SELECT) && !q.getType().equals(Query.Type.UNION)
                            && !q.getType().equals(Query.Type.CROSS_TAB)) {
                        procedures.add(q);
                        it.remove();
                    }

                }
                queryPorting(lq);
            } catch (Exception ex) {
                notLoaded.put("", "");
            }
            loadProcedures(procedures);

        }

        private void loadProcedures(List<Query> procedures) {
            for (Query q : procedures) {
                ParametricQuery pq = new ParametricQuery(conn, (QueryImpl) q);
                if (!q.getType().equals(Query.Type.DATA_DEFINITION)) {
                    pq.createProcedure();
                    if (pq.loaded()) {
                        loadedProcedures.add(pq.getSignature());

                    } else {
                        String msg = pq.getException() == null ? "" : pq.getException().getMessage();
                        notLoadedProcedure.put(q.getName(), msg);

                    }

                }
            }
        }

        private void queryPorting(List<Query> lq) throws SQLException {
            List<String> arn = new ArrayList<>();
            for (Query q : lq) {
                arn.add(q.getName().toLowerCase(Locale.ROOT));
            }
            boolean heavy = false;
            while (!lq.isEmpty()) {
                List<Query> arq = new ArrayList<>();
                for (Query q : lq) {
                    String qtxt = null;
                    boolean qryGot = true;
                    try {
                        qtxt = q.toSQLString().toLowerCase(Locale.ROOT);
                    } catch (Exception ignored) {
                        qryGot = false;
                    }
                    boolean foundDep = false;
                    if (qryGot && !heavy) {
                        for (String name : arn) {
                            if (qtxt.contains(name)) {
                                foundDep = true;
                                break;
                            }
                        }
                    }
                    if (qryGot && !foundDep && loadView(q)) {
                        arq.add(q);
                        arn.remove(q.getName().toLowerCase(Locale.ROOT));
                    }
                }
                if (arq.isEmpty()) {
                    if (heavy) {
                        break;
                    } else {
                        heavy = true;
                    }
                }
                lq.removeAll(arq);
            }
            Pivot.clearPrepared();
        }
    }

}
