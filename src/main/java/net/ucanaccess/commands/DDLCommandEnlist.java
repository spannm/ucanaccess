package net.ucanaccess.commands;

import io.github.spannm.jackcess.Database;
import net.ucanaccess.converters.LoadJet;
import net.ucanaccess.converters.Metadata;
import net.ucanaccess.converters.SQLConverter;
import net.ucanaccess.converters.SQLConverter.DDLType;
import net.ucanaccess.converters.SQLConverter.Patterns;
import net.ucanaccess.exception.InvalidCreateStatementException;
import net.ucanaccess.jdbc.UcanaccessConnection;
import net.ucanaccess.jdbc.UcanaccessStatement;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

public class DDLCommandEnlist {
    private String[]            types;
    private String[]            defaults;
    private Boolean[]           notNulls;
    private Map<String, String> columnMap = new HashMap<>();

    private void enlistCreateTable(String sql, DDLType ddlType) throws SQLException {
        String tn = ddlType.getDBObjectName(sql);
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        String execId = UcanaccessConnection.getBoundExecId();
        Connection hsqlConn = ac.getHSQLDBConnection();
        Database db = ac.getDbIO();
        LoadJet lfa = new LoadJet(hsqlConn, db);
        String ntn = tn;
        if ((tn.startsWith("[") && tn.endsWith("]")) || (tn.startsWith("`") && tn.endsWith("`"))) {
            ntn = SQLConverter.escapeIdentifier(tn.substring(1, tn.length() - 1));
        }

        lfa.synchronisationTriggers(ntn, true, true);
        CreateTableCommand c4io;
        if (ddlType.equals(DDLType.CREATE_TABLE)) {
            parseTypesFromCreateStatement(sql);
            c4io = new CreateTableCommand(tn, execId, columnMap, types, defaults, notNulls);
        } else {
            try (UcanaccessStatement st = ac.createStatement()) {
                ResultSet rs = st.executeQuery(ddlType.getSelect(sql));
                ResultSetMetaData rsmd = rs.getMetaData();
                Metadata mt = new Metadata(ac.getHSQLDBConnection());
                for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                    if (rsmd.getColumnName(i).equals(rsmd.getColumnLabel(i))) {
                        columnMap.put(mt.getEscapedColumnName(rsmd.getTableName(i), rsmd.getColumnName(i)),
                            rsmd.getColumnLabel(i));
                    } else {
                        columnMap.put(SQLConverter.preEscapingIdentifier(rsmd.getColumnLabel(i)),
                            rsmd.getColumnLabel(i));
                    }
                }
                c4io = new CreateTableCommand(tn, execId, columnMap);
            } catch (Exception ignored) {
                c4io = new CreateTableCommand(tn, execId);
            }

        }

        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    public void enlistDDLCommand(String sql, DDLType ddlType) throws SQLException {
        switch (ddlType) {
            case CREATE_TABLE:
            case CREATE_TABLE_AS_SELECT:
                enlistCreateTable(sql, ddlType);
                break;
            case DROP_TABLE:
                enlistDropTable(sql, ddlType);
                break;
            case ALTER_RENAME:
                enlistAlterRename(sql, ddlType);
                break;
            case ADD_COLUMN:
                enlistAddColumn(sql, ddlType);
                break;
            case CREATE_INDEX:
                enlistCreateIndex(sql, ddlType);
                break;
            case CREATE_PRIMARY_KEY:
                enlistCreatePrimaryKey(sql, ddlType);
                break;
            case CREATE_FOREIGN_KEY:
                enlistCreateForeignKey(sql, ddlType);
                break;
            case DROP_FOREIGN_KEY:
                enlistDropForeignKey(sql, ddlType);
                break;
            default:
                break;
        }
    }

    private void enlistCreateForeignKey(String sql, DDLType ddlType) throws SQLException {
        String tableName = ddlType.getDBObjectName(sql);
        String relationshipName = ddlType.getSecondDBObjectName(sql);
        String referencedTable = ddlType.getThirdDBObjectName(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        CreateForeignKeyCommand c4io =
            new CreateForeignKeyCommand(tableName, referencedTable, execId, relationshipName);
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private void enlistDropForeignKey(String sql, DDLType ddlType) throws SQLException {
        String relationshipName = ddlType.getSecondDBObjectName(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        DropForeignKeyCommand c4io = new DropForeignKeyCommand(execId, relationshipName);
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private void enlistCreatePrimaryKey(String sql, DDLType ddlType) throws SQLException {
        String tableName = ddlType.getDBObjectName(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        CreatePrimaryKeyCommand c4io = new CreatePrimaryKeyCommand(tableName, execId);
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private void enlistCreateIndex(String sql, DDLType ddlType) throws SQLException {
        String indexName = ddlType.getDBObjectName(sql);
        String tableName = ddlType.getSecondDBObjectName(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        CreateIndexCommand c4io = new CreateIndexCommand(indexName, tableName, execId);
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private void enlistAddColumn(String sql, DDLType ddlType) throws SQLException {
        String tableName = ddlType.getDBObjectName(sql);
        String columnName = ddlType.getSecondDBObjectName(sql);
        String columnDefinition = ddlType.getColumnDefinition(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        List<String> typeList = new ArrayList<>();
        List<String> defaultList = new ArrayList<>();
        columnMap = new HashMap<>();
        List<Boolean> notNullList = new ArrayList<>();
        String tknt = columnName + columnDefinition;
        parseColumnTypes(typeList, defaultList, notNullList, tknt);
        checkForOutOfPlaceNotNull(sql);
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        AddColumnCommand c4io = new AddColumnCommand(tableName, columnName, execId, columnMap, types,
            defaults, notNulls);
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private void checkForOutOfPlaceNotNull(String sql) {
        if (Patterns.NOT_NULL.matcher(sql).find()
            && notNulls.length > 0 && (notNulls[0] == null || !notNulls[0])) {
            notNulls[0] = true;
        }

    }

    private void enlistDropTable(String sql, DDLType ddlType) throws SQLException {
        String tn = ddlType.getDBObjectName(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        DropTableCommand c4io = new DropTableCommand(tn, execId);
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private void enlistAlterRename(String sql, DDLType ddlType) throws SQLException {
        String oldTn = ddlType.getDBObjectName(sql);
        String newTn = ddlType.getSecondDBObjectName(sql);
        String execId = UcanaccessConnection.getBoundExecId();
        UcanaccessConnection ac = UcanaccessConnection.requireBoundConnection();
        AlterRenameCommand c4io = new AlterRenameCommand(oldTn, newTn, execId);
        ac.add(c4io);
        if (!ac.getAutoCommit()) {
            ac.commit();
        }
    }

    private String[] checkEscaped(String ll, String rl, String[] colDecls, String tknt) {
        if (colDecls[0].startsWith(ll) && tknt.indexOf(rl, 1) > 0) {
            for (int k = 0; k < colDecls.length; k++) {
                if (colDecls[k].endsWith(rl)) {
                    String[] colDecls0 = new String[colDecls.length - k];
                    colDecls0[0] = tknt.substring(1, tknt.indexOf(rl, 1));
                    System.arraycopy(colDecls, 1 + k, colDecls0, 1, colDecls0.length - 1);
                    colDecls = colDecls0;
                    break;
                }
            }
        }
        return colDecls;
    }

    private void parseColumnTypes(List<String> typeList, List<String> defaultList, List<Boolean> notNullList, String tknt) {
        String[] colDecls = tknt.split("\\s+");
        colDecls = checkEscaped("[", "]", colDecls, tknt);
        colDecls = checkEscaped("`", "`", colDecls, tknt);
        String escaped = SQLConverter.isListedAsKeyword(colDecls[0]) ? colDecls[0].toUpperCase(Locale.ROOT)
            : SQLConverter.basicEscapingIdentifier(colDecls[0]);
        columnMap.put(escaped, colDecls[0]);

        boolean reset = false;
        if (tknt.matches("\\s*\\d+\\s*\\).*")) {
            reset = true;
            tknt = tknt.substring(tknt.indexOf(')') + 1).trim();
            colDecls = tknt.split("\\s+");
        }

        if (!reset && colDecls.length < 2) {
            return;
        }
        boolean decDef = false;
        if (!reset) {
            if (colDecls[1] != null && colDecls[1].toUpperCase(Locale.ROOT).startsWith("NUMERIC(")) {
                colDecls[1] = "NUMERIC";
                decDef = true;
            }
            typeList.add(colDecls[1]);

        }

        if ((colDecls.length > 2 || (reset && colDecls.length == 2))
            && "not".equalsIgnoreCase(colDecls[colDecls.length - 2])
            && "null".equalsIgnoreCase(colDecls[colDecls.length - 1])) {
            notNullList.add(true);
        } else if (!decDef) {
            notNullList.add(false);
        }

        if (!decDef) {
            defaultList.add(value(SQLConverter.getDDLDefault(tknt)));
        }

        types = typeList.toArray(new String[0]);
        defaults = defaultList.toArray(new String[0]);
        notNulls = notNullList.toArray(new Boolean[0]);
    }

    // getting AUTOINCREMENT and GUID
    private void parseTypesFromCreateStatement(String inputSql) throws SQLException {
        Pattern pat = Pattern.compile("(\\s+)(?:DECIMAL|NUMERIC)\\s*\\(", Pattern.CASE_INSENSITIVE);
        String sql = pat.matcher(inputSql).replaceAll("$1NUMERIC(");
        int startDecl = sql.indexOf('(');
        int endDecl = sql.lastIndexOf(')');

        if (startDecl >= endDecl) {
            throw new InvalidCreateStatementException(sql);
        }
        String decl = sql.substring(startDecl + 1, endDecl);
        String[] tokens = decl.split(",");

        List<String> typeList = new ArrayList<>();
        List<String> defaultList = new ArrayList<>();
        columnMap = new HashMap<>();
        List<Boolean> notNullList = new ArrayList<>();
        for (String token : tokens) {
            String tknt = token.trim();
            parseColumnTypes(typeList, defaultList, notNullList, tknt);

        }
    }

    private String value(String value) {
        if (value == null) {
            return null;
        }
        if (value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1).replace("\"\"", "\"");
        }
        if (value.startsWith("'") && value.endsWith("'")) {
            return value.substring(1, value.length() - 1).replace("''", "'");
        }
        return value;
    }

}
