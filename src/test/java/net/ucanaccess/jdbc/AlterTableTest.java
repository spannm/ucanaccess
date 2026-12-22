package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static net.ucanaccess.type.SqlConstants.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.spannm.jackcess.*;
import io.github.spannm.jackcess.Index.Column;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.UcanaccessBaseFileTest;
import net.ucanaccess.util.HibernateSupport;
import net.ucanaccess.util.Sql;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

@SuppressWarnings("checkstyle:MethodName")
class AlterTableTest extends UcanaccessBaseFileTest {

    @Override
    protected void init() throws SQLException {
        super.init();
        executeStatements(
            Sql.of(CREATE, TABLE, "AAAn (baaaa TEXT(3) PRIMARY KEY, A INTEGER, C TEXT(4))"),
            Sql.of(CREATE, TABLE, "[AAA n] (baaaa TEXT(3), A INTEGER, C TEXT(4), b YESNO, d DATETIME DEFAULT NOW(), e NUMERIC(8,3), [f f] TEXT)"));
    }

    @Test
    void testRename() throws SQLException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("ALTER TABLE [??###] RENAME TO [1GIà GIà]");
            assertThatThrownBy(() -> st.execute("ALTER TABLE T4 RENAME TO [1GIà GIà]"))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("object name already exists");
            checkQuery(Sql.of(SELECT, "*", FROM, "[1GIà GIà]"));
            dumpQueryResult(Sql.of(SELECT, "*", FROM, "[1GIà GIà]"));
            getLogger().log(Level.DEBUG, "After having renamed a few tables");
            dumpQueryResult(Sql.of(SELECT, "*", FROM, "UCA_METADATA.TABLES"));
        }
    }

    @Test
    void testAddColumn() throws SQLException, IOException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            executeStatements(st,
                "ALTER TABLE AAAn RENAME TO [GIà GIà]",
                "INSERT INTO [GIà GIà] (baaaa) VALUES('chi')");
            checkQuery("SELECT * FROM [GIà GIà] ORDER BY c");
            dumpQueryResult("SELECT * FROM [GIà GIà] ORDER BY c");
            st.execute("ALTER TABLE [GIà GIà] RENAME TO [22 alterTableTest123]");
            checkQuery("SELECT * FROM [22 alterTableTest123] ORDER BY c");
            dumpQueryResult("SELECT * FROM [22 alterTableTest123] ORDER BY c");
            executeStatements(st,
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN [ci ci] TEXT(100) NOT NULL DEFAULT 'PIPPO'",
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN [健康] decimal (23,5) ",
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN [£健康] numeric (23,6) DEFAULT 13.031955 NOT NULL");
            assertThatThrownBy(() -> st.execute("ALTER TABLE [22 alterTableTest123] ADD COLUMN defaultwwwdefault NUMERIC(23,6) NOT NULL"))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("When adding a new column");
            executeStatements(st,
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN [ci ci1] DATETIME NOT NULL DEFAULT NOW()",
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN [ci ci2] YESNO",
                "INSERT INTO [22 alterTableTest123] (baaaa) VALUES('cha')",
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN Memo Memo ",
                "ALTER TABLE [22 alterTableTest123] ADD COLUMN ole OLE ");
            dumpQueryResult("SELECT * FROM [22 alterTableTest123] ORDER BY c");
            checkQuery("SELECT * FROM [22 alterTableTest123] ORDER BY c");

            dumpQueryResult("SELECT * FROM Sample");
            checkQuery("SELECT * FROM Sample");
            st.executeUpdate("UPDATE sample SET Description='wRRRw'");
            dumpQueryResult("SELECT * FROM Sample");
            checkQuery("SELECT * FROM Sample");
            st.execute("ALTER TABLE Sample ADD COLUMN dt DATETIME DEFAULT NOW() ");
            dumpQueryResult("SELECT * FROM Sample");
            checkQuery("SELECT * FROM Sample");
            st.execute("Update sample set Description='ww'");
            dumpQueryResult("SELECT * FROM Sample");
            checkQuery("SELECT * FROM Sample");

            dumpQueryResult("SELECT * FROM UCA_METADATA.Columns");

            createFK();

            st.execute("ALTER TABLE Sample ADD COLUMN website HYPERLINK");
            ResultSet rs = ucanaccess.getMetaData().getColumns(null, null, "Sample", "website");
            rs.next();
            assertEquals("HYPERLINK", rs.getString(ORIGINAL_TYPE));
        }
    }

    @Test
    void testCreateIndex() throws SQLException, IOException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            String tbl = "AAA n";
            st.execute("CREATE UNIQUE INDEX [èèè 23] on [" + tbl + "] (a ASC, c ASC)");
            st.execute("INSERT INTO [" + tbl + "] (a, C) VALUES (24, 'su')");
            assertThatThrownBy(() -> st.execute("INSERT INTO [" + tbl + "] (a, C) VALUES (24, 'su')"))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("unique constraint or index violation");
            Database db = ucanaccess.getDbIO();
            db.getTable(tbl).getIndexes().stream().filter(Index::isUnique).filter(idx -> "èèè 23".equals(idx.getName())).findFirst()
                .ifPresentOrElse(idx -> assertThat(idx.getColumns().stream().map(Column::getName)).contains("A", "C"),
                    () -> fail("Unique index not found"));

            st.execute("CREATE INDEX [健 康] on [" + tbl + "] (c DESC)");
            db.getTable(tbl).getIndexes().stream().filter(idx -> !idx.isUnique()).filter(idx -> "健 康".equals(idx.getName())).findFirst()
                .ifPresentOrElse(idx -> assertEquals("C", idx.getColumns().get(0).getName()), () -> fail("Index not found"));

            st.execute("CREATE INDEX [%健 康] on [" + tbl + "] (b, d, e)");
            db.getTable(tbl).getIndexes().stream().filter(idx -> !idx.isUnique()).filter(idx -> "%健 康".equals(idx.getName())).findFirst()
                .ifPresentOrElse(idx -> assertThat(idx.getColumns().stream().map(Column::getName))
                    .containsExactly("b", "d", "e"), () -> fail("Index not found"));

            st.execute("CREATE INDEX ciao on Sample (Description)");
            db.getTable("Sample").getIndexes().stream().filter(idx -> !idx.isUnique()).filter(idx -> "ciao".equals(idx.getName())).findFirst()
                .ifPresentOrElse(idx -> assertThat(idx.getColumns().stream().map(Column::getName))
                    .containsExactly("Description"), () -> fail("Index not found"));
        }
    }

    @Test

    void testCreatePk() throws SQLException, IOException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("ALTER TABLE [AAA n] ADD PRIMARY KEY (baaaa, a)");
            Database db = ucanaccess.getDbIO();
            Table tbl = db.getTable("AAA n");
            assertThat(tbl.getPrimaryKeyIndex().getColumns().stream().map(Column::getName))
                .containsExactly("baaaa", "A");

            st.execute("ALTER TABLE Sample ADD PRIMARY KEY (RegionId)");
            assertThat(db.getTable("Sample").getPrimaryKeyIndex().getColumns().stream().map(Column::getName))
                .containsExactly("RegionId");
        }
    }

    void createFK() throws SQLException, IOException {
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            // test case: constraint name specified
            st.execute("ALTER TABLE [AAA n] ADD CONSTRAINT [pippo1] FOREIGN KEY (c) REFERENCES [22 alterTableTest123] (baaaa) ON DELETE CASCADE");
            Database db = ucanaccess.getDbIO();
            Table tb = db.getTable("AAA n");
            Table tbr = db.getTable("22 alterTableTest123");
            assertThat(tb.getForeignKeyIndex(tbr).getColumns().stream().map(Column::getName))
                .containsExactly("C");

            // also verify that the Relationship name was actually used in the Access database ...
            tb = db.getSystemTable("MSysRelationships");
            IndexCursor crsr = CursorBuilder.createCursor(tb.getIndex("szRelationship"));
            Row r = crsr.findRowByEntry("pippo1");
            assertNotNull(r);
            // ... and the right name was used in the HSQLDB database
            Connection hsqldbConn = ucanaccess.getHSQLDBConnection();
            Statement hsqldbStmt = hsqldbConn.createStatement();
            ResultSet hsqldbRs =
                hsqldbStmt.executeQuery("SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS "
                    + "WHERE CONSTRAINT_TYPE='FOREIGN KEY' AND TABLE_NAME='AAA N'");
            hsqldbRs.next();
            assertEquals("AAA N_PIPPO1", hsqldbRs.getString(1));

            // now test dropping the foreign key
            // first try with Hibernate mode inactive
            HibernateSupport.setActive(false);
            assertThatThrownBy(() -> st.execute("ALTER TABLE [AAA n] DROP CONSTRAINT [pippo1]"))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("DROP CONSTRAINT is only supported for Hibernate hbm2ddl");
            // now try again with Hibernate mode active
            HibernateSupport.setActive(true);
            st.execute("ALTER TABLE [AAA n] DROP CONSTRAINT [pippo1]");
            // and verify that it actually got dropped
            assertThatThrownBy(() -> st.execute("ALTER TABLE [AAA n] DROP CONSTRAINT [pippo1]")) // again
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("object not found");
            HibernateSupport.setActive(null);

            // test case: constraint name not specified
            st.execute("ALTER TABLE Son ADD FOREIGN KEY (integer, txt) REFERENCES Father(id, txt) ON DELETE CASCADE");
        }
    }

    @Test
    void testDoubleRelationship() throws SQLException {
        init();

        // repro code from https://stackoverflow.com/q/49160150/2144390
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            String tableToBeReferenced = "PersonsTable";
            String tableWithTheReferences = "RelationShipsTable";

            st.execute("CREATE TABLE " + tableToBeReferenced + " (id AUTOINCREMENT NOT NULL PRIMARY KEY, "
                + "Name VARCHAR(255))");

            st.execute("CREATE TABLE " + tableWithTheReferences + " (id LONG NOT NULL PRIMARY KEY, "
                + "RelationShip VARCHAR(255) NOT NULL DEFAULT 'FRIENDS', "
                + "Person1Id LONG NOT NULL, "
                + "Person2Id LONG NOT NULL)");

            // reference #1
            st.execute("ALTER TABLE " + tableWithTheReferences
                + " ADD CONSTRAINT FOREIGN_KEY_1 FOREIGN KEY (Person1Id) REFERENCES "
                + tableToBeReferenced + "(id) ON DELETE CASCADE");

            // reference #2
            st.execute("ALTER TABLE " + tableWithTheReferences
                + " ADD CONSTRAINT FOREIGN_KEY_2 FOREIGN KEY (Person2Id) REFERENCES "
                + tableToBeReferenced + "(id) ON DELETE CASCADE");

            executeStatements(st,
                "INSERT INTO " + tableToBeReferenced + " (Name) VALUES ('Alice')",
                "INSERT INTO " + tableToBeReferenced + " (Name) VALUES ('Bob')",
                "INSERT INTO " + tableWithTheReferences + " (id, Person1Id, Person2Id) VALUES (1, 1, 2)",
                "INSERT INTO " + tableWithTheReferences + " (id, Person1Id, Person2Id) VALUES (2, 2, 1)");

            // both references must be enforced
            assertThatThrownBy(() -> st.execute("INSERT INTO " + tableWithTheReferences
                + " (id, Person1Id, Person2Id) VALUES (3, 1, 99)")).isInstanceOf(UcanaccessSQLException.class);

            // deleting a person cascades to all relationships referencing it via either key
            st.execute("DELETE FROM " + tableToBeReferenced + " WHERE Name = 'Bob'");
        }
        checkQuery("SELECT COUNT(*) FROM RelationShipsTable", singleRec(0));
    }

    @Test
    void testMiscellaneous() throws SQLException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("ALTER TABLE tx ADD CONSTRAINT pk PRIMARY KEY ([i d]) ");
            st.execute("ALTER TABLE tx ADD COLUMN [my best friend] LONG ");
            st.execute("ALTER TABLE tx ADD COLUMN [my worst friend] SINGLE ");
            st.execute("ALTER TABLE tx ADD COLUMN [Is Pippo] TEXT(100) ");
            st.execute("ALTER TABLE tx ADD COLUMN [Is not Pippo] TEXT DEFAULT \"what's this?\"");

            st.execute("CREATE TABLE tx1 (n1 LONG, [n 2] TEXT)");
            st.execute("ALTER TABLE tx1 ADD PRIMARY KEY (n1, [n 2])");
            st.execute("ALTER TABLE tx ADD FOREIGN KEY ([my best friend], [Is Pippo]) REFERENCES tx1(n1, [n 2]) ON DELETE CASCADE");
            st.execute("INSERT INTO tx1 VALUES(1,\"ciao\")");
            st.execute("INSERT INTO tx ([my best friend], [my worst friend], [Is Pippo]) VALUES(1, 2, \"ciao\")");
            checkQuery("SELECT COUNT(*) FROM tx", singleRec(1));
            st.execute("DELETE FROM tx1");
            checkQuery("SELECT COUNT(*) FROM tx");
            checkQuery("SELECT COUNT(*) FROM tx", singleRec(0));
            st.execute("DROP TABLE tx ");
            st.execute("DROP TABLE tx1 ");

            st.execute("CREATE TABLE tx (id COUNTER PRIMARY KEY, [my best friend] LONG, [my worst friend] SINGLE, [Is Pippo] TEXT(100), [Is not Pippo] TEXT DEFAULT \"what's this?\")");
            st.execute("CREATE TABLE tx1 (n1 LONG, [n 2] TEXT)");
            st.execute("ALTER TABLE tx1 ADD PRIMARY KEY (n1, [n 2])");
            st.execute("ALTER TABLE tx ADD FOREIGN KEY ([my best friend], [Is Pippo]) REFERENCES tx1(n1, [n 2]) ON DELETE SET NULL");
            st.execute("INSERT INTO tx1 VALUES(1, \"ciao\")");
            st.execute("INSERT INTO tx ([my best friend], [my worst friend], [Is Pippo]) VALUES(1, 2, \"ciao\")");
            checkQuery("SELECT COUNT(*) FROM tx", singleRec(1));
            st.execute("DELETE FROM tx1");
            checkQuery("SELECT COUNT(*) FROM tx", singleRec(1));
            checkQuery("SELECT * FROM tx", singleRec(1, null, 2.0, null, "what's this?"));
            st.execute("CREATE UNIQUE INDEX IDX111 ON tx ([my best friend])");

            assertThatThrownBy(() -> st.execute("INSERT INTO tx ([my best friend], [my worst friend], [Is Pippo]) VALUES(1, 2, \"ciao\")"))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("integrity constraint violation: foreign key no parent");
        }
    }

    @Test
    void testSqlErrors() throws SQLException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("CREATE TABLE tx2 (id COUNTER, [my best friend] LONG, [my worst friend] SINGLE, [Is Pippo] TEXT(100), "
                + "[Is not Pippo] TEXT DEFAULT \"what's this?\")");
            st.execute("INSERT INTO tx2 ([my best friend], [my worst friend], [Is Pippo]) VALUES(1, 2, \"ciao\")");

            Map.of(
                "ALTER TABLE tx2 ADD CONSTRAINT PRIMARY KEY ([i d])", "unexpected token: PRIMARY",
                "ALTER TABLE tx2 ADD COLUMN [my best friend]", "unexpected end of statement",
                "ALTER TABLE tx2 ADD CONSTRAINT FOREIGN KEY ([my best friend], [Is Pippo]) REFERENCES tx1(n1, [n 2]) ON DELETE CASCADE",
                "type not found or user lacks privilege: FOREIGN",
                "DROP TABLE tx2 CASCADE", "Feature not supported",
                "ALTER TABLE tx2 ADD CONSTRAINT PRIMARY KEY (id)", "unexpected token: PRIMARY",
                "ALTER TABLE tx2 ALTER COLUMN [my best friend] SET DEFAULT 33", "Feature not supported",
                "ALTER TABLE tx2 DROP COLUMN [my best friend]", "Feature not supported",
                "ALTER TABLE tx2 ADD COLUMN [1 my best friend] LONG NOT NULL", "table tx2 already contains one or more records (1)")
                .forEach((ddl, expectedMessage) -> assertThatThrownBy(() -> st.execute(ddl))
                    .isInstanceOf(UcanaccessSQLException.class)
                    .hasMessageEndingWith(expectedMessage));
        }
    }

    /**
     * The table lookup overwrote the name with its {@code null} result, so the message read "Table null not found".
     */
    @Test
    void addForeignKey_unknownTable_namesTable() throws SQLException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            assertThatThrownBy(() -> st.execute("ALTER TABLE [no such] ADD CONSTRAINT fk1 FOREIGN KEY (a) REFERENCES AAAn (baaaa)"))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageEndingWith("Table no such not found")
                .asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.OBJECT_NOT_FOUND);
        }
    }

}
