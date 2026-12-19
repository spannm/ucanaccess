package net.ucanaccess.jdbc;

import static net.ucanaccess.type.SqlConstants.COLUMN_SIZE;
import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.UcanaccessBaseFileTest;
import org.junit.jupiter.api.Test;

import java.sql.DatabaseMetaData;
import java.sql.ResultSet;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class Size97Test extends UcanaccessBaseFileTest {

    @Test
    void testSize() throws Exception {
        init();

        UcanaccessConnection conn = createUcanaccessConnection();
        assertEquals("V1997", conn.getDbIO().getFileFormat().name());
        DatabaseMetaData dbmd = conn.getMetaData();
        ResultSet rs = dbmd.getColumns(null, null, "table1", "field1");
        rs.next();
        assertEquals(10, rs.getInt(COLUMN_SIZE));
    }

    /** An Access 97 file can only be read, so {@code setReadOnly(false)} does not make the connection writable. */
    @Test
    void setReadOnly_false_staysReadOnly() throws Exception {
        init();

        UcanaccessConnection conn = createUcanaccessConnection();
        conn.setReadOnly(false);
        assertThat(conn.isReadOnly()).isTrue();
        assertThat(conn.getMetaData().isReadOnly()).isTrue();
    }

}
