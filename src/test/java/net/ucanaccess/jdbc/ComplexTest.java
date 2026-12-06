package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import net.ucanaccess.complex.Attachment;
import net.ucanaccess.complex.SingleValue;
import net.ucanaccess.exception.UcanaccessRuntimeException;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.UcanaccessBaseFileTest;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ComplexTest extends UcanaccessBaseFileTest {

    @Test
    void testComplex() throws Exception {
        init();

        complex0();
        complex1();
    }

    private void complex0() throws SQLException {
        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT COUNT(*) FROM t_complex WHERE contains([multi-value-data], ?)")) {
            ps.setObject(1, SingleValue.multipleValue("value1", "value2"));
            ResultSet rs = ps.executeQuery();
            rs.next();
            assertEquals(2, rs.getInt(1));
            ps.setObject(1, new SingleValue("value1"));
            rs = ps.executeQuery();
            rs.next();
            assertEquals(3, rs.getInt(1));
        }

        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT COUNT(*) FROM t_complex WHERE EQUALS([multi-value-data], ?)")) {
            ps.setObject(1, SingleValue.multipleValue("value4", "value1"));
            ResultSet rs = ps.executeQuery();
            rs.next();
            assertEquals(0, rs.getInt(1));
            ps.setObject(1, SingleValue.multipleValue("value1", "value4"));
            rs = ps.executeQuery();
            rs.next();
            assertEquals(1, rs.getInt(1));
        }

        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT COUNT(*) FROM t_complex WHERE EQUALSIGNOREORDER([multi-value-data],?)")) {
            ps.setObject(1, SingleValue.multipleValue("value4", "value1"));
            ResultSet rs = ps.executeQuery();
            rs.next();
            assertEquals(1, rs.getInt(1));
        }
    }

    private void complex1() throws SQLException {
        dumpQueryResult("SELECT * FROM t_complex ORDER BY id");
        checkQuery("SELECT * FROM t_complex ORDER BY id");

        try (PreparedStatement ps = ucanaccess.prepareStatement(
            "INSERT INTO t_complex(id, [memo-data], [append-memo-data], [multi-value-data], [attach-data]) "
                + "VALUES (?,?,?,?,?)")) {
            ps.setString(1, "row12");
            ps.setString(2, "ciao");
            ps.setString(3, "to version");
            ps.setObject(4, new SingleValue[] {new SingleValue("ccc16"), new SingleValue("ccc24")});
            LocalDateTime now = LocalDateTime.now();
            Attachment[] atcs = {
                new Attachment(null, "ccc.txt", "txt", "ddddd ddd".getBytes(StandardCharsets.UTF_8), now, null),
                new Attachment(null, "ccczz.txt", "txt", "ddddd zzddd".getBytes(StandardCharsets.UTF_8), now, null)};
            ps.setObject(5, atcs);
            ps.execute();
            dumpQueryResult("SELECT * FROM t_complex ORDER BY id");
            checkQuery("SELECT * FROM t_complex ORDER BY id");
        }

        try (PreparedStatement ps = ucanaccess.prepareStatement("UPDATE t_complex SET [append-memo-data]='THE CAT'")) {
            ps.execute();
        }

        Attachment[] atc = {new Attachment(null, "cccsss.cvs", "cvs",
            "ddddd ;sssssssssssssssssssddd".getBytes(StandardCharsets.UTF_8), LocalDateTime.now(), null)};
        try (PreparedStatement ps = ucanaccess.prepareStatement("UPDATE t_complex SET [attach-data]=? WHERE id=?")) {
            ps.setObject(1, atc);
            ps.setString(2, "row12");
            ps.execute();
        }

        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT COUNT(*) FROM t_complex where EQUALS([attach-data],?) ")) {
            ps.setObject(1, atc);
            ResultSet rs = ps.executeQuery();
            rs.next();
            assertEquals(1, rs.getInt(1));
        }

        try (PreparedStatement ps = ucanaccess.prepareStatement("UPDATE t_complex SET [multi-value-data]=?")) {
            SingleValue[] svs = {new SingleValue("aaaaaaa14"), new SingleValue("2eeeeeeeeeee")};
            ps.setObject(1, svs);
            ps.execute();
            checkQuery("SELECT * FROM t_complex ORDER BY id");
            assertEquals(7, getVerifyCount("SELECT COUNT(*) FROM t_complex"));
        }
    }

    @Test
    void testComplexRollback() throws SQLException {
        init();

        ucanaccess = spy(ucanaccess);
        doThrow(new UcanaccessRuntimeException(getTestMethodName()))
            .when(ucanaccess).afterFlushIoHook();

        ucanaccess.setAutoCommit(false);

        final int countBefore = getVerifyCount("SELECT COUNT(*) FROM t_complex");

        try (PreparedStatement ps = ucanaccess.prepareStatement(
            "INSERT INTO t_complex(id, [memo-data], [append-memo-data], [multi-value-data], [attach-data]) VALUES (?,?,?,?,?)")) {

            ps.setString(1, "row123");
            ps.setString(2, "ciao");
            ps.setString(3, "to version");
            SingleValue[] svs = {new SingleValue("16"), new SingleValue("24")};
            ps.setObject(4, svs);
            Attachment[] atcs = {
                new Attachment(null, "ccc.txt", "txt", "ddddd ddd".getBytes(StandardCharsets.UTF_8), LocalDateTime.now(), null),
                new Attachment(null, "ccczz.txt", "txt", "ddddd zzddd".getBytes(StandardCharsets.UTF_8), LocalDateTime.now(), null)};
            ps.setObject(5, atcs);
            ps.execute();
        }

        try (PreparedStatement ps = ucanaccess.prepareStatement("UPDATE t_complex SET [append-memo-data]='THE BIG BIG CAT' WHERE id='row12'")) {
            ps.execute();
        }
        dumpQueryResult("SELECT * FROM t_complex");

        assertThatThrownBy(ucanaccess::commit)
            .isInstanceOf(UcanaccessSQLException.class)
            .hasMessageEndingWith("testComplexRollback");

        ucanaccess = createUcanaccessConnection();
        checkQuery("SELECT * FROM t_complex ORDER BY id");
        dumpQueryResult("SELECT * FROM t_complex");
        checkQuery("SELECT * FROM t_complex WHERE id='row12' ORDER BY id");
        assertEquals(countBefore, getVerifyCount("SELECT COUNT(*) FROM t_complex"));
    }

    /**
     * Tools display and export values with {@code getString}, which failed for complex type columns.
     */
    @Test
    void getString_complexColumns_returnsValuesAsText() throws SQLException {
        init();
        try (PreparedStatement ps = ucanaccess.prepareStatement(
            "INSERT INTO t_complex(id, [multi-value-data], [attach-data]) VALUES (?,?,?)")) {
            ps.setString(1, "rowText");
            ps.setObject(2, SingleValue.multipleValue("red", "blue"));
            LocalDateTime now = LocalDateTime.now();
            ps.setObject(3, new Attachment[] {
                new Attachment(null, "a.txt", "txt", "a".getBytes(StandardCharsets.UTF_8), now, null),
                new Attachment(null, "b.txt", "txt", "b".getBytes(StandardCharsets.UTF_8), now, null)});
            ps.execute();
        }
        try (PreparedStatement ps = ucanaccess.prepareStatement(
            "SELECT [multi-value-data], [attach-data] FROM t_complex WHERE id=?")) {
            ps.setString(1, "rowText");
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo("red, blue");
                assertThat(rs.getString(2)).isEqualTo("a.txt, b.txt");
                assertThat(rs.getString("multi-value-data")).isEqualTo("red, blue");
            }
        }
    }

}
