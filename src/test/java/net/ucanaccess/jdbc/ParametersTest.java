package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.UcanaccessBaseFileTest;
import org.junit.jupiter.api.Test;

import java.sql.CallableStatement;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ParametersTest extends UcanaccessBaseFileTest {

    @Test
    void testParameters() throws SQLException {
        init();

        dumpQueryResult("SELECT * FROM tq");
        dumpQueryResult("SELECT * FROM z");
        dumpQueryResult("SELECT * FROM [queryWithParameters]");
        dumpQueryResult("SELECT * FROM table(queryWithParameters(#1971-03-13#,'hi babe'))");
        checkQuery("SELECT COUNT(*) FROM [ab\"\"\"xxx]", singleRec(3));

        CallableStatement cs = ucanaccess.prepareCall("{call Insert_from_select_abxxx(?,?,?)}");
        cs.setString(1, "2");
        cs.setString(2, "YeaH!!!!");
        cs.setString(3, "u can see it works");
        cs.executeUpdate();
        dumpQueryResult("SELECT * FROM [ab\"\"\"xxx]");
        checkQuery("SELECT COUNT(*) FROM [ab\"\"\"xxx]", singleRec(6));

        cs = ucanaccess.prepareCall("{call InsertWithFewParameters(?,?,?)}");
        cs.setString(1, "555");
        cs.setString(2, "YeaH!ddd!!!");
        cs.setDate(3, new java.sql.Date(System.currentTimeMillis()));
        cs.executeUpdate();
        cs.executeUpdate();
        cs.executeUpdate();
        dumpQueryResult("SELECT * FROM [table 1]");

        dumpQueryResult("SELECT * FROM Membership");
        // test saved UPDATE query with PARAMETERS
        cs = ucanaccess.prepareCall("{call UpdateMembershipLevel(?,?)}");
        cs.setString(1, "Gold");
        cs.setInt(2, 1);
        cs.executeUpdate();
        dumpQueryResult("SELECT * FROM Membership");

        // same again, but with space after the procedure name
        cs = ucanaccess.prepareCall("{call UpdateMembershipLevel (?,?)}");
        cs.setString(1, "Platinum");
        cs.setInt(2, 1);
        cs.executeUpdate();
        dumpQueryResult("SELECT * FROM Membership");

        cs = ucanaccess.prepareCall("{call InsertNewMembership(?,?,?)}");
        cs.setString(1, "Thompson");
        cs.setString(2, "Gord");
        cs.setString(3, "Basic");
        cs.executeUpdate();
        checkQuery("SELECT @@IDENTITY", singleRec(2)); // verify that we can retrieve the AutoNumber ID
        cs.executeUpdate();
        checkQuery("SELECT @@IDENTITY", singleRec(3)); // and again, just to be sure

        cs = ucanaccess.prepareCall("{call UpdateWhere(?,?)}");
        cs.setString(1, "updated");
        cs.setString(2, "3x");
        cs.executeUpdate();
        dumpQueryResult("SELECT * FROM [table 1]");
    }

    @Test
    void testLocalTimeParameters() throws SQLException {
        init();

        LocalTime desiredTime = LocalTime.of(12, 0, 1);
        String expectedText = "one second past noon";

        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT Description FROM TimeValues WHERE TimeValue=?")) {
            ps.setObject(1, desiredTime);
            ResultSet rs = ps.executeQuery();
            rs.next();
            assertEquals(expectedText, rs.getString("Description"));
        }

        try (CallableStatement cs = ucanaccess.prepareCall("{CALL SelectTimeValueUsingParameter(?)}")) {
            cs.setObject(1, desiredTime);
            ResultSet rs2 = cs.executeQuery();
            rs2.next();
            assertEquals(expectedText, rs2.getString("Description"));
        }
    }

    /**
     * {@code prepareCall} passed the SQL to HSQLDB without converting it, so Access syntax failed with
     * "unknown token". DbVisualizer uses it for statements with parameters.
     */
    @Test
    void prepareCall_accessSyntax_isConverted() throws SQLException {
        init();

        try (CallableStatement cs = ucanaccess.prepareCall(
            "SELECT TOP 1 Description, #2026-12-14 10:30:00# AS d FROM TimeValues WHERE TimeValue = ? AND Description LIKE '*noon'")) {
            cs.setObject(1, LocalTime.of(12, 0, 1));
            ResultSet rs = cs.executeQuery();
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("Description")).isEqualTo("one second past noon");
            assertThat(rs.getTimestamp("d")).isEqualTo(Timestamp.valueOf("2026-12-14 10:30:00"));
        }
    }

    /**
     * Saved action queries are HSQLDB procedures in schema {@code PUBLIC}, reported without schema like the tables.
     * HSQLDB's own routines, e.g. those in {@code SYSTEM_LOBS}, must not show up, tools like DbVisualizer list
     * everything returned here.
     */
    @Test
    void getProcedures_noSchema_returnsSavedQueriesOnly() throws SQLException {
        init();
        DatabaseMetaData dmd = ucanaccess.getMetaData();
        List<String> schemas = new ArrayList<>();
        List<String> names = new ArrayList<>();
        try (ResultSet rs = dmd.getProcedures(null, null, null)) {
            while (rs.next()) {
                schemas.add(rs.getString("PROCEDURE_SCHEM"));
                names.add(rs.getString("PROCEDURE_NAME"));
            }
        }
        assertThat(schemas).containsOnlyNulls();
        assertThat(names).contains("UPDATEMEMBERSHIPLEVEL", "INSERTNEWMEMBERSHIP").doesNotContain("ALLOC_BLOCKS");

        try (ResultSet rs = dmd.getProcedureColumns(null, null, "ALLOC_BLOCKS", null)) {
            assertThat(rs.next()).isFalse();
        }
        try (ResultSet rs = dmd.getFunctions(null, null, null)) {
            while (rs.next()) {
                assertThat(rs.getString("FUNCTION_SCHEM")).isNull();
            }
        }
    }

}
