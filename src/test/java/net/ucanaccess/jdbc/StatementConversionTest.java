package net.ucanaccess.jdbc;

import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import net.ucanaccess.util.IThrowingConsumer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

/**
 * All execute methods of {@link UcanaccessStatement} convert Access SQL in the same way. {@code execute(String,
 * String[])} passed the SQL unconverted to HSQLDB.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class StatementConversionTest extends UcanaccessBaseTest {

    private static final String SQL = "UPDATE [t conv] SET [first name] = 'Cy' & 'd' WHERE id = 1";

    private static final Map<String, IThrowingConsumer<Statement, SQLException>> EXECUTORS = Map.of(
        "execute",                st -> st.execute(SQL),
        "executeKeys",            st -> st.execute(SQL, Statement.NO_GENERATED_KEYS),
        "executeIndexes",         st -> st.execute(SQL, new int[] {1}),
        "executeColumnNames",     st -> st.execute(SQL, new String[] {"id"}),
        "executeUpdate",          st -> st.executeUpdate(SQL),
        "executeUpdateKeys",      st -> st.executeUpdate(SQL, Statement.NO_GENERATED_KEYS),
        "executeUpdateIndexes",   st -> st.executeUpdate(SQL, new int[] {1}),
        "executeUpdateColumnNames", st -> st.executeUpdate(SQL, new String[] {"id"}));

    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"execute", "executeKeys", "executeIndexes", "executeColumnNames",
        "executeUpdate", "executeUpdateKeys", "executeUpdateIndexes", "executeUpdateColumnNames"})
    void execute_accessSyntax_converted(String method) throws SQLException {
        init(AccessVersion.V2010);
        executeStatements("CREATE TABLE [t conv] (id LONG, [first name] TEXT)", "INSERT INTO [t conv] VALUES (1, 'Ann')");
        try (Statement st = ucanaccess.createStatement()) {
            EXECUTORS.get(method).accept(st);
        }
        checkQuery("SELECT [first name] FROM [t conv]", singleRec("Cyd"));
    }

}
