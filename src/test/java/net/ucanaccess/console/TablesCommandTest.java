package net.ucanaccess.console;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.UcanaccessBaseTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;

/**
 * Tests the {@code tables} command of the console {@link Main}.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class TablesCommandTest extends UcanaccessBaseTest {

    private Main main;

    /**
     * Uses a database with tables and saved queries, since queries cannot be created through UCanAccess.
     */
    @Override
    protected String getAccessPath() {
        return getTestDbDir() + "parameters.accdb";
    }

    /**
     * Returns the extension of the database used by this test.
     */
    @Override
    protected String getFileExtension() {
        return ".accdb";
    }

    /**
     * Opens the database and a console on top of it.
     */
    @BeforeEach
    void setUp() throws Exception {
        init();
        main = new Main(ucanaccess, new BufferedReader(new StringReader("")));
    }

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = '|', value = {
        "tables      | true",
        "TABLES      | true",
        "' tables '  | true",
        "tables x    | false",
        "SELECT 1    | false"
    })
    void isTables_command_detectsTablesCommand(String cmd, boolean expected) {
        assertThat(Main.isTables(cmd)).isEqualTo(expected);
    }

    @Test
    void listTables_tablesAndQueries_printsNamesWithType() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(out, true, StandardCharsets.UTF_8)) {
            main.listTables(ps);
        }

        assertThat(out.toString(StandardCharsets.UTF_8))
            .containsPattern("Membership\\s+\\W\\s+table")
            .containsPattern("queryWithParameters\\s+\\W\\s+query")
            .contains("(10 rows)");
    }
}
