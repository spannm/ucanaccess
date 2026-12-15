package net.ucanaccess.console;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.jdbc.UcanaccessConnection;
import net.ucanaccess.test.UcanaccessBaseTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;

/**
 * Tests the welcome message the console {@link Main} prints after connecting.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class WelcomeMessageTest extends UcanaccessBaseTest {

    private Main main;

    /**
     * Uses a database with tables, saved queries and action queries.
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

    @Test
    void printWelcome_database_printsFormatContentsAndLoadTime() {
        File dbFile = copyResourceToTempFile(getAccessPath());

        assertThat(welcome(main, dbFile))
            .startsWith("UCanAccess ")
            .contains("Connected to " + dbFile.getAbsolutePath() + " (Access 2007, " + Main.formatSize(dbFile.length()) + ")")
            .contains("5 tables, 5 queries, 9 procedures, loaded in 1.2 s")
            .contains("Type 'quit' to exit");
    }

    @Test
    void printWelcome_passwordAndMemoryFalse_namesThemInDetails() throws Exception {
        File dbFile = copyResourceToTempFile(getTestDbDir() + "password.mdb");
        try (UcanaccessConnection conn = buildConnection()
            .withDbPath(dbFile.getAbsolutePath())
            .withPassword("ucanaccess")
            .withProp(Property.memory, false)
            .build()) {
            assertThat(welcome(new Main(conn, new BufferedReader(new StringReader(""))), dbFile))
                .contains(", password protected, memory=false)");
        }
    }

    /**
     * Returns the welcome message the given console prints for the given database.
     */
    private static String welcome(Main console, File dbFile) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(out, true, StandardCharsets.UTF_8)) {
            console.printWelcome(dbFile, 1234, ps);
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = '|', value = {
        "0             | 0 bytes",
        "1023          | 1023 bytes",
        "1024          | 1.0 KB",
        "421888        | 412 KB",
        "1258291       | 1.2 MB",
        "3650722201    | 3.4 GB"
    })
    void formatSize_bytes_returnsReadableUnit(long bytes, String expected) {
        assertThat(Main.formatSize(bytes)).isEqualTo(expected);
    }

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = '|', value = {
        "0     | 0 ms",
        "312   | 312 ms",
        "999   | 999 ms",
        "1000  | 1.0 s",
        "1449  | 1.4 s",
        "61000 | 61.0 s"
    })
    void formatDuration_millis_returnsReadableUnit(long millis, String expected) {
        assertThat(Main.formatDuration(millis)).isEqualTo(expected);
    }

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = '|', value = {
        "0 | 0 queries",
        "1 | 1 query",
        "2 | 2 queries"
    })
    void formatCount_count_choosesNoun(int count, String expected) {
        assertThat(Main.formatCount(count, "query", "queries")).isEqualTo(expected);
    }
}
