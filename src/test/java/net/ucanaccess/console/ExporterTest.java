package net.ucanaccess.console;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import net.ucanaccess.test.AbstractBaseTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Types;

import javax.sql.rowset.serial.SerialBlob;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ExporterTest extends AbstractBaseTest {

    @Test
    void testToCsvReplacingNewlines() {
        boolean preserveNewlines = false;
        assertEquals("\"a,b\"", Exporter.toCsv("a,b", ",", preserveNewlines));
        assertEquals("\"a,,b\"", Exporter.toCsv("a,,b", ",", preserveNewlines));
        assertEquals("\"a\"\"b\"", Exporter.toCsv("a\"b", ",", preserveNewlines));
        assertEquals("a  b", Exporter.toCsv("a\r\nb", ",", preserveNewlines));
        assertEquals("a\tb", Exporter.toCsv("a\tb", ",", preserveNewlines));
        assertEquals("a'b'c", Exporter.toCsv("a'b'c", ",", preserveNewlines));
    }

    @Test
    void testToCsvPreservingNewlines() {
        boolean preserveNewlines = true;
        assertEquals("\"a\r\nb\"", Exporter.toCsv("a\r\nb", ",", preserveNewlines));
    }

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = ';', value = {
        Types.CHAR + "; string",
        Types.DECIMAL + "; float64",
        Types.INTEGER + "; int64",
        Types.TIMESTAMP + "; timestamp",
        Types.VARCHAR + "; string",
        // any type not explicitly defined in the switch statement is mapped to a "string".
        Types.BIT + "; string",
        Types.VARBINARY + "; bytes",
        Types.BLOB + "; bytes"
    })
    void testToBigQueryType(int sqlType, CharSequence expected) {
        assertEquals(expected, Exporter.toBigQueryType(sqlType));
    }

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = ';', value = {
        "0; required",
        "1; nullable",
        "2; nullable",
        "3; nullable"
    })
    void testToBigQueryNullable(int nullable, CharSequence expected) {
        assertEquals(expected, Exporter.toBigQueryNullable(nullable));
    }

    @Test
    void dumpCsv_binaryValues_writesBase64() throws Exception {
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(meta.getColumnCount()).thenReturn(1);
        when(meta.getColumnLabel(1)).thenReturn("BIN");
        ResultSet rs = mock(ResultSet.class);
        when(rs.getMetaData()).thenReturn(meta);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getObject(1)).thenReturn(new byte[] {1, 2, 3}, new SerialBlob(new byte[] {4, 5, 6}));

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(baos, true, StandardCharsets.UTF_8)) {
            new Exporter.Builder().build().dumpCsv(rs, ps);
        }

        assertThat(baos.toString(StandardCharsets.UTF_8).lines()).containsExactly("BIN", "AQID", "BAUG");
    }

    @Test
    void testToSchemaRow() {
        assertEquals("{\"name\": \"MyName\", \"type\": \"int64\", \"mode\": \"nullable\"}",
            Exporter.toSchemaRow("MyName", Types.INTEGER, ResultSetMetaData.columnNullable));
    }
}
