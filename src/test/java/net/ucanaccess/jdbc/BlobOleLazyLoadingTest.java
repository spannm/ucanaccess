package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.UcanaccessBaseFileTest;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.System.Logger.Level;
import java.sql.Blob;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class BlobOleLazyLoadingTest extends UcanaccessBaseFileTest {

    // It only works with JRE 1.6 and later (JDBC 3)
    @Test
    void testBlobOLE() throws SQLException, IOException {
        init();

        final long binaryFileSize = 32718;
        byte[] initialBlobBytes = getBlobBytes();
        getLogger().log(Level.INFO, "BLOB size in backing database before retrieval: {0} bytes", initialBlobBytes.length);
        assertThat((long) initialBlobBytes.length).isLessThan(binaryFileSize);
        UcanaccessStatement st = ucanaccess.createStatement();
        ResultSet rs = st.executeQuery("SELECT Ole FROM OleTable ORDER BY ID");
        File file = createTempFileName("Copied", ".jpeg");
        rs.next();
        @SuppressWarnings("unused")
        Object obj = rs.getObject(1);
        try (InputStream isFromDb = rs.getBlob(1).getBinaryStream()) {
            copyFile(isFromDb, file);
        }
        assertEquals(file.length(), binaryFileSize);
        getLogger().log(Level.INFO, "File was created in {0}, size: {1} bytes", file.getAbsolutePath(), file.length());
        byte[] finalBlobBytes = getBlobBytes();
        getLogger().log(Level.INFO, "BLOB size in backing database after retrieval: {0} bytes", finalBlobBytes.length);
        if (!Arrays.equals(initialBlobBytes, finalBlobBytes)) {
            getLogger().log(Level.WARNING, "Simply retrieving BLOB changed byte data in backing database. Problem?");
        }
    }

    @Test
    void getBytes_olePackage_sameDataAsBinaryStream() throws SQLException, IOException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT Ole FROM OleTable ORDER BY ID")) {
            rs.next();
            byte[] streamed;
            try (InputStream is = rs.getBinaryStream(1)) {
                streamed = is.readAllBytes();
            }
            assertThat(streamed).hasSize(32718);
            assertThat(rs.getBytes(1)).isEqualTo(streamed);
            assertThat(rs.getBytes("Ole")).isEqualTo(streamed);

            Blob blob = rs.getBlob(1);
            assertThat(blob.length()).isEqualTo(streamed.length);
            assertThat(blob.getBytes(1, streamed.length)).isEqualTo(streamed);
            try (InputStream is = blob.getBinaryStream(11, 5)) {
                assertThat(is.readAllBytes()).isEqualTo(Arrays.copyOfRange(streamed, 10, 15));
            }
            assertThat(blob.position(Arrays.copyOfRange(streamed, 100, 120), 1)).isEqualTo(101);
        }
    }

    /**
     * {@code getObject} with a type returned the raw HSQLDB blob and the serialized blob key instead of the embedded file.
     */
    @Test
    void getObjectWithType_olePackage_sameDataAsGetBytes() throws SQLException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT Ole FROM OleTable ORDER BY ID")) {
            rs.next();
            byte[] expected = rs.getBytes(1);
            assertThat(expected).hasSize(32718);
            assertThat(rs.getObject(1, byte[].class)).isEqualTo(expected);
            assertThat(rs.getObject("Ole", byte[].class)).isEqualTo(expected);
            assertThat(rs.getObject(1, Blob.class)).isInstanceOf(UcanaccessBlob.class);
            assertThat(rs.getObject("Ole", Blob.class).length()).isEqualTo(expected.length);
            assertThat(rs.getObject(1, Object.class)).isInstanceOf(UcanaccessBlob.class);
        }
    }

    @Test
    void setBinaryStream_olePackage_changesBlob() throws SQLException, IOException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT Ole FROM OleTable ORDER BY ID")) {
            rs.next();
            Blob blob = rs.getBlob(1);
            try (OutputStream out = blob.setBinaryStream(1)) {
                out.write(new byte[] {1, 2, 3});
            }
            assertThat(blob.getBytes(1, 3)).containsExactly(1, 2, 3);
        }
    }

    @Test
    void free_olePackage_laterCallsThrow() throws SQLException {
        init();

        try (UcanaccessStatement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT Ole FROM OleTable ORDER BY ID")) {
            rs.next();
            Blob blob = rs.getBlob(1);
            blob.free();
            blob.free();
            assertThatThrownBy(blob::length).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.INVALID_LOCATOR).hasMessageContaining("Blob has been freed");
            assertThatThrownBy(blob::getBinaryStream).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.INVALID_LOCATOR).hasMessageContaining("Blob has been freed");
            assertThatThrownBy(() -> blob.getBytes(1, 1)).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.INVALID_LOCATOR).hasMessageContaining("Blob has been freed");
        }
    }

    @Test
    void free_createdBlob_laterCallsThrow() throws SQLException {
        init();

        Blob blob = ucanaccess.createBlob();
        blob.setBytes(1, new byte[] {1});
        blob.free();
        blob.free();
        assertThatThrownBy(blob::length).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.INVALID_LOCATOR).hasMessageContaining("Blob has been freed");
    }

    private byte[] getBlobBytes() throws SQLException {
        try (Statement hsqlSt = ucanaccess.getHSQLDBConnection().createStatement();
             ResultSet hsqlRs = hsqlSt.executeQuery("SELECT Ole FROM OleTable ORDER BY ID")) {
            hsqlRs.next();
            return hsqlRs.getBytes(1);
        }
    }

}
