package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.UcanaccessBaseFileTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

/**
 * Opens a database encrypted by Access 2007, which requires Jackcess Encrypt on the classpath.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class EncryptedTest extends UcanaccessBaseFileTest {

    @Test
    void connect_correctPassword_readsTables() throws Exception {
        try (UcanaccessConnection conn = buildConnection().withDbPath(getAccessTempPath()).withPassword("Test123").build();
            ResultSet rs = conn.getMetaData().getTables(null, null, "%", new String[] {"TABLE"})) {
            List<String> tables = new ArrayList<>();
            while (rs.next()) {
                tables.add(rs.getString("TABLE_NAME"));
            }
            assertThat(tables).containsExactly("Table1");
        }
    }

    /**
     * Every property that puts the mirror on disk must encrypt it, else the decrypted data could be read there.
     */
    @ParameterizedTest(name = "[{index}] {0}={1}")
    @CsvSource({"memory, false", "mirrorFolder, java.io.tmpdir"})
    void connect_mirrorOnDisk_encryptsMirror(Property property, String value) throws Exception {
        String dbPath = getAccessTempPath();
        try (UcanaccessConnection conn = buildConnection().withDbPath(dbPath).withPassword("Test123")
            .withProp(property, value).build()) {
            DBReference ref = DBReferenceSingleton.getInstance().getReference(new File(dbPath));
            assertThat(ref.getDbIO()).isSameAs(conn.getDbIO());
            assertThat(ref.isInMemory()).isFalse();
            assertThat(ref.isEncryptHSQLDB()).isTrue();
        }
    }

    /**
     * The mirror of a database without encryption is encrypted on request.
     */
    @ParameterizedTest(name = "[{index}] {0}={1}")
    @CsvSource({"memory, false", "mirrorFolder, java.io.tmpdir"})
    void connect_unencryptedWithEncrypt_encryptsMirror(Property property, String value) throws Exception {
        String dbPath = createTempFileName(getClass().getSimpleName(), ".accdb").getAbsolutePath();
        try (UcanaccessConnection conn = buildConnection().withDbPath(dbPath).withNewDatabaseVersion(AccessVersion.V2016)
            .withProp(Property.encrypt, true).withProp(property, value).build()) {
            DBReference ref = DBReferenceSingleton.getInstance().getReference(new File(dbPath));
            assertThat(ref.getDbIO()).isSameAs(conn.getDbIO());
            assertThat(ref.isInMemory()).isFalse();
            assertThat(ref.isEncryptHSQLDB()).isTrue();
        }
    }

    @Test
    void connect_wrongPassword_fails() {
        assertThatThrownBy(() -> buildConnection().withDbPath(getAccessTempPath()).withPassword("wrong").build())
            .isInstanceOf(UcanaccessSQLException.class)
            .hasMessageContaining("Incorrect password provided");
    }

    /**
     * The password of an encrypted database is checked when decrypting it, which happens only for the first connection.
     * Further connections must be checked as well.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @NullSource
    @ValueSource(strings = {"", "wrong"})
    void connect_wrongPasswordWhileLoaded_fails(String password) throws Exception {
        String dbPath = getAccessTempPath();
        try (UcanaccessConnection conn = buildConnection().withDbPath(dbPath).withPassword("Test123").build()) {
            UcanaccessConnectionBuilder builder = buildConnection().withDbPath(dbPath);
            if (password == null) {
                builder.withoutUserPass();
            } else {
                builder.withPassword(password);
            }
            assertThatThrownBy(builder::build)
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("Incorrect password provided");
            try (UcanaccessConnection second = buildConnection().withDbPath(dbPath).withPassword("Test123").build()) {
                assertThat(second.getDbIO()).isSameAs(conn.getDbIO());
            }
        }
    }

    /**
     * A database of the Access 2007 format without encryption ignores the password, also for further connections.
     */
    @Test
    void connect_unencryptedWithPasswordWhileLoaded_acceptsAnyPassword() throws Exception {
        String dbPath = createTempFileName(getClass().getSimpleName(), ".accdb").getAbsolutePath();
        try (UcanaccessConnection conn = buildConnection().withDbPath(dbPath).withNewDatabaseVersion(AccessVersion.V2016)
                .withPassword("any").build();
            UcanaccessConnection second = buildConnection().withDbPath(dbPath).withPassword("other").build()) {
            assertThat(second.getDbIO()).isSameAs(conn.getDbIO());
        }
    }

}
