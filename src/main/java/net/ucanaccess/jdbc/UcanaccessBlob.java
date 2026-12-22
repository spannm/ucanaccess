package net.ucanaccess.jdbc;

import io.github.spannm.jackcess.util.OleBlob;
import io.github.spannm.jackcess.util.OleBlob.Content;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.util.Try;

import java.io.*;
import java.sql.Blob;
import java.sql.SQLException;

/**
 * Blob of an OLE column. A value that the mirror database holds as a {@link BlobKey} is read from the Access file, all
 * read methods then see the same data: the embedded file of an OLE package, otherwise the OLE value as it is.
 */
public class UcanaccessBlob implements Blob {
    private Blob                       blob;
    private boolean                    freed;
    private final UcanaccessConnection conn;

    public UcanaccessBlob(Blob blob, UcanaccessConnection conn) throws SQLException {
        this.blob = blob;
        this.conn = conn;
        if (blob.length() != 0) {
            BlobKey bk = BlobKey.getBlobKey(blob.getBinaryStream());
            if (bk != null) {
                OleBlob ole = bk.getOleBlob(this.conn.getDbIO());
                if (ole == null) {
                    throw new UcanaccessSQLException(String.format("OLE value of column %s not found", bk.getColumnName()));
                }
                this.blob = readData(ole, conn);
            }
        }
    }

    public static Blob createBlob(File fl, UcanaccessConnection conn) throws UcanaccessSQLException {
        return Try.catching(() -> {
            Blob oleBlob = new OleBlob.Builder().withPackagePrettyName(fl.getName()).withSimplePackage(fl).toBlob();
            return new UcanaccessBlob(oleBlob, conn);
        }).orThrow(UcanaccessSQLException::new);
    }

    public static Blob createBlob(UcanaccessConnection conn) throws SQLException {
        return new UcanaccessBlob(conn.getHSQLDBConnection().createBlob(), conn);
    }

    /**
     * Reads the data of an OLE value into memory: the embedded file of an OLE package, otherwise the whole value.
     *
     * @param ole  the OLE value read from the Access file, closed afterwards
     * @param conn the connection that creates the in-memory blob
     * @return an in-memory blob with the data
     * @throws UcanaccessSQLException if the OLE value cannot be read
     */
    private static Blob readData(OleBlob ole, UcanaccessConnection conn) throws UcanaccessSQLException {
        return Try.withResources(() -> ole, o -> {
            Content content = o.getContent();
            try (InputStream is = content instanceof OleBlob.EmbeddedContent
                ? ((OleBlob.EmbeddedContent) content).getStream() : o.getBinaryStream()) {
                Blob data = conn.getHSQLDBConnection().createBlob();
                data.setBytes(1, is.readAllBytes());
                return data;
            }
        }).orThrow(UcanaccessSQLException::new);
    }

    /**
     * Throws if {@link #free()} has been called.
     *
     * @throws UcanaccessSQLException if the blob has been freed
     */
    private void checkFreed() throws UcanaccessSQLException {
        if (freed) {
            throw new UcanaccessSQLException("Blob has been freed", SqlState.INVALID_LOCATOR);
        }
    }

    @Override
    public void free() throws SQLException {
        if (!freed) {
            freed = true;
            Try.catching(() -> blob.free()).orThrow(UcanaccessSQLException::new);
        }
    }

    @Override
    public InputStream getBinaryStream() throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.getBinaryStream()).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public InputStream getBinaryStream(long pos, long length) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.getBinaryStream(pos, length)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public byte[] getBytes(long pos, int length) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.getBytes(pos, length)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public long length() throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.length()).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public long position(Blob pattern, long start) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.position(pattern, start)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public long position(byte[] pattern, long start) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.position(pattern, start)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public OutputStream setBinaryStream(long pos) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.setBinaryStream(pos)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public int setBytes(long pos, byte[] bytes) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.setBytes(pos, bytes)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public int setBytes(long pos, byte[] bytes, int offset, int len) throws SQLException {
        checkFreed();
        return Try.catching(() -> blob.setBytes(pos, bytes, offset, len)).orThrow(UcanaccessSQLException::new);
    }

    @Override
    public void truncate(long len) throws SQLException {
        checkFreed();
        Try.catching(() -> blob.truncate(len)).orThrow(UcanaccessSQLException::new);
    }

}
