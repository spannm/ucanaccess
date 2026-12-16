package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AbstractBaseTest;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class BlobKeyTest extends AbstractBaseTest {

    @Test
    void getBlobKey_primaryKeyValues_roundTrips() throws Exception {
        Map<String, Object> key = new HashMap<>();
        key.put("id", 42);
        key.put("code", "A-1");
        key.put("amount", new BigDecimal("12.34"));
        key.put("big", Long.MAX_VALUE);
        key.put("flag", true);
        key.put("created", LocalDateTime.of(2026, 12, 17, 20, 15));
        key.put("guid", UUID.fromString("6f9619ff-8b86-d011-b42d-00c04fc964ff"));
        byte[] bytes = new BlobKey(key, "t_blob", "c_ole").getBytes();

        BlobKey read = BlobKey.getBlobKey(new ByteArrayInputStream(bytes));

        assertThat(read).isNotNull();
        assertThat(read.getKey()).isEqualTo(key);
        assertThat(read.getColumnName()).isEqualTo("c_ole");
    }

    @Test
    void getBlobKey_foreignClassInKey_isRejectedBeforeReadObject() throws Exception {
        Map<String, Object> key = new HashMap<>();
        key.put("id", new Gadget());
        byte[] bytes = new BlobKey(key, "t_blob", "c_ole").getBytes();
        Gadget.reads = 0;

        assertThat(BlobKey.getBlobKey(bytes)).isNull();
        assertThat(Gadget.reads).isZero();
    }

    @Test
    void getBlobKey_otherSerializedObject_returnsNull() throws Exception {
        List<String> list = new ArrayList<>(List.of("a"));
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(list);
        }

        assertThat(BlobKey.getBlobKey(bos.toByteArray())).isNull();
    }

    @Test
    void getBlobKey_plainBytes_returnsNull() {
        assertThat(BlobKey.getBlobKey(new byte[] {1, 2, 3, 4})).isNull();
    }

    /** Stands in for a deserialization gadget, counts how often the stream calls its {@code readObject}. */
    private static final class Gadget implements Serializable {
        private static final long serialVersionUID = 1L;
        private static int        reads;

        /**
         * Counts the call, a rejected class must never get here.
         *
         * @param in the stream being read
         */
        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            reads++;
            in.defaultReadObject();
        }
    }

}
