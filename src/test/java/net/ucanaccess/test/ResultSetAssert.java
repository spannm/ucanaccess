package net.ucanaccess.test;

import net.ucanaccess.util.IThrowingSupplier;
import org.assertj.core.api.AbstractAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ListAssert;
import org.assertj.core.groups.Tuple;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * AssertJ assertions for {@link ResultSet}. Apart from {@link #hasColumnLabels(String...)}, all assertions read the
 * remaining rows from the current cursor position to the end and then close the result set, so callers can pass a
 * metadata result directly, e.g. {@code assertThat(dbmd.getTables(..)).column("TABLE_NAME")}.
 *
 * @since 5.5.0
 */
public class ResultSetAssert extends AbstractAssert<ResultSetAssert, ResultSet> {

    /**
     * Creates an assertion for the given result set.
     *
     * @param actual the result set to check
     */
    public ResultSetAssert(ResultSet actual) {
        super(actual, ResultSetAssert.class);
    }

    /**
     * Verifies that the result set has exactly the given column labels in this order. Does not move the cursor.
     *
     * @param expected the expected column labels
     * @return this assertion
     */
    public ResultSetAssert hasColumnLabels(String... expected) {
        isNotNull();
        List<String> labels = read(() -> {
            ResultSetMetaData rsmd = actual.getMetaData();
            List<String> list = new ArrayList<>();
            for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                list.add(rsmd.getColumnLabel(i));
            }
            return list;
        });
        Assertions.assertThat(labels).as("column labels").containsExactly(expected);
        return myself;
    }

    /**
     * Verifies that the result set has no further row, and closes it.
     *
     * @return this assertion
     */
    public ResultSetAssert isEmpty() {
        isNotNull();
        if (readAndClose(actual::next)) {
            failWithMessage("%nExpecting result set to be empty, but it has rows");
        }
        return myself;
    }

    /**
     * Reads the values of one column from the remaining rows, closes the result set and returns a list assertion on
     * the values.
     *
     * @param label the column label
     * @return an assertion on the values in row order
     */
    public ListAssert<Object> column(String label) {
        isNotNull();
        List<Object> values = readAndClose(() -> {
            List<Object> list = new ArrayList<>();
            while (actual.next()) {
                list.add(actual.getObject(label));
            }
            return list;
        });
        return Assertions.assertThat(values).as("column %s", label);
    }

    /**
     * Reads the remaining rows as tuples, closes the result set and returns a list assertion on the rows, to be
     * compared with {@code Assertions.tuple(..)}.
     *
     * @param labels the column labels in tuple order, all columns if none are given
     * @return an assertion on the rows in result order
     */
    public ListAssert<Tuple> rows(String... labels) {
        isNotNull();
        List<Tuple> rows = readAndClose(() -> {
            int columnCount = actual.getMetaData().getColumnCount();
            List<Tuple> list = new ArrayList<>();
            while (actual.next()) {
                Object[] values = new Object[labels.length == 0 ? columnCount : labels.length];
                for (int i = 0; i < values.length; i++) {
                    values[i] = labels.length == 0 ? actual.getObject(i + 1) : actual.getObject(labels[i]);
                }
                list.add(new Tuple(values));
            }
            return list;
        });
        return Assertions.assertThat(rows).as("rows");
    }

    /**
     * Runs a read operation on the result set and rethrows an {@link SQLException} unchecked.
     *
     * @param <T>  type of the result
     * @param read the read operation
     * @return the result of the read
     */
    private static <T> T read(IThrowingSupplier<T, SQLException> read) {
        try {
            return read.get();
        } catch (SQLException ex) {
            throw new IllegalStateException(String.format("Failed to read the result set: %s", ex.getMessage()), ex);
        }
    }

    /**
     * Runs a read operation on the result set like {@link #read(IThrowingSupplier)} and closes the result set afterwards.
     *
     * @param <T>  type of the result
     * @param read the read operation
     * @return the result of the read
     */
    private <T> T readAndClose(IThrowingSupplier<T, SQLException> read) {
        return read(() -> {
            try (actual) {
                return read.get();
            }
        });
    }

}
