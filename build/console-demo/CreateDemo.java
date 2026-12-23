import static java.time.LocalDate.of;

import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Creates the demo database {@code Bugs.accdb} for the animated console demo in the README, see
 * {@code console-demo.py}. All companies and bugs are made up.
 *
 * <p>Usage (Java 17+): {@code java -cp ucanaccess-<version>-uber.jar build/console-demo/CreateDemo.java /abs/path/Bugs.accdb}
 */
public class CreateDemo {

    /** A company with its bugs. */
    record Company(String name, String city) {}

    /** A bug, still open if {@code fixed} is {@code null}. */
    record Bug(Company company, String title, Severity severity, LocalDate reported, LocalDate fixed) {}

    /** Severity of a bug, stored in lower case. */
    enum Severity { LOW, MAJOR, CRITICAL }

    private static final Company       LEGACY    = new Company("Legacy & Sons", "New York");
    private static final Company       THROWABLE = new Company("Throwable Labs", "Munich");
    private static final Company       OFF_BY_1  = new Company("Off By One Ltd", "Stockholm");
    private static final Company       TABS      = new Company("Tabs Not Spaces", "Tokyo");
    private static final Company       SPAGHETTI = new Company("Spaghetti Works", "The Hague");
    private static final Company       PRINTING  = new Company("Printing Inc.", "Istanbul");

    // the order gives the ids, "Fix for bug 7" refers to the 7th bug
    private static final List<Company> COMPANIES = List.of(LEGACY, THROWABLE, OFF_BY_1, TABS, SPAGHETTI, PRINTING);
    private static final List<Bug>     BUGS      = List.of(
        new Bug(LEGACY, "Y2K bug", Severity.CRITICAL, of(1999, 12, 31), null),
        new Bug(LEGACY, "Date shown as 30.12.1899", Severity.MAJOR, of(2019, 3, 14), null),
        new Bug(LEGACY, "Evil Encoding", Severity.MAJOR, of(2021, 6, 1), null),
        new Bug(THROWABLE, "Log4Shell in audit log", Severity.CRITICAL, of(2021, 12, 9), of(2021, 12, 10)),
        new Bug(THROWABLE, "Works on my machine", Severity.LOW, of(2026, 11, 2), null),
        new Bug(THROWABLE, "catch (Throwable t) {}", Severity.CRITICAL, of(2026, 12, 7), null),
        new Bug(OFF_BY_1, "Loop runs one time too many", Severity.MAJOR, of(2026, 10, 20), of(2026, 10, 21)),
        new Bug(OFF_BY_1, "Fix for bug 7 broke it again", Severity.CRITICAL, of(2026, 10, 22), null),
        new Bug(TABS, "Diff shows every line changed", Severity.LOW, of(2026, 9, 5), of(2026, 9, 6)),
        new Bug(SPAGHETTI, "Button needs two clicks", Severity.MAJOR, of(2026, 8, 11), null),
        new Bug(SPAGHETTI, "Crash on leap day", Severity.CRITICAL, of(2024, 2, 29), of(2024, 3, 1)),
        new Bug(PRINTING, "OutOfPaperException", Severity.CRITICAL, of(2026, 12, 1), null));

    /**
     * Creates the database at the path given as first argument.
     *
     * @param args absolute path of the database to create
     * @throws SQLException if the database cannot be created
     */
    public static void main(String[] args) throws SQLException {
        String url = String.format("jdbc:ucanaccess://%s;newDatabaseVersion=V2016", args[0]);
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE Companies (CompanyID COUNTER PRIMARY KEY, Name TEXT(30), City TEXT(20))");
                st.execute("CREATE TABLE Bugs (BugID COUNTER PRIMARY KEY, CompanyID LONG REFERENCES Companies (CompanyID), "
                    + "Title TEXT(40), Severity TEXT(10), Reported DATETIME, Fixed DATETIME)");
            }
            Map<Company, Integer> ids = insertCompanies(conn);
            insertBugs(conn, ids);
        }
    }

    /**
     * Inserts the companies and returns the ids Access generated for them.
     *
     * @param conn connection to the demo database
     * @return generated id by company
     * @throws SQLException if an insert fails
     */
    private static Map<Company, Integer> insertCompanies(Connection conn) throws SQLException {
        Map<Company, Integer> ids = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO Companies (Name, City) VALUES (?, ?)",
            Statement.RETURN_GENERATED_KEYS)) {
            for (Company company : COMPANIES) {
                ps.setString(1, company.name());
                ps.setString(2, company.city());
                ps.executeUpdate();
                try (ResultSet keys = ps.getGeneratedKeys()) {
                    keys.next();
                    ids.put(company, keys.getInt(1));
                }
            }
        }
        return ids;
    }

    /**
     * Inserts the bugs.
     *
     * @param conn connection to the demo database
     * @param ids  generated id by company
     * @throws SQLException if an insert fails
     */
    private static void insertBugs(Connection conn, Map<Company, Integer> ids) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO Bugs (CompanyID, Title, Severity, Reported, Fixed) VALUES (?, ?, ?, ?, ?)")) {
            for (Bug bug : BUGS) {
                ps.setInt(1, ids.get(bug.company()));
                ps.setString(2, bug.title());
                ps.setString(3, bug.severity().name().toLowerCase(Locale.ROOT));
                ps.setDate(4, Date.valueOf(bug.reported()));
                if (bug.fixed() == null) {
                    ps.setNull(5, Types.TIMESTAMP);
                } else {
                    ps.setDate(5, Date.valueOf(bug.fixed()));
                }
                ps.executeUpdate();
            }
        }
    }

}
