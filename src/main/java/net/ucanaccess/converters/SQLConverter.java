package net.ucanaccess.converters;

import io.github.spannm.jackcess.TableBuilder;
import net.ucanaccess.exception.InvalidCreateStatementException;
import net.ucanaccess.jdbc.NormalizedSQL;
import net.ucanaccess.jdbc.UcanaccessConnection;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@SuppressWarnings({"PMD.FieldDeclarationsShouldBeAtStartOfClass", "PMD.UnnecessaryFullyQualifiedName"})
public final class SQLConverter {

    public static final class Patterns {
        private static final Pattern       SELECT_FROM_START          = Pattern.compile("\\s*SELECT\\s+", Pattern.CASE_INSENSITIVE);
        private static final Pattern       SELECT_FROM_END            = Pattern.compile("\\s*FROM[\\s\\[]+", Pattern.CASE_INSENSITIVE);
        private static final Pattern       UNESCAPED_ALIAS            = Pattern.compile("\\s*AS\\s*", Pattern.CASE_INSENSITIVE);
        private static final Pattern       QUOTE_S                    = Pattern.compile("(')+");
        private static final Pattern       DOUBLE_QUOTE_S             = Pattern.compile("(\")+");
        private static final Pattern       QUOTE_M                    = Pattern.compile("'(([^'])*)'");
        private static final Pattern       DOUBLE_QUOTE_M             = Pattern.compile("\"(([^\"])*)\"");
        private static final Pattern       QUOTED_SEGMENT             = Pattern.compile("\"[^\"]*+(?:\"\"[^\"]*+)*+\"|'[^']*+(?:''[^']*+)*+'");
        private static final Pattern       MASKED_SEGMENT             = Pattern.compile("([\"'])(\\d+)\\1");
        // the leading lookarounds skip start positions inside a word or whitespace run, which can never begin the leftmost match
        private static final Pattern       FIND_LIKE                  = Pattern.compile(
            "(?!(?<=[\\w.])[\\w.])(?!(?<=[\\s(])[\\s(])[\\s\\(]*+([\\w\\.]*)([\\s\\)]*+)((?:NOT\\s*)*)LIKE\\s*+'((?:[^']|'')*+)'", Pattern.CASE_INSENSITIVE);
        private static final Pattern       ACCESS_LIKE_CHARINTERVAL   = Pattern.compile("\\[(?:\\!*[a-zA-Z0-9]\\-[a-zA-Z0-9])+\\]");
        private static final Pattern       ACCESS_LIKE_ESCAPE         = Pattern.compile("\\[[\\*?_#\\[]\\]");
        private static final Pattern       CHECK_DDL                  = Pattern.compile("^(\\s*(CREATE|ALTER|DROP|ENABLE|DISABLE))\\s+.*", Pattern.CASE_INSENSITIVE);
        private static final Pattern       KIND_OF_SUBQUERY           = Pattern.compile("(\\[)([^\\]]*+)(\\]\\.\\s)", Pattern.CASE_INSENSITIVE);
        private static final Pattern       NO_DATA                    = Pattern.compile(" WITH\\s+NO\\s+DATA", Pattern.CASE_INSENSITIVE);
        private static final Pattern       NO_ALPHANUMERIC            = Pattern.compile("\\W");
        private static final Pattern       IDENTITY                   = Pattern.compile("(\\W+)(@@identity)(\\W*)", Pattern.CASE_INSENSITIVE);
        // text literal in single quotes, with doubled quotes inside
        private static final Pattern       TEXT_LITERAL               = Pattern.compile("'(?:[^']|'')*+'");
        // time without seconds in a date literal
        private static final Pattern       DATE_NO_SECONDS            = Pattern.compile(
            "#([^#]*?)(?<![:\\d])(\\d{1,2}:\\d{1,2})(\\s*(?:AM|PM)?)#", Pattern.CASE_INSENSITIVE);
        // division operator, but not the start or end of a comment
        private static final Pattern       DIVISION                   = Pattern.compile("(?<![/*])/(?![/*])");
        // text variants of string functions, which behave like the base function except for Null
        private static final Pattern       DOLLAR_FUNCTIONS           = Pattern.compile(
            "(\\W)(ChrW|Chr|Format|Hex|LCase|LTrim|Mid|Oct|RTrim|Space|Str|String|Trim|UCase)\\$\\s*\\(", Pattern.CASE_INSENSITIVE);
        private static final Pattern       SELECT_IDENTITY            = Pattern.compile("SELECT\\s+@@identity.*", Pattern.CASE_INSENSITIVE);
        private static final Pattern       HAS_FROM                   = Pattern.compile("\\s+FROM\\s+", Pattern.CASE_INSENSITIVE);
        private static final Pattern       FORMULA_DEPS               = Pattern.compile("\\[([^\\]]*)\\]");
        private static final Pattern       EXCLAM_POINT               = Pattern.compile("(\\!)(\\s*)([^\\=])");
        private static final Pattern       YES                        = Pattern.compile("(\\W)YES(\\W)", Pattern.CASE_INSENSITIVE);
        private static final Pattern       NO                         = Pattern.compile("(\\W)NO(\\W)", Pattern.CASE_INSENSITIVE);
        private static final Pattern       WITH_OWNERACCESS_OPTION    = Pattern.compile("(\\W)WITH\\s+OWNERACCESS\\s+OPTION(\\W)", Pattern.CASE_INSENSITIVE);
        private static final Pattern       DIGIT_STARTING_IDENTIFIERS = Pattern.compile("(\\W)(\\d+[_A-Z][_A-Z0-9]*)(\\W)", Pattern.CASE_INSENSITIVE);
        private static final Pattern       UNDERSCORE_IDENTIFIERS     = Pattern.compile("(\\W)(_[_A-Z0-9]++)(\\W)", Pattern.CASE_INSENSITIVE);
        // the word DUAL, which names the table Dual of the database once it was renamed
        private static final Pattern       DUAL                       = Pattern.compile("\\bDUAL\\b", Pattern.CASE_INSENSITIVE);
        private static final List<Pattern> DEFAULT_CATCH              = List.of(
            Pattern.compile("(\\s*DEFAULT\\s+)('[^']*+(?:''[^']*+)*+')([\\s\\)\\,])", Pattern.CASE_INSENSITIVE),
            Pattern.compile("(\\s*DEFAULT\\s+)(\"[^\"]*+(?:\"\"[^\"]*+)*+\")([\\s\\)\\,])", Pattern.CASE_INSENSITIVE),
            Pattern.compile("(\\s*DEFAULT\\s+)([0-9\\.\\-\\+]+)([\\s\\)\\,])", Pattern.CASE_INSENSITIVE),
            Pattern.compile("(\\s*DEFAULT\\s+)([_0-9A-Z]*\\([^\\)]*\\))([\\s\\)\\,])", Pattern.CASE_INSENSITIVE));
        private static final Pattern       DEFAULT_CATCH_0            = Pattern.compile("(\\s*DEFAULT\\s+)", Pattern.CASE_INSENSITIVE);
        public static final Pattern        NOT_NULL                   = Pattern.compile("\\sNOT\\sNULL", Pattern.CASE_INSENSITIVE);
        private static final Pattern       QUOTED_ALIAS               = Pattern.compile(
            "(\\s+AS\\s*)(\\[[^\\]]*\\])(\\W)", Pattern.CASE_INSENSITIVE);
        private static final Pattern       DISTINCT_ROW               = Pattern.compile("\\s+DISTINCTROW\\s+", Pattern.CASE_INSENSITIVE);
        private static final Pattern       DEFAULT_VARCHAR            = Pattern.compile("(\\W)VARCHAR([\\s,\\)])", Pattern.CASE_INSENSITIVE);
        private static final Pattern       DEFAULT_VARCHAR_0          = Pattern.compile("(\\W)VARCHAR([^\\(])", Pattern.CASE_INSENSITIVE);
        private static final Pattern       ESPRESSION_DIGIT           = Pattern.compile("([\\d]+)(?![\\.\\d])");

        // operand of the operators ^, Mod and \: a function call, an identifier, a quoted identifier, an unsigned
        // number, an expression in parentheses or a parameter marker; calls and parentheses may nest one level deep.
        // A sign is left out, as it would swallow a minus operator before and binds weaker than ^ in Access, except
        // for the sign of a number literal, see SIGNED_NUMBER_REGEX
        private static final String          OPERAND_REGEX              =
                "(?!(?i:AND|OR|NOT|IN|IS|LIKE|BETWEEN|SELECT|FROM|WHERE|ON|WHEN|THEN|ELSE|HAVING|BY|AS|EXISTS|VALUES|SET"
              + "|ALL|ANY|SOME|DISTINCT)\\b)(?:"
              + "\\b[a-zA-Z_]\\w*\\s*\\((?:[^()]++|\\([^()]*+\\))*+\\)"
              + "|\\b[a-zA-Z_][a-zA-Z0-9_.]*\\b"
              + "|\"[^\"]+\""
              + "|(?<![\\w.])(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?"
              + "|\\((?:[^()]++|\\([^()]*+\\))*+\\)"
              + "|\\?"
              + ")";
        // number literal with a sign that cannot be a binary operator, as nothing or an operator, a comma, an opening
        // parenthesis or a keyword comes before; Access reads it as one negative number, so -2^2 is 4, but -(2)^2 is -4
        private static final String          SIGNED_NUMBER_REGEX        =
                "(?<=(?:^|[(,=<>+\\-*/&^\\\\]|\\b(?i:SELECT|WHERE|AND|OR|NOT|WHEN|THEN|ELSE|ON|HAVING|SET|VALUES|BY|IN|LIKE"
              + "|BETWEEN|IS|MOD|RETURN))\\s{0,20})[+-](?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?";
        // operands joined by * and /, which bind stronger than Mod and \; only a term on the right of an operator may
        // start with a sign
        private static final String          TERM_REGEX                 =
            OPERAND_REGEX + "(?:\\s*[*/]\\s*[+-]?\\s*" + OPERAND_REGEX + ")*+";

        private static final Pattern         POWER_OPERATION            = Pattern.compile(
            "(" + SIGNED_NUMBER_REGEX + '|' + OPERAND_REGEX + ")\\s*\\^\\s*([+-]?\\s*" + OPERAND_REGEX + ")");
        private static final Pattern         MOD_OPERATION              = Pattern.compile(
            "(" + TERM_REGEX + ")\\s+MOD\\s+([+-]?\\s*" + TERM_REGEX + ")", Pattern.CASE_INSENSITIVE);
        private static final Pattern         INTEGER_DIVISION           = Pattern.compile(
            "(" + TERM_REGEX + ")\\s*\\\\\\s*([+-]?\\s*" + TERM_REGEX + ")");

        private Patterns() {
        }
    }

    private static final String              NAME_PAT                       = "(([_a-zA-Z0-9])+|\\[([^\\]])*\\]|`([^`])*`)";
    private static final int                 NAME_PAT_STEP                  = 4;
    private static final String              UNION                          = "(;)(\\s*)((?i)UNION)(\\s*)";
    private static final String              BACKTICK                       = "(`)([^`]*)(`)";
    private static final String              DELETE_ALL                     = "((?i)DELETE\\s+)(\\*)(\\s+(?i)FROM\\s+)";
    private static final String              PARAMETERS                     = "(?i)PARAMETERS([^;]*);";
    private static final String              BIG_BANG                       = "1899-12-30";
    private static final List<String>        KEYWORDS_LIST                  = List.of(
        "ALL", "ALTER", "AND", "ANY", "AS", "AT", "AVG", "BETWEEN", "BOTH", "BY", "CALL", "CASE", "CAST", "CHECK", "COALESCE", "CONSTRAINT",
        "CONVERT", "CORRESPONDING", "COUNT", "CREATE", "CROSS", "DEFAULT", "DISTINCT", "DO", "DROP", "ELSE", "END", "EVERY", "EXCEPT", "EXISTS",
        "FOR", "FOREIGN", "FROM", "FULL", "GRANT", "GROUP", "HAVING", "IN", "INNER", "INTERSECT", "INTO", "IS", "JOIN", "LEADING", "LEAVE",
        "LEFT", "LIKE", "MAX", "MIN", "NATURAL", "NOT", "NULLIF", "ON", "OR", "ORDER", "OUTER", "PRIMARY", "REFERENCES", "RIGHT", "ROW",
        "SELECT", "SET", "SOME", "STDDEV_POP", "STDDEV_SAMP", "SUM", "TABLE", "THEN", "TO", "TRAILING", "TRIGGER", "UNION", "UNIQUE",
        "USER", "USING", "VALUES", "VAR_POP", "VAR_SAMP", "WHEN", "WHERE", "WITH");
    private static final Pattern             PAT_KEYWORD_ALIAS              = Pattern.compile(
        "(\\s+AS\\s+)("
        + KEYWORDS_LIST.stream()
            .filter(s -> !"SELECT".equals(s))
            .collect(Collectors.joining("|"))
        + ")(\\W)", Pattern.CASE_INSENSITIVE);

    private static final String              DOUBLE_DIVISION                = " * CAST(1 AS DOUBLE) / ";
    public static final String               DATE_ACCESS_FORMAT             = "(0[1-9]|[1-9]|1[012])/(0[1-9]|[1-9]|[12]\\d|3[01])/(\\d\\d\\d\\d)";
    public static final String               DATE_FORMAT                    = "(\\d\\d\\d\\d)-(0[1-9]|[1-9]|1[012])-(0[1-9]|[1-9]|[12]\\d|3[01])";
    public static final String               HHMMSS_ACCESS_FORMAT           = "(\\d|0\\d|1\\d|2[0-4]):(\\d|[0-5]\\d):(\\d|[0-5]\\d)";
    public static final String               HHMMSS_FORMAT                  = "(\\d|0\\d|1\\d|2[0-4]):(\\d|[0-5]\\d):([0-5]\\d|\\d)";

    private static final List<String>        PROCEDURE_KEYWORDS             = List.of("NEW", "ROW");
    /** Keywords that end an operand of the concatenation operator &amp;. */
    private static final Set<String>         CONCAT_BOUNDARIES              = Set.of("SELECT", "FROM", "WHERE", "AND",
        "OR", "NOT", "AS", "ON", "CASE", "WHEN", "THEN", "ELSE", "END", "HAVING", "GROUP", "ORDER", "BY", "LIKE", "BETWEEN",
        "IS", "IN", "VALUES", "SET", "UNION", "JOIN", "INNER", "LEFT", "RIGHT", "OUTER", "INTO", "ASC", "DESC", "LIMIT",
        "TOP", "DISTINCT", "ALL", "EXISTS", "ESCAPE");
    /** Keywords that follow the FROM clause, so a SELECT without FROM ends before them. */
    private static final List<String>        SELECT_END_KEYWORDS            = List.of("WHERE", "GROUP", "HAVING", "ORDER",
        "UNION", "INTERSECT", "EXCEPT");
    /** Functions that return a time of day, which Access adds to a date like a number. */
    private static final List<String>        TIME_FUNCTIONS                 = List.of("TimeSerial", "TimeValue", "Time");
    /** Operators that make an IIf condition logical, see {@link #wrapIifConditions(String)}. */
    private static final List<String>        LOGICAL_OPERATORS              = List.of("AND", "OR", "NOT", "IS", "IN", "BETWEEN",
        "LIKE");
    /** Access time literals become timestamps on this day, see {@link #convertDateLiterals(String)}. */
    private static final String              TIME_LITERAL_START             = "Timestamp'" + BIG_BANG + " ";
    // shared by all connections and filled while loading databases and converting statements, so they must be
    // thread-safe; the list is read on every conversion and rarely changed, hence copy-on-write
    private static final List<String>        WHITE_SPACED_TABLE_NAMES       = new CopyOnWriteArrayList<>();
    private static final Set<String>         ESCAPED_IDENTIFIERS            = ConcurrentHashMap.newKeySet();
    private static final Set<String>         ALREADY_ESCAPED_IDENTIFIERS    = ConcurrentHashMap.newKeySet();
    private static final Set<String>         APOSTROPHISED_NAMES            = ConcurrentHashMap.newKeySet();
    private static final Set<String>         WORKAROUND_FUNCTIONS           = ConcurrentHashMap.newKeySet();

    /** Name of an Access table Dual in HSQLDB, whose own table DUAL always wins in Oracle syntax mode. */
    private static final String              DUAL_TABLE_NAME                = "DUAL_13031971";

    private static boolean                   dualUsedAsTableName            = false;

    private SQLConverter() {
    }

    public static boolean hasIdentity(String sql) {
        return sql.contains("@@") && sql.toUpperCase(Locale.US).contains("@@IDENTITY");
    }

    private static void aliases(String sql, NormalizedSQL nsql) {
        Matcher m = Patterns.SELECT_FROM_START.matcher(sql);
        if (m.find()) {

            int init = m.end();
            sql = sql.substring(init);
            m = Patterns.SELECT_FROM_END.matcher(sql);
            if (m.find()) {
                int end = m.start();
                sql = sql.substring(0, end);

                for (m = Patterns.UNESCAPED_ALIAS.matcher(sql); m.find(); m = Patterns.UNESCAPED_ALIAS.matcher(sql)) {
                    int e = m.end();

                    sql = sql.substring(e) + " ";
                    char[] sqlc = sql.toCharArray();
                    if (sqlc[0] == '[') {
                        continue;
                    }
                    StringBuilder sb = new StringBuilder();
                    for (char c : sqlc) {
                        if (c == ' ' || c == '\n' || c == '\r' || c == ',') {
                            String key = preEscapingIdentifier(sb.toString());
                            nsql.put(key, sb.toString());
                            break;
                        } else {
                            sb.append(c);
                        }
                    }
                }

            }
        }
    }

    public static String preprocess(String sql, Object key) {
        Matcher m1 = Patterns.SELECT_IDENTITY.matcher(sql);
        Matcher m2 = Patterns.HAS_FROM.matcher(sql);
        String end = m1.matches() && !m2.find() ? " FROM DUAL" : "";
        if (key instanceof String) {
            key = "'" + key + "'";
        }
        return Patterns.IDENTITY.matcher(sql).replaceAll("$1" + key + "$3") + end;
    }

    public static boolean isListedAsKeyword(String s) {
        return s != null && KEYWORDS_LIST.contains(s.toUpperCase(Locale.ROOT));
    }

    private static int[] getQuoteGroup(String s) {
        if (!s.contains("''")) {
            Matcher m = Patterns.QUOTE_M.matcher(s);
            if (m.find()) {
                return new int[] {m.start(), m.end()};
            }
        } else {
            int[] ret = {-1, -1};
            Matcher m = Patterns.QUOTE_S.matcher(s);
            while (m.find()) {
                int start = m.start();
                int end = m.end();
                if ((end - start) % 2 == 0) {
                    if (ret[0] == -1) {
                        return new int[] {m.start(), m.end()};
                    }
                } else {
                    if (ret[0] == -1) {
                        ret[0] = m.start();
                    } else {
                        ret[1] = m.end();
                        return ret;
                    }
                }
            }
        }
        return new int[0];
    }

    private static int[] getDoubleQuoteGroup(String s) {
        if (!s.contains("\"\"")) {
            Matcher m = Patterns.DOUBLE_QUOTE_M.matcher(s);
            if (m.find()) {
                return new int[] {m.start(), m.end()};
            }
        } else {
            int[] ret = {-1, -1};
            Matcher mc = Patterns.DOUBLE_QUOTE_S.matcher(s);
            while (mc.find()) {
                int start = mc.start();
                int end = mc.end();
                if ((end - start) % 2 == 0) {
                    if (ret[0] == -1) {
                        return new int[] {mc.start(), mc.end()};
                    }
                } else {
                    if (ret[0] == -1) {
                        ret[0] = mc.start();
                    } else {
                        ret[1] = mc.end();
                        return ret;
                    }
                }
            }
        }
        return new int[0];
    }

    public enum DDLType {
        CREATE_TABLE_AS_SELECT("\\s*create\\s+table\\s+" + NAME_PAT + "\\s*(?)AS\\s*\\(\\s*((?)SELECT)"),
        CREATE_TABLE("\\s*create\\s+table\\s+" + NAME_PAT),
        DROP_TABLE_CASCADE("\\s*drop\\s+table\\s+" + NAME_PAT + "\\s+cascade"),
        DROP_TABLE("\\s*drop\\s+table\\s+" + NAME_PAT),
        ALTER_RENAME("\\s*alter\\s+table\\s+" + NAME_PAT + "\\s+rename\\s+to\\s+" + NAME_PAT),
        CREATE_PRIMARY_KEY("\\s*alter\\s+table\\s+" + NAME_PAT + "\\s+add\\s+(?:constraint\\s+" + NAME_PAT + "\\s+)?primary\\s+key(.*)"),
        CREATE_FOREIGN_KEY("\\s*alter\\s+table\\s+" + NAME_PAT + "\\s+add\\s+(?:constraint\\s+" + NAME_PAT
            + "\\s+)?foreign\\s+key\\s+" + "(?:\\(.*\\))\\s*references\\s+" + NAME_PAT + "(.*)"),
        DROP_FOREIGN_KEY("\\s*alter\\s+table\\s+" + NAME_PAT + "\\s+drop\\s+constraint\\s+" + NAME_PAT),
        ADD_COLUMN("\\s*alter\\s+table\\s+" + NAME_PAT + "\\s+add\\s+(?:column\\s+)?" + NAME_PAT + "(.*)"),
        CREATE_INDEX("CREATE\\s+(?:unique)?\\s*index\\s+" + NAME_PAT + "\\s+ON\\s+" + NAME_PAT + "\\s+"),
        DISABLE_AUTOINCREMENT("\\s*disable\\s+autoincrement\\s+on\\s*" + NAME_PAT),
        ENABLE_AUTOINCREMENT("\\s*enable\\s+autoincrement\\s+on\\s*" + NAME_PAT);

        private final Pattern pattern;

        DDLType(String regex) {
            pattern = Pattern.compile(regex, Pattern.CASE_INSENSITIVE);
        }

        public boolean in(DDLType... types) {
            for (DDLType type : types) {
                if (equals(type)) {
                    return true;
                }
            }
            return false;
        }

        public static DDLType getDDLType(String s) {
            DDLType[] dts = DDLType.values();
            for (DDLType cand : dts) {
                if (cand.pattern.matcher(s).find()) {
                    if (cand.equals(DDLType.DROP_TABLE_CASCADE)) {
                        return null;
                    }
                    return cand;
                }
            }
            return null;
        }

        private static String elab(String s) {
            if (!s.contains("[") || !s.contains("]")) {
                return s;
            }
            return s.replaceAll("\\[([^\\]]*)\\]", " $0 ");
        }

        /**
         * Returns the name of the first database object in the given DDL statement, usually the table.
         *
         * @param sql the DDL statement
         * @return the matched text or {@code null}
         */
        public String getDBObjectName(String sql) {
            return group(sql, 1);
        }

        /**
         * Returns the name of the second database object in the given DDL statement, e.g. a column or constraint.
         *
         * @param sql the DDL statement
         * @return the matched text or {@code null}
         */
        public String getSecondDBObjectName(String sql) {
            return group(sql, 1 + NAME_PAT_STEP);
        }

        /**
         * Returns the name of the third database object in the given DDL statement, e.g. the referenced table.
         *
         * @param sql the DDL statement
         * @return the matched text or {@code null}
         */
        public String getThirdDBObjectName(String sql) {
            return group(sql, 1 + 2 * NAME_PAT_STEP);
        }

        /**
         * Returns the column definition in the given DDL statement.
         *
         * @param sql the DDL statement
         * @return the matched text or {@code null}
         */
        public String getColumnDefinition(String sql) {
            return group(sql, 2 * NAME_PAT_STEP + 1);
        }

        /**
         * Returns the given group of this type's pattern matched against the given DDL statement, or {@code null} if it does not match.
         *
         * @param sql   the DDL statement
         * @param group the index of the capturing group
         * @return the captured text or {@code null}
         */
        private String group(String sql, int group) {
            Matcher m = pattern.matcher(elab(sql));
            return m.find() ? m.group(group) : null;
        }

        public String getSelect(String s) {
            Matcher m = pattern.matcher(s);
            if (m.find()) {
                return s.substring(m.start(m.groupCount()), s.lastIndexOf(')'));
            }
            return null;
        }
    }

    static void addWAFunctionName(String name) {
        WORKAROUND_FUNCTIONS.add(name);
    }

    public static DDLType getDDLType(String s) {
        return DDLType.getDDLType(s);
    }

    private static String replaceWorkAroundFunctions(String sql) {
        sql = Patterns.DOLLAR_FUNCTIONS.matcher(sql).replaceAll("$1$2(");
        String upper = sql.toUpperCase(Locale.ROOT);
        for (String waFun : WORKAROUND_FUNCTIONS) {
            if (mayContain(upper, waFun)) {
                sql = sql.replaceAll("(\\W)(?i)" + waFun + "\\s*\\(", "$1" + waFun + "WA(");
                upper = sql.toUpperCase(Locale.ROOT);
            }
        }
        sql = sql.replaceAll("(\\W)(?i)STDEV\\s*\\(", "$1STDDEV_SAMP(");
        sql = sql.replaceAll("(\\W)(?i)STDEVP\\s*\\(", "$1STDDEV_POP(");
        sql = sql.replaceAll("(\\W)(?i)VAR\\s*\\(", "$1VAR_SAMP(");
        sql = sql.replaceAll("(\\W)(?i)VARP\\s*\\(", "$1VAR_POP(");
        return sql.replaceAll("(\\W)(?i)currentUser\\s*\\(", "$1user(");
    }

    public static String restoreWorkAroundFunctions(String sql) {
        sql = sql.replace(DOUBLE_DIVISION, "/");
        String upper = sql.toUpperCase(Locale.ROOT);
        for (String waFun : WORKAROUND_FUNCTIONS) {
            if (mayContain(upper, waFun + "WA")) {
                sql = sql.replaceAll("(\\W)(?i)" + waFun + "WA\\s*\\(", "$1" + waFun + "(");
                upper = sql.toUpperCase(Locale.ROOT);
            }
        }
        sql = sql.replaceAll("(\\W)(?i)STDDEV_SAMP\\s*\\(", "$1STDEV(");
        sql = sql.replaceAll("(\\W)(?i)STDDEV_POP\\s*\\(", "$1STDEVP(");
        sql = sql.replaceAll("(\\W)(?i)VAR_SAMP\\s*\\(", "$1VAR(");
        sql = sql.replaceAll("(\\W)(?i)VAR_POP\\s*\\(", "$1VARP(");
        return sql.replaceAll("(\\W)(?i)user\\s*\\(", "$1currentUser(");
    }

    private static String replaceBacktick(String sql) {
        return sql.replaceAll(BACKTICK, "[$2]");
    }

    private static String replaceAposNames(String sql) {
        String upper = sql.toUpperCase(Locale.ROOT);
        for (String an : APOSTROPHISED_NAMES) {
            if (mayContain(upper, '[' + an + ']')) {
                sql = sql.replaceAll("(?i)" + Pattern.quote('[' + an + ']'), '[' + basicEscapingIdentifier(an) + ']');
                upper = sql.toUpperCase(Locale.ROOT);
            }
        }
        return sql;
    }

    /**
     * Returns whether a name may occur in a statement, ignoring case. The names of all loaded databases are checked for
     * every statement, so this cheap test runs before building a regular expression for a name.
     *
     * @param  upperSql the statement in upper case
     * @param  name     the name
     * @return          {@code false} if the name does not occur in the statement
     */
    private static boolean mayContain(String upperSql, String name) {
        return upperSql.contains(name.toUpperCase(Locale.ROOT));
    }

    /**
     * Escapes identifiers in brackets that contain an apostrophe or a double quote, which would otherwise be taken for
     * the start of a text literal. Names of the loaded database are already replaced by {@link #replaceAposNames}, this
     * covers new names, as in {@code CREATE TABLE} or {@code ADD COLUMN}. Text literals are left unchanged.
     *
     * @param  sql the SQL statement
     * @return     the statement with such identifiers escaped like the names of a loaded database
     */
    static String escapeQuotedIdentifiers(String sql) {
        if (sql.indexOf('[') < 0) {
            return sql;
        }
        StringBuilder sb = new StringBuilder(sql.length());
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            int end;
            if (c == '\'' || c == '"') {
                end = endOfTextLiteral(sql, i);
                sb.append(sql, i, end);
            } else if (c == '[' && sql.indexOf(']', i) > 0) {
                end = sql.indexOf(']', i) + 1;
                String name = sql.substring(i + 1, end - 1);
                String escaped = name.indexOf('\'') >= 0 || name.indexOf('"') >= 0 ? basicEscapingIdentifier(name) : null;
                sb.append(escaped == null ? sql.substring(i, end) : '[' + escaped + ']');
            } else {
                end = i + 1;
                sb.append(c);
            }
            i = end;
        }
        return sb.toString();
    }

    /**
     * Returns the index after the text literal starting at the given index, where a doubled quote character stands
     * for the character itself.
     *
     * @param  sql   the SQL statement
     * @param  start index of the opening quote character
     * @return       index after the closing quote character, or the length of the statement if it is missing
     */
    private static int endOfTextLiteral(String sql, int start) {
        char quote = sql.charAt(start);
        int i = start + 1;
        while (i < sql.length()) {
            if (sql.charAt(i) == quote) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return sql.length();
    }

    public static NormalizedSQL convertSQL(String sql, boolean creatingQuery) {
        return convertSQL(sql, null, creatingQuery);
    }

    public static NormalizedSQL convertSQL(String inputSql, UcanaccessConnection conn, boolean creatingQuery) {
        NormalizedSQL nsql = new NormalizedSQL();
        String sql = inputSql + " ";
        aliases(sql, nsql);
        sql = replaceBacktick(sql);
        sql = convertUnion(sql);
        sql = convertAccessDate(sql);
        // quoted aliases first, so that apostrophised aliases are not mangled by replaceAposNames
        sql = convertQuotedAliases(sql, nsql);
        sql = replaceAposNames(sql);
        sql = escapeQuotedIdentifiers(sql);
        sql = escape(sql);
        sql = convertLike(sql);
        sql = replaceWhiteSpacedTables(sql);
        sql = translateAccessPowerOperators(sql);
        sql = translateAccessIntegerOperators(sql);
        sql = translateAccessTimeAddition(sql);
        if (!creatingQuery) {
            Pivot.checkAndRefreshPivot(sql, conn);
            sql = DFunction.convertDFunctions(sql, conn);
        }
        // after the domain functions, which split dynamic criteria at &
        sql = translateAccessConcatenation(sql);
        sql = wrapIifConditions(sql);
        sql = addFromDual(sql);
        sql = sql.trim();

        nsql.setSql(sql);

        return nsql;
    }

    private static String replaceExclamationPoints(String sql) {
        return Patterns.EXCLAM_POINT.matcher(sql).replaceAll(".$2$3");
    }

    private static String convertOwnerAccess(String sql) {
        return Patterns.WITH_OWNERACCESS_OPTION.matcher(sql).replaceAll("");
    }

    private static String convertDeleteAll(String sql) {
        return sql.replaceAll(DELETE_ALL, "$1$3");
    }

    private static String convertUnion(String sql) {
        return sql.replaceAll(UNION, "$2$3$4");
    }

    private static String convertYesNo(String sql) {
        sql = Patterns.YES.matcher(sql).replaceAll("$1true$2");
        Matcher m = Patterns.NO_DATA.matcher(sql);
        if (m.find()) {
            sql = Patterns.NO.matcher(sql.substring(0, m.start())).replaceAll("$1false$2") + sql.substring(m.start());
        } else {
            sql = Patterns.NO.matcher(sql).replaceAll("$1false$2");
        }
        return sql;
    }

    private static String convertQuotedAliases(String sql, NormalizedSQL nsql) {
        for (Matcher m = Patterns.KIND_OF_SUBQUERY.matcher(sql); m.find(); m = Patterns.KIND_OF_SUBQUERY.matcher(sql)) {
            String g2 = m.group(2).trim();
            if (g2.endsWith(";")) {
                g2 = g2.substring(0, g2.length() - 1);
            }
            sql = sql.substring(0, m.start()) + "(" + g2 + ")" + sql.substring(m.end());
        }
        Set<String> hs = new HashSet<>();
        String sqle = sql;
        StringBuilder sqlN = new StringBuilder();
        for (Matcher m = Patterns.QUOTED_ALIAS.matcher(sqle); m.find(); m = Patterns.QUOTED_ALIAS.matcher(sqle)) {
            String g2 = m.group(2);
            if (g2.indexOf('\'') >= 0 || g2.indexOf('"') >= 0) {
                hs.add(g2);
            }
            String value = g2.substring(1, g2.length() - 1);
            nsql.put(preEscapingIdentifier(value), value);
            sqlN.append(sqle, 0, m.start()).append(m.group(1)).append(g2.replaceAll("['\"]", "")).append(m.group(3));
            sqle = sqle.substring(m.end());
        }
        sql = sqlN + sqle;
        for (String escaped : hs) {
            sql = sql.replaceAll("\\[" + escaped.substring(1, escaped.length() - 1) + "\\]",
                    escaped.replaceAll("['\"]", ""));
        }
        return sql;
    }

    private static String replaceDistinctRow(String sql) {
        return Patterns.DISTINCT_ROW.matcher(sql).replaceAll(" DISTINCT ");
    }

    /**
     * Registers a table name containing blanks, so that it is quoted in statements. Synchronized, because a name
     * containing an already registered one must be inserted before it.
     *
     * @param input table name
     */
    static synchronized void addWhiteSpacedTableNames(String input) {
        if (input == null) {
            return;
        }
        String name = basicEscapingIdentifier(input);
        if (name == null || WHITE_SPACED_TABLE_NAMES.contains(name)) {
            return;
        }
        for (String alrIn : WHITE_SPACED_TABLE_NAMES) {
            if (name.contains(alrIn)) {
                WHITE_SPACED_TABLE_NAMES.add(WHITE_SPACED_TABLE_NAMES.indexOf(alrIn), name);
                return;
            }
        }
        WHITE_SPACED_TABLE_NAMES.add(name);
    }

    public static NormalizedSQL convertSQL(String sql) {
        return convertSQL(sql, null, false);
    }

    public static NormalizedSQL convertSQL(String sql, UcanaccessConnection conn) {
        return convertSQL(sql, conn, false);
    }

    /**
     * Converts Access date literals like {@code #12/31/2026#} into timestamps, leaving text literals untouched.
     *
     * @param sql SQL string
     * @return converted SQL string
     */
    public static String convertAccessDate(String sql) {
        return replaceOutsideTextLiterals(sql, SQLConverter::convertDateLiterals);
    }

    /**
     * Converts the Access date literals of an SQL part without text literals.
     */
    private static String convertDateLiterals(String sql) {
        // a time without seconds like in #2026-01-01 23:59# gets seconds, which the patterns below require
        sql = Patterns.DATE_NO_SECONDS.matcher(sql).replaceAll("#$1$2:00$3#");
        sql = sql.replaceAll("#" + DATE_ACCESS_FORMAT + "#", "Timestamp('$3-$1-$2 00:00:00')")
                // FORMAT MM/dd/yyyy
                .replaceAll("#" + DATE_ACCESS_FORMAT + "\\s*(" + HHMMSS_ACCESS_FORMAT + ")#", "Timestamp0('$3-$1-$2 $4')")

                .replaceAll("#" + DATE_ACCESS_FORMAT + "\\s*(" + HHMMSS_ACCESS_FORMAT + ")\\s*(?i)AM#", "Timestamp0('$3-$1-$2 $4')")

                .replaceAll("#" + DATE_ACCESS_FORMAT + "\\s*(" + HHMMSS_ACCESS_FORMAT + ")\\s*(?i)PM#", "(Timestamp0('$3-$1-$2 $4')+ 12 Hour) ")
                // FORMAT yyyy-MM-dd
                .replaceAll("#" + DATE_FORMAT + "#", "Timestamp0('$1-$2-$3 00:00:00')")

                .replaceAll("#" + DATE_FORMAT + "\\s*(" + HHMMSS_ACCESS_FORMAT + ")#", "Timestamp0('$1-$2-$3 $4')")

                .replaceAll("#" + DATE_FORMAT + "\\s*(" + HHMMSS_ACCESS_FORMAT + ")\\s*(?i)AM#", "Timestamp0('$1-$2-$3 $4')")

                .replaceAll("#" + DATE_FORMAT + "\\s*(" + HHMMSS_ACCESS_FORMAT + ")\\s*(?i)PM#", "(Timestamp0('$1-$2-$3 $4')+ 12 Hour)")

                .replaceAll("#(" + HHMMSS_ACCESS_FORMAT + ")#", "Timestamp'" + BIG_BANG + " $1'")
                .replaceAll("#(" + HHMMSS_ACCESS_FORMAT + ")\\s*(?i)AM#", "Timestamp'" + BIG_BANG + " $1'")
                .replaceAll("#(" + HHMMSS_ACCESS_FORMAT + ")\\s*(?i)PM#", "(Timestamp'" + BIG_BANG + " $1'+ 12 Hour)");

        return sql;
    }

    private static String replaceWhiteSpacedTables(String sql) {
        String[] sqls = sql.split("'", -1);
        StringBuilder sb = new StringBuilder();
        String cm = "";
        for (int i = 0; i < sqls.length; ++i) {
            sb.append(cm).append(i % 2 == 0 ? replaceWhiteSpacedTables(sqls[i], "\"") : sqls[i]);
            cm = "'";
        }
        return sb.toString();
    }

    private static String replaceWhiteSpacedTables(String sql, String character) {
        String[] sqls = sql.split(character, -1);
        StringBuilder sb = new StringBuilder();
        String cm = "";
        for (int i = 0; i < sqls.length; ++i) {
            sb.append(cm).append(i % 2 == 0 ? replaceWhiteSpacedTableNames0(sqls[i]) : sqls[i]);
            cm = character;
        }
        return sb.toString();
    }

    private static String replaceWhiteSpacedTableNames0(String sql) {
        if (WHITE_SPACED_TABLE_NAMES.isEmpty()) {
            return sql;
        }
        String upper = sql.toUpperCase(Locale.ROOT);
        // workaround o.o. and l.o.
        for (String bst : WHITE_SPACED_TABLE_NAMES) {
            String dw = bst.replace(" ", "  ");
            if (mayContain(upper, dw)) {
                sql = sql.replaceAll(Pattern.quote(dw), bst);
                upper = sql.toUpperCase(Locale.ROOT);
            }
        }
        StringBuilder sb = new StringBuilder("(");
        String or = "";
        for (String bst : WHITE_SPACED_TABLE_NAMES) {
            if (mayContain(upper, bst)) {
                sb.append(or).append("(?i)").append(Pattern.quote(bst));
                or = "|";
            }
        }
        if (or.isEmpty()) {
            return sql;
        }
        sb.append(")");
        sql = sql.replaceAll("([^A-Za-z0-9\"])" + sb + "([^A-Za-z0-9\"])", " $1\"$2\"$3");
        return sql;
    }

    /**
     * Translates the Access power operator ^ into calls of the function POWER. Like in Access, ^ binds stronger than a
     * sign and chains from left to right, so -x^2 becomes -POWER(x, 2) and 2^3^2 becomes POWER(POWER(2, 3), 2). A
     * number literal keeps its sign, so -2^2 becomes POWER(-2, 2), unless the minus is a binary operator as in a -2^2.
     * <p>
     * Operands are found with regular expressions, so they cannot be nested deeper than one level of parentheses and
     * cannot be subqueries.
     *
     * @param sql SQL string
     * @return translated SQL string
     */
    static String translateAccessPowerOperators(String sql) {
        if (sql == null || !sql.contains("^")) {
            return sql;
        }
        return replaceOutsideTextLiterals(sql, part -> replaceRepeatedly(part, Patterns.POWER_OPERATION, "POWER($1, $2)"));
    }

    /**
     * Translates the Access concatenation operator &amp; into ||. Like in Access, &amp; binds weaker than + and -, so
     * {@code 1 & 2 + 3} is "15" and {@code 1 + 2 & 3} is "33", and it converts numbers to text. HSQLDB gives || the
     * same precedence as + and cannot concatenate two numbers, so each chain of operands joined by &amp; is put in
     * parentheses and its first operand is cast to text: {@code a & b + c} becomes
     * {@code CAST((a) AS LONGVARCHAR) || (b + c)}. An operand ends at a comma, a comparison, an unmatched parenthesis
     * or a keyword like AND or AS.
     *
     * @param sql SQL string with text literals in single quotes and identifiers in double quotes
     * @return translated SQL string
     */
    static String translateAccessConcatenation(String sql) {
        if (sql == null || sql.indexOf('&') < 0) {
            return sql;
        }
        String s = sql;
        for (int amp = findConcatOperator(s, 0); amp >= 0; amp = findConcatOperator(s, 0)) {
            boolean[] quoted = quotedPositions(s);
            int start = concatOperandStart(s, quoted, amp);
            List<String> operands = new ArrayList<>();
            operands.add(s.substring(start, amp).trim());
            int end = amp;
            int next = amp;
            while (next < s.length() && s.charAt(next) == '&' && !quoted[next]) {
                end = concatOperandEnd(s, quoted, next + 1);
                operands.add(s.substring(next + 1, end).trim());
                next = end;
                while (next < s.length() && Character.isWhitespace(s.charAt(next))) {
                    next++;
                }
            }
            String replacement;
            if (operands.stream().anyMatch(String::isEmpty)) {
                replacement = String.join(" || ", operands);
            } else {
                replacement = "CAST((" + operands.get(0) + ") AS LONGVARCHAR)" + operands.stream().skip(1)
                    .map(o -> " || (" + o + ")").collect(Collectors.joining());
            }
            String before = s.substring(0, start);
            String after = s.substring(end);
            s = before + (before.isEmpty() || Character.isWhitespace(before.charAt(before.length() - 1)) ? "" : " ")
                + replacement + (after.isEmpty() || Character.isWhitespace(after.charAt(0)) ? "" : " ") + after;
        }
        return s;
    }

    /**
     * Returns the position of the first &amp; outside text literals and quoted identifiers.
     *
     * @param sql  SQL string
     * @param from position to start at
     * @return position of the operator, -1 if there is none
     */
    private static int findConcatOperator(String sql, int from) {
        boolean[] quoted = quotedPositions(sql);
        for (int i = from; i < sql.length(); i++) {
            if (sql.charAt(i) == '&' && !quoted[i]) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Adds {@code FROM DUAL} to each SELECT without a FROM clause of its own, like {@code SELECT Now()}, which Access
     * allows and HSQLDB does not. This also covers subqueries, the parts of a UNION and INSERT ... SELECT.
     *
     * @param sql SQL string
     * @return SQL string with a FROM clause for each SELECT
     */
    static String addFromDual(String sql) {
        boolean[] quoted = quotedPositions(sql);
        markBrackets(sql, quoted);
        List<Integer> inserts = new ArrayList<>();
        for (int i = 0; i < sql.length(); i++) {
            if (!quoted[i] && isKeywordAt(sql, i, "SELECT")) {
                int end = endOfSelectWithoutFrom(sql, quoted, i + "SELECT".length());
                if (end >= 0) {
                    inserts.add(end);
                }
            }
        }
        StringBuilder sb = new StringBuilder(sql);
        for (int k = inserts.size() - 1; k >= 0; k--) {
            sb.insert(inserts.get(k), " FROM DUAL");
        }
        return sb.toString();
    }

    /**
     * Finds the end of a SELECT up to the closing parenthesis of a subquery, a semicolon or a keyword that follows the
     * FROM clause, all on the level of the SELECT.
     *
     * @param sql    SQL string
     * @param quoted quoted positions
     * @param from   position after the keyword SELECT
     * @return position after the last expression of the SELECT, -1 if the SELECT has a FROM clause
     */
    private static int endOfSelectWithoutFrom(String sql, boolean[] quoted, int from) {
        int depth = 0;
        int i = from;
        for (; i < sql.length(); i++) {
            if (quoted[i]) {
                continue;
            }
            char c = sql.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth == 0) {
                    break;
                }
                depth--;
            } else if (depth == 0) {
                if (isKeywordAt(sql, i, "FROM")) {
                    return -1;
                } else if (c == ';' || isSelectEnd(sql, i)) {
                    break;
                }
            }
        }
        while (i > from && Character.isWhitespace(sql.charAt(i - 1))) {
            i--;
        }
        return i;
    }

    /**
     * Returns whether a keyword that follows the FROM clause starts at the given position.
     */
    private static boolean isSelectEnd(String sql, int pos) {
        return SELECT_END_KEYWORDS.stream().anyMatch(kw -> isKeywordAt(sql, pos, kw));
    }

    /**
     * Returns whether the given keyword starts at the given position as a word of its own, ignoring case.
     */
    private static boolean isKeywordAt(String sql, int pos, String keyword) {
        int end = pos + keyword.length();
        return sql.regionMatches(true, pos, keyword, 0, keyword.length())
            && (pos == 0 || !isIdentifierChar(sql.charAt(pos - 1)))
            && (end >= sql.length() || !isIdentifierChar(sql.charAt(end)));
    }

    /**
     * Returns whether the given character can be part of an unquoted identifier.
     */
    private static boolean isIdentifierChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '@' || c == '$';
    }

    /**
     * Marks names in square brackets outside of quotes as quoted.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, which are completed
     */
    private static void markBrackets(String sql, boolean[] quoted) {
        boolean inBrackets = false;
        for (int i = 0; i < sql.length(); i++) {
            if (quoted[i]) {
                continue;
            }
            char c = sql.charAt(i);
            if (c == '[') {
                inBrackets = true;
            }
            quoted[i] = inBrackets;
            if (c == ']') {
                inBrackets = false;
            }
        }
    }

    /**
     * Marks the positions of text literals in single quotes and of identifiers in double quotes, including the quotes.
     *
     * @param sql SQL string
     * @return {@code true} for each quoted position
     */
    static boolean[] quotedPositions(String sql) {
        boolean[] quoted = new boolean[sql.length()];
        char quote = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (quote == 0 && (c == '\'' || c == '"')) {
                quote = c;
                quoted[i] = true;
            } else if (quote != 0) {
                quoted[i] = true;
                if (c == quote) {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                        quoted[++i] = true;
                    } else {
                        quote = 0;
                    }
                }
            }
        }
        return quoted;
    }

    /**
     * Finds the start of the operand left of an &amp;.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param amp    position of the operator
     * @return start of the operand
     */
    private static int concatOperandStart(String sql, boolean[] quoted, int amp) {
        int depth = 0;
        int i = amp - 1;
        while (i >= 0) {
            char c = sql.charAt(i);
            if (quoted[i]) {
                i--;
            } else if (c == ')') {
                depth++;
                i--;
            } else if (c == '(') {
                if (depth == 0) {
                    return i + 1;
                }
                depth--;
                i--;
            } else if (Character.isLetterOrDigit(c) || c == '_' || c == '$') {
                int wordEnd = i + 1;
                while (i >= 0 && !quoted[i] && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_' || sql.charAt(i) == '$')) {
                    i--;
                }
                if (depth == 0 && isConcatBoundary(sql.substring(i + 1, wordEnd))) {
                    return wordEnd;
                }
            } else if (depth == 0 && ",=<>;".indexOf(c) >= 0) {
                return i + 1;
            } else {
                i--;
            }
        }
        return 0;
    }

    /**
     * Finds the end of the operand right of an &amp;.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param from   position after the operator
     * @return end of the operand, exclusive
     */
    private static int concatOperandEnd(String sql, boolean[] quoted, int from) {
        int depth = 0;
        int i = from;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (quoted[i]) {
                i++;
            } else if (c == '(') {
                depth++;
                i++;
            } else if (c == ')') {
                if (depth == 0) {
                    return i;
                }
                depth--;
                i++;
            } else if (Character.isLetterOrDigit(c) || c == '_' || c == '$') {
                int wordStart = i;
                while (i < sql.length() && !quoted[i] && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_' || sql.charAt(i) == '$')) {
                    i++;
                }
                if (depth == 0 && isConcatBoundary(sql.substring(wordStart, i))) {
                    return wordStart;
                }
            } else if (depth == 0 && ",=<>;&".indexOf(c) >= 0) {
                return i;
            } else {
                i++;
            }
        }
        return sql.length();
    }

    /**
     * Tells whether a word ends an operand of &amp;, as it is a keyword that binds weaker or starts a new clause.
     *
     * @param word word
     * @return {@code true} for such a keyword
     */
    private static boolean isConcatBoundary(String word) {
        return CONCAT_BOUNDARIES.contains(word.toUpperCase(Locale.ROOT));
    }

    /**
     * Translates the Access operators Mod and \\ (integer division) into calls of functions that round the operands
     * to whole numbers first, like Access. As in Access, * and / bind stronger than \\, which binds stronger than Mod,
     * so a * b Mod c \\ d becomes AccessMod(a * b, AccessIntDiv(c, d)). Operands follow the same rules as for the
     * power operator.
     *
     * @param sql SQL string
     * @return translated SQL string
     */
    static String translateAccessIntegerOperators(String sql) {
        if (sql == null || (!sql.contains("\\") && !sql.toUpperCase(Locale.ROOT).contains("MOD"))) {
            return sql;
        }
        return replaceOutsideTextLiterals(sql, part -> replaceRepeatedly(
            replaceRepeatedly(part, Patterns.INTEGER_DIVISION, "AccessIntDiv($1, $2)"), Patterns.MOD_OPERATION, "AccessMod($1, $2)"));
    }

    /**
     * Translates the addition of a time to a date. Access stores both as numbers and adds them, so
     * {@code DateValue('2026-12-14') + TimeSerial(10, 30, 0)} is 2026-12-14 10:30. HSQLDB cannot add two timestamps,
     * so a time right of + is turned into an interval since 1899-12-30, the day of Access times:
     * {@code d + TimeSerial(10, 30, 0)} becomes {@code d + (TimeSerial(10, 30, 0) - TIMESTAMP'1899-12-30 00:00:00')}.
     * This covers the functions TimeSerial, TimeValue and Time and time literals like {@code #10:30#}, but not columns,
     * as the converter does not know their types.
     *
     * @param sql SQL string with converted date literals, text literals in single quotes and identifiers in double
     *            quotes
     * @return translated SQL string
     */
    static String translateAccessTimeAddition(String sql) {
        if (sql == null || sql.indexOf('+') < 0) {
            return sql;
        }
        String s = sql;
        int from = 0;
        while (from < s.length()) {
            boolean[] quoted = quotedPositions(s);
            int plus = s.indexOf('+', from);
            while (plus >= 0 && quoted[plus]) {
                plus = s.indexOf('+', plus + 1);
            }
            if (plus < 0) {
                break;
            }
            from = plus + 1;
            int start = plus + 1;
            while (start < s.length() && Character.isWhitespace(s.charAt(start))) {
                start++;
            }
            int end = timeOperandEnd(s, quoted, start);
            if (end > start && hasLeftOperand(s, quoted, plus)) {
                s = s.substring(0, start) + "(" + s.substring(start, end) + " - TIMESTAMP'" + BIG_BANG + " 00:00:00')"
                    + s.substring(end);
            }
        }
        return s;
    }

    /**
     * Finds the end of a time operand, which is a call of a time function, a time literal or a time literal in
     * parentheses as for PM times.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param start  start of the operand
     * @return end of the operand, exclusive, or {@code start} if there is no time operand at this position
     */
    private static int timeOperandEnd(String sql, boolean[] quoted, int start) {
        if (start >= sql.length()) {
            return start;
        }
        if (sql.regionMatches(true, start, TIME_LITERAL_START, 0, TIME_LITERAL_START.length())) {
            int close = sql.indexOf('\'', start + TIME_LITERAL_START.length());
            return close < 0 ? start : close + 1;
        }
        if (sql.charAt(start) == '(') {
            int inner = start + 1;
            while (inner < sql.length() && Character.isWhitespace(sql.charAt(inner))) {
                inner++;
            }
            return sql.regionMatches(true, inner, TIME_LITERAL_START, 0, TIME_LITERAL_START.length())
                ? closingParenthesis(sql, quoted, start) + 1 : start;
        }
        for (String fn : TIME_FUNCTIONS) {
            int open = start + fn.length();
            if (isKeywordAt(sql, start, fn) && !quoted[start]) {
                while (open < sql.length() && Character.isWhitespace(sql.charAt(open))) {
                    open++;
                }
                if (open < sql.length() && sql.charAt(open) == '(') {
                    return closingParenthesis(sql, quoted, open) + 1;
                }
            }
        }
        return start;
    }

    /**
     * Finds the parenthesis that closes the one at the given position.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param open   position of the opening parenthesis
     * @return position of the closing parenthesis, {@code open - 1} if it is missing
     */
    private static int closingParenthesis(String sql, boolean[] quoted, int open) {
        int depth = 0;
        for (int i = open; i < sql.length(); i++) {
            if (quoted[i]) {
                continue;
            }
            char c = sql.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return i;
            }
        }
        return open - 1;
    }

    /**
     * Tells whether the + at the given position has an operand on its left, so it adds and is not a sign.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param plus   position of the operator
     * @return {@code true} if a value ends left of the operator
     */
    private static boolean hasLeftOperand(String sql, boolean[] quoted, int plus) {
        int i = plus - 1;
        while (i >= 0 && Character.isWhitespace(sql.charAt(i))) {
            i--;
        }
        if (i < 0) {
            return false;
        }
        char c = sql.charAt(i);
        if (quoted[i] || c == ')') {
            return true;
        }
        if (!isIdentifierChar(c)) {
            return false;
        }
        int wordEnd = i + 1;
        while (i >= 0 && !quoted[i] && isIdentifierChar(sql.charAt(i))) {
            i--;
        }
        return !isConcatBoundary(sql.substring(i + 1, wordEnd));
    }

    /**
     * Replaces all matches of a binary operation until none is left, so that in chains like a Mod b Mod c the call
     * for the first operation becomes the left operand of the next one.
     *
     * @param sql         SQL string
     * @param operation   pattern of the operation with both operands as groups
     * @param replacement replacement referring to the operands as $1 and $2
     * @return SQL string without matches
     */
    private static String replaceRepeatedly(String sql, Pattern operation, String replacement) {
        String previous;
        do {
            previous = sql;
            sql = operation.matcher(sql).replaceAll(replacement);
        } while (!sql.equals(previous));
        return sql;
    }

    /**
     * Turns a logical condition of IIf into a CASE expression. HSQLDB parses a function argument as a value expression
     * and accepts a comparison only after a simple operand, so {@code IIf(a + 1 > 2, 'x', 'y')} or a condition with
     * {@code AND} fails with "unexpected token", even in parentheses, while Access accepts any condition. The
     * condition becomes {@code CASE WHEN a + 1 > 2 THEN TRUE ELSE FALSE END}, which is {@code FALSE} for
     * {@code NULL} like IIf. A condition without comparison or logical operator, like a number, is left as it is.
     *
     * @param sql SQL string with text literals in single quotes and identifiers in double quotes
     * @return SQL string with logical IIf conditions as CASE expressions
     */
    static String wrapIifConditions(String sql) {
        if (sql == null || !sql.toUpperCase(Locale.ROOT).contains("IIF")) {
            return sql;
        }
        String s = sql;
        boolean[] quoted = quotedPositions(s);
        // from right to left, so that nested calls are wrapped before the calls around them
        for (int pos = s.length() - 3; pos >= 0; pos--) {
            if (quoted[pos] || !isKeywordAt(s, pos, "IIf")) {
                continue;
            }
            int open = pos + 3;
            while (open < s.length() && Character.isWhitespace(s.charAt(open))) {
                open++;
            }
            if (open >= s.length() || s.charAt(open) != '(') {
                continue;
            }
            int comma = firstArgumentEnd(s, quoted, open);
            if (comma < 0) {
                continue;
            }
            int start = open + 1;
            int end = comma;
            while (start < end && Character.isWhitespace(s.charAt(start))) {
                start++;
            }
            while (end > start && Character.isWhitespace(s.charAt(end - 1))) {
                end--;
            }
            if (isLogicalCondition(s, quoted, start, end)) {
                s = s.substring(0, start) + "CASE WHEN " + s.substring(start, end) + " THEN TRUE ELSE FALSE END"
                    + s.substring(end);
                quoted = quotedPositions(s);
            }
        }
        return s;
    }

    /**
     * Tells whether the given part of an SQL string contains a comparison or a logical operator outside parentheses
     * and quotes.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param start  start of the part
     * @param end    end of the part, exclusive
     * @return {@code true} if the part is a logical condition
     */
    private static boolean isLogicalCondition(String sql, boolean[] quoted, int start, int end) {
        int depth = 0;
        for (int i = start; i < end; i++) {
            if (quoted[i]) {
                continue;
            }
            char c = sql.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && (c == '=' || c == '<' || c == '>' || isLogicalOperatorAt(sql, i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tells whether one of the {@link #LOGICAL_OPERATORS} starts at the given position.
     */
    private static boolean isLogicalOperatorAt(String sql, int pos) {
        return LOGICAL_OPERATORS.stream().anyMatch(op -> isKeywordAt(sql, pos, op));
    }

    /**
     * Finds the comma that ends the first argument of the function call whose opening parenthesis is given.
     *
     * @param sql    SQL string
     * @param quoted quoted positions, see {@link #quotedPositions(String)}
     * @param open   position of the opening parenthesis of the call
     * @return position of the comma, {@code -1} if the call has only one argument or is not closed
     */
    private static int firstArgumentEnd(String sql, boolean[] quoted, int open) {
        int depth = 0;
        for (int i = open + 1; i < sql.length(); i++) {
            if (quoted[i]) {
                continue;
            }
            char c = sql.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth-- == 0) {
                    return -1;
                }
            } else if (c == ',' && depth == 0) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Applies a conversion to the parts of an SQL string outside text literals in single quotes.
     *
     * @param sql        SQL string
     * @param conversion conversion of a part without text literals
     * @return converted SQL string
     */
    static String replaceOutsideTextLiterals(String sql, UnaryOperator<String> conversion) {
        Matcher m = Patterns.TEXT_LITERAL.matcher(sql);
        StringBuilder sb = new StringBuilder(sql.length());
        int pos = 0;
        while (m.find()) {
            sb.append(conversion.apply(sql.substring(pos, m.start()))).append(m.group());
            pos = m.end();
        }
        return sb.append(conversion.apply(sql.substring(pos))).toString();
    }

    private static String convertIdentifiers(String sql) {
        int init = sql.indexOf('[');
        if (init != -1) {
            int end = sql.indexOf(']');
            if (end < init) {
                return convertResidualSql(sql);
            }
            String content = sql.substring(init + 1, end);
            boolean isKeyword = isListedAsKeyword(content);

            content = basicEscapingIdentifier(content).toUpperCase(Locale.ROOT);
            String subs = " ";
            if (content != null && !isKeyword && (content.contains(" ") || Patterns.NO_ALPHANUMERIC.matcher(content).find())) {
                subs = "\"";
            }
            sql = convertResidualSql(sql.substring(0, init)) + subs + content + subs
                    + convertIdentifiers(sql.substring(end + 1));
        } else {
            sql = convertResidualSql(sql);
        }
        return sql;
    }

    private static String convertResidualSql(String sql) {
        sql = convertSQLTokens(sql);
        if (dualUsedAsTableName) {
            sql = Patterns.DUAL.matcher(sql).replaceAll(DUAL_TABLE_NAME);
        }
        if ("!".equals(sql)) {
            return ".";
        }
        return replaceExclamationPoints(
                replaceDigitStartingIdentifiers(Patterns.UNDERSCORE_IDENTIFIERS.matcher(sql).replaceAll("$1Z$2$3")));
    }

    private static String convertSQLTokens(String sql) {
        return convertDeleteAll(replaceWorkAroundFunctions(
                convertOwnerAccess(replaceDistinctRow(convertYesNo(convertDivision(sql))))));
    }

    /**
     * Makes the division operator always divide as floating point numbers, like in Access. HSQLDB divides integers as
     * integers and keeps the scale of the dividend for decimals, so 10 / 4 would be 2 and 0.09 / 12 would be 0.
     */
    private static String convertDivision(String sql) {
        return sql.indexOf('/') < 0 ? sql : Patterns.DIVISION.matcher(sql).replaceAll(Matcher.quoteReplacement(DOUBLE_DIVISION));
    }

    private static String replaceDigitStartingIdentifiers(String sql) {

        Matcher m = Patterns.DIGIT_STARTING_IDENTIFIERS.matcher(sql);
        if (m.find()) {
            String grp0 = m.group(0);
            if (Character.isLetter(grp0.charAt(0))) {
                return sql;
            }
            String prefix = isExponentLiteral(m.group(2), m.group(3)) ? "" : "Z_";
            String build = m.group(1) + prefix + m.group(2);
            sql = sql.substring(0, m.start()) + build
                    + replaceDigitStartingIdentifiers(m.group(3) + sql.substring(m.end()));
        }

        return sql;
    }

    /**
     * Returns whether a word starting with a digit is a number with exponent like 1E20, rather than an identifier. The
     * word ends before the sign of a negative or explicitly positive exponent like in 1E-5.
     *
     * @param word word starting with a digit
     * @param next character after the word
     * @return true for a number with exponent
     */
    private static boolean isExponentLiteral(String word, String next) {
        return word.matches("\\d+[Ee]\\d+") || (word.matches("\\d+[Ee]") && ("-".equals(next) || "+".equals(next)));
    }

    /**
     * Removes the X that old versions put in front of names that are reserved words, so {@code xmemo} refers to the
     * column {@code memo}. Names in double quotes are left alone, as {@code [xmemo-1]} is a name of its own.
     */
    private static String convertXescaped(String sqlc) {
        if (ESCAPED_IDENTIFIERS.isEmpty() || sqlc.toUpperCase(Locale.ROOT).indexOf('X') < 0) {
            return sqlc;
        }
        StringBuilder sb = new StringBuilder(sqlc.length());
        boolean[] quoted = quotedPositions(sqlc);
        int pos = 0;
        while (pos < sqlc.length()) {
            int end = pos;
            while (end < sqlc.length() && quoted[end] == quoted[pos]) {
                end++;
            }
            String part = sqlc.substring(pos, end);
            sb.append(quoted[pos] ? part : removeEscapingX(part));
            pos = end;
        }
        return sb.toString();
    }

    /**
     * Removes the X in front of reserved words in an SQL part without quotes.
     */
    private static String removeEscapingX(String sqlc) {
        String upper = sqlc.toUpperCase(Locale.ROOT);
        for (String xidt : ESCAPED_IDENTIFIERS) {
            if (mayContain(upper, 'X' + xidt)) {
                sqlc = sqlc.replaceAll("(\\W)((?i)X)((?i)_)(\\W)".replace("_", xidt), "$1$3$4");
                upper = sqlc.toUpperCase(Locale.ROOT);
            }
        }
        return sqlc;
    }

    private static String convertPartIdentifiers(String sql) {
        String sqlc = convertIdentifiers(sql);
        sqlc = convertXescaped(sqlc);
        sqlc = PAT_KEYWORD_ALIAS.matcher(sqlc).replaceAll("$1\"$2\"$3");
        return sqlc;
    }

    private static String escape(String sql) {
        int li = Math.max(sql.lastIndexOf('"'), sql.lastIndexOf('\''));
        boolean enddq = sql.endsWith("\"") || sql.endsWith("'");
        String suff = enddq ? "" : sql.substring(li + 1);
        suff = convertPartIdentifiers(suff);
        String tsql = enddq ? sql : sql.substring(0, li + 1);
        int[] fd = getDoubleQuoteGroup(tsql);
        int[] fs = getQuoteGroup(tsql);
        if (fd.length > 0 || fs.length > 0) {
            boolean inid = fs.length == 0 || (fd.length > 0 && fd[0] < fs[0]);
            String group;
            String str;
            int[] mcr = inid ? fd : fs;
            group = tsql.substring(mcr[0] + 1, mcr[1] - 1);
            if (inid) {
                group = group.replace("'", "''").replace("\"\"", "\"");
            }
            str = tsql.substring(0, mcr[0]);
            str = convertPartIdentifiers(str);
            tsql = str + "'" + group + "'" + escape(tsql.substring(mcr[1]));
        } else {
            tsql = convertPartIdentifiers(tsql);
        }
        return tsql + suff;
    }

    public static void cleanEscaped() {
        ESCAPED_IDENTIFIERS.removeAll(ALREADY_ESCAPED_IDENTIFIERS);
    }

    public static String procedureEscapingIdentifier(String name) {
        if (PROCEDURE_KEYWORDS.contains(name.toUpperCase(Locale.ROOT))) {
            name = '"' + name.toUpperCase(Locale.ROOT) + '"';

        }
        return name;
    }

    public static String preEscapingIdentifier(String name) {
        if (name.isEmpty()) {
            return name;
        }
        if (name.startsWith("~")) {
            return null;
        }
        String nl = name.toUpperCase(Locale.US);
        if (TableBuilder.isReservedWord(nl)) {
            ESCAPED_IDENTIFIERS.add(nl);
        }
        if (name.contains("'") || name.contains("\"")) {
            APOSTROPHISED_NAMES.add(name);
        }

        if (nl.startsWith("X") && TableBuilder.isReservedWord(nl.substring(1))) {
            ALREADY_ESCAPED_IDENTIFIERS.add(nl.substring(1));
        }

        String escaped = name.replace("'", "").replace("\"", "").replace('\\', '_');

        if (!escaped.isEmpty() && Character.isDigit(escaped.trim().charAt(0))) {
            escaped = "Z_" + escaped.trim();
        }
        if (!escaped.isEmpty() && escaped.charAt(0) == '_') {
            escaped = "Z" + escaped;
        }
        if (dualUsedAsTableName && "DUAL".equalsIgnoreCase(escaped)) {
            escaped = DUAL_TABLE_NAME;
        }

        return escaped.toUpperCase(Locale.US);
    }

    private static String escapeKeywordIdentifier(String escaped, boolean quote) {
        if (isListedAsKeyword(escaped)) {
            return quote ? '"' + escaped + '"' : '[' + escaped + ']';
        }
        return escaped;
    }

    public static String basicEscapingIdentifier(String name) {
        return escapeKeywordIdentifier(preEscapingIdentifier(name), true);

    }

    public static String escapeIdentifier(String name, Connection conn) {
        return checkLang(escapeIdentifier(name), conn, true);
    }

    public static String completeEscaping(String escaped, boolean quote) {
        return hsqlEscape(escapeKeywordIdentifier(escaped, quote), quote);
    }

    public static String completeEscaping(String escaped) {
        return completeEscaping(escaped, true);
    }

    private static String hsqlEscape(String escaped, boolean quote) {
        if (escaped != null && (escaped.contains(" ") || escaped.contains("$"))) {
            escaped = quote ? '"' + escaped + '"' : '[' + escaped + ']';
        }
        return escaped;
    }

    public static String checkLang(String name, Connection conn) {
        return checkLang(name, conn, true);
    }

    @SuppressWarnings("java:S2077") // probes whether an escaped identifier is accepted as column alias
    public static String checkLang(String name, Connection conn, boolean quote) {
        String n = name;
        if (!quote) {
            n = name.replace('[', '"').replace(']', '"');
        }
        try (Statement st = conn.createStatement()) {
            st.execute(String.format("SELECT 1 AS %s FROM dual", n));
            return name;
        } catch (SQLException ex) {
            return quote ? '"' + name + '"' : '[' + name + ']';
        }
    }

    public static String escapeIdentifier(String name) {
        String escaped = basicEscapingIdentifier(name);

        if (escaped == null) {
            return null;
        }
        return hsqlEscape(escaped, true);
    }

    public static boolean couldNeedDefault(String typeDeclaration) {
        Matcher m = Patterns.DEFAULT_CATCH_0.matcher(typeDeclaration);
        return !m.find() && Patterns.NOT_NULL.matcher(typeDeclaration).find();

    }

    public static String convertAddColumn(String tableName, String columnName, String typeDeclaration) {
        String typeDecl = convertTypeDeclaration(typeDeclaration);
        typeDecl = Patterns.NOT_NULL.matcher(typeDecl).replaceAll("");
        Matcher m = Patterns.DEFAULT_CATCH_0.matcher(typeDecl);
        if (m.find()) {
            typeDecl = typeDecl.substring(0, m.start());
        }

        return "ALTER TABLE " + tableName + " ADD COLUMN " + columnName + typeDecl;
    }

    private static String convertTypeDeclaration(String typeDecl) {
        typeDecl = " " + typeDecl + " "; // padding for a generic RE use
        for (Map.Entry<String, String> entry : TypesMap.getAccess2HsqlTypesMap().entrySet()) {
            typeDecl = typeDecl.replaceAll("(\\s+)((?i)" + entry.getKey() + ")([\\s\\(]+)",
                    "$1" + entry.getValue() + "$3");
        }
        return Patterns.DEFAULT_VARCHAR_0.matcher(typeDecl).replaceAll("$1VARCHAR(255)$2");
    }

    private static String convertCreateTable(String inputSql, Map<String, String> types2Convert) throws SQLException {
        if (inputSql == null || inputSql.isBlank()) {
            return inputSql;
        }

        // padding for detecting the right exception
        String sql = inputSql + " ";
        if (!sql.contains("(")) {
            return sql;
        }
        String pre = sql.substring(0, sql.indexOf('('));
        sql = sql.substring(sql.indexOf('('));

        // keep Access type names inside quoted column names and literals, e.g. [my memo] or 'long text'
        List<String> quoted = new ArrayList<>();
        sql = maskQuoted(sql, quoted);

        String exprTypesTranslate = "(?i)_(\\W)";
        for (Map.Entry<String, String> entry : types2Convert.entrySet()) {
            sql = sql.replaceAll("([,\\(]\\s*)" + exprTypesTranslate.replace("_", entry.getKey()), "$1___" + entry.getKey() + "___$2")
                     .replaceAll("(\\W)" + exprTypesTranslate.replace("_", entry.getKey()), "$1" + entry.getValue() + "$2")
                     .replaceAll("(\\W)" + exprTypesTranslate.replace("_", "___" + entry.getKey() + "___"), "$1" + entry.getKey() + "$2");
        }
        sql = Patterns.DEFAULT_VARCHAR.matcher(sql).replaceAll("$1VARCHAR(255)$2");
        sql = unmaskQuoted(sql, quoted);

        sql = clearDefaultsCreateStatement(pre + sql);
        return sql;
    }

    /**
     * Replaces each quoted identifier and string literal in {@code sql} by its quote character around a running
     * number, so that later replacements cannot touch the quoted text.
     *
     * @param sql    the SQL fragment to mask
     * @param quoted receives the quoted segments in order of appearance
     * @return the masked SQL fragment
     */
    private static String maskQuoted(String sql, List<String> quoted) {
        Matcher m = Patterns.QUOTED_SEGMENT.matcher(sql);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            char quote = m.group().charAt(0);
            m.appendReplacement(sb, Matcher.quoteReplacement(quote + String.valueOf(quoted.size()) + quote));
            quoted.add(m.group());
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /**
     * Restores the segments that {@link #maskQuoted(String, List)} replaced.
     *
     * @param sql    the masked SQL fragment
     * @param quoted the quoted segments in order of appearance
     * @return the SQL fragment with the original quoted segments
     */
    private static String unmaskQuoted(String sql, List<String> quoted) {
        return Patterns.MASKED_SEGMENT.matcher(sql).replaceAll(mr -> Matcher.quoteReplacement(quoted.get(Integer.parseInt(mr.group(2)))));
    }

    public static String getDDLDefault(String ddlf) {
        for (Pattern pat : Patterns.DEFAULT_CATCH) {
            Matcher m = pat.matcher(ddlf + " ");
            if (m.find()) {
                return m.group(2);
            }

        }
        return null;
    }

    private static String clearDefaultsCreateStatement(String sql) throws SQLException {
        if (!sql.toUpperCase(Locale.ROOT).contains("DEFAULT")) {
            return sql;
        }
        int startDecl = sql.indexOf('(');
        int endDecl = sql.lastIndexOf(')');
        if (startDecl >= endDecl) {
            throw new InvalidCreateStatementException(sql);
        }
        for (Pattern pat : Patterns.DEFAULT_CATCH) {
            sql = pat.matcher(sql).replaceAll("$3");
        }

        return sql;
    }

    public static String convertCreateTable(String sql) throws SQLException {
        return convertCreateTable(sql, TypesMap.getAccess2HsqlTypesMap());
    }

    public static boolean checkDDL(String sql) {
        return sql != null && Patterns.CHECK_DDL.matcher(sql.replaceAll("\\s+", " ")).matches();
    }

    private static String convertLike(String sql) {
        Matcher matcher = Patterns.FIND_LIKE.matcher(sql);
        if (matcher.find()) {
            return sql.substring(0, matcher.start(1))
                    + convertLike(matcher.group(1), matcher.group(2), matcher.group(3), matcher.group(4))
                    + convertLike(sql.substring(matcher.end(0)));
        } else {
            return sql;
        }
    }

    static String convertToRegexMatches(String likeContent) {
        if (likeContent == null || likeContent.isEmpty()) {
            return likeContent;
        }

        Matcher m = Patterns.ACCESS_LIKE_ESCAPE.matcher(likeContent);
        if (m.find()) {
            String p1 = likeContent.substring(0, m.start(0));
            char p2 = m.group(0).charAt(1);
            String p3 = likeContent.substring(m.end(0));
            return convertToRegexMatches(p1)
                + ("*?[".indexOf(p2) >= 0 ? "\\" + p2 : String.valueOf(p2))
                + convertToRegexMatches(p3);
        }

        return likeContent

        // 1. Handle Access-specific escapes with tilde (~)
            .replace("~*", "*").replace("~#", "#").replace("~_", "_")
            .replace("~[", "\\[")

        // 2. Handle standard wildcards, but only if not escaped
            .replace("#", "\\d")
            .replace("*", ".*")
            .replace('?', '.')
            .replace('_', '.')

        // 3. Handle character classes and negation
            .replaceAll("\\[\\!([^\\]]+)\\]", "[^$1]"); // handles [!abc], [!1-9] etc.
    }

    private static String convertToLikeCondition(String likeContent) {
        Matcher mtc = Patterns.ACCESS_LIKE_ESCAPE.matcher(likeContent);
        if (mtc.find()) {
            return convertToLikeCondition(likeContent.substring(0, mtc.start(0)))
                + mtc.group(0).charAt(1)
                + convertToLikeCondition(likeContent.substring(mtc.end(0)));
        }
        return likeContent.replace('*', '%').replace('?', '_');
    }

    private static String convertLike(String conditionField, String closePar, String not, String likeContent) {
        int i = likeContent.replace("[#]", "").indexOf('#');
        not = not.isEmpty() ? "" : " NOT ";
        if (i >= 0 || Patterns.ACCESS_LIKE_CHARINTERVAL.matcher(likeContent).find()) {
            return not + "REGEXP_MATCHES(" + conditionField + ",'" + convertToRegexMatches(likeContent) + "')" + closePar
                    + " ";
        }
        return " " + conditionField + closePar + not + " like '" + convertToLikeCondition(likeContent) + "'";
    }

    public static boolean isXescaped(String identifier) {
        return ESCAPED_IDENTIFIERS.contains(identifier);
    }

    public static String convertFormula(String sql) {
        // white space to allow replaceWorkAroundFunction pattern to work fine
        sql = convertFormula0(convertSQL(" " + sql).getSql());
        return sql;
    }

    private static String convertDigit(String sql) {
        Matcher mtc = Patterns.ESPRESSION_DIGIT.matcher(sql);
        char[] cq = sql.toCharArray();
        if (mtc.find()) {
            int idx = mtc.start();
            int idxe = mtc.end();
            boolean replace = true;
            for (int j = idx; j >= 0; j--) {
                if (!Character.isDigit(cq[j])) {
                    replace = !Character.isLetter(cq[j]);
                    break;
                }
            }
            if (replace) {
                return sql.substring(0, idx) + mtc.group(1) + "E0" + convertDigit(sql.substring(idxe));
            } else {
                return sql.substring(0, idxe) + convertDigit(sql.substring(idxe));
            }
        } else {
            return sql;
        }

    }

    private static String convertFormula0(String sql) {
        int li = Math.max(sql.lastIndexOf('\"'), sql.lastIndexOf('\''));
        boolean enddq = sql.endsWith("\"") || sql.endsWith("'");
        String suff = enddq ? "" : sql.substring(li + 1);
        suff = convertDigit(suff);
        String tsql = enddq ? sql : sql.substring(0, li + 1);
        int[] fd = getDoubleQuoteGroup(tsql);
        int[] fs = getQuoteGroup(tsql);
        if (fd.length > 0 || fs.length > 0) {
            boolean inid = fs.length == 0 || (fd.length > 0 && fd[0] < fs[0]);
            String group;
            String str;
            int[] mcr = inid ? fd : fs;
            group = tsql.substring(mcr[0], mcr[1]);
            str = tsql.substring(0, mcr[0]);
            str = convertDigit(str);
            tsql = str + group + convertFormula0(tsql.substring(mcr[1]));
        } else {
            tsql = convertDigit(tsql);
        }
        return tsql + suff;
    }

    public static String convertPowOperator(String sql) {
        int i = sql.indexOf('^');
        if (i < 0) {
            return sql;
        }
        while ((i = sql.indexOf('^')) >= 0) {
            int foi = firstOperandIndex(sql, i);
            int loi = i + secondOperandIndex(sql, i) + 1;
            sql = sql.substring(0, foi) + " (power(" + sql.substring(foi, i) + "," + sql.substring(i + 1, loi + 1)
                    + "))" + sql.substring(loi + 1);
        }

        return sql;
    }

    private static int secondOperandIndex(String sql, int i) {
        sql = sql.substring(i + 1);
        char[] ca = sql.toCharArray();
        boolean foundType = false;
        boolean field = false;
        boolean group = false;
        boolean digit = false;
        int countPar = 0;
        int j;

        for (j = 0; j < ca.length; j++) {
            char c = ca[j];
            if (c == ' ') {
                continue;
            }

            if (foundType) {
                if (field && c == ']') {
                    return j;
                } else if (digit && !Character.isDigit(c) && c != '.') {
                    return j - 1;
                } else if (group) {
                    if (c == '(') {
                        countPar++;
                    }
                    if (c == ')') {
                        countPar--;
                        if (countPar == 0) {
                            return j;
                        }
                    }
                }
            } else {
                if (c == '[') {
                    foundType = true;
                    field = true;
                } else if (c == '(') {
                    foundType = true;
                    group = true;
                    countPar++;
                } else if (Character.isDigit(c)
                    || ((c == '+' || c == '-') && j + 1 < ca.length && ca[j + 1] != '(' && ca[j + 1] != '[')) {
                    foundType = true;
                    digit = true;
                }

            }

        }
        return j - 1;
    }

    private static int firstOperandIndex(String sql, int i) {
        sql = sql.substring(0, i);

        char[] ca = sql.toCharArray();
        boolean foundType = false;
        boolean field = false;
        boolean group = false;
        boolean digit = false;
        int countPar = 0;
        int j;
        for (j = ca.length - 1; j >= 0; j--) {
            char c = ca[j];

            if (c == ' ') {
                continue;
            }
            if (foundType) {
                if (field && c == '[') {
                    return j;
                } else if (digit && !Character.isDigit(c) && c != '.') {
                    if ((c == '+' || c == '-') && j > 0 && (ca[j - 1] == '+' || ca[j - 1] == '-')) {
                        return j;
                    }

                    return j + 1;
                } else if (group) {
                    if (c == ')') {
                        countPar++;
                    }

                    if (c == '(') {
                        countPar--;
                        if (countPar == 0) {
                            return j;
                        }
                    }
                }
            } else {
                if (c == ']') {
                    foundType = true;
                    field = true;
                } else if (c == ')') {
                    foundType = true;
                    group = true;
                    countPar++;
                } else if (Character.isDigit(c)) {
                    foundType = true;
                    digit = true;
                }

            }

        }
        return j + 1;
    }

    public static int asUnsigned(byte a) {
        return a & 0xFF;
    }

    public static Set<String> getFormulaDependencies(String formula) {
        Matcher mtc = Patterns.FORMULA_DEPS.matcher(formula);
        Set<String> fd = new HashSet<>();
        while (mtc.find()) {
            fd.add(escapeIdentifier(mtc.group(1)));
        }
        return fd;
    }

    static boolean isDualUsedAsTableName() {
        return dualUsedAsTableName;
    }

    static void setDualUsedAsTableName(boolean dualUsedAsTableName) {
        SQLConverter.dualUsedAsTableName = dualUsedAsTableName;
    }

    public static String removeParameters(String qtxt) {
        return qtxt.replaceAll(PARAMETERS, "");
    }

    public static String getPreparedStatement(String qtxt, List<String> l) {
        String s = qtxt;
        for (String p : l) {
            s = s.replaceAll("(\\W)((?i)" + Pattern.quote(p) + ")(\\W)", "$1?$3");
        }
        return s.replaceAll(Pattern.quote("[?]"), "?");
    }

    public static List<String> getParameters(String s) {
        List<String> ar = new ArrayList<>();

        for (Matcher m = Patterns.FORMULA_DEPS.matcher(s); m.find(); m = Patterns.FORMULA_DEPS.matcher(s)) {
            ar.add(m.group());
            s = s.substring(m.end());
        }
        return ar;
    }
}
