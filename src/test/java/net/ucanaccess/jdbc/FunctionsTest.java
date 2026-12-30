package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.converters.Functions;
import net.ucanaccess.exception.UcanaccessRuntimeException;
import net.ucanaccess.test.AccessVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.Locale;
import java.util.Objects;

@SuppressWarnings("checkstyle:MethodName")
class FunctionsTest extends UcanaccessBaseTest {

    private static Locale locale;

    @BeforeAll
    static void setLocale() {
        locale = Locale.getDefault();
        Locale.setDefault(Locale.US);
    }

    @AfterAll
    static void resetLocale() {
        Locale.setDefault(Objects.requireNonNullElseGet(locale, Locale::getDefault));
    }

    @Override
    protected String getAccessPath() {
        return getTestDbDir() + "functions" + getFileFormat().name() + getFileExtension();
    }

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements(
            "CREATE TABLE t_format (id int NOT NULL PRIMARY KEY, text TEXT, date DATETIME, number NUMERIC)",
            "INSERT INTO t_format (id) VALUES(1)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testASC(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Asc('A') FROM t_funcs", singleRec(65));
        checkQuery("SELECT Asc('1') FROM t_funcs", singleRec(49));
        checkQuery("SELECT Asc('u') FROM t_funcs", singleRec(117));
        checkQuery("SELECT AscW('\u20ac'), ChrW(8364), Oct(8), Oct(-1) FROM t_funcs", singleRec(8364, "\u20ac", "10", "37777777777"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSwitch(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Switch('1'='1', 1, false, 2, true, 1) FROM t_funcs");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDivision(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT id / 1000, 10 / 4, 0.09 / 12, 8 / 4 / 2, 1 + 6 / 3 * 2 FROM t_funcs", singleRec(1.234, 2.5, 0.0075, 1.0, 5.0));
        checkQuery("SELECT Pmt(0.09 / 12, 252, 140233) FROM t_funcs", singleRec(-1240.474495757593));
        checkQuery("SELECT 1E2 + id, CStr(1E-5) FROM t_funcs", singleRec(1334.0, "0.00001"));
        checkQuery("SELECT id Mod 1000, -5 Mod 3, 5.5 Mod 2, 7.6 \\ 2, -7 \\ 2 FROM t_funcs", singleRec(234, -2, 0, 4, -3));
        checkQuery("SELECT 3 * 5 Mod 4, 7 \\ 2 * 2, 1 + -2^2, 2^3^2, -2^2, -(2)^2 FROM t_funcs", singleRec(3, 1, 5.0, 64.0, 4.0, -4.0));
    }

    // & binds weaker than + and - and converts numbers to text, while Null & Null stays Null
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testConcatenation(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT 1 & 2, 1 + 2 & 3, 1 & 2 + 3, 'Total: ' & 3 * 2, '[' & Trim(' a ') & ']', Null & Null FROM t_funcs",
            singleRec("12", "33", "15", "Total: 6", "[a]", null));
    }

    // a NUMERIC function argument used to lose its decimal places
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testNumericArgument(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Val(1.00015), Val(-0.1), Nz(1.123456789) FROM t_funcs", singleRec(1.00015, -0.1, new BigDecimal("1.123456789")));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDollarFunctions(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Mid$('abc', 2, 1), '[' & Trim$(' a ') & ']', LCase$('AB'), UCase$('ab'), Chr$(65), String$(3, 'x'), "
            + "Str$(1), Format$(1.5, '0.00'), Hex$(255), Oct$(8), mid$ ('abc', 2), 'Mid$(x)' FROM t_funcs",
            singleRec("b", "[a]", "ab", "AB", "A", "xxx", " 1", "1.50", "FF", "10", "bc", "Mid$(x)"));
        checkQuery("SELECT Len(Date$()), Len(Time$()) FROM t_funcs", singleRec(10, 8));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testChoose(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Choose(2, 'a', 'b', 'c'), Choose(4, 'a', 'b', 'c'), Choose(1.6, 'a', 'b'), Choose(0, 'a') FROM t_funcs",
            singleRec("b", null, "a", null));
        checkQuery("SELECT Choose(2, 10, 20), Choose(1, 1.5, 2.5) FROM t_funcs", singleRec(20, 1.5));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testATN(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Atn(3) FROM t_funcs", singleRec(1.2490457723982544));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testNz(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Nz(null,'lampredotto'), Nz('turtelaz', 'lampredotto'), Nz(null, 1.5), Nz(2, 2) FROM t_funcs",
            singleRec("lampredotto", "turtelaz", 1.5, 2));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCBoolean(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CBool(id), CBool(1=2), CBool('true'), CBool('false'), CBool(0), CBool(-3) FROM t_funcs",
            singleRec(true, false, true, false, false, true));
        checkQuery("SELECT CBool(-0.1), CBool(0.0) FROM t_funcs", singleRec(true, false));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCVar(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CVAR(8), CVAR(8.44) FROM t_funcs", singleRec("8", "8.44"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCstr(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CStr(date0) FROM t_funcs", singleRec("11/22/2003 10:42:58 PM"));
        checkQuery("SELECT CStr(false), CStr(true) FROM t_funcs", singleRec("0", "-1"));
        checkQuery("SELECT CStr(8) FROM t_funcs", singleRec("8"));
        checkQuery("SELECT CStr(8.78787878) FROM t_funcs", singleRec("8.78787878"));
        checkQuery("SELECT CStr(0.5), CStr(1234567.5), CStr(1234567) FROM t_funcs", singleRec("0.5", "1234567.5", "1234567"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCsign(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CSign(8.53453543) FROM t_funcs", singleRec(8.534535));
        checkQuery("SELECT CSng(1.23456789), CByte(13.5) FROM t_funcs", singleRec(1.234568, 14));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCDate(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd hh:mm:ss");
        checkQuery("SELECT CDate('Apr 6, 2003') FROM t_funcs", recs(rec(sdf.parse("2003-04-06 00:00:00.0"))));
        checkQuery("SELECT CDate('1582-10-15') FROM t_funcs", recs(rec(sdf.parse("1582-10-15 00:00:00.0"))));
        checkQuery("SELECT CDate(45000.5), Nz(null, #2026-10-29#) FROM t_funcs",
            singleRec(Timestamp.valueOf("2023-03-15 12:00:00"), Timestamp.valueOf("2026-10-29 00:00:00")));
        checkQuery("SELECT CDate(#2026-10-29#), CVDate('2026-10-29'), CVDate(45000) FROM t_funcs",
            singleRec(Timestamp.valueOf("2026-10-29 00:00:00"), Timestamp.valueOf("2026-10-29 00:00:00"), Timestamp.valueOf("2023-03-15 00:00:00")));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCLong(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CLong(8.52), CLong(8.49), CLong(5.5) FROM t_funcs", singleRec(9, 8, 6));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCLng(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CLng(8.52), CLng(8.49), CLng(5.5) FROM t_funcs", singleRec(9, 8, 6));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCDec(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CDec(8.45 * 0.005 * 0.01) FROM t_funcs", singleRec(0.0004225));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCcur(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CCur(123.4567812), CCur(123.4547812) FROM t_funcs", singleRec(123.4568, 123.4548));
        checkQuery("SELECT CCur(0.552222211) * 100 FROM t_funcs", singleRec(55.22));
        checkQuery("SELECT CCur(1.23455), CCur(1.23465) FROM t_funcs", singleRec(1.2346, 1.2346));
        // the argument used to be cut to four decimal places and to 9999.9999 before rounding
        checkQuery("SELECT CCur(1.00015), CCur(12345.5), CCur(CDbl(1.00015)) FROM t_funcs", singleRec(1.0002, 12345.5, 1.0002));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCint(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CInt(8.51), CInt(4.5) FROM t_funcs", singleRec(9, 4));
        checkQuery("SELECT CInt(3.5), CInt(-2.5), CLng(2.5) FROM t_funcs", singleRec(4, -2, 2));
        checkQuery("SELECT CInt('3.5'), CDbl('1,234.5') FROM t_funcs", singleRec(4, 1234.5));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testChr(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Chr(65) FROM t_funcs", singleRec("A"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCos(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Cos(1) FROM t_funcs", singleRec(0.5403023058681398));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCurrentUser(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CurrentUser() FROM t_funcs", singleRec("ucanaccess"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDateAdd(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd hh:mm:ss");

        checkQuery("SELECT DateAdd('YYYY', 4, #11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2007-11-22 22:42:58"))));
        checkQuery("SELECT DateAdd('Q', 3 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2004-08-22 22:42:58"))));
        checkQuery("SELECT DateAdd('Y', 451 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2005-02-15 22:42:58"))));
        checkQuery("SELECT DateAdd('D', 451 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2005-02-15 22:42:58"))));
        checkQuery("SELECT DateAdd('Y', 45 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2004-01-06 22:42:58"))));
        checkQuery("SELECT DateAdd('D', 45 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2004-01-06 22:42:58"))));
        checkQuery("SELECT DateAdd('Y', 4 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2003-11-26 22:42:58"))));
        checkQuery("SELECT DateAdd('D', 4 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2003-11-26 22:42:58"))));
        checkQuery("SELECT DateAdd('W', 43 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2004-01-04 22:42:58"))));
        checkQuery("SELECT DateAdd('W', 1 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2003-11-23 22:42:58"))));
        checkQuery("SELECT DateAdd('WW', 43 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2004-09-18 22:42:58"))));
        checkQuery("SELECT DateAdd('H', 400 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2003-12-09 14:42:58"))));
        checkQuery("SELECT DateAdd('M', 400 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2037-03-22 22:42:58"))));
        checkQuery("SELECT DateAdd('S', 400 ,#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2003-11-22 22:49:38"))));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDate(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Date() FROM t_funcs");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDay(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Day(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(22));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testExp(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Exp(3.1), exp(0.4) FROM t_funcs", singleRec(22.197951281441636, 1.4918246976412703d));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testHour(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Hour(#10:42:58 pM#), Hour(#10:42:58 AM#), Hour(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(22, 10, 22));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testIIf(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT IIf(IsNull(descr)=true, 'pippo', 'pl''uto'&'\" \" cccc'), IIf(IsNull(descr)=true, 'pippo', 'pl''uto'&'\" \" cccc') "
            + "FROM t_funcs", singleRec("pl'uto\" \" cccc", "pl'uto\" \" cccc"));
        checkQuery("SELECT IIf(true, false, true) FROM t_funcs", singleRec(false));
        checkQuery("SELECT IIf('pippo'=null, 'capra', 'd''una capra') FROM t_funcs", singleRec("d'una capra"));
        checkQuery("SELECT IIf(1>0, 1, 'n'), IIf(1<0, 1, 'n'), IIf(1>0, 'n', 2.5) FROM t_funcs", singleRec("1", "n", "n"));
    }

    /**
     * HSQLDB only accepts a comparison after a simple operand in a function argument, so conditions with arithmetic,
     * AND/OR or an aggregate expression failed with "unexpected token". IIf(Null, ...) still takes the false part.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @CsvSource(delimiter = '|', value = {
        "SELECT IIf(1 + 1 > 1, 'y', 'n') FROM t_funcs",
        "SELECT IIf(Len('ab') > 1 AND Len('ab') < 3, 'y', 'n') FROM t_funcs",
        "SELECT IIf(1 > 2 OR 2 > 1, 'y', 'n') FROM t_funcs",
        "SELECT IIf(Count(*) - Count(descr) = 0, 'y', 'n') FROM t_funcs",
        "SELECT IIf(IIf(3 - 1 > 1, 1, 0) = 1, 'y', 'n') FROM t_funcs",
        "SELECT IIf(1 + 1 IS NULL, 'n', 'y') FROM t_funcs",
        "SELECT IIf(Len(Null) + 1 > 1, 'n', 'y') FROM t_funcs"
    })
    void iif_complexCondition_evaluated(String sql) throws SQLException {
        init(AccessVersion.V2016);
        checkQuery(sql, singleRec("y"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testInstr(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT InStr('Found on the Net', 'the') FROM t_funcs", singleRec(10));
        checkQuery("SELECT InStr('Found on the Net', 'f') FROM t_funcs", singleRec(1));
        checkQuery("SELECT InStr(1, 'Found on the Net', 'f') FROM t_funcs", singleRec(1));
        checkQuery("SELECT InStr(1, 'Found on the Net', 'f',1) FROM t_funcs", singleRec(1));
        checkQuery("SELECT InStr(1, 'Found on the Net', 't',0) FROM t_funcs", singleRec(10));
        checkQuery("SELECT InStr(31, 'Found on the Net', 'f',0) FROM t_funcs", singleRec(0));
        checkQuery("SELECT InStr(1, 'Found on the Net', 'NET', 1), InStr(2, 'Found on the Net', 'x') FROM t_funcs", singleRec(14, 0));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testInstrrev(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT InstrRev('alphabet', 'a') FROM t_funcs", singleRec(5));
        checkQuery("SELECT InstrRev('alphabet', 'a',-1) FROM t_funcs", singleRec(5));
        checkQuery("SELECT InstrRev('alphabet', 'a',1) FROM t_funcs", singleRec(1));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testIsDate(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT IsDate(#1/2/2003 10:42:58 PM#) FROM t_funcs", singleRec(true));

        checkQuery("SELECT IsDate(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(true));

        checkQuery("SELECT IsDate('11/22/2003 10:42:58 PM') FROM t_funcs", singleRec(true));

        checkQuery("SELECT IsDate('january 3,2015') FROM t_funcs", singleRec(true));

        checkQuery("SELECT IsDate('janr 3,2015') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsDate('03 3,2015') FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsDate('3 3,2015') FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsDate('Fri Feb 10 00:25:09 CET 2012') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsDate('Fri Feb 10 2012') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsDate('Fri Feb 10 00:25:09 2012') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsDate('Fri Feb 10 00:25:09') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsDate('jan 35,2015') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsDate('Feb 20 01:25:09 PM') FROM t_funcs", singleRec(true));
    }

    @Disabled("IsDate does not yet recognize 24-hour date/time values without a year")
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testIsDateWithoutYear(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT IsDate('Feb 10 00:25:09') FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsDate('02 10 00:25:09') FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsDate('Feb 35 00:25:09') FROM t_funcs", singleRec(true));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSimpleDateFormatLenientTrue(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        // format taken from IsDate('Feb 10 00:25:09'), see testIsDateWithoutYear

        SimpleDateFormat sdf = new SimpleDateFormat("MMM dd hh:mm:ss");
        sdf.setLenient(true); // fails with lenient = false, see next test case
        Date parsedDate = sdf.parse("Feb 10 00:25:09");
        assertNotNull(parsedDate);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testIsNumber(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT IsNumeric(33) FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsNumeric('33') FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsNumeric('a') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsNumeric('33d') FROM t_funcs", singleRec(false));
        checkQuery("SELECT IsNumeric(id) FROM t_funcs", singleRec(true));
        checkQuery("SELECT IsNumeric('4,5') FROM t_funcs", singleRec(true));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testLcase(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT LCASE(' SAAxxxx   ') FROM t_funcs", singleRec(" saaxxxx   "));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testLeft(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Left('Found on the Net', 4), Left(null, 4) FROM t_funcs", singleRec("Foun", null));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testLen(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT len('1222sssss.3hhh'), len(null) FROM t_funcs", singleRec(14, null));
        checkQuery("SELECT Len(123), Len(1.5), Len(id) FROM t_funcs", singleRec(3, 3, 4));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testLTrim(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT LTRIM(' SSS   ') FROM t_funcs", singleRec("SSS   "));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testMid(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Mid ('Found on the Net', 2, 4), Mid ('Found on the Net', 1, 555),Mid(null, 1, 555) FROM t_funcs", singleRec("ound", "Found on the Net", null));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testMinute(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Minute(#10:42:58 pM#),Minute(#10:42:58 AM#),Minute(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(42, 42, 42));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testMonth(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT month(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(11));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testNow(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        sleepUntilStartOfNewSecond();
        Date now = Date.from(LocalDateTime.now()
            .truncatedTo(ChronoUnit.SECONDS)
            .atZone(ZoneId.systemDefault()).toInstant());
        checkQuery("SELECT Now() FROM t_funcs", singleRec(now));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testTimeValue(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT TimeValue('1:14 PM'), TimeValue(#2026-10-29 08:09:10#), Timer() >= 0 FROM t_funcs",
            singleRec(Timestamp.valueOf("1899-12-30 13:14:00"), Timestamp.valueOf("1899-12-30 08:09:10"), true));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testTime(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        sleepUntilStartOfNewSecond();
        Date time = Date.from(LocalDateTime.now()
            .withYear(1899).withMonth(12).withDayOfMonth(30)
            .truncatedTo(ChronoUnit.SECONDS)
            .atZone(ZoneId.systemDefault()).toInstant());
        checkQuery("SELECT Time() FROM t_funcs", recs(rec(time)));
    }

    /**
     * Ensure enough time left in the current second to avoid failure of time-sensitive tests
     */
    private static void sleepUntilStartOfNewSecond() {
        while (System.currentTimeMillis() % 1000 > 900) {
            try {
                Thread.sleep(25L);
            } catch (InterruptedException ex) {
                return;
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testReplace(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Replace('alphabet', 'bet', 'hydr') FROM t_funcs", singleRec("alphahydr"));
        checkQuery("SELECT Replace('aBcb', 'b', 'x'), Replace('abcb', 'b', 'x', 3), Replace('abcb', 'b', 'x', 1, 1), "
            + "Replace('aBc', 'b', 'x', 1, -1, 0) FROM t_funcs", singleRec("axcx", "cx", "axcb", "aBc"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testRight(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Right('Tech on the Net', 3), Right(null,12) FROM t_funcs", singleRec("Net", null));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testRtrim(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT RTRIM(' SSS   ') FROM t_funcs", singleRec(" SSS"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSecond(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Second(#10:42:58 pM#), Second(#10:42:58 AM#), Second(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(58, 58, 58));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSin(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT sin(1) FROM t_funcs", singleRec(0.8414709848078965));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSpace(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT space(5) FROM t_funcs", singleRec("     "));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testTrim(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT TRIM(' SSS   ') FROM t_funcs", singleRec("SSS"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testUcase(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT UCASE(' SAAxxxx   ') FROM t_funcs", singleRec(" SAAXXXX   "));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testVal(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT val('0.'), Val('hhh'), val('.a'), val('.'), val('.44'), Val('1222.3hhh'), Val('12 22.3hhh'), VAL('-'), VAL('-2,3') "
            + "FROM t_funcs", singleRec(0.0, 0.0, 0.0, 0.0, 0.44, 1222.3, 1222.3, 0.0, -2.0));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testYear(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT YEAR(#11/22/2003 10:42:58 PM#) FROM t_funcs", singleRec(2003));
    }

    // with a Null literal HSQLDB takes the first overload, which used to depend on the order of getDeclaredMethods
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testOverloadsWithNull(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Abs(Null), Fix(Null), Int(Null), Sgn(Null), Len(Null), IsNumeric(Null), IsDate(Null) FROM t_funcs",
            singleRec(null, null, null, null, null, false, false));
        checkQuery("SELECT FormatNumber(Null), FormatCurrency(Null), FormatPercent(Null), FormatDateTime(Null), Format(Null) FROM t_funcs",
            singleRec("", "", "", "", ""));
    }

    // overloads for argument types Access converts, values checked in Access
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testConvertedArgumentTypes(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT CByte('12'), CCur('1.23456'), CVar('abc'), CDbl('1e3'), CDbl('&H10'), CBool('0.0'), CBool('1.5') FROM t_funcs",
            singleRec(12, new BigDecimal("1.2346"), "abc", 1000.0, 16.0, false, true));
        checkQuery("SELECT CDbl(True), CLng(False), CDate(True), Len(True), Str(True), Val(True), IsNumeric(True) FROM t_funcs",
            singleRec(-1.0, 0, Timestamp.valueOf("1899-12-29 00:00:00"), 2, "-1", -1.0, true));
        checkQuery("SELECT Len(#10/29/2026#), Int(#10/29/2026 13:14:15#), CDbl(#10/29/2026 12:00:00#), IsNumeric(#10/29/2026#) FROM t_funcs",
            singleRec(10, Timestamp.valueOf("2026-10-29 00:00:00"), 46324.5, false));
        checkQuery("SELECT String(3, 65), String(3, 321), Hex('255'), FormatNumber('1.5', 1), FormatDateTime(45000, 2), IsDate(45000) FROM t_funcs",
            singleRec("AAA", "AAA", "FF", "1.5", "3/15/2023", false));
        checkQuery("SELECT DateAdd('d', 1.6, #1/1/2026#), DateAdd('d', -1.6, #1/1/2026#), TimeSerial(1.5, 0, 0) FROM t_funcs",
            singleRec(Timestamp.valueOf("2026-01-02 00:00:00"), Timestamp.valueOf("2025-12-31 00:00:00"), Timestamp.valueOf("1899-12-30 02:00:00")));
        checkQuery("SELECT IIf(0, 'a', 'b'), IIf(-1, 'a', 'b'), IIf(5, 1, 2), IIf(Null, 1, 2) FROM t_funcs",
            singleRec("b", "a", 1, 2));
    }

    // like Access, the date part functions accept Null, text and Access date values (45000 is 2023-03-15)
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDatePartsOfNullTextAndNumber(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Year(Null), Month(Null), Day(Null), Hour(Null), Minute(Null), Second(Null) FROM t_funcs",
            singleRec(null, null, null, null, null, null));
        checkQuery("SELECT Year('2026-10-29'), Month('2026-10-29'), Day('2026-10-29'), Hour('13:14:15'), Minute('13:14:15'), Second('13:14:15') "
            + "FROM t_funcs", singleRec(2026, 10, 29, 13, 14, 15));
        checkQuery("SELECT Year(45000), Month(45000), Day(45000), Hour(0.75), Minute(0.76), Second(0.5) FROM t_funcs",
            singleRec(2023, 3, 15, 18, 14, 0));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSecondReturnsInteger(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT Second(#10:42:58 PM#) FROM t_funcs")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getObject(1)).isEqualTo(58);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDateDiff(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT DateDiff('yyyy',#11/22/1992 10:42:58 PM#,#11/22/2007 10:42:58 AM#) FROM t_funcs", singleRec(15));
        checkQuery("SELECT DateDiff('y',#11/22/1992 11:00:00 AM#,#11/22/2007 10:00:00 AM#) FROM t_funcs", singleRec(5478));
        checkQuery("SELECT DateDiff('y',#11/22/1992 11:00:00 AM#,#11/22/2007 12:00:00 AM#) FROM t_funcs", singleRec(5478));
        checkQuery("SELECT DateDiff('yyyy',#11/22/1992 10:42:58 PM#,#11/22/2007 10:42:58 AM#) FROM t_funcs", singleRec(15));
        checkQuery("SELECT DateDiff('m',#11/22/2007 11:00:00 AM#,#11/22/2007 10:00:00 AM#) FROM t_funcs", singleRec(0));
        checkQuery("SELECT DateDiff('m',#11/22/1992 11:00:00 AM#,#08/22/2007 12:00:00 AM#) FROM t_funcs", singleRec(177));
        checkQuery("SELECT DateDiff('d',#1/1/2004 11:00:00 AM#,#1/3/2004 11:00:00 AM#) FROM t_funcs", singleRec(2));
        checkQuery("SELECT DateDiff('n', #2026-01-01 00:00:59#, #2026-01-01 00:01:00#), DateDiff('ww', #2026-10-25#, #2026-11-01#, 2) FROM t_funcs",
            singleRec(1, 1));
        checkQuery("SELECT DateDiff('d',#11/22/1992 11:00:00 AM#,#11/22/2007 10:00:00 AM#) FROM t_funcs", singleRec(5478));
        checkQuery("SELECT DateDiff('d',#11/22/1992 11:00:00 AM#,#11/22/2007 12:00:00 AM#) FROM t_funcs", singleRec(5478));
        checkQuery("SELECT DateDiff('w',#11/22/1992 11:00:00 AM#,#11/22/2007 10:00:00 AM#) FROM t_funcs", singleRec(782));
        checkQuery("SELECT DateDiff('w',#11/22/1992 11:00:00 AM#,#11/22/2007 12:00:00 AM#) FROM t_funcs", singleRec(782));
        checkQuery("SELECT DateDiff('ww',#11/22/1992 11:00:00 AM#,#11/22/2007 10:00:00 AM#) FROM t_funcs", singleRec(782));
        checkQuery("SELECT DateDiff('ww',#11/22/1992 11:00:00 AM#,#11/22/2007 12:00:00 AM#) FROM t_funcs", singleRec(782));
        checkQuery("SELECT DateDiff('ww',#10/22/2007 11:00:00 AM#,#11/22/2007 10:00:00 AM#) FROM t_funcs", singleRec(4));
        checkQuery("SELECT DateDiff('ww',#07/22/2007 11:00:00 AM#,#11/22/2007 12:00:00 AM#) FROM t_funcs", singleRec(17));
        checkQuery("SELECT DateDiff('h',#10/22/2007 08:01:00 AM#,#10/22/2006 04:00:00 AM#) FROM t_funcs", singleRec(-8764));
        checkQuery("SELECT DateDiff('h',#10/22/2007 10:07:00 AM#,#10/22/2007 11:07:00 AM#) FROM t_funcs", singleRec(1));
        checkQuery("SELECT DateDiff('h',#10/22/2007 11:00:00 AM#,#10/22/2007 10:07:00 AM#) FROM t_funcs", singleRec(-1));
        checkQuery("SELECT DateDiff('n',#10/22/2007 08:00:00 AM#,#10/22/2003 04:00:00 AM#) FROM t_funcs", singleRec(-2104080));
        checkQuery("SELECT DateDiff('h',#10/22/2007 08:00:00 AM#,#10/22/2005 04:00:00 AM#) FROM t_funcs", singleRec(-17524));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDatePart(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT DatePart('yyyy',#11/22/1992 10:42:58 PM#) FROM t_funcs", singleRec(1992));
        checkQuery("SELECT DatePart('q',#11/22/1992 10:42:58 PM#) FROM t_funcs", singleRec(4));
        checkQuery("SELECT DatePart('d',#11/22/1992 10:42:58 PM#) FROM t_funcs", singleRec(22));
        checkQuery("SELECT DatePart('y',#11/22/1992 10:42:58 PM#) FROM t_funcs", singleRec(327));
        checkQuery("SELECT DatePart('ww',#11/22/1992 10:42:58 PM#) FROM t_funcs", singleRec(48));
        checkQuery("SELECT DatePart('ww',#11/22/2006 10:42:58 PM#,3) FROM t_funcs", singleRec(48));
        checkQuery("SELECT DatePart('w',#05/8/2013#,7), datePart('ww',#11/22/2006 10:42:58 PM#,6,3) FROM t_funcs", singleRec(5, 46));
        checkQuery("SELECT DatePart('w',#05/13/1992 10:42:58 PM#) FROM t_funcs", singleRec(4));
        checkQuery("SELECT DatePart('h',#05/13/1992 10:42:58 PM#) FROM t_funcs", singleRec(22));
        checkQuery("SELECT DatePart('n',#05/13/1992 10:42:58 PM#) FROM t_funcs", singleRec(42));
        checkQuery("SELECT DatePart('s',#05/13/1992 10:42:58 PM#) FROM t_funcs", singleRec(58));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDateSerial(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd hh:mm:ss");
        checkQuery("SELECT DateSerial(1998,5, 10) FROM t_funcs", recs(rec(sdf.parse("1998-05-10 00:00:00"))));
        checkQuery("SELECT DateSerial(26, 1, 1), DateSerial(99, 12, 31), DateSerial(2026, 1.5, 1) FROM t_funcs",
            singleRec(Timestamp.valueOf("2026-01-01 00:00:00"), Timestamp.valueOf("1999-12-31 00:00:00"), Timestamp.valueOf("2026-02-01 00:00:00")));
        checkQuery("SELECT 'It works, I can''t believe it.' FROM t_funcs" + " WHERE #05/13/1992#=dateserial(1992,05,13)",
            singleRec("It works, I can't believe it."));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testFormatNumber(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Format(number, 'percent') FROM t_format", singleRec(""));
        checkQuery("SELECT Format(0.981, 'percent') FROM t_funcs", singleRec("98.10%"));
        checkQuery("SELECT Format(num, 'fixed') FROM t_funcs", singleRec("-1110.55"));
        checkQuery("SELECT Format(num, 'standard') FROM t_funcs", singleRec("-1,110.55"));
        checkQuery("SELECT Format(num, 'general number') FROM t_funcs", singleRec("-1110.554"));
        checkQuery("SELECT Format(1.5), Format(num), Format('abc') FROM t_funcs", singleRec("1.5", "-1110.554", "abc"));
        checkQuery("SELECT FormatNumber(1234.5), FormatNumber(0.5, 2, 0), FormatCurrency(1234.5), FormatPercent(0.255, 1) FROM t_funcs",
            singleRec("1,234.50", ".50", "$1,234.50", "25.5%"));
        checkQuery("SELECT FormatDateTime(#2026-10-29 13:14:15#), FormatDateTime(#2026-10-29 13:14:15#, 4) FROM t_funcs",
            singleRec("10/29/2026 1:14:15 PM", "13:14"));
        checkQuery("SELECT Format(num, 'on/off') FROM t_funcs", singleRec("On"));
        checkQuery("SELECT Format(num, 'true/false') FROM t_funcs", singleRec("True"));
        checkQuery("SELECT Format(num, 'yes/no') FROM t_funcs", singleRec("Yes"));
        checkQuery("SELECT Format(11111210.6, '#,##0.00') FROM t_funcs", singleRec("11,111,210.60"));
        checkQuery("SELECT Format(1111111210.6, 'Scientific') FROM t_funcs", singleRec("1.11E+09"));
        checkQuery("SELECT Format(0.00000000000000015661112106, 'Scientific') FROM t_funcs", singleRec("1.57E-16"));
        checkQuery("SELECT Format(1.239, 'Currency') FROM t_funcs", singleRec("$1.24"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testTimestamp(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT #2006-12-11#=timestamp '2006-12-11 00:00:00' FROM dual", singleRec(true));
        checkQuery("SELECT #2006-12-11 1:2:3#=timestamp '2006-12-11 01:02:03' FROM dual", singleRec(true));
        checkQuery("SELECT '#13:14:15#', '#1/2/2026#' & 'x' FROM dual", singleRec("#13:14:15#", "#1/2/2026#x"));
        checkQuery("SELECT #2006-2-1 1:2:3#=timestamp '2006-02-01 01:02:03' FROM dual", singleRec(true));
        checkQuery("SELECT #2/1/2006 1:2:3#=timestamp '2006-02-01 01:02:03' FROM dual", singleRec(true));
        checkQuery("SELECT #12/11/2006 1:2:3#=timestamp '2006-12-11 01:02:03' FROM dual", singleRec(true));
        checkQuery("SELECT #1392-01-10 1:2:3#=timestamp '1392-01-02 01:02:03' FROM dual", singleRec(true));
        checkQuery("SELECT #12/11/2006 1:2:3 am#=timestamp '2006-12-11 01:02:03' FROM dual", singleRec(true));
        checkQuery("SELECT #12/11/2006 1:2:3 pm#=timestamp '2006-12-11 13:02:03' FROM dual", singleRec(true));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testFormatDate(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Format(date, 'Short date') FROM t_format", singleRec(""));
        checkQuery("SELECT Format(#05/13/1994 10:42:58 PM#, 'Long date') FROM t_funcs", singleRec("Friday, May 13, 1994"));
        checkQuery("SELECT Format(#05/13/1994 10:42:58 PM#, 'Short date') FROM t_funcs", singleRec("5/13/1994"));
        checkQuery("SELECT Format(#05/13/1994 10:42:58 AM#, 'Long time') FROM t_funcs", singleRec("10:42:58 AM"));
        checkQuery("SELECT Format(#05/13/1994 10:42:58 PM#, 'Short time') FROM t_funcs", singleRec("22:42"));
        checkQuery("SELECT Format(#05/13/1994 10:42:58 PM#, 'General date') FROM t_funcs", singleRec("5/13/1994 10:42:58 PM"));
        checkQuery("SELECT Format(#05/13/1994 10:42:58 PM#, 'Medium date') FROM t_funcs", singleRec("13-May-94"));
        checkQuery("SELECT Format(#05/13/1994 10:42:18 PM#, 'Medium time') FROM t_funcs", singleRec("10:42 PM"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSign(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Sign(0), Sign(-20.4), Sign(4) FROM t_funcs", singleRec(0, -1, 1));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testWeekDayName(AccessVersion accessVersion) throws Exception {
        assertEquals("Sunday", Functions.weekdayName(1, false, 1));
        assertEquals("Monday", Functions.weekdayName(2, false, 1));
        assertEquals("Monday", Functions.weekdayName(1, false, 2));
        assertEquals("Tuesday", Functions.weekdayName(2, false, 2));
        assertThatThrownBy(() -> Functions.weekdayName(8, true, 1)).isInstanceOf(UcanaccessRuntimeException.class);

        init(accessVersion);
        checkQuery("SELECT WeekDayName(3) FROM t_funcs", singleRec("Tuesday"));
        checkQuery("SELECT WeekDayName(3, true) FROM t_funcs", singleRec("Tue"));
        checkQuery("SELECT WeekdayName(3, true, 2) FROM t_funcs", singleRec("Wed"));
        dumpQueryResult("SELECT WeekdayName(Weekday(#2001-1-1#)) FROM t_funcs");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testMonthName(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT MonthName(3) FROM t_funcs", singleRec("March"));
        checkQuery("SELECT MonthName(3, true) FROM t_funcs", singleRec("Mar"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testStr(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Str(id), Str(num), Str(4.5555555) FROM t_funcs", singleRec(" 1234", "-1110.554", " 4.5555555"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testDateValue(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd hh:mm:ss");
        checkQuery("SELECT dateValue(#11/22/2003 10:42:58 PM#) FROM t_funcs", recs(rec(sdf.parse("2003-11-22 00:00:00.0"))));
        checkQuery("SELECT dateValue(#11/22/2003 21:42:58 AM#) FROM t_funcs", recs(rec(sdf.parse("2003-11-22 00:00:00.0"))));
        checkQuery("SELECT dateValue('6/30/2004') FROM t_funcs", recs(rec(sdf.parse("2004-06-30 00:00:00.0"))));
    }

    /**
     * Access adds a time to a date like two numbers, HSQLDB cannot add two timestamps.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testTimeAddedToDate(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT DateValue('2026-12-14') + TimeSerial(10, 30, 1), #2026-12-14# + #10:30 PM#, date0 + TimeValue('1:00:02') FROM t_funcs",
            singleRec(Timestamp.valueOf("2026-12-14 10:30:01"), Timestamp.valueOf("2026-12-14 22:30:00"), Timestamp.valueOf("2003-11-22 23:43:00")));
        checkQuery("SELECT DateValue('2026-12-14') + TimeSerial(25, 0, 0), DateSerial(2026, 12, 14) + TimeSerial(Null, 0, 0) FROM t_funcs",
            singleRec(Timestamp.valueOf("2026-12-15 01:00:00"), null));
        // the workaround for time columns, which the converter does not detect
        checkQuery("SELECT DateSerial(2026, 12, 14) + (TimeSerial(10, 30, 0) - #00:00#) FROM t_funcs", singleRec(Timestamp.valueOf("2026-12-14 10:30:00")));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testFormatString(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Format(text, 'Long date') FROM t_format", singleRec(""));
        checkQuery("SELECT Format('05/13/1994', 'Long date') FROM t_funcs", singleRec("Friday, May 13, 1994"));
        checkQuery("SELECT Format(0.6, 'percent') FROM t_funcs", singleRec("60.00%"));
        checkQuery("SELECT Format('0,6', 'percent') FROM t_funcs", singleRec("600.00%"));
        // beware of bug http://bugs.java.com/view_bug.do?bug_id=7131459 !
        checkQuery("SELECT Format(48.14251, '.###') FROM t_funcs", singleRec("48.143"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testInt(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT int(1111112.5), int(-2.5), int(2147483648.5) FROM t_funcs", singleRec(1111112L, -3L, 2147483648L));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testHex(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Hex(255), Hex(-1), Hex(255.5) FROM t_funcs", singleRec("FF", "FFFFFFFF", "100"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testRound(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Round(2.5, 0), Round(3.5, 0), Round(0.125, 2) FROM t_funcs", singleRec(2.0, 4.0, 0.12));
        checkQuery("SELECT Round(2.5), Round(3.5), Round(num) FROM t_funcs", singleRec(2.0, 4.0, -1111.0));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testRnd(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT rnd() FROM t_funcs")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getDouble(1)).isBetween(0d, 1d);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testStrComp(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT StrComp('Cia', 'Cia') FROM t_funcs", singleRec(0));
        checkQuery("SELECT StrComp('Cia', 'CIA'), StrComp('a', 'c', 0) FROM t_funcs", singleRec(0, -1));
        checkQuery("SELECT StrComp('\u00e4', 'b', 1), StrComp('a-b', 'ab', 1) FROM t_funcs", singleRec(-1, 1));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testStrConv(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT StrConv('Cia',1) FROM t_funcs", singleRec("CIA"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testStrReverse(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT StrReverse('ylatI') FROM t_funcs", singleRec("Italy"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testString(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT String(4,'c') FROM t_funcs", singleRec("cccc"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testWeekday(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT Weekday(#06/27/2013 10:42:58 PM#,1) FROM t_funcs", singleRec(5));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testFinancial(AccessVersion accessVersion) throws Exception {
        init(accessVersion);
        checkQuery("SELECT FV(0,100,-100,-10000,-1), DDB(1001100,10020,111,62,5.5), NPer(0.0525,200,1500,233,0.1), "
            + "IPmt(0.5,4,8,10*1,10000,0.5), PV(0,4,-10000,1000,-1.55), PPmt(0.5,3,7,100000,15000.1), SLN(10000,110000,9), "
            + "SYD(10000,200,12,4), Pmt(0.08,30,5000,-15000,0.1) FROM t_funcs",
            singleRec(20000.0, 2234.68083152805, -7.721791247488574, 477.63917525773195, 39000.0, -8042.7461874696455, -11111.111111111111, 1130.7692307692307, -311.72566612727735));
        checkQuery("SELECT Rate(3,200,-610,0,-20,0.1) FROM t_funcs", singleRec(-0.01630483472667564));
    }
}
