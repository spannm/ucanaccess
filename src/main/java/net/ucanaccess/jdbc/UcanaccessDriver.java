package net.ucanaccess.jdbc;

import static net.ucanaccess.converters.Metadata.Property.*;

import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.Database.FileFormat;
import io.github.spannm.jackcess.impl.DatabaseImpl;
import io.github.spannm.jackcess.impl.JetFormat.CodecType;
import net.ucanaccess.converters.LoadJet;
import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.exception.AuthenticationException;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessRuntimeException;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.type.ColumnOrder;
import net.ucanaccess.util.Try;
import net.ucanaccess.util.VersionInfo;

import java.io.File;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.Charset;
import java.sql.*;
import java.text.MessageFormat;
import java.util.*;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

@SuppressWarnings("java:S4925") // loading the HSQLDB driver explicitly registers it where service loading does not
public final class UcanaccessDriver implements Driver {

    public static final String  URL_PREFIX = "jdbc:ucanaccess://";

    private static final Logger LOGGER     = System.getLogger(UcanaccessDriver.class.getName());

    static {
        try {
            DriverManager.registerDriver(new UcanaccessDriver());
            Class.forName("org.hsqldb.jdbc.JDBCDriver");

            // Set property with semicolon-separated list (including wildcards) of Java classes
            // that can be used for routines based on Java static methods
            System.setProperty("hsqldb.method_class_names", "net.ucanaccess.converters.*");

        } catch (ClassNotFoundException ex) {
            LOGGER.log(Level.WARNING, "Unable to find hsqldb driver (version 2.x.x. or later) on your classpath");
            throw new UcanaccessRuntimeException(ex.getMessage(), ex);
        } catch (SQLException ex) {
            throw new UcanaccessRuntimeException(ex.getMessage(), ex);
        }
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith(URL_PREFIX) && url.length() > URL_PREFIX.length();
    }

    @Override
    @SuppressWarnings("java:S2095") // the new connection is handed over to and closed by the caller
    public Connection connect(String url, Properties props) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }

        Map<String, String> unknownProps = new LinkedHashMap<>();
        // JDBC allows null properties, the url can carry all of them
        Map<Property, String> knownProps = readProperties(Optional.ofNullable(props).orElseGet(Properties::new), url,
            (k, v) -> {
                unknownProps.put(k, v);
                LOGGER.log(Level.WARNING, "Unknown driver property {0} with value {1}", k, v);
            });

        int idxSemicolon = url.indexOf(';');
        String fileDbPath = idxSemicolon > 0 ? url.substring(URL_PREFIX.length(), idxSemicolon) : url.substring(URL_PREFIX.length());
        File fileDb = new File(fileDbPath);
        DBReferenceSingleton as = DBReferenceSingleton.getInstance();

        synchronized (UcanaccessDriver.class) {
            try {
                Session session = new Session();

                boolean alreadyLoaded = as.loaded(fileDb);
                FileFormat ff = null;
                if (knownProps.containsKey(newDatabaseVersion) && !fileDb.exists()) {
                    ff = FileFormat.parse(knownProps.get(newDatabaseVersion));
                }
                boolean useCustomOpener = knownProps.containsKey(jackcessOpener);

                IJackcessOpenerInterface jko = useCustomOpener
                    ? newJackcessOpenerInstance(knownProps.get(jackcessOpener))
                    : new DefaultJackcessOpener();

                Charset charsetArg = Try.catching(() -> Optional.ofNullable(knownProps.get(charset)).map(String::trim).map(Charset::forName).orElse(null))
                    .orThrow(ex -> new UcanaccessRuntimeException(MessageFormat.format("Unsupported charset in parameter {0}: {1}", charset, knownProps.get(charset)), ex));

                DBReference dbRef = alreadyLoaded ? as.getReference(fileDb) : as.loadReference(fileDb, ff, jko, knownProps.get(password), charsetArg);

                if (!alreadyLoaded) {
                    // the mirror of an encrypted database must not be stored in plain text
                    boolean encryptedDb = knownProps.get(password) != null && isOfficeFormat(dbRef.getDbIO());
                    if ((useCustomOpener || encryptedDb
                        || (knownProps.containsKey(encrypt) && Boolean.parseBoolean(knownProps.get(encrypt))))
                        && ((knownProps.containsKey(memory) && !Boolean.parseBoolean(knownProps.get(memory)))
                            || knownProps.containsKey(keepMirror) || knownProps.containsKey(mirrorFolder))) {
                        dbRef.setEncryptHSQLDB(true);
                    }

                    if (knownProps.containsKey(memory)) {
                        dbRef.setInMemory(Boolean.parseBoolean(knownProps.get(memory)));
                    }

                    if (knownProps.containsKey(lobScale)) {
                        Integer vl = validateLobScale(knownProps.get(lobScale));
                        dbRef.setLobScale(vl);
                    }

                    if (knownProps.containsKey(keepMirror)) {
                        dbRef.setInMemory(false);
                        if (dbRef.isEncryptHSQLDB()) {
                            LOGGER.log(Level.WARNING, "{0} parameter cannot be combined with parameters {1} or {2}, {3} skipped",
                                keepMirror, jackcessOpener, encrypt, keepMirror);
                        } else {
                            File dbMirror = new File(knownProps.get(keepMirror));
                            dbRef.setToKeepHsql(dbMirror);
                            if (knownProps.containsKey(readOnlyMirror)) {
                                dbRef.setMirrorReadOnly(Boolean.parseBoolean(knownProps.get(readOnlyMirror)));
                            }
                        }
                    }

                    if (knownProps.containsKey(showSchema)) {
                        dbRef.setShowSchema(Boolean.parseBoolean(knownProps.get(showSchema)));
                    }
                    if (knownProps.containsKey(inactivityTimeout)) {
                        int millis = 60000 * Integer.parseInt(knownProps.get(inactivityTimeout));
                        dbRef.setInactivityTimeout(millis);
                    }
                    if (knownProps.containsKey(singleConnection)) {
                        dbRef.setImmediatelyReleaseResources(Boolean.parseBoolean(knownProps.get(singleConnection)));
                    }
                    if (knownProps.containsKey(immediatelyReleaseResources)) {
                        dbRef.setImmediatelyReleaseResources(
                            Boolean.parseBoolean(knownProps.get(immediatelyReleaseResources)));
                    }
                    if (knownProps.containsKey(lockMdb)) {
                        dbRef.setOpenExclusive(Boolean.parseBoolean(knownProps.get(lockMdb)));
                    }

                    if (knownProps.containsKey(openExclusive)) {
                        dbRef.setOpenExclusive(Boolean.parseBoolean(knownProps.get(openExclusive)));
                    }

                    if (knownProps.containsKey(concatNulls)) {
                        dbRef.setConcatNulls(Boolean.parseBoolean(knownProps.get(concatNulls)));
                    }
                    if (knownProps.containsKey(preventReloading)) {
                        dbRef.setPreventReloading(Boolean.parseBoolean(knownProps.get(preventReloading)));
                    }
                    if (knownProps.containsKey(allowRemoteLinks)) {
                        dbRef.setAllowRemoteLinks(Boolean.parseBoolean(knownProps.get(allowRemoteLinks)));
                    }
                    if (knownProps.containsKey(reMap)) {
                        Map<String, String> map = Arrays.stream(knownProps.get(reMap).split("&")).map(s -> s.split("\\|")).filter(arr -> arr.length == 2)
                            .collect(Collectors.toMap(k1 -> k1[0], v1 -> v1[1], (v1, v2) -> v1, LinkedHashMap::new));
                        dbRef.setExternalResourcesMapping(map);
                    }
                    if (knownProps.containsKey(columnOrder)
                        && ColumnOrder.DISPLAY == ColumnOrder.parse(knownProps.get(columnOrder))) {
                        dbRef.setColumnOrderDisplay();
                    }
                    if (knownProps.containsKey(mirrorFolder) && dbRef.getToKeepHsql() == null) {
                        dbRef.setInMemory(false);
                        String fd = knownProps.get(mirrorFolder);
                        if ("java.io.tmpdir".equals(fd)) {
                            fd = System.getProperty("java.io.tmpdir");
                        }
                        dbRef.setMirrorFolder(new File(fd));
                    }
                    if (knownProps.containsKey(ignoreCase)) {
                        dbRef.setIgnoreCase(Boolean.parseBoolean(knownProps.get(ignoreCase)));
                    }

                    dbRef.getDbIO().setErrorHandler((cl, bt, location, ex) -> {
                        if (cl.getType().isTextual() && bt != null) {
                            LOGGER.log(Level.WARNING, "Invalid textual value in table {0}, column {1}: it might look like {2}",
                                cl.getTable().getName(), cl.getName(), new String(bt, cl.getDatabase().getCharset()));
                        }
                        throw new IOException(ex);
                    });
                }
                if (alreadyLoaded && !useCustomOpener && isOfficeFormat(dbRef.getDbIO())) {
                    // the password of an encrypted database is checked only when decrypting it on load
                    dbRef.checkPassword(knownProps.get(password));
                }
                String pwd = getJetPassword(dbRef.getDbIO());
                if (pwd != null && !knownProps.containsKey(jackcessOpener)) {
                    if (!pwd.equals(knownProps.get(password))) {
                        throw new AuthenticationException();
                    }

                } else if (knownProps.containsKey(jackcessOpener)) {
                    String mpwd = knownProps.get(password);
                    session.setPassword(mpwd);
                }

                Optional.ofNullable(knownProps.get(user))
                    .ifPresent(session::setUser);

                SQLWarning sqlw = null;
                if (!alreadyLoaded) {
                    boolean toBeLoaded = !dbRef.loadedFromKeptMirror(session);

                    Connection conn = dbRef.getHSQLDBConnection(session);
                    // from version 2.7 hsqldb translates timestamps stored without timezone in the database
                    // into the default timezone. MS Access however does not know timezones, therefore assume timestamps are UTC
                    Try.withResources(conn::createStatement, st -> {
                        st.executeQuery("SET TIME ZONE 'UTC'");
                    }).orThrow();

                    LoadJet la = new LoadJet(conn, dbRef.getDbIO());
                    if (knownProps.containsKey(sysSchema)) {
                        boolean val = Boolean.parseBoolean(knownProps.get(sysSchema));
                        dbRef.setSysSchema(val);
                        la.setSysSchema(val);

                    }
                    if (knownProps.containsKey(skipIndexes)) {
                        boolean val = Boolean.parseBoolean(knownProps.get(skipIndexes));
                        dbRef.setSkipIndexes(val);
                        la.setSkipIndexes(val);
                    }

                    if (toBeLoaded) {
                        la.loadDB();
                    } else {
                        la.resetFunctionsDefault();
                    }
                    as.put(fileDb.getAbsolutePath(), dbRef);
                    sqlw = la.getLoadingWarnings();
                }

                Properties newProps = new Properties();
                knownProps.forEach((key, value) -> newProps.put(key.name(), value));
                unknownProps.forEach((key, value) -> Optional.ofNullable(value).ifPresent(v -> newProps.put(key, v)));

                UcanaccessConnection uc = new UcanaccessConnection(as.getReference(fileDb), newProps, session);
                uc.addWarnings(sqlw);
                uc.setUrl(url);
                return uc;
            } catch (Exception ex) {
                throw new UcanaccessSQLException(ex, SqlState.UNABLE_TO_CONNECT);
            }
        }
    }

    private Integer validateLobScale(String property) {
        try {
            int i = Integer.parseInt(property);

            if (i == 1 || i == 2 || i == 4 || i == 8 || i == 16 || i == 32) {
                return i;
            }
        } catch (NumberFormatException ignored) {
            // invalid value, reported below
        }
        LOGGER.log(Level.WARNING, "Lobscale value must equal at least one of the following values: 1,2,4,8,16,32, skipping it");
        return null;
    }

    @Override
    public int getMajorVersion() {
        return VersionInfo.find(getClass()).getMajorVersion();
    }

    @Override
    public int getMinorVersion() {
        return VersionInfo.find(getClass()).getMinorVersion();
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("getParentLogger", SqlState.FEATURE_NOT_SUPPORTED.getCode());
    }

    /**
     * Describes the connection properties for tools that build a properties dialog from them, sorted by name. Each
     * value is the one given in {@code info} or the url, else the default. The password is never handed back.
     *
     * @param  url   the url, may carry properties
     * @param  info  the properties given so far, may be {@code null}
     * @return one entry per connection property
     */
    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        Map<Property, String> given = readProperties(Optional.ofNullable(info).orElseGet(Properties::new),
            Objects.requireNonNullElse(url, ""), (k, v) -> {});
        return EnumSet.allOf(Property.class).stream()
            .sorted(Comparator.comparing(p -> p.name().toLowerCase(Locale.ROOT)))
            .map(p -> createPropertyInfo(p, given.get(p)))
            .toArray(DriverPropertyInfo[]::new);
    }

    /**
     * Creates the description of one connection property.
     *
     * @param  prop   the property
     * @param  value  the given value, or {@code null} to report the default
     * @return the property info
     */
    private static DriverPropertyInfo createPropertyInfo(Property prop, String value) {
        // tools show these values, the password must not appear there
        String shown = prop == password ? null
            : Optional.ofNullable(value).orElseGet(() -> Optional.ofNullable(prop.getDefaultValue()).map(Object::toString).orElse(null));
        DriverPropertyInfo info = new DriverPropertyInfo(prop.name(), shown);
        info.description = prop.getDescription();
        List<String> choices = prop.getChoices();
        info.choices = choices.isEmpty() ? null : choices.toArray(new String[0]);
        return info;
    }

    /**
     * Returns {@code false}. UCanAccess aims at the highest possible JDBC compliance, but by definition cannot be fully
     * compliant: JDBC requires full support of SQL-92 Entry Level and passing the JDBC compliance tests, while Access
     * SQL deviates from the standard, for example without stored procedures or a separate time type.
     *
     * @return {@code false}
     */
    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    /**
     * Returns the password in the header of the database. Databases of Access 2007 and later keep no password there,
     * their password is checked when decrypting them.
     */
    private static String getJetPassword(Database db) throws IOException {
        return isOfficeFormat(db) ? null : db.getDatabasePassword();
    }

    /**
     * Returns whether the given database uses the format of Access 2007 and later, which is encrypted if it has a
     * password.
     */
    private static boolean isOfficeFormat(Database db) {
        return db instanceof DatabaseImpl && ((DatabaseImpl) db).getFormat().CODEC_TYPE == CodecType.OFFICE;
    }

    /**
     * Loads the class with the given name and instantiates it via its public no-arg constructor,
     * provided it implements {@link IJackcessOpenerInterface}.
     * <p>
     * <strong>Security note:</strong> {@code className} must only ever originate from trusted,
     * static application configuration (see the {@code jackcessOpener} connection property).
     * It must never be built from untrusted or user-supplied input, since this method executes
     * the no-arg constructor of whatever class is named, and any class implementing
     * {@link IJackcessOpenerInterface} that is reachable on the classpath will pass the type
     * check regardless of what its constructor does.
     *
     * @param className fully qualified name of a class implementing {@link IJackcessOpenerInterface}
     * @return a new instance of the given class
     * @throws UcanaccessSQLException if the class cannot be loaded, does not implement
     *         {@link IJackcessOpenerInterface}, or cannot be instantiated via its no-arg constructor
     */
    private IJackcessOpenerInterface newJackcessOpenerInstance(String className) throws UcanaccessSQLException {
        Class<?> clazz = Try.catching(() -> Class.forName(className))
            .orThrow(ex -> new UcanaccessSQLException(String.format("Failed to load class %s", className), SqlState.UNABLE_TO_CONNECT, ex));
        if (!IJackcessOpenerInterface.class.isAssignableFrom(clazz)) {
            throw new UcanaccessSQLException(String.format("Jackess Opener class must implement %s", IJackcessOpenerInterface.class.getName()),
                SqlState.UNABLE_TO_CONNECT);
        }
        Object instance = Try.catching(() -> clazz.getConstructor().newInstance())
            .orThrow(ex -> new UcanaccessSQLException(String.format("Failed to instantiate %s", className), SqlState.UNABLE_TO_CONNECT, ex));
        return (IJackcessOpenerInterface) instance;
    }

    /**
     * Normalizes properties received as input and found in the driver url and returns a map of typed properties.<br>
     * The method differentiates between known and unknown properties by return known properties as typed properties
     * with their value and calling an optional consumer for each property key and value.<br>
     * If a property is found multiple times or found in both, the input properties as well as in the driver url,
     * the url has precedence over the input properties and the latest occurrence overall will be used.<br>
     * A known property without value in the url is ignored with a warning.
     *
     * @param input input properties
     * @param url driver url
     * @param unknownConsumer consumer of unknown property key/value
     * @return map of unknown and normalized properties
     */
    static Map<Property, String> readProperties(Properties input, String url, BiConsumer<String, String> unknownConsumer) {
        Objects.requireNonNull(input, "Properties required");
        Objects.requireNonNull(url, "URL required");

        Map<Property, String> props = new EnumMap<>(Property.class);

        for (String key : input.stringPropertyNames()) {
            Property prop = parse(key);
            String val = input.getProperty(key);
            if (prop == null) {
                unknownConsumer.accept(key, val);
            } else {
                props.put(prop, val);
            }
        }

        Arrays.stream(url.split(";"))
            .skip(1)
            .map(s -> s.split("=", 2)).forEach(arr -> {
                Property prop = parse(arr[0]);
                String val = arr.length > 1 && !arr[1].isBlank() ? arr[1].strip() : null;
                if (prop == null) {
                    unknownConsumer.accept(arr[0], val);
                } else if (val == null) {
                    LOGGER.log(Level.WARNING, "Driver property {0} without value ignored", prop);
                } else {
                    props.put(prop, val);
                }
            });

        return props;
    }

}
