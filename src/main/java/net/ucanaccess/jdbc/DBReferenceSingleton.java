package net.ucanaccess.jdbc;

import io.github.spannm.jackcess.Database.FileFormat;

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public final class DBReferenceSingleton {
    private static DBReferenceSingleton    singleton;
    private final Map<String, DBReference> dbRegistry = Collections.synchronizedMap(new HashMap<>());

    private DBReferenceSingleton() {
    }

    public static synchronized DBReferenceSingleton getInstance() {
        if (singleton == null) {
            singleton = new DBReferenceSingleton();
        }
        return singleton;
    }

    public DBReference getReference(File ref) {
        return dbRegistry.get(key(ref));
    }

    public boolean loaded(File fl) {
        return dbRegistry.containsKey(key(fl));
    }

    public DBReference loadReference(File fl, FileFormat ff, IJackcessOpenerInterface jko, String pwd, Charset charset) throws IOException {
        return new DBReference(fl, ff, jko, pwd, charset);
    }

    public DBReference put(String path, DBReference dbr) {
        return dbRegistry.put(key(new File(path)), dbr);
    }

    @SuppressWarnings("LockOnNonEnclosingClassLiteral") // the driver class is the driver-wide lock
    public DBReference remove(String path) {
        synchronized (UcanaccessDriver.class) {
            return dbRegistry.remove(key(new File(path)));
        }
    }

    /**
     * Returns the registry key of a database file, so that different spellings of the same path, such as
     * {@code db.accdb} and {@code ./db.accdb}, share one reference and one mirror.
     *
     * @param  file the database file
     * @return      the canonical path, or the normalized absolute path if the canonical one cannot be determined
     */
    static String key(File file) {
        try {
            return file.getCanonicalPath();
        } catch (IOException ex) {
            return file.getAbsoluteFile().toPath().normalize().toString();
        }
    }

}
