package net.ucanaccess.jdbc;

import net.ucanaccess.converters.Metadata.Property;

import java.util.Collections;
import java.util.Hashtable;
import java.util.Set;

import javax.naming.Context;
import javax.naming.Name;
import javax.naming.RefAddr;
import javax.naming.Reference;
import javax.naming.spi.ObjectFactory;
import javax.sql.DataSource;

public class UcanaccessDataSourceFactory implements ObjectFactory {

    /** Class names of references this factory creates a data source for. */
    private static final Set<String> SUPPORTED_CLASSES = Set.of(UcanaccessDataSource.class.getName(), DataSource.class.getName());

    /**
     * Creates a {@link UcanaccessDataSource} from a JNDI reference, as written by
     * {@link UcanaccessDataSource#getReference()} or configured in an application server. All values arrive as strings,
     * entries (addresses) that are missing, empty or not a UCanAccess property are skipped.
     *
     * @param  obj         the reference to create the data source from
     * @param  name        the name of the object relative to {@code nameCtx}, not used
     * @param  nameCtx     the context of {@code name}, not used
     * @param  environment the environment used in creating the object, not used
     * @return             the data source, or {@code null} if {@code obj} is no reference to a UCanAccess data source
     */
    @Override
    public Object getObjectInstance(Object obj, Name name, Context nameCtx, Hashtable<?, ?> environment) {
        if (!(obj instanceof Reference) || !SUPPORTED_CLASSES.contains(((Reference) obj).getClassName())) {
            return null;
        }
        UcanaccessDataSource dataSource = new UcanaccessDataSource();
        for (RefAddr addr : Collections.list(((Reference) obj).getAll())) {
            Object content = addr.getContent();
            if (content == null || content.toString().isEmpty()) {
                continue;
            }
            if (UcanaccessDataSource.ACCESS_PATH.equals(addr.getType())) {
                dataSource.setAccessPath(content.toString());
            } else {
                Property property = Property.parse(addr.getType());
                if (property != null) {
                    dataSource.setProperty(property, content.toString());
                }
            }
        }
        return dataSource;
    }

}
