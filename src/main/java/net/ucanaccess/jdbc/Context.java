package net.ucanaccess.jdbc;

/**
 * The connection bound to a thread while it executes a statement, together with the id of that execution.
 *
 * @see UcanaccessConnection#bindToThread(UcanaccessConnection)
 */
public class Context {
    private final UcanaccessConnection currentConnection;
    private String                     currentExecId;

    /**
     * Creates a binding for the given connection without an execution id.
     *
     * @param currentConnection  the connection to bind
     */
    public Context(UcanaccessConnection currentConnection) {
        this.currentConnection = currentConnection;
    }

    /**
     * Returns the bound connection.
     *
     * @return the connection
     */
    public UcanaccessConnection getCurrentConnection() {
        return currentConnection;
    }

    /**
     * Returns the id of the running execution.
     *
     * @return the execution id, or {@code null} if none is set
     */
    public String getCurrentExecId() {
        return currentExecId;
    }

    /**
     * Sets the id of the running execution.
     *
     * @param currentExecId  the execution id
     */
    public void setCurrentExecId(String currentExecId) {
        this.currentExecId = currentExecId;
    }

}
