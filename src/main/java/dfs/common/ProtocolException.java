package dfs.common;

/**
 * Thrown for a malformed or unknown command. The server loop catches it, replies "ERR ...",
 * and keeps the connection open - the peer sent nonsense, not garbage bytes.
 *
 * If the stream itself is out of sync (e.g. a bad PUT length means we cannot tell where the
 * payload ends) throw an IOException instead, which drops the connection.
 */
public class ProtocolException extends RuntimeException {

    public ProtocolException(String message) {
        super(message);
    }
}