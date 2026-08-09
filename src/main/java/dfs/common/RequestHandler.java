package dfs.common;

import java.io.IOException;

/**
 * Handles one command line. Takes the Connection (not just a string) and returns void, because
 * some commands answer with several lines or a binary payload - the handler owns its whole reply.
 */
public interface RequestHandler {

    void handle(String commandLine, Connection connection) throws IOException;
}