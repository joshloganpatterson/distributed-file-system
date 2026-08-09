package dfs.node;

import dfs.common.Connection;
import dfs.common.Log;
import dfs.common.Protocol;
import dfs.common.ProtocolException;
import dfs.common.RequestHandler;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * A storage node's entire vocabulary: store a chunk, return a chunk, copy a chunk elsewhere.
 * It does not know what a file is, which other nodes exist, or how many copies there should be.
 * Keeping it this ignorant is what makes the rest of the system simple to reason about.
 */
public final class NodeHandler implements RequestHandler {

    private final String nodeId;
    private final ChunkStore store;
    private final String coordinatorHost;
    private final int coordinatorPort;
    private final Log log;

    /** Repairs run off the request thread so the coordinator isn't blocked waiting for a copy. */
    private final ExecutorService repairPool = Executors.newFixedThreadPool(2, runnable -> {
        Thread thread = new Thread(runnable, "repair-worker");
        thread.setDaemon(true);
        return thread;
    });

    public NodeHandler(String nodeId, ChunkStore store, String coordinatorHost, int coordinatorPort) {
        this.nodeId = nodeId;
        this.store = store;
        this.coordinatorHost = coordinatorHost;
        this.coordinatorPort = coordinatorPort;
        this.log = new Log(nodeId);
    }

    @Override
    public void handle(String line, Connection conn) throws IOException {
        String[] t = line.trim().split("\\s+");
        if (t.length == 0 || t[0].isEmpty()) {
            return;
        }
        switch (t[0].toUpperCase()) {
            case "PING" -> conn.writeLine(Protocol.OK + " PONG");
            case "PUT" -> put(t, conn);
            case "GET" -> get(t, conn);
            case "REPLICATE" -> replicate(t, conn);
            default -> throw new ProtocolException("unknown command " + t[0]);
        }
    }

    /** PUT <chunkId> <length>, then exactly length raw bytes. */
    private void put(String[] t, Connection conn) throws IOException {
        if (t.length != 3) {
            throw new ProtocolException("usage: PUT <chunkId> <length>");
        }
        String chunkId = t[1];
        int length;
        try {
            length = Integer.parseInt(t[2]);
        } catch (NumberFormatException e) {
            length = -1;
        }
        if (length < 0 || length > Protocol.CHUNK_SIZE) {
            // We can't know where the payload ends, so we can't resynchronise. Answer, then throw
            // an IOException to drop the connection — carrying on would parse the payload as
            // commands. This is why bad framing is fatal and a bad command name isn't.
            conn.writeLine(Protocol.ERR + " bad length " + t[2]);
            throw new IOException("desynchronised after invalid PUT length");
        }

        byte[] data = new byte[length];
        conn.readFully(data, 0, length);
        store.write(chunkId, data);
        conn.writeLine(Protocol.OK + " stored " + length);
        log.info("PUT  %s (%d bytes) from %s", shortId(chunkId), length, conn.remote());
    }

    /** GET <chunkId> -> OK <length>, then length raw bytes. */
    private void get(String[] t, Connection conn) throws IOException {
        if (t.length != 2) {
            throw new ProtocolException("usage: GET <chunkId>");
        }
        String chunkId = t[1];
        if (!store.has(chunkId)) {
            conn.writeLine(Protocol.ERR + " no such chunk " + chunkId);
            return; // no payload follows, so the stream is still in sync
        }
        byte[] data = store.read(chunkId);
        conn.writeLine(Protocol.OK + " " + data.length);
        conn.writeBytes(data, 0, data.length);
        log.info("GET  %s (%d bytes) to %s", shortId(chunkId), data.length, conn.remote());
    }

    /**
     * REPLICATE <chunkId> <targetNodeId> <targetHost> <targetPort>
     *
     * The node becomes a client of another node and performs an ordinary PUT. Re-replication needs
     * almost no new code because of that — worth designing for deliberately.
     */
    private void replicate(String[] t, Connection conn) throws IOException {
        if (t.length != 5) {
            throw new ProtocolException("usage: REPLICATE <chunkId> <targetNodeId> <host> <port>");
        }
        String chunkId = t[1];
        if (!store.has(chunkId)) {
            conn.writeLine(Protocol.ERR + " no such chunk " + chunkId);
            return;
        }
        String targetNodeId = t[2];
        String host = t[3];
        int port;
        try {
            port = Integer.parseInt(t[4]);
        } catch (NumberFormatException e) {
            throw new ProtocolException("bad port " + t[4]);
        }
        conn.writeLine(Protocol.OK + " accepted");
        repairPool.execute(() -> copyTo(chunkId, targetNodeId, host, port));
    }

    private void copyTo(String chunkId, String targetNodeId, String host, int port) {
        try {
            byte[] data = store.read(chunkId);
            try (Connection out = Connection.open(host, port)) {
                out.writeLine("PUT " + chunkId + " " + data.length);
                out.writeBytes(data, 0, data.length);
                String response = out.readLine();
                if (response == null || !response.startsWith(Protocol.OK)) {
                    log.warn("repair of %s to %s rejected: %s", shortId(chunkId), targetNodeId, response);
                    return; // don't report success; the coordinator will retry after the timeout
                }
            }
            // Only now tell the coordinator, because only now is it true.
            try (Connection out = Connection.open(coordinatorHost, coordinatorPort)) {
                out.writeLine("REPLICATED " + chunkId + " " + targetNodeId);
                out.readLine();
            }
            log.info("repaired %s -> %s", shortId(chunkId), targetNodeId);
        } catch (IOException e) {
            log.warn("repair of %s to %s failed: %s", shortId(chunkId), targetNodeId, e.getMessage());
        }
    }

    public void shutdown() {
        repairPool.shutdownNow();
    }

    private static String shortId(String chunkId) {
        return chunkId.length() > 8 ? chunkId.substring(0, 8) : chunkId;
    }
}