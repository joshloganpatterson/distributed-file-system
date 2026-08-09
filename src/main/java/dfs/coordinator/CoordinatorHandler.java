package dfs.coordinator;

import dfs.common.Connection;
import dfs.common.Log;
import dfs.common.Protocol;
import dfs.common.ProtocolException;
import dfs.common.RequestHandler;
import dfs.coordinator.MetadataStore.ChunkLocation;
import dfs.coordinator.MetadataStore.FileInfo;
import dfs.coordinator.MetadataStore.HeartbeatResult;
import dfs.coordinator.MetadataStore.NodeInfo;
import dfs.coordinator.MetadataStore.NodeStatus;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * The coordinator's whole vocabulary. Every method here runs on a pool thread, so all shared
 * state is reached through MetadataStore (locked) or ReplicationManager (concurrent collections).
 * This class has no mutable fields of its own - that is deliberate.
 */
public final class CoordinatorHandler implements RequestHandler {

    private final MetadataStore meta;
    private final ReplicationManager replication;
    private final Log log = new Log("coordinator");

    public CoordinatorHandler(MetadataStore meta, ReplicationManager replication) {
        this.meta = meta;
        this.replication = replication;
    }

    @Override
    public void handle(String line, Connection conn) throws IOException {
        String[] t = line.trim().split("\\s+");
        if (t.length == 0 || t[0].isEmpty()) {
            return; // blank line, e.g. someone leaning on Enter in telnet
        }
        switch (t[0].toUpperCase()) {
            case "PING" -> conn.writeLine(Protocol.OK + " PONG");
            case "CREATE" -> create(t, conn);
            case "COMMIT" -> commit(t, conn);
            case "COMPLETE" -> complete(t, conn);
            case "LOOKUP" -> lookup(t, conn);
            case "LIST" -> list(conn);
            case "NODES" -> nodes(conn);
            case "HEARTBEAT" -> heartbeat(t, conn);
            case "REPLICATED" -> replicated(t, conn);
            default -> throw new ProtocolException("unknown command " + t[0]);
        }
    }

    /**
     * CREATE filename size
     *
     * Invents the chunk ids, records the file's shape, and hands back a placement plan. The plan
     * is only a suggestion - nothing goes in the replicas table until the client comes back with
     * COMMIT to say the bytes really landed.
     */
    private void create(String[] t, Connection conn) throws IOException {
        require(t.length == 3, "usage: CREATE <filename> <size>");
        String filename = t[1];
        long size = parseLong(t[2], "size");
        require(size >= 0, "size must not be negative");

        List<NodeInfo> alive = meta.aliveNodes();
        if (alive.size() < Protocol.REPLICATION_FACTOR) {
            throw new ProtocolException("need " + Protocol.REPLICATION_FACTOR
                    + " live nodes, have " + alive.size());
        }

        int chunkCount = (int) ((size + Protocol.CHUNK_SIZE - 1) / Protocol.CHUNK_SIZE);
        List<String> chunkIds = new ArrayList<>();
        for (int i = 0; i < chunkCount; i++) {
            chunkIds.add(UUID.randomUUID().toString());
        }
        meta.createFile(filename, size, chunkIds);

        conn.writeLine(Protocol.OK + " " + chunkCount);
        for (int i = 0; i < chunkCount; i++) {
            StringBuilder sb = new StringBuilder().append(i).append(' ').append(chunkIds.get(i));
            for (int r = 0; r < Protocol.REPLICATION_FACTOR; r++) {
                // Rotate the starting node per chunk so a multi-chunk file spreads across the
                // cluster instead of piling every chunk onto the same three nodes.
                sb.append(' ').append(alive.get((i + r) % alive.size()).token());
            }
            conn.writeLine(sb.toString());
        }
        log.info("CREATE %s  size=%d  chunks=%d", filename, size, chunkCount);
    }

    /** COMMIT chunkId nodeId,nodeId,nodeId - the client confirming what actually landed. */
    private void commit(String[] t, Connection conn) throws IOException {
        require(t.length == 3, "usage: COMMIT <chunkId> <nodeId,nodeId,...>");
        String chunkId = t[1];
        for (String nodeId : t[2].split(",")) {
            if (!nodeId.isBlank()) {
                meta.addReplica(chunkId, nodeId.trim());
            }
        }
        conn.writeLine(Protocol.OK + " committed");
    }

    private void complete(String[] t, Connection conn) throws IOException {
        require(t.length == 2, "usage: COMPLETE <filename>");
        try {
            meta.markComplete(t[1]);
        } catch (IllegalStateException e) {
            throw new ProtocolException(e.getMessage());
        }
        conn.writeLine(Protocol.OK + " complete");
        log.info("COMPLETE %s", t[1]);
    }

    /** LOOKUP filename -> OK n, then n lines of: index chunkId node@host:port ... */
    private void lookup(String[] t, Connection conn) throws IOException {
        require(t.length == 2, "usage: LOOKUP <filename>");
        String filename = t[1];
        if (!meta.hasCompleteFile(filename)) {
            throw new ProtocolException("no such file " + filename);
        }
        List<ChunkLocation> chunks = meta.lookup(filename);
        conn.writeLine(Protocol.OK + " " + chunks.size());
        for (ChunkLocation chunk : chunks) {
            StringBuilder sb = new StringBuilder()
                    .append(chunk.index()).append(' ').append(chunk.chunkId());
            for (NodeInfo node : chunk.aliveNodes()) {
                sb.append(' ').append(node.token());
            }
            conn.writeLine(sb.toString()); // a line with no nodes means "currently unreachable"
        }
    }

    private void list(Connection conn) throws IOException {
        List<FileInfo> files = meta.listFiles();
        conn.writeLine(Protocol.OK + " " + files.size());
        for (FileInfo file : files) {
            conn.writeLine(file.filename() + " " + file.size());
        }
    }

    private void nodes(Connection conn) throws IOException {
        List<NodeStatus> nodes = meta.allNodes();
        long now = System.currentTimeMillis();
        conn.writeLine(Protocol.OK + " " + nodes.size());
        for (NodeStatus node : nodes) {
            conn.writeLine(node.nodeId() + " " + node.host() + ":" + node.port() + " "
                    + (node.alive() ? "ALIVE" : "DEAD") + " " + (now - node.lastSeen()) + "ms");
        }
    }

    private void heartbeat(String[] t, Connection conn) throws IOException {
        require(t.length == 4, "usage: HEARTBEAT <nodeId> <host> <port>");
        HeartbeatResult result = meta.heartbeat(t[1], t[2], (int) parseLong(t[3], "port"));
        if (result == HeartbeatResult.NEW) {
            log.info("node %s JOINED at %s:%s", t[1], t[2], t[3]);
        } else if (result == HeartbeatResult.RESURRECTED) {
            // Nothing special to do: it heartbeats, so it is alive again. Its old chunks are still
            // listed in the replicas table, so it immediately counts towards replication again.
            log.info("node %s BACK (was marked dead)", t[1]);
        }
        conn.writeLine(Protocol.OK);
    }

    /** REPLICATED chunkId nodeId - a repair finished and the target now holds the chunk. */
    private void replicated(String[] t, Connection conn) throws IOException {
        require(t.length == 3, "usage: REPLICATED <chunkId> <nodeId>");
        meta.addReplica(t[1], t[2]);
        replication.repairFinished(t[1], t[2]);
        conn.writeLine(Protocol.OK);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new ProtocolException(message);
        }
    }

    private static long parseLong(String value, String what) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new ProtocolException("bad " + what + ": " + value);
        }
    }
}