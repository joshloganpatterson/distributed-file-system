package dfs.coordinator;

import dfs.common.Log;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Every piece of metadata in the system lives here.
 *
 * Design decision worth defending in an interview: ONE JDBC connection, and every public method
 * is synchronized. That serialises all metadata access. It is a bottleneck in principle and
 * irrelevant in practice - these queries take microseconds and there are three nodes - and in
 * exchange it removes an entire category of race condition. Correctness bought cheaply.
 *
 * These tables record what the coordinator has been TOLD, which is not the same as what is true
 * in the universe. A node marked dead may be perfectly healthy behind a broken cable.
 */
public final class MetadataStore implements AutoCloseable {

    /** A storage node's identity and address. */
    public record NodeInfo(String nodeId, String host, int port) {
        /** Wire form: node-1@127.0.0.1:9001 */
        public String token() {
            return nodeId + "@" + host + ":" + port;
        }
    }

    /** One chunk of a file, plus the live nodes currently believed to hold it. */
    public record ChunkLocation(int index, String chunkId, List<NodeInfo> aliveNodes) {
    }

    public record FileInfo(String filename, long size) {
    }

    /** "Copy this chunk from source to target." */
    public record RepairTask(String chunkId, NodeInfo source, NodeInfo target) {
    }

    public record NodeStatus(String nodeId, String host, int port, boolean alive, long lastSeen) {
    }

    public enum HeartbeatResult { NEW, RESURRECTED, NORMAL }

    private static final String[] SCHEMA = {
            "CREATE TABLE IF NOT EXISTS files ("
                    + "filename TEXT PRIMARY KEY,"
                    + "size     INTEGER NOT NULL,"
                    + "complete INTEGER NOT NULL DEFAULT 0)",
            "CREATE TABLE IF NOT EXISTS chunks ("
                    + "chunk_id    TEXT PRIMARY KEY,"
                    + "filename    TEXT NOT NULL,"
                    + "chunk_index INTEGER NOT NULL,"
                    + "UNIQUE (filename, chunk_index))",
            "CREATE TABLE IF NOT EXISTS replicas ("
                    + "chunk_id TEXT NOT NULL,"
                    + "node_id  TEXT NOT NULL,"
                    + "PRIMARY KEY (chunk_id, node_id))",
            "CREATE TABLE IF NOT EXISTS nodes ("
                    + "node_id   TEXT PRIMARY KEY,"
                    + "host      TEXT NOT NULL,"
                    + "port      INTEGER NOT NULL,"
                    + "last_seen INTEGER NOT NULL,"
                    + "alive     INTEGER NOT NULL DEFAULT 1)"
    };

    private final Log log = new Log("meta");
    private final Connection db;

    public MetadataStore(String path) throws SQLException {
        db = DriverManager.getConnection("jdbc:sqlite:" + path);
        try (Statement statement = db.createStatement()) {
            for (String ddl : SCHEMA) {
                statement.executeUpdate(ddl);
            }
        }
        log.info("metadata store ready at %s", path);
    }

    // ---------------------------------------------------------------- nodes

    public synchronized HeartbeatResult heartbeat(String nodeId, String host, int port) {
        try {
            HeartbeatResult result = HeartbeatResult.NEW;
            try (PreparedStatement ps = db.prepareStatement("SELECT alive FROM nodes WHERE node_id = ?")) {
                ps.setString(1, nodeId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        result = rs.getInt(1) == 1 ? HeartbeatResult.NORMAL : HeartbeatResult.RESURRECTED;
                    }
                }
            }
            try (PreparedStatement ps = db.prepareStatement(
                    "INSERT INTO nodes (node_id, host, port, last_seen, alive) VALUES (?, ?, ?, ?, 1) "
                            + "ON CONFLICT(node_id) DO UPDATE SET host = excluded.host, "
                            + "port = excluded.port, last_seen = excluded.last_seen, alive = 1")) {
                ps.setString(1, nodeId);
                ps.setString(2, host);
                ps.setInt(3, port);
                ps.setLong(4, System.currentTimeMillis());
                ps.executeUpdate();
            }
            return result;
        } catch (SQLException e) {
            throw new IllegalStateException("heartbeat failed for " + nodeId, e);
        }
    }

    /** Marks every alive node whose last heartbeat predates the cutoff as dead. Returns their ids. */
    public synchronized List<String> markDeadNodes(long cutoffMillis) {
        List<String> newlyDead = new ArrayList<>();
        try {
            try (PreparedStatement ps = db.prepareStatement(
                    "SELECT node_id FROM nodes WHERE alive = 1 AND last_seen < ?")) {
                ps.setLong(1, cutoffMillis);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        newlyDead.add(rs.getString(1));
                    }
                }
            }
            if (!newlyDead.isEmpty()) {
                try (PreparedStatement ps = db.prepareStatement(
                        "UPDATE nodes SET alive = 0 WHERE node_id = ?")) {
                    for (String nodeId : newlyDead) {
                        ps.setString(1, nodeId);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            }
            return newlyDead;
        } catch (SQLException e) {
            throw new IllegalStateException("failed to mark dead nodes", e);
        }
    }

    public synchronized List<NodeInfo> aliveNodes() {
        List<NodeInfo> nodes = new ArrayList<>();
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT node_id, host, port FROM nodes WHERE alive = 1 ORDER BY node_id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                nodes.add(new NodeInfo(rs.getString(1), rs.getString(2), rs.getInt(3)));
            }
            return nodes;
        } catch (SQLException e) {
            throw new IllegalStateException("failed to list alive nodes", e);
        }
    }

    /** For the NODES command - handy during the demo. */
    public synchronized List<NodeStatus> allNodes() {
        List<NodeStatus> nodes = new ArrayList<>();
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT node_id, host, port, alive, last_seen FROM nodes ORDER BY node_id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                nodes.add(new NodeStatus(rs.getString(1), rs.getString(2), rs.getInt(3),
                        rs.getInt(4) == 1, rs.getLong(5)));
            }
            return nodes;
        } catch (SQLException e) {
            throw new IllegalStateException("failed to list nodes", e);
        }
    }

    // ---------------------------------------------------------------- files and chunks

    /**
     * Records the plan for a new file: the chunk ids and their order. No replicas yet - those are
     * only written once the client confirms the bytes actually landed. Metadata should describe
     * reality, not intentions.
     *
     * Re-uploading a filename replaces the old metadata (last writer wins). The old chunk FILES
     * are left on disk as garbage - see the README's known limitations.
     */
    public synchronized void createFile(String filename, long size, List<String> chunkIds) {
        try {
            db.setAutoCommit(false);
            try {
                try (PreparedStatement ps = db.prepareStatement(
                        "DELETE FROM replicas WHERE chunk_id IN "
                                + "(SELECT chunk_id FROM chunks WHERE filename = ?)")) {
                    ps.setString(1, filename);
                    ps.executeUpdate();
                }
                String[] deletes = {"DELETE FROM chunks WHERE filename = ?",
                        "DELETE FROM files WHERE filename = ?"};
                for (String sql : deletes) {
                    try (PreparedStatement ps = db.prepareStatement(sql)) {
                        ps.setString(1, filename);
                        ps.executeUpdate();
                    }
                }
                try (PreparedStatement ps = db.prepareStatement(
                        "INSERT INTO files (filename, size, complete) VALUES (?, ?, 0)")) {
                    ps.setString(1, filename);
                    ps.setLong(2, size);
                    ps.executeUpdate();
                }
                try (PreparedStatement ps = db.prepareStatement(
                        "INSERT INTO chunks (chunk_id, filename, chunk_index) VALUES (?, ?, ?)")) {
                    for (int i = 0; i < chunkIds.size(); i++) {
                        ps.setString(1, chunkIds.get(i));
                        ps.setString(2, filename);
                        ps.setInt(3, i);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
                db.commit();
            } catch (SQLException e) {
                db.rollback();
                throw e;
            } finally {
                db.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("failed to create file " + filename, e);
        }
    }

    public synchronized void addReplica(String chunkId, String nodeId) {
        try (PreparedStatement ps = db.prepareStatement(
                "INSERT OR IGNORE INTO replicas (chunk_id, node_id) VALUES (?, ?)")) {
            ps.setString(1, chunkId);
            ps.setString(2, nodeId);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("failed to record replica " + chunkId + "@" + nodeId, e);
        }
    }

    public synchronized void markComplete(String filename) {
        try (PreparedStatement ps = db.prepareStatement(
                "UPDATE files SET complete = 1 WHERE filename = ?")) {
            ps.setString(1, filename);
            if (ps.executeUpdate() == 0) {
                throw new IllegalStateException("no such file: " + filename);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("failed to complete " + filename, e);
        }
    }

    public synchronized boolean hasCompleteFile(String filename) {
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT 1 FROM files WHERE filename = ? AND complete = 1")) {
            ps.setString(1, filename);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("lookup failed for " + filename, e);
        }
    }

    /**
     * Chunks in order, each with the ALIVE nodes holding it. A chunk with an empty node list is
     * currently unreachable - the client reports that rather than hanging.
     */
    public synchronized List<ChunkLocation> lookup(String filename) {
        List<ChunkLocation> result = new ArrayList<>();
        try {
            List<String> chunkIds = new ArrayList<>();
            List<Integer> indexes = new ArrayList<>();
            try (PreparedStatement ps = db.prepareStatement(
                    "SELECT chunk_index, chunk_id FROM chunks WHERE filename = ? ORDER BY chunk_index")) {
                ps.setString(1, filename);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        indexes.add(rs.getInt(1));
                        chunkIds.add(rs.getString(2));
                    }
                }
            }
            // N+1 queries. Fine at this scale, and much easier to read than one clever join.
            try (PreparedStatement ps = db.prepareStatement(
                    "SELECT n.node_id, n.host, n.port FROM replicas r "
                            + "JOIN nodes n ON n.node_id = r.node_id "
                            + "WHERE r.chunk_id = ? AND n.alive = 1 ORDER BY n.node_id")) {
                for (int i = 0; i < chunkIds.size(); i++) {
                    ps.setString(1, chunkIds.get(i));
                    List<NodeInfo> holders = new ArrayList<>();
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            holders.add(new NodeInfo(rs.getString(1), rs.getString(2), rs.getInt(3)));
                        }
                    }
                    result.add(new ChunkLocation(indexes.get(i), chunkIds.get(i), holders));
                }
            }
            return result;
        } catch (SQLException e) {
            throw new IllegalStateException("lookup failed for " + filename, e);
        }
    }

    public synchronized List<FileInfo> listFiles() {
        List<FileInfo> files = new ArrayList<>();
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT filename, size FROM files WHERE complete = 1 ORDER BY filename");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                files.add(new FileInfo(rs.getString(1), rs.getLong(2)));
            }
            return files;
        } catch (SQLException e) {
            throw new IllegalStateException("failed to list files", e);
        }
    }

    // ---------------------------------------------------------------- repair

    /**
     * Finds chunks with fewer than replicationFactor live copies and pairs each with a source
     * that has it and a target that does not.
     *
     * Done in Java rather than one large SQL statement on purpose - the set logic is the
     * interesting part and it should be readable.
     */
    public synchronized List<RepairTask> findRepairs(int replicationFactor) {
        List<NodeInfo> alive = aliveNodes();
        Map<String, NodeInfo> aliveById = new LinkedHashMap<>();
        for (NodeInfo node : alive) {
            aliveById.put(node.nodeId(), node);
        }

        // chunk -> every node believed to hold it, alive or not. Dead holders still count as
        // "already has it", so a dead node is never picked as a repair target.
        Map<String, Set<String>> holdersByChunk = new LinkedHashMap<>();
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT r.chunk_id, r.node_id FROM replicas r "
                        + "JOIN chunks c ON c.chunk_id = r.chunk_id "
                        + "JOIN files  f ON f.filename = c.filename AND f.complete = 1 "
                        + "ORDER BY r.chunk_id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                holdersByChunk.computeIfAbsent(rs.getString(1), k -> new LinkedHashSet<>())
                        .add(rs.getString(2));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("failed to scan replicas", e);
        }

        List<RepairTask> tasks = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : holdersByChunk.entrySet()) {
            String chunkId = entry.getKey();
            Set<String> holders = entry.getValue();

            List<NodeInfo> aliveHolders = new ArrayList<>();
            for (String nodeId : holders) {
                NodeInfo node = aliveById.get(nodeId);
                if (node != null) {
                    aliveHolders.add(node);
                }
            }
            if (aliveHolders.isEmpty()) {
                log.warn("chunk %s has NO live replicas - data is unreachable", shortId(chunkId));
                continue; // nothing to copy from; nothing we can do
            }
            if (aliveHolders.size() >= replicationFactor) {
                continue;
            }
            NodeInfo target = null;
            for (NodeInfo candidate : alive) {
                if (!holders.contains(candidate.nodeId())) {
                    target = candidate;
                    break;
                }
            }
            if (target == null) {
                continue; // not enough distinct nodes in the cluster to add another copy
            }
            tasks.add(new RepairTask(chunkId, aliveHolders.get(0), target));
        }
        return tasks;
    }

    static String shortId(String chunkId) {
        return chunkId.length() > 8 ? chunkId.substring(0, 8) : chunkId;
    }

    @Override
    public synchronized void close() {
        try {
            db.close();
        } catch (SQLException ignored) {
            // shutting down
        }
    }
}