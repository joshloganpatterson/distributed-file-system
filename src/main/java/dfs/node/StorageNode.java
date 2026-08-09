package dfs.node;

import dfs.common.Config;
import dfs.common.Log;
import dfs.common.ThreadedServer;

import java.nio.file.Path;

/**
 * One program, three processes, different config. There is nothing special about "node 1".
 */
public final class StorageNode {

    public static void main(String[] args) throws Exception {
        Config config = Config.fromArgs(args);
        String nodeId = config.get("node.id");
        int port = config.getInt("node.port", 9001);
        // The address the node tells the coordinator to hand out to clients. Separate from the
        // bind port because on a real network "where I listen" and "where others reach me" differ.
        String advertisedHost = config.get("node.host", "127.0.0.1");
        Path directory = Path.of(config.get("node.dir", "data/" + nodeId));
        String coordinatorHost = config.get("coordinator.host", "127.0.0.1");
        int coordinatorPort = config.getInt("coordinator.port", 9000);
        int poolSize = config.getInt("node.pool", 16);

        Log log = new Log(nodeId);

        ChunkStore store = new ChunkStore(directory);
        NodeHandler handler = new NodeHandler(nodeId, store, coordinatorHost, coordinatorPort);
        ThreadedServer server = new ThreadedServer(nodeId, port, poolSize, handler);
        HeartbeatSender heartbeat = new HeartbeatSender(nodeId, advertisedHost, port,
                coordinatorHost, coordinatorPort);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            heartbeat.stop();
            server.stop();
            handler.shutdown();
        }));

        server.start();
        heartbeat.start();
        log.info("storage node up - dir=%s, holding %d chunks, coordinator=%s:%d",
                directory, store.count(), coordinatorHost, coordinatorPort);
    }
}