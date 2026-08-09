package dfs.coordinator;

import dfs.common.Config;
import dfs.common.Log;
import dfs.common.ThreadedServer;

/**
 * Entry point. Wires up three things that run concurrently:
 *   - the request server      (answers clients and nodes)
 *   - the liveness monitor    (notices silence)
 *   - the replication manager (restores missing copies)
 *
 * Holds no file data, ever.
 */
public final class Coordinator {

    public static void main(String[] args) throws Exception {
        Config config = Config.fromArgs(args);
        int port = config.getInt("coordinator.port", 9000);
        String dbPath = config.get("coordinator.db", "data/coordinator.db");
        int poolSize = config.getInt("coordinator.pool", 16);

        Log log = new Log("coordinator");

        MetadataStore meta = new MetadataStore(dbPath);
        ReplicationManager replication = new ReplicationManager(meta);
        ThreadedServer server = new ThreadedServer("coordinator", port, poolSize,
                new CoordinatorHandler(meta, replication));
        LivenessMonitor liveness = new LivenessMonitor(meta);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            replication.stop();
            liveness.stop();
            server.stop();
            meta.close();
        }));

        server.start();
        liveness.start();
        replication.start();
        log.info("coordinator up - try: telnet localhost %d", port);
    }
}