package dfs.node;

import dfs.common.Connection;
import dfs.common.Log;
import dfs.common.Protocol;

import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * "I am alive", every two seconds.
 *
 * A fresh TCP connection each time. Wasteful — a long-lived connection would be cheaper — but a
 * long-lived one needs reconnect logic, and reconnect logic is where heartbeat bugs live. The
 * whole point of a heartbeat is that it fails loudly and recovers trivially.
 */
public final class HeartbeatSender {

    private final String nodeId;
    private final String advertisedHost;
    private final int port;
    private final String coordinatorHost;
    private final int coordinatorPort;
    private final Log log;

    private volatile boolean warned;

    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "heartbeat");
                thread.setDaemon(true);
                return thread;
            });

    public HeartbeatSender(String nodeId, String advertisedHost, int port,
                           String coordinatorHost, int coordinatorPort) {
        this.nodeId = nodeId;
        this.advertisedHost = advertisedHost;
        this.port = port;
        this.coordinatorHost = coordinatorHost;
        this.coordinatorPort = coordinatorPort;
        this.log = new Log(nodeId);
    }

    public void start() {
        timer.scheduleAtFixedRate(this::beat, 0, Protocol.HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void beat() {
        try (Connection conn = Connection.open(coordinatorHost, coordinatorPort)) {
            conn.writeLine("HEARTBEAT " + nodeId + " " + advertisedHost + " " + port);
            conn.readLine();
            if (warned) {
                log.info("coordinator reachable again");
                warned = false;
            }
        } catch (IOException e) {
            if (!warned) {
                // Log once, not every two seconds. Keep beating: the coordinator may come back,
                // and a node that gives up because the coordinator restarted is a node lost forever.
                log.warn("coordinator unreachable (%s) — still beating", e.getMessage());
                warned = true;
            }
        } catch (RuntimeException e) {
            log.warn("heartbeat error: %s", e); // never let the scheduled task die
        }
    }

    public void stop() {
        timer.shutdownNow();
    }
}