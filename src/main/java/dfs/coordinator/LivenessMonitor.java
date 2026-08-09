package dfs.coordinator;

import dfs.common.Log;
import dfs.common.Protocol;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Failure detection. Heartbeats arrive on the normal request path; this thread is the other half -
 * it notices the ABSENCE of a heartbeat, which no incoming message can ever tell you.
 *
 * A node is declared dead purely because it stopped talking to us. It is never consulted. It may
 * be perfectly healthy behind a broken cable, in which case we are simply wrong, and being
 * occasionally wrong in exactly this way is unavoidable in any distributed system.
 */
public final class LivenessMonitor {

    private static final long TICK_MS = 1_000;

    private final MetadataStore meta;
    private final Log log = new Log("liveness");
    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "liveness");
                thread.setDaemon(true);
                return thread;
            });

    public LivenessMonitor(MetadataStore meta) {
        this.meta = meta;
    }

    public void start() {
        timer.scheduleAtFixedRate(this::tick, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
        log.info("watching (dead after %dms of silence)", Protocol.DEAD_AFTER_MS);
    }

    private void tick() {
        // A task submitted to scheduleAtFixedRate that throws is silently NEVER RUN AGAIN.
        // Catching everything here is not defensive noise, it is load-bearing.
        try {
            List<String> dead = meta.markDeadNodes(System.currentTimeMillis() - Protocol.DEAD_AFTER_MS);
            for (String nodeId : dead) {
                log.warn("node %s DEAD - no heartbeat for %dms", nodeId, Protocol.DEAD_AFTER_MS);
            }
        } catch (RuntimeException e) {
            log.warn("liveness tick failed: %s", e);
        }
    }

    public void stop() {
        timer.shutdownNow();
    }
}