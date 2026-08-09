package dfs.coordinator;

import dfs.common.Connection;
import dfs.common.Log;
import dfs.common.Protocol;
import dfs.coordinator.MetadataStore.RepairTask;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Self-healing. Every few seconds: find chunks with fewer than three live copies, and tell a node
 * that has one to send it to a node that does not.
 *
 * The coordinator never touches the bytes. It issues an instruction and waits to be told the
 * result - exactly as it does for uploads.
 */
public final class ReplicationManager {

    private final MetadataStore meta;
    private final Log log = new Log("repair");

    /**
     * Chunks with a repair already ordered, and when we ordered it.
     *
     * Without this, the scan three seconds from now would see the same chunk still short a copy
     * (the transfer has not finished) and order a second repair, then a third. This is transient
     * belief, not truth, so it lives in memory and not in SQLite.
     */
    private final Map<String, Long> inFlight = new ConcurrentHashMap<>();

    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "repair");
                thread.setDaemon(true);
                return thread;
            });

    public ReplicationManager(MetadataStore meta) {
        this.meta = meta;
    }

    public void start() {
        timer.scheduleAtFixedRate(this::scan, Protocol.REPAIR_SCAN_INTERVAL_MS,
                Protocol.REPAIR_SCAN_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("scanning every %dms for chunks below %d copies",
                Protocol.REPAIR_SCAN_INTERVAL_MS, Protocol.REPLICATION_FACTOR);
    }

    private void scan() {
        try {
            expireStaleRepairs();
            List<RepairTask> tasks = meta.findRepairs(Protocol.REPLICATION_FACTOR);
            for (RepairTask task : tasks) {
                // putIfAbsent is the whole guard: only the first caller for a chunk gets null back.
                if (inFlight.putIfAbsent(task.chunkId(), System.currentTimeMillis()) != null) {
                    continue;
                }
                order(task);
            }
        } catch (RuntimeException e) {
            log.warn("repair scan failed: %s", e); // never let the scheduled task die
        }
    }

    /**
     * Blocking network call on the scan thread. Fine for a handful of chunks; with thousands this
     * would need its own pool so one unresponsive node cannot stall every other repair.
     */
    private void order(RepairTask task) {
        String chunkId = task.chunkId();
        try (Connection conn = Connection.open(task.source().host(), task.source().port())) {
            conn.writeLine("REPLICATE " + chunkId + " " + task.target().nodeId()
                    + " " + task.target().host() + " " + task.target().port());
            String response = conn.readLine();
            if (response == null || !response.startsWith(Protocol.OK)) {
                inFlight.remove(chunkId);
                log.warn("chunk %s: source %s refused: %s",
                        MetadataStore.shortId(chunkId), task.source().nodeId(), response);
                return;
            }
            log.info("chunk %s: repairing %s -> %s", MetadataStore.shortId(chunkId),
                    task.source().nodeId(), task.target().nodeId());
        } catch (IOException e) {
            inFlight.remove(chunkId); // let the next scan try a different source
            log.warn("chunk %s: could not reach source %s (%s)",
                    MetadataStore.shortId(chunkId), task.source().nodeId(), e.getMessage());
        }
    }

    /** Called when a node reports REPLICATED. */
    public void repairFinished(String chunkId, String nodeId) {
        if (inFlight.remove(chunkId) != null) {
            log.info("chunk %s: now on %s, back to %d copies",
                    MetadataStore.shortId(chunkId), nodeId, Protocol.REPLICATION_FACTOR);
        }
    }

    /** A repair that never reported back would otherwise block that chunk from ever being retried. */
    private void expireStaleRepairs() {
        long cutoff = System.currentTimeMillis() - Protocol.REPAIR_TIMEOUT_MS;
        for (Iterator<Map.Entry<String, Long>> it = inFlight.entrySet().iterator(); it.hasNext(); ) {
            Map.Entry<String, Long> entry = it.next();
            if (entry.getValue() < cutoff) {
                log.warn("chunk %s: repair timed out, will retry", MetadataStore.shortId(entry.getKey()));
                it.remove();
            }
        }
    }

    public void stop() {
        timer.shutdownNow();
    }
}