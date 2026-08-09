package dfs.common;

/** Constants that all three programs must agree on. */
public final class Protocol {

    private Protocol() {
    }

    public static final int CHUNK_SIZE = 4 * 1024 * 1024;
    public static final int REPLICATION_FACTOR = 3;

    public static final long HEARTBEAT_INTERVAL_MS = 2_000;
    public static final int MISSED_HEARTBEATS_UNTIL_DEAD = 3;
    public static final long DEAD_AFTER_MS = HEARTBEAT_INTERVAL_MS * MISSED_HEARTBEATS_UNTIL_DEAD;

    /** How often the coordinator looks for under-replicated chunks. */
    public static final long REPAIR_SCAN_INTERVAL_MS = 3_000;
    /** If a repair has not reported back in this long, assume it failed and allow a retry. */
    public static final long REPAIR_TIMEOUT_MS = 60_000;

    public static final String OK = "OK";
    public static final String ERR = "ERR";
}