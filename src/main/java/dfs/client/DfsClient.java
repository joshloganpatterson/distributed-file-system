package dfs.client;

import dfs.common.Connection;
import dfs.common.Protocol;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * The command-line client.
 *
 * The important shape: ask the coordinator WHERE, then move bytes directly to and from the
 * storage nodes. File data never passes through the coordinator, so the coordinator's network
 * card is never the ceiling on cluster throughput.
 */
public final class DfsClient {

    /** One line of a CREATE or LOOKUP response. */
    private record ChunkPlan(int index, String chunkId, List<Target> targets) {

        static ChunkPlan parse(String line) {
            String[] t = line.trim().split("\\s+");
            if (t.length < 2) {
                throw new IllegalStateException("malformed plan line: " + line);
            }
            List<Target> targets = new ArrayList<>();
            for (int i = 2; i < t.length; i++) {
                targets.add(Target.parse(t[i]));
            }
            return new ChunkPlan(Integer.parseInt(t[0]), t[1], targets);
        }
    }

    /** A node address in wire form: node-1@127.0.0.1:9001 */
    private record Target(String nodeId, String host, int port) {

        static Target parse(String token) {
            int at = token.indexOf('@');
            int colon = token.lastIndexOf(':');
            if (at < 0 || colon < at) {
                throw new IllegalStateException("malformed node token: " + token);
            }
            return new Target(token.substring(0, at), token.substring(at + 1, colon),
                    Integer.parseInt(token.substring(colon + 1)));
        }

        @Override
        public String toString() {
            return nodeId + " (" + host + ":" + port + ")";
        }
    }

    private final String coordinatorHost;
    private final int coordinatorPort;

    private DfsClient(String host, int port) {
        this.coordinatorHost = host;
        this.coordinatorPort = port;
    }

    public static void main(String[] args) {
        String coordinator = System.getenv().getOrDefault("DFS_COORDINATOR", "127.0.0.1:9000");
        List<String> rest = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--coordinator") && i + 1 < args.length) {
                coordinator = args[++i];
            } else {
                rest.add(args[i]);
            }
        }
        if (rest.isEmpty()) {
            usage();
            System.exit(2);
        }
        String host = coordinator.substring(0, coordinator.lastIndexOf(':'));
        int port = Integer.parseInt(coordinator.substring(coordinator.lastIndexOf(':') + 1));
        DfsClient client = new DfsClient(host, port);

        try {
            switch (rest.get(0)) {
                case "upload" -> {
                    requireArgs(rest, 2, "upload <localPath> [remoteName]");
                    Path local = Path.of(rest.get(1));
                    String remote = rest.size() > 2 ? rest.get(2) : local.getFileName().toString();
                    client.upload(local, remote);
                }
                case "download" -> {
                    requireArgs(rest, 3, "download <remoteName> <localPath>");
                    client.download(rest.get(1), Path.of(rest.get(2)));
                }
                case "list" -> client.list();
                case "nodes" -> client.nodes();
                default -> {
                    usage();
                    System.exit(2);
                }
            }
        } catch (IOException | RuntimeException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(1);
        }
    }

    // ---------------------------------------------------------------- upload

    private void upload(Path local, String remoteName) throws IOException {
        long size = Files.size(local);

        List<ChunkPlan> plan;
        try (Connection coordinator = open()) {
            coordinator.writeLine("CREATE " + remoteName + " " + size);
            int chunkCount = expectCount(coordinator.readLine());
            plan = new ArrayList<>(chunkCount);
            for (int i = 0; i < chunkCount; i++) {
                plan.add(ChunkPlan.parse(readOrFail(coordinator)));
            }
        }
        System.out.printf("uploading %s (%d bytes) as %d chunk(s)%n", local, size, plan.size());

        try (InputStream in = Files.newInputStream(local)) {
            byte[] buffer = new byte[Protocol.CHUNK_SIZE];
            for (ChunkPlan chunk : plan) {
                int length = fill(in, buffer); // the last chunk is normally short
                List<String> stored = new ArrayList<>();
                // Sequential: A, then B, then C. Slower than parallel, but the failure story is
                // trivial — if any PUT throws, the upload stops and the file is never completed.
                for (Target target : chunk.targets()) {
                    put(target, chunk.chunkId(), buffer, length);
                    stored.add(target.nodeId());
                }
                commit(chunk.chunkId(), stored);
                System.out.printf("  chunk %d/%d  %d bytes -> %s%n",
                        chunk.index() + 1, plan.size(), length, String.join(", ", stored));
            }
        }

        try (Connection coordinator = open()) {
            coordinator.writeLine("COMPLETE " + remoteName);
            expectOk(coordinator.readLine());
        }
        System.out.println("done: " + remoteName);
    }

    private void put(Target target, String chunkId, byte[] data, int length) throws IOException {
        try (Connection conn = Connection.open(target.host(), target.port())) {
            conn.writeLine("PUT " + chunkId + " " + length);
            conn.writeBytes(data, 0, length);
            expectOk(conn.readLine());
        } catch (IOException e) {
            throw new IOException("failed to store chunk on " + target + ": " + e.getMessage(), e);
        }
    }

    private void commit(String chunkId, List<String> nodeIds) throws IOException {
        try (Connection coordinator = open()) {
            coordinator.writeLine("COMMIT " + chunkId + " " + String.join(",", nodeIds));
            expectOk(coordinator.readLine());
        }
    }

    // ---------------------------------------------------------------- download

    private void download(String remoteName, Path local) throws IOException {
        List<ChunkPlan> plan;
        try (Connection coordinator = open()) {
            coordinator.writeLine("LOOKUP " + remoteName);
            int chunkCount = expectCount(coordinator.readLine());
            plan = new ArrayList<>(chunkCount);
            for (int i = 0; i < chunkCount; i++) {
                plan.add(ChunkPlan.parse(readOrFail(coordinator)));
            }
        }

        try (OutputStream out = Files.newOutputStream(local)) {
            for (ChunkPlan chunk : plan) {
                if (chunk.targets().isEmpty()) {
                    throw new IOException("chunk " + chunk.index() + " has no reachable replica");
                }
                byte[] data = null;
                // Three copies means three chances. This loop IS the read-path fault tolerance.
                for (Target target : chunk.targets()) {
                    data = tryGet(target, chunk.chunkId());
                    if (data != null) {
                        break;
                    }
                    System.err.printf("  chunk %d: %s unavailable, trying next replica%n",
                            chunk.index(), target);
                }
                if (data == null) {
                    throw new IOException("chunk " + chunk.index() + ": every replica failed");
                }
                out.write(data); // chunks arrive in index order, so plain append reassembles the file
            }
        }
        System.out.printf("downloaded %s -> %s (%d bytes)%n", remoteName, local, Files.size(local));
    }

    /** Returns null if this replica can't serve the chunk, so the caller can try another. */
    private byte[] tryGet(Target target, String chunkId) {
        try (Connection conn = Connection.open(target.host(), target.port())) {
            conn.writeLine("GET " + chunkId);
            String response = conn.readLine();
            if (response == null || !response.startsWith(Protocol.OK + " ")) {
                return null;
            }
            int length = Integer.parseInt(response.substring(3).trim());
            byte[] data = new byte[length];
            conn.readFully(data, 0, length);
            return data;
        } catch (IOException | RuntimeException e) {
            return null; // node is down, refusing, or mid-restart — not fatal, we have other copies
        }
    }

    // ---------------------------------------------------------------- list / nodes

    private void list() throws IOException {
        try (Connection coordinator = open()) {
            coordinator.writeLine("LIST");
            int count = expectCount(coordinator.readLine());
            if (count == 0) {
                System.out.println("(no files)");
            }
            for (int i = 0; i < count; i++) {
                String[] t = readOrFail(coordinator).split("\\s+");
                System.out.printf("%-30s %12s bytes%n", t[0], t[1]);
            }
        }
    }

    private void nodes() throws IOException {
        try (Connection coordinator = open()) {
            coordinator.writeLine("NODES");
            int count = expectCount(coordinator.readLine());
            for (int i = 0; i < count; i++) {
                System.out.println("  " + readOrFail(coordinator));
            }
        }
    }

    // ---------------------------------------------------------------- helpers

    private Connection open() throws IOException {
        return Connection.open(coordinatorHost, coordinatorPort);
    }

    /** Reads exactly buffer.length bytes unless the stream ends first. Returns how many it got. */
    private static int fill(InputStream in, byte[] buffer) throws IOException {
        int total = 0;
        while (total < buffer.length) {
            int read = in.read(buffer, total, buffer.length - total);
            if (read == -1) {
                break;
            }
            total += read;
        }
        return total;
    }

    private static String readOrFail(Connection conn) throws IOException {
        String line = conn.readLine();
        if (line == null) {
            throw new IOException("coordinator closed the connection early");
        }
        return line;
    }

    private static String expectOk(String response) throws IOException {
        if (response == null || !response.startsWith(Protocol.OK)) {
            throw new IOException("server said: " + response);
        }
        return response;
    }

    private static int expectCount(String response) throws IOException {
        String[] t = expectOk(response).split("\\s+");
        if (t.length < 2) {
            throw new IOException("expected a count, got: " + response);
        }
        return Integer.parseInt(t[1]);
    }

    private static void requireArgs(List<String> args, int needed, String usage) {
        if (args.size() < needed) {
            throw new IllegalArgumentException("usage: dfs " + usage);
        }
    }

    private static void usage() {
        System.out.println("""
                usage: dfs [--coordinator host:port] <command>

                  upload   <localPath> [remoteName]
                  download <remoteName> <localPath>
                  list
                  nodes

                coordinator defaults to $DFS_COORDINATOR or 127.0.0.1:9000""");
    }
}