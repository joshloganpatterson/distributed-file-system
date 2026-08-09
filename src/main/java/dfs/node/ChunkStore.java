package dfs.node;

import dfs.common.ProtocolException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Chunks are plain files named by chunk id. No index, no database - the filesystem already is a
 * key/value store, and re-implementing one would be work for no benefit.
 */
public final class ChunkStore {

    /** Chunk ids are UUIDs. Validating means a peer cannot send "../../etc/passwd" as an id. */
    private static final Pattern VALID_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private final Path directory;

    public ChunkStore(Path directory) throws IOException {
        Files.createDirectories(directory);
        this.directory = directory;
    }

    public boolean has(String chunkId) {
        return Files.isRegularFile(path(chunkId));
    }

    /**
     * Writes to a temp file and renames. A rename is atomic, so a reader either sees the whole
     * chunk or no chunk - never a half-written one, even if this process is killed mid-write.
     */
    public void write(String chunkId, byte[] data) throws IOException {
        Path temp = directory.resolve(chunkId + ".tmp");
        Files.write(temp, data);
        Files.move(temp, path(chunkId),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    public byte[] read(String chunkId) throws IOException {
        return Files.readAllBytes(path(chunkId));
    }

    public int count() throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return (int) files.filter(p -> !p.toString().endsWith(".tmp")).count();
        }
    }

    private Path path(String chunkId) {
        if (!VALID_ID.matcher(chunkId).matches()) {
            throw new ProtocolException("invalid chunk id");
        }
        return directory.resolve(chunkId);
    }
}