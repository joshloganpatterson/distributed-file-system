package dfs.common;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * One socket, one owner, all framing in one place.
 *
 * TCP gives us an ordered byte stream and nothing else - it has no concept of a "message".
 * So we frame two ways: text control messages end at '\n', binary payloads are preceded by
 * their length. Both live here so no other class has to think about it.
 *
 * Note there is exactly ONE stream object per direction. Wrapping the socket a second time
 * (e.g. a BufferedReader for lines) would let that reader buffer bytes belonging to a following
 * binary payload, and those bytes would be silently lost.
 */
public final class Connection implements Closeable {

    public static final int MAX_LINE = 8 * 1024;
    private static final int READ_TIMEOUT_MS = 30_000;
    private static final int CONNECT_TIMEOUT_MS = 5_000;

    private final Socket socket;
    private final String remote;
    private final DataInputStream in;
    private final OutputStream out;

    public Connection(Socket socket) throws IOException {
        this.socket = socket;
        this.remote = String.valueOf(socket.getRemoteSocketAddress());
        // A peer that vanishes without closing is invisible to us; the timeout is the only
        // defence against it pinning a pool thread forever.
        socket.setSoTimeout(READ_TIMEOUT_MS);
        socket.setTcpNoDelay(true);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024));
        this.out = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
    }

    public static Connection open(String host, int port) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
            return new Connection(socket);
        } catch (IOException e) {
            closeQuietly(socket);
            throw e;
        }
    }

    /**
     * Reads one newline-terminated line. Returns null at a clean end of stream (peer hung up
     * between messages), which is the normal way a connection ends.
     *
     * Byte-at-a-time looks slow but reads come from the BufferedInputStream in memory, and
     * control lines are about 50 bytes.
     */
    public String readLine() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(128);
        while (true) {
            int b = in.read();
            if (b == -1) {
                if (buffer.size() == 0) {
                    return null;
                }
                throw new EOFException("stream ended mid-line");
            }
            if (b == '\n') {
                break;
            }
            buffer.write(b);
            // Without this cap, a peer that never sends a newline makes us allocate until we die.
            if (buffer.size() > MAX_LINE) {
                throw new ProtocolException("line longer than " + MAX_LINE + " bytes");
            }
        }
        String line = new String(buffer.toByteArray(), StandardCharsets.US_ASCII);
        return line.endsWith("\r") ? line.substring(0, line.length() - 1) : line; // telnet sends CRLF
    }

    public void writeLine(String line) throws IOException {
        out.write(line.getBytes(StandardCharsets.US_ASCII));
        out.write('\n');
        out.flush(); // forget this and both sides sit waiting for each other forever
    }

    /**
     * Fills dest[off, off+len) completely or throws.
     *
     * Never call in.read(buf) directly: it returns as soon as SOME data has arrived, which for a
     * 4MB chunk is typically about 1460 bytes. That bug shows up much later as a corrupt download.
     */
    public void readFully(byte[] dest, int off, int len) throws IOException {
        in.readFully(dest, off, len);
    }

    public void writeBytes(byte[] src, int off, int len) throws IOException {
        out.write(src, off, len);
        out.flush();
    }

    public String remote() {
        return remote;
    }

    @Override
    public void close() {
        closeQuietly(socket);
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing on the way out; nothing useful to do
        }
    }
}