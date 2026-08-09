package dfs.common;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Accept loop plus a thread pool. Both the coordinator and the storage nodes are this class with
 * a different RequestHandler.
 *
 * Socket ownership rule: every accepted socket is owned by exactly one pool task and closed in
 * exactly one place (the try-with-resources below). That single rule is the whole leak story.
 */
public final class ThreadedServer {

    private final String name;
    private final int port;
    private final int poolSize;
    private final RequestHandler handler;
    private final Log log;

    private volatile boolean running;
    private ServerSocket serverSocket;
    private ExecutorService pool;

    public ThreadedServer(String name, int port, int poolSize, RequestHandler handler) {
        this.name = name;
        this.port = port;
        this.poolSize = poolSize;
        this.handler = handler;
        this.log = new Log(name);
    }

    public void start() throws IOException {
        serverSocket = new ServerSocket(port);
        // Fixed, not cached: a burst of connections should queue, not spawn unbounded threads.
        pool = Executors.newFixedThreadPool(poolSize);
        running = true;
        new Thread(this::acceptLoop, name + "-accept").start();
        log.info("listening on port %d (pool=%d)", port, poolSize);
    }

    private void acceptLoop() {
        while (running) {
            Socket socket;
            try {
                socket = serverSocket.accept();
            } catch (IOException e) {
                if (running) {
                    log.warn("accept failed: %s", e.getMessage());
                }
                continue; // if stop() closed the socket, running is false and the loop exits
            }
            try {
                pool.execute(() -> serve(socket));
            } catch (RejectedExecutionException e) {
                closeQuietly(socket);
            }
        }
    }

    private void serve(Socket socket) {
        Connection connection;
        try {
            connection = new Connection(socket);
        } catch (IOException e) {
            closeQuietly(socket); // constructor failed, so nobody owns this socket yet
            return;
        }

        try (Connection conn = connection) {
            String line;
            while ((line = conn.readLine()) != null) {
                try {
                    handler.handle(line, conn);
                } catch (ProtocolException e) {
                    // Bad command, but the stream is still in sync - answer and carry on.
                    conn.writeLine(Protocol.ERR + " " + e.getMessage());
                }
            }
        } catch (SocketTimeoutException e) {
            log.info("closing idle connection %s", connection.remote());
        } catch (IOException e) {
            // Peer went away, or the stream desynced. Either way this connection is finished.
        }
    }

    public void stop() {
        running = false;
        if (serverSocket != null) {
            try {
                serverSocket.close(); // unblocks accept()
            } catch (IOException ignored) {
                // shutting down
            }
        }
        if (pool != null) {
            pool.shutdownNow();
            try {
                pool.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("stopped");
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // nothing useful to do
        }
    }
}