package fi.hsl.transitdata.monitoring.mqtt;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Forwards a fixed local port to the broker, so that a test can cut the network in between */
class TcpProxy implements Closeable {

    private final int port;
    private final String targetHost;
    private final int targetPort;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private ServerSocket server;

    TcpProxy(String targetHost, int targetPort) throws IOException {
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        try (var socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            this.port = socket.getLocalPort();
        }
    }

    String address() {
        return "tcp://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + port;
    }

    void open() throws IOException {
        var newServer = new ServerSocket();
        newServer.setReuseAddress(true);
        newServer.bind(new java.net.InetSocketAddress(InetAddress.getLoopbackAddress(), port));
        server = newServer;
        Thread.ofVirtual().start(() -> accept(newServer));
    }

    /** Stops listening and drops the open connections */
    @Override
    public void close() throws IOException {
        if (server != null) {
            server.close();
        }
        for (var socket : sockets) {
            socket.close();
        }
        sockets.clear();
    }

    private void accept(ServerSocket acceptingServer) {
        while (!acceptingServer.isClosed()) {
            try {
                var client = acceptingServer.accept();
                var target = new Socket(targetHost, targetPort);
                sockets.add(client);
                sockets.add(target);
                Thread.ofVirtual().start(() -> copy(client, target));
                Thread.ofVirtual().start(() -> copy(target, client));
            } catch (IOException e) {
                if (!acceptingServer.isClosed()) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    private static void copy(Socket from, Socket to) {
        try (from; to) {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (IOException e) {
            // The connection was closed
        }
    }
}
