import java.net.Socket;
import java.net.SocketTimeoutException;

public final class StreamLifetimeCheck {
    private static Socket open(int port) throws Exception {
        var socket = new Socket("127.0.0.1", port);
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(2000);
        return socket;
    }

    private static void send(Socket socket, int b) throws Exception {
        socket.getOutputStream().write(b);
    }

    private static int read(Socket socket) throws Exception {
        return socket.getInputStream().read();
    }

    private static void expect(Socket socket, int value) throws Exception {
        int actual = read(socket);
        if (actual != value) throw new AssertionError("expected " + value + ", got " + actual);
    }

    private static void silent(Socket socket) throws Exception {
        socket.setSoTimeout(120);
        try {
            throw new AssertionError("unexpected byte " + read(socket));
        } catch (SocketTimeoutException expected) {
            // This must stay open without releasing another connection's reply.
        } finally {
            socket.setSoTimeout(2000);
        }
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        try (Socket first = open(port); Socket control = open(port)) {
            first.getOutputStream().write(new byte[]{'D', 'E'});
            silent(first);
            send(control, 'P');
            expect(control, 'P');
            send(control, 'R');
            expect(control, '!');
            expect(first, 'O');
            expect(first, 'E');
            System.out.println("A deferred head reply preceded the pipelined request on the same TCP connection");

            send(first, 'D');
            silent(first);
            first.close();
            boolean closed = false;
            for (int i = 0; i < 20; i++) {
                send(control, 'Q');
                if (read(control) == 'C') {
                    closed = true;
                    break;
                }
                Thread.sleep(10);
            }
            if (!closed) throw new AssertionError("missing close event");
            // The earliest session slot is free and is reused for this socket.
            try (Socket replacement = open(port)) {
                replacement.getOutputStream().write(new byte[]{'N', 'E'});
                silent(replacement);
                send(control, 'R');
                expect(control, '!');
                silent(replacement);
                send(control, 'S');
                expect(control, '!');
                expect(replacement, 'N');
                expect(replacement, 'E');
                System.out.println("Late completion from the retired connection was dropped while the reused slot awaited its own reply");
            }
        }
        try (Socket expiring = open(port)) {
            long start = System.nanoTime();
            send(expiring, 'T');
            expect(expiring, -1);
            long elapsed = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            if (elapsed < 80 || elapsed > 1500)
                throw new AssertionError("idle request expired outside deadline tolerance after " + elapsed + " ms");
            System.out.println("An idle awaited request expired without a periodic collection or a new input");
        }
    }
}
