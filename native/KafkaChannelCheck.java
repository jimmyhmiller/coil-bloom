import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

public final class KafkaChannelCheck {
    static void request(Socket socket, long expected) throws IOException {
        socket.setSoTimeout(3000);
        var in = new DataInputStream(socket.getInputStream());
        StockClient.check(in.readLong() == 6, "expected status frame");
        StockClient.check(in.readLong() == -2, "expected reusable channel");
        in.readLong();
        StockClient.check(in.readLong() == expected, "unexpected request or hidden retransmission");
        for (int i = 0; i < 4; i++) StockClient.check(in.readLong() == 0, "unexpected frame tail");
    }

    static long[] status(int port) throws IOException {
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(250);
            var out = new DataOutputStream(socket.getOutputStream());
            out.writeLong(6);
            out.writeLong(-1);
            for (int i = 0; i < 6; i++) out.writeLong(0);
            var in = new DataInputStream(socket.getInputStream());
            var reply = new long[7];
            for (int i = 0; i < reply.length; i++) reply[i] = in.readLong();
            return reply;
        }
    }

    static long[] replacement(int[] ports, int old, long term) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            for (int i = 0; i < ports.length; i++) {
                if (i == old) continue;
                try {
                    var reply = status(ports[i]);
                    if (reply[0] == 0 && reply[1] > term && reply[2] == 2 && reply[3] == i) return reply;
                } catch (IOException unavailable) {
                    // The next poll can observe a newly elected node.
                }
            }
            Thread.sleep(10);
        }
        throw new IllegalStateException("no replacement leader");
    }

    static void response(Socket socket, long[] reply) throws IOException {
        var out = new DataOutputStream(socket.getOutputStream());
        for (long word : reply) out.writeLong(word);
        out.flush();
    }

    public static void main(String[] args) throws Exception {
        int oldId = Integer.parseInt(args[1]);
        var leaderPid = ProcessHandle.of(Long.parseLong(args[2])).orElseThrow();
        var ports = new int[] { Integer.parseInt(args[3]), Integer.parseInt(args[4]), Integer.parseInt(args[5]) };
        try (var listener = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(3000);
            var cli = new ProcessBuilder(args[0], String.valueOf(listener.getLocalPort())).inheritIO();
            cli.environment().put("PATH", "/nonexistent");
            var client = cli.start();
            try (Socket old = listener.accept()) {
                request(old, 1);
                var first = status(ports[oldId]);
                StockClient.check(first[2] == 2 && first[3] == oldId, "first response from leader");
                response(old, first);
                request(old, 2);
                var superseded = status(ports[oldId]);
                StockClient.check(superseded[1] == first[1], "captured status from original term");
                try (Socket next = listener.accept()) {
                    request(next, 3);
                    StockClient.check(old.getInputStream().read() == -1, "timed-out socket stayed open");
                    StockClient.check(leaderPid.destroyForcibly(), "kill original Raft leader");
                    var fresh = replacement(ports, oldId, first[1]);
                    try {
                        response(old, superseded);
                    } catch (IOException closed) {
                        // Reset is also a valid outcome for the superseded connection.
                    }
                    response(next, fresh);
                    request(next, 4);
                    response(next, status(ports[(int) fresh[3]]));
                    StockClient.check(client.waitFor(3, TimeUnit.SECONDS) && client.exitValue() == 0,
                                      "fresh reply did not survive discarded old-term response");
                    System.out.printf("leader %d term %d killed; leader %d term %d replied on the replacement connection%n",
                                      oldId, first[1], fresh[3], fresh[1]);
                    System.out.println("superseded reply isolated, two opens for four requests, no retransmission");
                }
            } finally {
                if (client.isAlive()) client.destroyForcibly();
            }
        }
    }
}
