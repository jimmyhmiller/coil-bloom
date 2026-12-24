import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;

// Independent wire assertions for the live listener. The stock Kafka CLI is
// exercised separately and never uses this encoder or decoder.
public final class KafkaStreamCheck {
    private static final int API_VERSIONS = 18;
    private static final int METADATA = 3;

    private static void check(boolean passed, String message) {
        if (!passed) throw new AssertionError(message);
    }

    private static byte[] join(byte[]... chunks) throws Exception {
        var out = new ByteArrayOutputStream();
        for (byte[] chunk : chunks) out.write(chunk);
        return out.toByteArray();
    }

    private static byte[] integer(int n) throws Exception {
        var bytes = new ByteArrayOutputStream();
        new DataOutputStream(bytes).writeInt(n);
        return bytes.toByteArray();
    }

    private static byte[] request(int api, int version, int correlation, byte[] body)
            throws Exception {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        out.writeShort(api);
        out.writeShort(version);
        out.writeInt(correlation);
        out.writeUTF("wire-check");
        out.write(body);
        return join(integer(bytes.size()), bytes.toByteArray());
    }

    private static byte[] namedBody(String topic) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        out.writeInt(1);
        out.writeUTF(topic);
        out.writeBoolean(false);
        return bytes.toByteArray();
    }

    private static DataInputStream response(InputStream socket, int correlation)
            throws Exception {
        var input = new DataInputStream(socket);
        int length = input.readInt();
        check(length >= 4 && length <= 4096, "response frame length");
        byte[] payload = input.readNBytes(length);
        check(payload.length == length, "short response");
        var fields = new DataInputStream(new ByteArrayInputStream(payload));
        check(fields.readInt() == correlation, "response correlation");
        return fields;
    }

    private static void versions(InputStream socket, int correlation, boolean fallback)
            throws Exception {
        var reply = response(socket, correlation);
        check(reply.readShort() == (fallback ? 35 : 0), "ApiVersions error code");
        check(reply.readInt() == (fallback ? 1 : 2), "advertisement array length");
        if (!fallback) {
            check(reply.readShort() == METADATA && reply.readShort() == 4
                    && reply.readShort() == 4, "Metadata advertised range");
        }
        check(reply.readShort() == API_VERSIONS && reply.readShort() == 0
                && reply.readShort() == 0, "ApiVersions advertised range");
        check(reply.read() == -1, "ApiVersions response must use the v0 layout");
    }

    private static void metadata(InputStream socket, int correlation, int port, String topic)
            throws Exception {
        var reply = response(socket, correlation);
        check(reply.readInt() == 0, "Metadata throttle");
        check(reply.readInt() == 1 && reply.readInt() == 0, "broker array and ID");
        check(reply.readUTF().equals("127.0.0.1"), "advertised host");
        check(reply.readInt() == port, "advertised listener port");
        check(reply.readShort() == -1, "null rack");
        check(reply.readUTF().equals("AHAs0diZRmWnp0KekztzBA"), "cluster ID");
        check(reply.readInt() == -1, "no active controller");
        if (topic == null) {
            check(reply.readInt() == 0, "broker-only requests return no topics");
        } else {
            boolean known = topic.equals("bloom");
            check(reply.readInt() == 1, "one Metadata topic");
            check(reply.readShort() == (known ? 0 : 3), "topic error");
            check(reply.readUTF().equals(topic), "topic name");
            check(!reply.readBoolean(), "topic is public");
            check(reply.readInt() == (known ? 1 : 0), "partition count");
            if (known) {
                check(reply.readShort() == 5, "partition reports unavailable leader");
                check(reply.readInt() == 0 && reply.readInt() == -1, "partition index and leader");
                check(reply.readInt() == 0 && reply.readInt() == 0, "no replicas or ISR assigned");
            }
        }
        check(reply.read() == -1, "fully consumed Metadata v4 response");
    }

    private static Socket connect(int port) throws Exception {
        var socket = new Socket("127.0.0.1", port);
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(2000);
        return socket;
    }

    private static void noResponse(Socket socket) throws Exception {
        socket.setSoTimeout(150);
        try {
            throw new AssertionError("partial request produced byte " + socket.getInputStream().read());
        } catch (SocketTimeoutException expected) {
            // The peer kept the connection open and produced no response.
        } finally {
            socket.setSoTimeout(2000);
        }
    }

    private static void rejected(int port, byte[] message) throws Exception {
        try (Socket socket = connect(port)) {
            socket.getOutputStream().write(message);
            check(socket.getInputStream().read() == -1, "invalid request should close with no reply");
        }
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        if (args.length == 2 && args[1].equals("group-fetch-wrong-coordinator")) {
            var body = new ByteArrayOutputStream();
            var fields = new DataOutputStream(body);
            fields.writeUTF("inventory-a");
            fields.writeInt(1);
            fields.writeUTF("bloom");
            fields.writeInt(2);
            fields.writeInt(0);
            fields.writeInt(1);
            try (Socket socket = connect(port)) {
                socket.getOutputStream().write(request(9, 2, 74, body.toByteArray()));
                var reply = response(socket.getInputStream(), 74);
                check(reply.readInt() == 0 && reply.readShort() == 16 && reply.read() == -1,
                        "OffsetFetch v2 top-level NOT_COORDINATOR");
            }
            System.out.println("A non-coordinator listener returned OffsetFetch v2 top-level NOT_COORDINATOR");
            return;
        }
        if (args.length == 2 && args[1].equals("group-member-rejected")) {
            for (boolean namedMember : new boolean[] { false, true }) {
                var body = new ByteArrayOutputStream();
                var fields = new DataOutputStream(body);
                fields.writeUTF("inventory-a");
                fields.writeInt(namedMember ? -1 : 4);
                fields.writeUTF(namedMember ? "joined-member" : "");
                fields.writeLong(-1);
                fields.writeInt(1);
                fields.writeUTF("bloom");
                fields.writeInt(2);
                for (int partition = 0; partition < 2; partition++) {
                    fields.writeInt(partition);
                    fields.writeLong(99);
                    fields.writeUTF("");
                }
                try (Socket socket = connect(port)) {
                    socket.getOutputStream().write(request(8, 2, 73, body.toByteArray()));
                    var reply = response(socket.getInputStream(), 73);
                    check(reply.readInt() == 1 && reply.readUTF().equals("bloom") && reply.readInt() == 2,
                            "OffsetCommit v2 response envelope");
                    for (int partition = 0; partition < 2; partition++)
                        check(reply.readInt() == partition && reply.readShort() == 25, "non-manual commit rejection");
                    check(reply.read() == -1, "OffsetCommit v2 response trailing bytes");
                }
            }
            System.out.println("OffsetCommit v2 independently rejected member and generation with UNKNOWN_MEMBER_ID");
            return;
        }
        if (args.length == 2 && args[1].equals("group-unavailable")) {
            var body = new ByteArrayOutputStream();
            var fields = new DataOutputStream(body);
            fields.writeUTF("inventory-a");
            fields.writeByte(0);
            try (Socket socket = connect(port)) {
                socket.getOutputStream().write(request(10, 1, 72, body.toByteArray()));
                var reply = response(socket.getInputStream(), 72);
                check(reply.readInt() == 0 && reply.readShort() == 15 && reply.readShort() == -1
                        && reply.readInt() == -1 && reply.readUTF().isEmpty() && reply.readInt() == -1
                        && reply.read() == -1, "FindCoordinator v1 unavailable response");
            }
            System.out.println("FindCoordinator v1 reported COORDINATOR_NOT_AVAILABLE after discovery expired");
            return;
        }
        if (args.length == 2 && (args[1].equals("extended-versions") || args[1].equals("wide-versions") || args[1].equals("wide-producer-versions") || args[1].equals("live-versions") || args[1].equals("producer-versions") || args[1].equals("group-versions"))) {
            boolean groups = args[1].equals("group-versions");
            boolean producers = args[1].equals("extended-versions") || args[1].equals("producer-versions") || args[1].equals("wide-producer-versions");
            rejected(port, integer(args[1].equals("extended-versions") ? 278525 : args[1].startsWith("wide-") ? 73725 : 8189));
            try (Socket socket = connect(port)) {
                socket.getOutputStream().write(request(API_VERSIONS, 0, 71, new byte[0]));
                var reply = response(socket.getInputStream(), 71);
                check(reply.readShort() == 0 && reply.readInt() == (4 + (producers ? 1 : 0) + (groups ? 3 : 0)), "live ApiVersions envelope");
                int[][] expected = {{0, 4, 4}, {1, 4, 4}, {3, 4, 4}, {18, 0, 0}};
                for (int[] entry : expected) {
                    for (int field : entry) {
                        check(reply.readShort() == field, "live ApiVersions entry");
                    }
                }
                if (producers) {
                    check(reply.readShort() == 22 && reply.readShort() == 0 && reply.readShort() == 0,
                            "Scope mode advertises only InitProducerId v0");
                }
                if (groups) {
                    check(reply.readShort() == 10 && reply.readShort() == 1 && reply.readShort() == 1,
                            "Group lookup mode advertises FindCoordinator v1");
                    check(reply.readShort() == 8 && reply.readShort() == 2 && reply.readShort() == 2,
                            "Group offset mode advertises OffsetCommit v2");
                    check(reply.readShort() == 9 && reply.readShort() == 2 && reply.readShort() == 2,
                            "Group offset mode advertises OffsetFetch v2");
                }
                check(reply.read() == -1, "live ApiVersions trailing bytes");
            }
            System.out.println("Live ApiVersions advertises Produce v4, Fetch v4, Metadata v4, ApiVersions v0"
                    + (producers ? ", and InitProducerId v0" : "") + (groups ? ", FindCoordinator v1, OffsetCommit v2, and OffsetFetch v2" : ""));
            return;
        }
        try (Socket socket = connect(port)) {
            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();
            byte[] first = request(API_VERSIONS, 4, 71, new byte[]{0, 2, 'x', 2, '1', 0});
            out.write(first, 0, 2);
            noResponse(socket);
            out.write(first, 2, first.length - 3);
            noResponse(socket);
            out.write(first, first.length - 1, 1);
            versions(in, 71, true);
            System.out.println("Split length and split request body stayed pending; ApiVersions v4 received v0-format UNSUPPORTED_VERSION");

            out.write(join(
                    request(API_VERSIONS, 0, 76, new byte[0]),
                    request(METADATA, 4, 75, join(integer(0), new byte[]{1})),
                    request(METADATA, 4, 74, join(integer(-1), new byte[]{1})),
                    request(METADATA, 4, 73, namedBody("bloom")),
                    request(METADATA, 4, -72, namedBody("absent"))));
            versions(in, 76, false);
            metadata(in, 75, port, null);
            metadata(in, 74, port, "bloom");
            metadata(in, 73, port, "bloom");
            metadata(in, -72, port, "absent");
            System.out.println("Five coalesced frames kept descending correlations 76,75,74,73,-72; broker-only, all-topic, known and unknown Metadata v4 decoded exactly");

            try (Socket second = connect(port)) {
                int sharedCorrelation = 99;
                byte[] split = request(METADATA, 4, sharedCorrelation, namedBody("bloom"));
                out.write(split, 0, split.length - 1);
                noResponse(socket);
            
                second.getOutputStream().write(request(API_VERSIONS, 0, sharedCorrelation, new byte[0]));
                versions(second.getInputStream(), sharedCorrelation, false);
                noResponse(socket);
            
                out.write(split, split.length - 1, 1);
                metadata(in, sharedCorrelation, port, "bloom");
                noResponse(second);
                System.out.println("Correlation 99 on two connections produced separate ApiVersions and Metadata replies");
            }
            
            for (int bad : new int[]{-1, 0, 9, 8189, Integer.MAX_VALUE}) {
                rejected(port, integer(bad));
            }
            rejected(port, join(integer(4097), new byte[]{0, METADATA, 0, 4}));
            byte[] badHeader = request(API_VERSIONS, 0, 77, new byte[0]);
            badHeader[12] = 0x7f; // Client ID claims bytes past the declared message.
            rejected(port, badHeader);
            rejected(port, request(METADATA, 3, 78, integer(0)));
            rejected(port, request(METADATA, 4, 79, join(integer(0), new byte[]{2})));
            rejected(port, request(METADATA, 4, 80, join(integer(2), new byte[]{0})));
            out.write(request(API_VERSIONS, 0, 81, new byte[0]));
            versions(in, 81, false);
            System.out.println("Malformed lengths, header, boolean, version and out-of-scope batches closed only their own connections");
        }
    }
}
