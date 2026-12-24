import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.zip.CRC32C;

public final class KafkaProduceNegativeCheck {
    private static void check(boolean passed, String detail) {
        if (!passed) throw new AssertionError(detail);
    }

    private static byte[] frame(int correlation, int acks, byte[] batch, String transactionalId)
            throws Exception {
        return frame(correlation, acks, transactionalId, new int[]{0}, new byte[][]{batch});
    }

    private static byte[] frame(int correlation, int acks, String transactionalId,
                                int[] partitions, byte[][] batches) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var output = new DataOutputStream(bytes);
        output.writeShort(0);
        output.writeShort(4);
        output.writeInt(correlation);
        output.writeUTF("boundary-check");
        if (transactionalId == null) output.writeShort(-1);
        else output.writeUTF(transactionalId);
        output.writeShort(acks);
        output.writeInt(1000);
        output.writeInt(1);
        output.writeUTF("bloom");
        output.writeInt(partitions.length);
        for (int i = 0; i < partitions.length; i++) {
            output.writeInt(partitions[i]);
            output.writeInt(batches[i].length);
            output.write(batches[i]);
        }
        var frame = new ByteArrayOutputStream();
        new DataOutputStream(frame).writeInt(bytes.size());
        frame.write(bytes.toByteArray());
        return frame.toByteArray();
    }

    private static void rejected(int port, int correlation, byte[] request, int code)
            throws Exception {
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(2000);
            socket.getOutputStream().write(request);
            var input = new DataInputStream(socket.getInputStream());
            if (code < 0) {
                check(input.read() == -1, "Expected connection close");
                return;
            }
            int length = input.readInt();
            check(length == 45, "unexpected Produce reply length " + length);
            check(input.readInt() == correlation, "wrong correlation");
            check(input.readInt() == 1 && input.readUTF().equals("bloom"), "wrong topic");
            check(input.readInt() == 1 && input.readInt() == 0, "wrong partition");
            check(input.readShort() == code, "wrong Produce error");
            check(input.readLong() == -1 && input.readLong() == -1, "rejection exposed an offset");
            check(input.readInt() == 0, "wrong throttle");
        }
    }

    private static void recalculateCrc(byte[] batch) {
        var checksum = new CRC32C();
        checksum.update(batch, 21, batch.length - 21);
        ByteBuffer.wrap(batch).putInt(17, (int) checksum.getValue());
    }

    private static byte[] noncanonicalRecordLength(byte[] batch) {
        int last = 61;
        while ((batch[last] & 0x80) != 0) last++;
        var result = new byte[batch.length + 1];
        System.arraycopy(batch, 0, result, 0, last + 1);
        result[last] |= (byte) 0x80;
        System.arraycopy(batch, last + 1, result, last + 2, batch.length - last - 1);
        ByteBuffer.wrap(result).putInt(8, result.length - 12);
        recalculateCrc(result);
        return result;
    }

    private static void minority(int port, byte[] batch) throws Exception {
        rejected(port, 20, frame(20, 1, batch, null), 7);

        var bytes = new ByteArrayOutputStream();
        var request = new DataOutputStream(bytes);
        request.writeShort(1);
        request.writeShort(4);
        request.writeInt(21);
        request.writeUTF("minority-fetch");
        request.writeInt(-1);
        request.writeInt(100);
        request.writeInt(1);
        request.writeInt(4096);
        request.writeByte(0);
        request.writeInt(1);
        request.writeUTF("bloom");
        request.writeInt(1);
        request.writeInt(0);
        request.writeLong(6);
        request.writeInt(4096);
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(2000);
            var out = new DataOutputStream(socket.getOutputStream());
            out.writeInt(bytes.size());
            bytes.writeTo(out);
            var input = new DataInputStream(socket.getInputStream());
            int length = input.readInt();
            check(length > 0 && length <= 8192, "invalid Fetch frame length");
            var response = new DataInputStream(new java.io.ByteArrayInputStream(input.readNBytes(length)));
            check(response.readInt() == 21 && response.readInt() == 0, "invalid Fetch header/throttle");
            check(response.readInt() == 1 && response.readUTF().equals("bloom"), "invalid Fetch topic");
            check(response.readInt() == 1 && response.readInt() == 0 && response.readShort() == 0,
                    "invalid Fetch partition result");
            check(response.readLong() == 6 && response.readLong() == 6, "uncommitted watermark moved");
            check(response.readInt() == -1 && response.readInt() == 0 && response.read() == -1,
                    "Fetch leaked bytes from the minority write");
        }
        System.out.println("Minority Produce timed out and Fetch at offset 6 returned an empty batch with watermark 6");
    }

    private static void mixed(int port, byte[] batch) throws Exception {
        byte[] corrupt = batch.clone();
        corrupt[corrupt.length - 1] ^= 1;
        var requests = new ByteArrayOutputStream();
        requests.write(frame(31, 1, null, new int[]{1, 0}, new byte[][]{corrupt, batch}));
        var next = new DataOutputStream(requests);
        next.writeInt(10);
        next.writeShort(18);
        next.writeShort(0);
        next.writeInt(32);
        next.writeShort(-1);
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(2500);
            requests.writeTo(socket.getOutputStream());
            var input = new DataInputStream(socket.getInputStream());
            check(input.readInt() == 67 && input.readInt() == 31, "Produce reply must come first");
            check(input.readInt() == 1 && input.readUTF().equals("bloom") && input.readInt() == 2,
                    "Produce reply must have both partitions");
            check(input.readInt() == 1 && input.readShort() == 2, "Expected CORRUPT_MESSAGE for p1");
            check(input.readLong() == -1 && input.readLong() == -1, "Rejected p1 exposed an offset");
            check(input.readInt() == 0 && input.readShort() == 0, "Expected successful p0");
            check(input.readLong() == 2 && input.readLong() == -1, "Successful p0 base offset");
            check(input.readInt() == 0, "Produce throttle");
            check(input.readInt() == 34 && input.readInt() == 32, "Pipelined ApiVersions must follow");
        }
        System.out.println("Produce v4 returned p1 CORRUPT_MESSAGE and p0 base offset 2 in one ordered reply");
    }

    private static void initRejected(int port, String transactionalId, int timeout, int error) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var body = new DataOutputStream(bytes);
        body.writeShort(22);
        body.writeShort(0);
        body.writeInt(22);
        body.writeShort(-1);
        if (transactionalId == null) body.writeShort(-1);
        else body.writeUTF(transactionalId);
        body.writeInt(timeout);
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(2000);
            var output = new DataOutputStream(socket.getOutputStream());
            output.writeInt(bytes.size());
            bytes.writeTo(output);
            var input = new DataInputStream(socket.getInputStream());
            check(input.readInt() == 20 && input.readInt() == 22, "InitProducerId reply frame");
            check(input.readInt() == 0 && input.readShort() == error, "InitProducerId error");
            check(input.readLong() == -1 && input.readShort() == -1, "Disabled InitProducerId returned an identity");
        }
    }

    public static void main(String[] args) throws Exception {
        int leader = Integer.parseInt(args[0]);
        if (args[1].equals("wide-many")) {
            byte[] original = Files.readAllBytes(Path.of(args[2]));
            check(original.length > 64000 && original.length <= 65536, "Expected a wide batch");
            check(ByteBuffer.wrap(original).getInt(57) == 63, "Expected 63 records");
            int position = 61;
            for (int ordinal = 0; ordinal < 63; ordinal++) {
                int word = 0;
                int shift = 0;
                int digit;
                do {
                    digit = original[position++] & 255;
                    word |= (digit & 127) << shift;
                    shift += 7;
                } while ((digit & 128) != 0);
                if (ordinal == 0 || ordinal == 31 || ordinal == 62) {
                    byte[] corrupt = original.clone();
                    corrupt[position] = 1;
                    recalculateCrc(corrupt);
                    rejected(leader, 100 + ordinal, frame(100 + ordinal, 1, corrupt, null), 2);
                }
                position += word >>> 1;
            }
            check(position == original.length, "Record boundaries must exhaust the batch");
            System.out.println("Wide Produce returned CORRUPT_MESSAGE for first, middle and final records with valid CRCs");
            return;
        }
        if (args[1].equals("wide")) {
            byte[] wide = Files.readAllBytes(Path.of(args[2]));
            check(wide.length == 65536, "Expected an exact 64 KiB batch");
            var corrupt = wide.clone();
            corrupt[corrupt.length - 1] ^= 1;
            rejected(leader, 60, frame(60, 1, corrupt, null), 2);
            int attributes = 61;
            while ((wide[attributes++] & 0x80) != 0) {}
            wide[attributes] = 1;
            recalculateCrc(wide);
            rejected(leader, 61, frame(61, 1, wide, null), 2);
            System.out.println("Wide Produce rejected both a bad CRC and an invalid record with a valid CRC");
            return;
        }
        byte[] batch = HexFormat.of().parseHex(Files.readString(Path.of(args[2])).trim());
        if (args[1].equals("mixed")) {
            mixed(leader, batch);
            return;
        }
        if (args[1].equals("minority")) {
            minority(leader, batch);
            return;
        }
        int follower = Integer.parseInt(args[1]);
        initRejected(leader, null, 30000, 35);
        initRejected(leader, "transaction", 30000, 42);
        initRejected(leader, null, 0, 42);
        byte[] corrupt = batch.clone();
        corrupt[corrupt.length - 1] ^= 1;
        rejected(leader, 11, frame(11, 1, corrupt, null), 2);
        rejected(leader, 12, frame(12, -1, batch, null), 21);
        rejected(follower, 13, frame(13, 1, batch, null), 6);
        rejected(leader, 14, frame(14, 0, batch, null), -1);
        rejected(leader, 15, frame(15, 1, batch, "unsupported"), -1);
        byte[] badLength = batch.clone();
        badLength[61] = 0;
        recalculateCrc(badLength);
        rejected(leader, 16, frame(16, 1, badLength, null), 2);
        byte[] badCount = batch.clone();
        ByteBuffer.wrap(badCount).putInt(23, 1).putInt(57, 2);
        recalculateCrc(badCount);
        rejected(leader, 17, frame(17, 1, badCount, null), 2);
        rejected(leader, 18, frame(18, 1, noncanonicalRecordLength(batch), null), 2);
        System.out.println("Produce v4 rejected CRC corruption, valid-CRC malformed record length/count/encoding, acks=all, wrong leader, acks=0 and transactional identity");
    }
}
