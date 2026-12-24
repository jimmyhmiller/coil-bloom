import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;

/** Raw requests for the unadvertised path, with batches built by Kafka 4.0.0. */
public final class KafkaProducerScopeCheck {
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static DataInputStream rpc(int port, int api, int version, byte[] payload) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var request = new DataOutputStream(bytes);
        request.writeShort(api);
        request.writeShort(version);
        request.writeInt(73);
        request.writeShort(-1);
        request.write(payload);
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(3500);
            var output = new DataOutputStream(socket.getOutputStream());
            output.writeInt(bytes.size());
            bytes.writeTo(output);
            var input = new DataInputStream(socket.getInputStream());
            int size = input.readInt();
            require(size >= 4 && size <= 8192, "Invalid response size " + size);
            var response = new DataInputStream(new java.io.ByteArrayInputStream(input.readNBytes(size)));
            require(response.readInt() == 73, "Correlation mismatch");
            return response;
        }
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        var bytes = new ByteArrayOutputStream();
        var request = new DataOutputStream(bytes);
        if (args[1].equals("init") || args[1].equals("transaction")) {
            boolean transaction = args[1].equals("transaction");
            if (transaction) request.writeUTF("unsupported-transaction");
            else request.writeShort(-1);
            request.writeInt(30000);
            var response = rpc(port, 22, 0, bytes.toByteArray());
            require(response.readInt() == 0, "Init throttle");
            int error = response.readShort();
            long pid = response.readLong();
            int epoch = response.readShort();
            require(response.available() == 0, "Trailing Init response");
            if (transaction) require(error == 42 && pid == -1 && epoch == -1, "Transaction accepted");
            else require(error == 0 && pid > 0 && epoch == 0, "Allocation failed, error " + error);
            System.out.println(pid);
            return;
        }

        int partition = Integer.parseInt(args[2]);
        long pid = Long.parseLong(args[3]);
        short epoch = Short.parseShort(args[4]);
        int sequence = Integer.parseInt(args[5]);
        int seed = Integer.parseInt(args[6]) + (partition == 1 ? 225 : 0);
        int expectedError = Integer.parseInt(args[7]);
        long expectedOffset = Long.parseLong(args[8]);
        byte[] batch = KafkaRecordBatchCheck.sequenced(pid, epoch, sequence, seed);
        request.writeShort(-1);
        request.writeShort(-1);
        request.writeInt(2000);
        request.writeInt(1);
        request.writeUTF("bloom");
        request.writeInt(1);
        request.writeInt(partition);
        request.writeInt(batch.length);
        request.write(batch);
        var response = rpc(port, 0, 4, bytes.toByteArray());
        require(response.readInt() == 1 && response.readUTF().equals("bloom"), "Produce topic");
        require(response.readInt() == 1 && response.readInt() == partition, "Produce partition");
        int error = response.readShort();
        long offset = response.readLong();
        require((error == expectedError || expectedError == -2 && (error == 6 || error == 7))
                        && offset == expectedOffset,
                "p" + partition + " sequence " + sequence + " returned error=" + error + " offset=" + offset);
        require(response.readLong() == -1 && response.readInt() == 0 && response.available() == 0,
                "Unexpected Produce response suffix");
        System.out.printf("p%d id=%d sequence=%d error=%d offset=%d%n", partition, pid, sequence, error, offset);
    }
}
