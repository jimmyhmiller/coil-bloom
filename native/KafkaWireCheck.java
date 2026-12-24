import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.TreeMap;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.compress.Compression;

public final class KafkaWireCheck {
    static void require(boolean ok, String text) {
        if (!ok) throw new AssertionError(text);
    }
    interface Fields { void write(DataOutputStream out) throws IOException; }
    static void string(DataOutputStream out, String text) throws IOException {
        out.writeUTF(text); // The fixture uses ASCII Kafka strings.
    }
    static DataInputStream rpc(int port, int key, int version, Fields fields, boolean close) throws IOException {
        var bytes = new ByteArrayOutputStream();
        var body = new DataOutputStream(bytes);
        body.writeShort(key);
        body.writeShort(version);
        body.writeInt(3456);
        body.writeShort(-1);
        fields.write(body);
        try (var s = new Socket("127.0.0.1", port)) {
            s.setSoTimeout(6500);
            var out = new DataOutputStream(s.getOutputStream());
            out.writeInt(bytes.size());
            out.write(bytes.toByteArray());
            out.flush();
            var in = new DataInputStream(s.getInputStream());
            if (close) {
                require(in.read() == -1, "unsupported request must close");
                return null;
            }
            int size = in.readInt();
            require(size >= 4 && size <= 1 << 20, "response length");
            byte[] reply = in.readNBytes(size);
            require(reply.length == size, "complete response");
            var result = new DataInputStream(new ByteArrayInputStream(reply));
            require(result.readInt() == 3456, "correlation");
            return result;
        }
    }
    static byte[] batch(boolean idempotent) {
        var record = new SimpleRecord(1730000000000L, new byte[] {0, 1, -1, 4});
        ByteBuffer b = (idempotent
            ? MemoryRecords.withIdempotentRecords(Compression.NONE, 17, (short) 2, 0, record)
            : MemoryRecords.withRecords(Compression.NONE, record)).buffer();
        byte[] result = new byte[b.remaining()];
        b.get(result);
        return result;
    }
    static byte[] idem(long pid, int epoch, int sequence, int seed, int count) {
        var input = IntStream.range(seed, seed + count)
            .mapToObj(i -> new SimpleRecord(StockClient.TIMESTAMP + i, StockClient.value(i)))
            .toArray(SimpleRecord[]::new);
        ByteBuffer bytes = MemoryRecords.withIdempotentRecords(
            Compression.NONE, pid, (short) epoch, sequence, input).buffer();
        byte[] result = new byte[bytes.remaining()];
        bytes.get(result);
        return result;
    }

    static long init(int port, String transaction) throws IOException {
        var result = rpc(port, 22, 0, out -> {
            if (transaction == null) out.writeShort(-1);
            else string(out, transaction);
            out.writeInt(30000);
        }, false);
        require(result.readInt() == 0, "InitProducerId throttle");
        short error = result.readShort();
        long pid = result.readLong();
        short epoch = result.readShort();
        require(result.available() == 0, "InitProducerId completeness");
        if (transaction == null) {
            require(error == 0 && pid > 0 && epoch == 0, "allocated producer identity");
            return pid;
        }
        require(error == 42 && pid == -1 && epoch == -1, "transactions are disabled");
        return -1;
    }

    record Result(short code, long offset) {}
    static Result append(int port, String topic, int acks, byte[] batch, boolean close) throws IOException {
        var r = rpc(port, 0, 3, out -> {
            out.writeShort(-1); out.writeShort(acks); out.writeInt(4200);
            out.writeInt(1); string(out, topic); out.writeInt(1);
            out.writeInt(0); out.writeInt(batch.length); out.write(batch);
        }, close);
        if (close) return new Result((short)-1, -1);
        require(r.readInt() == 1 && r.readUTF().equals(topic), "produce topic");
        require(r.readInt() == 1 && r.readInt() == 0, "produce partition");
        short error = r.readShort();
        long offset = r.readLong();
        require(error == 0 ? offset >= 0 : offset == -1, "produce acknowledgement offset");
        require(r.readLong() == -1 && r.readInt() == 0 && r.available() == 0, "produce suffix");
        return new Result(error, offset);
    }
    static short produce(int port, String topic, int acks, byte[] batch, boolean close) throws IOException {
        return append(port, topic, acks, batch, close).code();
    }
    static short fetch(int port, String topic, long offset, int isolation) throws IOException {
        var r = rpc(port, 1, 4, out -> {
            out.writeInt(-1); out.writeInt(0); out.writeInt(1); out.writeInt(65536); out.writeByte(isolation);
            out.writeInt(1); string(out, topic); out.writeInt(1);
            out.writeInt(0); out.writeLong(offset); out.writeInt(65536);
        }, false);
        require(r.readInt() == 0 && r.readInt() == 1 && r.readUTF().equals(topic), "fetch topic");
        require(r.readInt() == 1 && r.readInt() == 0, "fetch partition");
        short error = r.readShort();
        long hw = r.readLong();
        require(r.readLong() == hw && r.readInt() == -1, "fetch offsets");
        require(r.readInt() == 0 && r.available() == 0, "fetch must contain no records");
        return error;
    }
    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(args[0]);
        String topic = args[1];
        if (args[2].equals("produce")) {
            System.out.println(produce(port, topic, -1, batch(false), false));
            return;
        }
        if (args[2].equals("init")) {
            System.out.println(init(port, null));
            return;
        }
        if (args[2].equals("idembatch")) {
            long pid = Long.parseLong(args[3]);
            int sequence = Integer.parseInt(args[4]), seed = Integer.parseInt(args[5]);
            int count = Integer.parseInt(args[6]);
            var result = append(port, topic, -1, idem(pid, 0, sequence, seed, count), false);
            System.out.println(result.code() + " " + result.offset());
            return;
        }
        if (args[2].equals("duplicate")) {
            long pid = Long.parseLong(args[3]);
            var result = append(port, topic, -1, idem(pid, 0, 0, 0, 12), false);
            require(result.code() == 0 && result.offset() == 0, "exact repeat offset " + result);
            System.out.println("retained bytes returned original base offset 0");
            return;
        }
        if (args[2].equals("producer-errors")) {
            long pid = Long.parseLong(args[3]);
            init(port, "unsupported-transaction");
            require(produce(port, topic, -1, idem(pid, 1, 0, 0, 12), false) == 47, "foreign epoch");
            require(produce(port, topic, -1, idem(pid, 0, 100000, 0, 1), false) == 45, "sequence gap");
            require(produce(port, topic, -1, idem(pid, 0, 0, 1, 12), false) == 45, "same sequence different bytes");
            require(produce(port, topic, -1, idem(5000, 0, 0, 0, 1), false) == 59, "unknown producer");
            System.out.println("transaction, epoch, sequence gap, conflicting repeat, and unknown ID rejected");
            return;
        }
        if (args[2].equals("empty")) {
            require(fetch(port, topic, 0, 0) == 0 && fetch(port, topic, 1, 0) == 1,
                "locally accepted batch must remain beyond Kafka high watermark");
            System.out.println("pending append was invisible through Kafka Fetch");
            return;
        }
        int follower = Integer.parseInt(args[2]);
        var versions = rpc(port, 18, 0, out -> {}, false);
        require(versions.readShort() == 0 && versions.readInt() == 6, "API versions");
        Map<Integer,Integer> table = new TreeMap<>();
        for (int i = 0; i < 6; i++) {
            int key = versions.readShort(), low = versions.readShort(), high = versions.readShort();
            require(low == (key == 18 ? 0 : high), "advertised low version");
            table.put(key, high);
        }
        require(table.equals(Map.of(0,3,1,4,2,1,3,7,18,4,22,0)) && versions.available() == 0, "API table");
        var metadata = rpc(port, 3, 7, out -> {out.writeInt(0); out.writeBoolean(false);}, false);
        require(metadata.readInt() == 0 && metadata.readInt() == 3, "empty Metadata broker list");
        for (int i = 0; i < 3; i++) {
            metadata.readInt(); metadata.readUTF(); metadata.readInt(); require(metadata.readShort() == -1, "rack");
        }
        metadata.readUTF(); metadata.readInt();
        require(metadata.readInt() == 0 && metadata.available() == 0, "zero Metadata topics");
        rpc(port, 22, 1, out -> {out.writeShort(-1);out.writeInt(0);}, true);
        init(port, "unsupported-transaction");
        byte[] batch = batch(false), corrupt = batch.clone();
        corrupt[corrupt.length - 1] ^= 1;
        produce(port, topic, 0, batch, true);
        require(produce(port, topic, 1, batch, false) == 21, "acks=1 rejected");
        require(produce(port, topic, -1, corrupt, false) == 2, "CRC rejected");
        require(produce(follower, topic, -1, batch, false) == 6, "wrong leader rejected");
        require(produce(port, "not-configured", -1, batch, false) == 3, "unknown topic rejected");
        require(fetch(port, topic, 0, 0) == 0, "empty committed log");
        require(fetch(port, topic, 1, 0) == 1, "past high watermark rejected");
        require(fetch(port, topic, 0, 1) == 42, "unsupported isolation rejected");
        System.out.println("native wire admission and empty isolation passed");
    }
}
