import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.CompressionType;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;

// The Kafka library only creates and decodes the batch here. The replicated
// transport is the native Bloom log fixture, with no Kafka Produce/Fetch RPC.
public final class KafkaRecordBatchCheck {
    private static byte[] payload(int offset) {
        byte[] value = new byte[400];
        for (int i = 0; i < value.length; i++) value[i] = (byte) (i + 71 * offset);
        return value;
    }

    private static byte[] generate() {
        var records = new SimpleRecord[3];
        for (int i = 0; i < records.length; i++) {
            records[i] = new SimpleRecord(1700000000000L + i, payload(i));
        }
        ByteBuffer buffer = MemoryRecords.withRecords(0L, Compression.NONE, records).buffer();
        byte[] batch = new byte[buffer.remaining()];
        buffer.get(batch);
        return batch;
    }

    static byte[] sequenced(long producer, short epoch, int sequence, int firstValue) {
        var records = new SimpleRecord[3];
        for (int i = 0; i < records.length; i++) {
            records[i] = new SimpleRecord(1700000000000L + i, payload(firstValue + i));
        }
        ByteBuffer buffer = MemoryRecords.withIdempotentRecords(
                Compression.NONE, producer, epoch, sequence, records).buffer();
        byte[] batch = new byte[buffer.remaining()];
        buffer.get(batch);
        return batch;
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("wide-many")) {
            var records = new SimpleRecord[63];
            for (int i = 0; i < records.length; i++) {
                byte[] value = new byte[1024];
                new java.util.Random(331 + i).nextBytes(value);
                records[i] = new SimpleRecord(1700000000000L, value);
            }
            var buffer = MemoryRecords.withRecords(0L, Compression.NONE, records).buffer();
            byte[] batch = new byte[buffer.remaining()];
            buffer.get(batch);
            System.out.write(batch);
            System.out.flush();
            return;
        }
        if (args.length == 1 && args[0].equals("wide")) {
            var value = new byte[65536 - 72];
            new java.util.Random(331).nextBytes(value);
            ByteBuffer buffer = MemoryRecords.withRecords(0L, Compression.NONE,
                    new SimpleRecord(1700000000000L, value)).buffer();
            if (buffer.remaining() != 65536) {
                throw new IllegalStateException("Expected a 65536-byte batch, got " + buffer.remaining());
            }
            byte[] batch = new byte[buffer.remaining()];
            buffer.get(batch);
            System.out.write(batch);
            System.out.flush();
            return;
        }
        if (args.length == 4 && args[0].equals("sequenced-range")) {
            long producer = Long.parseLong(args[1]);
            int start = Integer.parseInt(args[2]);
            int end = Integer.parseInt(args[3]);
            for (int sequence = start; sequence < end; sequence += 3) {
                System.out.println(HexFormat.of().formatHex(sequenced(producer, (short) 0, sequence, sequence)));
            }
            return;
        }
        if (args.length == 5 && args[0].equals("sequenced")) {
            byte[] batch = sequenced(Long.parseLong(args[1]), Short.parseShort(args[2]),
                    Integer.parseInt(args[3]), Integer.parseInt(args[4]));
            System.out.println(HexFormat.of().formatHex(batch));
            return;
        }
        if (args.length == 0) {
            System.out.println(HexFormat.of().formatHex(generate()));
            return;
        }
        byte[] bytes = HexFormat.of().parseHex(Files.readString(Path.of(args[0])).trim());
        if (!Arrays.equals(bytes, generate())) {
            throw new AssertionError("The replicated bytes differ from the original batch");
        }
        var batches = MemoryRecords.readableRecords(ByteBuffer.wrap(bytes)).batches().iterator();
        var batch = batches.next();
        batch.ensureValid();
        if (batch.magic() != 2 || batch.compressionType() != CompressionType.NONE
                || batch.baseOffset() != 0 || batch.lastOffset() != 2 || batches.hasNext()) {
            throw new AssertionError("Unexpected Kafka batch range or format");
        }
        int ordinal = 0;
        for (var record : batch) {
            if (ordinal >= 3 || record.offset() != ordinal
                    || !record.value().equals(ByteBuffer.wrap(payload(ordinal)))) {
                throw new AssertionError("Unexpected record at ordinal " + ordinal);
            }
            ordinal++;
        }
        if (ordinal != 3) throw new AssertionError("Expected three Kafka records");
        System.out.println("Kafka 4.0.0 decoded a valid uncompressed magic-2 batch after restart, offsets 0,1,2 and exact 400-byte values");
    }
}
