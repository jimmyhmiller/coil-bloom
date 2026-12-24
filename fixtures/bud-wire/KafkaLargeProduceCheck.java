import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaLargeProduceCheck {
    private static byte[] value(int partition, long offset, int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) bytes[i] = (byte) (i * 19 + partition * 71 + offset * 13);
        return bytes;
    }

    private static ProducerRecord<byte[], byte[]> record(int p, long offset, int size) {
        return new ProducerRecord<>("bloom", p, 1700000000000L + offset, null, value(p, offset, size));
    }

    private static void offset(RecordMetadata result, int p, long offset) {
        if (!result.topic().equals("bloom") || result.partition() != p || result.offset() != offset) {
            throw new AssertionError("Unexpected Produce result " + result);
        }
    }

    private static void produce(String bootstrap, boolean wide) throws Exception {
        int batch = wide ? 65536 : 7168;
        int value = wide ? 65464 : 7098;
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "client.id", "large-produce",
                "enable.idempotence", false, "acks", "1", "compression.type", "none",
                "batch.size", wide ? 70000 : 12000, "max.request.size", wide ? 73728 : 8192, "linger.ms", 1000,
                "request.timeout.ms", 3500, "delivery.timeout.ms", 8000),
                new ByteArraySerializer(), new ByteArraySerializer())) {
            var parts = producer.partitionsFor("bloom");
            if (parts.size() != 2 || parts.get(0).leader().id() != parts.get(1).leader().id()) {
                throw new AssertionError("Expected two partitions on the same listener " + parts);
            }
            var first = producer.send(record(0, 0, value));
            var second = producer.send(record(1, 0, 888));
            producer.flush();
            offset(first.get(8, TimeUnit.SECONDS), 0, 0);
            offset(second.get(8, TimeUnit.SECONDS), 1, 0);
            System.out.printf("Stock producer acknowledged batches of %d bytes on p0 and 958 bytes on p1%n", batch);

            var rejected = producer.send(record(0, 1, value + 1));
            producer.flush();
            try {
                rejected.get(8, TimeUnit.SECONDS);
                throw new AssertionError("Over-limit Produce succeeded");
            } catch (ExecutionException expected) {
                if (!(expected.getCause() instanceof RecordTooLargeException)) throw expected;
            }
            System.out.printf("Stock producer received MESSAGE_TOO_LARGE for a %d-byte batch%n", batch + 1);
            var small = producer.send(record(0, 1, 400));
            producer.flush();
            offset(small.get(8, TimeUnit.SECONDS), 0, 1);
            System.out.println("Next small Produce acknowledged p0 offset 1");
        }
    }

    private static void fetch(String bootstrap, boolean wide) {
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "fetch.max.wait.ms", 100, "fetch.max.bytes", wide ? 100000 : 20000, "max.partition.fetch.bytes", wide ? 100000 : 20000),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partitions = List.of(new TopicPartition("bloom", 0), new TopicPartition("bloom", 1));
            consumer.assign(partitions);
            for (var partition : partitions) consumer.seek(partition, 0);
            var expected = new int[][]{{wide ? 65464 : 7098, 400}, {888}};
            int[] next = {0, 0};
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while ((next[0] < 2 || next[1] < 1) && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    int p = record.partition();
                    if (p < 0 || p > 1 || record.offset() != next[p] || next[p] >= expected[p].length
                            || !record.topic().equals("bloom") || record.key() != null
                            || !Arrays.equals(record.value(), value(p, next[p], expected[p][next[p]]))) {
                        throw new AssertionError("Incorrect Fetch result " + record);
                    }
                    next[p]++;
                }
            }
            if (!Arrays.equals(next, new int[]{2, 1}) || !consumer.poll(Duration.ofMillis(300)).isEmpty()) {
                throw new AssertionError("Incorrect end offsets " + Arrays.toString(next));
            }
            System.out.println("Stock consumer verified exact bytes at p0 offsets 0–1 and p1 offset 0");
        }
    }

    private static byte[] historyValue(int offset) {
        byte[] result = value(0, offset, 1024);
        java.nio.ByteBuffer.wrap(result).putLong(offset);
        return result;
    }

    private static void history(String bootstrap, int batches, boolean write, boolean cached) throws Exception {
        int records = batches * 63;
        if (write) {
            try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                    "bootstrap.servers", bootstrap, "client.id", "locator-history",
                    "enable.idempotence", cached, "acks", cached ? "all" : "1", "compression.type", "none",
                    "batch.size", 65536, "max.request.size", 73728, "linger.ms", 500,
                    "request.timeout.ms", 5000, "delivery.timeout.ms", 15000),
                    new ByteArraySerializer(), new ByteArraySerializer())) {
                for (int start = 0; start < records; start += 63) {
                    var pending = new java.util.ArrayList<java.util.concurrent.Future<RecordMetadata>>();
                    for (int i = start; i < start + 63; i++)
                        pending.add(producer.send(new ProducerRecord<>("bloom", 0, 1700000000000L,
                                null, historyValue(i))));
                    producer.flush();
                    for (int i = 0; i < pending.size(); i++) offset(pending.get(i).get(10, TimeUnit.SECONDS), 0, start + i);
                }
            }
            System.out.printf("Stock producer acknowledged %d records in %d batches%n", records, batches);
            return;
        }
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "fetch.max.wait.ms", 100, "fetch.max.bytes", 100000, "max.partition.fetch.bytes", 100000),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition("bloom", 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            int next = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
            while (next < records && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (next >= records || record.offset() != next || record.partition() != 0 || record.key() != null
                            || !Arrays.equals(record.value(), historyValue(next)))
                        throw new AssertionError("Wrong history at offset " + next);
                    next++;
                }
            }
            if (next != records || !consumer.poll(Duration.ofMillis(250)).isEmpty())
                throw new AssertionError("Expected " + records + " records, read " + next);
            System.out.printf("Stock consumer verified exact history [0,%d) after restart%n", next);
        }
    }

    public static void main(String[] args) throws Exception {
        boolean wide = args.length == 3 && args[2].equals("wide");
        switch (args[1]) {
            case "history-produce", "history-fetch" -> history(args[0], Integer.parseInt(args[2]), args[1].equals("history-produce"), args.length == 4 && args[3].equals("cache"));
            case "produce" -> produce(args[0], wide);
            case "fetch" -> fetch(args[0], wide);
            default -> throw new AssertionError("Unknown mode " + args[1]);
        }
    }
}
