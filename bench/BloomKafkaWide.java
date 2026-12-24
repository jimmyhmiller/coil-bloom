import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class BloomKafkaWide {
    record Expected(long id, int bytes) {}
    record Shape(int records, int bytes) {}

    private final List<List<Expected>> log = List.of(new ArrayList<>(), new ArrayList<>());
    private long nextId;

    private java.util.concurrent.Future<RecordMetadata> send(KafkaProducer<byte[], byte[]> producer,
            int partition, int size, List<Expected> pending) {
        var record = new Expected(nextId++, size);
        pending.add(record);
        return producer.send(new ProducerRecord<>("bloom", partition, 1700000000000L,
                null, BloomKafkaThroughput.payload(record.id(), size)));
    }

    private void ack(java.util.concurrent.Future<RecordMetadata> future, int partition, Expected expected)
            throws Exception {
        var result = future.get(10, TimeUnit.SECONDS);
        var entries = log.get(partition);
        if (!result.topic().equals("bloom") || result.partition() != partition || result.offset() != entries.size())
            throw new AssertionError("Unexpected ACK " + result);
        entries.add(expected);
    }

    private double batch(KafkaProducer<byte[], byte[]> producer, int partition, Shape shape, boolean mixed)
            throws Exception {
        long start = System.nanoTime();
        var pending = new ArrayList<Expected>();
        var futures = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
        for (int i = 0; i < shape.records(); i++) futures.add(send(producer, partition, shape.bytes(), pending));
        var sibling = new ArrayList<Expected>();
        var small = mixed ? send(producer, 1 - partition, 400, sibling) : null;
        producer.flush();
        for (int i = 0; i < pending.size(); i++) ack(futures.get(i), partition, pending.get(i));
        if (mixed) ack(small, 1 - partition, sibling.getFirst());
        return (System.nanoTime() - start) / 1e6;
    }

    private void verify(String bootstrap) {
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "fetch.max.bytes", 128000, "max.partition.fetch.bytes", 128000,
                "fetch.max.wait.ms", 50), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partitions = List.of(new TopicPartition("bloom", 0), new TopicPartition("bloom", 1));
            consumer.assign(partitions);
            for (var partition : partitions) consumer.seek(partition, 0);
            int[] next = {0, 0};
            int[] end = {log.get(0).size(), log.get(1).size()};
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (!Arrays.equals(next, end) && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    int p = record.partition();
                    if (p < 0 || p > 1 || record.offset() != next[p] || next[p] >= end[p] || record.key() != null)
                        throw new AssertionError("Unexpected record position " + record.offset());
                    var expected = log.get(p).get(next[p]++);
                    if (!Arrays.equals(record.value(), BloomKafkaThroughput.payload(expected.id(), expected.bytes())))
                        throw new AssertionError("Unexpected value at " + p + "/" + record.offset());
                }
            }
            if (!Arrays.equals(next, end) || !consumer.poll(Duration.ofMillis(250)).isEmpty())
                throw new AssertionError("Unexpected readback end " + Arrays.toString(next));
            System.out.printf("exact_readback p0=[0,%d) p1=[0,%d)%n", end[0], end[1]);
        }
    }

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT);
        var test = new BloomKafkaWide();
        Shape shape = switch (System.getenv("BENCH_WIDE_SHAPE")) {
            case "few" -> new Shape(4, 16128);
            case "many" -> new Shape(63, 1024);
            default -> throw new IllegalArgumentException("Expected few or many");
        };
        int warm = Integer.parseInt(args[2]);
        int batches = Integer.parseInt(args[3]);
        if (warm < 1 || batches < 1 || warm + batches > 400)
            throw new IllegalArgumentException("Workload must stay below the journal row limit");
        var pids = List.of(args[5].split(","));
        var sync = Path.of(args[4]);
        var config = new java.util.HashMap<>(Map.<String, Object>of("bootstrap.servers", args[0], "client.id", "wide-probe",
                "acks", "all", "compression.type", "none", "max.request.size", 73728,
                "batch.size", 65536, "linger.ms", 500, "request.timeout.ms", 5000, "delivery.timeout.ms", 15000));
        config.put("key.serializer", ByteArraySerializer.class);
        config.put("value.serializer", ByteArraySerializer.class);
        if (!new ProducerConfig(config).getBoolean("enable.idempotence"))
            throw new AssertionError("Default idempotence is required");
        try (var producer = new KafkaProducer<byte[], byte[]>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
            // Two full batches cannot share the frame. The mixed check offers one wide plus one small.
            test.batch(producer, 0, shape, true);
            for (int i = 0; i < warm; i++) test.batch(producer, i % 2, shape, false);
            double cpuBefore = BloomKafkaThroughput.serverCpu(pids);
            var syncBefore = BloomKafkaThroughput.counts(sync, pids);
            double[] latency = new double[batches];
            java.nio.file.Files.createFile(Path.of(args[6]).resolve("measuring"));
            System.err.println("BENCH_WINDOW_START");
            long start = System.nanoTime();
            for (int i = 0; i < batches; i++) latency[i] = test.batch(producer, i % 2, shape, false);
            double seconds = (System.nanoTime() - start) / 1e9;
            System.err.println("BENCH_WINDOW_END");
            var syncAfter = BloomKafkaThroughput.counts(sync, pids);
            double cpu = BloomKafkaThroughput.serverCpu(pids) - cpuBefore;
            long fsync = syncAfter[4] - syncBefore[4];
            long fullsync = syncAfter[5] - syncBefore[5];
            if (fsync != 0 || fullsync != 0) throw new AssertionError("Unexpected measured WAL sync");
            Arrays.sort(latency);
            int records = batches * shape.records();
            System.out.printf("batches=%d records_per_batch=%d record_bytes=%d records=%d seconds=%.6f records_s=%.2f payload_mib_s=%.3f p50_batch_ack_ms=%.3f p99_batch_ack_ms=%.3f server_cpu_ms_per_batch=%.3f wal_fsync=%d wal_fullsync=%d%n",
                    batches, shape.records(), shape.bytes(), records, seconds, records / seconds,
                    (long) records * shape.bytes() / 1048576.0 / seconds, latency[batches / 2],
                    latency[(int) Math.ceil(batches * .99) - 1], cpu * 1000 / batches, fsync, fullsync);
            for (String metric : List.of("batch-size-avg", "batch-size-max", "request-size-max", "records-per-request-avg", "record-retry-total"))
                System.out.printf("%s=%.3f%n", metric, BloomKafkaThroughput.metric(producer, metric));
        }
        test.verify(args[0]);
    }
}
