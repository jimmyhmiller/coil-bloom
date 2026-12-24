import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaRaftBytes {
    static final int BYTES = 1024, WARM = 64;
    static final String TOPIC = "raft-bytes";
    static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    static final OperatingSystemMXBean OS =
        (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    record Batch(long start, List<CompletableFuture<Long>> completions) { }

    static byte[] value(MappedByteBuffer data, int sequence) {
        byte[] bytes = new byte[BYTES];
        data.get((sequence - 1) * BYTES, bytes);
        return bytes;
    }

    static Batch send(KafkaProducer<byte[], byte[]> producer, MappedByteBuffer data, int first, int count) {
        long start = System.nanoTime();
        List<CompletableFuture<Long>> completions = new ArrayList<>(count);
        for (int i = first; i < first + count; i++) {
            int sequence = i;
            var completion = new CompletableFuture<Long>();
            completions.add(completion);
            producer.send(new ProducerRecord<>(TOPIC, 0, null, value(data, sequence)), (metadata, error) -> {
                if (error != null) completion.completeExceptionally(error);
                else if (metadata.offset() != sequence - 1L || metadata.partition() != 0)
                    completion.completeExceptionally(new IllegalStateException("ack offset for " + sequence));
                else completion.complete(System.nanoTime());
            });
        }
        return new Batch(start, completions);
    }

    static long finish(Batch batch) throws Exception {
        long end = batch.start();
        for (var completion : batch.completions())
            end = Math.max(end, completion.get(10, TimeUnit.SECONDS));
        return end - batch.start();
    }

    static String isr(Admin admin) throws Exception {
        var info = admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10, TimeUnit.SECONDS)
            .get(TOPIC).partitions().getFirst();
        return info.isr().stream().map(node -> Integer.toString(node.id())).sorted().toList().toString();
    }

    static void waitForIsr(Admin admin, String expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            try {
                if (isr(admin).equals(expected)) {
                    admin.listOffsets(Map.of(PARTITION, OffsetSpec.latest())).all().get(10, TimeUnit.SECONDS);
                    return;
                }
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof RetriableException)) throw error;
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("ISR did not converge to all three brokers");
    }

    static double cpu(String pid) throws Exception {
        var process = new ProcessBuilder("/bin/ps", "-o", "time=", "-p", pid).start();
        String measurement = new String(process.getInputStream().readAllBytes()).trim();
        if (process.waitFor() != 0 || measurement.isEmpty()) return -1;
        double seconds = 0;
        for (String component : measurement.split(":")) seconds = seconds * 60 + Double.parseDouble(component);
        return seconds;
    }

    static void verify(String bootstrap, MappedByteBuffer data, int count) {
        try (var consumer = new KafkaConsumer<byte[], byte[]>(
                Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(PARTITION));
            consumer.seek(PARTITION, 0);
            int sequence = 1;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (sequence <= count && System.nanoTime() < deadline) {
                for (var rec : consumer.poll(Duration.ofMillis(100))) {
                    if (sequence > count || rec.offset() != sequence - 1L
                            || !Arrays.equals(rec.value(), value(data, sequence)))
                        throw new IllegalStateException("fetch payload or sequence at " + sequence);
                    sequence++;
                }
            }
            if (sequence != count + 1) throw new IllegalStateException("incomplete fetch");
        }
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        double seconds = Double.parseDouble(args[1]);
        int batch = Integer.parseInt(args[2]), inflight = Integer.parseInt(args[3]);
        String[] pids = args[5].split(",");
        String mode = args.length > 6 ? args[6] : "native-default";
        boolean gateway = mode.equals("gateway");
        boolean idem = mode.equals("native-default");
        String expected = gateway ? "[0, 1, 2]" : "[1, 2, 3]";
        try (var source = FileChannel.open(Path.of(args[4]));
             var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            var data = source.map(FileChannel.MapMode.READ_ONLY, 0, source.size());
            if (!gateway) {
                admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 3)
                    .configs(Map.of("min.insync.replicas", "2", "cleanup.policy", "delete"))))
                    .all().get(30, TimeUnit.SECONDS);
            }
            waitForIsr(admin, expected);
            var producerConfig = new HashMap<String, Object>(Map.of(
                "bootstrap.servers", bootstrap, "acks", "all", "enable.idempotence", idem, "retries", idem ? Integer.MAX_VALUE : 0,
                "compression.type", "none", "max.in.flight.requests.per.connection", inflight,
                "batch.size", 66600, "linger.ms", 1, "delivery.timeout.ms", 12000,
                "request.timeout.ms", 10000));
            List<Long> latencies = new ArrayList<>();
            double[] brokerCpu = new double[pids.length];
            double wall, clientCpu;
            int sequence = 1;
            try (var producer = new KafkaProducer<byte[], byte[]>(
                    producerConfig, new ByteArraySerializer(), new ByteArraySerializer())) {
                finish(send(producer, data, sequence, WARM));
                sequence += WARM;
                for (int i = 0; i < pids.length; i++) brokerCpu[i] = cpu(pids[i]);
                long cpu = OS.getProcessCpuTime();
                long start = System.nanoTime(), deadline = start + (long) (seconds * 1e9);
                var pending = new ArrayDeque<Batch>();
                while (System.nanoTime() < deadline) {
                    if (pending.size() == inflight) add(latencies, pending.removeFirst());
                    if (System.nanoTime() >= deadline) break;
                    if (sequence + batch > data.capacity() / BYTES)
                        throw new IllegalStateException("exhausted payload dataset");
                    pending.add(send(producer, data, sequence, batch));
                    sequence += batch;
                }
                while (!pending.isEmpty()) add(latencies, pending.removeFirst());
                wall = (System.nanoTime() - start) / 1e9;
                clientCpu = (OS.getProcessCpuTime() - cpu) / 1e9;
                for (int i = 0; i < pids.length; i++) brokerCpu[i] = cpu(pids[i]) - brokerCpu[i];
                var metrics = producer.metrics();
                for (var metric : metrics.entrySet()) {
                    if (metric.getKey().group().equals("producer-metrics")
                            && Set.of("batch-size-avg", "records-per-request-avg", "batch-size-max")
                                  .contains(metric.getKey().name()))
                        System.err.println(metric.getKey().name() + "=" + metric.getValue().metricValue());
                }
            }
            if (!isr(admin).equals(expected)) throw new IllegalStateException("ISR changed");
            verify(bootstrap, data, sequence - 1);
            int records = latencies.size();
            if (records != sequence - 1 - WARM || records == 0) throw new IllegalStateException("no observations");
            var sorted = latencies.stream().sorted().toList();
            System.out.printf(Locale.ROOT, """
                {"variant":"%s","records":%d,"record_bytes":1024,"warmup":64,
                 "duration_target_s":%.4f,"duration_with_drain_s":%.9f,"batch":%d,"inflight_batches":%d,
                 "nodes":3,"partitions":1,"acks":"all","min_isr":2,"isr_before_after":%s,"idempotence":%b,
                 "compression":"none","producer_batch_bytes":66600,"producer_linger_ms":1,
                 "applied_per_s":%.5f,"payload_mib_s":%.6f,"p50_ms":%.6f,"p99_ms":%.6f,
                 "client_cpu_s":%.5f,"broker_cpu_s":%s,"sync_counts":null,"record_latency_ns":%s}
                """, gateway ? "coil-kafka-gateway" : "kafka-rf3-page-cache",
                records, seconds, wall, batch, inflight, expected, idem, records / wall, records / (1024 * wall),
                (sorted.get((records - 1) / 2) + sorted.get(records / 2)) / 2e6,
                sorted.get((int) Math.ceil(records * 0.99) - 1) / 1e6,
                clientCpu, Arrays.toString(brokerCpu), latencies);
        }
    }

    static void add(List<Long> latencies, Batch batch) throws Exception {
        long elapsed = finish(batch);
        for (int i = 0; i < batch.completions().size(); i++) latencies.add(elapsed);
    }
}
