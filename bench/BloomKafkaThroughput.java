import java.io.PrintWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class BloomKafkaThroughput {
    private static final String TOPIC = "bloom";
    private static final int RECORD_BYTES = 1024;
    private static final int RECORDS_PER_BATCH = 3;
    private static final long TIMESTAMP = 1700000000000L;
    private static final int COUNTERS = 10;
    static final String COUNTER_ORDER = "fsync,F_FULLFSYNC,dir_fsync,dir_F_FULLFSYNC,"
            + "matched_fsync,matched_F_FULLFSYNC,wal_openat,wal_close,wal_write,wal_lseek";

    record Window(long first, long end, double seconds, double clientCpu, double serverCpu,
                  long[] syncs, double actualBatchBytes,
                  double recordsPerRequest, List<Long> latencies) {}

    private static double cpu(String pid) throws Exception {
        var process = new ProcessBuilder("/bin/ps", "-o", "time=", "-p", pid).start();
        String value = new String(process.getInputStream().readAllBytes()).trim();
        if (process.waitFor() != 0 || value.isEmpty()) throw new IllegalStateException("missing PID " + pid);
        double seconds = 0;
        for (String part : value.split(":")) seconds = 60 * seconds + Double.parseDouble(part);
        return seconds;
    }

    static double serverCpu(List<String> pids) throws Exception {
        double seconds = 0;
        for (String pid : pids) seconds += cpu(pid);
        return seconds;
    }

    static long[] counts(Path directory, List<String> pids) throws Exception {
        var totals = new long[COUNTERS];
        for (String pid : pids) {
            var bytes = ByteBuffer.wrap(Files.readAllBytes(directory.resolve(pid + ".bin")))
                    .order(ByteOrder.nativeOrder());
            for (int i = 0; i < COUNTERS; i++) totals[i] += bytes.getLong();
        }
        return totals;
    }

    static double metric(KafkaProducer<byte[], byte[]> producer, String name) {
        return producer.metrics().entrySet().stream()
                .filter(entry -> entry.getKey().group().equals("producer-metrics")
                        && entry.getKey().name().equals(name))
                .map(entry -> ((Number) entry.getValue().metricValue()).doubleValue())
                .findFirst().orElse(Double.NaN);
    }

    static byte[] payload(long sequence) {
        return payload(sequence, RECORD_BYTES);
    }

    static byte[] payload(long sequence, int size) {
        var bytes = new byte[size];
        ByteBuffer.wrap(bytes).putLong(sequence);
        for (int i = 8; i < bytes.length; i++) bytes[i] = (byte) (sequence * 31 + i);
        return bytes;
    }
    static final com.sun.management.OperatingSystemMXBean HOST =
            java.lang.management.ManagementFactory.getPlatformMXBean(
                    com.sun.management.OperatingSystemMXBean.class);

    private static Window run(KafkaProducer<byte[], byte[]> producer, double duration, long first,
                              Path syncDirectory, List<String> pids, Path marker,
                              PrintWriter raw) throws Exception {
        var latencies = new ArrayList<Long>();
        var before = counts(syncDirectory, pids);
        double beforeCpu = serverCpu(pids);
        long beforeClient = HOST.getProcessCpuTime();
        long started = System.nanoTime();
        long deadline = started + (long) (duration * 1_000_000_000L);
        if (marker != null) Files.writeString(marker, Long.toString(started));
        long sequence = first;
        while (System.nanoTime() < deadline) {
            var completions = new ArrayList<CompletableFuture<Long>>(RECORDS_PER_BATCH);
            long batchStart = System.nanoTime();
            for (int record = 0; record < RECORDS_PER_BATCH; record++) {
                long offset = sequence + record;
                long submitted = System.nanoTime();
                var completion = new CompletableFuture<Long>();
                completions.add(completion);
                producer.send(new ProducerRecord<>(TOPIC, 0, TIMESTAMP + record, null, payload(offset)),
                        (metadata, error) -> {
                            if (error != null) completion.completeExceptionally(error);
                            else if (metadata.partition() != 0 || metadata.offset() != offset)
                                completion.completeExceptionally(new AssertionError("expected offset " + offset
                                        + ", got " + metadata.offset()));
                            else completion.complete(System.nanoTime() - submitted);
                        });
            }
            producer.flush();
            for (int i = 0; i < completions.size(); i++) {
                long rtt = completions.get(i).get(8, TimeUnit.SECONDS);
                latencies.add(rtt);
                if (raw != null) raw.printf("%d,%d,%d%n", sequence + i, batchStart - started, rtt);
            }
            sequence += RECORDS_PER_BATCH;
        }
        long stopped = System.nanoTime();
        long afterClient = HOST.getProcessCpuTime();
        double afterCpu = serverCpu(pids);
        var after = counts(syncDirectory, pids);
        for (int i = 0; i < after.length; i++) after[i] -= before[i];
        return new Window(first, sequence, (stopped - started) / 1e9, (afterClient - beforeClient) / 1e9,
                afterCpu - beforeCpu, after, metric(producer, "batch-size-avg"),
                metric(producer, "records-per-request-avg"), latencies);
    }

    private static void ensureIsr(String bootstrap, boolean prepare) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap,
                "default.api.timeout.ms", 10000, "request.timeout.ms", 5000))) {
            if (prepare) {
                admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 3).configs(Map.of(
                        "min.insync.replicas", "3",
                        "retention.ms", "-1", "retention.bytes", "-1",
                        "flush.messages", "9223372036854775807",
                        "flush.ms", "9223372036854775807")))).all().get(15, TimeUnit.SECONDS);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            do {
                try {
                    var partition = admin.describeTopics(List.of(TOPIC)).allTopicNames()
                            .get(5, TimeUnit.SECONDS).get(TOPIC).partitions().getFirst();
                    if (partition.isr().size() == 3 && partition.replicas().size() == 3) {
                        System.out.println("apache_isr=" + partition.isr().stream().map(n -> n.id()).sorted().toList());
                        return;
                    }
                } catch (java.util.concurrent.ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException)
                            && !(e.getCause() instanceof org.apache.kafka.common.errors.LeaderNotAvailableException)) throw e;
                }
                Thread.sleep(100);
            } while (System.nanoTime() < deadline);
            throw new IllegalStateException("Kafka ISR never reached all three replicas");
        }
    }

    private static void verifyPayloadSamples(String bootstrap, long end) {
        var config = new HashMap<String, Object>(Map.of("bootstrap.servers", bootstrap,
                "enable.auto.commit", false, "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "fetch.max.wait.ms", 100, "fetch.max.bytes", 4096, "max.partition.fetch.bytes", 4096));
        var part = new TopicPartition(TOPIC, 0);
        try (var consumer = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(part));
            for (long start : new long[]{0, end - RECORDS_PER_BATCH}) {
                consumer.seek(part, start);
                long next = start;
                long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                while (next < start + RECORDS_PER_BATCH && System.nanoTime() < limit) {
                    for (var record : consumer.poll(Duration.ofMillis(250)).records(part)) {
                        if (next >= start + RECORDS_PER_BATCH) break;
                        if (record.offset() != next || record.key() != null || !Arrays.equals(payload(next), record.value()))
                            throw new AssertionError("unexpected sampled record at offset " + next);
                        next++;
                    }
                }
                if (next != start + RECORDS_PER_BATCH) throw new AssertionError("short sampled range at " + start);
                System.out.printf("sampled_fetch_exact_offsets=[%d,%d)%n", start, next);
            }
            consumer.close(Duration.ofSeconds(1));
        }
    }

    static Map<String, Object> producerConfig(String bootstrap) {
        return Map.<String, Object>ofEntries(
                Map.entry("bootstrap.servers", bootstrap), Map.entry("acks", "all"),
                Map.entry("compression.type", "none"), Map.entry("enable.idempotence", false),
                Map.entry("batch.size", 3200), Map.entry("linger.ms", 1000),
                Map.entry("max.request.size", 4096), Map.entry("request.timeout.ms", 3000),
                Map.entry("delivery.timeout.ms", 7000), Map.entry("retries", 0),
                Map.entry("max.in.flight.requests.per.connection", 1),
                Map.entry("metadata.max.age.ms", 10000));
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0], mode = args[1];
        if (mode.equals("prepare-apache") || mode.equals("isr")) {
            ensureIsr(bootstrap, mode.equals("prepare-apache"));
            return;
        }
        double warm = Double.parseDouble(args[2]), duration = Double.parseDouble(args[3]);
        Path sync = Path.of(args[4]), target = Path.of(args[6]);
        var pids = List.of(args[5].split(","));
        var config = producerConfig(bootstrap);
        try (var producer = new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
             var raw = new PrintWriter(Files.newBufferedWriter(target.resolve("latency.csv")))) {
            producer.partitionsFor(TOPIC);
            var warmup = run(producer, warm, 0, sync, pids, null, null);
            raw.println("offset,batch_start_ns,latency_ns");
            var measured = run(producer, duration, warmup.end(), sync, pids, target.resolve("measuring"), raw);
            long[] ordered = measured.latencies().stream().mapToLong(Long::longValue).sorted().toArray();
            int count = ordered.length;
            double p50 = ordered[(int)Math.ceil(0.50 * count) - 1] / 1e6;
            double p99 = ordered[(int)Math.ceil(0.99 * count) - 1] / 1e6;
            System.out.printf(java.util.Locale.ROOT,
                    "mode=%s warmup_records=%d warmup_seconds=%.3f measurement_records=%d measurement_seconds=%.3f%n",
                    mode, warmup.end(), warmup.seconds(), count, measured.seconds());
            System.out.printf(java.util.Locale.ROOT,
                    "records_per_s=%.3f MiB_per_s=%.4f p50_ms=%.3f p99_ms=%.3f server_cpu_s=%.3f client_cpu_s=%.3f%n",
                    count / measured.seconds(), count * RECORD_BYTES / (measured.seconds() * 1048576),
                    p50, p99, measured.serverCpu(), measured.clientCpu());
            System.out.printf(java.util.Locale.ROOT,
                    "batch_size_avg_bytes=%.3f records_per_request_avg=%.3f offsets=[%d,%d)%n",
                    measured.actualBatchBytes(), measured.recordsPerRequest(), measured.first(), measured.end());
            System.out.printf(java.util.Locale.ROOT, "producer_queue_avg_ms=%.3f producer_queue_max_ms=%.3f%n",
                    metric(producer, "record-queue-time-avg"), metric(producer, "record-queue-time-max"));
            System.out.println("warmup_sync_counters=" + Arrays.toString(warmup.syncs()));
            System.out.println("measurement_sync_counters=" + Arrays.toString(measured.syncs()));
            System.out.println("sync_counter_order=" + COUNTER_ORDER);
            if (measured.recordsPerRequest() != 3.0 || Math.abs(measured.actualBatchBytes() - 3160) > 1) {
                throw new AssertionError("batching differs from the matched three-record payload");
            }
            verifyPayloadSamples(bootstrap, measured.end());
        }
    }
}
