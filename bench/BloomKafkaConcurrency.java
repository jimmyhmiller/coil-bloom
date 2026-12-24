import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.HashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class BloomKafkaConcurrency {
    private static final TopicPartition PARTITION = new TopicPartition("bloom", 0);
    record Shape(int records, int bytes) {
        int batchBytes() { return 61 + records * (bytes + 9); }
        Shape {
            if (records < 1 || records > 32 || bytes < 128 || bytes > 1024
                    || 61 + records * (bytes + 9) > 7168)
                throw new IllegalArgumentException("batch shape exceeds the supported 7,168-byte record batch");
        }
    }
    
    private static int setting(String name, int fallback) {
        return Integer.parseInt(System.getenv().getOrDefault(name, Integer.toString(fallback)));
    }

    record Ack(long offset, long value, long batchStart, long latency) {}
    record Window(List<Ack> acks, double seconds, double serverCpu, double clientCpu, long[] sync) {}

    private static final class Lane implements AutoCloseable {
        final KafkaProducer<byte[], byte[]> producer;
        final Shape shape;
        long sequence;

        Lane(String bootstrap, int id, Shape shape) {
            this.shape = shape;
            sequence = (long) id << 48;
            var config = new HashMap<>(BloomKafkaThroughput.producerConfig(bootstrap));
            config.put("batch.size", setting("BENCH_PRODUCER_BATCH_BYTES", shape.batchBytes() + 40));
            config.put("max.request.size", setting("BENCH_MAX_REQUEST_BYTES", 8192));
            config.put("client.id", "benchmark-" + id);
            producer = new KafkaProducer<>(config,
                    new ByteArraySerializer(), new ByteArraySerializer());
        }

        List<Ack> run(long start, long deadline) throws Exception {
            var result = new ArrayList<Ack>();
            while (System.nanoTime() < deadline) {
                long batchStart = System.nanoTime() - start;
                var completions = new ArrayList<CompletableFuture<Ack>>(shape.records());
                for (int i = 0; i < shape.records(); i++) {
                    long value = sequence++;
                    long submitted = System.nanoTime();
                    var completion = new CompletableFuture<Ack>();
                    completions.add(completion);
                    producer.send(new ProducerRecord<>(PARTITION.topic(), PARTITION.partition(), 1700000000000L + i,
                            null, BloomKafkaThroughput.payload(value, shape.bytes())), (metadata, error) -> {
                        if (error != null) completion.completeExceptionally(error);
                        else if (metadata.partition() != PARTITION.partition())
                            completion.completeExceptionally(new AssertionError("wrong partition " + metadata));
                        else completion.complete(new Ack(metadata.offset(), value, batchStart,
                                System.nanoTime() - submitted));
                    });
                }
                producer.flush();
                long first = completions.getFirst().get(8, TimeUnit.SECONDS).offset();
                for (int i = 0; i < shape.records(); i++) {
                    var ack = completions.get(i).get(8, TimeUnit.SECONDS);
                    if (ack.offset() != first + i) throw new AssertionError("noncontiguous batch " + ack);
                    result.add(ack);
                }
            }
            return result;
        }

        @Override
        public void close() {
            producer.close(Duration.ofSeconds(1));
        }
    }

    private static Window run(List<Lane> lanes, double seconds, long first, Path directory,
                              List<String> pids, Path marker) throws Exception {
        try (var pool = Executors.newFixedThreadPool(lanes.size())) {
            var gate = new CompletableFuture<Long>();
            var jobs = new ArrayList<Future<List<Ack>>>();
            for (Lane lane : lanes) jobs.add(pool.submit(() -> {
                long start = gate.get();
                return lane.run(start, start + (long) (seconds * 1e9));
            }));
            var beforeSync = BloomKafkaThroughput.counts(directory, pids);
            double beforeServer = BloomKafkaThroughput.serverCpu(pids);
            long beforeClient = BloomKafkaThroughput.HOST.getProcessCpuTime();
            long start = System.nanoTime();
            if (marker != null) Files.writeString(marker, Long.toString(start));
            gate.complete(start);
            var merged = new ArrayList<Ack>();
            for (var job : jobs) merged.addAll(job.get());
            double elapsed = (System.nanoTime() - start) / 1e9;
            double clientCpu = (BloomKafkaThroughput.HOST.getProcessCpuTime() - beforeClient) / 1e9;
            double serverCpu = BloomKafkaThroughput.serverCpu(pids) - beforeServer;
            var afterSync = BloomKafkaThroughput.counts(directory, pids);
            for (int i = 0; i < afterSync.length; i++) afterSync[i] -= beforeSync[i];
            merged.sort(Comparator.comparingLong(Ack::offset));
            for (int i = 0; i < merged.size(); i++) {
                if (merged.get(i).offset() != first + i)
                    throw new AssertionError("gap or duplicate acknowledgement at offset " + (first + i));
            }
            return new Window(merged, elapsed, serverCpu, clientCpu, afterSync);
        }
    }

    private static void verify(String bootstrap, List<Ack> expected, Shape shape) {
        var config = Map.<String, Object>of("bootstrap.servers", bootstrap,
                "enable.auto.commit", false, "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "fetch.max.wait.ms", 100, "fetch.max.bytes", 4096, "max.partition.fetch.bytes", 4096);
        var consumer = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        try {
            consumer.assign(List.of(PARTITION));
            consumer.seek(PARTITION, 0);
            int next = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(setting("BENCH_VERIFY_SECONDS", 180));
            while (next < expected.size() && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250)).records(PARTITION)) {
                    if (next >= expected.size() || record.offset() != next || record.key() != null ||
                            !Arrays.equals(BloomKafkaThroughput.payload(expected.get(next).value(), shape.bytes()), record.value()))
                        throw new AssertionError("unexpected fetched record at " + next);
                    next++;
                }
            }
            if (next != expected.size()) throw new AssertionError("fetched " + next + " expected " + expected.size());
            if (!consumer.poll(Duration.ofMillis(250)).isEmpty())
                throw new AssertionError("witnessed a record past the final successful offset");
            System.out.printf("full_stock_fetch_exact_records=%d exact_payload_bytes=%d offsets=[0,%d)%n", next, (long) next * shape.bytes(), next);
        } finally {
            consumer.close(Duration.ofSeconds(1));
        }
    }

    private static Window measuredWindow(List<Lane> lanes, double duration, long first,
                                         Path sync, List<String> pids, Path output,
                                         String target, String bootstrap) throws Exception {
        if (!target.equals("apache"))
            return run(lanes, duration, first, sync, pids, output.resolve("measuring"));
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap,
                     "default.api.timeout.ms", 5000, "request.timeout.ms", 2500));
             var writer = new PrintWriter(Files.newBufferedWriter(output.resolve("isr-samples.csv")));
             var monitor = Executors.newSingleThreadScheduledExecutor()) {
            var failure = new AtomicReference<Exception>();
            writer.println("monotonic_ns,isr_members,assigned_replicas");
            monitor.scheduleAtFixedRate(() -> {
                try {
                    var partition = admin.describeTopics(List.of(PARTITION.topic())).allTopicNames()
                            .get(5, TimeUnit.SECONDS).get(PARTITION.topic()).partitions().getFirst();
                    int isr = partition.isr().size();
                    int replicas = partition.replicas().size();
                    writer.printf("%d,%d,%d%n", System.nanoTime(), isr, replicas);
                    writer.flush();
                    if (isr != 3 || replicas != 3)
                        throw new IllegalStateException("expected ISR 3, observed " + isr);
                } catch (Exception e) {
                    failure.compareAndSet(null, e);
                }
            }, 0, 5, TimeUnit.SECONDS);
            var window = run(lanes, duration, first, sync, pids, output.resolve("measuring"));
            monitor.shutdown();
            if (!monitor.awaitTermination(6, TimeUnit.SECONDS))
                throw new IllegalStateException("ISR sampler did not finish");
            if (failure.get() != null) throw new IllegalStateException("ISR sample failed", failure.get());
            if (writer.checkError()) throw new IllegalStateException("could not write ISR sample");
            return window;
        }
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0], target = args[1];
        double warm = Double.parseDouble(args[2]), duration = Double.parseDouble(args[3]);
        Path sync = Path.of(args[4]), output = Path.of(args[6]);
        var pids = List.of(args[5].split(","));
        int count = Integer.parseInt(args[7]);
        var shape = new Shape(setting("BENCH_BATCH_RECORDS", 3), setting("BENCH_RECORD_BYTES", 1024));
        if (count < 1 || count > 8) throw new IllegalArgumentException("expected 1–8 producers");
        var lanes = new ArrayList<Lane>();
        try {
            for (int i = 0; i < count; i++) {
                var lane = new Lane(bootstrap, i, shape);
                lanes.add(lane);
                lane.producer.partitionsFor(PARTITION.topic());
            }
            var warmup = run(lanes, warm, 0, sync, pids, null);
            var measured = measuredWindow(lanes, duration, warmup.acks().size(), sync, pids, output, target, bootstrap);
            int n = measured.acks().size();
            if (n == 0) throw new AssertionError("empty measured window");
            var ordered = measured.acks().stream().mapToLong(Ack::latency).sorted().toArray();
            System.out.printf(Locale.ROOT,
                    "mode=%s producers=%d warmup_records=%d warmup_seconds=%.3f measurement_records=%d measurement_seconds=%.3f%n",
                    target, count, warmup.acks().size(), warmup.seconds(), n, measured.seconds());
            System.out.printf(Locale.ROOT,
                    "records_per_s=%.3f MiB_per_s=%.4f p50_ms=%.3f p99_ms=%.3f server_cpu_s=%.3f client_cpu_s=%.3f%n",
                    n / measured.seconds(), n * (double) shape.bytes() / (measured.seconds() * 1048576),
                    ordered[(int) Math.ceil(0.50 * n) - 1] / 1e6, ordered[(int) Math.ceil(0.99 * n) - 1] / 1e6,
                    measured.serverCpu(), measured.clientCpu());
            for (int i = 0; i < lanes.size(); i++) {
                var producer = lanes.get(i).producer;
                double bytes = BloomKafkaThroughput.metric(producer, "batch-size-avg");
                double records = BloomKafkaThroughput.metric(producer, "records-per-request-avg");
                double frame = BloomKafkaThroughput.metric(producer, "request-size-max");
                System.out.printf(Locale.ROOT,
                        "producer=%d batch_size_avg_bytes=%.3f records_per_request_avg=%.3f request_size_max_bytes=%.0f producer_queue_avg_ms=%.3f producer_queue_max_ms=%.3f%n",
                        i, bytes, records, frame, BloomKafkaThroughput.metric(producer, "record-queue-time-avg"),
                        BloomKafkaThroughput.metric(producer, "record-queue-time-max"));
                if (records != shape.records() || bytes != shape.batchBytes()
                        || !(frame > bytes && frame <= 8192))
                    throw new AssertionError("producer " + i + " did not match the wire workload");
            }
            System.out.println("warmup_sync_counters=" + Arrays.toString(warmup.sync()));
            System.out.println("measurement_sync_counters=" + Arrays.toString(measured.sync()));
            System.out.println("sync_counter_order=" + BloomKafkaThroughput.COUNTER_ORDER);
            try (var csv = new PrintWriter(Files.newBufferedWriter(output.resolve("latency.csv")))) {
                csv.println("offset,batch_start_ns,latency_ns,payload_id");
                for (var ack : measured.acks())
                    csv.printf("%d,%d,%d,%d%n", ack.offset(), ack.batchStart(), ack.latency(), ack.value());
                if (csv.checkError()) throw new IllegalStateException("could not write latency CSV");
            }
            var all = new ArrayList<Ack>(warmup.acks());
            all.addAll(measured.acks());
            verify(bootstrap, all, shape);
            if (measured.sync()[4] != 0 || measured.sync()[5] != 0)
                throw new AssertionError("data-log sync entered the measured window");
        } finally {
            for (Lane lane : lanes) lane.close();
        }
    }
}
