import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.nio.file.Path;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public final class BloomKafkaExtended {
    static final boolean DEEP = "1000".equals(System.getenv("BENCH_EXTENDED_DEPTH"));
    static final int RECORDS = 240;
    static final boolean SMALL_CONTROL = "1".equals(System.getenv("BENCH_EXTENDED_SMALL_CONTROL"));
    static final int BYTES = SMALL_CONTROL ? 256 : 1024;
        static final int PENDING = pendingBatches() * RECORDS;
    
    static int pendingBatches() {
        int batches = Integer.parseInt(System.getenv().getOrDefault("BENCH_EXTENDED_PENDING_BATCHES", "5"));
        if (batches < 1 || batches > 5) throw new IllegalArgumentException("Expected 1–5 pending batches");
        return batches;
    }

    record Ack(RecordMetadata metadata, long nanos, long completed) {}

    static byte[] value(int part, int offset) {
        return BloomKafkaThroughput.payload(((long) part << 32) | offset, BYTES);
    }

    static List<Ack> lane(KafkaProducer<byte[], byte[]> producer, int part, int first, int count,
                           CountDownLatch start) throws Exception {
        var pending = new ArrayDeque<CompletableFuture<Ack>>();
        var latencies = new ArrayList<Ack>();
        start.await();
        int sent = first;
        for (int offset = first; offset < first + count; offset++) {
            while (sent < first + count && pending.size() <= PENDING - RECORDS) {
                for (int i = 0; i < RECORDS; i++) {
                    var result = new CompletableFuture<Ack>();
                    long offered = System.nanoTime();
                    producer.send(new ProducerRecord<>("bloom", part, 1700000000000L, null, value(part, sent++)),
                            (metadata, error) -> {
                                if (error == null) {
                                    long completed = System.nanoTime();
                                    result.complete(new Ack(metadata, completed - offered, completed));
                                }
                                else result.completeExceptionally(error);
                            });
                    pending.add(result);
                }
            }
            Ack ack = pending.remove().get(30, TimeUnit.SECONDS);
            if (ack.metadata.partition() != part || ack.metadata.offset() != offset)
                throw new AssertionError("Incorrect acknowledged offset " + ack.metadata);
            latencies.add(ack);
        }
        return latencies;
    }

    static Runnable sampleDepth(List<KafkaProducer<byte[], byte[]>> producers, int[] maximum) {
        var metrics = producers.stream().map(producer -> producer.metrics().entrySet().stream()
                .filter(entry -> entry.getKey().group().equals("producer-metrics")
                        && entry.getKey().name().equals("requests-in-flight"))
                .findFirst().orElseThrow().getValue()).toList();
        return () -> {
            for (int lane = 0; lane < metrics.size(); lane++) {
                int depth = ((Number) metrics.get(lane).metricValue()).intValue();
                maximum[lane] = Math.max(maximum[lane], depth);
            }
        };
    }

    static boolean phase(List<KafkaProducer<byte[], byte[]>> producers, int first, int count, boolean timed,
                      Path sync, List<String> pids) throws Exception {
        var before = BloomKafkaThroughput.counts(sync, pids);
        var start = new CountDownLatch(1);
        var samples = new ArrayList<Long>();
        boolean observeDepth = timed && "1".equals(System.getenv("BENCH_SAMPLE_REQUEST_DEPTH"));
        int[] maximum = new int[producers.size()];
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
             var sampler = observeDepth ? Executors.newSingleThreadScheduledExecutor() : null) {
            var a = executor.submit(() -> lane(producers.get(0), 0, first, count, start));
            var b = executor.submit(() -> lane(producers.get(1), 1, first, count, start));
            if (timed) System.err.println("BENCH_WINDOW_START");
            long now = System.nanoTime();
            var sampleTask = sampler == null ? null
                    : sampler.scheduleAtFixedRate(sampleDepth(producers, maximum), 0, 5, TimeUnit.MILLISECONDS);
            start.countDown();
            List<Ack> firstLane, secondLane;
            try {
                firstLane = a.get(DEEP ? 600 : 90, TimeUnit.SECONDS);
                secondLane = b.get(DEEP ? 600 : 90, TimeUnit.SECONDS);
            } finally {
                if (sampleTask != null) sampleTask.cancel(false);
            }
            for (var sample : firstLane) samples.add(sample.nanos);
            for (var sample : secondLane) samples.add(sample.nanos);
            double sec = (System.nanoTime() - now) / 1e9;
            if (sampleTask != null) {
                sampler.submit(() -> {}).get();
                System.out.printf("requests_in_flight_sample_ms=5 max_p0=%d max_p1=%d%n", maximum[0], maximum[1]);
            }
            if (timed) System.err.println("BENCH_WINDOW_END");
            var after = BloomKafkaThroughput.counts(sync, pids);
            long syncs = after[4] - before[4], full = after[5] - before[5];
            System.out.printf("phase=%s records=%d seconds=%.6f wal_fsync=%d wal_fullsync=%d%n",
                    timed ? "measured" : "warm", 2*count, sec, syncs, full);
            boolean noSync = syncs == 0 && full == 0;
            if (timed && noSync) {
                int[] p0 = new int[(int)Math.ceil(sec)], p1 = new int[p0.length];
                for (var sample : firstLane) p0[(int)((sample.completed - now) / 1_000_000_000L)]++;
                for (var sample : secondLane) p1[(int)((sample.completed - now) / 1_000_000_000L)]++;
                for (int i = 0; i < p0.length; i++)
                    System.out.printf("ack_window=%d p0=%d p1=%d%n", i, p0[i], p1[i]);
                if (sec >= 11) {
                    var middle = new ArrayList<Long>();
                    int[] lanes = new int[2];
                    var byLane = List.of(firstLane, secondLane);
                    for (int lane = 0; lane < byLane.size(); lane++)
                        for (var sample : byLane.get(lane)) {
                            long elapsed = sample.completed - now;
                            if (elapsed >= 1_000_000_000L && elapsed < 11_000_000_000L) {
                                middle.add(sample.nanos);
                                lanes[lane]++;
                            }
                        }
                    if (!middle.isEmpty()) {
                        Collections.sort(middle);
                        System.out.printf("matched_window=[1s,11s) p0=%d p1=%d payload_mib_s=%.3f p50_ack_ms=%.3f p99_ack_ms=%.3f%n",
                                lanes[0], lanes[1], middle.size()*BYTES/(10.0*1048576),
                                percentile(middle, .50), percentile(middle, .99));
                    }
                }
                Collections.sort(samples);
                System.out.printf("records_s=%.2f payload_mib_s=%.3f p50_ack_ms=%.3f p99_ack_ms=%.3f p999_ack_ms=%.3f%n",
                        2.0*count/sec, 2.0*count*BYTES/(1048576*sec),
                        percentile(samples, .50), percentile(samples, .99), percentile(samples, .999));
            }
            return noSync;
        }
    }

    static double percentile(List<Long> samples, double quantile) {
        return samples.get((int)Math.ceil(quantile*samples.size()) - 1)/1e6;
    }

    static void readback(String bootstrap, int count) {
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false, "auto.offset.reset", "none",
                "fetch.max.bytes", 65536, "max.partition.fetch.bytes", 65536, "fetch.max.wait.ms", 50),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var parts = List.of(new TopicPartition("bloom", 0), new TopicPartition("bloom", 1));
            consumer.assign(parts);
            for (var part : parts) consumer.seek(part, 0);
            int[] offsets = {0, 0};
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEEP ? 240 : 120);
            while ((offsets[0] != count || offsets[1] != count) && System.nanoTime() < end) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    int p = record.partition(), offset = offsets[p]++;
                    if (offset >= count || record.offset() != offset || record.key() != null
                            || !Arrays.equals(value(p, offset), record.value()))
                        throw new AssertionError("Unexpected record " + p + "/" + record.offset());
                }
            }
            if (offsets[0] != count || offsets[1] != count || !consumer.poll(Duration.ofMillis(200)).isEmpty())
                throw new AssertionError("Incomplete or duplicate readback " + Arrays.toString(offsets));
            System.out.printf("exact_readback p0=[0,%d) p1=[0,%d)%n", count, count);
        }
    }

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT);
        int warmBatches = Integer.parseInt(args[2]);
        int measuredBatches = Integer.parseInt(args[3]);
        // Bound the benchmark corpus and disk use independently of the WAL.
        int maxBatches = switch (System.getenv().getOrDefault("BENCH_EXTENDED_DEPTH", "0")) {
            case "1000" -> 1000;
            case "1" -> 248;
            default -> 64;
        };
        if (warmBatches < 1 || measuredBatches < 1 || (long)warmBatches + measuredBatches > maxBatches)
            throw new IllegalArgumentException("Expected at most " + maxBatches + " logical batches per partition");
        int warm = warmBatches * RECORDS;
        int measured = measuredBatches * RECORDS;
        if (args[1].equals("recover")) {
            readback(args[0], warm + measured);
            return;
        }
        var sync = Path.of(args[4]);
        var pids = List.of(args[5].split(","));
        var producers = new ArrayList<KafkaProducer<byte[], byte[]>>();
        boolean noSync;
        try {
            for (int lane = 0; lane < 2; lane++) {
                var config = Map.<String, Object>of(
                        "bootstrap.servers", args[0], "client.id", "extended-" + lane,
                        "acks", "all", "compression.type", "none", "batch.size", SMALL_CONTROL ? 63900 : 248200,
                        "linger.ms", 100, "max.request.size", 278524, "request.timeout.ms", 5000,
                        "key.serializer", ByteArraySerializer.class, "value.serializer", ByteArraySerializer.class);
                if (!new ProducerConfig(config).getBoolean("enable.idempotence"))
                    throw new AssertionError("Expected default idempotence");
                var producer = new KafkaProducer<byte[], byte[]>(config);
                producers.add(producer);
                var partitions = producer.partitionsFor("bloom");
                if (partitions.size() != 2 || partitions.get(0).leader().id() != partitions.get(1).leader().id())
                    throw new AssertionError("Expected co-located partition leaders");
            }
            noSync = phase(producers, 0, warm, false, sync, pids);
            noSync &= phase(producers, warm, measured, true, sync, pids);
            for (int lane = 0; lane < producers.size(); lane++) {
                for (var metric : List.of("batch-size-avg", "batch-size-max", "request-size-max",
                        "records-per-request-avg", "record-retry-total"))
                    System.out.printf("lane=%d %s=%.3f%n", lane, metric,
                            BloomKafkaThroughput.metric(producers.get(lane), metric));
            }
        } finally {
            for (var producer : producers) producer.close(Duration.ofSeconds(2));
        }
        readback(args[0], warm + measured);
        if (!noSync) throw new AssertionError("Unexpected data log sync");
    }
}
