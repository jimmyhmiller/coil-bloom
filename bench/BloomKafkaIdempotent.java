import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public final class BloomKafkaIdempotent {
    static final int BYTES = 1024;
    static final List<TopicPartition> PARTITIONS = List.of(new TopicPartition("bloom", 0), new TopicPartition("bloom", 1));

    record Ack(RecordMetadata metadata, long nanos) {}
    record Sent(long id, CompletableFuture<Ack> future) {}

    static void topology(String bootstrap, boolean create) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            if (create) {
                var topic = new NewTopic("bloom", Map.of(0, List.of(1, 2, 3), 1, List.of(1, 2, 3)));
                admin.createTopics(List.of(topic.configs(Map.of("min.insync.replicas","3","retention.ms","-1",
                        "retention.bytes","-1","flush.messages","9223372036854775807",
                        "flush.ms","9223372036854775807")))).all().get(20, TimeUnit.SECONDS);
            }
            for (int attempt = 0; attempt < 80; attempt++) {
                try {
                    var parts = admin.describeTopics(List.of("bloom")).allTopicNames().get(8, TimeUnit.SECONDS)
                            .get("bloom").partitions();
                    if (parts.size() == 2 && parts.stream().allMatch(p -> p.leader() != null
                            && p.leader().id() == 1 && p.isr().size() == 3 && p.replicas().size() == 3)) {
                        System.out.println("RF3, ISR3, both leaders=1 " + parts);
                        return;
                    }
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException)
                            && !(e.getCause() instanceof org.apache.kafka.common.errors.LeaderNotAvailableException)) throw e;
                }
                Thread.sleep(100);
            }
            throw new AssertionError("Expected both Kafka leaders at broker 1 with RF3 and ISR3");
        }
    }

    static long run(KafkaProducer<byte[], byte[]> producer, long first, double seconds,
                    Path sync, List<String> pids, Path folder, boolean measure) throws Exception {
        var latencies = new ArrayList<Long>();
        var pending = new ArrayDeque<Sent>();
        var syncBefore = BloomKafkaThroughput.counts(sync, pids);
        long next = first;
        long start = System.nanoTime();
        long deadline = start + (long)(seconds * 1e9);
        if (measure) System.err.println("BENCH_WINDOW_START");
        try (var csv = Files.newBufferedWriter(folder.resolve(measure ? "latency.csv" : "warmup.csv"))) {
            for (;;) {
                while (pending.size() < 32 && System.nanoTime() < deadline) {
                    long id = next++;
                    var ack = new CompletableFuture<Ack>();
                    long offered = System.nanoTime();
                    producer.send(new ProducerRecord<>("bloom", (int)(id % 2), null,
                            BloomKafkaThroughput.payload(id, BYTES)), (metadata, failure) -> {
                        if (failure == null) ack.complete(new Ack(metadata, System.nanoTime() - offered));
                        else ack.completeExceptionally(failure);
                    });
                    pending.add(new Sent(id, ack));
                }
                if (pending.isEmpty()) break;
                var sent = pending.remove();
                var ack = sent.future().get(30, TimeUnit.SECONDS);
                var result = ack.metadata();
                if (result.partition() != sent.id() % 2 || result.offset() != sent.id() / 2)
                    throw new AssertionError("Unexpected ACK for " + sent.id() + ": " + result);
                // Use callback latency for samples, recorded independently of drain order below.
                long elapsed = ack.nanos();
                latencies.add(elapsed);
                csv.write(sent.id() + "," + elapsed + "\n");
            }
            // Match the next window's parity to the actual offered record count.
        }
        double elapsed = (System.nanoTime() - start) / 1e9;
        if (measure) System.err.println("BENCH_WINDOW_END");
        var delta = BloomKafkaThroughput.counts(sync, pids);
        for (int i = 0; i < delta.length; i++) delta[i] -= syncBefore[i];
        if (delta[4] != 0 || delta[5] != 0) throw new AssertionError("Measured data sync " + Arrays.toString(delta));
        Collections.sort(latencies);
        int n = latencies.size();
        System.out.printf("%s records=%d seconds=%.3f records_per_s=%.2f MiB_per_s=%.3f p50_ms=%.3f p99_ms=%.3f sync=%s%n",
                measure ? "measurement" : "warmup", n, elapsed, n/elapsed,
                n/elapsed*BYTES/1048576, latencies.get(n/2)/1e6, latencies.get((int)(n*.99))/1e6,
                Arrays.toString(delta));
        return next;
    }

    static void verify(String bootstrap, long end) {
        var cfg = Map.<String, Object>of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "none", "fetch.max.wait.ms", 100);
        try (var consumer = new KafkaConsumer<byte[], byte[]>(cfg, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(PARTITIONS);
            long[] offsets = {0,0};
            long[] targets = {(end+1)/2,end/2};
            for (var part : PARTITIONS) consumer.seek(part, 0);
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
            while (!Arrays.equals(offsets, targets) && System.nanoTime() < limit) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    int p = record.partition();
                    if (record.offset() != offsets[p] || offsets[p] >= targets[p] || record.key() != null
                            || !Arrays.equals(record.value(), BloomKafkaThroughput.payload(2*offsets[p]+p,BYTES)))
                        throw new AssertionError("Unexpected exact readback at partition " + p + " offset " + offsets[p]);
                    offsets[p]++;
                }
            }
            if (!Arrays.equals(offsets, targets) || !consumer.poll(Duration.ofMillis(250)).isEmpty())
                throw new AssertionError("Unexpected final offsets " + Arrays.toString(offsets));
            System.out.printf("full_stock_fetch_exact_records=%d exact_payload_bytes=%d p0=[0,%d) p1=[0,%d)%n",
                    end, end*BYTES, offsets[0], offsets[1]);
        }
    }

    static final int BULK_BATCH_RECORDS = 6;
    static final int BULK_PENDING = 48;
    // Absolute cap per partition for fixture and oracle size. The run must
    // finish its offered duration without reaching this cap.
    static final int BULK_PARTITION_RECORDS = 72_000;

    record BulkResult(long next, List<Long> latencies) {}

    static final class BulkReadback {
        final List<java.util.concurrent.atomic.AtomicLongArray> ids = List.of(
                new java.util.concurrent.atomic.AtomicLongArray(BULK_PARTITION_RECORDS),
                new java.util.concurrent.atomic.AtomicLongArray(BULK_PARTITION_RECORDS));
        final java.util.concurrent.atomic.AtomicIntegerArray counts = new java.util.concurrent.atomic.AtomicIntegerArray(2);

        void record(int partition, long offset, long id) {
            int slot = Math.toIntExact(offset);
            if (slot < 0 || slot >= BULK_PARTITION_RECORDS || !ids.get(partition).compareAndSet(slot, 0, id + 1))
                throw new AssertionError("Duplicate or out-of-budget ACK at " + partition + "/" + offset);
            counts.incrementAndGet(partition);
        }
    }

    static BulkResult bulkLane(KafkaProducer<byte[], byte[]> producer, int lane,
                               long first, long deadline, BulkReadback readback) throws Exception {
        var pending = new ArrayDeque<Sent>();
        var latencies = new ArrayList<Long>();
        long next = first;
        long[] last = {-1, -1};
        while (true) {
            while (pending.size() <= BULK_PENDING - BULK_BATCH_RECORDS && System.nanoTime() < deadline) {
                int partition = (int)((next / BULK_BATCH_RECORDS + lane) % 2);
                for (int n = 0; n < BULK_BATCH_RECORDS; n++) {
                    long id = ((long)lane << 32) | next++;
                    var ack = new CompletableFuture<Ack>();
                    long offered = System.nanoTime();
                    producer.send(new ProducerRecord<>("bloom", partition, null, BloomKafkaThroughput.payload(id, BYTES)),
                            (metadata, failure) -> {
                                if (failure == null) ack.complete(new Ack(metadata, System.nanoTime() - offered));
                                else ack.completeExceptionally(failure);
                            });
                    pending.add(new Sent(id, ack));
                }
            }
            if (pending.isEmpty()) break;
            var sent = pending.remove();
            var ack = sent.future().get(30, TimeUnit.SECONDS);
            var metadata = ack.metadata();
            int partition = metadata.partition();
            long ordinal = sent.id() & 0xffffffffL;
            if (partition != (ordinal / BULK_BATCH_RECORDS + lane) % 2 || metadata.offset() <= last[partition])
                throw new AssertionError("Unexpected lane ACK " + sent.id() + " " + metadata);
            last[partition] = metadata.offset();
            readback.record(partition, metadata.offset(), sent.id());
            latencies.add(ack.nanos());
        }
        return new BulkResult(next, latencies);
    }

    static long[] bulkPhase(List<KafkaProducer<byte[], byte[]>> producers, long[] first, double seconds,
                            Path sync, List<String> pids, Path folder, boolean timed, BulkReadback readback) throws Exception {
        var syncBefore = BloomKafkaThroughput.counts(sync, pids);
        var latencies = new ArrayList<Long>();
        var next = first.clone();
        long start = System.nanoTime();
        long deadline = start + (long)(seconds * 1e9);
        if (timed) System.err.println("BENCH_WINDOW_START");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new ArrayList<Future<BulkResult>>();
            for (int lane = 0; lane < producers.size(); lane++) {
                int index = lane;
                results.add(executor.submit(() -> bulkLane(producers.get(index), index, first[index], deadline, readback)));
            }
            for (int lane = 0; lane < producers.size(); lane++) {
                var result = results.get(lane).get(90, TimeUnit.SECONDS);
                next[lane] = result.next();
                latencies.addAll(result.latencies());
            }
        }
        double elapsed = (System.nanoTime() - start) / 1e9;
        if (timed) System.err.println("BENCH_WINDOW_END");
        var delta = BloomKafkaThroughput.counts(sync, pids);
        for (int i = 0; i < delta.length; i++) delta[i] -= syncBefore[i];
        if (delta[4] != 0 || delta[5] != 0) throw new AssertionError("Measured data sync " + Arrays.toString(delta));
        latencies.sort(null);
        try (var csv = Files.newBufferedWriter(folder.resolve(timed ? "latency.csv" : "warmup.csv"))) {
            for (long latency : latencies) csv.write(latency + "\n");
        }
        long[] laneCounts = new long[next.length];
        for (int lane = 0; lane < next.length; lane++) laneCounts[lane] = next[lane] - first[lane];
        System.out.printf("%s lane_records=%s%n", timed ? "measurement" : "warmup", Arrays.toString(laneCounts));
        int n = latencies.size();
        System.out.printf("%s records=%d seconds=%.3f records_per_s=%.2f MiB_per_s=%.3f p50_ms=%.3f p99_ms=%.3f p999_ms=%.3f sync=%s%n",
                timed ? "measurement" : "warmup", n, elapsed, n / elapsed, n / elapsed * BYTES / 1048576,
                latencies.get(n / 2) / 1e6, latencies.get((int)((n-1)*.99)) / 1e6,
                latencies.get((int)((n-1)*.999)) / 1e6, Arrays.toString(delta));
        return next;
    }

    static void verifyBulk(String bootstrap, BulkReadback readback, long expected) {
        var cfg = Map.<String, Object>of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "none", "fetch.max.wait.ms", 100);
        try (var consumer = new KafkaConsumer<byte[], byte[]>(cfg, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(PARTITIONS);
            int[] offsets = {0, 0};
            int[] targets = {readback.counts.get(0), readback.counts.get(1)};
            if (targets[0] + targets[1] != expected)
                throw new AssertionError("Acknowledged offsets do not cover every submitted record");
            for (var part : PARTITIONS) consumer.seek(part, 0);
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(240);
            while (!Arrays.equals(offsets, targets) && System.nanoTime() < limit) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    int p = record.partition();
                    int offset = offsets[p];
                    if (record.offset() != offset || offset >= targets[p] || record.key() != null)
                        throw new AssertionError("Unexpected stock offset " + record.offset() + " at " + p + "/" + offset);
                    long id = readback.ids.get(p).get(offset) - 1;
                    if (id < 0 || !Arrays.equals(record.value(), BloomKafkaThroughput.payload(id, BYTES)))
                        throw new AssertionError("Unexpected value at " + p + "/" + offset);
                    offsets[p]++;
                }
            }
            if (!Arrays.equals(offsets, targets) || !consumer.poll(Duration.ofMillis(250)).isEmpty())
                throw new AssertionError("Unexpected final offsets " + Arrays.toString(offsets));
            System.out.printf("full_stock_fetch_exact_records=%d exact_payload_bytes=%d p0=[0,%d) p1=[0,%d)%n",
                    expected, expected * BYTES, offsets[0], offsets[1]);
        }
    }

    static void bulk(String[] args, Map<String, Object> cfg, int lanes) throws Exception {
        if (lanes < 2 || lanes > 4) throw new IllegalArgumentException("Expected 2–4 producer lanes");
        var producers = new ArrayList<KafkaProducer<byte[], byte[]>>();
        var readback = new BulkReadback();
        var first = new long[lanes];
        var allPids = List.of(args[5].split(","));
        var sync = Path.of(args[4]);
        var folder = Path.of(args[6]);
        try {
            for (int lane = 0; lane < lanes; lane++) {
                cfg.put("client.id", "bulk-" + lane);
                var producer = new KafkaProducer<byte[], byte[]>(cfg);
                producers.add(producer);
                var parts = producer.partitionsFor("bloom");
                if (parts.size() != 2 || parts.get(0).leader().id() != parts.get(1).leader().id())
                    throw new AssertionError("Expected two co-located partition leaders");
                // Allocate each stock producer identity before the timed windows.
                // Distinct seed IDs keep the record oracle independent of arrival order.
                for (int p = 0; p < 2; p++) {
                    long id = (1L << 62) + 2L * lane + p;
                    var sent = producer.send(new ProducerRecord<>("bloom", p, null, BloomKafkaThroughput.payload(id, BYTES)));
                    var ack = sent.get(25, TimeUnit.SECONDS);
                    if (ack.partition() != p) throw new AssertionError("Unexpected seed partition");
                    readback.record(p, ack.offset(), id);
                }
            }
            System.out.printf("bulk_producers=%d record_bytes=%d records_per_submission=%d pending_per_producer=%d partition_record_cap=%d%n",
                    lanes, BYTES, BULK_BATCH_RECORDS, BULK_PENDING, BULK_PARTITION_RECORDS);
            var warm = bulkPhase(producers, first, Double.parseDouble(args[2]), sync, allPids, folder, false, readback);
            var end = bulkPhase(producers, warm, Double.parseDouble(args[3]), sync, allPids, folder, true, readback);
            for (int lane = 0; lane < producers.size(); lane++) {
                var producer = producers.get(lane);
                for (String metric : List.of("batch-size-avg", "batch-size-max", "records-per-request-avg", "request-size-max",
                                             "record-queue-time-avg", "record-retry-total"))
                    System.out.printf("producer=%d %s=%.3f%n", lane, metric, BloomKafkaThroughput.metric(producer, metric));
            }
            verifyBulk(args[0], readback, Arrays.stream(end).sum() + 2L*lanes);
        } finally {
            for (var producer : producers) producer.close(Duration.ofSeconds(10));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args[1].equals("prepare") || args[1].equals("isr")) {
            topology(args[0], args[1].equals("prepare"));
            return;
        }
        int inflight = Integer.parseInt(System.getenv("BENCH_IDEMP_INFLIGHT"));
        int requestBytes = Integer.parseInt(System.getenv().getOrDefault("BENCH_IDEMP_REQUEST_BYTES", "8192"));
        int bulkLanes = Integer.parseInt(System.getenv().getOrDefault("BENCH_IDEMP_BULK_PRODUCERS", "0"));
        var cfg = new HashMap<String,Object>(Map.of("bootstrap.servers", args[0], "key.serializer", ByteArraySerializer.class,
                "value.serializer", ByteArraySerializer.class, "acks", "all", "compression.type", "none",
                "batch.size", bulkLanes == 0 ? 1100 : 6400, "linger.ms", 5, "request.timeout.ms", 5000,
                "delivery.timeout.ms", 30000, "max.request.size", requestBytes));
        if (inflight != 5) cfg.put("max.in.flight.requests.per.connection", inflight);
        boolean idempotent = !"0".equals(System.getenv("BENCH_ENABLE_IDEMPOTENCE"));
        if (!idempotent) cfg.put("enable.idempotence", false);
        var effective = new ProducerConfig(cfg);
        if (effective.getBoolean("enable.idempotence") != idempotent || effective.getInt("max.in.flight.requests.per.connection") != inflight)
            throw new AssertionError("Unexpected producer defaults");
        if (bulkLanes != 0) {
            if (!idempotent) throw new IllegalArgumentException("Bulk profile requires default idempotence");
            bulk(args, cfg, bulkLanes);
            return;
        }
        try (var producer = new KafkaProducer<byte[], byte[]>(cfg)) {
            var partitions = producer.partitionsFor("bloom");
            if (partitions.size() != 2 || partitions.get(0).leader().id() != partitions.get(1).leader().id())
                throw new AssertionError("Expected two co-located leaders " + partitions);
            Path sync=Path.of(args[4]), folder=Path.of(args[6]);
            var pids=List.of(args[5].split(","));
            // Seed both partitions and initialize the producer before timing.
            for (int p=0; p<2; p++) {
                var ack=producer.send(new ProducerRecord<>("bloom",p,null,BloomKafkaThroughput.payload(p,BYTES))).get(25,TimeUnit.SECONDS);
                if (ack.offset()!=0 || ack.partition()!=p) throw new AssertionError("Nonempty log");
            }
            long warm=run(producer,2,Double.parseDouble(args[2]),sync,pids,folder,false);
            long end=run(producer,warm,Double.parseDouble(args[3]),sync,pids,folder,true);
            for (String metric : List.of("batch-size-avg","records-per-request-avg","request-size-max","record-queue-time-avg","record-retry-total"))
                System.out.printf("%s=%.3f%n", metric, BloomKafkaThroughput.metric(producer,metric));
            verify(args[0],end);
        }
    }
}
