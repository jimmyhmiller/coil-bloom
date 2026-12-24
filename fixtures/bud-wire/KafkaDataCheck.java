import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Assignment;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaDataCheck {
    private static final int[] SMALL_VALUES = {400, 600, 100, 400};
    private static final int[] WIDE_FAILOVER_VALUES = {400, 65464, 400, 65464, 400, 400};
    private static final int[] WIDE_LOST_ACK_VALUES = {65464};
    private static final int[] LARGE_VALUES = new int[34];

    static {
        Arrays.fill(LARGE_VALUES, 1930);
    }

    private static byte[] value(int partition, int offset) {
        return value(partition, offset, null);
    }

    private static byte[] value(int partition, int offset, int[] fixtureValues) {
        byte[] bytes = new byte[fixtureValues == null ? 400 : fixtureValues[offset]];
        for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) (partition * 103 + offset * 71 + i);
        return bytes;
    }

    public static void main(String[] args) throws Exception {
        Map<String, Object> common = new HashMap<>(Map.of(
                "bootstrap.servers", args[0],
                "request.timeout.ms", 2500,
                "default.api.timeout.ms", 8000,
                "metadata.max.age.ms", 250));
        if (args[1].equals("group-assignment")) {
            var planned = new RangeAssignor().assign(
                    Map.of("bloom", 2), Map.of("leader", new Subscription(List.of("bloom"))));
            var encoded = ConsumerProtocol.serializeAssignment(new Assignment(planned.get("leader")));
            var bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            System.out.println(java.util.HexFormat.of().formatHex(bytes));
            return;
        }
        if (args[1].equals("group-offsets")) {
            common.put("group.id", args[2]);
            common.put("enable.auto.commit", false);
            try (var consumer = new KafkaConsumer<byte[], byte[]>(
                    common, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                var p0 = new TopicPartition("bloom", 0);
                var p1 = new TopicPartition("bloom", 1);
                consumer.assign(List.of(p0, p1));
                var expected = new long[] { Long.parseLong(args[4]), Long.parseLong(args[5]) };
                var offsets = new HashMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata>();
                if (expected[0] >= 0) offsets.put(p0, new org.apache.kafka.clients.consumer.OffsetAndMetadata(expected[0]));
                if (expected[1] >= 0) offsets.put(p1, new org.apache.kafka.clients.consumer.OffsetAndMetadata(expected[1]));
                if (args[3].equals("write")) consumer.commitSync(offsets, Duration.ofSeconds(8));
                var actual = consumer.committed(java.util.Set.of(p0, p1), Duration.ofSeconds(8));
                for (var partition : List.of(p0, p1)) {
                    var result = actual.get(partition);
                    long value = result == null ? -1 : result.offset();
                    if (value != expected[partition.partition()])
                        throw new AssertionError("Unexpected committed offsets " + actual);
                }
                System.out.printf("Stock %s group %s verified p0=%d p1=%d%n",
                        args[3], args[2], expected[0], expected[1]);
            }
            return;
        }
        if (args[1].equals("leader") || args[1].equals("partitions")) {
            boolean checkPartitions = args[1].equals("partitions");
            int partition = args.length > 2 ? Integer.parseInt(args[2]) : 0;
            int excluded = args.length > 3 ? Integer.parseInt(args[3]) : -1;
            try (Admin admin = Admin.create(common)) {
                long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
                while (System.nanoTime() < limit) {
                    var result = admin.describeTopics(List.of("bloom")).allTopicNames().get(5, TimeUnit.SECONDS);
                    var partitions = result.get("bloom").partitions();
                    if (checkPartitions) {
                        if (!partitions.stream().map(p -> p.partition()).sorted().toList().equals(List.of(0, 1))) {
                            throw new AssertionError("Unexpected Metadata partitions: " + partitions);
                        }
                        if (partitions.stream().allMatch(p -> p.leader() != null && p.leader().id() >= 0)) {
                            System.out.println("Stock Metadata advertised partitions 0 and 1 with leaders");
                            return;
                        }
                    } else {
                        var leader = partitions.stream().filter(p -> p.partition() == partition)
                                .findFirst().orElseThrow().leader();
                        if (leader != null && leader.id() >= 0 && leader.id() != excluded) {
                            System.out.println(leader.id());
                            return;
                        }
                    }
                    Thread.sleep(50);
                }
                throw new AssertionError("No Kafka partition leader");
            }
        }
        if (args[1].equals("cache-queue-close") || args[1].equals("cache-queue-probe")) {
            common.put("key.serializer", ByteArraySerializer.class);
            common.put("value.serializer", ByteArraySerializer.class);
            common.put("batch.size", 600);
            common.put("acks", "all");
            if (!new ProducerConfig(common).getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG))
                throw new AssertionError("Expected default idempotence");
            var producer = new KafkaProducer<byte[], byte[]>(common);
            try {
                if (args[1].equals("cache-queue-probe")) {
                    checkAck(producer.send(new ProducerRecord<>("bloom", 1, null, value(1, 4)))
                            .get(15, TimeUnit.SECONDS), 1, 4);
                    return;
                }
                var work = Path.of(args[2]);
                checkAck(producer.send(new ProducerRecord<>("bloom", 1, null, value(1, 0)))
                        .get(15, TimeUnit.SECONDS), 1, 0);
                Files.createFile(work.resolve("seeded"));
                awaitMarker(work.resolve("send-pending"));
                // The driver kills this stock client once the gateway has buffered an unsent request.
                for (int i = 1; i <= 5; i++)
                    producer.send(new ProducerRecord<>("bloom", 1, null, value(1, i)));
                awaitMarker(work.resolve("close-pending"));
            } finally {
                producer.close(Duration.ZERO);
            }
            return;
        }
        if (args[1].equals("cache-overlap")) {
            produceOverlap(common, Path.of(args[2]), Integer.parseInt(args[3]));
            return;
        }
        if (args[1].equals("default-producer-failover")) {
            produceAcrossFailover(common, Path.of(args[2]), args.length == 4);
            return;
        }
        if (args[1].equals("no-idempotence-advertised")) {
            common.put("key.serializer", ByteArraySerializer.class);
            common.put("value.serializer", ByteArraySerializer.class);
            if (common.containsKey(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)
                    || !new ProducerConfig(common).getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)) {
                throw new AssertionError("Expected the stock idempotent default");
            }
            var producer = new KafkaProducer<byte[], byte[]>(common);
            try {
                var record = new ProducerRecord<byte[], byte[]>("bloom", 0, 1700000000000L, null, value(0, 0));
                producer.send(record).get(8, TimeUnit.SECONDS);
                throw new AssertionError("Default producer unexpectedly acknowledged a record");
            } catch (KafkaException | ExecutionException failure) {
                Throwable cause = failure;
                while (cause != null && !(cause instanceof UnsupportedVersionException)) {
                    cause = cause.getCause();
                }
                if (cause == null || !cause.getMessage().contains("INIT_PRODUCER_ID")) throw failure;
                System.out.println("Stock Kafka default producer failed negotiation for the unadvertised InitProducerId API");
            } finally {
                producer.close(Duration.ZERO);
            }
            return;
        }
        if (args[1].equals("produce-two")) {
            produceTwo(common, null);
            return;
        }
        if (args[1].equals("fetch-two")) {
            fetchTwo(common, Integer.parseInt(args[2]), 2, 3, 4096, 4096, null);
            return;
        }
        if (args[1].equals("produce-budget") || args[1].equals("produce-large")) {
            produceTwo(common, args[1].equals("produce-large") ? LARGE_VALUES : SMALL_VALUES);
            return;
        }
        if (args[1].equals("fetch-budget") || args[1].equals("fetch-large")) {
            int[] values = args[1].equals("fetch-large") ? LARGE_VALUES : SMALL_VALUES;
            if (args.length == 7) {
                common.put("fetch.min.bytes", Integer.parseInt(args[5]));
                common.put("fetch.max.wait.ms", Integer.parseInt(args[6]));
            }
            fetchTwo(common, Integer.parseInt(args[2]), values.length, values.length,
                    Integer.parseInt(args[3]), Integer.parseInt(args[4]), values);
            return;
        }
        int start = Integer.parseInt(args[2]);
        int end = Integer.parseInt(args[3]);
        int partition = args.length > 4 ? Integer.parseInt(args[4]) : 0;
        var assigned = new TopicPartition("bloom", partition);
        if (args[1].equals("produce")) {
            Map<String, Object> cfg = new HashMap<>(common);
            cfg.putAll(Map.of(
                    "enable.idempotence", false,
                    "acks", "1",
                    "compression.type", "none",
                    "batch.size", 3072,
                    "max.request.size", 4096,
                    "linger.ms", 200,
                    "retries", 0,
                    "delivery.timeout.ms", 7000,
                    "max.in.flight.requests.per.connection", 1));
            try (var producer = new KafkaProducer<byte[], byte[]>(cfg,
                    new ByteArraySerializer(), new ByteArraySerializer())) {
                producer.partitionsFor("bloom");
                var futures = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
                for (int i = start; i < end; i++) {
                    futures.add(producer.send(new ProducerRecord<>("bloom", partition,
                            1700000000000L + i, null, value(partition, i))));
                }
                producer.flush();
                for (int i = start; i < end; i++) {
                    var reply = futures.get(i - start).get(8, TimeUnit.SECONDS);
                    if (reply.offset() != i || reply.partition() != partition || !reply.topic().equals("bloom")) {
                        throw new AssertionError("Incorrect Produce response: " + reply);
                    }
                }
                System.out.printf("Stock producer acknowledged offsets [%d,%d)%n", start, end);
            }
        } else {
            Map<String, Object> cfg = new HashMap<>(common);
            cfg.putAll(Map.of("enable.auto.commit", false, "auto.offset.reset", "none",
                    "allow.auto.create.topics", false, "isolation.level", "read_uncommitted",
                    "fetch.max.wait.ms", 100,
                    "fetch.max.bytes", 4096, "max.partition.fetch.bytes", 4096));
            int[] fixture = switch (args[1]) {
                case "fetch-wide-failover" -> WIDE_FAILOVER_VALUES;
                case "fetch-wide-lost-ack" -> WIDE_LOST_ACK_VALUES;
                default -> null;
            };
            if (fixture != null) cfg.putAll(Map.of("fetch.max.bytes", 100000, "max.partition.fetch.bytes", 100000));
            var consumer = new KafkaConsumer<byte[], byte[]>(cfg,
                    new ByteArrayDeserializer(), new ByteArrayDeserializer());
            try {
                consumer.assign(List.of(assigned));
                consumer.seek(assigned, start);
                int next = start;
                long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
                while (next < end && System.nanoTime() < limit) {
                    var polled = consumer.poll(Duration.ofMillis(250));
                    for (var record : polled) {
                        if (next >= end || record.offset() != next || record.partition() != partition
                                || record.key() != null || !Arrays.equals(value(partition, next, fixture), record.value())) {
                            throw new AssertionError("Unexpected record at position " + next + ": " + record);
                        }
                        next++;
                    }
                }
                if (next != end) throw new AssertionError("Stopped at " + next + " expected " + end);
                if (!consumer.poll(Duration.ofMillis(250)).isEmpty()) {
                    throw new AssertionError("Unexpected records past the committed range");
                }
                System.out.printf("Stock manually assigned consumer read exact payloads and offsets [%d,%d)%n", start, end);
            } finally {
                consumer.close(Duration.ofSeconds(1));
            }
        }
    }
    private static void awaitMarker(Path path) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        while (!Files.exists(path) && System.nanoTime() < deadline) Thread.sleep(25);
        if (!Files.exists(path)) throw new AssertionError("Missing marker " + path);
    }

    private static void checkAck(RecordMetadata ack, int partition, int offset) {
        if (!ack.topic().equals("bloom") || ack.partition() != partition || ack.offset() != offset) {
            throw new AssertionError("Unexpected acknowledgement " + ack + " for " + partition + ":" + offset);
        }
    }

    private static void produceOverlap(Map<String, Object> config, Path work, int count) throws Exception {
        config.put("key.serializer", ByteArraySerializer.class);
        config.put("value.serializer", ByteArraySerializer.class);
        config.put("batch.size", 600);
        config.put("compression.type", "none");
        config.put("delivery.timeout.ms", 35000);
        ProducerConfig defaults = new ProducerConfig(config);
        if (!defaults.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)
                || defaults.getInt(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION) != 5
                || defaults.getInt(ProducerConfig.RETRIES_CONFIG) != Integer.MAX_VALUE) {
            throw new AssertionError("Expected stock idempotence, max in-flight, and retries");
        }
        var producer = new KafkaProducer<byte[], byte[]>(config);
        try {
            producer.partitionsFor("bloom");
            var futures = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
            for (int offset = 0; offset < count; offset++) {
                for (int partition = 0; partition < 2; partition++) {
                    futures.add(producer.send(new ProducerRecord<>("bloom", partition,
                            1700000000000L + offset, null, value(partition, offset))));
                }
            }
            for (int offset = 0; offset < count; offset++) {
                for (int partition = 0; partition < 2; partition++) {
                    checkAck(futures.get(2 * offset + partition).get(35, TimeUnit.SECONDS), partition, offset);
                }
            }
            System.out.printf("Stock producer acknowledged %d concurrent sends on each partition in exact offset order%n", count);
            Files.createFile(work.resolve("overlap-done"));
            awaitMarker(work.resolve("minority"));
            var pending = producer.send(new ProducerRecord<>("bloom", 1,
                    1700000000000L + count, null, value(1, count)));
            try {
                pending.get(2400, TimeUnit.MILLISECONDS);
                throw new AssertionError("A fresh append succeeded with the third replica paused");
            } catch (TimeoutException expected) {
                Files.createFile(work.resolve("minority-no-ack"));
            }
            checkAck(pending.get(30, TimeUnit.SECONDS), 1, count);
            System.out.printf("Stock producer acknowledged p1 offset %d only after the third replica resumed%n", count);
        } finally {
            producer.close(Duration.ZERO);
        }
    }

    private static void produceAcrossFailover(Map<String, Object> config, Path work, boolean wide) throws Exception {
        config.put("key.serializer", ByteArraySerializer.class);
        config.put("value.serializer", ByteArraySerializer.class);
        config.put("delivery.timeout.ms", 25000);
        if (wide) {
            config.put("batch.size", 70000);
            config.put("max.request.size", 73728);
        }
        ProducerConfig defaults = new ProducerConfig(config);
        if (!defaults.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)
                || defaults.getInt(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION) != 5
                || defaults.getInt(ProducerConfig.RETRIES_CONFIG) != Integer.MAX_VALUE) {
            throw new AssertionError("Expected default idempotence, max in-flight, and retries");
        }
        var producer = new KafkaProducer<byte[], byte[]>(config);
        try {
            for (int phase = 0; phase < 2; phase++) {
                if (phase == 1) {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (!Files.exists(work.resolve("continue")) && System.nanoTime() < deadline) {
                        Thread.sleep(25);
                    }
                    if (!Files.exists(work.resolve("continue"))) throw new AssertionError("Failover marker missing");
                }
                for (int offset = phase * 3; offset < (phase + 1) * 3; offset++) {
                    if (wide && offset == 1) {
                        Files.createFile(work.resolve("wide-ready"));
                        awaitMarker(work.resolve("wide-send"));
                    }
                    var pending = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
                    for (int partition = 0; partition < 2; partition++) {
                        var future = producer.send(new ProducerRecord<>("bloom", partition,
                                1700000000000L + offset, null, value(partition, offset, wide ? WIDE_FAILOVER_VALUES : null)));
                        pending.add(future);
                        // Leave room for request framing when each partition has a full wide batch.
                        if (wide && WIDE_FAILOVER_VALUES[offset] > 7168) {
                            future.get(25, TimeUnit.SECONDS);
                            if (offset == 1 && partition == 0) Files.createFile(work.resolve("wide-acked"));
                        }
                    }
                    for (int partition = 0; partition < 2; partition++) {
                        var ack = pending.get(partition).get(25, TimeUnit.SECONDS);
                        if (ack.partition() != partition || ack.offset() != offset) {
                            throw new AssertionError("Unexpected acknowledgement " + ack);
                        }
                    }
                }
                System.out.printf("Default-idempotent stock producer acknowledged both partitions at [%d,%d)%n",
                        phase * 3, (phase + 1) * 3);
                if (phase == 0) Files.createFile(work.resolve("before-death"));
            }
        } finally {
            producer.close(Duration.ZERO);
        }
    }

    private static void produceTwo(Map<String, Object> cfg, int[] fixtureValues) throws Exception {
        cfg.putAll(Map.of("enable.idempotence", false, "acks", "1", "compression.type", "none",
                "batch.size", 3072, "max.request.size", 4096, "linger.ms", fixtureValues == null ? 1000 : 0,
                "retries", 0, "delivery.timeout.ms", 8000));
        try (var producer = new KafkaProducer<byte[], byte[]>(cfg,
                new ByteArraySerializer(), new ByteArraySerializer())) {
            var parts = producer.partitionsFor("bloom");
            if (parts.size() != 2 || parts.get(0).leader().id() != parts.get(1).leader().id()) {
                throw new AssertionError("The two leaders must share one Kafka listener: " + parts);
            }
            var futures = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
            if (fixtureValues != null) {
                for (int offset = 0; offset < fixtureValues.length; offset++) {
                    for (int p = 0; p < 2; p++) {
                        var future = producer.send(new ProducerRecord<>("bloom", p, 1700000000000L + offset,
                                null, value(p, offset, fixtureValues)));
                        RecordMetadata ack = future.get(8, TimeUnit.SECONDS);
                        if (ack.partition() != p || ack.offset() != offset) {
                            throw new AssertionError("Incorrect fixture Produce result " + ack);
                        }
                    }
                }
                System.out.printf("Stock producer committed %d separate batches on each partition%n", fixtureValues.length);
                return;
            }
            for (int p = 0; p < 2; p++) {
                for (int offset = 0; offset < p + 2; offset++) {
                    futures.add(producer.send(new ProducerRecord<>("bloom", p, 1700000000000L + offset,
                            null, value(p, offset))));
                }
            }
            producer.flush();
            int index = 0;
            for (int p = 0; p < 2; p++) {
                for (int offset = 0; offset < p + 2; offset++) {
                    var result = futures.get(index++).get(8, TimeUnit.SECONDS);
                    if (result.partition() != p || result.offset() != offset || !result.topic().equals("bloom")) {
                        throw new AssertionError("Incorrect Produce result " + result);
                    }
                }
            }
            System.out.println("Stock producer acknowledged p0 offsets [0,2) and p1 offsets [0,3)");
        }
    }

    private static void fetchTwo(Map<String, Object> cfg, int start0, int end0, int end1, int partitionMax, int requestMax,
                                 int[] fixtureValues) {
        cfg.putIfAbsent("fetch.max.wait.ms", 100);
        cfg.putAll(Map.of("enable.auto.commit", false, "auto.offset.reset", "none",
                "allow.auto.create.topics", false, "isolation.level", "read_uncommitted",
                "fetch.max.bytes", requestMax, "max.partition.fetch.bytes", partitionMax));
        var p0 = new TopicPartition("bloom", 0);
        var p1 = new TopicPartition("bloom", 1);
        try (var consumer = new KafkaConsumer<byte[], byte[]>(cfg,
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            if (fixtureValues != null) {
                var partitions = consumer.partitionsFor("bloom", Duration.ofSeconds(8));
                var leaders = partitions.stream().filter(p -> p.partition() == 0 || p.partition() == 1)
                        .map(p -> p.leader() == null ? -1 : p.leader().id()).toList();
                if (leaders.size() != 2 || leaders.getFirst() < 0 || !leaders.getFirst().equals(leaders.getLast()))
                    throw new AssertionError("Fetch budget fixture requires a shared current broker leader: " + leaders);
                System.out.println("Stock Metadata confirmed a shared Fetch budget leader " + leaders.getFirst());
            }
            consumer.assign(List.of(p0, p1));
            consumer.seek(p0, start0);
            consumer.seek(p1, 0);
            int[] next = {start0, 0};
            int[] end = {end0, end1};
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while ((next[0] != end[0] || next[1] != end[1]) && System.nanoTime() < limit) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    int p = record.partition();
                    if (p < 0 || p > 1 || !record.topic().equals("bloom") || record.key() != null
                            || record.offset() != next[p] || next[p] >= end[p]
                            || !Arrays.equals(record.value(), value(p, next[p], fixtureValues))) {
                        throw new AssertionError("Unexpected Fetch result " + record);
                    }
                    next[p]++;
                }
            }
            if (!Arrays.equals(next, end) || !consumer.poll(Duration.ofMillis(250)).isEmpty()) {
                throw new AssertionError("Bad final positions " + Arrays.toString(next));
            }
            System.out.printf("Stock dual assignment read exact p0 offsets [%d,%d) and p1 offsets [0,%d)%n",
                    start0, end0, end1);
        }
    }

}
