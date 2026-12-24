import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaFetchWaitCheck {
    private static final TopicPartition P0 = new TopicPartition("bloom", 0);
    private static final TopicPartition P1 = new TopicPartition("bloom", 1);
    private static final byte[] PAYLOAD = new byte[400];
    private final String bootstrap;
    private final Path trace;
    private long pausedLeader;

    private record Row(long nanos, long tick, String relation, long first, long second) {
        static Row parse(String line) {
            if (!line.startsWith("ticktrace ")) return null;
            String[] fields = line.split(" ");
            if (fields.length < 8) return null;
            return new Row(Long.parseLong(fields[1]), Long.parseLong(fields[4]), fields[6],
                    fields[7].startsWith("i=") ? Long.parseLong(fields[7].substring(2)) : -1,
                    fields.length > 8 && fields[8].startsWith("i=")
                            ? Long.parseLong(fields[8].substring(2)) : -1);
        }
    }

    private KafkaFetchWaitCheck(String bootstrap, Path trace) {
        this.bootstrap = bootstrap;
        this.trace = trace;
    }

    private Row await(int since, Predicate<Row> matches) throws Exception {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
        while (System.nanoTime() < limit) {
            var lines = Files.readAllLines(trace);
            while (since < lines.size()) {
                var row = Row.parse(lines.get(since++));
                if (row != null && matches.test(row)) return row;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Broker trace condition timed out");
    }

    private KafkaConsumer<byte[], byte[]> consumer(boolean both, long offset0, long offset1,
                                                    int minimum, int wait) {
        var c = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "fetch.min.bytes", minimum, "fetch.max.wait.ms", wait,
                "request.timeout.ms", 4500, "default.api.timeout.ms", 6500),
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
        c.assign(both ? List.of(P0, P1) : List.of(P0));
        c.seek(P0, offset0);
        if (both) c.seek(P1, offset1);
        return c;
    }

    private void produce(int partition) throws Exception {
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.idempotence", false, "acks", "1",
                "linger.ms", 0, "request.timeout.ms", 3500, "delivery.timeout.ms", 5000),
                new ByteArraySerializer(), new ByteArraySerializer())) {
            var ack = producer.send(new ProducerRecord<>("bloom", partition, null, PAYLOAD))
                    .get(5, TimeUnit.SECONDS);
            if (ack.partition() != partition || ack.offset() != 0) throw new AssertionError(ack);
        }
    }

    private void signal(String signal) throws Exception {
        if (new ProcessBuilder("/bin/kill", signal, Long.toString(pausedLeader)).start().waitFor() != 0) {
            throw new AssertionError("Could not signal fixture Raft leader");
        }
    }

    private void receive(String label, boolean both, long start0, int minimum, int wait,
                         int arrival, long lowerMs, long upperMs) throws Exception {
        int since = Files.readAllLines(trace).size();
        try (var worker = Executors.newSingleThreadExecutor()) {
            var result = worker.submit(() -> {
                try (var c = consumer(both, start0, 0, minimum, wait)) {
                    long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                    while (System.nanoTime() < limit) {
                        var records = c.poll(Duration.ofMillis(150));
                        if (!records.isEmpty()) {
                            if (records.count() != 1) throw new AssertionError(records.count());
                            return records.iterator().next();
                        }
                    }
                    throw new AssertionError("No records for " + label);
                }
            });
            Row opened = await(since, r -> r.relation.equals("fetch_open"));
            if (arrival >= 0) {
                await(since, r -> r.relation.equals("fetch_snapshot") && r.first == opened.first);
                Thread.sleep(140);
                produce(arrival);
            }
            if (pausedLeader != 0) {
                await(since, r -> r.relation.equals("fetch_snapshot") && r.first == opened.first);
                signal("-STOP");
            }
            ConsumerRecord<byte[], byte[]> record = result.get(7, TimeUnit.SECONDS);
            Row reply = await(since, r -> (r.relation.equals("fetch_ready") || r.relation.equals("fetch_fallback")) && r.first == opened.first);
            long elapsed = TimeUnit.NANOSECONDS.toMillis(reply.nanos - opened.nanos);
            int wantedPartition = arrival < 0 ? 0 : arrival;
            if (record.partition() != wantedPartition || record.offset() != 0
                    || !java.util.Arrays.equals(record.value(), PAYLOAD)
                    || (pausedLeader != 0 && !reply.relation.equals("fetch_fallback"))
                    || elapsed < lowerMs || elapsed > upperMs) {
                throw new AssertionError(label + " returned " + record + " after " + elapsed + " ms");
            }
            System.out.printf("%s returned p%d offset 0 after %d ms (allowed %d–%d ms)%n",
                    label, wantedPartition, elapsed, lowerMs, upperMs);
        } finally {
            if (pausedLeader != 0) signal("-CONT");
        }
    }

    private void cancel(boolean both) throws Exception {
        int since = Files.readAllLines(trace).size();
        Row opened;
        try (var c = consumer(both, 1, 1, 900, 3500)) {
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            do {
                if (!c.poll(Duration.ofMillis(120)).isEmpty()) throw new AssertionError("Expected empty tail");
                var lines = Files.readAllLines(trace);
                if (lines.subList(since, lines.size()).stream().anyMatch(
                        line -> line.contains(" visible fetch_snapshot "))) break;
            } while (System.nanoTime() < limit);
            opened = await(since, r -> r.relation.equals("fetch_open"));
            await(since, r -> r.relation.equals("fetch_snapshot") && r.first == opened.first);
            c.close(Duration.ZERO);
        }
        Row ended = await(since, r -> r.relation.equals("disconnected") && r.second == opened.first);
        Row clean = await(since, r -> r.relation.equals("discovery") && r.tick >= ended.tick + 2);
        long firstWork = both ? -2 * opened.first : opened.first;
        var lines = Files.readAllLines(trace);
        for (String line : lines.subList(since, lines.size())) {
            Row r = Row.parse(line);
            if (r == null || r.tick < ended.tick) continue;
            boolean retained = switch (r.relation) {
                case "fetch_ready", "fetch_fallback" -> r.first == opened.first;
                case "fetch_control", "fetch_snapshot", "multi_request" ->
                        r.tick >= clean.tick && r.first == opened.first;
                case "fetch_plan", "fetch_wait", "fetch_cursor", "pending_io", "multi_result" ->
                        r.tick >= clean.tick && (r.first == firstWork || (both && r.first == firstWork - 1));
                default -> false;
            };
            if (retained) throw new AssertionError("Cancelled request remained live: " + line);
        }
        long elapsed = TimeUnit.NANOSECONDS.toMillis(clean.nanos - ended.nanos);
        if (elapsed > 300) throw new AssertionError("Slow cleanup: " + elapsed + " ms");
        System.out.printf("Stock %s-partition disconnect retired ticket %d within %d ms%n",
                both ? "two" : "one", opened.first, elapsed);
    }

    public static void main(String[] args) throws Exception {
        var check = new KafkaFetchWaitCheck(args[0], Path.of(args[1]));
        check.receive("One-partition waiting Fetch with arriving batch", false, 0, 1, 3500, 0, 140, 3200);
        check.receive("Two-partition partial data on expiry", true, 0, 900, 700, -1, 680, 1100);
        check.receive("Two-partition zero max wait", true, 0, 900, 0, -1, 0, 240);
        check.receive("Two-partition waiting Fetch with arriving batch", true, 1, 1, 3500, 1, 140, 3200);
        for (int i = 0; i < 4; i++) check.cancel(i % 2 != 0);
        check.pausedLeader = Long.parseLong(args[2]);
        check.receive("One-partition expiry during stalled refresh", false, 0, 900, 700, -1, 790, 1150);
    }
}
