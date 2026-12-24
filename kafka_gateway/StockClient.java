import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class StockClient {
    static final int FIRST = 73;
    static final int TOTAL = 141;
    static final long TIMESTAMP = 1730000000000L;

    static byte[] value(int n) {
        var bytes = new byte[1024];
        for (int i = 0; i < bytes.length; ++i) bytes[i] = (byte) (n * 89 + i * 23);
        ByteBuffer.wrap(bytes).putInt(n);
        return bytes;
    }

    static void check(boolean expression, String detail) {
        if (!expression) throw new IllegalStateException(detail);
    }

    static void append(KafkaProducer<byte[], byte[]> producer, String topic, int start, int stop)
            throws Exception {
        var batches = new ArrayList<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>>();
        for (int n = start; n < stop; ++n) {
            batches.add(producer.send(new ProducerRecord<>(topic, 0, TIMESTAMP + n, null, value(n))));
        }
        for (int index = 0; index < batches.size(); ++index) {
            var ack = batches.get(index).get(10, TimeUnit.SECONDS);
            check(ack.offset() == start + index && ack.partition() == 0, "wrong produce offset");
        }
    }

    static void read(KafkaConsumer<byte[], byte[]> consumer, TopicPartition partition, int stop) {
        consumer.seekToBeginning(List.of(partition));
        check(consumer.position(partition, Duration.ofSeconds(5)) == 0, "earliest offset");
        check(consumer.endOffsets(List.of(partition), Duration.ofSeconds(5)).get(partition) == stop,
              "committed high watermark");
        readRange(consumer, 0, stop);
    }

    static void readRange(KafkaConsumer<byte[], byte[]> consumer, int start, int stop) {
        int offset = start;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (offset < stop && System.nanoTime() < deadline) {
            for (var rec : consumer.poll(Duration.ofMillis(200))) {
                check(offset < stop && rec.offset() == offset && rec.key() == null
                      && rec.timestamp() == TIMESTAMP + offset && Arrays.equals(rec.value(), value(offset)),
                      "value, timestamp or offset at " + offset);
                offset++;
            }
        }
        check(offset == stop, "incomplete fetch");
    }

    static void requireLeader(KafkaProducer<byte[], byte[]> producer, String topic, int expected)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (System.nanoTime() < deadline) {
            var info = producer.partitionsFor(topic).getFirst();
            if (info.leader() != null && info.leader().id() == expected && info.inSyncReplicas().length >= 2) return;
            Thread.sleep(40);
        }
        throw new IllegalStateException("producer did not refresh leader to " + expected);
    }

    public static void main(String[] args) throws Exception {
        check(AppInfoParser.getVersion().equals("4.0.0"), "pinned Kafka client 4.0.0 required");
        String bootstrap = args[0], topic = args[1];
        var partition = new TopicPartition(topic, 0);
        var common = Map.<String, Object>of("bootstrap.servers", bootstrap, "metadata.max.age.ms", 100,
            "request.timeout.ms", 3000, "retry.backoff.ms", 20, "retry.backoff.max.ms", 100);
        var prod = new HashMap<>(common);
        prod.putAll(Map.of("acks", "all", "enable.idempotence", false, "retries", 0,
            "compression.type", "none", "batch.size", 66600, "linger.ms", 1,
            "max.in.flight.requests.per.connection", 1, "delivery.timeout.ms", 6000,
            "max.block.ms", 5000));
        var cons = new HashMap<>(common);
        cons.putAll(Map.of("enable.auto.commit", false, "allow.auto.create.topics", false,
            "isolation.level", "read_uncommitted", "auto.offset.reset", "none"));
        try (var producer = new KafkaProducer<byte[], byte[]>(prod, new ByteArraySerializer(), new ByteArraySerializer());
             var consumer = new KafkaConsumer<byte[], byte[]>(cons, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(partition));
            requireLeader(producer, topic, Integer.parseInt(args[2]));
            append(producer, topic, 0, FIRST);
            read(consumer, partition, FIRST);
            System.out.println("{\"phase\":\"before\",\"offsets\":73,\"client\":\"4.0.0\"}");
            System.out.flush();
            String replacement = new BufferedReader(new InputStreamReader(System.in)).readLine();
            check(replacement != null, "controller closed before failover");
            requireLeader(producer, topic, Integer.parseInt(replacement));
            append(producer, topic, FIRST, TOTAL);
            check(consumer.position(partition, Duration.ofSeconds(5)) == FIRST, "saved fetch position");
            readRange(consumer, FIRST, TOTAL);
            read(consumer, partition, TOTAL);
            System.out.println("{\"phase\":\"after\",\"offsets\":141,\"client\":\"4.0.0\"}");
        }
    }
}
