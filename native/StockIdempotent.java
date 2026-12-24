import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.AppInfoParser;

public final class StockIdempotent {
    static final int FIRST = 12;
    static final int TOTAL = 147;

    public static void main(String[] args) throws Exception {
        StockClient.check(AppInfoParser.getVersion().equals("4.0.0"), "Kafka 4.0.0 required");
        String topic = args[1];
        var part = new TopicPartition(topic, 0);
        var shared = Map.<String,Object>of("bootstrap.servers", args[0], "metadata.max.age.ms", 100,
            "request.timeout.ms", 2400, "retry.backoff.ms", 20, "retry.backoff.max.ms", 100);
        var producerSettings = new HashMap<>(shared);
        producerSettings.putAll(Map.of("acks", "all", "compression.type", "none",
            "batch.size", 66600, "linger.ms", 60, "delivery.timeout.ms", 16000,
            "max.block.ms", 8000));
        producerSettings.put("key.serializer", ByteArraySerializer.class);
        producerSettings.put("value.serializer", ByteArraySerializer.class);
        var effective = new ProducerConfig(producerSettings);
        StockClient.check(!producerSettings.containsKey("enable.idempotence")
            && effective.getBoolean("enable.idempotence"), "stock default idempotence");
        StockClient.check(effective.getInt("max.in.flight.requests.per.connection") == 5
            && effective.getInt("retries") == Integer.MAX_VALUE, "stock retry settings");
        var consumerSettings = new HashMap<>(shared);
        consumerSettings.putAll(Map.of("enable.auto.commit", false, "allow.auto.create.topics", false,
            "isolation.level", "read_uncommitted", "auto.offset.reset", "none"));
        try (var producer = new KafkaProducer<byte[],byte[]>(producerSettings);
             var consumer = new KafkaConsumer<byte[],byte[]>(consumerSettings,
                 new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            StockClient.requireLeader(producer, topic, Integer.parseInt(args[2]));
            // One send per record. Kafka owns retries while these same futures
            // are pending. This fixture never resends or recreates the producer.
            StockClient.append(producer, topic, 0, FIRST);
            consumer.assign(List.of(part));
            StockClient.read(consumer, part, FIRST);
            System.out.println("original futures retained offsets 0 through 11");
            StockClient.append(producer, topic, FIRST, TOTAL);
            StockClient.read(consumer, part, TOTAL);
            consumer.seek(part, TOTAL);
            StockClient.check(consumer.poll(Duration.ofMillis(120)).isEmpty(), "duplicate visible after tail");
            System.out.println("default-idempotent stock Kafka 4.0.0 verified 147 exact records");
        }
    }
}
