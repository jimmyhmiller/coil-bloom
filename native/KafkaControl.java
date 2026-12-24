import java.util.*;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaControl {
    static final int RECORDS = 32;
    static final int WARMUP = 32;

    static double metric(KafkaProducer<?,?> producer, String name) {
        return producer.metrics().entrySet().stream()
            .filter(entry -> entry.getKey().group().equals("producer-metrics") && entry.getKey().name().equals(name))
            .findFirst().map(entry -> ((Number) entry.getValue().metricValue()).doubleValue()).orElseThrow();
    }

    static void append(KafkaProducer<byte[], byte[]> producer, String topic, int first) throws Exception {
        var requests = new ArrayList<Future<RecordMetadata>>(RECORDS);
        for (int n = first; n < first + RECORDS; n++)
            requests.add(producer.send(new ProducerRecord<>(topic, 0, StockClient.TIMESTAMP + n, null,
                                                          StockClient.value(n))));
        // Release the client accumulator after all 32 sends. The long linger
        // avoids relying on machine scheduling for the batch boundary.
        producer.flush();
        for (int i = 0; i < RECORDS; i++) {
            var result = requests.get(i).get(10, TimeUnit.SECONDS);
            StockClient.check(result.offset() == first + i && result.partition() == 0, "wrong produce offset");
        }
    }

    public static void main(String[] args) throws Exception {
        StockClient.check(AppInfoParser.getVersion().equals("4.0.0"), "pinned client");
        String bootstrap = args[1], topic = args[2];
        var common = Map.<String,Object>of("bootstrap.servers", bootstrap, "metadata.max.age.ms", 100,
            "request.timeout.ms", 3000, "retry.backoff.ms", 20, "retry.backoff.max.ms", 100);
        if (args[0].equals("prepare")) {
            try (var admin = Admin.create(common)) {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short) 3)
                        .configs(Map.of("min.insync.replicas", "2")))).all().get(30, TimeUnit.SECONDS);
            }
            return;
        }
        int samples = Integer.parseInt(System.getenv().getOrDefault("KAFKA_CONTROL_SAMPLES", "320"));
        StockClient.check(samples >= 4 && samples + WARMUP <= 1000 && samples % 2 == 0,
                          "use an even number of timed batches between 4 and 968");
        int total = RECORDS * (WARMUP + samples);
        var config = new HashMap<>(common);
        config.putAll(Map.of("acks", "all", "enable.idempotence", true,
            "compression.type", "none", "batch.size", 66600, "linger.ms", 1000,
            "max.in.flight.requests.per.connection", 1, "delivery.timeout.ms", 6000,
            "max.block.ms", 5000, "metrics.sample.window.ms", 120000));
        var times = new long[samples];
        long elapsed;
        long firstHalf;
        double recordsPerRequest, batchAvg, batchMax, clientOpens, retries, errors;
        try (var producer = new KafkaProducer<byte[],byte[]>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            int isr = 0;
            while (System.nanoTime() < until) {
                var partition = producer.partitionsFor(topic).getFirst();
                isr = partition.inSyncReplicas().length;
                if (partition.leader() != null && isr == 3) break;
                Thread.sleep(50);
            }
            StockClient.check(isr == 3, "start with three ISR members");
            for (int i = 0; i < WARMUP; i++) append(producer, topic, i * RECORDS);
            long start = System.nanoTime();
            long middle = 0;
            for (int i = 0; i < samples; i++) {
                if (i == samples / 2) middle = System.nanoTime();
                long before = System.nanoTime();
                append(producer, topic, (WARMUP + i) * RECORDS);
                times[i] = System.nanoTime() - before;
            }
            elapsed = System.nanoTime() - start;
            firstHalf = middle - start;
            recordsPerRequest = metric(producer, "records-per-request-avg");
            batchAvg = metric(producer, "batch-size-avg");
            batchMax = metric(producer, "batch-size-max");
            clientOpens = metric(producer, "connection-creation-total");
            retries = metric(producer, "record-retry-total");
            errors = metric(producer, "record-error-total");
            StockClient.check(recordsPerRequest == RECORDS && batchMax == batchAvg, "wire batching changed");
            StockClient.check(retries == 0 && errors == 0 && metric(producer, "record-send-total") == total,
                              "produce retries, failures or incomplete send metrics");
            StockClient.check(producer.partitionsFor(topic).getFirst().inSyncReplicas().length == 3, "end with three ISR members");
        }
        var conf = new HashMap<>(common);
        conf.putAll(Map.of("enable.auto.commit", false, "allow.auto.create.topics", false,
            "isolation.level", "read_uncommitted", "auto.offset.reset", "none"));
        try (var consumer = new KafkaConsumer<byte[],byte[]>(conf, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var part = new TopicPartition(topic, 0);
            consumer.assign(List.of(part));
            StockClient.read(consumer, part, total);
        }
        var sorted = times.clone();
        Arrays.sort(sorted);
        System.out.printf(Locale.ROOT, """
            {"client":"4.0.0","payload_bytes":1024,"application_batch":%d,"warmup_batches":%d,
             "timed_batches":%d,"verified_records":%d,"mean_records_per_request":%.1f,
             "wire_record_batch_bytes_avg":%.1f,"wire_record_batch_bytes_max":%.1f,
             "producer_tcp_opens":%.0f,"record_retries":%.0f,"record_errors":%.0f,
             "wall_s":%.9f,"payload_mib_s":%.4f,"p50_batch_ms":%.4f,"p99_batch_ms":%.4f,
             "first_half_s":%.9f,"second_half_s":%.9f,"batch_latency_ns":%s}
            """, RECORDS, WARMUP, samples, total, recordsPerRequest, batchAvg, batchMax, clientOpens,
            retries, errors, elapsed / 1e9, (samples * RECORDS / 1024.0) / (elapsed / 1e9),
            sorted[samples / 2 - 1] / 1e6, sorted[(int)Math.ceil(0.99 * samples) - 1] / 1e6,
            firstHalf / 1e9, (elapsed - firstHalf) / 1e9, Arrays.toString(times));
    }
}
