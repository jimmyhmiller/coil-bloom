import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

/** One sampler measures committed offsets across all partitions on the same clock. */
public final class KafkaStockOffsetSampler {
    public static void main(String[] args) throws Exception {
        var topic = args[1];
        var latest = new HashMap<TopicPartition, OffsetSpec>();
        for (int i = 0; i < Integer.parseInt(args[2]); ++i) {
            latest.put(new TopicPartition(topic, i), OffsetSpec.latest());
        }
        var config = Map.<String, Object>of("bootstrap.servers", args[0], "request.timeout.ms", "3000",
                            "default.api.timeout.ms", "5000", "enable.metrics.push", "false");
        try (var admin = Admin.create(config)) {
            System.out.println("query_start_ms,query_end_ms,committed_records");
            var deadline = System.nanoTime() + Duration.ofSeconds(110).toNanos();
            while (System.nanoTime() < deadline) {
                var start = System.currentTimeMillis();
                var offsets = admin.listOffsets(latest).all().get(6, TimeUnit.SECONDS);
                var end = System.currentTimeMillis();
                long records = offsets.values().stream().mapToLong(r -> r.offset()).sum();
                System.out.printf("%d,%d,%d%n", start, end, records);
                if (records == Long.parseLong(args[3])) return;
                Thread.sleep(1900);
            }
            throw new IllegalStateException("Timed out waiting for the expected committed record count");
        }
    }
}
