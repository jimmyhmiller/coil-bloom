import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;

// The stock Admin client falls back to Metadata when DescribeTopicPartitions
// is absent from the negotiated range.
public final class KafkaMetadataCheck {
    public static void main(String[] args) throws Exception {
        try (Admin admin = Admin.create(Map.of(
                "bootstrap.servers", args[0],
                "request.timeout.ms", 2000,
                "default.api.timeout.ms", 5000))) {
            var topics = admin.describeTopics(List.of("bloom"))
                    .allTopicNames().get(6, TimeUnit.SECONDS);
            var topic = topics.get("bloom");
            if (topics.size() != 1 || topic == null || topic.isInternal()
                    || topic.partitions().size() != 1) {
                throw new AssertionError("Unexpected topic catalog: " + topics);
            }
            var partition = topic.partitions().getFirst();
            if (partition.partition() != 0 || partition.leader() != null
                    || !partition.replicas().isEmpty() || !partition.isr().isEmpty()) {
                throw new AssertionError("Unexpected assignment: " + partition);
            }
            System.out.println("Stock Kafka Admin described bloom partition 0 with no leader, replicas, or ISR");
        }
    }
}
