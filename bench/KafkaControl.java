import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaControl {
    private static final int WORKERS = 4;
    private static final int TOPICS = 10;
    private static final int PARTITIONS = 12;
    private static final int RECORD_BYTES = 1024;
    private static final int WARM_PER_WORKER = 8192;
    private static final int MEASURED_PER_WORKER = 65536;
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    private static final OperatingSystemMXBean OS =
        (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    private static String topic(int id) {
        return "control-" + id;
    }

    private static TopicPartition partition(int worker, int sequence) {
        int slot = sequence % (TOPICS * PARTITIONS / WORKERS);
        return new TopicPartition(topic(slot / (PARTITIONS / WORKERS)),
                                  WORKERS * (slot % (PARTITIONS / WORKERS)) + worker);
    }

    private static final class Window {
        final long[] ackLatency;
        final long[] deliveryLatency;
        final long[] ackOffsets;
        final long[] readOffsets;

        Window(int count) {
            ackLatency = new long[count];
            deliveryLatency = new long[count];
            ackOffsets = new long[count];
            readOffsets = new long[count];
            Arrays.fill(ackOffsets, -1);
            Arrays.fill(readOffsets, -1);
        }

        void verify() {
            for (int index = 0; index < ackOffsets.length; index++) {
                if (ackOffsets[index] < 0 || ackOffsets[index] != readOffsets[index]) {
                    throw new IllegalStateException("Missing or misplaced record " + index);
                }
            }
        }
    }

    private static void produce(KafkaProducer<byte[], byte[]> producer, int worker,
                                int first, Window window) {
        var failure = new AtomicReference<Exception>();
        for (int index = 0; index < window.ackOffsets.length; index++) {
            int sample = index;
            int sequence = first + index;
            var target = partition(worker, sequence);
            byte[] value = new byte[RECORD_BYTES];
            Arrays.fill(value, (byte) 0xa5);
            long start = System.nanoTime();
            ByteBuffer.wrap(value).putInt(worker).putInt(sequence).putLong(start);
            producer.send(new ProducerRecord<>(target.topic(), target.partition(), null, value),
                (metadata, error) -> {
                    if (error != null) {
                        failure.compareAndSet(null, error);
                    } else {
                        window.ackLatency[sample] = System.nanoTime() - start;
                        window.ackOffsets[sample] = metadata.offset();
                    }
                });
            if (failure.get() != null) {
                throw new IllegalStateException("Kafka send failed", failure.get());
            }
        }
        producer.flush();
        if (failure.get() != null) {
            throw new IllegalStateException("Kafka acknowledgement failed", failure.get());
        }
    }

    private static void consume(KafkaConsumer<byte[], byte[]> consumer, int worker,
                                int first, Window window) {
        int count = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
        while (count < window.readOffsets.length && System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(200));
            long received = System.nanoTime();
            for (var record : records) {
                byte[] bytes = record.value();
                if (bytes.length != RECORD_BYTES) {
                    throw new IllegalStateException("Unexpected payload size");
                }
                var value = ByteBuffer.wrap(bytes);
                int owner = value.getInt();
                int sequence = value.getInt();
                long sent = value.getLong();
                int sample = sequence - first;
                if (owner != worker || sample < 0 || sample >= window.readOffsets.length
                    || window.readOffsets[sample] != -1
                    || !partition(worker, sequence).equals(new TopicPartition(record.topic(), record.partition()))) {
                    throw new IllegalStateException("Unexpected record " + owner + "/" + sequence);
                }
                for (int offset = value.position(); offset < bytes.length; offset++) {
                    if (bytes[offset] != (byte) 0xa5) {
                        throw new IllegalStateException("Payload mismatch for " + owner + "/" + sequence);
                    }
                }
                window.deliveryLatency[sample] = received - sent;
                window.readOffsets[sample] = record.offset();
                count++;
            }
        }
        if (count != window.readOffsets.length) {
            throw new IllegalStateException("Consumer timed out after " + count + " records");
        }
    }

    private static long brokerCpu(ProcessHandle broker) {
        return broker.info().totalCpuDuration().map(Duration::toNanos).orElse(-1L);
    }

    private static void runWindow(List<KafkaProducer<byte[], byte[]>> producers,
                                  List<KafkaConsumer<byte[], byte[]>> consumers,
                                  ProcessHandle broker, int first, int count, boolean measured)
            throws Exception {
        var windows = new ArrayList<Window>();
        var tasks = new ArrayList<Callable<Void>>();
        for (int worker = 0; worker < WORKERS; worker++) {
            int id = worker;
            var window = new Window(count);
            windows.add(window);
            tasks.add(() -> { consume(consumers.get(id), id, first, window); return null; });
            tasks.add(() -> { produce(producers.get(id), id, first, window); return null; });
        }
        var executor = Executors.newFixedThreadPool(tasks.size());
        long brokerStart = brokerCpu(broker);
        long cpuStart = OS.getProcessCpuTime();
        long start = System.nanoTime();
        try {
            var completion = new java.util.concurrent.ExecutorCompletionService<Void>(executor);
            for (var task : tasks) {
                completion.submit(task);
            }
            long deadline = start + TimeUnit.SECONDS.toNanos(190);
            for (int i = 0; i < tasks.size(); i++) {
                var finished = completion.poll(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (finished == null) {
                    throw new IllegalStateException("Kafka workload timed out");
                }
                finished.get();
            }
            long wall = System.nanoTime() - start;
            long cpu = OS.getProcessCpuTime() - cpuStart;
            long brokerEnd = brokerCpu(broker);
            String brokerNs = brokerStart >= 0 && brokerEnd >= brokerStart
                ? Long.toString(brokerEnd - brokerStart) : "NA";
            windows.forEach(Window::verify);
            if (measured) {
                for (String phase : List.of("rf1-ack", "rf1-delivery")) {
                    System.out.printf("phase,%s,%d,%d,%d,%d,NA,NA,NA,NA,%s%n",
                                      phase, count * WORKERS, RECORD_BYTES, wall, cpu, brokerNs);
                    for (var window : windows) {
                        long[] samples = phase.equals("rf1-ack") ? window.ackLatency : window.deliveryLatency;
                        for (long ns : samples) {
                            System.out.printf("sample,%s,%d%n", phase, ns);
                        }
                    }
                }
            }
        } catch (ExecutionException error) {
            throw new IllegalStateException("Kafka workload failed", error.getCause());
        } finally {
            executor.shutdownNow();
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Kafka workers did not stop");
            }
        }
    }

    private static void awaitServingPartitions(Admin admin) throws Exception {
        var partitions = new HashMap<TopicPartition, OffsetSpec>();
        for (int topic = 0; topic < TOPICS; topic++) {
            for (int partition = 0; partition < PARTITIONS; partition++) {
                partitions.put(new TopicPartition(topic(topic), partition), OffsetSpec.latest());
            }
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            try {
                admin.listOffsets(partitions).all().get(10, TimeUnit.SECONDS);
                return;
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof RetriableException) || System.nanoTime() >= deadline) {
                    throw error;
                }
                Thread.sleep(100);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        ProcessHandle broker = ProcessHandle.of(Long.parseLong(args[1])).orElseThrow();
        var topics = new ArrayList<NewTopic>();
        for (int id = 0; id < TOPICS; id++) {
            topics.add(new NewTopic(topic(id), PARTITIONS, (short) 1));
        }
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap, "default.api.timeout.ms", 8000, "request.timeout.ms", 5000))) {
            admin.createTopics(topics).all().get(60, TimeUnit.SECONDS);
            awaitServingPartitions(admin);
        }

        var producers = new ArrayList<KafkaProducer<byte[], byte[]>>();
        var consumers = new ArrayList<KafkaConsumer<byte[], byte[]>>();
        try {
            for (int worker = 0; worker < WORKERS; worker++) {
                producers.add(new KafkaProducer<>(Map.of(
                    "bootstrap.servers", bootstrap, "acks", "all",
                    "enable.idempotence", true, "compression.type", "none",
                    "batch.size", 16384, "linger.ms", 5,
                    "request.timeout.ms", 10000, "delivery.timeout.ms", 25000),
                    new ByteArraySerializer(), new ByteArraySerializer()));
                var consumer = new KafkaConsumer<>(Map.of(
                    "bootstrap.servers", bootstrap, "enable.auto.commit", false),
                    new ByteArrayDeserializer(), new ByteArrayDeserializer());
                consumers.add(consumer);
                var assigned = new ArrayList<TopicPartition>();
                for (int slot = 0; slot < TOPICS * PARTITIONS / WORKERS; slot++) {
                    assigned.add(partition(worker, slot));
                }
                consumer.assign(assigned);
                consumer.seekToBeginning(assigned);
            }
            System.out.printf("workload,record_bytes,%d,topics,%d,partitions_per_topic,%d,"
                              + "producers,%d,consumers,%d,warmup_records,%d,measured_records,%d%n",
                              RECORD_BYTES, TOPICS, PARTITIONS, WORKERS, WORKERS,
                              WARM_PER_WORKER * WORKERS, MEASURED_PER_WORKER * WORKERS);
            System.out.println("schema,phase,name,records,record_bytes,wall_ns,client_cpu_ns,"
                               + "data_io_calls,user_copy_calls,heap_allocations,sync_calls,broker_cpu_ns");
            runWindow(producers, consumers, broker, 0, WARM_PER_WORKER, false);
            runWindow(producers, consumers, broker, WARM_PER_WORKER, MEASURED_PER_WORKER, true);
        } finally {
            for (var producer : producers) {
                producer.close(CLOSE_TIMEOUT);
            }
            for (var consumer : consumers) {
                consumer.close(CLOSE_TIMEOUT);
            }
        }
        System.out.printf("verified,%d%n", (WARM_PER_WORKER + MEASURED_PER_WORKER) * WORKERS);
    }
}
