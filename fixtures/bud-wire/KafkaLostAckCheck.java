import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class KafkaLostAckCheck {
    private record Request(short api, short version, byte[] batch) {}

    private static final class Relay implements AutoCloseable {
        private final Map<Integer, ServerSocket> listeners = new HashMap<>();
        private final AtomicReference<byte[]> dropped = new AtomicReference<>();
        private final AtomicBoolean retried = new AtomicBoolean();
        private final AtomicReference<Throwable> fault = new AtomicReference<>();

        private final long expectedOffset;
        private final CountDownLatch lost = new CountDownLatch(1);
        private final CountDownLatch eviction;

        Relay(String upstream, int preload) throws IOException {
            expectedOffset = preload;
            eviction = new CountDownLatch(preload == 0 ? 0 : 1);
            for (String address : upstream.split(",")) {
                int target = Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
                listeners.put(target, new ServerSocket(0, 10, InetAddress.getLoopbackAddress()));
            }
            listeners.forEach((target, socket) -> Thread.startVirtualThread(() -> accept(target, socket)));
        }

        String bootstrap() {
            var addresses = new ArrayList<String>();
            for (ServerSocket socket : listeners.values()) addresses.add("127.0.0.1:" + socket.getLocalPort());
            return String.join(",", addresses);
        }

        private void accept(int port, ServerSocket listener) {
            try {
                while (true) {
                    Socket client = listener.accept();
                    Thread.startVirtualThread(() -> bridge(client, port));
                }
            } catch (IOException failure) {
                if (!listener.isClosed()) fault.compareAndSet(null, failure);
            }
        }

        private void bridge(Socket client, int port) {
            try (client; var broker = new Socket("127.0.0.1", port)) {
                client.setTcpNoDelay(true);
                broker.setTcpNoDelay(true);
                var pending = new ConcurrentHashMap<Integer, Request>();
                Thread.startVirtualThread(() -> forward(client, broker, pending));
                var input = new DataInputStream(broker.getInputStream());
                var output = new DataOutputStream(client.getOutputStream());
                while (true) {
                    ByteBuffer frame = read(input);
                    int correlation = frame.getInt();
                    Request request = pending.remove(correlation);
                    if (request == null) throw new AssertionError("Unmatched relay response " + correlation);
                    if (request.api == 0 && successfulProduce(frame, request, correlation)) return;
                    if (request.api == 3) {
                        var response = new MetadataResponseData(new ByteBufferAccessor(frame), request.version);
                        for (var node : response.brokers()) {
                            ServerSocket relay = listeners.get(node.port());
                            if (relay == null) throw new AssertionError("Unexpected metadata port " + node.port());
                            node.setHost("127.0.0.1").setPort(relay.getLocalPort());
                        }
                        ByteBuffer body = MessageUtil.toByteBuffer(response, request.version);
                        output.writeInt(4 + body.remaining());
                        output.writeInt(correlation);
                        output.write(body.array(), body.arrayOffset() + body.position(), body.remaining());
                    } else {
                        send(output, frame);
                    }
                    output.flush();
                }
            } catch (EOFException | SocketException expected) {
                // A normal client disconnect or the deliberately interrupted socket.
            } catch (Throwable failure) {
                fault.compareAndSet(null, failure);
            }
        }

        private boolean successfulProduce(ByteBuffer frame, Request request, int correlation) {
            var response = new ProduceResponseData(new ByteBufferAccessor(frame.slice()), request.version);
            if (response.responses().size() != 1) throw new AssertionError("Expected one Produce topic");
            var topic = response.responses().iterator().next();
            if (!topic.name().equals("bloom") || topic.partitionResponses().size() != 1) {
                throw new AssertionError("Expected one Produce partition");
            }
            var partition = topic.partitionResponses().get(0);
            if (partition.errorCode() != 0) return false;
            if (partition.index() != 1 || partition.baseOffset() != expectedOffset) {
                throw new AssertionError("Unexpected successful response " + partition);
            }
            if (dropped.compareAndSet(null, request.batch)) {
                System.out.printf("Relay received successful p1 offset %d at correlation %d and closed before forwarding it%n",
                        expectedOffset, correlation);
                lost.countDown();
                return true;
            }
            if (!Arrays.equals(dropped.get(), request.batch)) throw new AssertionError("Retry changed the batch bytes");
            retried.set(true);
            System.out.printf("Relay forwarded successful p1 offset %d on byte-identical retry at correlation %d%n",
                    expectedOffset, correlation);
            return false;
        }

        private void forward(Socket client, Socket broker, Map<Integer, Request> pending) {
            try (client; broker) {
                var input = new DataInputStream(client.getInputStream());
                var output = new DataOutputStream(broker.getOutputStream());
                while (true) {
                    ByteBuffer frame = read(input);
                    short api = frame.getShort(0);
                    short version = frame.getShort(2);
                    int correlation = frame.getInt(4);
                    byte[] batch = null;
                    if (api == 0) {
                        if (version != 4) throw new AssertionError("Expected Produce v4");
                        RequestHeader.parse(frame);
                        var produce = new ProduceRequestData(new ByteBufferAccessor(frame.slice()), version);
                        if (produce.topicData().size() != 1) throw new AssertionError("Expected one Produce topic");
                        var topic = produce.topicData().iterator().next();
                        if (!topic.name().equals("bloom") || topic.partitionData().size() != 1) {
                            throw new AssertionError("Expected one Produce partition");
                        }
                        var partition = topic.partitionData().get(0);
                        if (partition.index() != 1) throw new AssertionError("Expected partition one");
                        var records = (MemoryRecords) partition.records();
                        ByteBuffer data = records.buffer();
                        batch = new byte[data.remaining()];
                        data.get(batch);
                        if (dropped.get() != null && !eviction.await(12, TimeUnit.SECONDS))
                            throw new AssertionError("Cache eviction check did not finish");
                    } else if (api == 3 && version != 4) {
                        throw new AssertionError("Expected Metadata v4");
                    }
                    pending.put(correlation, new Request(api, version, batch));
                    send(output, frame);
                    output.flush();
                }
            } catch (EOFException | SocketException expected) {
                // The downstream bridge owns the fault injection and closes both ends.
            } catch (Throwable failure) {
                fault.compareAndSet(null, failure);
            }
        }

        private static ByteBuffer read(DataInputStream input) throws IOException {
            int length = input.readInt();
            if (length < 4 || length > 1_048_576) throw new IOException("Unexpected Kafka frame length " + length);
            byte[] bytes = input.readNBytes(length);
            if (bytes.length != length) throw new EOFException("Truncated Kafka frame");
            return ByteBuffer.wrap(bytes);
        }

        private static void send(DataOutputStream output, ByteBuffer frame) throws IOException {
            output.writeInt(frame.limit());
            output.write(frame.array(), frame.arrayOffset(), frame.limit());
        }

        void verify() {
            if (fault.get() != null) throw new AssertionError("Relay error", fault.get());
            if (dropped.get() == null || !retried.get()) throw new AssertionError("Missing successful lost-ack retry");
        }

        @Override
        public void close() throws IOException {
            for (ServerSocket socket : listeners.values()) socket.close();
        }
    }

    private static byte[] value(int offset, boolean wide) {
        byte[] bytes = new byte[wide ? 65464 : 400];
        for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) (103 + offset * 31 + i);
        return bytes;
    }

    private static ProducerRecord<byte[], byte[]> batch(int offset, boolean wide) {
        return new ProducerRecord<>("bloom", 1, 1700000000000L, null, value(offset, wide));
    }

    private static void readRange(String bootstrap, int records, boolean verifyEnd) {
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false, "auto.offset.reset", "none",
                "fetch.max.bytes", 65536, "max.partition.fetch.bytes", 65536, "fetch.max.wait.ms", 50),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition("bloom", 1);
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            int next = 0;
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (next < records && System.nanoTime() < end) {
                for (var record : consumer.poll(Duration.ofMillis(100))) {
                    if (record.offset() != next || !Arrays.equals(value(next, true), record.value()))
                        throw new AssertionError("Unexpected payload or offset " + next);
                    next++;
                }
            }
            if (next != records || (verifyEnd && !consumer.poll(Duration.ofMillis(200)).isEmpty()))
                throw new AssertionError("Expected exactly " + records + " records, got " + next);
        }
    }

    private static final int EXTENDED_RECORDS = 240;
    
    private static byte[] extendedValue(int record) {
        byte[] bytes = new byte[1024];
        for (int i = 0; i < bytes.length; i++) bytes[i] = (byte)(i + 31 * record);
        ByteBuffer.wrap(bytes).putInt(record);
        return bytes;
    }
    
    private static void extendedRead(String bootstrap, int expected, boolean verifyEnd) {
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false, "auto.offset.reset", "none",
                "fetch.max.bytes", 65536, "max.partition.fetch.bytes", 65536, "fetch.max.wait.ms", 50),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition("bloom", 1);
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            int next = 0;
            while (next < expected && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (next >= expected || record.offset() != next || record.partition() != 1
                            || record.key() != null || !Arrays.equals(extendedValue(next), record.value()))
                        throw new AssertionError("Unexpected wide record at offset " + next);
                    next++;
                }
            }
            if (next != expected || consumer.position(partition) != expected
                    || (verifyEnd && !consumer.poll(Duration.ofMillis(300)).isEmpty()))
                throw new AssertionError("Expected byte-exact progress to " + expected + ", got " + next);
            System.out.printf("Stock Fetch with both byte limits at 65,536 verified %d exact values and advanced to offset %d%n", next, next);
        }
    }
    
    private static void evictExtended(String bootstrap, int preload) {
        // Keep each returned batch partly buffered so polling cannot prefetch
        // the target while the relay waits to forward the retry.
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "enable.auto.commit", false, "auto.offset.reset", "none",
                "fetch.max.bytes", 65536, "max.partition.fetch.bytes", 65536, "fetch.max.wait.ms", 50,
                "max.poll.records", 1), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition("bloom", 1);
            consumer.assign(List.of(partition));
            for (int offset = 0; offset < preload; offset += EXTENDED_RECORDS) {
                consumer.seek(partition, offset);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                var records = consumer.poll(Duration.ofMillis(100));
                while (records.isEmpty() && System.nanoTime() < deadline)
                    records = consumer.poll(Duration.ofMillis(100));
                if (records.count() != 1 || records.iterator().next().offset() != offset
                        || !Arrays.equals(extendedValue(offset), records.iterator().next().value()))
                    throw new AssertionError("Unexpected eviction read at " + offset);
            }
        }
    }

    private static void extendedProduce(String upstream, java.nio.file.Path path, int preload) throws Exception {
        try (var relay = new Relay(upstream, preload)) {
            var config = Map.<String, Object>of(
                    "bootstrap.servers", relay.bootstrap(), "key.serializer", ByteArraySerializer.class,
                    "value.serializer", ByteArraySerializer.class, "max.request.size", 278524,
                    "compression.type", "none", "batch.size", 262144, "linger.ms", 1000,
                    "acks", "all", "request.timeout.ms", 5000, "delivery.timeout.ms", 25000);
            if (!new ProducerConfig(config).getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG))
                throw new AssertionError("Expected default idempotence");
            if (preload > 0) {
                var direct = new HashMap<>(config);
                direct.put("bootstrap.servers", upstream);
                try (var producer = new KafkaProducer<byte[], byte[]>(direct)) {
                    for (int start = 0; start < preload; start += EXTENDED_RECORDS) {
                        var replies = new ArrayList<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>>();
                        for (int i = start; i < start + EXTENDED_RECORDS; i++)
                            replies.add(producer.send(new ProducerRecord<>("bloom", 1, 1700000000000L, null, extendedValue(i))));
                        producer.flush();
                        for (int i = 0; i < EXTENDED_RECORDS; i++)
                            if (replies.get(i).get(10, TimeUnit.SECONDS).offset() != start + i)
                                throw new AssertionError("Unexpected preload offset");
                    }
                }
            }
            try (var producer = new KafkaProducer<byte[], byte[]>(config)) {
                if (System.getenv("BLOOM_TEST_HOLD_EXTENDED_FOLLOWER") != null && preload == 0) {
                    producer.partitionsFor("bloom");
                    java.nio.file.Files.createFile(path.resolveSibling("extended-ready"));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!java.nio.file.Files.exists(path.resolveSibling("extended-send"))) {
                        if (System.nanoTime() >= deadline) throw new AssertionError("No extended send signal");
                        Thread.sleep(5);
                    }
                }
                var replies = new ArrayList<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>>();
                for (int i = 0; i < EXTENDED_RECORDS; i++)
                    replies.add(producer.send(new ProducerRecord<>("bloom", 1, 1700000000000L, null, extendedValue(preload + i))));
                if (preload > 0) {
                    if (!relay.lost.await(10, TimeUnit.SECONDS)) throw new AssertionError("No lost extended reply");
                    evictExtended(upstream, preload);
                    relay.eviction.countDown();
                }
                producer.flush();
                for (int i = 0; i < EXTENDED_RECORDS; i++) {
                    var ack = replies.get(i).get(10, TimeUnit.SECONDS);
                    if (ack.partition() != 1 || ack.offset() != preload + i) throw new AssertionError("Unexpected ACK " + ack);
                }
            }
            relay.verify();
            if (preload > 0) extendedRead(upstream, preload + EXTENDED_RECORDS, true);
            byte[] captured = relay.dropped.get();
            ByteBuffer header = ByteBuffer.wrap(captured);
            if (captured.length != 248157 || header.getInt(57) != EXTENDED_RECORDS || header.getLong(43) <= 0)
                throw new AssertionError("Unexpected batch size/count or producer identity");
            java.nio.file.Files.write(path, captured);
            System.out.printf("Stock producer retried %d exact encoded bytes for %d distinguishable 1 KiB records%n",
                    captured.length, EXTENDED_RECORDS);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 3 && args[1].equals("extended-produce")) {
            extendedProduce(args[0], java.nio.file.Path.of(args[2]), 0);
            return;
        }
        if (args.length == 2 && args[1].equals("extended-fetch")) {
            extendedRead(args[0], EXTENDED_RECORDS, true);
            return;
        }
        if (args.length == 3 && args[1].equals("extended-cold")) {
            extendedProduce(args[0], java.nio.file.Path.of(args[2]), 3 * EXTENDED_RECORDS);
            return;
        }
        boolean cold = args.length == 2 && args[1].equals("cold");
        boolean wide = cold || (args.length == 2 && args[1].equals("wide"));
        int preload = cold ? 6 : 0;
        try (var relay = new Relay(args[0], preload)) {
            var config = Map.<String, Object>of(
                    "bootstrap.servers", relay.bootstrap(),
                    "key.serializer", ByteArraySerializer.class,
                    "value.serializer", ByteArraySerializer.class,
                    "max.request.size", wide ? 73728 : 1048576,
                    "request.timeout.ms", cold ? 12000 : 2500,
                    "delivery.timeout.ms", 25000);
            if (!new ProducerConfig(config).getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)) {
                throw new AssertionError("Expected default idempotence");
            }
            if (cold) {
                var direct = new HashMap<>(config);
                direct.put("bootstrap.servers", args[0]);
                try (var producer = new KafkaProducer<byte[], byte[]>(direct)) {
                    for (int offset = 0; offset < preload; offset++) {
                        var ack = producer.send(batch(offset, true)).get(10, TimeUnit.SECONDS);
                        if (ack.offset() != offset) throw new AssertionError("Unexpected preload ACK " + ack);
                    }
                }
            }
            var producer = new KafkaProducer<byte[], byte[]>(config);
            try {
                var future = producer.send(batch(preload, wide));
                if (cold) {
                    if (!relay.lost.await(10, TimeUnit.SECONDS)) throw new AssertionError("No lost reply");
                    readRange(args[0], 3, false);
                    System.out.println("Stock Fetch displaced the retry target with three older wide frames");
                    relay.eviction.countDown();
                }
                var ack = future.get(25, TimeUnit.SECONDS);
                if (ack.partition() != 1 || ack.offset() != preload)
                    throw new AssertionError("Unexpected stock ACK " + ack);
            } finally {
                producer.close(Duration.ZERO);
            }
            relay.verify();
            if (wide && relay.dropped.get().length != 65536) throw new AssertionError("Expected a 65536-byte batch");
            if (wide) System.out.println("Stock lost-reply retry compared all 65536 record-batch bytes");
            if (cold) {
                readRange(args[0], preload + 1, true);
                System.out.printf("Stock Fetch verified exact offsets [0,%d) with no duplicate%n", preload + 1);
            }
        }
    }
}
