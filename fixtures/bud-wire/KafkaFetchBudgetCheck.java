import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

public final class KafkaFetchBudgetCheck {
    private static final int[] BATCH_BYTES = {470, 670, 170, 470};
    private static final Pattern CORRELATION = Pattern.compile("correlationId=(\\d+),");
    private static final Pattern OFFSET = Pattern.compile(
            "FetchPartition\\(partition=(\\d+),[^)]*fetchOffset=(\\d+),");
    private record Partition(int id, int detail) {}

    private static List<Partition> partitions(Pattern pattern, String line) {
        var result = new ArrayList<Partition>();
        var fields = pattern.matcher(line);
        while (fields.find()) {
            result.add(new Partition(Integer.parseInt(fields.group(1)), Integer.parseInt(fields.group(2))));
        }
        return result;
    }

    private static int correlation(String line) {
        var match = CORRELATION.matcher(line);
        if (!match.find()) throw new AssertionError(line);
        return Integer.parseInt(match.group(1));
    }

    private static void observe(Path work, String mode, int partitionMax, int requestMax, int start0,
                                int[] batchBytes, int brokerMax) throws Exception {
        var records = Pattern.compile("PartitionData\\(partitionIndex=(\\d+), errorCode=0, highWatermark="
                + batchBytes.length + ",.*?records=MemoryRecords\\(size=(\\d+),");
        Map<Integer, List<Partition>> requests = new HashMap<>();
        int[] frontier = {start0, 0};
        boolean first = true;
        for (String line : Files.readAllLines(work.resolve(mode + ".txt"))) {
            if (line.contains("Sending FETCH request")) {
                var requested = partitions(OFFSET, line);
                String partLimit = "partitionMaxBytes=" + partitionMax + ",";
                if (!line.contains("maxBytes=" + requestMax + ",")
                        || line.split(Pattern.quote(partLimit), -1).length - 1 != requested.size()) {
                    throw new AssertionError("Unexpected on-wire Fetch limits in " + line);
                }
                requests.put(correlation(line), requested);
            } else if (line.contains("Received FETCH response")) {
                var requested = requests.remove(correlation(line));
                var returned = partitions(records, line);
                if (requested == null || requested.size() != returned.size()) {
                    throw new AssertionError("Missing or malformed response partition in " + line);
                }
                if (first && (requested.size() != 2 || requested.getFirst().id() == requested.getLast().id()
                        || (start0 > 0 && requested.getFirst().id() != 0))) {
                    throw new AssertionError("First Fetch did not exercise both partitions in " + mode);
                }
                int remaining = Math.min(requestMax, brokerMax);
                boolean canExceed = true;
                for (int i = 0; i < requested.size(); i++) {
                    var request = requested.get(i);
                    var response = returned.get(i);
                    int offset = request.detail();
                    int p = request.id();
                    if (response.id() != p || offset != frontier[p]) {
                        throw new AssertionError("Partition ordering or Fetch progress changed in " + line);
                    }
                    int bytes = 0;
                    int limit = Math.min(partitionMax, remaining);
                    while (offset < batchBytes.length
                            && (canExceed || bytes + batchBytes[offset] <= limit)) {
                        bytes += batchBytes[offset++];
                        canExceed = false;
                    }
                    remaining -= bytes;
                    if (response.detail() != bytes) throw new AssertionError(
                            "Wrong record bytes in " + mode + " for p" + p + ": " + response.detail()
                                    + " instead of " + bytes + " in " + line);
                    frontier[p] = offset;
                }
                if (first) {
                    System.out.println(mode + " first Fetch " + returned.stream()
                            .map(p -> "p" + p.id() + "=" + p.detail() + " bytes").toList());
                    first = false;
                }
            }
        }
        if (first || frontier[0] != batchBytes.length || frontier[1] != batchBytes.length) {
            throw new AssertionError("Incomplete trace for " + mode);
        }
    }

    public static void main(String[] args) throws Exception {
        var work = Path.of(args[0]);
        if (args.length == 2 && args[1].equals("large")) {
            int[] batches = new int[34];
            Arrays.fill(batches, 2000);
            observe(work, "cap", 200000, 200000, 0, batches, 128000);
            observe(work, "boundary", 65001, 127999, 0, batches, 128000);
            observe(work, "cap-wait", 200000, 200000, 0, batches, 128000);
        } else {
            observe(work, "small", 200, 200, 0, BATCH_BYTES, 128000);
            observe(work, "empty-first", 200, 200, 4, BATCH_BYTES, 128000);
            observe(work, "prefix", 1000, 4096, 0, BATCH_BYTES, 128000);
            observe(work, "medium", 1200, 1750, 0, BATCH_BYTES, 128000);
            observe(work, "large", 4096, 4096, 0, BATCH_BYTES, 128000);
        }
        System.out.println("Stock Fetch traces matched ordered whole-batch prefixes and byte limits at every offset");
    }
}
