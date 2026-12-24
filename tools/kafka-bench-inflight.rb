#!/usr/bin/env ruby
active = false
sent = {}
depth = Hash.new(0)
per_connection_peak = Hash.new(0)
latencies = []
successful = []
reconnects = Hash.new(0)
peak = 0
overlap = 0
reordered = 0
shapes = Hash.new(0)
batches = Hash.new(0)
partitions = Hash.new(0)
attempts = 0
errors = Hash.new(0)
File.foreach(ARGV.fetch(0)) do |line|
  active = true if line.start_with?('BENCH_WINDOW_START')
  active = false if line.start_with?('BENCH_WINDOW_END')
  next unless active
  if (m = line.match(/\[Producer clientId=([^\]]+)\] Initiating connection to node .* \(id: (-?\d+) /))
    reconnects[m.captures] += 1
  elsif (m = line.match(/^(\d+).* Sending PRODUCE request .*clientId=([^,]+), correlationId=(\d+).* to node (-?\d+):/))
    time, client, correlation, node = m.captures
    id = [client, correlation.to_i]
    connection = [client, node]
    abort "Duplicate outstanding correlation #{id}" if sent.key?(id)
    sent[id] = [time.to_i, connection]
    sizes = line[/partitionSizes=\[([^\]]*)\]/, 1]
    if sizes
      entries = sizes.scan(/bloom-(\d+)=(\d+)/)
      shapes[entries.length] += 1
      entries.each do |partition, bytes|
        partitions[partition.to_i] += 1
        batches[bytes.to_i] += 1
      end
    end
    depth[connection] += 1
    per_connection_peak[connection] = [per_connection_peak[connection], depth[connection]].max
    attempts += 1
    overlap += 1 if depth[connection] > 1
    peak = [peak, sent.size].max
  elsif (m = line.match(/^(\d+).* Received PRODUCE response .*clientId=([^,]+), correlationId=(\d+)/))
    time, client, correlation = m.captures
    id = [client, correlation.to_i]
    if (request = sent.delete(id))
      reordered += 1 if sent.any? { |(_, older), (_, connection)| older < id[1] && connection == request[1] }
      depth[request[1]] -= 1
      latency = time.to_i - request[0]
      latencies << latency
      partition_errors = line.scan(/errorCode=(\d+)/).flatten.map(&:to_i).reject(&:zero?)
      successful << latency if partition_errors.empty?
      partition_errors.each { |code| errors[code] += 1 }
    end
  end
end
abort 'No measured Produce requests' if latencies.empty?
latencies.sort!
puts "requests=#{attempts} matched=#{latencies.size} outstanding_at_end=#{sent.size} peak=#{peak} overlapping_sends=#{overlap} " \
     "wire_p50_ms=#{latencies[latencies.size/2]} wire_p99_ms=#{latencies[(0.99*(latencies.size-1)).ceil]} wire_p999_ms=#{latencies[(0.999*(latencies.size-1)).ceil]} errors=#{errors}"
puts "partitions_per_request=#{shapes.sort.to_h} responses_overtaking_earlier_request=#{reordered}"
puts "produce_connections=#{per_connection_peak.size} per_connection_peak=#{per_connection_peak.sort.to_h}"
puts "batches_by_partition=#{partitions.sort.to_h} encoded_batch_bytes_histogram=#{batches.sort.to_h}"
successful.sort!
unless successful.empty?
  puts "successful_response_wire_p50_ms=#{successful[successful.size/2]} successful_response_wire_p99_ms=#{successful[(0.99*(successful.size-1)).ceil]}"
end
puts "produce_connection_opens_during_measurement=#{per_connection_peak.keys.sum { |key| reconnects[key] }}"
