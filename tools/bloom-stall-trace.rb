#!/usr/bin/env ruby
# Feed this the bloom/ directory from bloom-kafka-wide-stall.sh.
require 'pathname'

trace = Pathname(ARGV.fetch(0))
warning = trace.join('producer.log').each_line.find do |line|
  line.match?(/Got error produce response with correlation id \d+ on topic-partition bloom-[01]/)
end
abort 'No stock Produce error was logged' unless warning
correlation, partition = warning.match(/correlation id (\d+) on topic-partition bloom-([01])/).captures
puts warning

paths = trace.glob('broker-*.log') + trace.glob('raft-*.log')
ticket = nil
gateway = nil
paths.select { |path| path.basename.to_s.start_with?('broker-') }.each do |path|
  row = path.each_line.find do |line|
    line.match?(/ visible admission .* i=#{correlation} i=0 n=5 i=#{partition} /)
  end
  next unless row
  gateway = path
  ticket = row[/visible admission i=(\d+)/, 1]
  break
end
abort 'The timed-out correlation has no decoded gateway admission' unless ticket

append_index = nil
leader = nil
offsets = nil
paths.each do |path|
  rows = path.each_line.select { |line| line.match?(/\bi=#{ticket}(?: |$)/) }
  next if rows.empty?
  puts "\n#{path.basename}"
  rows.each { |row| puts row }
  ack = rows.filter_map do |row|
    row.match(/effect sequenced_ack s=\S+ i=#{ticket} i=(\d+) i=\d+ i=(\d+) i=(\d+) i=0$/)
  end.first
  if ack
    leader = path
    append_index, base, finish = ack.captures
    offsets = [base, finish]
  end
end

abort 'The request did not emit a successful Raft ACK under this ticket' unless append_index
base, finish = offsets
receipt_pattern = /visible entry_cached i=\d+ i=#{append_index} .* i=#{base} i=#{finish} i=1$/
result_pattern = /(?:effect|visible) append_result .* i=#{append_index.to_i - 1} i=#{append_index} i=2$/
receipts = {}
paths.select { |path| path.basename.to_s.start_with?('raft-') }.each do |path|
  next unless path.basename.to_s.match?(/raft-[#{partition == '0' ? '012' : '345'}]\.log/)
  receipt = path.each_line.find { |row| row.match?(receipt_pattern) }
  result = path.each_line.find { |row| row.match?(result_pattern) }
  receipts[path] = result.split[1].to_i if path != leader && result
  puts "\n#{path.basename}"
  puts receipt if receipt
  puts result if result
end
arrival = leader.each_line.find { |row| row.match?(result_pattern) }
if arrival && !receipts.empty?
  from = receipts.values.min
  to = arrival.split[1].to_i
  stale = leader.each_line.count do |row|
    next false unless row.include?('visible append_result')
    fields = row.split
    fields[5] == 'visible' && fields[6] == 'append_result' &&
      fields[1].to_i.between?(from, to) &&
      fields[-2] == "i=#{append_index.to_i - 1}"
  end
  puts "\nFirst current ACK arrived #{(to - from) / 1_000_000.0} ms after a follower emitted it"
  puts "Predecessor ACKs processed while waiting=#{stale}"
end
puts "Gateway=#{gateway.basename} ticket=#{ticket} partition=#{partition} index=#{append_index} offsets=[#{base},#{finish})"
