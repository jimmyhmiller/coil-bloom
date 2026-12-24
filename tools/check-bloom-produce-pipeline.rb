#!/usr/bin/env ruby
# Verify actual dispatch overlap and serialization from gateway traces.
same_partition = ARGV.first == '--same-partition'
ARGV.shift if same_partition
reservations = {}
same_overlap = 0
peak = 0
admissions = {}
active = {}
latest = {}
sent = Hash.new { |h, k| h[k] = [] }
replied = Hash.new { |h, k| h[k] = [] }
overlap = 0
completed = {}
completion_inversions = 0
dispatches = 0
ARGV.each do |file|
  rows = File.foreach(file).filter_map do |line|
    _, _, _, _, tick, direction, relation, *fields = line.split
    [tick, relation, fields.map { |f| f[2..].to_i }] if line.start_with?('ticktrace ') && direction == 'visible'
  end
  rows.chunk_while { |left, right| left.first == right.first }.each do |tick|
    tick.each do |_, relation, fields|
      case relation
      when 'pipeline_open'
        ticket, connection = fields
        sent[connection] << ticket
      when 'admission'
        work, parent, connection, _, _, api, _, partition = fields
        admissions[work] = [parent, connection, partition] if api.zero?
      when 'sequence_reserved'
        reservations[fields[2]] = true
      when 'retired'
        active.delete(fields.first)
        work = fields.first
        if (request = admissions[work]) && work == request.first
          completed[work] = [request[1], tick.first.first.to_i]
        end
      when 'pipeline_payload'
        ticket, connection = fields
        replied[connection] << ticket
      end
    end
    tick.each do |_, relation, fields|
      next unless relation == (same_partition ? 'append_dispatch' : 'pipeline_dispatch')
      work = fields.first
      parent, connection, partition = admissions.fetch(work)
      key = [connection, partition]
      abort "Partition #{key} dispatched out of request order" if latest.fetch(key, 0) >= parent
      predecessors = active.select { |_, stream| stream == key }.keys
      unless predecessors.empty?
        abort "Partition #{key} dispatched while its predecessor was active" unless same_partition
        abort "Partition #{key} advanced without a reservation" unless predecessors.all? { |prior| reservations[prior] }
        same_overlap += 1
      end
      peak = [peak, predecessors.length + 1].max
      abort "Partition #{key} exceeded its dispatch window" if same_partition && peak > 3
      overlap += 1 if active.any? do |other, stream|
        stream.first == connection && stream.last != partition && admissions.fetch(other).first != parent
      end
      active[work] = [connection, partition]
      latest[key] = parent
      dispatches += 1
    end
  end
end
if same_partition
  abort 'No same-partition append overlap observed' if same_overlap.zero?
  puts "Observed #{same_overlap} same-partition dispatch overlaps with reservation receipts, peak #{peak}."
else
  abort 'No inter-request cross-partition append overlap observed' if overlap.zero?
end
abort 'Gateway did not return responses in admission order' unless sent == replied
completed.each do |parent, (connection, tick)|
  completion_inversions += 1 if sent[connection].any? do |older|
    older_tick = completed[older]&.last
    older < parent && older_tick && older_tick > tick
  end
end
puts "Observed #{completion_inversions} single-partition completions ahead of an earlier request completing on the same connection."
puts "Trace verified #{dispatches} appends, #{overlap} dispatches overlapping a different request on the other partition, and #{replied.values.sum(&:size)} ordered responses."
