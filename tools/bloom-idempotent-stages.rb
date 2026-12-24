#!/usr/bin/env ruby
# Correlate generic stream read/consume events and existing Bloom relation traces.
Event = Struct.new(:start, :step, :out, :direction, :relation, :fields)
directory = ARGV.fetch(0)
windows = {}
active = false
File.foreach(File.join(directory, 'producer.log')) do |line|
  active = true if line.start_with?('BENCH_WINDOW_START')
  active = false if line.start_with?('BENCH_WINDOW_END')
  next unless active
  if (match = line.match(/^(\d+).* (Sending PRODUCE request|Received PRODUCE response).*correlationId=(\d+)/))
    direction = match[2].start_with?('Sending') ? :send : :receive
    (windows[match[3].to_i] ||= {})[direction] = match[1].to_i
  end
end
def event(line)
  _, start, step, out, _, direction, relation, *fields = line.split
  Event.new(start.to_i, step.to_i, out.to_i, direction, relation,
            fields.map { |f| f.start_with?('s=') ? f[2..] : Integer(f[2..]) })
end
arrivals = {}
gateway = Hash.new { |h,k| h[k] = {} }
parents = Hash.new { |h,k| h[k] = [] }
Dir[File.join(directory,'broker-*.log')].each do |file|
  reads = Hash.new { |h,k| h[k] = [] }
  read_offset = Hash.new(0)
  consumed_offset = Hash.new(0)
  File.foreach(file) do |line|
    case line
    when /^tcpread (\d+) (\d+) (\d+)/
      socket, length, time = [$1,$2,$3].map(&:to_i)
      read_offset[socket] += length
      reads[socket] << [read_offset[socket],time]
    when /^tcpconsume (\d+) (\d+) (\d+)/
      socket, ticket, length = [$1,$2,$3].map(&:to_i)
      consumed_offset[socket] += length
      entry = reads[socket].bsearch { |offset,_| offset >= consumed_offset[socket] }
      arrivals[ticket] = entry.last if entry && length.positive?
    when /^ticktrace /
      e = event(line)
      f = e.fields
      if e.relation == 'admission' && e.direction == 'visible' && f[5] == 0
        parents[f[1]] << e
      elsif %w[check_producer authorized_append].include?(e.relation) && e.direction == 'effect'
        gateway[e.relation][f[2]] ||= e
      elsif %w[producer_checked sequenced_ack].include?(e.relation) && e.direction == 'visible'
        gateway[e.relation][e.relation == 'producer_checked' ? f[2] : f[1]] ||= e
      elsif e.relation == 'reply_later' && e.direction == 'effect'
        gateway[e.relation][f[1]] ||= e
      end
    end
  end
end
raft = Hash.new { |h,k| h[k] = {} }
Dir[File.join(directory,'raft-*.log')].each do |file|
  File.foreach(file) do |line|
    next unless line.start_with?('ticktrace ')
    e = event(line)
    if (e.relation == 'sequence_new' && e.direction == 'visible') ||
       (e.relation == 'sequenced_ack' && e.direction == 'effect')
      raft[e.relation][e.fields[1]] ||= e
    end
  end
end
stages = Hash.new { |h,k| h[k] = [] }
parents.each do |parent, offers|
  admission = offers.first
  wire = windows[admission.fields[4]]
  next unless wire && wire[:send] && wire[:receive]
  critical = offers.max_by { |e| gateway['sequenced_ack'][e.fields[0]]&.start || 0 }
  work = critical.fields[0]
  ask = gateway['check_producer'][work]
  checked = gateway['producer_checked'][work]
  target = gateway['authorized_append'][work]
  admitted = raft['sequence_new'][work]
  applied = raft['sequenced_ack'][work]
  reply = gateway['reply_later'][parent]
  arrival = arrivals[parent]
  next unless [ask, checked, target, admitted, applied, reply, arrival].all?
  stages['client_wire'] << wire[:receive] - wire[:send]
  stages['buffer_fifo'] << ((admission.start - arrival)/1e6)
  stages['gateway_service'] << (reply.out - admission.start)/1e6
  stages['authority_round_trip'] << (checked.start - ask.out)/1e6
  stages['dispatch_to_sequenced_admission'] << (admitted.step - target.out)/1e6
  stages['sequenced_admission_to_raft_ack'] << (applied.out - admitted.step)/1e6
end
abort 'No matching measured requests' if stages.empty?
stages.each do |stage, sample|
  sample.sort!
  puts format('%s n=%d p50_ms=%.3f p99_ms=%.3f',stage,sample.size,sample[sample.size/2],
              sample[(0.99*(sample.size-1)).ceil])
end
