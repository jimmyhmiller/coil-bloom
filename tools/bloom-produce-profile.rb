#!/usr/bin/env ruby
# Attribute the last partition result for each measured Produce request.
directory = ARGV.fetch(0)
wire = {}
timed = false
File.foreach(File.join(directory, 'producer.log')) do |line|
  timed = true if line.start_with?('BENCH_WINDOW_START')
  timed = false if line.start_with?('BENCH_WINDOW_END')
  next unless timed && (m = line.match(/^(\d+).* (Sending PRODUCE request|Received PRODUCE response).*correlationId=(\d+)/))
  (wire[m[3].to_i] ||= {})[m[2].start_with?('Sending') ? :send : :receive] = m[1].to_i
end

Event = Struct.new(:file, :start, :step, :out, :tick, :kind, :relation, :row)
events = Hash.new { |h, k| h[k] = [] }
cpu = {}
arrival = {}
Dir[File.join(directory, '{broker,raft}-*.log')].each do |file|
  read_marks = Hash.new { |h, k| h[k] = [] }
  read_at = Hash.new(0)
  consumed = Hash.new(0)
  File.foreach(file) do |line|
    tag, *parts = line.split
    case tag
    when 'tcpread'
      conn, bytes, stamp = parts.map(&:to_i)
      read_at[conn] += bytes
      read_marks[conn] << [read_at[conn], stamp]
    when 'tcpconsume'
      conn, ticket, bytes = parts.map(&:to_i)
      consumed[conn] += bytes
      mark = read_marks[conn].bsearch { |position, _| position >= consumed[conn] }
      arrival[ticket] = mark.last if mark && bytes.positive?
    when 'ticktrace'
      start, step, out, tick, kind, relation, *row = parts
      fields = row.map { |v| v.start_with?('s=') ? v[2..] : v[2..].to_i }
      events[[kind, relation]] << Event.new(file, start.to_i, step.to_i, out.to_i, tick.to_i, kind, relation, fields)
    when 'tickcpu'
      tick, start, step, commit, sent, = parts.map(&:to_i)
      cpu[[file, tick]] = [step - start, commit - step, sent - commit]
    end
  end
end

def pick(events, kind, *relations)
  relations.flat_map { |relation| events[[kind, relation]] }
end

admissions = pick(events, 'visible', 'admission').select { |e| e.row[5].zero? && wire[e.row[4]]&.key?(:receive) }
parents = admissions.group_by { |e| e.row[1] }
work = admissions.to_h { |e| [e.row[0], e] }
abort 'No measured Produce admissions' if work.empty?
stats = Hash.new { |h, k| h[k] = [] }
def delta(stats, name, first, last)
  stats[name] << (last - first) / 1e6 if first && last && last >= first
end

queries = pick(events, 'effect', 'check_producer').group_by { |e| e.row[2] }
checks = pick(events, 'visible', 'producer_checked').group_by { |e| e.row[2] }
lookup = pick(events, 'visible', 'producer_lookup').group_by { |e| e.row[1] }
send = pick(events, 'effect', 'authorized_append', 'batch_append_cached').group_by { |e| e.row[2] }
ingress = pick(events, 'visible', 'authorized_append', 'batch_append_cached').group_by { |e| e.row[2] }
intent = pick(events, 'visible', 'client_intent').group_by { |e| e.row[3] }
validation = pick(events, 'visible', 'publishable').group_by { |e| e.row[1] }
acks = pick(events, 'visible', 'sequenced_ack', 'batch_ack').group_by { |e| e.row[1] }
raft_acks = pick(events, 'effect', 'sequenced_ack', 'batch_ack').group_by { |e| e.row[1] }
reply = pick(events, 'effect', 'reply_later').group_by { |e| e.row[1] }
retired = pick(events, 'visible', 'retired').group_by { |e| e.row[0] }
local_entries = pick(events, 'visible', 'entry_receipt').select { |e| e.row[7] == 1 }.group_by { |e| [e.file, e.row[1]] }
commits = pick(events, 'visible', 'commit_intent').group_by(&:file)
replica_replies = pick(events, 'visible', 'append_result').select { |e| e.row[6] == 2 }.group_by(&:file)
forwards = pick(events, 'effect', 'append_entries').select { |e| e.row[5].positive? }.group_by { |e| [e.file, e.row[5]] }
matched = 0
parents.each do |parent, parts|
  next unless parts.all? { |e| acks[e.row[0]]&.size == 1 }
  critical = parts.max_by { |e| acks[e.row[0]].first.start }
  ticket = critical.row[0]
  admitted = intent[ticket]&.first
  delivered = ingress[ticket]&.first
  forwarded = send[ticket]&.first
  response = reply[parent]&.first
  next unless admitted && delivered && forwarded && response
  idx = admitted.row[0]
  term = admitted.row[1]
  key = [admitted.file, idx]
  stored = local_entries[key]&.find { |e| e.row[2] == term && e.start >= admitted.start }
  first_forward = forwards[key]&.select { |e| e.row[6] == term }&.min_by(&:start)
  committed = commits[admitted.file]&.find { |e| e.start >= admitted.start && e.row[2] >= idx }
  replica = (replica_replies[admitted.file] || []).select do |e|
    e.start >= admitted.start && e.row[2] == term && e.row[5] >= idx
  end.group_by { |e| e.row[1] }.values.map { |rs| rs.min_by(&:start).start }.sort
  ask = queries[ticket]&.first
  checked = checks[ticket]&.first
  decision = lookup[ticket]&.first
  ready = validation[ticket]&.first
  final_ack = raft_acks[ticket]&.first
  receive = acks[ticket].first
  delta(stats, 'input_fifo', arrival[parent], critical.start)
  delta(stats, 'validation', critical.start, ready&.step)
  delta(stats, 'identity_round_trip', ask&.out, checked&.start)
  delta(stats, 'identity_request_delivery', ask&.out, decision&.start)
  delta(stats, 'identity_lookup_evaluation', decision&.start, decision&.step)
  delta(stats, 'ready_to_dispatch', checked&.start || ready&.step, forwarded.out)
  delta(stats, 'gateway_to_raft', forwarded.out, delivered.start)
  delta(stats, 'raft_admission_evaluation', delivered.start, admitted.step)
  delta(stats, 'admission_to_journal_receipt', admitted.step, stored&.step)
  delta(stats, 'journal_to_first_forward', stored&.step, first_forward&.out)
  delta(stats, 'forward_to_both_followers', first_forward&.out, replica[1])
  delta(stats, 'both_followers_to_commit_intent', replica[1], committed&.step)
  delta(stats, 'commit_intent_to_apply_ack', committed&.step, final_ack&.out)
  delta(stats, 'raft_ack_delivery', final_ack&.out, receive.start)
  delta(stats, 'reply_assembly_fifo', receive.start, response.out)
  delta(stats, 'gateway_total', critical.start, response.out)
  matched += 1
end
abort 'No matched critical paths' if matched.zero?
puts "wire=#{wire.size} gateway_parents=#{parents.size} critical_paths=#{matched} partition_batches=#{work.size}"
stats.each do |name, samples|
  samples.sort!
  puts format('%s n=%d p50_ms=%.3f p99_ms=%.3f', name, samples.size, samples[samples.size/2],
              samples[(0.99*(samples.size-1)).ceil])
end

def ticks(rows)
  rows.map { |e| [e.file, e.tick] }.uniq
end

def summarize(name, rows, cpu, n)
  ids = ticks(rows)
  total = ids.filter_map { |id| cpu[id] }
  puts format('%s rows=%d ticks=%d ticks_per_batch=%.3f eval_cpu_ms=%.2f persistence_cpu_ms=%.2f send_cpu_ms=%.2f',
              name, rows.length, ids.length, ids.length.to_f/n,
              *[0, 1, 2].map { |i| total.sum { |sample| sample[i] } / 1e6 })
end

tracked = work.keys.sort
tracked = tracked.to_h { |ticket| [ticket, true] }
partition_indexes = intent.select { |ticket, _| tracked[ticket] }.values.flatten
replication = partition_indexes.flat_map { |e| forwards.fetch([e.file, e.row[0]], []) }
{
  'gateway_validation' => validation,
  'gateway_identity_send' => queries,
  'raft_identity_lookup' => lookup,
  'gateway_identity_result' => checks,
  'gateway_append_send' => send,
  'raft_append_admission' => intent,
  'raft_ack' => raft_acks,
  'gateway_ack' => acks,
  'gateway_retirement' => retired
}.each do |name, map|
  summarize(name, tracked.keys.flat_map { |ticket| map.fetch(ticket, []) }, cpu, work.size)
end
summarize('leader_append_entries', replication, cpu, work.size)
summarize('gateway_reply', parents.keys.flat_map { |parent| reply.fetch(parent, []) }, cpu, work.size)
summarize('gateway_reservation_receive', pick(events, 'visible', 'sequence_reserved').select { |e| tracked[e.row[2]] }, cpu, work.size)
summarize('raft_reservation_send', pick(events, 'effect', 'sequence_reserved').select { |e| tracked[e.row[2]] }, cpu, work.size)

first = admissions.map(&:start).min
last = parents.keys.flat_map { |parent| reply.fetch(parent, []) }.map(&:out).max
all_rows = events.values.flatten.select { |e| e.start >= first && e.start <= last }
all_rows.group_by { |e| File.basename(e.file).split('-').first }.each do |process, rows|
  summarize("#{process}_all_traced_activity", rows, cpu, work.size)
end

# Compare journal depths within each partition to avoid mixing leaders.
by_leader = partition_indexes.group_by(&:file)
[[:early, :first], [:late, :last]].each do |label, end_of_run|
  quartile = by_leader.values.flat_map do |rows|
    ordered = rows.sort_by { |e| e.row[0] }
    ordered.public_send(end_of_run, ordered.length / 4)
  end
  values = ticks(quartile).filter_map { |id| cpu[id]&.first }.sort
  indices = quartile.map { |e| e.row[0] }.sort
  next if values.empty?
  puts format('admission_%s_quartile ticks=%d median_index=%d p50_eval_cpu_ms=%.3f',
              label, values.length, indices[indices.length / 2], values[values.length / 2] / 1e6)
end
common_depth = partition_indexes.select { |e| (300..430).cover?(e.row[0]) }
samples = ticks(common_depth).filter_map { |id| cpu[id]&.first }.sort
unless samples.empty?
  puts format('admission_indexes_300_to_430 ticks=%d p50_eval_cpu_ms=%.3f',
              samples.size, samples[samples.size / 2] / 1e6)
end
