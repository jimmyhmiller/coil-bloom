#!/usr/bin/env ruby
# Diagnostic trace analysis for one healthy, fixed-leader page-cache trial.
require 'set'
require 'csv'
require 'zlib'

Event = Struct.new(:start, :step, :durable, :tick, :direction, :relation, :fields)
def events(path)
  if File.file?(path)
    return File.open(path) { |stream| parse_events(stream) }
  end
  Zlib::GzipReader.open("#{path}.gz") { |stream| parse_events(stream) }
end

def parse_events(stream)
  stream.each_line.filter_map do |line|
    next unless line.start_with?('ticktrace ')
    _, start, step, durable, tick, direction, relation, *terms = line.split
    fields = terms.map { |t| t.start_with?('s=') ? t[2..] : Integer(t[2..]) }
    Event.new(start.to_i, step.to_i, durable.to_i, tick.to_i, direction, relation, fields)
  end
end

# One row per selected tick. CPU stamps are native thread time. The last
# field is the wall clock after output publication, before trace printing.
CpuTick = Struct.new(:begin, :step, :commit, :sent, :out) do
  def eval_ns = step - self.begin
  def commit_ns = commit - step
  def flush_ns = sent - commit
end

def cpu_ticks(path)
  File.foreach(path).each_with_object({}) do |line, ticks|
    next unless line.start_with?('tickcpu ')
    _, tick, *terms = line.split
    stamps = terms.map { |field| Integer(field) }
    abort "missing thread CPU clock: #{path}:#{tick}" if stamps.first <= 0
    ticks[Integer(tick)] = CpuTick.new(*stamps)
  end
end

def matching(rows, relation, direction)
  rows.select { |r| r.relation == relation && r.direction == direction }
end

def first_by(rows, col)
  rows.each_with_object({}) { |r, out| out[r.fields[col]] ||= r }
end

def summary(label, ns)
  values = ns.compact.sort
  abort "empty stage: #{label}" if values.empty?
  median = values[(values.size * 0.50).ceil - 1] / 1e6
  p99 = values[(values.size * 0.99).ceil - 1] / 1e6
  puts format('%-28s n=%-5d p50_ms=%.3f p99_ms=%.3f', label, values.size, median, p99)
end

dir = ARGV.fetch(0)
config = File.readlines(File.join(dir, 'config.txt'), chomp: true).to_h { |line| line.split('=', 2) }
leader = Integer(config.fetch('leader'))
members = config.fetch('peers').split
raft = (0..2).map { |i| events(File.join(dir, "raft-#{i}.log")) }
rows = raft.fetch(leader)
broker = events(File.join(dir, "broker-#{leader}.log"))
intent = first_by(matching(rows, 'client_intent', 'visible'), 0)
ingress = first_by(matching(broker, 'admission', 'visible').select { |r| r.fields[-8] == 0 }, 0)
forwarded = first_by(matching(broker, 'publishable', 'visible'), 1)
reply = first_by(matching(broker, 'reply_later', 'effect'), 1)
local = first_by(matching(rows, 'cache_entry', 'effect'), 1)
applied = first_by(matching(rows, 'cache_application', 'effect'), 1)
acks = first_by(matching(rows, 'batch_ack', 'effect').select { |r| r.fields[6] == 1 }, 2)
commits = matching(rows, 'cache_commit', 'effect')
sent = matching(rows, 'append_entries', 'effect').select { |r| r.fields[5] > 0 }
responses = matching(rows, 'append_result', 'visible')
per_peer = {}
members.each_with_index do |peer, member|
  next if member == leader
  sends = sent.select { |r| r.fields[0] == peer }
  replies = responses.select { |r| r.fields[1] == peer }
  positive = replies.select { |r| r.fields[6] > 0 }
  raise 'trace contains a term change' if sends.map { |r| r.fields[2] }.uniq.size > 1
  matched = 0
  inflight = Set.new
  depth = Hash.new(0)
  duration = Hash.new(0)
  peak = 0
  prev = nil
  retries = 0
  timeline = (sends + replies).sort_by { |r| r.direction == 'effect' ? r.durable : r.start }
  timeline.each do |r|
    at = r.direction == 'effect' ? r.durable : r.start
    duration[inflight.size] += at - prev if prev
    prev = at
    idx = r.fields[5]
    if r.direction == 'effect'
      if idx > matched && inflight.add?(idx)
        depth[inflight.size] += 1
      else
        retries += 1
      end
    elsif r.fields[6] > 0 && idx > matched
      matched = idx
      inflight.delete_if { |i| i <= matched }
    end
    peak = [peak, inflight.size].max
  end
  fraction = duration.sum { |count, ns| count >= 2 ? ns : 0 }.to_f / duration.values.sum
  puts "peer=#{peer} peak_distinct_in_flight=#{peak} new_send_depth=#{depth.sort.to_h} " \
       "duplicate_sends=#{retries} negative_replies=#{replies.count - positive.count} overlap_time_pct=#{format('%.3f', fraction * 100)}"
  frontier = 0
  cumulative = positive.filter_map do |r|
    next if r.fields[5] <= frontier
    frontier = r.fields[5]
    r
  end
  per_peer[peer] = { sent: first_by(sends, 5), cumulative: cumulative,
                    wal: first_by(matching(raft[member], 'cache_entry', 'effect'), 1),
                    emitted: first_by(matching(raft[member], 'append_result', 'effect')
                                      .select { |e| e.fields[6] > 0 }, 5) }
end
raft.each_with_index do |data, i|
  %w[cache_entry cache_commit cache_application].each do |relation|
    sizes = matching(data, relation, 'effect').group_by(&:tick).values.map(&:length)
    puts "member=#{i} effect=#{relation} WAL_group_sizes=#{sizes.tally.sort.to_h}"
  end
end

detailed = ARGV[1] == '--cpu'
if detailed
  gateway_cpu = cpu_ticks(File.join(dir, "broker-#{leader}.log"))
  raft_cpu = (0..2).map { |i| cpu_ticks(File.join(dir, "raft-#{i}.log")) }
  cursor = matching(broker, 'record_cursor', 'visible').group_by { |e| e.fields[0] }
  latencies = CSV.read(File.join(dir, 'latency.csv'), headers: true)
                 .to_h { |row| [Integer(row['offset']), Integer(row['latency_ns'])] }
  expected_batches = latencies.size / Integer(ingress.values.first.fields[-5])
  detail = []
end

samples = Hash.new { |h, k| h[k] = [] }
acks.each do |idx, ack|
  request = ack.fields[1]
  admission = ingress[request]
  publishable = forwarded[request]
  received = intent[idx]
  written = local[idx]
  effect = applied[idx]
  client_reply = reply[request]
  commit = commits.bsearch { |e| e.fields[2] >= idx }
  peers = per_peer.values.map do |peer|
    [peer[:sent][idx], peer[:cumulative].bsearch { |e| e.fields[5] >= idx }, peer[:wal][idx]]
  end
  next unless [admission, publishable, received, written, effect, commit, client_reply].all? && peers.flatten.all?
  first_send = peers.map { |p| p[0].durable }.min
  both_replied = peers.map { |p| p[1].start }.max
  samples['gateway_validation'] << publishable.step - admission.step
  samples['gateway_to_raft_intent'] << received.start - publishable.step
  samples['leader_append_tick'] << written.step - received.start
  samples['leader_append_WAL'] << written.durable - written.step
  samples['leader_WAL_to_first_send'] << first_send - written.durable
  peers.each_with_index do |(send, follower_ack, follower_wal), i|
    samples["follower_#{i}_round_trip"] << follower_ack.start - send.durable
    samples["follower_#{i}_append_WAL"] << follower_wal.durable - follower_wal.step
  end
  samples['all_followers_to_commit'] << commit.durable - both_replied
  samples['commit_WAL'] << commit.durable - commit.step
  samples['commit_to_apply'] << effect.durable - commit.durable
  samples['apply_WAL'] << effect.durable - effect.step
  samples['apply_to_raft_reply'] << ack.durable - effect.durable
  samples['raft_to_gateway_reply'] << client_reply.durable - ack.durable
  samples['admission_to_gateway_reply'] << client_reply.durable - admission.step

  # Match only the measured-window offsets, excluding warmup and readback.
  next unless detailed && latencies.key?(ack.fields[4])

  validator_ticks = (cursor.fetch(request, []) + [publishable])
                    .uniq(&:tick).select { |e| e.tick > admission.tick }
  gw_ingress = gateway_cpu.fetch(admission.tick)
  gw_forward = gateway_cpu.fetch(publishable.tick)
  gw_reply = gateway_cpu.fetch(client_reply.tick)
  leader_cpu = raft_cpu.fetch(leader)
  slow = peers.each_with_index.max_by { |p, _| p[1].start - p[0].durable }.last
  slow_send, slow_reply, slow_wal = peers[slow]
  follower_id = members.index(per_peer.keys[slow])
  slow_cpu = raft_cpu.fetch(follower_id).fetch(slow_wal.tick)
  record_cpu = validator_ticks.sum { |e| gateway_cpu.fetch(e.tick).eval_ns }
  record_eval_wall = validator_ticks.sum { |e| e.step - e.start }
  cursor_edges = ([admission] + validator_ticks).sort_by(&:tick).each_cons(2).to_a
  record_dispatch_wall = cursor_edges.sum { |prev, _| gateway_cpu.fetch(prev.tick).out - prev.step }
  record_dispatch_cpu = cursor_edges.sum { |prev, _| gateway_cpu.fetch(prev.tick).flush_ns }
  between_ticks = cursor_edges.sum { |prev, next_tick| next_tick.start - gateway_cpu.fetch(prev.tick).out }
  emitted = per_peer.values[slow][:emitted].fetch(idx)
  validation = publishable.step - admission.step
  broker_span = gw_reply.out - admission.start
  record_latencies = (ack.fields[4]...ack.fields[5]).map { |offset| latencies.fetch(offset) }
  detail << {
    offset: ack.fields[4],
    records: ack.fields[5] - ack.fields[4],
    cursor_ticks: validator_ticks.size,
    client_ack_wall: record_latencies.sum / record_latencies.size,
    broker_span_wall: broker_span,
    client_edge_residual_wall: record_latencies.sum / record_latencies.size - broker_span,
    ingress_eval_wall: admission.step - admission.start,
    ingress_eval_cpu: gw_ingress.eval_ns,
    validation_wall: validation,
    validation_eval_wall: record_eval_wall,
    validation_eval_cpu: record_cpu,
    validation_outside_eval_wall: validation - record_eval_wall,
    validation_dispatch_wall: record_dispatch_wall,
    validation_dispatch_cpu: record_dispatch_cpu,
    validation_between_ticks_wall: between_ticks,
    forward_flush_cpu: gw_forward.flush_ns,
    forward_to_leader_wall: received.start - publishable.step,
    leader_append_eval_wall: written.step - written.start,
    leader_append_eval_cpu: leader_cpu.fetch(written.tick).eval_ns,
    leader_append_publish_wall: written.durable - written.step,
    leader_append_publish_cpu: leader_cpu.fetch(written.tick).commit_ns,
    leader_append_to_send_wall: first_send - written.durable,
    leader_append_send_flush_cpu: leader_cpu.fetch(slow_send.tick).flush_ns,
    followers_wall: both_replied - first_send,
    slow_follower_rtt_wall: slow_reply.start - slow_send.durable,
    slow_follower_send_to_eval_wall: slow_wal.start - slow_send.durable,
    slow_follower_publish_to_ack_wall: emitted.durable - slow_wal.durable,
    slow_follower_ack_to_leader_wall: slow_reply.start - emitted.durable,
    slow_follower_eval_wall: slow_wal.step - slow_wal.start,
    slow_follower_eval_cpu: slow_cpu.eval_ns,
    slow_follower_publish_wall: slow_wal.durable - slow_wal.step,
    slow_follower_publish_cpu: slow_cpu.commit_ns,
    both_to_commit_wall: commit.durable - both_replied,
    commit_eval_cpu: leader_cpu.fetch(commit.tick).eval_ns,
    commit_publish_cpu: leader_cpu.fetch(commit.tick).commit_ns,
    commit_to_apply_wall: effect.durable - commit.durable,
    apply_publish_cpu: leader_cpu.fetch(effect.tick).commit_ns,
    apply_eval_cpu: leader_cpu.fetch(effect.tick).eval_ns,
    apply_to_ack_wall: ack.durable - effect.durable,
    ack_to_gateway_wall: client_reply.start - ack.durable,
    response_eval_wall: client_reply.step - client_reply.start,
    response_eval_cpu: gw_reply.eval_ns,
    response_queue_wall: gw_reply.out - client_reply.step,
    response_queue_cpu: gw_reply.flush_ns
  }

end
samples.each { |label, ns| summary(label, ns) }
abort 'no fully correlated Produce stages' if samples.empty?


if detailed
  abort "correlated #{detail.size} of #{expected_batches} measured batches" unless detail.size == expected_batches
  puts "measured_batches=#{detail.size} cursor_ticks=#{detail.map { |row| row[:cursor_ticks] }.tally}"
  CSV.open(File.join(dir, 'stages-ns.csv'), 'w') do |csv|
    csv << detail.first.keys
    detail.each { |row| csv << row.values }
  end
  (detail.first.keys - %i[offset records cursor_ticks]).each do |stage|
    summary(stage, detail.map { |row| row.fetch(stage) })
  end
end
