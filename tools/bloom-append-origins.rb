#!/usr/bin/env ruby
# Report initial versus deep append traffic and leader step CPU from a tee-free trace.
path = ARGV.fetch(0)
windows = {early: (50...100), deep: (400...450)}
events = Hash.new { |h, k| h[k] = [] }
origin = Hash.new { |h, k| h[k] = [] }
cpu = {}
buffers = 0
File.foreach(path) do |line|
  fields = line.split
  case fields[0]
  when 'stream-buffer'
    buffers = fields[3].to_i
  when 'tickcpu'
    cpu[fields[1].to_i] = fields[3].to_i - fields[2].to_i
  when 'ticktrace'
    tick = fields[4].to_i
    if fields[5] == 'visible' &&
       %w[initial_route new_local_entry send_beat reprobe commit_route].include?(fields[6])
      origin[tick] << fields.drop(6)
    elsif fields[5] == 'effect' && fields[6] == 'append_entries'
      peer = fields[7]
      term, prev, _, index = fields[9,4].map { |v| v.delete_prefix('i=').to_i }
      next if index.zero? || fields[16] == 'n=0'
      events[[peer, term, index]] << [tick, fields[1].to_i, buffers, prev]
    end
  end
end

windows.each do |label, range|
  selected = events.select { |(_, _, index), _| range.cover?(index) }
  counts = Hash.new(0)
  samples = []
  spans = []
  buffer_peak = 0
  selected.each do |(peer, term, _), sends|
    spans.concat(sends.map { |_, stamp, _, _| stamp })
    sends.each_with_index do |(tick, _, reserved, _), i|
      labels = origin[tick].filter_map do |name, key, route_term|
        if name == 'reprobe'
          name if key == peer && route_term == "i=#{term}"
        else
          name if name == 'initial_route' || key == "i=#{term}"
        end
      end
      names = labels.uniq.sort
      counts[[i.zero? ? 'first' : 'duplicate', names.empty? ? 'unclassified' : names.join('+')]] += 1
      samples << cpu[tick] if cpu[tick]
      buffer_peak = [buffer_peak, reserved].max
    end
  end
  samples.sort!
  seconds = spans.empty? ? 0 : (spans.max - spans.min) / 1e9
  puts "#{label} distinct=#{selected.size} sends=#{counts.values.sum} seconds=#{seconds.round(3)} " \
       "sampled_reserved_bytes=#{buffer_peak} step_cpu_p50_ms=#{samples.empty? ? '-' : samples[samples.size/2]/1e6}"
  counts.sort.each { |(kind, source), n| puts "  #{kind} #{source}: #{n}" }
end
