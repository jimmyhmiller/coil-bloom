#!/usr/bin/env ruby
require 'csv'
root = ARGV.fetch(0)
puts 'arm,lanes,records,wall_MiB_s,best_committed_MiB_s,window_s,p99_min_ms,p99_max_ms,mean_records_per_batch,modal_records_per_batch,min_records_per_batch,max_records_per_batch,matched_fsync,matched_fullsync'
Dir.glob("#{root}/*/batches.csv").sort_by { |path| File.mtime(path) }.each do |batch_path|
  arm = File.dirname(batch_path)
  summaries = Dir.glob("#{arm}/producer-*.txt").sort.map do |path|
    lines = File.readlines(path)
    line = lines.grep(/records sent,.*99th/).last
    raise "Missing successful completion in #{path}" unless line
    recorded = Integer(line[/^(\d+) records sent,/, 1])
    lane = File.basename(path)[/\d+/]
    requested = Integer(File.read("#{arm}/command-#{lane}.txt")[/--num-records (\d+)/, 1])
    raise "Callback count #{recorded} differs from #{requested}" unless recorded == requested
    errors = File.read(path.sub(/\.txt$/, '.err'))
    raise "Send failure in #{path}" if errors.match?(/Exception|^ERROR|terminal send/i)
    [recorded, Float(line[/([\d.]+) ms 99th/, 1])]
  end
  total = summaries.sum(&:first)
  samples = CSV.read("#{arm}/offset-samples.csv", headers: true).map { |row| row.fields.map(&:to_i) }
  raise "Committed offsets did not reconcile in #{arm}" unless samples.last.last == total
  wall = (File.read("#{arm}/completed-ms").to_i - File.read("#{arm}/started-ms").to_i) / 1000.0
  windows = samples.each_with_index.flat_map do |first, index|
    next [] if first.last < (total * 0.05)
    samples.drop(index + 1).map do |last|
      seconds = (last[1] - first[0]) / 1000.0
      next unless seconds.between?(8, 18) && last.last < total
      [(last.last - first.last) / seconds / 1024, seconds]
    end.compact
  end
  peak, peak_seconds = windows.max_by(&:first)
  batches = File.readlines(batch_path).drop(2).map { |line| line.split(',').map(&:to_i) }
  expected = batches.sum { |records, count, _| records * count }
  raise "Batch records did not reconcile in #{arm}" unless expected == total
  before = File.read("#{arm}/sync-before.txt").scan(/\d+/).map(&:to_i)
  after = File.read("#{arm}/sync-after.txt").scan(/\d+/).map(&:to_i)
  row = [File.basename(arm), summaries.size, total, total / wall / 1024, peak, peak_seconds,
         *summaries.map(&:last).minmax, total.to_f / batches.sum { |_, count, _| count },
         batches.max_by { |_, count, _| count }.first,
         *batches.map(&:first).minmax, after[4] - before[4], after[5] - before[5]]
  puts row.map { |value| value.is_a?(Float) ? format('%.3f', value) : value }.join(',')
end
