#!/usr/bin/env ruby
# Read the fixed magic-2 batch header and skip the records. No producer logging.
histogram = Hash.new(0)
bytes = Hash.new(0)
ARGV.each do |path|
  File.open(path, 'rb') do |log|
    while (header = log.read(61))
      abort "Truncated batch header in #{path}" unless header.bytesize == 61
      length = header.byteslice(8, 4).unpack1('N')
      count = header.byteslice(57, 4).unpack1('N')
      abort "Bad magic-2 batch in #{path}" unless header.getbyte(16) == 2 && length >= 49 && count > 0
      abort "Compressed record batch in #{path}" unless (header.byteslice(21, 2).unpack1('n') & 7).zero?
      histogram[count] += 1
      bytes[count] += length + 12
      log.seek(length - 49, IO::SEEK_CUR)
      abort "Truncated records in #{path}" if log.pos > log.stat.size
    end
  end
end
puts "records=#{histogram.sum { |count, batches| count * batches }} batches=#{histogram.values.sum} encoded_bytes=#{bytes.values.sum}"
puts "records_per_batch,batches,encoded_bytes"
histogram.sort.each { |count, batches| puts [count, batches, bytes[count]].join(',') }
