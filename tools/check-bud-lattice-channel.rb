require 'timeout'

checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'

$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
load File.expand_path('../fixtures/bud/lattice-channel.bloom', __dir__)

src = LatticeChannel.new
dst = LatticeChannel.new
maxima = Queue.new
map_results = Queue.new
begin
  [src, dst].each(&:run_bg)
  dst.register_callback(:maxima) do |rows|
    rows.each { |row| maxima << row.payload }
  end
  dst.register_callback(:map_log) do |rows|
    rows.each { |row| map_results << row.value }
  end
  src.sync_do { src.send_max <+ [[dst.ip_port]] }
  bottom = Timeout.timeout(4) { maxima.pop }
  raise "expected exact max bottom" unless bottom.class == ChannelMax && bottom.reveal.nil?
  puts "max bottom"

  updates = [
    [0, 'north', 'rear', -2], [0, 'east', 'front', 6], [0, 'east', -7, 4],
    [1, 'east', 'front', 12], [1, 'north', 'rear', 1]
  ]
  src.sync_do do
    src.samples <+ [[10], [30], [20]]
    src.send_max <+ [[dst.ip_port]]
    src.send_map <+ updates.map { |row| [dst.ip_port, *row] }
  end
  peak = Timeout.timeout(4) { maxima.pop }
  raise "expected same-tick max 30" unless peak.class == ChannelMax && peak.reveal == 30
  puts "max #{peak.reveal}"

  expected = {'east' => {-7 => 4, 'front' => 12}, 'north' => {'rear' => 1}}
  actual = Timeout.timeout(4) do
    loop do
      outer = map_results.pop
      raise "wrong nominal type" unless outer.class == ChannelMap
      decoded = outer.reveal.transform_values do |inner|
        raise "wrong nested nominal type" unless inner.class == ChannelMap
        inner.reveal.transform_values do |score|
          raise "wrong leaf nominal type" unless score.class == ChannelMax
          score.reveal
        end
      end
      break decoded if decoded == expected
    end
  end
  dst.sync_do do
    raise "duplicates in materialized tables" unless dst.max_log.length == 1 && dst.map_log.length == 1
  end
  puts "map east:-7=#{actual['east'][-7]},front=#{actual['east']['front']} north:rear=#{actual['north']['rear']}"
ensure
  [src, dst].each(&:stop)
end
