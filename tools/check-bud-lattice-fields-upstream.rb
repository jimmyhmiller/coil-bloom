checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'

$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
load File.expand_path('../fixtures/bud/lattice-fields.bloom', __dir__)

def snapshot(rows)
  data = rows.to_a.sort_by(&:key).map { |r| "#{r.key}:#{r.score.reveal}:#{r.floor.reveal}:#{r.unit}" }
  data.empty? ? 'empty' : data.join(',')
end

[[['team-z', 7, 52], ['team-a', 3, 50], ['team-z', 11, 99]],
 [['team-z', 9, 40], ['team-a', 13, 70], ['team-new', 17, 42], ['team-new', 17, 42]], [], [['team-z', 8, 60]]].tap do |schedule|
  [false, true].each do |reverse|
    program = LatticeFields.new
    begin
      schedule.each_with_index do |rows, step|
        program.reading <+ (reverse ? rows.reverse : rows)
        program.tick
        puts "#{reverse ? 'reverse' : 'forward'} #{step} scores=#{snapshot(program.scores)} later=#{snapshot(program.later)}"
      end
    ensure
      program.stop
    end
  end
end
