checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'

$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
load File.expand_path('../fixtures/bud/composite-join.bloom', __dir__)

program = CompositeJoin.new
begin
  (1..3).each do |phase|
    program.tick
    [program.matched, program.reordered, program.natural].each do |relation|
      relation.map(&:to_a).sort.each { |row| puts ([phase] + row).join(' ') }
    end
  end
ensure
  program.stop
end
