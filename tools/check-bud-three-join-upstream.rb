checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'

$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
load File.expand_path('../fixtures/bud/three-join.bloom', __dir__)

program = ThreeJoin.new
begin
  (1..2).each do |phase|
    program.tick
    [:natural, :explicit].each do |name|
      program.public_send(name).each { |row| puts ([phase, name] + row.to_a).join(' ') }
    end
  end
ensure
  program.stop
end
