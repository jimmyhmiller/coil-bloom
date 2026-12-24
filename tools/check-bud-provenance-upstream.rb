# Bud reads the source of bloom blocks from disk. Reuse the guest lattice
# definitions with scratch inputs to isolate the threshold from the wire.
checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'
$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
file = File.expand_path('../fixtures/bud/quorum-provenance.bloom', __dir__)
definitions, = File.read(file).split(/^class QuorumProvenance$/, 2)
eval(definitions, TOPLEVEL_BINDING, file, 1)

class BudThresholdCheck
  include Bud

  state do
    scratch :vote_input, [:voter, :depth]
    scratch :later_vote, [:voter]
    lvoter_set :ballots
    lquorum_flag :threshold
  end

  bloom do
    later_vote <= vote_input { |r| [r.voter] if r.depth > 0 }
    ballots <= vote_input { |r| { r.voter => QuorumFlag.new(1) } if r.depth == 0 }
    ballots <= later_vote { |r| { r.voter => QuorumFlag.new(1) } }
    threshold <= ballots.quorum
  end
end

[['a', 'a', 0], ['a', 'b', 1], ['b', 'a', 1]].each do |first, second, expected|
  app = BudThresholdCheck.new
  app.vote_input <+ [[first, 0], [second, 1]]
  app.tick
  flag = app.threshold.current_value.reveal
  abort "got #{flag} for #{first}, #{second}; expected #{expected}" unless flag == expected

  puts "Bud #{first}, #{second} threshold=#{flag}"
  app.stop
end
