# Compare the same guest source with the pinned Bud runtime.
checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'

$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
load File.expand_path('../fixtures/bud/custom-lattice.bloom', __dir__)

def observe
  program = CustomLattices.new
  yield program
ensure
  program&.stop
end

def assert_equal(expected, actual)
  abort "Expected #{expected.inspect}, observed #{actual.inspect}" unless expected == actual
end

observe do |program|
  program.tick
  canonical = program.canonical.current_value
  puts "upstream hash j=#{canonical.at('j').reveal} k=#{canonical.at('k').reveal}"
  program.readings <+ [[5, 10]]
  program.tick
  assert_equal({}, program.later.current_value.reveal)
  program.tick
  puts "upstream pending initial=empty next=5:#{program.later.current_value.at(5).reveal}"
end

observations = [['region/a9', 3], [-901, 7], ['region/a9', 12],
                ['another/tenant', -9_223_372_036_854_775_808], ['region/a9', 3]]
orders = [[observations, false], [observations.reverse, false], [observations.reverse, true]]
states = orders.map do |rows, split|
  observe do |program|
    program.edges <+ [%w[region/b4 region/c7], %w[region/c7 region/a9], %w[region/a9 region/b4]]
    if split
      rows.each do |row|
        program.readings <+ [row]
        program.tick
      end
    else
      program.readings <+ rows
      program.tick
    end
    scores = program.scores.current_value
    assert_equal(scores.reveal, program.replica.current_value.reveal)
    size = program.sizes.to_a.map { |tuple| tuple[0] }
    assert_equal([5], size)
    %w[region/a9 region/b4 region/c7].map { |key| scores.at(key).reveal } +
      [scores.at(-901).reveal, scores.at('another/tenant').reveal, size.first]
  end
end
states.each { |state| assert_equal(states.first, state) }
puts format('upstream recursive a=%d b=%d c=%d integer=%d other=%d size=%d', *states.first)

observe do |program|
  program.tenants <+ [['group-31', 'account-888', 7], [809, 'account-888', 202],
                      ['group-31', 'account-888', 15], ['group-31', -7, 33]]
  program.tick
  a = program.regions.current_value.at('group-31')
  b = program.regions.current_value.at(809)
  puts "upstream nested group=#{a.at('account-888').reveal} another=#{b.at('account-888').reveal} integer=#{a.at(-7).reveal}"
end
