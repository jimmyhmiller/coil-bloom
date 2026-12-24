require "digest"
require "fileutils"
require "json"
require "open3"

# Minimal retained-packet sets. A leaf with mask zero is a trusted local fact.
def minimal(masks)
  masks.uniq.sort.reject do |mask|
    masks.any? { |other| mask != other && (mask & other) == other }
  end
end

def bits(mask)
  (0...3).select { |id| (mask & (1 << id)) != 0 }
end

Vertex = Struct.new(:kind, :label, :parents, :mask, :supports) do
  def proof_masks
    self.supports ||= case kind
                      when :leaf then [mask]
                      when :or then minimal(parents.flat_map(&:proof_masks))
                      when :and
                        parents.reduce([0]) do |left, parent|
                          minimal(left.product(parent.proof_masks).map { |a, b| a | b })
                        end
                      else raise "unknown vertex kind #{kind}"
                      end
  end

  def explain(retained, lines, seen)
    return if seen.key?(self.object_id)

    seen[self.object_id] = true
    if kind == :or
      child = parents.find { |p| p.proof_masks.any? { |mask| (retained & mask) == mask } }
      raise "no supporting alternative for #{label}" unless child

      child.explain(retained, lines, seen)
    else
      parents.each { |parent| parent.explain(retained, lines, seen) }
    end
    lines << label
  end
end

class Lineage
  attr_reader :proposals

  def initialize(trace, source)
    @relations = {}
    @sites = {}
    @frames = {}
    @inputs = Hash.new { |hash, node| hash[node] = {} }
    @sends = Hash.new { |hash, key| hash[key] = [] }
    @packets = {}
    @delivery = {}
    @outputs = {}
    @proposals = []
    @source = source
    trace.each_line do |line|
      next unless line.start_with?("P ")

      _, event, *fields = line.split
      case event
      when "relation"
        id, name, kind = fields
        @relations[id] = [name, kind]
      when "rule"
        id, start, stop, *target = fields
        lo, hi = Integer(start), Integer(stop)
        raise "invalid rule span" unless lo >= 0 && hi > lo && hi <= @source.bytesize

        line_number = @source.byteslice(0, lo).count("\n") + 1
        @sites[id] = [target, "rule #{id} line #{line_number} bytes #{lo}...#{hi}: #{@source.byteslice(lo...hi)}"]
      else
        dispatch(event, *fields)
      end
    end
  end

  def root(relation, row = "(i1)")
    match = @outputs.find { |(_, name, key), _| name == relation && key == row }
    raise "no lineage for output #{relation}#{row}" unless match

    match.last
  end

  def deliveries
    @delivery.map do |id, delivery|
      @packets.fetch(id).slice(:id, :sender, :row, :relation).merge(delivery)
    end
  end

  private

  def leaf(label, mask = 0)
    Vertex.new(:leaf, label, [], mask)
  end

  def combine(kind, label, parents)
    raise "empty #{kind} #{label}" if parents.empty?

    Vertex.new(kind, label, parents)
  end

  def add(observations, key, vertex)
    (observations[key] ||= []) << vertex
  end

  def dispatch(event, node, tick, *fields)
    raise "this replay format supports one tick per node" unless tick == "0"

    label = "#{node} tick #{tick}"
    case event
    when "seed"
      relation, _, row = fields
      add(@inputs[node], [relation, row], leaf("#{label} seed #{@relations.fetch(relation).first}#{row}"))
    when "packet", "deliver", "omit"
      packet(event, node, label, *fields)
    when "begin"
      raise "duplicate begin #{label}" if @frames.key?(node)

      visible = @inputs.delete(node).to_h.transform_values do |parents|
        combine(:or, "#{label} ingress", parents)
      end
      @frames[node] = { round: 0, visible: visible, rows: {}, lattices: {} }
    when "fire"
      fire(@frames.fetch(node), node, label, *fields)
    when "advance"
      advance(@frames.fetch(node), label)
    when "output"
      relation, _, row = fields
      @outputs[[node, @relations.fetch(relation).first, row]] = @frames.fetch(node)[:visible].fetch([relation, row])
    else
      raise "unknown trace event #{event}"
    end
  end

  def packet(event, node, label, relation, id, row)
    id = Integer(id)
    raise "packet beyond bound" unless (0...3).include?(id)

    # Channel's location field is part of the full typed tuple identity.
    location = row.split(",", 2).first
    if event == "packet"
      raise "repeated send identity #{id}" if @packets.key?(id)

      alternatives = @sends.fetch([node, relation, row])
      actual = combine(:or, "#{label} encoded send packet #{id} #{row}", alternatives)
      @packets[id] = { id: id, sender: node, row: row, relation: relation, causal: actual }
    else
      sent = @packets.fetch(id)
      raise "delivery does not match packet #{id}" unless sent.values_at(:relation, :row) == [relation, row] &&
                                                         location == "(s#{node.unpack1('H*')}"
      raise "packet replayed twice #{id}" if @delivery.key?(id)

      @delivery[id] = { id: id, receiver: node, action: event }
      return if event == "omit"

      arrival = leaf("#{label} delivered packet #{id}", 1 << id)
      ingress = combine(:and, "#{label} received #{row}", [sent.fetch(:causal), arrival])
      add(@inputs[node], [relation, row], ingress)
    end
  end

  def read(frame, label, relation, key)
    frame[:visible].fetch([relation, key]) do
      raise "missing parent #{label} #{relation}:#{key}" unless key == "@lat" && @relations.fetch(relation).last == "17"

      frame[:visible][[relation, key]] = leaf("#{label} #{@relations.fetch(relation).first} bottom")
    end
  end

  def fire(frame, node, label, id, relation, op, key, value, *inputs)
    target, site = @sites.fetch(id)
    raise "rule metadata disagrees with firing" unless target == [relation, op]

    parents = inputs.map do |reference|
      read(frame, label, *reference.split(":", 2))
    end
    name = @relations.fetch(relation).first
    round = frame.fetch(:round)
    identity = "#{label} round #{round} #{name} #{key == '@lat' ? value : key}"
    cause = parents.empty? ? leaf("#{identity} <- #{site}") : combine(:and, "#{identity} <- #{site}", parents)
    if op == "4"
      add(@sends, [node, relation, key], cause)
    elsif key == "@lat"
      add(frame[:lattices], [relation, value], cause)
      @proposals << [node, name, round, value]
    else
      add(frame[:rows], [relation, key], cause)
    end
  end

  def advance(frame, label)
    frame[:round] += 1
    visible = frame[:visible]
    label = "#{label} round #{frame[:round]}"
    frame[:rows].each do |(relation, row), candidates|
      key = [relation, row]
      previous = visible[key]
      visible[key] = combine(:or, "#{label} #{@relations.fetch(relation).first}#{row} visible",
                             [previous, *candidates].compact)
    end
    frame[:lattices].group_by { |(relation, _), _| relation }.each do |relation, groups|
      name = @relations.fetch(relation).first
      proposals = groups.map do |(_, value), alternatives|
        combine(:or, "#{label} #{name} contribution #{value}", alternatives)
      end
      # Include every distinct proposal and the old snapshot. This can retain
      # dominated values, giving a sufficient witness rather than a minimum one.
      previous = read(frame, label, relation, "@lat")
      visible[[relation, "@lat"]] = combine(:and, "#{label} #{name} accumulated", [previous, *proposals])
    end
    frame[:rows].clear
    frame[:lattices].clear
  end
end

class Replay
  def initialize(executable, source)
    @executable = executable
    @source = source
    @cache = {}
  end

  def run(mask, scenario, order, mode, reference = false)
    key = [mask, scenario, order, mode, reference]
    @cache[key] ||= begin
      stdout, error, status = Open3.capture3({ "BLOOM_REFERENCE" => reference ? "1" : nil },
                                               @executable, mask.to_s, scenario, order, mode)
      raise "native replay #{key.inspect} failed: #{error}\n#{stdout}" unless status.success?

      raise "plain tick emitted a trace" if mode == "plain" && stdout.match?(/^P /)

      observations = stdout.lines.grep(/^(OBS|S) /)
      result = observations.grep(/^OBS /)
      raise "missing native verdict #{key.inspect}" unless result.size == 1

      result = result.fetch(0).split.drop(1).map { |number| Integer(number) }
      lineage = Lineage.new(stdout, @source) if mode == "trace"
      [result, observations, lineage, stdout]
    end
  end

  def search(scenario, order, bound)
    seen = []
    failures = []
    frontier = [0]
    until frontier.empty?
      dropped = frontier.shift
      next if seen.include?(dropped)

      seen << dropped
      (eligible, served), _, graph, = run(dropped, scenario, order, "trace")
      unless served == 1
        failures << dropped if eligible == 1
        next
      end
      next if bits(dropped).size == bound

      # Retaining any sufficient witness preserves this positive outcome.
      # Every extension that removes it must omit a delivery in this witness.
      witness = graph.root("served").proof_masks.min_by { |mask| [bits(mask).size, mask] }
      raise "witness uses an omitted packet" unless (witness & dropped).zero?

      bits(witness).each { |id| frontier << (dropped | (1 << id)) }
    end
    [minimal(failures), seen]
  end
end

def require_result(condition, message)
  raise message unless condition
end

def check_schedule(document, run, source)
  require_result(document.fetch("schema") == 1 && document.fetch("source_sha256") == Digest::SHA256.hexdigest(source),
                 "replay source differs from the recorded source")
  result, _, graph, trace = run.run(document.fetch("omit_mask"), document.fetch("scenario"),
                                   document.fetch("order"), "trace")
  require_result(result == document.fetch("observed") && result.first(2) == [1, 0], "counterexample did not replay")
  require_result(document.fetch("deliveries") == JSON.parse(JSON.generate(graph.deliveries)), "packet identities changed")
  [graph, trace]
end

def check_runs(run, out, source)
  %w[forward reverse].each do |order|
    %w[correct bug duplicates mixed].each do |scenario|
      (0...8).each do |mask|
        verdict, observations, = run.run(mask, scenario, order, "trace")
        plain, expected, = run.run(mask, scenario, order, "plain")
        _, reference, = run.run(mask, scenario, order, "trace", true)
        _, reference_plain, = run.run(mask, scenario, order, "plain", true)
        require_result(verdict == plain && observations == expected &&
                       expected == reference && expected == reference_plain, "trace/reference difference #{[scenario, order, mask]}")
        require_result(verdict[1] <= verdict[0], "guest served without eligibility")
      end
    end

    %w[correct bug].each do |scenario|
      (0..2).each do |bound|
        guided, visited = run.search(scenario, order, bound)
        exhaustive = (0...8).select do |mask|
          bits(mask).size <= bound && run.run(mask, scenario, order, "plain").first.first(2) == [1, 0]
        end
        expected = scenario == "bug" && bound >= 1 ? [1] : []
        require_result(guided == minimal(exhaustive) && guided == expected, "guided/oracle mismatch")
        puts "#{order} #{scenario} budget=#{bound} guided=#{guided.inspect} exhaustive=#{exhaustive.inspect} visits=#{visited.size}"
      end
    end

    receiver = "127.0.0.1:47004"
    _, _, all, = run.run(0, "correct", order, "trace")
    voters = all.proposals.select { |node, name, _, _| node == receiver && name == "ballots" }
               .map { |_, _, round, value| [round, value] }.uniq { |_, value| value }
    expected_voters = order == "forward" ? %w[61 62 63] : %w[63 62 61]
    require_result(voters.size == 3 && voters.map(&:first).uniq.size == 3 &&
                   voters.map { |_, value| value[/s(\w+)=/, 1] } == expected_voters, "voters did not arrive in separate rounds")
    threshold = all.proposals.find { |node, name, _, value| node == receiver && name == "threshold" && value == "L0(i1)" }
    require_result(threshold && threshold[2] == voters[1][0] + 1 && threshold[2] == voters[2][0], "threshold skipped accumulation")
    pairs = [1, 2, 4].map do |omission|
      result, _, graph, = run.run(omission, "correct", order, "trace")
      require_result(result == [1, 1, 1, 2] && graph.root("served").proof_masks == [7 ^ omission], "alternate quorum not found")
      bits(graph.root("served").proof_masks.fetch(0)).map { |id| %w[a b c].fetch(id) }.join
    end
    [3, 5, 6, 7].each do |omission|
      result, = run.run(omission, "correct", order, "trace")
      require_result(result == [0, 0, 0, omission == 7 ? 0 : 1], "threshold fired for fewer than two distinct voters")
    end
    duplicate, _, repeated, = run.run(0, "duplicates", order, "trace")
    require_result(duplicate == [0, 0, 0, 1] && repeated.root("admitted", "(s61)").proof_masks == [1, 2, 4],
                   "duplicate support was lost or counted as a distinct voter")
    mixed, = run.run(0, "mixed", order, "trace")
    require_result(mixed == [1, 1, 1, 2], "duplicate voter distorted accumulated size")
    puts "#{order} quorum pairs via replay=#{pairs.sort.join(',')} first contribution rounds=#{voters.map(&:first).join(',')} duplicate supports=1,2,4"
  end

  result, _, graph, = run.run(1, "bug", "forward", "trace")
  results = { schema: 1, scenario: "bug", order: "forward", omit_mask: 1, observed: result,
              source_sha256: Digest::SHA256.hexdigest(source), max_packets: 3, ticks_per_node: 1, deliveries: graph.deliveries }
  schedule = JSON.parse(JSON.generate(results))
  graph, trace = check_schedule(schedule, run, source)
  explanation = ["eligible is present from packets 1 and 2; seeded policy's served fact is absent."]
  seen = {}
  graph.root("eligible").explain(6, explanation, seen)
  graph.root("decision").explain(6, explanation, seen)
  FileUtils.mkdir_p(out)
  File.write(File.join(out, "counterexample.json"), JSON.pretty_generate(schedule) + "\n")
  File.write(File.join(out, "counterexample.trace"), trace)
  File.write(File.join(out, "counterexample.derivations.txt"), explanation.join("\n") + "\n")
  puts "counterexample replayed: eligible=1 served=0 threshold=1 distinct=2; trace/plain/reference agree"
end

if $PROGRAM_NAME == __FILE__
  executable, source_path, action, path = ARGV
  abort "usage: ruby tools/bloom-omissions.rb NATIVE SOURCE [--check OUT | --replay SCHEDULE]" unless path
  source = File.binread(source_path)
  runner = Replay.new(executable, source)
  case action
  when "--check" then check_runs(runner, path, source)
  when "--replay"
    _, trace = check_schedule(JSON.parse(File.read(path)), runner, source)
    print trace
  else abort "unknown action #{action}"
  end
end
