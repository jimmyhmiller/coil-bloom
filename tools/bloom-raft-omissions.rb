require "tmpdir"
require_relative "bloom-omissions"

# These identifiers are shared with the native schedule, not with Raft's rules.
SCHEDULE = [
  "A request_vote to C at 161ms",
  "C vote_reply to A at 162ms",
  "B request_vote to C at 163ms",
  "A append_entries heartbeat to B at 164ms",
  "C vote_reply to B at 165ms"
].freeze

def slots(mask)
  SCHEDULE.each_index.select { |id| (mask & (1 << id)) != 0 }
end

class TemporalLineage
  attr_reader :leaders, :roles, :deliveries

  def initialize(trace, source)
    @relations = {}
    @rules = {}
    @frames = {}
    @inputs = Hash.new { |hash, key| hash[key] = [] }
    @deferred = Hash.new { |hash, key| hash[key] = [] }
    @effects = Hash.new { |hash, key| hash[key] = [] }
    @packets = {}
    @deliveries = []
    @leaders = {}
    @roles = {}
    events = trace.lines.grep(/^P /).map { |line| line.split.drop(1) }
    events.each do |event, id, *fields|
      case event
      when "relation"
        @relations[id] = fields
      when "rule"
        lo, hi = fields.first(2).map { |n| Integer(n) }
        raise "bad span for rule #{id}" unless lo >= 0 && hi > lo && hi <= source.bytesize

        body = source.byteslice(lo...hi).gsub(/\s+/, " ")
        line = source.byteslice(0, lo).count("\n") + 1
        @rules[id] = [fields.drop(2), "rule #{id} line #{line} bytes #{lo}...#{hi}: #{body}"]
      end
    end
    events.each do |event, node, tick, *fields|
      event!(event, node, Integer(tick), fields) unless %w[relation rule].include?(event)
    end
  end

  def witness
    # Include actual terminal follower/candidate decisions. Their causal inputs
    # can suppress the failure, e.g. a leader heartbeat that resets a candidate.
    decisions = @roles.values + @leaders.values
    decisions.reduce(0) do |mask, root|
      mask | root.proof_masks.min_by { |support| [slots(support).size, support] }
    end
  end

  private

  def leaf(label, mask = 0)
    Vertex.new(:leaf, label, [], mask)
  end

  def mix(kind, label, parents)
    raise "no upstream origin for #{label}" if parents.empty?

    Vertex.new(kind, label, parents)
  end

  def event!(event, node, tick, fields)
    label = "#{node} tick #{tick}"
    frame = @frames[[node, tick]]
    case event
    when "begin"
      raise "duplicate tick #{label}" if frame || (tick > 0 && !@frames.key?([node, tick - 1]))

      @frames[[node, tick]] = { round: 0, visible: {}, next: {}, deletes: {} }
    when "seed", "timer"
      relation, _, row = fields
      @inputs[[node, tick, relation, row]] << leaf("#{label} #{event} #{name(relation)}#{row}")
    when "packet", "deliver", "omit"
      packet!(event, node, tick, label, *fields)
    when "complete"
      complete!(node, tick, label, *fields)
    when "visible"
      relation, _, row = fields
      enter!(frame, node, tick, label, relation, row)
    when "fire"
      fire!(frame, node, tick, label, *fields)
    when "advance"
      frame[:round] += 1
      frame[:next].each do |(relation, row), candidates|
        key = [relation, row]
        frame[:visible][key] = mix(:or, "#{label} round #{frame[:round]} #{name(relation)}#{row} visible",
                                    [frame[:visible][key], *candidates].compact)
      end
      frame[:next].clear
    when "output"
      relation, _, row = fields
      origin = frame[:visible].fetch([relation, row])
      @roles[node] = origin
      _, term, role = row[1...-1].split(",")
      @leaders[[node, Integer(term.delete_prefix("i"))]] ||= origin if role == "s6c6561646572"
    else
      raise "unhandled temporal trace event #{event}"
    end
  end

  def name(relation)
    @relations.fetch(relation).first
  end

  def enter!(frame, node, tick, label, relation, row)
    key = [relation, row]
    input = @inputs.delete([node, tick, relation, row]) || []
    edits = @deferred.delete([node, tick, relation, row]) || []
    old = @frames[[node, tick - 1]]
    persistent = %w[0 6].include?(@relations.fetch(relation).last)
    exact_delete = old && old[:deletes][key]
    replacing = edits.any? { |op, _| op == "3" }
    carry = old[:visible][key] if old && persistent && !exact_delete && !replacing && input.empty?
    origins = [carry, *input, *edits.map(&:last)].compact
    frame[:visible][key] = mix(:or, "#{label} entered #{name(relation)}#{row}", origins)
  end

  def fire!(frame, node, tick, label, id, relation, op, row, value, *parents)
    metadata, site = @rules.fetch(id)
    raise "trace metadata mismatch" unless metadata == [relation, op] && value == "-"

    row_key = [relation, row]
    origin = mix(:and, "#{label} round #{frame[:round]} #{name(relation)}#{row} <- #{site}",
                 parents.map { |parent| frame[:visible].fetch(parent.split(":", 2)) }) unless parents.empty?
    origin ||= leaf("#{label} round #{frame[:round]} #{name(relation)}#{row} <- #{site}")
    case op
    when "0" then (frame[:next][row_key] ||= []) << origin
    when "1", "3" then @deferred[[node, tick + 1, relation, row]] << [op, origin]
    when "2" then frame[:deletes][row_key] = true
    when "4" then @effects[[node, tick, relation, row]] << origin
    else raise "unknown rule operation #{op}"
    end
  end

  def packet!(event, node, tick, label, relation, id, row)
    id = Integer(id)
    SCHEDULE.fetch(id)
    if event == "packet"
      raise "reused packet slot #{id}" if @packets.key?(id)

      origin = mix(:or, "#{label} encoded #{name(relation)} packet #{id} #{row}",
                   @effects.fetch([node, tick, relation, row]))
      @packets[id] = { from: node, send_tick: tick, relation: relation, row: row, origin: origin }
    else
      sent = @packets.fetch(id)
      raise "mismatched datagram #{id}" unless sent.values_at(:relation, :row) == [relation, row] &&
                                              row.start_with?("(s#{node.unpack1('H*')},")
      @deliveries << sent.reject { |key, _| key == :origin }
                         .merge(slot: id, action: event, to: node, receive_tick: tick)
      if event == "deliver"
        delivered = leaf("#{label} delivered packet #{id}", 1 << id)
        @inputs[[node, tick, relation, row]] << mix(:and, "#{label} received #{name(relation)}#{row}",
                                                   [sent.fetch(:origin), delivered])
      end
    end
  end

  def complete!(node, tick, label, completion, effect, target, cache, delete, row)
    fields = row[1...-1].split(",")
    status = fields.pop
    effect_row = "(#{fields.join(',')})"
    issued = mix(:or, "#{label} matched previous #{name(effect)} #{effect_row}",
                 @effects.fetch([node, tick - 1, effect, effect_row]))
    profile = cache == "0" ? "synced profile" : "page-cache profile"
    observed = leaf("#{label} durable executor completion #{profile} status #{status}")
    result = mix(:and, "#{label} queued #{name(completion)}#{row}", [issued, observed])
    @inputs[[node, tick, completion, row]] << result
    if status == "i1" && delete == "0"
      target_row = "(#{fields.drop(1).join(',')})"
      @inputs[[node, tick, target, target_row]] << mix(:and, "#{label} installed #{name(target)}#{target_row}", [result])
    end
  end
end

class Campaign
  def initialize(executable, source)
    @executable = executable
    @source = source
    @observed = {}
  end

  def run(mask, mode, reference = false)
    @observed[[mask, mode, reference]] ||= Dir.mktmpdir("bloom-election-lineage") do |dir|
      stores = %w[a b c].map { |n| path = File.join(dir, n); Dir.mkdir(path); path }
      env = { "BLOOM_REFERENCE" => reference ? "1" : nil }
      trace, errors, status = Open3.capture3(env, @executable, mask.to_s, mode, *stores)
      raise "election mask #{mask} (#{mode}) failed: #{errors}\n#{trace.lines.last(12).join}" unless status.success?

      raise "plain tick emitted a trace" if mode == "plain" && trace.match?(/^P /)
      public_rows = trace.lines.grep(/^(S|NET|LEAD) /)
      terms = trace.lines.grep(/^LEAD /).map { |line| _, node, _, term = line.split; [node, Integer(term)] }.uniq
      conflict = terms.group_by(&:last).any? { |_, elected| elected.size > 1 }
      durable = stores.map do |store|
        Dir.children(store).sort.map do |file|
          [file, Digest::SHA256.file(File.join(store, file)).hexdigest]
        end
      end
      [conflict, terms, public_rows, durable, trace]
    end
  end

  def graph(mask)
    trace = run(mask, "trace").last
    TemporalLineage.new(trace, @source)
  end

  def guided(bound)
    seen = []
    failures = []
    agenda = [0]
    until agenda.empty?
      mask = agenda.shift
      next if seen.include?(mask)

      seen << mask
      conflict, terms, = run(mask, "trace")
      lineage = graph(mask)
      require_result(lineage.leaders.keys.sort == terms.sort, "lineage missed a real leader")
      failures << mask if conflict
      next if slots(mask).size == bound

      witness = lineage.witness
      require_result((witness & mask).zero?, "omitted delivery appears in a live support")
      slots(witness).each { |slot| agenda << (mask | (1 << slot)) }
    end
    [failures.sort, seen.size]
  end

  def verify(bound, expected)
    guided, visited = guided(bound)
    masks = (0...(1 << SCHEDULE.size)).select { |mask| slots(mask).size <= bound }
    exhaustive = masks.select { |mask| run(mask, "plain").first }
    require_result(guided == exhaustive && exhaustive == expected, "guided/oracle mismatch #{[guided, exhaustive].inspect}")
    masks.each do |mask|
      baseline = run(mask, "plain").first(4)
      %w[plain trace].product([false, true]).each do |mode, reference|
        require_result(run(mask, mode, reference).first(4) == baseline, "election replay divergence at mask #{mask}")
      end
    end
    puts "budget=#{bound} guided=#{guided.inspect} exhaustive=#{exhaustive.inspect} guided_visits=#{visited}/#{masks.size}"
  end

  def emit(mask, output)
    conflict, elected, _, _, trace = run(mask, "trace")
    require_result(conflict, "scheduled fault did not violate election safety")
    lineage = graph(mask)
    lines = ["Two distinct nodes reported leader in term 1 after the heartbeat delivery was omitted."]
    seen = {}
    lineage.leaders.each_value { |root| root.explain(((1 << SCHEDULE.size) - 1) ^ mask, lines, seen) }
    FileUtils.mkdir_p(output)
    schedule = { schema: 1, source_sha256: Digest::SHA256.hexdigest(@source), omit_mask: mask, elected: elected,
                 slots: SCHEDULE, deliveries: lineage.deliveries }
    File.write(File.join(output, "counterexample.json"), JSON.pretty_generate(schedule) + "\n")
    File.write(File.join(output, "counterexample.trace"), trace)
    File.write(File.join(output, "counterexample.derivations.txt"), lines.join("\n") + "\n")
  end

  def replay(schedule)
    require_result(schedule.fetch("schema") == 1 && schedule.fetch("slots") == SCHEDULE &&
                   schedule.fetch("source_sha256") == Digest::SHA256.hexdigest(@source), "replay model or source differs")
    mask = schedule.fetch("omit_mask")
    conflict, elected, _, _, trace = run(mask, "trace")
    require_result(conflict && elected == schedule.fetch("elected"), "recorded leaders did not replay")
    require_result(JSON.parse(JSON.generate(graph(mask).deliveries)) == schedule.fetch("deliveries"),
                   "recorded delivery identities changed")
    print trace
  end
end

executable, source, mode, extra = ARGV
campaign = Campaign.new(executable, File.binread(source))
case mode
when "--correct" then (0..5).each { |bound| campaign.verify(bound, []) }
when "--mutant"
  (0..5).each { |bound| campaign.verify(bound, bound.zero? ? [] : [8]) }
  campaign.emit(8, extra)
when "--replay" then campaign.replay(JSON.parse(File.read(extra)))
else abort "expected --correct, --mutant OUT, or --replay SCHEDULE"
end
