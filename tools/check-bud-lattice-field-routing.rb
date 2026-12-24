checkout = File.expand_path(ARGV.fetch(0))
commit = IO.popen(['git', '-C', checkout, 'rev-parse', 'HEAD'], &:read).strip
abort "Unexpected Bud revision #{commit}" unless commit == 'cbcc907061ddd5630847f1587c87dd82a9e45f00'

$LOAD_PATH.unshift(File.join(checkout, 'lib'))
require 'bud'
load File.expand_path('../fixtures/bud/lattice-field-routing.bloom', __dir__)

def snapshot(rows)
  cells = rows.to_a.sort_by { |row| row[0] }.map do |key, value|
    carrier = value.reveal
    normalized = if carrier.is_a?(Hash)
                   carrier.sort.map { |bucket, score| "#{bucket}=#{score.reveal}" }.join(',')
                 else
                   carrier
                 end
    "#{key}:#{normalized}"
  end
  cells.empty? ? "-" : cells.join("|")
end

schedule = [
  [[["acct-r7", "main", 5], ["acct-x2", "main", 2]], [["acct-r7", "main", 11], ["acct-r7", "reserve", 3]]],
  [[["acct-r7", "main", 15], ["acct-r7", "reserve", 8]], []],
  [[], []],
]
[false, true].each do |reverse|
  app = LatticeFieldRouting.new
  begin
    app.routes <+ [["acct-r7", "alpha"], ["acct-x2", "omega"]]
    schedule.each_with_index do |(early, late), tick|
      app.readings <+ (reverse ? early.reverse : early)
      app.late_readings <+ (reverse ? late.reverse : late)
      app.tick
      views = %w[routed projected chosen ready deferred].map { |name| "#{name}=#{snapshot(app.public_send(name))}" }
      highest = app.highest.current_value.reveal
      combined = app.combined.current_value.reveal.sort.map { |key, score| "#{key}=#{score.reveal}" }.join(',')
      puts "#{reverse ? 'reverse' : 'forward'} #{tick} #{views.join(' ')} highest=#{highest} combined=#{combined}"
    end
  ensure
    app.stop
  end
end
