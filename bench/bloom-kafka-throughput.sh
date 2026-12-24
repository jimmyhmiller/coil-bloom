#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
out=$1
warm=${2:-4}
seconds=${3:-22}
mkdir "$out"
out=$(cd "$out" && pwd)
kafka=${KAFKA_HOME:-"$repo/../bloom-remake/.tools/kafka_2.13-4.0.0"}
kafka=$(cd "$kafka" && pwd)
java_home=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
java=$java_home/bin/java
coil=${COIL:-coil}
classes=$out/classes
classpath="$classes:$kafka/libs/*"
mkdir "$classes" "$out/bloom" "$out/apache"
tracker=$out/trace-sync.dylib
pids=()
stop() {
  if [[ -z ${pids[0]:-} ]]; then return 0; fi
  for pid in "${pids[@]}"; do kill -KILL "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  pids=()
}
trap stop EXIT
{
  printf 'command=%s %s %s %s\n' "$0" "$out" "$warm" "$seconds"
  printf 'prebuilt_Bloom_binaries=%s\n' "${BENCH_BINARIES:-no}"
  if [[ ${BENCH_WIDE_SHAPE:-} == extended ]]; then
    extended_record_bytes=1024
    if [[ ${BENCH_EXTENDED_SMALL_CONTROL:-0} == 1 ]]; then extended_record_bytes=256; fi
    echo "producer_lanes=2 batch_records=240 record_bytes=$extended_record_bytes pending_batches_per_lane=${BENCH_EXTENDED_PENDING_BATCHES:-5}"
  else
    printf 'producer_lanes=%s batch_records=%s record_bytes=%s verify_seconds=%s\n' \
      "${BENCH_PRODUCERS:-1}" "${BENCH_BATCH_RECORDS:-3}" "${BENCH_RECORD_BYTES:-1024}" "${BENCH_VERIFY_SECONDS:-180}"
  fi
  printf 'pipeline=%s fast_produce=%s tick_trace=%s\n' "${BLOOM_PIPELINE:-0}" "${BLOOM_FAST_PRODUCE:-0}" "${BLOOM_TICK_TRACE:-off}"
  printf 'group_append=%s reuse_wal=%s\n' "${BLOOM_GROUP_APPEND:-0}" "${BLOOM_REUSE_WAL:-0}"
  stats_request_bytes=${BENCH_MAX_REQUEST_BYTES:-8192}
  stats_batch_bytes=${BENCH_PRODUCER_BATCH_BYTES:-per-shape}
  if [[ ${BENCH_WIDE_SHAPE:-} == extended ]]; then stats_request_bytes=278524; stats_batch_bytes=248200; fi
  if [[ ${BENCH_EXTENDED_SMALL_CONTROL:-0} == 1 ]]; then stats_batch_bytes=63900; fi
  printf 'leader_profile=%s extra_wal_io_counters=%s max_request_bytes=%s producer_batch_bytes=%s\n' \
    "${BENCH_PROFILE:-1}" "${BENCH_WAL_IO:-1}" "$stats_request_bytes" "$stats_batch_bytes"
  printf 'produce_continuations=%s idempotent_request_bytes=%s\n' "${BLOOM_PRODUCE_PIPELINE:-off}" "${BENCH_IDEMP_REQUEST_BYTES:-8192}"
  printf 'idempotent_bulk_producers=%s sequence_index=%s sequence_window=%s\n' \
    "${BENCH_IDEMP_BULK_PRODUCERS:-0}" "${BLOOM_SEQUENCE_INDEX:-0}" "${BLOOM_SEQUENCE_WINDOW:-0}"
  printf 'partition_queue=%s\n' "${BLOOM_PARTITION_QUEUE:-0}"
  if [[ -n ${BENCH_WIDE_SHAPE:-} ]]; then
    byte_cap=73728
    if [[ $BENCH_WIDE_SHAPE == extended ]]; then byte_cap=278528; fi
    printf 'wide_shape=%s warm_batches=%s timed_batches=%s frame_cap=%s wire_trace=%s\n' \
      "$BENCH_WIDE_SHAPE" "$warm" "$seconds" "$byte_cap" "${BENCH_WIDE_WIRE_TRACE:-0}"
  fi
  sw_vers
  uname -m
  sysctl -n machdep.cpu.brand_string
  df -h "$out"
  "$coil" version
  "$java" -version
} > "$out/host.txt" 2>&1
shasum -a 256 bench/{bloom-kafka-throughput.sh,BloomKafkaThroughput.java,BloomKafkaConcurrency.java,BloomKafkaIdempotent.java,BloomKafkaWide.java,BloomKafkaExtended.java,darwin-sync-count.c} \
  fixtures/bud/{election,kafka-wire}.bloom src/bud{.syntax,-compiler.coil,-runtime.coil,-durable.coil,-journal-file.coil} \
  src/bud-{buffer-budget,wal-refs,wal-cache,clock,codec,daemon,live,stream,value,trace,bytes,election-node,kafka-node,udp,wire,peer-stream}.coil "$kafka/libs/kafka-clients-4.0.0.jar" > "$out/source-sha256.txt"
otool -tvV "$java_home/lib/libnio.dylib" | awk '
  /^_Java_sun_nio_ch_FileDispatcherImpl_force0:/{show=1;count=0}
  show && count++<52 {print}
  show && count>=52 {show=0}
' > "$out/jdk-force0.txt"
clang -dynamiclib -O2 -Wall -Wextra -o "$tracker" bench/darwin-sync-count.c
"$java_home/bin/javac" -proc:none -cp "$classpath" -d "$classes" \
  bench/BloomKafkaThroughput.java bench/BloomKafkaConcurrency.java bench/BloomKafkaIdempotent.java bench/BloomKafkaWide.java bench/BloomKafkaExtended.java fixtures/bud-wire/KafkaDataCheck.java
if [[ -n ${BENCH_BINARIES:-} ]]; then
  binaries=$(cd "$BENCH_BINARIES" && pwd)
  for executable in bloom-raft bloom-kafka bloom-net; do
    test -x "$binaries/$executable"
    cp -p "$binaries/$executable" "$out/$executable"
  done
  if [[ -f $binaries/source-sha256.txt ]]; then
    cp "$binaries/source-sha256.txt" "$out/prebuilt-source-sha256.txt"
  fi
else
  "$coil" build src/bud-election-node.coil --release -o "$out/bloom-raft"
  "$coil" build src/bud-kafka-node.coil --release -o "$out/bloom-kafka"
  "$coil" build src/bud-net-cli.coil --release -o "$out/bloom-net"
fi
(cd "$out" && shasum -a 256 bloom-raft bloom-kafka bloom-net) > "$out/binary-sha256.txt"
log_config="-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml"
if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then
  cat > "$out/client-log.properties" <<'PROPERTIES'
appender.console.type = Console
appender.console.name = STDERR
appender.console.target = SYSTEM_ERR
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{UNIX_MILLIS} %level %logger - %msg%n
rootLogger.level = warn
rootLogger.appenderRef.stderr.ref = STDERR
logger.network.name = org.apache.kafka.clients.NetworkClient
logger.network.level = debug
PROPERTIES
  if [[ -n ${BENCH_WIDE_SHAPE:-} && ${BENCH_WIDE_WIRE_TRACE:-0} == 0 ]]; then
    sed -i '' 's/logger.network.level = debug/logger.network.level = warn/' "$out/client-log.properties"
  fi
fi
ready() {
  local needle=$1 log=$2 pid=$3
  for _ in {1..700}; do
    if rg -Fq "$needle" "$log"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .05
  done
  tail -50 "$log" >&2
  return 1
}
measure() {
  local mode=$1 bootstrap=$2 folder=$3 profile_pid=$4
  local all
  all=$(IFS=,; printf '%s' "${pids[*]}")
  printf '%s\n' "$all" > "$folder/pids.txt"
  printf '%s\n' "$profile_pid" > "$folder/profile.pid"
  local runner=BloomKafkaThroughput
  local args=("$bootstrap" "$mode" "$warm" "$seconds" "$folder/sync" "$all" "$folder")
  if [[ -n ${BENCH_PRODUCERS:-} ]]; then
    runner=BloomKafkaConcurrency
    args+=("$BENCH_PRODUCERS")
  fi
  if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then
    runner=BloomKafkaIdempotent
    if [[ -n ${BENCH_WIDE_SHAPE:-} ]]; then runner=BloomKafkaWide; fi
    if [[ ${BENCH_WIDE_SHAPE:-} == extended ]]; then runner=BloomKafkaExtended; fi
    log_config="-Dlog4j2.configurationFile=file:$out/client-log.properties"
  fi
  "$java" "$log_config" -cp "$classpath" "$runner" "${args[@]}" > "$folder/result.txt" 2> "$folder/producer.log" &
  local job=$!
  local profiler=
  if [[ ${BENCH_PROFILE:-1} == 1 ]]; then
    for _ in {1..1200}; do
      if [[ -f $folder/measuring ]]; then
        /usr/bin/sample "$profile_pid" 2 3 -file "$folder/leader.sample.txt" \
          > "$folder/sample.out" 2>&1 &
        profiler=$!
        break
      fi
      if ! kill -0 "$job" 2>/dev/null; then break; fi
      sleep .02
    done
  fi
  local status=0
  wait "$job" || status=$?
  if [[ -n $profiler ]]; then wait "$profiler" || true; fi
  if [[ $status != 0 ]]; then tail -50 "$folder/producer.log" >&2; fi
  cat "$folder/result.txt"
  return "$status"
}
bloom() {
  local folder=$out/bloom base=$((39000 + RANDOM % 6000))
  local peers=() ports=() opts=() bootstrap= i
  mkdir "$folder/sync"
  for i in 0 1 2; do
    peers+=("127.0.0.1:$((base+i))")
    ports+=("$((base+i+3))")
    opts+=("127.0.0.1:$((base+i))" "$((base+i+3))")
    bootstrap+="127.0.0.1:$((base+i+3)),"
  done
  bootstrap=${bootstrap%,}
  for i in 0 1 2; do
    mkdir "$folder/node-$i"
    (cd "$folder/node-$i" && "$out/bloom-raft" init)
    (
      cd "$folder/node-$i"
      export BENCH_SYNC_DIR="$folder/sync" BENCH_SYNC_PATH=bloom.wal DYLD_INSERT_LIBRARIES="$tracker"
      if [[ ${BENCH_WAL_IO:-1} == 1 ]]; then export BENCH_WAL_IO=1; else unset BENCH_WAL_IO; fi
      exec "$out/bloom-raft" "${peers[$i]}" "${peers[@]}" page-cache
    ) > "$folder/raft-$i.log" 2>&1 &
    pids+=("$!")
    ready "ready ${peers[$i]}" "$folder/raft-$i.log" "$!"
  done
  for i in 0 1 2; do
    (
      export BENCH_SYNC_DIR="$folder/sync" BENCH_SYNC_PATH=bloom.wal DYLD_INSERT_LIBRARIES="$tracker"
      exec "$out/bloom-kafka" "${ports[$i]}" "${opts[@]}" page-cache
    ) > "$folder/broker-$i.log" 2>&1 &
    pids+=("$!")
    ready "ready 127.0.0.1:${ports[$i]}" "$folder/broker-$i.log" "$!"
  done
  local leader
  leader=$("$java" "$log_config" -cp "$classpath" KafkaDataCheck "$bootstrap" leader)
  [[ $leader =~ ^[012]$ ]]
  printf 'profile=page-cache required_replicas=3 kafka_acks=all\npeers=%s\nports=%s\nleader=%s\n' \
    "${peers[*]}" "${ports[*]}" "$leader" > "$folder/config.txt"
  measure bloom "$bootstrap" "$folder" "${pids[$leader]}"
  local expected observer="127.0.0.1:$((base+6))" response
  local records=${BENCH_BATCH_RECORDS:-3}
  expected=$(awk -F, -v records="$records" 'END {print int(($1+1)/records)}' "$folder/latency.csv")
  for i in 0 1 2; do
    for _ in {1..100}; do
      response=$("$out/bloom-net" "$observer" "${peers[$i]}" client_read read_reply 250 \
        "s=$observer" i=81 "i=$expected") || response=
      if [[ $response == "read_reply i=81 i=$expected i=$expected i=$expected i=$expected "* ]]; then break; fi
      sleep .025
    done
    [[ $response == "read_reply i=81 i=$expected i=$expected i=$expected i=$expected "* ]]
    printf 'member=%s %s\n' "$i" "$response" >> "$folder/applied.txt"
    find "$folder/node-$i" -maxdepth 1 -name 'bloom.wal*' -exec wc -c {} \;
  done > "$folder/wal-segments.txt"
  local follower=$(( (leader + 1) % 3 ))
  if [[ -f $folder/node-$follower/bloom.wal.1 ]]; then
    kill -KILL "${pids[$follower]}"
    wait "${pids[$follower]}" 2>/dev/null || true
    (cd "$folder/node-$follower" && exec "$out/bloom-raft" "${peers[$follower]}" "${peers[@]}" page-cache) \
      > "$folder/restart.log" 2>&1 &
    pids[$follower]=$!
    ready "ready ${peers[$follower]}" "$folder/restart.log" "$!"
    response=$("$out/bloom-net" "$observer" "${peers[$follower]}" client_read read_reply 500 \
      "s=$observer" i=81 "i=$expected")
    [[ $response == "read_reply i=81 i=$expected i=$expected i=$expected i=$expected "* ]]
    printf 'same-boot SIGKILL restart across WAL segments, member=%s %s\n' "$follower" "$response" \
      > "$folder/segment-restart.txt"
  fi
  if [[ -f $folder/segment-restart.txt ]]; then
    local offset node reply kind token index term from end payload
    for offset in 0 $(( (expected-1)*records )); do
      for node in 0 1 2; do
        reply=$("$out/bloom-net" "$observer" "${peers[$node]}" batch_read batch_data 500 \
          "s=$observer" i=82 "i=$offset")
        read -r kind token index term from end payload <<< "$reply"
        [[ $kind == batch_data && $token == i=82 && $index == "i=$((offset/records+1))" &&
           $from == "i=$offset" && $end == "i=$((offset+records))" && $payload =~ ^x=[0-9a-f]+$ ]]
        printf '%s\n' "$reply" | shasum -a 256 | awk -v n="$node" '{print n " " $1}'
      done > "$folder/offset-$offset.sha256"
      [[ $(awk '{print $2}' "$folder/offset-$offset.sha256" | sort -u | wc -l) -eq 1 ]]
    done
  fi
  stop
}
bloom_idempotent() {
  local folder=$out/bloom base=$((39000 + RANDOM % 6000))
  local peers=() ports=() opts=() bootstrap= i group offset a b observer reply leader attempt
  mkdir "$folder/sync"
  if [[ -n ${BENCH_WIDE_SHAPE:-} ]]; then
    base=$("${PYTHON:-python3}" tools/fixture-port-block.py 13)
  fi
  for i in 0 1 2 3 4 5; do peers+=("127.0.0.1:$((base+i))"); done
  for i in 0 1 2; do
    ports+=("$((base+6+i))")
    opts+=("${peers[$i]}" "${ports[$i]}")
    bootstrap+="127.0.0.1:${ports[$i]},"
  done
  bootstrap=${bootstrap%,}
  observer=127.0.0.1:$((base+9))
  start_idempotent_raft() {
    local offset=$((i/3*3))
    (
      cd "$folder/node-$i"
      export BENCH_SYNC_DIR="$folder/sync" BENCH_SYNC_PATH=bloom.wal DYLD_INSERT_LIBRARIES="$tracker"
      if [[ ${1:-} == -recovered ]]; then export BLOOM_WAL_REF_STATS=1; fi
      export BLOOM_EXPERIMENTAL_CACHE_PRODUCER=1
      if [[ ${BENCH_WIDE_SHAPE:-} == extended ]]; then
        export BLOOM_EXTENDED_BATCHES=1 BLOOM_EXTENDED_TRANSPORT=1 BLOOM_WAL_REFS=1
      fi
      if [[ -n ${BENCH_WIDE_SHAPE:-} ]]; then export BLOOM_WIDE_CHANNELS=1; fi
      if [[ ${BENCH_WAL_IO:-0} == 1 ]]; then export BENCH_WAL_IO=1; else unset BENCH_WAL_IO; fi
      exec "$out/bloom-raft" "${peers[$i]}" "${peers[@]:$offset:3}" page-cache
    ) > "$folder/raft-$i${1:-}.log" 2>&1 &
    pids+=("$!")
    ready "ready ${peers[$i]}" "$folder/raft-$i${1:-}.log" "$!"
  }
  for i in 0 1 2 3 4 5; do
    mkdir "$folder/node-$i"
    (cd "$folder/node-$i" && "$out/bloom-raft" init)
    start_idempotent_raft
  done
  for group in 0 1; do
    leader=
    for ((attempt=0; attempt<80; attempt++)); do
      for ((i=group*3; i<group*3+3; i++)); do
        reply=$("$out/bloom-net" "$observer" "${peers[$i]}" inspect_state state_reply 150 "s=$observer" i=7) || continue
        if [[ $reply == *' s=leader '* ]]; then leader=$i; break 2; fi
      done
      sleep .02
    done
    [[ $leader =~ ^[0-5]$ ]]
    if [[ $group == 0 ]]; then a=$leader; else b=$leader; fi
  done
  for i in 0 1 2; do
    (
      export BENCH_SYNC_DIR="$folder/sync" BENCH_SYNC_PATH=bloom.wal DYLD_INSERT_LIBRARIES="$tracker"
      export BLOOM_EXPERIMENTAL_CACHE_PRODUCER=1
      if [[ ${BENCH_WIDE_SHAPE:-} == extended ]]; then
        export BLOOM_EXTENDED_BATCHES=1 BLOOM_EXTENDED_TRANSPORT=1 BLOOM_WAL_REFS=1
      fi
      if [[ -n ${BENCH_WIDE_SHAPE:-} ]]; then
        export BLOOM_WIDE_CHANNELS=1 BLOOM_PEER_PORT=$((base+10+i))
      fi
      exec "$out/bloom-kafka" "${ports[$i]}" "${opts[@]}" \
        "${peers[$((3+(b-a+3)%3))]}" "${peers[$((3+(1+b-a+3)%3))]}" \
        "${peers[$((3+(2+b-a+3)%3))]}" page-cache
    ) > "$folder/broker-$i.log" 2>&1 &
    pids+=("$!")
    ready "ready 127.0.0.1:${ports[$i]}" "$folder/broker-$i.log" "$!"
  done
  printf 'profile=page-cache required_replicas=3 kafka_acks=all\npeers=%s\nleader0=%s leader1=%s listener=%s\n' \
    "${peers[*]}" "$a" "$b" "$a" > "$folder/config.txt"
  local sample_index=$a
  if [[ ${BENCH_WIDE_SAMPLE_GATEWAY:-0} == 1 ]]; then sample_index=$((a+6)); fi
  sample_terms() {
    local member
    for member in 0 1 2 3 4 5; do
      "$out/bloom-net" "$observer" "${peers[$member]}" inspect_state state_reply 1000 "s=$observer" i=17
    done
  }
  if [[ ${BENCH_LEADER_PROOF:-0} == 1 ]]; then sample_terms > "$folder/terms-before.txt"; fi
  measure bloom "$bootstrap" "$folder" "${pids[$sample_index]}"
  if [[ ${BENCH_LEADER_PROOF:-0} == 1 ]]; then sample_terms > "$folder/terms-after.txt"; fi
  if [[ ${BENCH_JOURNAL_DEPTH:-0} == 1 ]]; then
    for i in 0 1 2 3 4 5; do
      reply=$("$out/bloom-net" "$observer" "${peers[$i]}" client_read read_reply 1000 \
        "s=$observer" i=81 i=1)
      read -r kind token tail commit applied rest <<< "$reply"
      [[ $kind == read_reply && $token == i=81 && $tail == "$commit" && $commit == "$applied" ]]
      printf 'partition=%s member=%s tail=%s commit=%s applied=%s\n' \
        "$((i/3))" "$i" "${tail#i=}" "${commit#i=}" "${applied#i=}"
    done > "$folder/journal-depth.txt"
  fi
  if [[ ${BENCH_EXTENDED_RECOVERY:-0} == 1 ]]; then
    for i in 0 1 2 3 4 5; do kill -KILL "${pids[$i]}"; done
    for i in 0 1 2 3 4 5; do wait "${pids[$i]}" 2>/dev/null || true; done
    # Keep the three gateway processes and restart the six existing journals.
    pids=("${pids[@]:6:3}")
    for i in 0 1 2 3 4 5; do start_idempotent_raft -recovered; done
    "$java" "$log_config" -cp "$classpath" BloomKafkaExtended "$bootstrap" recover "$warm" "$seconds" \
      > "$folder/recovery.txt" 2> "$folder/recovery-client.log"
    cat "$folder/recovery.txt"
  fi
  stop
}
apache() {
  local folder=$out/apache base=$((47000 + RANDOM % 7000))
  local bootstrap= controllers= i
  mkdir "$folder/sync"
  for i in 1 2 3; do
    bootstrap+="127.0.0.1:$((base+i)),"
    controllers+="$i@127.0.0.1:$((base+i+10)),"
  done
  bootstrap=${bootstrap%,}
  local id
  id=$("$java" "$log_config" -cp "$classpath" kafka.tools.StorageTool random-uuid)
  for i in 1 2 3; do
    mkdir "$folder/logs-$i"
    cat > "$folder/broker-$i.properties" <<CONFIG
process.roles=broker,controller
node.id=$i
controller.quorum.voters=${controllers%,}
listeners=PLAINTEXT://127.0.0.1:$((base+i)),CONTROLLER://127.0.0.1:$((base+i+10))
advertised.listeners=PLAINTEXT://127.0.0.1:$((base+i))
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$folder/data-$i
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=3
unclean.leader.election.enable=false
log.flush.interval.messages=9223372036854775807
log.flush.interval.ms=9223372036854775807
CONFIG
    "$java" "$log_config" -cp "$classpath" kafka.tools.StorageTool format -t "$id" -c "$folder/broker-$i.properties" \
      > "$folder/format-$i.log" 2>&1
  done
  for i in 1 2 3; do
    (
      unset BENCH_WAL_IO
      export BENCH_SYNC_DIR="$folder/sync" BENCH_SYNC_PATH='/bloom-0/' DYLD_INSERT_LIBRARIES="$tracker"
      if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then export BENCH_SYNC_PATH='/bloom-'; fi
      if [[ ${BENCH_WIDE_SHAPE:-} == extended ]]; then export BENCH_SYNC_SUFFIX=.log; fi
      exec "$java" -Xms512m -Xmx512m "-Dkafka.logs.dir=$folder/logs-$i" \
        "-Dlog4j2.configurationFile=$kafka/config/log4j2.yaml" -cp "$classpath" kafka.Kafka \
        "$folder/broker-$i.properties"
    ) > "$folder/broker-$i.log" 2>&1 &
    pids+=("$!")
  done
  for i in 1 2 3; do ready 'Kafka Server started' "$folder/broker-$i.log" "${pids[$((i-1))]}"; done
  if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then
    "$java" "$log_config" -cp "$classpath" BloomKafkaIdempotent "$bootstrap" prepare > "$folder/isr-before.txt"
  else
    "$java" "$log_config" -cp "$classpath" BloomKafkaThroughput "$bootstrap" prepare-apache > "$folder/isr-before.txt"
  fi
  local leader
  leader=$("$java" "$log_config" -cp "$classpath" KafkaDataCheck "$bootstrap" leader)
  [[ $leader =~ ^[123]$ ]]
  measure apache "$bootstrap" "$folder" "${pids[$((leader-1))]}"
  if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then
    "$java" "$log_config" -cp "$classpath" BloomKafkaIdempotent "$bootstrap" isr > "$folder/isr-after.txt"
  else
    "$java" "$log_config" -cp "$classpath" BloomKafkaThroughput "$bootstrap" isr > "$folder/isr-after.txt"
  fi
  stop
}
case ${BENCH_TARGET:-both} in
  bloom) if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then bloom_idempotent; else bloom; fi ;;
  apache) apache ;;
  both) if [[ -n ${BENCH_IDEMP_INFLIGHT:-} ]]; then bloom_idempotent; else bloom; fi; apache ;;
  *) echo 'BENCH_TARGET must be bloom, apache, or both' >&2; exit 64 ;;
esac
