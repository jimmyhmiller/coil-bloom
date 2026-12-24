#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$(cd "$1" && pwd)
coil=$2
cd "$here"

"$coil" fmt --check ./*.coil
"$coil" build cluster-main.coil --release -o "$out/native-raft"
"$coil" build clusterctl.coil --release -o "$out/native-raftctl"
"$coil" build bytesctl.coil --release -o "$out/native-bytes"
"$coil" build cluster-cut.coil --release -o "$out/native-raft-cut"
"$coil" build cluster-replay.coil --release -o "$out/native-raft-replay"
"$coil" build cluster-trace.coil --release -o "$out/native-raft-trace"
"$coil" emit-ir cluster-main.coil --release > "$out/native-raft.ll"
if rg 'native\.cluster\.evaluate-trace|derive [0-9]+:[0-9]+' "$out/native-raft.ll"; then
  echo 'provenance leaked into the live binary' >&2
  exit 1
fi

./cluster-check.sh live "$out/native-raft" "$out/native-raftctl" "$out" "$out/native-raft-cut" > "$out/native-raft-live.txt"
./cluster-check.sh bytes "$out/native-raft" "$out/native-raftctl" "$out" "$out/native-raft-cut" "$out/native-bytes" > "$out/native-bytes.txt"
./cluster-check.sh replay "$out/native-raft-replay" "$out/native-raftctl" "$out" > "$out/native-raft-replay.txt"
./cluster-check.sh traced "$out/native-raft-trace" "$out/native-raftctl" "$out" > "$out/native-raft-trace.txt"
cmp "$out/native-raft-replay.txt" "$out/native-raft-trace.txt"
./cluster-check.sh byte-replay "$out/native-raft-replay" "$out/native-raftctl" "$out" '' "$out/native-bytes" > "$out/native-byte-replay.txt"
./cluster-check.sh byte-traced "$out/native-raft-trace" "$out/native-raftctl" "$out" '' "$out/native-bytes" > "$out/native-byte-trace.txt"
cmp "$out/native-byte-replay.txt" "$out/native-byte-trace.txt"
rg -q '^derive [0-9]+:[0-9]+ .*batch_reply\([0-9]+,20,' "$out"/cluster-byte-traced.*/node-0.log
rg -q '^derive [0-9]+:[0-9]+ .*apply\(' "$out"/cluster-traced.*/node-1.log

# Mutate a build-directory copy. The production guest source stays intact.
mutation="$out/cluster-mutation-package"
mkdir "$mutation"
cp ./*.coil ./*.syntax ./*.flow "$mutation"
sed -e "s|path = \"../..\/lang-kit\"|path = \"$(cd ../../lang-kit && pwd)\"|" \
    -e "s|path = \"..\"|path = \"$(cd .. && pwd)\"|" Coil.toml > "$mutation/Coil.toml"
test "$(rg -c 'commit_candidate\(i\).*entry\(i,t,x,records,first,pmeta, emeta, smeta\)' cluster.flow)" -eq 1
sed '/^commit_candidate(i)/s/entry(i,t,x,records,first,pmeta, emeta, smeta)/entry(i,older,x,records,first,pmeta, emeta, smeta)/' cluster.flow > "$mutation/cluster.flow"
(cd "$mutation" && "$coil" build cluster-replay.coil --release -o "$out/native-raft-mutation")
./cluster-check.sh mutation "$out/native-raft-mutation" "$out/native-raftctl" "$out" > "$out/native-raft-mutation.txt"

printf '%s\n' 'Native Raft byte commit/recovery, strict-sync cut, replay, provenance equivalence and mutation passed'

if [[ ${KAFKA_VERIFY:-0} == 1 ]]; then
  ./verify-kafka.sh "$out" "$coil"
fi
