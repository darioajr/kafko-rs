#!/usr/bin/env bash
# Exercise both directions against the Apache CLI in the test broker container.
set -euo pipefail

container=${1:?pass the Apache Kafka test container name or ID}
engine=${ENGINE:-docker}
brokers=${KAFKO_TEST_BROKERS:-localhost:19092}
bin=${KAFKO_BIN:-./target/debug/kafko-rs}
topic="kafko-interop-$$-$RANDOM"
group="$topic-group"

kafko() { "$bin" -b "$brokers" "$@"; }
apache() {
    local tool=$1
    shift
    "$engine" exec -i "$container" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server "$brokers" "$@"
}

kafko topics create "$topic" -p 1
trap 'kafko topics delete "$topic"' EXIT
printf 'one\ntwo\n' | kafko produce -t "$topic" --timestamp-ms 0 -H a=1 -H b=x -H a=2 --compression zstd
apache console-consumer --topic "$topic" --from-beginning --max-messages 2 --timeout-ms 15000 \
    --property print.headers=true --property print.timestamp=true |
    grep -Fx $'CreateTime:0\ta:1,b:x,a:2\tone'
kafko consume -t "$topic" -G "$group" --commit --from-beginning -n 1 | grep -Fx one
apache consumer-groups --group "$group" --describe |
    awk -v topic="$topic" '$2==topic && $3==0 && $4==1 && $5==2 && $6==1 {ok=1} END {exit !ok}'
printf 'a:3,b:y,a:4\tthree\n' | apache console-producer --topic "$topic" --property parse.headers=true
kafko consume -t "$topic" -p 0 -o 2 -n 1 -H -f json |
    python3 -c 'import json,sys
r = json.load(sys.stdin)
assert r["value"] == "three" and r["headers"] == {"a":["3","4"],"b":"y"},r
assert [h["key"] for h in r["header_entries"]] == ["a","b","a"],r'
