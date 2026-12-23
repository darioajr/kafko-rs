#!/usr/bin/env bash
# Benchmark kafko-rs against other Kafka CLIs on the same broker.
#
# Scenarios: startup (metadata), consume N records, produce N records,
# peak memory and binary size. Every tool found on PATH is measured; missing
# ones are skipped. See bench/README.md for methodology and caveats.
#
# Usage: bench/bench.sh            (broker on localhost:19092, e.g. `make kafka-up`)
#        BROKERS=host:9092 CONSUME_N=1000000 bench/bench.sh
set -euo pipefail
export LC_ALL=C   # decimal point in awk/printf regardless of the user's locale

BROKERS=${BROKERS:-localhost:19092}
CONSUME_N=${CONSUME_N:-200000}   # records read per consume run
PRODUCE_N=${PRODUCE_N:-20000}    # records written per produce run
VALUE_SIZE=${VALUE_SIZE:-100}    # bytes per record value
PARTITIONS=${PARTITIONS:-3}
RUNS=${RUNS:-5}
OUT=${OUT:-bench/results}
TOOLS=${TOOLS:-"kafko-rs kafko kcat"}
# Set to the broker's container name (e.g. kafko-dev-kafka) to also measure the
# official Java console clients, run inside that container with `exec`.
JVM_CONTAINER=${JVM_CONTAINER:-}
ENGINE=${ENGINE:-$(command -v docker >/dev/null && echo docker || echo podman)}
JVM_BROKERS=${JVM_BROKERS:-$BROKERS}   # broker address as seen from inside the container

die() { echo "bench: $*" >&2; exit 1; }
command -v hyperfine >/dev/null || die "hyperfine not found (brew install hyperfine / apt install hyperfine)"

available=()
for t in $TOOLS; do
  if command -v "$t" >/dev/null; then available+=("$t"); else echo "bench: skipping $t (not on PATH)"; fi
done
if [ -n "$JVM_CONTAINER" ]; then
  "$ENGINE" exec "$JVM_CONTAINER" test -x /opt/kafka/bin/kafka-console-consumer.sh \
    || die "no /opt/kafka/bin in container $JVM_CONTAINER"
  available+=(jvm-console)
fi
[ ${#available[@]} -gt 0 ] || die "none of: $TOOLS"

command -v kafko-rs >/dev/null || die "kafko-rs is needed to create the benchmark topics"
kafko-rs -b "$BROKERS" metadata >/dev/null 2>&1 || die "broker $BROKERS not reachable"

mkdir -p "$OUT"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# One record per line: a zero-padded counter followed by filler up to VALUE_SIZE.
gen() {
  awk -v n="$1" -v size="$VALUE_SIZE" 'BEGIN {
    pad = ""; for (i = 0; i < size; i++) pad = pad "x"
    for (i = 1; i <= n; i++) { s = sprintf("%010d", i) pad; print substr(s, 1, size) }
  }'
}
gen "$CONSUME_N" > "$work/consume.txt"
gen "$PRODUCE_N" > "$work/produce.txt"

run_id=$(date +%s)
consume_topic="bench-consume-$run_id"
produce_topic="bench-produce-$run_id"

kafko-rs -b "$BROKERS" topics create "$consume_topic" -p "$PARTITIONS" >/dev/null
kafko-rs -b "$BROKERS" topics create "$produce_topic" -p "$PARTITIONS" >/dev/null
cleanup_topics() { kafko-rs -b "$BROKERS" topics delete "$consume_topic" "$produce_topic" >/dev/null 2>&1 || true; }
trap 'cleanup_topics; rm -rf "$work"' EXIT

echo "bench: preloading $CONSUME_N records into $consume_topic"
if command -v kcat >/dev/null; then
  kcat -b "$BROKERS" -t "$consume_topic" -P -l "$work/consume.txt"
else
  kafko-rs -b "$BROKERS" produce -t "$consume_topic" < "$work/consume.txt" >/dev/null
fi

# Per-tool command lines. Same semantics everywhere: acks=all, no compression,
# no keys, read from the beginning, stop after exactly N records. An empty
# command skips that tool for that scenario.
jvm() { echo "$ENGINE exec $1 $JVM_CONTAINER /opt/kafka/bin/$2 --bootstrap-server $JVM_BROKERS"; }
cmd_metadata() {
  case $1 in
    jvm-console) echo "" ;;
    kcat) echo "kcat -b $BROKERS -L" ;;
    *)    echo "$1 -b $BROKERS metadata" ;;
  esac
}
cmd_consume() {
  case $1 in
    jvm-console) echo "$(jvm "" kafka-console-consumer.sh) --topic $consume_topic --from-beginning --max-messages $CONSUME_N" ;;
    kcat) echo "kcat -b $BROKERS -t $consume_topic -C -o beginning -c $CONSUME_N -e -q" ;;
    *)    echo "$1 -b $BROKERS consume -t $consume_topic --from-beginning -n $CONSUME_N" ;;
  esac
}
cmd_produce() {
  local codec=${2:-none}
  case $1 in
    jvm-console) echo "$(jvm -i kafka-console-producer.sh) --topic $produce_topic --producer-property acks=all --compression-codec $codec < $work/produce.txt" ;;
    kcat) echo "kcat -b $BROKERS -t $produce_topic -P -X acks=all -z $codec -l $work/produce.txt" ;;
    *)    echo "$1 -b $BROKERS produce -t $produce_topic --acks all --compression $codec < $work/produce.txt" ;;
  esac
}

tool_version() {
  case $1 in
    jvm-console) "$ENGINE" exec "$JVM_CONTAINER" /opt/kafka/bin/kafka-topics.sh --version 2>/dev/null | awk '{print $1}' ;;
    kcat) kcat -V 2>&1 | grep -ioE 'version [^ ]+' | head -1 | cut -d' ' -f2 ;;
    *)    "$1" version 2>&1 | head -1 | awk '{print $NF}' ;;
  esac
}

# "name version" labels, parallel to $available (bash 3.2 has no maps).
labels=()
for t in "${available[@]}"; do
  v=$(tool_version "$t")
  labels+=("$t ${v:-?}")
done

# bench <scenario> [label] [extra args for its cmd_ function]
bench() {
  local name=$1 out=${2:-$1}
  shift; [ $# -gt 0 ] && shift
  local args=()
  local i c
  for i in "${!available[@]}"; do
    c=$("cmd_$name" "${available[$i]}" "$@")
    [ -n "$c" ] && args+=(-n "${labels[$i]}" "$c > /dev/null 2>&1")
  done
  echo
  echo "== $out"
  hyperfine --shell=default --warmup 1 --runs "$RUNS" --style basic \
    --export-markdown "$OUT/$out.md" --export-json "$OUT/$out.json" "${args[@]}"
}

bench metadata
bench consume
bench produce
bench produce produce-lz4 lz4

# Peak resident memory of one consume run per tool.
peak_rss_mb() {
  local f=$work/time.txt
  if /usr/bin/time -l true >/dev/null 2>&1; then          # macOS/BSD: bytes
    /usr/bin/time -l sh -c "$1 > /dev/null 2>&1" 2>"$f"
    awk '/maximum resident set size/ {printf "%.1f", $1 / 1048576}' "$f"
  else                                                     # GNU time: KiB
    /usr/bin/time -v sh -c "$1 > /dev/null 2>&1" 2>"$f"
    awk -F: '/Maximum resident set size/ {printf "%.1f", $2 / 1024}' "$f"
  fi
}

# Resolves symlinks (Homebrew installs links into bin/).
real_path() {
  local p=$1 l
  p=$(cd "$(dirname "$p")" && pwd -P)/$(basename "$p")
  while [ -L "$p" ]; do
    l=$(readlink "$p")
    case $l in /*) p=$l ;; *) p=$(dirname "$p")/$l ;; esac
    p=$(cd "$(dirname "$p")" && pwd -P)/$(basename "$p")
  done
  echo "$p"
}

# Shared libraries a binary loads that do not ship with the OS, recursively:
# on macOS everything outside /usr/lib and /System, on Linux everything except
# the C runtime (libc, libm, libpthread, libdl, librt, the dynamic loader).
shared_libs() {
  if [ "$(uname)" = Darwin ]; then
    local queue=("$1") seen=$'\n'"$1"$'\n' i=0 f d r
    while [ $i -lt ${#queue[@]} ]; do
      f=${queue[$i]}; i=$((i + 1))
      while read -r d; do
        case $d in /usr/lib/* | /System/* | @*) continue ;; esac
        [ -e "$d" ] || continue
        r=$(real_path "$d")
        case $seen in *$'\n'"$r"$'\n'*) continue ;; esac
        seen+="$r"$'\n'; queue+=("$r"); echo "$r"
      done < <(otool -L "$f" | tail -n +2 | awk '{print $1}')
    done
  else
    ldd "$1" 2>/dev/null | awk '/=> \// {print $3}' \
      | grep -vE '/(libc|libm|libpthread|libdl|librt|ld-linux[^/]*)\.so' \
      | while read -r d; do real_path "$d"; done | sort -u
  fi
}

# "total (binary + N libs)" in MB, or just the size for a self-contained binary.
binary_size_mb() {
  local p bin libs=0 n=0 l
  p=$(real_path "$(command -v "$1")")
  bin=$(wc -c < "$p")
  while read -r l; do
    [ -n "$l" ] || continue
    libs=$((libs + $(wc -c < "$l"))); n=$((n + 1))
  done < <(shared_libs "$p")
  awk -v b="$bin" -v l="$libs" -v n="$n" 'BEGIN {
    if (n == 0) printf "%.1f", b / 1048576
    else printf "%.1f (%.1f + %d libs)", (b + l) / 1048576, b / 1048576, n
  }'
}

{
  echo "| Tool | Version | Binary + non-system libs (MB) | Peak RSS consume $CONSUME_N (MB) |"
  echo "|---|---|--:|--:|"
  for t in "${available[@]}"; do
    v=$(tool_version "$t")
    if [ "$t" = jvm-console ]; then
      echo "| $t | ${v:-?} | n/a (JVM + Kafka libs) | n/a (runs in the container) |"
      continue
    fi
    echo "| $t | ${v:-?} | $(binary_size_mb "$t") | $(peak_rss_mb "$(cmd_consume "$t")") |"
  done
} > "$OUT/resources.md"

echo
echo "== resources"
cat "$OUT/resources.md"

{
  echo "# Benchmark run $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo
  echo "- Host: $(uname -sm), broker $BROKERS"
  echo "- Records: consume $CONSUME_N, produce $PRODUCE_N, value $VALUE_SIZE B, $PARTITIONS partitions"
  echo "- Tools: $(IFS=,; echo "${labels[*]}" | sed 's/,/, /g')"
  echo "- Runs: $RUNS (+1 warm-up)"
  for s in metadata consume produce produce-lz4; do echo; echo "## $s"; echo; cat "$OUT/$s.md"; done
  echo; echo "## resources"; echo; cat "$OUT/resources.md"
} > "$OUT/summary.md"
echo
echo "bench: results in $OUT/summary.md"
