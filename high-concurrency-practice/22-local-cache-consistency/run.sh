#!/usr/bin/env bash
# 第 22 章：多级缓存的一致性。本机一小部分资源（一个 256MB 的 Redis + 一个 512MB 堆的 JVM）。
#
#   bash run.sh            # 3 轮完整实验（约 5 分钟）
#   bash run.sh quick      # 1 轮、短时长，用来确认环境
#   bash run.sh one staleness --mode=pubsub   # 只跑一个用例，输出到 stdout
set -euo pipefail
cd "$(dirname "$0")"

JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk}"
JAVA="$JAVA_HOME/bin/java"
RES="$PWD/results"
PORT="${PORT:-6401}"
mkdir -p "$RES" runtime

if ! redis-cli -p "$PORT" ping >/dev/null 2>&1; then
  redis-server --port "$PORT" --bind 127.0.0.1 --maxmemory 256mb --maxmemory-policy noeviction \
    --save '' --appendonly no --daemonize yes --dir "$PWD/runtime" \
    --logfile "$PWD/runtime/redis-$PORT.log" --pidfile "$PWD/runtime/redis-$PORT.pid"
  sleep 1
fi

if [[ ! -d target/classes ]]; then
  JAVA_HOME="$JAVA_HOME" mvn -o -q -DskipTests compile
fi
if [[ ! -s target/cp.txt ]]; then
  JAVA_HOME="$JAVA_HOME" mvn -o -q dependency:build-classpath -Dmdep.outputFile=target/cp.txt
fi
CP="target/classes:$(cat target/cp.txt)"
J=("$JAVA" -Xmx512m -Dredis.port="$PORT" -cp "$CP" com.geekq.lab.localcache.LocalCacheLab)

env_dump() {
  {
    echo "time: $(date '+%Y-%m-%d %H:%M:%S %Z')"
    echo "host: $(uname -sm)"
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
    echo "cores: $(sysctl -n hw.ncpu)"
    echo "mem_bytes: $(sysctl -n hw.memsize)"
    echo "load: $(uptime | sed 's/.*load averages*: //')"
    echo "java: $("$JAVA" -version 2>&1 | head -1)"
    echo "redis: $(redis-cli -p "$PORT" info server | tr -d '\r' | grep redis_version)"
    echo "redis_maxmemory: $(redis-cli -p "$PORT" config get maxmemory | tail -1)"
  } >> "$RES/env.txt"
}

if [[ "${1:-all}" == "one" ]]; then
  shift
  "${J[@]}" "$@"
  exit 0
fi

if [[ "${1:-all}" == "quick" ]]; then
  rm -f "$RES"/*.jsonl "$RES"/env.txt
  env_dump
  "${J[@]}" hotread --seconds=1 | tee -a "$RES/all.jsonl"
  "${J[@]}" staleness --mode=pubsub --seconds=2 | tee -a "$RES/all.jsonl"
  "${J[@]}" race --trials=100 | tee -a "$RES/all.jsonl"
  "${J[@]}" lostmsg --mode=pubsub --wait=1000 | tee -a "$RES/all.jsonl"
  "${J[@]}" storm --mode=raw --seconds=2 | tee -a "$RES/all.jsonl"
  "${J[@]}" oversell | tee -a "$RES/all.jsonl"
  "${J[@]}" mem --entries=10000 | tee -a "$RES/all.jsonl"
  exit 0
fi

ROUNDS="${ROUNDS:-3}"
rm -f "$RES"/*.jsonl "$RES"/env.txt
env_dump

run() { # run <file> <args...>
  local file="$1"; shift
  "${J[@]}" "$@" 2>>"$PWD/runtime/stderr.log" | tee -a "$RES/$file.jsonl" >> "$RES/all.jsonl"
}

for r in $(seq 1 "$ROUNDS"); do
  echo "== round $r / $ROUNDS" >&2

  run hotread hotread --seconds=3

  run clock clock --seconds=2

  for m in pubsub ttl poll; do
    run staleness staleness --mode="$m" --seconds=6
  done

  run race race --trials=1000

  for m in pubsub pubsub+ttl pubsub+poll; do
    run lostmsg lostmsg --mode="$m" --wait=4000
  done

  for m in raw singleflight swr; do
    run storm storm --mode="$m" --seconds=5
  done

  run oversell oversell
  run mem mem
  run fanout fanout --subs=8 --messages=20000

  env_dump
done

echo "raw rows: $(wc -l < "$RES/all.jsonl")" >&2
