#!/usr/bin/env bash
# 第 20 章一键复现：起 1 个主 Redis（6391）和 3 个 quorum 节点（6381~6383），跑完停掉。
#
#   bash run.sh            # 全部实验
#   bash run.sh pause      # 只跑「持锁的人停住」
#   bash run.sh unlock     # 只跑「释放不校验 token」
#   bash run.sh watchdog   # 只跑「看门狗续期」
#   bash run.sh tp         # 只跑吞吐和锁粒度
#   bash run.sh quorum     # 只跑三节点 quorum
set -euo pipefail
cd "$(dirname "$0")"

MODE="${1:-all}"
RUNTIME="$PWD/runtime"
RES="$PWD/results"
JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk}"
JAVA="$JAVA_HOME/bin/java"
CP="target/classes:$(cat target/cp.txt 2>/dev/null || mvn -o -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"

mkdir -p "$RUNTIME" "$RES/runs"
ulimit -n 16384 || true

start_redis() {
  local port="$1" mem="$2"
  redis-server --port "$port" --bind 127.0.0.1 --maxmemory "$mem" --maxmemory-policy noeviction \
    --save '' --appendonly no --daemonize yes --pidfile "$RUNTIME/redis-$port.pid" \
    --dir "$RUNTIME" --logfile "$RUNTIME/redis-$port.log"
  for _ in $(seq 1 50); do redis-cli -p "$port" ping >/dev/null 2>&1 && return 0; sleep 0.1; done
  echo "redis $port 没起来" >&2; exit 1
}

stop_redis() {
  local port="$1"
  [[ -f "$RUNTIME/redis-$port.pid" ]] && kill -CONT "$(cat "$RUNTIME/redis-$port.pid")" 2>/dev/null || true
  [[ -f "$RUNTIME/redis-$port.pid" ]] && kill "$(cat "$RUNTIME/redis-$port.pid")" 2>/dev/null || true
}

cleanup() {
  for p in 6391 6381 6382 6383; do stop_redis "$p"; done
}
trap cleanup EXIT

[[ -d target/classes ]] || mvn -o -q -DskipTests compile
start_redis 6391 128mb
for p in 6381 6382 6383; do start_redis "$p" 64mb; done

run() {
  local name="$1"; shift
  echo "== $name"
  "$JAVA" -Xmx512m -cp "$CP" com.geekq.lab.lock.LockLab "$@" | tee "$RES/$name.json"
}

if [[ "$MODE" == "all" || "$MODE" == "pause" ]]; then
  run pause-plain      --mode=pause --port=6391 --ttl=100 --rounds=3
  run pause-fenced     --mode=pause --port=6391 --ttl=100 --fenced --rounds=3
  run pause-longttl    --mode=pause --port=6391 --ttl=5000 --rounds=3
fi

if [[ "$MODE" == "all" || "$MODE" == "unlock" ]]; then
  run unlock-naive     --mode=unlock --port=6391 --no-compare --rounds=3
  run unlock-compare   --mode=unlock --port=6391 --rounds=3
fi

if [[ "$MODE" == "all" || "$MODE" == "watchdog" ]]; then
  run watchdog         --mode=watchdog --port=6391 --rounds=3
fi

if [[ "$MODE" == "all" || "$MODE" == "tp" ]]; then
  for m in lua lua-item global per-item pubsub; do
    run "tp-$m" --mode="tp-$m" --port=6391 --threads=8 --ops=3000 --rounds=3
  done
  for m in global per-item; do
    run "tp-$m-t32" --mode="tp-$m" --port=6391 --threads=32 --ops=2000 --rounds=3
  done
fi

if [[ "$MODE" == "all" || "$MODE" == "quorum" ]]; then
  run quorum-all --mode=quorum --port=6391 --hosts=6381,6382,6383 --rounds=3
  kill "$(cat "$RUNTIME/redis-6383.pid")" 2>/dev/null || true
  sleep 0.5
  run quorum-one-down --mode=quorum --port=6391 --hosts=6381,6382,6383 --rounds=3
  # 多数派不可达：冻结两个节点，客户端只能等超时
  kill -STOP "$(cat "$RUNTIME/redis-6381.pid")" "$(cat "$RUNTIME/redis-6382.pid")" 2>/dev/null || true
  run quorum-majority-down --mode=quorum --port=6391 --hosts=6381,6382,6383 --rounds=1 --majority-down
  kill -CONT "$(cat "$RUNTIME/redis-6381.pid")" "$(cat "$RUNTIME/redis-6382.pid")" 2>/dev/null || true
fi

echo "done: $RES"
