#!/usr/bin/env bash
# Launches the whole mini-cluster: 1 driver + N executors as SEPARATE JVMs.
# Usage:
#   ./run.sh [numbers|grep|wordcount|bigshuffle] [--executors N] [--n N] [--slices N]
#   ./run.sh numbers                  # default program, 2 executors
#   ./run.sh grep                     # log-grep program (narrow)
#   ./run.sh wordcount                # word-count program (shuffle)
#   ./run.sh bigshuffle               # self-verifying 200k-row shuffle demo
#   ./run.sh numbers --executors 3    # 3 executors
#   ./run.sh numbers --executors 2 --n 1000 --slices 8
#   SKIP_BUILD=1 ./run.sh wordcount   # reuse existing fat jar
set -euo pipefail
cd "$(dirname "$0")"

JOB="numbers"
EXECUTORS=2
EXTRA_ARGS=()
JOB_SET=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    numbers|grep|wordcount|bigshuffle)
      if [[ -z "$JOB_SET" ]]; then JOB="$1"; JOB_SET=1; else EXTRA_ARGS+=("$1"); fi
      shift ;;
    --executors) EXECUTORS="$2"; shift 2 ;;
    *) EXTRA_ARGS+=("$1"); shift ;;
  esac
done

PORT=7077
JAR="target/scala-3.3.4/mini-spark-assembly-0.1.0.jar"

if [[ "${SKIP_BUILD:-0}" != "1" || ! -f "$JAR" ]]; then
  echo "==> Building fat jar (sbt assembly)..."
  sbt assembly
fi

mkdir -p logs
rm -f logs/driver.log logs/executor-*.log

echo "==> Starting 1 driver + $EXECUTORS executors (job=$JOB, port $PORT)..."
DRIVER_PID=""
EXEC_PIDS=""

cleanup() {
  echo ""
  echo "==> Shutting down cluster..."
  for pid in $DRIVER_PID $EXEC_PIDS; do kill "$pid" 2>/dev/null || true; done
  # Executors block forever on Thread.join() by design, so make sure
  # none survive as orphans (killing tee alone would leave the JVM behind).
  pkill -f "minispark.executor.ExecutorApp" 2>/dev/null || true
  pkill -f "minispark.driver.DriverApp" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "==> Logs: logs/driver.log logs/executor-*.log"
}
trap cleanup EXIT INT TERM

# NOTE (macOS bash 3.2 + `set -u`): expanding an empty array as
# "${EXTRA_ARGS[@]}" aborts with "unbound variable" and the driver never
# starts. Branch instead so the expansion only happens when non-empty.
# NOTE 2: `cmd | tee file &` makes $! the *tee* PID, not java's, so
# kill/wait miss the JVM and the final `wait` hangs forever. Process
# substitution `> >(tee file)` keeps $! as the java PID while preserving
# live console output.
if [ "${#EXTRA_ARGS[@]}" -gt 0 ]; then
  EXTRA_OPTS=("${EXTRA_ARGS[@]}")
else
  EXTRA_OPTS=()
fi

# Driver first (it waits for executors to register)...
if [ "${#EXTRA_OPTS[@]}" -gt 0 ]; then
  java -cp "$JAR" minispark.driver.DriverApp \
    --job "$JOB" --port "$PORT" --executors "$EXECUTORS" "${EXTRA_OPTS[@]}" \
    > >(tee logs/driver.log) 2>&1 &
else
  java -cp "$JAR" minispark.driver.DriverApp \
    --job "$JOB" --port "$PORT" --executors "$EXECUTORS" \
    > >(tee logs/driver.log) 2>&1 &
fi
DRIVER_PID=$!
echo "    driver pid=$DRIVER_PID"

sleep 4  # let the driver's Netty server bind

for i in $(seq 1 "$EXECUTORS"); do
  java -cp "$JAR" minispark.executor.ExecutorApp \
    --driver-host 127.0.0.1 --driver-port "$PORT" --executor-id "executor-$i" \
    > >(tee "logs/executor-$i.log") 2>&1 &
  pid=$!
  EXEC_PIDS="$EXEC_PIDS $pid"
  echo "    executor-$i pid=$pid"
done

DRIVER_EXIT=0
wait "$DRIVER_PID" || DRIVER_EXIT=$?
echo "==> Driver exited (code=$DRIVER_EXIT). Stopping executors..."
for pid in $EXEC_PIDS; do kill "$pid" 2>/dev/null || true; done
pkill -f "minispark.executor.ExecutorApp" 2>/dev/null || true
trap - EXIT INT TERM
# Bounded wait: executors die on SIGTERM; don't hang forever on stray tees.
for _ in $(seq 1 10); do
  if ! jobs -p 2>/dev/null | grep -q .; then break; fi
  sleep 0.5
done || true
wait 2>/dev/null || true
echo "==> Done. Full logs in logs/."
exit "$DRIVER_EXIT"
