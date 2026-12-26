#!/usr/bin/env bash
# Runs the commands that the guides' tutorials tell learners to type, against
# a running lab. The levels workflow grades jobs; nothing there would notice
# a guide's command that no longer works.
#
#   make up && make build && scripts/lab-smoke.sh
set -euo pipefail

cd "$(dirname "$0")/.."
F=http://localhost:30881
jm() { kubectl -n flink exec deploy/flink-jobmanager -- "$@"; }
kafka() { local tool=$1; shift; kubectl -n flink exec kafka-0 -- "/opt/kafka/bin/$tool" --bootstrap-server localhost:9092 "$@"; }
step() { echo; echo "=== $*"; }
running() { curl -s $F/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid'; }
wait_running() {
  for _ in $(seq 60); do
    [ -n "$(running)" ] && curl -s "$F/jobs/$(running)" | jq -e '[.vertices[].status] | all(. == "RUNNING")' >/dev/null && return 0
    sleep 1
  done
  echo "no job runs after a minute" >&2
  return 1
}

step "topics"
for t in game.events studio.player_totals; do
  kafka kafka-topics.sh --create --if-not-exists --topic "$t" --partitions 4 --replication-factor 1
done

step "L7-1: run version 1, stop it with a savepoint, go on from it"
./gradlew --quiet :levels:L7-ship-it:v1:jar :java:sqlrunner:jar
kubectl -n flink exec -i deploy/flink-jobmanager -- sh -c 'cat > /tmp/v1.jar' < levels/L7-ship-it/v1/build/libs/v1.jar
args=(--brokers kafka:9092 --input game.events --output studio.player_totals)
jm bin/flink run -d /tmp/v1.jar "${args[@]}"
wait_running
bin/loggen -brokers localhost:30092 -topic game.events -limit 6000 -dials '{"rate":600,"schema_version":1}' -http '' -ledger /tmp/ledger.csv
JOB=$(running)

step "L1-1, L2-1, L9-1, L13-1: the REST API"
curl -s $F/jobs/overview | jq -e '.jobs[] | {jid, name, state}'
curl -s "$F/jobs/$JOB" | jq -e '.vertices[] | {name, parallelism, tasks}'
for v in $(curl -s "$F/jobs/$JOB" | jq -r '.vertices[].id'); do
  curl -s "$F/jobs/$JOB/vertices/$v/watermarks" | jq -c .
  curl -s "$F/jobs/$JOB/vertices/$v/backpressure" | jq -c '[.subtasks[]? | {busy: .busyRatio, backpressured: .ratio, idle: .idleRatio}]'
  curl -s "$F/jobs/$JOB/vertices/$v" | jq -ce '[.name, (.subtasks | map(.metrics["read-records"]))]'
  curl -s "$F/jobs/$JOB/vertices/$v/subtasks/metrics?get=busyTimeMsPerSecond" | jq -c .
done

step "L14-1: memory of a TaskManager"
TM=$(curl -s $F/taskmanagers | jq -r '.taskmanagers[0].id')
curl -s "$F/taskmanagers/$TM" | jq -e '.memoryConfiguration | map_values(. / 1048576 | floor)'

step "L5-1: checkpoints in the bucket"
sleep 5
curl -s --aws-sigv4 aws:amz:us-east-1:s3 --user quest:questquest \
  'http://localhost:30900/flink?list-type=2&prefix=checkpoints/' | tr '>' '\n' | grep chk- | head -3

step "L7-1: the savepoint"
out=$(jm bin/flink stop "$JOB" | tee /dev/stderr)
path=$(grep -oE 's3://[^ ]+' <<<"$out" | tail -1)
jm bin/flink run -d -s "$path" /tmp/v1.jar "${args[@]}"
wait_running
jm bin/flink cancel "$(running)"
jm bin/flink savepoint -d "$path"

step "L1-1, L6-1: Kafka's tools"
kafka kafka-console-consumer.sh --topic studio.player_totals --from-beginning --max-messages 3 --isolation-level read_committed
kafka kafka-transactions.sh list

step "L10-1, L10-3: the SQL client"
kubectl -n flink exec -i deploy/flink-jobmanager -- sh -c 'cat > /tmp/sqlrunner.jar' < java/sqlrunner/build/libs/sqlrunner.jar
{
  echo "SET 'sql-client.execution.result-mode' = 'tableau';"
  sed -n '/^CREATE TABLE game_events/,/^);/p' levels/L10-in-sql/sql/leaderboard.sql |
    sed "s/'scan.startup.mode' = 'earliest-offset'/'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset'/"
  sed -n '/^CREATE TABLE leaderboard/,/^);/p' levels/L10-in-sql/sql/leaderboard.sql
  echo "SELECT event_type, COUNT(*) AS n FROM game_events GROUP BY event_type;"
  echo "EXPLAIN $(sed -n '/^INSERT INTO leaderboard/,$p' levels/L10-in-sql/sql/leaderboard.sql)"
} | kubectl -n flink exec -i deploy/flink-jobmanager -- sh -c 'cat > /tmp/smoke.sql'
out=$(jm bin/sql-client.sh -j /tmp/sqlrunner.jar -f /tmp/smoke.sql | tee /dev/stderr)
grep -q 'match_start' <<<"$out"
grep -q 'Physical Plan' <<<"$out"
if grep -q '\[ERROR\]' <<<"$out"; then exit 1; fi

echo
echo "All commands of the guides work."
