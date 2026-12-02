#!/usr/bin/env bash
# Raw state report: reads Kafka, PostgreSQL and the Schema Registry with their OWN tools (not our code) and compares the
# topic contents with what the test run saw (target/raw-view/ledger-view.txt, written when a test run ends).
#
# Writes into target/raw-view/:
#   groups.txt     committed offsets and log ends per partition (kafka-consumer-groups.sh --describe)
#   cli-view.txt   every record on orders and orders.DLT as "topic partition offset key" (kafka-console-consumer.sh)
#   postgres.txt   processed_message row count and a sample
#   registry.txt   Schema Registry subjects
#   compare.txt    diff of cli-view.txt against ledger-view.txt
#
# How it reaches the tools:
#   docker mode (default when the container sun-kafka is running): docker exec into the docker-compose containers
#   local mode: set KAFKA_CLASSPATH (a Java classpath with kafka_2.13) and PSQL (a psql command that reaches the database)
# Exit status: 0 = the two views match, 1 = they differ, 2 = a tool could not be run.
set -u
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
REGISTRY="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
GROUP="${KAFKA_GROUP:-sun-kafka-group}"
OUT="${RAW_VIEW_DIR:-target/raw-view}"
mkdir -p "$OUT"

if [ -n "${KAFKA_CLASSPATH:-}" ]; then
  MODE=local
elif command -v docker >/dev/null 2>&1 && docker ps --format '{{.Names}}' 2>/dev/null | grep -qx sun-kafka; then
  MODE=docker
else
  echo "No way to reach Kafka: start docker compose (container sun-kafka) or set KAFKA_CLASSPATH." >&2
  exit 2
fi

kafka_tool() {  # kafka_tool <tool> <args...>
  local tool="$1"; shift
  if [ "$MODE" = docker ]; then
    docker exec sun-kafka "/opt/kafka/bin/$tool.sh" "$@"
  else
    case "$tool" in
      kafka-consumer-groups) cls=kafka.admin.ConsumerGroupCommand ;;
      kafka-console-consumer) cls=kafka.tools.ConsoleConsumer ;;
      *) echo "unknown tool $tool" >&2; return 2 ;;
    esac
    java -cp "$KAFKA_CLASSPATH" "$cls" "$@"
  fi
}

psql_run() {
  if [ "$MODE" = docker ]; then
    docker exec sun-postgres psql -U sunkafka -d sunkafka -tAc "$1"
  else
    ${PSQL:?set PSQL for local mode, for example: PSQL="psql -h localhost -U sunkafka -d sunkafka"} -tAc "$1"
  fi
}

echo "mode: $MODE"
echo "== committed offsets and log ends ($GROUP)"
# keep only the table (in local mode the Kafka tool also prints its own log lines)
kafka_tool kafka-consumer-groups --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" 2>/dev/null | grep -E "^GROUP |^$GROUP " > "$OUT/groups.txt"
cat "$OUT/groups.txt"

: > "$OUT/cli-view.raw"
for topic in orders orders.DLT; do
  kafka_tool kafka-console-consumer --bootstrap-server "$BOOTSTRAP" --topic "$topic" --from-beginning --timeout-ms 8000 \
    --property print.partition=true --property print.offset=true --property print.key=true --property print.value=false \
    2>/dev/null | grep -E "^Partition:" | awk -F'\t' -v t="$topic" '{p=$1; o=$2; k=$3; sub("Partition:","",p); sub("Offset:","",o); print t, p, o, k}' >> "$OUT/cli-view.raw"
done
sort "$OUT/cli-view.raw" > "$OUT/cli-view.txt"; rm -f "$OUT/cli-view.raw"
echo "== records read by Kafka's own console consumer: $(grep -c '^orders ' "$OUT/cli-view.txt") on orders, $(grep -c '^orders.DLT ' "$OUT/cli-view.txt") on orders.DLT"

echo "== PostgreSQL"
{ echo "processed_message rows: $(psql_run 'select count(*) from processed_message')"; psql_run 'select message_key, order_id from processed_message order by processed_at desc limit 5'; } 2>&1 | tee "$OUT/postgres.txt"

echo "== Schema Registry"
curl -s --noproxy '*' "$REGISTRY/subjects" | tee "$OUT/registry.txt"; echo

if [ ! -f "$OUT/ledger-view.txt" ]; then
  echo "== no $OUT/ledger-view.txt (it is written when a test run ends): nothing to compare"
  exit 0
fi
echo "== compare with what the test run saw"
if diff "$OUT/cli-view.txt" "$OUT/ledger-view.txt" > "$OUT/compare.txt"; then
  echo "MATCH: Kafka's own consumer and the test run saw the same $(wc -l < "$OUT/cli-view.txt" | tr -d ' ') records"
  exit 0
fi
echo "DIFFERENT: see $OUT/compare.txt ($(grep -c '^[<>]' "$OUT/compare.txt") differing lines)"
head -20 "$OUT/compare.txt"
exit 1
