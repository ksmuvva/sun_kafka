# Throughput and consumer-lag baseline

**What this is:** one measured baseline of how fast the order consumer drains a burst of orders, and how large the consumer
lag gets, against a real Apache Kafka, Confluent Schema Registry and PostgreSQL. **What it is not:** a capacity plan for
production. Read "What this does not show" before quoting a number.

## How it is measured

`ThroughputBaselineTest` (opt-in, skipped unless `PERF_CMD` is set):

1. writes 2,000 distinct, valid Avro orders in the Confluent wire format to `target/perf/payload.txt`;
2. starts **Kafka's own `ProducerPerformance`** (the program behind `kafka-producer-perf-test.sh`) as a separate process, as
   fast as it can (`--throughput -1`, `acks=all`), to send 20,000 records to `orders`. The load generator is therefore not our
   code, and it picks payloads at random from the file;
3. while the application consumes, samples every 250 ms: records on the topic, `processed_message` rows, and the difference
   (the lag), into `target/perf/lag.csv`;
4. checks at the end that **nothing was lost under load**: 20,000 processed rows for 20,000 records, and the committed
   offsets equal the log end.

Run it (the tool's classpath is the `kafka-tools` artifact; with a Kafka distribution use `kafka-producer-perf-test.sh`):

```bash
export TEST_KAFKA_BOOTSTRAP=localhost:9092 TEST_SCHEMA_REGISTRY_URL=http://localhost:8081 \
       TEST_DB_URL=jdbc:postgresql://localhost:5432/sunkafka TEST_DB_RESET=true
export PERF_RECORDS=20000
export PERF_CMD="kafka-producer-perf-test.sh --topic orders --num-records {records} --throughput -1 \
  --payload-file {payload} --producer-props bootstrap.servers={bootstrap} acks=all"
mvn test -Dtest=ThroughputBaselineTest
```

The payload bytes must be plain ASCII with no newline (the tool reads the file as text). The test checks this; it caught that
a 5-letter customer name ("alice") encodes to a length byte of `0x0a`, so the test uses "bob".

## Result (3 runs, 20,000 records each)

| Run | Producer tool | Producer finished in | End-to-end drain rate | Peak lag |
|---|---|---|---|---|
| 1 | 25,873 records/s | 1.7 s | 461 records/s | 20,000 |
| 2 | 37,175 records/s | 1.1 s | 510 records/s | 20,000 |
| 3 | 38,023 records/s | 1.1 s | 404 records/s | 20,000 |

- **Median drain rate: about 460 records/s** (range 404 to 510, roughly ±12%).
- The producer is about 60 to 80 times faster than the consumer, so the whole burst is on the topic within about 2 seconds and
  the lag peaks at the full burst, then falls in a straight line: a 20,000 record burst takes about 40 to 50 seconds to clear.
- **Nothing lost under load** in all three runs. With a defect put in on purpose (committing one offset too far) the test
  fails ("committed offsets equal the log end: expected 80000 but was 80003"), so the check can fail.

## What this does not show

- **One machine, plain processes, not containers**: Kafka, Schema Registry, PostgreSQL, the application and the load
  generator share the build sandbox's CPUs. Other hardware will differ, in either direction.
- **The linking service is a local stand-in that answers in about a millisecond.** The real one is a network call, and the
  consumer handles records one at a time on one thread, so the drain rate is roughly one divided by the time of one record
  (linking call plus the database reads and the insert). A linking call of 50 ms would put the ceiling near 20 records/s per
  consumer. This is reasoning from the code, **not a measurement**; the time per record was not broken down.
- **3 partitions and one consumer** (as in the tests). More partitions with more consumers in the group would raise the total
  rate, but that was not measured, and a rebalance (see the T7 test) happens whenever the group changes.
- **A burst, not steady load**: how the lag behaves under a sustained rate near the ceiling, and the latency of one order from
  produce to processed, were not measured.
- **No AWS MSK, Glue Schema Registry, TLS or multi-broker replication** (T16).
