# Running the tests against real services

The default tests use an embedded Kafka broker, an in-memory Schema Registry and H2, so nothing has to be installed. This
page is about running the **same** tests (JUnit, Cucumber and Karate) against a real Apache Kafka, Confluent Schema
Registry and PostgreSQL. How to do it is in the [README](../README.md#run-the-same-tests-against-real-kafka-schema-registry-and-postgresql).

## What was run, and what it showed

Run on 1–2 December 2026 in a Linux sandbox that has **no running Docker daemon**, so the services were started as plain
processes instead of containers:

| Service | Version | Where |
|---|---|---|
| Apache Kafka (KRaft, one broker) | 3.7.1 | `localhost:9092` |
| Confluent Schema Registry | 7.6.1 | `localhost:8081` |
| PostgreSQL | 16.15 | `localhost:5432` |

The full `mvn verify` was run against them four times, twice on freshly started services: **70 tests, 0 failures, 3
skipped**; Karate 9 of 9 scenarios, Cucumber 14 of 14, coverage gate met. The 3 skipped tests are the Testcontainers tests
(`KafkaContainerTest`, `PostgresMigrationTest`), which need Docker and ran on CI instead.

Direct evidence that the real systems were used, read from the services after a run:

- PostgreSQL: 123 rows in `processed_message` (keys like `orders-0-9387855` = topic-partition-offset), Flyway migration
  version 1 in `flyway_schema_history`.
- Schema Registry: subject `orders-value`, version 1.
- Kafka: topic `orders` with 3 partitions and 136 records, and `orders.DLT` with 15 records (the dead-lettered ones).

## What this did not test

- The **images in `docker-compose.yml`** (`apache/kafka:3.8.0`, `confluentinc/cp-schema-registry:7.6.1`, `postgres:16-alpine`).
  The sandbox could not run containers. Kafka here was 3.7.1, not 3.8.0, and Postgres was the Ubuntu 16.15 build.
- A multi-broker Kafka, a secured cluster (TLS or SASL), or AWS (MSK, Glue Schema Registry, RDS).
- The Testcontainers tests (they need Docker).

## What the real run found

1. **A bug in a new test** (`KafkaSupportTest`): it started the helper with the in-memory registry address, which only
   matches the embedded setup. Fixed; it would not have been found without a real registry.
2. **The cause of the intermittent CI failure** ("Error occurred in starting fork"). It reproduced locally, was traced to
   the JVM shutdown hook of the test environment interfering with the coverage agent, and fixed. See decision D13.

## Where the tests run

| How you run them | Where Kafka, Schema Registry and PostgreSQL are | Docker needed? |
|---|---|---|
| `mvn verify` (default) | stand-ins inside the one test Java process: embedded Kafka on a random port, in-memory registry, H2 | no |
| `mvn verify` with the three `TEST_*` variables | real services you started, for example `docker compose up -d` | the compose file needs Docker or Podman; the test run itself does not |
| CI job `test` | the default stand-ins, plus two Testcontainers tests that start real Kafka and Postgres containers | yes (GitHub's runners have it) |
| CI job `real-services` | real containers started from this repository's `docker-compose.yml`; the whole suite runs against them | yes |

The tests themselves always run as a normal Java process on the machine that runs `mvn`. Docker only ever holds the
services they talk to.

## Outage tests: stopping and starting the services

`ServiceOutageTest` stops the real Kafka, then the real PostgreSQL, while the application is running. It checks that the
application's health endpoint goes DOWN, that it goes UP again after the restart, and that a new order is then processed with
all four delivery guarantees intact.

Because this shuts services down, it is **off unless you opt in**: pointing the `TEST_*` addresses at a Kafka or database is
not permission to stop it. Without the variable below the two tests are skipped (never failed).

| Variable | Meaning |
|---|---|
| `TEST_SERVICE_CONTROL=compose` | the services are the ones from this repository's `docker-compose.yml`; the test runs `docker compose stop` and `docker compose start` for `kafka` and `postgres` (from the current directory, or `TEST_COMPOSE_DIR`) |
| `TEST_SERVICE_CONTROL=commands` | the services are not in Docker; give four shell commands: `TEST_SERVICE_CMD_STOP_KAFKA`, `TEST_SERVICE_CMD_START_KAFKA`, `TEST_SERVICE_CMD_STOP_POSTGRES`, `TEST_SERVICE_CMD_START_POSTGRES` |

The services are always started again, even if an assertion fails. CI sets `TEST_SERVICE_CONTROL=compose` in the
`real-services` job. In the build sandbox, which has no Docker daemon, the `commands` mode was used with plain processes.

## Caveats when using it

- Start Kafka and PostgreSQL empty, or pass `TEST_DB_RESET=true` (see the README). Do not point `TEST_DB_RESET=true` at a
  database whose contents matter.
- The run creates the topics `orders` and `orders.DLT` (3 partitions each) if they do not exist, and a consumer group
  `sun-kafka-group`.
- Messages stay on the topics between runs. The tests use unique ids, so this is harmless, but the topics grow.
