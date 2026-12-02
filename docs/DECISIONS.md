# Design decisions

Short records of choices made while building the framework. Change one by editing the entry and saying why.

## D1. Maven is the build tool
**Why:** declarative and already working in CI; the project needs no custom build logic beyond the Avro generator,
JaCoCo and the Confluent repository. **Trade-off:** less customisable than Gradle. **Revisit if:** the client requires
Gradle or the build needs scripting (Q9).

## D2. Java 21, plain Java (no Spring)
**Why:** the team starts on Java 21, and the framework is small enough that Spring added more to learn than it saved.
The app uses kafka-clients, the JDK HTTP server and client, HikariCP + Flyway and Jackson directly (see D10).
**Not decided:** Java 25 / Jackson 3 (Q8); an optional CI job on Java 25 can show what breaks when that decision is made.

## D3. Tests use an embedded broker, an in-memory registry and H2; Docker tests cover the real thing
**Why:** most tests then run in seconds with no Docker, on a laptop or CI. `KafkaContainerTest` and
`PostgresMigrationTest` run the same behaviour on real Kafka, Schema Registry and Postgres, and CI fails if they are
skipped. **Trade-off:** H2 in Postgres mode is only a stand-in; that is why the migrations also run on real Postgres.

## D4. Failure policy: retry only what can recover
Validation failures, linking 4xx (except 408/429) and non-Avro bytes go straight to `orders.DLT`. Linking 5xx, 408, 429,
timeouts and connection errors are retried twice (200 ms apart) and then dead-lettered. **Why:** retrying cannot fix a
bad message, and retrying a bad message delays the good ones behind it. **Assumption:** what to do with dead-lettered
messages (alert, replay) is not decided (Q6).

## D5. Idempotency: skip already-processed records, and send an `Idempotency-Key` downstream
The consumer records `topic-partition-offset` in Postgres after a successful link and skips a record it has seen. If it
crashes between the link and the record, the redelivery calls the linking service again with the *same*
`Idempotency-Key`, so the linking service can ignore the repeat (assumes it supports that; Q1).
**Known weakness:** offsets restart if a topic is recreated or consumers move to another cluster, which would wrongly
skip new records. A business key would be safer (Q10).

## D6. One test database per embedded broker
The embedded Kafka broker's offsets start at 0, so a database that outlives a broker would skip a brand-new record as
"already processed". `TestEnvironment` therefore starts one broker and one in-memory H2 database (random name) together,
once per JVM, and JUnit, Cucumber and Karate all share them (so tests use unique ids and message texts).

## D7. The schema registry is a configuration choice
The serializer classes are set in `OrderProducer` and `ConsumerRunner`, and the registry URL comes from
`SCHEMA_REGISTRY_URL`. Moving to AWS Glue Schema Registry (a different message format) should need a dependency and configuration
change, not code changes. Not tried (Q4).

## D8. Karate is a proof of concept next to Cucumber, not a replacement
Karate drives the running app over HTTP and talks to Kafka through one small Java helper (`KafkaSupport`), because it has
no built-in Kafka support. Cucumber (Gherkin + Java steps) tests the same behaviour from inside the application. Both stay
for now so the team can compare them. **Revisit:** keep the one that the team finds easier to write and review, and delete
the other.

## D9. Developer tooling is committed as configuration only, and is opt-in in practice
Ponytail (plugin) and graphify (code knowledge graph) are declared in `.claude/settings.json` and `CLAUDE.md`. The graph
itself is not committed (about 1 MB, rewritten whole on every build). The graphify hooks call `graphify` from `PATH` and
silently do nothing when it is missing or no graph exists, so contributors who do not use them are unaffected. Absolute
paths are avoided on purpose: graphify's own installer writes the path of whichever virtualenv ran it.

## D10. Spring Boot removed; the framework is plain Java
**Why:** the framework is a small consumer plus a test kit; Spring's auto-configuration hid how the pieces connect, and
a test framework should be readable end to end. **What replaced it:** `ConsumerRunner` (poll loop, retries, dead-letter
topic with the same rules as before), `HttpApi` (JDK `HttpServer`), `Database` (HikariCP + Flyway), `AppConfig`
(environment variables), and an in-JVM Kafka broker from Kafka's own test kit instead of `spring-kafka-test`.
**Trade-off:** retry/dead-letter handling is our code now, not a library's, so it has its own tests (`DeadLetterTest`,
Cucumber failure scenarios). **Revisit if:** the team wants Boot's metrics, config binding or starter ecosystem.

## D11. Commit only the offsets that were handled
**Why:** a batch from `poll()` can span several partitions, and Kafka moves the consumer's position past all of them
at once. If publishing to the dead-letter topic failed, the first version of `ConsumerRunner` rewound only the failed
record's partition and then committed every position, so records in other partitions could be skipped unprocessed
(found in review of PR #20). `ConsumerRunner.processBatch` now commits only the offset after each handled record
(processed, or published to the dead-letter topic), and rewinds every partition that still has an unhandled record
before committing. A failed commit or a rebalance therefore means a redelivery, which the processed-record check
skips: at-least-once, never skipped. Flow diagram: [consumer-offsets-flow.drawio](consumer-offsets-flow.drawio) (open it in draw.io).
**Tested:** `ConsumerRunnerOffsetsTest` (Kafka's `MockConsumer`, so synthetic;
real-broker behaviour is covered by the embedded-broker tests). **Not tested:** a real broker with the dead-letter
topic unavailable.

## D12. Create Kafka clients once and shut down in one order
**Why:** demo feedback asked that a Kafka consumer be created once, not for every event. The application's own consumer
(`ConsumerRunner`) and producers already were. Changed: the Karate and test helper `KafkaSupport` (one producer and
one background reader, shared by JUnit, Cucumber and Karate; the per-test `TopicReader` is gone) and the health check
(`KafkaHealth` reuses one admin client). If the helper's reader fails, every read throws instead of answering from a
frozen log, and a failed start closes everything it opened (review findings on #24). In the test environment one shutdown
hook stops the helper's clients, then the application, then the broker, because separate hooks run at the same time.
**Superseded:** the shutdown hook turned out to be the cause of an intermittent CI failure; see D13.

## D13. Stop the test environment from a JUnit launcher listener, not a JVM shutdown hook
**Why:** a CI run sometimes ended in "Error occurred in starting fork" about a second after every test had passed. It
could not be reproduced for days. On 2 December it reproduced locally: with the JaCoCo coverage agent attached, the run
failed 7 times out of 7 while the test environment's shutdown hook was registered, and passed 3 out of 3 with only that
hook disabled; with the coverage agent off it passed 4 out of 4. A JVM shutdown hook runs at the same moment as the
coverage agent's exit dump and Maven's own goodbye handshake, and the combination makes the test runner report a fork
error. `TestEnvironmentShutdown` (a `LauncherSessionListener`, registered under `META-INF/services`) now stops the
environment when the whole JUnit session ends, before the runner says goodbye. With it: 5 of 5 runs passed with
coverage on, then 2 full `mvn verify` runs, and 2 more against real services. **Not proven:** that this is the only cause
in CI; the first CI runs after this change will show whether the error is gone. **Revisit if:** it comes back (CI now
prints the surefire dump files when the test step fails).

## D14. Optional "external services" mode for the tests
**Why:** the default tests use embedded and in-memory stand-ins, which is fast and needs nothing installed, but does not
show the framework working against a real Kafka, Schema Registry and PostgreSQL. `TestEnvironment` now reads
`TEST_KAFKA_BOOTSTRAP`, `TEST_SCHEMA_REGISTRY_URL` and `TEST_DB_URL` (all or none) and, when they are set, points the
application, the Karate helper and the schema tests at the real services. **Trade-off:** the processed-record table
survives between runs, so a real database must start empty (`TEST_DB_RESET=true` does that) when Kafka is new.

## D15. A database failure is never a reason to dead-letter an order
**Why:** `DatabaseOutageDeliveryTest` stops the real PostgreSQL while 24 good orders are being processed. A 10 second
outage was absorbed (the connection pool waits up to 30 s for a connection). A 150 second outage was not: the order that
was in flight ran out of its three attempts and was published to `orders.DLT`, which breaks guarantee G4 (the dead-letter
topic holds exactly the unprocessable orders), and a good order was then in the place where support staff look for bad
ones. **Change:** `ConsumerRunner.handle` treats `PersistenceException` like an unreachable dead-letter topic: the order is
reported as not handled, so the batch stops, the partition is rewound to it, nothing for it is committed, and after the
failure pause (1 s) it is read again, for as long as the database is down. The linking call is repeated on each read, which
is safe because it carries the same `Idempotency-Key`. **After:** the same 150 s outage gives no dead letters and all four
guarantees hold. **Trade-offs:** (1) while the database is down the consumer retries every second and the lag grows, which is
intended; there is no alert for it yet. (2) A record that fails with a database error for a reason that never goes away (for
example a permanently broken row) would now block its partition instead of being dead-lettered; today the only
`PersistenceException` causes are connection and query failures, not bad data. (3) The same question for the linking service
(an outage longer than the retries dead-letters good orders) is **not** changed here; it is listed as open in the findings.
