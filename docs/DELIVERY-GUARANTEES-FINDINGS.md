# Delivery guarantees under failure: findings

This is the write-up of the work in [ENHANCED-FEATURES-PLAN.md](ENHANCED-FEATURES-PLAN.md). It says what was tested, what was
found, what each result proves and what it does not, and which questions need a decision from the owner.

**The question:** does the order consumer keep these four guarantees when things fail, against a real Apache Kafka, Confluent
Schema Registry and PostgreSQL?

| # | Guarantee | What would show it broken |
|---|---|---|
| G1 | No record lost | an order was produced and is neither processed nor on `orders.DLT`; or a partition's committed offset is behind, or ahead of, the log end |
| G2 | No order linked twice under different keys | the linking service saw one order under two different `Idempotency-Key` values (the same key twice is allowed: delivery is at least once) |
| G3 | Order kept within a partition | records of one partition were first handled out of offset order |
| G4 | The dead-letter topic holds exactly the unprocessable orders | a good order on `orders.DLT`, or a bad one missing from it |

## Summary

- **One defect in the application was found and fixed:** a 150 second PostgreSQL outage caused a good order to be
  dead-lettered (G4 broken; a 10 second outage was absorbed, the exact threshold was not measured). A database failure is now never a reason to dead-letter an order (decision D15, two unit
  tests, a real-services test).
- **In the other failure scenarios tested the four guarantees held:** a second consumer joining and leaving, a broker restart in
  the middle of a backlog, the dead-letter topic rejecting records, and a consumer process killed with `kill -9` between the
  linking call and saving the record.
- **Most of the defects found were in the tests and the checker, not in the application:** a timing flaw in the rebalance test,
  a checker that mis-ordered calls inside one millisecond (38 false failures in 500 repetitions), and one evidence-read
  flake that is **still unexplained** (about 0.2%). They are listed below because a reader of a test report needs to know how
  far the checks themselves can be trusted.
- **Open design questions, not changed:** see "For the owner to decide".
- **Not covered:** AWS MSK, Glue Schema Registry, TLS or SASL, multi-broker replication (T16, blocked). See "Limits".

## How the guarantees were checked

| Method | What it is | Where |
|---|---|---|
| Delivery checker | After a run it reads the evidence from the systems themselves (the topics through a separate reader, the linking service's request journal, the `processed_message` rows, and Kafka's committed offsets against the log ends) and judges G1 to G4. The rules are a pure function with 15 unit tests, each breaking one guarantee and checking only that one is reported. | `src/test/java/com/sunkafka/delivery/`, `DeliveryGuaranteesTest` |
| Second reader | Kafka's own command-line tools read the same topics; the script fails if they see something different from the test run. On real Kafka both saw the same 92 records; removing one record from the test's view makes the script report DIFFERENT and exit 1. | `scripts/real-state.sh`, run in CI |
| Property-based tests | 400 random batches (1 to 4 partitions, 0 to 8 records, random start offsets, the dead-letter topic failing after a random number of sends, then recovery and redelivery) against five rules. With the old offset-commit defect from #20 put back, it fails and shrinks to a minimal case. | `ConsumerRunnerOffsetsPropertyTest` |
| Mutation testing | PIT on `ConsumerRunner` with the fast unit tests: 46 of 48 mutants killed (96%), up from 13 of 48 (27%). It showed two real gaps and one wrong comment, now fixed. The two survivors only make shutdown faster and cannot be seen by a test with Kafka's mock consumer. | `mvn org.pitest:pitest-maven:mutationCoverage` |
| Failure scenarios on real services | Services are stopped and started, a second consumer is added, a process is killed. Opt-in, so a shared Kafka or database is never stopped by accident. | `TEST_SERVICE_CONTROL` (see [REAL-SERVICES.md](REAL-SERVICES.md)) |
| Repeat runs | Two reports of 50 runs each, plus stress runs of one test up to 1,200 repetitions. | `scripts/repeat-suite.sh`, `docs/flake-report/` |
| Defects put in on purpose | For every scenario a defect was put into the application and the test had to fail with a readable message (committing one offset too far, a failed dead-letter publish treated as success, an unstable idempotency key). A check that cannot fail is not evidence. | recorded per task in the plan |

## Results by scenario

| Task | Scenario | Result |
|---|---|---|
| T7 | A second application in the same group joins after 15 orders and leaves later, so partitions change hands twice | All four guarantees held; the newcomer handled orders (asserted). 3 of 3 runs embedded and on real services. |
| T4 | Kafka stopped for 8 s and started again while the consumer is part-way through 30 slow orders | All held. Not even a redelivery was needed: `commitSync` waits for the broker (up to `default.api.timeout.ms`, 60 s). |
| T5 | PostgreSQL stopped for 10 s, and for 150 s, in the middle of a backlog of 24 good orders | 10 s: absorbed. **150 s: a good order was dead-lettered (G4).** Fixed, see D15; both durations now pass on real PostgreSQL and in CI. |
| T6 | `orders.DLT` made to reject every record (tiny `max.message.bytes`) while `orders` works; a poison pill and 15 good orders | The pill is held, not lost and not committed; nothing behind it in its partition is linked; after the repair the pill is dead-lettered and everything is processed. |
| T8 | A consumer process killed with `kill -9` after the linking call and before the record is saved | The surviving consumer takes the order over after the session timeout, links it again with the **same** key, and records it. |
| T13 | 20,000 orders produced by Kafka's own `ProducerPerformance` | Nothing lost under load; see [PERFORMANCE.md](PERFORMANCE.md) (about 460 records/s drained, three runs). |

## The application defect: a database outage dead-lettered a good order (D15)

`ConsumerRunner` retried any non-permanent failure twice and then published the order to `orders.DLT`. A database failure is
not the order's fault, but it went the same way. With the connection pool waiting up to 30 s per attempt, outages of seconds
were absorbed; a 150 s outage ran the order that was in flight out of its attempts (three tries, each limited by that wait),
and it ended up on
`orders.DLT`, where support staff look for bad orders. Now a `PersistenceException` leaves the order uncommitted, rewinds the
partition, and reads it again after a pause, for as long as the database is down; the linking call is repeated on each read
and is safe because it carries the same `Idempotency-Key`. Two unit tests were red before the fix and green after; a 150 s
outage on real PostgreSQL gives no dead letters.

**Trade-off:** while the database is down the consumer polls every second and the lag grows, with no alert. A record that
failed with a database error for a reason that never goes away would now block its partition. Today the only such errors are
connection and query failures, not bad data.

## Defects and surprises in the tests and the checker

These are listed because they would otherwise look like application problems, and because the same mistakes are easy to make
again.

1. **`RebalanceTest` timing.** Its check that the newcomer had handled orders ran after a fixed 3.75 s; joining a group can
   take longer. Failed 2 of 50 runs. It now keeps producing until the newcomer has handled at least 3 orders.
2. **G3 ordered link calls by a millisecond timestamp.** Two calls in the same millisecond were put in arbitrary order and
   reported as out of order. 38 false failures in 500 repetitions of the mixed workload in one JVM, growing as the JVM warmed up
   and handling got faster. The calls are now ordered by their position in the linking stub's request journal
   (`LinkingStubTest` checks that this is the arrival order for 400 back-to-back requests). Residual: the journal records a
   request around the time it is answered, so an order established within a few microseconds could still be wrong in theory;
   none was seen.
3. **Evidence read flake, cause not found.** About 4 in 2,250 executions of the mixed workload reported an order as lost although
   the application had processed it exactly once (the row was in the table, the linking service had two calls with the same key,
   the log says "Consumed" within a second). A read a moment later was correct. A 1,200-repetition run with detailed diagnostics
   never caught it again. **Mitigation:** a failing verdict is now confirmed with a second independent read, and a
   disagreement between the two reads is printed (`EVIDENCE READS DISAGREED`). A real loss fails both reads (checked with a
   defect put in on purpose). The failure was seen only on the embedded stack (in-memory H2 database), never on real
   PostgreSQL in about 20 CI runs, but that is not proof it cannot happen there.
4. **The crash test's first version did not test a crash.** After `kill -9`, an `INSERT` already waiting at PostgreSQL for a lock
   is not cancelled when the client dies; once the lock was released it completed and saved the record. The test now cancels
   that orphaned statement, as a dropped connection would.
5. **Payload bytes for Kafka's own tool.** The tool reads its payload file as text; the Avro length byte of a 5-letter name
   is `0x0a`, a newline. The test checks the bytes and uses a name of another length.
6. **Failures that were not failures.** Two full local runs failed because I had started the same test run twice and the
   leftover processes were writing to the same Kafka, database and linking stub; one CI run failed because a Testcontainers
   image did not start on the runner (the next run of the same code passed). Neither was a defect of the application.

## What these results prove, and what they do not

**They show that**, on a single Kafka broker, a single PostgreSQL and the Schema Registry, started as plain processes or with
`docker compose`, with the linking service replaced by a stand-in: in each scenario above G1 to G4 held after the failure ended,
and each check can fail (it did, when a defect was put in). The unit and property tests show the offset logic is correct for
the cases generated, including the original defect.

**They do not show that:**

- the guarantees hold on **AWS MSK, with Glue Schema Registry, TLS or SASL, or a replicated multi-broker cluster** (T16, blocked:
  needs the client's configuration and access). Leader changes and `acks` under replication are different failure modes.
- the **real linking service** de-duplicates by `Idempotency-Key`. The stand-in does not; G2 here means "the key is stable", not
  "the real service ignores the repeat". That has to be confirmed with the owners of that service.
- the guarantees hold through a broker outage **longer than 60 s** (the `commitSync` timeout), a handler that runs longer than
  `max.poll.interval.ms` (5 minutes), a full disk, a corrupted record on disk or a clock change: none of these was tested.
- behaviour over **hours or days** (memory, connection leaks, offset-retention expiry); the longest run was minutes.
- more than **one extra consumer**, or crashes at other moments (for example after the save but before the commit; that one is
  covered by redelivery tests, not by killing a process).
- performance on production hardware or with a real linking latency; see [PERFORMANCE.md](PERFORMANCE.md).
- that **0 failures in 50 runs means zero**: the 50-run reports bound the true failure rate below 5.8% (95% confidence), which
  is all they can say. The nightly workflow adds runs over time.

## For the owner to decide

None of these was changed, because each is a design choice and not a bug fix.

1. **Linking service outage.** A linking outage longer than the retries (3 attempts, 200 ms apart) dead-letters good orders,
   the same class of problem as D15. Today it is the designed and tested behaviour for 5xx and timeouts. Options: keep it, or
   treat a prolonged linking outage like a database outage (hold and retry), or retry with a longer backoff before
   dead-lettering.
2. **Dead-letter topic down.** One unhandled record holds back the whole batch (every partition: this is from reading
   `processBatch`; the test shows it for the poison pill's own partition). A record that can never be dead-lettered (for
   example one whose dead-letter copy with headers exceeds the size limit) would hold its partition for ever. Options: a cap
   and a skip with a loud error, or a separate parking topic.
3. **No alert while waiting.** Waiting for the database or the dead-letter topic grows the lag silently. The health endpoint
   reports Kafka and the database, not lag. A lag or "consecutive failed batches" metric would make both visible.
4. **The unexplained evidence flake** (item 3 above): worth another look if it ever appears on real PostgreSQL.

## Reproducing and extending

```bash
# the fast tests, no installation needed
mvn verify

# the same against real services (see REAL-SERVICES.md), including the outage, restart and crash scenarios
docker compose up -d
TEST_KAFKA_BOOTSTRAP=localhost:9092 TEST_SCHEMA_REGISTRY_URL=http://localhost:8081 \
TEST_DB_URL=jdbc:postgresql://localhost:5432/sunkafka TEST_DB_RESET=true TEST_SERVICE_CONTROL=compose \
  mvn verify -Dtest='!KafkaContainerTest,!PostgresMigrationTest'

# repeat a set of tests and get a failure rate with its confidence bound
scripts/repeat-suite.sh 50 'DeliveryGuaranteesTest,RebalanceTest' target/flake-report

# mutation testing of the consumer
mvn -Djacoco.skip=true test-compile org.pitest:pitest-maven:mutationCoverage
```

A nightly run of the failure scenarios is defined in `.github/workflows/nightly-chaos.yml` (the nightly schedule starts once it
is on the default branch; it can also be started by hand).

## Evidence

CI on the head of the branch (`76c190f`): the `real-services` job ran 125 tests (0 failures, 1 skipped: the opt-in throughput
test) on Kafka, Schema Registry and PostgreSQL in Docker, with the outage tests stopping and starting the containers; the
`test` job ran 128 tests (0 failures, 7 skipped: the tests that need real services); the `chaos` job ran the six failure
scenarios (8 test cases) once; `gradle-starter` passed. Per-task evidence, with commits, is in
[ENHANCED-FEATURES-PLAN.md](ENHANCED-FEATURES-PLAN.md); the two repeat-run reports are in `docs/flake-report/`.
