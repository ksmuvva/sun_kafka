# Enhanced features: delivery guarantees under failure, on real Kafka and PostgreSQL

Everything in this plan is built on the branch `enhanced-features` and merged into `main` **once, when all of it is done**
(see "Definition of done"). Tick a box only when its "done when" line is true and shown by a test or a log.

## The question

Does the order consumer keep these four guarantees when things fail, against a real Apache Kafka, Confluent Schema
Registry and PostgreSQL?

| # | Guarantee | What would show it broken |
|---|---|---|
| G1 | **No record lost** | an order was produced, and is neither linked (processed) nor on `orders.DLT` |
| G2 | **No order linked twice with different keys** | the linking service saw the same order with two different `Idempotency-Key` values (a repeat with the same key is allowed: delivery is at least once) |
| G3 | **Order preserved within a partition** | records of one partition were handled out of offset order |
| G4 | **Dead-letter topic holds exactly the unprocessable ones** | a good order on `orders.DLT`, or a bad one missing from it |

This is about going **deeper** on that one question, not adding features. Most real defects found so far were failure-path
defects (the offset commit bug in #20, the shutdown failure in CI), which is why the plan is about failure.

## Principles

- Start from raw state, not from our own test output: the brokers' committed and end offsets, the PostgreSQL rows, the
  registry's stored schemas, raw CI logs.
- A check is only trusted if it can be shown to fail: mutation testing and deliberate breakage, not just a green run.
- Report rates, not single runs: the failure rate over many runs.
- If a tool is not available in an environment (for example Docker in the build sandbox), say so; do not quietly use a
  weaker check.
- Findings that need a behaviour change in the application are fixed on this branch too, each with a test, and written up.

## Tasks

Effort is a size, not a time: **Low**, **Medium**, **High**. "Needs" lists tasks that must be finished first.

### Milestone 1: foundations
- [x] **T1 Delivery checker** (Medium). New test class `DeliveryLedger` that records produced ids, consumed ids, linking calls
  with their idempotency keys, dead-letter contents and order, then checks G1 to G4 against the committed offsets and the
  PostgreSQL rows. *Done when:* it passes on the normal suite against real services, and fails (with a readable message)
  for each guarantee when I break that guarantee on purpose.
  *Evidence:* `DeliveryRulesTest` (15 tests, each breaks one guarantee and checks only that one is reported);
  `DeliveryGuaranteesTest` passes on embedded and on real services; two defects put into the application on purpose
  (records silently dropped; dead-letter publishing doing nothing) were both caught with readable messages.
- [x] **T2 Raw state report** (Low). A script that, after a run, saves committed offsets, end offsets per partition, the
  `processed_message` rows and the registry subjects into a report. *Done when:* the report is produced for a real run
  and attached to CI. *Evidence:* `scripts/real-state.sh` (docker mode for the compose containers, local mode for plain
  processes) writes `target/raw-view/`; CI runs it in the `real-services` job and uploads the folder.
- [x] **T11 Independent second reader** (Low). Read the topics with Kafka's own command-line tools, as a reference that does
  not use our code. *Done when:* the checker's view of `orders` and `orders.DLT` equals that reader's view.
  *Evidence:* on real Kafka, `kafka-console-consumer` and the test run saw the same 92 records (80 on `orders`, 12 on
  `orders.DLT`); removing one record from the test-side view makes the script report DIFFERENT and exit 1.

### Milestone 2: proving the logic and the tests
- [x] **T9 Property-based tests of the offset logic** (Medium). Add the jqwik library; random batches over several partitions
  with random failure points, extending `ConsumerRunnerOffsetsTest`. *Done when:* thousands of generated cases pass, and
  the old defect from #20 is rediscovered when I put it back.
  *Evidence:* `ConsumerRunnerOffsetsPropertyTest` runs 400 random batches (1 to 4 partitions, 0 to 8 records, random
  start offsets, the dead-letter topic failing after a random number of sends, then recovery and redelivery) and checks five
  rules. With the #20 defect put back it fails, and jqwik shrinks the failing case ("Shrunk Sample (2 steps)").
- [x] **T10 Mutation testing** (Medium). Add the PIT plugin, limited to the consumer classes and the fast unit-level tests.
  *Done when:* the surviving mutants are listed and each is either killed by a new test or explained.
  *Evidence:* run with `mvn -Djacoco.skip=true test-compile org.pitest:pitest-maven:mutationCoverage` (report in
  `target/pit-reports/`), scope `ConsumerRunner` and the fast unit tests only. First run: 48 mutants, 13 killed (27%), 24 in
  code no fast test reached. After `ConsumerRunnerBehaviourTest` (18 tests): **46 of 48 killed (96%)**. It found two real
  gaps, now covered: a valid order whose dead-letter publish fails was not tested as "not committed", and the pause after a
  poll error was unobserved. It also found a wrong comment (`InvalidOrderException` said "retried"; it is not), now fixed.
  The two survivors are explained, not killed:
  - line 106 (`if (!running) return` when the consumer is woken up) and line 219 (`consumer.wakeup()` in `close()`): both
    only make shutdown faster for a real consumer that is blocked in a 200 ms poll. Kafka's `MockConsumer` never blocks, so
    the mutants change nothing a test can see. Not covered by any assertion on a real consumer.

### Milestone 3: controlling the real services
- [x] **T3 Service control** (High). A small interface that stops and starts Kafka and PostgreSQL from a test, with two
  backends: plain processes (the build sandbox, which has no Docker daemon) and `docker compose stop/start` (CI).
  *Done when:* one test stops and restarts each service on both backends.
  *Evidence:* opt-in `TEST_SERVICE_CONTROL=compose|commands`; `ServiceOutageTest` stops and restarts Kafka, then PostgreSQL,
  checks health DOWN then UP and the delivery guarantees afterwards. Commands backend (plain processes, sandbox): passes
  (Kafka outage 9.5 s, PostgreSQL 37.8 s); a no-op stop command makes it fail; without the variable it is skipped. Compose
  backend: passes in the CI `real-services` job (2 tests, 0 skipped, 45 s). Observation for T5: PostgreSQL took about 37 s
  to be healthy again in the sandbox.

### Milestone 4: failure scenarios on real services
- [x] **T7 Second consumer forces a rebalance** (Medium). Start a second application in the same consumer group during a
  run. The consumer has no rebalance handling today, so this is likely to find something. *Needs:* T1.
  *Evidence:* `RebalanceTest` produces 60 orders over 3 partitions while a second application instance in the same group joins
  (after 15) and leaves (after 40), so partitions change hands twice; all four guarantees hold. Passes 3 of 3 runs on the
  embedded stack and 3 of 3 on real Kafka, Schema Registry and PostgreSQL, and asserts the newcomer really handled orders.
  With a defect put in on purpose (committing one offset too far) it fails with readable G1 and G3 messages. **Result: no
  defect found.** Limits: graceful join and leave only, a fast handler (no handler that outlives `max.poll.interval.ms`),
  3 partitions, one extra instance; a crashed instance is T8.
- [x] **T4 Broker restart mid-batch** (Medium). Stop and start Kafka while orders flow. *Needs:* T1, T3.
  *Evidence:* `BrokerRestartTest` queues 30 orders (each takes 300 ms to link), stops Kafka once at least 6 are linked and
  the backlog is not finished, keeps it down 8 s, starts it, waits for health UP, then produces 5 more. All four guarantees
  hold for all 35 orders. 3 of 3 runs pass on real Kafka and PostgreSQL (plain processes); skipped without
  `TEST_SERVICE_CONTROL`; fails with a readable G1 message when the offset-commit defect is put in. **Result: no defect
  found.** Observed: no redelivery happened, because `commitSync` waits for the broker (up to `default.api.timeout.ms`,
  60 s) instead of failing, so an outage shorter than that is absorbed. An outage longer than that is not covered. Also
  passes on the compose backend in the CI `real-services` job (14.6 s, not skipped).
- [x] **T5 PostgreSQL down for a few seconds** (Medium to investigate, High if behaviour must change). Today a database
  error is retried twice, 200 ms apart, and then dead-lettered, so a short outage could dead-letter good orders (breaks
  G4). *Needs:* T1, T3.
  *Evidence:* **a defect was found and fixed.** `DatabaseOutageDeliveryTest` stops PostgreSQL in the middle of a backlog of 24
  good orders. A 10 s outage was absorbed (the connection pool waits up to 30 s). A 150 s outage dead-lettered a good order:
  G4 broken, with the message "is a good order but was dead-lettered". Fix: `ConsumerRunner` treats `PersistenceException` as
  "not handled" (rewind, no commit, read again after the pause), never dead-letters it; two unit tests (red before the fix,
  green after) and decision D15. After the fix both outages pass on real PostgreSQL (plain processes) and on the compose
  backend in CI (2 tests, 182 s, not skipped), with the full suite at 121 tests and 0 failures. Still open, listed for the
  write-up: the same question for the linking service (an outage longer than the retries dead-letters good orders), and no
  alert while the consumer waits for the database.
- [x] **T6 Dead-letter publish fails on a real broker** (High). Needs the dead-letter topic alone to fail (ACLs or a second
  broker). *Needs:* T1, T3.
  *Evidence:* no ACLs or second broker were needed: `DeadLetterTopicFailureTest` gives `orders.DLT` a tiny `max.message.bytes`,
  so the broker rejects every dead letter while `orders` works, and removing the setting is the repair. With a poison pill
  and 15 good orders it checks, while the topic is broken: nothing reached the dead-letter topic, and no good order behind
  the pill in the same partition was linked (G3); after the repair the pill is dead-lettered and all good orders are
  processed (G1, G2, G4 hold). Passes on the embedded broker and on real Kafka in a clean full local run (125 tests, 0
  failures); with a failed dead-letter publish treated as success (defect put in on purpose) it fails because the order
  behind the pill is linked. **Result: no defect found in the behaviour tested.** Open, for the write-up (design questions
  for the owner, not changed here): while the dead-letter topic is down, one unhandled record holds back the whole batch
  (every partition, by reading `processBatch`; the test shows it only for the pill's own partition); and a record that can
  never be dead-lettered (for example one so large that its dead-letter copy with headers exceeds the size limit) would hold
  its partition for ever. Also passes in the CI `real-services` job on the compose backend (10.1 s, not skipped; whole
  job 122 tests, 0 failures, 0 skipped). One earlier CI run failed only on `KafkaContainerTest` (a Testcontainers image
  failed to start on the runner); the next run of the same code was green.
- [x] **T8 Crash between the linking call and saving the record** (High). Needs the consumer as a separate process that can
  be killed at a controlled moment. *Needs:* T1, T3.
  *Evidence:* `CrashRecoveryTest` starts the real application (`com.sunkafka.App`) as a second operating-system process in the
  same consumer group (`ChildConsumer`), picks an order whose key lands on a partition the child owns, holds a PostgreSQL
  `SHARE` lock on `processed_message` so the child links the order but its `INSERT` waits, then `kill -9`s the child. The
  surviving consumer takes the partition over after the session timeout, links the order a second time with the same
  `Idempotency-Key`, and records it: all four guarantees hold. 3 of 3 local runs pass on real Kafka and PostgreSQL, and it
  passes in the CI `real-services` job on the compose backend (52.7 s, not skipped; whole job 123 tests, 0 failures, 0
  skipped). With the idempotency key made different on every attempt (defect put in on purpose) it fails with "linked under
  2 different keys" (G2). **Result: no defect found.** Test-design finding: a killed client's `INSERT` that is already
  waiting for a lock is *not* cancelled by PostgreSQL; once the lock was released it completed and saved the record, so the
  first version of the test did not test a crash at all. The test now terminates that orphaned backend before releasing the
  lock. Limits: one crash point (after the linking call, before the save); a crash after the save but before the offset
  commit is covered by redelivery tests but not by a process kill; needs real services (the database must be reachable from
  the child process).

### Milestone 5: evidence and reporting
- [x] **T12 Repeat the suite N times and report the failure rate** (Low for a script, Medium as a CI workflow). *Done when:*
  a report of at least 50 runs exists.
  *Evidence:* `scripts/repeat-suite.sh` repeats a set of tests and reports the failure rate with an exact 95% upper bound
  (checked by putting a defect back: it names the failing tests). Two reports of 50 runs each, same machine, same embedded
  stack, 57 to 58 test cases per run (consumer unit and property tests, delivery guarantees, rebalance, dead-letter topic
  failure, linking service, dead-letter and messaging tests), are in `docs/flake-report/`:
  - **before the fixes** (`baseline-before-fixes.md`): 3 of 50 runs failed, 6.0% observed, upper bound 14.8%. Two failures
    were `RebalanceTest` (my assertion that the newcomer had handled orders was checked after a fixed 3.75 s window; now it
    keeps producing until the newcomer has handled 3 orders). One was `DeliveryGuaranteesTest` reporting an order as lost.
  - **after the fixes** (`after-fixes.md`): 0 of 50 failed, upper bound 5.8%.
  The repeat found, beyond that: a **checker defect** (G3 ordered link calls by millisecond timestamp, so calls in the same
  millisecond gave false "out of order" failures: 38 of 500 repetitions of the mixed workload in one JVM; now ordered by
  position in the stub's journal, with `LinkingStubTest`), and an **unexplained evidence flake**: about 4 in 2,250 executions
  of the mixed workload reported an order as lost although its row was in the table and the application had processed it
  once (read a moment later, the evidence was correct). Cause not found after a 1,200-repetition run with detailed
  diagnostics that never caught it; mitigated by confirming a failing verdict with a second read and printing when the
  reads disagree (a real loss still fails both: checked with a defect put in on purpose). Limits: sequential runs on one
  machine, embedded Kafka and in-memory database only; 0 failures in 50 runs bounds the true rate below 5.8% (95%), it does
  not show it is zero. The runs against real services are the ones in CI and the nightly workflow.
- [x] **T13 Throughput and lag baseline** (Low to Medium). Kafka's `kafka-producer-perf-test.sh`, then record consumer lag.
  *Evidence:* `ThroughputBaselineTest` (opt-in via `PERF_CMD`) runs Kafka's own `ProducerPerformance` as a separate process to
  send 20,000 valid Avro orders, samples the consumer lag every 250 ms, and checks nothing was lost under load. 3 runs on real
  Kafka, Schema Registry and PostgreSQL: end-to-end drain rate 461, 510 and 404 records/s (median about 460), producer about
  26,000 to 38,000 records/s, peak lag 20,000 (the whole burst), nothing lost. With the offset-commit defect put in on purpose
  the test fails. Results, method and limits (one machine, a stand-in linking service answering in about 1 ms, 3 partitions,
  one consumer, a burst and not steady load) are in `docs/PERFORMANCE.md`. Not in CI: it needs Kafka's tool.
- [x] **T14 Nightly chaos run in CI** (Medium). A separate workflow, kept apart from the fast per-push checks. *Needs:* T3 to T8.
  *Evidence:* `.github/workflows/nightly-chaos.yml` repeats the six failure scenarios (service outages, broker restart,
  database outage, rebalance, dead-letter topic failure, process crash; 8 test cases) on the compose backend, using
  `scripts/repeat-suite.sh`, and uploads the report. Triggers: nightly, manual dispatch with the number of repeats, and on a
  pull request that changes the workflow or the script. Its first run, on this pull request, passed: 1 run, 8 test cases,
  321 s, report produced. Limit: the nightly *schedule* only fires once the workflow is on the default branch, so the
  scheduled trigger itself is not shown until after the merge; the manual and pull-request triggers are.
- [x] **T15 Findings write-up** (Low to Medium). What was tested, what was found, what each result proves and does not
  prove; decision records for any behaviour change. *Needs:* everything above.
  *Evidence:* `docs/DELIVERY-GUARANTEES-FINDINGS.md`: the question and the four guarantees, how each was checked, results by
  scenario, the one application defect (D15), the defects found in the tests and the checker (including the evidence flake
  that is still unexplained), what the results prove and what they do not, four questions for the owner, how to reproduce,
  and the CI evidence. Linked from the README.

### Blocked
- **T16 Match the client's real setup** (AWS MSK, Glue Schema Registry, TLS or SASL, three-broker replication). Needs their
  configuration and access; it cannot be done from the build environment. It is recorded here so that "tested" is never read
  as covering it.

## Order

M1, then M2, then M3, then M4 (T7 first, because it needs no service control), then M5. Within a milestone, small tasks
first. After each milestone: run the full suite on the branch (embedded and real-services), push, and let CI run.

## Definition of done (merge condition)

Merge into `main` only when **all** of these hold, and only after the owner says so:
1. Every task above is ticked, except T16 which stays recorded as blocked.
2. CI is green on the branch head, including the `real-services` job, and any new CI job has run at least once there.
3. The delivery checker, the property-based tests and the mutation report exist and are described in
   `docs/` (T15), with limits stated.
4. Any defect found is either fixed with a test on this branch, or listed in the write-up as open.
5. No new test is skipped or disabled to get green.

## Not covered by this plan

Multi-broker clusters beyond what T6 needs, security (TLS or SASL), AWS services, and the Windows and macOS launcher
scripts.
