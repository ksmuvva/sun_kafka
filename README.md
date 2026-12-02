# Karate_kafka

A proof of concept that uses the **Karate** test framework (Cucumber-style `Given / When / Then` files, running on Java
and JUnit 5) to check a **Kafka producer, a Kafka consumer, and the whole event flow end to end**.

The service under test takes an order, puts it on Kafka as an Avro message, reads it back, and calls a downstream
"linking service". Karate tests it from the outside, the way a real client would. **You do not need to install Kafka,
Docker or a database**: the test starts everything it needs, inside the test run, on your machine.

```
 Karate test ──HTTP──► app: POST /api/orders ──► Kafka "orders" ──► consumer ──► linking service (fake)
      │                                              ▲                │
      └── publishes/reads Kafka directly ────────────┘                └──► "orders.DLT" (dead-letter topic) on failure
```

**What you will do in this README:** run the tests (steps 1 to 3), understand them (4), run one feature (5), make a test
fail on purpose (6), write your own (7), and run everything (8). About 15 minutes.

---

## Before you start

| You need | Version | Check with |
|---|---|---|
| Java (JDK) | **21** | `java -version` |
| Maven | 3.9 or newer | `mvn -version` |
| Git | any | `git --version` |
| Internet, first run only | to download dependencies from Maven Central and `packages.confluent.io` | |

**Not needed for the default run:** Docker, Kafka, a database, or any open port. Everything runs inside one Java process and
uses random ports.

**Docker is needed only** for the optional
[real-services mode](#run-the-same-tests-against-real-kafka-schema-registry-and-postgresql).

**Where it has been tested:** Linux, locally with Java 21 and Maven 3.9, and on GitHub's CI (Ubuntu, Java 21). The macOS and
Windows launcher scripts have not been run on those systems.

### Windows: one-click option (experimental)



1. Get the code: on the GitHub page click **Code, Download ZIP** and extract it (or use step 1 below).
2. Double-click **`run-karate.cmd`** in the extracted folder.

It checks Java 21, Maven 3.9+, Git and internet access, **offers to install anything missing (it asks first)**, runs the
Karate tests, prints **PASS** or **FAIL** with the scenario counts, and opens the report. The same thing in PowerShell:

```powershell
.\scripts\run-karate.ps1                          # check, run all Karate scenarios, open the report
.\scripts\run-karate.ps1 -Feature kafka-consumer  # one feature (or your own, e.g. my-first)
.\scripts\run-karate.ps1 -CheckOnly               # only check the prerequisites
.\scripts\run-karate.ps1 -Everything              # run every test (Karate, Cucumber, JUnit)
```
Other options: `-InstallMissing` (offer installs; the `.cmd` always adds it), `-Yes` (answer yes to installs),
`-NoReport`, `-ShowLog` (full Maven output). Exit code: 0 passed, 1 failed, 2 a required tool is missing. Java and Git are
installed with `winget`; Maven is downloaded as a portable copy (checksum-verified) to `%LOCALAPPDATA%\Karate_kafka\tools`,
no admin rights needed. If PowerShell says scripts are disabled, use `run-karate.cmd`: it relaxes that for one run only.
The full log is saved to `target\karate-run.log`.

### macOS: one-click option (experimental)

> **Tested on Linux only, not yet on a Mac.** The checks, the install logic and the Karate run were exercised on Linux;
> the Mac-specific parts (Homebrew, Apple's Command Line Tools, opening the report) were not. If it misbehaves, the
> manual steps below always work.

1. Get the code: on the GitHub page click **Code, Download ZIP** and unzip it (or use step 1 below).
2. Double-click **`run-karate.command`**. The first time, macOS may refuse to open a downloaded file: right-click it,
   choose **Open**, then **Open** again. (If you see "permission denied", run `chmod +x run-karate.command` once.)

Prefer Terminal? `bash scripts/run-karate.sh` does the same and always works. It checks Java 21, Maven 3.9+, Git and
internet access, **offers to install anything missing (it asks first)**, runs the Karate tests, prints **PASS** or
**FAIL** with the scenario counts, and opens the report:

```bash
bash scripts/run-karate.sh                          # check, run all Karate scenarios, open the report
bash scripts/run-karate.sh --feature kafka-consumer # one feature (or your own, e.g. my-first)
bash scripts/run-karate.sh --check-only             # only check the prerequisites
bash scripts/run-karate.sh --everything             # run every test (Karate, Cucumber, JUnit)
```
Other options: `--install-missing` (offer installs; the `.command` file always adds it), `--yes` (answer yes to installs),
`--no-report`, `--show-log` (full Maven output), `--help`. Exit code: 0 passed, 1 failed, 2 a required tool is missing.
What it can install: Java 21 with Homebrew (`brew install openjdk@21`; if Homebrew is missing it tells you how to get it
from https://brew.sh, it does not install Homebrew for you), Maven as a portable copy (checksum-verified) in
`~/.karate_kafka/tools` with no admin rights, and Git through Apple's Command Line Tools (a window opens; run the script
again when it finishes). The full log is saved to `target/karate-run.log`.

---

## Step 1: Get the code

```bash
git clone https://github.com/ksmuvva/sun_kafka
cd sun_kafka
```

## Step 2: Run the Karate tests

```bash
mvn test -Dtest=KarateTest
```

The first run downloads dependencies and can take several minutes. After that it takes about 40 seconds.

You will see **a lot of log lines** (a Kafka broker starting, the application starting). That is normal, and so are lines
containing `WARN ... failed (attempt 1 of 3), retrying`: that is the consumer retrying a message on purpose.

**It worked if the end of the output contains these lines:**

```
scenarios:  4 | passed:  4 | failed:  0 | time: ...
scenarios:  5 | passed:  5 | failed:  0 | time: ...
...
features:     2 | skipped:    0 | efficiency: ...
scenarios:    9 | passed:     9 | failed: 0
...
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, ...
[INFO] BUILD SUCCESS
```

## Step 3: Open the report

Open this file in a web browser:

```
target/karate-reports/karate-summary.html
```

Click a feature to see every scenario, every step, and each HTTP request and response. `karate-timeline.html` (same
folder) shows when each scenario ran.

## Step 4: Understand what ran

Two feature files in `src/test/resources/karate/`, 9 scenarios:

| Feature | Scenario | What it proves |
|---|---|---|
| `orders-e2e` | An order posted over HTTP is published to Kafka and linked exactly once | **Producer:** the HTTP request becomes an Avro event on the `orders` topic (default currency `USD` applied). **End to end:** the consumer then calls the linking service once, with an idempotency key |
| `orders-e2e` | The service reports healthy | `/actuator/health` shows `UP`, including Kafka and the database |
| `orders-e2e` | Invalid order: negative amount / zero amount / blank customer (3 rows of one table) | The service answers **400** with the reason and **nothing reaches Kafka** |
| `kafka-consumer` | An order published straight to Kafka is linked exactly once | **Consumer:** Karate publishes to Kafka itself, and the consumer calls the linking service once |
| `kafka-consumer` | A temporary linking failure is retried, then dead-lettered | The linking service answers 503: the consumer tries 3 times, then the order lands on `orders.DLT` |
| `kafka-consumer` | A rejected order is dead-lettered without retries | The linking service answers 400: 1 attempt, then `orders.DLT` |
| `kafka-consumer` | A malformed message is dead-lettered and does not block the next order | Garbage bytes go to `orders.DLT`; the order after it is still processed |

How it runs: `KarateTest.java` starts the real application on a random port, with an embedded Kafka broker, an in-memory
Schema Registry and database, and a fake linking service (WireMock). It then runs every feature. The features talk
to the app over HTTP, and to Kafka through a small Java helper (`KafkaSupport.java`), because Karate has no built-in
Kafka support that I found.

## Step 5: Run just one feature

```bash
mvn test -Dtest=KarateTest -Dkarate.options="classpath:karate/kafka-consumer.feature"
```

Expect `features: 1` and `scenarios: 4 | passed: 4 | failed: 0`. Use `classpath:karate/orders-e2e.feature` for the
other one (5 scenarios). Filtering by scenario name with `--name` did **not** work in our setup; pick a feature file.

## Step 6: Make a test fail on purpose

A test you have never seen fail is a test you cannot trust. Break one:

1. Open `src/test/resources/karate/kafka-consumer.feature`.
2. In the first scenario, change `amount: 10.5` to `amount: 99` (it is on the `match calls[0].body contains` line).
3. Run it again:
   ```bash
   mvn test -Dtest=KarateTest -Dkarate.options="classpath:karate/kafka-consumer.feature"
   ```
4. Expect `scenarios: 4 | passed: 3 | failed: 1` and `BUILD FAILURE`, with a message like:
   ```
   match failed: CONTAINS
     $ | actual does not contain expected | ... expected has un-matched keys - [amount]
     {"orderId":"karate-...","customer":"bob","amount":10.5,"currency":"USD"}
   ```
   Karate prints the **actual** event (`"amount":10.5`) next to what you expected.
5. Undo your change:
   ```bash
   git checkout -- src/test/resources/karate/kafka-consumer.feature
   ```
   (Downloaded the ZIP, so no Git? Change `amount: 99` back to `amount: 10.5` by hand.)

## Step 7: Write your own scenario

1. Create `src/test/resources/karate/my-first.feature` with this content:
   ```gherkin
   Feature: My first scenario

     Background:
       * def Kafka = Java.type('com.sunkafka.karate.KafkaSupport')
       * def Linking = Java.type('com.sunkafka.support.LinkingStub')
       * eval Linking.reset()
       * url baseUrl

     Scenario: A large order is accepted, published to Kafka and linked once
       * def id = 'my-first-' + java.util.UUID.randomUUID()
       Given path 'api/orders'
       And request { orderId: '#(id)', customer: 'me', amount: 1234.5 }
       When method post
       Then status 202
       * def calls = Kafka.awaitLinkingCalls(id, 1, 15)
       * match calls == '#[1]'
       * match calls[0].body.amount == 1234.5
   ```
2. Run only your file:
   ```bash
   mvn test -Dtest=KarateTest -Dkarate.options="classpath:karate/my-first.feature"
   ```
3. Expect `features: 1` and `scenarios: 1 | passed: 1 | failed: 0`.

What the lines do: the `Background` loads the two helpers, resets the fake linking service and sets the app's address
(`baseUrl`). The `Given ... Then status 202` lines are a normal HTTP call. `Kafka.awaitLinkingCalls(id, 1, 15)` waits up
to 15 seconds for 1 call to reach the linking service and returns it, and the two `match` lines check it.

Things to try next (change, run, observe):
- Change `status 202` to `status 200` and watch it fail.
- Add `* eval Linking.failWith(id, 503)` before `Given path` and change the expected calls to 3: the order is now retried.
- Post `amount: -1` and expect `status 400`.

## Step 8: Run everything

```bash
mvn test
```

Expect `Tests run: 53, Failures: 0, Errors: 0, Skipped: 3` and `BUILD SUCCESS` (about a minute). The 3 skipped tests need
Docker (real Kafka and Postgres containers) and skip themselves without it.

This also runs the repository's **Cucumber** suite, which tests the same behaviour from the inside, with a Java step
definition for every phrase. To run only that: `mvn test -Dtest=CucumberTest` (14 scenarios, report at
`target/cucumber-reports/report.html`). Karate is Cucumber-style but has its own engine; the two are kept side by side so
you can compare them. See the guide below.

---

## Cheat sheet

Helpers available inside any feature (put the `Background` from step 7 at the top):

| Call | What it does |
|---|---|
| `Kafka.publish(orderId, customer, amount, currency)` | Publish an Avro order to Kafka (`currency` may be `null`) |
| `Kafka.publishRaw(key, text)` | Publish a message that is not valid Avro |
| `Kafka.readEvents('orders', key, seconds)` | Read the events on a topic for one key |
| `Kafka.awaitLinkingCalls(orderId, count, seconds)` | Wait for calls to the linking service, then list them |
| `Kafka.awaitDeadLetters(text, count, seconds)` | Wait for records on the dead-letter topic |
| `Linking.failWith(id, 503)` | Make the linking service answer 503 for that order |
| `Linking.failThenSucceed(id, 503, 1)` | Fail once, then succeed |
| `Linking.delay(id, 1500)` | Answer after 1.5 seconds (test timeout is 0.5 s) |
| `Linking.reset()` | Everything succeeds again |

## Troubleshooting

| Problem | Fix |
|---|---|
| `"baseUrl" is not defined` | `karate-config.js` must sit in `src/test/resources/` (not in the `karate/` folder) |
| `release version 21 not supported` or similar | Your JDK is older than 21. Install JDK 21 and check `java -version` |
| Cannot download dependencies (mentions `packages.confluent.io`) | Your network blocks that site. The Avro serializer is only published there |
| Lots of `ERROR` lines but `BUILD SUCCESS` | Normal: deliberate retries. Trust the last lines (step 2) |
| `--name` runs more scenarios than expected | Known: select by feature file instead (step 5) |
| A scenario fails only sometimes | Run it again and open the report. Scenarios must not run in parallel (they share one fake linking service) |

## What the application is built with (no Spring)

The application under test is **plain Java 21 with Maven; it does not use Spring or Spring Boot** (removed in PR #20,
decision D10 in [docs/DECISIONS.md](docs/DECISIONS.md)). `pom.xml` lists the libraries directly:

| Job | Library |
|---|---|
| Kafka producer and consumer | `kafka-clients` (retries and the dead-letter topic are in `ConsumerRunner`) |
| Avro messages and Schema Registry | Confluent `kafka-avro-serializer` |
| HTTP endpoints | the JDK's built-in `HttpServer` |
| Linking service calls | the JDK's `HttpClient` |
| Database | HikariCP + Flyway + JDBC (Postgres; H2 in tests) |
| Tests | an in-process Kafka broker from Kafka's own test kit, JUnit 5, Cucumber, Karate, WireMock |

Settings come from environment variables (`KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL`, `LINKING_BASE_URL`, `DB_URL`,
`DB_USERNAME`, `DB_PASSWORD`, `HTTP_PORT`, ...; see [docs/PROJECT-OVERVIEW.md](docs/PROJECT-OVERVIEW.md)). To run the
application against local services: `docker compose up -d`, then `mvn compile exec:java`. The tests above never need
this: they start everything themselves. (Running the app this way against real Kafka has not been verified yet.)

## Run the same tests against real Kafka, Schema Registry and PostgreSQL

By default every test uses stand-ins inside one Java process: an embedded Kafka, an in-memory Schema Registry and an
in-memory database. This section runs the **same tests** (JUnit, Cucumber and Karate) against **real Apache Kafka,
Confluent Schema Registry and PostgreSQL** instead, with the three services running in Docker.

The tests still run as a normal Java process on your machine. Only the three services run in Docker, and the tests reach
them on `localhost`. So the tests and Docker must be on the same machine.

### What you need in addition

| You need | Check with |
|---|---|
| Docker (Docker Desktop, or Docker Engine with the compose plugin), running | `docker compose version` and `docker info` |
| Free ports **9092** (Kafka), **8081** (Schema Registry), **5432** (PostgreSQL) | stop any other Kafka or PostgreSQL first |
| Internet, first time only | Docker downloads three images (a few hundred MB each) |

Podman should work with `podman compose` instead of `docker compose`, but that was not tried.

### Step 1: Start the three services

From the repository root:

```bash
docker compose up -d
```

This starts `apache/kafka:3.8.0`, `confluentinc/cp-schema-registry:7.6.1` and `postgres:16-alpine` (see
[docker-compose.yml](docker-compose.yml)). The PostgreSQL database, user and password are all `sunkafka`.

### Step 2: Check they are ready

Kafka and the registry usually need under a minute. Wait for these two to answer:

```bash
curl -s http://localhost:8081/subjects
# prints []    (the registry is up, which also means Kafka is up inside Docker)

docker exec sun-postgres pg_isready -U sunkafka -d sunkafka
# prints "accepting connections"
```

If `curl` prints nothing, wait a little and try again. `docker compose ps` shows the three containers, and
`docker compose logs schema-registry` shows why one is not coming up.

### Step 3: Run the tests against them

Three variables tell the tests to use the real services. Set all of them, or none.

**macOS / Linux (bash or zsh):**

```bash
export TEST_KAFKA_BOOTSTRAP=localhost:9092
export TEST_SCHEMA_REGISTRY_URL=http://localhost:8081
export TEST_DB_URL=jdbc:postgresql://localhost:5432/sunkafka
export TEST_DB_RESET=true
mvn verify
```

**Windows PowerShell:**

```powershell
$env:TEST_KAFKA_BOOTSTRAP = "localhost:9092"
$env:TEST_SCHEMA_REGISTRY_URL = "http://localhost:8081"
$env:TEST_DB_URL = "jdbc:postgresql://localhost:5432/sunkafka"
$env:TEST_DB_RESET = "true"
mvn verify
```

(In the Windows `cmd` prompt use `set NAME=value`. The Windows commands were not run on Windows.) The variables:

| Variable | Meaning | Default |
|---|---|---|
| `TEST_KAFKA_BOOTSTRAP` | where Kafka is | required |
| `TEST_SCHEMA_REGISTRY_URL` | where the Schema Registry is | required |
| `TEST_DB_URL` | JDBC address of PostgreSQL | required |
| `TEST_DB_USER`, `TEST_DB_PASSWORD` | database login | `sunkafka` / `sunkafka` (the values in `docker-compose.yml`) |
| `TEST_DB_RESET` | `true` empties the `processed_message` table before the run | off |

**About `TEST_DB_RESET=true`:** the application remembers every record it has processed, by topic, partition and offset.
If the database outlives its Kafka (for example you restarted Kafka but kept the database), new records can look
"already processed" and be skipped, and tests fail in confusing ways. Reset keeps them in step. **Never use it on a database
whose contents matter.**

To run only the Karate scenarios in this mode, set the same variables and run `mvn test -Dtest=KarateTest` (Karate ran
in this mode as part of the full run; running it alone was not tried). The launcher scripts (`scripts/run-karate.sh`
and `.ps1`) start Maven from your shell, so they should pick the variables up too; that was not tried either.

**It worked if** the end of the output shows `BUILD SUCCESS`, and the Karate summary says
`scenarios: 9 | passed: 9 | failed: 0`. The two Docker-based tests (`KafkaContainerTest`, `PostgresMigrationTest`) start their own
containers and run as part of `mvn verify` when Docker is available.

### Step 4: Confirm the real services were used

These read the services directly after the run (the same checks CI makes):

```bash
docker exec sun-postgres psql -U sunkafka -d sunkafka -tAc "select count(*) from processed_message"
# a number above 0: records the application processed

curl -s http://localhost:8081/subjects
# ["orders-value"]: the schema the application registered

docker exec sun-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
# orders:0:<n>  orders:1:<n>  orders:2:<n>: messages on the real topic
```

### Step 5: Stop the services

```bash
docker compose down        # stops them, keeps their data
docker compose down -v     # stops them and deletes their data (a clean slate for the next run)
```

Without `-v`, the next run starts with the old topics and rows. That works, because the tests use unique ids, but the data
keeps growing.

### Problems

| Problem | Fix |
|---|---|
| `Cannot connect to the Docker daemon` | Docker is not running. Start Docker Desktop (or the Docker service) |
| `port is already allocated` or `address already in use` | Something else uses 9092, 8081 or 5432. Stop it, or stop your local Kafka and PostgreSQL |
| `To test against real services set TEST_KAFKA_BOOTSTRAP, TEST_SCHEMA_REGISTRY_URL and TEST_DB_URL together` | You set only some of the variables. Set all three, or unset them all to use the stand-ins |
| `curl` in step 2 never answers | `docker compose logs schema-registry kafka`. Often Kafka is still starting: wait and retry |
| Tests fail in confusing ways, or records seem to be skipped | The database and Kafka are out of step. Use `TEST_DB_RESET=true`, or `docker compose down -v` and start again |
| Connection refused to `localhost:9092` although Docker is running | The tests and Docker must be on the same machine: Kafka tells clients to connect to `localhost:9092` |

### What this does and does not show

- CI runs exactly this on every push (job `real-services` in `.github/workflows/ci.yml`), using these same containers.
- It also ran against plain (non-Docker) Apache Kafka 3.7.1, Schema Registry 7.6.1 and PostgreSQL 16.15 in a sandbox.
- It does **not** cover a multi-broker Kafka, TLS or SASL security, or AWS services (MSK, Glue Schema Registry, RDS).

More detail and results: [docs/REAL-SERVICES.md](docs/REAL-SERVICES.md).

## Questions that came up in the demo

**Where does the code run? Is it Docker?** On the machine that runs the command, in one Java process, with no Docker.
`mvn test` (and the launcher scripts) start an embedded Kafka broker on a random free port, an in-memory Schema
Registry and database, a fake linking service and the application, all inside that process. Port **9092** is the default
for a *separate* Kafka, such as the one `docker compose up -d` starts; the tests do not use it. Docker is used only
by the two optional Testcontainers tests (real Kafka and Postgres) and by CI.

**Is the Kafka consumer created once?** Yes. The application's consumer (`ConsumerRunner`) is created once at startup
and reads in the background on its own thread (`order-consumer`), handing each record to `OrderConsumer`; it is not
created per event. The Karate helper (`KafkaSupport`) used to create a producer for every published event and a consumer
for every read; it now creates one producer and one background reader (`karate-kafka-reader`) at the start of the run and
reuses them (`KafkaSupportTest` checks this).

**Gradle instead of Maven?** A starter Gradle project with the Karate, Kafka and PostgreSQL dependencies and an
empty `features` folder is in [karate-kafka-gradle/](karate-kafka-gradle/); the Maven-to-Gradle mapping is in
[docs/GRADLE-MIGRATION.md](docs/GRADLE-MIGRATION.md).

## Limits of this proof of concept

- Runs on an **embedded** Kafka broker and in-memory registry and database. It has not been run through Karate against
  real Kafka or a deployed environment (the repo's Docker-based JUnit tests cover real Kafka in CI).
- Proving that something was *not* published means waiting out a short window (2 seconds), so those scenarios are slower.
- Karate's Kafka access is hand-written (`KafkaSupport.java`), which is the main cost of choosing Karate here.



| Document | What it covers |
|---|---|
| [docs/KARATE-GUIDE.md](docs/KARATE-GUIDE.md) | Writing scenarios, every helper in detail, Karate versus Cucumber |
| [docs/KARATE-POC-RESULTS.md](docs/KARATE-POC-RESULTS.md) | Measured results: timings, repeated runs, deliberate-breakage checks, findings |
| [docs/PROJECT-OVERVIEW.md](docs/PROJECT-OVERVIEW.md) | The application being tested and every other test layer (JUnit, Cucumber, Docker) |
| [docs/REAL-SERVICES.md](docs/REAL-SERVICES.md) | Running the tests against real Kafka, Schema Registry and PostgreSQL, with results |
| [docs/GRADLE-MIGRATION.md](docs/GRADLE-MIGRATION.md) | Moving from Maven to Gradle, with a starter project |
| [docs/DELIVERY-GUARANTEES-FINDINGS.md](docs/DELIVERY-GUARANTEES-FINDINGS.md) | Do the four delivery guarantees hold when services fail? What was tested, found, proved and left open; with [PERFORMANCE.md](docs/PERFORMANCE.md) and the [plan](docs/ENHANCED-FEATURES-PLAN.md) |
| [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md), [docs/DECISIONS.md](docs/DECISIONS.md) | Requirement status and design decisions |
