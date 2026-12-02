# Moving from Maven to Gradle

The team asked for a Gradle starter project for the Karate tests. It is in
[`karate-kafka-gradle/`](../karate-kafka-gradle/) and works on its own; the main project still builds with Maven
(`pom.xml`). Spring Boot is not needed in either.

## What the starter contains

| Need | Maven (`pom.xml`) | Gradle (`karate-kafka-gradle/build.gradle`) |
|---|---|---|
| Karate | `com.intuit.karate:karate-junit5:1.4.1` (test) | `testImplementation "com.intuit.karate:karate-junit5:1.4.1"` |
| Kafka | `org.apache.kafka:kafka-clients:3.7.1` | `testImplementation "org.apache.kafka:kafka-clients:3.7.1"` |
| PostgreSQL | `org.postgresql:postgresql:42.7.4` (runtime) | `testImplementation "org.postgresql:postgresql:42.7.4"` |
| JUnit 5 launcher | comes with Surefire | `testRuntimeOnly 'org.junit.platform:junit-platform-launcher'` |

Folder layout: `build.gradle`, `settings.gradle`, the Gradle wrapper, `src/test/java/karate/KarateRunner.java` (runs every
feature file) and an empty `src/test/resources/features/` for the feature files. Run it with `./gradlew test` (needs
Java 21). With no feature files the run passes with zero scenarios.

CI runs `./gradlew test` for it in its own job (`gradle-starter`), with a Gradle dependency cache and up to three
attempts, because Maven Central sometimes rejects downloads with "429 Too Many Requests". It was checked by running `gradle test` (Gradle 8.14.3, Java 21) with the empty features folder, and once with a
throwaway feature that loaded a Kafka class and the PostgreSQL driver to confirm both are on the classpath. The throwaway
feature is not in the repository. It was **not** run against a real Kafka or PostgreSQL.

## Every dependency in `pom.xml`, as Gradle

Only the three rows above are in the starter. The rest are listed so the full project can be moved later.

| Maven dependency (version) | Gradle | Used for |
|---|---|---|
| `kafka-clients` 3.7.1 | `implementation` | Kafka producer and consumer |
| `io.confluent:kafka-avro-serializer` 7.6.1 | `implementation` (add `maven { url = uri('https://packages.confluent.io/maven/') }`) | Avro messages and Schema Registry |
| `org.apache.avro:avro` 1.11.3 | `implementation` | Avro; also the code generator (the `avro-maven-plugin` needs a Gradle Avro plugin) |
| `jackson-databind` 2.17.2 | `implementation` (use `platform('com.fasterxml.jackson:jackson-bom:2.17.2')`) | JSON |
| `HikariCP` 5.1.0 | `implementation` | database connection pool |
| `flyway-core`, `flyway-database-postgresql` 10.10.0 | `implementation` | database setup |
| `org.postgresql:postgresql` 42.7.4 | `runtimeOnly` | PostgreSQL driver |
| `slf4j-api` 2.0.16 | `implementation` | logging API |
| `logback-classic` 1.5.8 | `runtimeOnly` | logging |
| `junit-jupiter` 5.10.5, `junit-platform-suite` 1.10.5 | `testImplementation` | JUnit tests, Cucumber suite |
| `assertj-core` 3.25.3, `awaitility` 4.2.2 | `testImplementation` | assertions, waiting |
| `h2` 2.2.224 | `testImplementation` | in-memory database in tests |
| `wiremock-standalone` 3.9.2 | `testImplementation` | fake linking service |
| `testcontainers` (junit-jupiter, kafka, postgresql) 1.21.4 | `testImplementation` | Docker-based tests |
| `cucumber-java`, `cucumber-junit-platform-engine` 7.18.1 | `testImplementation` | Cucumber BDD |
| `karate-junit5` 1.4.1 | `testImplementation` | Karate |
| `kafka_2.13` (+ `test` classifier), `kafka-clients:test`, `kafka-server-common` (+ `test`), `kafka-metadata` 3.7.1 | `testImplementation` (classifier: `"org.apache.kafka:kafka_2.13:3.7.1:test"`) | embedded Kafka broker for tests |
| `commons-compress` 1.27.1 (managed version) | `constraints { implementation('org.apache.commons:commons-compress:1.27.1') }` | fixes a Testcontainers problem |
| `jacoco-maven-plugin` 0.8.12, 80% line gate | `id 'jacoco'` plus `jacocoTestCoverageVerification` | coverage |
| `exec-maven-plugin` | `application` plugin with `mainClass = 'com.sunkafka.App'` | `mvn compile exec:java` |

## Open points

- The embedded Kafka test kit and the Avro code generation are the two parts of the full project that need the most care
  when converting. The starter avoids both: it expects Kafka and PostgreSQL to be running (for example from
  `docker compose up -d`) or the team to add their own test setup.
- Which Gradle version the team standardises on, and whether the Gradle project replaces the Maven one or sits beside it,
  is a team decision.
