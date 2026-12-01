# karate-kafka-gradle

Starter Gradle project for Karate tests against Kafka and PostgreSQL. It is the Gradle version of the dependencies in
the repository's `pom.xml`, without Spring. See [../docs/GRADLE-MIGRATION.md](../docs/GRADLE-MIGRATION.md) for the
Maven-to-Gradle mapping.

```
karate-kafka-gradle/
  build.gradle                      Karate, Kafka and PostgreSQL dependencies
  settings.gradle
  src/test/java/karate/KarateRunner.java      runs every feature file
  src/test/resources/features/      put .feature files here (empty for now)
```

Run it (needs Java 21; the wrapper downloads Gradle the first time):

```bash
cd karate-kafka-gradle
./gradlew test          # Windows: gradlew.bat test
```

With no feature files the run passes with zero scenarios. Reports: `build/karate-reports/karate-summary.html`.

Kafka and PostgreSQL are not started by this project. Point your features at a running Kafka (default port 9092) and
PostgreSQL (default port 5432), for example the ones from `docker compose up -d` in the repository root.
