# Event Stress Tester (JMeter-para-eventos) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Spring Boot (Java 11) service that replicates JMeter's
Ultimate Thread Group + Aggregate Report for sending JSON events to a Kafka
topic (Azure Event Hub in production), controlled via REST, coordinated
across multiple pods through Redis, with a local docker-compose stack
(Kafka, Redis, Prometheus, Grafana) for development and validation.

**Architecture:** A `TestController` accepts a `TestPlan` and atomically
claims a cluster-wide Redis lock (one active test at a time). Each pod that
joins runs the full plan independently with a shared `KafkaTemplate`,
scheduling real platform threads per `ScheduleStage` against a shared
`startedAt`. Each pod accumulates metrics (raw counters + HDRHistogram) in
memory and flushes snapshots to Redis periodically; `ReportAggregator`
merges them across pods for `GET /api/tests/{id}`. A heartbeat/watchdog
scheduler handles pod discovery, join-cap enforcement, and releasing the
lock if every pod disconnects.

**Tech Stack:** Java 11, Spring Boot 2.7.18, Maven, spring-kafka,
spring-boot-starter-data-redis (Lettuce), spring-boot-starter-actuator +
micrometer-registry-prometheus, HdrHistogram, spring-boot-starter-validation,
Testcontainers (Kafka + Redis) for integration tests, Docker/docker-compose,
Prometheus, Grafana, kafka-exporter.

**Spec:** `docs/superpowers/specs/2026-12-04-event-stress-tester-design.md`

## Global Constraints

- Java 11 only; no Virtual Threads — concurrency uses real platform threads
  via `ExecutorService`.
- Spring Boot 2.7.x (last line supporting Java 11).
- One `KafkaProducer` (via a single shared `KafkaTemplate`) per pod — never
  one per thread.
- A send failure never stops a thread, group, or test — only increments the
  error counter for that label.
- No templating in `event.payload` or `event.key` — sent literally.
- No pacing/think-time field anywhere — load is controlled only by thread
  count.
- Default Kafka send key is `null` (sticky partitioning); `event.key` is
  optional and literal if set.
- Only one test may be `RUNNING`/`PENDING`/`CANCELLING` cluster-wide at a
  time (`stress:test:active` lock).
- `maxThreadsPerPod` default 200; exceeding it must not create extra
  threads — it must add a warning string to the report instead.
- `TestPlan.groups` max 50 items; each group's `schedule` max 20 rows.
- `event.payload` max size 1 MiB (configurable).
- `event.name` must match `^[a-zA-Z0-9_-]+$`.
- All Redis keys for a test get `EXPIRE` (default 1h) once the test reaches
  a terminal status (`COMPLETED`, `STOPPED`, `FORCE_STOPPED`, `FAILED`).
- No test-history feature, no authentication on the control API (internal
  cluster use only — documented, not enforced in code).
- `GET /api/tests/{id}/storage` must never expose credentials (none live in
  Redis for this app by construction — credentials are Spring config only).

## Review Focus

- A `POST /api/tests` with `groups` empty, or a `schedule` row with
  `startThreadsCount: 0` or negative values — must be rejected by
  validation (400), not silently accepted as a no-op test.
- A second `POST /api/tests` arriving while one is already
  `RUNNING`/`CANCELLING` — must get 409 with the current test's info, never
  start a second run or corrupt the first one's state.
- A Kafka send that throws (e.g., broker unreachable) mid-test — must
  increment the label's error counter and the thread must keep looping, not
  crash the thread or propagate an exception that kills the scheduler.
- A pod that stops heartbeating mid-test (killed, network partition) — its
  entries must flip to `DISCONNECTED` within the heartbeat timeout, make
  `reportComplete=false` in `GET`, and (if it was the *only* pod) trigger the
  watchdog to release `stress:test:active` so a new test can start.
- A `TestPlan` whose `schedule` rows would exceed `maxThreadsPerPod` for a
  pod — must cap thread creation at the limit and surface a `warnings[]`
  entry, not silently under-deliver load with no explanation or crash the
  pod by overshooting.

---

## File Structure

```
pom.xml
Dockerfile
docker-compose.yml
docker/prometheus/prometheus.yml
docker/grafana/provisioning/datasources/datasource.yml
docker/grafana/provisioning/dashboards/dashboard.yml
docker/grafana/dashboards/stress-dashboard.json
src/main/resources/application.yml
src/main/resources/scripts/claim_test.lua
src/main/resources/scripts/join_test.lua
src/main/resources/scripts/update_status.lua
src/main/java/com/stresstester/events/StressEventsApplication.java
src/main/java/com/stresstester/events/dto/TestPlan.java
src/main/java/com/stresstester/events/dto/ThreadGroupDef.java
src/main/java/com/stresstester/events/dto/EventDefinition.java
src/main/java/com/stresstester/events/dto/ScheduleStage.java
src/main/java/com/stresstester/events/dto/KafkaProducerSettings.java
src/main/java/com/stresstester/events/dto/TestStatus.java
src/main/java/com/stresstester/events/dto/PodStatus.java
src/main/java/com/stresstester/events/dto/TestPlanStarted.java
src/main/java/com/stresstester/events/dto/ConflictErrorResponse.java
src/main/java/com/stresstester/events/dto/ValidationErrorResponse.java
src/main/java/com/stresstester/events/dto/ControlAck.java
src/main/java/com/stresstester/events/dto/TestReportResponse.java
src/main/java/com/stresstester/events/dto/LabelStats.java
src/main/java/com/stresstester/events/dto/PodInfo.java
src/main/java/com/stresstester/events/validation/TestPlanValidator.java
src/main/java/com/stresstester/events/validation/ValidationException.java
src/main/java/com/stresstester/events/coordination/RedisKeys.java
src/main/java/com/stresstester/events/coordination/PodIdentity.java
src/main/java/com/stresstester/events/coordination/TestCoordinator.java
src/main/java/com/stresstester/events/coordination/HeartbeatScheduler.java
src/main/java/com/stresstester/events/coordination/AlreadyRunningException.java
src/main/java/com/stresstester/events/kafka/EventSender.java
src/main/java/com/stresstester/events/metrics/MetricsAccumulator.java
src/main/java/com/stresstester/events/metrics/LabelSnapshot.java
src/main/java/com/stresstester/events/metrics/MetricsFlushScheduler.java
src/main/java/com/stresstester/events/metrics/MicrometerMetricsPublisher.java
src/main/java/com/stresstester/events/report/ReportAggregator.java
src/main/java/com/stresstester/events/storage/StorageDebugService.java
src/main/java/com/stresstester/events/loadgen/ThreadGroupRunner.java
src/main/java/com/stresstester/events/loadgen/LoadGenerationService.java
src/main/java/com/stresstester/events/web/TestController.java
src/main/java/com/stresstester/events/web/GlobalExceptionHandler.java

src/test/java/com/stresstester/events/validation/TestPlanValidatorTest.java
src/test/java/com/stresstester/events/metrics/MetricsAccumulatorTest.java
src/test/java/com/stresstester/events/loadgen/ThreadGroupRunnerTest.java
src/test/java/com/stresstester/events/coordination/TestCoordinatorIT.java
src/test/java/com/stresstester/events/web/TestControllerIT.java
src/test/resources/application-test.yml
```

---

### Task 1: Project scaffolding

**Files:**
- Create: `pom.xml`
- Create: `src/main/resources/application.yml`
- Create: `src/main/java/com/stresstester/events/StressEventsApplication.java`
- Create: `src/test/resources/application-test.yml`

**Interfaces:**
- Produces: a runnable Spring Boot 2.7.18 / Java 11 app on port `8080`, with
  `spring-kafka`, `spring-boot-starter-data-redis`, `spring-boot-starter-web`,
  `spring-boot-starter-validation`, `spring-boot-starter-actuator`,
  `micrometer-registry-prometheus`, `org.hdrhistogram:HdrHistogram:2.1.12`,
  `org.projectlombok:lombok`, `org.testcontainers:kafka`,
  `org.testcontainers:junit-jupiter`, `org.testcontainers:testcontainers`
  (generic container for Redis), all as Maven dependencies.

- [ ] **Step 1: Write `pom.xml`**

Parent: `spring-boot-starter-parent:2.7.18`. `<java.version>11</java.version>`.
Group `com.stresstester`, artifact `events`. Include the dependencies listed
above plus `spring-boot-maven-plugin` and `maven-surefire-plugin`.

- [ ] **Step 2: Write `application.yml`**

```yaml
server.port: 8080
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    properties:
      security.protocol: ${KAFKA_SECURITY_PROTOCOL:PLAINTEXT}
      sasl.mechanism: ${KAFKA_SASL_MECHANISM:}
      sasl.jaas.config: ${KAFKA_SASL_JAAS_CONFIG:}
  redis:
    host: ${REDIS_HOST:localhost}
    port: ${REDIS_PORT:6379}
management:
  endpoints.web.exposure.include: health,prometheus
stresstester:
  pod-hostname: ${POD_HOSTNAME:${HOSTNAME:unknown}}
  heartbeat-interval-sec: 15
  pod-timeout-sec: 45
  metrics-flush-interval-sec: 5
  redis-expire-after-terminal-sec: 3600
  default-max-pods: 1
  default-max-threads-per-pod: 200
  max-groups: 50
  max-schedule-rows: 20
  max-payload-bytes: 1048576
```

- [ ] **Step 3: Write `StressEventsApplication` with `@SpringBootApplication` and `@EnableScheduling`**

- [ ] **Step 4: Verify it builds and boots**

Run: `mvn -q spring-boot:run` against a reachable Kafka/Redis (or just
`mvn -q compile`) — Expected: `BUILD SUCCESS`.

- [ ] **Step 5: Commit**

```bash
git init
git add pom.xml src/main/resources/application.yml src/main/java/com/stresstester/events/StressEventsApplication.java src/test/resources/application-test.yml
git commit -m "chore: scaffold Spring Boot 2.7/Java 11 project"
```

---

### Task 2: Domain DTOs

**Files:**
- Create: `src/main/java/com/stresstester/events/dto/*.java` (all 13 files
  listed in File Structure)

**Interfaces:**
- Produces:
  - `TestPlan { String testName; String topic; Integer maxPods;
    Integer maxThreadsPerPod; KafkaProducerSettings kafkaProducer;
    List<ThreadGroupDef> groups; }`
  - `ThreadGroupDef { String name; String comments; EventDefinition event;
    List<ScheduleStage> schedule; }`
  - `EventDefinition { String name; String key; Map<String,Object> payload; }`
  - `ScheduleStage { int startThreadsCount; int initialDelay; int startupTime;
    int holdLoadFor; int shutdownTime; }`
  - `KafkaProducerSettings { String acks; Integer lingerMs; Integer batchSize;
    String compressionType; Integer requestTimeoutMs; Integer retries; }`
  - `enum TestStatus { PENDING, RUNNING, CANCELLING, STOPPED, FORCE_STOPPED,
    COMPLETED, FAILED }`
  - `enum PodStatus { RUNNING, COMPLETED, DISCONNECTED }`
  - `TestPlanStarted { UUID testId; String testName; TestStatus status;
    Instant startedAt; int maxPods; String claimedBy; }`
  - `ConflictErrorResponse { String error; String message; CurrentTestInfo currentTest; }`
  - `ValidationErrorResponse { String error; List<Violation> violations; }`
    with `Violation { String field; String message; }`
  - `ControlAck { UUID testId; TestStatus status; }`
  - `TestReportResponse { UUID testId; String testName; TestStatus status;
    Instant startedAt; Instant finishedAt; int maxPods; boolean reportComplete;
    List<String> warnings; List<PodInfo> pods; int activeThreads;
    List<LabelStats> labels; LabelStats total; }`
  - `PodInfo { String hostname; Instant joinedAt; Instant lastHeartbeatAt;
    PodStatus status; }`
  - `LabelStats { String label; long samples; double averageMs; double medianMs;
    double pct90Ms; double pct95Ms; double pct99Ms; double minMs; double maxMs;
    double errorPct; double throughputPerSec; double sentKBPerSec; }`

- [ ] **Step 1: Write all DTOs as plain Lombok `@Data`/`@Builder` classes**

Field names and types exactly as above (matches the design doc's OpenAPI
schema field-for-field). Use `@NotBlank`/`@NotNull`/`@Size`/`@Pattern`/
`@Min` bean-validation annotations on `TestPlan` and nested types per the
Global Constraints (`event.name` pattern, `groups` max size 50, `schedule`
max size 20) so Spring's `@Valid` can do first-pass validation at the
controller boundary; Task 3 adds the checks `@Valid` cannot express
(payload byte size, cross-field rules).

- [ ] **Step 2: Compile**

Run: `mvn -q compile` — Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit**

```bash
git add src/main/java/com/stresstester/events/dto
git commit -m "feat: add TestPlan/TestReport DTOs"
```

---

### Task 3: TestPlan validation

**Files:**
- Create: `src/main/java/com/stresstester/events/validation/TestPlanValidator.java`
- Create: `src/main/java/com/stresstester/events/validation/ValidationException.java`
- Test: `src/test/java/com/stresstester/events/validation/TestPlanValidatorTest.java`

**Interfaces:**
- Consumes: `TestPlan` (Task 2).
- Produces: `TestPlanValidator.validate(TestPlan plan) -> List<Violation>`
  (empty list = valid); `ValidationException(List<Violation>)` for the
  controller to catch and map to a 400.

- [ ] **Step 1: Write failing tests**

```java
@Test
void rejectsEmptyGroups() {
  TestPlan plan = planWith(List.of());
  assertThat(validator.validate(plan))
      .anyMatch(v -> v.getField().equals("groups"));
}

@Test
void rejectsNonPositiveStartThreadsCount() {
  TestPlan plan = planWithScheduleRow(0, 0, 0, 60, 0);
  assertThat(validator.validate(plan))
      .anyMatch(v -> v.getField().contains("startThreadsCount"));
}

@Test
void rejectsPayloadOverMaxSize() {
  TestPlan plan = planWithPayloadBytes(1_048_577);
  assertThat(validator.validate(plan))
      .anyMatch(v -> v.getField().contains("payload"));
}

@Test
void rejectsInvalidEventName() {
  TestPlan plan = planWithEventName("bad name!");
  assertThat(validator.validate(plan))
      .anyMatch(v -> v.getField().contains("event.name"));
}

@Test
void acceptsWellFormedPlan() {
  assertThat(validator.validate(wellFormedPlan())).isEmpty();
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `mvn -q test -Dtest=TestPlanValidatorTest` — Expected: FAIL (class
does not exist).

- [ ] **Step 3: Implement `TestPlanValidator.validate(TestPlan) -> List<Violation>`**

Reads limits from the `stresstester.*` properties bound into a small
`@ConfigurationProperties` record/class (`max-payload-bytes`, `max-groups`,
`max-schedule-rows`). Serializes `payload` with Jackson to measure byte
size. Validates `startThreadsCount > 0`, `holdLoadFor > 0`,
`initialDelay/startupTime/shutdownTime >= 0` per schedule row.

- [ ] **Step 4: Run tests, verify they pass**

Run: `mvn -q test -Dtest=TestPlanValidatorTest` — Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/stresstester/events/validation src/test/java/com/stresstester/events/validation
git commit -m "feat: validate TestPlan against size/shape limits"
```

---

### Task 4: Redis keys, Lua scripts, TestCoordinator

**Files:**
- Create: `src/main/java/com/stresstester/events/coordination/RedisKeys.java`
- Create: `src/main/java/com/stresstester/events/coordination/PodIdentity.java`
- Create: `src/main/java/com/stresstester/events/coordination/TestCoordinator.java`
- Create: `src/main/java/com/stresstester/events/coordination/AlreadyRunningException.java`
- Create: `src/main/resources/scripts/claim_test.lua`
- Create: `src/main/resources/scripts/join_test.lua`
- Create: `src/main/resources/scripts/update_status.lua`
- Test: `src/test/java/com/stresstester/events/coordination/TestCoordinatorIT.java`

**Interfaces:**
- Consumes: `TestPlan` (Task 2), Spring Data Redis `StringRedisTemplate`.
- Produces:
  - `RedisKeys.active()`, `.config(UUID)`, `.meta(UUID)`, `.control(UUID)`,
    `.pods(UUID)`, `.metrics(UUID,String pod,String label)`,
    `.hist(UUID,String pod,String label)` — all `String`.
  - `PodIdentity.hostname() -> String` (reads `stresstester.pod-hostname`).
  - `TestCoordinator.claim(TestPlan plan) -> TestPlanStarted` (throws
    `AlreadyRunningException` carrying the current test's info if one is
    active).
  - `TestCoordinator.tryJoin(UUID testId) -> boolean` (true if this pod
    joined or was already joined; false if no room/test gone).
  - `TestCoordinator.heartbeat(UUID testId)`.
  - `TestCoordinator.currentActiveTestId() -> Optional<UUID>`.
  - `TestCoordinator.requestCancel(UUID testId)` /
    `.requestForceStop(UUID testId)` (write `control`, attempt
    `update_status` transition to `CANCELLING`/`FORCE_STOPPED`).
  - `TestCoordinator.markTerminal(UUID testId, TestStatus status)` (runs
    `update_status.lua` with the priority rule from the design doc, sets
    `finishedAt`, and expires all of that test's keys).

- [ ] **Step 1: Write `claim_test.lua`**

```lua
-- KEYS[1]=active KEYS[2]=config KEYS[3]=meta KEYS[4]=control KEYS[5]=pods
-- ARGV[1]=testId ARGV[2]=configJson ARGV[3]=startedAtIso ARGV[4]=testName
-- ARGV[5]=topic ARGV[6]=maxPods ARGV[7]=podHostname ARGV[8]=podJson
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.call('GET', KEYS[1])
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SET', KEYS[2], ARGV[2])
redis.call('HSET', KEYS[3], 'testName', ARGV[4], 'topic', ARGV[5],
  'maxPods', ARGV[6], 'status', 'RUNNING', 'startedAt', ARGV[3], 'finishedAt', '')
redis.call('SET', KEYS[4], 'RUNNING')
redis.call('HSET', KEYS[5], ARGV[7], ARGV[8])
return false
```

A falsy return means this caller won the claim; a truthy string return is
the already-active `testId` (the Java side maps that to
`AlreadyRunningException`).

- [ ] **Step 2: Write `join_test.lua`**

```lua
-- KEYS[1]=pods KEYS[2]=meta
-- ARGV[1]=maxPods ARGV[2]=podHostname ARGV[3]=podJson
if redis.call('HEXISTS', KEYS[1], ARGV[2]) == 1 then
  redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
  return 1
end
if redis.call('HLEN', KEYS[1]) >= tonumber(ARGV[1]) then
  return 0
end
redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
return 1
```

- [ ] **Step 3: Write `update_status.lua`**

```lua
-- KEYS[1]=meta
-- ARGV[1]=newStatus ARGV[2]=finishedAtIsoOrEmpty
local rank = {PENDING=0, RUNNING=1, CANCELLING=2, STOPPED=3, COMPLETED=3,
              FAILED=4, FORCE_STOPPED=5}
local current = redis.call('HGET', KEYS[1], 'status')
if current == false then return 0 end
if rank[ARGV[1]] == nil or rank[current] == nil then return 0 end
if rank[ARGV[1]] < rank[current] then return 0 end
redis.call('HSET', KEYS[1], 'status', ARGV[1])
if ARGV[2] ~= '' then redis.call('HSET', KEYS[1], 'finishedAt', ARGV[2]) end
return 1
```

(Equal rank for `STOPPED`/`COMPLETED` is intentional: both are terminal
"normal end" states and the first one written wins — `FAILED` and
`FORCE_STOPPED` always outrank them.)

- [ ] **Step 4: Write `TestCoordinatorIT` using Testcontainers Redis**

```java
@Testcontainers
class TestCoordinatorIT {
  @Container static GenericContainer<?> redis =
      new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

  @Test
  void secondClaimWhileRunningReturnsExistingTestId() { /* two coordinators,
    same Redis connection factory, second claim() throws
    AlreadyRunningException carrying the first testId */ }

  @Test
  void joinRespectsMaxPods() { /* maxPods=2: third tryJoin() returns false */ }

  @Test
  void rejoinSameHostnameIsIdempotent() { /* calling tryJoin twice with the
    same hostname does not consume a second slot */ }

  @Test
  void markTerminalNeverDowngradesFromForceStopped() { /* markTerminal(COMPLETED)
    after markTerminal(FORCE_STOPPED) leaves status FORCE_STOPPED */ }
}
```

- [ ] **Step 5: Run tests, verify they fail**

Run: `mvn -q test -Dtest=TestCoordinatorIT` — Expected: FAIL (class does
not exist).

- [ ] **Step 6: Implement `TestCoordinator`**

Loads the three `.lua` files as `RedisScript<String>` /
`RedisScript<Long>` beans, evaluates them via `StringRedisTemplate.execute`.
`claim()` serializes `TestPlan` to JSON (Jackson `ObjectMapper`), builds the
initial pod JSON (`{joinedAt, lastHeartbeatAt, status:"RUNNING"}`), and
converts a truthy Lua return into `AlreadyRunningException`.
`currentActiveTestId()` does a plain `GET` on `RedisKeys.active()`.
`markTerminal()` runs `update_status.lua`, then (on success) iterates the
`pods` hash and issues `EXPIRE` with
`stresstester.redis-expire-after-terminal-sec` on every key for that test,
plus `DEL` on `active` only if `active`'s current value still equals this
`testId` (guard against racing with a key that another claim already
overwrote — use a small CAS Lua or a `WATCH`/`MULTI`).

- [ ] **Step 7: Run tests, verify they pass**

Run: `mvn -q test -Dtest=TestCoordinatorIT` — Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add src/main/java/com/stresstester/events/coordination src/main/resources/scripts src/test/java/com/stresstester/events/coordination
git commit -m "feat: add Redis-backed test coordination (claim/join/status)"
```

---

### Task 5: Heartbeat, pod discovery, watchdog

**Files:**
- Create: `src/main/java/com/stresstester/events/coordination/HeartbeatScheduler.java`

**Interfaces:**
- Consumes: `TestCoordinator` (Task 4), `LoadGenerationService` (Task 10 —
  forward reference; wire via constructor injection, implement the call as
  a no-op stub until Task 10 exists, then revisit once Task 10 lands to
  confirm the real signature matches).
- Produces: `HeartbeatScheduler` with three `@Scheduled` methods:
  - `heartbeatTick()` every `heartbeat-interval-sec`: if this pod is
    joined to the active test, call `TestCoordinator.heartbeat(testId)`
    and update any `DISCONNECTED`→`RUNNING` self-flip.
  - `discoveryTick()` every `heartbeat-interval-sec`: if there's an active
    test this pod hasn't joined, call `TestCoordinator.tryJoin(testId)`
    and, if it returns true, start running that plan via
    `LoadGenerationService.start(testId, plan)`.
  - `watchdogTick()` every `heartbeat-interval-sec`: reads the `pods` hash
    for the active test; if every entry's `lastHeartbeatAt` is older than
    `pod-timeout-sec`, calls
    `TestCoordinator.markTerminal(testId, TestStatus.FAILED)`.

- [ ] **Step 1: Implement the three `@Scheduled` methods**

Mark pod entries `DISCONNECTED` in the `pods` hash when their
`lastHeartbeatAt` exceeds `pod-timeout-sec` (read-detect-write on each
tick, same hash used by `ReportAggregator`).

- [ ] **Step 2: Compile**

Run: `mvn -q compile` — Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit**

```bash
git add src/main/java/com/stresstester/events/coordination/HeartbeatScheduler.java
git commit -m "feat: add pod heartbeat, discovery, and watchdog scheduler"
```

---

### Task 6: Shared Kafka sender

**Files:**
- Create: `src/main/java/com/stresstester/events/kafka/EventSender.java`

**Interfaces:**
- Consumes: Spring-managed `KafkaTemplate<String, String>` (auto-configured
  by `spring-kafka` from `application.yml`'s `spring.kafka.*`), a
  `KafkaProducerSettings` (Task 2, applied once per test via
  `KafkaTemplate.getProducerFactory()` override or a dedicated
  per-test `ProducerFactory` built from the base config + overrides — pick
  whichever keeps one shared producer per pod per running test, not per
  thread).
- Produces: `EventSender.send(String topic, String label, String key,
  String payloadJson, Consumer<SendResult> onComplete)` where
  `SendResult { boolean success; long latencyMs; int payloadBytes; }` is a
  small local record passed to `onComplete` from the Kafka producer's I/O
  thread (never throws — callback always fires, success or failure).

- [ ] **Step 1: Implement `EventSender`**

One `KafkaTemplate` built per started test (from
`TestPlan.kafkaProducer`, falling back to Spring defaults), cached by
`testId`, torn down (`destroy()` on its `ProducerFactory`) when the test
reaches a terminal status. `send()` records `System.nanoTime()` before
calling `kafkaTemplate.send(...)`, attaches a callback that computes
elapsed time and calls `onComplete` with a `SendResult` reflecting success
or the caught exception — never lets the exception propagate to the
caller's thread.

- [ ] **Step 2: Compile**

Run: `mvn -q compile` — Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit**

```bash
git add src/main/java/com/stresstester/events/kafka/EventSender.java
git commit -m "feat: add shared per-pod Kafka sender"
```

---

### Task 7: Metrics accumulator (HDRHistogram + counters)

**Files:**
- Create: `src/main/java/com/stresstester/events/metrics/MetricsAccumulator.java`
- Create: `src/main/java/com/stresstester/events/metrics/LabelSnapshot.java`
- Test: `src/test/java/com/stresstester/events/metrics/MetricsAccumulatorTest.java`

**Interfaces:**
- Consumes: `EventSender.SendResult` (Task 6).
- Produces:
  - `MetricsAccumulator.record(String label, SendResult result)`.
  - `MetricsAccumulator.snapshot(String label) -> LabelSnapshot` where
    `LabelSnapshot { long samples; long errors; long sumLatencyMs; long minMs;
    long maxMs; long sumBytes; byte[] histogramSnapshot; }`
    (`histogramSnapshot` = `Histogram.encodeIntoCompressedByteBuffer`
    output for that label's live `org.HdrHistogram.Histogram`, recorded in
    milliseconds, range 1ms–60000ms, 3 significant digits).
  - `MetricsAccumulator.labels() -> Set<String>`.
  - A static `LabelSnapshot.merge(List<LabelSnapshot>) -> MergedStats`
    (sums raw counters; decodes each histogram and adds it into one combined
    `Histogram` via `Histogram.add(other)`, then reads `getMean()`,
    `getValueAtPercentile(50/90/95/99)`, `getMinValue()`, `getMaxValue()`
    from the combined histogram) — this is what `ReportAggregator` (Task 9)
    calls per label across all pods.

- [ ] **Step 1: Write failing tests**

```java
@Test
void recordsSuccessAndError() {
  acc.record("signup", new SendResult(true, 120, 50));
  acc.record("signup", new SendResult(false, 0, 50));
  LabelSnapshot s = acc.snapshot("signup");
  assertThat(s.getSamples()).isEqualTo(2);
  assertThat(s.getErrors()).isEqualTo(1);
}

@Test
void mergeAcrossPodsComputesCorrectPercentiles() {
  LabelSnapshot a = snapshotWithLatencies(List.of(100, 200, 300));
  LabelSnapshot b = snapshotWithLatencies(List.of(400, 500, 600));
  MergedStats merged = LabelSnapshot.merge(List.of(a, b));
  assertThat(merged.getSamples()).isEqualTo(6);
  assertThat(merged.getMedianMs()).isBetween(300.0, 400.0);
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `mvn -q test -Dtest=MetricsAccumulatorTest` — Expected: FAIL.

- [ ] **Step 3: Implement `MetricsAccumulator` and `LabelSnapshot`**

One `ConcurrentHashMap<String, Histogram>` plus one
`ConcurrentHashMap<String, LongAdder[]>` (samples/errors/sumLatency/
sumBytes) keyed by label; `minMs`/`maxMs` via `AtomicLong` with
compare-and-swap loops.

- [ ] **Step 4: Run tests, verify they pass**

Run: `mvn -q test -Dtest=MetricsAccumulatorTest` — Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/stresstester/events/metrics/MetricsAccumulator.java src/main/java/com/stresstester/events/metrics/LabelSnapshot.java src/test/java/com/stresstester/events/metrics/MetricsAccumulatorTest.java
git commit -m "feat: add per-label metrics accumulator with HDRHistogram merge"
```

---

### Task 8: Metrics flush to Redis + Micrometer exposure

**Files:**
- Create: `src/main/java/com/stresstester/events/metrics/MetricsFlushScheduler.java`
- Create: `src/main/java/com/stresstester/events/metrics/MicrometerMetricsPublisher.java`

**Interfaces:**
- Consumes: `MetricsAccumulator` (Task 7), `RedisKeys` (Task 4),
  `MeterRegistry` (Spring Boot actuator auto-config).
- Produces: `MetricsFlushScheduler` with one `@Scheduled` method (every
  `metrics-flush-interval-sec`) that, for each running test and each label
  in that test's `MetricsAccumulator`, writes the raw counters via `HSET`
  to `RedisKeys.metrics(testId, pod, label)` and the histogram bytes
  (Base64) via `SET` to `RedisKeys.hist(testId, pod, label)`.
  `MicrometerMetricsPublisher.publish(String label, SendResult result)`
  increments `Counter` `stresstester_events_sent_total{label=...}` /
  `stresstester_events_error_total{label=...}` and records a `Timer`
  `stresstester_event_latency_ms{label=...}` — called from the same place
  `EventSender`'s callback calls `MetricsAccumulator.record`.

- [ ] **Step 1: Implement both classes**

- [ ] **Step 2: Compile**

Run: `mvn -q compile` — Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit**

```bash
git add src/main/java/com/stresstester/events/metrics/MetricsFlushScheduler.java src/main/java/com/stresstester/events/metrics/MicrometerMetricsPublisher.java
git commit -m "feat: flush metrics to Redis and expose them via Micrometer/Prometheus"
```

---

### Task 9: Report aggregator

**Files:**
- Create: `src/main/java/com/stresstester/events/report/ReportAggregator.java`

**Interfaces:**
- Consumes: `RedisKeys`/`StringRedisTemplate` (Task 4), `LabelSnapshot.merge`
  (Task 7).
- Produces: `ReportAggregator.buildReport(UUID testId) -> TestReportResponse`
  (Task 2's DTO) — reads `meta`, `pods`, and for every `(pod,label)` pair
  discovered under that test's `metrics:*`/`hist:*` keys, decodes and merges
  per label into `LabelStats`, sums into `total`, sets
  `reportComplete = pods.stream().noneMatch(DISCONNECTED)`, and populates
  `warnings` from a `stress:test:{id}:warnings` Redis Set (written by
  `ThreadGroupRunner` in Task 10 when it caps thread creation).

- [ ] **Step 1: Implement `buildReport`**

`throughputPerSec` and `sentKBPerSec` per label are computed as
`samples / elapsedSeconds` and `sumBytes / 1024 / elapsedSeconds`, where
`elapsedSeconds = (finishedAt ?? now) - startedAt` in seconds.

- [ ] **Step 2: Compile**

Run: `mvn -q compile` — Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit**

```bash
git add src/main/java/com/stresstester/events/report/ReportAggregator.java
git commit -m "feat: aggregate cross-pod metrics into a JMeter-style report"
```

---

### Task 10: Load generation engine (ThreadGroupRunner + LoadGenerationService)

**Files:**
- Create: `src/main/java/com/stresstester/events/loadgen/ThreadGroupRunner.java`
- Create: `src/main/java/com/stresstester/events/loadgen/LoadGenerationService.java`
- Test: `src/test/java/com/stresstester/events/loadgen/ThreadGroupRunnerTest.java`

**Interfaces:**
- Consumes: `ThreadGroupDef`/`ScheduleStage` (Task 2), `EventSender` (Task 6),
  `MetricsAccumulator` + `MicrometerMetricsPublisher` (Tasks 7–8).
- Produces:
  - `ThreadGroupRunner(ThreadGroupDef group, Instant testStartedAt,
    int maxThreadsPerPod, AtomicInteger threadBudget,
    Supplier<ControlSignal> controlSignal, EventSender sender,
    MetricsAccumulator metrics) -> void start()` / `void stopNow()` —
    schedules, for each `ScheduleStage`, `startThreadsCount` runnables onto
    a shared `ScheduledExecutorService`, each starting at
    `testStartedAt + initialDelay + i * (startupTime / startThreadsCount)`
    (even stagger across `startupTime`, matching Ultimate Thread Group's
    ramp), each looping `sender.send(...)` with no delay until
    `holdLoadFor` has elapsed since that thread's own start, then exiting
    (staggering its own exit across `shutdownTime` the same way). Before
    scheduling each thread, atomically decrements `threadBudget` (shared
    `AtomicInteger` seeded with `maxThreadsPerPod`, decremented via
    `getAndUpdate`); if it would go negative, that thread is skipped and a
    warning is recorded instead (see Task 9's `warnings`).
  - `ControlSignal { RUNNING, CANCELLING, FORCE_STOPPED }` — the loop checks
    this before every send; `CANCELLING`/`FORCE_STOPPED` both exit the loop,
    the difference (finish current in-flight send vs. not) is naturally
    satisfied because the loop only checks between sends, never mid-send.
  - `LoadGenerationService.start(UUID testId, TestPlan plan)` — builds one
    `ThreadGroupRunner` per group, wires `controlSignal` to a
    `Supplier<ControlSignal>` that reads `TestCoordinator`'s `control` key
    (polled once per second by one shared scheduled task per running test,
    not per thread), and calls `start()` on each.
  - `LoadGenerationService.stop(UUID testId)` — calls `stopNow()` on every
    runner for that test (used on force-stop and on natural completion
    cleanup).

- [ ] **Step 1: Write failing tests using an injectable clock**

```java
@Test
void staggersThreadStartsAcrossStartupTime() {
  // startThreadsCount=4, startupTime=4s: assert the 4 EventSender.send()
  // first-calls land in 4 distinct ~1s-apart buckets, not all at t=0.
}

@Test
void capsThreadsAtBudgetAndRecordsWarning() {
  // maxThreadsPerPod budget smaller than requested startThreadsCount:
  // assert fewer threads actually send, and the warning callback fires.
}

@Test
void cancellingStopsAfterCurrentSendNotMidSend() {
  // flips controlSignal to CANCELLING mid-run: assert no new send()
  // starts after the flip, but the one in flight is allowed to finish.
}
```

Use a `FakeEventSender` that counts invocations and timestamps them against
a test-controlled `Clock`/`ScheduledExecutorService` test double (e.g.
`Executors.newScheduledThreadPool` with a short, deterministic
`startupTime`/`holdLoadFor` in seconds, asserting with a generous tolerance)
rather than mocking time itself — keep the test wall-clock short (seconds,
not minutes).

- [ ] **Step 2: Run tests, verify they fail**

Run: `mvn -q test -Dtest=ThreadGroupRunnerTest` — Expected: FAIL.

- [ ] **Step 3: Implement `ThreadGroupRunner` and `LoadGenerationService`**

- [ ] **Step 4: Run tests, verify they pass**

Run: `mvn -q test -Dtest=ThreadGroupRunnerTest` — Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/stresstester/events/loadgen src/test/java/com/stresstester/events/loadgen
git commit -m "feat: add JMeter-style ramp/hold thread scheduling engine"
```

---

### Task 11: TestController + storage debug endpoint

**Files:**
- Create: `src/main/java/com/stresstester/events/web/TestController.java`
- Create: `src/main/java/com/stresstester/events/web/GlobalExceptionHandler.java`
- Create: `src/main/java/com/stresstester/events/storage/StorageDebugService.java`
- Test: `src/test/java/com/stresstester/events/web/TestControllerIT.java`

**Interfaces:**
- Consumes: `TestPlanValidator` (3), `TestCoordinator` (4),
  `LoadGenerationService` (10), `ReportAggregator` (9).
- Produces the four endpoints from the spec's OpenAPI contract:
  - `POST /api/tests` → 202 `TestPlanStarted` | 409 `ConflictErrorResponse`
    | 400 `ValidationErrorResponse`.
  - `GET /api/tests/{testId}` → 200 `TestReportResponse` | 404.
  - `POST /api/tests/{testId}/cancel` → 200 `ControlAck`.
  - `POST /api/tests/{testId}/stop?force=true` → 200 `ControlAck` (400 if
    `force` is absent or not `true`, per the spec's query param being
    required-`true`-only).
  - `GET /api/tests/{testId}/storage` → 200 raw key→value map from
    `StorageDebugService.dump(testId)` (reads every `config/meta/control/
    pods/metrics:*/hist:*` key for that test id via a tracked key registry
    — not `KEYS`/`SCAN` in the hot path; `TestCoordinator` maintains a
    `stress:test:{id}:keys` Set it adds to whenever it creates a new
    metrics/hist key, so `storage` and cleanup both iterate that Set).

- [ ] **Step 1: Write failing integration test with Testcontainers Kafka + Redis**

```java
@Testcontainers
@SpringBootTest(webEnvironment = RANDOM_PORT)
class TestControllerIT {
  @Container static KafkaContainer kafka = new KafkaContainer(...);
  @Container static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")...;

  @Test
  void fullLifecycleCompletesAndReportsSamples() {
    // POST a plan: 1 group, 1 schedule row, startThreadsCount=2,
    // holdLoadFor=3, initialDelay=0 — poll GET until status=COMPLETED
    // (within ~15s), assert labels[0].samples > 0 and errorPct == 0.0
  }

  @Test
  void secondPostWhileRunningReturns409WithCurrentTestId() { }

  @Test
  void cancelMovesStatusToCancellingThenStopped() { }

  @Test
  void forceStopWithoutQueryParamReturns400() { }

  @Test
  void invalidPlanReturns400WithViolations() { }
}
```

- [ ] **Step 2: Run tests, verify they fail**

Run: `mvn -q test -Dtest=TestControllerIT` — Expected: FAIL.

- [ ] **Step 3: Implement `TestController`, `GlobalExceptionHandler`
  (`@ExceptionHandler` mapping `AlreadyRunningException`→409,
  `ValidationException`→400), `StorageDebugService`**

- [ ] **Step 4: Run tests, verify they pass**

Run: `mvn -q test -Dtest=TestControllerIT` — Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/stresstester/events/web src/main/java/com/stresstester/events/storage src/test/java/com/stresstester/events/web
git commit -m "feat: expose REST API for starting, reporting, and controlling tests"
```

---

### Task 12: docker-compose observability stack

**Files:**
- Create: `Dockerfile`
- Create: `docker-compose.yml`
- Create: `docker/prometheus/prometheus.yml`
- Create: `docker/grafana/provisioning/datasources/datasource.yml`
- Create: `docker/grafana/provisioning/dashboards/dashboard.yml`
- Create: `docker/grafana/dashboards/stress-dashboard.json`

**Interfaces:**
- Produces a `docker-compose.yml` with services: `kafka` (KRaft,
  `confluentinc/cp-kafka` or `apache/kafka` image, single broker, one topic
  auto-created or created via an init container/command), `redis`,
  `kafka-exporter` (`danielqsj/kafka-exporter`, pointed at `kafka:9092`),
  `prometheus` (scrapes `kafka-exporter:9308` and `app1:8080`, `app2:8080`,
  `app3:8080` on `/actuator/prometheus`), `grafana` (provisioned with the
  Prometheus datasource and `stress-dashboard.json` auto-loaded), and three
  app services `app1`/`app2`/`app3` built from the local `Dockerfile`, each
  with a distinct `POD_HOSTNAME` env var and `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`,
  `REDIS_HOST=redis`, sharing one Redis instance so they coordinate as the
  design intends.

- [ ] **Step 1: Write `Dockerfile`**

Multi-stage: `maven:3.9-eclipse-temurin-11` build stage running
`mvn -q package -DskipTests`, then `eclipse-temurin:11-jre` runtime stage
copying the built jar and running `java -jar app.jar`.

- [ ] **Step 2: Write `docker-compose.yml`**

Topic name `stress-events-topic` (matches the examples used in the spec),
3 partitions (so partition fan-out is actually observable per the design's
"Partición / key de Kafka" decision).

- [ ] **Step 3: Write `docker/prometheus/prometheus.yml`**

Scrape configs for `kafka-exporter`, `app1`, `app2`, `app3`, interval `5s`
(fine enough granularity to see ramps/spikes per the validation criteria).

- [ ] **Step 4: Write Grafana provisioning + `stress-dashboard.json`**

Panels, each a time series: (1) Kafka messages/sec to
`stress-events-topic` from `kafka-exporter`'s
`kafka_topic_partition_current_offset` (rate), (2)
`rate(stresstester_events_sent_total[10s])` by `label`, (3)
`rate(stresstester_events_error_total[10s])` by `label`, (4) a gauge/time
series of joined pods (from the app's own exposed pod/thread gauges — add
a `stresstester_active_threads` and `stresstester_pods_joined` gauge to
`MicrometerMetricsPublisher`, Task 8, if not already present — revisit
Task 8's class to add these two gauges), (5) Kafka
`kafka_topic_partition_under_replicated_partition` and broker up/down.

- [ ] **Step 5: Bring the stack up and verify**

Run: `docker compose up --build -d` then `docker compose ps` — Expected:
all services `running`/`healthy`; `curl localhost:3000` (Grafana) and
`curl localhost:9090` (Prometheus) respond.

- [ ] **Step 6: Commit**

```bash
git add Dockerfile docker-compose.yml docker/
git commit -m "feat: add docker-compose stack with Kafka, Redis, Prometheus, Grafana"
```

---

### Task 13: Final validation — 3-pod load-pattern verification (acceptance criteria)

**Files:**
- Create: `scripts/validate-load-patterns.sh` (helper that POSTs each
  scenario's `TestPlan` JSON via `curl` and polls `GET` until terminal)
- Create: `docs/superpowers/validation/2026-12-04-event-stress-tester-evidence.md`
  (records the outcome of each run plus where the Grafana screenshots are
  saved)

**Interfaces:**
- Consumes: the running `docker-compose` stack (Task 12), the REST API
  (Task 11).

- [ ] **Step 1: Bring up the stack with 2 of the 3 app replicas** (stop
  `app3` or scale it to 0) and POST the **constant** scenario
  (`maxPods=2`, one schedule row, `holdLoadFor>=300`). Watch the Grafana
  "Kafka messages/sec" panel for the full 5 minutes.

Expected: the panel stays roughly flat (no large gap or single spike)
for the whole run; `reportComplete=true`; both pods show `RUNNING` in
`pods[]` throughout.

- [ ] **Step 2: With the same 2 pods, POST the gradual-ramp scenario**
  (the staircase `schedule` from the spec's `TestPlan` example, total
  duration ≥ 5 minutes).

Expected: the panel shows step increases aligned with each row's
`initialDelay` (± a few seconds), not one jump at `t=0`.

- [ ] **Step 3: With the same 2 pods, POST the spike scenario** (low
  baseline rows surrounding one short high-`startThreadsCount` row).

Expected: the panel shows a bounded bump starting and ending at the
expected times, baseline resumes after.

- [ ] **Step 4: Scale up to all 3 app replicas (`maxPods=3`) and repeat
  steps 1–3.**

Expected: all three pods appear `RUNNING` in `pods[]`; total throughput
is approximately the per-pod throughput from steps 1–3 multiplied by 3
(cross-check against each `total.throughputPerSec` recorded); the three
pods' ramps are visibly aligned in Grafana (same step timing), not
staggered by join time.

- [ ] **Step 5: Save a Grafana screenshot per run and record pass/fail,
  observed throughput numbers, and any deviation in**
  `docs/superpowers/validation/2026-12-04-event-stress-tester-evidence.md`.

- [ ] **Step 6: Commit**

```bash
git add scripts/validate-load-patterns.sh docs/superpowers/validation
git commit -m "test: record 2-pod and 3-pod load-pattern validation evidence"
```

---

## Self-Review Notes

- **Spec coverage:** every section of the design doc maps to a task —
  Redis coordination/watchdog → Task 4–5; shared producer → Task 6;
  HDRHistogram merge → Task 7; metrics flush/exposure → Task 8; report
  shape/`reportComplete`/`warnings` → Task 9; no-pacing ramp/hold engine +
  `maxThreadsPerPod` cap → Task 10; full API contract → Task 11;
  docker-compose + Grafana → Task 12; the 5-scenario/2-3-pod acceptance
  criteria → Task 13.
- **Review Focus** items each have an owning task: empty/invalid plan →
  Task 3's tests; concurrent second test → Task 4's and 11's tests; send
  failures never stopping threads → Task 6's "never throws" contract +
  Task 10's loop only checking `controlSignal`; pod disconnect/watchdog →
  Task 5 + Task 9's `reportComplete`; thread-budget cap/warning → Task 10's
  tests + Task 9's `warnings`.
- **Type consistency:** `LabelStats`, `TestReportResponse`, `PodInfo`,
  `TestStatus`, `PodStatus` (Task 2) are the exact names reused unchanged
  through Tasks 7, 9, 10, 11. `EventSender.send(...)`'s `SendResult` is
  defined once in Task 6 and consumed as-is by Tasks 7 and 8.
