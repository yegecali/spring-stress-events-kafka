# Stress Test Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `POST /test-plans` actually persist and run a load test against Kafka (single pod, no cross-pod coordination), with a 1-minute scheduler that claims pending plans, executes them with real platform threads following each `RampStage`, and reports live + final per-event metrics (sent/successful/failed, percentiles, throughput) plus an overall summary via `GET /test-plans/{id}`.

**Architecture:** A Redis-backed `TestPlanStore` holds config/status/metrics. A `@Scheduled` poller (fixed rate 60s) claims `PENDING` plans and hands them to a `TestPlanExecutor`, which spins up one `ThreadGroupRunner` per thread group; each runner computes, per `RampStage`, an independent start/stop schedule per worker thread (stages overlap/add, they never wait on each other) and fires the thread group's event sequence through a single shared `KafkaTemplate`. Every send updates an in-memory `HdrHistogram`-backed `EventMetricsRecorder` keyed by `eventName`, snapshotted to Redis on every scheduler tick and at completion.

**Tech Stack:** Spring Boot 2.7.x / Java 11, `spring-kafka`, `spring-boot-starter-data-redis`, HdrHistogram, OpenAPI Generator (models only, as already established in this project), Testcontainers (Kafka + a generic Redis container) for integration tests.

**Spec:** `docs/superpowers/specs/2026-12-07-stress-test-engine-design.md`

## Global Constraints

- Java 11 / Spring Boot 2.7.x — no virtual threads; concurrency uses real `ExecutorService` thread pools.
- Single pod only: no cross-pod locking, no histogram merging across processes.
- `RampStage` rows within a `ThreadGroup` run independently/concurrently — never sequentially (a wrong implementation here breaks every load shape in the README).
- `maxThreadsPerThreadGroup` default `200`, enforced per stage (not summed across overlapping stages).
- Metrics are keyed by `eventName` across the **whole test plan** (all thread groups share one metrics namespace by event name), not per thread group.
- `eventsPerSecond` = cumulative: events of that name sent so far / seconds elapsed since the plan started.
- A Kafka send failure counts as `failed` and never stops the sending loop or crashes the worker thread.
- Local dev infra (Kafka KRaft + Redis) lives in `docker-compose.yml`; `application.properties` points at those same local ports by default.
- Only models are generated from the OpenAPI contracts (`generateApis=false`), matching the existing `hello-api`/`stress-test-api` executions in `pom.xml`; all controllers are hand-written, as already done for `HelloController`.

## Review Focus

- A Kafka send failure (broker unreachable, topic error) must be recorded as `failed` and must not stop the rest of that worker's sequence or crash its thread — covered in Task 6.
- `GET /test-plans/{id}` for an id that doesn't exist must return `404`, not a `500` or an empty `200` — covered in Task 8.
- Two `KafkaEvent`s with the same `eventName` (whether in the same or different thread groups) must have their counts and latencies combined into a single metrics entry, not overwrite or duplicate — covered in Task 3.
- A `RampStage` with `shutdownTimeSeconds: 0` (the "escalón" shape from the README) must stop all of that stage's workers at the exact same instant, with no divide-by-zero or negative delay — covered in Task 2.
- `POST /test-plans` with a body missing a required field (e.g. no `stages`, no `events`) must return `400` via existing Bean Validation, not be silently accepted — covered in Task 8.

---

## File Structure

- `src/main/resources/openapi/stress-test-api.yaml` — add `GET /test-plans/{id}` + `TestPlanStatus`/`EventMetricsSnapshot` schemas.
- `pom.xml` — add `spring-kafka`, `spring-boot-starter-data-redis`, `HdrHistogram`, `testcontainers` (junit-jupiter, kafka) test deps.
- `docker-compose.yml` — new: Kafka (KRaft) + Redis for local dev.
- `src/main/resources/application.properties` — Kafka bootstrap-servers, Redis host/port.
- `src/main/java/com/example/helloapp/stresstest/schedule/RampStageScheduler.java` — pure ramp-up/hold/ramp-down math.
- `src/main/java/com/example/helloapp/stresstest/schedule/WorkerWindow.java` — value type.
- `src/main/java/com/example/helloapp/stresstest/metrics/EventMetricsRecorder.java` — per-event HdrHistogram wrapper.
- `src/main/java/com/example/helloapp/stresstest/metrics/EventMetricsSnapshot.java` — plain snapshot value type (internal; distinct from the generated OpenAPI model of the same shape).
- `src/main/java/com/example/helloapp/stresstest/metrics/TestPlanMetrics.java` — per-plan metrics registry + summary.
- `src/main/java/com/example/helloapp/stresstest/kafka/KafkaEventSender.java` — sends one `KafkaEvent`, records outcome.
- `src/main/java/com/example/helloapp/stresstest/exec/ThreadGroupRunner.java` — runs one thread group's stages.
- `src/main/java/com/example/helloapp/stresstest/exec/TestPlanExecutor.java` — runs all thread groups of a plan.
- `src/main/java/com/example/helloapp/stresstest/store/TestPlanStore.java` — Redis persistence.
- `src/main/java/com/example/helloapp/stresstest/store/TestPlanRecord.java` — internal domain object read back from Redis.
- `src/main/java/com/example/helloapp/stresstest/scheduler/TestPlanScheduler.java` — the 1-minute poller.
- `src/main/java/com/example/helloapp/stresstest/api/TestPlanController.java` — `POST /test-plans`, `GET /test-plans/{id}`.
- Tests mirror each of the above under `src/test/java/...`.

---

### Task 1: Contract — add `GET /test-plans/{id}` and its schemas

**Files:**
- Modify: `src/main/resources/openapi/stress-test-api.yaml`

**Interfaces:**
- Produces: generated models `com.example.helloapp.generated.model.stresstest.TestPlanStatus` with `getId():String`, `getStatus():StatusEnum` (`PENDING`|`IN_PROGRESS`|`COMPLETED`), `getHostname():String`, `getStartedAt():OffsetDateTime`, `getFinishedAt():OffsetDateTime`, `getMetrics():Map<String,EventMetricsSnapshot>`, `getSummary():EventMetricsSnapshot`; and `com.example.helloapp.generated.model.stresstest.EventMetricsSnapshot` with `getSent():Long`, `getSuccessful():Long`, `getFailed():Long`, `getP50Millis():Long`, `getP90Millis():Long`, `getP95Millis():Long`, `getP99Millis():Long`, `getMinMillis():Long`, `getMaxMillis():Long`, `getEventsPerSecond():Double`.

- [ ] **Step 1: Add the path and schemas**

Add to `stress-test-api.yaml`:
```yaml
  /test-plans/{id}:
    get:
      operationId: getTestPlan
      tags: [TestPlans]
      summary: Consulta el estado y las metricas de un plan de prueba
      parameters:
        - name: id
          in: path
          required: true
          schema: { type: string }
      responses:
        '200':
          description: Estado del plan
          content:
            application/json:
              schema: { $ref: '#/components/schemas/TestPlanStatus' }
        '404':
          description: No existe un plan con ese id
```
Schemas (under `components/schemas`):
```yaml
    TestPlanStatus:
      type: object
      required: [id, status]
      properties:
        id: { type: string }
        status: { type: string, enum: [PENDING, IN_PROGRESS, COMPLETED] }
        hostname: { type: string, nullable: true }
        startedAt: { type: string, format: date-time, nullable: true }
        finishedAt: { type: string, format: date-time, nullable: true }
        metrics:
          type: object
          additionalProperties:
            $ref: '#/components/schemas/EventMetricsSnapshot'
        summary:
          $ref: '#/components/schemas/EventMetricsSnapshot'

    EventMetricsSnapshot:
      type: object
      required: [sent, successful, failed]
      properties:
        sent: { type: integer, format: int64 }
        successful: { type: integer, format: int64 }
        failed: { type: integer, format: int64 }
        p50Millis: { type: integer, format: int64 }
        p90Millis: { type: integer, format: int64 }
        p95Millis: { type: integer, format: int64 }
        p99Millis: { type: integer, format: int64 }
        minMillis: { type: integer, format: int64 }
        maxMillis: { type: integer, format: int64 }
        eventsPerSecond: { type: number, format: double }
```

- [ ] **Step 2: Regenerate and verify**

Run: `mvn -q generate-sources`
Expected: no errors; `find target/generated-sources -iname 'TestPlanStatus.java' -o -iname 'EventMetricsSnapshot.java'` lists both files.

- [ ] **Step 3: Build**

Run: `mvn -q -DskipTests clean package`
Expected: `BUILD SUCCESS`.

- [ ] **Step 4: Commit**

```bash
git add src/main/resources/openapi/stress-test-api.yaml
git commit -m "feat: add GET /test-plans/{id} contract and status/metrics schemas"
```

---

### Task 2: `RampStageScheduler` — pure stage timing math

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/schedule/WorkerWindow.java`
- Create: `src/main/java/com/example/helloapp/stresstest/schedule/RampStageScheduler.java`
- Test: `src/test/java/com/example/helloapp/stresstest/schedule/RampStageSchedulerTest.java`

**Interfaces:**
- Consumes: generated `RampStage` (`getStartThreads():Integer`, `getInitialDelaySeconds():Integer`, `getStartupTimeSeconds():Integer`, `getHoldTimeSeconds():Integer`, `getShutdownTimeSeconds():Integer`).
- Produces: `WorkerWindow(long startDelayMillis, long stopDelayMillis)` (both relative to the `ThreadGroup`'s own start instant) with public getters `getStartDelayMillis()`/`getStopDelayMillis()`; `RampStageScheduler.computeWorkerWindows(RampStage stage): List<WorkerWindow>`, size always equal to `stage.getStartThreads()`.

- [ ] **Step 1: Write the failing tests**

```java
@Test
void spreadsStartAndStopEvenlyAcrossTheWindows() {
    RampStage stage = new RampStage(4, 10, 20, 30, 8); // startThreads, initialDelay, startup, hold, shutdown (seconds)
    List<WorkerWindow> windows = RampStageScheduler.computeWorkerWindows(stage);

    assertThat(windows).hasSize(4);
    assertThat(windows.get(0).getStartDelayMillis()).isEqualTo(10_000L);
    assertThat(windows.get(3).getStartDelayMillis()).isEqualTo(10_000L + 3 * (20_000L / 4));
    assertThat(windows.get(0).getStopDelayMillis()).isEqualTo(10_000L + 20_000L + 30_000L);
    assertThat(windows.get(3).getStopDelayMillis())
        .isEqualTo(10_000L + 20_000L + 30_000L + 3 * (8_000L / 4));
}

@Test
void zeroShutdownTimeStopsEveryWorkerAtTheSameInstant() {
    RampStage stage = new RampStage(5, 0, 0, 60, 0);
    List<WorkerWindow> windows = RampStageScheduler.computeWorkerWindows(stage);

    assertThat(windows).allSatisfy(w -> assertThat(w.getStopDelayMillis()).isEqualTo(60_000L));
    assertThat(windows).allSatisfy(w -> assertThat(w.getStartDelayMillis()).isEqualTo(0L));
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `mvn -q -Dtest=RampStageSchedulerTest test`
Expected: FAIL (class `RampStageScheduler`/`WorkerWindow` not found).

- [ ] **Step 3: Implement `WorkerWindow` and `RampStageScheduler.computeWorkerWindows(RampStage stage): List<WorkerWindow>`**

For `i` in `0 until stage.getStartThreads()`:
`startDelayMillis = initialDelaySeconds*1000 + round(i * startupTimeSeconds*1000.0 / startThreads)`
`stopDelayMillis = initialDelaySeconds*1000 + startupTimeSeconds*1000 + holdTimeSeconds*1000 + round(i * shutdownTimeSeconds*1000.0 / startThreads)`

- [ ] **Step 4: Run to verify they pass**

Run: `mvn -q -Dtest=RampStageSchedulerTest test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/helloapp/stresstest/schedule src/test/java/com/example/helloapp/stresstest/schedule
git commit -m "feat: compute per-worker ramp timing for a RampStage"
```

---

### Task 3: `EventMetricsRecorder` + `TestPlanMetrics`

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/metrics/EventMetricsSnapshot.java`
- Create: `src/main/java/com/example/helloapp/stresstest/metrics/EventMetricsRecorder.java`
- Create: `src/main/java/com/example/helloapp/stresstest/metrics/TestPlanMetrics.java`
- Test: `src/test/java/com/example/helloapp/stresstest/metrics/EventMetricsRecorderTest.java`
- Test: `src/test/java/com/example/helloapp/stresstest/metrics/TestPlanMetricsTest.java`
- Modify: `pom.xml` (add `org.hdrhistogram:HdrHistogram:2.1.12`)

**Interfaces:**
- Produces: `EventMetricsSnapshot` (plain class, getters: `getSent():long`, `getSuccessful():long`, `getFailed():long`, `getP50Millis():long`, `getP90Millis():long`, `getP95Millis():long`, `getP99Millis():long`, `getMinMillis():long`, `getMaxMillis():long`, `getEventsPerSecond():double`).
  `EventMetricsRecorder.recordSuccess(long latencyMillis): void`, `.recordFailure(): void`, `.snapshot(long elapsedSeconds): EventMetricsSnapshot`.
  `TestPlanMetrics.forEvent(String eventName): EventMetricsRecorder` (creates on first use), `.snapshotByEvent(long elapsedSeconds): Map<String, EventMetricsSnapshot>`, `.summary(long elapsedSeconds): EventMetricsSnapshot`.

- [ ] **Step 1: Write the failing tests**

```java
// EventMetricsRecorderTest
@Test
void snapshotReflectsCountsAndPercentiles() {
    EventMetricsRecorder recorder = new EventMetricsRecorder();
    recorder.recordSuccess(100);
    recorder.recordSuccess(200);
    recorder.recordFailure();

    EventMetricsSnapshot snap = recorder.snapshot(2);

    assertThat(snap.getSent()).isEqualTo(3);
    assertThat(snap.getSuccessful()).isEqualTo(2);
    assertThat(snap.getFailed()).isEqualTo(1);
    assertThat(snap.getMinMillis()).isEqualTo(100);
    assertThat(snap.getMaxMillis()).isEqualTo(200);
    assertThat(snap.getEventsPerSecond()).isEqualTo(1.5);
}
```

```java
// TestPlanMetricsTest
@Test
void combinesTwoEventsWithTheSameNameIntoOneEntry() {
    TestPlanMetrics metrics = new TestPlanMetrics();
    metrics.forEvent("orden-creada").recordSuccess(50);
    metrics.forEvent("orden-creada").recordSuccess(150); // simulating a 2nd thread group using the same eventName

    Map<String, EventMetricsSnapshot> byEvent = metrics.snapshotByEvent(1);

    assertThat(byEvent).hasSize(1);
    assertThat(byEvent.get("orden-creada").getSent()).isEqualTo(2);
}

@Test
void summaryAggregatesAcrossAllEventNames() {
    TestPlanMetrics metrics = new TestPlanMetrics();
    metrics.forEvent("a").recordSuccess(10);
    metrics.forEvent("b").recordSuccess(20);
    metrics.forEvent("b").recordFailure();

    EventMetricsSnapshot summary = metrics.summary(1);

    assertThat(summary.getSent()).isEqualTo(3);
    assertThat(summary.getSuccessful()).isEqualTo(2);
    assertThat(summary.getFailed()).isEqualTo(1);
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `mvn -q -Dtest=EventMetricsRecorderTest,TestPlanMetricsTest test`
Expected: FAIL (classes don't exist yet).

- [ ] **Step 3: Add HdrHistogram and implement**

Add to `pom.xml`:
```xml
<dependency>
  <groupId>org.hdrhistogram</groupId>
  <artifactId>HdrHistogram</artifactId>
  <version>2.1.12</version>
</dependency>
```
Implement `EventMetricsRecorder` with one `org.HdrHistogram.Histogram` (e.g. `new Histogram(60_000L, 3)`) guarded by synchronization for writes, plus `AtomicLong successful`/`failed`; `snapshot(elapsedSeconds)` reads `getValueAtPercentile(50/90/95/99)`, `getMinValue()`, `getMaxValue()`, and `successful.get() / (double) elapsedSeconds` for `eventsPerSecond` (0 if `elapsedSeconds<=0`). Implement `TestPlanMetrics` with a `ConcurrentHashMap<String, EventMetricsRecorder>`; `summary` merges every recorder's histogram (`Histogram.add`) and sums counts before producing one `EventMetricsSnapshot`.

- [ ] **Step 4: Run to verify they pass**

Run: `mvn -q -Dtest=EventMetricsRecorderTest,TestPlanMetricsTest test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pom.xml src/main/java/com/example/helloapp/stresstest/metrics src/test/java/com/example/helloapp/stresstest/metrics
git commit -m "feat: per-event metrics recording with HdrHistogram percentiles"
```

---

### Task 4: `KafkaEventSender`

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/kafka/KafkaEventSender.java`
- Test: `src/test/java/com/example/helloapp/stresstest/kafka/KafkaEventSenderTest.java`
- Create: `docker-compose.yml` (Kafka service only, KRaft, port 9092)
- Modify: `pom.xml` (add `spring-kafka`, `org.testcontainers:kafka` and `org.testcontainers:junit-jupiter` test-scope deps)
- Modify: `src/main/resources/application.properties` (`spring.kafka.bootstrap-servers=localhost:9092`)

**Interfaces:**
- Consumes: generated `KafkaEvent` (`getTopic():String`, `getKey():String`, `getPayload():String`), `EventMetricsRecorder` from Task 3 (`recordSuccess(long)`, `recordFailure()`).
- Produces: `KafkaEventSender.send(KafkaEvent event, EventMetricsRecorder recorder): void` — fires the send asynchronously and returns immediately; the recorder is updated from the Kafka client's callback thread once the ack/failure arrives.

- [ ] **Step 1: Write the failing test**

```java
@Testcontainers
class KafkaEventSenderTest {
    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Test
    void successfulSendRecordsSuccessWithLatency() throws Exception {
        KafkaTemplate<String, String> template = /* built from kafka.getBootstrapServers() */;
        KafkaEventSender sender = new KafkaEventSender(template);
        EventMetricsRecorder recorder = new EventMetricsRecorder();
        KafkaEvent event = new KafkaEvent("test", "topic-a", null, "{}");

        sender.send(event, recorder);

        await().atMost(Duration.ofSeconds(5))
            .untilAsserted(() -> assertThat(recorder.snapshot(1).getSuccessful()).isEqualTo(1));
    }

    @Test
    void sendToUnreachableBrokerRecordsFailureWithoutThrowing() {
        KafkaTemplate<String, String> brokenTemplate = /* bootstrap-servers pointing at a closed port */;
        KafkaEventSender sender = new KafkaEventSender(brokenTemplate);
        EventMetricsRecorder recorder = new EventMetricsRecorder();
        KafkaEvent event = new KafkaEvent("test", "topic-a", null, "{}");

        assertThatCode(() -> sender.send(event, recorder)).doesNotThrowAnyException();
        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> assertThat(recorder.snapshot(1).getFailed()).isEqualTo(1));
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `mvn -q -Dtest=KafkaEventSenderTest test`
Expected: FAIL (`KafkaEventSender` doesn't exist).

- [ ] **Step 3: Add dependencies, local Kafka, and implement**

`docker-compose.yml`: single Kafka service, KRaft mode (`KAFKA_PROCESS_ROLES=broker,controller`), exposing `9092`, no auth — for manual local runs (`docker compose up -d`).
`application.properties`: `spring.kafka.bootstrap-servers=localhost:9092`.
`KafkaEventSender` (`@Component`): constructor takes `KafkaTemplate<String, String>`; `send(event, recorder)` captures `System.currentTimeMillis()`, calls `kafkaTemplate.send(event.getTopic(), event.getKey(), event.getPayload())`, and on the returned future's completion calls `recorder.recordSuccess(elapsed)` or `recorder.recordFailure()` — never propagates the exception.

- [ ] **Step 4: Run to verify it passes**

Run: `mvn -q -Dtest=KafkaEventSenderTest test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pom.xml docker-compose.yml src/main/resources/application.properties src/main/java/com/example/helloapp/stresstest/kafka src/test/java/com/example/helloapp/stresstest/kafka
git commit -m "feat: send KafkaEvents and record success/failure latency"
```

---

### Task 5: `TestPlanStore` (Redis persistence)

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/store/TestPlanRecord.java`
- Create: `src/main/java/com/example/helloapp/stresstest/store/TestPlanStore.java`
- Test: `src/test/java/com/example/helloapp/stresstest/store/TestPlanStoreTest.java`
- Modify: `pom.xml` (add `spring-boot-starter-data-redis`)
- Modify: `docker-compose.yml` (add a `redis:7-alpine` service, port 6379)
- Modify: `src/main/resources/application.properties` (`spring.redis.host=localhost`, `spring.redis.port=6379`)

**Interfaces:**
- Consumes: generated `TestPlanRequest` (OpenAPI model, Task 1); the **internal**
  `com.example.helloapp.stresstest.metrics.EventMetricsSnapshot` (Task 3's plain
  class, not the generated OpenAPI model of the same simple name — the store
  never touches the generated `EventMetricsSnapshot`; only `TestPlanController`
  in Task 8 converts to that one for the HTTP response).
- Produces: `TestPlanRecord` (plain class: `getId()`, `getStatus():String`, `getHostname():String`, `getStartedAt():Instant`, `getFinishedAt():Instant`, `getPlan():TestPlanRequest`, `getMetricsByEvent():Map<String, com.example.helloapp.stresstest.metrics.EventMetricsSnapshot>`, `getSummary():com.example.helloapp.stresstest.metrics.EventMetricsSnapshot`).
  `TestPlanStore.create(TestPlanRequest plan): String` (returns new id, status `PENDING`, also adds id to the pending set).
  `.findPendingIds(): Set<String>`.
  `.claim(String id, String hostname): void` (status → `IN_PROGRESS`, sets hostname/startedAt, removes from pending set).
  `.updateMetrics(String id, Map<String, com.example.helloapp.stresstest.metrics.EventMetricsSnapshot> byEvent, com.example.helloapp.stresstest.metrics.EventMetricsSnapshot summary): void`.
  `.complete(String id): void` (status → `COMPLETED`, sets finishedAt).
  `.find(String id): Optional<TestPlanRecord>`.

- [ ] **Step 1: Write the failing test**

```java
@Testcontainers
class TestPlanStoreTest {
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @Test
    void createThenClaimThenCompleteTransitionsStatus() {
        TestPlanStore store = /* built against redis.getHost():redis.getMappedPort(6379) */;
        TestPlanRequest plan = new TestPlanRequest().name("t").threadGroups(List.of(/* minimal valid ThreadGroup */));

        String id = store.create(plan);
        assertThat(store.findPendingIds()).contains(id);
        assertThat(store.find(id).get().getStatus()).isEqualTo("PENDING");

        store.claim(id, "pod-1");
        assertThat(store.findPendingIds()).doesNotContain(id);
        assertThat(store.find(id).get().getStatus()).isEqualTo("IN_PROGRESS");
        assertThat(store.find(id).get().getHostname()).isEqualTo("pod-1");

        store.complete(id);
        assertThat(store.find(id).get().getStatus()).isEqualTo("COMPLETED");
    }

    @Test
    void findUnknownIdReturnsEmpty() {
        TestPlanStore store = /* ... */;
        assertThat(store.find("does-not-exist")).isEmpty();
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `mvn -q -Dtest=TestPlanStoreTest test`
Expected: FAIL (`TestPlanStore` doesn't exist).

- [ ] **Step 3: Add Redis and implement**

Add `spring-boot-starter-data-redis` to `pom.xml`; add the `redis` service to `docker-compose.yml`; add `spring.redis.*` properties. Implement `TestPlanStore` (`@Component`, constructor takes `StringRedisTemplate`) using keys `testplan:{id}:config` (JSON via Jackson `ObjectMapper`), `testplan:{id}:status` (a Redis hash: `status`, `hostname`, `startedAt`, `finishedAt`), `testplan:{id}:metrics` (JSON: `{byEvent: {...}, summary: {...}}`), and a Redis set `testplan:pending` for `findPendingIds`/`create`/`claim`.

- [ ] **Step 4: Run to verify it passes**

Run: `mvn -q -Dtest=TestPlanStoreTest test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pom.xml docker-compose.yml src/main/resources/application.properties src/main/java/com/example/helloapp/stresstest/store src/test/java/com/example/helloapp/stresstest/store
git commit -m "feat: persist test plan config/status/metrics in Redis"
```

---

### Task 6: `ThreadGroupRunner` + `TestPlanExecutor`

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/exec/ThreadGroupRunner.java`
- Create: `src/main/java/com/example/helloapp/stresstest/exec/TestPlanExecutor.java`
- Test: `src/test/java/com/example/helloapp/stresstest/exec/TestPlanExecutorTest.java`

**Interfaces:**
- Consumes: `RampStageScheduler.computeWorkerWindows` (Task 2), `KafkaEventSender.send` (Task 4), `TestPlanMetrics.forEvent` (Task 3), generated `ThreadGroup`/`TestPlanRequest`.
- Produces: `ThreadGroupRunner(KafkaEventSender sender, int maxThreadsPerThreadGroup)` with `.run(ThreadGroup group, TestPlanMetrics metrics): CompletableFuture<Void>` (completes once every worker of every stage in that group has stopped).
  `TestPlanExecutor(KafkaEventSender sender)` with `.execute(TestPlanRequest plan, TestPlanMetrics metrics): CompletableFuture<Void>` (completes once every thread group's runner completes).

- [ ] **Step 1: Write the failing test**

```java
@Testcontainers
class TestPlanExecutorTest {
    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Test
    void runningATinyPlanSendsEventsAndRecordsMetrics() throws Exception {
        KafkaEventSender sender = new KafkaEventSender(/* template against kafka.getBootstrapServers() */);
        TestPlanExecutor executor = new TestPlanExecutor(sender);
        TestPlanMetrics metrics = new TestPlanMetrics();

        RampStage stage = new RampStage(2, 0, 0, 1, 0); // 2 threads, instant up, 1s hold, instant down
        KafkaEvent event = new KafkaEvent("smoke", "smoke-topic", null, "{}");
        ThreadGroup group = new ThreadGroup("g1", List.of(event), List.of(stage));
        TestPlanRequest plan = new TestPlanRequest().threadGroups(List.of(group));

        executor.execute(plan, metrics).get(10, TimeUnit.SECONDS);

        EventMetricsSnapshot snap = metrics.forEvent("smoke").snapshot(1);
        assertThat(snap.getSent()).isGreaterThan(0);
        assertThat(snap.getSuccessful()).isGreaterThan(0);
    }

    @Test
    void sameEventNameAcrossTwoThreadGroupsIsCombined() throws Exception {
        // two ThreadGroups, each with one stage (1 thread, instant up/down, tiny hold) both
        // using a KafkaEvent named "shared", asserts metrics.forEvent("shared").snapshot(1).getSent() >= 2
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `mvn -q -Dtest=TestPlanExecutorTest test`
Expected: FAIL (classes don't exist).

- [ ] **Step 3: Implement**

`ThreadGroupRunner.run`: for each `RampStage` in the group, call `RampStageScheduler.computeWorkerWindows`; submit one task per window to an `ExecutorService` sized `min(sum of that stage's startThreads, maxThreadsPerThreadGroup)`; each task sleeps until `startDelayMillis` (relative to the group's own start instant, captured once at the top of `run`), then loops sending `group.getEvents()` in order via `sender.send(event, metrics.forEvent(event.getEventName()))` back-to-back until `System.currentTimeMillis() >= groupStart + stopDelayMillis`, then returns. Collect all per-window `CompletableFuture<Void>` (via `CompletableFuture.runAsync(..., executor)`) and return `CompletableFuture.allOf(...)`, shutting down the executor once it completes.
`TestPlanExecutor.execute`: calls `new ThreadGroupRunner(sender, 200).run(group, metrics)` for every thread group in the plan and returns `CompletableFuture.allOf(...)` over all of them.

- [ ] **Step 4: Run to verify it passes**

Run: `mvn -q -Dtest=TestPlanExecutorTest test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/helloapp/stresstest/exec src/test/java/com/example/helloapp/stresstest/exec
git commit -m "feat: execute thread groups and ramp stages against Kafka"
```

---

### Task 7: `TestPlanScheduler`

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/scheduler/TestPlanScheduler.java`
- Test: `src/test/java/com/example/helloapp/stresstest/scheduler/TestPlanSchedulerTest.java`
- Modify: `src/main/java/com/example/helloapp/HelloAppApplication.java` (add `@EnableScheduling`)

**Interfaces:**
- Consumes: `TestPlanStore` (Task 5), `TestPlanExecutor` (Task 6).
- Produces: `TestPlanScheduler(TestPlanStore store, TestPlanExecutor executor)` with a public `tick(): void` (the method `@Scheduled(fixedRate = 60000)` calls; exposed with that exact name and signature so tests can invoke it directly instead of waiting a minute).

- [ ] **Step 1: Write the failing test**

```java
@Testcontainers
class TestPlanSchedulerTest {
    @Container static KafkaContainer kafka = /* ... */;
    @Container static GenericContainer<?> redis = /* ... */;

    @Test
    void tickClaimsPendingPlanRunsItAndMarksCompleted() throws Exception {
        TestPlanStore store = /* ... */;
        TestPlanExecutor executor = /* ... */;
        TestPlanScheduler scheduler = new TestPlanScheduler(store, executor);

        RampStage stage = new RampStage(1, 0, 0, 1, 0);
        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", null, "{}")), List.of(stage));
        String id = store.create(new TestPlanRequest().threadGroups(List.of(group)));

        scheduler.tick(); // claims + starts

        assertThat(store.find(id).get().getStatus()).isEqualTo("IN_PROGRESS");
        assertThat(store.find(id).get().getHostname()).isNotBlank();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            scheduler.tick(); // subsequent ticks snapshot metrics / notice completion
            assertThat(store.find(id).get().getStatus()).isEqualTo("COMPLETED");
        });
        assertThat(store.find(id).get().getSummary().getSent()).isGreaterThan(0);
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `mvn -q -Dtest=TestPlanSchedulerTest test`
Expected: FAIL.

- [ ] **Step 3: Implement**

`TestPlanScheduler` keeps a `ConcurrentHashMap<String, RunningPlan>` (a small private holder of `TestPlanMetrics`, the execution `CompletableFuture<Void>`, and the plan's start `Instant`). `tick()`:
1. For each id in `store.findPendingIds()`: `store.claim(id, InetAddress.getLocalHost().getHostName())`, load the plan, start `executor.execute(plan, metrics)`, put it in the registry.
2. For each entry in the registry: compute `elapsedSeconds`; `store.updateMetrics(id, metrics.snapshotByEvent(elapsedSeconds), metrics.summary(elapsedSeconds))`; if its future `isDone()`, additionally `store.complete(id)` and remove it from the registry.
Annotate the real scheduled entry point `@Scheduled(fixedRate = 60000) void run() { tick(); }` calling the public `tick()` tested above. Add `@EnableScheduling` to `HelloAppApplication`.

- [ ] **Step 4: Run to verify it passes**

Run: `mvn -q -Dtest=TestPlanSchedulerTest test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/helloapp/stresstest/scheduler src/main/java/com/example/helloapp/HelloAppApplication.java src/test/java/com/example/helloapp/stresstest/scheduler
git commit -m "feat: poll Redis every minute to claim and run pending test plans"
```

---

### Task 8: `TestPlanController`

**Files:**
- Create: `src/main/java/com/example/helloapp/stresstest/api/TestPlanController.java`
- Test: `src/test/java/com/example/helloapp/stresstest/api/TestPlanControllerTest.java`

**Interfaces:**
- Consumes: `TestPlanStore` (Task 5) and its `TestPlanRecord` (whose metrics fields
  are the **internal** `com.example.helloapp.stresstest.metrics.EventMetricsSnapshot`,
  Task 3); the generated OpenAPI models `TestPlanRequest`, `TestPlanAccepted`,
  `TestPlanStatus`, and the generated `EventMetricsSnapshot` (Task 1) for the
  HTTP response. This controller is the single place that converts each
  internal `EventMetricsSnapshot` into the generated one, field by field
  (`sent`/`successful`/`failed`/`p50Millis`/.../`eventsPerSecond` match by name).
- Produces: `@RestController` exposing `POST /test-plans` and `GET /test-plans/{id}`, matching `stress-test-api.yaml` exactly (same pattern as `HelloController`: hand-written, implements no generated interface, only uses the generated models).

- [ ] **Step 1: Write the failing test**

```java
@WebMvcTest(TestPlanController.class)
class TestPlanControllerTest {
    @MockBean TestPlanStore store;
    @Autowired MockMvc mvc;

    @Test
    void postCreatesAndReturns202WithPendingStatus() throws Exception {
        when(store.create(any())).thenReturn("abc-123");

        mvc.perform(post("/test-plans").contentType(APPLICATION_JSON).content(VALID_PLAN_JSON))
           .andExpect(status().isAccepted())
           .andExpect(jsonPath("$.id").value("abc-123"))
           .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void postWithMissingRequiredFieldReturns400() throws Exception {
        mvc.perform(post("/test-plans").contentType(APPLICATION_JSON).content("{}"))
           .andExpect(status().isBadRequest());
    }

    @Test
    void getUnknownIdReturns404() throws Exception {
        when(store.find("missing")).thenReturn(Optional.empty());

        mvc.perform(get("/test-plans/missing")).andExpect(status().isNotFound());
    }

    @Test
    void getKnownIdReturnsItsStatus() throws Exception {
        when(store.find("abc-123")).thenReturn(Optional.of(/* TestPlanRecord with status IN_PROGRESS */));

        mvc.perform(get("/test-plans/abc-123"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.status").value("IN_PROGRESS"));
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `mvn -q -Dtest=TestPlanControllerTest test`
Expected: FAIL (`TestPlanController` doesn't exist).

- [ ] **Step 3: Implement**

`@PostMapping("/test-plans")` takes `@Valid @RequestBody TestPlanRequest`, calls `store.create(...)`, returns `ResponseEntity.accepted().body(new TestPlanAccepted().id(id).status("PENDING"))`. Bean Validation on the generated request model (already annotated from the contract) makes the missing-field case 400 automatically once `@Valid` is present. `@GetMapping("/test-plans/{id}")` calls `store.find(id)`, maps a present `TestPlanRecord` to `TestPlanStatus` (copy `id`/`status`/`hostname`/`startedAt`/`finishedAt`/`metricsByEvent`/`summary`), returns `ResponseEntity.ok(...)`; returns `ResponseEntity.notFound().build()` when empty.

- [ ] **Step 4: Run to verify it passes**

Run: `mvn -q -Dtest=TestPlanControllerTest test`
Expected: PASS.

- [ ] **Step 5: Full build**

Run: `mvn -q clean package`
Expected: `BUILD SUCCESS`, all tests pass.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/example/helloapp/stresstest/api src/test/java/com/example/helloapp/stresstest/api
git commit -m "feat: expose POST/GET /test-plans backed by the stress test engine"
```
