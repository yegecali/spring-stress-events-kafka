package com.example.helloapp.stresstest.store;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.stresstest.metrics.EventMetricsSnapshot;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Redis-backed persistence for test plan configs, lifecycle status and
 * metrics.
 *
 * <p>Keys used, per plan id:
 * <ul>
 *   <li>{@code testplan:{id}:config} — the {@link TestPlanRequest}, as JSON.</li>
 *   <li>{@code testplan:{id}:status} — a hash with {@code status},
 *       {@code hostname}, {@code startedAt} and {@code finishedAt} fields.</li>
 *   <li>{@code testplan:{id}:metrics} — {@code {byEvent: {...}, summary: {...}}},
 *       as JSON, using the internal {@link EventMetricsSnapshot} shape.</li>
 *   <li>{@code testplan:{id}:claimCount} — an integer counter, incremented
 *       atomically by {@link #tryClaimSlot} each time an instance wants to
 *       run a plan that has a {@code maxInstances} cap.</li>
 * </ul>
 * plus a single Redis set, {@code testplan:pending}, tracking the ids of
 * plans that have been created but not yet claimed by a worker.
 *
 * <p>This store only ever touches the internal
 * {@code com.example.helloapp.stresstest.metrics.EventMetricsSnapshot} — it
 * never imports or references the generated OpenAPI model of the same
 * simple name; that conversion belongs to the HTTP controller layer.
 */
@Component
public class TestPlanStore {

    private static final String PENDING_SET_KEY = "testplan:pending";

    private static final String STATUS_FIELD = "status";
    private static final String HOSTNAME_FIELD = "hostname";
    private static final String STARTED_AT_FIELD = "startedAt";
    private static final String FINISHED_AT_FIELD = "finishedAt";

    private static final String STATUS_PENDING = "PENDING";
    private static final String STATUS_IN_PROGRESS = "IN_PROGRESS";
    private static final String STATUS_COMPLETED = "COMPLETED";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public TestPlanStore(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * Persists {@code plan} under a freshly generated id, marks it
     * {@code PENDING}, and adds it to the pending set.
     *
     * @return the new plan's id
     */
    public String create(TestPlanRequest plan) {
        String id = UUID.randomUUID().toString();

        redisTemplate.opsForValue().set(configKey(id), writeJson(plan, id));

        Map<String, String> statusFields = new HashMap<>();
        statusFields.put(STATUS_FIELD, STATUS_PENDING);
        redisTemplate.opsForHash().putAll(statusKey(id), statusFields);

        redisTemplate.opsForSet().add(PENDING_SET_KEY, id);

        return id;
    }

    /**
     * @return the ids of plans created but not yet claimed by a worker.
     */
    public Set<String> findPendingIds() {
        Set<String> members = redisTemplate.opsForSet().members(PENDING_SET_KEY);
        return members == null ? Collections.emptySet() : members;
    }

    /**
     * Marks {@code id} as claimed by {@code hostname} (moves its status to
     * {@code IN_PROGRESS}, records the hostname and start time) and removes
     * it from the pending set, so no instance - including the caller itself,
     * on a later tick - considers it again.
     */
    public void claim(String id, String hostname) {
        markClaimed(id, hostname);
        removeFromPending(id);
    }

    /**
     * Marks {@code id} as claimed by {@code hostname}, without touching the
     * pending set. Used for the {@code maxInstances}-capped path, where
     * removal from the pending set must wait until the cap is actually
     * reached (see {@link #incrementClaimCount}) so that instances other
     * than the first one still get a chance on a later tick.
     */
    public void markClaimed(String id, String hostname) {
        Map<String, String> updates = new HashMap<>();
        updates.put(STATUS_FIELD, STATUS_IN_PROGRESS);
        updates.put(HOSTNAME_FIELD, hostname);
        updates.put(STARTED_AT_FIELD, Instant.now().toString());
        redisTemplate.opsForHash().putAll(statusKey(id), updates);
    }

    /**
     * Removes {@code id} from the pending set. Safe to call even if it is
     * already gone (e.g. a plan that was never pending, or one already
     * removed by an earlier call).
     */
    public void removeFromPending(String id) {
        redisTemplate.opsForSet().remove(PENDING_SET_KEY, id);
    }

    /**
     * Atomically increments {@code id}'s claim counter via Redis
     * {@code INCR} (atomic even across concurrent callers on different
     * processes) and returns the resulting count. The caller compares this
     * against its {@code maxInstances}: the 1st through
     * {@code maxInstances}-th callers (count {@code <= maxInstances}) may
     * run the plan; every caller after that (count {@code > maxInstances})
     * must not. Each plan id has its own independent counter, which never
     * decrements - a given caller must call this at most once per plan (see
     * {@code TestPlanScheduler}'s own per-instance bookkeeping), since the
     * plan may still be in the pending set - and so still visible on a
     * later tick - until the cap is reached.
     */
    public long incrementClaimCount(String id) {
        Long count = redisTemplate.opsForValue().increment(claimCountKey(id));
        return count == null ? 1L : count;
    }

    /**
     * Stores the latest per-event and summary metrics snapshots for
     * {@code id}, overwriting whatever was stored before.
     */
    public void updateMetrics(String id, Map<String, EventMetricsSnapshot> byEvent, EventMetricsSnapshot summary) {
        MetricsPayload payload = new MetricsPayload();
        payload.byEvent = new LinkedHashMap<>();
        for (Map.Entry<String, EventMetricsSnapshot> entry : byEvent.entrySet()) {
            payload.byEvent.put(entry.getKey(), SnapshotDto.from(entry.getValue()));
        }
        payload.summary = SnapshotDto.from(summary);

        redisTemplate.opsForValue().set(metricsKey(id), writeJson(payload, id));
    }

    /**
     * Marks {@code id} as {@code COMPLETED}, finishing now.
     */
    public void complete(String id) {
        complete(id, Instant.now());
    }

    /**
     * Marks {@code id} as {@code COMPLETED} and records {@code finishedAt} as
     * its finish time (which may be earlier than the moment this is called,
     * e.g. when completion is only noticed on a later scheduler tick).
     */
    public void complete(String id, Instant finishedAt) {
        Map<String, String> updates = new HashMap<>();
        updates.put(STATUS_FIELD, STATUS_COMPLETED);
        updates.put(FINISHED_AT_FIELD, finishedAt.toString());
        redisTemplate.opsForHash().putAll(statusKey(id), updates);
    }

    /**
     * @return the current record for {@code id}, or empty if no plan with
     * that id has been {@link #create created}.
     */
    public Optional<TestPlanRecord> find(String id) {
        Map<Object, Object> statusEntries = redisTemplate.opsForHash().entries(statusKey(id));
        if (statusEntries == null || statusEntries.isEmpty()) {
            return Optional.empty();
        }

        String status = (String) statusEntries.get(STATUS_FIELD);
        String hostname = (String) statusEntries.get(HOSTNAME_FIELD);
        Instant startedAt = parseInstant(statusEntries.get(STARTED_AT_FIELD));
        Instant finishedAt = parseInstant(statusEntries.get(FINISHED_AT_FIELD));

        TestPlanRequest plan = readPlan(id);

        Map<String, EventMetricsSnapshot> metricsByEvent = Collections.emptyMap();
        EventMetricsSnapshot summary = null;
        MetricsPayload metricsPayload = readMetrics(id);
        if (metricsPayload != null) {
            metricsByEvent = new LinkedHashMap<>();
            if (metricsPayload.byEvent != null) {
                for (Map.Entry<String, SnapshotDto> entry : metricsPayload.byEvent.entrySet()) {
                    metricsByEvent.put(entry.getKey(), entry.getValue().toSnapshot());
                }
            }
            summary = metricsPayload.summary != null ? metricsPayload.summary.toSnapshot() : null;
        }

        return Optional.of(new TestPlanRecord(id, status, hostname, startedAt, finishedAt, plan, metricsByEvent, summary));
    }

    private TestPlanRequest readPlan(String id) {
        String json = redisTemplate.opsForValue().get(configKey(id));
        if (json == null) {
            return null;
        }
        try {
            return objectMapper.readValue(json, TestPlanRequest.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize test plan config for " + id, e);
        }
    }

    private MetricsPayload readMetrics(String id) {
        String json = redisTemplate.opsForValue().get(metricsKey(id));
        if (json == null) {
            return null;
        }
        try {
            return objectMapper.readValue(json, MetricsPayload.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize metrics for " + id, e);
        }
    }

    private String writeJson(Object value, String id) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize data for test plan " + id, e);
        }
    }

    private static Instant parseInstant(Object raw) {
        return raw == null ? null : Instant.parse((String) raw);
    }

    private static String configKey(String id) {
        return "testplan:" + id + ":config";
    }

    private static String statusKey(String id) {
        return "testplan:" + id + ":status";
    }

    private static String metricsKey(String id) {
        return "testplan:" + id + ":metrics";
    }

    private static String claimCountKey(String id) {
        return "testplan:" + id + ":claimCount";
    }

    /**
     * Wire shape for {@code testplan:{id}:metrics}: {@code {byEvent: {...}, summary: {...}}}.
     */
    private static class MetricsPayload {
        public Map<String, SnapshotDto> byEvent;
        public SnapshotDto summary;
    }

    /**
     * Plain JSON-friendly mirror of the internal {@link EventMetricsSnapshot}
     * (which has no default constructor/setters of its own), used only for
     * (de)serialization.
     */
    private static class SnapshotDto {
        public long sent;
        public long successful;
        public long failed;
        public long p50Millis;
        public long p90Millis;
        public long p95Millis;
        public long p99Millis;
        public long minMillis;
        public long maxMillis;
        public double eventsPerSecond;

        static SnapshotDto from(EventMetricsSnapshot snapshot) {
            SnapshotDto dto = new SnapshotDto();
            dto.sent = snapshot.getSent();
            dto.successful = snapshot.getSuccessful();
            dto.failed = snapshot.getFailed();
            dto.p50Millis = snapshot.getP50Millis();
            dto.p90Millis = snapshot.getP90Millis();
            dto.p95Millis = snapshot.getP95Millis();
            dto.p99Millis = snapshot.getP99Millis();
            dto.minMillis = snapshot.getMinMillis();
            dto.maxMillis = snapshot.getMaxMillis();
            dto.eventsPerSecond = snapshot.getEventsPerSecond();
            return dto;
        }

        EventMetricsSnapshot toSnapshot() {
            return new EventMetricsSnapshot(sent, successful, failed, p50Millis, p90Millis, p95Millis, p99Millis,
                    minMillis, maxMillis, eventsPerSecond);
        }
    }
}
