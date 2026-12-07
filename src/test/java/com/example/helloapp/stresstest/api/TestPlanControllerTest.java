package com.example.helloapp.stresstest.api;

import com.example.helloapp.stresstest.metrics.EventMetricsSnapshot;
import com.example.helloapp.stresstest.store.TestPlanRecord;
import com.example.helloapp.stresstest.store.TestPlanStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.Collections;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(TestPlanController.class)
class TestPlanControllerTest {

    private static final String VALID_PLAN_JSON = "{"
            + "\"name\":\"Prueba de carga\","
            + "\"threadGroups\":[{"
            + "\"name\":\"Alta de pedidos\","
            + "\"events\":[{"
            + "\"eventName\":\"orden-creada\","
            + "\"topic\":\"orders.created\","
            + "\"payload\":\"{\\\"orderId\\\":\\\"123\\\"}\""
            + "}],"
            + "\"stages\":[{"
            + "\"startThreads\":1,"
            + "\"initialDelaySeconds\":0,"
            + "\"startupTimeSeconds\":1,"
            + "\"holdTimeSeconds\":1,"
            + "\"shutdownTimeSeconds\":0"
            + "}]"
            + "}]"
            + "}";

    @MockBean
    TestPlanStore store;

    @Autowired
    MockMvc mvc;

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
        EventMetricsSnapshot summary = new EventMetricsSnapshot(10, 9, 1, 5, 8, 9, 10, 1, 20, 2.5);
        TestPlanRecord record = new TestPlanRecord(
                "abc-123",
                "IN_PROGRESS",
                "host-1",
                Instant.parse("2026-12-07T00:00:00Z"),
                null,
                null,
                Collections.emptyMap(),
                summary);
        when(store.find("abc-123")).thenReturn(Optional.of(record));

        mvc.perform(get("/test-plans/abc-123"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("IN_PROGRESS"));
    }

    @Test
    void getWithUnrecognizedStoredStatusStillReturnsTheRestOfTheRecord() throws Exception {
        TestPlanRecord record = new TestPlanRecord(
                "abc-123", "BOGUS", "host-1", null, null, null, Collections.emptyMap(), null);
        when(store.find("abc-123")).thenReturn(Optional.of(record));

        mvc.perform(get("/test-plans/abc-123"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value("abc-123"))
                .andExpect(jsonPath("$.hostname").value("host-1"));
    }
}
