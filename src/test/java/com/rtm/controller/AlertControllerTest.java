package com.rtm.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rtm.domain.AlertSeverity;
import com.rtm.domain.AlertStatus;
import com.rtm.dto.AlertResponse;
import com.rtm.dto.UpdateAlertStatusRequest;
import com.rtm.service.AlertService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(AlertController.class)
class AlertControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private AlertService alertService;

    @Test
    void shouldReturnOpenAlerts() throws Exception {
        UUID alertId = UUID.randomUUID();
        AlertResponse alert = new AlertResponse(
                alertId, UUID.randomUUID(), 202L, "HIGH_AMOUNT", AlertSeverity.CRITICAL,
                "Amount exceeds limit", AlertStatus.OPEN, null, Instant.now(), Instant.now()
        );
        when(alertService.getAlerts(AlertStatus.OPEN, null)).thenReturn(List.of(alert));

        mockMvc.perform(get("/api/v1/alerts").param("status", "OPEN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(alertId.toString()))
                .andExpect(jsonPath("$[0].severity").value("CRITICAL"));
    }

    @Test
    void shouldUpdateAlertStatus() throws Exception {
        UUID alertId = UUID.randomUUID();
        AlertResponse updated = new AlertResponse(
                alertId, UUID.randomUUID(), 202L, "HIGH_AMOUNT", AlertSeverity.CRITICAL,
                "Amount exceeds limit", AlertStatus.CONFIRMED_FRAUD, "Stolen card", Instant.now(), Instant.now()
        );
        when(alertService.updateStatus(eq(alertId), any(), any())).thenReturn(updated);

        mockMvc.perform(patch("/api/v1/alerts/{id}/status", alertId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new UpdateAlertStatusRequest(AlertStatus.CONFIRMED_FRAUD, "Stolen card")
                        )))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CONFIRMED_FRAUD"))
                .andExpect(jsonPath("$.analystComment").value("Stolen card"));
    }
}
