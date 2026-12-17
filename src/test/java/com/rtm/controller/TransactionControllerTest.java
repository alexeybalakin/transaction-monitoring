package com.rtm.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rtm.domain.TransactionStatus;
import com.rtm.dto.CreateTransactionRequest;
import com.rtm.dto.TransactionResponse;
import com.rtm.exception.ResourceNotFoundException;
import com.rtm.service.TransactionService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(TransactionController.class)
class TransactionControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private TransactionService transactionService;

    @Test
    void shouldCreateTransaction() throws Exception {
        UUID id = UUID.randomUUID();
        CreateTransactionRequest request = new CreateTransactionRequest(1001L, new BigDecimal("150.00"), "USD", "ONLINE");
        TransactionResponse response = new TransactionResponse(
                id, 1001L, new BigDecimal("150.00"), "USD", "ONLINE", TransactionStatus.NEW, Instant.now()
        );
        when(transactionService.create(any())).thenReturn(response);

        mockMvc.perform(post("/api/v1/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value(id.toString()))
                .andExpect(jsonPath("$.userId").value(1001))
                .andExpect(jsonPath("$.status").value("NEW"));
    }

    @Test
    void shouldReturn400ForInvalidPayload() throws Exception {
        String invalidJson = """
                {"userId": 1001, "amount": -5, "currency": "US", "channel": ""}
                """;

        mockMvc.perform(post("/api/v1/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.amount").exists())
                .andExpect(jsonPath("$.fieldErrors.currency").exists());
    }

    @Test
    void shouldReturn404WhenTransactionMissing() throws Exception {
        UUID id = UUID.randomUUID();
        when(transactionService.getById(id)).thenThrow(new ResourceNotFoundException("Transaction not found: " + id));

        mockMvc.perform(get("/api/v1/transactions/{id}", id))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));
    }
}
