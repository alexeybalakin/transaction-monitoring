package com.rtm.streams;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.rtm.domain.TransactionStatus;

import java.math.BigDecimal;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TransactionCdc(
        UUID id,
        @JsonProperty("user_id") Long userId,
        BigDecimal amount,
        String currency,
        String channel,
        TransactionStatus status,
        @JsonProperty("created_at") String createdAt
) {
}
