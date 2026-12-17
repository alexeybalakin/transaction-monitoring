package com.rtm.dto;

import com.rtm.domain.Transaction;
import com.rtm.domain.TransactionStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record TransactionResponse(
        UUID id,
        Long userId,
        BigDecimal amount,
        String currency,
        String channel,
        TransactionStatus status,
        Instant createdAt
) {
    public static TransactionResponse from(Transaction tx) {
        return new TransactionResponse(
                tx.getId(),
                tx.getUserId(),
                tx.getAmount(),
                tx.getCurrency(),
                tx.getChannel(),
                tx.getStatus(),
                tx.getCreatedAt()
        );
    }
}
