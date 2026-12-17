package com.rtm.dto;

import com.rtm.domain.AlertSeverity;
import com.rtm.domain.AlertStatus;
import com.rtm.domain.FraudAlert;

import java.time.Instant;
import java.util.UUID;

public record AlertResponse(
        UUID id,
        UUID transactionId,
        Long userId,
        String ruleCode,
        AlertSeverity severity,
        String reason,
        AlertStatus status,
        String analystComment,
        Instant createdAt,
        Instant updatedAt
) {
    public static AlertResponse from(FraudAlert alert) {
        return new AlertResponse(
                alert.getId(),
                alert.getTransactionId(),
                alert.getUserId(),
                alert.getRuleCode(),
                alert.getSeverity(),
                alert.getReason(),
                alert.getStatus(),
                alert.getAnalystComment(),
                alert.getCreatedAt(),
                alert.getUpdatedAt()
        );
    }
}
