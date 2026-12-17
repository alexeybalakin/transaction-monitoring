package com.rtm.streams;

import com.rtm.domain.AlertSeverity;

import java.time.Instant;
import java.util.UUID;

public record FraudAlertEvent(
        UUID transactionId,
        Long userId,
        String ruleCode,
        AlertSeverity severity,
        String reason,
        Instant triggeredAt
) {
}
