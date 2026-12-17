package com.rtm.streams;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;
import java.time.Duration;

@ConfigurationProperties(prefix = "rtm.rules")
public record FraudRulesProperties(
        BigDecimal highAmountThreshold,
        long velocityMaxCount,
        BigDecimal velocityMaxAmount,
        Duration windowSize,
        Duration windowAdvance
) {
}
