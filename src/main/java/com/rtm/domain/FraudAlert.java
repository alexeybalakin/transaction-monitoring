package com.rtm.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(
        name = "fraud_alerts",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_alert_transaction_rule",
                columnNames = {"transaction_id", "rule_code"}
        ),
        indexes = {
                @Index(name = "idx_alerts_user_id", columnList = "user_id"),
                @Index(name = "idx_alerts_status", columnList = "status")
        }
)
@Getter
@Setter
@NoArgsConstructor
public class FraudAlert {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "transaction_id", nullable = false, updatable = false)
    private UUID transactionId;

    @Column(name = "user_id", nullable = false, updatable = false)
    private Long userId;

    @Column(name = "rule_code", nullable = false, length = 64, updatable = false)
    private String ruleCode;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private AlertSeverity severity;

    @Column(nullable = false, length = 1000)
    private String reason;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private AlertStatus status = AlertStatus.OPEN;

    @Column(name = "analyst_comment", length = 1000)
    private String analystComment;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt = Instant.now();

    public FraudAlert(UUID transactionId, Long userId, String ruleCode, AlertSeverity severity, String reason) {
        this.transactionId = transactionId;
        this.userId = userId;
        this.ruleCode = ruleCode;
        this.severity = severity;
        this.reason = reason;
    }
}
