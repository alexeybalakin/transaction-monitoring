package com.rtm.service;

import com.rtm.domain.AlertSeverity;
import com.rtm.domain.AlertStatus;
import com.rtm.domain.FraudAlert;
import com.rtm.domain.Transaction;
import com.rtm.domain.TransactionStatus;
import com.rtm.dto.AlertResponse;
import com.rtm.exception.ResourceNotFoundException;
import com.rtm.repository.FraudAlertRepository;
import com.rtm.repository.TransactionRepository;
import com.rtm.streams.FraudAlertEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class AlertService {

    private final FraudAlertRepository alertRepository;
    private final TransactionRepository transactionRepository;

    @Transactional
    public void processFraudAlert(FraudAlertEvent event) {
        if (event == null || event.transactionId() == null || event.ruleCode() == null) {
            log.warn("Ignoring malformed fraud alert event: {}", event);
            return;
        }

        if (alertRepository.existsByTransactionIdAndRuleCode(event.transactionId(), event.ruleCode())) {
            return;
        }

        FraudAlert alert = new FraudAlert(
                event.transactionId(),
                event.userId(),
                event.ruleCode(),
                event.severity(),
                event.reason()
        );
        alertRepository.save(alert);

        transactionRepository.findById(event.transactionId()).ifPresent(tx -> {
            if (tx.getStatus() == TransactionStatus.NEW) {
                tx.setStatus(event.severity() == AlertSeverity.CRITICAL
                        ? TransactionStatus.BLOCKED
                        : TransactionStatus.SUSPICIOUS);
            }
        });

        log.info("Fraud alert recorded: rule={}, severity={}, transactionId={}, userId={}",
                event.ruleCode(), event.severity(), event.transactionId(), event.userId());
    }

    @Transactional(readOnly = true)
    public List<AlertResponse> getAlerts(AlertStatus status, Long userId) {
        List<FraudAlert> alerts;
        if (status != null) {
            alerts = alertRepository.findByStatusOrderByCreatedAtDesc(status);
        } else if (userId != null) {
            alerts = alertRepository.findByUserIdOrderByCreatedAtDesc(userId);
        } else {
            alerts = alertRepository.findAll();
        }
        return alerts.stream().map(AlertResponse::from).toList();
    }

    @Transactional(readOnly = true)
    public AlertResponse getById(UUID id) {
        return alertRepository.findById(id)
                .map(AlertResponse::from)
                .orElseThrow(() -> new ResourceNotFoundException("Alert not found: " + id));
    }

    @Transactional
    public AlertResponse updateStatus(UUID id, AlertStatus newStatus, String comment) {
        FraudAlert alert = alertRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException("Alert not found: " + id));

        alert.setStatus(newStatus);
        alert.setAnalystComment(comment);
        alert.setUpdatedAt(Instant.now());

        if (newStatus == AlertStatus.CONFIRMED_FRAUD || newStatus == AlertStatus.FALSE_POSITIVE) {
            transactionRepository.findById(alert.getTransactionId()).ifPresent(tx -> {
                tx.setStatus(newStatus == AlertStatus.CONFIRMED_FRAUD
                        ? TransactionStatus.CONFIRMED
                        : TransactionStatus.APPROVED);
            });
        }

        return AlertResponse.from(alertRepository.save(alert));
    }
}
