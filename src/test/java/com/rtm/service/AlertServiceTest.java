package com.rtm.service;

import com.rtm.domain.AlertSeverity;
import com.rtm.domain.AlertStatus;
import com.rtm.domain.FraudAlert;
import com.rtm.domain.Transaction;
import com.rtm.domain.TransactionStatus;
import com.rtm.dto.AlertResponse;
import com.rtm.repository.FraudAlertRepository;
import com.rtm.repository.TransactionRepository;
import com.rtm.streams.FraudAlertEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AlertServiceTest {

    @Mock
    private FraudAlertRepository alertRepository;

    @Mock
    private TransactionRepository transactionRepository;

    @InjectMocks
    private AlertService alertService;

    @Test
    void shouldSaveCriticalAlertAndBlockTransaction() {
        UUID txId = UUID.randomUUID();
        Transaction tx = new Transaction(42L, new BigDecimal("6000"), "USD", "WIRE");
        when(alertRepository.existsByTransactionIdAndRuleCode(txId, "HIGH_AMOUNT")).thenReturn(false);
        when(transactionRepository.findById(txId)).thenReturn(Optional.of(tx));

        alertService.processFraudAlert(new FraudAlertEvent(
                txId, 42L, "HIGH_AMOUNT", AlertSeverity.CRITICAL, "High amount", Instant.now()
        ));

        ArgumentCaptor<FraudAlert> captor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(alertRepository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(AlertStatus.OPEN);
        assertThat(tx.getStatus()).isEqualTo(TransactionStatus.BLOCKED);
    }

    @Test
    void shouldMarkTransactionSuspiciousOnHighSeverity() {
        UUID txId = UUID.randomUUID();
        Transaction tx = new Transaction(42L, new BigDecimal("20"), "USD", "ONLINE");
        when(alertRepository.existsByTransactionIdAndRuleCode(txId, "VELOCITY_COUNT")).thenReturn(false);
        when(transactionRepository.findById(txId)).thenReturn(Optional.of(tx));

        alertService.processFraudAlert(new FraudAlertEvent(
                txId, 42L, "VELOCITY_COUNT", AlertSeverity.HIGH, "Too many transactions", Instant.now()
        ));

        assertThat(tx.getStatus()).isEqualTo(TransactionStatus.SUSPICIOUS);
    }

    @Test
    void shouldIgnoreDuplicateAlert() {
        UUID txId = UUID.randomUUID();
        when(alertRepository.existsByTransactionIdAndRuleCode(txId, "VELOCITY_COUNT")).thenReturn(true);

        alertService.processFraudAlert(new FraudAlertEvent(
                txId, 42L, "VELOCITY_COUNT", AlertSeverity.HIGH, "Duplicate", Instant.now()
        ));

        verify(alertRepository, never()).save(any());
        verify(transactionRepository, never()).findById(any());
    }

    @Test
    void shouldApproveTransactionWhenAlertMarkedFalsePositive() {
        UUID alertId = UUID.randomUUID();
        UUID txId = UUID.randomUUID();
        FraudAlert alert = new FraudAlert(txId, 42L, "VELOCITY_AMOUNT", AlertSeverity.HIGH, "Volume limit");
        Transaction tx = new Transaction(42L, new BigDecimal("100"), "USD", "POS");
        tx.setStatus(TransactionStatus.SUSPICIOUS);

        when(alertRepository.findById(alertId)).thenReturn(Optional.of(alert));
        when(transactionRepository.findById(txId)).thenReturn(Optional.of(tx));
        when(alertRepository.save(alert)).thenReturn(alert);

        AlertResponse response = alertService.updateStatus(alertId, AlertStatus.FALSE_POSITIVE, "Legitimate shopping");

        assertThat(response.status()).isEqualTo(AlertStatus.FALSE_POSITIVE);
        assertThat(tx.getStatus()).isEqualTo(TransactionStatus.APPROVED);
    }

    @Test
    void shouldConfirmTransactionWhenFraudConfirmed() {
        UUID alertId = UUID.randomUUID();
        UUID txId = UUID.randomUUID();
        FraudAlert alert = new FraudAlert(txId, 42L, "HIGH_AMOUNT", AlertSeverity.CRITICAL, "High amount");
        Transaction tx = new Transaction(42L, new BigDecimal("9000"), "USD", "WIRE");
        tx.setStatus(TransactionStatus.BLOCKED);

        when(alertRepository.findById(alertId)).thenReturn(Optional.of(alert));
        when(transactionRepository.findById(txId)).thenReturn(Optional.of(tx));
        when(alertRepository.save(alert)).thenReturn(alert);

        AlertResponse response = alertService.updateStatus(alertId, AlertStatus.CONFIRMED_FRAUD, "Stolen card");

        assertThat(response.status()).isEqualTo(AlertStatus.CONFIRMED_FRAUD);
        assertThat(tx.getStatus()).isEqualTo(TransactionStatus.CONFIRMED);
    }
}
