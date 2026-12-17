package com.rtm.repository;

import com.rtm.domain.AlertStatus;
import com.rtm.domain.FraudAlert;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface FraudAlertRepository extends JpaRepository<FraudAlert, UUID> {

    List<FraudAlert> findByStatusOrderByCreatedAtDesc(AlertStatus status);

    List<FraudAlert> findByUserIdOrderByCreatedAtDesc(Long userId);

    boolean existsByTransactionIdAndRuleCode(UUID transactionId, String ruleCode);
}
