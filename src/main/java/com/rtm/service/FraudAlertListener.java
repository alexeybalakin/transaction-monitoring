package com.rtm.service;

import com.rtm.config.KafkaTopicConfig;
import com.rtm.streams.FraudAlertEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class FraudAlertListener {

    private final AlertService alertService;

    @KafkaListener(topics = KafkaTopicConfig.FRAUD_ALERTS_TOPIC, groupId = "rtm-alert-processor")
    public void onFraudAlert(FraudAlertEvent event) {
        alertService.processFraudAlert(event);
    }
}
