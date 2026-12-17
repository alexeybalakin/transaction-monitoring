package com.rtm;

import com.rtm.config.DebeziumConnectorProperties;
import com.rtm.streams.FraudRulesProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
@SpringBootApplication
@EnableConfigurationProperties({FraudRulesProperties.class, DebeziumConnectorProperties.class})
public class TransactionMonitoringApplication {

    public static void main(String[] args) {
        SpringApplication.run(TransactionMonitoringApplication.class, args);
    }
}
