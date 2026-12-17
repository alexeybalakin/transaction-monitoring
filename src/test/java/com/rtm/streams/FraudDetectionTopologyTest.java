package com.rtm.streams;

import com.rtm.config.KafkaTopicConfig;
import com.rtm.domain.AlertSeverity;
import com.rtm.domain.TransactionStatus;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class FraudDetectionTopologyTest {

    @TempDir
    Path stateDir;

    private TopologyTestDriver driver;
    private TestInputTopic<String, TransactionCdc> inputTopic;
    private TestOutputTopic<String, FraudAlertEvent> outputTopic;

    @BeforeEach
    void setUp() {
        FraudRulesProperties rules = new FraudRulesProperties(
                new BigDecimal("5000.00"),
                5L,
                new BigDecimal("15000.00"),
                Duration.ofMinutes(5),
                Duration.ofMinutes(1)
        );

        StreamsBuilder builder = new StreamsBuilder();
        new FraudDetectionTopology().fraudDetectionStream(builder, rules);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "rtm-topology-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());

        driver = new TopologyTestDriver(builder.build(), props);
        inputTopic = driver.createInputTopic(
                KafkaTopicConfig.CDC_TRANSACTIONS_TOPIC,
                new StringSerializer(),
                new JsonSerde<>(TransactionCdc.class).serializer()
        );
        outputTopic = driver.createOutputTopic(
                KafkaTopicConfig.FRAUD_ALERTS_TOPIC,
                new StringDeserializer(),
                new JsonSerde<>(FraudAlertEvent.class).deserializer()
        );
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void shouldNotAlertForNormalActivity() {
        long base = Instant.parse("2026-01-01T10:00:00Z").toEpochMilli();
        inputTopic.pipeInput("1", tx(101L, "50.00", TransactionStatus.NEW), base);
        inputTopic.pipeInput("2", tx(101L, "75.00", TransactionStatus.NEW), base + 10_000);

        assertThat(outputTopic.isEmpty()).isTrue();
    }

    @Test
    void shouldTriggerHighAmountRule() {
        UUID id = UUID.randomUUID();
        long now = Instant.parse("2026-01-01T10:00:00Z").toEpochMilli();
        inputTopic.pipeInput(id.toString(), tx(id, 202L, "6000.00", TransactionStatus.NEW), now);

        List<FraudAlertEvent> alerts = outputTopic.readRecordsToList().stream().map(r -> r.value()).toList();
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).ruleCode()).isEqualTo(FraudDetectionTopology.RULE_HIGH_AMOUNT);
        assertThat(alerts.get(0).severity()).isEqualTo(AlertSeverity.CRITICAL);
        assertThat(alerts.get(0).transactionId()).isEqualTo(id);
        assertThat(alerts.get(0).userId()).isEqualTo(202L);
    }

    @Test
    void shouldTriggerVelocityCountRuleOnFifthTransaction() {
        long base = Instant.parse("2026-01-01T10:00:00Z").toEpochMilli();
        UUID lastId = null;
        for (int i = 0; i < 5; i++) {
            lastId = UUID.randomUUID();
            inputTopic.pipeInput(lastId.toString(), tx(lastId, 303L, "10.00", TransactionStatus.NEW), base + i * 10_000L);
        }

        final UUID expectedLastId = lastId;
        List<FraudAlertEvent> alerts = outputTopic.readRecordsToList().stream().map(r -> r.value()).toList();
        assertThat(alerts).anySatisfy(alert -> {
            assertThat(alert.ruleCode()).isEqualTo(FraudDetectionTopology.RULE_VELOCITY_COUNT);
            assertThat(alert.severity()).isEqualTo(AlertSeverity.HIGH);
            assertThat(alert.userId()).isEqualTo(303L);
            assertThat(alert.transactionId()).isEqualTo(expectedLastId);
            assertThat(alert.reason()).contains("5 transactions");
        });
    }

    @Test
    void shouldTriggerVelocityAmountRuleWithoutCountRule() {
        long base = Instant.parse("2026-01-01T10:00:00Z").toEpochMilli();
        for (int i = 0; i < 4; i++) {
            inputTopic.pipeInput(UUID.randomUUID().toString(), tx(404L, "4000.00", TransactionStatus.NEW), base + i * 5_000L);
        }

        List<FraudAlertEvent> alerts = outputTopic.readRecordsToList().stream().map(r -> r.value()).toList();
        assertThat(alerts).anySatisfy(alert -> {
            assertThat(alert.ruleCode()).isEqualTo(FraudDetectionTopology.RULE_VELOCITY_AMOUNT);
            assertThat(alert.reason()).contains("16000");
        });
        assertThat(alerts).noneMatch(alert -> alert.ruleCode().equals(FraudDetectionTopology.RULE_VELOCITY_COUNT));
    }

    @Test
    void shouldIgnoreTransactionsThatAreNotNew() {
        UUID id = UUID.randomUUID();
        long now = Instant.parse("2026-01-01T10:00:00Z").toEpochMilli();
        inputTopic.pipeInput(id.toString(), tx(id, 202L, "9000.00", TransactionStatus.SUSPICIOUS), now);

        assertThat(outputTopic.isEmpty()).isTrue();
    }

    @Test
    void shouldNotCountTransactionsOutsideSlidingWindow() {
        long base = Instant.parse("2026-01-01T10:00:00Z").toEpochMilli();
        for (int i = 0; i < 4; i++) {
            inputTopic.pipeInput(UUID.randomUUID().toString(), tx(505L, "10.00", TransactionStatus.NEW), base + i * 10_000L);
        }
        inputTopic.pipeInput(UUID.randomUUID().toString(), tx(505L, "10.00", TransactionStatus.NEW), base + Duration.ofMinutes(15).toMillis());

        List<FraudAlertEvent> alerts = outputTopic.readRecordsToList().stream().map(r -> r.value()).toList();
        assertThat(alerts).noneMatch(alert -> alert.ruleCode().equals(FraudDetectionTopology.RULE_VELOCITY_COUNT));
    }

    private TransactionCdc tx(Long userId, String amount, TransactionStatus status) {
        return tx(UUID.randomUUID(), userId, amount, status);
    }

    private TransactionCdc tx(UUID id, Long userId, String amount, TransactionStatus status) {
        return new TransactionCdc(id, userId, new BigDecimal(amount), "USD", "ONLINE", status, "2026-01-01T10:00:00Z");
    }
}
