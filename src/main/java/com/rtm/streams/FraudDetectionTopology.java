package com.rtm.streams;

import com.rtm.config.KafkaTopicConfig;
import com.rtm.domain.AlertSeverity;
import com.rtm.domain.TransactionStatus;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonSerde;

@Configuration
@EnableKafkaStreams
public class FraudDetectionTopology {

    public static final String RULE_HIGH_AMOUNT = "HIGH_AMOUNT";
    public static final String RULE_VELOCITY_COUNT = "VELOCITY_COUNT";
    public static final String RULE_VELOCITY_AMOUNT = "VELOCITY_AMOUNT";

    @Bean
    public KStream<String, FraudAlertEvent> fraudDetectionStream(StreamsBuilder builder, FraudRulesProperties rules) {
        Serde<String> stringSerde = Serdes.String();
        JsonSerde<TransactionCdc> txSerde = new JsonSerde<>(TransactionCdc.class);
        JsonSerde<WindowAggregate> aggregateSerde = new JsonSerde<>(WindowAggregate.class);
        JsonSerde<FraudAlertEvent> alertSerde = new JsonSerde<>(FraudAlertEvent.class);

        KStream<String, TransactionCdc> newTransactions = builder
                .stream(KafkaTopicConfig.CDC_TRANSACTIONS_TOPIC, Consumed.with(stringSerde, txSerde))
                .filter((key, tx) -> tx != null
                        && tx.id() != null
                        && tx.userId() != null
                        && tx.amount() != null
                        && tx.status() == TransactionStatus.NEW);

        KStream<String, FraudAlertEvent> highAmountAlerts = newTransactions
                .filter((key, tx) -> tx.amount().compareTo(rules.highAmountThreshold()) >= 0)
                .map((key, tx) -> org.apache.kafka.streams.KeyValue.pair(
                        tx.id().toString(),
                        new FraudAlertEvent(
                                tx.id(),
                                tx.userId(),
                                RULE_HIGH_AMOUNT,
                                AlertSeverity.CRITICAL,
                                "Transaction amount " + tx.amount() + " " + tx.currency()
                                        + " exceeds single-transaction threshold " + rules.highAmountThreshold(),
                                java.time.Instant.now()
                        )
                ));

        TimeWindows slidingWindow = TimeWindows
                .ofSizeAndGrace(rules.windowSize(), java.time.Duration.ofSeconds(30))
                .advanceBy(rules.windowAdvance());

        KTable<Windowed<String>, WindowAggregate> userWindows = newTransactions
                .groupBy((key, tx) -> tx.userId().toString(), Grouped.with(stringSerde, txSerde))
                .windowedBy(slidingWindow)
                .aggregate(
                        WindowAggregate::empty,
                        (userId, tx, aggregate) -> aggregate.add(tx),
                        Materialized.with(stringSerde, aggregateSerde)
                );

        KStream<String, FraudAlertEvent> velocityCountAlerts = userWindows.toStream()
                .filter((window, agg) -> agg.lastTransactionId() != null
                        && agg.count() >= rules.velocityMaxCount())
                .map((window, agg) -> org.apache.kafka.streams.KeyValue.pair(
                        agg.lastTransactionId().toString(),
                        new FraudAlertEvent(
                                agg.lastTransactionId(),
                                Long.valueOf(window.key()),
                                RULE_VELOCITY_COUNT,
                                AlertSeverity.HIGH,
                                "User performed " + agg.count() + " transactions within "
                                        + rules.windowSize().toMinutes() + "-minute sliding window (max allowed: "
                                        + rules.velocityMaxCount() + ")",
                                java.time.Instant.now()
                        )
                ));

        KStream<String, FraudAlertEvent> velocityAmountAlerts = userWindows.toStream()
                .filter((window, agg) -> agg.lastTransactionId() != null
                        && agg.totalAmount().compareTo(rules.velocityMaxAmount()) >= 0)
                .map((window, agg) -> org.apache.kafka.streams.KeyValue.pair(
                        agg.lastTransactionId().toString(),
                        new FraudAlertEvent(
                                agg.lastTransactionId(),
                                Long.valueOf(window.key()),
                                RULE_VELOCITY_AMOUNT,
                                AlertSeverity.HIGH,
                                "User transaction volume reached " + agg.totalAmount() + " within "
                                        + rules.windowSize().toMinutes() + "-minute sliding window (limit: "
                                        + rules.velocityMaxAmount() + ")",
                                java.time.Instant.now()
                        )
                ));

        KStream<String, FraudAlertEvent> allAlerts = highAmountAlerts
                .merge(velocityCountAlerts)
                .merge(velocityAmountAlerts);

        allAlerts.to(KafkaTopicConfig.FRAUD_ALERTS_TOPIC, Produced.with(stringSerde, alertSerde));
        return allAlerts;
    }
}
