package com.rtm.connector;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rtm.config.DebeziumConnectorProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
@RequiredArgsConstructor
@Slf4j
public class DebeziumConnectorRegistrar implements ApplicationRunner {

    private final DebeziumConnectorProperties properties;
    private final ObjectMapper objectMapper;

    @Value("${rtm.connector-auto-register:true}")
    private boolean autoRegister;

    @Value("${rtm.connect-url:http://localhost:8083}")
    private String connectUrl;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @Override
    public void run(ApplicationArguments args) {
        if (!autoRegister) {
            log.info("Automatic Debezium connector registration is disabled");
            return;
        }

        String baseUrl = connectUrl.endsWith("/") ? connectUrl.substring(0, connectUrl.length() - 1) : connectUrl;
        String connectorName = properties.name();

        for (int attempt = 1; attempt <= 30; attempt++) {
            try {
                HttpResponse<String> statusResponse = httpClient.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/connectors/" + connectorName))
                                .timeout(Duration.ofSeconds(5))
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString()
                );

                if (statusResponse.statusCode() == 200) {
                    log.info("Debezium connector '{}' is already registered", connectorName);
                    return;
                }

                if (statusResponse.statusCode() == 404) {
                    registerConnector(baseUrl);
                    return;
                }

                log.warn("Unexpected response from Kafka Connect (HTTP {}), retrying ({}/30)",
                        statusResponse.statusCode(), attempt);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Debezium connector registration interrupted");
                return;
            } catch (Exception e) {
                log.info("Kafka Connect is not ready yet (attempt {}/30): {}", attempt, e.getMessage());
            }

            sleep();
        }

        log.warn("Could not register Debezium connector '{}' automatically. "
                + "Register it manually using scripts/register-connector.sh", connectorName);
    }

    private void registerConnector(String baseUrl) throws Exception {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("connector.class", "io.debezium.connector.postgresql.PostgresConnector");
        config.put("database.hostname", properties.databaseHostname());
        config.put("database.port", properties.databasePort());
        config.put("database.dbname", properties.databaseName());
        config.put("database.user", properties.databaseUser());
        config.put("database.password", properties.databasePassword());
        config.put("topic.prefix", properties.topicPrefix());
        config.put("table.include.list", properties.tableIncludeList());
        config.put("plugin.name", "pgoutput");
        config.put("slot.name", "rtm_slot");
        config.put("publication.name", "rtm_pub");
        config.put("snapshot.mode", "initial");
        config.put("decimal.handling.mode", "string");
        config.put("transforms", "unwrap");
        config.put("transforms.unwrap.type", "io.debezium.transforms.ExtractNewRecordState");
        config.put("transforms.unwrap.drop.tombstones", "true");
        config.put("transforms.unwrap.delete.handling.mode", "drop");
        config.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        config.put("key.converter.schemas.enable", "false");
        config.put("value.converter.schemas.enable", "false");

        Map<String, Object> payload = Map.of(
                "name", properties.name(),
                "config", config
        );

        HttpResponse<String> response = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/connectors"))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(payload)))
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );

        if (response.statusCode() == 201 || response.statusCode() == 200) {
            log.info("Debezium connector '{}' registered successfully", properties.name());
        } else {
            log.error("Failed to register Debezium connector '{}': HTTP {} - {}",
                    properties.name(), response.statusCode(), response.body());
        }
    }

    private void sleep() {
        try {
            Thread.sleep(Duration.ofSeconds(5).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
