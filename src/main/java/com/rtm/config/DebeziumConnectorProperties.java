package com.rtm.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "rtm.connector")
public record DebeziumConnectorProperties(
        String name,
        String databaseHostname,
        String databasePort,
        String databaseName,
        String databaseUser,
        String databasePassword,
        String topicPrefix,
        String tableIncludeList
) {
}
