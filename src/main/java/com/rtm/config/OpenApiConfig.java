package com.rtm.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI transactionMonitoringOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("Real-time Transaction Monitoring API")
                        .description("API for submitting financial transactions and investigating fraud alerts")
                        .version("1.0.0"));
    }
}
