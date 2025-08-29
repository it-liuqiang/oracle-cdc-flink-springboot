package com.example.oracledcflink.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "flink.kafka")
public class KafkaConfig {
    private String bootstrapServers;
    private String defaultTopic;
}


