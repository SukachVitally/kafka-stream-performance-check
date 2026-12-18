package org.example.kafkastreamdemo.config;

import org.example.kafkastreamdemo.model.EventType;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("app")
public record AppProperties(Topics topics, Handler handler) {

    public record Topics(String input, String outputPrefix, String dlq, int partitions) {

        public String outputFor(EventType type) {
            return outputPrefix + type.topicSuffix();
        }
    }

    public record Handler(long delayMs) {
    }
}
