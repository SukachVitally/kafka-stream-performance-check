package org.example.kafkastreamdemo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.example.kafkastreamdemo.model.EventType;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.ArrayList;
import java.util.List;

/** Creates the input topic, one output topic per event type, and the dead-letter topic on startup. */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    KafkaAdmin.NewTopics appTopics(AppProperties properties) {
        AppProperties.Topics topics = properties.topics();
        List<NewTopic> all = new ArrayList<>();
        all.add(topic(topics.input(), topics.partitions()));
        for (EventType type : EventType.values()) {
            all.add(topic(topics.outputFor(type), topics.partitions()));
        }
        all.add(topic(topics.dlq(), 1));
        return new KafkaAdmin.NewTopics(all.toArray(NewTopic[]::new));
    }

    private static NewTopic topic(String name, int partitions) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }
}
