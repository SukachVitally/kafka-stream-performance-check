package org.example.kafkastreamdemo.stream;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.example.kafkastreamdemo.config.AppProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

/**
 * events.input ──▶ EventProcessor ──▶ events.&lt;type&gt;  (one topic per event type)
 *                                 └──▶ events.dlq      (bad JSON / unknown type)
 */
@Configuration
@EnableKafkaStreams
public class EventRoutingTopology {

    @Bean
    KStream<String, String> eventRoutingStream(StreamsBuilder builder, EventProcessor processor, AppProperties properties) {
        KStream<String, String> input = builder.stream(
                properties.topics().input(), Consumed.with(Serdes.String(), Serdes.String()));

        input.mapValues(processor::process)
                // The topic is chosen per message, from the result of the processor
                .to((key, routed, context) -> routed.topic(), Produced.with(Serdes.String(), RoutedEvent.SERDE));

        return input;
    }
}
