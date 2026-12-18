package org.example.kafkastreamdemo.stream;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

import java.nio.charset.StandardCharsets;

/** A handled event together with the topic it must be written to. Only {@code json} is written to Kafka. */
public record RoutedEvent(String topic, String json) {

    /** Writes the JSON value only; the topic is used for routing and is not part of the message. */
    public static final Serde<RoutedEvent> SERDE = Serdes.serdeFrom(
            (topic, event) -> event == null ? null : event.json().getBytes(StandardCharsets.UTF_8),
            (topic, bytes) -> {
                throw new UnsupportedOperationException("RoutedEvent is write-only");
            });
}
