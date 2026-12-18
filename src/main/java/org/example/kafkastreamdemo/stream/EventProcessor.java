package org.example.kafkastreamdemo.stream;

import org.example.kafkastreamdemo.config.AppProperties;
import org.example.kafkastreamdemo.metrics.LatencyTracker;
import org.example.kafkastreamdemo.model.EventType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.util.Optional;

/**
 * Handles one input message: parses the JSON, reads its {@code type}, applies the type-specific logic,
 * records latency and decides which topic the result goes to. Bad messages go to the dead-letter topic.
 */
@Component
public class EventProcessor {

    private static final Logger log = LoggerFactory.getLogger(EventProcessor.class);

    private final JsonMapper jsonMapper;
    private final LatencyTracker latencyTracker;
    private final AppProperties.Topics topics;
    private final long delayMs;

    public EventProcessor(JsonMapper jsonMapper, LatencyTracker latencyTracker, AppProperties properties) {
        this.jsonMapper = jsonMapper;
        this.latencyTracker = latencyTracker;
        this.topics = properties.topics();
        this.delayMs = properties.handler().delayMs();
    }

    public RoutedEvent process(String rawValue) {
        long startNanos = System.nanoTime();

        ObjectNode event;
        try {
            JsonNode node = jsonMapper.readTree(rawValue);
            if (!(node instanceof ObjectNode objectNode)) {
                return toDlq(rawValue, "Message is not a JSON object");
            }
            event = objectNode;
        } catch (JacksonException e) {
            return toDlq(rawValue, "Invalid JSON: " + e.getOriginalMessage());
        } catch (IllegalArgumentException e) {
            return toDlq(rawValue, "Invalid JSON: " + e.getMessage());
        }

        String typeValue = event.path("type").asString("");
        Optional<EventType> type = EventType.parse(typeValue);
        if (type.isEmpty()) {
            return toDlq(rawValue, "Unknown event type: '" + typeValue + "'");
        }

        handle(type.get(), event);
        simulateWork();

        long processedAt = System.currentTimeMillis();
        long handlerMicros = (System.nanoTime() - startNanos) / 1_000;
        long endToEndMs = processedAt - event.path("createdAt").asLong(processedAt);

        event.put("processedAt", processedAt);
        event.put("endToEndLatencyMs", endToEndMs);
        event.put("handlerLatencyMicros", handlerMicros);
        latencyTracker.recordSuccess(type.get(), endToEndMs, handlerMicros, processedAt);

        return new RoutedEvent(topics.outputFor(type.get()), jsonMapper.writeValueAsString(event));
    }

    /** Type-specific business logic: each type adds its own derived fields. */
    private void handle(EventType type, ObjectNode event) {
        JsonNode payload = event.path("payload");
        ObjectNode result = event.putObject("result");
        switch (type) {
            case ORDER_CREATED -> {
                double amount = payload.path("amount").asDouble();
                result.put("totalWithVat", Math.round(amount * 1.2 * 100) / 100.0);
            }
            case PAYMENT_PROCESSED -> {
                double amount = payload.path("amount").asDouble();
                result.put("status", amount > 1500 ? "MANUAL_REVIEW" : "APPROVED");
            }
            case USER_REGISTERED -> {
                String email = payload.path("email").asString("");
                result.put("emailDomain", email.substring(email.indexOf('@') + 1));
            }
            case SHIPMENT_DISPATCHED -> {
                String carrier = payload.path("carrier").asString("");
                result.put("estimatedDeliveryDays", switch (carrier) {
                    case "DHL" -> 2;
                    case "UPS" -> 3;
                    default -> 5;
                });
            }
            case NOTIFICATION_SENT -> {
                String channel = payload.path("channel").asString("");
                result.put("priority", "SMS".equals(channel) ? "HIGH" : "NORMAL");
            }
        }
    }

    private void simulateWork() {
        if (delayMs <= 0) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private RoutedEvent toDlq(String rawValue, String reason) {
        log.debug("Sending message to DLQ: {}", reason);
        latencyTracker.recordFailure();
        ObjectNode dlq = jsonMapper.createObjectNode();
        dlq.put("error", reason);
        dlq.put("original", rawValue);
        dlq.put("failedAt", System.currentTimeMillis());
        return new RoutedEvent(topics.dlq(), jsonMapper.writeValueAsString(dlq));
    }
}
