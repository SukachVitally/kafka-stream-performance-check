package org.example.kafkastreamdemo.generator;

import org.example.kafkastreamdemo.config.AppProperties;
import org.example.kafkastreamdemo.model.EventType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/** Sends random JSON events, each with one of the 5 {@link EventType}s, to the input topic. */
@Component
public class EventGenerator {

    private static final String[] PAYMENT_METHODS = {"CARD", "PAYPAL", "BANK_TRANSFER"};
    private static final String[] COUNTRIES = {"UA", "PL", "DE", "US", "GB"};
    private static final String[] CARRIERS = {"DHL", "UPS", "FEDEX"};
    private static final String[] CHANNELS = {"EMAIL", "SMS", "PUSH"};

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final String inputTopic;

    public EventGenerator(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper, AppProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.inputTopic = properties.topics().input();
    }

    /** Sends {@code count} random events and waits until Kafka has acknowledged all of them. */
    public GenerationResult generate(int count) {
        Map<EventType, Long> countsByType = new EnumMap<>(EventType.class);
        List<CompletableFuture<?>> sends = new ArrayList<>(count);
        long start = System.nanoTime();

        for (int i = 0; i < count; i++) {
            EventType type = randomType();
            String id = UUID.randomUUID().toString();
            sends.add(kafkaTemplate.send(inputTopic, id, buildEvent(id, type)));
            countsByType.merge(type, 1L, Long::sum);
        }
        kafkaTemplate.flush();
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();

        return new GenerationResult(count, countsByType, Duration.ofNanos(System.nanoTime() - start));
    }

    /** Sends a raw value as-is, e.g. to test how malformed messages are handled. */
    public void sendRaw(String key, String value) {
        kafkaTemplate.send(inputTopic, key, value).join();
    }

    private String buildEvent(String id, EventType type) {
        ObjectNode event = jsonMapper.createObjectNode();
        event.put("id", id);
        event.put("type", type.name());
        event.put("createdAt", System.currentTimeMillis());
        event.set("payload", randomPayload(type));
        return jsonMapper.writeValueAsString(event);
    }

    private ObjectNode randomPayload(EventType type) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        ObjectNode payload = jsonMapper.createObjectNode();
        switch (type) {
            case ORDER_CREATED -> {
                payload.put("orderId", "ord-" + random.nextInt(1_000_000));
                payload.put("customerId", "cus-" + random.nextInt(10_000));
                payload.put("amount", randomAmount(random));
                payload.put("items", random.nextInt(1, 10));
            }
            case PAYMENT_PROCESSED -> {
                payload.put("paymentId", "pay-" + random.nextInt(1_000_000));
                payload.put("orderId", "ord-" + random.nextInt(1_000_000));
                payload.put("amount", randomAmount(random));
                payload.put("method", pick(PAYMENT_METHODS, random));
            }
            case USER_REGISTERED -> {
                int userId = random.nextInt(100_000);
                payload.put("userId", "usr-" + userId);
                payload.put("email", "user" + userId + (random.nextBoolean() ? "@example.com" : "@test.org"));
                payload.put("country", pick(COUNTRIES, random));
            }
            case SHIPMENT_DISPATCHED -> {
                payload.put("shipmentId", "shp-" + random.nextInt(1_000_000));
                payload.put("orderId", "ord-" + random.nextInt(1_000_000));
                payload.put("carrier", pick(CARRIERS, random));
                payload.put("weightKg", Math.round(random.nextDouble(0.1, 30) * 10) / 10.0);
            }
            case NOTIFICATION_SENT -> {
                payload.put("notificationId", "ntf-" + random.nextInt(1_000_000));
                payload.put("userId", "usr-" + random.nextInt(100_000));
                payload.put("channel", pick(CHANNELS, random));
            }
        }
        return payload;
    }

    private static EventType randomType() {
        EventType[] types = EventType.values();
        return types[ThreadLocalRandom.current().nextInt(types.length)];
    }

    private static double randomAmount(ThreadLocalRandom random) {
        return Math.round(random.nextDouble(5, 2000) * 100) / 100.0;
    }

    private static String pick(String[] values, ThreadLocalRandom random) {
        return values[random.nextInt(values.length)];
    }

    public record GenerationResult(int count, Map<EventType, Long> countsByType, Duration duration) {
    }
}
