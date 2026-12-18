package org.example.kafkastreamdemo.model;

import java.util.Optional;

public enum EventType {
    ORDER_CREATED,
    PAYMENT_PROCESSED,
    USER_REGISTERED,
    SHIPMENT_DISPATCHED,
    NOTIFICATION_SENT;

    /** Topic suffix, e.g. ORDER_CREATED -> "order-created". */
    public String topicSuffix() {
        return name().toLowerCase().replace('_', '-');
    }

    public static Optional<EventType> parse(String value) {
        if (value == null) {
            return Optional.empty();
        }
        for (EventType type : values()) {
            if (type.name().equals(value)) {
                return Optional.of(type);
            }
        }
        return Optional.empty();
    }
}
