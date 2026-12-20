package com.example.orderlab;

import java.time.Instant;
import java.util.UUID;

public record OrderEvent(UUID eventId, String orderId, Type type, Instant occurredAt) {
    public enum Type {
        ORDER_PLACED,
        ORDER_CANCELLED
    }
}
