package com.example.orderlab;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;

    public OrderController(KafkaTemplate<String, String> kafka, ObjectMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    @PostMapping("/{orderId}/place")
    public CompletableFuture<PublishedOrder> place(@PathVariable("orderId") String orderId)
            throws JsonProcessingException {
        return publish(orderId, OrderEvent.Type.ORDER_PLACED);
    }

    @PostMapping("/{orderId}/cancel")
    public CompletableFuture<PublishedOrder> cancel(@PathVariable("orderId") String orderId)
            throws JsonProcessingException {
        return publish(orderId, OrderEvent.Type.ORDER_CANCELLED);
    }

    private CompletableFuture<PublishedOrder> publish(String orderId, OrderEvent.Type type)
            throws JsonProcessingException {
        // The event ID identifies this occurrence. The order ID is the routing key.
        OrderEvent event = new OrderEvent(UUID.randomUUID(), orderId, type, Instant.now());
        String payload = json.writeValueAsString(event);

        // With a fixed partition count, the same key routes to the same partition.
        // The HTTP response waits for the broker acknowledgment, independently of the listener.
        CompletableFuture<PublishedOrder> response = new CompletableFuture<>();
        try {
            kafka.send(OrderLabApplication.ORDERS_TOPIC, orderId, payload)
                    .whenComplete((result, error) -> {
                        if (error != null) {
                            response.completeExceptionally(brokerUnavailable(error));
                            return;
                        }
                        var metadata = result.getRecordMetadata();
                        response.complete(new PublishedOrder(
                                event, metadata.topic(), metadata.partition(), metadata.offset()));
                    });
        } catch (org.springframework.kafka.KafkaException | org.apache.kafka.common.KafkaException error) {
            // Some failures happen before send() can return a future.
            throw brokerUnavailable(error);
        }
        return response;
    }

    private ResponseStatusException brokerUnavailable(Throwable cause) {
        return new ResponseStatusException(
                HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish was not confirmed", cause);
    }

    public record PublishedOrder(OrderEvent event, String topic, int partition, long offset) {}
}
