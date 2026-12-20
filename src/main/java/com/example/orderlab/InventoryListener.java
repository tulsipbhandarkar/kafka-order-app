package com.example.orderlab;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryListener {
    private static final Logger log = LoggerFactory.getLogger(InventoryListener.class);
    private static final String GROUP_ID = "inventory";

    private final ObjectMapper json;

    public InventoryListener(ObjectMapper json) {
        this.json = json;
    }

    // Kafka tracks the group's committed position separately for each partition.
    @KafkaListener(topics = OrderLabApplication.ORDERS_TOPIC, groupId = GROUP_ID)
    public void onOrder(ConsumerRecord<String, String> record) throws JsonProcessingException {
        OrderEvent event = json.readValue(record.value(), OrderEvent.class);
        log.info("group={} topic={} partition={} offset={} key={} eventId={} type={}",
                GROUP_ID, record.topic(), record.partition(), record.offset(),
                record.key(), event.eventId(), event.type());
    }
}
