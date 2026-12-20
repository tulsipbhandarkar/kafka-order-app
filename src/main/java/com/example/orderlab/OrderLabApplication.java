package com.example.orderlab;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class OrderLabApplication {
    static final String ORDERS_TOPIC = "orders";

    public static void main(String[] args) {
        SpringApplication.run(OrderLabApplication.class, args);
    }

    @Bean
    NewTopic ordersTopic() {
        // Three partitions let us observe routing. One replica fits our single local broker.
        return TopicBuilder.name(ORDERS_TOPIC).partitions(3).replicas(1).build();
    }
}
