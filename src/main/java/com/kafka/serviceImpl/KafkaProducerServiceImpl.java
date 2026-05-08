package com.kafka.serviceImpl;


import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.kafka.dto.ProductEvent;
import com.kafka.dto.UserEvent;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class KafkaProducerServiceImpl {

    private final KafkaTemplate<String, Object> kafkaTemplate = null;

    public void publishUserCreated(UserEvent event) {
        kafkaTemplate.send("user-created-topic", event);
    }

    public void publishProductCreated(ProductEvent event) {
        kafkaTemplate.send("product-created-topic", event);
    }

    public void publishProductDeleted(ProductEvent event) {
        kafkaTemplate.send("product-deleted-topic", event);
    }
}