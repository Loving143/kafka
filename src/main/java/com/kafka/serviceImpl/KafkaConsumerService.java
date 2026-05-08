package com.kafka.serviceImpl;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.kafka.dto.ProductEvent;
import com.kafka.dto.UserEvent;

import lombok.extern.slf4j.Slf4j;


@Service
@Slf4j
public class KafkaConsumerService {
    Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);
    @KafkaListener(topics = "user-created-topic", groupId = "group-1")
    public void consumeUser(UserEvent event) {
        log.info("USER EVENT RECEIVED : {}", event);

    }

    @KafkaListener(topics = "product-created-topic", groupId = "group-1")
    public void consumeProductCreated(ProductEvent event) {

        log.info("PRODUCT CREATED EVENT : {}", event);
    }

    @KafkaListener(topics = "product-deleted-topic", groupId = "group-1")
    public void consumeProductDeleted(ProductEvent event) {

        log.info("PRODUCT DELETED EVENT : {}", event);
    }
}