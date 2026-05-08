package com.kafka;


import com.kafka.util.CustomProducerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

import com.kafka.dto.ProductEvent;
import com.kafka.dto.UserEvent;

@Service
public class KafkaProducerServicee {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaProducerServicee(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String topic, String message) {

        kafkaTemplate.send(topic, message);

        System.out.println("Sent: " + message);
    }

    // User Created Event
    public void publishUserCreated(UserEvent event) {

        kafkaTemplate.send("user-created-topic", event);

        System.out.println("User Created Event Published");
    }

    // Product Created Event
    public void publishProductCreated(ProductEvent event) {

        CustomProducerRecord custom = new CustomProducerRecord("product-created-topic",0,null,"1234",event,null);
//        kafkaTemplate.send("product-created-topic", event);

        ProducerRecord<String, Object> record =
                custom.toProducerRecord();
                kafkaTemplate.send(record);

//        System.out.println("Product Created Event Published");
    }

    // Product Deleted Event
    public void publishProductDeleted(ProductEvent event) {

        kafkaTemplate.send("product-deleted-topic", event);

        System.out.println("Product Deleted Event Published");
    }
}