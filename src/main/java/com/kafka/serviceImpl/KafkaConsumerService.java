package com.kafka.serviceImpl;

import com.kafka.dto.ProductEvent;
import com.kafka.dto.UserEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerService {

    Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    // USER CREATED EVENT 
    @KafkaListener(
            topics = "user-created-topic",
            groupId = "group-1"
    )
    public void consumeUser(
            UserEvent event,

            @Header(KafkaHeaders.RECEIVED_TOPIC)
            String topic,

            @Header(KafkaHeaders.RECEIVED_PARTITION)
            int partition,

            @Header(KafkaHeaders.OFFSET)
            long offset,

            @Header(KafkaHeaders.RECEIVED_KEY)
            String key
    ) {

        log.info(
                """

                USER EVENT RECEIVED
                Topic      : {}
                Partition  : {}
                Offset     : {}
                Key        : {}
                Event      : {}

                """,
                topic,
                partition,
                offset,
                key,
                event
        );
    }

    // PRODUCT CREATED EVENT
    @KafkaListener(
            topics = "product-created-topic",
            groupId = "group-1"
    )
    public void consumeProductCreated(
            ProductEvent event,

            @Header(KafkaHeaders.RECEIVED_TOPIC)
            String topic,

            @Header(KafkaHeaders.RECEIVED_PARTITION)
            int partition,

            @Header(KafkaHeaders.OFFSET)
            long offset,

            @Header(KafkaHeaders.RECEIVED_KEY)
            String key
    ) {

        log.info(
                """

                PRODUCT CREATED EVENT RECEIVED
                Topic      : {}
                Partition  : {}
                Offset     : {}
                Key        : {}
                Event      : {}

                """,
                topic,
                partition,
                offset,
                key,
                event
        );
    }

    // PRODUCT DELETED EVENT
    @KafkaListener(
            topics = "product-deleted-topic",
            groupId = "group-1"
    )
    public void consumeProductDeleted(
            ProductEvent event,

            @Header(KafkaHeaders.RECEIVED_TOPIC)
            String topic,

            @Header(KafkaHeaders.RECEIVED_PARTITION)
            int partition,

            @Header(KafkaHeaders.OFFSET)
            long offset,

            @Header(KafkaHeaders.RECEIVED_KEY)
            String key
    ) {

        log.info(
                """

                PRODUCT DELETED EVENT RECEIVED
                Topic      : {}
                Partition  : {}
                Offset     : {}
                Key        : {}
                Event      : {}

                """,
                topic,
                partition,
                offset,
                key,
                event
        );
    }
}