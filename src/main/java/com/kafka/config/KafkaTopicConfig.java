package com.kafka.config;

import org.springframework.context.annotation.Configuration;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    // USER CREATED TOPIC
    @Bean
    public NewTopic userCreatedTopic() {

        return TopicBuilder.name("user-created-topic")
                .partitions(3)
                .replicas(1)
                .compact()
                .build();
    }

    // PRODUCT CREATED TOPIC
    @Bean
    public NewTopic productCreatedTopic() {

        return TopicBuilder.name("product-created-topic")
                .partitions(5)
                .replicas(1)
                .config("retention.ms", "604800000") // 7 days
                .config("segment.bytes", "1073741824")
                .build();
    }

    // PRODUCT DELETED TOPIC
    @Bean
    public NewTopic productDeletedTopic() {

        return TopicBuilder.name("product-deleted-topic")
                .partitions(2)
                .replicas(1)
                .config("cleanup.policy", "delete")
                .config("retention.ms", "86400000") // 1 day
                .build();
    }
}