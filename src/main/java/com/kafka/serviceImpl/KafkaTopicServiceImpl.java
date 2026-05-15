package com.kafka.serviceImpl;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.springframework.stereotype.Service;

import com.kafka.service.KafkaTopicService;

import java.util.List;
import java.util.Map;

@Service
public class KafkaTopicServiceImpl implements KafkaTopicService {
//Spring sends request via AdminClient.
    private final AdminClient adminClient;

    public KafkaTopicServiceImpl(AdminClient adminClient) {
        this.adminClient = adminClient;
    }
    
    @Override
    public void fetchTopicDetails(String topic) {
    try {

        DescribeTopicsResult result =
                adminClient.describeTopics(
                        List.of(topic)
                );

        TopicDescription description =
                result.topicNameValues()
                        .get("product-created-topic")
                        .get();

        System.out.println("Topic Name : " + description.name());

        description.partitions().forEach(partition -> {

            System.out.println(
                    "Partition : " + partition.partition()
            );

            System.out.println(
                    "Leader : " + partition.leader()
            );

            System.out.println(
                    "Replicas : " + partition.replicas()
            );

            System.out.println(
                    "ISR : " + partition.isr()
            );

            System.out.println("--------------------------------");
        });

    } catch (Exception e) {

        e.printStackTrace();
    }

}

}