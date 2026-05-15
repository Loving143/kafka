package com.kafka.serviceImpl;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

import com.kafka.repository.PartitionService;

@Service
public class PartitionReaderServiceImpl implements PartitionService {

	@Override
	public void fetchPartitionDetails(String topic, Integer partitionNumber) {
		   Properties props = new Properties();

	        props.put(
	                "bootstrap.servers",
	                "localhost:9092"
	        );

	        props.put(
	                "group.id",
	                "partition-reader-group"
	        );

	        props.put(
	                "key.deserializer",
	                "org.apache.kafka.common.serialization.StringDeserializer"
	        );

	        props.put(
	                "value.deserializer",
	                "org.apache.kafka.common.serialization.StringDeserializer"
	        );

	        props.put(
	                "auto.offset.reset",
	                "earliest"
	        );

	        KafkaConsumer<String, String> consumer =
	                new KafkaConsumer<>(props);

	        TopicPartition partitionn =
	                new TopicPartition(
	                		topic,
	                        partitionNumber
	                );

	        // ASSIGN SPECIFIC PARTITION
	        consumer.assign(
	                Collections.singletonList(partitionn)
	        );

	        // START FROM BEGINNING
	        consumer.seekToBeginning(
	                Collections.singletonList(partitionn)
	        );

	        ConsumerRecords<String, String> records =
	                consumer.poll(Duration.ofSeconds(5));

	        for (ConsumerRecord<String, String> record : records) {

	            System.out.println(
	                    "Partition : " + record.partition()
	            );

	            System.out.println(
	                    "Offset : " + record.offset()
	            );

	            System.out.println(
	                    "Key : " + record.key()
	            );

	            System.out.println(
	                    "Value : " + record.value()
	            );

	            System.out.println(
	                    "Timestamp : " + record.timestamp()
	            );

	            System.out.println(
	                    "--------------------------------"
	            );
	        }

	        consumer.close();
		
	}
}