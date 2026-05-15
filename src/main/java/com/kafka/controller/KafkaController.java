package com.kafka.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import com.kafka.repository.PartitionService;
import com.kafka.service.KafkaTopicService;

@RestController
public class KafkaController {
	
	@Autowired
	private KafkaTopicService kafkaTopicService;
	
	@Autowired
	private PartitionService partitionService;
	
	@GetMapping("/topics/{topic}")
	public String getTopicDetails(@PathVariable String topic) {
		kafkaTopicService.fetchTopicDetails(topic);
		return "Topic details fetched successfully for topic: " + topic;
	}
	
	@GetMapping("/topics/{topic}/{partition}")
	public String getPartitionDetails(@PathVariable String topic,@PathVariable int partition) {
		partitionService.fetchPartitionDetails(topic,partition);
		return "Topic details fetched successfully for topic: " + topic;
	}

}
