package com.kafka.repository;

public interface PartitionService {

	void fetchPartitionDetails(String topic,Integer partition);
}
