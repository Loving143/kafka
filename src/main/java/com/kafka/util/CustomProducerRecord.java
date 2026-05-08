package com.kafka.util;

import com.kafka.dto.ProductEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;

import java.util.Date;

public class CustomProducerRecord {

    private String topic;
    private Integer partition ;
    private Headers headers;
    private String key;
    private Object value;
    private long timeStamp;

    public CustomProducerRecord(String productCreatedTopic, int partition, Object o, String key, ProductEvent event, Object o1) {
        this.topic = productCreatedTopic;
        this.partition = partition;
        this.headers = null;
        this.key = key;
        this.value = event;
        this.timeStamp = 10;

    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public Integer getPartition() {
        return partition;
    }

    public void setPartition(Integer partition) {
        this.partition = partition;
    }

    public Headers getHeaders() {
        return headers;
    }

    public void setHeaders(Headers headers) {
        this.headers = headers;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public Object getValue() {
        return value;
    }

    public void setValue(Object value) {
        this.value = value;
    }

    public long getTimeStamp() {
        return timeStamp;
    }

    public void setTimeStamp(long timeStamp) {
        this.timeStamp = timeStamp;
    }

    public ProducerRecord<String, Object> toProducerRecord() {
        return new ProducerRecord<>(
                topic,
                partition,
                key,
                value
        );
    }
}
