package com.sentinelstream.flink.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sentinelstream.flink.models.IncidentEvent;
import org.apache.flink.streaming.connectors.kafka.KafkaSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;

/**
 * Kafka serialization schema for IncidentEvent.
 */
public class IncidentSerializationSchema implements KafkaSerializationSchema<IncidentEvent> {

    private final String topic;
    private transient ObjectMapper objectMapper;

    public IncidentSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(IncidentEvent incident, @Nullable Long timestamp) {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
            objectMapper.registerModule(new JavaTimeModule());
        }
        try {
            byte[] key = incident.getServiceName().getBytes(StandardCharsets.UTF_8);
            byte[] value = objectMapper.writeValueAsBytes(incident);
            return new ProducerRecord<>(topic, key, value);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize incident", e);
        }
    }
}
