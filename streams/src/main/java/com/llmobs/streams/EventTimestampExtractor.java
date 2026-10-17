package com.llmobs.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmobs.streams.model.TelemetryEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EventTimestampExtractor implements TimestampExtractor {
    private static final Logger log = LoggerFactory.getLogger(EventTimestampExtractor.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        Long timestamp = null;
        if (record.value() instanceof TelemetryEvent) {
            timestamp = ((TelemetryEvent) record.value()).timestamp;
        } else if (record.value() instanceof String) {
            try {
                JsonNode timestampNode = OBJECT_MAPPER.readTree((String) record.value()).get("timestamp");
                if (timestampNode != null && timestampNode.isNumber()) {
                    timestamp = timestampNode.longValue();
                }
            } catch (Exception e) {
                log.warn("Unable to parse event timestamp for key {}", record.key(), e);
            }
        }
        if (timestamp != null && timestamp > 0) {
            return timestamp;
        }
        log.warn("Using partition time for event without valid timestamp: {}", record.key());
        return partitionTime >= 0 ? partitionTime : record.timestamp();
    }
}
