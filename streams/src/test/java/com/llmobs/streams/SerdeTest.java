package com.llmobs.streams;

import com.llmobs.streams.model.TelemetryEvent;
import com.llmobs.streams.serde.AppSerdes;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class SerdeTest {
    @Test
    public void testTelemetryEventSerde() {
        TelemetryEvent event = new TelemetryEvent();
        event.traceId = "t1";
        event.agent = "a1";
        
        Serializer<TelemetryEvent> serializer = AppSerdes.telemetryEventSerde().serializer();
        Deserializer<TelemetryEvent> deserializer = AppSerdes.telemetryEventSerde().deserializer();
        
        byte[] bytes = serializer.serialize("topic", event);
        TelemetryEvent deserialized = deserializer.deserialize("topic", bytes);
        
        assertNotNull(deserialized);
        assertEquals("t1", deserialized.traceId);
        assertEquals("a1", deserialized.agent);
    }
}
