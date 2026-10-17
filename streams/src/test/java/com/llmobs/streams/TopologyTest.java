package com.llmobs.streams;

import com.llmobs.streams.config.ThresholdConfig;
import com.llmobs.streams.model.TelemetryEvent;
import com.llmobs.streams.model.WindowMetric;
import com.llmobs.streams.model.TraceSummary;
import com.llmobs.streams.serde.AppSerdes;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

public class TopologyTest {
    private TopologyTestDriver testDriver;
    private TestInputTopic<String, String> inputTopic;
    private TestOutputTopic<String, WindowMetric> metricsTopic;
    private TestOutputTopic<String, TraceSummary> tracesTopic;

    @BeforeEach
    public void setup() {
        ThresholdConfig config = new ThresholdConfig();
        Topology topology = new TopologyBuilder(config).build();
        Properties props = new Properties();
        props.put("application.id", "test");
        props.put("bootstrap.servers", "dummy:1234");
        props.put("state.dir", "target/test-state");

        testDriver = new TopologyTestDriver(topology, props);
        inputTopic = testDriver.createInputTopic("llm-telemetry", new StringSerializer(), new StringSerializer());
        metricsTopic = testDriver.createOutputTopic("llm-metrics", new StringDeserializer(), AppSerdes.windowMetricSerde().deserializer());
        tracesTopic = testDriver.createOutputTopic("llm-traces", new StringDeserializer(), AppSerdes.traceSummarySerde().deserializer());
    }

    @AfterEach
    public void teardown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    @Test
    public void testT1_ValidEventPasses() {
        String json = "{\"trace_id\":\"t1\",\"agent\":\"a1\",\"stage\":\"s1\",\"timestamp\":1000,\"event_type\":\"completed\",\"status\":\"success\"}";
        inputTopic.pipeInput("t1", json);
        
        assertFalse(metricsTopic.isEmpty());
    }

    @Test
    public void testT1_MalformedEventDropped() {
        String json = "{\"trace_id\":null}";
        inputTopic.pipeInput("t1", json);
        
        assertTrue(metricsTopic.isEmpty());
    }

    @Test
    public void testT3_TraceCorrelation() {
        String event1 = "{\"trace_id\":\"t2\",\"agent\":\"a1\",\"stage\":\"retrieval\",\"timestamp\":1000,\"event_type\":\"completed\",\"status\":\"success\",\"latency_ms\":100}";
        String event2 = "{\"trace_id\":\"t2\",\"agent\":\"a1\",\"stage\":\"agent\",\"timestamp\":1100,\"event_type\":\"completed\",\"status\":\"success\",\"latency_ms\":200}";
        String event3 = "{\"trace_id\":\"t2\",\"agent\":\"workflow_agent\",\"stage\":\"workflow\",\"timestamp\":1300,\"event_type\":\"completed\",\"status\":\"success\",\"latency_ms\":300}";
        
        inputTopic.pipeInput("t2", event1);
        inputTopic.pipeInput("t2", event2);
        assertTrue(tracesTopic.isEmpty(), "Should not emit until workflow event arrives");
        
        inputTopic.pipeInput("t2", event3);
        assertFalse(tracesTopic.isEmpty());
        
        TraceSummary summary = tracesTopic.readValue();
        assertEquals("t2", summary.traceId);
        assertEquals(3, summary.stageTimeline.size());
        assertEquals("success", summary.status);
    }
}
