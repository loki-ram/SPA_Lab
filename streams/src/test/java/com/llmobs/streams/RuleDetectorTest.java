package com.llmobs.streams;

import com.llmobs.streams.config.ThresholdConfig;
import com.llmobs.streams.model.AnomalyRecord;
import com.llmobs.streams.serde.AppSerdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RuleDetectorTest {
    private TopologyTestDriver testDriver;
    private TestInputTopic<String, String> inputTopic;
    private TestOutputTopic<String, AnomalyRecord> anomaliesTopic;

    @BeforeEach
    public void setup() {
        ThresholdConfig config = new ThresholdConfig();
        Topology topology = new TopologyBuilder(config).build();
        Properties props = new Properties();
        props.put("application.id", "test-rule");
        props.put("bootstrap.servers", "dummy:1234");
        props.put("state.dir", "target/test-rule-state");

        testDriver = new TopologyTestDriver(topology, props);
        inputTopic = testDriver.createInputTopic("llm-telemetry", new StringSerializer(), new StringSerializer());
        anomaliesTopic = testDriver.createOutputTopic("llm-anomalies", new StringDeserializer(), AppSerdes.anomalyRecordSerde().deserializer());
    }

    @AfterEach
    public void teardown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    @Test
    public void testLatencySpikeRule() {
        // We need 2 events to trigger the latency spike for llm_invocation
        String ev1 = "{\"trace_id\":\"t1\",\"agent\":\"a1\",\"stage\":\"llm_invocation\",\"timestamp\":1000,\"event_type\":\"completed\",\"status\":\"success\",\"latency_ms\":6000}";
        String ev2 = "{\"trace_id\":\"t2\",\"agent\":\"a1\",\"stage\":\"llm_invocation\",\"timestamp\":1001,\"event_type\":\"completed\",\"status\":\"success\",\"latency_ms\":7000}";
        
        inputTopic.pipeInput("t1", ev1);
        inputTopic.pipeInput("t2", ev2);
        
        boolean found = false;
        while (!anomaliesTopic.isEmpty()) {
            AnomalyRecord a = anomaliesTopic.readValue();
            if ("latency_spike".equals(a.anomalyType)) {
                found = true;
                break;
            }
        }
        assertEquals(true, found, "Should detect latency spike");
    }
}
