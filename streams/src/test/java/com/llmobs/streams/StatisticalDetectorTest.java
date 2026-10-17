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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class StatisticalDetectorTest {
    private TopologyTestDriver testDriver;
    private TestInputTopic<String, String> inputTopic;
    private TestOutputTopic<String, AnomalyRecord> anomaliesTopic;

    @BeforeEach
    public void setup() {
        ThresholdConfig config = new ThresholdConfig();
        Topology topology = new TopologyBuilder(config).build();
        Properties props = new Properties();
        props.put("application.id", "test-stat");
        props.put("bootstrap.servers", "dummy:1234");
        props.put("state.dir", "target/test-stat-state");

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
    public void testColdStartNoDetection() {
        for (int i = 0; i < 29; i++) {
            String ev = String.format("{\"trace_id\":\"t%d\",\"agent\":\"a1\",\"stage\":\"llm_invocation\",\"timestamp\":%d,\"event_type\":\"completed\",\"status\":\"success\",\"latency_ms\":100}", i, 1000 + i);
            inputTopic.pipeInput("t" + i, ev);
        }
        
        boolean foundStat = false;
        while (!anomaliesTopic.isEmpty()) {
            AnomalyRecord a = anomaliesTopic.readValue();
            if ("statistical".equals(a.detectionMethod)) {
                foundStat = true;
            }
        }
        assertFalse(foundStat, "Should not emit statistical anomaly during cold start");
    }
}
