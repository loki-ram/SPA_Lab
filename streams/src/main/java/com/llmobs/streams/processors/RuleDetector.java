package com.llmobs.streams.processors;

import com.llmobs.streams.config.ThresholdConfig;
import com.llmobs.streams.model.AnomalyRecord;
import com.llmobs.streams.model.WindowMetric;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

import java.util.UUID;

public class RuleDetector implements Processor<String, WindowMetric, String, AnomalyRecord> {
    private final ThresholdConfig config;
    private ProcessorContext<String, AnomalyRecord> context;
    private KeyValueStore<String, String> dedupStore;

    public RuleDetector(ThresholdConfig config) {
        this.config = config;
    }

    @Override
    public void init(ProcessorContext<String, AnomalyRecord> context) {
        this.context = context;
        this.dedupStore = context.getStateStore("rule-dedup-store");
    }

    @Override
    public void process(Record<String, WindowMetric> record) {
        WindowMetric m = record.value();
        if (m == null) return;
        long ts = record.timestamp();

        checkAndEmit(m, "latency_spike", checkLatencySpike(m), ts);
        checkAndEmit(m, "retrieval_slowdown", checkRetrievalSlowdown(m), ts);
        checkAndEmit(m, "error_burst", checkErrorBurst(m), ts);
        checkAndEmit(m, "agent_failure", checkAgentFailure(m), ts);
        checkAndEmit(m, "token_anomaly", checkTokenAnomaly(m), ts);
        checkAndEmit(m, "retry_anomaly", checkRetryAnomaly(m), ts);
        checkAndEmit(m, "empty_retrieval", checkEmptyRetrieval(m), ts);
    }

    private void checkAndEmit(WindowMetric m, String anomalyType, AnomalyRecord anomaly, long ts) {
        if (anomaly != null) {
            String dedupKey = anomalyType + "|" + m.contextKey + "|" + m.windowStart;
            if (dedupStore.get(dedupKey) == null) {
                dedupStore.put(dedupKey, "emitted");
                context.forward(new Record<>(m.contextKey, anomaly, ts));
            }
        }
    }

    private AnomalyRecord baseAnomaly(WindowMetric m, String type, double obs, double exp, String metric) {
        AnomalyRecord a = new AnomalyRecord();
        a.anomalyId = UUID.randomUUID().toString();
        a.anomalyType = type;
        a.detectionMethod = "rule";
        a.runId = m.runMode; 
        a.workflowType = m.workflowType;
        a.taskType = m.taskType;
        a.agent = m.agent;
        a.stage = m.stage;
        a.model = m.model;
        a.metric = metric;
        a.observedValue = obs;
        a.expectedBaseline = exp;
        a.windowStart = m.windowStart;
        a.windowEnd = m.windowEnd;
        a.timestamp = m.windowEnd;
        a.detectedAt = System.currentTimeMillis();
        return a;
    }

    private AnomalyRecord checkLatencySpike(WindowMetric m) {
        if (!("llm_invocation".equals(m.stage) || "agent".equals(m.stage) || "workflow".equals(m.stage))) return null;
        if (m.count < 2) return null;
        long th = config.getLatencyThreshold(m.stage);
        if (m.latencyP95Ms > th) {
            AnomalyRecord a = baseAnomaly(m, "latency_spike", m.latencyP95Ms, th, "latency");
            a.severity = m.latencyP95Ms >= 2 * th ? "critical" : "warning";
            return a;
        }
        return null;
    }

    private AnomalyRecord checkRetrievalSlowdown(WindowMetric m) {
        if (!("retrieval".equals(m.stage) || "web_search".equals(m.stage))) return null;
        if (m.count < 2) return null;
        long th = config.getLatencyThreshold(m.stage);
        if (m.latencyP95Ms > th) {
            AnomalyRecord a = baseAnomaly(m, "retrieval_slowdown", m.latencyP95Ms, th, "latency");
            a.severity = m.latencyP95Ms >= 2 * th ? "critical" : "warning";
            return a;
        }
        return null;
    }

    private AnomalyRecord checkErrorBurst(WindowMetric m) {
        if ("agent".equals(m.stage)) return null;
        if (m.count < 3) return null;
        if (m.errorRate > 0.30) {
            AnomalyRecord a = baseAnomaly(m, "error_burst", m.errorRate, 0.30, "error_rate");
            a.severity = m.errorRate >= 0.5 ? "critical" : "warning";
            return a;
        }
        return null;
    }

    private AnomalyRecord checkAgentFailure(WindowMetric m) {
        if (!"agent".equals(m.stage)) return null;
        if (m.count < 2) return null;
        if (m.errorRate > 0.30) {
            AnomalyRecord a = baseAnomaly(m, "agent_failure", m.errorRate, 0.30, "error_rate");
            a.severity = m.errorRate >= 0.5 ? "critical" : "warning";
            return a;
        }
        return null;
    }

    private AnomalyRecord checkTokenAnomaly(WindowMetric m) {
        if (!"llm_invocation".equals(m.stage)) return null;
        if (m.count < 2) return null;
        double avg = (double) m.totalTokensSum / m.count;
        long th = config.getTokenThreshold();
        if (avg > th) {
            AnomalyRecord a = baseAnomaly(m, "token_anomaly", avg, th, "total_tokens");
            a.severity = avg >= 2 * th ? "critical" : "warning";
            return a;
        }
        return null;
    }

    private AnomalyRecord checkRetryAnomaly(WindowMetric m) {
        if (m.retrySum >= 2) {
            AnomalyRecord a = baseAnomaly(m, "retry_anomaly", m.retrySum, 0, "retry_count");
            a.severity = "warning";
            return a;
        }
        return null;
    }

    private AnomalyRecord checkEmptyRetrieval(WindowMetric m) {
        if (!"retrieval".equals(m.stage)) return null;
        if (m.emptyRetrievalCount >= 2) {
            AnomalyRecord a = baseAnomaly(m, "empty_retrieval", m.emptyRetrievalCount, 0, "empty_retrieval_count");
            a.severity = "warning";
            return a;
        }
        return null;
    }
}
