package com.llmobs.streams.processors;

import com.llmobs.streams.model.AnomalyRecord;
import com.llmobs.streams.model.StatisticalState;
import com.llmobs.streams.model.TelemetryEvent;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

import java.util.UUID;

public class StatisticalDetector implements Processor<String, TelemetryEvent, String, AnomalyRecord> {
    private ProcessorContext<String, AnomalyRecord> context;
    private KeyValueStore<String, StatisticalState> stateStore;

    @Override
    public void init(ProcessorContext<String, AnomalyRecord> context) {
        this.context = context;
        this.stateStore = context.getStateStore("statistical-store");
    }

    @Override
    public void process(Record<String, TelemetryEvent> record) {
        TelemetryEvent ev = record.value();
        if (ev == null || !"completed".equals(ev.eventType) || "error".equals(ev.status)) return;
        
        String key = ev.getContextKey();
        StatisticalState state = stateStore.get(key);
        if (state == null) {
            state = new StatisticalState();
        }

        if (ev.latencyMs != null) {
            processLatency(ev, state, key, record.timestamp());
        }
        
        if ("llm_invocation".equals(ev.stage) && ev.totalTokens != null) {
            processTokens(ev, state, key, record.timestamp());
        }

        stateStore.put(key, state);
    }

    private void processLatency(TelemetryEvent ev, StatisticalState state, String key, long ts) {
        double val = ev.latencyMs;
        if (state.latencyBuffer.size() < 30) {
            state.latencyBuffer.add(val);
            return;
        }

        double median = state.latencyBuffer.getMedian();
        double mad = Math.max(state.latencyBuffer.getMad(median), 0.05 * median);
        if (mad == 0) mad = 1.0; 
        
        double z = 0.6745 * (val - median) / mad;
        boolean flagged = z > 3.5;
        state.addLatencyFlag(flagged);

        if (!flagged) {
            state.latencyBuffer.add(val);
        }

        if (state.getLatencyFlagsCount() >= 3) {
            long now = System.currentTimeMillis();
            if (now - state.lastLatencyEmitted > 120000) {
                String type = ("retrieval".equals(ev.stage) || "web_search".equals(ev.stage)) ? "retrieval_slowdown" : "latency_spike";
                emitAnomaly(ev, type, "latency", val, median, z, ts);
                state.lastLatencyEmitted = now;
            }
        }
    }

    private void processTokens(TelemetryEvent ev, StatisticalState state, String key, long ts) {
        double val = ev.totalTokens;
        if (state.tokenBuffer.size() < 30) {
            state.tokenBuffer.add(val);
            return;
        }

        double median = state.tokenBuffer.getMedian();
        double mad = Math.max(state.tokenBuffer.getMad(median), 0.05 * median);
        if (mad == 0) mad = 1.0; 
        
        double z = 0.6745 * (val - median) / mad;
        boolean flagged = z > 3.5;
        state.addTokenFlag(flagged);

        if (!flagged) {
            state.tokenBuffer.add(val);
        }

        if (state.getTokenFlagsCount() >= 3) {
            long now = System.currentTimeMillis();
            if (now - state.lastTokenEmitted > 120000) {
                emitAnomaly(ev, "token_anomaly", "total_tokens", val, median, z, ts);
                state.lastTokenEmitted = now;
            }
        }
    }

    private void emitAnomaly(TelemetryEvent ev, String type, String metric, double obs, double exp, double z, long ts) {
        AnomalyRecord a = new AnomalyRecord();
        a.anomalyId = UUID.randomUUID().toString();
        a.anomalyType = type;
        a.detectionMethod = "statistical";
        a.severity = z >= 7 ? "critical" : "warning";
        a.runId = ev.runId;
        a.workflowType = ev.workflowType;
        a.taskType = ev.taskType;
        a.agent = ev.agent;
        a.stage = ev.stage;
        a.model = ev.model;
        a.metric = metric;
        a.observedValue = obs;
        a.expectedBaseline = exp;
        a.score = z;
        a.traceId = ev.traceId;
        a.timestamp = ev.timestamp != null ? ev.timestamp : ts;
        a.detectedAt = System.currentTimeMillis();
        context.forward(new Record<>(ev.getContextKey(), a, ts));
    }
}
