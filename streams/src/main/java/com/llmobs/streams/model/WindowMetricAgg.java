package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class WindowMetricAgg {
    @JsonProperty("context_key") public String contextKey;
    @JsonProperty("run_mode") public String runMode;
    @JsonProperty("workflow_type") public String workflowType;
    @JsonProperty("task_type") public String taskType;
    @JsonProperty("agent") public String agent;
    @JsonProperty("stage") public String stage;
    @JsonProperty("model") public String model;

    @JsonProperty("count") public int count;
    @JsonProperty("error_count") public int errorCount;
    @JsonProperty("degraded_count") public int degradedCount;

    @JsonProperty("latency_sum") public long latencySum;
    @JsonProperty("latencies") public List<Long> latencies = new ArrayList<>();

    @JsonProperty("input_tokens_sum") public long inputTokensSum;
    @JsonProperty("output_tokens_sum") public long outputTokensSum;
    @JsonProperty("total_tokens_sum") public long totalTokensSum;

    @JsonProperty("retry_sum") public int retrySum;
    @JsonProperty("retrieval_count_sum") public int retrievalCountSum;
    @JsonProperty("empty_retrieval_count") public int emptyRetrievalCount;

    public void add(TelemetryEvent event) {
        if (this.contextKey == null) {
            this.contextKey = event.getContextKey();
            this.runMode = event.runMode;
            this.workflowType = event.workflowType;
            this.taskType = event.taskType;
            this.agent = event.agent;
            this.stage = event.stage;
            this.model = event.model;
        }
        
        if ("completed".equals(event.eventType)) {
            this.count++;
            if ("error".equals(event.status)) this.errorCount++;
            if ("degraded".equals(event.status)) this.degradedCount++;
            
            if (event.latencyMs != null) {
                this.latencySum += event.latencyMs;
                if (this.latencies.size() < 1000) {
                    this.latencies.add(event.latencyMs);
                }
            }
            
            if (event.inputTokens != null) this.inputTokensSum += event.inputTokens;
            if (event.outputTokens != null) this.outputTokensSum += event.outputTokens;
            if (event.totalTokens != null) this.totalTokensSum += event.totalTokens;
            
            if (event.retryCount != null) this.retrySum += event.retryCount;
            if (event.retrievalCount != null) {
                this.retrievalCountSum += event.retrievalCount;
                if (event.retrievalCount == 0 && "retrieval".equals(event.stage)) {
                    this.emptyRetrievalCount++;
                }
            }
        }
    }

    public WindowMetric toWindowMetric(long windowStart, long windowEnd) {
        WindowMetric m = new WindowMetric();
        m.contextKey = this.contextKey;
        m.runMode = this.runMode;
        m.workflowType = this.workflowType;
        m.taskType = this.taskType;
        m.agent = this.agent;
        m.stage = this.stage;
        m.model = this.model;
        m.count = this.count;
        m.errorCount = this.errorCount;
        m.degradedCount = this.degradedCount;
        m.errorRate = count > 0 ? (double) errorCount / count : 0.0;
        
        m.latencyAvgMs = count > 0 ? latencySum / count : 0;
        
        if (!latencies.isEmpty()) {
            List<Long> sorted = new ArrayList<>(latencies);
            Collections.sort(sorted);
            int size = sorted.size();
            m.latencyP50Ms = sorted.get((int) Math.ceil(50.0 / 100 * size) - 1);
            m.latencyP95Ms = sorted.get((int) Math.ceil(95.0 / 100 * size) - 1);
            m.latencyP99Ms = sorted.get((int) Math.ceil(99.0 / 100 * size) - 1);
            m.latencyMaxMs = sorted.get(size - 1);
        }
        
        m.inputTokensSum = this.inputTokensSum;
        m.outputTokensSum = this.outputTokensSum;
        m.totalTokensSum = this.totalTokensSum;
        m.retrySum = this.retrySum;
        m.retrievalCountSum = this.retrievalCountSum;
        m.emptyRetrievalCount = this.emptyRetrievalCount;
        m.windowStart = windowStart;
        m.windowEnd = windowEnd;
        return m;
    }
}
