package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public class TelemetryEvent {
    @JsonProperty("event_id") public String eventId;
    @JsonProperty("trace_id") public String traceId;
    @JsonProperty("span_id") public String spanId;
    @JsonProperty("parent_span_id") public String parentSpanId;
    @JsonProperty("run_id") public String runId;
    @JsonProperty("run_mode") public String runMode;
    @JsonProperty("workflow_type") public String workflowType;
    @JsonProperty("task_type") public String taskType;
    @JsonProperty("agent") public String agent;
    @JsonProperty("stage") public String stage;
    @JsonProperty("event_type") public String eventType;
    @JsonProperty("status") public String status;
    @JsonProperty("error_type") public String errorType;
    @JsonProperty("error_message") public String errorMessage;
    @JsonProperty("model") public String model;
    @JsonProperty("retrieval_source") public String retrievalSource;

    @JsonProperty("timestamp") public Long timestamp;
    @JsonProperty("start_timestamp") public Long startTimestamp;
    @JsonProperty("latency_ms") public Long latencyMs;

    @JsonProperty("input_tokens") public Integer inputTokens;
    @JsonProperty("output_tokens") public Integer outputTokens;
    @JsonProperty("total_tokens") public Integer totalTokens;
    @JsonProperty("retrieval_count") public Integer retrievalCount;
    @JsonProperty("retry_count") public Integer retryCount;

    @JsonProperty("fallback_used") public Boolean fallbackUsed;

    @JsonIgnore
    public String getContextKey() {
        String m = model == null ? "-" : model;
        return String.format("%s|%s|%s|%s|%s|%s", runMode, workflowType, taskType, agent, stage, m);
    }

    @JsonIgnore
    public boolean isValid() {
        return traceId != null && agent != null && stage != null && timestamp != null && eventType != null;
    }
}
