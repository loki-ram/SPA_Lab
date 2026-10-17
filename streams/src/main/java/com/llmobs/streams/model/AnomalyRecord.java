package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class AnomalyRecord {
    @JsonProperty("anomaly_id") public String anomalyId;
    @JsonProperty("anomaly_type") public String anomalyType;
    @JsonProperty("detection_method") public String detectionMethod;
    @JsonProperty("severity") public String severity;
    @JsonProperty("run_id") public String runId;
    @JsonProperty("workflow_type") public String workflowType;
    @JsonProperty("task_type") public String taskType;
    @JsonProperty("agent") public String agent;
    @JsonProperty("stage") public String stage;
    @JsonProperty("model") public String model;
    @JsonProperty("metric") public String metric;
    @JsonProperty("observed_value") public double observedValue;
    @JsonProperty("expected_baseline") public double expectedBaseline;
    @JsonProperty("score") public double score;
    @JsonProperty("window_start") public Long windowStart;
    @JsonProperty("window_end") public Long windowEnd;
    @JsonProperty("trace_id") public String traceId;
    @JsonProperty("timestamp") public long timestamp;
    @JsonProperty("detected_at") public long detectedAt;
}
