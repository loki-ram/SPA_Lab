package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

public class TraceSummary {
    @JsonProperty("trace_id") public String traceId;
    @JsonProperty("task_type") public String taskType;
    @JsonProperty("run_id") public String runId;
    @JsonProperty("status") public String status;
    @JsonProperty("propagation_chain") public String propagationChain;
    @JsonProperty("start_timestamp") public long startTimestamp;
    @JsonProperty("end_timestamp") public long endTimestamp;
    @JsonProperty("total_latency_ms") public long totalLatencyMs;
    @JsonProperty("failed_stage_count") public int failedStageCount;
    @JsonProperty("stage_timeline") public List<StageEvent> stageTimeline;
    @JsonProperty("root_cause") public RootCause rootCause;
    @JsonProperty("affected_downstream") public List<String> affectedDownstream;
    @JsonProperty("slowest_stage") public SlowestStage slowestStage;
}
