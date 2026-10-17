package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class WindowMetric {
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
    @JsonProperty("error_rate") public double errorRate;

    @JsonProperty("latency_avg_ms") public long latencyAvgMs;
    @JsonProperty("latency_p50_ms") public long latencyP50Ms;
    @JsonProperty("latency_p95_ms") public long latencyP95Ms;
    @JsonProperty("latency_p99_ms") public long latencyP99Ms;
    @JsonProperty("latency_max_ms") public long latencyMaxMs;

    @JsonProperty("input_tokens_sum") public long inputTokensSum;
    @JsonProperty("output_tokens_sum") public long outputTokensSum;
    @JsonProperty("total_tokens_sum") public long totalTokensSum;

    @JsonProperty("retry_sum") public int retrySum;
    @JsonProperty("retrieval_count_sum") public int retrievalCountSum;
    @JsonProperty("empty_retrieval_count") public int emptyRetrievalCount;

    @JsonProperty("window_start") public long windowStart;
    @JsonProperty("window_end") public long windowEnd;
}
