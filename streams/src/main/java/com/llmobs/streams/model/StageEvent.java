package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class StageEvent {
    @JsonProperty("agent") public String agent;
    @JsonProperty("stage") public String stage;
    @JsonProperty("status") public String status;
    @JsonProperty("error_type") public String errorType;
    @JsonProperty("start_timestamp") public long startTimestamp;
    @JsonProperty("latency_ms") public long latencyMs;
}
