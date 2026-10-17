package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class SlowestStage {
    @JsonProperty("agent") public String agent;
    @JsonProperty("stage") public String stage;
    @JsonProperty("latency_ms") public long latencyMs;
}
