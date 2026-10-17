package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class StatisticalState {
    @JsonProperty("latency_buffer") public CircularBuffer latencyBuffer = new CircularBuffer(100);
    @JsonProperty("token_buffer") public CircularBuffer tokenBuffer = new CircularBuffer(100);
    @JsonProperty("latency_flags") public boolean[] latencyFlags = new boolean[5];
    @JsonProperty("token_flags") public boolean[] tokenFlags = new boolean[5];
    @JsonProperty("last_latency_emitted") public long lastLatencyEmitted = 0;
    @JsonProperty("last_token_emitted") public long lastTokenEmitted = 0;
    @JsonProperty("latency_sample_count") public int latencySampleCount = 0;
    @JsonProperty("token_sample_count") public int tokenSampleCount = 0;
    
    @JsonProperty("latency_flag_idx") public int latencyFlagIdx = 0;
    @JsonProperty("token_flag_idx") public int tokenFlagIdx = 0;

    public void addLatencyFlag(boolean flag) {
        latencyFlags[latencyFlagIdx] = flag;
        latencyFlagIdx = (latencyFlagIdx + 1) % 5;
    }
    
    public void addTokenFlag(boolean flag) {
        tokenFlags[tokenFlagIdx] = flag;
        tokenFlagIdx = (tokenFlagIdx + 1) % 5;
    }
    
    public int getLatencyFlagsCount() {
        int count = 0;
        for (boolean b : latencyFlags) if (b) count++;
        return count;
    }
    
    public int getTokenFlagsCount() {
        int count = 0;
        for (boolean b : tokenFlags) if (b) count++;
        return count;
    }
}
