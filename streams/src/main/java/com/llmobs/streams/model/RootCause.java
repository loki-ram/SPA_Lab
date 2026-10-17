package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class RootCause {
    @JsonProperty("agent") public String agent;
    @JsonProperty("stage") public String stage;
    @JsonProperty("error_type") public String errorType;
}
