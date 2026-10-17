package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class TraceState {
    @JsonProperty("trace_id") public String traceId;
    @JsonProperty("task_type") public String taskType;
    @JsonProperty("run_id") public String runId;
    @JsonProperty("stages") public List<StageEvent> stages = new ArrayList<>();
    @JsonProperty("workflow_received") public boolean workflowReceived = false;

    public void addEvent(TelemetryEvent event) {
        if (this.traceId == null) this.traceId = event.traceId;
        if (this.taskType == null && event.taskType != null) this.taskType = event.taskType;
        if (this.runId == null && event.runId != null) this.runId = event.runId;
        
        if ("completed".equals(event.eventType)) {
            StageEvent se = new StageEvent();
            se.agent = event.agent;
            se.stage = event.stage;
            se.status = event.status;
            se.errorType = event.errorType;
            se.startTimestamp = event.startTimestamp != null ? event.startTimestamp : (event.timestamp != null ? event.timestamp : 0);
            se.latencyMs = event.latencyMs != null ? event.latencyMs : 0;
            stages.add(se);
            
            if ("workflow".equals(event.stage)) {
                this.workflowReceived = true;
            }
        }
    }

    public boolean isComplete() {
        return workflowReceived;
    }

    public TraceSummary toTraceSummary() {
        TraceSummary summary = new TraceSummary();
        summary.traceId = this.traceId;
        summary.taskType = this.taskType;
        summary.runId = this.runId;
        
        stages.sort(Comparator.comparingLong(s -> s.startTimestamp));
        summary.stageTimeline = new ArrayList<>(this.stages);
        
        long minStart = Long.MAX_VALUE;
        long maxEnd = Long.MIN_VALUE;
        
        StageEvent rootCauseEvent = null;
        SlowestStage slowest = null;
        
        for (StageEvent se : summary.stageTimeline) {
            if ("error".equals(se.status)) {
                summary.failedStageCount++;
                if (rootCauseEvent == null || se.startTimestamp < rootCauseEvent.startTimestamp) {
                    rootCauseEvent = se;
                }
            }
            if (!"agent".equals(se.stage) && !"workflow".equals(se.stage)) {
                if (slowest == null || se.latencyMs > slowest.latencyMs) {
                    slowest = new SlowestStage();
                    slowest.agent = se.agent;
                    slowest.stage = se.stage;
                    slowest.latencyMs = se.latencyMs;
                }
            }
            
            minStart = Math.min(minStart, se.startTimestamp);
            maxEnd = Math.max(maxEnd, se.startTimestamp + se.latencyMs);
        }
        
        summary.startTimestamp = minStart == Long.MAX_VALUE ? 0 : minStart;
        summary.endTimestamp = maxEnd == Long.MIN_VALUE ? 0 : maxEnd;
        summary.totalLatencyMs = summary.endTimestamp - summary.startTimestamp;
        
        summary.slowestStage = slowest;
        
        if (rootCauseEvent != null) {
            summary.rootCause = new RootCause();
            summary.rootCause.agent = rootCauseEvent.agent;
            summary.rootCause.stage = rootCauseEvent.stage;
            summary.rootCause.errorType = rootCauseEvent.errorType;
            
            long rootCauseEnd = rootCauseEvent.startTimestamp + rootCauseEvent.latencyMs;
            List<String> downstreams = new ArrayList<>();
            for (StageEvent se : summary.stageTimeline) {
                if (("error".equals(se.status) || "degraded".equals(se.status)) && se.startTimestamp >= rootCauseEnd && "agent".equals(se.stage)) {
                    if (!downstreams.contains(se.agent)) {
                        downstreams.add(se.agent);
                    }
                }
            }
            summary.affectedDownstream = downstreams;
            
            // Build propagation chain
            StringBuilder chain = new StringBuilder();
            chain.append(rootCauseEvent.agent).append(".").append(rootCauseEvent.stage)
                 .append("(").append(rootCauseEvent.errorType != null ? rootCauseEvent.errorType : "error").append(")");
            
            for (StageEvent se : summary.stageTimeline) {
                if (se.startTimestamp >= rootCauseEnd && ("error".equals(se.status) || "degraded".equals(se.status))) {
                    chain.append(" -> ").append(se.stage).append("(").append(se.status).append(")");
                }
            }
            summary.propagationChain = chain.toString();
            summary.status = "error";
        } else {
            summary.status = summary.stageTimeline.stream().anyMatch(s -> "degraded".equals(s.status)) ? "degraded" : "success";
            summary.affectedDownstream = new ArrayList<>();
        }
        
        return summary;
    }
}
