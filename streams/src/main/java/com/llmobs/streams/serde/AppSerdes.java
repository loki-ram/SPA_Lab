package com.llmobs.streams.serde;

import com.llmobs.streams.model.*;
import org.apache.kafka.common.serialization.Serde;

public class AppSerdes {
    public static Serde<TelemetryEvent> telemetryEventSerde() {
        return JsonSerde.of(TelemetryEvent.class);
    }
    public static Serde<WindowMetric> windowMetricSerde() {
        return JsonSerde.of(WindowMetric.class);
    }
    public static Serde<WindowMetricAgg> windowMetricAggSerde() {
        return JsonSerde.of(WindowMetricAgg.class);
    }
    public static Serde<TraceState> traceStateSerde() {
        return JsonSerde.of(TraceState.class);
    }
    public static Serde<TraceSummary> traceSummarySerde() {
        return JsonSerde.of(TraceSummary.class);
    }
    public static Serde<AnomalyRecord> anomalyRecordSerde() {
        return JsonSerde.of(AnomalyRecord.class);
    }
    public static Serde<StatisticalState> statisticalStateSerde() {
        return JsonSerde.of(StatisticalState.class);
    }
}
