package com.llmobs.streams.processors;

import com.llmobs.streams.model.TelemetryEvent;
import com.llmobs.streams.model.TraceState;
import com.llmobs.streams.model.TraceSummary;
import com.llmobs.streams.serde.AppSerdes;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.*;

public class TraceCorrelator {
    public static KStream<String, TraceSummary> build(KStream<String, TelemetryEvent> stream) {
        return stream
                .selectKey((k, v) -> v.traceId)
                .groupByKey(Grouped.with(Serdes.String(), AppSerdes.telemetryEventSerde()))
                .aggregate(
                        TraceState::new,
                        (key, value, aggregate) -> {
                            aggregate.addEvent(value);
                            return aggregate;
                        },
                        Materialized.with(Serdes.String(), AppSerdes.traceStateSerde())
                )
                .toStream()
                .filter((key, state) -> state.isComplete())
                .mapValues(TraceState::toTraceSummary);
    }
}
