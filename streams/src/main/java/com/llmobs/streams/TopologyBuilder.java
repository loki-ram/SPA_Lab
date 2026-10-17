package com.llmobs.streams;

import com.llmobs.streams.config.ThresholdConfig;
import com.llmobs.streams.processors.*;
import com.llmobs.streams.serde.AppSerdes;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;

public class TopologyBuilder {
    private final ThresholdConfig thresholdConfig;

    public TopologyBuilder(ThresholdConfig thresholdConfig) {
        this.thresholdConfig = thresholdConfig;
    }

    public Topology build() {
        StreamsBuilder builder = new StreamsBuilder();

        StoreBuilder<?> ruleStoreBuilder = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore("rule-dedup-store"),
                Serdes.String(),
                Serdes.String()
        );
        builder.addStateStore(ruleStoreBuilder);

        StoreBuilder<?> statStoreBuilder = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore("statistical-store"),
                Serdes.String(),
                AppSerdes.statisticalStateSerde()
        );
        builder.addStateStore(statStoreBuilder);

        KStream<String, String> rawStream = builder.stream("llm-telemetry", 
            Consumed.with(Serdes.String(), Serdes.String()).withTimestampExtractor(new EventTimestampExtractor()));

        KStream<String, com.llmobs.streams.model.TelemetryEvent> telemetryStream = rawStream
                .mapValues(v -> {
                    try {
                        return new com.fasterxml.jackson.databind.ObjectMapper()
                                .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
                                .readValue(v, com.llmobs.streams.model.TelemetryEvent.class);
                    } catch (Exception e) {
                        return null;
                    }
                })
                .filter((k, v) -> v != null && v.isValid());

        // T2: Metrics
        KStream<String, com.llmobs.streams.model.WindowMetric> metricsStream = MetricsAggregator.build(telemetryStream);
        metricsStream.to("llm-metrics", Produced.with(Serdes.String(), AppSerdes.windowMetricSerde()));

        // T3: Trace Correlator
        KStream<String, com.llmobs.streams.model.TraceSummary> tracesStream = TraceCorrelator.build(telemetryStream);
        tracesStream.to("llm-traces", Produced.with(Serdes.String(), AppSerdes.traceSummarySerde()));

        // T4a: Rule Detector
        metricsStream.process(() -> new RuleDetector(thresholdConfig), "rule-dedup-store")
                .to("llm-anomalies", Produced.with(Serdes.String(), AppSerdes.anomalyRecordSerde()));

        // T4b: Statistical Detector
        telemetryStream
                .filter((k, v) -> "completed".equals(v.eventType) && !"error".equals(v.status))
                .selectKey((k, v) -> v.getContextKey())
                .repartition(org.apache.kafka.streams.kstream.Repartitioned.with(Serdes.String(), AppSerdes.telemetryEventSerde()))
                .process(() -> new StatisticalDetector(), "statistical-store")
                .to("llm-anomalies", Produced.with(Serdes.String(), AppSerdes.anomalyRecordSerde()));

        return builder.build();
    }
}
