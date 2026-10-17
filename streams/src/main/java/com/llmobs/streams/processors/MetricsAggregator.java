package com.llmobs.streams.processors;

import com.llmobs.streams.model.TelemetryEvent;
import com.llmobs.streams.model.WindowMetric;
import com.llmobs.streams.model.WindowMetricAgg;
import com.llmobs.streams.serde.AppSerdes;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.*;

import java.time.Duration;

public class MetricsAggregator {
    public static KStream<String, WindowMetric> build(KStream<String, TelemetryEvent> stream) {
        String windowDurationStr = System.getenv().getOrDefault("METRICS_WINDOW_SEC", "300");
        String gracePeriodStr = System.getenv().getOrDefault("METRICS_GRACE_SEC", "30");
        long windowSizeMs = Long.parseLong(windowDurationStr) * 1000;
        long graceMs = Long.parseLong(gracePeriodStr) * 1000;

        TimeWindows windows = TimeWindows.ofSizeAndGrace(Duration.ofMillis(windowSizeMs), Duration.ofMillis(graceMs));

        return stream
                .selectKey((k, v) -> v.getContextKey())
                .groupByKey(Grouped.with(Serdes.String(), AppSerdes.telemetryEventSerde()))
                .windowedBy(windows)
                .aggregate(
                        WindowMetricAgg::new,
                        (key, value, aggregate) -> {
                            aggregate.add(value);
                            return aggregate;
                        },
                        Materialized.with(Serdes.String(), AppSerdes.windowMetricAggSerde())
                )
                .toStream()
                .map((key, agg) -> {
                    long start = key.window().start();
                    long end = key.window().end();
                    WindowMetric metric = agg.toWindowMetric(start, end);
                    String newKey = metric.contextKey + "|" + start;
                    return KeyValue.pair(newKey, metric);
                });
    }
}
