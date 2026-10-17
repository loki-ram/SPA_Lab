package com.llmobs.streams;

import com.llmobs.streams.config.ThresholdConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, System.getenv().getOrDefault("APPLICATION_ID", "llm-observability-streams"));
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Integer.parseInt(System.getenv().getOrDefault("NUM_STREAM_THREADS", "2")));
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 10485760);
        props.put(StreamsConfig.STATE_DIR_CONFIG, System.getenv().getOrDefault("STATE_DIR", "data/streams-state"));

        ThresholdConfig thresholdConfig = new ThresholdConfig();
        TopologyBuilder builder = new TopologyBuilder(thresholdConfig);
        Topology topology = builder.build();

        log.info("Topology: \n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        final CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down streams...");
            thresholdConfig.shutdown();
            streams.close();
            latch.countDown();
        }));

        try {
            streams.start();
            log.info("Kafka Streams started successfully");
            latch.await();
        } catch (Throwable e) {
            log.error("Error running streams", e);
            System.exit(1);
        }
        System.exit(0);
    }
}
