package com.llmobs.streams.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class ThresholdConfig {
    private static final Logger log = LoggerFactory.getLogger(ThresholdConfig.class);
    
    public static class Thresholds {
        public Map<String, Long> latencyThresholds = new HashMap<>();
        public long tokenThreshold = 1000;
        
        public Thresholds() {
            latencyThresholds.put("llm_invocation", 5000L);
            latencyThresholds.put("agent", 10000L);
            latencyThresholds.put("workflow", 20000L);
            latencyThresholds.put("retrieval", 2000L);
            latencyThresholds.put("web_search", 3000L);
        }
    }

    private final AtomicReference<Thresholds> currentThresholds = new AtomicReference<>(new Thresholds());
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public ThresholdConfig() {
        loadConfig();
        scheduler.scheduleAtFixedRate(this::loadConfig, 30, 30, TimeUnit.SECONDS);
    }

    private void loadConfig() {
        String fileEnv = System.getenv("THRESHOLDS_FILE");
        if (fileEnv != null) {
            File file = new File(fileEnv);
            if (file.exists()) {
                try {
                    ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
                    Map<String, Object> map = mapper.readValue(file, Map.class);
                    Thresholds t = new Thresholds();
                    if (map.containsKey("latency_thresholds")) {
                        Map<String, Number> lmap = (Map<String, Number>) map.get("latency_thresholds");
                        for (Map.Entry<String, Number> e : lmap.entrySet()) {
                            t.latencyThresholds.put(e.getKey(), e.getValue().longValue());
                        }
                    }
                    if (map.containsKey("token_threshold")) {
                        t.tokenThreshold = ((Number) map.get("token_threshold")).longValue();
                    }
                    currentThresholds.set(t);
                    log.info("Loaded thresholds: latency={}, token={}", t.latencyThresholds, t.tokenThreshold);
                } catch (Exception e) {
                    log.error("Failed to load thresholds from file", e);
                }
            } else {
                log.warn("Threshold file {} not found, using defaults", fileEnv);
            }
        }
    }

    public long getLatencyThreshold(String stage) {
        return currentThresholds.get().latencyThresholds.getOrDefault(stage, 5000L);
    }
    
    public long getTokenThreshold() {
        return currentThresholds.get().tokenThreshold;
    }
    
    public void shutdown() {
        scheduler.shutdown();
    }
}
