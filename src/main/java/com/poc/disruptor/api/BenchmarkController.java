package com.poc.disruptor.api;

import com.poc.disruptor.pipeline.Pipeline;
import com.poc.disruptor.pipeline.PipelineRegistry;
import com.poc.disruptor.pipeline.PipelineType;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@RestController
@RequestMapping("/api")
public class BenchmarkController {

    private final PipelineRegistry pipelineRegistry;
    private final MeterRegistry meterRegistry;

    public BenchmarkController(PipelineRegistry pipelineRegistry, MeterRegistry meterRegistry) {
        this.pipelineRegistry = pipelineRegistry;
        this.meterRegistry = meterRegistry;
    }

    @GetMapping("/pipeline/active")
    public Map<String, String> getActive() {
        return Map.of("pipeline", pipelineRegistry.getActive().getType().name());
    }

    @GetMapping("/pipeline/types")
    public List<String> getTypes() {
        return pipelineRegistry.getTypes().stream()
                .map(Enum::name)
                .toList();
    }

    @PostMapping("/pipeline/switch/{type}")
    public ResponseEntity<?> switchPipeline(@PathVariable String type) {
        PipelineType pipelineType;
        try {
            pipelineType = PipelineType.valueOf(type.toUpperCase());
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", "Unknown pipeline type: " + type));
        }
        try {
            pipelineRegistry.switchTo(pipelineType);
            return ResponseEntity.ok(Map.of("pipeline", pipelineType.name()));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/metrics/snapshot")
    public Map<String, Object> metricsSnapshot() {
        Pipeline active = pipelineRegistry.getActive();
        String tag = active.getType().name();
        long pending = active.getPendingCount();
        long processed = active.getProcessedCount();
        Timer timer = meterRegistry.find("pipeline.processing.duration").tag("pipeline", tag).timer();
        double p50 = timer != null ? timer.percentile(0.5, TimeUnit.MILLISECONDS) : 0;
        double p99 = timer != null ? timer.percentile(0.99, TimeUnit.MILLISECONDS) : 0;
        return Map.of(
                "pipeline", tag,
                "pending", pending,
                "processed", processed,
                "p50Ms", p50,
                "p99Ms", p99
        );
    }

    @PostMapping("/metrics/reset")
    public ResponseEntity<Map<String, String>> resetMetrics() {
        meterRegistry.clear();
        return ResponseEntity.ok(Map.of("status", "Metrics cleared. Re-register by refreshing the app or re-accessing pipeline endpoints."));
    }
}
