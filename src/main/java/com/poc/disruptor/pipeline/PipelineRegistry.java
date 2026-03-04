package com.poc.disruptor.pipeline;

import com.poc.disruptor.model.OrderMessage;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Holds all Pipeline implementations and the currently active one. Supports runtime switching.
 */
@Component
public class PipelineRegistry {

    private static final Logger log = LoggerFactory.getLogger(PipelineRegistry.class);

    private final Map<PipelineType, Pipeline> pipelines;
    private volatile Pipeline active;
    private final MeterRegistry meterRegistry;

    public PipelineRegistry(List<Pipeline> pipelineList,
                            @Value("${pipeline.active:DISRUPTOR}") String activeName,
                            MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.pipelines = pipelineList.stream()
                .collect(Collectors.toUnmodifiableMap(Pipeline::getType, p -> p));
        PipelineType type = PipelineType.valueOf(activeName.toUpperCase());
        if (!pipelines.containsKey(type)) {
            throw new IllegalStateException("No pipeline registered for type: " + type);
        }
        this.active = pipelines.get(type);
    }

    @PostConstruct
    public void startActive() {
        log.info("Starting active pipeline: {}", active.getType());
        active.start();
    }

    /** Submit to the currently active pipeline. */
    public void submit(OrderMessage message) {
        meterRegistry.counter("pipeline.submitted.total", "pipeline", active.getType().name()).increment();
        active.submit(message);
    }

    /** Get the currently active pipeline. */
    public Pipeline getActive() {
        return active;
    }

    /** Get pipeline by type. */
    public Pipeline get(PipelineType type) {
        Pipeline p = pipelines.get(type);
        if (p == null) {
            throw new IllegalArgumentException("Unknown pipeline type: " + type);
        }
        return p;
    }

    /** All registered pipeline types. */
    public List<PipelineType> getTypes() {
        return List.copyOf(pipelines.keySet());
    }

    /**
     * Switch active pipeline. Shuts down the current one and starts the new one.
     * Caller should ensure no messages are in flight or drain as needed.
     */
    public synchronized void switchTo(PipelineType type) {
        Pipeline next = pipelines.get(type);
        if (next == null) {
            throw new IllegalArgumentException("Unknown pipeline type: " + type);
        }
        if (next == active) {
            return;
        }
        log.info("Switching pipeline: {} -> {}", active.getType(), type);
        active.shutdown();
        active = next;
        active.start();
    }
}
