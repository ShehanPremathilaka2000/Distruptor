package com.poc.disruptor.metrics;

import com.poc.disruptor.pipeline.Pipeline;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Registers Micrometer gauges for each pipeline: pending count and processed count.
 */
@Component
public class PipelineMetrics {

    private static final String PENDING = "pipeline.pending.count";
    private static final String PROCESSED = "pipeline.processed.total";

    public PipelineMetrics(MeterRegistry registry, List<Pipeline> pipelines) {
        for (Pipeline p : pipelines) {
            String tag = p.getType().name();
            Gauge.builder(PENDING, p, Pipeline::getPendingCount)
                    .description("Current number of messages waiting in the pipeline")
                    .tag("pipeline", tag)
                    .register(registry);
            Gauge.builder(PROCESSED, p, Pipeline::getProcessedCount)
                    .description("Total messages processed by the pipeline")
                    .tag("pipeline", tag)
                    .register(registry);
        }
    }
}
