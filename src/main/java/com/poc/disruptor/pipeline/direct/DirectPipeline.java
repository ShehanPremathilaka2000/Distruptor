package com.poc.disruptor.pipeline.direct;

import com.poc.disruptor.model.OrderMessage;
import com.poc.disruptor.pipeline.Pipeline;
import com.poc.disruptor.pipeline.PipelineType;
import com.poc.disruptor.workload.CpuIntensiveWorkload;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Baseline pipeline: no queue, no async hand-off.
 * Messages are processed synchronously on the JMS listener thread.
 * Use this to compare against ABQ / LBQ / Disruptor.
 */
@Component
public class DirectPipeline implements Pipeline {

    private final CpuIntensiveWorkload workload;
    private final Timer processingTimer;   // workload only
    private final Timer queueWaitTimer;    // always 0 — no queue
    private final Timer totalTimer;        // same as processingTimer for DIRECT
    private final AtomicLong processedCount = new AtomicLong(0);

    public DirectPipeline(CpuIntensiveWorkload workload, MeterRegistry meterRegistry) {
        this.workload = workload;
        this.processingTimer = Timer.builder("pipeline.processing.duration")
                .tag("pipeline", PipelineType.DIRECT.name())
                .description("CPU workload time (SHA-256 only, no queue)")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
        this.queueWaitTimer = Timer.builder("pipeline.queue.wait.duration")
                .tag("pipeline", PipelineType.DIRECT.name())
                .description("Queue-wait time — always 0 for DIRECT (no queue)")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
        this.totalTimer = Timer.builder("pipeline.total.duration")
                .tag("pipeline", PipelineType.DIRECT.name())
                .description("End-to-end time (equals workload only for DIRECT)")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
    }

    @Override
    public void start() {
        // Nothing to initialize — processing happens on the caller's thread.
    }

    @Override
    public void submit(OrderMessage message) {
        long workloadStart = System.nanoTime();
        workload.execute(message.getPayload());
        long workloadNanos = System.nanoTime() - workloadStart;
        processingTimer.record(workloadNanos, TimeUnit.NANOSECONDS);
        queueWaitTimer.record(0L, TimeUnit.NANOSECONDS);
        totalTimer.record(workloadNanos, TimeUnit.NANOSECONDS);
        processedCount.incrementAndGet();
    }

    @Override
    public void shutdown() {
        // Nothing to shut down.
    }

    @Override
    public long getPendingCount() {
        // No queue — messages are never pending.
        return 0L;
    }

    @Override
    public long getProcessedCount() {
        return processedCount.get();
    }

    @Override
    public PipelineType getType() {
        return PipelineType.DIRECT;
    }
}
