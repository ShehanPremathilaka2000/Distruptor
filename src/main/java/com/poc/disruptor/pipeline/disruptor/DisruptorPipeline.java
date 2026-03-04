package com.poc.disruptor.pipeline.disruptor;

import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.poc.disruptor.model.OrderEvent;
import com.poc.disruptor.model.OrderMessage;
import com.poc.disruptor.pipeline.Pipeline;
import com.poc.disruptor.pipeline.PipelineType;
import com.poc.disruptor.workload.CpuIntensiveWorkload;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class DisruptorPipeline implements Pipeline {

    private final CpuIntensiveWorkload workload;
    private final int ringBufferSize;
    private final String waitStrategyName;
    private final ThreadFactory threadFactory;

    private Disruptor<OrderEvent> disruptor;
    private RingBuffer<OrderEvent> ringBuffer;
    private final AtomicLong processedCount = new AtomicLong(0);
    private final Timer processingTimer;   // workload only
    private final Timer queueWaitTimer;    // ring-buffer wait
    private final Timer totalTimer;        // queue-wait + workload

    public DisruptorPipeline(CpuIntensiveWorkload workload,
                             MeterRegistry meterRegistry,
                             @Value("${pipeline.disruptor.ring-buffer-size:2048}") int ringBufferSize,
                             @Value("${pipeline.disruptor.wait-strategy:YIELDING}") String waitStrategyName) {
        this.workload = workload;
        this.ringBufferSize = ringBufferSize;
        this.waitStrategyName = waitStrategyName == null ? "YIELDING" : waitStrategyName.toUpperCase();
        this.threadFactory = r -> {
            Thread t = new Thread(r, "disruptor-order-handler");
            t.setDaemon(false);
            return t;
        };
        this.processingTimer = Timer.builder("pipeline.processing.duration")
                .tag("pipeline", PipelineType.DISRUPTOR.name())
                .description("CPU workload time (SHA-256 only)")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
        this.queueWaitTimer = Timer.builder("pipeline.queue.wait.duration")
                .tag("pipeline", PipelineType.DISRUPTOR.name())
                .description("Time message waited in ring buffer before processing")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
        this.totalTimer = Timer.builder("pipeline.total.duration")
                .tag("pipeline", PipelineType.DISRUPTOR.name())
                .description("End-to-end time: ring-buffer wait + workload")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
    }

    @Override
    public void start() {
        if (disruptor != null) return;

        OrderEventFactory factory = new OrderEventFactory();
        com.lmax.disruptor.WaitStrategy waitStrategy = createWaitStrategy();

        disruptor = new Disruptor<>(
                factory,
                ringBufferSize,
                threadFactory,
                ProducerType.SINGLE,
                waitStrategy
        );
        disruptor.handleEventsWith(new OrderEventHandler(workload, processedCount, processingTimer, queueWaitTimer, totalTimer));
        ringBuffer = disruptor.start();
    }

    @Override
    public void submit(OrderMessage message) {
        if (ringBuffer == null) throw new IllegalStateException("Disruptor not started");
        message.setEnqueueTimeNanos(System.nanoTime());
        ringBuffer.publishEvent((event, sequence, msg) -> event.copyFrom(msg), message);
    }

    @Override
    public void shutdown() {
        if (disruptor != null) {
            disruptor.halt();
            disruptor = null;
            ringBuffer = null;
        }
    }

    @Override
    public long getPendingCount() {
        if (ringBuffer == null) return 0;
        return ringBuffer.getBufferSize() - ringBuffer.remainingCapacity();
    }

    @Override
    public long getProcessedCount() {
        return processedCount.get();
    }

    @Override
    public PipelineType getType() {
        return PipelineType.DISRUPTOR;
    }

    private com.lmax.disruptor.WaitStrategy createWaitStrategy() {
        return switch (waitStrategyName) {
            case "BUSY_SPIN" -> new com.lmax.disruptor.BusySpinWaitStrategy();
            case "SLEEPING" -> new com.lmax.disruptor.SleepingWaitStrategy();
            case "BLOCKING" -> new com.lmax.disruptor.BlockingWaitStrategy();
            default -> new YieldingWaitStrategy();
        };
    }

    @PreDestroy
    public void destroy() {
        shutdown();
    }
}
