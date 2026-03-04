package com.poc.disruptor.pipeline.lbq;

import com.poc.disruptor.metrics.MessageProcessedEvent;
import com.poc.disruptor.model.OrderMessage;
import com.poc.disruptor.pipeline.Pipeline;
import com.poc.disruptor.pipeline.PipelineType;
import com.poc.disruptor.workload.CpuIntensiveWorkload;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class LinkedBlockingQueuePipeline implements Pipeline {

    private final BlockingQueue<OrderMessage> queue;
    private final CpuIntensiveWorkload workload;
    private final int consumerThreads;
    private final Timer processingTimer;   // workload only
    private final Timer queueWaitTimer;    // time sitting in queue
    private final Timer totalTimer;        // queue-wait + workload
    private volatile ExecutorService executor;
    private volatile boolean running;
    private final AtomicLong processedCount = new AtomicLong(0);

    public LinkedBlockingQueuePipeline(CpuIntensiveWorkload workload,
                                       MeterRegistry meterRegistry,
                                       @Value("${pipeline.lbq.capacity:8192}") int capacity,
                                       @Value("${pipeline.lbq.consumer-threads:1}") int consumerThreads) {
        this.queue = new LinkedBlockingQueue<>(capacity);
        this.workload = workload;
        this.consumerThreads = consumerThreads;
        this.processingTimer = Timer.builder("pipeline.processing.duration")
                .tag("pipeline", PipelineType.LBQ.name())
                .description("CPU workload time (SHA-256 only)")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
        this.queueWaitTimer = Timer.builder("pipeline.queue.wait.duration")
                .tag("pipeline", PipelineType.LBQ.name())
                .description("Time message waited in queue before processing")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
        this.totalTimer = Timer.builder("pipeline.total.duration")
                .tag("pipeline", PipelineType.LBQ.name())
                .description("End-to-end time: queue-wait + workload")
                .publishPercentiles(0.5, 0.99)
                .register(meterRegistry);
    }

    @Override
    public void start() {
        if (running) return;
        running = true;
        executor = Executors.newFixedThreadPool(consumerThreads);
        for (int i = 0; i < consumerThreads; i++) {
            executor.submit(this::consume);
        }
    }

    @Override
    public void submit(OrderMessage message) {
        message.setEnqueueTimeNanos(System.nanoTime());
        try {
            queue.put(message);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while submitting to LBQ", e);
        }
    }

    @Override
    public void shutdown() {
        running = false;
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    @Override
    public long getPendingCount() {
        return queue.size();
    }

    @Override
    public long getProcessedCount() {
        return processedCount.get();
    }

    @Override
    public PipelineType getType() {
        return PipelineType.LBQ;
    }

    private void consume() {
        while (running) {
            try {
                OrderMessage msg = queue.take();
                long dequeueNanos = System.nanoTime();
                long queueWaitNanos = dequeueNanos - msg.getEnqueueTimeNanos();

                MessageProcessedEvent jfrEvent = new MessageProcessedEvent();
                jfrEvent.setPipelineType(PipelineType.LBQ.name());
                jfrEvent.setQueueDepth(queue.size());
                jfrEvent.begin();

                long workloadStart = System.nanoTime();
                workload.execute(msg.getPayload());
                long workloadNanos = System.nanoTime() - workloadStart;

                jfrEvent.setDurationNanos(workloadNanos);
                jfrEvent.commit();

                processingTimer.record(workloadNanos, TimeUnit.NANOSECONDS);
                queueWaitTimer.record(queueWaitNanos, TimeUnit.NANOSECONDS);
                totalTimer.record(queueWaitNanos + workloadNanos, TimeUnit.NANOSECONDS);
                processedCount.incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                if (running) break;
            }
        }
    }

    @PreDestroy
    public void destroy() {
        shutdown();
    }
}
