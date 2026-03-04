package com.poc.disruptor.pipeline.disruptor;

import com.lmax.disruptor.EventHandler;
import com.poc.disruptor.metrics.MessageProcessedEvent;
import com.poc.disruptor.model.OrderEvent;
import com.poc.disruptor.workload.CpuIntensiveWorkload;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class OrderEventHandler implements EventHandler<OrderEvent> {

    private final CpuIntensiveWorkload workload;
    private final AtomicLong processedCount;
    private final Timer processingTimer;  // workload only
    private final Timer queueWaitTimer;   // ring-buffer wait
    private final Timer totalTimer;       // end-to-end

    public OrderEventHandler(CpuIntensiveWorkload workload, AtomicLong processedCount,
                             Timer processingTimer, Timer queueWaitTimer, Timer totalTimer) {
        this.workload = workload;
        this.processedCount = processedCount;
        this.processingTimer = processingTimer;
        this.queueWaitTimer = queueWaitTimer;
        this.totalTimer = totalTimer;
    }

    @Override
    public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        long dequeueNanos = System.nanoTime();
        long queueWaitNanos = dequeueNanos - event.getEnqueueTimeNanos();

        MessageProcessedEvent jfrEvent = new MessageProcessedEvent();
        jfrEvent.setPipelineType("DISRUPTOR");
        jfrEvent.setQueueDepth(0);
        jfrEvent.begin();

        long workloadStart = System.nanoTime();
        workload.execute(event.getPayload());
        long workloadNanos = System.nanoTime() - workloadStart;

        jfrEvent.setDurationNanos(workloadNanos);
        jfrEvent.commit();

        processingTimer.record(workloadNanos, TimeUnit.NANOSECONDS);
        queueWaitTimer.record(queueWaitNanos, TimeUnit.NANOSECONDS);
        totalTimer.record(queueWaitNanos + workloadNanos, TimeUnit.NANOSECONDS);
        processedCount.incrementAndGet();
    }
}
