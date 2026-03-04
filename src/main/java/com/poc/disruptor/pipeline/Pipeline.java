package com.poc.disruptor.pipeline;

import com.poc.disruptor.model.OrderMessage;

/**
 * Strategy interface for pluggable pipelines (ArrayBlockingQueue, LinkedBlockingQueue, Disruptor, etc.).
 * The JMS listener submits messages to the active pipeline only.
 */
public interface Pipeline {

    void start();

    void submit(OrderMessage message);

    void shutdown();

    /** Current number of messages waiting to be processed. */
    long getPendingCount();

    /** Total messages processed so far. */
    long getProcessedCount();

    PipelineType getType();
}
