package com.poc.disruptor.metrics;

import jdk.jfr.Category;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;

/**
 * Custom JFR event for pipeline message processing. Open the .jfr file in JDK Mission Control
 * and use the "Locks" / "Thread Blocking" view to compare lock contention: ABQ/LBQ show
 * high contention; Disruptor shows virtually none.
 */
@Name("pipeline.MessageProcessed")
@Label("Message Processed")
@Category("Pipeline")
public class MessageProcessedEvent extends Event {

    @Label("Pipeline Type")
    private String pipelineType;

    @Label("Duration Nanos")
    private long durationNanos;

    @Label("Queue Depth")
    private long queueDepth;

    public void setPipelineType(String pipelineType) {
        this.pipelineType = pipelineType;
    }

    public void setDurationNanos(long durationNanos) {
        this.durationNanos = durationNanos;
    }

    public void setQueueDepth(long queueDepth) {
        this.queueDepth = queueDepth;
    }
}
