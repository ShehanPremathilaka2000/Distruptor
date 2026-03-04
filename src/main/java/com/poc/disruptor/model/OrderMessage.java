package com.poc.disruptor.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * Immutable DTO for JMS message payload. Used when submitting to any pipeline.
 */
public final class OrderMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String orderId;
    private final byte[] payload;

    public OrderMessage(String orderId, byte[] payload) {
        this.orderId = Objects.requireNonNull(orderId, "orderId");
        this.payload = payload != null ? payload.clone() : new byte[0];
    }

    public String getOrderId() {
        return orderId;
    }

    public byte[] getPayload() {
        return payload.clone();
    }

    // Set by the pipeline's submit() to measure queue-wait latency.
    // Non-final so it can be stamped after construction.
    private long enqueueTimeNanos;

    public long getEnqueueTimeNanos() {
        return enqueueTimeNanos;
    }

    public void setEnqueueTimeNanos(long enqueueTimeNanos) {
        this.enqueueTimeNanos = enqueueTimeNanos;
    }
}
