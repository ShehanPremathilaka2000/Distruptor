package com.poc.disruptor.model;

/**
 * Mutable event for LMAX Disruptor RingBuffer. Fields are written by the producer
 * and read by the EventHandler; reuse avoids allocation and GC pressure.
 */
public class OrderEvent {

    private String orderId;
    private byte[] payload;
    private long enqueueTimeNanos;

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public byte[] getPayload() {
        return payload;
    }

    public void setPayload(byte[] payload) {
        this.payload = payload;
    }

    /**
     * Copy from an OrderMessage into this event (producer side).
     */
    public long getEnqueueTimeNanos() {
        return enqueueTimeNanos;
    }

    public void setEnqueueTimeNanos(long enqueueTimeNanos) {
        this.enqueueTimeNanos = enqueueTimeNanos;
    }

    public void copyFrom(OrderMessage msg) {
        this.orderId = msg.getOrderId();
        byte[] p = msg.getPayload();
        this.payload = p != null ? p : new byte[0];
        this.enqueueTimeNanos = msg.getEnqueueTimeNanos();
    }
}
