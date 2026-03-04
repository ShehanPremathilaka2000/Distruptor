package com.poc.disruptor.pipeline;

/**
 * Identifiers for registered pipeline implementations. Used for runtime switching.
 */
public enum PipelineType {
    ABQ,
    LBQ,
    DISRUPTOR,
    /** Baseline: no queue, message processed synchronously on the calling thread. */
    DIRECT
}
