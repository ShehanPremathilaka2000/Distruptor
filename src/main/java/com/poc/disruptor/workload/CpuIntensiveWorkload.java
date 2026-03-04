package com.poc.disruptor.workload;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * CPU-intensive workload: SHA-256 hash in a loop. Used to simulate ~2–5 ms
 * processing per message without Thread.sleep, so queue and cache behavior are visible.
 */
@Component
public class CpuIntensiveWorkload {

    private final int iterations;
    private final MessageDigest digest;

    public CpuIntensiveWorkload(@Value("${workload.iterations:10000}") int iterations) {
        this.iterations = iterations;
        try {
            this.digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    /**
     * Runs SHA-256 hash {@code iterations} times on the input. Result is discarded;
     * the goal is CPU and cache usage, not the hash value.
     */
    public byte[] execute(byte[] input) {
        if (input == null || input.length == 0) {
            input = new byte[] { 0 };
        }
        byte[] result = input;
        synchronized (digest) {
            for (int i = 0; i < iterations; i++) {
                digest.reset();
                result = digest.digest(result);
            }
        }
        return result;
    }
}
