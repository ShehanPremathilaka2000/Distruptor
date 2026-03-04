package com.poc.disruptor.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * AsyncConfig placeholder. ABQ/LBQ pipelines use their own dedicated consumer threads
 * (ExecutorService) rather than @Async, so no additional async config is required.
 * EnableScheduling is on the main application for MetricsReporter.
 */
@Configuration
public class AsyncConfig {
}
