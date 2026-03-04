package com.poc.disruptor.metrics;

import com.poc.disruptor.pipeline.Pipeline;
import com.poc.disruptor.pipeline.PipelineRegistry;
import com.poc.disruptor.pipeline.PipelineType;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Prints pipeline metrics to the console every 1 second during benchmarks.
 * Also writes metrics to per-pipeline CSV files in the configured log directory.
 *
 * Files are written to: {metrics.log-dir}/metrics-{PIPELINE}.log
 * CSV columns: timestamp, pipeline, pending, processed, throughput_per_sec, p50_ms, p99_ms
 */
@Component
public class MetricsReporter {

    private static final Logger log = LoggerFactory.getLogger(MetricsReporter.class);
    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final String CSV_HEADER =
            "timestamp,pipeline,pending,processed,throughput_per_sec," +
            "workload_p50_ms,workload_p99_ms," +
            "queueWait_p50_ms,queueWait_p99_ms," +
            "total_p50_ms,total_p99_ms";

    private final PipelineRegistry pipelineRegistry;
    private final MeterRegistry meterRegistry;

    @Value("${metrics.log-dir:logs}")
    private String logDir;

    private long lastProcessed = -1;
    private long lastReportTime = System.currentTimeMillis();

    /** One writer per pipeline type, opened lazily on first use, fresh file each app start. */
    private final Map<PipelineType, PrintWriter> writers = new HashMap<>();

    public MetricsReporter(PipelineRegistry pipelineRegistry, MeterRegistry meterRegistry) {
        this.pipelineRegistry = pipelineRegistry;
        this.meterRegistry = meterRegistry;
    }

    @Scheduled(fixedRate = 1000)
    public void report() {
        Pipeline active = pipelineRegistry.getActive();
        long pending = active.getPendingCount();
        long processed = active.getProcessedCount();
        long now = System.currentTimeMillis();
        double throughput = 0;
        if (lastProcessed >= 0 && (now - lastReportTime) > 0) {
            throughput = (processed - lastProcessed) * 1000.0 / (now - lastReportTime);
        }
        lastProcessed = processed;
        lastReportTime = now;

        PipelineType type = active.getType();
        double workloadP50  = percentile("pipeline.processing.duration",  type, 0.5);
        double workloadP99  = percentile("pipeline.processing.duration",  type, 0.99);
        double waitP50      = percentile("pipeline.queue.wait.duration",   type, 0.5);
        double waitP99      = percentile("pipeline.queue.wait.duration",   type, 0.99);
        double totalP50     = percentile("pipeline.total.duration",        type, 0.5);
        double totalP99     = percentile("pipeline.total.duration",        type, 0.99);

        log.info("[metrics] Pipeline={} | Pending={} | Processed={} | Throughput={}/s" +
                        " | workload_p50={}ms workload_p99={}ms" +
                        " | queueWait_p50={}ms queueWait_p99={}ms" +
                        " | total_p50={}ms total_p99={}ms",
                type, pending, processed, format(throughput),
                format(workloadP50), format(workloadP99),
                format(waitP50), format(waitP99),
                format(totalP50), format(totalP99));

        writeCsvRow(type, pending, processed, throughput,
                workloadP50, workloadP99, waitP50, waitP99, totalP50, totalP99);
    }

    // -------------------------------------------------------------------------
    // CSV file writing
    // -------------------------------------------------------------------------

    private void writeCsvRow(PipelineType type, long pending, long processed, double throughput,
                             double workloadP50, double workloadP99,
                             double waitP50, double waitP99,
                             double totalP50, double totalP99) {
        PrintWriter writer = getOrCreateWriter(type);
        if (writer == null) return;
        String row = String.format("%s,%s,%d,%d,%s,%s,%s,%s,%s,%s,%s",
                LocalDateTime.now().format(TS_FMT),
                type.name(), pending, processed,
                format(throughput),
                format(workloadP50), format(workloadP99),
                format(waitP50), format(waitP99),
                format(totalP50), format(totalP99));
        writer.println(row);
        writer.flush();
    }

    private PrintWriter getOrCreateWriter(PipelineType type) {
        if (writers.containsKey(type)) return writers.get(type);
        try {
            Path dir = Paths.get(logDir);
            Files.createDirectories(dir);
            Path file = dir.resolve("metrics-" + type.name() + ".log");
            // Truncate at app start so each run produces a clean file
            PrintWriter pw = new PrintWriter(new BufferedWriter(new FileWriter(file.toFile(), false)));
            pw.println(CSV_HEADER);
            pw.flush();
            writers.put(type, pw);
            log.info("[metrics] Writing {} metrics to: {}", type.name(), file.toAbsolutePath());
            return pw;
        } catch (IOException e) {
            log.warn("[metrics] Could not open log file for pipeline {}: {}", type, e.getMessage());
            writers.put(type, null);   // prevent repeated attempts
            return null;
        }
    }

    @PreDestroy
    public void closeWriters() {
        writers.values().forEach(pw -> { if (pw != null) pw.close(); });
        writers.clear();
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private double percentile(String metricName, PipelineType type, double p) {
        Timer timer = meterRegistry.find(metricName)
                .tag("pipeline", type.name())
                .timer();
        if (timer == null) return 0;
        return timer.percentile(p, TimeUnit.MILLISECONDS);
    }

    private String format(double v) {
        if (Double.isNaN(v)) return "0";
        return String.format("%.2f", v);
    }
}
