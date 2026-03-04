#!/usr/bin/env python3
"""
Metric Analysis Tool for Disruptor POC Pipeline Benchmark
Parses CSV log files from metrics-{PIPELINE}.log and generates comprehensive analysis.
"""

import io
import csv
import sys
from datetime import datetime
from pathlib import Path


def analyze_logs(data, pipeline_name="PIPELINE", target_processed=None, skip_startup_seconds=5):
    """
    Analyze metrics CSV data.
    
    Args:
        data: CSV string (from file or direct paste)
        pipeline_name: Name of pipeline (for display)
        target_processed: Stop when this many messages processed (None = end of data)
        skip_startup_seconds: Ignore first N seconds for steady-state analysis
    """
    print(f"\n{'='*80}")
    print(f"ANALYZING: {pipeline_name}")
    print(f"{'='*80}\n")
    
    reader = csv.reader(io.StringIO(data.strip()))
    
    start_time = None
    end_time = None
    all_metrics = {
        'throughput': [],
        'workload_p50': [],
        'workload_p99': [],
        'queueWait_p50': [],
        'queueWait_p99': [],
        'total_p50': [],
        'total_p99': [],
        'pending': [],
        'processed': []
    }
    
    row_count = 0
    tracking_started = False
    start_triggered_time = None

    for row in reader:
        # Skip header or empty rows
        if not row or len(row) < 11 or row[0].strip().startswith('timestamp'):
            continue
        
        row_count += 1
        
        try:
            # CSV columns:
            # [0] timestamp, [1] pipeline, [2] pending, [3] processed, [4] throughput_per_sec,
            # [5] workload_p50, [6] workload_p99, [7] queueWait_p50, [8] queueWait_p99,
            # [9] total_p50, [10] total_p99
            
            timestamp_str = row[0].strip()
            pipeline = row[1].strip()
            pending = int(row[2])
            processed = int(row[3])
            throughput = float(row[4])
            workload_p50 = float(row[5])
            workload_p99 = float(row[6])
            queueWait_p50 = float(row[7])
            queueWait_p99 = float(row[8])
            total_p50 = float(row[9])
            total_p99 = float(row[10])
            
            current_dt = datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S.%f")

            # Start Trigger: activity detected
            if not tracking_started:
                if any([pending > 0, processed > 0, throughput > 0.01]):
                    tracking_started = True
                    start_time = current_dt
                    start_triggered_time = current_dt
                    continue

            if not tracking_started:
                continue

            # Skip startup noise (first N seconds)
            if (current_dt - start_triggered_time).total_seconds() < skip_startup_seconds:
                continue

            # Record metrics
            # Only record if at least one metric is non-zero (skip residual startup rows)
            if any([throughput > 0.01, workload_p50 > 0, queueWait_p50 > 0, total_p50 > 0]):
                all_metrics['throughput'].append(throughput)
                all_metrics['workload_p50'].append(workload_p50)
                all_metrics['workload_p99'].append(workload_p99)
                all_metrics['queueWait_p50'].append(queueWait_p50)
                all_metrics['queueWait_p99'].append(queueWait_p99)
                all_metrics['total_p50'].append(total_p50)
                all_metrics['total_p99'].append(total_p99)
                all_metrics['pending'].append(pending)
                all_metrics['processed'].append(processed)
            
            end_time = current_dt

            # Stop condition
            if target_processed and processed >= target_processed:
                break
                    
        except (ValueError, IndexError) as e:
            # Skip malformed rows silently
            continue

    if not tracking_started or not all_metrics['throughput']:
        print("❌ No valid data found in logs.")
        return

    # Calculate statistics
    stats = {}
    for key, values in all_metrics.items():
        if values:
            stats[key] = {
                'avg': sum(values) / len(values),
                'min': min(values),
                'max': max(values),
                'count': len(values)
            }

    # Display results
    total_duration = (end_time - start_time).total_seconds() if end_time and start_time else 0
    final_processed = all_metrics['processed'][-1] if all_metrics['processed'] else 0
    
    print(f"📊 Test Duration (steady-state):  {total_duration:.2f} seconds")
    print(f"📦 Messages Processed:             {final_processed}")
    print(f"📈 Data Points (1-sec intervals):  {stats['throughput']['count']}")
    print(f"⏱️  Startup skip window:            {skip_startup_seconds} seconds\n")

    # ===== THROUGHPUT =====
    print(f"{'─'*80}")
    print(f"{'THROUGHPUT':<40} | {'':<20}")
    print(f"{'─'*80}")
    print(f"{'  Avg':<40} | {stats['throughput']['avg']:>18.2f} msg/sec")
    print(f"{'  Min':<40} | {stats['throughput']['min']:>18.2f} msg/sec")
    print(f"{'  Max':<40} | {stats['throughput']['max']:>18.2f} msg/sec")

    # ===== WORKLOAD TIMING (CPU logic only) =====
    print(f"\n{'─'*80}")
    print(f"{'WORKLOAD TIMING (SHA-256 only)':<40} | {'':<20}")
    print(f"{'─'*80}")
    print(f"{'  p50 Avg':<40} | {stats['workload_p50']['avg']:>18.2f} ms")
    print(f"{'  p50 Min/Max':<40} | {stats['workload_p50']['min']:>8.2f} / {stats['workload_p50']['max']:<8.2f} ms")
    print(f"{'  p99 Avg':<40} | {stats['workload_p99']['avg']:>18.2f} ms")
    print(f"{'  p99 Min/Max':<40} | {stats['workload_p99']['min']:>8.2f} / {stats['workload_p99']['max']:<8.2f} ms")

    # ===== QUEUE WAIT TIMING (queue overhead) =====
    print(f"\n{'─'*80}")
    print(f"{'🔴 QUEUE WAIT TIMING (Queue Overhead)':<40} | {'':<20}")
    print(f"{'─'*80}")
    print(f"{'  p50 Avg':<40} | {stats['queueWait_p50']['avg']:>18.2f} ms")
    print(f"{'  p50 Min/Max':<40} | {stats['queueWait_p50']['min']:>8.2f} / {stats['queueWait_p50']['max']:<8.2f} ms")
    print(f"{'  p99 Avg':<40} | {stats['queueWait_p99']['avg']:>18.2f} ms")
    print(f"{'  p99 Min/Max':<40} | {stats['queueWait_p99']['min']:>8.2f} / {stats['queueWait_p99']['max']:<8.2f} ms")

    # ===== TOTAL LATENCY (end-to-end) =====
    print(f"\n{'─'*80}")
    print(f"{'TOTAL LATENCY (Queue + Workload)':<40} | {'':<20}")
    print(f"{'─'*80}")
    print(f"{'  p50 Avg':<40} | {stats['total_p50']['avg']:>18.2f} ms")
    print(f"{'  p50 Min/Max':<40} | {stats['total_p50']['min']:>8.2f} / {stats['total_p50']['max']:<8.2f} ms")
    print(f"{'  p99 Avg':<40} | {stats['total_p99']['avg']:>18.2f} ms")
    print(f"{'  p99 Min/Max':<40} | {stats['total_p99']['min']:>8.2f} / {stats['total_p99']['max']:<8.2f} ms")

    # ===== QUEUE DEPTH =====
    print(f"\n{'─'*80}")
    print(f"{'QUEUE DEPTH (spot check)':<40} | {'':<20}")
    print(f"{'─'*80}")
    print(f"{'  Avg Pending':<40} | {stats['pending']['avg']:>18.0f} messages")
    print(f"{'  Max Pending':<40} | {stats['pending']['max']:>18.0f} messages")

    print(f"\n{'='*80}\n")


def main():
    """
    Main entry point. Reads from CSV log file or stdin.
    Usage:
        python analyze_metrics.py logs/metrics-DISRUPTOR.log
        python analyze_metrics.py  # reads from stdin (paste data)
    """
    
    log_data = None
    
    # Check if a file was provided as argument
    if len(sys.argv) > 1:
        log_file = Path(sys.argv[1])
        if log_file.exists():
            with open(log_file, 'r') as f:
                log_data = f.read()
            pipeline_name = log_file.stem.replace('metrics-', '').upper()
            print(f"\n📂 Reading from: {log_file}\n")
        else:
            print(f"❌ File not found: {log_file}")
            sys.exit(1)
    else:
        # Read from stdin (user paste)
        print("📋 Paste your CSV log data (Ctrl+D or Ctrl+Z+Enter when done):\n")
        try:
            log_data = sys.stdin.read()
            pipeline_name = "PASTED_DATA"
        except KeyboardInterrupt:
            print("\n❌ Cancelled.")
            sys.exit(1)
    
    if not log_data or not log_data.strip():
        print("❌ No data provided.")
        sys.exit(1)
    
    # Run analysis
    analyze_logs(log_data, pipeline_name=pipeline_name, skip_startup_seconds=5)


if __name__ == "__main__":
    main()
