# Disruptor POC - Pluggable Pipeline Benchmark

Spring Boot application comparing **LMAX Disruptor** vs **ArrayBlockingQueue** vs **LinkedBlockingQueue** with an embedded Artemis JMS broker and pluggable pipeline architecture.

## Build and run

```bash
mvn clean package -DskipTests
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
```

- Default pipeline: **DISRUPTOR**. Override with `--pipeline.active=ABQ` or `--pipeline.active=LBQ`.
- With JFR:  
  `java -XX:StartFlightRecording=duration=60s,filename=benchmark.jfr -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar`

## REST API

- `GET /api/pipeline/active` – current pipeline
- `GET /api/pipeline/types` – available types (ABQ, LBQ, DISRUPTOR)
- `POST /api/pipeline/switch/{ABQ|LBQ|DISRUPTOR}` – switch pipeline at runtime
- `GET /api/metrics/snapshot` – pending, processed, p50/p99
- `POST /api/metrics/reset` – clear metrics (gauges/timers may need app restart to re-register)

## JMeter stress test

1. Install [Apache JMeter](https://jmeter.apache.org/download_jmeter.cgi).
2. Add Artemis client JARs to `JMETER_HOME/lib`:
   - `artemis-jms-client-*.jar`
   - `artemis-core-client-*.jar`
   - (and their dependencies, or use the Artemis dist `lib` folder)
3. Start this app (embedded broker listens on `tcp://localhost:61616`).
4. Open `src/test/jmeter/disruptor-poc-jms-p2p.jmx` in JMeter.
5. Adjust JMS sampler if needed: Provider URL `tcp://localhost:61616`, queue `order-queue`.
6. Run: 100 threads × 500 loops = 50,000 messages.

## Metrics and profiling

- **Console:** Every 1 second, log line with pipeline, pending, processed, throughput, p50, p99.
- **Actuator:** `/actuator/metrics`, `/actuator/prometheus` – `pipeline.pending.count`, `pipeline.processed.total`, `pipeline.processing.duration`.
- **JFR:** Use JDK Mission Control on the `.jfr` file; check **Locks / Thread Blocking** – ABQ/LBQ show lock contention, Disruptor minimal.
- **VTune:** Attach to the Java process during the JMeter run and use **Microarchitecture Exploration** for cache-miss comparison.

## Configuration (`application.yml`)

- `pipeline.active` – default pipeline (DISRUPTOR, ABQ, LBQ).
- `pipeline.abq.capacity`, `pipeline.abq.consumer-threads`
- `pipeline.lbq.capacity`, `pipeline.lbq.consumer-threads`
- `pipeline.disruptor.ring-buffer-size`, `pipeline.disruptor.wait-strategy` (YIELDING, BUSY_SPIN, SLEEPING, BLOCKING)
- `workload.iterations` – SHA-256 hash iterations per message (~2–5 ms per message when tuned).


PS D:\R&D\Distruptor> & ".\run-jmeter-java17.ps1" -JdkPath "C:\Program Files\Java\jdk-17"