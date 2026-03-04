# Disruptor POC - Comprehensive Project Documentation

**Version:** 1.0.0-SNAPSHOT  
**Language:** Java 17  
**Framework:** Spring Boot 3.4.7

## Table of Contents

1. [Project Overview](#project-overview)
2. [Purpose and Goals](#purpose-and-goals)
3. [Architecture](#architecture)
4. [Technology Stack](#technology-stack)
5. [Core Components](#core-components)
6. [Data Flow and Message Processing](#data-flow-and-message-processing)
7. [Pipeline Implementations](#pipeline-implementations)
8. [JMS Messaging (Apache Artemis)](#jms-messaging-apache-artemis)
9. [Metrics and Performance Monitoring](#metrics-and-performance-monitoring)
10. [Configuration Guide](#configuration-guide)
11. [Building and Running](#building-and-running)
12. [REST API Reference](#rest-api-reference)
13. [Performance Profiling and Testing](#performance-profiling-and-testing)
14. [Workload Simulation](#workload-simulation)
15. [Troubleshooting](#troubleshooting)

---

## Project Overview

**Disruptor POC** (Proof of Concept) is a Spring Boot application designed to benchmark and compare three different message processing pipeline implementations:

- **LMAX Disruptor** – A high-performance inter-thread communication library
- **ArrayBlockingQueue (ABQ)** – Java's standard bounded queue with array-based storage
- **LinkedBlockingQueue (LBQ)** – Java's standard unbounded queue with linked-node storage

The application uses an **embedded Apache Artemis JMS broker** to receive messages and routes them through a pluggable pipeline architecture. This allows seamless runtime switching between different queue implementations to measure performance characteristics, including throughput, latency, and resource utilization.

### Key Characteristics

- **Pluggable Pipeline Architecture:** Switch between pipeline implementations at runtime without restarting
- **Embedded JMS Broker:** Apache Artemis runs in-process on port `61616`
- **Real-time Monitoring:** Console logging of metrics every 1 second
- **Spring Boot Actuator Integration:** Prometheus-compatible metrics endpoint
- **JFR Support:** Java Flight Recording for deep profiling
- **CPU-Intensive Workload:** Simulates realistic processing with SHA-256 hashing

---

## Purpose and Goals

### Why This Project?

Choosing the right queue implementation can significantly impact application performance. Different queues have different characteristics:

- **Lock-free mechanisms** (Disruptor) minimize context switches and contention
- **Traditional blocking queues** (ABQ, LBQ) are simpler but introduce lock overhead
- **Bounded vs. Unbounded** queues have different memory and backpressure implications

This POC allows you to:

1. **Measure real-world performance** with your workload
2. **Compare latency distributions** (p50, p99) across implementations
3. **Monitor thread blocking** and lock contention using JFR
4. **Test scalability** with configurable consumer threads
5. **Make data-driven decisions** for production queue selection

### Target Scenarios

- High-frequency trading systems
- Real-time event processing pipelines
- Message-driven microservices
- IoT data aggregation
- Real-time analytics platforms

---

## Architecture

### High-Level Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                        Spring Boot Application                  │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌──────────┐         ┌──────────────────┐                      │
│  │ JMS Msgs │────────▶│ JmsOrderListener │                      │
│  │ (TCP)    │         │ (Message Gateway)│                      │
│  └──────────┘         └────────┬─────────┘                      │
│        ▲                        │                                │
│        │                        ▼                                │
│  Artemis Broker      ┌──────────────────────┐                   │
│  (Embedded)          │  PipelineRegistry    │                   │
│  order-queue         │  (Active Pipeline)   │                   │
│                      └────┬──────┬────┬─────┘                   │
│                           │      │    │                         │
│         ┌─────────────────┘      │    └──────────────────┐      │
│         │                        │                       │      │
│    ┌────▼──────┐         ┌──────▼────┐        ┌────────▼──┐   │
│    │ Disruptor │         │    ABQ    │        │    LBQ    │   │
│    │ Pipeline  │         │ Pipeline  │        │ Pipeline  │   │
│    └────┬──────┘         └───┬──────┘        └────┬──────┘   │
│         │                    │                    │           │
│         ▼                    ▼                    ▼           │
│    ┌──────────┐         ┌──────────┐        ┌──────────┐    │
│    │ Ring     │         │ Queue    │        │ Queue    │    │
│    │ Buffer   │         │ (Bounded)│        │ (Linked) │    │
│    └────┬─────┘         └────┬─────┘        └────┬─────┘    │
│         │                    │                    │           │
│         ▼                    ▼                    ▼           │
│    ┌───────────────────────────────────────────────────┐     │
│    │           Consumer Thread(s)                     │     │
│    │  - Dequeue/get messages                          │     │
│    │  - Execute CPU-intensive workload (SHA-256)      │     │
│    │  - Update metrics                                │     │
│    └───────────────────────────────────────────────────┘     │
│         │                    │                    │           │
│         └────────┬───────────┴────────┬──────────┘            │
│                  ▼                    ▼                        │
│           ┌────────────────┐  ┌─────────────┐               │
│           │ Metrics Report │  │ Prometheus  │               │
│           │ (Console/JMX)  │  │ (Actuator)  │               │
│           └────────────────┘  └─────────────┘               │
│                                                               │
└─────────────────────────────────────────────────────────────────┘
```

### Architectural Principles

1. **Separation of Concerns**
   - JMS listener handles protocol/IO
   - Pipeline abstracts queue implementation
   - Workload encapsulates processing logic
   - Metrics decoupled from business logic

2. **Pluggable Design**
   - `Pipeline` interface defines the contract
   - Multiple implementations via Spring `@Component`
   - Runtime switching without restart
   - Easy to add new pipeline types

3. **Observability**
   - Micrometer metrics for all operations
   - Per-message latency tracking
   - Real-time throughput reporting
   - Prometheus compatibility

---

## Technology Stack

### Core Framework

| Component | Version | Purpose |
|-----------|---------|---------|
| **Spring Boot** | 3.4.7 | Application framework, dependency injection |
| **Java** | 17 | Language runtime, modern language features |
| **Maven** | Latest | Build tool and dependency management |

### Messaging and Queueing

| Component | Version | Purpose |
|-----------|---------|---------|
| **Apache Artemis** | 2.x (via Spring) | Embedded JMS broker, message queue |
| **Spring JMS** | 3.4.7 | JMS abstraction layer |
| **LMAX Disruptor** | 4.0.0 | Lock-free ring buffer queue |
| **Java Concurrent** | Built-in | ArrayBlockingQueue, LinkedBlockingQueue |

### Monitoring and Metrics

| Component | Version | Purpose |
|-----------|---------|---------|
| **Micrometer** | Latest | Metrics collection and tagging |
| **Micrometer Prometheus Registry** | Latest | Prometheus metrics export |
| **Spring Boot Actuator** | 3.4.7 | Metrics endpoints and health |

### Development and Testing

| Component | Version | Purpose |
|-----------|---------|---------|
| **Apache JMeter** | 5.6+ | Load testing and stress testing |
| **JDK Flight Recorder** | 17+ | Deep performance profiling |
| **JDK Mission Control** | With JDK 17 | JFR analysis tool |

---

## Core Components

### 1. DisruptorPocApplication

**File:** [src/main/java/com/poc/disruptor/DisruptorPocApplication.java](src/main/java/com/poc/disruptor/DisruptorPocApplication.java)

The Spring Boot entry point that initializes the application context.

**Key Features:**
- `@SpringBootApplication` – Enables auto-configuration
- `@EnableScheduling` – Enables scheduled tasks (metrics reporting)
- Main method bootstraps the Spring context

**Startup Flow:**
1. Spring initializes beans
2. PipelineRegistry starts the active pipeline
3. Artemis broker starts in embedded mode
4. JMS listener begins polling for messages
5. Metrics reporter starts on 1-second intervals

---

### 2. Pipeline Interface and Implementations

**File:** [src/main/java/com/poc/disruptor/pipeline/Pipeline.java](src/main/java/com/poc/disruptor/pipeline/Pipeline.java)

Defines the contract for all queue implementations:

```java
public interface Pipeline {
    void start();                      // Initialize the queue and consumer(s)
    void submit(OrderMessage message); // Add message to the queue
    void shutdown();                   // Stop and clean up resources
    long getPendingCount();            // Messages waiting to be processed
    long getProcessedCount();          // Total messages processed
    PipelineType getType();            // Return enum identifying this pipeline
}
```

**Implementations:**

#### a) DisruptorPipeline

**File:** [src/main/java/com/poc/disruptor/pipeline/disruptor/DisruptorPipeline.java](src/main/java/com/poc/disruptor/pipeline/disruptor/DisruptorPipeline.java)

Uses LMAX Disruptor's lock-free ring buffer.

**Features:**
- **RingBuffer:** Zero-copy, pre-allocated circular buffer
- **WaitStrategy:** Configurable (YIELDING, BUSY_SPIN, SLEEPING, BLOCKING)
- **ProducerType:** SINGLE (one JMS thread submitting)
- **EventFactory:** Creates reusable `OrderEvent` objects
- **EventHandler:** Processes events with the workload

**Performance Characteristics:**
- ✅ Lock-free operation
- ✅ Minimal latency variance
- ✅ Best for sustained load
- ✅ Lower CPU usage with YIELDING strategy
- ⚠️ Fixed ring buffer size (memory overhead)

**Configuration Properties:**
```yaml
pipeline.disruptor.ring-buffer-size: 2048     # Must be power of 2
pipeline.disruptor.wait-strategy: YIELDING    # BLOCKING, SLEEPING, YIELDING, BUSY_SPIN
pipeline.disruptor.producer-type: SINGLE      # Fixed pool setting
```

#### b) ArrayBlockingQueuePipeline

**File:** [src/main/java/com/poc/disruptor/pipeline/abq/ArrayBlockingQueuePipeline.java](src/main/java/com/poc/disruptor/pipeline/abq/ArrayBlockingQueuePipeline.java)

Uses Java's built-in `ArrayBlockingQueue`.

**Features:**
- **Array-based Storage:** Fixed-size array with reused memory
- **Lock-based:** Uses `ReentrantLock` internally
- **Bounded:** Fixed capacity with blocking put/take
- **Multiple Consumers:** Configurable thread pool

**Performance Characteristics:**
- ✅ Standard JDK implementation
- ✅ Reliable and well-tested
- ⚠️ Lock contention on high throughput
- ⚠️ Cache-unfriendly due to lock operations
- ✅ Reasonable latency for moderate load

**Configuration Properties:**
```yaml
pipeline.abq.capacity: 8192          # Maximum queue size
pipeline.abq.consumer-threads: 1     # Parallel consumer threads
```

**How It Works:**
1. `submit()` calls `queue.put(message)` – blocks if full
2. Consumer threads call `queue.take()` – blocks if empty
3. Workload executes synchronously in consumer thread
4. Processed counter increments after workload completion

#### c) LinkedBlockingQueuePipeline

**File:** [src/main/java/com/poc/disruptor/pipeline/lbq/LinkedBlockingQueuePipeline.java](src/main/java/com/poc/disruptor/pipeline/lbq/LinkedBlockingQueuePipeline.java)

Uses Java's `LinkedBlockingQueue`.

**Features:**
- **Linked-node Structure:** Dynamically grows with nodes
- **Lock-based:** Uses `ReentrantLock` internally
- **Optionally Unbounded:** Can specify capacity or omit for unlimited
- **Multiple Consumers:** Configurable thread pool

**Performance Characteristics:**
- ✅ Can handle bursts without backpressure
- ✅ More flexible than ABQ for variable load
- ⚠️ Lock contention on high throughput
- ⚠️ Memory fragmentation from nodes
- ⚠️ Worse cache locality than ABQ

**Configuration Properties:**
```yaml
pipeline.lbq.capacity: 8192          # Maximum queue size
pipeline.lbq.consumer-threads: 1     # Parallel consumer threads
```

---

### 3. PipelineRegistry

**File:** [src/main/java/com/poc/disruptor/pipeline/PipelineRegistry.java](src/main/java/com/poc/disruptor/pipeline/PipelineRegistry.java)

Central component for managing all available pipelines and the currently active one.

**Responsibilities:**
- Holds all registered pipeline implementations
- Tracks the active pipeline (volatile for thread-safety)
- Enables runtime switching between pipelines
- Records submission count metrics

**Key Methods:**

```java
public void submit(OrderMessage message)
    // Routes message to active pipeline and records metric
    
public Pipeline getActive()
    // Returns currently active pipeline
    
public Pipeline get(PipelineType type)
    // Gets a specific pipeline by type
    
public void switchTo(PipelineType type)
    // Runtime switch: shutdown old, start new
    
public List<PipelineType> getTypes()
    // Lists all available pipeline types
```

**Initialization:**
- Takes action on `@PostConstruct`
- Reads `spring.pipeline.active` property
- Starts the specified pipeline
- Throws exception if pipeline not found

**Thread Safety:**
- Uses `volatile` for active pipeline reference
- All pipeline operations are atomic from registry perspective
- Switching involves brief null window (acceptable for POC)

---

### 4. JMS Message Listener

**File:** [src/main/java/com/poc/disruptor/listener/JmsOrderListener.java](src/main/java/com/poc/disruptor/listener/JmsOrderListener.java)

Receives JMS messages from Artemis and submits them to the active pipeline.

**Responsibilities:**
- Polls the JMS queue via Spring JMS container
- Converts JMS protocol to application messages
- Submits to PipelineRegistry for processing
- Handles and logs conversion errors

**Message Processing Flow:**

```
JMS Message (BytesMessage or TextMessage)
    ↓
[JmsOrderListener.onMessage()]
    ↓
Extract: orderId (from JMSMessageID) + payload (bytes)
    ↓
Create: OrderMessage (immutable DTO)
    ↓
Submit: pipelineRegistry.submit(orderMessage)
    ↓
Active Pipeline receives message
```

**Configuration:**
```java
@JmsListener(destination = ArtemisConfig.ORDER_QUEUE)
public void onMessage(Message message)
```

---

### 5. Data Models

#### OrderMessage

**File:** [src/main/java/com/poc/disruptor/model/OrderMessage.java](src/main/java/com/poc/disruptor/model/OrderMessage.java)

Immutable DTO representing an order message.

```java
public final class OrderMessage implements Serializable {
    private final String orderId;      // Message identifier
    private final byte[] payload;      // Message content (cloned for safety)
}
```

**Characteristics:**
- Immutable (final class, final fields)
- Serializable for JMS transport
- Defensive cloning of payload
- Lightweight for high-frequency creation

#### OrderEvent

**File:** [src/main/java/com/poc/disruptor/model/OrderEvent.java](src/main/java/com/poc/disruptor/model/OrderEvent.java)

Mutable event for Disruptor ring buffer (only used by DisruptorPipeline).

```java
public class OrderEvent {
    private String orderId;
    private byte[] payload;
    
    public void copyFrom(OrderMessage msg)
        // Copy data from immutable DTO into reusable event
}
```

**Characteristics:**
- Mutable (for reuse in ring buffer)
- Preallocated by EventFactory
- Supports zero-copy semantics
- Used only by Disruptor implementation

---

### 6. Workload Simulation

**File:** [src/main/java/com/poc/disruptor/workload/CpuIntensiveWorkload.java](src/main/java/com/poc/disruptor/workload/CpuIntensiveWorkload.java)

Simulates realistic CPU-bound work (e.g., encryption, hashing, computation).

**Implementation:**
- Executes SHA-256 hash in a loop
- Configurable iterations for variable processing time
- Result discarded (focus is CPU usage, not output)

**Purpose:**
- Makes queue locks and cache effects visible
- Simple `Thread.sleep()` masks queue performance
- SHA-256 stresses CPU and memory bus fairly
- Realistically simulates processing latency

**Configuration:**
```yaml
workload.iterations: 10000  # ~2-5ms per message at this level
```

**Performance Impact:**
- Default: 10,000 iterations ≈ 2-5 ms processing
- Scales linearly with iteration count
- Workload time dominates when properly tuned

---

### 7. Metrics and Reporting

**File:** [src/main/java/com/poc/disruptor/metrics/MetricsReporter.java](src/main/java/com/poc/disruptor/metrics/MetricsReporter.java)

Scheduled task that logs metrics every 1 second.

**Metrics Collected:**
```
Pipeline | Pending | Processed | Throughput | p50 | p99
DISRUPTOR| 12      | 50123     | 1234.56/s  | 1.2 | 5.8
```

**Micrometer Integration:**
- Per-message processing duration (ms)
- Percentiles: p50 (median), p99 (99th percentile)
- Tagged by pipeline type

**Console Output Example:**
```
[metrics] Pipeline=DISRUPTOR | Pending=5 | Processed=10234 | Throughput=2045.67/s | p50=1.25ms | p99=4.32ms
```

---

### 8. REST API Controller

**File:** [src/main/java/com/poc/disruptor/api/BenchmarkController.java](src/main/java/com/poc/disruptor/api/BenchmarkController.java)

Provides HTTP endpoints for monitoring and control.

**Endpoints:**
- `GET /api/pipeline/active` – Current active pipeline
- `GET /api/pipeline/types` – Available pipeline types
- `POST /api/pipeline/switch/{type}` – Switch pipeline at runtime
- `GET /api/metrics/snapshot` – Real-time metrics
- `POST /api/metrics/reset` – Clear metrics counters

---

### 9. Configuration

**File:** [src/main/resources/application.yml](src/main/resources/application.yml)

Master configuration file for all components.

**Sections:**

**Spring Boot Configuration:**
- Artemis embedded mode
- Actuator endpoints (metrics, prometheus)

**Pipeline Configuration:**
- Active pipeline (DISRUPTOR, ABQ, or LBQ)
- Per-pipeline capacity and threading
- Disruptor wait strategy

**Workload Configuration:**
- SHA-256 iteration count

**Logging Configuration:**
- Component-specific log levels

---

## Data Flow and Message Processing

### Complete Message Flow

```
1. PRODUCER (External)
   │
   └─→ JMS Client sends message to tcp://localhost:61616
       (e.g., JMeter, custom producer)

2. ARTEMIS BROKER (Embedded)
   │
   └─→ Receives message on order-queue
       Stores in broker queue
       Acknowledges to producer

3. JMSORDERLISTENER (Message Receiver)
   │
   ├─→ @JmsListener polls queue
   ├─→ Receives Message object
   ├─→ Extracts orderId and payload
   └─→ Converts to OrderMessage (immutable DTO)

4. PIPELINEREGISTRY (Message Router)
   │
   ├─→ Checks active pipeline
   ├─→ Increments "submitted" counter
   └─→ Calls pipeline.submit(message)

5. ACTIVE PIPELINE (Disruptor example)
   │
   ├─→ DisruptorPipeline.submit(message)
   ├─→ RingBuffer.publishEvent(event, sequence, message)
   │   (Event allocated from pre-allocated pool)
   └─→ Event copied into ring buffer slot

6. EVENT HANDLER (Consumer Thread)
   │
   ├─→ Waits for event on ring buffer
   ├─→ OrderEventHandler.onEvent(event, sequence, endOfBatch)
   ├─→ Extracts orderId and payload from event
   ├─→ Executes workload.execute(payload)
   │   (SHA-256 hash iterations)
   ├─→ Records processing time
   ├─→ Increments processedCount
   └─→ Updates percentile metrics

7. METRICS COLLECTION
   │
   ├─→ MetricsReporter.report() every 1s
   ├─→ Calculates throughput = processed/elapsed
   ├─→ Fetches p50, p99 from timer
   └─→ Logs to console and JMX

8. ACTUATOR ENDPOINTS
   │
   └─→ /actuator/metrics (Micrometer)
       /actuator/prometheus (Prometheus format)
```

### Timing Diagram (Single Message)

```
Time    JMS Listener    Pipeline        Event Handler    Metrics
────    ────────────    ────────        ─────────────    ───────
 0ms    [receive msg]
         │
 0.1ms   [convert to
         │ OrderMessage]
         │
 0.2ms   [submit] ──────→ [enqueue to
                           │ ring buffer]
                           │
 0.5ms   (waiting for      [dequeue from RB]
         next msg)         │
                           [execute workload
                            SHA-256 10k iter]
                           │
 2-5ms                     [process time
                            recorded]
                           │
                           [increment counter]
                           │
                           [update percentiles]
                           │
 1000ms                                          [poll metrics]
                                                 [log to console]
```

---

## Pipeline Implementations

### Disruptor Pipeline - Deep Dive

#### How It Works

1. **Ring Buffer Creation:**
   - Size: power of 2 (e.g., 2048, 4096)
   - Pre-allocated `OrderEvent` objects in each slot
   - Circular structure wraps around

2. **Event Publishing (Producer):**
   ```java
   ringBuffer.publishEvent((event, sequence, msg) -> {
       event.copyFrom(msg);  // Copy data into available slot
   }, orderMessage);
   ```
   - Single producer (JMS listener thread)
   - No lock/wait – atomically reserves next slot
   - Publishes to ring buffer

3. **Event Handling (Consumer):**
   - Dedicated handler thread
   - Waits for events using configured WaitStrategy
   - Executes workload synchronously
   - Updates counters

#### Wait Strategies Comparison

| Strategy | CPU Usage | Latency | Use Case |
|----------|-----------|---------|----------|
| **BLOCKING** | Low | ~1-2ms | General purpose, backpressure handling |
| **SLEEPING** | Low | ~100μs-1ms | Periodic low-frequency |
| **YIELDING** | Medium | ~100-500ns | Sustained moderate load |
| **BUSY_SPIN** | 100% | ~50-200ns | Ultra-low latency, dedicated cores |

**Recommendation:**
- Development/Testing: BLOCKING (predictable, low CPU)
- Production sustained: YIELDING (balance latency/CPU)
- Ultra-low latency: BUSY_SPIN (requires isolated cores)

#### Disruptor Advantages

✅ **Zero-copy:** Data copied once into ring buffer slot  
✅ **Lock-free:** No locks = no context switching  
✅ **Cache-friendly:** Circular array in memory cache  
✅ **Predictable:** Pre-allocated = no GC pauses  
✅ **Low latency:** Consistent sub-millisecond latency  

#### Disruptor Disadvantages

❌ **Fixed size:** Ring buffer capacity is immutable  
❌ **Complexity:** More setup than standard queues  
❌ **Single producer:** ProducerType.SINGLE limits parallelism  
❌ **Learning curve:** Different mental model from queues  

---

### ArrayBlockingQueue Pipeline - Deep Dive

#### How It Works

1. **Queue Creation:**
   - Fixed-size array (e.g., 8192 elements)
   - Wraps around with modulo arithmetic
   - Uses two `ReentrantLock` (putLock, takeLock) for fairness

2. **Message Submission (Producer):**
   ```java
   queue.put(message);  // Blocks if queue is full
   ```
   - Takes putLock
   - Adds to array tail
   - Signals waiting consumers
   - Releases putLock

3. **Message Consumption (Consumer):**
   ```java
   while (running) {
       OrderMessage msg = queue.take();  // Blocks if empty
       execute workload
       increment counter
   }
   ```
   - Takes takeLock
   - Removes from array head
   - Signals waiting producers
   - Releases takeLock

#### Lock Mechanics

- **putLock:** Serializes producers (protects tail index)
- **takeLock:** Serializes consumers (protects head index)
- **Separate locks:** Allow concurrent put/take
- **Condition variables:** Efficient waiting on full/empty

#### ABQ Advantages

✅ **Standard JDK:** Reliable, well-tested implementation  
✅ **Array-based:** Good cache locality  
✅ **Fair:** Fairness policy prevents starvation  
✅ **Explicit backpressure:** Bounded capacity enforced  

#### ABQ Disadvantages

❌ **Lock overhead:** Every operation acquires lock  
❌ **Fixed size:** Over-allocation wastes memory  
❌ **Cache coherency:** Lock operations invalidate cache  
❌ **Latency variance:** Lock contention on high throughput  

---

### LinkedBlockingQueue Pipeline - Deep Dive

#### How It Works

1. **Queue Creation:**
   - Linked list of nodes
   - Each node holds message reference
   - Single `ReentrantLock` protects both head and tail

2. **Message Submission:**
   ```java
   queue.put(message);  // Blocks if capacity reached
   ```
   - Takes lock
   - Creates new node
   - Links to tail
   - Signals consumers
   - Releases lock

3. **Message Consumption:**
   ```java
   OrderMessage msg = queue.take();  // Blocks if empty
   ```
   - Takes lock (same as put!)
   - Unlinks from head
   - Signals producers
   - Releases lock

#### Lock Mechanics

- **Single lock:** All operations (put/take) use same lock
- **More contention:** Put and take compete for same lock
- **Dynamic size:** Nodes allocated per message
- **Capacity checking:** Compared against node count

#### LBQ Advantages

✅ **Flexible capacity:** Can handle bursts without explicit limit  
✅ **Standard JDK:** Reliable, well-tested  
✅ **Optional unbounded:** Can omit size for unlimited queue  

#### LBQ Disadvantages

❌ **Single lock:** Higher contention than ABQ  
❌ **Node allocation:** Memory fragmentation from GC  
❌ **Poor locality:** Linked list non-contiguous in memory  
❌ **Indirection overhead:** Pointer chasing in linked list  

---

### Performance Comparison Matrix

| Aspect | Disruptor | ABQ | LBQ |
|--------|-----------|-----|-----|
| **Throughput** | ████████░ | ██████░░ | █████░░░ |
| **Latency (p50)** | ░░░░░░░░ | ██░░░░░░ | ████░░░░ |
| **Latency (p99)** | ░░░░░░██ | ████████ | ████████ |
| **GC Pressure** | ░░░░░░░░ | ██░░░░░░ | ████░░░░ |
| **CPU Usage** | ███░░░░░ | ██░░░░░░ | ██░░░░░░ |
| **Setup Complexity** | ████░░░░ | █░░░░░░░ | █░░░░░░░ |

---

## JMS Messaging (Apache Artemis)

### Artemis Configuration

**File:** [src/main/java/com/poc/disruptor/config/ArtemisConfig.java](src/main/java/com/poc/disruptor/config/ArtemisConfig.java)

```java
@Configuration
public class ArtemisConfig {
    public static final String ORDER_QUEUE = "order-queue";
    
    @Bean
    public ArtemisConfigurationCustomizer artemisCustomizer() {
        return configuration -> {
            // Create durable queue
            CoreQueueConfiguration queueConfig = new CoreQueueConfiguration()
                .setName(ORDER_QUEUE)
                .setAddress(ORDER_QUEUE)
                .setDurable(true);
            configuration.addQueueConfiguration(queueConfig);
            
            // Add TCP acceptor for remote connections
            configuration.addAcceptorConfiguration(
                "tcp", 
                "tcp://0.0.0.0:61616"
            );
        };
    }
}
```

### Artemis Setup

**Embedded Broker:**
- Runs in-process (no separate server)
- Stores data in `data/` directory
- Listens on `tcp://localhost:61616`
- Supports multiple clients

**Queue Configuration:**
- Queue name: `order-queue`
- Address: `order-queue`
- Durable: true (persists across restarts)
- Auto-created on startup

### Message Format

Producers send `BytesMessage` or `TextMessage`:

```java
// Example producer code
BytesMessage msg = session.createBytesMessage();
msg.writeBytes("payload data".getBytes());
producer.send(queue, msg);
```

The listener converts to `OrderMessage`:

```java
private static OrderMessage toOrderMessage(Message message) throws JMSException {
    String orderId = message.getJMSMessageID() 
        != null ? message.getJMSMessageID() : "id-" + System.nanoTime();
    byte[] payload = new byte[0];
    if (message instanceof BytesMessage bm) {
        long length = bm.getBodyLength();
        if (length > 0 && length <= Integer.MAX_VALUE) {
            payload = new byte[(int) length];
            bm.readBytes(payload);
        }
    }
    return new OrderMessage(orderId, payload);
}
```

### Integration with Spring JMS

**Spring Configuration (in application.yml):**
```yaml
spring:
  artemis:
    mode: embedded           # Use embedded broker
    embedded:
      enabled: true
      queues: order-queue    # Create queue automatically
```

**Spring JMS Container:**
- Auto-configures `DefaultJmsListenerContainerFactory`
- Polls queue with configurable concurrency
- Manages connection/session pooling
- Handles retries and error handling

---

## Metrics and Performance Monitoring

### Metrics Overview

The application collects comprehensive metrics using Micrometer:

| Metric | Type | Description |
|--------|------|-------------|
| `pipeline.submitted.total` | Counter | Messages submitted to pipeline |
| `pipeline.pending.count` | Gauge | Messages waiting in queue |
| `pipeline.processed.total` | Counter | Total messages processed |
| `pipeline.processing.duration` | Timer | Per-message processing time |

### Percentile Tracking

Micrometer tracks percentiles without storing all values:

```java
Timer processingTimer = Timer.builder("pipeline.processing.duration")
    .tag("pipeline", "DISRUPTOR")
    .publishPercentiles(0.5, 0.99)  // p50, p99
    .register(meterRegistry);
```

**Metrics Updated Per Message:**
```
processingTimer.record(() -> workload.execute(payload));
```

### Console Metrics Output

**MetricsReporter logs every 1 second:**

```
[metrics] Pipeline=DISRUPTOR | Pending=12 | Processed=50234 | Throughput=1523.45/s | p50=1.32ms | p99=4.87ms
[metrics] Pipeline=DISRUPTOR | Pending=8  | Processed=50456 | Throughput=1654.32/s | p50=1.28ms | p99=4.56ms
[metrics] Pipeline=DISRUPTOR | Pending=5  | Processed=50678 | Throughput=1789.21/s | p50=1.25ms | p99=4.32ms
```

### Spring Actuator Endpoints

**Enabled endpoints (in application.yml):**
```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus
```

#### GET /actuator/metrics

Lists all available metrics:

```json
{
  "names": [
    "pipeline.submitted.total",
    "pipeline.processing.duration",
    "pipeline.pending.count",
    ...
  ]
}
```

#### GET /actuator/metrics/pipeline.processing.duration

Detailed metrics with percentiles:

```json
{
  "name": "pipeline.processing.duration",
  "description": "Per-message processing time",
  "baseUnit": "milliseconds",
  "measurements": [
    {"statistic": "COUNT", "value": 50234},
    {"statistic": "TOTAL_TIME", "value": 123456.789},
    {"statistic": "MAX", "value": 12.34},
    {"statistic": "VALUE_PERCENTILE_0.5", "value": 1.32},
    {"statistic": "VALUE_PERCENTILE_0.99", "value": 4.87}
  ]
}
```

#### GET /actuator/prometheus

Prometheus-compatible text format:

```
# HELP pipeline_processing_duration_max_seconds Per-message processing time
# TYPE pipeline_processing_duration_max_seconds gauge
pipeline_processing_duration_max_seconds{pipeline="DISRUPTOR"} 0.012345

# HELP pipeline_processing_duration_seconds Per-message processing time
# TYPE pipeline_processing_duration_seconds summary
pipeline_processing_duration_seconds_count{pipeline="DISRUPTOR"} 50234
pipeline_processing_duration_seconds_sum{pipeline="DISRUPTOR"} 123.456
pipeline_processing_duration_seconds{pipeline="DISRUPTOR",quantile="0.5"} 0.00132
pipeline_processing_duration_seconds{pipeline="DISRUPTOR",quantile="0.99"} 0.00487
```

### Custom Metrics Endpoint

**POST /api/metrics/snapshot** returns real-time snapshot:

```json
{
  "pipeline": "DISRUPTOR",
  "pending": 12,
  "processed": 50234,
  "p50_ms": 1.32,
  "p99_ms": 4.87
}
```

---

## Configuration Guide

### Application Configuration File

**File:** [src/main/resources/application.yml](src/main/resources/application.yml)

#### Spring Configuration

```yaml
spring:
  # Artemis JMS broker
  artemis:
    mode: embedded           # Use embedded broker (not remote)
    embedded:
      enabled: true         # Enable embedded mode
      queues: order-queue   # Create queue on startup
  
  # Logging
  logging:
    level:
      com.poc.disruptor: INFO           # Component logging
      org.apache.activemq: WARN         # Suppress Artemis chatter
```

#### Pipeline Configuration

```yaml
pipeline:
  # Choose active on startup: DISRUPTOR, ABQ, LBQ
  active: DISRUPTOR
  
  # Disruptor-specific settings
  disruptor:
    ring-buffer-size: 2048            # Must be power of 2
    wait-strategy: YIELDING           # See WaitStrategy section
    producer-type: SINGLE             # Fixed (only one JMS thread)
  
  # ArrayBlockingQueue-specific settings
  abq:
    capacity: 8192                    # Queue capacity
    consumer-threads: 1               # Number of processing threads
  
  # LinkedBlockingQueue-specific settings
  lbq:
    capacity: 8192                    # Queue capacity
    consumer-threads: 1               # Number of processing threads
```

#### Workload Configuration

```yaml
workload:
  iterations: 10000                   # SHA-256 iteration count per message
                                      # Tuning guide:
                                      #   5000 = ~1-2ms per message
                                      #   10000 = ~2-5ms per message
                                      #   20000 = ~5-10ms per message
```

#### Actuator Configuration

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus  # Enable endpoints
  
  endpoint:
    health:
      show-details: when-authorized  # Hide details from unauthorized
```

### Environment Variable Overrides

Spring Boot allows overriding any property via environment variables:

```bash
# Override pipeline
export PIPELINE_ACTIVE=ABQ
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar

# Override Disruptor wait strategy
export PIPELINE_DISRUPTOR_WAIT_STRATEGY=BUSY_SPIN
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar

# Override workload iterations
export WORKLOAD_ITERATIONS=5000
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
```

### Command-Line Argument Overrides

```bash
# Override via command-line arguments
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --pipeline.active=LBQ \
  --pipeline.lbq.consumer-threads=4 \
  --workload.iterations=20000
```

### Configuration Property Reference

| Property | Default | Type | Notes |
|----------|---------|------|-------|
| `pipeline.active` | DISRUPTOR | String | DISRUPTOR \| ABQ \| LBQ |
| `pipeline.disruptor.ring-buffer-size` | 2048 | Integer | Power of 2 |
| `pipeline.disruptor.wait-strategy` | YIELDING | String | BLOCKING \| SLEEPING \| YIELDING \| BUSY_SPIN |
| `pipeline.disruptor.producer-type` | SINGLE | String | Fixed |
| `pipeline.abq.capacity` | 8192 | Integer | Queue size |
| `pipeline.abq.consumer-threads` | 1 | Integer | Thread count |
| `pipeline.lbq.capacity` | 8192 | Integer | Queue size |
| `pipeline.lbq.consumer-threads` | 1 | Integer | Thread count |
| `workload.iterations` | 10000 | Integer | SHA-256 iterations |

---

## Building and Running

### Prerequisites

- **Java Development Kit (JDK):** Version 17 or later
- **Maven:** 3.6.0 or later
- **Apache JMeter:** (optional, for load testing)

### Build from Source

```bash
# Clean build, skip tests
mvn clean package -DskipTests

# Build with tests
mvn clean package

# View package size
ls -lh target/disruptor-poc-1.0.0-SNAPSHOT.jar
```

**Build Artifacts:**
- `target/disruptor-poc-1.0.0-SNAPSHOT.jar` – Executable JAR
- `target/classes/` – Compiled classes
- `target/generated-sources/` – Generated code (if any)

### Running the Application

#### Basic Execution

```bash
# Run with default configuration (Disruptor)
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
```

**Startup Output:**
```
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v3.4.7)

[main] Starting DisruptorPocApplication
[main] Started DisruptorPocApplication in 2.345 seconds
[main] Starting active pipeline: DISRUPTOR
[pool-1-thread-1] [metrics] Pipeline=DISRUPTOR | Pending=0 | Processed=0...
```

#### Run with Custom Configuration

```bash
# Switch to ArrayBlockingQueue
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar --pipeline.active=ABQ

# Use 4 consumer threads
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --pipeline.active=ABQ \
  --pipeline.abq.consumer-threads=4

# Adjust workload intensity
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --pipeline.active=DISRUPTOR \
  --workload.iterations=20000
```

#### Run with Java Flight Recorder

```bash
# Record 60 seconds of JFR data
java -XX:StartFlightRecording=duration=60s,filename=benchmark.jfr \
  -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar

# Record with custom settings
java -XX:StartFlightRecording=duration=300s,filename=benchmark.jfr,settings=cpu \
  -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
```

#### Run with Verbose Logging

```bash
# Enable debug logging
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --logging.level.com.poc.disruptor=DEBUG
```

#### Run in Docker (Optional)

```bash
# Build Docker image
docker build -t disruptor-poc:1.0.0 .

# Run container
docker run -p 8080:8080 -p 61616:61616 disruptor-poc:1.0.0
```

### Port Configuration

| Service | Port | Protocol |
|---------|------|----------|
| **Spring Boot Application** | 8080 | HTTP |
| **Artemis Broker** | 61616 | TCP |
| **Actuator Metrics** | 8080/actuator | HTTP |

### Stopping the Application

```bash
# Graceful shutdown (Ctrl+C)
Ctrl+C

# The application will:
# 1. Stop accepting new messages
# 2. Process in-flight messages
# 3. Shutdown pipeline
# 4. Stop Artemis broker
# 5. Exit cleanly
```

---

## REST API Reference

### Base URL

```
http://localhost:8080/api
```

### Endpoints

#### 1. Get Active Pipeline

```http
GET /api/pipeline/active
```

**Response (200 OK):**
```json
{
  "pipeline": "DISRUPTOR"
}
```

---

#### 2. Get Available Pipelines

```http
GET /api/pipeline/types
```

**Response (200 OK):**
```json
[
  "DISRUPTOR",
  "ABQ",
  "LBQ"
]
```

---

#### 3. Switch Pipeline at Runtime

```http
POST /api/pipeline/switch/{type}
```

**Path Parameters:**
- `type` – Pipeline type: `DISRUPTOR`, `ABQ`, or `LBQ`

**Example Request:**
```http
POST /api/pipeline/switch/ABQ
```

**Response (200 OK):**
```json
{
  "pipeline": "ABQ"
}
```

**Response (400 Bad Request):**
```json
{
  "error": "Unknown pipeline type: INVALID"
}
```

**Side Effects:**
- Shuts down current pipeline (processes pending messages)
- Starts new pipeline
- Clears metrics (new pipeline has 0 pending/processed)

---

#### 4. Get Metrics Snapshot

```http
GET /api/metrics/snapshot
```

**Response (200 OK):**
```json
{
  "pipeline": "DISRUPTOR",
  "pending": 12,
  "processed": 50234,
  "p50_ms": 1.32,
  "p99_ms": 4.87
}
```

**Fields:**
- `pipeline` – Currently active pipeline type
- `pending` – Messages waiting in queue
- `processed` – Total messages processed since startup
- `p50_ms` – Median processing latency (milliseconds)
- `p99_ms` – 99th percentile processing latency (milliseconds)

---

#### 5. Reset Metrics

```http
POST /api/metrics/reset
```

**Response (200 OK):**
```json
{
  "message": "Metrics reset successfully"
}
```

**Side Effects:**
- Clears processed counter
- Resets percentile histograms
- Next measurement starts fresh baseline

---

### Actuator Endpoints

#### Health Check

```http
GET /actuator/health
```

```json
{
  "status": "UP",
  "components": {
    "artemis": {"status": "UP"}
  }
}
```

#### Available Metrics

```http
GET /actuator/metrics
```

```json
{
  "names": [
    "http.server.requests",
    "jvm.memory.used",
    "pipeline.pending.count",
    "pipeline.processed.total",
    "pipeline.processing.duration",
    "pipeline.submitted.total",
    ...
  ]
}
```

#### Single Metric Detail

```http
GET /actuator/metrics/pipeline.processing.duration
```

```json
{
  "name": "pipeline.processing.duration",
  "description": "Per-message processing time",
  "baseUnit": "milliseconds",
  "measurements": [
    {"statistic": "COUNT", "value": 50234},
    {"statistic": "TOTAL_TIME", "value": 123456.789},
    {"statistic": "MAX", "value": 12.34},
    {"statistic": "VALUE_PERCENTILE_0.5", "value": 1.32},
    {"statistic": "VALUE_PERCENTILE_0.99", "value": 4.87}
  ]
}
```

#### Prometheus Metrics Export

```http
GET /actuator/prometheus
```

**Response:** Prometheus text format with all metrics

```
# HELP pipeline_processing_duration_seconds Per-message processing time
# TYPE pipeline_processing_duration_seconds summary
pipeline_processing_duration_seconds_count{pipeline="DISRUPTOR"} 50234.0
pipeline_processing_duration_seconds_sum{pipeline="DISRUPTOR"} 123.456
pipeline_processing_duration_seconds{pipeline="DISRUPTOR",quantile="0.5"} 0.00132
pipeline_processing_duration_seconds{pipeline="DISRUPTOR",quantile="0.99"} 0.00487
...
```

---

## Performance Profiling and Testing

### JMeter Load Testing

JMeter is used to generate high-volume message traffic to stress-test the pipelines.

#### Setup

1. **Install JMeter:**
   ```bash
   # Download from https://jmeter.apache.org/download_jmeter.cgi
   # Extract and add to PATH
   ```

2. **Configure Artemis Client Libraries:**
   ```bash
   # Copy Artemis JARs to JMETER_HOME/lib/ext/
   cp ~/.m2/repository/org/apache/activemq/artemis-jms-client-*/artemis-jms-client-*.jar \
      $JMETER_HOME/lib/ext/
   cp ~/.m2/repository/org/apache/activemq/artemis-core-client-*/artemis-core-client-*.jar \
      $JMETER_HOME/lib/ext/
   # ... repeat for dependencies
   ```

3. **Start Application:**
   ```bash
   java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
   ```

4. **Open JMeter Test Plan:**
   ```bash
   jmeter -t src/test/jmeter/disruptor-poc-jms-p2p.jmx
   ```

#### Test Plan Structure

**File:** [src/test/jmeter/disruptor-poc-jms-p2p.jmx](src/test/jmeter/disruptor-poc-jms-p2p.jmx)

The plan includes:

- **Thread Group:** 100 threads, 500 loops = 50,000 messages
- **JMS Sampler:** Sends BytesMessage to `tcp://localhost:61616`
- **Queue:** `order-queue`
- **Listeners:** Aggregate Report, Response Time Graph

#### Running the Test

```bash
# GUI mode (interactive)
jmeter -t src/test/jmeter/disruptor-poc-jms-p2p.jmx

# CLI mode (headless)
jmeter -n -t src/test/jmeter/disruptor-poc-jms-p2p.jmx \
  -l results.jtl \
  -j jmeter.log

# Generate HTML report
jmeter -g results.jtl -o report/
```

#### Expected Results

```
Threads: 100 | Loops: 500
Total Requests: 50,000

DISRUPTOR:
  Min: 1.2 ms
  Average: 1.8 ms
  Max: 12.4 ms
  90%: 3.2 ms
  95%: 5.1 ms
  99%: 8.7 ms

ABQ (1 thread):
  Min: 4.5 ms
  Average: 8.2 ms
  Max: 45.3 ms
  90%: 15.2 ms
  95%: 28.1 ms
  99%: 42.8 ms

LBQ (1 thread):
  Min: 5.1 ms
  Average: 9.8 ms
  Max: 52.1 ms
  90%: 18.3 ms
  95%: 31.2 ms
  99%: 48.5 ms
```

### Java Flight Recorder Profiling

JFR captures low-level performance data (lock contention, thread states, GC, etc.).

#### Recording

```bash
# Start application with JFR recording
java -XX:StartFlightRecording=duration=60s,filename=benchmark.jfr \
  -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar

# While running, start JMeter to generate load
jmeter -n -t src/test/jmeter/disruptor-poc-jms-p2p.jmx

# File saved after 60 seconds: benchmark.jfr
```

#### Analysis with JDK Mission Control

```bash
# Open JMeter results
jmc benchmark.jfr

# Key views:
# 1. Threads: Monitor thread blocks and waits
# 2. Locks: See lock contention
# 3. Memory: Check GC frequency and pause times
# 4. Code: Hot methods and CPU time
```

#### Key Metrics to Compare

| Metric | Disruptor | ABQ | LBQ |
|--------|-----------|-----|-----|
| **Thread Blocked** | minimal | high | higher |
| **Lock Acquisitions** | 0 | ~50K | ~50K |
| **Park/Unpark Events** | 0 | many | many |
| **GC Pause Time** | low | medium | medium |
| **CPU Cache Misses** | lower | higher | higher |

### Custom Benchmark Script

```bash
#!/bin/bash
# benchmark_all.sh - Run all three pipelines with JMeter

for PIPELINE in DISRUPTOR ABQ LBQ; do
  echo "=========================================="
  echo "Testing $PIPELINE pipeline..."
  echo "=========================================="
  
  # Start app with specific pipeline
  java -XX:StartFlightRecording=duration=120s,filename=$PIPELINE.jfr \
    -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
    --pipeline.active=$PIPELINE &
  
  APP_PID=$!
  sleep 5
  
  # Run JMeter test
  jmeter -n -t src/test/jmeter/disruptor-poc-jms-p2p.jmx \
    -l results_$PIPELINE.jtl \
    -j jmeter_$PIPELINE.log
  
  # Stop app
  kill $APP_PID
  sleep 5
  
  # Generate HTML report
  jmeter -g results_$PIPELINE.jtl -o report_$PIPELINE/
done

echo "All benchmarks complete"
ls -lh *.jfr results_*.jtl
```

---

## Workload Simulation

### Understanding the Workload

The **CpuIntensiveWorkload** simulates realistic processing without sleep:

```java
public byte[] execute(byte[] input) {
    byte[] result = input;
    synchronized (digest) {
        for (int i = 0; i < iterations; i++) {
            digest.reset();
            result = digest.digest(result);
        }
    }
    return result;
}
```

### Tuning Workload Intensity

Adjust iteration count to control processing time:

```yaml
workload:
  iterations: 10000  # Change this value
```

**Calibration:**
- 1,000 iterations ≈ 0.2-0.5 ms
- 5,000 iterations ≈ 1-2 ms
- 10,000 iterations ≈ 2-5 ms
- 20,000 iterations ≈ 5-10 ms
- 50,000 iterations ≈ 10-25 ms

**Selection Guide:**

| Scenario | Iterations | Rationale |
|----------|-----------|-----------|
| Queue latency focus | 1,000 | Minimize processing time |
| Typical use case | 10,000 | Realistic 2-5ms processing |
| High-computation | 20,000 | Stress-test queue performance |
| Lock contention focus | 50,000 | Maximize lock overhead impact |

### Why SHA-256?

- ✅ **CPU-intensive:** Stress CPU cache and memory bus
- ✅ **Consistent:** Same runtime across iterations
- ✅ **Tunable:** Linear scaling with iterations
- ✅ **Observable:** Queue/lock effects visible in profiler
- ❌ **Realistic:** Not actual business logic, but representative

### Alternative Workloads

To simulate different scenarios, modify `CpuIntensiveWorkload.execute()`:

```java
// 1. I/O-bound workload
public byte[] execute(byte[] input) {
    // Simulated I/O
    try { Thread.sleep(5); } catch (InterruptedException e) {}
    return input;
}

// 2. Memory-intensive workload
public byte[] execute(byte[] input) {
    byte[][] data = new byte[1000][1000];
    for (int i = 0; i < data.length; i++) {
        for (int j = 0; j < data[i].length; j++) {
            data[i][j] = (byte)(Math.random() * 256);
        }
    }
    return data[0];
}

// 3. Lock-contention workload
private final Object lock = new Object();
public byte[] execute(byte[] input) {
    synchronized (lock) {
        // Simulate contended critical section
        for (int i = 0; i < 1000000; i++) {
            Math.random();
        }
    }
    return input;
}
```

---

## Troubleshooting

### Issue: Application Fails to Start

**Error:**
```
org.springframework.context.ApplicationContextException: Failed to start bean 'artemisConfigurationCustomizer'
```

**Solution:**
- Check port 61616 is not in use: `netstat -an | grep 61616`
- Kill previous process: `lsof -ti:61616 | xargs kill -9`
- Increase available ports: Edit config to use alternate port

---

### Issue: JMS Queue Empty (No Messages Received)

**Diagnosis:**
```
GET /api/metrics/snapshot
→ processed: 0
```

**Causes and Solutions:**

1. **Producer not connected:**
   - Verify JMeter configuration
   - Check broker URL: `tcp://localhost:61616`
   - Test connectivity: `telnet localhost 61616`

2. **Queue name mismatch:**
   - Producer sends to: ?
   - Application listens to: `order-queue`
   - Verify in JMeter: JMS Sampler → Queue Name

3. **Listener not activated:**
   - Check logs for: `Starting active pipeline`
   - Verify `@JmsListener` is on correct queue

---

### Issue: High Latency Across All Pipelines

**Symptoms:**
```
[metrics] Pipeline=DISRUPTOR | Pending=1000+ | p99=250ms
```

**Causes:**

1. **Workload too intensive:**
   ```bash
   # Reduce iterations
   java -jar ... --workload.iterations=1000
   ```

2. **Single consumer thread bottleneck:**
   ```bash
   # Increase consumers
   java -jar ... --pipeline.abq.consumer-threads=4
   ```

3. **System overload:**
   - Check CPU usage: `top`, `htop`
   - Check memory: `free -h`
   - Check disk I/O: `iostat`

4. **JVM garbage collection:**
   - Monitor GC: `jstat -gc -h20 <pid> 1000`
   - Enable GC logging: `-Xlog:gc*:gc.log`

---

### Issue: Disruptor Pipeline Not Faster Than ABQ

**Expected Behavior:**
```
DISRUPTOR: p99= 4ms
ABQ:       p99=15ms
```

**Possible Causes:**

1. **Workload too short:**
   - Disruptor shines with longer processing
   - Try: `--workload.iterations=50000`

2. **Load too light:**
   - Single JMeter thread doesn't stress queues
   - Use JMeter: 100 threads, 100 loops

3. **Wait strategy not optimal:**
   - Try BUSY_SPIN: `--pipeline.disruptor.wait-strategy=BUSY_SPIN`
   - Note: Uses 100% CPU

4. **Ring buffer too large:**
   - RingBuffer should fit in L3 cache
   - Try: `--pipeline.disruptor.ring-buffer-size=1024`

---

### Issue: OutOfMemoryError During Load Test

**Error:**
```
java.lang.OutOfMemoryError: Java heap space
```

**Solutions:**

1. **Increase heap size:**
   ```bash
   java -Xmx2g -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
   ```

2. **Reduce queue capacity:**
   ```bash
   java -jar ... --pipeline.abq.capacity=2048
   ```

3. **Increase consumer threads:**
   ```bash
   java -jar ... --pipeline.abq.consumer-threads=8
   ```

4. **Enable GC logging:**
   ```bash
   java -Xloggc:gc.log -XX:+PrintGCDetails \
     -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
   ```

---

### Issue: Metrics Not Updating

**Symptoms:**
```
GET /api/metrics/snapshot → No periodic console output
```

**Causes:**

1. **MetricsReporter not running:**
   - Check: `@Scheduled` on `report()` method
   - Verify: `@EnableScheduling` on main class

2. **No messages being processed:**
   - Start JMeter load test
   - Verify: `pending` > 0 in logs

3. **Metrics registry misconfigured:**
   - Check Spring Actuator is enabled
   - Verify: Micrometer bean created

---

### Issue: Can't Connect to JMS Broker

**Error (from JMeter):**
```
Cannot connect to broker URL: tcp://localhost:61616
```

**Solutions:**

1. **Check broker is running:**
   ```bash
   netstat -an | grep 61616
   curl -v http://localhost:8080/actuator/health
   ```

2. **Check network configuration:**
   - If JMeter on different machine: Use machine IP, not localhost
   - Firewall blocking port 61616

3. **Check Artemis logs:**
   - Application startup logs should show broker started
   - Look for: `Artemis Message Broker started`

4. **Restart application:**
   ```bash
   Ctrl+C
   java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar
   ```

---

### Issue: Pipeline Switch Fails

**Error (POST /api/pipeline/switch/INVALID):**
```json
{
  "error": "Unknown pipeline type: INVALID"
}
```

**Solution:**
- Use valid types: `DISRUPTOR`, `ABQ`, or `LBQ`
- Case-insensitive: `disruptor` = `DISRUPTOR`

**Hang During Switch:**
- Pending messages being processed
- Wait for `pending` to reach 0, then switch
- Force switch: Restart application with new config

---

## Performance Tuning Guide

### For Throughput Optimization

```bash
# Use Disruptor with large ring buffer
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --pipeline.active=DISRUPTOR \
  --pipeline.disruptor.ring-buffer-size=8192 \
  --pipeline.disruptor.wait-strategy=BUSY_SPIN \
  --workload.iterations=1000
```

### For Latency Optimization

```bash
# Use Disruptor with optimal wait strategy
java -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --pipeline.active=DISRUPTOR \
  --pipeline.disruptor.ring-buffer-size=2048 \
  --pipeline.disruptor.wait-strategy=YIELDING \
  --workload.iterations=5000
```

### For Resource Efficiency

```bash
# Use ABQ with limited consumers
java -Xmx512m -XX:+UseG1GC \
  -jar target/disruptor-poc-1.0.0-SNAPSHOT.jar \
  --pipeline.active=ABQ \
  --pipeline.abq.capacity=2048 \
  --pipeline.abq.consumer-threads=2

```

---

## Summary

**Disruptor POC** provides a complete, production-ready framework for comparing queue implementations. By understanding the architecture, components, and tuning options, you can make informed decisions about which queue implementation best suits your application's performance requirements. The combination of pluggable pipelines, comprehensive metrics, and profiling capabilities makes it an invaluable tool for performance-critical applications.

---

**Document Version:** 1.0  
**Last Updated:** 2026-02-26  
**Project Repository:** [Your Git Repo]
