# High-Performance Reactive Server-Sent Events (SSE) Notification Service

A production-ready, highly scalable, and non-blocking Server-Sent Events (SSE) notification service built with **Spring Boot 3.4.x / 4.x**, **Spring WebFlux**, **Reactor**, **Netty**, **Gradle**, and **Java 21**.

The service provides real-time event delivery to mobile and web clients by asynchronously polling a third-party REST API. It includes a **Shared Stream Deduplication Architecture** that allows multiple subscribers requesting status for the same `requestId` to share a single underlying polling operation, dramatically reducing CPU usage, socket allocation, and third-party API rate-limiting pressure.

---

## Technical Stack & Constraints

- **Java**: Java 21 (JDK 21+)
- **Framework**: Spring Boot 3.4.3 / 4.x (WebFlux)
- **Reactive Engine**: Project Reactor & Netty EventLoop
- **Client**: Spring Reactive `WebClient` with Netty Connection Pool
- **Build System**: Gradle 9.x
- **Boilerplate Reduction**: Project Lombok
- **Metrics & Monitoring**: Micrometer & Prometheus Registry
- **Testing**: JUnit 5, Mockito, Reactor Test (`StepVerifier`), `WebTestClient`, OkHttp `MockWebServer`

> [!IMPORTANT]
> **Strict Non-Blocking Guarantees**:
> - NO `SseEmitter` or Spring MVC servlets.
> - NO blocking `RestTemplate` or `Thread.sleep()`.
> - NO thread-per-request or executor-per-request allocations.
> - Everything executes asynchronously on Netty EventLoops (`reactor-http-nio-*`).

---

## Architectural & Flow Overview

### 1. Sequence Diagram
```mermaid
sequenceDiagram
    autonumber
    actor Client1 as Mobile App Client 1
    actor Client2 as Mobile App Client 2
    participant Controller as SseNotificationController
    participant SseService as SseNotificationService
    participant Manager as RequestDeduplicationManager
    participant PollService as SharedPollingService
    participant Client as ThirdPartyClient
    participant External as Mock Third-Party REST API

    Client1->>Controller: GET /subscribe/req-100 (text/event-stream)
    Controller->>SseService: subscribe("req-100")
    SseService->>Manager: getOrCreateSharedStream("req-100")
    Note over Manager: Stream for req-100 does not exist.<br/>Creates new multicasted Flux.
    Manager->>PollService: createPollingPipeline("req-100")
    PollService-->>Manager: Flux<ThirdPartyStatusResponse>
    Manager-->>SseService: Shared Flux (subCount=1)

    Client2->>Controller: GET /subscribe/req-100 (text/event-stream)
    Controller->>SseService: subscribe("req-100")
    SseService->>Manager: getOrCreateSharedStream("req-100")
    Note over Manager: Stream for req-100 exists!<br/>Reuses active Flux (subCount=2). NO new polling task.
    Manager-->>SseService: Shared Flux

    loop Every 2 Seconds (Polling Tick)
        PollService->>Client: fetchStatus("req-100")
        Client->>External: GET /mock/status/req-100
        External-->>Client: 200 OK {"status": "PENDING"}
        Client-->>PollService: PENDING Response
    end

    loop Every 20 Seconds (Heartbeat Tick)
        SseService-->>Client1: event: heartbeat\ndata: {"eventType":"heartbeat", ...}
        SseService-->>Client2: event: heartbeat\ndata: {"eventType":"heartbeat", ...}
    end

    Note over External: Third-party completes operation
    PollService->>Client: fetchStatus("req-100")
    Client->>External: GET /mock/status/req-100
    External-->>Client: 200 OK {"status": "SUCCESS", "referenceId": "ABC123"}
    Client-->>PollService: SUCCESS Response
    PollService-->>Manager: Emit SUCCESS
    Manager-->>SseService: Multicast SUCCESS to all subscribers

    SseService-->>Client1: event: completed\ndata: {"eventType":"completed", "data":{...}}
    SseService-->>Client2: event: completed\ndata: {"eventType":"completed", "data":{...}}

    Note over SseService, Client1: Automatic Connection Close
    Note over Manager: All subscribers complete -> Clean up stream map entry
```

---

### 2. Flowchart Diagram
```mermaid
flowchart TD
    A[Client Subscribes GET /subscribe/:requestId] --> B{Stream Exists in Registry?}
    B -- Yes --> C[Attach to Shared Flux refCount]
    B -- No --> D[Create New Polling Pipeline]
    D --> E[Flux.interval 2s]
    E --> F[WebClient GET /mock/status/:requestId]
    F --> G{HTTP Response?}
    G -- 200 OK PENDING --> E
    G -- 200 OK SUCCESS --> H[Emit event: completed]
    G -- 404 NOT FOUND --> I[Emit event: error]
    G -- 5xx / Network Error --> J[Retry backoff 3x]
    J -- Exceeded --> K[Emit event: failed]
    E -- Elapsed > 60s --> L[Emit event: timeout]

    H --> M[Close SSE Stream]
    I --> M
    K --> M
    L --> M

    M --> N[doFinally: Decrement Subscribers & Cleanup Registry]
    C --> O[Merge with 20s Heartbeat Flux]
    O --> H
```

---

### 3. Class Diagram
```mermaid
classDiagram
    class SseNotificationController {
        -SseNotificationService notificationService
        +subscribe(String requestId) Flux~ServerSentEvent~
    }

    class MockThirdPartyController {
        -Map~String, AtomicInteger~ attemptCounts
        -Map~String, PollStatus~ overrideStatuses
        +getStatus(String requestId) Mono~ResponseEntity~
        +forceComplete(String requestId) Mono~ResponseEntity~
        +reset(String requestId) Mono~ResponseEntity~
    }

    class SseNotificationService {
        -RequestDeduplicationManager deduplicationManager
        -NotificationMetricsService metricsService
        -Duration heartbeatInterval
        +subscribe(String requestId) Flux~ServerSentEvent~
    }

    class RequestDeduplicationManager {
        -SharedPollingService sharedPollingService
        -Map~String, Flux~ activeStreams
        -Map~String, AtomicInteger~ subscriberCounts
        +getOrCreateSharedStream(String requestId) Flux
        +getActiveStreamCount() int
    }

    class SharedPollingService {
        -ThirdPartyClient thirdPartyClient
        -NotificationMetricsService metricsService
        -Duration pollInterval
        -Duration overallTimeout
        +createPollingPipeline(String requestId) Flux~ThirdPartyStatusResponse~
    }

    class ThirdPartyClient {
        -WebClient webClient
        -String mockThirdPartyUrl
        +fetchStatus(String requestId) Mono~ThirdPartyStatusResponse~
    }

    class WebClientConfig {
        +webClient(WebClient.Builder builder) WebClient
    }

    class NotificationMetricsService {
        -AtomicInteger activeSubscribersGauge
        -Counter pollingRequestsCounter
        -Counter completedStreamsCounter
        -Counter cancelledStreamsCounter
        -Counter errorStreamsCounter
        -Counter timeoutStreamsCounter
        -Timer pollingDurationTimer
    }

    SseNotificationController --> SseNotificationService
    SseNotificationService --> RequestDeduplicationManager
    SseNotificationService --> NotificationMetricsService
    RequestDeduplicationManager --> SharedPollingService
    SharedPollingService --> ThirdPartyClient
    SharedPollingService --> NotificationMetricsService
    ThirdPartyClient --> WebClientConfig
```

---

## Package & Project Structure

```
com.example.sse.notification
├── config
│   └── WebClientConfig.java          # Netty HttpClient connection pooling & timeouts
├── controller
│   ├── SseNotificationController.java# GET /subscribe/{requestId} (text/event-stream)
│   └── MockThirdPartyController.java # GET /mock/status/{requestId} (Simulated 3rd party API)
├── dto
│   ├── ThirdPartyStatusResponse.java # DTO for PENDING/SUCCESS responses
│   └── SseEventPayload.java          # Structured SSE event payload wrapper
├── model
│   ├── PollStatus.java               # Enum: PENDING, SUCCESS, FAILED
│   └── SseEventType.java              # Enum: HEARTBEAT, COMPLETED, TIMEOUT, ERROR, FAILED
├── service
│   ├── SseNotificationService.java   # Merges polling flux + 20s heartbeat, handles stream closure
│   ├── SharedPollingService.java     # Builds reactive polling pipeline (interval, timeout, takeUntil)
│   └── RequestDeduplicationManager.java # Shared stream registry managing refCount(1) multicast
├── client
│   └── ThirdPartyClient.java         # WebClient wrapper with retry backoff & 404 error handling
├── metrics
│   └── NotificationMetricsService.java# Micrometer metrics recorder for Prometheus
└── exception
    ├── ThirdPartyNotFoundException.java
    ├── ThirdPartyException.java
    └── GlobalExceptionHandler.java    # Reactive REST exception advice
```

---

## Component Responsibilities & Operator Selection

### 1. Component Responsibilities
- **`SseNotificationController`**: Exposes `/subscribe/{requestId}` producing `text/event-stream`. Returns a `Flux` without holding any execution thread.
- **`SseNotificationService`**: Combines status polling events with a 20-second heartbeat flux. Maps exceptions into terminal SSE events (`error`, `timeout`, `failed`) and enforces automatic stream closure.
- **`RequestDeduplicationManager`**: Maintains an in-memory thread-safe registry (`ConcurrentHashMap`) of active shared streams. Uses `publish().refCount(1)` so that N subscribers to the same `requestId` trigger only 1 polling loop. Automatically removes stream entries upon completion or client disconnect.
- **`SharedPollingService`**: Constructs the reactive polling pipeline using Reactor interval timers, timeouts, and completion predicates.
- **`ThirdPartyClient`**: Executes non-blocking WebClient requests against the third-party status REST API with connection pooling and backoff retries.
- **`MockThirdPartyController`**: Simulates status transitions (PENDING to SUCCESS after 2 attempts or via manual override endpoints).

### 2. Reactor Operators Rationale
- **`Flux.interval(pollInterval)`**: Emits periodic tick signals every 2 seconds without blocking threads.
- **`flatMap()`**: Asynchronously executes WebClient requests for each interval tick.
- **`takeUntil(response -> status == PollStatus.SUCCESS)`**: Emits the `SUCCESS` item downstream and completes the polling Flux immediately.
- **`timeout(overallTimeout)`**: Enforces an overall deadline (default 60s), throwing `TimeoutException` if `SUCCESS` is not reached in time.
- **`publish().refCount(1)`**: Multicasts the cold polling stream into a hot stream shared across subscribers while active, stopping upstream polling when subscriber count drops to 0.
- **`doFinally(signalType)`**: Guarantees metric recording and cleanup regardless of whether termination occurred via completion, error, or client cancellation.

---

## Threading Model & EventLoop Deep Dive

### WebFlux Netty EventLoop vs Tomcat Servlets

```
Traditional Spring MVC (Thread-per-request):
Client Connection ---> [Servlet Worker Thread] (Blocked during polling/sleep)

Spring WebFlux + Netty (EventLoop):
Client Connection ---> [Netty EventLoop (reactor-http-nio-X)] (NON-BLOCKING)
                            |
                   [Reactor Event Queue]
```

1. **Non-Blocking IO**: Netty allocates a small fixed number of EventLoop threads (typically `2 * CPU cores`). A single EventLoop thread manages thousands of active socket channels via IO multiplexing (`epoll` / `kqueue`).
2. **Thread Verification**: Logs output `[Thread: reactor-http-nio-X]` or `[Thread: parallel-Y]`, demonstrating that no thread is ever put to sleep or blocked.
3. **Cancellation Propagation**: When a mobile client drops connection, Netty receives a channel inactive signal, which triggers Reactor's `doOnCancel()`. The deduplication manager decrements the subscriber count and cancels the upstream polling timer automatically.

---

## Scalability & Resource Analysis (1K to 1M Users)

| Metric | 1,000 Users | 10,000 Users | 100,000 Users | 1,000,000 Users |
| :--- | :--- | :--- | :--- | :--- |
| **EventLoop OS Threads** | 8 - 16 threads | 8 - 16 threads | 16 - 32 threads | 32 - 64 threads |
| **Active Polling Pipelines** | 1,000 | 10,000 | 100,000 | 1,000,000 |
| **Outbound WebClient Sockets** | ~50 - 200 pooled | ~500 pooled | ~2,000 - 5,000 pooled | ~10,000 - 20,000 pooled |
| **Heap Memory per SSE Stream** | ~15 KB | ~15 KB | ~15 KB | ~15 KB |
| **Total SSE Heap Memory** | ~15 MB | ~150 MB | ~1.5 GB | ~15 GB |
| **Network Socket Descriptors** | ~1,050 | ~10,500 | ~105,000 | ~1,050,000 |

### Impact of Shared Stream Deduplication
If 100 mobile users subscribe to the same request (`requestId="TX-999"`):
- **Without Deduplication**: 100 subscribers = 100 polling timers = 50 REST requests per second.
- **With Deduplication**: 100 subscribers = **1 shared polling stream** = **0.5 REST requests per second**.
- **Result**: **99% reduction in CPU, network socket usage, and third-party API load.**

---

## How to Build and Run

### 1. Build and Run Tests
Run unit and integration tests using Gradle:
```bash
./gradlew test
```

### 2. Start Application
Launch the Spring Boot WebFlux server:
```bash
./gradlew bootRun
```
The application will start on port `8080`.

### 3. Subscribe to SSE Stream
Open a terminal and run `curl` in streaming mode:
```bash
curl -N http://localhost:8080/subscribe/req-001
```

**Output**:
```
event:completed
data:{"eventType":"completed","requestId":"req-001","data":{"requestId":"req-001","status":"SUCCESS","referenceId":"REF-1090403","amount":100.00,"message":"Transaction processed successfully"},"threadName":"reactor-http-nio-2","timestamp":"2026-07-25T08:12:00Z"}
```

### 4. Verify Stream Deduplication
Open 3 separate terminal windows and run:
```bash
curl -N http://localhost:8080/subscribe/shared-tx
```
Observe application logs:
```
[Thread: reactor-http-nio-1] Initializing NEW shared polling stream for requestId: shared-tx
[Thread: reactor-http-nio-2] Client subscribed to requestId: shared-tx. Current active subscribers for this requestId: 2
[Thread: reactor-http-nio-3] Client subscribed to requestId: shared-tx. Current active subscribers for this requestId: 3
```
Notice that only **1** `Initializing NEW shared polling stream` log appears, serving all 3 subscribers concurrently!

### 5. Prometheus Metrics
Inspect active metrics exposed via Actuator:
```bash
curl http://localhost:8080/actuator/prometheus
```
Key metrics:
- `sse_subscribers_active`
- `sse_polling_requests_total_total`
- `sse_streams_completed_total`
- `sse_streams_cancelled_total`
- `sse_streams_error_total`
- `sse_streams_timeout_total`
- `sse_polling_duration_seconds`
