package com.example.sse.notification.service;

import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
public class RequestDeduplicationManager {

    private final SharedPollingService sharedPollingService;
    private final Map<String, Flux<ThirdPartyStatusResponse>> activeStreams = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> subscriberCounts = new ConcurrentHashMap<>();

    public RequestDeduplicationManager(SharedPollingService sharedPollingService) {
        this.sharedPollingService = sharedPollingService;
    }

    /**
     * Obtains or creates a shared, multicasted {@link Flux} for the given requestId.
     * <p>
     * If multiple subscribers request the same {@code requestId}, only a single polling
     * stream is created and shared among all subscribers. This ensures that only one
     * polling request is sent to the third-party API, reducing duplicate network calls
     * and resource consumption.
     * </p>
     *
     * <p>
     * Once the polling stream terminates—whether by successful completion, error,
     * or cancellation—the {@code finally} block (implemented using
     * {@code doFinally(...)}) is executed. It removes the shared stream from the
     * internal cache, allowing future requests for the same {@code requestId} to
     * create a new polling stream instead of reusing a completed one.
     * </p>
     *
     * <p>
     * The {@code doFinally(...)} callback is invoked exactly once for the lifecycle
     * of the shared stream, regardless of how it terminates:
     * <ul>
     *   <li>Normal completion ({@code onComplete})</li>
     *   <li>Error ({@code onError})</li>
     *   <li>Cancellation ({@code cancel}), such as when all subscribers disconnect
     *       or dispose of their subscriptions</li>
     * </ul>
     * This guarantees that cleanup logic always executes, preventing stale entries
     * and memory leaks.
     * </p>
     *
     * @param requestId the target request identifier
     * @return a multicasted {@link Flux} shared across all subscribers for the
     *         specified requestId
     */
    public Flux<ThirdPartyStatusResponse> getOrCreateSharedStream(String requestId) {
        return activeStreams.computeIfAbsent(requestId, id -> {
            log.info("Initializing NEW shared polling stream for requestId: {}", id);
            
            return sharedPollingService.createPollingPipeline(id)
                    .publish()
                    .refCount(1)
                    .doFinally(signalType -> {
                        log.info("Shared stream for requestId: {} completed with signal: {}. Cleaning up registry entry.",
                                id, signalType);
                        activeStreams.remove(id);
                        subscriberCounts.remove(id);
                    });
        }).doOnSubscribe(subscription -> {
            int count = subscriberCounts.computeIfAbsent(requestId, k -> new AtomicInteger(0)).incrementAndGet();
            log.info("Client subscribed to requestId: {}. Current active subscribers for this requestId: {}",
                    requestId, count);
        }).doFinally(signal -> {
            AtomicInteger counter = subscriberCounts.get(requestId);
            if (counter != null) {
                int count = counter.decrementAndGet();
                log.info("Client unsubscribed/finished for requestId: {}. Remaining subscribers for this requestId: {}",
                        requestId, count);
            }
        });
    }

    public int getActiveStreamCount() {
        return activeStreams.size();
    }

    public int getSubscriberCountForRequest(String requestId) {
        AtomicInteger counter = subscriberCounts.get(requestId);
        return counter != null ? counter.get() : 0;
    }
}
