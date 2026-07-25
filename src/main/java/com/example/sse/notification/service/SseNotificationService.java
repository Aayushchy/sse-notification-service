package com.example.sse.notification.service;

import com.example.sse.notification.dto.SseEventPayload;
import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.exception.ThirdPartyNotFoundException;
import com.example.sse.notification.metrics.NotificationMetricsService;
import com.example.sse.notification.model.PollStatus;
import com.example.sse.notification.model.SseEventType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
public class SseNotificationService {

    private final RequestDeduplicationManager deduplicationManager;
    private final NotificationMetricsService metricsService;

    @Value("${app.sse.heartbeat-interval:20s}")
    private Duration heartbeatInterval;

    public SseNotificationService(RequestDeduplicationManager deduplicationManager,
                                  NotificationMetricsService metricsService) {
        this.deduplicationManager = deduplicationManager;
        this.metricsService = metricsService;
    }

    /**
     * Subscribes a client to an SSE stream for the given requestId.
     * Merges status polling events with 20-second heartbeat ticks.
     * Automatically closes stream after sending terminal event (completed, error, timeout, or failed).
     *
     * @param requestId Target request ID
     * @return Flux of ServerSentEvent containing SseEventPayload
     */
    public Flux<ServerSentEvent<SseEventPayload>> subscribe(String requestId) {
        log.info("Initiating SSE subscription for requestId: {}", requestId);
        metricsService.incrementSubscribers();

        // 1. Polling Stream (shared across concurrent subscribers)
        Flux<ServerSentEvent<SseEventPayload>> statusFlux = deduplicationManager.getOrCreateSharedStream(requestId)
                .filter(res -> res.getStatus() == PollStatus.SUCCESS)
                .map(res -> buildSseEvent(SseEventType.COMPLETED, requestId, res))
                .onErrorResume(err -> handleStreamError(requestId, err));

        // 2. Heartbeat Stream (emits 'event: heartbeat' every 20 seconds)
        Flux<ServerSentEvent<SseEventPayload>> heartbeatFlux = Flux.interval(heartbeatInterval)
                .map(tick -> buildSseEvent(SseEventType.HEARTBEAT, requestId, "ping"));

        // 3. Merge streams and take until a terminal event is emitted
        return Flux.merge(statusFlux, heartbeatFlux)
                .takeUntil(event -> isTerminalEvent(event.event()))
                .doOnCancel(() -> {
                    log.info("Client cancelled SSE stream for requestId: {}", requestId);
                    metricsService.recordCancelledStream();
                })
                .doOnError(err -> {
                    log.error("SSE stream error for requestId: {}: {}", requestId, err.getMessage());
                    metricsService.recordErrorStream();
                })
                .doFinally(signalType -> {
                    metricsService.decrementSubscribers();
                    log.info("SSE stream for requestId: {} closed with signal: {}. Active subscribers count: {}",
                            requestId, signalType, metricsService.getActiveSubscribersCount());
                });
    }

    private Mono<ServerSentEvent<SseEventPayload>> handleStreamError(String requestId, Throwable err) {
        log.warn("Handling error in SSE stream for requestId: {}: {}", requestId, err.getClass().getSimpleName());

        if (err instanceof ThirdPartyNotFoundException) {
            metricsService.recordErrorStream();
            return Mono.just(buildSseEvent(SseEventType.ERROR, requestId, err.getMessage()));
        } else if (err instanceof TimeoutException) {
            metricsService.recordTimeoutStream();
            return Mono.just(buildSseEvent(SseEventType.TIMEOUT, requestId, "Polling timed out after 60 seconds without completion."));
        } else {
            metricsService.recordErrorStream();
            return Mono.just(buildSseEvent(SseEventType.FAILED, requestId, "Processing failed: " + err.getMessage()));
        }
    }

    private ServerSentEvent<SseEventPayload> buildSseEvent(SseEventType type, String requestId, Object data) {
        if (type == SseEventType.COMPLETED) {
            metricsService.recordCompletedStream();
        }

        SseEventPayload payload = SseEventPayload.of(type, requestId, data);
        return ServerSentEvent.<SseEventPayload>builder()
                .event(type.getValue())
                .data(payload)
                .build();
    }

    private boolean isTerminalEvent(String eventType) {
        return SseEventType.COMPLETED.getValue().equals(eventType) ||
                SseEventType.ERROR.getValue().equals(eventType) ||
                SseEventType.TIMEOUT.getValue().equals(eventType) ||
                SseEventType.FAILED.getValue().equals(eventType);
    }
}
