package com.example.sse.notification.service;

import com.example.sse.notification.client.ThirdPartyClient;
import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.metrics.NotificationMetricsService;
import com.example.sse.notification.model.PollStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.time.Duration;

@Slf4j
@Service
public class SharedPollingService {

    private final ThirdPartyClient thirdPartyClient;
    private final NotificationMetricsService metricsService;

    @Value("${app.polling.interval:2s}")
    private Duration pollInterval;

    @Value("${app.polling.overall-timeout:60s}")
    private Duration overallTimeout;

    public SharedPollingService(ThirdPartyClient thirdPartyClient, NotificationMetricsService metricsService) {
        this.thirdPartyClient = thirdPartyClient;
        this.metricsService = metricsService;
    }

    /**
     * Creates a cold Flux that periodically polls the third-party status API.
     *
     * Operator Selection Rationale:
     * 1. Flux.interval(pollInterval): Generates periodic tick signals every 2 seconds without blocking threads.
     * 2. flatMap(): Executes non-blocking WebClient requests for each tick.
     * 3. takeUntil(): Continues emitting PENDING responses until a SUCCESS status is encountered, then completes the stream.
     * 4. timeout(): Applies an overall deadline (60s). Emits TimeoutException if third-party does not return SUCCESS in time.
     * 5. doFinally(): Guarantees log tracing and metric updates on completion, error, or cancellation.
     *
     * @param requestId Target request identifier
     * @return Flux emitting ThirdPartyStatusResponse objects
     */
    public Flux<ThirdPartyStatusResponse> createPollingPipeline(String requestId) {
        long startTime = System.currentTimeMillis();
        log.info("Creating reactive polling pipeline for requestId: {}", requestId);

        return Flux.interval(pollInterval)
                .doOnNext(tick -> {
                    log.debug("Poll tick #{} for requestId: {}", tick, requestId);
                    metricsService.recordPollingRequest();
                })
                .flatMap(tick -> thirdPartyClient.fetchStatus(requestId))
                .takeUntil(response -> response.getStatus() == PollStatus.SUCCESS)
                .timeout(overallTimeout)
                .doFinally(signalType -> {
                    long duration = System.currentTimeMillis() - startTime;
                    metricsService.recordPollingDuration(duration);
                    log.info("Polling pipeline for requestId: {} finished with signal: {} after {}ms",
                            requestId, signalType, duration);
                });
    }
}
