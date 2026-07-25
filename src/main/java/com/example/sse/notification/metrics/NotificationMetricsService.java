package com.example.sse.notification.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class NotificationMetricsService {

    private final AtomicInteger activeSubscribersGauge;
    private final Counter pollingRequestsCounter;
    private final Counter completedStreamsCounter;
    private final Counter cancelledStreamsCounter;
    private final Counter errorStreamsCounter;
    private final Counter timeoutStreamsCounter;
    private final Timer pollingDurationTimer;

    public NotificationMetricsService(MeterRegistry registry) {
        this.activeSubscribersGauge = registry.gauge("sse.subscribers.active", new AtomicInteger(0));
        this.pollingRequestsCounter = registry.counter("sse.polling.requests.total");
        this.completedStreamsCounter = registry.counter("sse.streams.completed");
        this.cancelledStreamsCounter = registry.counter("sse.streams.cancelled");
        this.errorStreamsCounter = registry.counter("sse.streams.error");
        this.timeoutStreamsCounter = registry.counter("sse.streams.timeout");
        this.pollingDurationTimer = registry.timer("sse.polling.duration");
    }

    public void incrementSubscribers() {
        activeSubscribersGauge.incrementAndGet();
    }

    public void decrementSubscribers() {
        activeSubscribersGauge.decrementAndGet();
    }

    public int getActiveSubscribersCount() {
        return activeSubscribersGauge.get();
    }

    public void recordPollingRequest() {
        pollingRequestsCounter.increment();
    }

    public void recordCompletedStream() {
        completedStreamsCounter.increment();
    }

    public void recordCancelledStream() {
        cancelledStreamsCounter.increment();
    }

    public void recordErrorStream() {
        errorStreamsCounter.increment();
    }

    public void recordTimeoutStream() {
        timeoutStreamsCounter.increment();
    }

    public void recordPollingDuration(long durationMillis) {
        pollingDurationTimer.record(durationMillis, TimeUnit.MILLISECONDS);
    }
}
